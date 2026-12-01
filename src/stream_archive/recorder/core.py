from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Callable, Coroutine
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from streamlink.exceptions import NoPluginError, NoStreamsError, PluginError
from streamlink.session.session import Streamlink

from stream_archive import disk
from stream_archive.chat_recorder import ChatRecorder
from stream_archive.chat_writer import ChatJsonWriter
from stream_archive.config import (
    AUDIO_ONLY_QUALITY,
    DISK_MODES,
    TELEGRAM_MODES,
    YOUTUBE_MODES,
    AppConfig,
    bare_name,
    channel_url,
    effective_quality,
    is_kick_channel,
)
from stream_archive.kick_chat import parse_time, video_id_for
from stream_archive.nico_session import NicoSessionProvider
from stream_archive.recorder.chat_output import ChatOutputMixin
from stream_archive.recorder.common import _open_stream, sanitize_filename
from stream_archive.recorder.disk_output import DiskOutputMixin
from stream_archive.recorder.remux import (
    capture_thumbnail,
    ffmpeg_available,
    find_pending_remuxes,
    record_pending,
    remux_ts_to_mp4_async,
)
from stream_archive.recorder.streamlink_source import StreamlinkMixin
from stream_archive.recorder.telegram_output import TelegramOutputMixin
from stream_archive.recorder.types import HoldState, KickChatState, Recording, TelegramHoldState
from stream_archive.recorder.youtube_output import YoutubeOutputMixin

if TYPE_CHECKING:
    from stream_archive.notifier import Notifier
    from stream_archive.telegram_streamer import TelegramLiveStreamer
    from stream_archive.youtube_streamer import YouTubeStreamer

logger = logging.getLogger(__name__)

# A clean feed end suppresses monitor restarts until the offline webhook or API
_ENDED_CLEAN_GRACE_S = 600.0

#: Deadline for one stream resolution at start. Resolution talks to
#: Twitch through proxies, and a half-open connection can hold it
#: forever. The start fails at the deadline instead of hanging.
_RESOLVE_TIMEOUT_S = 120.0


def _require_filepath(entry: Recording, channel: str) -> str:
    """Filepath for a disk recording. Raise when the path is missing."""
    disk_filepath = entry.get("filepath")
    if disk_filepath is None:
        msg = f"missing filepath for disk recording of {channel}"
        raise RuntimeError(msg)
    return disk_filepath


class Recorder(StreamlinkMixin, DiskOutputMixin, YoutubeOutputMixin, TelegramOutputMixin, ChatOutputMixin):
    _config: AppConfig
    _youtube: YouTubeStreamer | None
    _telegram: TelegramLiveStreamer | None
    _notifier: Notifier | None
    _nico_sessions: NicoSessionProvider
    _recordings: dict[str, Recording]
    _locks: dict[str, asyncio.Lock]
    _session: Streamlink
    _plugin_loaded: bool
    _plugin_lock: threading.Lock
    _last_kick_block_notify: dict[str, float]
    _quick_ends: dict[str, int]
    _backoff_until: dict[str, float]
    _youtube_starts: list[float]
    _youtube_auth_alerted: bool
    _youtube_budget_lock: asyncio.Lock
    _held: dict[str, HoldState]
    _telegram_held: dict[str, TelegramHoldState]
    _orphan_first_seen: dict[str, float]
    _reserve_lock: asyncio.Lock
    _reserved_channels: dict[str, str]
    _bg_tasks: set[asyncio.Task[Any]]

    def __init__(
        self,
        config: AppConfig,
        youtube_streamer: YouTubeStreamer | None = None,
        notifier: Notifier | None = None,
        telegram_streamer: TelegramLiveStreamer | None = None,
        nico_sessions: NicoSessionProvider | None = None,
    ) -> None:
        self._config = config
        self._youtube = youtube_streamer
        self._telegram = telegram_streamer
        self._notifier = notifier
        #: The shared Nico session provider. The scheduler passes its
        #: own, so a re-login from the API or push path reaches the
        #: resolver. Without one, the recorder reads the config alone.
        self._nico_sessions = nico_sessions if nico_sessions is not None else NicoSessionProvider(config)
        self._recordings = {}
        self._locks = {}
        #: Background finalize follow-ups (the recording forward). The
        #: set holds the tasks so they are not collected mid-flight.
        self._post_tasks: set[asyncio.Task[Any]] = set()
        self._session = Streamlink()
        # Short HTTP timeout: a dead playlist proxy must fail over fast
        # instead of burning 30 s per proxy before the recording starts.
        # Segment reads use stream-timeout, so this never slows a capture.
        self._session.set_option("http-timeout", 10)
        # Ride through short HLS playlist stalls. With the default queue-deadline
        # factor (3) and Kick's ~2s target duration, streamlink aborts after ~6s
        # without new segments. Fresh Kick streams often hit that right after
        # go-live. Factor 10 raises the tolerance to ~20s. A genuinely dead feed
        # is still detected, and the poll cycle covers the rest.
        self._session.set_option("stream-segmented-queue-deadline", 10)
        self._plugin_loaded = False
        self._plugin_lock = threading.Lock()
        self._last_kick_block_notify = {}
        self._quick_ends = {}  # channel -> consecutive short YouTube recordings
        self._backoff_until = {}  # channel -> monotonic time before restart allowed
        self._youtube_starts = []
        self._youtube_auth_alerted = False
        # Serializes the budget check, the broadcast create and the budget
        # record, so concurrent starts cannot all pass the check.
        self._youtube_budget_lock = asyncio.Lock()
        self._held = {}  # channel -> hold dict (broadcast kept open awaiting reuse)
        self._telegram_held = {}  # channel -> hold dict (Telegram call kept open awaiting reuse)
        self._orphan_first_seen = {}  # broadcast id -> first sweep that saw it orphaned (monotonic)
        self._ended_clean: dict[str, float] = {}  # channel -> monotonic end time (clean stream over)
        #: Final filepath of a clean end, for the monitor auto-upload hook.
        #: Set after finalize (the remux can rename the file) and consumed
        #: once by pop_ended_clean_path, a new start, a live stop, or expiry.
        self._ended_clean_path: dict[str, str] = {}
        self._reserve_lock = asyncio.Lock()
        self._reserved_channels = {}  # channel -> output mode, reserved but not yet started
        # Fire-and-forget finalize tasks. The set holds a reference, so the
        # event loop cannot garbage-collect a task in flight, and close()
        # can drain the tasks.
        self._bg_tasks = set()
        # Open chat writers, keyed by channel, and their real paths. See
        # ChatOutputMixin for why the recording entry is not enough.
        self._open_chat = {}
        self._chat_paths = set()

    async def start(
        self,
        channel: str,
        title: str | None = None,
        game: str | None = None,
        user_id: str | None = None,
        login: str | None = None,
    ) -> bool:
        async with self._lock_for(channel):
            return await self._start_unlocked(channel, title=title, game=game, user_id=user_id, login=login)

    async def reserve_start(self, channel: str) -> str | None:
        """Reserve recording/YT capacity atomically. Returns a block reason or None.

        This closes the check-then-act gap between the monitor's limit counters
        and the registration in _recordings seconds later. Two simultaneous
        go-lives can no longer both slip past max_concurrent_recordings /
        max_concurrent_youtube_streams. The monitor releases the reservation in
        a finally block once start() has registered or failed.
        """
        async with self._reserve_lock:
            mode = self._effective_mode(channel)
            max_rec = self._config.max_concurrent_recordings
            if max_rec > 0 and len(self._recordings) + len(self._reserved_channels) >= max_rec:
                return f"concurrent recording limit reached ({max_rec}/{max_rec})"
            max_yt = self._config.max_concurrent_youtube_streams
            if max_yt > 0 and mode in YOUTUBE_MODES:
                yt_busy = self.youtube_active_count() + sum(
                    1 for m in self._reserved_channels.values() if m in YOUTUBE_MODES
                )
                if yt_busy >= max_yt:
                    return f"YouTube re-stream limit reached ({max_yt}/{max_yt})"
            max_tg = self._config.max_concurrent_telegram_streams
            if max_tg > 0 and mode in TELEGRAM_MODES:
                tg_busy = self.telegram_active_count() + sum(
                    1 for m in self._reserved_channels.values() if m in TELEGRAM_MODES
                )
                if tg_busy >= max_tg:
                    return f"Telegram re-stream limit reached ({max_tg}/{max_tg})"
            self._reserved_channels[channel] = mode
            return None

    def release_start(self, channel: str) -> None:
        """Drop a reservation made by reserve_start (idempotent)."""
        self._reserved_channels.pop(channel, None)

    def _effective_mode(self, channel: str) -> str:
        """Effective output mode for a channel, with the audio-only guard.

        An audio-only stream cannot feed a YouTube re-stream. Channels with an
        audio-only quality always record to disk. This is also the safety net
        for manual config.json edits and for config changes made while the
        bot was down.

        A youtube channel also lands here as telegram while YouTube
        blocks new broadcasts and the fallback covers it. Every caller
        (the monitor gate, reserve_start, the start itself) reads the
        mode from this one method, so they all agree on the fallback.
        """
        mode = self._config.channel_output_modes.get(channel, self._config.output_mode)
        if mode != "disk" and effective_quality(self._config, channel) == AUDIO_ONLY_QUALITY:
            return "disk"
        if (
            mode == "youtube"
            and self.youtube_fallback_covers(channel)
            and self.youtube_restart_blocked_reason(channel) is not None
        ):
            return "telegram"
        return mode

    def _lock_for(self, channel: str) -> asyncio.Lock:
        return self._locks.setdefault(channel, asyncio.Lock())

    def _chat_error_handler(self, channel: str, chat_path: str) -> Callable[[Exception], None]:
        """Build the callback that a chat writer calls after a write failure.

        The writer calls it once. The callback only schedules the operator
        notification, so it can run from any context.
        """

        def handler(e: Exception) -> None:
            with suppress(RuntimeError):  # no running loop: the writer already logged the failure
                self._spawn_bg(self._notify_chat_error(channel, chat_path, e))

        return handler

    async def _notify_chat_error(self, channel: str, chat_path: str, e: Exception) -> None:
        """Tell the operator that chat capture stopped. Never raises."""
        if self._notifier is None:
            return
        try:
            await self._notifier.notify(
                f"\u26a0\ufe0f Chat capture stopped for {channel}: {e}. "
                f"The recording continues. Partial chat stays in {chat_path}.tmp."
            )
        except Exception:
            logger.error("[recorder] chat failure notification failed for %s", channel, exc_info=True)

    def _start_chat_capture(
        self,
        entry: Recording,
        channel: str,
        stream_title: str,
        stream_game: str,
        author: str,
        user_id: str | None,
        safe_title: str,
        now: str,
        login: str | None = None,
    ) -> None:
        """Attach the chat capture of a new recording to its entry.

        Twitch chat comes from IRC, so a recorder object starts here. Kick
        chat arrives over the webhook, so the entry only gets its writer and
        the metadata for the trailer.
        """
        if self._config.record_chat and not is_kick_channel(channel):
            chat_dir = disk.chat_dir_path(self._config)
            chat_path = os.path.join(chat_dir, self._channel_dir(channel), f"{safe_title}-{now}.chat.json")
            chat_recorder = ChatRecorder(
                login or bare_name(channel),
                chat_path,
                stream_title,
                stream_game,
                author=author,
                user_id=user_id,
                on_error=self._chat_error_handler(channel, chat_path),
            )
            entry["chat_recorder"] = chat_recorder
            self._register_chat_paths(chat_path)
            entry["chat_task"] = chat_recorder.start()

        if is_kick_channel(channel) and self._config.kick.record_chat:
            chat_dir = disk.chat_dir_path(self._config)
            slug = bare_name(channel)
            chat_path = os.path.join(chat_dir, "kick", slug, f"{safe_title}-{now}.chat.json")
            started_wall = datetime.now(ZoneInfo(self._config.timezone)).isoformat()
            start = parse_time(started_wall)
            kick_state: KickChatState = {
                "path": chat_path,
                "writer": ChatJsonWriter(chat_path, on_error=self._chat_error_handler(channel, chat_path)),
                "title": stream_title,
                "channel": channel,
                "slug": slug,
                "started_wall": started_wall,
                "start": start,
                "video_id": video_id_for(slug, start),
                "streamer_id": None,
                "streamer_username": slug,
                "emote_names": {},
                "emote_skipped": 0,
                "third_party": None,
                "tp_used": {},
            }
            entry["kick_chat"] = kick_state
            self._register_kick_chat(channel, kick_state, chat_path)

    async def _start_unlocked(
        self,
        channel: str,
        title: str | None = None,
        game: str | None = None,
        user_id: str | None = None,
        notify: bool = True,
        youtube_notify: bool = True,
        login: str | None = None,
    ) -> bool:
        if channel in self._recordings:
            return True

        raw_mode = self._config.channel_output_modes.get(channel, self._config.output_mode)
        mode = self._effective_mode(channel)
        youtube_fallback = raw_mode == "youtube" and mode == "telegram"
        if youtube_fallback:
            logger.warning(
                "[recorder] [%s] YouTube start is blocked (%s) - recording to Telegram instead "
                "(youtube.fallback_to_telegram is on)",
                channel,
                self.youtube_restart_blocked_reason(channel),
            )
        elif raw_mode != mode:
            logger.warning(
                "[recorder] [%s] audio_only selected but output mode is %s - recording to disk instead",
                channel,
                raw_mode,
            )
        if mode in YOUTUBE_MODES and self._youtube is None:
            # Fail before the resolve. Without a streamer the task list stays
            # empty, the entry comes straight back out, and every monitor tick
            # repeats the same silent start.
            logger.error(
                "[recorder] [%s] Output mode is %s but no YouTube streamer is configured. Check the YouTube settings.",
                channel,
                mode,
            )
            return False
        if mode in TELEGRAM_MODES and self._telegram is None:
            logger.error(
                "[recorder] [%s] Output mode is %s but no Telegram live streamer is configured. "
                "Check the telegram_live settings.",
                channel,
                mode,
            )
            return False
        loop = asyncio.get_running_loop()

        try:
            best, author, stream_title, stream_game = await asyncio.wait_for(
                loop.run_in_executor(None, self._resolve_stream, channel, title, game, login),
                timeout=_RESOLVE_TIMEOUT_S,
            )
        except TimeoutError:
            # The worker thread may stay stuck inside the plugin. The
            # start must not wait for it: a start that never returns
            # stalls the monitor pass that called it, and every other
            # channel waits behind it. Fail the start. The monitor
            # retries on the next pass.
            logger.error(
                "[recorder] [%s] Stream resolution timed out after %gs. Will retry on the next check.",
                channel,
                _RESOLVE_TIMEOUT_S,
            )
            return False
        except NoStreamsError:
            logger.error(
                "[recorder] [%s] No streams available (ad-block proxies exhausted or stream not ready). Will retry on the next check.",
                channel,
            )
            return False
        except (NoPluginError, PluginError) as e:
            logger.error("[recorder] Failed to get streams for %s: %s", channel, e)
            msg = str(e)
            if is_kick_channel(channel) and ("403" in msg or "blocked by security policy" in msg):
                now_ts = time.monotonic()
                if now_ts - self._last_kick_block_notify.get(channel, -1800.0) >= 1800:
                    self._last_kick_block_notify[channel] = now_ts
                    if self._notifier:
                        try:
                            await self._notifier.notify(
                                f"\u26a0\ufe0f Kick is blocking requests from this server (anti-bot challenge). "
                                f"Recording {channel} failed: {msg}. Will retry automatically. "
                                f"Install a browser on this host (streamlink then solves the challenge automatically) "
                                f"or run from a non-blocked IP."
                            )
                        except Exception:
                            logger.error("[recorder] kick-block notification failed for %s", channel, exc_info=True)
            return False
        except Exception as e:
            logger.error("[recorder] Unexpected error resolving %s: %s", channel, e)
            return False

        # Bind the task list before the try below. The failure handler reads
        # it, and a fault between the registration and the first append must
        # not turn into an UnboundLocalError that masks the real error.
        tasks: list[asyncio.Task[Any]] = []
        try:
            entry: Recording = {"tasks": [], "youtube_info": None, "telegram_info": None, "filepath": None}
            entry["started_at"] = time.monotonic()
            entry["mode"] = mode
            if youtube_fallback:
                entry["youtube_fallback"] = True
            self._recordings[channel] = entry
            entry["title"] = title
            entry["game"] = game
            entry["user_id"] = user_id
            entry["login"] = login
            entry["quality"] = effective_quality(self._config, channel)
            live_url = channel_url(channel, login)

            now = datetime.now(ZoneInfo(self._config.timezone)).strftime("%d_%m_%Y-%H%M%S")
            safe_title = sanitize_filename(stream_title)

            if mode in DISK_MODES:
                recording_dir = str(disk.channel_recording_dir(self._config, self._channel_dir(channel)))
                os.makedirs(recording_dir, exist_ok=True)
                extension = ".m4a" if entry["quality"] == AUDIO_ONLY_QUALITY else ".ts"
                filename = f"{safe_title}-{now}{extension}"
                filepath = os.path.join(recording_dir, filename)
                entry["filepath"] = filepath

            if mode == "disk":
                disk_task = self._track(channel, self._record_disk(channel, _require_filepath(entry, channel), best))
                tasks.append(disk_task)
                # The live notification goes out at the end of this method.
                # A task that ends during that wait then finds its task list
                # here, and the entry cannot stay behind without a task.
            elif mode in YOUTUBE_MODES and self._youtube is not None:
                yt_task = self._track(
                    channel,
                    self._stream_youtube(
                        channel,
                        author,
                        stream_title,
                        stream_game,
                        best,
                        entry["filepath"] if mode == "both" else None,
                        notify=notify,
                        youtube_notify=youtube_notify,
                    ),
                )
                tasks.append(yt_task)
            elif mode in TELEGRAM_MODES and self._telegram is not None:
                tg_task = self._track(
                    channel,
                    self._stream_telegram(
                        channel,
                        author,
                        stream_title,
                        stream_game,
                        best,
                        entry["filepath"] if mode == "telegram_both" else None,
                        notify=notify,
                        telegram_notify=youtube_notify,
                    ),
                )
                tasks.append(tg_task)

            if not tasks:
                del self._recordings[channel]
                return False

            self._start_chat_capture(
                entry, channel, stream_title, stream_game, author, user_id, safe_title, now, login=login
            )

            entry["tasks"] = tasks

            # Arm the watchdog for every capture. It re-reads the live cap
            # each tick and does nothing while the cap is disabled, so a cap
            # that is enabled after the capture started still applies to it.
            # Arming it only when the cap was already set left a running
            # capture unmeasured for the rest of its life.
            entry["watchdog"] = asyncio.create_task(self._watch_growth(channel))

            self._ended_clean.pop(channel, None)
            self._ended_clean_path.pop(channel, None)
            logger.info("[recorder] Started recording %s (mode=%s)", channel, mode)
            if mode == "disk" and notify and self._notifier:
                try:
                    await self._notifier.notify_live(channel, stream_title, stream_game, live_url)
                except Exception:
                    logger.error("[recorder] live notification failed for %s", channel, exc_info=True)
        except BaseException as e:
            # The entry is already registered here. Without this cleanup, any
            # failure below (makedirs, task creation) or a cancellation from
            # the caller leaves a taskless entry behind. Every later start
            # short-circuits on that entry, and the monitor reports the
            # channel as LIVE forever. Returning False routes the failure
            # into _handle_start_failure (rate-limited alert plus
            # next-cycle retry).
            to_cancel: list[asyncio.Task[Any]] = list(tasks)
            chat_task = entry.get("chat_task")
            if chat_task is not None:
                to_cancel.append(chat_task)
            watchdog = entry.get("watchdog")
            if watchdog is not None:
                to_cancel.append(watchdog)
            for t in to_cancel:
                t.cancel()
            # Await the cancelled tasks before the chat writers close. cancel()
            # only requests the stop, and a task still inside its body can
            # write into a writer that the discards below already closed and
            # unlinked. A second cancellation must not skip the cleanup either.
            cancelled: asyncio.CancelledError | None = None
            try:
                await asyncio.gather(*to_cancel, return_exceptions=True)
            except asyncio.CancelledError as e2:
                cancelled = e2
            state = entry.get("kick_chat")
            if state is not None:
                # The entry drops the state below, so nothing else can close
                # the writer. A start that failed keeps no chat, so the tmp
                # file goes too.
                state["writer"].discard()
                entry.pop("kick_chat", None)
                self._release_kick_chat(channel, state, state["writer"].path)
            recorder = entry.get("chat_recorder")
            if recorder is not None:
                # Cancelling the chat task does not close its writer, and a
                # failed start keeps no chat, so remove the partial file first.
                # Closing is synchronous, so the release cannot happen while
                # the writer is still open.
                recorder.discard()
                self._release_chat_paths(recorder.chat_path)
            self._recordings.pop(channel, None)
            if cancelled is not None:
                raise cancelled from None
            if not isinstance(e, Exception):
                # CancelledError and the like: the caller does not want a
                # result, so clean up and let the caller handle it.
                raise
            logger.error("[recorder] [%s] Failed to start recording: %s", channel, e)
            return False
        else:
            return True

    async def stop(self, channel: str, *, finish_media: bool = True) -> dict[str, Any] | None:
        async with self._lock_for(channel):
            return await self._stop_unlocked(channel, finish_media=finish_media)

    async def _stop_unlocked(self, channel: str, *, finish_media: bool = True) -> dict[str, Any] | None:
        if channel not in self._recordings:
            return None

        entry = self._recordings.pop(channel)
        # A live stop supersedes any remembered clean end: the result below
        # carries this entry's filepath. The no-entry path above keeps the
        # remembered path for the monitor hook to consume.
        self._ended_clean_path.pop(channel, None)
        wd = entry.pop("watchdog", None)
        if wd:
            wd.cancel()
        for task in entry.get("tasks", []):
            task.cancel()
        if entry.get("tasks") or wd:
            await asyncio.gather(*(entry.get("tasks", []) + ([wd] if wd else [])), return_exceptions=True)

        chat_recorder = entry.pop("chat_recorder", None)
        youtube_info = entry.get("youtube_info")
        telegram_info = entry.get("telegram_info")
        await self._finalize_entry(channel, entry, chat_recorder, finish_media=finish_media)

        filepath = entry.get("filepath")
        file_info = None
        if filepath:
            # One guarded stat. A separate exists() check is a race: the
            # retention and archive passes can unlink the file in between.
            with suppress(OSError):
                st = os.stat(filepath)
                size_mb = st.st_size / (1024 * 1024)
                mtime = datetime.fromtimestamp(st.st_mtime, tz=UTC)
                file_info = {
                    "name": os.path.basename(filepath),
                    "size_mb": round(size_mb, 2),
                    "date": mtime.astimezone(ZoneInfo(self._config.timezone)).strftime("%d-%m-%Y %H:%M"),
                }

        return {
            "file_info": file_info,
            "youtube_info": youtube_info,
            "telegram_info": telegram_info,
            "filepath": filepath,
        }

    async def restart(self, channel: str) -> bool:
        """Stop and immediately restart a recording with the current config.

        Restart bypasses the monitor start gates (disk cap, max recordings,
        YouTube budget) intentionally because this is an admin-forced action.
        Disk mode suppresses the live notification: the Telegram apply-result
        message gives the feedback. A youtube-mode restart still sends the live
        notification once the new broadcast is created, because the apply-now
        restart ended the old broadcast and changed the link.
        """
        async with self._lock_for(channel):
            entry = self._recordings.get(channel)
            if entry is None:
                return False
            title, game, user_id = entry.get("title"), entry.get("game"), entry.get("user_id")
            login = entry.get("login")
            await self._stop_unlocked(channel)
            return await self._start_unlocked(
                channel, title=title, game=game, user_id=user_id, notify=False, youtube_notify=True, login=login
            )

    async def stop_all(self, *, finish_media: bool = True) -> None:
        cancelled: asyncio.CancelledError | None = None
        for channel in list(self._recordings):
            # One failing channel must not keep the others running: their
            # streamlink and ffmpeg children would survive shutdown. A
            # cancellation is deferred the same way, because the shutdown
            # deadline cancels whatever it interrupts and the remaining
            # channels still need their children and chat writers closed.
            try:
                await self.stop(channel, finish_media=finish_media)
            except asyncio.CancelledError as e:
                cancelled = e
                logger.warning("[recorder] stop of %s was interrupted; stopping the rest first", channel)
            except Exception:
                logger.error("[recorder] stop failed for %s", channel, exc_info=True)
        if cancelled is not None:
            raise cancelled

    async def close(self) -> None:
        cancelled: asyncio.CancelledError | None = None
        try:
            # Shutdown skips the remux: a multi-GB file outlasts the stop
            # grace period, and the kill leaves a partial file behind. The
            # kept `.ts` files go on the pending list first, so the boot
            # repair pass remuxes them with no deadline.
            try:
                workdir: Path | None = self._config.workdir
            except RuntimeError:
                workdir = None
            if workdir is not None:
                pending: list[str] = []
                for e in self._recordings.values():
                    fp = e.get("filepath")
                    if isinstance(fp, str) and fp.lower().endswith(".ts"):
                        pending.append(fp)
                if pending:
                    record_pending(workdir, pending)
            await self.stop_all(finish_media=False)
        except asyncio.CancelledError as e:
            # The shutdown deadline fired. Finish the teardown anyway: the
            # held broadcasts and the background finalizers must not be left
            # behind, and the caller still sees the cancellation.
            cancelled = e
        for ch, held in list(self._held.items()):
            # One bad entry must not skip the rest: every remaining
            # keep-alive process and broadcast needs its own teardown. The
            # shutdown deadline can cancel this loop as easily as the code
            # above, so a cancellation is deferred here too.
            try:
                end_task = held.get("end_task")
                if end_task is not None:
                    end_task.cancel()
                await self._stop_keepalive(held.get("keepalive"))
                self._held.pop(ch, None)
                youtube_info = held.get("youtube_info") or {}
                broadcast_id = youtube_info.get("broadcast_id")
                if broadcast_id:
                    await self._end_broadcast(ch, broadcast_id)
            except asyncio.CancelledError as e:
                cancelled = e
                logger.warning("[recorder] teardown of held broadcast %s was interrupted; finishing the rest first", ch)
            except Exception:
                logger.error("[recorder] held broadcast cleanup failed for %s", ch, exc_info=True)
        for ch, tg_hold in list(self._telegram_held.items()):
            # The same teardown for held Telegram calls: an open call
            # shows as live on its channel, so none may survive shutdown.
            try:
                end_task = tg_hold.get("end_task")
                if end_task is not None:
                    end_task.cancel()
                self._telegram_held.pop(ch, None)
                await self._end_telegram_stream(ch, tg_hold.get("telegram_info"))
            except asyncio.CancelledError as e:
                cancelled = e
                logger.warning(
                    "[recorder] teardown of held Telegram call %s was interrupted; finishing the rest first", ch
                )
            except Exception:
                logger.error("[recorder] held Telegram call cleanup failed for %s", ch, exc_info=True)
        self._reserved_channels.clear()
        # A finalizer can start another one, so drain until the set stays
        # empty. A single snapshot would drop those tasks unawaited. A
        # cancellation of this drain lands inside the await, so defer it like
        # the loops above: the finalizers finish first and the caller still
        # sees the cancellation.
        try:
            while self._bg_tasks:
                await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        except asyncio.CancelledError as e:
            cancelled = e
            logger.warning("[recorder] background drain was interrupted; finishing the rest first")
            while self._bg_tasks:
                await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        if cancelled is not None:
            raise cancelled

    def _spawn_bg(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        """Run a finalize coroutine in the background, with a held reference.

        The event loop keeps only a weak reference, so a bare task can be
        garbage-collected in flight and its exception never retrieved. The
        set holds the task, close() drains it, and the done callback below
        logs a failure.
        """
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_done)
        return task

    def _bg_done(self, task: asyncio.Task[Any]) -> None:
        """Release a finished background task, and log its failure.

        The discard alone leaves a failing finalizer (a malformed
        youtube_info, a disk error) visible only as "Task exception was
        never retrieved".
        """
        self._bg_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("[recorder] background finalize failed: %s", exc, exc_info=exc)

    def _track(self, channel: str, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        task.add_done_callback(lambda t: self._on_task_finished(channel, t))
        return task

    def _on_task_finished(self, channel: str, task: asyncio.Task[Any]) -> None:
        """Note a finished capture task, and release its entry when it was the last one.

        A done callback runs on the loop thread, outside the per-channel lock.
        The teardown below mutates the entry, so it must not interleave with
        an await inside the start/stop/abort critical section: that leaves a
        stale True return, a lost file_info, or a second watchdog. Scheduling
        it as a finalizer lets it wait for the same lock instead.
        """
        if task.cancelled():
            return
        self._spawn_bg(self._finish_task(channel, task, task.exception()))

    async def _finish_task(self, channel: str, task: asyncio.Task[Any], exc: BaseException | None) -> None:
        async with self._lock_for(channel):
            entry = self._recordings.get(channel)
            if entry is None or task not in entry.get("tasks", []):
                # An end path that took the entry already released it, or this
                # task belongs to an older capture.
                return
            entry["tasks"].remove(task)
            if exc is not None:
                logger.error("[recorder] [%s] Recording task failed: %s", channel, exc)
                entry["failed"] = True
            else:
                # A clean stream end (for example, the HLS feed stalls and streamlink
                # closes it) must also release the entry once all tasks finish.
                # Otherwise the monitor sees the channel as recording and never
                # restarts, and the broadcast lingers until YouTube auto-ends it.
                logger.info("[recorder] [%s] Recording task ended", channel)
            if entry["tasks"]:
                return  # other recording tasks (for example the disk fallback) still running
            clean = not entry.get("failed")
            if clean:
                # Stamp before finalize. The remux and thumbnail below take
                # seconds on large files, and the monitor tick runs during
                # that window. Without the early stamp it sees no recording
                # and no clean end, restarts a dead feed, and alerts.
                self._ended_clean[channel] = time.monotonic()
            self._recordings.pop(channel, None)  # Cancel the watchdog here too, like the stop and abort paths. It
            # only stops once it sees no entry for the channel, and a restart
            # inside that window would leave a second, untracked watchdog
            # behind.
            wd = entry.pop("watchdog", None)
            if wd is not None:
                wd.cancel()
            await self._finalize_entry(channel, entry, entry.pop("chat_recorder", None))
            if entry.get("mode") in ("youtube", "both"):
                self._note_youtube_end(channel, entry)
            if clean:
                # Remember the finalized filepath with the clean stamp. The
                # remux above can rename .ts to .mp4, so only the path read
                # here names the file the monitor hook must upload. A later
                # offline event finds no live entry (stop() answers None),
                # and without this the auto-upload never fires on the common
                # feed-ended-first path.
                final = entry.get("filepath")
                if isinstance(final, str) and final:
                    self._ended_clean_path[channel] = final

    def ended_clean(self, channel: str) -> bool:
        """True when the channel's last recording ended cleanly and recently."""
        ts = self._ended_clean.get(channel)
        if ts is None:
            return False
        if time.monotonic() - ts >= _ENDED_CLEAN_GRACE_S:
            self._ended_clean.pop(channel, None)
            self._ended_clean_path.pop(channel, None)
            return False
        return True

    def pop_ended_clean_path(self, channel: str) -> str | None:
        """Final filepath of the channel's clean end, once. None when absent.

        The monitor consumes this after an offline event finds no live
        entry: the feed ended on its own and the entry is already gone.
        Each path hands out once, so a later stop cannot re-upload it.
        """
        return self._ended_clean_path.pop(channel, None)

    async def _abort(self, channel: str, reason: str) -> None:
        # The disk-cap watchdog calls this from outside any per-channel lock.
        # Taking the lock here serializes the _recordings mutation with
        # stop()/start() for the same channel.
        async with self._lock_for(channel):
            await self._abort_unlocked(channel, reason)

    async def _abort_unlocked(self, channel: str, reason: str) -> None:
        # Pop first. A stale abort (the entry already went away through
        # _on_task_finished or an earlier abort) must not alert the operator.
        entry = self._recordings.pop(channel, None)
        if entry is None:
            return
        logger.warning("[recorder] [%s] Stopping recording: %s", channel, reason)
        if self._notifier:
            try:
                await self._notifier.notify(f"\u26d4 Stopped recording {channel}: {reason}")
            except Exception:
                logger.error("[recorder] stop notification failed for %s", channel, exc_info=True)
        wd = entry.pop("watchdog", None)
        if wd:
            wd.cancel()
        for task in entry.get("tasks", []):
            task.cancel()
        # The watchdog calls _abort from inside its own task. Gathering that
        # task after self-cancelling it makes Task.cancel recurse through a
        # Task<->GatheringFuture cycle (RecursionError). Await everything else.
        me = asyncio.current_task()
        gathered = list(entry.get("tasks", []))
        if wd is not None and wd is not me:
            gathered.append(wd)
        if gathered:
            await asyncio.gather(*gathered, return_exceptions=True)

        chat_recorder = entry.pop("chat_recorder", None)
        await self._finalize_entry(channel, entry, chat_recorder)

    async def _finalize_entry(
        self, channel: str, entry: Recording, chat_recorder: ChatRecorder | None, *, finish_media: bool = True
    ) -> None:
        """Finalize the chat capture, the broadcast, and the held state."""
        # Read the chat paths before the finalizers run: they close the
        # writers and may drop the state that holds them.
        chat_path = getattr(chat_recorder, "chat_path", None) if chat_recorder else None
        kick_state = entry.get("kick_chat")
        kick_chat_path = kick_state.get("path") if kick_state else None
        if chat_recorder:
            # _finalize_chat releases the writer's paths. Stopping the capture
            # directly would leave its chat file protected from the archive
            # passes for the rest of the process.
            await self._finalize_chat(channel, chat_recorder)
        await self._finalize_kick_chat(entry)
        youtube_info = entry.get("youtube_info")
        if youtube_info:
            await self._release_broadcast(channel, youtube_info, entry)
        telegram_info = entry.get("telegram_info")
        if telegram_info:
            held = await self._release_telegram_call(channel, telegram_info, entry)
            # The chat file is final now. A discarded kick file (no
            # messages) simply does not exist, so the exists check is
            # the gate for both platforms.
            for path in (chat_path, kick_chat_path):
                if path and os.path.exists(path):
                    await self._post_chat_log_file(channel, entry, path)
                    break
            if not held:
                # A held call is still recording on the server. Its
                # forward waits for the hold to end the call.
                self._schedule_recording_forward(channel, entry, telegram_info)
        if not finish_media:
            return
        await self._remux_finished_file(entry)
        await self._thumbnail_finished_file(entry)

    async def _remux_finished_file(self, entry: Recording) -> None:
        """Stream-copy a finished .ts capture to .mp4 and point the entry at it."""
        filepath = entry.get("filepath")
        if not filepath or not str(filepath).lower().endswith(".ts"):
            return
        if not ffmpeg_available():
            logger.warning("[recorder] ffmpeg missing, keeping %s as .ts", filepath)
            return
        try:
            workdir = self._config.workdir
        except RuntimeError:
            workdir = None
        target = await remux_ts_to_mp4_async(filepath, workdir)
        if target is not None:
            entry["filepath"] = str(target)

    async def _thumbnail_finished_file(self, entry: Recording) -> None:
        """Cache one thumbnail frame of the finished capture, best effort."""
        filepath = entry.get("filepath")
        if not filepath:
            return
        dest = disk.thumbnail_path(self._config, Path(filepath))
        if dest is None or dest.exists():
            return
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, capture_thumbnail, filepath, dest)

    async def repair_pending_remuxes(self) -> tuple[int, int]:
        """Remux captures whose stop-time remux died with the process.

        Shutdown skips the remux, and a kill lands mid-file, so the boot
        pass finishes that work with no deadline. Live captures stay out:
        each source is checked against the active set right before its
        remux. Returns (recovered, failed). A skipped live capture counts
        as neither: it is not recovered, and nothing failed.
        """
        try:
            workdir: Path | None = self._config.workdir
        except RuntimeError:
            workdir = None
        loop = asyncio.get_running_loop()
        base = disk.resolve_recording_dir(self._config)
        pending = await loop.run_in_executor(None, find_pending_remuxes, base, workdir)
        ok = 0
        failed = 0
        for src in pending:
            if os.path.realpath(src) in self._active_paths():
                continue
            if await remux_ts_to_mp4_async(src, workdir) is not None:
                ok += 1
            else:
                failed += 1
        disk.invalidate_snapshot()
        return (ok, failed)

    def is_recording(self, channel: str) -> bool:
        return channel in self._recordings

    def active_channels(self) -> list[str]:
        """Names of channels currently being recorded, sorted."""
        return sorted(self._recordings)

    def recording_settings(self) -> dict[str, dict[str, Any]]:
        """Per active channel: settings that the in-flight recording uses.

        Output mode and preferred quality come from snapshots taken at
        recording start. Chat capture reflects the live state: chat disable
        stops in-flight capture immediately, so only chat enable takes effect
        on later recordings.
        """
        out = {}
        for ch, e in self._recordings.items():
            out[ch] = {
                "output_mode": e.get("mode"),
                "preferred_quality": e.get("quality"),
                "record_chat": "chat_recorder" in e,
                "kick_record_chat": e.get("kick_chat") is not None,
                "youtube_fallback": e.get("youtube_fallback", False),
            }
        return out

    def recording_info(self) -> list[dict[str, Any]]:
        """Per active channel: duration + current file size (approx). Sorted by channel."""
        out = []
        now = time.monotonic()
        for channel in sorted(self._recordings):
            e = self._recordings[channel]
            size_mb = None
            fp = e.get("filepath")
            if fp:
                with suppress(OSError):
                    size_mb = os.path.getsize(fp) / (1024 * 1024)
            out.append(
                {
                    "channel": channel,
                    "mode": e.get("mode"),
                    "duration_s": round(now - e.get("started_at", now)),
                    "size_mb": size_mb,
                }
            )
        return out

    async def _open_feed(self, stream: Any) -> Any:
        """Open the streamlink feed. Raise when it cannot open."""
        return await _open_stream(stream)
