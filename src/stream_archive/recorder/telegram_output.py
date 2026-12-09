"""Telegram live output: feed one capture to a Telegram channel.

The flow mirrors the YouTube output with the YouTube parts removed:
no daily create budget, no split chain, and no status poll. Telegram
ends a live stream when its call ends, and it keeps no archive.

One part matches YouTube: a call can resume after an ingest failure.
The feeder respawns in place first. A capture that still dies leaves
its call held, and the next start feeds the same call instead of a
new one. ``telegram_both`` also writes the disk file in the same read
loop, so the local copy is the archive of that mode.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import Callable, Coroutine
from typing import TYPE_CHECKING, Any

from stream_archive.config import TELEGRAM_MODES, AppConfig, channel_url
from stream_archive.recorder.common import FEED_READ_FAILED, FeedPump, sanitize_metadata_text
from stream_archive.recorder.types import Recording, TelegramHoldState

if TYPE_CHECKING:
    from stream_archive.notifier import Notifier
    from stream_archive.telegram_streamer import TelegramLiveStreamer

logger = logging.getLogger(__name__)

#: Seconds of clean feeding that reset the ingest retry count. A
#: feeder that dies at once is a dead call; a feeder that ran for a
#: minute first hit a new, separate failure.
_RESUME_HEALTHY_S = 60.0


class TelegramOutputMixin:
    _config: AppConfig
    _telegram: TelegramLiveStreamer | None
    _notifier: Notifier | None
    _recordings: dict[str, Recording]
    _telegram_held: dict[str, TelegramHoldState]
    _post_tasks: set[asyncio.Task[Any]]
    # Set by sibling mixins and Recorder (core.py). Exact call shapes so
    # a signature drift fails type checks instead of failing at runtime.
    _track: Callable[[str, Coroutine[Any, Any, Any]], asyncio.Task[Any]]
    _record_disk: Callable[[str, str, Any], Coroutine[Any, Any, None]]
    _open_feed: Callable[[Any], Coroutine[Any, Any, Any]]
    _read_ffmpeg_stderr: Callable[[str, Any], Coroutine[Any, Any, list[str]]]
    _channel_dir: Callable[[str], str]
    _terminate: Callable[..., Coroutine[Any, Any, None]]

    def _require_telegram(self, channel: str) -> TelegramLiveStreamer:
        """Return the Telegram live streamer. Raise when none is configured."""
        telegram = self._telegram
        if telegram is None:
            msg = f"Telegram live streamer is not configured for {channel}"
            raise RuntimeError(msg)
        return telegram

    async def _end_telegram_stream(self, channel: str, telegram_info: dict[str, Any] | None) -> None:
        """End the Telegram live stream of one recording. Never raises."""
        if not telegram_info:
            return
        try:
            await self._require_telegram(channel).end_stream(telegram_info)
        except Exception as e:
            logger.error("[recorder] [telegram] Error ending live stream for %s: %s", channel, e)

    async def _release_telegram_call(self, channel: str, telegram_info: dict[str, Any], entry: Recording) -> bool:
        """End the Telegram call now, or hold it open for a restart.

        Returns True when the call stays held. A hold needs the resume
        feature on and a task that failed on its ingest: a clean source
        end and a stop both close the call at once. A reused call that
        fails again is dead, so it ends here instead of looping.
        """
        ttl = self._config.telegram_live.resume_hold_seconds
        if ttl <= 0 or not entry.get("failed") or not entry.get("telegram_ingest_failed") or entry.get("reused"):
            await self._end_telegram_stream(channel, telegram_info)
            return False
        old = self._telegram_held.pop(channel, None)
        if old is not None:
            # A replaced hold loses its timer, and nothing else still
            # knows its call. End it here, or it stays open on Telegram.
            end_task = old.get("end_task")
            if end_task is not None:
                end_task.cancel()
            await self._end_telegram_stream(channel, old["telegram_info"])
        started_at = entry.get("started_at")
        fed_seconds = float(entry.get("prior_fed_seconds") or 0)
        if isinstance(started_at, int | float):
            fed_seconds += max(0.0, time.monotonic() - started_at)
        hold: TelegramHoldState = {
            "telegram_info": telegram_info,
            "end_task": None,
            "fed_seconds": fed_seconds,
            "title": entry.get("title"),
        }
        self._telegram_held[channel] = hold
        hold["end_task"] = asyncio.create_task(self._telegram_hold_then_end(channel, ttl, hold))
        logger.info(
            "[recorder] [telegram] %s call %s held for %.0fs (streamer may return)",
            channel,
            telegram_info.get("call_id"),
            ttl,
        )
        return True

    async def _telegram_hold_then_end(self, channel: str, ttl: float, hold: TelegramHoldState) -> None:
        """End a held call when its time runs out, and forward its recording.

        This task ends its own call. A cancellation only drops the
        hold: the canceller took the hold over (reuse), or it ends the
        call itself (close).
        """
        try:
            await asyncio.sleep(ttl)
        except asyncio.CancelledError:
            if self._telegram_held.get(channel) is hold:
                # Nobody took the hold over, so drop it: the next start
                # must not reuse a call that no task watches any more.
                self._telegram_held.pop(channel, None)
            raise
        if self._telegram_held.get(channel) is not hold:
            return  # a new stream consumed the hold while we slept
        self._telegram_held.pop(channel, None)
        await self._end_telegram_stream(channel, hold["telegram_info"])
        self._forward_held_recording(channel, hold)

    def _forward_held_recording(self, channel: str, hold: TelegramHoldState) -> None:
        """Start the recording forward for a held call that just ended.

        The last segment finalized when the hold began, so no entry
        remains to schedule the forward. The hold carries what the
        forward needs: the baseline id inside telegram_info, and the
        seconds fed across all segments as the expected length.
        """
        live = self._config.telegram_live
        if not (live.record and live.forward_recording):
            return
        baseline = hold["telegram_info"].get("record_baseline_id")
        if not isinstance(baseline, int) or self._telegram is None:
            return
        entry: Recording = {"title": hold.get("title")}
        task = asyncio.create_task(self._forward_recording(channel, entry, baseline, hold["fed_seconds"], time.time()))
        self._post_tasks.add(task)
        task.add_done_callback(self._post_tasks.discard)

    async def _post_chat_log_file(self, channel: str, entry: Recording, chat_path: str) -> None:
        """Post the finished chat log to the Telegram channel. Never raises.

        Runs at finalize, after the chat writer closed the file. Only
        recordings that actually restreamed to Telegram qualify: the
        caller passes the entry after its telegram_info was used to end
        the stream.
        """
        if not self._config.telegram_live.post_chat_log:
            return
        if entry.get("mode") not in TELEGRAM_MODES:
            return
        telegram = self._telegram
        if telegram is None:
            return
        caption = f"Chat log: {sanitize_metadata_text(entry.get('title') or 'Unknown')}"
        try:
            await telegram.post_chat_log(channel, chat_path, caption)
        except Exception:
            logger.error("[recorder] [telegram] Chat log post failed for %s", channel, exc_info=True)

    def _schedule_recording_forward(self, channel: str, entry: Recording, telegram_info: dict[str, Any]) -> None:
        """Start the background recording forward for a finished restream.

        The server-side recording lands in Saved Messages some time
        after the stream ends, so finalize cannot wait for it. The
        task polls there and forwards the file to the channel.
        """
        live = self._config.telegram_live
        if not (live.record and live.forward_recording):
            return
        baseline = telegram_info.get("record_baseline_id")
        if not isinstance(baseline, int) or self._telegram is None:
            return
        # The segment length and the end time are the only signals
        # that can tie a Saved Messages file to this stream: the
        # streamer matches the recording against both. A resumed call
        # adds its earlier segments: the server recording covers the
        # whole call, so the expected length must too.
        started_at = entry.get("started_at")
        duration_s = time.monotonic() - started_at if isinstance(started_at, int | float) else None
        if duration_s is not None:
            duration_s += float(entry.get("prior_fed_seconds") or 0)
        task = asyncio.create_task(self._forward_recording(channel, entry, baseline, duration_s, time.time()))
        self._post_tasks.add(task)
        task.add_done_callback(self._post_tasks.discard)

    async def _forward_recording(
        self, channel: str, entry: Recording, baseline_id: int, duration_s: float | None, ended_at: float
    ) -> None:
        """Forward the recording, then tell the operator its link. Never raises."""
        telegram = self._telegram
        if telegram is None:
            return
        try:
            result = await telegram.forward_recording(
                channel, baseline_id, expected_duration_s=duration_s, ended_at=ended_at
            )
        except Exception:
            logger.error("[recorder] [telegram] Recording forward failed for %s", channel, exc_info=True)
            return
        if result is None:
            return
        if self._notifier is None:
            return
        lines = [
            f"\U0001f4f9 Telegram recording archived for {channel}.",
            f"Stream: {sanitize_metadata_text(entry.get('title') or 'Unknown')}",
            f"Recording: {result.get('telegram_url')}",
        ]
        try:
            await self._notifier.notify("\n".join(lines))
        except Exception:
            logger.error("[recorder] recording-archive notification failed for %s", channel, exc_info=True)

    async def _stream_telegram(
        self,
        channel: str,
        author: str,
        title: str,
        game: str,
        stream: Any,
        filepath: str | None,
        notify: bool = True,
        telegram_notify: bool = True,
    ) -> None:
        entry = self._recordings.get(channel)
        if entry is None:
            return
        held = self._telegram_held.pop(channel, None)
        if held is not None:
            # Feed the held call again: no new call, no second record
            # toggle, and the first segment's baseline id stays, so the
            # one server recording still matches at the end.
            end_task = held.get("end_task")
            if end_task is not None:
                end_task.cancel()
            telegram_info = held["telegram_info"]
            entry["reused"] = True
            entry["prior_fed_seconds"] = held["fed_seconds"]
            logger.info("[recorder] [telegram] %s reusing held call %s", channel, telegram_info.get("call_id"))
        else:
            try:
                telegram_info = await self._require_telegram(channel).create_stream(author, title, channel, game)
            except Exception as e:
                logger.error("[recorder] [telegram] Failed to start live stream for %s: %s", channel, e)
                entry = self._recordings.get(channel)
                if filepath is not None and entry is not None:
                    # telegram_both keeps a local copy: fall back to a plain
                    # disk recording, like the YouTube rate-limit path.
                    logger.info("[recorder] Telegram start failed - falling back to disk recording for %s", channel)
                    disk_task = self._track(channel, self._record_disk(channel, filepath, stream))
                    entry["tasks"].append(disk_task)
                    if self._notifier and notify:
                        try:
                            await self._notifier.notify(
                                f"\u26a0\ufe0f Telegram live start failed for {channel}: {e}. Recording to disk instead."
                            )
                            await self._notifier.notify_live(channel, title, game, channel_url(channel))
                        except Exception:
                            logger.error("[recorder] live notification failed for %s", channel, exc_info=True)
                    return
                raise
            entry = self._recordings.get(channel)
            if entry is None:
                # The recording vanished while the live stream was created,
                # so nothing can feed it. End it here.
                await self._end_telegram_stream(channel, telegram_info)
                return
        entry["telegram_info"] = telegram_info
        if self._notifier and telegram_notify:
            try:
                await self._notifier.notify_live(
                    channel, title, game, channel_url(channel), telegram_url=telegram_info["telegram_url"]
                )
            except Exception:
                logger.error("[recorder] live notification failed for %s", channel, exc_info=True)
        await self._capture_and_send(channel, title, stream, filepath)

    async def _capture_and_send(
        self,
        channel: str,
        title: str | None,
        stream: Any,
        filepath: str | None,
    ) -> None:
        """Copy the source into the disk file and the Telegram ingest.

        A dead feeder respawns against the same call while the resume
        retry budget lasts: the chunk that failed is lost, so the live
        stream has a gap of seconds, but the call and its recording go
        on. Past the budget a broken ingest drops the feeder: with a
        disk file the copy goes on to the end, without one the capture
        fails. A clean source EOF ends the capture normally.
        """
        try:
            fd = await self._open_feed(stream)
        except Exception as e:
            logger.error("[recorder] [telegram] %s stream open failed: %s", channel, e)
            msg = f"[telegram] {channel} stream interrupted"
            raise RuntimeError(msg) from e

        loop = asyncio.get_running_loop()
        live = self._config.telegram_live
        resume = live.resume_hold_seconds > 0
        file_handle: Any = None
        feeder: Any = None
        # One stderr drain for each feeder, paired with the feeder it reads.
        stderr_drains: list[tuple[Any, asyncio.Task[Any]]] = []
        ingest_error: str | None = None
        clean = False
        failures = 0
        stretch_start = time.monotonic()
        try:
            if filepath:
                os.makedirs(os.path.dirname(filepath), exist_ok=True)
                file_handle = open(filepath, "wb")  # noqa: SIM115 - closed in the finally below
            entry = self._recordings.get(channel)
            if entry is None:
                return
            feeder = await self._spawn_telegram_feeder(channel, entry.get("telegram_info"))
            if feeder is None:
                msg = f"[telegram] {channel} ffmpeg could not start"
                raise RuntimeError(msg)
            stderr_drains.append((feeder, asyncio.create_task(self._read_ffmpeg_stderr(channel, feeder))))
            # One reader thread reads the source and writes the disk
            # file. See FeedPump: a blocked read must not hold a shared
            # default executor worker.
            pump = FeedPump(fd, file_handle, channel=channel, tag="[telegram]")
            pump.start()
            # Audio mode for respawns. A copy feeder that dies at once
            # on a source with no AAC track switches every later feeder
            # to encoded audio.
            spawn_audio_mode: str | None = None
            fallback_tried = False
            try:
                while True:
                    if feeder is None and ingest_error is not None:
                        # The feeder died on an earlier chunk. A copy
                        # feeder that dies at once first retries once
                        # with encoded audio on the same ingest, inside
                        # the resume budget. Then respawn it while the
                        # budget lasts. Without resume, or past the
                        # budget, a telegram-only capture ends here; a
                        # disk copy goes on without the feeder.
                        if (
                            not fallback_tried
                            and live.audio_mode == "copy"
                            and (not resume or failures <= live.resume_max_retries)
                            and (entry.get("telegram_info") or {}).get("rtmp_url")
                        ):
                            fallback_tried = True
                            spawn_audio_mode = "encode"
                            feeder = await self._spawn_telegram_feeder(
                                channel, entry.get("telegram_info"), audio_mode=spawn_audio_mode
                            )
                            if feeder is None:
                                failures += 1
                                continue
                            stderr_drains.append(
                                (feeder, asyncio.create_task(self._read_ffmpeg_stderr(channel, feeder)))
                            )
                            stretch_start = time.monotonic()
                            ingest_error = None
                            logger.warning("[recorder] [telegram] %s retrying the ingest with encoded audio", channel)
                        elif not resume or failures > live.resume_max_retries:
                            if file_handle is None:
                                break
                        else:
                            await asyncio.sleep(live.resume_retry_delay_seconds)
                            feeder = await self._spawn_telegram_feeder(
                                channel, entry.get("telegram_info"), audio_mode=spawn_audio_mode
                            )
                            if feeder is None:
                                failures += 1
                                continue
                            stderr_drains.append(
                                (feeder, asyncio.create_task(self._read_ffmpeg_stderr(channel, feeder)))
                            )
                            stretch_start = time.monotonic()
                            logger.info("[recorder] [telegram] %s feeder respawned after an ingest failure", channel)
                    item = await pump.get()
                    if item is None:
                        clean = True
                        break
                    if item is FEED_READ_FAILED:
                        break
                    data = item
                    if feeder is not None:
                        stdin = getattr(feeder, "stdin", None)
                        if stdin is None:
                            ingest_error = "Telegram ingest closed"
                            failures += 1
                            await self._terminate(feeder)
                            feeder = None
                        else:
                            try:
                                stdin.write(data)
                                await stdin.drain()
                            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as e:
                                ingest_error = f"Telegram ingest failed: {e}"
                                logger.warning("[recorder] [telegram] %s %s", channel, ingest_error)
                                failures += 1
                                await self._terminate(feeder)
                                feeder = None
                            except Exception as e:
                                ingest_error = f"Telegram ingest failed: {e}"
                                logger.error("[recorder] [telegram] %s %s", channel, ingest_error)
                                failures += 1
                                await self._terminate(feeder)
                                feeder = None
                            else:
                                if failures and time.monotonic() - stretch_start >= _RESUME_HEALTHY_S:
                                    failures = 0
                    if feeder is None and file_handle is None and ingest_error is None:
                        break
            finally:
                pump.stop()
        finally:
            # Terminate before the drain gather: the drain ends at
            # feeder exit, and the feeder waits for its stdin EOF.
            # Gathering first can hang until the caller cancels.
            if feeder is not None:
                await self._terminate(feeder)
            for _proc, drain in stderr_drains:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.gather(drain, return_exceptions=True)
            if file_handle is not None:
                with contextlib.suppress(Exception):
                    await loop.run_in_executor(None, file_handle.close)
            with contextlib.suppress(Exception):
                await loop.run_in_executor(None, fd.close)
            logger.info("[recorder] [telegram] %s ffmpeg stopped", channel)

        if ingest_error is not None and feeder is None:
            # The ingest is still down at the end. A feeder that came
            # back and fed to a clean end needs no failure notice.
            await self._notify_telegram_failure(channel, title, ingest_error, filepath is not None)
        if not clean:
            if ingest_error is not None:
                # The finish path reads this stamp: the capture died on
                # its ingest, so the call is a hold candidate.
                entry = self._recordings.get(channel)
                if entry is not None:
                    entry["telegram_ingest_failed"] = True
            msg = f"[telegram] {channel} stream interrupted"
            raise RuntimeError(msg)

    async def _spawn_telegram_feeder(
        self, channel: str, telegram_info: dict[str, Any] | None, audio_mode: str | None = None
    ) -> Any:
        """Start the ffmpeg that feeds one Telegram ingest. None when it cannot start.

        Copy mode sends the source audio track unchanged. It needs no
        audio encoder, so each restream costs demux and mux work only.
        Encode mode re-encodes the audio to AAC 160k.
        """
        rtmp_url = (telegram_info or {}).get("rtmp_url")
        if not rtmp_url:
            return None
        mode = audio_mode or self._config.telegram_live.audio_mode
        audio_args = ["-c:a", "copy"] if mode == "copy" else ["-c:a", "aac", "-b:a", "160k"]
        ffmpeg_cmd = [
            "ffmpeg",
            "-loglevel",
            "warning",
            "-fflags",
            "+genpts+igndts",
            "-re",
            "-i",
            "pipe:0",
            "-c:v",
            "copy",
            *audio_args,
            "-max_muxing_queue_size",
            "1024",
            "-f",
            "flv",
            "-flvflags",
            "no_duration_filesize",
            rtmp_url,
        ]
        logger.info("[recorder] [telegram] Starting ffmpeg for %s", channel)
        try:
            return await asyncio.create_subprocess_exec(
                *ffmpeg_cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
        except Exception as e:
            logger.error("[recorder] [telegram] ffmpeg spawn failed for %s: %s", channel, e)
            return None

    async def _notify_telegram_failure(self, channel: str, title: str | None, reason: str, has_disk: bool) -> None:
        """Tell the operator that the Telegram restream died. Never raises."""
        if self._notifier is None:
            return
        lines = [
            f"\u26a0\ufe0f Telegram restream failed for {channel}.",
            f"Stream: {sanitize_metadata_text(title or 'Unknown')}",
            f"Source: {channel_url(channel)}",
            f"Cause: {sanitize_metadata_text(reason)}",
        ]
        if has_disk:
            lines.append("The disk recording continues.")
        else:
            lines.append("There is no local backup in telegram mode.")
        try:
            await self._notifier.notify("\n".join(lines))
        except Exception:
            logger.error("[recorder] telegram-failure notification failed for %s", channel, exc_info=True)

    def telegram_active_count(self) -> int:
        """Active recordings whose mode uses a Telegram restream (for the uplink cap)."""
        return sum(1 for e in self._recordings.values() if e.get("mode") in ("telegram", "telegram_both"))
