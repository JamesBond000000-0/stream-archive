from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any

import httpx

from stream_archive import disk
from stream_archive.config import (
    NICO_PREFIX,
    TWITCH_PREFIX,
    AppConfig,
    apply_config_change,
    bare_name,
    category_allowed,
    is_kick_channel,
    is_nico_channel,
    is_nico_program_channel,
    rename_channel_key,
)
from stream_archive.health import clear_degraded, set_degraded
from stream_archive.http_client import error_text

if TYPE_CHECKING:
    from stream_archive.kick_api import KickAPI
    from stream_archive.nico_api import NicoAPI
    from stream_archive.notifier import Notifier
    from stream_archive.recorder import Recorder
    from stream_archive.twitch_api import TwitchAPI

logger = logging.getLogger(__name__)

FAILURE_NOTIFY_INTERVAL = 1800
DISK_NOTIFY_INTERVAL = 1800

#: Deadline for one channel's start or stop step inside a poll pass.
#: The pass walks the channels one by one, and a start can hang in
#: stream resolution or in a Telegram call. Without a deadline one
#: hung channel stalls the whole pass: later channels never run, and
#: their dead recordings never restart.
SUPERVISION_TIMEOUT_S = 240.0

#: Free archive space below which no recording starts, in GiB. The disk cap
#: bounds the archive; this floor bounds the filesystem, so a full disk
#: fails as "blocked" instead of a crash-and-restart loop.
MIN_FREE_GB = 1.0

#: Token endpoints. A 400/401/403 here means the id or secret died. The
#: Kick edge also emits transient 400/403 waves on API calls for valid
#: tokens (see kick_api), so those statuses only count there on a 401.
TWITCH_TOKEN_URL = "https://id.twitch.tv/oauth2/token"
KICK_TOKEN_URL = "https://id.kick.com/oauth/token"


class Monitor:
    def __init__(self, recorder: Recorder, notifier: Notifier, on_stopped: Any = None) -> None:
        self.recorder: Recorder = recorder
        self.notifier: Notifier = notifier
        #: Called with (channel, filepath) after a recording stops cleanly.
        #: The scheduler sets it to start per-channel YouTube auto-uploads.
        self.on_stopped: Any = on_stopped
        #: Called with (old, new) after a Twitch channel key moved to a
        #: new login. The scheduler sets it to re-key the EventSub maps.
        self.on_renamed: Any = None
        self._live_channels: set[str] = set()
        self._last_failure_notify: dict[str, float] = {}
        self._last_disk_notify: dict[str, float] = {}  # blocked-start alerts, per channel
        self._locks: dict[str, asyncio.Lock] = {}
        self._warned_unknown_kick: set[str] = set()
        self._warned_unknown_twitch: set[str] = set()
        self._warned_unknown_nico: set[str] = set()
        self._rename_deferred: set[str] = set()
        self._id_store_failed = False
        self._program_drop_failed = False
        self._kick_api_error_logged = False
        self._nico_api_error_logged = False
        self._twitch_auth_alerted = False
        self._kick_auth_alerted = False

    def _lock_for(self, channel: str) -> asyncio.Lock:
        return self._locks.setdefault(channel, asyncio.Lock())

    async def _supervise(self, channel: str, step: Coroutine[Any, Any, None]) -> None:
        """Run one channel's start or stop step under the pass deadline.

        A timeout drops the step for this pass only. The next pass
        retries the channel, and the other channels in this pass
        still run.
        """
        try:
            async with asyncio.timeout(SUPERVISION_TIMEOUT_S):
                await step
        except TimeoutError:
            logger.warning(
                "[monitor] %s step timed out after %gs, skipping it for this pass",
                channel,
                SUPERVISION_TIMEOUT_S,
            )

    async def check_channels(
        self, twitch_api: TwitchAPI, kick_api: KickAPI, config: AppConfig, nico_api: NicoAPI | None = None
    ) -> None:
        # Policy asymmetry. Unknown Twitch users are skipped with a
        # warning (fail-open). Unknown Kick slugs count as offline
        # (fail-closed). Keep the difference.
        twitch_channels = [c for c in config.channels if not is_kick_channel(c) and not is_nico_channel(c)]
        if not twitch_channels:
            self._clear_twitch_auth()
        else:
            twitch_ok = True
            user_ids: dict[str, str] = {}
            current_logins: dict[str, str] = {}
            try:
                user_ids, current_logins, twitch_channels = await self._resolve_twitch_identities(
                    twitch_api, config, twitch_channels
                )
            except (httpx.HTTPError, TimeoutError, ValueError, KeyError) as e:
                logger.error("[monitor] Twitch identity resolve failed: %s", error_text(e))
                await self._note_twitch_error(e)
                twitch_ok = False
            if not user_ids:
                logger.warning("[monitor] Failed to resolve user IDs")
            else:
                # If get_live_streams fails, treat the result as unknown, not
                # empty. Otherwise the sweep below stops every live recording
                # during an API outage. Leave streams unset and skip both loops.
                streams: dict[str, Any] | None = None
                try:
                    streams = await twitch_api.get_live_streams(user_ids)
                except (httpx.HTTPError, TimeoutError, ValueError, KeyError) as e:
                    logger.error("[monitor] get_live_streams failed: %s", error_text(e))
                    await self._note_twitch_error(e)
                    twitch_ok = False

                if streams is not None:
                    user_to_channel = {v: k for k, v in user_ids.items()}

                    for user_id, stream in sorted(streams.items(), key=lambda kv: user_to_channel.get(kv[0], "")):
                        channel = user_to_channel.get(user_id)
                        if channel is None:
                            # Fail-open. The stream may resolve next tick.
                            logger.warning("[monitor] Got stream for unknown user %s, skipping", user_id)
                            continue
                        game = stream.get("game_name")
                        if not category_allowed(config, channel, game):
                            logger.info("[monitor] %s live in category %r, not in filter - skipping", channel, game)
                            if channel in self._live_channels:
                                await self._supervise(channel, self._ensure_stopped(channel, config))
                            continue
                        await self._supervise(
                            channel,
                            self._ensure_recording(
                                channel,
                                stream.get("title"),
                                game,
                                user_id,
                                config,
                                login=stream.get("user_login") or current_logins.get(channel),
                            ),
                        )

                    for channel in twitch_channels:
                        uid = user_ids.get(channel)
                        if channel in self._live_channels and uid not in streams:
                            if not uid:
                                logger.warning("[monitor] stream without user_id, skipping stop")
                                continue
                            await self._supervise(channel, self._ensure_stopped(channel, config))

            if twitch_ok:
                self._clear_twitch_auth()
        kick_channels = [c for c in config.channels if is_kick_channel(c)]
        if not kick_channels:
            self._clear_kick_auth()
        else:
            try:
                statuses = await kick_api.get_channel_statuses([bare_name(c) for c in kick_channels])
            except Exception as e:
                # Log one error per failure episode. The loop retries every
                # interval, so an error per cycle is only noise.
                await self._note_kick_error(e)
                if not self._kick_api_error_logged:
                    self._kick_api_error_logged = True
                    logger.error("[monitor] kick get_channel_statuses failed: %s", e)
                else:
                    logger.debug("[monitor] kick get_channel_statuses still failing: %s", e)
            else:
                self._kick_api_error_logged = False
                self._clear_kick_auth()
                for ch in kick_channels:
                    bare = bare_name(ch)
                    status = statuses.get(bare)
                    if status is None:
                        # Fail-closed. An unknown slug counts as offline.
                        if bare not in self._warned_unknown_kick:
                            self._warned_unknown_kick.add(bare)
                            logger.warning("[monitor] kick channel not found: %s", ch)
                            logger.warning("[monitor] fail-closed policy: unknown kick slug counts as offline: %s", ch)
                        if ch in self._live_channels:
                            await self._supervise(ch, self._ensure_stopped(ch, config))
                    elif status.get("is_live"):
                        # Fail-closed. A payload without is_live counts as offline.
                        game = status.get("game")
                        if not category_allowed(config, ch, game):
                            logger.info("[monitor] %s live in category %r, not in filter - skipping", ch, game)
                            if ch in self._live_channels:
                                await self._supervise(ch, self._ensure_stopped(ch, config))
                            continue
                        await self._supervise(ch, self._ensure_recording(ch, status.get("title"), game, None, config))
                    elif ch in self._live_channels:
                        await self._supervise(ch, self._ensure_stopped(ch, config))
        nico_channels = [c for c in config.channels if is_nico_channel(c)]
        if nico_channels and nico_api is not None and config.nico.enabled:
            # A program channel names one program, not a broadcaster.
            # The broadcaster lookup cannot read it, so it polls apart.
            program_channels = [c for c in nico_channels if is_nico_program_channel(c)]
            broadcaster_channels = [c for c in nico_channels if not is_nico_program_channel(c)]
            if broadcaster_channels:
                await self._check_nico_broadcasters(broadcaster_channels, nico_api, config)
            for ch in program_channels:
                await self._check_nico_program(ch, nico_api, config)

    async def _check_nico_broadcasters(self, channels: list[str], nico_api: NicoAPI, config: AppConfig) -> None:
        """One poll pass over the Nico broadcaster channels."""
        transport_failed: set[str] = set()
        try:
            statuses = await nico_api.get_channel_statuses([bare_name(c) for c in channels])
            transport_failed = nico_api.transport_failed_ids
        except Exception as e:
            # Log one error per failure episode, like the Kick branch.
            if not self._nico_api_error_logged:
                self._nico_api_error_logged = True
                logger.error("[monitor] nico get_channel_statuses failed: %s", error_text(e))
            else:
                logger.debug("[monitor] nico get_channel_statuses still failing: %s", error_text(e))
        else:
            self._nico_api_error_logged = False
            for ch in channels:
                bare = bare_name(ch)
                status = statuses.get(bare)
                if status is None and bare in transport_failed:
                    # No answer at all proves nothing about the channel.
                    # Keep any live recording, like the Twitch unknown
                    # path, instead of the fail-closed stop below.
                    continue
                if status is None:
                    # Fail-closed, like Kick. An unreadable page
                    # counts as offline.
                    if bare not in self._warned_unknown_nico:
                        self._warned_unknown_nico.add(bare)
                        logger.warning("[monitor] nico channel not found: %s", ch)
                        logger.warning("[monitor] fail-closed policy: unknown nico id counts as offline: %s", ch)
                    if ch in self._live_channels:
                        await self._supervise(ch, self._ensure_stopped(ch, config))
                elif status.get("is_live"):
                    # Nico reports no category, so the gate reads
                    # None: a channel with a category filter never
                    # starts from a Nico poll.
                    if not category_allowed(config, ch, None):
                        logger.info("[monitor] %s live in category %r, not in filter - skipping", ch, None)
                        if ch in self._live_channels:
                            await self._supervise(ch, self._ensure_stopped(ch, config))
                        continue
                    await self._supervise(ch, self._ensure_recording(ch, status.get("title"), None, None, config))
                elif ch in self._live_channels:
                    await self._supervise(ch, self._ensure_stopped(ch, config))

    async def _check_nico_program(self, channel: str, nico_api: NicoAPI, config: AppConfig) -> None:
        """One poll of a one-time Nico program channel.

        The channel names one program, so the poll reads the program
        page itself. A page that fails to read counts as offline, like
        a broadcaster page. A program that has ended removes the
        channel: its id never goes live again, so the registration
        has done its work.
        """
        bare = bare_name(channel)
        try:
            program = await nico_api.get_program(bare)
        except Exception as e:
            # Log one error per failure episode, like the poll above.
            if not self._nico_api_error_logged:
                self._nico_api_error_logged = True
                logger.error("[monitor] nico get_program failed: %s", error_text(e))
            else:
                logger.debug("[monitor] nico get_program still failing: %s", error_text(e))
            return
        if program is None:
            if bare not in self._warned_unknown_nico:
                self._warned_unknown_nico.add(bare)
                logger.warning("[monitor] nico program not found: %s", channel)
                logger.warning("[monitor] fail-closed policy: unknown nico program counts as offline: %s", channel)
            if channel in self._live_channels:
                await self._supervise(channel, self._ensure_stopped(channel, config))
            return
        self._warned_unknown_nico.discard(bare)
        if program.get("is_live"):
            # The category gate reads None, like the broadcaster poll.
            if not category_allowed(config, channel, None):
                logger.info("[monitor] %s live in category %r, not in filter - skipping", channel, None)
                if channel in self._live_channels:
                    await self._supervise(channel, self._ensure_stopped(channel, config))
                return
            await self._supervise(channel, self._ensure_recording(channel, program.get("title"), None, None, config))
        elif channel in self._live_channels:
            await self._supervise(channel, self._ensure_stopped(channel, config))
        elif program.get("status") == "ENDED":
            await self._drop_nico_program(channel, config)

    async def _drop_nico_program(self, channel: str, config: AppConfig) -> None:
        """Remove a one-time Nico program channel whose program ended.

        The removal writes through the shared config path, like the
        Twitch id store, so a restart does not bring the channel back.
        A failed store keeps the channel, and the next pass retries.
        """

        def mutate(candidate: AppConfig) -> None:
            if channel in candidate.channels:
                candidate.channels.remove(channel)
            candidate.channel_output_modes.pop(channel, None)
            candidate.channel_youtube_hold_seconds.pop(channel, None)
            candidate.channel_youtube_vod_upload.pop(channel, None)
            candidate.channel_telegram_peers.pop(channel, None)
            candidate.channel_telegram_icon_urls.pop(channel, None)
            candidate.channel_preferred_qualities.pop(channel, None)
            candidate.channel_categories.pop(channel, None)
            candidate.channel_twitch_ids.pop(channel, None)

        try:
            apply_config_change(config, mutate)
        except Exception:
            if self._program_drop_failed:
                logger.debug("[monitor] Nico program channel store still failing")
            else:
                self._program_drop_failed = True
                logger.error("[monitor] failed to remove the ended Nico program %s", channel, exc_info=True)
            return
        self._program_drop_failed = False
        self.remove_channel(channel)
        logger.info("[monitor] %s ended; removed the one-time program channel", channel)
        try:
            await self.notifier.notify(
                f"\u2139\ufe0f Nico program {channel} ended. The one-time registration was removed."
            )
        except Exception:
            logger.error("[monitor] program removal notification failed for %s", channel, exc_info=True)

    async def handle_nico_live_start(self, program_id: str, nico_api: NicoAPI, config: AppConfig) -> None:
        """Push entry point: a followed broadcaster started a Nico program.

        The push names the program, not the channel. Resolve the
        program to its broadcaster first. A program that already ended,
        has no broadcaster, or sits on an unmonitored channel starts
        nothing.
        """
        try:
            program = await nico_api.get_program(program_id)
        except Exception:
            logger.error("[monitor] nico program lookup failed for %s", program_id, exc_info=True)
            return
        if program is None or not program.get("is_live"):
            logger.info("[monitor] nico program %s is not live, ignoring the push", program_id)
            return
        bare = program.get("channel")
        if not bare:
            logger.info("[monitor] nico program %s has no broadcaster, ignoring the push", program_id)
            return
        channel = f"{NICO_PREFIX}{bare}"
        if channel not in config.channels:
            logger.info(
                "[monitor] nico program %s is on unmonitored channel %s, ignoring the push", program_id, channel
            )
            return
        if channel in self._live_channels:
            return
        if not category_allowed(config, channel, None):
            logger.info("[monitor] %s live in category %r, not in filter - skipping", channel, None)
            return
        await self._supervise(channel, self._ensure_recording(channel, program.get("title"), None, None, config))

    async def _resolve_twitch_identities(
        self, twitch_api: TwitchAPI, config: AppConfig, channels: list[str]
    ) -> tuple[dict[str, str], dict[str, str], list[str]]:
        """Resolve the Twitch user id and the current login of each channel.

        A channel with a stored id resolves by id, so a login rename
        keeps tracking: the stored key moves to the new login in the
        same pass, unless a recording runs under the old key, which
        defers the move. A channel without a stored id resolves by
        login once, and the id is stored for the next passes.

        Returns (user_ids, current_logins, channels) keyed by the
        channel keys in force after any rename. A stored id that
        Twitch no longer knows (a deleted account) drops the channel
        from both maps, so it neither starts nor stops: fail-open,
        like an unknown login.
        """
        stored = {ch: config.channel_twitch_ids[ch] for ch in channels if ch in config.channel_twitch_ids}
        logins_by_id: dict[str, str] = {}
        if stored:
            logins_by_id = await twitch_api.resolve_user_logins(list(stored.values()))
        ids_by_login: dict[str, str] = {}
        unstored = [ch for ch in channels if ch not in stored]
        if unstored:
            ids_by_login = await twitch_api.resolve_user_ids([bare_name(c) for c in unstored])

        user_ids: dict[str, str] = {}
        current_logins: dict[str, str] = {}
        backfill: dict[str, str] = {}
        renames: dict[str, str] = {}
        for channel in channels:
            stored_id = stored.get(channel)
            if stored_id is None:
                uid = ids_by_login.get(bare_name(channel))
                if uid is not None:
                    user_ids[channel] = uid
                    backfill[channel] = uid
                continue
            login = logins_by_id.get(stored_id)
            if login is None:
                if channel not in self._warned_unknown_twitch:
                    self._warned_unknown_twitch.add(channel)
                    logger.warning(
                        "[monitor] Twitch user id %s of %s not found (account deleted?), skipping",
                        stored_id,
                        channel,
                    )
                continue
            self._warned_unknown_twitch.discard(channel)
            user_ids[channel] = stored_id
            current_logins[channel] = login
            if login == bare_name(channel):
                self._rename_deferred.discard(channel)
                continue
            new_channel = f"{TWITCH_PREFIX}{login}"
            if channel in self._live_channels or self.recorder.is_recording(channel):
                if channel not in self._rename_deferred:
                    self._rename_deferred.add(channel)
                    logger.info(
                        "[monitor] %s renamed to %s (id %s); the key moves after the recording ends",
                        channel,
                        new_channel,
                        stored_id,
                    )
            elif new_channel in config.channels:
                logger.warning(
                    "[monitor] %s renamed to %s, but that name is already monitored; keeping the old key",
                    channel,
                    new_channel,
                )
            else:
                renames[channel] = new_channel

        applied: dict[str, str] = {}
        if backfill or renames:

            def mutate(candidate: AppConfig) -> None:
                for ch, uid in backfill.items():
                    candidate.channel_twitch_ids.setdefault(ch, uid)
                for old, new in renames.items():
                    rename_channel_key(candidate, old, new)

            try:
                apply_config_change(config, mutate)
            except Exception:
                # The in-memory maps of this pass still track by id. The
                # store retries on the next pass, but a broken store logs
                # its traceback once, not every pass.
                if self._id_store_failed:
                    logger.debug("[monitor] Twitch user id store still failing")
                else:
                    self._id_store_failed = True
                    logger.error("[monitor] failed to store Twitch user ids", exc_info=True)
            else:
                self._id_store_failed = False
                applied = renames
                for old, new in renames.items():
                    user_ids[new] = user_ids.pop(old)
                    current_logins[new] = current_logins.pop(old)
                    self._rename_deferred.discard(old)
                    logger.info("[monitor] %s renamed to %s (id %s)", old, new, user_ids[new])
                    if self.on_renamed is not None:
                        try:
                            await self.on_renamed(old, new)
                        except Exception:
                            logger.error("[monitor] rename callback failed for %s", old, exc_info=True)
                    try:
                        await self.notifier.notify(
                            f"\u2139\ufe0f Twitch channel renamed: {old} \u2192 {new}. Tracking continues."
                        )
                    except Exception:
                        logger.error("[monitor] rename notification failed for %s", old, exc_info=True)
        channels = [applied.get(ch, ch) for ch in channels]
        return user_ids, current_logins, channels

    async def handle_online(
        self,
        channel: str,
        title: str | None,
        game: str | None,
        user_id: str | None,
        config: AppConfig,
        login: str | None = None,
    ) -> None:
        """EventSub stream.online entry point."""
        if channel not in config.channels:
            return
        if not category_allowed(config, channel, game):
            logger.info("[monitor] %s live in category %r, not in filter - skipping", channel, game)
            if channel in self._live_channels:
                await self._ensure_stopped(channel, config)
            return
        await self._ensure_recording(channel, title, game, user_id, config, login=login)

    async def handle_offline(self, channel: str, config: AppConfig) -> None:
        """EventSub stream.offline entry point."""
        if channel not in config.channels:
            return
        await self._ensure_stopped(channel, config)

    async def _ensure_recording(
        self,
        channel: str,
        title: str | None,
        game: str | None,
        user_id: str | None,
        config: AppConfig,
        login: str | None = None,
    ) -> None:
        """Start or restart the recording for a live channel."""
        async with self._lock_for(channel):
            already_live = channel in self._live_channels
            if already_live:
                if self.recorder.is_recording(channel):
                    return
                if self.recorder.ended_clean(channel):
                    # The stream ended on its own, and the offline webhook or
                    # API poll has not caught up yet. Restarting now resolves
                    # a dead stream URL every poll cycle until then.
                    logger.debug("[monitor] %s ended cleanly, awaiting offline event", channel)
                    return
                logger.warning("[monitor] %s recording stopped unexpectedly, restarting", channel)
            # Compute the blocked reason and refresh the snapshot here,
            # under the lock. recorder.start() runs outside the lock below
            # because it does network I/O.
            reason = await self._start_blocked_reason(channel, config)
        if reason is not None:
            # The blocked setter alerts on its own. A start-failure alert here
            # would be a second, wrong message and would consume the budget.
            logger.warning("[monitor] %s not started: %s", channel, reason)
            await self._notify_blocked(channel, reason)
            return
        reserve_reason = await self.recorder.reserve_start(channel)
        if reserve_reason is not None:
            logger.warning("[monitor] %s not started: %s", channel, reserve_reason)
            await self._notify_blocked(channel, reserve_reason)
            return
        try:
            ok = await self.recorder.start(channel, title=title, game=game, user_id=user_id, login=login)
        finally:
            self.recorder.release_start(channel)
        removed = False
        stopped_while_starting = False
        start_failed = False
        async with self._lock_for(channel):
            if not ok:
                start_failed = True
            elif channel not in config.channels:
                # The channel was removed while start() ran outside the lock.
                # The remove path saw no recording yet, so this method stops
                # the new recording. Every stop path reads config.channels,
                # so a recording that outlives its channel has no stop path.
                removed = True
            elif already_live and channel not in self._live_channels:
                # The channel stopped or was removed while start() ran
                # outside the lock. The concurrent stop can run before
                # start() registers the entry, so stop the new recording
                # here. Otherwise it runs with no stop path until the
                # channel goes live again.
                stopped_while_starting = True
            else:
                self._live_channels.add(channel)
                self._last_failure_notify.pop(channel, None)
                # A success re-arms both alerts: a later blocked start must
                # notify again instead of staying silent on the old stamp.
                self._last_disk_notify.pop(channel, None)
                if already_live:
                    logger.info("[monitor] %s recording restarted", channel)
                else:
                    logger.info("[monitor] %s is LIVE", channel)
        # The sends below are network I/O, so they run outside the lock.
        if start_failed:
            await self._handle_start_failure(channel)
            return
        if removed:
            logger.warning("[monitor] %s was removed while starting, stopping the recording", channel)
            try:
                await self.recorder.stop(channel)
            except Exception:
                logger.error("[monitor] stop failed for removed channel %s", channel, exc_info=True)
        elif stopped_while_starting:
            logger.info("[monitor] %s stopped while starting, stopping the new recording", channel)
            try:
                await self.recorder.stop(channel)
            except Exception:
                logger.error("[monitor] stop failed for %s after it stopped while starting", channel, exc_info=True)

    async def _ensure_stopped(self, channel: str, config: AppConfig) -> None:
        """Stop the recording for a channel that is no longer live."""
        async with self._lock_for(channel):
            if channel not in self._live_channels:
                return
            try:
                result = await self.recorder.stop(channel)
            except Exception:
                logger.error("[monitor] stop failed for %s, keeping live state", channel, exc_info=True)
                return
            self._live_channels.discard(channel)
            file_info = result.get("file_info") if result else None
            yt_info = result.get("youtube_info") if result else None
            youtube_url = yt_info.get("youtube_url") if yt_info else None
            filepath = result.get("filepath") if result else None
            if filepath is None:
                # The feed ended on its own before the offline event: the
                # recorder already released the entry (stop() answers None)
                # and left the finalized filepath for this hook.
                filepath = self.recorder.pop_ended_clean_path(channel)
        logger.info("[monitor] %s is OFFLINE", channel)
        # The send is network I/O. Keep it out of the per-channel critical
        # section, so a slow Telegram call cannot stall start/stop handling.
        try:
            await self.notifier.notify_offline(channel, file_info, youtube_url)
        except Exception:
            logger.error("[monitor] offline notification failed for %s", channel, exc_info=True)
        if filepath:
            try:
                hook = self.on_stopped
                if hook is not None:
                    await hook(channel, filepath)
            except Exception:
                logger.error("[monitor] auto-upload hook failed for %s", channel, exc_info=True)

    def _evict(self, channel: str) -> None:
        """Drop per-channel state for a removed channel.

        The per-channel lock stays: a task can still hold or await it, and a
        popped lock lets the next caller build a second lock for the same
        channel, which breaks mutual exclusion.
        """
        self._last_failure_notify.pop(channel, None)
        self._last_disk_notify.pop(channel, None)
        self._warned_unknown_twitch.discard(channel)
        self._rename_deferred.discard(channel)
        # bare_name strips the twitch: prefix too, so a Twitch channel
        # must not evict the entry that belongs to kick:<name>.
        if is_kick_channel(channel):
            self._warned_unknown_kick.discard(bare_name(channel))
        if is_nico_channel(channel):
            self._warned_unknown_nico.discard(bare_name(channel))

    def is_live(self, channel: str) -> bool:
        """True when the monitor holds live state for the channel."""
        return channel in self._live_channels

    def remove_channel(self, channel: str) -> None:
        self._live_channels.discard(channel)
        self._evict(channel)

    async def _start_blocked_reason(self, channel: str, config: AppConfig) -> str | None:
        """Return the reason a start is blocked, or None.

        This method raises nothing. A snapshot failure fails open and does
        not block the start. A full disk blocks it: without this gate a
        failed recording restarts every sweep, forever.
        """
        reason = self.recorder.youtube_restart_blocked_reason(channel)
        if reason and not self.recorder.youtube_fallback_covers(channel):
            return reason
        try:
            # Refresh per start. A tick-level snapshot goes stale when
            # several channels start in one sweep.
            snapshot = await self.recorder.disk_snapshot()
        except Exception as e:
            logger.error("[monitor] disk gate failed, proceeding: %s", e)
            return None
        if snapshot.get("usage_ok", True):
            free_gb = snapshot.get("free_gb", 0.0)
            if free_gb < MIN_FREE_GB:
                reason = f"only {free_gb:g} GB free on the archive disk"
                set_degraded("disk_full", reason)
                return reason
            clear_degraded("disk_full")
        try:
            disk_cfg = config.disk
            cap = disk_cfg.max_total_gb
            if cap <= 0:
                return None
            if disk.cap_reached(snapshot, cap):
                if disk_cfg.delete_oldest:
                    await self.recorder.delete_oldest_to_cap()
                    snapshot = await self.recorder.disk_snapshot()
                    if disk.cap_reached(snapshot, cap):
                        return f"recording archive at {cap:g} GB cap (nothing to delete)"
                else:
                    return f"recording archive at {cap:g} GB cap"
        except Exception as e:
            logger.error("[monitor] disk gate failed, proceeding: %s", e)
            return None
        else:
            return None

    def _auth_status(self, error: BaseException, token_url: str) -> int | None:
        """HTTP status when the error rejects the app credentials, else None.

        Transport faults stay log-only. A 401 always means the id or
        secret died. A 400/403 counts only from the token endpoint: the
        Kick edge emits transient waves of those on API calls for valid
        tokens, and they recover on their own.
        """
        if (
            isinstance(error, httpx.HTTPStatusError)
            and error.response is not None
            and error.request is not None
            and (
                error.response.status_code == 401
                or (error.response.status_code in (400, 403) and str(error.request.url) == token_url)
            )
        ):
            return error.response.status_code
        return None

    async def _note_twitch_error(self, error: BaseException) -> None:
        """Alert once per episode when Twitch rejects the credentials."""
        code = self._auth_status(error, TWITCH_TOKEN_URL)
        if code is None:
            return
        set_degraded("twitch_auth", f"Twitch rejected the app credentials (HTTP {code})")
        if self._twitch_auth_alerted:
            return
        self._twitch_auth_alerted = True
        try:
            await self.notifier.notify(
                f"\u26a0\ufe0f Twitch rejected the app credentials (HTTP {code}). "
                "Monitoring is stalled: check the Twitch id and secret."
            )
        except Exception:
            self._twitch_auth_alerted = False
            logger.error("[monitor] credential notification failed", exc_info=True)

    def _clear_twitch_auth(self) -> None:
        """Drop the Twitch credential alert after a successful call."""
        self._twitch_auth_alerted = False
        clear_degraded("twitch_auth")

    async def _note_kick_error(self, error: BaseException) -> None:
        """Alert once per episode when Kick rejects the credentials."""
        code = self._auth_status(error, KICK_TOKEN_URL)
        if code is None:
            return
        set_degraded("kick_auth", f"Kick rejected the app credentials (HTTP {code})")
        if self._kick_auth_alerted:
            return
        self._kick_auth_alerted = True
        try:
            await self.notifier.notify(
                f"\u26a0\ufe0f Kick rejected the app credentials (HTTP {code}). "
                "Kick monitoring is stalled: check the Kick id and secret."
            )
        except Exception:
            self._kick_auth_alerted = False
            logger.error("[monitor] credential notification failed", exc_info=True)

    def _clear_kick_auth(self) -> None:
        """Drop the Kick credential alert after a successful call."""
        self._kick_auth_alerted = False
        clear_degraded("kick_auth")

    async def _notify_blocked(self, channel: str, reason: str) -> None:
        now = time.monotonic()
        if now - self._last_disk_notify.get(channel, -DISK_NOTIFY_INTERVAL) < DISK_NOTIFY_INTERVAL:
            return
        # Stamp before the send: concurrent callers must not each send the
        # same alert. A failed send must retry, so the stamp goes away then.
        self._last_disk_notify[channel] = now
        try:
            await self.notifier.notify(f"\u26a0\ufe0f Not recording {channel}: {reason}")
        except Exception:
            self._last_disk_notify.pop(channel, None)
            logger.error("[monitor] blocked notification failed for %s", channel, exc_info=True)

    async def _handle_start_failure(self, channel: str) -> None:
        now = time.monotonic()
        if now - self._last_failure_notify.get(channel, -FAILURE_NOTIFY_INTERVAL) < FAILURE_NOTIFY_INTERVAL:
            return
        self._last_failure_notify[channel] = now
        try:
            await self.notifier.notify(
                f"\u26a0\ufe0f Failed to start recording for {channel}. Will retry automatically on the next check."
            )
        except Exception:
            self._last_failure_notify.pop(channel, None)
            logger.error("[monitor] start-failure notification failed for %s", channel, exc_info=True)
