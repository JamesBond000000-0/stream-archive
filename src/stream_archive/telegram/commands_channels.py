import logging
from typing import Any

from stream_archive.config import (
    AppConfig,
    bare_name,
    is_kick_channel,
    is_nico_channel,
    is_nico_program_channel,
    normalize_channel_name,
)
from stream_archive.telegram.menu_state import is_error

logger = logging.getLogger(__name__)


class ChannelsCommands:
    _config: AppConfig
    _apply: Any
    _recorder: Any
    _monitor: Any
    _eventsub: Any
    _kick_webhook: Any
    _nico_api: Any

    def handle_channels(self) -> str:
        """List the monitored channels, or a fallback when none exist.

        An empty reply is rejected by Telegram, so zero channels return
        a hint instead of an empty string.
        """
        if not self._config.channels:
            return "No channels monitored - add one with /add <channel>."
        return "\n".join(f"{i}. {ch}" for i, ch in enumerate(self._config.channels, 1))

    def _resolve_channel_arg(self, value: str, *, monitored: bool = True) -> tuple[str, str] | tuple[None, str]:
        """Normalize one channel argument, or report why it is unusable.

        Returns the normalized channel with an empty error, or none and the
        failure reply. With ``monitored`` the channel must be in the
        monitored list: a typo would otherwise store an override that can
        never take effect. /add and /remove check membership against the
        config they change, so they pass ``monitored=False``.
        """
        ch = normalize_channel_name(value)
        if ch is None:
            reply = (
                f"\u274c Invalid channel name: {value!r} "
                "(use twitch:<name> for Twitch, kick:<name> for Kick, or nico:<user id> / nico:lv<program id> for Niconico)"
            )
            return None, reply
        if monitored and ch not in self._config.channels:
            return None, f"\u274c {ch} is not in the monitored list (add it with /add first)"
        return ch, ""

    async def handle_add(self, args: list[str], chat_id: int | None = None) -> str:
        if len(args) != 1:
            return "Usage: /add <channel>"
        ch, err = self._resolve_channel_arg(args[0], monitored=False)
        if ch is None:
            return err

        # A Twitch channel is stored with its numeric user id, so a
        # later login rename keeps tracking. Without a bound API client
        # (tests) the add stays as before, and the monitor backfills
        # the id on its first pass.
        twitch_id: str | None = None
        twitch_api = getattr(self, "_twitch_api", None)
        if not is_kick_channel(ch) and not is_nico_channel(ch) and twitch_api is not None:
            try:
                resolved = await twitch_api.resolve_user_ids([bare_name(ch)])
            except Exception:
                logger.warning("[telegram] Twitch lookup failed for %s", ch, exc_info=True)
                return "\u274c Twitch lookup failed - try again later."
            twitch_id = resolved.get(bare_name(ch))
            if twitch_id is None:
                return f"\u274c Twitch user {bare_name(ch)} not found."
            for other, other_id in self._config.channel_twitch_ids.items():
                if other_id == twitch_id and other != ch:
                    return f"\u274c That account is already monitored as {other}."

        def mutate(candidate: AppConfig) -> None:
            if ch in candidate.channels:
                msg = f"{ch} is already monitored"
                raise ValueError(msg)
            candidate.channels.append(ch)
            if twitch_id is not None:
                candidate.channel_twitch_ids[ch] = twitch_id

        result: str = self._apply(mutate, lambda c: f"Added {ch} - {len(c.channels)} channel(s) monitored", chat_id)
        if is_error(result):
            return result
        if twitch_id is not None:
            result = f"{result} (Twitch id {twitch_id})"
        if is_kick_channel(ch):
            if self._kick_webhook:
                await self._kick_webhook.add_channel(ch)
        elif not is_nico_channel(ch):
            await self._eventsub.add_channel(ch)
        if is_nico_channel(ch) and not is_nico_program_channel(ch):
            # A program channel has no broadcaster to follow. Its poll
            # reads the program page itself, so it needs no follow.
            await self._follow_nico(ch)
        if is_nico_program_channel(ch):
            result = f"{result}\nOne-time program: it records when the program starts and leaves the list when it ends."
        note = await self._check_channel_now(ch)
        return f"{result}\n{note}" if note else result

    async def _follow_nico(self, ch: str) -> None:
        """Follow the broadcaster of a new Nico channel on Nico.

        Push detection covers followed broadcasters only, so the add
        follows at once. The follow is best-effort: it needs Nico on
        with a session, and a failure only leaves a log line, never a
        failed add. /remove never unfollows: a follow is the
        account's own state, not the app's subscription.
        """
        nico_api = getattr(self, "_nico_api", None)
        if nico_api is None or not self._config.nico.enabled or not self._config.nico.user_session:
            return
        try:
            followed = await nico_api.follow(bare_name(ch))
        except Exception:
            logger.warning("[telegram] Nico follow failed for %s", ch, exc_info=True)
            return
        if followed:
            logger.info("[telegram] Following %s on Nico, so push detection covers it", ch)
        else:
            logger.warning("[telegram] Could not follow %s on Nico - push detection may miss it", ch)

    async def _check_channel_now(self, channel: str) -> str | None:
        """Run one monitor sweep so a live channel records at once.

        Returns a note when the sweep started a recording, else None.
        Without bound API clients (tests) it stays silent.
        """
        twitch_api = getattr(self, "_twitch_api", None)
        kick_api = getattr(self, "_kick_api", None)
        if twitch_api is None or kick_api is None:
            return None
        nico_api = getattr(self, "_nico_api", None)
        try:
            await self._monitor.check_channels(twitch_api, kick_api, self._config, nico_api=nico_api)
        except Exception:
            logger.warning("[telegram] Immediate check failed for %s", channel, exc_info=True)
            return None
        if self._recorder.is_recording(channel):
            return f"{channel} is live - recording started."
        return None

    async def handle_remove(self, args: list[str], chat_id: int | None = None) -> str:
        if len(args) != 1:
            return "Usage: /remove <channel>"
        ch, err = self._resolve_channel_arg(args[0], monitored=False)
        if ch is None:
            return err

        def mutate(candidate: AppConfig) -> None:
            if ch not in candidate.channels:
                msg = f"{ch} is not in the monitored list"
                raise ValueError(msg)
            candidate.channels.remove(ch)
            candidate.channel_output_modes.pop(ch, None)
            candidate.channel_youtube_hold_seconds.pop(ch, None)
            candidate.channel_preferred_qualities.pop(ch, None)
            candidate.channel_categories.pop(ch, None)
            # The id must go too: Twitch recycles freed logins, so a
            # stored id would attach the old account to a new owner
            # who takes the name later.
            candidate.channel_twitch_ids.pop(ch, None)

        result: str = self._apply(mutate, lambda c: f"Removed {ch} - {len(c.channels)} channel(s) monitored", chat_id)
        if is_error(result):
            return result
        note = await self._release_channel(ch)
        return f"{result}\n{note}" if note else result

    async def reconcile_removed_channels(self, removed: list[str]) -> list[str]:
        """Release every channel that left ``config.channels`` without /remove.

        An operator can delete a channel from config.json and apply the file
        with /reload, which replaces the config but runs no command. Without
        this step the capture, the chat writer, the YouTube re-stream, the
        monitor's live state and the platform subscriptions all keep running
        for a channel the config no longer monitors, and no later command can
        stop them: /remove refuses a channel that is not in the list, and the
        platform events for it are dropped as unmonitored.
        """
        notes: list[str] = []
        for ch in removed:
            note = await self._release_channel(ch)
            if note:
                notes.append(f"{ch}: {note}")
        return notes

    async def _release_channel(self, ch: str) -> str | None:
        """Stop the capture, the live state and the subscriptions of one channel.

        Returns a note for the admin when a capture was stopped or a stop
        failed, or None when there was nothing to stop.
        """
        note: str | None = None
        if self._recorder.is_recording(ch):
            try:
                await self._recorder.stop(ch)
                note = "Recording stopped."
            except Exception:
                logger.exception("[telegram] Failed to stop the recording of %s", ch)
                note = "\u26a0\ufe0f Recording stop failed - see logs."
        # The monitor keeps live state and a per-channel lock when the stop
        # fails, so tell it about the removal either way.
        self._monitor.remove_channel(ch)
        try:
            if is_kick_channel(ch):
                if self._kick_webhook:
                    await self._kick_webhook.remove_channel(ch)
            elif not is_nico_channel(ch):
                await self._eventsub.remove_channel(ch)
        except Exception:
            # The local state is released already; a subscription that stays
            # behind only costs a few ignored deliveries, and the sync loop
            # reconciles it on the next pass.
            logger.exception("[telegram] Failed to remove the subscriptions of %s", ch)
        return note
