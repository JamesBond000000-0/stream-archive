import asyncio
import json
import time

import httpx
from conftest import make_config

import stream_archive.monitor as monitor_module
from stream_archive.config import get_config
from stream_archive.monitor import Monitor
from stream_archive.recorder.core import _ENDED_CLEAN_GRACE_S


class FakeTwitchAPI:
    def __init__(self, streams=None, error=None, user_ids=None, logins=None):
        self.streams = streams
        self.error = error
        self.user_ids = user_ids
        self.logins = logins or {}
        self.resolve_calls = []
        self.resolve_login_calls = []

    async def resolve_user_ids(self, channels):
        self.resolve_calls.append(list(channels))
        return self.user_ids or {c: c for c in channels}

    async def resolve_user_logins(self, user_ids):
        self.resolve_login_calls.append(list(user_ids))
        return {uid: self.logins[uid] for uid in user_ids if uid in self.logins}

    async def get_live_streams(self, user_ids):
        if self.error:
            raise self.error
        return self.streams or {}


class FakeKickAPI:
    def __init__(self, statuses=None, error=None):
        self.statuses = statuses
        self.error = error
        self.slugs = []

    async def get_channel_statuses(self, slugs):
        self.slugs.append(list(slugs))
        if self.error:
            raise self.error
        return self.statuses or {}


class FakeRecorder:
    def __init__(self, ok=True, max_recordings=None, max_youtube=None):
        self.ok = ok
        self.max_recordings = max_recordings
        self.max_youtube = max_youtube
        self._reserved = {}  # channel -> mode (mirrors Recorder reservations)
        self.started = []
        self.started_kwargs = []
        self.stopped = []
        # live recordings, keyed by channel like Recorder._recordings.
        self._recording = {}
        self._ended_clean = {}  # channel -> monotonic end time (mirrors Recorder)
        self._ended_clean_path = {}  # channel -> final filepath (mirrors Recorder)
        self.snapshot = {
            "free_gb": 100.0,
            "total_fs_gb": 500.0,
            "used_fs_gb": 400.0,
            "dir_gb": 0.0,
            "file_count": 0,
            "chat_gb": 0.0,
            "chat_count": 0,
            "archive_bytes": 0,
            "archive_gb": 0.0,
            "dir": "recordings",
        }
        self.delete_oldest_calls = []
        self.mode = "disk"

    async def start(self, channel, title=None, game=None, user_id=None, login=None):
        self.started.append(channel)
        self.started_kwargs.append(
            {"channel": channel, "title": title, "game": game, "user_id": user_id, "login": login}
        )
        if self.ok:
            self._recording[channel] = True
        return self.ok

    async def stop(self, channel):
        self.stopped.append(channel)
        self._recording.pop(channel, None)
        return {}

    def is_recording(self, channel):
        # Liveness is per recording, like Recorder.is_recording.
        return self._recording.get(channel, False)

    def ended_clean(self, channel):
        ts = self._ended_clean.get(channel)
        return ts is not None and time.monotonic() - ts < _ENDED_CLEAN_GRACE_S

    def active_channels(self):
        return sorted(self._recording)

    async def disk_snapshot(self):
        return self.snapshot

    def pop_ended_clean_path(self, channel):
        return self._ended_clean_path.pop(channel, None)

    async def delete_oldest_to_cap(self):
        self.delete_oldest_calls.append(1)
        self.snapshot["dir_gb"] = 0.0
        self.snapshot["archive_gb"] = 0.0
        self.snapshot["archive_bytes"] = 0
        return (0, 0.0)

    def youtube_active_count(self):
        # Only recordings that are still live hold an uplink slot, like the
        # real Recorder. A stopped channel frees its slot.
        if self.mode not in ("youtube", "both"):
            return 0
        return len(self._recording)

    def youtube_restart_blocked_reason(self, channel):
        return None

    def youtube_fallback_covers(self, channel):
        return False

    async def reserve_start(self, channel):
        mode = self.mode
        # Mirror Recorder.reserve_start: active recordings plus reservations,
        # and a limit of 0 means unlimited.
        max_rec = self.max_recordings or 0
        if max_rec > 0 and len(self._recording) + len(self._reserved) >= max_rec:
            return f"concurrent recording limit reached ({max_rec}/{max_rec})"
        max_yt = self.max_youtube or 0
        if max_yt > 0 and mode in ("youtube", "both"):
            yt_busy = self.youtube_active_count() + sum(1 for m in self._reserved.values() if m in ("youtube", "both"))
            if yt_busy >= max_yt:
                return f"YouTube re-stream limit reached ({max_yt}/{max_yt})"
        self._reserved[channel] = mode
        return None

    def release_start(self, channel):
        self._reserved.pop(channel, None)


class FakeNotifier:
    def __init__(self):
        self.messages = []
        self.offline = []

    async def notify(self, m):
        self.messages.append(m)

    async def notify_live(self, *a, **k):
        pass

    async def notify_offline(self, *a, **k):
        self.offline.append((a, k))


def make_monitor(recorder=None, notifier=None):
    return Monitor(recorder or FakeRecorder(), notifier or FakeNotifier())


def test_live_channel_started_once():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch"]
    assert rec.stopped == []


def test_offline_transition_stops():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    api.streams = {}
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch"]
    assert rec.stopped == ["twitch:ch"]


def test_failed_start_is_retried_and_alert_rate_limited():
    rec = FakeRecorder(ok=False)
    notifier = FakeNotifier()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch", "twitch:ch"]
    assert len(notifier.messages) == 1
    assert "Failed to start recording for twitch:ch" in notifier.messages[0]


def test_recording_death_triggers_restart():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert rec.started == ["twitch:ch"]

    rec._recording["twitch:ch"] = False  # the recording task died
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch", "twitch:ch"]
    assert rec.stopped == []


def test_recording_death_of_another_channel_does_not_restart_this_one():
    """Liveness is per channel: a dead recording elsewhere must not hide it."""
    rec = FakeRecorder()
    api = FakeTwitchAPI(
        streams={"u1": {"title": "T", "game_name": "G"}, "u2": {"title": "T", "game_name": "G"}},
        user_ids={"a": "u1", "b": "u2"},
    )
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["a", "b"])
    mon._live_channels.update(["twitch:a", "twitch:b"])
    rec._recording["twitch:a"] = True
    rec._recording["twitch:b"] = False

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    # Only the dead channel restarts. A global liveness flag would skip it.
    assert rec.started == ["twitch:b"]


def test_hung_start_does_not_stall_the_pass(monkeypatch, caplog):
    """One hung start must not block the rest of the pass.

    The pass walks the live channels one by one. A start can hang in
    stream resolution (a half-open proxy connection). Before the pass
    had a per-channel deadline, that one start stalled every later
    channel: their dead recordings never restarted.
    """

    class HangingRecorder(FakeRecorder):
        async def start(self, channel, title=None, game=None, user_id=None, login=None):
            if channel == "twitch:aaa":
                await asyncio.sleep(3600)
            return await super().start(channel, title=title, game=game, user_id=user_id, login=login)

    rec = HangingRecorder()
    api = FakeTwitchAPI(
        streams={"u1": {"title": "T", "game_name": "G"}, "u2": {"title": "T", "game_name": "G"}},
        user_ids={"aaa": "u1", "bbb": "u2"},
    )
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["aaa", "bbb"])
    mon._live_channels.add("twitch:bbb")  # bbb is live with a dead recording
    monkeypatch.setattr(monitor_module, "SUPERVISION_TIMEOUT_S", 0.2, raising=False)

    async def one_pass():
        await asyncio.wait_for(mon.check_channels(api, FakeKickAPI(), config), timeout=5)

    with caplog.at_level("WARNING", logger="stream_archive.monitor"):
        asyncio.run(one_pass())

    assert rec.started == ["twitch:bbb"]
    assert "twitch:aaa step timed out" in caplog.text


def test_clean_end_skips_restart_until_offline(caplog):
    rec = FakeRecorder()
    rec._recording["kick:xqc"] = False  # the capture ended and did not restart
    rec._ended_clean["kick:xqc"] = time.monotonic()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:xqc"])
    kick = FakeKickAPI(statuses={"xqc": {"title": "T", "game": "G", "is_live": True, "broadcaster_user_id": 1}})
    mon._live_channels.add("kick:xqc")

    with caplog.at_level("DEBUG", logger="stream_archive.monitor"):
        asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))

    assert rec.started == []  # no restart while the API still reports live
    assert "ended cleanly, awaiting offline event" in caplog.text

    # The offline event clears the live flag. A later online event then starts fresh.
    asyncio.run(mon.handle_offline("kick:xqc", config))
    assert rec.stopped == ["kick:xqc"]
    asyncio.run(mon.handle_online("kick:xqc", "T", "G", None, config))
    assert rec.started == ["kick:xqc"]


def test_expired_clean_end_allows_restart():
    rec = FakeRecorder()
    rec._recording["twitch:ch"] = False
    rec._ended_clean["twitch:ch"] = time.monotonic() - _ENDED_CLEAN_GRACE_S - 1
    mon = make_monitor(recorder=rec)
    config = make_config()
    mon._live_channels.add("twitch:ch")

    asyncio.run(
        mon.check_channels(
            FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"}),
            FakeKickAPI(),
            config,
        )
    )

    assert rec.started == ["twitch:ch"]  # grace elapsed: restart despite the clean end


def test_unknown_user_stream_is_skipped():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u999": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []


def test_transient_api_error_does_not_raise_or_act():
    rec = FakeRecorder()
    msg = "boom"
    api = FakeTwitchAPI(error=httpx.ConnectError(msg), user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []
    assert rec.stopped == []


def test_twitch_api_failure_keeps_live_recordings():
    rec = FakeRecorder()
    msg = "helix down"
    api = FakeTwitchAPI(error=httpx.ConnectError(msg), user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config()
    mon._live_channels.add("twitch:ch")

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []
    assert rec.stopped == []  # a Helix outage must not stop live recordings


def test_delete_oldest_and_starts_when_over_cap():
    rec = FakeRecorder()
    rec.snapshot["dir_gb"] = 25.0
    rec.snapshot["archive_gb"] = 25.0
    rec.snapshot["archive_bytes"] = 25 * 1024**3
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["ch"], disk={"max_total_gb": 20, "delete_oldest": True})

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.delete_oldest_calls == [1]
    assert rec.started == ["twitch:ch"]


def test_block_when_cap_reached_and_nothing_to_delete():
    rec = FakeRecorder()
    rec.snapshot["dir_gb"] = 25.0
    rec.snapshot["archive_gb"] = 25.0
    rec.snapshot["archive_bytes"] = 25 * 1024**3
    notifier = FakeNotifier()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["ch"], disk={"max_total_gb": 20, "delete_oldest": True})

    async def keep_full():
        rec.delete_oldest_calls.append(1)
        return (0, 0.0)

    rec.delete_oldest_to_cap = keep_full

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []
    assert any("nothing to delete" in m for m in notifier.messages)


def test_start_allowed_when_rounded_archive_gb_reaches_cap():
    """The cap gate must read the exact byte total, not the rounded display value.

    A rounded value can sit at the cap while the files stay below it. The
    delete pass then finds nothing to remove, and every start stays blocked
    with "nothing to delete".
    """
    rec = FakeRecorder()
    # The rounded value sits at the cap; the exact total is one byte below.
    rec.snapshot["dir_gb"] = 20.0
    rec.snapshot["archive_gb"] = 20.0
    rec.snapshot["archive_bytes"] = 20 * 1024**3 - 1
    notifier = FakeNotifier()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["ch"], disk={"max_total_gb": 20, "delete_oldest": True})

    async def keep_full():
        rec.delete_oldest_calls.append(1)
        return (0, 0.0)

    rec.delete_oldest_to_cap = keep_full

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.delete_oldest_calls == []
    assert rec.started == ["twitch:ch"]
    assert not any("nothing to delete" in m for m in notifier.messages)


def test_concurrency_limit_records_first_n():
    rec = FakeRecorder(max_recordings=1)
    notifier = FakeNotifier()
    api = FakeTwitchAPI(
        streams={"u1": {"title": "T", "game_name": "G"}, "u2": {"title": "T", "game_name": "G"}},
        user_ids={"ch_a": "u1", "ch_b": "u2"},
    )
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["ch_a", "ch_b"], max_concurrent_recordings=1)

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch_a"]
    assert any("concurrent recording limit reached" in m for m in notifier.messages)


def test_youtube_limit_blocks_restreams():
    rec = FakeRecorder(max_youtube=1)
    rec.mode = "youtube"
    notifier = FakeNotifier()
    api = FakeTwitchAPI(
        streams={"u1": {"title": "T", "game_name": "G"}, "u2": {"title": "T", "game_name": "G"}},
        user_ids={"ch_a": "u1", "ch_b": "u2"},
    )
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["ch_a", "ch_b"], output_mode="youtube", max_concurrent_youtube_streams=1)

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch_a"]
    assert any("YouTube re-stream limit reached" in m for m in notifier.messages)


def test_handle_online_starts_recording():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))

    assert rec.started == ["twitch:ch"]
    assert rec.stopped == []


def test_handle_online_twice_is_noop():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))

    assert rec.started == ["twitch:ch"]


def test_handle_online_restarts_dead_recording():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config()

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    rec._recording["twitch:ch"] = False  # the recording task died
    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))

    assert rec.started == ["twitch:ch", "twitch:ch"]
    assert rec.stopped == []


def test_handle_online_ignores_unknown_channel():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["other"])

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))

    assert rec.started == []


def test_channel_removed_during_start_stops_the_recording():
    """A removal that lands while start() runs must not leave a live recording.

    Every stop path reads config.channels, so a recording of a channel that
    is no longer monitored never stops.
    """
    config = make_config(channels=["twitch:ch"])

    class RemovingRecorder(FakeRecorder):
        async def start(self, channel, title=None, game=None, user_id=None, login=None):
            config.channels.remove(channel)  # the /remove press lands during the start
            return await super().start(channel, title=title, game=game, user_id=user_id, login=login)

    rec = RemovingRecorder()
    mon = make_monitor(recorder=rec)

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))

    assert rec.stopped == ["twitch:ch"]
    assert "twitch:ch" not in mon._live_channels
    # The channel left the config, so the next poll must not touch it.
    asyncio.run(mon.check_channels(FakeTwitchAPI(streams={}), FakeKickAPI(), config))
    assert rec.started == ["twitch:ch"]  # no restart


def test_recorder_backoff_blocks_restart():
    class BackoffRecorder(FakeRecorder):
        def youtube_restart_blocked_reason(self, channel):
            return "restarting in 60s (short recording, YouTube quota guard)"

    rec = BackoffRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()

    async def scenario():
        await mon.handle_online("twitch:ch", "T", "G", "u1", config)
        assert rec.started == []
        assert any("short recording, YouTube quota guard" in m for m in notifier.messages)

    asyncio.run(scenario())


def test_youtube_block_with_fallback_starts_without_alert():
    """A covered YouTube block does not gate the start, and sends no alert.

    Regression: the gate used to skip every start while YouTube was
    blocked, so the channel recorded nothing until a slot freed. With
    the fallback the start proceeds (the recorder runs it to Telegram)
    and the blocked alert stays silent.
    """

    class FallbackRecorder(FakeRecorder):
        def youtube_restart_blocked_reason(self, channel):
            return "YouTube daily broadcast limit reached (30/30 in the last 24h), next slot in 42 min"

        def youtube_fallback_covers(self, channel):
            return True

    rec = FallbackRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()

    async def scenario():
        await mon.handle_online("twitch:ch", "T", "G", "u1", config)
        assert rec.started == ["twitch:ch"]
        assert notifier.messages == []

    asyncio.run(scenario())


def test_handle_offline_stops_and_notifies():
    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    asyncio.run(mon.handle_offline("twitch:ch", config))

    assert rec.stopped == ["twitch:ch"]
    assert len(notifier.offline) == 1


def test_handle_offline_ignores_when_not_live():
    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()

    asyncio.run(mon.handle_offline("twitch:ch", config))

    assert rec.stopped == []
    assert notifier.offline == []


def test_handle_offline_calls_on_stopped_hook_with_filepath():
    """A clean stop hands the finished file to the auto-upload hook."""

    async def stop_with_file(channel):
        rec.stopped.append(channel)
        return {"file_info": {"name": "f.mp4"}, "youtube_info": None, "filepath": "/data/f.mp4"}

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    calls = []

    async def hook(channel, filepath):
        calls.append((channel, filepath))

    mon.on_stopped = hook
    rec.stop = stop_with_file  # type: ignore[method-assign]

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    asyncio.run(mon.handle_offline("twitch:ch", config))

    assert calls == [("twitch:ch", "/data/f.mp4")]
    assert len(notifier.offline) == 1


def test_handle_offline_hook_failure_keeps_offline_notify():
    """A failing auto-upload hook must not drop the offline notification."""

    async def stop_with_file(channel):
        return {"file_info": {"name": "f.mp4"}, "youtube_info": None, "filepath": "/data/f.mp4"}

    async def boom(channel, filepath):
        msg = "hook failed"
        raise RuntimeError(msg)

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    mon.on_stopped = boom
    rec.stop = stop_with_file  # type: ignore[method-assign]

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    asyncio.run(mon.handle_offline("twitch:ch", config))

    assert len(notifier.offline) == 1


def test_handle_offline_uses_remembered_clean_path():
    """Offline after a clean feed end still hands the file to the hook.

    The feed that ends on its own releases its entry before the offline
    event arrives, so stop() answers None. The remembered clean-end path
    fills that gap, exactly once.
    """
    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    calls = []

    async def hook(channel, filepath):
        calls.append((channel, filepath))

    async def stop_gone(channel):
        rec.stopped.append(channel)
        return None

    mon.on_stopped = hook
    rec.stop = stop_gone  # type: ignore[method-assign]

    asyncio.run(mon.handle_online("twitch:ch", "T", "G", "u1", config))
    rec._ended_clean_path["twitch:ch"] = "/data/f.mp4"
    asyncio.run(mon.handle_offline("twitch:ch", config))

    assert calls == [("twitch:ch", "/data/f.mp4")]
    assert len(notifier.offline) == 1
    assert rec.pop_ended_clean_path("twitch:ch") is None


def test_poll_and_event_lock_same_channel():
    """A poll sweep and a stream.online event must not start the channel twice.

    The fake start() holds open like a real start() that awaits stream
    resolution, so the webhook path enters the channel while the poll is
    still inside start().
    """
    rec = FakeRecorder(max_recordings=1)
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    in_start = asyncio.Event()
    release = asyncio.Event()
    plain_start = rec.start

    async def gated_start(channel, title=None, game=None, user_id=None, login=None):
        in_start.set()
        await release.wait()
        return await plain_start(channel, title=title, game=game, user_id=user_id, login=login)

    rec.start = gated_start

    async def scenario():
        poll = asyncio.create_task(mon.check_channels(api, FakeKickAPI(), config))
        await asyncio.wait_for(in_start.wait(), timeout=5)  # bounded, so a stall fails fast
        webhook = asyncio.create_task(mon.handle_online("twitch:ch", "T", "G", "u1", config))
        # Wait until the webhook path is blocked by the reservation. The bound
        # fails the test instead of hanging it when the guard regresses.
        for _ in range(100):
            if notifier.messages:
                break
            await asyncio.sleep(0)
        assert notifier.messages, "the webhook path was not blocked"
        release.set()
        await asyncio.gather(poll, webhook)

    asyncio.run(scenario())

    assert rec.started == ["twitch:ch"]
    assert rec.stopped == []
    assert any("concurrent recording limit reached" in m for m in notifier.messages)


KICK_STATUS_LIVE = {
    "xqc": {
        "title": "Kick title",
        "game": "Kick game",
        "is_live": True,
        "broadcaster_user_id": 111,
    }
}


def test_kick_live_starts_with_title_game_and_no_user_id():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:xqc"])
    kick = FakeKickAPI(statuses=KICK_STATUS_LIVE)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))

    # The status lookup uses the bare slug, never the prefixed channel name.
    assert kick.slugs == [["xqc"]]
    assert rec.started == ["kick:xqc"]
    assert rec.started_kwargs == [
        {
            "channel": "kick:xqc",
            "title": "Kick title",
            "game": "Kick game",
            "user_id": None,
            "login": None,
        }
    ]


def test_kick_live_to_offline_stops():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:xqc"])
    kick = FakeKickAPI(statuses=KICK_STATUS_LIVE)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))
    kick.statuses = {"xqc": {**KICK_STATUS_LIVE["xqc"], "is_live": False}}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))

    assert rec.started == ["kick:xqc"]
    assert rec.stopped == ["kick:xqc"]


def test_kick_api_failure_logged_once_per_episode(caplog):
    mon = make_monitor()
    config = make_config(channels=["kick:xqc"])
    failing = FakeKickAPI(error=RuntimeError("boom"))
    ok = FakeKickAPI()

    with caplog.at_level("DEBUG", logger="stream_archive.monitor"):
        asyncio.run(mon.check_channels(FakeTwitchAPI(), failing, config))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), failing, config))
        assert len([r for r in caplog.records if "kick get_channel_statuses failed" in r.getMessage()]) == 1
        assert len([r for r in caplog.records if "still failing" in r.getMessage()]) == 1

        # Recovery resets the episode: the next failure logs at error again.
        asyncio.run(mon.check_channels(FakeTwitchAPI(), ok, config))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), failing, config))
        assert len([r for r in caplog.records if "kick get_channel_statuses failed" in r.getMessage()]) == 2


def test_kick_api_error_no_start_stop_or_raise():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:xqc"])

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(error=RuntimeError("boom")), config))

    assert rec.started == []
    assert rec.stopped == []


class FakeNicoAPI:
    def __init__(self, statuses=None, program=None, error=None):
        self.statuses = statuses
        self.program = program
        self.error = error
        self.bare_ids = []
        self.program_calls = []
        self.transport_failed_ids: set[str] = set()

    async def get_channel_statuses(self, bare_ids):
        self.bare_ids.append(list(bare_ids))
        if self.error:
            raise self.error
        return self.statuses or {}

    async def get_program(self, program_id):
        self.program_calls.append(program_id)
        if self.error:
            raise self.error
        return self.program


NICO_STATUS_LIVE = {
    "12345": {"is_live": True, "title": "Nico title", "game": None, "program_id": "lv123456", "author": "Some User"}
}


def test_nico_live_starts_and_offline_stops():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"], nico={"enabled": True})
    nico = FakeNicoAPI(statuses=NICO_STATUS_LIVE)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    # The status lookup uses the bare id, never the prefixed channel name.
    assert nico.bare_ids == [["12345"]]
    assert rec.started == ["nico:12345"]
    assert rec.started_kwargs == [
        {"channel": "nico:12345", "title": "Nico title", "game": None, "user_id": None, "login": None}
    ]

    nico.statuses = {"12345": {**NICO_STATUS_LIVE["12345"], "is_live": False}}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    assert rec.stopped == ["nico:12345"]


def test_nico_transport_failure_keeps_a_live_recording():
    """A poll fetch that fails at transport level proves nothing.

    Regression: a connect timeout left the id absent from the
    statuses, so the fail-closed branch stopped the live recording
    and logged the channel as not found during a network outage.
    """
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"], nico={"enabled": True})
    nico = FakeNicoAPI(statuses=NICO_STATUS_LIVE)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))
    assert rec.started == ["nico:12345"]

    nico.statuses = {}
    nico.transport_failed_ids = {"12345"}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))
    assert rec.stopped == []

    # A page that answers with no status still counts as offline.
    nico.transport_failed_ids = set()
    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))
    assert rec.stopped == ["nico:12345"]


def test_nico_channels_skip_the_twitch_and_kick_branches():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"], nico={"enabled": True})
    twitch = FakeTwitchAPI()
    kick = FakeKickAPI()
    nico = FakeNicoAPI(statuses=NICO_STATUS_LIVE)

    asyncio.run(mon.check_channels(twitch, kick, config, nico_api=nico))

    # The Twitch branch never resolves the nico id as a login, and the
    # Kick branch never polls it as a slug.
    assert twitch.resolve_calls == []
    assert kick.slugs == []
    assert rec.started == ["nico:12345"]


def test_nico_branch_idle_when_disabled():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"])  # nico.enabled defaults to False
    nico = FakeNicoAPI(statuses=NICO_STATUS_LIVE)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    assert nico.bare_ids == []
    assert rec.started == []


def test_nico_program_channel_waits_records_and_leaves(tmp_path):
    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = bound_config(tmp_path, channels=["nico:lv123456"], nico={"enabled": True})
    nico = FakeNicoAPI(program={"channel": "12345", "title": "Future show", "is_live": False, "status": "RELEASED"})

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    # The poll reads the program page itself, never the broadcaster
    # lookup, and a program that has not started yet keeps its place.
    assert nico.program_calls == ["lv123456"]
    assert nico.bare_ids == []
    assert rec.started == []
    assert "nico:lv123456" in config.channels

    nico.program = {"channel": "12345", "title": "Future show", "is_live": True, "status": "ON_AIR"}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    assert rec.started == ["nico:lv123456"]
    assert rec.started_kwargs[0]["title"] == "Future show"

    nico.program = {"channel": "12345", "title": "Future show", "is_live": False, "status": "ENDED"}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    # The end stops the recording first. The channel leaves on the
    # next pass, once no recording runs under it.
    assert rec.stopped == ["nico:lv123456"]
    assert "nico:lv123456" in config.channels

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    assert "nico:lv123456" not in config.channels
    on_disk = json.loads((tmp_path / "config.json").read_text())
    assert "nico:lv123456" not in on_disk["channels"]
    assert any("nico:lv123456" in m for m in notifier.messages)


def test_nico_program_channel_unreadable_page_keeps_the_channel():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:lv123456"], nico={"enabled": True})
    nico = FakeNicoAPI(program=None)

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config, nico_api=nico))

    # Fail-closed like a broadcaster page: an unreadable program page
    # counts as offline, but it never removes the registration.
    assert rec.started == []
    assert "nico:lv123456" in config.channels


def test_nico_push_starts_a_monitored_channel():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"], nico={"enabled": True})
    nico = FakeNicoAPI(program={"channel": "12345", "title": "Push title", "is_live": True})

    asyncio.run(mon.handle_nico_live_start("lv999", nico, config))

    assert nico.program_calls == ["lv999"]
    assert rec.started == ["nico:12345"]
    assert rec.started_kwargs[0]["title"] == "Push title"


def test_nico_push_ignores_an_unmonitored_channel():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["nico:12345"], nico={"enabled": True})
    nico = FakeNicoAPI(program={"channel": "777", "title": "Other", "is_live": True})

    asyncio.run(mon.handle_nico_live_start("lv999", nico, config))

    assert rec.started == []


def test_unknown_kick_slug_warned_once_no_start(caplog):
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:ghost"])

    with caplog.at_level("WARNING", logger="stream_archive.monitor"):
        asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config))

    assert rec.started == []
    warnings = [r for r in caplog.records if "kick channel not found" in r.getMessage()]
    assert len(warnings) == 1


def test_unknown_kick_slug_stops_if_live():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:ghost"])
    kick = FakeKickAPI(
        statuses={
            "ghost": {"title": "T", "game": "G", "is_live": True, "broadcaster_user_id": 1},
        }
    )

    asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))
    kick.statuses = {}
    asyncio.run(mon.check_channels(FakeTwitchAPI(), kick, config))

    assert rec.started == ["kick:ghost"]
    assert rec.stopped == ["kick:ghost"]


def test_mixed_channels_resolve_twitch_ids_for_twitch_only():
    rec = FakeRecorder()
    api = FakeTwitchAPI(
        streams={"u1": {"title": "T", "game_name": "G"}},
        user_ids={"ch": "u1"},
    )
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["ch", "kick:xqc"])

    asyncio.run(mon.check_channels(api, FakeKickAPI(statuses=KICK_STATUS_LIVE), config))

    assert api.resolve_calls == [["ch"]]
    assert rec.started == ["twitch:ch", "kick:xqc"]


def test_twitch_prefixed_channel_resolves_bare_and_starts():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"streamer1": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["twitch:streamer1"])

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert api.resolve_calls == [["streamer1"]]  # bare name goes to the API
    assert rec.started == ["twitch:streamer1"]  # identity stays prefixed
    assert rec.started_kwargs[0]["user_id"] == "u1"


def test_kick_only_config_skips_twitch_api():
    rec = FakeRecorder()
    api = FakeTwitchAPI(error=RuntimeError("twitch should not be called"))
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["kick:xqc"])

    asyncio.run(mon.check_channels(api, FakeKickAPI(statuses=KICK_STATUS_LIVE), config))

    assert api.resolve_calls == []
    assert rec.started == ["kick:xqc"]


def test_partial_resolve_keeps_unresolved_live_channel():
    """A subset resolve must not treat unresolved live channels as offline.

    When Helix resolves only some configured channels, the sweep stops only
    the channels it actually resolved.
    """
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch1": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channels=["ch1", "ch2"])
    mon._live_channels.update(["twitch:ch1", "twitch:ch2"])

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.stopped == []


def _auth_error(code, url="https://api.twitch.tv/helix/users"):
    """An API rejection of the app credentials, like a dead id or secret."""
    request = httpx.Request("GET", url)
    response = httpx.Response(code, request=request)
    return httpx.HTTPStatusError("rejected", request=request, response=response)


def test_disk_full_blocks_start_and_alerts_once():
    """A full disk blocks the start instead of crash-looping the restart."""
    from stream_archive.health import clear_degraded, degraded

    rec = FakeRecorder()
    rec.snapshot["free_gb"] = 0.2
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    try:
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == []
        assert len(notifier.messages) == 1
        assert "0.2 GB free" in notifier.messages[0]
        assert degraded()["disk_full"].startswith("only 0.2 GB free")
    finally:
        clear_degraded("disk_full")


def test_disk_recovery_clears_and_starts():
    """Freed space clears the flag and the next sweep records again."""
    from stream_archive.health import clear_degraded, degraded

    rec = FakeRecorder()
    rec.snapshot["free_gb"] = 0.2
    mon = make_monitor(recorder=rec)
    config = make_config()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "G"}}, user_ids={"ch": "u1"})
    try:
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == []
        rec.snapshot["free_gb"] = 100.0
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == ["twitch:ch"]
        assert "disk_full" not in degraded()
    finally:
        clear_degraded("disk_full")


def test_blocked_alert_fires_again_after_a_successful_start():
    """A successful start re-arms the blocked-start alert.

    The success path cleared only the start-failure stamp, so a later
    blocked start stayed silent until the old throttle window expired.
    """
    from stream_archive.health import clear_degraded

    rec = FakeRecorder()
    rec.snapshot["free_gb"] = 0.2
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    live = {"u1": {"title": "T", "game_name": "G"}}
    api = FakeTwitchAPI(streams=dict(live), user_ids={"ch": "u1"})
    try:
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == []
        assert len(notifier.messages) == 1
        rec.snapshot["free_gb"] = 100.0
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == ["twitch:ch"]
        api.streams = {}
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.stopped == ["twitch:ch"]
        rec.snapshot["free_gb"] = 0.2
        api.streams = dict(live)
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == ["twitch:ch"]  # still blocked: no new recording
        assert len(notifier.messages) == 2
        assert "0.2 GB free" in notifier.messages[1]
    finally:
        clear_degraded("disk_full")


def test_twitch_auth_dead_alerts_once_per_episode():
    """A rejected Twitch credential stalls loudly, then recovers quietly."""
    from stream_archive.health import clear_degraded, degraded

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    try:
        api = FakeTwitchAPI(error=_auth_error(401), user_ids={"ch": "u1"})
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert rec.started == []
        assert len(notifier.messages) == 1
        assert "Twitch rejected the app credentials (HTTP 401)" in notifier.messages[0]
        assert "twitch_auth" in degraded()
        api.error = None
        asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
        assert "twitch_auth" not in degraded()
    finally:
        clear_degraded("twitch_auth")


def test_kick_auth_dead_alerts_once_per_episode():
    """A rejected Kick credential stalls loudly, then recovers quietly."""
    from stream_archive.health import clear_degraded, degraded

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["kick:slug"])
    try:
        api = FakeKickAPI(error=_auth_error(401, "https://kick.com/api/v1/channels"))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), api, config))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), api, config))
        assert rec.started == []
        assert len(notifier.messages) == 1
        assert "Kick rejected the app credentials (HTTP 401)" in notifier.messages[0]
        assert "kick_auth" in degraded()
        api.error = None
        asyncio.run(mon.check_channels(FakeTwitchAPI(), api, config))
        assert "kick_auth" not in degraded()
    finally:
        clear_degraded("kick_auth")


def test_kick_edge_wave_stays_silent():
    """A 403 wave on a Kick API call is transient, not dead credentials."""
    from stream_archive.health import degraded

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["kick:slug"])
    api = FakeKickAPI(error=_auth_error(403, "https://kick.com/api/v1/channels"))
    asyncio.run(mon.check_channels(FakeTwitchAPI(), api, config))
    assert rec.started == []
    assert notifier.messages == []
    assert "kick_auth" not in degraded()


def test_kick_token_rejection_alerts():
    """A 403 from the Kick token endpoint means the secret died."""
    from stream_archive.health import clear_degraded, degraded

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config(channels=["kick:slug"])
    try:
        api = FakeKickAPI(error=_auth_error(403, "https://id.kick.com/oauth/token"))
        asyncio.run(mon.check_channels(FakeTwitchAPI(), api, config))
        assert len(notifier.messages) == 1
        assert "kick_auth" in degraded()
    finally:
        clear_degraded("kick_auth")


def test_transport_error_stays_silent():
    """A down network logs only: only rejections page the operator."""
    from stream_archive.health import degraded

    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    config = make_config()
    api = FakeTwitchAPI(error=httpx.ConnectError("boom"), user_ids={"ch": "u1"})
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert notifier.messages == []
    assert degraded() == {}


def test_removing_all_channels_clears_stale_auth_flags():
    """No channels means nothing to stall: empty sweeps drop old flags."""
    from stream_archive.health import clear_degraded, degraded, set_degraded

    mon = make_monitor()
    set_degraded("twitch_auth", "old")
    set_degraded("kick_auth", "old")
    try:
        config = make_config(channels=[])
        asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(), config))
        assert degraded() == {}
    finally:
        clear_degraded("twitch_auth")
        clear_degraded("kick_auth")


def test_twitch_category_filter_skips_disallowed_live_stream():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "Music"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channel_categories={"twitch:ch": ["Just Chatting"]})

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []
    assert "twitch:ch" not in mon._live_channels


def test_twitch_category_filter_starts_allowed_stream():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "just chatting"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channel_categories={"twitch:ch": ["Just Chatting"]})

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == ["twitch:ch"]


def test_twitch_category_change_stops_live_recording():
    rec = FakeRecorder()
    api = FakeTwitchAPI(streams={"u1": {"title": "T", "game_name": "Just Chatting"}}, user_ids={"ch": "u1"})
    mon = make_monitor(recorder=rec)
    config = make_config(channel_categories={"twitch:ch": ["Just Chatting"]})

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert rec.started == ["twitch:ch"]
    api.streams = {"u1": {"title": "T", "game_name": "Music"}}
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.stopped == ["twitch:ch"]
    assert "twitch:ch" not in mon._live_channels


def test_kick_category_filter_skips_and_stops():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(
        channels=["kick:xqc"],
        channel_categories={"kick:xqc": ["Just Chatting"]},
        kick={"client_id": "c", "client_secret": "s"},
    )
    live_allowed = {"xqc": {"title": "T", "game": "Just Chatting", "is_live": True, "broadcaster_user_id": 1}}
    live_blocked = {"xqc": {"title": "T", "game": "Music", "is_live": True, "broadcaster_user_id": 1}}

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(statuses=live_blocked), config))
    assert rec.started == []

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(statuses=live_allowed), config))
    assert rec.started == ["kick:xqc"]

    asyncio.run(mon.check_channels(FakeTwitchAPI(), FakeKickAPI(statuses=live_blocked), config))
    assert rec.stopped == ["kick:xqc"]


def test_handle_online_respects_category_filter():
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = make_config(channel_categories={"twitch:ch": ["Just Chatting"]})

    asyncio.run(mon.handle_online("twitch:ch", "T", "Music", "u1", config))
    assert rec.started == []
    asyncio.run(mon.handle_online("twitch:ch", "T", "Just Chatting", "u1", config))
    assert rec.started == ["twitch:ch"]


def bound_config(tmp_path, **overrides):
    """A config bound to a real file, so the monitor can store ids in it."""
    cfg = make_config(**overrides)
    (tmp_path / "config.json").write_text(json.dumps(cfg.model_dump(mode="json")))
    return get_config(tmp_path / "config.json")


def test_first_pass_stores_the_resolved_twitch_id(tmp_path):
    """Backfill: a channel added before ids existed gains its id on the
    first monitor pass, in memory and in the file. Without the store, a
    later rename has nothing to anchor to."""
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = bound_config(tmp_path, channels=["twitch:ch"])
    api = FakeTwitchAPI(streams={}, user_ids={"ch": "111"})

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert config.channel_twitch_ids == {"twitch:ch": "111"}
    on_disk = json.loads((tmp_path / "config.json").read_text())
    assert on_disk["channel_twitch_ids"] == {"twitch:ch": "111"}


def test_rename_moves_the_key_and_starts_under_the_new_name(tmp_path):
    """A stored id whose login changed moves the channel key, its
    per-channel entries and the start to the new name in one pass."""
    rec = FakeRecorder()
    notifier = FakeNotifier()
    mon = make_monitor(recorder=rec, notifier=notifier)
    renamed = []

    async def on_renamed(old, new):
        renamed.append((old, new))

    mon.on_renamed = on_renamed
    config = bound_config(
        tmp_path,
        channels=["twitch:old"],
        channel_twitch_ids={"twitch:old": "111"},
        channel_telegram_peers={"twitch:old": -1001},
    )
    api = FakeTwitchAPI(
        streams={"111": {"title": "T", "game_name": "G", "user_login": "newname"}},
        logins={"111": "newname"},
    )

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert config.channels == ["twitch:newname"]
    assert config.channel_twitch_ids == {"twitch:newname": "111"}
    assert config.channel_telegram_peers == {"twitch:newname": -1001}
    assert rec.started == ["twitch:newname"]
    assert rec.started_kwargs[0]["login"] == "newname"
    assert renamed == [("twitch:old", "twitch:newname")]
    assert any("renamed" in m for m in notifier.messages)


def test_rename_during_a_recording_defers_the_key_but_uses_the_new_login(tmp_path):
    """While a recording runs under the old key the key stays, but a
    restart resolves the stream and the chat under the current login.
    The key moves on the first pass after the recording ends."""
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = bound_config(tmp_path, channels=["twitch:old"], channel_twitch_ids={"twitch:old": "111"})
    api = FakeTwitchAPI(
        streams={"111": {"title": "T", "game_name": "G", "user_login": "old"}},
        logins={"111": "old"},
    )
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert rec.started == ["twitch:old"]

    # The account renames and the feed drops without a clean end, so the
    # monitor restarts the capture while the channel counts as live.
    rec._recording.clear()
    api.logins = {"111": "newname"}
    api.streams = {"111": {"title": "T", "game_name": "G", "user_login": "newname"}}
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert config.channels == ["twitch:old"]  # the key move is deferred
    assert rec.started == ["twitch:old", "twitch:old"]
    assert rec.started_kwargs[-1]["login"] == "newname"

    # The stream ends and the recording stops. The next pass moves the key.
    api.streams = {}
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert rec.stopped == ["twitch:old"]
    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))
    assert config.channels == ["twitch:newname"]
    assert config.channel_twitch_ids == {"twitch:newname": "111"}


def test_deleted_account_id_neither_starts_nor_stops(tmp_path):
    """A stored id that Twitch no longer knows counts as unknown, not
    as offline: no start, and a running recording is not stopped."""
    rec = FakeRecorder()
    mon = make_monitor(recorder=rec)
    config = bound_config(tmp_path, channels=["twitch:ch"], channel_twitch_ids={"twitch:ch": "111"})
    api = FakeTwitchAPI(streams={}, logins={})
    mon._live_channels.add("twitch:ch")
    rec._recording["twitch:ch"] = True

    asyncio.run(mon.check_channels(api, FakeKickAPI(), config))

    assert rec.started == []
    assert rec.stopped == []
