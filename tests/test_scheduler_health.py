import asyncio
import logging
import signal

import pytest
from aiohttp import ClientSession, ClientTimeout

from stream_archive import scheduler as scheduler_module
from stream_archive.scheduler import _HEALTH_HOST, _HEALTH_PORT, _start_health_server


def test_health_defaults_are_loopback_and_fixed_port():
    assert _HEALTH_HOST == "127.0.0.1"
    assert _HEALTH_PORT == 9100


def test_healthz_serves_ok():
    async def scenario():
        runner = await _start_health_server(port=0)  # ephemeral port: immune to collisions
        assert runner is not None
        try:
            assert runner.addresses, "health server exposes no bound address"
            host, port = runner.addresses[0][:2]
            # A short timeout fails the test fast when the server never answers.
            async with (
                ClientSession(timeout=ClientTimeout(total=5)) as session,
                session.get(f"http://{host}:{port}/healthz") as resp,
            ):
                assert resp.status == 200
                assert await resp.text() == "ok"
        finally:
            await runner.cleanup()

    asyncio.run(scenario())


def test_readyz_flips_with_ready_flag(monkeypatch):
    # monkeypatch restores the process-wide flag at teardown, so the false
    # readiness of this test cannot leak into another test.
    monkeypatch.setattr(scheduler_module, "_READY", False)

    async def scenario():
        runner = await _start_health_server(port=0)
        assert runner is not None
        try:
            assert runner.addresses, "health server exposes no bound address"
            host, port = runner.addresses[0][:2]
            async with ClientSession(timeout=ClientTimeout(total=5)) as session:
                async with session.get(f"http://{host}:{port}/readyz") as resp:
                    assert resp.status == 503
                    assert await resp.json() == {"ready": False, "degraded": ["starting"]}
                scheduler_module._READY = True
                async with session.get(f"http://{host}:{port}/readyz") as resp:
                    assert resp.status == 200
                    assert await resp.json() == {"ready": True, "degraded": []}
                async with session.get(f"http://{host}:{port}/healthz") as resp:
                    assert resp.status == 200
        finally:
            await runner.cleanup()

    asyncio.run(scenario())


def test_readyz_names_present_problems(monkeypatch):
    """A ready process with a dead credential reads ready but degraded."""
    from stream_archive.health import clear_degraded, set_degraded

    monkeypatch.setattr(scheduler_module, "_READY", True)
    set_degraded("twitch_auth", "Twitch rejected the app credentials (HTTP 401)")
    try:

        async def scenario():
            runner = await _start_health_server(port=0)
            assert runner is not None
            try:
                assert runner.addresses, "health server exposes no bound address"
                host, port = runner.addresses[0][:2]
                async with (
                    ClientSession(timeout=ClientTimeout(total=5)) as session,
                    session.get(f"http://{host}:{port}/readyz") as resp,
                ):
                    assert resp.status == 200
                    assert await resp.json() == {"ready": True, "degraded": ["twitch_auth"]}
            finally:
                await runner.cleanup()

        asyncio.run(scenario())
    finally:
        clear_degraded("twitch_auth")


def test_health_bind_failure_returns_none(caplog):
    """A busy port must degrade to 'no healthcheck', never crash the app."""

    async def scenario():
        blocker = await _start_health_server(port=0)
        assert blocker is not None
        try:
            assert blocker.addresses, "health server exposes no bound address"
            occupied = blocker.addresses[0][1]
            second = await _start_health_server(port=occupied)
            try:
                assert second is None
            finally:
                # A failed test must not leave a second listener running.
                if second is not None:
                    await second.cleanup()
        finally:
            await blocker.cleanup()

    with caplog.at_level("WARNING", logger="stream_archive.scheduler"):
        asyncio.run(scenario())

    warnings = [r for r in caplog.records if r.name == "stream_archive.scheduler" and r.levelno == logging.WARNING]
    assert any("health endpoint unavailable" in r.getMessage() for r in warnings)


def test_missing_config_points_at_setup(monkeypatch, caplog):
    """A first boot with no config.json names the setup command, not a traceback."""

    def _missing() -> object:
        msg = "config.json not found"
        raise FileNotFoundError(msg)

    monkeypatch.setattr(scheduler_module, "get_config", _missing)
    with caplog.at_level("ERROR", logger="stream_archive.scheduler"), pytest.raises(SystemExit) as exc:
        asyncio.run(scheduler_module.run_scheduler())
    assert exc.value.code == 1
    assert "stream-archive-setup" in caplog.text


class _HangingRecorder:
    """A recorder whose close() never returns, like one stuck in an emote fetch."""

    def __init__(self):
        self.closed = False
        self.cancelled = False

    async def close(self):
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        finally:
            self.closed = True


def test_shutdown_bounds_the_recorder_close(monkeypatch):
    """The teardown must not outlast the container's stop grace period.

    The chat finalizer writes its trailer after awaiting the emote fetch, and
    that fetch is bounded per request rather than in total. An unbounded close
    let a slow emote CDN hold shutdown past the grace period, and the process
    was then killed with the chat file still an unterminated .tmp.
    """
    monkeypatch.setattr(scheduler_module, "_SHUTDOWN_DEADLINE_S", 0.05)
    recorder = _HangingRecorder()

    async def scenario():
        await scheduler_module._shutdown(
            health_runner=None,
            kick_webhook=None,
            eventsub=None,
            twitch_api=None,
            kick_api=None,
            recorder=recorder,
            notifier=None,
            updater=None,
            updater_task=None,
            telegram=None,
            youtube_streamer=None,
            shared_http=None,
        )

    asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    assert recorder.cancelled is True
    # The cancellation still ran the close path's cleanup, not just the wait.
    assert recorder.closed is True


class _OrderHub:
    """Upload hub double holding one controllable in-flight task."""

    def __init__(self):
        self._tasks = {}


class _OrderStreamer:
    """YouTube streamer double asserting uploads already cancelled."""

    def __init__(self, hub_task, calls):
        self._hub_task = hub_task
        self._calls = calls

    async def close(self):
        assert self._hub_task.done(), "uploads must cancel before the streamer closes"
        self._calls.append("streamer")


class _OrderNotifier:
    def __init__(self, calls):
        self._calls = calls

    async def notify_shutdown(self):
        pass

    async def close(self):
        self._calls.append("notifier")


def test_shutdown_cancels_uploads_before_streamer_close():
    """In-flight VOD uploads must see a clean cancel, not a closed client.

    The cancel used to run after the streamer and the notifier closed, so
    an upload in flight at shutdown hit a closed httpx client and was
    recorded as failed with an exception log.
    """
    calls = []

    async def scenario():
        hub_task = asyncio.create_task(asyncio.sleep(3600))
        hub = _OrderHub()
        hub._tasks["up1"] = hub_task
        hub_task.add_done_callback(lambda t: hub._tasks.pop("up1", None))
        await scheduler_module._shutdown(
            health_runner=None,
            kick_webhook=None,
            eventsub=None,
            twitch_api=None,
            kick_api=None,
            recorder=None,
            notifier=_OrderNotifier(calls),
            updater=None,
            updater_task=None,
            telegram=None,
            youtube_streamer=_OrderStreamer(hub_task, calls),
            shared_http=None,
            upload_hub=hub,
        )
        assert hub_task.cancelled()

    asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    assert calls == ["streamer", "notifier"]


def test_signal_setup_falls_back_when_the_loop_has_no_signal_handlers(monkeypatch):
    # Windows event loops raise NotImplementedError from add_signal_handler.
    # Startup must not crash there: the setup falls back to plain signal
    # handlers, and a signal still sets the shutdown event.
    async def scenario():
        loop = asyncio.get_running_loop()

        def no_signal_handlers(*args, **kwargs):
            raise NotImplementedError

        monkeypatch.setattr(loop, "add_signal_handler", no_signal_handlers)
        old_int = signal.getsignal(signal.SIGINT)
        old_term = signal.getsignal(signal.SIGTERM)
        try:
            scheduler_module._setup_signal_handlers()
            fallback = signal.getsignal(signal.SIGINT)
            assert callable(fallback) and fallback is not old_int
            fallback(signal.SIGINT, None)
            await asyncio.sleep(0.05)
            assert scheduler_module._shutdown_event is not None
            assert scheduler_module._shutdown_event.is_set()
        finally:
            signal.signal(signal.SIGINT, old_int)
            signal.signal(signal.SIGTERM, old_term)

    asyncio.run(scenario())


def test_second_signal_cancels_the_main_task():
    """The first signal starts shutdown; a second one forces it.

    Regression: every Ctrl+C only logged the same line, so a poll
    pass stuck in connect timeouts (or a teardown step with no
    deadline) could not be interrupted from the terminal.
    """

    async def scenario():
        old_int = signal.getsignal(signal.SIGINT)
        old_term = signal.getsignal(signal.SIGTERM)
        try:
            scheduler_module._setup_signal_handlers()
            dummy = asyncio.create_task(asyncio.sleep(60))
            scheduler_module._main_task = dummy
            try:
                scheduler_module._on_signal(signal.SIGINT)
                assert scheduler_module._shutdown_event is not None
                assert scheduler_module._shutdown_event.is_set()
                assert not dummy.done()

                scheduler_module._on_signal(signal.SIGINT)
                await asyncio.sleep(0.05)
                assert dummy.done() and dummy.cancelled()
            finally:
                dummy.cancel()
                assert scheduler_module._force_exit_handle is not None
                scheduler_module._force_exit_handle.cancel()
        finally:
            signal.signal(signal.SIGINT, old_int)
            signal.signal(signal.SIGTERM, old_term)

    asyncio.run(scenario())
