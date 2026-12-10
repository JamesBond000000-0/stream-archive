import asyncio
import contextlib
import logging
import os
import signal
import time
from typing import Any

from aiohttp import web

from stream_archive import events
from stream_archive.api import ControlAPI
from stream_archive.config import AppConfig, bare_name, get_config, is_kick_channel, is_nico_channel, telegram_enabled
from stream_archive.eventsub import EventSubClient
from stream_archive.http_client import build_http_client
from stream_archive.kick_api import KickAPI
from stream_archive.kick_webhook import KickWebhook
from stream_archive.monitor import Monitor
from stream_archive.mtproto_upload import MtprotoUploader
from stream_archive.nico_api import NicoAPI
from stream_archive.nico_push import NicoPushListener
from stream_archive.nico_session import NicoSessionProvider
from stream_archive.notifier import Notifier, NullNotifier
from stream_archive.recorder import Recorder
from stream_archive.telegram import TelegramController
from stream_archive.telegram_streamer import TelegramLiveStreamer
from stream_archive.twitch_api import TwitchAPI
from stream_archive.updater import UpdateChecker, installed_app_version
from stream_archive.uploads import UploadHub
from stream_archive.webui import WebUI
from stream_archive.youtube_streamer import YouTubeStreamer
from stream_archive.youtube_upload import upload_description, upload_title, youtube_available

logger = logging.getLogger(__name__)

_shutdown_event: asyncio.Event | None = None

_HEALTH_HOST = "127.0.0.1"
_HEALTH_PORT = 9100

#: Interval between retention sweeps of the archive.
_CLEANUP_INTERVAL_SECONDS = 86400.0
#: Retry delay after a failed retention sweep.
_CLEANUP_RETRY_SECONDS = 3600.0

#: Deadline for stopping every capture during shutdown, in seconds. The chat
#: finalizer renames its file after awaiting the emote fetch, and that fetch
#: is bounded per request rather than in total, so a slow emote CDN can hold
#: the teardown past the container's stop grace period and be killed with the
#: chat file still an unterminated .tmp. Smaller than the shipped
#: stop_grace_period (90 s), so the tree gets to finish its own cleanup.
_SHUTDOWN_DEADLINE_S = 60.0

#: Hard cap on the whole teardown, in seconds. The first signal starts
#: the graceful teardown and the recorder close has its own 60 s
#: deadline, but the steps around it (bot stop, push disconnect, API
#: closes) had no bound: on a dead network one of them could wait
#: forever and Ctrl+C again only logged another line. Past this cap
#: the process exits at once. It matches the shipped stop grace
#: period (90 s), so a container sees the same bound either way.
_FORCE_EXIT_S = 90.0

_READY = False  # flips True once recorder and API clients exist; reset at the start of each run

_signal_count = 0
_main_task: asyncio.Task[Any] | None = None
_force_exit_handle: asyncio.TimerHandle | None = None


def _force_exit() -> None:
    logger.error("[scheduler] Shutdown made no progress for %.0fs; exiting now", _FORCE_EXIT_S)
    os._exit(1)


def _on_signal(signum: int) -> None:
    """First signal starts the graceful teardown. A second one cancels
    the main task at once, which interrupts a stuck poll pass and
    jumps to the teardown. The force-exit timer above bounds the
    teardown steps that have no deadline of their own."""
    global _signal_count, _force_exit_handle
    _signal_count += 1
    if _signal_count == 1:
        logger.info("[scheduler] Received signal %s, initiating shutdown...", signum)
        assert _shutdown_event is not None
        _shutdown_event.set()
        _force_exit_handle = asyncio.get_running_loop().call_later(_FORCE_EXIT_S, _force_exit)
        return
    logger.error("[scheduler] Received signal %s again, forcing shutdown...", signum)
    if _main_task is not None and not _main_task.done():
        _main_task.cancel()


def _setup_signal_handlers() -> None:
    global _shutdown_event, _signal_count, _main_task, _force_exit_handle
    _shutdown_event = asyncio.Event()
    _signal_count = 0
    _main_task = asyncio.current_task()
    _force_exit_handle = None

    # A loop signal handler runs as a loop callback. A plain signal.signal
    # handler can set the event between the value check and the waiter of
    # Event.wait(), and the poll loop then misses the wakeup.
    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGTERM, _on_signal, signal.SIGTERM)
        loop.add_signal_handler(signal.SIGINT, _on_signal, signal.SIGINT)
    except NotImplementedError:
        # Windows event loops have no signal handlers. Use plain handlers
        # so Ctrl+C still shuts the app down cleanly.
        def _fallback(signum: int, _frame: object) -> None:
            loop.call_soon_threadsafe(_on_signal, signum)

        signal.signal(signal.SIGINT, _fallback)
        signal.signal(signal.SIGTERM, _fallback)


async def _healthz(request: web.Request) -> web.Response:
    return web.Response(status=200, text="ok")


async def _readyz(request: web.Request) -> web.Response:
    """Readiness for orchestrators. 200 only after clients exist.

    The body names present degradations (full disk, dead credentials),
    so an orchestrator or a status page tells starting apart from broken.
    """
    from stream_archive.health import degraded as _degraded

    if not _READY:
        return web.json_response({"ready": False, "degraded": ["starting"]}, status=503)
    return web.json_response({"ready": True, "degraded": sorted(_degraded())})


async def _start_health_server(host: str = _HEALTH_HOST, port: int = _HEALTH_PORT) -> web.AppRunner | None:
    """Loopback-only liveness endpoint for the container HEALTHCHECK.

    If the bind fails, the app logs a warning and runs without a healthcheck.
    """
    app = web.Application()
    app.router.add_get("/healthz", _healthz)
    app.router.add_get("/readyz", _readyz)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, host, port)
        await site.start()
    except OSError as e:
        await runner.cleanup()
        logger.warning("[scheduler] health endpoint unavailable on %s:%s: %s", host, port, e)
        return None
    return runner


def _profile_image_resolver(twitch_api: TwitchAPI, kick_api: KickAPI, nico_api: NicoAPI) -> Any:
    """Build the Telegram channel photo lookup: channel -> image URL.

    A failure answers None. The streamer treats icons as best effort,
    so a platform outage must not surface in the stream start path.
    A Nico channel reads its own image: a user avatar, or the program
    thumbnail of a one-time program channel.
    """

    async def resolve(channel: str) -> str | None:
        try:
            if is_nico_channel(channel):
                return await nico_api.get_profile_image(bare_name(channel))
            if is_kick_channel(channel):
                return await kick_api.get_profile_image(bare_name(channel))
            return await twitch_api.get_profile_image(bare_name(channel))
        except Exception:
            logger.warning("[scheduler] Profile image lookup failed for %s", channel, exc_info=True)
            return None

    return resolve


def _start_nico_push(
    monitor: Monitor, nico_api: NicoAPI, config: AppConfig, nico_sessions: NicoSessionProvider
) -> NicoPushListener:
    """Build and start the Nico push listener for this run.

    The listener hands each live-start program id to the monitor in its
    own task, so a slow program lookup never stalls the push loop.
    """

    async def _on_live_start(program_id: str) -> None:
        asyncio.create_task(monitor.handle_nico_live_start(program_id, nico_api, config))

    listener = NicoPushListener(config, _on_live_start, sessions=nico_sessions)
    listener.start()
    return listener


async def run_scheduler() -> None:
    global _shutdown_event, _READY
    _setup_signal_handlers()
    # A new run starts unready. The clients and the bot do not exist yet.
    _READY = False

    assert _shutdown_event is not None

    try:
        config = get_config()
    except (FileNotFoundError, ValueError) as e:
        logger.error("[scheduler] Cannot start: %s. Run stream-archive-setup first.", e)
        raise SystemExit(1) from e
    # The feed survives restarts: entries recorded before this boot return.
    events.load(events.feed_path(config.workdir))
    channels = config.channels
    output_mode = config.output_mode

    logger.info("Starting StreamArchive...")
    logger.info("Monitoring channels: %s", ", ".join(channels))
    logger.info("Recording directory: %s", config.recording_dir)
    logger.info("Monitoring interval: %gs", config.monitoring_interval)
    logger.info("Output mode: %s", output_mode)

    shared_http = build_http_client()

    # The guard starts before the first constructor. A constructor that
    # raises must still release what already exists: the shared client, the
    # updater task and the health server. Each name is None until built.
    health_runner: web.AppRunner | None = None
    twitch_api: TwitchAPI | None = None
    notifier: Notifier | None = None
    youtube_streamer: YouTubeStreamer | None = None
    telegram_streamer: TelegramLiveStreamer | None = None
    recorder: Recorder | None = None
    kick_api: KickAPI | None = None
    nico_api: NicoAPI | None = None
    nico_sessions: NicoSessionProvider | None = None
    nico_push: NicoPushListener | None = None
    eventsub: EventSubClient | None = None
    kick_webhook: KickWebhook | None = None
    updater: UpdateChecker | None = None
    updater_task: asyncio.Task[None] | None = None
    telegram: TelegramController | None = None
    mtproto: MtprotoUploader | None = None
    repair_task: asyncio.Task[None] | None = None
    orphan_task: asyncio.Task[None] | None = None
    upload_hub: Any = None
    # Every resource inside the try below shuts down in order. A failed
    # Telegram start, for example, must not leave a recording or a held
    # YouTube broadcast behind.
    try:
        twitch_api = TwitchAPI(config, http=shared_http)
        # Without Telegram tokens the null object drops alerts and the
        # web panel controls the app. Both can run at once otherwise.
        notifier = Notifier(config) if telegram_enabled(config) else NullNotifier()
        # One Nico session provider for every consumer: the API, the
        # push listener, and the recorder all read the same session,
        # so a re-login from any path reaches the others.
        nico_sessions = NicoSessionProvider(config, notifier=notifier)
        health_runner = await _start_health_server()

        # Constructed unconditionally so a live /mode youtube|both always has a
        # streamer available. It only stores paths and creates an httpx client.
        # A missing youtube_token.json is handled per task in _stream_youtube.
        youtube_streamer = YouTubeStreamer(config)
        logger.info("YouTube streaming enabled (privacy: %s)", config.youtube.privacy_status)

        # Built only when the feature is on: the streamer holds a user
        # session, and a mode that never uses it must not need one. The
        # login itself is lazy: the first Telegram restream connects.
        if config.telegram_live.enabled:
            telegram_streamer = TelegramLiveStreamer(config)
            logger.info(
                "Telegram live streaming enabled (auto-create channels: %s)", config.telegram_live.auto_create_channels
            )

        recorder = Recorder(
            config, youtube_streamer, notifier, telegram_streamer=telegram_streamer, nico_sessions=nico_sessions
        )
        monitor = Monitor(recorder, notifier)

        upload_hub = UploadHub()

        def _youtube_runner(channel: str, path: str) -> Any:
            """Runner of one VOD upload: file metadata plus the upload call."""
            from pathlib import Path

            file_path = Path(path)
            title = upload_title(file_path)
            description = upload_description(file_path, channel)

            async def _run(progress: Any) -> str:
                if youtube_streamer is None:
                    msg = "YouTube is not configured"
                    raise RuntimeError(msg)
                result = await youtube_streamer.upload_video_file(path, title, description, progress=progress)
                return result["youtube_url"]

            return _run

        async def _maybe_auto_upload(channel: str, filepath: str) -> None:
            """Start the per-channel YouTube auto-upload of a finished file."""
            try:
                await _auto_upload_file(
                    channel,
                    filepath,
                    config=config,
                    hub=upload_hub,
                    runner_factory=_youtube_runner,
                    notifier=notifier,
                )
            except Exception:
                logger.error("[scheduler] auto-upload submit failed for %s", channel, exc_info=True)

        monitor.on_stopped = _maybe_auto_upload

        kick_api = KickAPI(config, http=shared_http)
        nico_api = NicoAPI(config, http=shared_http, sessions=nico_sessions)

        if telegram_streamer is not None:
            telegram_streamer.set_profile_image_resolver(_profile_image_resolver(twitch_api, kick_api, nico_api))

        eventsub = EventSubClient(twitch_api, monitor, config)
        monitor.on_renamed = eventsub.rename_channel
        kick_webhook = KickWebhook(config, monitor, recorder, kick_api, notifier)

        updater = UpdateChecker(config, notifier, http=shared_http)
        updater_task = asyncio.create_task(updater.run_loop())
        if config.update_check.enabled:
            logger.info("[updater] Update check enabled (every %gh)", config.update_check.interval_hours)
        else:
            logger.info("[updater] Update check disabled")

        if config.mtproto.enabled:
            mtproto = MtprotoUploader(config)
            try:
                await mtproto.connect()
            except Exception:
                logger.warning("[mtproto] Connect failed at startup", exc_info=True)

        telegram = TelegramController(
            config,
            recorder,
            monitor,
            eventsub,
            on_restart=lambda: _shutdown_event.set(),
            updater=updater,
            kick_webhook=kick_webhook,
            http=shared_http,
            mtproto=mtproto,
            uploads=upload_hub,
            youtube_runner=_youtube_runner,
        )
        control_api = ControlAPI(config, telegram, recorder)
        control_api.register_routes(kick_webhook)
        webui = WebUI(config, telegram, recorder, http=shared_http, uploads=upload_hub, youtube_runner=_youtube_runner)
        # The panel and scripts share /api/v1: a live panel session also
        # authenticates there. Sessions end with the panel being off.
        control_api.set_session_checker(lambda request: webui._session_of(request) if config.web.enabled else None)
        webui.register_routes(kick_webhook)
        telegram.bind_live_check(twitch_api, kick_api, nico_api)

        if config.nico.enabled and (nico_sessions.session or nico_sessions.has_credentials):
            nico_push = _start_nico_push(monitor, nico_api, config, nico_sessions)
            logger.info("[scheduler] Nico push listener enabled")

        await eventsub.start()
        await kick_webhook.apply_state()
        if kick_webhook.listening_needed():
            logger.info("[kick_webhook] started (public: %s)", config.endpoint.public_url or "(none)")

        await telegram.start()
        if not telegram_enabled(config):
            logger.info("[scheduler] Telegram bot disabled, the web panel at / controls the app")
        elif config.web.enabled:
            logger.info("[scheduler] Web panel enabled at /, Telegram bot stays on")

        version = installed_app_version() or "unknown"
        try:
            await notifier.notify_startup(config.channels, version)
        except Exception:
            logger.error("[scheduler] notify_startup failed", exc_info=True)
        await eventsub.wait_ready(timeout=15)

        # Ready for orchestrators only now: the signal clients and the bot run.
        _READY = True
        # A kill lands mid-remux, and shutdown skips it, so the boot pass
        # finishes that work in the background with no deadline. Boot never
        # waits for it: multi-GB files take minutes.
        repair_task = asyncio.create_task(_repair_after_boot(recorder))
        orphan_task = asyncio.create_task(recorder.run_orphan_cleanup_loop())
        # A run that died mid-restream leaves its Telegram lives open,
        # and an open call blocks the next stream of that channel. End
        # the leftovers before the first start. The sweep never raises,
        # and this guard keeps even a surprise failure off the start.
        if telegram_streamer is not None and telegram_streamer.enabled:
            try:
                await telegram_streamer.end_leftover_calls()
            except Exception:
                logger.warning("[scheduler] Leftover Telegram live sweep failed", exc_info=True)
        await _run_loop(monitor, twitch_api, kick_api, config, recorder, nico_api=nico_api)
    except asyncio.CancelledError:
        logger.info("[scheduler] Scheduler task cancelled, shutting down")
    finally:
        await _shutdown(
            health_runner=health_runner,
            kick_webhook=kick_webhook,
            eventsub=eventsub,
            twitch_api=twitch_api,
            kick_api=kick_api,
            nico_api=nico_api,
            nico_push=nico_push,
            recorder=recorder,
            notifier=notifier,
            updater=updater,
            updater_task=updater_task,
            telegram=telegram,
            youtube_streamer=youtube_streamer,
            telegram_streamer=telegram_streamer,
            shared_http=shared_http,
            mtproto=mtproto,
            repair_task=repair_task,
            orphan_task=orphan_task,
            upload_hub=upload_hub,
        )


async def _auto_upload_file(
    channel: str,
    filepath: str,
    *,
    config: AppConfig,
    hub: Any,
    runner_factory: Any,
    notifier: Any,
) -> None:
    """Submit one finished file to the YouTube hub when its channel opts in.

    The manual surfaces (Telegram, panel) validate before they submit; the
    automatic path must hold the same bar, or a gone file becomes a scary
    failure notice and an already-uploaded file uploads twice.
    """
    from pathlib import Path

    from stream_archive.youtube_upload import check_uploadable, read_youtube_url

    if not config.channel_youtube_vod_upload.get(channel):
        return
    if not youtube_available(config):
        logger.warning("[scheduler] Skipping YouTube auto-upload of %s: not authenticated", channel)
        return
    if hub.running_id(filepath) is not None:
        return
    file_path = Path(filepath)
    ok, note = check_uploadable(file_path)
    if not ok:
        logger.info("[scheduler] Skipping YouTube auto-upload of %s: %s", channel, note)
        return
    if read_youtube_url(file_path) is not None:
        return
    name = file_path.name
    runner = runner_factory(channel, filepath)

    async def _run_with_events(progress: Any) -> str:
        events.record("notice", channel, f"YouTube upload started: {name}")
        try:
            url: str = await runner(progress)
        except Exception as e:
            events.record("notice", channel, f"YouTube upload failed: {name}")
            with contextlib.suppress(Exception):
                await notifier.notify(f"\u26a0\ufe0f YouTube upload failed for {channel}: {name} ({e})")
            raise
        events.record("notice", channel, f"YouTube upload done: {name} {url}")
        with contextlib.suppress(Exception):
            await notifier.notify(f"\U0001f4e4 YouTube upload done for {channel}: {url}")
        return url

    hub.submit(channel, filepath, _run_with_events)


async def _repair_after_boot(recorder: Recorder) -> None:
    """Remux captures that a past shutdown left behind. Never raises."""
    try:
        ok, failed = await recorder.repair_pending_remuxes()
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.error("[scheduler] remux repair failed", exc_info=True)
        return
    if ok or failed:
        logger.info("[scheduler] remux repair: %d recovered, %d failed", ok, failed)
    else:
        logger.info("[scheduler] remux repair: nothing pending")


async def _pause(seconds: float) -> None:
    """Sleep, but wake at once when shutdown starts.

    A plain sleep holds the poll loop past a signal, and the teardown then
    runs into the container stop grace period.
    """
    assert _shutdown_event is not None
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(_shutdown_event.wait(), timeout=seconds)


async def _run_loop(
    monitor: Monitor,
    twitch_api: TwitchAPI,
    kick_api: KickAPI,
    config: AppConfig,
    recorder: Recorder,
    nico_api: NicoAPI | None = None,
) -> None:
    """Poll channels until shutdown. Keeps the 5s poll and 86400s restart constants."""
    assert _shutdown_event is not None
    next_cleanup: float | None = None
    while not _shutdown_event.is_set():
        try:
            await monitor.check_channels(twitch_api, kick_api, config, nico_api=nico_api)
        except Exception as e:
            logger.error("[scheduler] Error in check_channels: %s", e, exc_info=True)
            await _pause(5)
            continue

        retention_days = config.retention_days
        if retention_days > 0 and (next_cleanup is None or time.monotonic() >= next_cleanup):
            # A failed cleanup must not kill the daemon. Log it and retry after
            # a backoff, so a broken tree cannot re-walk the archive on every
            # poll tick.
            cleanup_task: asyncio.Task[int] = asyncio.create_task(recorder.cleanup_old_recordings(retention_days))
            shutdown_task: asyncio.Task[bool] = asyncio.create_task(_shutdown_event.wait())
            # The sweep can walk a large archive. Race it against shutdown, so
            # a signal does not wait for the whole sweep and the rest of the
            # teardown fits in the container grace period.
            done, _ = await asyncio.wait({cleanup_task, shutdown_task}, return_when=asyncio.FIRST_COMPLETED)
            if cleanup_task in done:
                shutdown_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await shutdown_task
                try:
                    removed = cleanup_task.result()
                except Exception:
                    logger.error("[scheduler] Retention cleanup failed", exc_info=True)
                    next_cleanup = time.monotonic() + _CLEANUP_RETRY_SECONDS
                else:
                    logger.info("[scheduler] Retention cleanup removed %d expired recording(s)", removed)
                    next_cleanup = time.monotonic() + _CLEANUP_INTERVAL_SECONDS
            else:
                # Shutdown won. Stop the sweep before the teardown closes the
                # recorder: an orphaned sweep would keep unlinking files
                # through the close, and nothing would read its result.
                # Cancellation lands between two deletions, never inside one.
                cleanup_task.cancel()
                await asyncio.gather(cleanup_task, return_exceptions=True)
                logger.info("[scheduler] Shutdown during retention cleanup")

        await _pause(config.monitoring_interval)


async def _shutdown(
    *,
    health_runner: web.AppRunner | None,
    kick_webhook: KickWebhook | None,
    eventsub: EventSubClient | None,
    twitch_api: TwitchAPI | None,
    kick_api: KickAPI | None,
    nico_api: NicoAPI | None = None,
    nico_push: NicoPushListener | None = None,
    recorder: Recorder | None,
    notifier: Notifier | None,
    updater: UpdateChecker | None,
    updater_task: asyncio.Task[None] | None,
    telegram: TelegramController | None,
    youtube_streamer: YouTubeStreamer | None,
    shared_http: Any,
    telegram_streamer: TelegramLiveStreamer | None = None,
    mtproto: MtprotoUploader | None = None,
    repair_task: asyncio.Task[None] | None = None,
    orphan_task: asyncio.Task[None] | None = None,
    upload_hub: Any = None,
) -> None:
    """Close everything in order. Each close has its own guard, so one failure never skips the rest.

    A resource that never got built is None. This method skips it.
    """
    global _READY
    _READY = False
    logger.info("[scheduler] Shutting down, stopping all recordings...")
    if repair_task is not None:
        # A boot repair in flight holds no capture: stop it first so it
        # cannot remux a file the teardown below still owns. Its scratch
        # waits for the next boot.
        try:
            repair_task.cancel()
            await asyncio.gather(repair_task, return_exceptions=True)
        except Exception:
            logger.error("[scheduler] remux repair cancel failed", exc_info=True)
    if orphan_task is not None:
        try:
            orphan_task.cancel()
            await asyncio.gather(orphan_task, return_exceptions=True)
        except Exception:
            logger.error("[scheduler] orphan sweep cancel failed", exc_info=True)
    if notifier is not None:
        try:
            await notifier.notify_shutdown()
        except Exception:
            logger.error("[scheduler] notify_shutdown failed", exc_info=True)
    if updater_task is not None:
        try:
            updater_task.cancel()
            await asyncio.gather(updater_task, return_exceptions=True)
        except Exception:
            logger.error("[scheduler] updater task cancel failed", exc_info=True)
    if nico_push is not None:
        try:
            await nico_push.stop()
        except Exception:
            logger.error("[scheduler] nico push stop failed", exc_info=True)
    # Telegram drives every component that closes below. Stop the bot first,
    # or a command that arrives during the teardown window runs against a
    # closed recorder or API client.
    if telegram is not None:
        try:
            await telegram.stop()
        except Exception:
            logger.error("[scheduler] telegram stop failed", exc_info=True)
    active = telegram._mtproto if telegram is not None else None
    if active is None:
        active = mtproto
    if active is not None or telegram is not None:
        try:
            tasks = list(telegram._mtproto_tasks) if telegram is not None else []
            tasks += list(telegram._youtube_tasks) if telegram is not None else []
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            if active is not None:
                await active.disconnect()
        except Exception:
            logger.error("[scheduler] mtproto disconnect failed", exc_info=True)
    if upload_hub is not None:
        # Cancel VOD uploads before the streamer and the notifier close
        # below: an in-flight upload must see a clean cancel, not a closed
        # httpx client or bot that records it as failed.
        try:
            tasks = list(upload_hub._tasks.values())
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        except Exception:
            logger.error("[scheduler] upload hub cancel failed", exc_info=True)
    if health_runner is not None:
        try:
            await health_runner.cleanup()
        except Exception:
            logger.error("[scheduler] health server cleanup failed", exc_info=True)
    if kick_webhook is not None:
        try:
            # Runs also when only the control API kept the listener alive.
            await kick_webhook.close()
        except Exception:
            logger.error("[scheduler] kick webhook close failed", exc_info=True)
    if eventsub is not None:
        try:
            await eventsub.close()
        except Exception:
            logger.error("[scheduler] eventsub close failed", exc_info=True)
    if twitch_api is not None:
        try:
            await twitch_api.close()
        except Exception:
            logger.error("[scheduler] twitch api close failed", exc_info=True)
    if kick_api is not None:
        try:
            await kick_api.close()
        except Exception:
            logger.error("[scheduler] kick api close failed", exc_info=True)
    if nico_api is not None:
        try:
            await nico_api.close()
        except Exception:
            logger.error("[scheduler] nico api close failed", exc_info=True)
    if recorder is not None:
        deadline = asyncio.timeout(_SHUTDOWN_DEADLINE_S)
        try:
            # Bound the capture teardown. The chat finalizer writes its trailer
            # after awaiting the emote fetch, which is bounded per request and
            # not in total, so an unbounded close() can outlast the container's
            # stop grace period and be killed with the file still a .tmp. A
            # timeout cancels the finalizer, whose CancelledError path writes
            # the trailer without the emote images and renames the file.
            async with deadline:
                await recorder.close()
        except TimeoutError:
            if deadline.expired():
                logger.error(
                    "[scheduler] recorder close exceeded the %.0fs shutdown deadline; "
                    "open chat captures were finalized without their emote images",
                    _SHUTDOWN_DEADLINE_S,
                )
            else:
                # The close raised its own TimeoutError (IRC read, HTTP
                # request). That is its failure, not our deadline.
                logger.error("[scheduler] recorder close failed", exc_info=True)
        except Exception:
            logger.error("[scheduler] recorder close failed", exc_info=True)
    if youtube_streamer is not None:
        try:
            await youtube_streamer.close()
        except Exception:
            logger.error("[scheduler] youtube streamer close failed", exc_info=True)
    if telegram_streamer is not None:
        try:
            await telegram_streamer.close()
        except Exception:
            logger.error("[scheduler] telegram streamer close failed", exc_info=True)
    if notifier is not None:
        try:
            await notifier.close()
        except Exception:
            logger.error("[scheduler] notifier close failed", exc_info=True)
    if updater is not None:
        try:
            await updater.close()
        except Exception:
            logger.error("[scheduler] updater close failed", exc_info=True)
    try:
        await shared_http.aclose()
    except Exception:
        logger.error("[scheduler] shared http close failed", exc_info=True)
    if _force_exit_handle is not None:
        _force_exit_handle.cancel()
    logger.info("[scheduler] Shutdown complete")


def main() -> None:
    """Console entry point for ``stream-archive``.

    Sets up logging and runs the scheduler.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("telegram").setLevel(logging.WARNING)
    # Webhook heartbeats would otherwise log one line per POST.
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
    logging.getLogger("aiohttp.server").setLevel(logging.WARNING)

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run_scheduler())
