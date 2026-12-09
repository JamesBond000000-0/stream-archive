import asyncio
import contextlib
import inspect
import io
import json
import os
import shutil
import subprocess
import threading
import time
import types
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import make_config as valid_config
from streamlink.exceptions import NoStreamsError, PluginError

from stream_archive import disk
from stream_archive.recorder import Recorder, sanitize_filename
from stream_archive.recorder.common import FEED_CHUNK_BYTES, FeedPump
from stream_archive.recorder.core import _ENDED_CLEAN_GRACE_S
from stream_archive.recorder.streamlink_source import _AudioOnlyStream
from stream_archive.recorder.youtube_output import _YOUTUBE_DAILY_BUDGET


@pytest.fixture(autouse=True)
def _no_network_emote_embed(monkeypatch):
    """Keep kick chat finalize offline in recorder tests (embedding is covered in test_kick_chat)."""

    async def noop(client, items):
        return None

    monkeypatch.setattr("stream_archive.recorder.chat_output.embed_images", noop)
    # Clear the shared instance list before every test, so no test sees the
    # recorders of an earlier one.
    FakeChatRecorder.instances.clear()


async def wait_until(condition, timeout=5.0):
    """Poll a condition until it holds. Fails the test when the deadline passes.

    Fire-and-forget finalizers run in their own tasks, so a fixed sleep is
    not reliable on a loaded runner.
    """

    async def _poll() -> None:
        while not condition():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(_poll(), timeout)


def make_config(tmp_path, **overrides):
    """Build a valid config bound to tmp_path.

    The shared defaults differ here: chat recording is off, the recordings
    live under tmp_path, and the config carries a working directory and a
    config path. ``overrides`` win over these defaults.
    """
    cfg = valid_config(
        **{
            "proxy_list": ["httpproxy://u:p@h:1"],
            "recording_dir": str(tmp_path / "recordings"),
            "record_chat": False,
            **overrides,
        }
    )
    cfg._workdir = tmp_path
    cfg._config_path = tmp_path / "config.json"
    return cfg


def make_recorder(tmp_path, monkeypatch, stream=None, **config_overrides):
    """Build a Recorder with the plugin load and the stream resolve stubbed.

    ``stream`` is the factory that builds the fake feed. Tests that need
    another feed pass their own class. The resolve stub reports the plugin
    metadata as (stream, author, title, game).
    """
    rec = Recorder(make_config(tmp_path, **config_overrides))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    factory = FakeStream if stream is None else stream
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (factory(), "author", "Title", "Game"))
    return rec


def seed_finished_entry(rec, channel="ch", *, stream=None, **fields):
    """Seed an entry whose recording task ends at once, then return that task.

    ``stream`` builds the coroutine the task runs. The default task ends with
    no data. ``fields`` set the entry keys the test needs.
    """
    entry = {"tasks": [], "youtube_info": None, "kick_chat": None}
    entry.update(fields)
    task = asyncio.create_task(asyncio.sleep(0) if stream is None else stream())
    entry["tasks"] = [task]
    rec._recordings[channel] = entry
    task.add_done_callback(lambda t: rec._on_task_finished(channel, t))
    return task


class FakeChatRecorder:
    instances = []

    def __init__(self, channel, chat_path, title, game, author=None, user_id=None, on_error=None):
        self.channel = channel
        self.chat_path = chat_path
        self.title = title
        self.game = game
        self.author = author
        self.user_id = user_id
        self.on_error = on_error
        self.started = False
        self.stopped = False
        FakeChatRecorder.instances.append(self)

    def start(self):
        self.started = True
        return object()  # task-like sentinel

    async def stop(self):
        self.stopped = True
        return 0


class FakeStream:
    def open(self):
        return io.BytesIO()


class SustainedStream:
    """Feed that keeps returning data until closed.

    FakeStream ends instantly with a clean EOF. Tests use this stream so
    recording tasks stay alive until cancellation.
    """

    def __init__(self, chunk=b"\x00" * 1024):
        self._chunk = chunk
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def open(self):
        return self

    def read(self, n):
        return b"" if self._closed else self._chunk

    def close(self):
        self._closed = True


class FakeNotifier:
    def __init__(self):
        self.messages = []
        self.live = []

    async def notify(self, m):
        self.messages.append(m)

    async def notify_live(self, *a, **k):
        self.live.append((a, k))

    async def notify_offline(self, *a, **k):
        pass


def test_sanitize_filename_replaces_illegal_chars():
    name = 'a<b>c:d"e/f\\g|h?i*j'
    assert sanitize_filename(name) == "a_b_c_d_e_f_g_h_i_j"


def test_sanitize_filename_truncates_to_200():
    name = "x" * 249 + "/"
    result = sanitize_filename(name)
    assert len(result) == 200
    assert result == "x" * 200


def test_resolve_stream_loads_the_configured_plugin_dir(tmp_path):
    """A plugin in plugin_dir must override the built-in plugin of the same name.

    The image keeps the ad-block Twitch plugin in that directory. Without
    the load, the session uses the built-in plugin and the proxy list does
    nothing.
    """
    plugin_dir = tmp_path / "plugins"
    plugin_dir.mkdir()
    (plugin_dir / "twitch.py").write_text(
        "import re\n"
        "from streamlink.plugin import Plugin, pluginmatcher\n"
        "from streamlink.stream.stream import Stream\n"
        "\n"
        "class StubStream(Stream):\n"
        '    __shortname__ = "stub"\n'
        "    def open(self):\n"
        "        return None\n"
        "\n"
        '@pluginmatcher(re.compile(r"https?://(?:www\\.)?twitch\\.tv/(?P<channel>\\w+)"))\n'
        "class Twitch(Plugin):\n"
        "    def _get_streams(self):\n"
        '        return {"best": StubStream(self.session)}\n'
        "\n"
        "__plugin__ = Twitch\n"
    )
    rec = Recorder(make_config(tmp_path))
    # A build without the plugin load reaches the network here. Cap the HTTP
    # timeout so such a build fails this test quickly instead of hanging.
    rec._session.set_option("http-timeout", 0.01)

    stream, _, _, _ = rec._resolve_stream("twitch:channel1", None, None)

    plugin_class = rec._session.resolve_url("https://twitch.tv/channel1")[1]
    assert inspect.getfile(plugin_class) == str(plugin_dir / "twitch.py")  # not the built-in plugin
    assert type(stream).__name__ == "StubStream"


def test_proxy_failure_log_hides_credentials(tmp_path, monkeypatch, caplog):
    """A proxy URL can carry a password, so the log line must not show it."""
    config = make_config(tmp_path)
    config.proxy_list = ["https://user:secret@proxy.example:8080", "https://second.example:8080"]
    rec = Recorder(config)

    class FailingPlugin:
        def __init__(self, session, url, options=None):
            self.options = options

        def streams(self):
            msg = "proxy https://user:secret@proxy.example:8080 refused"
            raise PluginError(msg)

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FailingPlugin, url))

    with caplog.at_level("WARNING"), pytest.raises(NoStreamsError):
        rec._resolve_stream("twitch:channel1", None, None)

    assert "secret" not in caplog.text
    assert "https://***@proxy.example:8080" in caplog.text


def test_start_success(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch)

    async def scenario():
        assert await rec.start("ch") is True
        assert "ch" in rec._recordings
        assert rec._recordings["ch"]["filepath"].startswith(str(tmp_path / "recordings" / "ch"))
        assert rec._recordings["ch"]["filepath"].endswith(".ts")
        await rec.stop("ch")

    asyncio.run(scenario())


def test_start_uses_per_channel_override(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.channel_output_modes = {"twitch:ch": "youtube"}
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("twitch:ch") is True
        assert rec._recordings["twitch:ch"]["filepath"] is None
        await rec.stop("twitch:ch")

        assert await rec.start("other") is True
        assert rec._recordings["other"]["filepath"] is not None
        await rec.stop("other")

    asyncio.run(scenario())


def test_start_nostreams_returns_false(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    def raise_nostreams(*a):
        raise NoStreamsError()

    monkeypatch.setattr(rec, "_resolve_stream", raise_nostreams)

    assert asyncio.run(rec.start("ch")) is False
    assert "ch" not in rec._recordings


class FakePlugin:
    author = "author"
    title = "Title"
    category = "Game"

    def __init__(self, session, url, options):
        self.session = session
        self.url = url
        self.options = options

    def streams(self):
        msg = "streams() not scripted"
        raise AssertionError(msg)


def _make_proxy_config(tmp_path, proxies):
    config = make_config(tmp_path)
    config.proxy_list = proxies
    return config


def test_resolve_stream_tries_next_proxy_on_plugin_error(tmp_path, monkeypatch):
    rec = Recorder(_make_proxy_config(tmp_path, ["httpproxy://u:p@h:1", "https://proxy2.example.com"]))
    calls = []
    stream = FakeStream()

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))

    def scripted_streams(self):
        calls.append(self.options["proxy-playlist"])
        if len(calls) == 1:
            msg = "proxy boom"
            raise PluginError(msg)
        return {"best": stream}

    monkeypatch.setattr(FakePlugin, "streams", scripted_streams)

    best, author, title, game = rec._resolve_stream("ch", None, None)

    assert best is stream
    assert calls == [
        ["httpproxy://u:p@h:1", "https://proxy2.example.com"],
        ["https://proxy2.example.com"],
    ]


def test_resolve_stream_all_proxies_fail_raises_nostreams(tmp_path, monkeypatch):
    rec = Recorder(_make_proxy_config(tmp_path, ["httpproxy://u:p@h:1", "https://proxy2.example.com"]))
    calls = []

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))

    def scripted_streams(self):
        calls.append(self.options["proxy-playlist"])
        msg = "proxy boom"
        raise PluginError(msg)

    monkeypatch.setattr(FakePlugin, "streams", scripted_streams)

    with pytest.raises(NoStreamsError):
        rec._resolve_stream("ch", None, None)

    assert calls == [
        ["httpproxy://u:p@h:1", "https://proxy2.example.com"],
        ["https://proxy2.example.com"],
    ]


def test_resolve_stream_nico_passes_the_user_session(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path, nico={"enabled": True, "user_session": "session-value"}))
    stream = FakeStream()
    seen = {}

    def resolve(url):
        seen["url"] = url
        return ("nicolive", FakePlugin, url)

    monkeypatch.setattr(rec._session, "resolve_url", resolve)

    def scripted_streams(self):
        seen["options"] = self.options
        return {"best": stream}

    monkeypatch.setattr(FakePlugin, "streams", scripted_streams)

    best, author, title, game = rec._resolve_stream("nico:12345", None, None)

    assert best is stream
    # The plugin resolves the channel's user watch page, and the account
    # session reaches it as the user-session option.
    assert seen["url"] == "https://live.nicovideo.jp/watch/user/12345"
    assert seen["options"] == {"user-session": "session-value"}


def test_resolve_stream_nico_uses_email_password_without_a_session(tmp_path, monkeypatch):
    rec = Recorder(
        make_config(tmp_path, nico={"enabled": True, "email": "me@example.com", "password": "test-password"})
    )
    stream = FakeStream()
    seen = {}

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("nicolive", FakePlugin, url))

    def scripted_streams(self):
        seen["options"] = self.options
        return {"best": stream}

    monkeypatch.setattr(FakePlugin, "streams", scripted_streams)

    best, author, title, game = rec._resolve_stream("nico:12345", None, None)

    assert best is stream
    # No session exists, so the plugin gets the account credentials
    # and logs in itself for this resolve.
    assert seen["options"] == {"email": "me@example.com", "password": "test-password"}


def test_resolve_stream_nostreams_not_retried(tmp_path, monkeypatch):
    rec = Recorder(_make_proxy_config(tmp_path, ["httpproxy://u:p@h:1", "https://proxy2.example.com"]))
    calls = []

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))

    def scripted_streams(self):
        calls.append(self.options["proxy-playlist"])
        raise NoStreamsError()

    monkeypatch.setattr(FakePlugin, "streams", scripted_streams)

    with pytest.raises(NoStreamsError):
        rec._resolve_stream("ch", None, None)

    assert len(calls) == 1


def test_start_duplicate_resolves_once(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    calls = {"n": 0}

    def counting_resolve(*a):
        calls["n"] += 1
        return FakeStream(), "author", "Title", "Game"

    monkeypatch.setattr(rec, "_resolve_stream", counting_resolve)

    async def scenario():
        assert await rec.start("ch") is True
        assert await rec.start("ch") is True
        assert calls["n"] == 1
        await rec.stop("ch")

    asyncio.run(scenario())


def test_start_youtube_without_streamer_returns_false(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, output_mode="youtube")  # youtube_streamer defaults to None

    assert asyncio.run(rec.start("ch")) is False
    assert "ch" not in rec._recordings


class RaisingReadStream:
    def open(self):
        class _Fd:
            def read(self, n):
                msg = "read boom"
                raise RuntimeError(msg)

        return _Fd()


class FakeFailingStream:
    def open(self):
        msg = "disk boom"
        raise RuntimeError(msg)


class FakeYouTubeStreamer:
    def __init__(self, create_error=None):
        self.create_error = create_error
        self.status = "live"

    async def create_stream(self, author, title, channel, game):
        if self.create_error:
            raise self.create_error
        return {"youtube_url": "https://youtu.be/x", "rtmp_url": "rtmp://x", "broadcast_id": "b1"}

    async def get_broadcast_status(self, broadcast_id):
        return self.status


class _OneChunk:
    """A feed that sends one chunk and then reaches EOF."""

    def __init__(self):
        self._sent = False

    def open(self):
        return self

    def read(self, n):
        if not self._sent:
            self._sent = True
            return b"x" * 1024
        return b""

    def close(self):
        pass


def test_feed_clean_eof_reports_clean(tmp_path):
    rec = Recorder(make_config(tmp_path))

    class OkStdin:
        def __init__(self):
            self.writes = 0

        def write(self, data):
            self.writes += 1

        async def drain(self):
            pass

        def close(self):
            pass

    stdin = OkStdin()

    async def scenario():
        fd = await rec._open_feed(_OneChunk())
        return await rec._feed(
            "ch", "author", "Title", "Game", fd, None, [types.SimpleNamespace(stdin=stdin)], [], asyncio.Event()
        )

    assert asyncio.run(scenario()) == (True, None)
    assert stdin.writes == 1


def test_feed_read_error_reports_unclean(tmp_path):
    """A source read failure is not an ingest failure, and not a clean end."""
    rec = Recorder(make_config(tmp_path))

    async def scenario():
        fd = await rec._open_feed(RaisingReadStream())
        return await rec._feed("ch", "author", "Title", "Game", fd, None, [], [], asyncio.Event())

    assert asyncio.run(scenario()) == (False, None)


def test_feed_names_a_broken_ingest_and_keeps_disk_bytes(tmp_path):
    """An RTMP write failure names the ingest and keeps the disk bytes.

    A takedown closes the ingest mid-capture. The feed must report the
    ingest as the cause (not the source), and the disk file must hold every
    byte written, so the finalizer archives them.
    """
    rec = Recorder(make_config(tmp_path))

    class FailingStdin:
        def write(self, data):
            raise BrokenPipeError(32, "Broken pipe")

        async def drain(self):
            pass

        def close(self):
            pass

    path = str(tmp_path / "out.ts")
    with open(path, "wb") as file_handle:

        async def scenario():
            fd = await rec._open_feed(_OneChunk())
            return await rec._feed(
                "ch",
                "author",
                "Title",
                "Game",
                fd,
                file_handle,
                [types.SimpleNamespace(stdin=FailingStdin())],
                [],
                asyncio.Event(),
            )

        clean, youtube_error = asyncio.run(scenario())

    assert clean is True
    assert youtube_error is not None
    assert "ingest" in youtube_error.lower()
    assert os.path.getsize(path) == 1024


def test_feed_drops_the_ingest_when_the_broadcast_is_revoked(tmp_path):
    """A revoked broadcast closes the stdin and keeps copying to disk.

    The watcher sets the abandoned event when the broadcast flips to
    revoked. The feed must close the ffmpeg stdin, skip every later RTMP
    write, and still copy the whole source to disk.
    """
    rec = Recorder(make_config(tmp_path))

    class DummyStdin:
        def __init__(self):
            self.writes = 0
            self.closed = False

        def write(self, data):
            self.writes += 1

        async def drain(self):
            pass

        def close(self):
            self.closed = True

    stdin = DummyStdin()
    path = str(tmp_path / "out.ts")
    abandoned = asyncio.Event()
    abandoned.set()
    with open(path, "wb") as file_handle:

        async def scenario():
            fd = await rec._open_feed(_OneChunk())
            return await rec._feed(
                "ch", "author", "Title", "Game", fd, file_handle, [types.SimpleNamespace(stdin=stdin)], [], abandoned
            )

        clean, youtube_error = asyncio.run(scenario())

    assert clean is True
    assert youtube_error is None
    assert stdin.writes == 0
    assert stdin.closed is True
    assert os.path.getsize(path) == 1024


def test_feeder_audio_mode_controls_ffmpeg_args(tmp_path, monkeypatch):
    """Copy mode sends the source audio unchanged; encode mode re-encodes it.

    The argv is the contract. A silent change back to always-encode costs
    one audio encoder per restream, and many restreams run at once.
    """
    seen: list[tuple[str, ...]] = []
    info = {"rtmp_url": "rtmp://example.invalid/live/key"}

    class DummyProc:
        pass

    async def fake_exec(*args, **kwargs):
        # A background task from an earlier test may spawn an ffmpeg for
        # another ingest while this test runs. Keep only this feeder.
        if info["rtmp_url"] in args:
            seen.append(tuple(args))
        return DummyProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        await Recorder(make_config(tmp_path))._spawn_feeder("ch", info)
        cfg = make_config(tmp_path)
        cfg.youtube.audio_mode = "encode"
        await Recorder(cfg)._spawn_feeder("ch", info)

    asyncio.run(scenario())

    copy_args, encode_args = seen
    assert copy_args[copy_args.index("-c:a") + 1] == "copy"
    assert "160k" not in copy_args
    assert encode_args[encode_args.index("-c:a") + 1] == "aac"
    assert encode_args[encode_args.index("-b:a") + 1] == "160k"


def test_feed_retries_once_with_encoded_feeder(tmp_path, monkeypatch):
    """A copy feeder that breaks on write is replaced by an encoded feeder.

    The live feed continues on the same ingest from the next chunk. The
    chunk the broken feeder refused is lost: a live pipe cannot rewind.
    """
    rec = Recorder(make_config(tmp_path))
    info = {"rtmp_url": "rtmp://example.invalid/live/key", "broadcast_id": "b1"}
    rec._recordings["ch"] = {"tasks": [], "youtube_info": info, "filepath": None}

    class ChunkStream:
        def __init__(self):
            self._chunks = [b"one", b"two"]

        def read(self, n):
            return self._chunks.pop(0) if self._chunks else b""

        def close(self):
            pass

    class BrokenStdin:
        def write(self, data):
            raise BrokenPipeError(32, "Broken pipe")

        async def drain(self):
            pass

        def close(self):
            pass

    class RecordingStdin:
        def __init__(self):
            self.writes: list[bytes] = []

        def write(self, data):
            self.writes.append(data)

        async def drain(self):
            pass

        def close(self):
            pass

    recording_stdin = RecordingStdin()
    spare = types.SimpleNamespace(stdin=recording_stdin, stderr=None)
    modes: list[str | None] = []

    async def fake_spawn(channel, youtube_info, audio_mode=None):
        modes.append(audio_mode)
        return spare

    monkeypatch.setattr(rec, "_spawn_feeder", fake_spawn)
    feeders: list = [types.SimpleNamespace(stdin=BrokenStdin(), stderr=None)]

    async def scenario():
        return await rec._feed("ch", "author", "Title", "Game", ChunkStream(), None, feeders, [], asyncio.Event())

    assert asyncio.run(scenario()) == (True, None)
    assert modes == ["encode"]
    assert recording_stdin.writes == [b"two"]
    assert feeders == [spare]


def test_blocked_feed_reads_do_not_starve_default_executor(tmp_path):
    """Blocked restream reads must not occupy the shared default executor.

    More blocked reads than default workers: a probe on the default
    executor still completes. The old loop read through that executor,
    so each blocked read held a worker and the probe never ran.
    """
    rec = Recorder(make_config(tmp_path))
    workers = min(32, (os.cpu_count() or 1) + 4)
    count = workers + 2
    release = threading.Event()
    all_entered = threading.Event()
    entered_lock = threading.Lock()
    entered = 0

    class BlockingStream:
        def read(self, n):
            nonlocal entered
            with entered_lock:
                entered += 1
                if entered == count:
                    all_entered.set()
            release.wait(timeout=10)
            return b""

        def close(self):
            pass

    async def scenario():
        loop = asyncio.get_running_loop()
        tasks = [
            asyncio.create_task(
                rec._feed(f"ch{i}", "author", "Title", "Game", BlockingStream(), None, [], [], asyncio.Event())
            )
            for i in range(count)
        ]
        await wait_until(lambda: all_entered.is_set(), timeout=10)
        probe = await asyncio.wait_for(loop.run_in_executor(None, lambda: 42), timeout=5)
        assert probe == 42
        release.set()
        results = await asyncio.gather(*tasks)
        assert results == [(True, None)] * count

    asyncio.run(scenario())


def test_feed_pump_reads_promptly_from_pipe_like_sources():
    """The pump must not wait for a 256 KiB fill on a plain buffered read.

    Regression: ``read(256 KiB)`` on a buffered pipe (the Nico mux
    output) blocks until the request fills or EOF. The mux pipe then
    stays undrained, the HLS readers fall behind the live edge, and
    their segments expire (404). ``read1`` returns after one raw
    read; a plain ``read`` stays capped at one pipe chunk.
    """

    class PlainSource:
        def __init__(self):
            self.sizes: list[int] = []
            self._sent = False

        def read(self, n):
            self.sizes.append(n)
            if self._sent:
                return b""
            self._sent = True
            return b"data"

    class Read1Source:
        def __init__(self):
            self.sizes: list[int] = []
            self._sent = False

        def read(self, n):
            msg = "read must not be used when read1 exists"
            raise AssertionError(msg)

        def read1(self, n):
            self.sizes.append(n)
            if self._sent:
                return b""
            self._sent = True
            return b"data"

    async def scenario():
        plain = PlainSource()
        pump = FeedPump(plain, None, channel="ch", tag="[test]")
        pump.start()
        try:
            assert await asyncio.wait_for(pump.get(), timeout=5) == b"data"
            assert await asyncio.wait_for(pump.get(), timeout=5) is None
        finally:
            pump.stop()
        # One pipe-capacity chunk per plain read, not a 256 KiB fill.
        assert plain.sizes == [64 * 1024, 64 * 1024]

        read1_source = Read1Source()
        pump = FeedPump(read1_source, None, channel="ch", tag="[test]")
        pump.start()
        try:
            assert await asyncio.wait_for(pump.get(), timeout=5) == b"data"
            assert await asyncio.wait_for(pump.get(), timeout=5) is None
        finally:
            pump.stop()
        assert read1_source.sizes == [FEED_CHUNK_BYTES, FEED_CHUNK_BYTES]

    asyncio.run(scenario())


def test_recording_task_failure_removes_entry(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, stream=FakeFailingStream)

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert not rec.is_recording("ch")
        assert "ch" not in rec._recordings

    asyncio.run(scenario())


class EndingYouTubeStreamer(FakeYouTubeStreamer):
    def __init__(self):
        super().__init__()
        self.ended = []
        self.create_count = 0

    async def create_stream(self, author, title, channel, game):
        self.create_count += 1
        return await super().create_stream(author, title, channel, game)

    async def end_stream(self, broadcast_id):
        self.ended.append(broadcast_id)


def test_clean_task_end_removes_entry_and_ends_broadcast(tmp_path, monkeypatch):
    """A clean stream end releases the entry and completes the broadcast.

    When a feed stall ends in a streamlink EOF, the recorder releases the
    entry and flags the end as clean. The monitor then skips restart attempts
    until the offline event arrives. The YouTube broadcast transitions to
    complete instead of lingering.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        task = seed_finished_entry(rec, youtube_info={"broadcast_id": "b1"})
        await task
        await wait_until(lambda: "ch" not in rec._recordings and bool(yt.ended))
        assert "ch" not in rec._recordings
        assert rec.ended_clean("ch")
        assert yt.ended == ["b1"]

    asyncio.run(scenario())


def test_clean_end_flag_set_before_finalize(tmp_path, monkeypatch):
    """A clean task end flags the clean end before the finalize completes.

    The remux of a large file takes seconds. The monitor tick runs in
    that window and must see the clean end. Otherwise it restarts a dead
    feed and sends a start-failure alert for a stream that just ended.
    """
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated_finalize(channel, entry, chat_recorder):
        entered.set()
        await release.wait()

    monkeypatch.setattr(rec, "_finalize_entry", gated_finalize)

    async def scenario():
        task = seed_finished_entry(rec)
        await asyncio.wait_for(entered.wait(), 5.0)
        assert not rec.is_recording("ch")
        assert rec.ended_clean("ch")
        release.set()
        await wait_until(lambda: not rec._bg_tasks)
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


def test_failed_task_end_not_flagged_clean(tmp_path, monkeypatch):
    """A task that ends with an exception must not look like a clean end.

    The monitor has to restart the channel after such a task death.
    """
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        async def boom():
            msg = "stream interrupted"
            raise RuntimeError(msg)

        task = seed_finished_entry(rec, stream=boom)
        await asyncio.gather(task, return_exceptions=True)
        await wait_until(lambda: "ch" not in rec._recordings)
        assert "ch" not in rec._recordings
        assert not rec.ended_clean("ch")

    asyncio.run(scenario())


def test_start_fails_when_resolution_passes_its_deadline(tmp_path, monkeypatch):
    """A stream resolution that never returns must fail the start.

    Resolution talks to Twitch through proxies, and a half-open
    connection can hold it forever. Before the start had a deadline,
    the monitor pass that called it stalled with it, and every other
    channel waited behind it.
    """
    rec = make_recorder(tmp_path, monkeypatch, output_mode="disk")
    gate = threading.Event()
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: gate.wait(30))
    monkeypatch.setattr("stream_archive.recorder.core._RESOLVE_TIMEOUT_S", 0.2, raising=False)

    async def scenario():
        ok = await asyncio.wait_for(rec.start("ch"), timeout=5)
        assert ok is False
        assert "ch" not in rec._recordings

    asyncio.run(scenario())


def test_clean_end_flag_cleared_on_restart(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, stream=SustainedStream, output_mode="disk")

    async def scenario():
        rec._ended_clean["ch"] = time.monotonic()
        assert await rec.start("ch") is True
        assert not rec.ended_clean("ch")
        await rec.stop("ch")

    asyncio.run(scenario())


def test_clean_end_latch_expires_after_grace(tmp_path):
    rec = Recorder(make_config(tmp_path))
    rec._ended_clean["ch"] = time.monotonic() - _ENDED_CLEAN_GRACE_S - 1
    assert not rec.ended_clean("ch")  # expired -> monitor restarts instead of suppressing
    assert "ch" not in rec._ended_clean  # expired entries are lazily popped
    assert rec.pop_ended_clean_path("ch") is None  # expiry drops the path too


def test_clean_end_remembers_final_filepath_and_pops_once(tmp_path, monkeypatch):
    """A clean task end remembers the finalized path for the monitor hook.

    The feed that ends on its own releases its entry before the offline
    event arrives, so stop() answers None. Without the remembered path the
    auto-upload hook would never fire on that path.
    """
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        target = tmp_path / "f.mp4"
        target.write_bytes(b"x" * 10)
        task = seed_finished_entry(rec, filepath=str(target), mode="disk")
        await task
        await wait_until(lambda: "ch" not in rec._recordings)
        assert rec.pop_ended_clean_path("ch") == str(target)
        assert rec.pop_ended_clean_path("ch") is None  # each path hands out once

    asyncio.run(scenario())


def test_live_stop_and_start_discard_remembered_path(tmp_path, monkeypatch):
    """A live stop or a new start supersedes a remembered clean end."""
    rec = make_recorder(tmp_path, monkeypatch, output_mode="disk")

    async def scenario():
        assert await rec.start("ch") is True
        rec._ended_clean_path["ch"] = "/old.mp4"
        await rec.stop("ch")
        assert rec.pop_ended_clean_path("ch") is None
        rec._ended_clean_path["ch"] = "/old.mp4"
        assert await rec.start("ch") is True
        assert rec.pop_ended_clean_path("ch") is None
        await rec.stop("ch")

    asyncio.run(scenario())


def test_remove_if_inactive_drops_youtube_sidecar(tmp_path):
    """Deleting a recording forgets its remembered YouTube URL too."""
    import os

    from stream_archive.youtube_upload import read_youtube_url, write_youtube_url, youtube_sidecar

    rec = Recorder(make_config(tmp_path))
    target = tmp_path / "show.mp4"
    target.write_bytes(b"x" * 10)
    write_youtube_url(target, "https://www.youtube.com/watch?v=vid1")
    assert rec._remove_if_inactive(target, set()) == 10
    assert not target.exists()
    assert not youtube_sidecar(target).exists()

    live = tmp_path / "live.mp4"
    live.write_bytes(b"x" * 10)
    write_youtube_url(live, "https://www.youtube.com/watch?v=vid2")
    assert rec._remove_if_inactive(live, {os.path.realpath(live)}) is None
    assert read_youtube_url(live) == "https://www.youtube.com/watch?v=vid2"


def test_reserve_start_blocks_when_capacity_taken(tmp_path):
    """reserve_start holds a capacity slot atomically.

    Two simultaneous go-lives cannot both pass max_concurrent_recordings.
    """
    config = make_config(tmp_path)
    config.max_concurrent_recordings = 1
    rec = Recorder(config)
    reason = (
        f"concurrent recording limit reached ({config.max_concurrent_recordings}/{config.max_concurrent_recordings})"
    )

    async def scenario():
        results = await asyncio.gather(rec.reserve_start("ch"), rec.reserve_start("other"))
        # Both passing would expose a check-then-act race between the
        # capacity check and the reservation.
        assert results.count(None) == 1
        assert [r for r in results if r is not None] == [reason]
        winner = "ch" if results[0] is None else "other"
        rec.release_start(winner)
        # The freed slot takes the next reservation.
        assert await rec.reserve_start("other") is None

    asyncio.run(scenario())


def test_session_rides_through_playlist_stalls(tmp_path):
    rec = Recorder(make_config(tmp_path))
    assert rec._session.get_option("stream-segmented-queue-deadline") == 10


def test_youtube_daily_budget_blocks_and_releases(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    # Every creation inside the rolling 24h window: shared across channels.
    budget = _YOUTUBE_DAILY_BUDGET
    rec._youtube_starts = [time.time() - i * 60 for i in range(budget)]
    reason = rec.youtube_restart_blocked_reason("kick:a")
    assert reason is not None
    assert "daily broadcast limit" in reason
    assert f"{budget}/{budget}" in reason
    assert rec.youtube_restart_blocked_reason("kick:b") is not None  # global, not per channel
    # One slot ages out of the window: recording is allowed again.
    rec._youtube_starts[0] = time.time() - 90000
    assert rec.youtube_restart_blocked_reason("kick:a") is None


def test_youtube_daily_budget_ignores_disk_mode(tmp_path):
    rec = Recorder(make_config(tmp_path))  # output_mode disk
    rec._youtube_starts = [time.time() - i * 60 for i in range(_YOUTUBE_DAILY_BUDGET)]
    assert rec.youtube_restart_blocked_reason("ch") is None


def test_quick_youtube_end_sets_restart_backoff(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def finish_with(lifetime_s):
        task = seed_finished_entry(
            rec,
            youtube_info={"broadcast_id": "b1"},
            mode="youtube",
            started_at=time.monotonic() - lifetime_s,
        )
        await task

    asyncio.run(finish_with(10))
    first = rec._backoff_until["ch"]
    assert "restarting in" in rec.youtube_restart_blocked_reason("ch")

    asyncio.run(finish_with(10))
    second = rec._backoff_until["ch"]
    assert second > first  # exponential growth

    asyncio.run(finish_with(300))
    assert rec.youtube_restart_blocked_reason("ch") is None  # long recording resets


def test_disk_end_no_backoff(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))  # output_mode disk
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        task = seed_finished_entry(rec, mode="disk", started_at=time.monotonic() - 10)
        await task

    asyncio.run(scenario())
    assert rec.youtube_restart_blocked_reason("ch") is None


def test_youtube_create_failure_propagates_and_removes_entry(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(create_error=RuntimeError("boom")))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert not rec.is_recording("ch")

    asyncio.run(scenario())


def test_youtube_quota_error_falls_back_to_disk(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(
        config,
        youtube_streamer=FakeYouTubeStreamer(create_error=RuntimeError("The user has exceeded their quota")),
    )
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        assert rec.is_recording("ch")
        # The quota fallback to disk runs on its own task: poll for the path.
        await wait_until(lambda: rec._recordings["ch"]["filepath"] is not None)
        assert rec._recordings["ch"]["filepath"].startswith(str(tmp_path / "recordings" / "ch"))
        await rec.stop("ch")

    asyncio.run(scenario())


def test_youtube_rate_limit_alert_keeps_the_title_on_one_line(tmp_path, monkeypatch):
    """A hostile stream title must not forge extra lines in the rate-limit alert."""
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    notifier = FakeNotifier()
    rec = Recorder(
        config,
        youtube_streamer=FakeYouTubeStreamer(create_error=RuntimeError("The user has exceeded their quota")),
        notifier=notifier,
    )
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(
        rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Win\nOffline: twitch:other", "Game")
    )

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: len(notifier.messages) > 0)
        await rec.stop("ch")

    asyncio.run(scenario())

    assert len(notifier.messages) == 1
    assert "Win Offline: twitch:other" in notifier.messages[0]
    assert "Win\nOffline" not in notifier.messages[0]


def test_youtube_output_failure_alerts_with_redacted_cause(tmp_path, monkeypatch):
    """A dead ingest alerts the operator without leaking the stream key.

    A takedown closes the RTMP connection, so ffmpeg exits bad with the
    ingest URL in stderr. The alert must name the channel and the cause,
    and must carry the redacted URL, never the key.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    notifier = FakeNotifier()
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), notifier=notifier)
    rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": None}

    class DummyStdin:
        def write(self, data):
            pass

        async def drain(self):
            pass

        def close(self):
            pass

    class FailingStderr:
        def __init__(self, lines):
            self._lines = lines

        def __aiter__(self):
            async def gen():
                for line in self._lines:
                    yield line

            return gen()

    class FailingProcess:
        stdin = DummyStdin()
        stderr = FailingStderr(
            [
                b"av_interleaved_write_frame(): Broken pipe",
                b"[rtmp @ 0x1] Failed to open rtmp://a.rtmp.youtube.com/live2/secret-key",
            ]
        )
        returncode = 1

    async def fake_exec(*args, **kwargs):
        return FailingProcess()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        await rec._stream_youtube("ch", "author", "Title", "Game", FakeStream(), None)

    asyncio.run(scenario())

    assert len(notifier.messages) == 1
    alert = notifier.messages[0]
    assert "YouTube restream failed for ch." in alert
    assert "secret-key" not in alert
    assert "live2/***" in alert


def test_revoked_broadcast_alerts_once_while_ingest_runs(tmp_path, monkeypatch):
    """A takedown with a healthy ingest alerts once and keeps recording.

    YouTube revokes the watch page but leaves RTMP open, so ffmpeg never
    errors and the pipe stays clean. The status poll must catch the
    revoked state and alert exactly once while the capture runs on.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    notifier = FakeNotifier()
    streamer = FakeYouTubeStreamer()
    streamer.status = "revoked"
    rec = Recorder(config, youtube_streamer=streamer, notifier=notifier)
    rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": None}
    monkeypatch.setattr("stream_archive.recorder.youtube_output._STATUS_POLL_S", 0.01)

    class SlowEof:
        def __init__(self):
            self._reads = 0

        def open(self):
            return self

        def read(self, n):
            self._reads += 1
            if self._reads == 1:
                return b"x" * 1024
            time.sleep(0.05)
            return b""

        def close(self):
            pass

    class DummyStdin:
        def write(self, data):
            pass

        async def drain(self):
            pass

        def close(self):
            pass

    class QuietStderr:
        def __aiter__(self):
            async def gen():
                return
                yield

            return gen()

    class HealthyProcess:
        stdin = DummyStdin()
        stderr = QuietStderr()
        returncode = 0

    async def fake_exec(*args, **kwargs):
        return HealthyProcess()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        await rec._stream_youtube("ch", "author", "Title", "Game", SlowEof(), None)

    asyncio.run(scenario())

    assert len(notifier.messages) == 1
    alert = notifier.messages[0]
    assert "YouTube took down the restream for ch." in alert
    assert "no local backup" in alert


def test_spawn_failure_leaks_no_watcher(tmp_path, monkeypatch):
    """A failed ffmpeg spawn must not orphan the broadcast-status watcher.

    The watcher polls for 120s holding the streamer. A missing ffmpeg
    would otherwise leak one such loop per restream attempt.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": None}

    async def failing_exec(*args, **kwargs):
        msg = "ffmpeg is missing"
        raise FileNotFoundError(msg)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", failing_exec)

    async def scenario():
        with pytest.raises(FileNotFoundError, match="ffmpeg is missing"):
            await rec._stream_youtube("ch", "author", "Title", "Game", FakeStream(), None)
        for _ in range(10):
            await asyncio.sleep(0)
        assert len(asyncio.all_tasks()) == 1  # only this task: no orphaned watcher

    asyncio.run(scenario())


def test_revoked_broadcast_stops_ingest_but_finishes_disk(tmp_path, monkeypatch):
    """A revoked ``both`` restream drops the ingest and still archives disk.

    The user's live case: the watch page is gone while RTMP stays open.
    The capture must stop feeding the dead broadcast, copy the whole
    source to disk, alert once, and return normally, so the monitor does
    not restart a restream of flagged content.
    """
    config = make_config(tmp_path)
    config.output_mode = "both"
    notifier = FakeNotifier()
    streamer = FakeYouTubeStreamer()
    streamer.status = "revoked"
    rec = Recorder(config, youtube_streamer=streamer, notifier=notifier)
    rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": None}
    monkeypatch.setattr("stream_archive.recorder.youtube_output._STATUS_POLL_S", 0.01)
    disk_path = str(tmp_path / "disk.ts")

    class SlowEof:
        def __init__(self):
            self._reads = 0

        def open(self):
            return self

        def read(self, n):
            self._reads += 1
            if self._reads == 1:
                return b"x" * 1024
            time.sleep(0.05)
            return b""

        def close(self):
            pass

    class DummyStdin:
        def __init__(self):
            self.writes = 0

        def write(self, data):
            self.writes += 1

        async def drain(self):
            pass

        def close(self):
            pass

    stdin = DummyStdin()

    class QuietStderr:
        def __aiter__(self):
            async def gen():
                return
                yield

            return gen()

    class HealthyProcess:
        stderr = QuietStderr()
        returncode = 0

        def __init__(self):
            self.stdin = stdin

    async def fake_exec(*args, **kwargs):
        return HealthyProcess()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        await rec._stream_youtube("ch", "author", "Title", "Game", SlowEof(), disk_path)

    asyncio.run(scenario())

    assert stdin.writes <= 1
    assert os.path.getsize(disk_path) == 1024
    assert len(notifier.messages) == 1
    assert "YouTube took down the restream for ch." in notifier.messages[0]
    assert "disk recording continues" in notifier.messages[0]


def test_start_records_chat_when_enabled(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch") is True
        entry = rec._recordings["ch"]
        assert entry["chat_task"] is not None
        assert len(FakeChatRecorder.instances) == 1
        cr = FakeChatRecorder.instances[0]
        assert cr.channel == "ch"
        assert cr.started
        assert cr.title == "Title"
        assert cr.game == "Game"
        assert cr.author == "author"
        assert cr.user_id is None
        assert cr.chat_path.startswith(str(tmp_path / "chat" / "ch"))
        assert "Title-" in cr.chat_path
        assert cr.chat_path.endswith(".chat.json")
        await rec.stop("ch")
        assert cr.stopped

    asyncio.run(scenario())


def test_start_chat_disabled(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch)  # record_chat defaults to False in make_config
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch") is True
        assert "chat_task" not in rec._recordings["ch"]
        assert FakeChatRecorder.instances == []
        await rec.stop("ch")

    asyncio.run(scenario())


def test_recording_failure_stops_chat(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, stream=FakeFailingStream, record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch") is True
        await asyncio.sleep(0.1)
        assert not rec.is_recording("ch")
        assert len(FakeChatRecorder.instances) == 1
        assert FakeChatRecorder.instances[0].stopped

    asyncio.run(scenario())


def test_stop_chat_stops_only_chat(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch") is True
        assert rec.is_recording("ch")
        cr = FakeChatRecorder.instances[0]
        assert not cr.stopped
        await rec.stop_chat("ch")
        assert cr.stopped
        assert "chat_recorder" not in rec._recordings["ch"]
        assert rec.is_recording("ch")  # video continues
        await rec.stop("ch")
        assert cr.stopped

    asyncio.run(scenario())


def test_stop_chat_unknown_channel_is_noop(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        await rec.stop_chat("nope")  # must not raise

    asyncio.run(scenario())


def test_stop_chat_platform_kick_keeps_twitch_irc(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch") is True
        cr = FakeChatRecorder.instances[0]
        await rec.stop_chat("ch", "kick")  # kick-only stop must not touch the IRC recorder
        assert not cr.stopped
        assert "chat_recorder" in rec._recordings["ch"]
        await rec.stop("ch")
        assert cr.stopped

    asyncio.run(scenario())


def test_stop_chat_platform_twitch_keeps_kick_buffer(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        await rec.add_kick_chat("kick:xqc", {"content": "kept"})
        await rec.stop_chat("kick:xqc", "twitch")  # twitch-only stop must not finalize kick chat
        assert "kick_chat" in rec._recordings["kick:xqc"]
        state = rec._recordings["kick:xqc"]["kick_chat"]
        # The message is already in the chat file, but the file is not yet in place.
        assert state["writer"].comments == 1
        assert '"kept"' in Path(state["writer"].tmp_path).read_text()
        assert not os.path.exists(state["path"])
        await rec.stop("kick:xqc")
        with open(state["path"]) as f:
            comments = json.load(f)["comments"]
        assert [c["message"]["body"] for c in comments] == ["kept"]

    asyncio.run(scenario())


def test_cancelled_recording_closes_the_late_stream(tmp_path, monkeypatch):
    """A cancelled disk recording must close the stream that opens late.

    The stream open runs on an executor thread, which a cancel cannot stop.
    The patched open holds that thread, so the cancel arrives while the open
    is still in flight and the late handle needs the close callback.
    """
    rec = Recorder(make_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    stream = SustainedStream()
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (stream, "author", "Title", "Game"))

    entering = threading.Event()
    release = threading.Event()
    real_open = SustainedStream.open

    def holding_open(self):
        entering.set()
        release.wait(5)  # bound the hold, so a broken cancel cannot hang the suite
        return real_open(self)

    monkeypatch.setattr(SustainedStream, "open", holding_open)

    async def scenario():
        assert await rec.start("ch") is True
        task = rec._recordings["ch"]["tasks"][0]
        # The open runs on an executor thread, so the loop stays free here.
        await wait_until(entering.is_set)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        release.set()  # the worker thread returns its handle after the cancel
        await wait_until(lambda: stream.closed)

    asyncio.run(scenario())

    assert stream.closed, "a cancelled recording left its stream open"


def test_stop_all_finalizes_chat_for_every_channel(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("ch1") is True
        assert await rec.start("ch2") is True
        assert len(FakeChatRecorder.instances) == 2
        await rec.stop_all()
        assert all(cr.stopped for cr in FakeChatRecorder.instances)

    asyncio.run(scenario())


def test_stop_returns_file_info(tmp_path):
    rec = Recorder(make_config(tmp_path))
    filepath = str(tmp_path / "rec.ts")
    with open(filepath, "wb") as f:
        f.write(b"\0" * 1048577)  # exactly 1 MiB + 1 byte
    rec._recordings["ch"] = {
        "tasks": [],
        "youtube_info": None,
        "filepath": filepath,
    }

    result = asyncio.run(rec.stop("ch"))
    file_info = result["file_info"]
    assert file_info["name"] == "rec.ts"
    assert file_info["size_mb"] == pytest.approx(1.0, abs=0.01)
    mtime = os.stat(filepath).st_mtime
    expected = datetime.fromtimestamp(mtime, tz=UTC).strftime("%d-%m-%Y %H:%M")
    assert file_info["date"] == expected


def test_stop_missing_returns_none(tmp_path):
    rec = Recorder(make_config(tmp_path))
    assert asyncio.run(rec.stop("missing")) is None


def seed_recording(path, mtime):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"data")
    os.utime(path, (mtime, mtime))


def test_cleanup_removes_old_keeps_new(tmp_path):
    rec = Recorder(make_config(tmp_path))
    old = tmp_path / "recordings" / "ch" / "old.ts"
    old_audio = tmp_path / "recordings" / "ch" / "old.m4a"
    new = tmp_path / "recordings" / "ch" / "new.ts"
    t = time.time() - 3 * 86400
    seed_recording(old, t)
    seed_recording(old_audio, t)
    seed_recording(new, time.time())

    removed = asyncio.run(rec.cleanup_old_recordings(2))

    assert removed == 2
    assert not old.exists()
    assert not old_audio.exists()
    assert new.exists()


def test_cleanup_disabled_with_zero_retention(tmp_path):
    rec = Recorder(make_config(tmp_path))
    old = tmp_path / "recordings" / "ch" / "old.ts"
    seed_recording(old, time.time() - 30 * 86400)

    removed = asyncio.run(rec.cleanup_old_recordings(0))

    assert removed == 0
    assert old.exists()


def test_cleanup_resolves_relative_recording_dir(tmp_path):
    config = make_config(tmp_path)
    config.recording_dir = "recordings"
    rec = Recorder(config)
    old = tmp_path / "recordings" / "ch" / "old.ts"
    seed_recording(old, time.time() - 3 * 86400)

    removed = asyncio.run(rec.cleanup_old_recordings(2))

    assert removed == 1
    assert not old.exists()


def test_resolve_stream_preferred_quality(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    s1, s2 = FakeStream(), FakeStream()

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))
    monkeypatch.setattr(FakePlugin, "streams", lambda self: {"best": s1, "720p": s2})

    rec._config.preferred_quality = "720p"
    best, _, _, _ = rec._resolve_stream("ch", None, None)
    assert best is s2

    rec._config.preferred_quality = "1080p"
    best, _, _, _ = rec._resolve_stream("ch", None, None)
    assert best is s1


def test_resolve_stream_per_channel_quality(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    s1, s2 = FakeStream(), FakeStream()

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))
    monkeypatch.setattr(FakePlugin, "streams", lambda self: {"best": s1, "480p": s2})
    rec._config.channel_preferred_qualities = {"twitch:ch": "480p"}
    best, _, _, _ = rec._resolve_stream("twitch:ch", None, None)
    assert best is s2


def test_resolve_stream_audio_only_twitch_native(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    s_best, s_audio = FakeStream(), FakeStream()
    rec._config.preferred_quality = "audio_only"

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("twitch", FakePlugin, url))
    monkeypatch.setattr(FakePlugin, "streams", lambda self: {"best": s_best, "audio_only": s_audio})
    best, _, _, _ = rec._resolve_stream("ch", None, None)
    assert isinstance(best, _AudioOnlyStream)
    assert best._inner is s_audio


def test_resolve_stream_audio_only_kick_falls_back_to_best(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    s_best = FakeStream()
    rec._config.preferred_quality = "audio_only"

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("kick", FakePlugin, url))
    monkeypatch.setattr(FakePlugin, "streams", lambda self: {"best": s_best})
    best, _, _, _ = rec._resolve_stream("kick:xqc", None, None)
    assert isinstance(best, _AudioOnlyStream)
    assert best._inner is s_best  # best keeps the full audio bitrate. worst lowers it.


def test_resolve_stream_audio_only_kick_demux_uses_480p(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    s_best, s_480p = FakeStream(), FakeStream()
    rec._config.preferred_quality = "audio_only"

    monkeypatch.setattr(rec._session, "resolve_url", lambda url: ("kick", FakePlugin, url))
    monkeypatch.setattr(FakePlugin, "streams", lambda self: {"best": s_best, "480p": s_480p})
    best, _, _, _ = rec._resolve_stream("kick:xqc", None, None)
    assert isinstance(best, _AudioOnlyStream)
    assert best._inner is s_480p


def test_remux_ts_to_mp4_replaces_source(tmp_path):
    """A .ts file remuxes to .mp4 and the source is removed."""
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        pytest.skip("ffmpeg not installed")
    src = tmp_path / "cap.ts"
    # Build a tiny valid TS with ffmpeg instead of shipping a fixture.
    gen = subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=64x64:rate=5",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
            "-f",
            "mpegts",
            str(src),
        ],
        capture_output=True,
    )
    if gen.returncode != 0 or not src.exists():
        pytest.skip("cannot generate a TS fixture here")
    from stream_archive.recorder.remux import remux_ts_to_mp4

    out = remux_ts_to_mp4(src)
    assert out is not None and out.suffix == ".mp4"
    assert out.exists()
    assert not src.exists()


def test_remux_skips_non_ts(tmp_path):
    from stream_archive.recorder.remux import remux_ts_to_mp4

    target = tmp_path / "cap.mp4"
    target.write_bytes(b"x")
    assert remux_ts_to_mp4(target) is None
    assert target.exists()
    assert remux_ts_to_mp4(tmp_path / "missing.ts") is None


def test_remux_retries_stale_cached_mp4(tmp_path):
    """A cached .mp4 that fails its probe must not cost the .ts source."""
    from unittest import mock

    from stream_archive.recorder import remux as remux_mod

    src = tmp_path / "cap.ts"
    src.write_bytes(b"v" * 100)
    stale = tmp_path / "cap.mp4"
    stale.write_bytes(b"junk")
    # The mocked ffmpeg run produces no file: stand in for its output.
    scratch = tmp_path / ".tmp" / "cap.mp4"
    scratch.parent.mkdir(parents=True, exist_ok=True)
    scratch.write_bytes(b"v" * 100)
    with (
        mock.patch.object(remux_mod, "_probe_ok", side_effect=[False, True]),
        mock.patch.object(remux_mod, "_run_ffmpeg", return_value=True),
    ):
        out = remux_mod.remux_ts_to_mp4(src)
    assert out == stale
    assert stale.exists()
    assert not src.exists()


def test_finalize_points_entry_at_mp4(tmp_path):
    """_finalize_entry remuxes the disk file and updates the entry path."""
    if shutil.which("ffmpeg") is None:
        pytest.skip("ffmpeg not installed")
    from stream_archive.recorder.remux import remux_target

    cfg = make_config(tmp_path)
    rec = Recorder(cfg)
    src = tmp_path / "cap.ts"
    gen = subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=64x64:rate=5",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
            "-f",
            "mpegts",
            str(src),
        ],
        capture_output=True,
    )
    if gen.returncode != 0:
        pytest.skip("cannot generate a TS fixture here")
    entry = {"filepath": str(src), "tasks": [], "youtube_info": None}
    asyncio.run(rec._finalize_entry("twitch:x", entry, None))
    assert entry["filepath"] == str(remux_target(src))
    assert remux_target(src).exists()
    assert not src.exists()


def test_split_parts_passes_small_file_through(tmp_path):
    if shutil.which("ffmpeg") is None:
        pytest.skip("ffmpeg not installed")
    src = tmp_path / "cap.mp4"
    gen = subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=4:size=64x64:rate=5",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=4",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
            "-movflags",
            "+faststart",
            str(src),
        ],
        capture_output=True,
    )
    if gen.returncode != 0:
        pytest.skip("cannot generate an MP4 fixture here")
    from stream_archive.recorder.remux import split_parts

    half = src.stat().st_size // 2 + 1
    chunks = split_parts(src, chunk_bytes=half)
    assert chunks is not None and len(chunks) == 1 and chunks[0] == src
    assert split_parts(tmp_path / "missing.mp4") is None


def test_split_parts_splits_over_cap_sparse(tmp_path):
    if shutil.which("ffmpeg") is None:
        pytest.skip("ffmpeg not installed")
    from stream_archive.mtproto_upload import MAX_UPLOAD_BYTES
    from stream_archive.recorder.remux import cleanup_split, split_parts

    src = tmp_path / "big.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=2:size=64x64:rate=5",
            "-c:v",
            "libx264",
            "-f",
            "mp4",
            str(src),
        ],
        capture_output=True,
        check=False,
    )
    if not src.exists():
        pytest.skip("cannot generate an MP4 fixture here")

    with open(src, "ab") as f:
        f.truncate(MAX_UPLOAD_BYTES + 1024)
    chunks = split_parts(src)
    assert chunks is not None and len(chunks) == 2
    assert all(c.exists() and c.suffix == ".mp4" for c in chunks)
    cleanup_split(chunks)
    assert not any(c.exists() for c in chunks)
    assert not (tmp_path / "big.split").exists()


def test_audio_only_stream_remuxes_to_fragmented_mp4(tmp_path):
    if shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None:
        pytest.skip("ffmpeg/ffprobe are not installed")
    gen = subprocess.run(
        ["ffmpeg", "-f", "lavfi", "-i", "sine=frequency=440:duration=1", "-c:a", "aac", "-f", "adts", "pipe:1"],
        check=True,
        capture_output=True,
    )

    class AdtsSource:
        def open(self):
            return io.BytesIO(gen.stdout)

    fd = _AudioOnlyStream(AdtsSource()).open()
    chunks = []
    while True:
        chunk = fd.read(65536)
        if not chunk:
            break
        chunks.append(chunk)
    fd.close()
    data = b"".join(chunks)
    assert data  # ffmpeg produced audio-only output
    assert data[4:8] == b"ftyp"  # output is MP4, not raw TS or ADTS
    assert b"moof" in data  # fragments keep a truncated file playable

    out = tmp_path / "out.m4a"
    out.write_bytes(data)
    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(out),
        ],
        check=True,
        capture_output=True,
    )
    assert probe.stdout.strip() == b"aac"

    # A crash-truncated file must stay playable. empty_moov puts the header
    # first. frag_duration cuts new fragments even without video keyframes.
    half = tmp_path / "half.m4a"
    half.write_bytes(data[: len(data) // 2])
    probe_half = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(half),
        ],
        check=True,
        capture_output=True,
    )
    assert float(probe_half.stdout.strip()) > 0
    assert fd._proc.poll() is not None  # close() reaped the process


def test_start_audio_only_forces_disk_mode(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.channel_preferred_qualities = {"twitch:ch": "audio_only"}
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))
    assert rec._effective_mode("twitch:ch") == "disk"

    async def scenario():
        assert await rec.start("twitch:ch") is True
        entry = rec._recordings["twitch:ch"]
        assert entry["mode"] == "disk"
        assert entry["quality"] == "audio_only"
        assert entry["filepath"].endswith(".m4a")

    asyncio.run(scenario())


def test_start_records_mode_and_started_at(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch)

    async def scenario():
        assert await rec.start("ch") is True
        assert rec._recordings["ch"]["mode"] == "disk"
        assert isinstance(rec._recordings["ch"]["started_at"], float)
        await rec.stop("ch")

    asyncio.run(scenario())


def test_restart_applies_new_mode_preserves_metadata(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "disk"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    def resolve(*a):
        return (SustainedStream(), "author", "Title", "Game")

    monkeypatch.setattr(rec, "_resolve_stream", resolve)

    async def scenario():
        assert await rec.start("ch", title="T", game="G") is True
        assert rec._recordings["ch"]["title"] == "T"
        config.output_mode = "youtube"
        assert await rec.restart("ch") is True
        assert rec._recordings["ch"]["mode"] == "youtube"
        assert rec._recordings["ch"]["title"] == "T"
        settings = rec.recording_settings()["ch"]
        assert settings["output_mode"] == "youtube"
        assert settings["preferred_quality"] == "best"
        await rec.stop("ch")

    asyncio.run(scenario())


def test_restart_youtube_sends_youtube_live_notification(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "disk"
    notifier = FakeNotifier()
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    def resolve(*a):
        return (SustainedStream(), "author", "Title", "Game")

    monkeypatch.setattr(rec, "_resolve_stream", resolve)

    async def scenario():
        assert await rec.start("ch") is True
        assert len(notifier.live) == 1
        assert len(notifier.live[0][0]) == 4  # disk-mode start: twitch link only
        config.output_mode = "youtube"
        assert await rec.restart("ch") is True
        await wait_until(lambda: len(notifier.live) == 2)  # the new broadcast link arrives on its own task
        assert len(notifier.live) == 2
        args, _ = notifier.live[1]
        assert args[0] == "ch"
        assert len(args) == 5
        assert args[4] == "https://youtu.be/x"  # new broadcast link
        await rec.stop("ch")

    asyncio.run(scenario())


def test_restart_disk_suppresses_live_notification(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "disk"
    notifier = FakeNotifier()
    rec = Recorder(config, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        assert len(notifier.live) == 1  # from the initial start
        assert await rec.restart("ch") is True
        for _ in range(3):
            await asyncio.sleep(0)  # flush queued callbacks; a late duplicate would land here
        assert len(notifier.live) == 1  # apply-now restart: no extra live notification
        await rec.stop("ch")

    asyncio.run(scenario())


def test_recording_settings_chat_state_twitch(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, stream=SustainedStream, record_chat=True)

    async def scenario():
        assert await rec.start("ch") is True
        assert rec.recording_settings()["ch"]["record_chat"] is True
        await rec.stop_chat("ch")
        assert rec.recording_settings()["ch"]["record_chat"] is False
        await rec.stop("ch")

    asyncio.run(scenario())


def test_restart_not_recording_returns_false(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, stream=SustainedStream)
    assert asyncio.run(rec.restart("ch")) is False


def test_recording_info_reports_duration_and_size(tmp_path):
    rec = Recorder(make_config(tmp_path))
    filepath = tmp_path / "recordings" / "ch" / "rec.ts"
    filepath.parent.mkdir(parents=True, exist_ok=True)
    filepath.write_bytes(b"\0" * (3 * 1024 * 1024))
    rec._recordings["ch"] = {
        "tasks": [],
        "youtube_info": None,
        "filepath": str(filepath),
        "started_at": time.monotonic() - 125,
        "mode": "disk",
    }

    info = rec.recording_info()

    assert len(info) == 1
    assert info[0]["channel"] == "ch"
    assert abs(info[0]["duration_s"] - 125) <= 1
    assert info[0]["size_mb"] == pytest.approx(3.0, abs=0.1)


def test_watchdog_aborts_at_cap_without_delete_oldest(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 5, "delete_oldest": False, "check_interval_s": 0.01}
    notifier = FakeNotifier()
    rec = Recorder(config, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def fake_snapshot(config):
        return {
            "free_gb": 100.0,
            "dir_gb": 6.0,
            "archive_bytes": 6 * 1024**3,
            "archive_gb": 6.0,
            "file_count": 1,
        }

    monkeypatch.setattr("stream_archive.disk.disk_snapshot", fake_snapshot)

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: "ch" not in rec._recordings)
        assert "ch" not in rec._recordings

    asyncio.run(scenario())
    assert any("Stopped recording ch" in m for m in notifier.messages)
    assert any("archive at 5 GB cap" in m for m in notifier.messages)


def test_abort_serializes_with_stop(tmp_path):
    """Watchdog _abort racing monitor stop() on the same channel must tear
    down the recording exactly once, never double-pop the entry."""
    rec = Recorder(make_config(tmp_path))

    async def scenario():
        released = asyncio.Event()

        async def feed():
            await released.wait()  # recording task runs until torn down

        task = asyncio.create_task(feed())
        rec._recordings["ch"] = {"tasks": [task], "youtube_info": None, "kick_chat": None}

        results = await asyncio.gather(rec._abort("ch", "cap"), rec.stop("ch"))
        released.set()

        assert "ch" not in rec._recordings  # removed exactly once
        assert task.cancelled()  # whichever path won the lock tore it down
        # The loser sees no entry. stop() returns None when abort wins, or a
        # result with no file info when stop wins. Either way no RuntimeError
        # surfaces.
        assert results[1] is None or results[1] == {"file_info": None, "youtube_info": None, "filepath": None}

    asyncio.run(scenario())


def test_delete_oldest_to_cap_deletes_oldest(tmp_path):
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 2.5e-6}  # ~2.6 KB cap
    rec = Recorder(config)
    base = tmp_path / "recordings" / "ch"
    base.mkdir(parents=True, exist_ok=True)
    t0 = time.time() - 100
    for i, name in enumerate(["old.m4a", "mid.ts", "new.ts"]):
        p = base / name
        p.write_bytes(b"x" * 1024)
        os.utime(p, (t0 + i, t0 + i))

    removed, freed = asyncio.run(rec.delete_oldest_to_cap())

    assert removed == 1
    assert freed == 1024
    assert not (base / "old.m4a").exists()
    assert (base / "mid.ts").exists()
    assert (base / "new.ts").exists()


def test_delete_oldest_spares_active_recording(tmp_path):
    """Cap deletion must skip the file currently being written.

    Deletion falls through to the next-oldest candidate instead.
    """
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 2.5e-6}  # ~2.6 KB cap
    rec = Recorder(config)
    base = tmp_path / "recordings" / "ch"
    base.mkdir(parents=True, exist_ok=True)
    t0 = time.time() - 100
    for i, name in enumerate(["old.ts", "mid.ts", "new.ts"]):
        p = base / name
        p.write_bytes(b"x" * 1024)
        os.utime(p, (t0 + i, t0 + i))
    rec._recordings["ch"] = {"filepath": str(base / "old.ts")}

    removed, freed = asyncio.run(rec.delete_oldest_to_cap())

    assert (removed, freed) == (1, 1024)
    assert (base / "old.ts").exists()  # active recording is never a deletion candidate
    assert not (base / "mid.ts").exists()  # next-oldest takes the hit instead
    assert (base / "new.ts").exists()


def test_delete_oldest_includes_chat_files(tmp_path):
    """The disk cap counts chat files too, so it deletes the oldest of them."""
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 1.5e-6}  # ~1.6 KB cap
    rec = Recorder(config)
    base = tmp_path / "recordings" / "ch"
    chat = tmp_path / "chat" / "twitch" / "ch"
    t0 = time.time() - 100
    old_chat = chat / "old.chat.json"
    old_chat.parent.mkdir(parents=True, exist_ok=True)
    old_chat.write_bytes(b"x" * 1024)
    os.utime(old_chat, (t0, t0))
    new_recording = base / "new.ts"
    new_recording.parent.mkdir(parents=True, exist_ok=True)
    new_recording.write_bytes(b"x" * 1024)
    os.utime(new_recording, (t0 + 10, t0 + 10))

    removed, freed = asyncio.run(rec.delete_oldest_to_cap())

    assert (removed, freed) == (1, 1024)
    assert not old_chat.exists()  # the oldest archive file goes first
    assert new_recording.exists()


def test_delete_oldest_spares_active_chat_tmp(tmp_path):
    """Deletion must skip the chat file that a live capture writes."""
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 1.5e-6}  # ~1.6 KB cap
    rec = Recorder(config)
    chat = tmp_path / "chat" / "twitch" / "ch"
    chat.mkdir(parents=True, exist_ok=True)
    live = chat / "live.chat.json.tmp"
    idle = chat / "idle.chat.json"
    t0 = time.time() - 100
    live.write_bytes(b"x" * 1024)
    os.utime(live, (t0, t0))
    idle.write_bytes(b"x" * 1024)
    os.utime(idle, (t0 + 10, t0 + 10))

    class LiveChatRecorder:
        chat_path = str(chat / "live.chat.json")

    rec._recordings["ch"] = {"filepath": None, "chat_recorder": LiveChatRecorder()}

    removed, freed = asyncio.run(rec.delete_oldest_to_cap())

    assert (removed, freed) == (1, 1024)
    assert live.exists()  # the in-progress chat file is never a candidate
    assert not idle.exists()  # next-oldest takes the hit instead


def test_disk_snapshot_counts_chat_files(tmp_path):
    config = make_config(tmp_path)
    base = tmp_path / "recordings" / "ch"
    chat = tmp_path / "chat" / "twitch" / "ch"
    sized = 6 * 1024 * 1024
    for path in (base / "a.ts", chat / "a.chat.json", chat / "live.chat.json.tmp"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * sized)

    snap = asyncio.run(disk.disk_snapshot(config))

    assert snap["file_count"] == 1
    assert snap["chat_count"] == 2  # the in-progress .tmp file counts
    assert snap["archive_bytes"] == 3 * sized  # exact total drives the cap checks
    assert snap["dir_gb"] == pytest.approx(0.01, abs=0.005)
    assert snap["chat_gb"] == pytest.approx(0.01, abs=0.005)
    assert snap["archive_gb"] == pytest.approx(0.02, abs=0.005)


def make_kick_config(tmp_path, record_chat=True):
    """Build a config that records the kick channel, with the chat switch set."""
    return make_config(tmp_path, kick={"record_chat": record_chat}, channels=["kick:xqc"], record_chat=True)


class CapturingFakePlugin(FakePlugin):
    instances = []

    def __init__(self, session, url, options):
        super().__init__(session, url, options)
        CapturingFakePlugin.instances.append((url, options))


def test_resolve_stream_kick_uses_plugin_directly(tmp_path, monkeypatch):
    rec = Recorder(make_config(tmp_path))
    stream = FakeStream()
    seen = {}

    def resolve_url(url):
        seen["url"] = url
        return ("kick", CapturingFakePlugin, url)

    monkeypatch.setattr(rec._session, "resolve_url", resolve_url)
    monkeypatch.setattr(CapturingFakePlugin, "streams", lambda self: {"best": stream})
    CapturingFakePlugin.instances.clear()

    best, author, title, game = rec._resolve_stream("kick:xqc", None, None)

    assert best is stream
    assert seen["url"] == "https://kick.com/xqc"
    assert CapturingFakePlugin.instances == [("https://kick.com/xqc", {})]
    assert author == "author"  # plugin metadata wins
    assert title == "Title"
    assert game == "Game"

    # Without plugin metadata, the bare slug is the author fallback.
    monkeypatch.setattr(CapturingFakePlugin, "author", None)
    best, author, title, game = rec._resolve_stream("kick:xqc", None, None)
    assert author == "xqc"


def test_start_twitch_prefixed_uses_twitch_dir(tmp_path, monkeypatch):
    rec = make_recorder(tmp_path, monkeypatch, channels=["twitch:streamer1"], record_chat=True)
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("twitch:streamer1") is True
        entry = rec._recordings["twitch:streamer1"]
        assert entry["filepath"].startswith(str(tmp_path / "recordings" / "twitch" / "streamer1"))
        cr = FakeChatRecorder.instances[0]
        assert cr.channel == "streamer1"  # bare login for IRC JOIN
        assert cr.chat_path.startswith(str(tmp_path / "chat" / "twitch" / "streamer1"))
        assert cr.chat_path.endswith(".chat.json")
        await rec.stop("twitch:streamer1")

    asyncio.run(scenario())


def test_start_kick_uses_kick_dir_and_chat(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path, record_chat=True)
    rec = Recorder(config, notifier=FakeNotifier())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))
    monkeypatch.setattr("stream_archive.recorder.core.ChatRecorder", FakeChatRecorder)

    async def scenario():
        assert await rec.start("kick:xqc") is True
        entry = rec._recordings["kick:xqc"]
        assert entry["filepath"].startswith(str(tmp_path / "recordings" / "kick" / "xqc"))
        assert "Title-" in os.path.basename(entry["filepath"])
        # no Twitch IRC chat recorder for kick channels
        assert FakeChatRecorder.instances == []
        assert "chat_task" not in entry
        # kick chat buffer prepared under chat/kick/xqc/
        assert entry["kick_chat"]["path"].startswith(str(tmp_path / "chat" / "kick" / "xqc"))
        assert entry["kick_chat"]["path"].endswith(".chat.json")
        assert entry["kick_chat"]["channel"] == "kick:xqc"
        assert rec._notifier.live == [(("kick:xqc", "Title", "Game", "https://kick.com/xqc"), {})]
        await rec.stop("kick:xqc")

    asyncio.run(scenario())


def test_start_kick_record_chat_false_skips_buffer(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path, record_chat=False)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        assert "kick_chat" not in rec._recordings["kick:xqc"]
        await rec.stop("kick:xqc")

    asyncio.run(scenario())


def test_start_kick_403_block_warns_once_per_30min(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    notifier = FakeNotifier()
    rec = Recorder(config, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    def blocked(*a):
        msg = "Error while querying Kick API: 403 Forbidden"
        raise PluginError(msg)

    monkeypatch.setattr(rec, "_resolve_stream", blocked)

    async def scenario():
        assert await rec.start("kick:xqc") is False
        assert await rec.start("kick:xqc") is False

    asyncio.run(scenario())

    assert notifier.messages == [
        "\u26a0\ufe0f Kick is blocking requests from this server (anti-bot challenge). "
        "Recording kick:xqc failed: Error while querying Kick API: 403 Forbidden. Will retry automatically. "
        "Install a browser on this host (streamlink then solves the challenge automatically) "
        "or run from a non-blocked IP."
    ]


def test_start_kick_plugin_error_without_403_no_warning(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    notifier = FakeNotifier()
    rec = Recorder(config, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    def other_error(*a):
        msg = "other error"
        raise PluginError(msg)

    monkeypatch.setattr(rec, "_resolve_stream", other_error)

    async def scenario():
        assert await rec.start("kick:xqc") is False

    asyncio.run(scenario())

    assert notifier.messages == []


def test_add_kick_chat_appends_and_stop_writes_file(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))
    payload = {"created_at": "2026-08-13T10:00:00Z", "content": "hello"}

    async def scenario():
        assert await rec.start("kick:xqc") is True
        await rec.add_kick_chat("kick:xqc", payload)
        await rec.add_kick_chat("kick:xqc", {"content": "world"})
        entry = rec._recordings["kick:xqc"]
        chat_path = entry["kick_chat"]["path"]
        await rec.stop("kick:xqc")
        assert os.path.exists(chat_path)
        with open(chat_path) as f:
            data = json.load(f)
        # TwitchDownloader ChatRoot shape
        assert data["FileInfo"]["Version"] == {"Major": 1, "Minor": 4, "Patch": 0}
        assert data["streamer"]["login"] == "xqc"
        assert data["video"]["title"] == "Title"
        assert data["video"]["id"].startswith("kick-xqc-")
        assert len(data["comments"]) == 2
        assert data["comments"][0]["message"]["body"] == "hello"
        assert data["comments"][0]["content_offset_seconds"] >= 0
        assert data["comments"][1]["message"]["body"] == "world"
        assert "embeddedData" not in data  # embed patched off in tests
        assert not os.path.exists(chat_path + ".tmp")

    asyncio.run(scenario())


def test_add_kick_chat_unrecorded_channel_noop(tmp_path, monkeypatch):
    rec = Recorder(make_kick_config(tmp_path))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        await rec.add_kick_chat("kick:other", {"content": "x"})  # must not raise
        assert rec._recordings == {}

    asyncio.run(scenario())


def test_stop_with_empty_kick_chat_writes_no_file(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        chat_path = rec._recordings["kick:xqc"]["kick_chat"]["path"]
        await rec.stop("kick:xqc")
        assert not os.path.exists(chat_path)

    asyncio.run(scenario())


def test_stop_chat_finalizes_kick_chat_midstream(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        chat_path = rec._recordings["kick:xqc"]["kick_chat"]["path"]
        await rec.add_kick_chat("kick:xqc", {"content": "saved"})
        await rec.stop_chat("kick:xqc")
        assert "kick_chat" not in rec._recordings["kick:xqc"]
        assert rec.is_recording("kick:xqc")  # video continues
        with open(chat_path) as f:
            comments = json.load(f)["comments"]
        assert [c["message"]["body"] for c in comments] == ["saved"]
        await rec.stop("kick:xqc")

    asyncio.run(scenario())


def test_kick_chat_written_while_recording(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    rec = Recorder(config)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        state = rec._recordings["kick:xqc"]["kick_chat"]
        await rec.add_kick_chat("kick:xqc", {"created_at": "2026-08-13T10:00:00Z", "content": "live"})
        # The message is on disk before the recording stops, and the final
        # file does not exist yet.
        assert state["writer"].comments == 1
        assert '"live"' in Path(state["writer"].tmp_path).read_text()
        assert not os.path.exists(state["path"])
        await rec.stop("kick:xqc")
        assert not os.path.exists(state["writer"].tmp_path)
        with open(state["path"]) as f:
            comments = json.load(f)["comments"]
        assert [c["message"]["body"] for c in comments] == ["live"]

    asyncio.run(scenario())


def test_kick_chat_open_failure_notifies_and_recording_continues(tmp_path, monkeypatch):
    config = make_kick_config(tmp_path)
    blocker = tmp_path / "chat-blocker"
    blocker.write_text("not a directory")
    config.chat_dir = str(blocker)
    notifier = FakeNotifier()
    rec = Recorder(config, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("kick:xqc") is True
        assert rec.is_recording("kick:xqc")  # a chat failure never stops the video
        await asyncio.sleep(0.05)  # let the notification task run
        await rec.stop("kick:xqc")

    asyncio.run(scenario())
    assert any("Chat capture stopped" in m for m in notifier.messages)


class FakeKeepaliveProc:
    """Keep-alive process stand-in.

    wait() blocks until terminated. If exit_immediately is set, the process
    exits immediately to cover the early-death path.
    """

    def __init__(self, exit_immediately=False):
        self._rc = 1 if exit_immediately else None
        self.terminated = False
        self.killed = False

    @property
    def returncode(self):
        return self._rc

    def terminate(self):
        self.terminated = True
        self._rc = 1

    def kill(self):
        self.killed = True
        self._rc = 1

    async def wait(self):
        while self._rc is None:
            await asyncio.sleep(0.01)
        return self._rc


def test_hold_delays_end_and_reuses_broadcast(tmp_path, monkeypatch):
    """A clean source end defers the broadcast end.

    A return within the hold delay reuses the same broadcast without a
    second create_stream call.
    """
    if shutil.which("ffmpeg") is None:
        pytest.skip("ffmpeg is not installed")
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 60
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def no_keepalive(rtmp_url):
        return None

    monkeypatch.setattr(rec, "_start_keepalive", no_keepalive)

    async def scenario():
        # Feed ends cleanly on its own -> broadcast held, not ended
        assert await rec.start("ch") is True
        for _ in range(200):  # real ffmpeg spawn/EOF takes a few ticks
            if "ch" in rec._held:
                break
            await asyncio.sleep(0.01)
        assert yt.ended == []
        assert "ch" in rec._held
        assert rec._held["ch"]["youtube_info"]["broadcast_id"] == "b1"
        assert rec.ended_clean("ch")
        assert yt.create_count == 1  # the fresh create above

        # Streamer returns within the hold -> same broadcast, no new create
        monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))
        assert await rec.start("ch") is True
        await asyncio.sleep(0.05)
        assert yt.create_count == 1  # no new create: held broadcast reused
        assert rec._recordings["ch"]["youtube_info"]["broadcast_id"] == "b1"
        assert rec._held == {}  # hold consumed by the reuse

        # Stop path also holds instead of ending
        await rec.stop("ch")
        assert yt.ended == []
        assert "ch" in rec._held
        await rec.close()  # flush the hold

    asyncio.run(scenario())
    assert yt.ended == ["b1"]
    assert rec._held == {}


def test_hold_expiry_ends_broadcast(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 0.05
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)

    async def no_keepalive(rtmp_url):
        return None

    monkeypatch.setattr(rec, "_start_keepalive", no_keepalive)

    async def scenario():
        task = seed_finished_entry(rec, youtube_info={"broadcast_id": "b1", "rtmp_url": "rtmp://x"})
        await task
        await asyncio.sleep(0.15)  # beyond the 0.05s hold
        assert yt.ended == ["b1"]
        assert rec._held == {}

    asyncio.run(scenario())


def test_stop_schedules_hold(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 60
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def no_keepalive(rtmp_url):
        return None

    monkeypatch.setattr(rec, "_start_keepalive", no_keepalive)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        await asyncio.sleep(0.05)
        await rec.stop("ch")
        assert yt.ended == []  # deferred
        assert "ch" in rec._held
        await rec.close()  # clean shutdown flushes the hold

    asyncio.run(scenario())
    assert yt.ended == ["b1"]
    assert rec._held == {}


def test_failed_reused_task_ends_immediately(tmp_path, monkeypatch):
    """A reuse whose feed dies again is a dead broadcast: end now, no hold loop."""
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 60
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def no_keepalive(rtmp_url):
        return None

    monkeypatch.setattr(rec, "_start_keepalive", no_keepalive)

    async def scenario():
        async def boom():
            msg = "stream interrupted"
            raise RuntimeError(msg)

        task = seed_finished_entry(
            rec,
            stream=boom,
            youtube_info={"broadcast_id": "b1"},
            mode="youtube",
            started_at=time.monotonic() - 300,  # avoid quick-end backoff noise
            reused=True,
        )
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0.05)
        assert yt.ended == ["b1"]
        assert rec._held == {}

    asyncio.run(scenario())


def test_hold_bypasses_restart_gates(tmp_path, monkeypatch):
    """A pending hold is free to reuse: no new broadcast, so no backoff/budget gate."""
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())

    async def scenario():
        end_task = asyncio.create_task(asyncio.sleep(60))
        rec._held["ch"] = {
            "youtube_info": {"broadcast_id": "b1", "rtmp_url": "rtmp://x"},
            "end_task": end_task,
            "keepalive": None,
        }
        rec._backoff_until["ch"] = time.monotonic() + 999
        rec._youtube_starts = [time.time() - i * 60 for i in range(_YOUTUBE_DAILY_BUDGET)]
        assert rec.youtube_restart_blocked_reason("ch") is None
        end_task.cancel()
        await asyncio.gather(end_task, return_exceptions=True)

    asyncio.run(scenario())


def test_per_channel_hold_override(tmp_path):
    config = make_config(tmp_path)
    rec = Recorder(config)
    config.channel_youtube_hold_seconds = {"twitch:ch": 60}  # keys normalize on assignment
    assert rec._hold_seconds("twitch:ch") == 60
    assert rec._hold_seconds("kick:a") == 0  # no override: global default 0
    config.youtube.hold_seconds = 120
    config.channel_youtube_hold_seconds["twitch:ch"] = 0  # explicit off beats global
    assert rec._hold_seconds("twitch:ch") == 0


def test_bundled_reconnect_clip_present():
    from stream_archive.recorder.youtube_output import _RECONNECT_CLIP

    assert _RECONNECT_CLIP.is_file()
    assert _RECONNECT_CLIP.stat().st_size > 0


def test_start_keepalive_uses_bundled_clip(tmp_path, monkeypatch):
    from stream_archive.recorder.youtube_output import _RECONNECT_CLIP

    rec = Recorder(make_config(tmp_path))
    recorded = []
    fake_proc = object()

    async def fake_exec(*args, **kwargs):
        recorded.append(args)
        return fake_proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    result = asyncio.run(rec._start_keepalive("rtmp://x"))
    assert result is fake_proc
    assert recorded[0] == (
        "ffmpeg",
        "-loglevel",
        "warning",
        "-re",
        "-stream_loop",
        "-1",
        "-i",
        str(_RECONNECT_CLIP),
        "-c:v",
        "copy",
        "-c:a",
        "copy",
        "-f",
        "flv",
        "-flvflags",
        "no_duration_filesize",
        "rtmp://x",
    )

    async def failing_exec(*args, **kwargs):
        msg = "ffmpeg missing"
        raise FileNotFoundError(msg)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", failing_exec)
    assert asyncio.run(rec._start_keepalive("rtmp://x")) is None  # spawn failure -> None, no exception


def test_hold_spawns_keepalive_and_stops_on_expiry(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 0.05
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    proc = FakeKeepaliveProc()

    async def fake_start(rtmp_url):
        return proc

    monkeypatch.setattr(rec, "_start_keepalive", fake_start)

    async def scenario():
        task = seed_finished_entry(rec, youtube_info={"broadcast_id": "b1", "rtmp_url": "rtmp://x"})
        await task
        await asyncio.sleep(0.15)
        assert yt.ended == ["b1"]
        assert rec._held == {}
        assert proc.terminated

    asyncio.run(scenario())


def test_reuse_stops_keepalive(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 60
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        proc = FakeKeepaliveProc()
        rec._held["ch"] = {
            "youtube_info": {"broadcast_id": "b1", "rtmp_url": "rtmp://x"},
            "end_task": asyncio.create_task(asyncio.sleep(60)),
            "keepalive": proc,
        }
        monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))
        assert await rec.start("ch") is True
        for _ in range(3):
            await asyncio.sleep(0)  # flush queued callbacks; a stray creation would land here
        assert yt.create_count == 0  # reuse: no new broadcast created
        assert proc.terminated
        assert rec._recordings["ch"]["youtube_info"]["broadcast_id"] == "b1"
        assert rec._recordings["ch"]["reused"] is True
        await rec.stop("ch")
        await rec.close()

    asyncio.run(scenario())


def test_keepalive_early_death_ends_broadcast(tmp_path, monkeypatch):
    """If the keep-alive feed dies early, end now.

    An example is a rejected broadcast. Do not wait out the full delay.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    config.youtube.hold_seconds = 60
    yt = EndingYouTubeStreamer()
    rec = Recorder(config, youtube_streamer=yt)

    async def dying_keepalive(rtmp_url):
        return FakeKeepaliveProc(exit_immediately=True)

    monkeypatch.setattr(rec, "_start_keepalive", dying_keepalive)

    async def scenario():
        task = seed_finished_entry(rec, youtube_info={"broadcast_id": "b1", "rtmp_url": "rtmp://x"})
        await task
        await asyncio.sleep(0.1)
        assert yt.ended == ["b1"]
        assert rec._held == {}

    asyncio.run(scenario())


def test_start_setup_failure_cleans_registered_entry(tmp_path, monkeypatch):
    """An OSError after registration must not strand a taskless zombie entry.

    If the OS denies makedirs after registration, start returns False and
    nothing stays registered. A retry succeeds once the cause is gone.
    """
    rec = make_recorder(tmp_path, monkeypatch)
    real_makedirs = os.makedirs
    denied = {"on": True}

    def flaky_makedirs(path, *a, **k):
        if denied["on"]:
            msg = f"denied: {path}"
            raise PermissionError(msg)
        return real_makedirs(path, *a, **k)

    monkeypatch.setattr(os, "makedirs", flaky_makedirs)

    async def scenario():
        assert await rec.start("ch") is False
        assert "ch" not in rec._recordings

        denied["on"] = False  # cause removed: the next cycle retries successfully
        assert await rec.start("ch") is True
        assert "ch" in rec._recordings
        await rec.stop("ch")

    asyncio.run(scenario())


def test_cleanup_spares_active_recording(tmp_path):
    """Retention cleanup must not unlink an in-flight .ts file.

    Even when its mtime aged past retention_days, a stalled feed keeps
    writing through its open fd.
    """
    rec = Recorder(make_config(tmp_path))
    old_active = tmp_path / "recordings" / "ch" / "active.ts"
    old_idle = tmp_path / "recordings" / "ch" / "idle.ts"
    t = time.time() - 30 * 86400
    seed_recording(old_active, t)
    seed_recording(old_idle, t)
    rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": str(old_active)}

    removed = asyncio.run(rec.cleanup_old_recordings(7))

    assert removed == 1
    assert old_active.exists()
    assert not old_idle.exists()


def test_cleanup_removes_stale_chat_tmp(tmp_path):
    """A crash leaves a partial .tmp file. Retention must remove it."""
    rec = Recorder(make_config(tmp_path))
    stale = tmp_path / "chat" / "twitch" / "ch" / "crash.chat.json.tmp"
    fresh = tmp_path / "chat" / "twitch" / "ch" / "recent.chat.json.tmp"
    t = time.time() - 30 * 86400
    seed_recording(stale, t)
    seed_recording(fresh, time.time())

    removed = asyncio.run(rec.cleanup_old_recordings(7))

    assert removed == 1
    assert not stale.exists()
    assert fresh.exists()


def test_cleanup_spares_active_chat_file(tmp_path):
    """Retention must not unlink a chat file that a live capture writes."""
    rec = Recorder(make_config(tmp_path))
    chat = tmp_path / "chat" / "twitch" / "ch"
    t = time.time() - 30 * 86400
    live = chat / "live.chat.json.tmp"
    stale = chat / "old.chat.json"
    seed_recording(live, t)
    seed_recording(stale, t)

    class LiveChatRecorder:
        chat_path = str(chat / "live.chat.json")

    rec._recordings["ch"] = {"filepath": None, "chat_recorder": LiveChatRecorder()}

    removed = asyncio.run(rec.cleanup_old_recordings(7))

    assert removed == 1
    assert live.exists()
    assert not stale.exists()


def test_cancelled_start_leaves_no_stale_entry(tmp_path, monkeypatch):
    """A start that nobody waits for must not leave the channel marked as recording.

    A slow live notification gave the caller time to cancel the start. The
    entry then stayed behind without tasks, so every later start
    short-circuited on it and the channel was never recorded again.
    """
    rec = make_recorder(tmp_path, monkeypatch, stream=SustainedStream)

    class BlockingNotifier(FakeNotifier):
        def __init__(self):
            super().__init__()
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def notify_live(self, *a, **k):
            self.entered.set()
            await self.release.wait()

    notifier = BlockingNotifier()
    rec._notifier = notifier

    async def scenario():
        task = asyncio.create_task(rec.start("ch"))
        await notifier.entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert rec.is_recording("ch") is False
        assert rec._recordings == {}
        # The channel can start again, with no stale state in the way.
        notifier.release.set()
        assert await rec.start("ch") is True
        await rec.stop("ch")

    asyncio.run(scenario())


def test_ffmpeg_stderr_log_hides_the_youtube_stream_key(tmp_path, caplog):
    """ffmpeg can echo the ingest URL, which holds the stream key."""
    from stream_archive.recorder.disk_output import DiskOutputMixin

    class FakeStderr:
        def __init__(self, lines):
            self._lines = lines

        def __aiter__(self):
            async def gen():
                for line in self._lines:
                    yield line

            return gen()

    class FakeProcess:
        stderr = FakeStderr([b"[flv @ 0x1] Failed to open rtmp://a.rtmp.youtube.com/live2/secret-key?backup=1\n"])

    class Reader(DiskOutputMixin):
        _config = None

    async def scenario():
        await Reader()._read_ffmpeg_stderr("twitch:ch", FakeProcess())

    with caplog.at_level("INFO"):
        asyncio.run(scenario())

    assert "secret-key" not in caplog.text
    assert "rtmp://a.rtmp.youtube.com/live2/***?backup=1" in caplog.text


def test_start_arms_the_watchdog_even_when_the_cap_is_off(tmp_path, monkeypatch):
    """A cap enabled after a capture started must still apply to that capture.

    The watchdog re-reads the live cap each tick, but it only exists if the
    capture created it. Arming it only when the cap was already set left a
    running capture unmeasured for the rest of its life, and no later start
    decision revisits a channel that is already recording.
    """
    config = make_config(tmp_path)
    config.disk = {"max_total_gb": 0}  # shipped default: cap disabled
    rec = Recorder(config)
    monkeypatch.setattr(
        rec, "_resolve_stream", lambda channel, title, game, login=None: (SustainedStream(), "a", "t", "g")
    )

    async def scenario():
        assert await rec.start("twitch:ch")
        entry = rec._recordings["twitch:ch"]
        assert entry.get("watchdog") is not None
        await rec.close()

    asyncio.run(scenario())


def _kick_capture(rec, channel="kick:ch", title="stream", now="01_01_2026-000000"):
    """Start a real Kick chat capture and detach its entry, as the end paths do.

    ``_start_chat_capture`` is the code that creates the writer and registers
    it; the detach mirrors ``_stop_unlocked`` and ``_on_task_finished``, which
    remove the recording entry before the finalizer renames the file.
    """
    entry: dict = {"tasks": [], "youtube_info": None, "filepath": None}
    entry["started_at"] = time.monotonic()
    rec._recordings[channel] = entry
    rec._start_chat_capture(entry, channel, title, "game", "author", None, title, now)
    rec._recordings.pop(channel)
    return entry


def test_chat_capture_is_protected_between_stop_and_rename(tmp_path):
    """The deletion passes must not unlink a chat file the finalizer still holds.

    Every end path but /chat off removes the recording entry before the
    finalizer writes the trailer, and while the rename is pending the tmp
    file has no other copy anywhere.
    """
    config = make_config(tmp_path)
    config.kick.record_chat = True
    config.disk.max_total_gb = 5e-7  # ~524 B cap, under the idle chat file
    rec = Recorder(config)
    entry = _kick_capture(rec)
    live_tmp = Path(entry["kick_chat"]["writer"].tmp_path)
    idle = live_tmp.parent / "idle.chat.json"
    idle.write_bytes(b"x" * 1024)
    t0 = time.time() - 100
    os.utime(live_tmp, (t0, t0))
    os.utime(idle, (t0 + 10, t0 + 10))

    removed, _ = asyncio.run(rec.delete_oldest_to_cap())

    assert live_tmp.exists(), "the finalizer still holds this file open"
    assert not idle.exists()
    assert removed == 1
    entry["kick_chat"]["writer"].discard()


def test_kick_chat_reaches_a_capture_that_is_finalizing(tmp_path):
    """A signed delivery inside the finalize window belongs in the file.

    add_kick_chat used to resolve the capture through the recording map,
    which every end path empties before the finalizer runs, so a delivery
    answered 200 was dropped with no log line. The finalizer documents the
    opposite contract, and the /chat off path already keeps its entry.
    """
    config = make_config(tmp_path)
    config.kick.record_chat = True
    rec = Recorder(config)
    entry = _kick_capture(rec)
    writer = entry["kick_chat"]["writer"]
    payload = {"message_id": "m1", "content": "hello", "sender": {}, "broadcaster": {}}

    async def scenario():
        await rec.add_kick_chat("kick:ch", payload)
        writer.close({"FileInfo": {}, "streamer": {}, "video": {}})

    asyncio.run(scenario())

    document = json.loads(Path(writer.path).read_text())
    assert len(document["comments"]) == 1


class _StoppedChatRecorder:
    """A Twitch chat capture whose writer is already closed."""

    def __init__(self, chat_path):
        self.chat_path = str(chat_path)

    async def stop(self):
        return None


def test_stop_releases_the_chat_path_for_the_archive_passes(tmp_path):
    """A finished chat file must become deletable again.

    The deletion passes seed their protected set from the open-writer registry.
    Releasing a writer only in the background finalizer left every capture
    stopped through stop()/abort() protected for the rest of the process, so
    the cap and the retention sweep could never reclaim those files.
    """
    config = make_config(tmp_path)
    config.record_chat = True
    config.disk.max_total_gb = 5e-7  # ~524 B cap, under the two files below
    rec = Recorder(config)
    chat = tmp_path / "chat" / "twitch" / "ch"
    chat.mkdir(parents=True, exist_ok=True)
    path = chat / "live.chat.json"
    idle = chat / "idle.chat.json"
    t0 = time.time() - 100
    path.write_bytes(b"x" * 1024)
    idle.write_bytes(b"x" * 1024)
    os.utime(path, (t0, t0))
    os.utime(idle, (t0 + 10, t0 + 10))
    rec._register_chat_paths(str(path))
    rec._recordings["twitch:ch"] = {
        "tasks": [],
        "filepath": None,
        "chat_recorder": _StoppedChatRecorder(path),
    }

    asyncio.run(rec.stop("twitch:ch"))
    removed, _ = asyncio.run(rec.delete_oldest_to_cap())

    assert not path.exists(), "the release must let the cap reclaim the file"
    assert removed == 2


def test_close_keeps_tearing_down_after_a_cancellation(tmp_path):
    """The shutdown deadline must not skip the rest of the recorder teardown.

    close() is cancelled mid-teardown when the deadline fires. CancelledError
    is a BaseException, so the per-channel 'except Exception' guards let it
    escape: the remaining channels keep their ffmpeg/streamlink children and
    open chat writers, and the held broadcasts are never ended.
    """
    config = make_config(tmp_path)
    rec = Recorder(config)
    stopped: list[str] = []
    ended: list[tuple[str, str]] = []

    async def fake_stop(channel, *, finish_media=True):
        if channel == "twitch:a":
            raise asyncio.CancelledError
        stopped.append(channel)

    async def fake_end(channel, broadcast_id):
        ended.append((channel, broadcast_id))

    rec.stop = fake_stop  # type: ignore[method-assign]
    rec._end_broadcast = fake_end  # type: ignore[method-assign]
    rec._recordings.update({"twitch:a": {}, "twitch:b": {}, "twitch:c": {}})
    rec._held["twitch:held"] = {"youtube_info": {"broadcast_id": "bcast-1"}, "end_task": None, "keepalive": None}

    async def scenario():
        with pytest.raises(asyncio.CancelledError):
            await rec.close()

    asyncio.run(scenario())

    assert stopped == ["twitch:b", "twitch:c"]
    assert ended == [("twitch:held", "bcast-1")]
    assert rec._held == {}


def test_cancelled_chat_stop_still_closes_the_writer(tmp_path):
    """A cancelled stop() must still close the chat file.

    stop() waits for the reader before it renames the file, so a cancellation
    delivered there skipped the rename and left the writer holding the only
    copy, while the recorder released the path and let a deletion pass unlink
    it.
    """
    from stream_archive.chat_recorder import ChatRecorder

    chat_path = tmp_path / "chat" / "twitch" / "ch" / "one.chat.json"
    chat_path.parent.mkdir(parents=True, exist_ok=True)
    rec = ChatRecorder("ch", str(chat_path), "title", "game")
    rec._writer.add_comment({"body": "hello"})

    async def scenario():
        async def blocked_reader():
            await asyncio.sleep(3600)

        rec._task = asyncio.ensure_future(blocked_reader())
        await asyncio.sleep(0)
        stop_task = asyncio.ensure_future(rec.stop())
        await asyncio.sleep(0)
        stop_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stop_task
        # Clean up on the same loop: a second asyncio.run cannot adopt
        # a task bound to this loop.
        rec._task.cancel()
        await asyncio.gather(rec._task, return_exceptions=True)

    asyncio.run(scenario())

    assert chat_path.exists(), "the cancelled stop must still rename the file"
    assert json.loads(chat_path.read_text())["comments"][0]["body"] == "hello"


def test_failed_start_discards_the_partial_chat_and_releases_its_path(tmp_path, monkeypatch):
    """A start that fails after the chat capture opened must clean it up.

    Two things must hold: the partial file goes (the capture kept no chat),
    and its path stops being protected only once the writer is closed, so a
    concurrent deletion pass never sees an open file as an archive file.
    """
    config = make_config(tmp_path)
    config.record_chat = True
    config.output_mode = "disk"

    from stream_archive.chat_recorder import ChatRecorder

    def failing_start(self):
        msg = "chat capture could not start"
        raise RuntimeError(msg)

    # The chat writer exists by then, so the failure handler must remove it and
    # release its path.
    monkeypatch.setattr(ChatRecorder, "start", failing_start)
    rec = Recorder(config)
    monkeypatch.setattr(
        rec, "_resolve_stream", lambda channel, title, game, login=None: (SustainedStream(), "a", "t", "g")
    )

    async def scenario():
        assert await rec.start("twitch:ch") is False
        assert rec._chat_paths == set()

    asyncio.run(scenario())

    leftovers = list((tmp_path / "chat").rglob("*.tmp")) if (tmp_path / "chat").exists() else []
    assert leftovers == [], f"a failed start must remove its partial chat file: {leftovers}"


def test_youtube_auth_dead_notifies_and_marks_health(tmp_path, monkeypatch):
    """A dead YouTube token pages the operator instead of only logging."""
    from stream_archive.health import clear_degraded, degraded

    config = make_config(tmp_path)
    config.output_mode = "youtube"
    notifier = FakeNotifier()
    rec = Recorder(
        config,
        youtube_streamer=FakeYouTubeStreamer(
            create_error=RuntimeError(
                "YouTube token expired and cannot be refreshed. Run 'stream-archive-setup-youtube' again."
            )
        ),
        notifier=notifier,
    )
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))
    try:

        async def scenario():
            assert await rec.start("ch") is True
            await wait_until(lambda: not rec.is_recording("ch"))
            assert await rec.start("ch") is True
            await wait_until(lambda: not rec.is_recording("ch"))

        asyncio.run(scenario())
        assert len(notifier.messages) == 1
        assert "YouTube authentication is dead" in notifier.messages[0]
        assert degraded()["youtube_auth"] == "YouTube authentication is dead"
    finally:
        clear_degraded("youtube_auth")


class SplittingStreamer(FakeYouTubeStreamer):
    """A streamer that hands out a new broadcast id for each create."""

    def __init__(self):
        super().__init__()
        self.created = []
        self.ended = []

    async def create_stream(self, author, title, channel, game):
        index = len(self.created) + 1
        info = {
            "youtube_url": f"https://youtu.be/b{index}",
            "rtmp_url": f"rtmp://ingest/b{index}",
            "broadcast_id": f"b{index}",
        }
        self.created.append(info)
        return info

    async def end_stream(self, broadcast_id):
        self.ended.append(broadcast_id)


class PacedStream:
    """A feed that sends a chunk every ``delay`` seconds, then EOF."""

    def __init__(self, chunks=4, delay=0.02):
        self._left = chunks
        self._delay = delay

    def open(self):
        return self

    def read(self, n):
        if self._left <= 0:
            return b""
        self._left -= 1
        time.sleep(self._delay)
        return b"x" * 1024

    def close(self):
        pass


def _split_recorder(tmp_path, monkeypatch, **overrides):
    """Build a recorder whose parts last a fraction of a second."""
    config = make_config(tmp_path, **overrides)
    config.output_mode = "youtube"
    config.youtube.max_broadcast_hours = 0.5  # replaced below with a second-scale value
    yt = SplittingStreamer()
    notifier = FakeNotifier()
    rec = Recorder(config, youtube_streamer=yt, notifier=notifier)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr("stream_archive.recorder.youtube_output._HANDOVER_OVERLAP_S", 0.05)
    return config, yt, notifier, rec


def test_split_starts_a_new_broadcast_and_ends_the_old_one(tmp_path, monkeypatch):
    """A long restream moves to a new broadcast instead of ending.

    The part length is one broadcast's lifetime. At the boundary the
    recorder must create the next broadcast, feed it, and end the old one
    afterwards. The disk file must hold the whole source, because the split
    re-reads nothing.
    """
    config, yt, notifier, rec = _split_recorder(tmp_path, monkeypatch)
    monkeypatch.setattr(rec, "_part_seconds", lambda: 0.05)
    disk_path = str(tmp_path / "both.ts")

    class SplitProcess:
        """An ffmpeg stand-in that accepts every write."""

        def __init__(self):
            self.returncode = None
            self.stdin = self._Stdin()

        class _Stdin:
            def __init__(self):
                self.bytes = 0

            def write(self, data):
                self.bytes += len(data)

            async def drain(self):
                pass

            def close(self):
                pass

        class _Stderr:
            def __aiter__(self):
                async def gen():
                    return
                    yield

                return gen()

        stderr = _Stderr()

        def terminate(self):
            self.returncode = 0

        def kill(self):
            self.returncode = -9

        async def wait(self):
            return self.returncode

    processes = []

    async def fake_exec(*args, **kwargs):
        proc = SplitProcess()
        processes.append((args[-1], proc))
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        rec._recordings["ch"] = {"tasks": [], "youtube_info": None, "filepath": None}
        rec._recordings["ch"]["youtube_info"] = await yt.create_stream("a", "t", "ch", "g")
        rec._recordings["ch"]["started_at"] = time.monotonic()
        rec._recordings["ch"]["part_started_at"] = time.monotonic()
        await rec._capture_and_restream("ch", "author", "Title", "Game", PacedStream(chunks=10, delay=0.03), disk_path)
        # Let the overlap tasks finish every superseded broadcast.
        for _ in range(300):
            if len(yt.ended) >= len(yt.created) - 1:
                break
            await asyncio.sleep(0.01)

    asyncio.run(scenario())

    assert len(yt.created) >= 2  # the boundary created a new broadcast
    assert processes[0][0] == "rtmp://ingest/b1"  # the first part kept its link
    # Each part got its own ingest, and every older broadcast was completed.
    fed = [url for url, _proc in processes]
    assert len(set(fed)) == len(fed) == len(yt.created)
    assert set(yt.ended) == {info["broadcast_id"] for info in yt.created[:-1]}
    # The disk file holds every source byte: the split re-reads nothing.
    assert os.path.getsize(disk_path) == 10 * 1024
    assert any("split" in m.lower() for m in notifier.messages)


def test_split_off_keeps_one_broadcast(tmp_path, monkeypatch):
    """With the split off, a long restream keeps its first broadcast.

    ``0`` is the default. The boundary check must then never run, so no
    second create happens even after many part lengths would have passed.
    """
    config, yt, _notifier, rec = _split_recorder(tmp_path, monkeypatch)
    monkeypatch.setattr(rec, "_part_seconds", lambda: 0.0)

    async def scenario():
        entry = {"tasks": [], "youtube_info": {"broadcast_id": "b1"}, "started_at": time.monotonic()}
        assert rec._part_end(entry) is None

    asyncio.run(scenario())
    assert yt.created == []


def test_failed_split_create_keeps_the_current_broadcast(tmp_path, monkeypatch):
    """A create that fails at the boundary must not end the running restream.

    The operator keeps the current link, and the next boundary tries again.
    """

    class FlakyStreamer(SplittingStreamer):
        def __init__(self):
            super().__init__()
            self.calls = 0

        async def create_stream(self, author, title, channel, game):
            self.calls += 1
            if self.calls > 1:
                msg = "quota exceeded"
                raise RuntimeError(msg)
            return await super().create_stream(author, title, channel, game)

    config = make_config(tmp_path, output_mode="youtube")
    yt = FlakyStreamer()
    rec = Recorder(config, youtube_streamer=yt)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        rec._recordings["ch"] = {"tasks": [], "youtube_info": {"broadcast_id": "b1", "rtmp_url": "rtmp://x"}}
        rec._recordings["ch"]["part_started_at"] = time.monotonic()
        feeders: list = []
        info = await rec._start_next_part("ch", "author", "Title", "Game", feeders, [])
        assert info is None  # no split
        assert rec._recordings["ch"]["youtube_info"]["broadcast_id"] == "b1"  # still live
        assert feeders == []

    asyncio.run(scenario())


class FakeTelegramStreamer:
    def __init__(self, create_error=None):
        self.create_error = create_error
        self.creates = 0
        self.ended = []
        self.chat_logs = []
        self.forwards = []
        self.forward_kwargs = []

    async def create_stream(self, author, title, channel, game):
        self.creates += 1
        if self.create_error:
            raise self.create_error
        return {
            "peer_id": -100777,
            "call_id": 42,
            "access_hash": 99,
            "rtmp_url": "rtmps://dc1-1.rtmp.t.me/s/KEY",
            "telegram_url": "https://t.me/c/777",
        }

    async def end_stream(self, telegram_info):
        self.ended.append(telegram_info)

    async def post_chat_log(self, channel, file_path, caption):
        self.chat_logs.append((channel, file_path, caption))
        return True

    async def forward_recording(self, channel, baseline_id, *, expected_duration_s=None, ended_at=None):
        self.forwards.append((channel, baseline_id))
        self.forward_kwargs.append({"expected_duration_s": expected_duration_s, "ended_at": ended_at})
        return {"message_id": 5, "telegram_url": "https://t.me/c/777/5"}


class _StubChatRecorder:
    """Chat recorder stand-in for finalize tests: a path and a stop()."""

    def __init__(self, chat_path):
        self.chat_path = chat_path
        self.stopped = False

    async def stop(self):
        self.stopped = True


def _telegram_entry(chat_recorder=None):
    return {
        "tasks": [],
        "mode": "telegram",
        "title": "Stream Title",
        "youtube_info": None,
        "telegram_info": {"peer_id": -100777, "call_id": 42, "access_hash": 99},
        "filepath": None,
        "chat_recorder": chat_recorder,
    }


def test_finalize_posts_the_chat_log_to_telegram(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    chat_file = tmp_path / "chat" / "stream.chat.json"
    chat_file.parent.mkdir(parents=True)
    chat_file.write_text("{}")
    stub = _StubChatRecorder(str(chat_file))
    entry = _telegram_entry(stub)

    async def scenario():
        await rec._finalize_entry("twitch:ch", entry, stub)

    asyncio.run(scenario())
    assert streamer.ended and streamer.chat_logs == [("twitch:ch", str(chat_file), "Chat log: Stream Title")]


def test_finalize_skips_the_chat_log_when_the_file_is_gone(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    stub = _StubChatRecorder(str(tmp_path / "chat" / "discarded.chat.json"))
    entry = _telegram_entry(stub)

    async def scenario():
        await rec._finalize_entry("twitch:ch", entry, stub)

    asyncio.run(scenario())
    assert streamer.ended and streamer.chat_logs == []


def test_finalize_forwards_the_recording_when_recorded(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    config.telegram_live.record = True
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    entry = _telegram_entry()
    entry["telegram_info"] = {"peer_id": -100777, "call_id": 42, "access_hash": 99, "record_baseline_id": 7}

    async def scenario():
        await rec._finalize_entry("twitch:ch", entry, None)
        await asyncio.gather(*rec._post_tasks)

    asyncio.run(scenario())
    assert streamer.forwards == [("twitch:ch", 7)]


def test_finalize_skips_the_recording_forward_when_not_recording(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    entry = _telegram_entry()
    entry["telegram_info"] = {"peer_id": -100777, "call_id": 42, "access_hash": 99, "record_baseline_id": 7}

    async def scenario():
        await rec._finalize_entry("twitch:ch", entry, None)
        await asyncio.gather(*rec._post_tasks)

    asyncio.run(scenario())
    assert streamer.forwards == []


def test_finalize_skips_the_chat_log_when_disabled(tmp_path):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    config.telegram_live.post_chat_log = False
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    chat_file = tmp_path / "chat" / "stream.chat.json"
    chat_file.parent.mkdir(parents=True)
    chat_file.write_text("{}")
    stub = _StubChatRecorder(str(chat_file))
    entry = _telegram_entry(stub)

    async def scenario():
        await rec._finalize_entry("twitch:ch", entry, stub)

    asyncio.run(scenario())
    assert streamer.ended and streamer.chat_logs == []


def test_reserve_start_blocks_telegram_at_cap(tmp_path):
    """The Telegram cap counts active and reserved Telegram restreams."""
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    config.max_concurrent_telegram_streams = 1
    rec = Recorder(config, telegram_streamer=FakeTelegramStreamer())

    async def scenario():
        assert await rec.reserve_start("ch") is None
        reason = await rec.reserve_start("other")
        assert reason is not None
        assert "Telegram re-stream limit reached" in reason

    asyncio.run(scenario())


def test_telegram_create_failure_propagates_and_removes_entry(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "telegram"
    rec = Recorder(config, telegram_streamer=FakeTelegramStreamer(create_error=RuntimeError("boom")))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (FakeStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert not rec.is_recording("ch")

    asyncio.run(scenario())


def test_telegram_both_create_failure_falls_back_to_disk(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    config.output_mode = "telegram_both"
    rec = Recorder(config, telegram_streamer=FakeTelegramStreamer(create_error=RuntimeError("boom")))
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def scenario():
        assert await rec.start("ch") is True
        assert rec.is_recording("ch")
        await wait_until(lambda: rec._recordings["ch"]["filepath"] is not None)
        assert rec._recordings["ch"]["filepath"].startswith(str(tmp_path / "recordings" / "ch"))
        await rec.stop("ch")

    asyncio.run(scenario())


class ScriptedStream:
    """Feed that returns its chunks in order, then a clean EOF."""

    def __init__(self, chunks):
        self._chunks = list(chunks)

    def open(self):
        return self

    def read(self, n):
        return self._chunks.pop(0) if self._chunks else b""

    def close(self):
        pass


class FakeFeederStdin:
    """Feeder stdin stand-in: records writes, or raises a set error on each one."""

    def __init__(self, error=None):
        self.error = error
        self.writes = []

    def write(self, data):
        if self.error is not None:
            raise self.error
        self.writes.append(data)

    async def drain(self):
        if self.error is not None:
            raise self.error


class FakeFeeder:
    """ffmpeg feeder stand-in for the Telegram capture tests.

    stderr is None, so the stderr drain returns at once. terminate()
    sets a return code, like a process that exits on the signal.
    """

    def __init__(self, error=None):
        self.stdin = FakeFeederStdin(error)
        self.stderr = None
        self.returncode = None
        self.terminated = False

    def terminate(self):
        self.terminated = True
        self.returncode = 1

    def kill(self):
        self.returncode = -9

    async def wait(self):
        return 1


def make_telegram_resume_recorder(tmp_path, monkeypatch, streamer, stream, **live_overrides):
    """Build a telegram-mode Recorder with resume on and fast timers."""
    live = {"resume_hold_seconds": 60, "resume_retry_delay_seconds": 0.01}
    live.update(live_overrides)
    config = make_config(tmp_path, telegram_live=live)
    config.output_mode = "telegram"
    rec = Recorder(config, telegram_streamer=streamer)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (stream, "author", "Title", "Game"))
    return rec


def test_telegram_feeder_respawns_after_a_broken_pipe(tmp_path, monkeypatch):
    """One ingest break respawns the feeder against the same call.

    Regression: the feeder used to drop on the first write error and
    fail the capture at once, so one broken pipe ended the call. The
    failed chunk is lost; the next chunk goes to the new feeder.
    """
    streamer = FakeTelegramStreamer()
    rec = make_telegram_resume_recorder(tmp_path, monkeypatch, streamer, ScriptedStream([b"chunk-1", b"chunk-2"]))
    info = {
        "peer_id": -100777,
        "call_id": 42,
        "access_hash": 99,
        "rtmp_url": "rtmps://dc1-1.rtmp.t.me/s/KEY",
        "telegram_url": "https://t.me/c/777",
    }
    rec._recordings["ch"] = {"tasks": [], "mode": "telegram", "telegram_info": info, "filepath": None}
    broken = FakeFeeder(error=BrokenPipeError("pipe closed"))
    healthy = FakeFeeder()
    spawns = []

    async def fake_spawn(channel, telegram_info, audio_mode=None):
        spawns.append(telegram_info)
        return broken if len(spawns) == 1 else healthy

    monkeypatch.setattr(rec, "_spawn_telegram_feeder", fake_spawn)

    async def scenario():
        await rec._capture_and_send("ch", "Title", ScriptedStream([b"chunk-1", b"chunk-2"]), None)

    asyncio.run(scenario())
    assert len(spawns) == 2
    assert broken.terminated
    assert healthy.stdin.writes == [b"chunk-2"]


def test_telegram_ingest_failure_holds_the_call_and_the_next_start_reuses_it(tmp_path, monkeypatch):
    """An ingest failure holds the call; the restart feeds the same call.

    Regression: the finish path used to discard the call on any task
    failure, so the monitor restart created a second call, and a second
    server recording, for one source stream.
    """
    streamer = FakeTelegramStreamer()
    rec = make_telegram_resume_recorder(
        tmp_path, monkeypatch, streamer, ScriptedStream([b"chunk"]), resume_max_retries=0
    )

    async def broken_spawn(channel, telegram_info, audio_mode=None):
        return FakeFeeder(error=BrokenPipeError("pipe closed"))

    monkeypatch.setattr(rec, "_spawn_telegram_feeder", broken_spawn)

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        # The call is held, not ended, and no second call exists.
        assert streamer.ended == []
        assert streamer.creates == 1
        assert "ch" in rec._telegram_held

        # The streamer returns: the restart reuses the held call, and
        # its clean end then closes the call at once.
        monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (ScriptedStream([b"chunk"]), "author", "Title", "Game"))

        async def healthy_spawn(channel, telegram_info, audio_mode=None):
            return FakeFeeder()

        monkeypatch.setattr(rec, "_spawn_telegram_feeder", healthy_spawn)
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert streamer.creates == 1  # no new create: the held call was reused
        assert [i["call_id"] for i in streamer.ended] == [42]
        assert rec._telegram_held == {}
        await rec.close()

    asyncio.run(scenario())


def test_telegram_reused_call_that_fails_again_is_discarded(tmp_path, monkeypatch):
    """A reused call that dies on its ingest again ends instead of re-holding.

    The call is dead: holding it again would loop create-free restarts
    against a call that takes no feed.
    """
    streamer = FakeTelegramStreamer()
    rec = make_telegram_resume_recorder(
        tmp_path, monkeypatch, streamer, ScriptedStream([b"chunk"]), resume_max_retries=0
    )

    async def broken_spawn(channel, telegram_info, audio_mode=None):
        return FakeFeeder(error=BrokenPipeError("pipe closed"))

    monkeypatch.setattr(rec, "_spawn_telegram_feeder", broken_spawn)

    async def scenario():
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert streamer.ended == []
        assert "ch" in rec._telegram_held

        # The restart reuses the held call, and the ingest dies again.
        assert await rec.start("ch") is True
        await wait_until(lambda: not rec.is_recording("ch"))
        assert streamer.creates == 1
        assert [i["call_id"] for i in streamer.ended] == [42]
        assert rec._telegram_held == {}
        await rec.close()

    asyncio.run(scenario())


def test_telegram_clean_end_discards_the_call_at_once(tmp_path):
    """A clean source end never holds the call, even with resume on.

    The hold exists for ingest failures only: a stream that ended
    normally closes its call and forwards its recording right away.
    """
    config = make_config(tmp_path, telegram_live={"resume_hold_seconds": 60})
    config.output_mode = "telegram"
    config.telegram_live.record = True
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    info = {"peer_id": -100777, "call_id": 42, "access_hash": 99, "record_baseline_id": 7}

    async def scenario():
        task = seed_finished_entry(
            rec, mode="telegram", telegram_info=info, title="Stream Title", started_at=time.monotonic() - 30
        )
        await task
        await wait_until(lambda: streamer.ended == [info])
        await asyncio.gather(*rec._post_tasks)

    asyncio.run(scenario())
    assert streamer.ended == [info]
    assert streamer.forwards == [("ch", 7)]


def test_telegram_hold_expiry_ends_the_call(tmp_path):
    """A held call that no start takes ends when its hold time runs out."""
    config = make_config(tmp_path, telegram_live={"resume_hold_seconds": 0.05})
    config.output_mode = "telegram"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    info = {"peer_id": -100777, "call_id": 42, "access_hash": 99}

    async def boom():
        msg = "stream interrupted"
        raise RuntimeError(msg)

    async def scenario():
        task = seed_finished_entry(
            rec,
            stream=boom,
            mode="telegram",
            telegram_info=info,
            telegram_ingest_failed=True,
            started_at=time.monotonic() - 30,
        )
        await asyncio.gather(task, return_exceptions=True)
        await wait_until(lambda: "ch" not in rec._recordings)
        assert streamer.ended == []  # held, not ended
        await asyncio.sleep(0.2)  # beyond the 0.05 s hold
        assert streamer.ended == [info]
        assert rec._telegram_held == {}

    asyncio.run(scenario())


def test_telegram_hold_expiry_forwards_the_recording(tmp_path):
    """The recording forward waits for the held call to end.

    The failed segment's finalize cannot forward: the server recording
    is still open. The hold end closes the call and starts the forward
    with the seconds fed across the segment as the expected length.
    """
    config = make_config(tmp_path, telegram_live={"resume_hold_seconds": 0.05})
    config.output_mode = "telegram"
    config.telegram_live.record = True
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, telegram_streamer=streamer)
    info = {"peer_id": -100777, "call_id": 42, "access_hash": 99, "record_baseline_id": 7}

    async def boom():
        msg = "stream interrupted"
        raise RuntimeError(msg)

    async def scenario():
        task = seed_finished_entry(
            rec,
            stream=boom,
            mode="telegram",
            telegram_info=info,
            telegram_ingest_failed=True,
            title="Stream Title",
            started_at=time.monotonic() - 30,
        )
        await asyncio.gather(task, return_exceptions=True)
        await wait_until(lambda: "ch" not in rec._recordings)
        assert streamer.ended == []  # the call is still open, so no forward yet
        await asyncio.sleep(0.2)  # beyond the 0.05 s hold
        await asyncio.gather(*rec._post_tasks)

    asyncio.run(scenario())
    assert streamer.ended == [info]
    assert streamer.forwards == [("ch", 7)]
    assert abs(streamer.forward_kwargs[0]["expected_duration_s"] - 30) < 5


def _exhaust_youtube_budget(rec):
    """Fill the rolling 24h create budget, like a day of heavy restreaming."""
    rec._youtube_starts = [time.time() - i * 60 for i in range(_YOUTUBE_DAILY_BUDGET)]


def test_youtube_budget_block_starts_the_telegram_fallback(tmp_path, monkeypatch):
    """A budget-blocked youtube start records to Telegram with the fallback on.

    Regression: a blocked start used to record nothing at all until a
    budget slot freed. The entry carries the fallback mark, so the
    settings warnings can tell the mode gap from a pending change.
    """
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "youtube"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=streamer)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def fake_spawn(channel, telegram_info, audio_mode=None):
        return FakeFeeder()

    monkeypatch.setattr(rec, "_spawn_telegram_feeder", fake_spawn)
    _exhaust_youtube_budget(rec)

    async def scenario():
        assert rec.youtube_restart_blocked_reason("ch") is not None
        assert rec._effective_mode("ch") == "telegram"
        assert await rec.reserve_start("ch") is None
        rec.release_start("ch")
        assert await rec.start("ch") is True
        entry = rec._recordings["ch"]
        assert entry["mode"] == "telegram"
        assert entry["youtube_fallback"] is True
        assert rec.recording_settings()["ch"]["youtube_fallback"] is True
        await wait_until(lambda: streamer.creates == 1)
        await rec.stop("ch")

    asyncio.run(scenario())


def test_youtube_fallback_reservation_counts_the_telegram_cap(tmp_path):
    """A fallback reservation spends Telegram capacity, not YouTube capacity.

    The caps in reserve_start key on the effective mode, so a fallback
    start under a full Telegram cap blocks with the Telegram reason.
    """
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "youtube"
    config.max_concurrent_telegram_streams = 1
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=FakeTelegramStreamer())
    _exhaust_youtube_budget(rec)

    async def scenario():
        assert await rec.reserve_start("ch") is None
        reason = await rec.reserve_start("other")
        assert reason is not None
        assert "Telegram re-stream limit reached" in reason

    asyncio.run(scenario())


def test_youtube_fallback_off_keeps_the_block(tmp_path):
    """With the fallback off, a budget block still holds the start back.

    Negative control: the flag defaults off, so the blocked reason and
    the youtube effective mode stay exactly as before the fallback.
    """
    config = make_config(tmp_path)
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=FakeTelegramStreamer())
    _exhaust_youtube_budget(rec)
    assert rec.youtube_fallback_covers("ch") is False
    assert rec.youtube_restart_blocked_reason("ch") is not None
    assert rec._effective_mode("ch") == "youtube"


def test_youtube_fallback_needs_a_telegram_streamer(tmp_path):
    """No Telegram streamer, no fallback: the block stands as today."""
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer())
    _exhaust_youtube_budget(rec)
    assert rec.youtube_fallback_covers("ch") is False
    assert rec.youtube_restart_blocked_reason("ch") is not None
    assert rec._effective_mode("ch") == "youtube"


def test_youtube_fallback_skips_both_mode(tmp_path):
    """A both channel never falls back: it already keeps a disk copy."""
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "both"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=FakeTelegramStreamer())
    _exhaust_youtube_budget(rec)
    assert rec.youtube_fallback_covers("ch") is False
    assert rec.youtube_restart_blocked_reason("ch") is not None
    assert rec._effective_mode("ch") == "both"


def test_youtube_backoff_also_engages_the_fallback(tmp_path, monkeypatch):
    """The quick-end backoff is a block too: the fallback covers it.

    The budget is not the only block. A channel in backoff after short
    recordings falls back the same way.
    """
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "youtube"
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=FakeTelegramStreamer())
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)

    async def scenario():
        task = seed_finished_entry(
            rec,
            youtube_info={"broadcast_id": "b1"},
            mode="youtube",
            started_at=time.monotonic() - 10,
        )
        await task
        await wait_until(lambda: rec.youtube_restart_blocked_reason("ch") is not None)
        assert "restarting in" in rec.youtube_restart_blocked_reason("ch")
        assert rec._effective_mode("ch") == "telegram"

    asyncio.run(scenario())


def test_youtube_free_budget_starts_youtube_with_the_fallback_on(tmp_path, monkeypatch):
    """No block, no fallback: the channel starts on YouTube as usual."""
    config = make_config(tmp_path, youtube={"fallback_to_telegram": True})
    config.output_mode = "youtube"
    streamer = FakeTelegramStreamer()
    rec = Recorder(config, youtube_streamer=FakeYouTubeStreamer(), telegram_streamer=streamer)
    monkeypatch.setattr(rec, "_load_plugin", lambda: None)
    monkeypatch.setattr(rec, "_resolve_stream", lambda *a: (SustainedStream(), "author", "Title", "Game"))

    async def scenario():
        assert rec.youtube_restart_blocked_reason("ch") is None
        assert await rec.start("ch") is True
        entry = rec._recordings["ch"]
        assert entry["mode"] == "youtube"
        assert not entry.get("youtube_fallback")
        assert streamer.creates == 0
        await rec.stop("ch")

    asyncio.run(scenario())


def test_telegram_feeder_audio_mode_controls_ffmpeg_args(tmp_path, monkeypatch):
    """Copy mode sends the source audio unchanged; encode mode re-encodes it.

    The argv is the contract. A silent change back to always-encode costs
    one audio encoder per Telegram restream, and many run at once.
    """
    seen: list[tuple[str, ...]] = []
    info = {"rtmp_url": "rtmps://example.invalid/s/KEY"}

    class DummyProc:
        pass

    async def fake_exec(*args, **kwargs):
        # A background task from an earlier test may spawn an ffmpeg for
        # another ingest while this test runs. Keep only this feeder.
        if info["rtmp_url"] in args:
            seen.append(tuple(args))
        return DummyProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    async def scenario():
        await Recorder(make_config(tmp_path))._spawn_telegram_feeder("ch", info)
        cfg = make_config(tmp_path)
        cfg.telegram_live.audio_mode = "encode"
        await Recorder(cfg)._spawn_telegram_feeder("ch", info)

    asyncio.run(scenario())

    copy_args, encode_args = seen
    assert copy_args[copy_args.index("-c:a") + 1] == "copy"
    assert "160k" not in copy_args
    assert encode_args[encode_args.index("-c:a") + 1] == "aac"
    assert encode_args[encode_args.index("-b:a") + 1] == "160k"


def test_telegram_capture_retries_once_with_encoded_feeder(tmp_path, monkeypatch):
    """A copy feeder that breaks on write is replaced by an encoded feeder.

    The live feed continues on the same ingest from the next chunk. The
    chunk the broken feeder refused is lost: a live pipe cannot rewind.
    """
    rec = Recorder(make_config(tmp_path), telegram_streamer=FakeTelegramStreamer())
    info = {"rtmp_url": "rtmps://example.invalid/s/KEY", "peer_id": -100777}
    rec._recordings["ch"] = {"tasks": [], "telegram_info": info, "filepath": None}

    class ChunkStream:
        def __init__(self):
            self._chunks = [b"one", b"two"]

        def open(self):
            return self

        def read(self, n):
            return self._chunks.pop(0) if self._chunks else b""

        def close(self):
            pass

    class BrokenStdin:
        def write(self, data):
            raise BrokenPipeError(32, "Broken pipe")

        async def drain(self):
            pass

        def close(self):
            pass

    class RecordingStdin:
        def __init__(self):
            self.writes: list[bytes] = []

        def write(self, data):
            self.writes.append(data)

        async def drain(self):
            pass

        def close(self):
            pass

    recording_stdin = RecordingStdin()
    procs = [
        types.SimpleNamespace(stdin=BrokenStdin(), stderr=None, returncode=0),
        types.SimpleNamespace(stdin=recording_stdin, stderr=None, returncode=0),
    ]
    modes: list[str | None] = []

    async def fake_spawn(channel, telegram_info, audio_mode=None):
        modes.append(audio_mode)
        return procs.pop(0)

    monkeypatch.setattr(rec, "_spawn_telegram_feeder", fake_spawn)

    async def scenario():
        await rec._capture_and_send("ch", "Title", ChunkStream(), None)

    asyncio.run(scenario())
    assert modes == [None, "encode"]
    assert recording_stdin.writes == [b"two"]
