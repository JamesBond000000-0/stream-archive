import asyncio
import concurrent.futures
import contextlib
import logging
import re
import threading
from typing import Any

logger = logging.getLogger(__name__)

#: Last line of the description of each broadcast this app makes. The
#: orphan sweep trusts this line alone: a broadcast without it comes
#: from another tool and is never a sweep target.
RECORDED_BY_MARKER = "Recorded by StreamArchive"

#: User credentials inside a URL, for example ``scheme://user:pass@host``.
#: The match runs to the LAST "@", because a password can hold a raw "@".
#: A "/", "?" or "#" ends the userinfo, so an "@" in a path or a query
#: string is not a match. The match holds the separator, so the replacement
#: text is ``***@``.
_URL_USERINFO_RE = re.compile(r"(?<=://)[^/\s?#]*@")

#: Stream key of a YouTube ingest URL, for example ``rtmp://host/live2/<key>``.
_INGEST_KEY_RE = re.compile(r"(?<=/live2/)[^\s/?]+")

#: Names that Windows reserves for devices, in any letter case and with any
#: extension. ``CON``, ``CON.ts`` and ``con.txt`` all fail to open.
_RESERVED_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)


def _close_late_stream(future: asyncio.Future[Any]) -> None:
    """Close a stream that opened after its capture was cancelled.

    A worker thread cannot be stopped, so it returns an open handle long
    after the await raised CancelledError. Attach this callback to the
    executor future on that path. Without it the handle waits for the
    garbage collector, which then reports an open handle.
    """
    if future.cancelled():
        return
    try:
        stream = future.result()
    except Exception:
        return  # the open failed; the caller's error path never sees this future
    with contextlib.suppress(Exception):
        stream.close()


async def _open_stream(stream: Any) -> Any:
    """Open a streamlink stream on the executor, shielded from cancellation.

    A worker thread cannot be stopped, so on cancellation the callback
    closes the handle it returns. Without the shield the caller drops that
    handle and only the garbage collector closes it. Use for both the disk
    and the ffmpeg pipe paths.
    """
    loop = asyncio.get_running_loop()
    open_future = asyncio.ensure_future(loop.run_in_executor(None, stream.open))
    try:
        return await asyncio.shield(open_future)
    except asyncio.CancelledError:
        open_future.add_done_callback(_close_late_stream)
        raise


#: Read size of a feed pump thread, in bytes, for a ``read1`` source.
FEED_CHUNK_BYTES = 256 * 1024

#: Read size for a source fd with no ``read1`` method. A plain
#: ``read(n)`` on a buffered pipe waits until n bytes arrive or EOF.
#: At a low bitrate a 256 KiB request parks the reader thread, the
#: source mux pipe stays undrained, and the HLS segment readers fall
#: behind the live edge until their segments expire (404). 64 KiB
#: returns after the first pipe chunk, as the pre-pump loops read.
FEED_READ_BYTES = 64 * 1024

#: Chunks in flight between a feed pump thread and the event loop. The
#: bound caps the queued bytes per restream. A full queue blocks the
#: reader thread and gives backpressure.
FEED_QUEUE_CHUNKS = 8

#: Queue item that ends a feed after a source read or disk write error.
#: The pump thread logs the cause before it sends this item.
FEED_READ_FAILED = object()


class FeedPump:
    """Read one source on its own thread and hand chunks to the event loop.

    A blocked read parks this thread alone. Many restreams therefore
    cannot starve each other or the rest of the app through the shared
    default executor, where each blocked read held a worker. The disk
    file of a ``both`` mode is written on the same thread, before the
    chunk reaches the loop, so a slow disk cannot stall the ingest
    loop either.

    ``get()`` answers bytes per chunk, None at source EOF, and
    ``FEED_READ_FAILED`` after a read or disk write error.
    """

    def __init__(self, fd: Any, file_handle: Any, *, channel: str, tag: str) -> None:
        self._fd = fd
        self._file_handle = file_handle
        self._channel = channel
        self._tag = tag
        self._queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=FEED_QUEUE_CHUNKS)
        self._stop = threading.Event()
        self._put_holder: list[concurrent.futures.Future[None]] = []
        self._loop: asyncio.AbstractEventLoop | None = None

    def start(self) -> None:
        """Start the reader thread. Call from the event loop thread."""
        self._loop = asyncio.get_running_loop()
        threading.Thread(target=self._reader, daemon=True, name="feed-reader").start()

    def stop(self) -> None:
        """End the reader thread. A read blocked in the source ends when
        the caller closes the source. A queued put is cancelled here."""
        self._stop.set()
        if self._put_holder and not self._put_holder[0].done():
            self._put_holder[0].cancel()

    async def get(self) -> Any:
        """Wait for the next chunk from the reader thread."""
        return await self._queue.get()

    def _deliver(self, item: Any) -> bool:
        """Queue one chunk from the reader thread. False ends the thread."""
        if self._stop.is_set() or self._loop is None:
            return False
        try:
            fut = asyncio.run_coroutine_threadsafe(self._queue.put(item), self._loop)
        except RuntimeError:
            return False  # the loop is closed
        if self._put_holder:
            self._put_holder[0] = fut
        else:
            self._put_holder.append(fut)
        try:
            fut.result()
        except Exception:
            return False  # a cancelled put, or a closed loop
        return True

    def _read_once(self) -> Any:
        """Read one prompt chunk from the source.

        ``read1`` returns after one raw read. A plain ``read`` waits
        until the request fills or EOF, so cap that request at one
        pipe-capacity chunk.
        """
        read1 = getattr(self._fd, "read1", None)
        if callable(read1):
            return read1(FEED_CHUNK_BYTES)
        return self._fd.read(FEED_READ_BYTES)

    def _reader(self) -> None:
        while not self._stop.is_set():
            try:
                data = self._read_once()
            except Exception as e:
                if self._stop.is_set():
                    return
                logger.error("[recorder] %s %s read error: %s", self._tag, self._channel, e)
                self._deliver(FEED_READ_FAILED)
                return
            if not data:
                self._deliver(None)
                return
            if self._stop.is_set():
                return
            if self._file_handle is not None:
                try:
                    self._file_handle.write(data)
                except Exception as e:
                    if self._stop.is_set():
                        return
                    logger.error("[recorder] %s %s disk write error: %s", self._tag, self._channel, e)
                    self._deliver(FEED_READ_FAILED)
                    return
            if not self._deliver(data):
                return


def sanitize_filename(name: str) -> str:
    """Replace the characters that a file system rejects, and cap the length.

    The cap counts UTF-8 bytes, so a CJK or emoji title stays inside the
    255-byte NAME_MAX limit. A control character becomes "_", so a stream
    title cannot break a log line or a path. Windows strips a trailing dot
    or space, and cannot create a reserved device name, so both cases get a
    fix here. An empty name, ".", and ".." name a directory rather than a
    file, so those values fall back to "_".
    """
    safe = re.sub(r"[\x00-\x1f\x7f<>:\"/\\|?*]", "_", name)
    safe = safe.encode("utf-8")[:200].decode("utf-8", errors="ignore")
    safe = safe.rstrip(" .")
    if safe.split(".", 1)[0].upper() in _RESERVED_NAMES:
        safe = "_" + safe
    if safe in ("", ".", ".."):
        return "_"
    return safe


#: Characters that break the line structure of a message, reorder displayed
#: text, or carry no glyph: C0/C1 controls, the line and paragraph
#: separators, and the bidirectional overrides.
_METADATA_BREAKS_RE = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029\u200e\u200f\u202a-\u202e\u2066-\u2069]")

#: Longest text kept from platform metadata in a message body.
MAX_METADATA_CHARS = 200


def strip_line_breaks(value: str) -> str:
    """Replace the characters that break a line structure, and nothing else.

    Use this for a value that is already bounded and must stay exact, such as
    a file name shown to the operator: collapsing or trimming it would name a
    file that does not exist on disk.
    """
    return _METADATA_BREAKS_RE.sub(" ", value) if value else ""


def sanitize_metadata_text(value: str, limit: int = MAX_METADATA_CHARS) -> str:
    """Make one line of platform metadata safe in a message or a title.

    A streamer controls the stream title and the game name. The Telegram
    notification and the YouTube description are line-structured documents
    the operator reads, so a line break inside a value forges extra lines,
    and a separator such as U+2028 breaks a message exactly like a newline.
    Replace those with a space, drop the control characters, and cap the
    length. This is the same reasoning as ``sanitize_filename``, for text
    that is displayed rather than written to a file.
    """
    if not value:
        return ""
    return " ".join(strip_line_breaks(value).split())[:limit]


def _redact_credentials(text: str) -> str:
    """Replace the credentials of every URL in ``text`` with ``***``.

    Log lines and error texts can carry a proxy URL with a password, or a
    YouTube ingest URL with the stream key. The host stays readable.
    """
    return _INGEST_KEY_RE.sub("***", _URL_USERINFO_RE.sub("***@", text))
