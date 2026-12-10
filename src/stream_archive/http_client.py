import httpx

from stream_archive.updater import installed_app_version

# Defaults for every outbound client that the app builds. A caller that
# needs other timeouts or headers builds its own client instead.
# The version comes from the installed package, so it never drifts
# from the release tag.
_USER_AGENT = f"stream-archive/{installed_app_version() or 'dev'}"


def build_http_client() -> httpx.AsyncClient:
    """Build an outbound HTTP client with the project defaults.

    The function returns a new client on every call. The caller owns that
    client and must close it with ``aclose()``. The function keeps no
    reference, so a caller can close it at any time.
    """
    # The connect timeout covers DNS resolution too. Some resolvers
    # take seconds for a name (a WSL mirrored-networking proxy drops
    # AAAA queries, so every lookup waits out a timeout first), and a
    # 5 s cap then fails healthy hosts. 15 s keeps slow-but-working
    # resolvers usable; a truly dead host still fails in bounded time.
    return httpx.AsyncClient(
        timeout=httpx.Timeout(10, connect=15),
        headers={"User-Agent": _USER_AGENT},
        follow_redirects=True,
    )


def error_text(error: BaseException) -> str:
    """One line of text that names a transport failure.

    Timeout and connect exceptions often stringify to nothing, which
    leaves a blank log line exactly when the cause matters. Include
    the type name and the first cause message that carries text.
    """
    text = " ".join(str(error).split())
    if text:
        return text
    parts = [type(error).__name__]
    cause = error.__cause__
    while cause is not None:
        cause_text = " ".join(str(cause).split())
        if cause_text:
            parts.append(cause_text)
            break
        cause = cause.__cause__
    return ": ".join(parts)
