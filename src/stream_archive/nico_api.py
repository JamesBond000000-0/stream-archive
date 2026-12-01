import html
import json
import logging
import re
from typing import Any

import httpx

from stream_archive.config import AppConfig

logger = logging.getLogger(__name__)

# A descriptive User-Agent, like the Kick client: some edges reject the
# httpx default. The string is versionless on purpose, so it stays
# stable across releases.
_USER_AGENT = "stream-archive"

_WATCH_BASE = "https://live.nicovideo.jp/watch"
_DATA_PROPS_RE = re.compile(r'data-props="([^"]+)"')
_PROGRAM_ID_RE = re.compile(r"^lv[0-9]+$")
_BARE_ID_RE = re.compile(r"^(?:[0-9]+|co[0-9]+)$")


def _parse_watch_page(text: str) -> dict[str, Any] | None:
    """Program data of a watch page, or None when the page carries none.

    The page embeds its data as an HTML-escaped JSON value of a
    data-props attribute. Any defect (no attribute, bad JSON, no
    program object) reads as None: the caller treats the channel as
    unknown, never as an error.
    """
    match = _DATA_PROPS_RE.search(text)
    if match is None:
        return None
    try:
        props = json.loads(html.unescape(match.group(1)))
    except ValueError:
        return None
    if not isinstance(props, dict):
        return None
    program = props.get("program")
    if not isinstance(program, dict):
        return None
    return program


def _supplier_bare_id(program: dict[str, Any]) -> str | None:
    """Bare channel id of the program's supplier, or None.

    The supplier block names the broadcaster: a user id in digits, or a
    community id in the co form. Other supplier kinds (official
    channels) carry no id in a form this app monitors, so they read as
    None.
    """
    supplier = program.get("supplier")
    if not isinstance(supplier, dict):
        return None
    provider_id = supplier.get("programProviderId")
    if isinstance(provider_id, int):
        provider_id = str(provider_id)
    if not isinstance(provider_id, str):
        return None
    return provider_id if _BARE_ID_RE.match(provider_id) else None


def _program_entry(program: dict[str, Any]) -> dict[str, Any]:
    """Status entry of one parsed program.

    Only the ON_AIR status counts as live: a page also describes
    scheduled (RELEASED) and finished (ENDED) programs. The program id
    is set only while live, so a stale id never reaches a start path.
    """
    is_live = program.get("status") == "ON_AIR"
    title = program.get("title")
    supplier = program.get("supplier")
    author = supplier.get("name") if isinstance(supplier, dict) else None
    program_id = program.get("nicoliveProgramId")
    return {
        "is_live": is_live,
        "title": title if isinstance(title, str) and title else None,
        "game": None,
        "program_id": program_id
        if is_live and isinstance(program_id, str) and _PROGRAM_ID_RE.match(program_id)
        else None,
        "author": author if isinstance(author, str) and author else None,
    }


class NicoAPI:
    """Watch-page reader for Nico channels and programs.

    Nico has no public status API. Each watch page embeds the state of
    one program, so a status read is one page fetch and one parse. The
    account session goes along as a cookie: member-only pages need a
    login, and public pages answer the same with or without it.
    """

    def __init__(self, config: AppConfig, http: httpx.AsyncClient | None = None):
        self.client = (
            http
            if http is not None
            else httpx.AsyncClient(
                timeout=httpx.Timeout(10, connect=5),
                headers={"User-Agent": _USER_AGENT},
                follow_redirects=True,
            )
        )
        self._owns_client = http is None
        self._user_session = config.nico.user_session

    def _headers(self) -> dict[str, str]:
        if not self._user_session:
            return {}
        return {"Cookie": f"user_session={self._user_session}"}

    async def _fetch_program(self, url: str) -> dict[str, Any] | None:
        try:
            resp = await self.client.get(url, headers=self._headers())
            resp.raise_for_status()
        except httpx.HTTPError as e:
            logger.warning("[nico_api] watch page fetch failed for %s: %s", url, e)
            return None
        return _parse_watch_page(resp.text)

    async def get_channel_statuses(self, bare_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Map bare id to {is_live, title, game, program_id, author}.

        An id whose page cannot be read or parsed is absent. The
        monitor treats an absent id as offline.
        """
        out: dict[str, dict[str, Any]] = {}
        for bare in bare_ids:
            url = f"{_WATCH_BASE}/{bare}" if bare.startswith("co") else f"{_WATCH_BASE}/user/{bare}"
            program = await self._fetch_program(url)
            if program is None:
                continue
            out[bare] = _program_entry(program)
        return out

    async def get_program(self, program_id: str) -> dict[str, Any] | None:
        """One program as {channel, title, is_live}, or None.

        ``channel`` is the bare id of the broadcaster. A program whose
        page cannot be read or parsed returns None, and so does an id
        that is not a program id.
        """
        if not _PROGRAM_ID_RE.match(program_id):
            return None
        program = await self._fetch_program(f"{_WATCH_BASE}/{program_id}")
        if program is None:
            return None
        entry = _program_entry(program)
        return {"channel": _supplier_bare_id(program), "title": entry["title"], "is_live": entry["is_live"]}

    async def close(self) -> None:
        if self._owns_client:
            await self.client.aclose()
