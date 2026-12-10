import html
import json
import logging
import re
from typing import Any

import httpx

from stream_archive.config import AppConfig
from stream_archive.http_client import error_text
from stream_archive.nico_session import NicoSessionProvider

logger = logging.getLogger(__name__)

# A descriptive User-Agent, like the Kick client: some edges reject the
# httpx default. The string is versionless on purpose, so it stays
# stable across releases.
_USER_AGENT = "stream-archive"

_WATCH_BASE = "https://live.nicovideo.jp/watch"
_DATA_PROPS_RE = re.compile(r'data-props="([^"]+)"')
_PROGRAM_ID_RE = re.compile(r"^lv[0-9]+$")
_BARE_ID_RE = re.compile(r"^(?:[0-9]+|co[0-9]+)$")

# Follow calls, shaped after the calls the Nico web client makes.
# A user follow posts to the follow API host. A community follow
# posts to the community site, and only after a check that the
# community accepts new members at once.
_USER_URL = "https://nvapi.nicovideo.jp/v1/users/{user_id}"
_USER_FOLLOW_URL = "https://user-follow-api.nicovideo.jp/v1/user/followees/niconico-users/{user_id}.json"
_FOLLOWING_USERS_URL = "https://nvapi.nicovideo.jp/v1/users/me/following/users?pageSize=100"
_COMMUNITY_INFO_URL = "https://com.nicovideo.jp/api/v1/communities.json?community_ids={digits}"
_COMMUNITY_FOLLOW_URL = "https://com.nicovideo.jp/api/v1/communities/{digits}/follows.json"
_COMMUNITY_FOLLOWS_URL = "https://com.nicovideo.jp/api/v1/my/follows.json?limit=100&offset={offset}"
_FRONTEND_HEADERS = {"X-Frontend-Id": "6", "X-Frontend-Version": "0"}
# The follow lists paginate. Ten pages of 100 entries bound the
# already-following check: an account past that keeps the follow
# unverified, which only costs a repeat follow call later.
_MAX_FOLLOW_PAGES = 10
_FOLLOWING_USER_RE = re.compile(r'"id":(\d+),"nickname"')
_FOLLOWING_CURSOR_RE = re.compile(r'"cursor":"(.+?)"')
_FOLLOWING_COMMUNITY_RE = re.compile(r'"global_id":"(co\d+)"')


def _envelope_status(text: str) -> int | None:
    """The meta status of a Nico API reply envelope, or None.

    The follow APIs answer with a JSON envelope whose meta block
    carries the status. A body that does not parse, or a meta block
    without a numeric status, reads as None.
    """
    try:
        payload = json.loads(text)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        return None
    status = meta.get("status")
    return status if isinstance(status, int) and not isinstance(status, bool) else None


def _envelope_ok(text: str) -> bool:
    """True when a Nico API reply envelope reports status 200."""
    return _envelope_status(text) == 200


#: HTTP and envelope statuses that mean the account session is dead.
_AUTH_STATUSES = (401, 403)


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


def _program_thumbnail(program: dict[str, Any]) -> str | None:
    """Best program thumbnail URL of a parsed program, or None.

    The huge block carries the real image even when the small and
    large slots hold the blank placeholder, so it wins. A blank
    placeholder never counts: a channel photo of it helps no one.
    """
    thumbnail = program.get("thumbnail")
    if not isinstance(thumbnail, dict):
        return None
    candidates: list[Any] = []
    huge = thumbnail.get("huge")
    if isinstance(huge, dict):
        candidates += [huge.get("s640x360"), huge.get("s352x198"), *huge.values()]
    candidates += [thumbnail.get("large"), thumbnail.get("small")]
    for url in candidates:
        if isinstance(url, str) and url and "blank" not in url:
            return url
    return None


class NicoAPI:
    """Watch-page reader for Nico channels and programs.

    Nico has no public status API. Each watch page embeds the state of
    one program, so a status read is one page fetch and one parse. The
    account session goes along as a cookie: member-only pages need a
    login, and public pages answer the same with or without it.
    """

    def __init__(
        self,
        config: AppConfig,
        http: httpx.AsyncClient | None = None,
        sessions: NicoSessionProvider | None = None,
    ):
        self.client = (
            http
            if http is not None
            else httpx.AsyncClient(
                timeout=httpx.Timeout(10, connect=15),
                headers={"User-Agent": _USER_AGENT},
                follow_redirects=True,
            )
        )
        self._owns_client = http is None
        self._user_session = config.nico.user_session
        #: The shared session provider, when the scheduler wired one.
        #: Its session wins over the config value and can refresh.
        self._sessions = sessions
        #: Bare ids whose last poll fetch failed at transport level
        #: (timeout, connect, DNS). A transport failure proves nothing
        #: about the channel state, unlike a page that answers.
        self._transport_failed_ids: set[str] = set()

    @property
    def transport_failed_ids(self) -> set[str]:
        """Bare ids from the last poll whose fetch failed at transport level."""
        return set(self._transport_failed_ids)

    def _current_session(self) -> str:
        if self._sessions is not None:
            return self._sessions.session
        return self._user_session

    def _headers(self) -> dict[str, str]:
        session = self._current_session()
        if not session:
            return {}
        return {"Cookie": f"user_session={session}"}

    async def _fetch_program(self, url: str) -> dict[str, Any] | None:
        try:
            resp = await self.client.get(url, headers=self._headers())
            resp.raise_for_status()
        except httpx.HTTPStatusError as e:
            logger.warning("[nico_api] watch page fetch failed for %s: %s", url, error_text(e))
            return None
        return _parse_watch_page(resp.text)

    async def get_channel_statuses(self, bare_ids: list[str]) -> dict[str, dict[str, Any]]:
        """Map bare id to {is_live, title, game, program_id, author}.

        An id whose page answers but cannot be parsed, or answers an
        HTTP error status, is absent. The monitor treats an absent id
        as offline. An id whose fetch fails at transport level (no
        answer at all) stays absent too, but is listed in
        ``transport_failed_ids`` so the monitor can treat it as
        unknown instead of offline.
        """
        out: dict[str, dict[str, Any]] = {}
        self._transport_failed_ids = set()
        for bare in bare_ids:
            url = f"{_WATCH_BASE}/{bare}" if bare.startswith("co") else f"{_WATCH_BASE}/user/{bare}"
            try:
                program = await self._fetch_program(url)
            except httpx.TransportError as e:
                logger.warning("[nico_api] watch page fetch failed for %s: %s", url, error_text(e))
                self._transport_failed_ids.add(bare)
                continue
            if program is None:
                continue
            out[bare] = _program_entry(program)
        return out

    async def get_program(self, program_id: str) -> dict[str, Any] | None:
        """One program as {channel, title, is_live, status}, or None.

        ``channel`` is the bare id of the broadcaster. ``status`` is
        the raw program status (RELEASED, ON_AIR, ENDED), so a caller
        can tell a program that has not started from one that has
        ended. A program whose page cannot be read or parsed returns
        None, and so does an id that is not a program id.
        """
        if not _PROGRAM_ID_RE.match(program_id):
            return None
        program = await self._fetch_program(f"{_WATCH_BASE}/{program_id}")
        if program is None:
            return None
        entry = _program_entry(program)
        status = program.get("status")
        return {
            "channel": _supplier_bare_id(program),
            "title": entry["title"],
            "is_live": entry["is_live"],
            "status": status if isinstance(status, str) else None,
        }

    async def get_profile_image(self, bare_id: str) -> str | None:
        """Profile image URL of one channel, or None.

        A user id reads the user API: its icons block carries the
        avatar, and the default blank avatar counts as no image. A
        program id reads the program page: its thumbnail block
        carries the program image. A community id has no read here,
        so it answers None. Every failure answers None: the caller
        sets a Telegram channel photo, and a missing photo must
        never break a stream start.
        """
        if bare_id.startswith("lv"):
            try:
                program = await self._fetch_program(f"{_WATCH_BASE}/{bare_id}")
            except httpx.HTTPError as e:
                logger.warning("[nico_api] profile image fetch failed for %s: %s", bare_id, error_text(e))
                return None
            return _program_thumbnail(program) if program is not None else None
        if not bare_id.isdigit():
            return None
        headers = {**self._headers(), **_FRONTEND_HEADERS}
        try:
            resp = await self.client.get(_USER_URL.format(user_id=bare_id), headers=headers)
            resp.raise_for_status()
            payload = resp.json()
        except (httpx.HTTPError, ValueError) as e:
            logger.warning("[nico_api] profile image fetch failed for %s: %s", bare_id, error_text(e))
            return None
        if not isinstance(payload, dict):
            return None
        data = payload.get("data")
        user = data.get("user") if isinstance(data, dict) else None
        icons = user.get("icons") if isinstance(user, dict) else None
        if not isinstance(icons, dict):
            return None
        for key in ("large", "small"):
            url = icons.get(key)
            if isinstance(url, str) and url and "defaults/blank" not in url:
                return url
        return None

    async def follow(self, bare_id: str) -> bool:
        """Follow one broadcaster with the account session.

        Push detection covers followed broadcasters only, so a new
        channel follows its broadcaster at once. A target the account
        already follows counts as followed. Every failure returns
        False and leaves a log line: a follow speeds detection up,
        but a recording never depends on it, so this never raises.
        Without a session there is no account to follow with, and
        the call stays silent.

        An auth failure means the session died. With a session
        provider wired, one re-login runs and the follow retries
        once with the fresh session.
        """
        if not self._current_session() or not _BARE_ID_RE.match(bare_id):
            return False
        followed, auth_failed = await self._follow_once(bare_id)
        if followed or not auth_failed or self._sessions is None:
            return followed
        if not await self._sessions.refresh():
            return False
        followed, _ = await self._follow_once(bare_id)
        return followed

    async def _follow_once(self, bare_id: str) -> tuple[bool, bool]:
        """One follow attempt: (followed, auth_failed)."""
        if bare_id.startswith("co"):
            return await self._follow_community(bare_id)
        return await self._follow_user(bare_id)

    async def _post_follow(self, url: str, headers: dict[str, str]) -> tuple[bool, bool]:
        """POST one follow call: (ok, auth_failed).

        The envelope carries the verdict, so an HTTP error status
        with a readable envelope still counts: the caller reads the
        envelope, not the status line. An HTTP or envelope status of
        401 or 403 marks an auth failure instead: the session reads
        as dead, whatever the envelope says. A transport failure is
        a plain (False, False).
        """
        try:
            resp = await self.client.post(url, headers=headers)
        except httpx.HTTPError as e:
            logger.warning("[nico_api] follow call failed for %s: %s", url, e)
            return False, False
        if resp.status_code in _AUTH_STATUSES or _envelope_status(resp.text) in _AUTH_STATUSES:
            logger.warning("[nico_api] follow call refused as an auth failure for %s", url)
            return False, True
        if _envelope_ok(resp.text):
            return True, False
        logger.warning("[nico_api] follow call refused for %s: %s", url, resp.text[:200])
        return False, False

    async def _follow_user(self, user_id: str) -> tuple[bool, bool]:
        headers = {
            **self._headers(),
            **_FRONTEND_HEADERS,
            "X-Request-With": "https://www.nicovideo.jp",
            "Referer": "https://www.nicovideo.jp/",
        }
        followed, auth_failed = await self._post_follow(_USER_FOLLOW_URL.format(user_id=user_id), headers)
        if followed:
            logger.info("[nico_api] Following user %s on Nico", user_id)
            return True, False
        if auth_failed:
            # The list check below would fail the same way. Let the
            # caller refresh the session first.
            return False, True
        # A repeat follow can read as an error while the follow
        # stands. The following list is the ground truth.
        if await self._is_following_user(user_id):
            logger.info("[nico_api] User %s is already followed on Nico", user_id)
            return True, False
        return False, False

    async def _is_following_user(self, user_id: str) -> bool:
        headers = {**self._headers(), **_FRONTEND_HEADERS, "Referer": "https://www.nicovideo.jp/"}
        url = _FOLLOWING_USERS_URL
        for _ in range(_MAX_FOLLOW_PAGES):
            try:
                resp = await self.client.get(url, headers=headers)
                resp.raise_for_status()
            except httpx.HTTPError as e:
                logger.warning("[nico_api] following list fetch failed: %s", e)
                return False
            if user_id in _FOLLOWING_USER_RE.findall(resp.text):
                return True
            cursor = _FOLLOWING_CURSOR_RE.search(resp.text)
            if cursor is None or cursor.group(1) == "cursorEnd":
                return False
            url = f"{_FOLLOWING_USERS_URL}&cursor={cursor.group(1)}"
        return False

    async def _follow_community(self, bare: str) -> tuple[bool, bool]:
        digits = bare[2:]
        headers = {
            **self._headers(),
            "Accept": "application/json, text/plain, */*",
            "Referer": f"https://com.nicovideo.jp/motion/{bare}",
        }
        auto_accepts, auth_failed = await self._community_auto_accepts(digits, headers)
        if auth_failed:
            return False, True
        if auto_accepts:
            post_headers = {
                **headers,
                "Content-Type": "application/x-www-form-urlencoded",
                "Origin": "https://com.nicovideo.jp",
                "X-Requested-By": f"https://com.nicovideo.jp/motion/{bare}",
            }
            followed, auth_failed = await self._post_follow(_COMMUNITY_FOLLOW_URL.format(digits=digits), post_headers)
            if followed:
                logger.info("[nico_api] Following community %s on Nico", bare)
                return True, False
            if auth_failed:
                return False, True
        # A gated community, a refused call, or a repeat follow all
        # land here. The follow list settles which one it was.
        if await self._is_following_community(bare):
            logger.info("[nico_api] Community %s is already followed on Nico", bare)
            return True, False
        return False, False

    async def _community_auto_accepts(self, digits: str, headers: dict[str, str]) -> tuple[bool, bool]:
        """(auto-accepts, auth_failed) for one community.

        A follow on a gated community only files a request for the
        owner to approve. Filing requests is out of scope, so a
        gated community reads as not followed here. An auth failure
        on the info call reads as a dead session, like the follow
        call itself.
        """
        try:
            resp = await self.client.get(_COMMUNITY_INFO_URL.format(digits=digits), headers=headers)
            resp.raise_for_status()
        except httpx.HTTPStatusError as e:
            if e.response.status_code in _AUTH_STATUSES:
                logger.warning("[nico_api] community info fetch refused as an auth failure for co%s", digits)
                return False, True
            logger.warning("[nico_api] community info fetch failed for %s: %s", digits, e)
            return False, False
        except httpx.HTTPError as e:
            logger.warning("[nico_api] community info fetch failed for %s: %s", digits, e)
            return False, False
        if '"community_auto_accept_entry":1' in resp.text:
            return True, False
        logger.info("[nico_api] Community co%s needs owner approval to join - not following", digits)
        return False, False

    async def _is_following_community(self, bare: str) -> bool:
        headers = {**self._headers(), "X-Frontend-Id": "6"}
        for page in range(_MAX_FOLLOW_PAGES):
            try:
                resp = await self.client.get(_COMMUNITY_FOLLOWS_URL.format(offset=page * 100), headers=headers)
                resp.raise_for_status()
            except httpx.HTTPError as e:
                logger.warning("[nico_api] community follow list fetch failed: %s", e)
                return False
            followed = _FOLLOWING_COMMUNITY_RE.findall(resp.text)
            if bare in followed:
                return True
            if len(followed) < 100:
                return False
        return False

    async def close(self) -> None:
        if self._owns_client:
            await self.client.aclose()
