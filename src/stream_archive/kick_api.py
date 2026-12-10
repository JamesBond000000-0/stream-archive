import asyncio
import logging
import time
from typing import Any

import httpx

from stream_archive.config import AppConfig

logger = logging.getLogger(__name__)

# The Kick edge intermittently rejects otherwise-valid app-token requests.
# These failures appear as 400/403 waves that recover on their own. A
# descriptive User-Agent instead of the default python-httpx one is the
# standard mitigation for this. Cloudflare-fronted APIs commonly reject
# the SDK default with 403. The retries below ride out remaining blips.
# This string is deliberately versionless: it must stay stable across
# releases.
_USER_AGENT = "stream-archive"

# Transient statuses to retry with short backoff: edge and WAF hiccups
# (429/5xx) and rate limiting. Auth and parameter errors (401/400/403)
# stay immediate.
_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
# Retry only methods where a repeat cannot create a second resource. A
# repeated POST (for example a subscription create) can duplicate it.
_RETRY_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE"})
_MAX_ATTEMPTS = 3
_RETRY_DELAYS = (1.0, 3.0)


class KickAPI:
    TOKEN_URL = "https://id.kick.com/oauth/token"
    CHANNELS_URL = "https://api.kick.com/public/v1/channels"
    USERS_URL = "https://api.kick.com/public/v1/users"
    PUBLIC_KEY_URL = "https://api.kick.com/public/v1/public-key"
    EVENTS_SUBS_URL = "https://api.kick.com/public/v1/events/subscriptions"
    MAX_SLUGS_PER_REQUEST = 50

    def __init__(self, config: AppConfig, http: httpx.AsyncClient | None = None):
        kick = config.kick
        self.client = (
            http
            if http is not None
            else httpx.AsyncClient(
                timeout=httpx.Timeout(10, connect=15),
                headers={"User-Agent": _USER_AGENT},
            )
        )
        self._owns_client = http is None
        self._client_id = kick.client_id
        self._client_secret = kick.client_secret
        self._token: str | None = None
        self._token_expires_at: float = 0
        self._public_key: str | None = None
        self._token_lock = asyncio.Lock()

    async def _request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Send a request, retrying transient failures with short backoff.

        Retries only transient statuses (429/5xx, see ``_RETRY_STATUSES``)
        and transport errors. Auth and parameter errors fail immediately,
        so caller error paths fire without delay. Only repeat-safe methods
        retry (see ``_RETRY_METHODS``), and the OAuth token POST retries
        too. A repeated subscription create could duplicate it.
        """
        for attempt in range(_MAX_ATTEMPTS):
            # The token POST is repeat-safe: it only issues another token.
            retryable = attempt < _MAX_ATTEMPTS - 1 and (method in _RETRY_METHODS or url == self.TOKEN_URL)
            try:
                resp = await self.client.request(method, url, **kwargs)
            except httpx.TransportError:
                if not retryable:
                    raise
                resp = None
            if resp is not None and (not retryable or resp.status_code not in _RETRY_STATUSES):
                return resp
            logger.warning(
                "[kick_api] retrying %s %s (attempt %d/%d): %s",
                method,
                url,
                attempt + 1,
                _MAX_ATTEMPTS,
                resp.status_code if resp is not None else "transport error",
            )
            await asyncio.sleep(_RETRY_DELAYS[min(attempt, len(_RETRY_DELAYS) - 1)])
        msg = "unreachable"
        raise RuntimeError(msg)

    async def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {await self._get_token()}"}

    async def _get_token(self) -> str:
        # Monotonic time, so a clock adjustment cannot make a dead token
        # look valid.
        now = time.monotonic()
        if self._token and now < self._token_expires_at - 60:
            return self._token
        # Single-flight: concurrent callers must not each POST
        # client_credentials. Double-check the cache inside the lock
        # because the winner of the race already refreshed it.
        async with self._token_lock:
            if self._token and time.monotonic() < self._token_expires_at - 60:
                return self._token
            resp = await self._request(
                "POST",
                self.TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
            )
            resp.raise_for_status()
            data = resp.json()
            token = data.get("access_token")
            if not token:
                msg = f"token response missing access_token (status {resp.status_code})"
                raise RuntimeError(msg)
            self._token = token
            self._token_expires_at = time.monotonic() + float(data.get("expires_in", 3600))
            return self._token

    async def get_channel_statuses(self, slugs: list[str]) -> dict[str, dict[str, Any]]:
        """Map slug to {title, game, is_live, broadcaster_user_id}.

        Unknown slugs are absent.
        """
        if not slugs:
            return {}
        headers = await self._headers()
        out = {}
        for i in range(0, len(slugs), self.MAX_SLUGS_PER_REQUEST):
            chunk = slugs[i : i + self.MAX_SLUGS_PER_REQUEST]
            resp = await self._request(
                "GET",
                self.CHANNELS_URL,
                headers=headers,
                params=[("slug", s) for s in chunk],
            )
            resp.raise_for_status()
            payload = resp.json() or {}
            for item in payload.get("data") or []:
                slug = item.get("slug")
                if not slug:
                    # One malformed item must not discard the statuses that
                    # the earlier chunks and items of this call collected.
                    logger.warning("[kick_api] channel item without slug: %r", item)
                    continue
                out[slug] = {
                    "title": item.get("stream_title") or "",
                    "game": (item.get("category") or {}).get("name") or "",
                    "is_live": bool((item.get("stream") or {}).get("is_live")),
                    "broadcaster_user_id": item.get("broadcaster_user_id"),
                }
        return out

    async def get_profile_image(self, slug: str) -> str | None:
        """Profile image URL of one channel's broadcaster, or None.

        The channels payload carries no profile picture, only the
        broadcaster user id. The users endpoint answers
        profile_picture for that id under the same app token.
        """
        headers = await self._headers()
        resp = await self._request("GET", self.CHANNELS_URL, headers=headers, params=[("slug", slug)])
        resp.raise_for_status()
        items = (resp.json() or {}).get("data") or []
        if not items:
            return None
        user_id = items[0].get("broadcaster_user_id")
        if not user_id:
            return None
        resp = await self._request("GET", self.USERS_URL, headers=headers, params={"id": user_id})
        resp.raise_for_status()
        users = (resp.json() or {}).get("data") or []
        if not users:
            return None
        url = users[0].get("profile_picture")
        return url if isinstance(url, str) and url else None

    async def get_top_livestreams(self, limit: int = 5) -> list[tuple[str, int, int]]:
        """Busiest live channels as (slug, broadcaster id, viewers).

        The v1 viewer sort gives the true top. v1 is deprecated, so any
        failure falls back to v2: one page of global plus one page of
        English streams with a client-side max. v2 sorts oldest first,
        so a single page never holds the global top. An empty list means
        Kick returned nothing usable: the caller reports and stops.
        """
        try:
            return await self._top_v1(limit)
        except Exception as e:
            logger.warning("[kick_api] v1 livestreams failed, falling back to v2: %s", e)
        return await self._top_v2(limit)

    async def _top_v1(self, limit: int) -> list[tuple[str, int, int]]:
        headers = await self._headers()
        resp = await self._request(
            "GET",
            "https://api.kick.com/public/v1/livestreams",
            headers=headers,
            params={"sort": "viewer_count", "limit": limit},
        )
        resp.raise_for_status()
        return [
            (item["slug"], int(item["broadcaster_user_id"]), int(item.get("viewer_count") or 0))
            for item in (resp.json().get("data") or [])
            if item.get("slug") and item.get("broadcaster_user_id")
        ]

    async def _top_v2(self, limit: int) -> list[tuple[str, int, int]]:
        """Busiest channels of two v2 pages (global plus English)."""
        headers = await self._headers()
        best: dict[str, tuple[str, int, int]] = {}
        for params in ({"limit": 1000}, {"limit": 1000, "language_code": "en"}):
            resp = await self._request(
                "GET", "https://api.kick.com/public/v2/livestreams", headers=headers, params=params
            )
            resp.raise_for_status()
            for item in resp.json().get("data") or []:
                slug = (item.get("channel") or {}).get("slug")
                uid = (item.get("broadcaster_user") or {}).get("id")
                if slug and uid:
                    # The two pages overlap. One slug counts once, with its
                    # highest viewer count.
                    row = (slug, int(uid), int(item.get("viewer_count") or 0))
                    prev = best.get(slug)
                    if prev is None or row[2] > prev[2]:
                        best[slug] = row
        rows = sorted(best.values(), key=lambda row: row[2], reverse=True)
        return rows[:limit]

    #: Most unfiltered category pages read during a short-name fallback.
    #: Short names skip the ``name`` filter (Kick rejects filters under 3
    #: characters with 400), so the lookup pages the full list instead.
    _CATEGORY_FALLBACK_PAGES = 3

    async def get_categories_by_names(self, names: list[str]) -> dict[str, str]:
        """Map each known name (lowercased) to its canonical Kick category name.

        Only exact (case-insensitive) matches count: the endpoint may
        return partial matches, and those stay out. Unknown names are
        absent. Empty input makes no request. Names under 3 characters
        cannot use the ``name`` filter, so they match against the
        unfiltered list instead.
        """
        if not names:
            return {}
        headers = await self._headers()
        wanted = {name.strip().lower() for name in names if name.strip()}
        found: dict[str, str] = {}
        queryable = [name for name in names if len(name.strip()) >= 3]
        for start in range(0, len(queryable), 100):
            chunk = queryable[start : start + 100]
            resp = await self._request(
                "GET",
                "https://api.kick.com/public/v2/categories",
                headers=headers,
                params=[("name", name) for name in chunk] + [("limit", 100)],
            )
            resp.raise_for_status()
            payload = resp.json() or {}
            for item in payload.get("data") or []:
                name = item.get("name")
                if isinstance(name, str) and name.lower() in wanted:
                    found[name.lower()] = name
        missing = wanted - found.keys()
        short = {name for name in missing if len(name) < 3}
        cursor: str | None = None
        pages = 0
        # Long names missed the exact filter, so they are unknown. Short
        # names never reached a filter, so they match against the list.
        while short and pages < self._CATEGORY_FALLBACK_PAGES:
            params: list[tuple[str, Any]] = [("limit", 1000)]
            if cursor:
                params.append(("cursor", cursor))
            resp = await self._request(
                "GET",
                "https://api.kick.com/public/v2/categories",
                headers=headers,
                params=params,
            )
            resp.raise_for_status()
            payload = resp.json() or {}
            for item in payload.get("data") or []:
                name = item.get("name")
                if isinstance(name, str) and name.lower() in short:
                    found[name.lower()] = name
                    short.discard(name.lower())
            cursor = (payload.get("pagination") or {}).get("next_cursor")
            pages += 1
            if not cursor:
                break
        return found

    async def get_public_key(self, force: bool = False) -> str | None:
        """Return the PEM string used to verify webhook signatures.

        The value is cached in memory. ``force`` bypasses the cache for a
        key-rotation refetch after a signature failure. If a fetch fails,
        the method keeps the previous key, so verification still runs
        against the last known-good key.
        """
        if self._public_key and not force:
            return self._public_key
        resp = await self._request("GET", self.PUBLIC_KEY_URL)
        resp.raise_for_status()
        data = resp.json().get("data")
        if isinstance(data, dict):  # live API nests the PEM under data.public_key
            data = data.get("public_key")
        if data:  # a 200 without a key must not wipe the known-good PEM
            self._public_key = data
        return self._public_key

    def has_public_key(self) -> bool:
        """True when a key is cached, so verification needs no outbound call."""
        return bool(self._public_key)

    def clear_public_key_cache(self) -> None:
        self._public_key = None

    async def list_event_subscriptions(self) -> list[dict[str, Any]]:
        """List all webhook subscriptions for this app with a fail-closed app_id filter.

        The method returns only subscriptions whose app_id matches this
        client_id. The webhook reconcile deletes subscriptions for
        unmonitored broadcasters, so a wrong filter would destroy another
        app's subscriptions. Without a configured client_id, nothing is
        managed.
        """
        if not self._client_id:
            # Nothing can be managed without a client_id, so skip the call.
            return []
        resp = await self._request("GET", self.EVENTS_SUBS_URL, headers=await self._headers())
        resp.raise_for_status()
        payload = resp.json() or {}
        return [s for s in payload.get("data") or [] if s.get("app_id") == self._client_id]

    async def create_event_subscriptions(self, broadcaster_user_id: int, events: list[str]) -> list[dict[str, Any]]:
        """Create webhook subscriptions. Returns created items with subscription_id."""
        resp = await self._request(
            "POST",
            self.EVENTS_SUBS_URL,
            headers=await self._headers(),
            json={
                "broadcaster_user_id": broadcaster_user_id,
                "events": [{"name": name, "version": 1} for name in events],
                "method": "webhook",
            },
        )
        resp.raise_for_status()
        payload = resp.json() or {}
        items: list[dict[str, Any]] = payload.get("data") or []
        return items

    async def delete_event_subscriptions(self, ids: list[str]) -> None:
        if not ids:
            return
        resp = await self._request(
            "DELETE",
            self.EVENTS_SUBS_URL,
            headers=await self._headers(),
            params=[("id", i) for i in ids],
        )
        resp.raise_for_status()

    async def close(self) -> None:
        if self._owns_client:
            await self.client.aclose()
