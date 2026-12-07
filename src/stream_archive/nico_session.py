from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from stream_archive.config import AppConfig, atomic_write_private_json

if TYPE_CHECKING:
    from stream_archive.notifier import Notifier

logger = logging.getLogger(__name__)

# A descriptive User-Agent, like the other Nico clients: some edges
# reject the httpx default.
_USER_AGENT = "stream-archive"

#: Login endpoint and shape, as the streamlink nicolive plugin uses
#: them today: a form POST to the account redirector with the
#: ``site=niconico`` parameter and the ``mail_tel`` / ``password``
#: fields. The login counts as done when the replies set a
#: ``user_session`` cookie. A login that needs a second step (a
#: one-time password, a bot check) sets no cookie here, so it reads
#: as a failed login: this app cannot answer that step.
LOGIN_URL = "https://account.nicovideo.jp/login/redirector"
_LOGIN_PARAMS = {"site": "niconico"}

#: One login attempt per hour at most. The attempt time persists in
#: the state file, so a restart does not reset the wait. A dead
#: session plus a login storm helps no one: Nico can lock an account
#: that tries too often.
_LOGIN_COOLDOWN_S = 3600.0


class NicoSessionProvider:
    """The Nico account session, shared by every consumer.

    The configured ``user_session`` is the bootstrap value. A refresh
    (one login with the configured email and password) replaces it,
    and the state file keeps the fresh session across restarts: a
    persisted session wins over the config value. Consumers read
    ``session`` at call time, so one refresh reaches all of them.

    A refresh runs only from an auth failure a consumer reports, and
    only when email and password are set. With no credentials, a
    refresh is a no-op that logs once per failure episode.
    """

    def __init__(
        self,
        config: AppConfig,
        http: httpx.AsyncClient | None = None,
        notifier: Notifier | None = None,
    ) -> None:
        self._config = config
        # An injected client serves tests. Production passes none and
        # each login attempt builds its own client, so the login
        # cookies never mix into a shared cookie jar.
        self._http = http
        self._notifier = notifier
        self._session = ""
        self._session_secure = ""
        self._last_attempt = 0.0
        #: The admin heard about the current failure episode. A fresh
        #: login resets it, so the next episode alerts again.
        self._alerted = False
        self._no_credentials_logged = False
        self._load()

    @property
    def _state_path(self) -> Path:
        return self._config.workdir / self._config.nico.session_state_file

    def _load(self) -> None:
        try:
            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
        except OSError, RuntimeError, ValueError:
            return
        if not isinstance(raw, dict):
            return
        session = raw.get("user_session")
        if isinstance(session, str):
            self._session = session
        secure = raw.get("user_session_secure")
        if isinstance(secure, str):
            self._session_secure = secure
        attempt = raw.get("last_login_attempt")
        if isinstance(attempt, (int, float)) and not isinstance(attempt, bool):
            self._last_attempt = float(attempt)

    def _save(self) -> None:
        """Write the state with mode 0600: it holds a live session.

        A failed write only logs. The in-memory session still serves
        this run; the next restart falls back to the config value.
        """
        try:
            atomic_write_private_json(
                self._state_path,
                {
                    "user_session": self._session,
                    "user_session_secure": self._session_secure,
                    "last_login_attempt": self._last_attempt,
                },
            )
        except OSError, RuntimeError:
            logger.warning("[nico_session] cannot write the session state file", exc_info=True)

    @property
    def session(self) -> str:
        """The current user_session: the refreshed one, else the config value."""
        return self._session or self._config.nico.user_session

    @property
    def session_secure(self) -> str:
        """The user_session_secure cookie of the last login, if it set one."""
        return self._session_secure

    @property
    def has_credentials(self) -> bool:
        nico = self._config.nico
        return bool(nico.email and nico.password)

    def plugin_options(self) -> dict[str, str]:
        """streamlink nicolive options for the current login state.

        A session wins: it is the login the account already holds.
        Email and password go to the plugin only when no session
        exists, so the plugin logs in itself for that one resolve.
        """
        session = self.session
        if session:
            return {"user-session": session}
        nico = self._config.nico
        if nico.email and nico.password:
            return {"email": nico.email, "password": nico.password}
        return {}

    async def refresh(self) -> bool:
        """Try one login to replace a dead session. True on a fresh session.

        At most one attempt runs per cooldown window. A failed
        attempt alerts the admin once per failure episode.
        """
        if not self.has_credentials:
            if not self._no_credentials_logged:
                self._no_credentials_logged = True
                logger.warning(
                    "[nico_session] the session reads as dead and no email/password is set, so no re-login can run"
                )
            await self._alert(
                "Nico session expired and no email/password is configured for a re-login. "
                "Set a fresh user_session, or set nico.email and nico.password."
            )
            return False
        now = time.time()
        if now - self._last_attempt < _LOGIN_COOLDOWN_S:
            logger.info("[nico_session] a login ran less than an hour ago, skipping this re-login")
            return False
        # Persist the attempt before the call: a crash mid-login must
        # not reset the cooldown.
        self._last_attempt = now
        self._save()
        fresh = await self._login()
        if fresh is None:
            logger.warning("[nico_session] the re-login failed, the old session stays in place")
            await self._alert(
                "Nico session expired and the re-login failed. "
                "Check nico.email and nico.password, or set a fresh user_session."
            )
            return False
        self._session, self._session_secure = fresh
        self._save()
        self._alerted = False
        self._no_credentials_logged = False
        logger.info("[nico_session] logged in again, the fresh session is in place")
        return True

    async def _alert(self, message: str) -> None:
        """Send one admin notice per failure episode, when a notifier is wired."""
        if self._notifier is None or self._alerted:
            return
        self._alerted = True
        try:
            await self._notifier.notify(message)
        except Exception:
            logger.warning("[nico_session] the admin notice failed", exc_info=True)

    async def _login(self) -> tuple[str, str] | None:
        if self._http is not None:
            return await self._login_with(self._http)
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(30, connect=10),
            headers={"User-Agent": _USER_AGENT},
            follow_redirects=True,
        ) as client:
            return await self._login_with(client)

    async def _login_with(self, client: httpx.AsyncClient) -> tuple[str, str] | None:
        """One login POST. The cookie pair it set, or None when it set none."""
        nico = self._config.nico
        try:
            await client.post(
                LOGIN_URL,
                params=_LOGIN_PARAMS,
                data={"mail_tel": nico.email, "password": nico.password},
            )
        except httpx.HTTPError as e:
            logger.warning("[nico_session] the login request failed: %s", e)
            return None
        session = client.cookies.get("user_session", default=None)
        if not session:
            return None
        return session, client.cookies.get("user_session_secure", default=None) or ""
