import asyncio
import base64
import json
import logging
import os
import re
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from stream_archive.config import AppConfig, atomic_write_private_json
from stream_archive.nico_session import NicoSessionProvider

logger = logging.getLogger(__name__)

AUTOPUSH_URL = "wss://push.services.mozilla.com"
ENDPOINTS_URL = "https://api.push.nicovideo.jp/v1/nicopush/webpush/endpoints.json"
_ACCOUNT_URL = "https://account.nicovideo.jp/my/account"

#: Public application server key of the Nico web push service. Nico
#: ships this key in its service worker. A register call must present
#: it, so autopush accepts subscriptions for Nico notifications only.
VAPID_PUBLIC_KEY = "BC08Fdr2JChSL0kr5imO99L6zZG6Rn0tBAWNTlrZfJtsDoeAvmJSa7CnUOHpNhd5zOk0YnRToEOT47YLet8Dpig="

_LIVE_URL_RE = re.compile(r"^https://live\.nicovideo\.jp/watch/(lv[0-9]+)(?:[?#].*)?$")

#: First reconnect wait after a failure, and its cap. The wait doubles
#: after each failure, so a long outage polls rarely and a short blip
#: recovers fast.
_INITIAL_BACKOFF_S = 10.0
_MAX_BACKOFF_S = 300.0


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _b64url_decode(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def parse_live_start(payload: dict[str, Any]) -> str | None:
    """Program id of a live-start push, or None for any other push.

    The payload names its target in ``data.on_click``. A live start
    points at a live watch page. A video upload points at a video page
    and returns None here, like every other non-live push. The parser
    keys on the URL only, never on the title text: Nico writes the
    titles, and their wording can change at any time.
    """
    data = payload.get("data")
    if not isinstance(data, dict):
        return None
    on_click = data.get("on_click")
    if not isinstance(on_click, str):
        return None
    match = _LIVE_URL_RE.match(on_click)
    return match.group(1) if match else None


def decrypt_push(body: bytes, auth_secret: bytes, private_key: ec.EllipticCurvePrivateKey) -> dict[str, Any]:
    """Decrypt one WebPush body (RFC 8291, aes128gcm) and parse its JSON.

    Raises ValueError on a malformed body or payload. The caller treats
    a failure as one lost notification, never as a listener error.
    """
    if len(body) < 21:
        msg = "push body too short"
        raise ValueError(msg)
    salt = body[:16]
    key_id_len = body[20]
    sender_pub = body[21 : 21 + key_id_len]
    ciphertext = body[21 + key_id_len :]
    if len(sender_pub) != 65 or not ciphertext:
        msg = "push body has no sender key or no ciphertext"
        raise ValueError(msg)
    receiver_pub = private_key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    sender_key = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), sender_pub)
    shared = private_key.exchange(ec.ECDH(), sender_key)
    prk = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=auth_secret,
        info=b"WebPush: info\x00" + receiver_pub + sender_pub,
    ).derive(shared)
    cek = HKDF(algorithm=hashes.SHA256(), length=16, salt=salt, info=b"Content-Encoding: aes128gcm\x00").derive(prk)
    nonce = HKDF(algorithm=hashes.SHA256(), length=12, salt=salt, info=b"Content-Encoding: nonce\x00").derive(prk)
    plain = AESGCM(cek).decrypt(nonce, ciphertext, None)
    # The final record ends with a 0x02 delimiter after zero padding.
    text = plain.rstrip(b"\x00").removesuffix(b"\x02").decode("utf-8", "replace")
    payload = json.loads(text)
    if not isinstance(payload, dict):
        msg = "push payload is not a JSON object"
        raise ValueError(msg)
    return payload


class _PushState:
    """Subscription state of the push listener, persisted as JSON.

    The UAID, the endpoint, and the key pair survive restarts, so a
    restart reuses the same subscription instead of registering a new
    one. A missing or broken file starts a fresh subscription.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.uaid: str | None = None
        self.endpoint: str | None = None
        self.registered: bool = False
        self.private_key = ec.generate_private_key(ec.SECP256R1())
        self.auth_secret = os.urandom(16)
        self._load()

    def _load(self) -> None:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except OSError, ValueError:
            return
        if not isinstance(raw, dict):
            return
        try:
            private_raw = _b64url_decode(str(raw["private_key"]))
            auth = _b64url_decode(str(raw["auth"]))
            key = ec.derive_private_key(int.from_bytes(private_raw, "big"), ec.SECP256R1())
        except KeyError, TypeError, ValueError:
            return
        self.private_key = key
        self.auth_secret = auth
        uaid = raw.get("uaid")
        self.uaid = uaid if isinstance(uaid, str) and uaid else None
        endpoint = raw.get("endpoint")
        self.endpoint = endpoint if isinstance(endpoint, str) and endpoint else None
        self.registered = raw.get("registered") is True

    @property
    def public_key_b64(self) -> str:
        raw = self.private_key.public_key().public_bytes(
            serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
        )
        return _b64url_encode(raw)

    @property
    def auth_b64(self) -> str:
        return _b64url_encode(self.auth_secret)

    def save(self) -> None:
        """Write the state with mode 0600: it holds the push private key."""
        atomic_write_private_json(
            self.path,
            {
                "uaid": self.uaid,
                "endpoint": self.endpoint,
                "registered": self.registered,
                "private_key": _b64url_encode(self.private_key.private_numbers().private_value.to_bytes(32, "big")),
                "auth": self.auth_b64,
            },
        )


class NicoPushListener:
    """WebPush listener for Nico live-start notifications.

    The listener holds one Mozilla autopush connection. Nico sends a
    push when a broadcaster the account follows starts a program. The
    callback receives the program id (``lv...``) of each live start.
    Other pushes (video uploads and the like) are acked and dropped.
    """

    def __init__(
        self,
        config: AppConfig,
        on_live_start: Callable[[str], Awaitable[None]],
        sessions: NicoSessionProvider | None = None,
    ) -> None:
        self._config = config
        self._on_live_start = on_live_start
        #: The shared session provider, when the scheduler wired one.
        #: Its session wins over the config value and can refresh.
        self._sessions = sessions
        self._task: asyncio.Task[None] | None = None

    def _current_session(self) -> str:
        if self._sessions is not None:
            return self._sessions.session
        return self._config.nico.user_session

    def start(self) -> None:
        """Spawn the run loop.

        Without a user session it does nothing, unless login
        credentials are set: the registration then logs in first.
        """
        if self._task is not None:
            return
        if self._sessions is not None:
            if not self._sessions.session and not self._sessions.has_credentials:
                logger.info("[nico_push] no user session or login set, the push listener stays off")
                return
        elif not self._config.nico.user_session:
            logger.info("[nico_push] no user session set, the push listener stays off")
            return
        self._task = asyncio.create_task(self._run_forever())

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        self._task = None

    async def _run_forever(self) -> None:
        state = _PushState(self._config.workdir / self._config.nico.push_state_file)
        delay = _INITIAL_BACKOFF_S
        while True:
            try:
                listening = await self._run_once(state)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                listening = False
                logger.warning("[nico_push] connection failed: %s", e)
            if listening:
                delay = _INITIAL_BACKOFF_S
            await asyncio.sleep(delay)
            delay = min(delay * 2, _MAX_BACKOFF_S)

    async def _run_once(self, state: _PushState) -> bool:
        """Run one autopush connection to its end.

        Returns True when the connection reached the listening state, so
        the caller resets its backoff. Raises on transport and protocol
        failures.
        """
        hello: dict[str, Any] = {"messageType": "hello", "broadcasts": None, "use_webpush": True}
        if state.uaid:
            hello["uaid"] = state.uaid
        listening = False
        async with websockets.connect(
            AUTOPUSH_URL, subprotocols=[websockets.Subprotocol("push-notification")], ping_interval=60
        ) as ws:
            await ws.send(json.dumps(hello))
            async for raw in ws:
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    continue
                mtype = msg.get("messageType")
                if mtype == "hello":
                    uaid = msg.get("uaid")
                    if isinstance(uaid, str) and uaid:
                        state.uaid = uaid
                        state.save()
                    if not state.endpoint:
                        await ws.send(
                            json.dumps(
                                {
                                    "messageType": "register",
                                    "channelID": str(uuid.uuid4()),
                                    "key": VAPID_PUBLIC_KEY,
                                }
                            )
                        )
                    elif not state.registered:
                        await self._register_with_nico(state)
                        listening = True
                    else:
                        listening = True
                elif mtype == "register":
                    endpoint = msg.get("pushEndpoint")
                    if msg.get("status") == 200 and isinstance(endpoint, str) and endpoint:
                        state.endpoint = endpoint
                        state.registered = False
                        state.save()
                        await self._register_with_nico(state)
                        listening = True
                    else:
                        logger.error("[nico_push] autopush register failed: %s", msg)
                        return listening
                elif mtype == "notification":
                    await self._handle_notification(ws, msg, state)
        return listening

    async def _handle_notification(self, ws: Any, msg: dict[str, Any], state: _PushState) -> None:
        """Ack one notification, then hand a live start to the callback."""
        channel_id = msg.get("channelID")
        version = msg.get("version")
        if isinstance(channel_id, str) and isinstance(version, str):
            await ws.send(
                json.dumps(
                    {
                        "messageType": "ack",
                        "updates": [{"channelID": channel_id, "version": version, "code": 100}],
                    }
                )
            )
        data = msg.get("data")
        if not isinstance(data, str) or not data:
            return
        try:
            payload = decrypt_push(_b64url_decode(data), state.auth_secret, state.private_key)
        except Exception:
            logger.warning("[nico_push] a push did not decrypt, dropping it", exc_info=True)
            return
        program_id = parse_live_start(payload)
        if program_id is None:
            return
        logger.info("[nico_push] live start: %s", program_id)
        try:
            await self._on_live_start(program_id)
        except Exception:
            logger.error("[nico_push] live start handler failed for %s", program_id, exc_info=True)

    async def _register_with_nico(self, state: _PushState) -> None:
        """POST the push endpoint to Nico. Raise on a non-200 answer.

        An auth answer (HTTP or envelope status 401/403) means the
        session died. With a session provider wired, one re-login
        runs and the POST retries once with the fresh session.
        Without a session at all, the login runs first: it is the
        only way to get one.
        """
        session = self._current_session()
        refreshed = False
        if not session and self._sessions is not None:
            refreshed = await self._sessions.refresh()
            session = self._current_session()
        if await self._post_registration(state, session):
            return
        # Only an auth answer reaches here: _post_registration raises
        # on any other failure.
        if (
            self._sessions is not None
            and not refreshed
            and await self._sessions.refresh()
            and await self._post_registration(state, self._current_session())
        ):
            return
        msg = "nico endpoint registration failed: the session was refused"
        raise RuntimeError(msg)

    async def _post_registration(self, state: _PushState, session: str) -> bool:
        """One registration POST. True when Nico accepted it.

        Returns False only on an auth answer (HTTP 401/403 or
        envelope status 401/403): the caller may log in and retry.
        Any other non-200 answer raises, like before.
        """
        body = {
            "destApp": "nico_account_webpush",
            "endpoint": {
                "endpoint": state.endpoint,
                "auth": state.auth_b64,
                "p256dh": state.public_key_b64,
            },
        }
        async with httpx.AsyncClient(timeout=httpx.Timeout(30, connect=10)) as client:
            resp = await client.post(
                ENDPOINTS_URL,
                json=body,
                headers={
                    "Referer": _ACCOUNT_URL,
                    "x-request-with": _ACCOUNT_URL,
                    "x-frontend-id": "8",
                    "Cookie": f"user_session={session}",
                },
            )
        status: Any = None
        try:
            payload = resp.json()
        except ValueError:
            payload = None
        if isinstance(payload, dict):
            meta = payload.get("meta")
            if isinstance(meta, dict):
                status = meta.get("status")
        if resp.status_code == 200 and status == 200:
            state.registered = True
            state.save()
            logger.info("[nico_push] push endpoint registered with nico")
            return True
        if resp.status_code in (401, 403) or status in (401, 403):
            logger.warning("[nico_push] nico refused the registration as an auth failure")
            return False
        msg = f"nico endpoint registration failed (http {resp.status_code}, meta status {status})"
        raise RuntimeError(msg)
