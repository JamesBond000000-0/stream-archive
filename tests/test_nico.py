import asyncio
import html
import json
import os
import stat
import struct
from urllib.parse import parse_qs

import httpx
import pytest
from conftest import make_config
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from stream_archive.config import bare_name, channel_url, is_nico_channel, normalize_channel_name
from stream_archive.nico_api import NicoAPI
from stream_archive.nico_push import NicoPushListener, _PushState, decrypt_push, parse_live_start
from stream_archive.nico_session import NicoSessionProvider


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("nico:12345", "nico:12345"),
        ("nico:co6789", "nico:co6789"),
        ("nico:CO6789", "nico:co6789"),
        ("https://live.nicovideo.jp/watch/user/12345", "nico:12345"),
        ("https://live.nicovideo.jp/watch/co6789", "nico:co6789"),
        # A program names one broadcast: it maps to a one-time
        # program channel, not to its broadcaster.
        ("nico:lv12345", "nico:lv12345"),
        ("nico:LV12345", "nico:lv12345"),
        ("https://live.nicovideo.jp/watch/lv12345", "nico:lv12345"),
        ("nico:abc", None),
        ("nico:co", None),
        ("nico:", None),
        ("https://live.nicovideo.jp/watch/user/abc", None),
        ("https://live.nicovideo.jp/watch/", None),
    ],
)
def test_normalize_nico_channel_names(raw, expected):
    assert normalize_channel_name(raw) == expected


@pytest.mark.parametrize(
    "channel, url",
    [
        ("nico:12345", "https://live.nicovideo.jp/watch/user/12345"),
        ("nico:co6789", "https://live.nicovideo.jp/watch/co6789"),
        ("nico:lv12345", "https://live.nicovideo.jp/watch/lv12345"),
    ],
)
def test_nico_channel_url_and_bare_name(channel, url):
    assert channel_url(channel) == url
    assert is_nico_channel(channel)
    assert url.endswith(bare_name(channel))


#: A live-start push, shaped like the pushes Nico sends. Only the
#: on_click URL marks it as a live start.
LIVE_START_PAYLOAD = {
    "title": "Some Userさんが生放送を開始",
    "body": "Morning stream",
    "icon": "https://example.com/icon.jpg",
    "data": {
        "created_at": "2026-12-01T08:40:00.000+09:00",
        "on_click": "https://live.nicovideo.jp/watch/lv123456?from=webpush&_topic=nicolive_user_program_start",
        "tracking_parameter": "live_start-lv123456-webpush-nico_account_webpush",
        "ttl": 259200,
    },
}

#: A real video-upload push, as decrypted by the live spike. It names a
#: video page, so it is not a live start.
VIDEO_UPLOAD_PAYLOAD = {
    "title": "Reyes（レイエス）さんが動画を投稿",
    "body": "【MLB】マット・オルソンの構えを新人時代～今で比較してみた",
    "icon": "https://img.nicoprofile.nimg.jp/usericon/1949/19496749.jpg?1748959686",
    "data": {
        "created_at": "2026-12-01T08:40:00.000+09:00",
        "on_click": "https://www.nicovideo.jp/watch/sm47107298?from=webpush&_topic=nicovideo_user_video_upload",
        "tracking_parameter": "video_upload-sm47107298-webpush-nico_account_webpush",
        "ttl": 259200,
    },
}


@pytest.mark.parametrize(
    "payload, expected",
    [
        (LIVE_START_PAYLOAD, "lv123456"),
        (VIDEO_UPLOAD_PAYLOAD, None),
        ({}, None),
        ({"data": {}}, None),
        ({"data": "not-a-dict"}, None),
        ({"data": {"on_click": 42}}, None),
        ({"data": {"on_click": "https://live.nicovideo.jp/watch/user/12345"}}, None),
    ],
)
def test_parse_live_start(payload, expected):
    assert parse_live_start(payload) == expected


def _encrypt_push(plaintext: bytes, auth_secret: bytes, receiver_public: bytes) -> bytes:
    """Sender side of RFC 8291 aes128gcm, for the decrypt round-trip."""
    sender_key = ec.generate_private_key(ec.SECP256R1())
    sender_public = sender_key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    receiver_key = ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), receiver_public)
    shared = sender_key.exchange(ec.ECDH(), receiver_key)
    salt = os.urandom(16)
    prk = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=auth_secret,
        info=b"WebPush: info\x00" + receiver_public + sender_public,
    ).derive(shared)
    cek = HKDF(algorithm=hashes.SHA256(), length=16, salt=salt, info=b"Content-Encoding: aes128gcm\x00").derive(prk)
    nonce = HKDF(algorithm=hashes.SHA256(), length=12, salt=salt, info=b"Content-Encoding: nonce\x00").derive(prk)
    record = plaintext + b"\x02"
    if len(record) < 256:
        record += b"\x00" * (256 - len(record))
    ciphertext = AESGCM(cek).encrypt(nonce, record, None)
    return salt + struct.pack(">I", 4096) + bytes([len(sender_public)]) + sender_public + ciphertext


def test_decrypt_push_round_trip():
    receiver_key = ec.generate_private_key(ec.SECP256R1())
    receiver_public = receiver_key.public_key().public_bytes(
        serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
    )
    auth_secret = os.urandom(16)
    payload = {"title": "t", "data": {"on_click": "https://live.nicovideo.jp/watch/lv123456"}}
    body = _encrypt_push(json.dumps(payload).encode(), auth_secret, receiver_public)

    assert decrypt_push(body, auth_secret, receiver_key) == payload


def test_decrypt_push_rejects_a_short_body():
    receiver_key = ec.generate_private_key(ec.SECP256R1())
    with pytest.raises(ValueError, match="too short"):
        decrypt_push(b"short", os.urandom(16), receiver_key)


def _watch_page(program: dict) -> str:
    """A watch page with its data-props attribute, as the site serves it."""
    props = html.escape(json.dumps({"program": program}), quote=True)
    return f'<html><body><div id="js-initial-watch-data" data-props="{props}"></div></body></html>'


ON_AIR_PROGRAM = {
    "status": "ON_AIR",
    "title": "Morning stream",
    "nicoliveProgramId": "lv123456",
    "supplier": {"name": "Some User", "supplierType": "user", "programProviderId": "12345"},
}

_clients: list[httpx.AsyncClient] = []


def _nico_api(handler, config=None) -> NicoAPI:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    _clients.append(client)
    return NicoAPI(config or make_config(), http=client)


def test_channel_statuses_read_the_watch_page():
    def handler(request):
        assert request.url.path == "/watch/user/12345"
        return httpx.Response(200, text=_watch_page(ON_AIR_PROGRAM))

    api = _nico_api(handler)
    statuses = asyncio.run(api.get_channel_statuses(["12345"]))

    assert statuses == {
        "12345": {
            "is_live": True,
            "title": "Morning stream",
            "game": None,
            "program_id": "lv123456",
            "author": "Some User",
        }
    }


def test_channel_statuses_community_page():
    def handler(request):
        assert request.url.path == "/watch/co987"
        return httpx.Response(200, text=_watch_page(ON_AIR_PROGRAM))

    api = _nico_api(handler)
    statuses = asyncio.run(api.get_channel_statuses(["co987"]))

    assert statuses["co987"]["is_live"] is True


def test_channel_statuses_ended_program_is_offline():
    ended = {**ON_AIR_PROGRAM, "status": "ENDED"}

    def handler(request):
        return httpx.Response(200, text=_watch_page(ended))

    api = _nico_api(handler)
    statuses = asyncio.run(api.get_channel_statuses(["12345"]))

    # The ended program keeps its title and author, but no program id:
    # a stale id must never reach a start path.
    assert statuses == {
        "12345": {
            "is_live": False,
            "title": "Morning stream",
            "game": None,
            "program_id": None,
            "author": "Some User",
        }
    }


def test_channel_statuses_unreadable_page_yields_no_entry():
    def failing(request):
        return httpx.Response(500, text="error")

    def garbage(request):
        return httpx.Response(200, text="<html><body>no data here</body></html>")

    assert asyncio.run(_nico_api(failing).get_channel_statuses(["12345"])) == {}
    assert asyncio.run(_nico_api(garbage).get_channel_statuses(["12345"])) == {}


def test_channel_statuses_timeout_log_names_the_error(caplog):
    """A timeout with an empty message still logs its type and cause.

    Regression: ``str(ConnectTimeout)`` is empty, so the fetch failure
    logged a blank cause and a network outage looked like nothing.
    """

    def handler(request):
        err = httpx.ConnectTimeout("", request=request)
        err.__cause__ = OSError("[Errno -3] Temporary failure in name resolution")
        raise err

    with caplog.at_level("WARNING", logger="stream_archive.nico_api"):
        assert asyncio.run(_nico_api(handler).get_channel_statuses(["12345"])) == {}

    assert "watch page fetch failed" in caplog.text
    assert "ConnectTimeout" in caplog.text
    assert "Temporary failure in name resolution" in caplog.text


def test_channel_statuses_transport_failure_is_marked_unknown():
    """A transport failure marks the id unknown; an HTTP error does not.

    The monitor keeps a live recording for an unknown id (a connect
    timeout during an outage), but still stops it for an absent id
    whose page answered offline or with an error status.
    """

    def timeout_handler(request):
        msg = ""
        raise httpx.ConnectTimeout(msg, request=request)

    def error_handler(request):
        return httpx.Response(500, text="error")

    timeout_api = _nico_api(timeout_handler)
    assert asyncio.run(timeout_api.get_channel_statuses(["12345"])) == {}
    assert timeout_api.transport_failed_ids == {"12345"}

    error_api = _nico_api(error_handler)
    assert asyncio.run(error_api.get_channel_statuses(["12345"])) == {}
    assert error_api.transport_failed_ids == set()


def test_get_program_resolves_the_broadcaster():
    def handler(request):
        assert request.url.path == "/watch/lv123456"
        return httpx.Response(200, text=_watch_page(ON_AIR_PROGRAM))

    api = _nico_api(handler)
    assert asyncio.run(api.get_program("lv123456")) == {
        "channel": "12345",
        "title": "Morning stream",
        "is_live": True,
        "status": "ON_AIR",
    }


def test_get_program_reports_a_scheduled_program_status():
    scheduled = {**ON_AIR_PROGRAM, "status": "RELEASED"}

    def handler(request):
        return httpx.Response(200, text=_watch_page(scheduled))

    api = _nico_api(handler)
    result = asyncio.run(api.get_program("lv123456"))
    assert result is not None
    # A scheduled program is not live, but its status says it has not
    # ended either: a one-time registration must keep waiting for it.
    assert result["is_live"] is False
    assert result["status"] == "RELEASED"


def test_get_program_community_broadcaster():
    program = {
        **ON_AIR_PROGRAM,
        "supplier": {"name": "Some Community", "supplierType": "community", "programProviderId": "co987"},
    }

    def handler(request):
        return httpx.Response(200, text=_watch_page(program))

    api = _nico_api(handler)
    result = asyncio.run(api.get_program("lv123456"))
    assert result is not None
    assert result["channel"] == "co987"


def test_profile_image_reads_the_user_icon():
    def handler(request):
        assert request.url.path == "/v1/users/12345"
        body = {"data": {"user": {"icons": {"small": "https://img/small.jpg", "large": "https://img/large.jpg"}}}}
        return httpx.Response(200, json=body)

    api = _nico_api(handler)
    assert asyncio.run(api.get_profile_image("12345")) == "https://img/large.jpg"


def test_profile_image_default_avatar_counts_as_none():
    def handler(request):
        body = {
            "data": {
                "user": {
                    "icons": {
                        "small": "https://img.nicoprofile.nimg.jp/usericon/defaults/blank.jpg",
                        "large": "https://img.nicoprofile.nimg.jp/usericon/defaults/blank.jpg",
                    }
                }
            }
        }
        return httpx.Response(200, json=body)

    api = _nico_api(handler)
    assert asyncio.run(api.get_profile_image("12345")) is None


def test_profile_image_unknown_user_is_none():
    def handler(request):
        return httpx.Response(404, json={})

    api = _nico_api(handler)
    assert asyncio.run(api.get_profile_image("12345")) is None


def test_profile_image_reads_the_program_thumbnail():
    program = {
        **ON_AIR_PROGRAM,
        "thumbnail": {
            "small": "https://nicolive.cdn.nimg.jp/live/simg/img/blank_80x80.jpg",
            "large": "https://nicolive.cdn.nimg.jp/live/simg/img/blank_192x144.jpg",
            "huge": {
                "s640x360": "https://listing.example/thumb_640.png",
                "s352x198": "https://listing.example/thumb_352.png",
            },
        },
    }

    def handler(request):
        assert request.url.path == "/watch/lv123456"
        return httpx.Response(200, text=_watch_page(program))

    api = _nico_api(handler)
    # The small and large slots hold the blank placeholder. The huge
    # block carries the real image, so it wins over the placeholders.
    assert asyncio.run(api.get_profile_image("lv123456")) == "https://listing.example/thumb_640.png"


def test_profile_image_community_has_no_read():
    def handler(request):
        msg = "no request expected"
        raise AssertionError(msg)

    api = _nico_api(handler)
    assert asyncio.run(api.get_profile_image("co12345")) is None


def test_get_program_rejects_a_non_program_id():
    def handler(request):
        msg = "no request expected"
        raise AssertionError(msg)

    api = _nico_api(handler)
    assert asyncio.run(api.get_program("sm47107298")) is None


def _nico_api_with_session(handler) -> NicoAPI:
    return _nico_api(handler, make_config(nico={"user_session": "test-session"}))


_FOLLOW_OK = json.dumps({"meta": {"status": 200}, "data": {}})
_FOLLOW_REFUSED = json.dumps({"meta": {"status": 400}, "data": None})


def test_follow_user_posts_the_follow_call():
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(200, text=_FOLLOW_OK)

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("12345")) is True

    (request,) = requests
    assert request.method == "POST"
    assert request.url.host == "user-follow-api.nicovideo.jp"
    assert request.url.path == "/v1/user/followees/niconico-users/12345.json"
    assert request.headers["X-Frontend-Id"] == "6"
    assert request.headers["Cookie"] == "user_session=test-session"


def test_follow_user_already_following_counts_as_followed():
    def handler(request):
        if request.url.host == "user-follow-api.nicovideo.jp":
            # A repeat follow reads as an error on the follow call.
            return httpx.Response(400, text=_FOLLOW_REFUSED)
        assert request.url.host == "nvapi.nicovideo.jp"
        return httpx.Response(
            200,
            text='{"meta":{"status":200},"data":{"items":[{"id":12345,"nickname":"Some User"}],"cursor":"cursorEnd"}}',
        )

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("12345")) is True


def test_follow_user_transport_failure_returns_false():
    def handler(request):
        msg = "boom"
        raise httpx.ConnectError(msg, request=request)

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("12345")) is False


def test_follow_community_posts_after_the_auto_accept_check():
    calls = []

    def handler(request):
        if request.url.path == "/api/v1/communities.json":
            calls.append("info")
            return httpx.Response(200, text='{"meta":{"status":200},"data":[{"community_auto_accept_entry":1}]}')
        calls.append("follow")
        assert request.url.path == "/api/v1/communities/6789/follows.json"
        assert request.headers["X-Requested-By"] == "https://com.nicovideo.jp/motion/co6789"
        return httpx.Response(200, text=_FOLLOW_OK)

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("co6789")) is True
    assert calls == ["info", "follow"]


def test_follow_community_gated_community_is_not_followed():
    def handler(request):
        if request.url.path == "/api/v1/communities.json":
            return httpx.Response(200, text='{"meta":{"status":200},"data":[{"community_auto_accept_entry":0}]}')
        if request.url.path == "/api/v1/my/follows.json":
            return httpx.Response(200, text='{"meta":{"status":200},"data":[]}')
        msg = "a gated community takes no follow call"
        raise AssertionError(msg)

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("co6789")) is False


def test_follow_community_already_following_counts_as_followed():
    def handler(request):
        if request.url.path == "/api/v1/communities.json":
            return httpx.Response(200, text='{"meta":{"status":200},"data":[{"community_auto_accept_entry":1}]}')
        if request.url.path == "/api/v1/communities/6789/follows.json":
            return httpx.Response(400, text=_FOLLOW_REFUSED)
        assert request.url.path == "/api/v1/my/follows.json"
        return httpx.Response(
            200, text='{"meta":{"status":200},"data":[{"global_id":"co6789","name":"Some Community"}]}'
        )

    api = _nico_api_with_session(handler)
    assert asyncio.run(api.follow("co6789")) is True


def test_follow_without_a_session_makes_no_request():
    def handler(request):
        msg = "no request expected without a session"
        raise AssertionError(msg)

    api = _nico_api(handler)
    assert asyncio.run(api.follow("12345")) is False
    assert asyncio.run(api.follow("co6789")) is False


def _session_config(tmp_path, **nico):
    """A config bound to tmp_path, with the given nico settings."""
    config = make_config(nico=nico)
    config._workdir = tmp_path
    return config


def _mock_client(handler) -> httpx.AsyncClient:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    _clients.append(client)
    return client


def _no_request(request):
    msg = "no request expected"
    raise AssertionError(msg)


#: The cookies a done login sets, as the account site serves them.
_LOGIN_COOKIES = [
    ("Set-Cookie", "user_session=fresh-session; Domain=.nicovideo.jp; Path=/"),
    ("Set-Cookie", "user_session_secure=fresh-secure; Domain=.nicovideo.jp; Path=/; Secure"),
]


def _login_ok(request):
    return httpx.Response(200, headers=_LOGIN_COOKIES, text="<html>logged in</html>")


class _FakeNotifier:
    def __init__(self):
        self.messages = []

    async def notify(self, message):
        self.messages.append(message)


def test_login_posts_the_plugin_shape_and_stores_the_cookies(tmp_path):
    seen = {}

    def handler(request):
        seen["url"] = str(request.url)
        seen["body"] = parse_qs(request.content.decode())
        return _login_ok(request)

    config = _session_config(tmp_path, user_session="old-session", email="me@example.com", password="test-password")
    provider = NicoSessionProvider(config, http=_mock_client(handler))

    assert asyncio.run(provider.refresh()) is True

    # The login mirrors the streamlink nicolive plugin: a form POST to
    # the account redirector, site=niconico, mail_tel and password.
    assert seen["url"] == "https://account.nicovideo.jp/login/redirector?site=niconico"
    assert seen["body"] == {"mail_tel": ["me@example.com"], "password": ["test-password"]}
    assert provider.session == "fresh-session"
    assert provider.session_secure == "fresh-secure"

    # The fresh session persists in a private state file, and a new
    # provider on the same config reads it back: the persisted
    # session wins over the config value.
    state_file = tmp_path / "nico_session.json"
    state = json.loads(state_file.read_text())
    assert state["user_session"] == "fresh-session"
    assert state["user_session_secure"] == "fresh-secure"
    assert state["last_login_attempt"] > 0
    assert stat.S_IMODE(state_file.stat().st_mode) == 0o600
    assert NicoSessionProvider(config).session == "fresh-session"


def test_login_without_a_session_cookie_fails_and_alerts_once(tmp_path):
    calls = []

    def handler(request):
        calls.append(request)
        # The login form again, with no cookie: the login did not go
        # through (wrong password, a one-time password, a bot check).
        return httpx.Response(200, text="<html>login form</html>")

    notifier = _FakeNotifier()
    config = _session_config(tmp_path, email="me@example.com", password="test-password")
    provider = NicoSessionProvider(config, http=_mock_client(handler), notifier=notifier)

    assert asyncio.run(provider.refresh()) is False
    assert asyncio.run(provider.refresh()) is False

    # The cooldown holds the second call back before any request, and
    # the admin hears about the episode once.
    assert len(calls) == 1
    assert len(notifier.messages) == 1
    assert provider.session == ""


def test_login_cooldown_survives_a_restart(tmp_path):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, text="<html>login form</html>")

    config = _session_config(tmp_path, email="me@example.com", password="test-password")
    first = NicoSessionProvider(config, http=_mock_client(handler))
    assert asyncio.run(first.refresh()) is False

    # The attempt time persists in the state file, so a new provider
    # (a restart) keeps the cooldown instead of logging in again.
    second = NicoSessionProvider(config, http=_mock_client(handler))
    assert asyncio.run(second.refresh()) is False
    assert len(calls) == 1


def test_refresh_without_credentials_makes_no_request(tmp_path):
    config = _session_config(tmp_path, user_session="some-session")
    provider = NicoSessionProvider(config, http=_mock_client(_no_request))

    assert provider.has_credentials is False
    assert asyncio.run(provider.refresh()) is False
    # The configured session stays the session: nothing was replaced.
    assert provider.session == "some-session"


def test_plugin_options_pick_the_login_the_plugin_gets(tmp_path):
    with_session = NicoSessionProvider(
        _session_config(tmp_path, user_session="cfg-session", email="me@example.com", password="test-password"),
        http=_mock_client(_no_request),
    )
    assert with_session.plugin_options() == {"user-session": "cfg-session"}

    with_credentials = NicoSessionProvider(
        _session_config(tmp_path, email="me@example.com", password="test-password"),
        http=_mock_client(_no_request),
    )
    assert with_credentials.plugin_options() == {"email": "me@example.com", "password": "test-password"}

    anonymous = NicoSessionProvider(_session_config(tmp_path), http=_mock_client(_no_request))
    assert anonymous.plugin_options() == {}


def test_follow_refreshes_a_dead_session_and_retries_once(tmp_path):
    follow_cookies = []

    def api_handler(request):
        follow_cookies.append(request.headers.get("Cookie"))
        if len(follow_cookies) == 1:
            # The configured session is dead.
            return httpx.Response(401, text=json.dumps({"meta": {"status": 401}, "data": None}))
        return httpx.Response(200, text=_FOLLOW_OK)

    login_calls = []

    def login_handler(request):
        login_calls.append(request)
        return _login_ok(request)

    config = _session_config(tmp_path, user_session="dead-session", email="me@example.com", password="test-password")
    provider = NicoSessionProvider(config, http=_mock_client(login_handler))
    api = NicoAPI(config, http=_mock_client(api_handler), sessions=provider)

    assert asyncio.run(api.follow("12345")) is True

    # One refused follow, one login, one retried follow that carries
    # the fresh session.
    assert follow_cookies == ["user_session=dead-session", "user_session=fresh-session"]
    assert len(login_calls) == 1


def test_follow_auth_failure_without_credentials_stays_failed(tmp_path):
    posts = []

    def api_handler(request):
        posts.append(request)
        return httpx.Response(403, text=json.dumps({"meta": {"status": 403}, "data": None}))

    config = _session_config(tmp_path, user_session="dead-session")
    provider = NicoSessionProvider(config, http=_mock_client(_no_request))
    api = NicoAPI(config, http=_mock_client(api_handler), sessions=provider)

    assert asyncio.run(api.follow("12345")) is False
    # No credentials, so no login and no retry: the one refused call
    # is the whole story.
    assert len(posts) == 1


async def _no_live_start(program_id):
    msg = "no live start expected"
    raise AssertionError(msg)


def test_push_registration_refreshes_a_dead_session_and_retries_once(tmp_path, monkeypatch):
    registrations = []

    def registration_handler(request):
        registrations.append(request.headers.get("Cookie"))
        if len(registrations) == 1:
            return httpx.Response(401, json={"meta": {"status": 401}, "data": None})
        return httpx.Response(200, json={"meta": {"status": 200}, "data": {}})

    config = _session_config(tmp_path, user_session="dead-session", email="me@example.com", password="test-password")
    # The provider's login client is built before the patch below, so
    # the patch cannot hijack it.
    provider = NicoSessionProvider(config, http=_mock_client(_login_ok))
    listener = NicoPushListener(config, _no_live_start, sessions=provider)
    state = _PushState(tmp_path / "nico_push.json")
    state.endpoint = "https://push.example.com/endpoint"

    # The listener builds its registration client from the class, so
    # the test swaps the class for one on a mock transport.
    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: real_client(transport=httpx.MockTransport(registration_handler)),
    )

    asyncio.run(listener._register_with_nico(state))

    assert state.registered is True
    # The retry carries the session the login set, not the dead one.
    assert registrations == ["user_session=dead-session", "user_session=fresh-session"]
