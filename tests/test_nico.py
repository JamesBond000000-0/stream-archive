import asyncio
import html
import json
import os
import struct

import httpx
import pytest
from conftest import make_config
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from stream_archive.config import bare_name, channel_url, is_nico_channel, normalize_channel_name
from stream_archive.nico_api import NicoAPI
from stream_archive.nico_push import decrypt_push, parse_live_start


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("nico:12345", "nico:12345"),
        ("nico:co6789", "nico:co6789"),
        ("nico:CO6789", "nico:co6789"),
        ("https://live.nicovideo.jp/watch/user/12345", "nico:12345"),
        ("https://live.nicovideo.jp/watch/co6789", "nico:co6789"),
        # A program names one broadcast, not a channel.
        ("https://live.nicovideo.jp/watch/lv12345", None),
        ("nico:lv12345", None),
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


def test_get_program_resolves_the_broadcaster():
    def handler(request):
        assert request.url.path == "/watch/lv123456"
        return httpx.Response(200, text=_watch_page(ON_AIR_PROGRAM))

    api = _nico_api(handler)
    assert asyncio.run(api.get_program("lv123456")) == {
        "channel": "12345",
        "title": "Morning stream",
        "is_live": True,
    }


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


def test_get_program_rejects_a_non_program_id():
    def handler(request):
        msg = "no request expected"
        raise AssertionError(msg)

    api = _nico_api(handler)
    assert asyncio.run(api.get_program("sm47107298")) is None
