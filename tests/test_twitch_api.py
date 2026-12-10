import asyncio

import httpx
import pytest
from conftest import make_config as _make_config

from stream_archive.twitch_api import _MAX_QUERY_ITEMS, TwitchAPI


class YieldingTransport(httpx.AsyncBaseTransport):
    """A transport that turns the event loop before it answers.

    MockTransport calls its handler straight from the await, so a burst of
    callers can never overlap and the single-flight test would pass without a
    lock. The yields give the other callers a turn while the request is in
    flight.
    """

    def __init__(self, handler, yields=20):
        self._handler = handler
        self._yields = yields

    async def handle_async_request(self, request):
        for _ in range(self._yields):
            await asyncio.sleep(0)
        return self._handler(request)


def token_handler(request):
    assert request.url.path == "/oauth2/token"
    assert request.method == "POST"
    form = request.content.decode()
    assert "grant_type=client_credentials" in form
    assert "client_id=client_id" in form
    assert "client_secret=client_secret" in form
    return httpx.Response(200, json={"access_token": "tok-1", "expires_in": 3600})


def no_other_request(request):
    pytest.fail(f"unexpected request: {request.method} {request.url}")


def make_api(handler=no_other_request, transport=None, token=token_handler):
    """Build a TwitchAPI on an injected mock-transport client.

    Every Twitch call needs a token first, so that POST is served here and
    ``handler`` describes only the endpoint under test. Injecting the client
    through the constructor leaves TwitchAPI without ownership of it, so the
    tests close this one themselves.
    """

    def route(request):
        if request.url.path == "/oauth2/token":
            return token(request)
        return handler(request)

    transport = httpx.MockTransport(route) if transport is None else transport(route)
    client = httpx.AsyncClient(transport=transport)
    # Twitch calls need no Kick credentials, so the Kick section stays empty.
    return TwitchAPI(_make_config(kick={"client_id": "", "client_secret": ""}), http=client)


def assert_auth_headers(request):
    """The Helix calls must carry the token and the client id of the app."""
    assert request.headers["Authorization"] == "Bearer tok-1"
    assert request.headers["Client-Id"] == "client_id"


def test_get_profile_image_returns_the_url():
    def handler(request):
        assert_auth_headers(request)
        assert request.url.path == "/helix/users"
        assert request.url.params["login"] == "someone"
        return httpx.Response(
            200, json={"data": [{"id": "1", "login": "someone", "profile_image_url": "https://cdn.example/p.png"}]}
        )

    api = make_api(handler)
    assert asyncio.run(api.get_profile_image("someone")) == "https://cdn.example/p.png"


def test_get_profile_image_unknown_user_returns_none():
    def handler(request):
        return httpx.Response(200, json={"data": []})

    api = make_api(handler)
    assert asyncio.run(api.get_profile_image("ghost")) is None


def test_token_fetched_and_cached():
    calls = {"tokens": 0}

    def token(request):
        calls["tokens"] += 1
        return token_handler(request)

    api = make_api(token=token)

    async def scenario():
        try:
            assert await api._get_token() == "tok-1"
            assert await api._get_token() == "tok-1"
        finally:
            await api.client.aclose()

    asyncio.run(scenario())
    assert calls["tokens"] == 1


def test_concurrent_token_refresh_is_single_flight():
    """A burst of callers must produce exactly one client_credentials POST."""
    calls = {"tokens": 0}

    def token(request):
        calls["tokens"] += 1
        return token_handler(request)

    api = make_api(transport=YieldingTransport, token=token)

    async def scenario():
        try:
            return await asyncio.gather(*[api._get_token() for _ in range(5)])
        finally:
            await api.client.aclose()

    assert asyncio.run(scenario()) == ["tok-1"] * 5
    assert calls["tokens"] == 1


def test_token_request_error_is_not_cached():
    """A failed token POST must raise and must not poison the cache."""
    calls = {"tokens": 0}

    def token(request):
        calls["tokens"] += 1
        return httpx.Response(400, json={"message": "invalid client"})

    api = make_api(token=token)

    async def scenario():
        try:
            with pytest.raises(httpx.HTTPStatusError):
                await api._get_token()
            assert api._token is None
            assert calls["tokens"] == 1
            with pytest.raises(httpx.HTTPStatusError):
                await api._get_token()  # the failure is not cached: it retries
            assert calls["tokens"] == 2
        finally:
            await api.client.aclose()

    asyncio.run(scenario())


def test_short_lived_token_is_refetched_after_expiry():
    """A token inside the 60s safety margin must trigger a second POST."""
    tokens = []

    def token(request):
        tokens.append("tok")
        return httpx.Response(200, json={"access_token": f"tok-{len(tokens)}", "expires_in": 30})

    api = make_api(token=token)

    async def scenario():
        try:
            return [await api._get_token(), await api._get_token()]
        finally:
            await api.client.aclose()

    # expires_in=30 keeps the token inside the `now < expiry - 60` margin, so
    # every call refetches instead of serving the stale cached value.
    assert asyncio.run(scenario()) == ["tok-1", "tok-2"]


def test_resolve_user_ids_keeps_max_items_in_one_request():
    """Exactly _MAX_QUERY_ITEMS names still fit in one GET."""
    logins = [f"user{i}" for i in range(_MAX_QUERY_ITEMS)]
    chunks = []

    def handler(request):
        assert request.url.path == "/helix/users"
        assert_auth_headers(request)
        chunk = request.url.params.get_list("login")
        chunks.append(chunk)
        return httpx.Response(200, json={"data": [{"login": n, "id": f"id-{n}"} for n in chunk]})

    api = make_api(handler)

    async def scenario():
        try:
            return await api.resolve_user_ids(logins)
        finally:
            await api.client.aclose()

    resolved = asyncio.run(scenario())

    assert [len(chunk) for chunk in chunks] == [_MAX_QUERY_ITEMS]
    assert resolved == {name: f"id-{name}" for name in logins}


def test_resolve_user_ids_splits_over_max_items_into_chunks():
    """The names past the limit need a second GET. The map keeps the caller's names."""
    logins = [f"user{i}" for i in range(_MAX_QUERY_ITEMS + 4)] + ["MixedCase"]
    chunks = []

    def handler(request):
        assert request.url.path == "/helix/users"
        assert_auth_headers(request)
        chunk = request.url.params.get_list("login")
        chunks.append(chunk)
        # Twitch answers with the canonical lowercase login.
        return httpx.Response(200, json={"data": [{"login": n.lower(), "id": f"id-{n.lower()}"} for n in chunk]})

    api = make_api(handler)

    async def scenario():
        try:
            return await api.resolve_user_ids(logins)
        finally:
            await api.client.aclose()

    resolved = asyncio.run(scenario())

    # One GET per chunk: the first _MAX_QUERY_ITEMS names, then the rest.
    assert [len(chunk) for chunk in chunks] == [_MAX_QUERY_ITEMS, 5]
    assert [name for chunk in chunks for name in chunk] == logins
    assert resolved == {name: f"id-{name.lower()}" for name in logins}
    # A mixed-case configured name is a key of the result, not the canonical
    # lowercase login.
    assert resolved["MixedCase"] == "id-mixedcase"


def test_get_live_streams_splits_over_max_items_into_chunks():
    """The ids past the limit need a second GET. The map holds every live stream."""
    user_ids = {f"ch{i}": f"u{i}" for i in range(_MAX_QUERY_ITEMS + 5)}
    chunks = []

    def handler(request):
        assert request.url.path == "/helix/streams"
        assert_auth_headers(request)
        chunk = request.url.params.get_list("user_id")
        chunks.append(chunk)
        return httpx.Response(200, json={"data": [{"user_id": uid, "title": f"T-{uid}"} for uid in chunk]})

    api = make_api(handler)

    async def scenario():
        try:
            return await api.get_live_streams(user_ids)
        finally:
            await api.client.aclose()

    streams = asyncio.run(scenario())

    assert [len(chunk) for chunk in chunks] == [_MAX_QUERY_ITEMS, 5]
    assert set(streams) == {f"u{i}" for i in range(_MAX_QUERY_ITEMS + 5)}
    # The stream of the trailing chunk is keyed by its user id.
    assert streams[f"u{_MAX_QUERY_ITEMS + 4}"]["title"] == f"T-u{_MAX_QUERY_ITEMS + 4}"


def test_empty_input_asks_the_api_for_nothing():
    """An empty input needs no token and no request."""
    requests = []
    tokens = []

    def handler(request):
        requests.append(request.url.path)
        pytest.fail(f"unexpected request: {request.method} {request.url}")

    def counting_token(request):
        tokens.append(request.url.path)
        return token_handler(request)

    api = make_api(handler, token=counting_token)

    async def scenario():
        try:
            assert await api.resolve_user_ids([]) == {}
            assert await api.get_live_streams({}) == {}
        finally:
            await api.client.aclose()

    asyncio.run(scenario())
    assert requests == []
    assert tokens == []  # the early return runs before the token fetch


def test_create_eventsub_subscription_answers_a_non_json_body_with_an_empty_dict():
    """A handled status with a non-JSON body must not raise a parse error."""

    def handler(request):
        assert request.url.path == "/helix/eventsub/subscriptions"
        assert_auth_headers(request)
        # A proxy or a WAF can answer a handled status with an HTML page.
        return httpx.Response(409, content=b"<html>conflict</html>")

    api = make_api(handler)
    payload = {"type": "channel.follow", "version": "2", "condition": {"broadcaster_user_id": "1"}}

    async def scenario():
        try:
            return await api.create_eventsub_subscription(payload)
        finally:
            await api.client.aclose()

    assert asyncio.run(scenario()) == (409, {})


def test_create_eventsub_subscription_raises_for_an_unhandled_status():
    """A status that the callers do not handle must raise."""

    def handler(request):
        assert request.url.path == "/helix/eventsub/subscriptions"
        return httpx.Response(401, json={"message": "invalid token"})

    api = make_api(handler)
    payload = {"type": "channel.follow", "version": "2", "condition": {"broadcaster_user_id": "1"}}

    async def scenario():
        try:
            with pytest.raises(httpx.HTTPStatusError):
                await api.create_eventsub_subscription(payload)
        finally:
            await api.client.aclose()

    asyncio.run(scenario())


def test_get_games_by_names_maps_exact_names_only():
    def handler(request):
        assert_auth_headers(request)
        assert request.url.path == "/helix/games"
        names = [v for k, v in request.url.params.multi_items() if k == "name"]
        assert names == ["Just Chatting", "Nope"]
        return httpx.Response(200, json={"data": [{"id": "509658", "name": "Just Chatting", "box_art_url": ""}]})

    api = make_api(handler)

    async def scenario():
        try:
            assert await api.get_games_by_names(["Just Chatting", "Nope"]) == {"just chatting": "Just Chatting"}
            assert await api.get_games_by_names([]) == {}
        finally:
            await api.client.aclose()

    asyncio.run(scenario())


def test_search_categories_returns_names_in_order():
    def handler(request):
        assert_auth_headers(request)
        assert request.url.path == "/helix/search/categories"
        assert request.url.params["query"] == "Just Chat"
        return httpx.Response(
            200, json={"data": [{"id": "509658", "name": "Just Chatting"}, {"id": "123", "name": "Just Chatting 2"}]}
        )

    api = make_api(handler)

    async def scenario():
        try:
            assert await api.search_categories("Just Chat") == ["Just Chatting", "Just Chatting 2"]
            assert await api.search_categories("   ") == []
        finally:
            await api.client.aclose()

    asyncio.run(scenario())


def test_resolve_user_logins_maps_ids_to_current_logins():
    """The users endpoint answers by id with the current login, so a
    renamed account reports its new name under the same id. An id with
    no answer (a deleted account) stays absent."""

    def handler(request):
        assert request.url.path == "/helix/users"
        assert_auth_headers(request)
        ids = request.url.params.get_list("id")
        assert ids == ["111", "222"]
        return httpx.Response(200, json={"data": [{"id": "111", "login": "newname"}]})

    api = make_api(handler)

    async def scenario():
        try:
            return await api.resolve_user_logins(["111", "222"])
        finally:
            await api.client.aclose()

    assert asyncio.run(scenario()) == {"111": "newname"}


def test_resolve_user_logins_empty_input_makes_no_request():
    api = make_api()  # any request fails the test

    async def scenario():
        try:
            return await api.resolve_user_logins([])
        finally:
            await api.client.aclose()

    assert asyncio.run(scenario()) == {}


def test_resolve_user_logins_timeout_log_names_the_error(caplog):
    """A timeout with an empty message still logs its type and cause.

    Regression: ``str(ConnectTimeout)`` is empty, so the resolve
    failure logged a blank cause during a network outage.
    """

    def handler(request):
        err = httpx.ConnectTimeout("", request=request)
        err.__cause__ = OSError("[Errno -3] Temporary failure in name resolution")
        raise err

    api = make_api(handler)

    async def scenario():
        try:
            await api.resolve_user_logins(["111"])
        finally:
            await api.client.aclose()

    with caplog.at_level("ERROR", logger="stream_archive.twitch_api"), pytest.raises(httpx.ConnectTimeout):
        asyncio.run(scenario())

    assert "resolve_user_logins failed: ConnectTimeout" in caplog.text
    assert "Temporary failure in name resolution" in caplog.text
