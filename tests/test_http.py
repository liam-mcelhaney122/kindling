"""Tests for kindling.http — auth strategies, connection, pagination, parsing.

The HTTP session is injected, so no network (and no Spark) is needed.
"""

import base64
import json

import pytest

from kindling.http import (
    ApiKeyAuth,
    BasicAuth,
    BearerAuth,
    CursorPaginator,
    HttpConnection,
    HttpConnectionFactory,
    LinkHeaderPaginator,
    NoAuth,
    OAuth2ClientCredentialsAuth,
    OffsetPaginator,
    PageNumberPaginator,
    TokenProviderAuth,
)


class FakeResponse:
    def __init__(self, status_code=200, body=None, text=None, headers=None, links=None):
        self.status_code = status_code
        self._body = body
        self.text = text if text is not None else json.dumps(body)
        self.headers = headers or {"Content-Type": "application/json"}
        self.links = links or {}

    def json(self):
        if self._body is None:
            return json.loads(self.text)
        return self._body


class FakeSession:
    """Records requests and plays back a scripted list of responses."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, params=None, headers=None, timeout=None, verify=None, **kw):
        self.calls.append({"method": method, "url": url, "params": params, "headers": headers})
        return self.responses.pop(0)

    def post(self, url, data=None, timeout=None):
        self.calls.append({"method": "POST", "url": url, "data": data})
        return self.responses.pop(0)


# --------------------------------------------------------------------------- auth

def test_basic_auth_header():
    headers, params = {}, {}
    BasicAuth("user", "pass").apply(headers, params)
    expected = base64.b64encode(b"user:pass").decode()
    assert headers["Authorization"] == f"Basic {expected}"


def test_bearer_auth_header():
    headers = {}
    BearerAuth("tok123").apply(headers, {})
    assert headers["Authorization"] == "Bearer tok123"


def test_api_key_header_and_query():
    headers, params = {}, {}
    ApiKeyAuth("k1", name="X-Key").apply(headers, params)
    assert headers["X-Key"] == "k1"

    headers, params = {}, {}
    ApiKeyAuth("k2", name="api_key", location="query").apply(headers, params)
    assert params["api_key"] == "k2"


def test_api_key_rejects_bad_location():
    with pytest.raises(ValueError):
        ApiKeyAuth("k", location="body")


def test_token_provider_callable_cached_until_invalidate():
    calls = []

    def provider():
        calls.append(1)
        return f"tok{len(calls)}"

    auth = TokenProviderAuth(provider)
    headers = {}
    auth.apply(headers, {})
    auth.apply(headers, {})
    assert headers["Authorization"] == "Bearer tok1"
    assert len(calls) == 1

    auth.invalidate()
    auth.apply(headers, {})
    assert headers["Authorization"] == "Bearer tok2"


def test_token_provider_object_with_get_token():
    class Provider:
        def get_token(self):
            return "obj-token"

    headers = {}
    TokenProviderAuth(Provider(), scheme="Token").apply(headers, {})
    assert headers["Authorization"] == "Token obj-token"


def test_token_provider_rejects_bad_provider():
    auth = TokenProviderAuth(42)
    with pytest.raises(TypeError):
        auth.apply({}, {})


def test_oauth2_fetches_and_caches_token():
    session = FakeSession([
        FakeResponse(body={"access_token": "t1", "expires_in": 3600}),
    ])
    auth = OAuth2ClientCredentialsAuth(
        "https://auth.example.com/token", "cid", "secret", scope="read", session=session,
    )
    headers = {}
    auth.apply(headers, {})
    auth.apply(headers, {})  # cached: no second token call
    assert headers["Authorization"] == "Bearer t1"
    assert len(session.calls) == 1
    assert session.calls[0]["data"]["grant_type"] == "client_credentials"
    assert session.calls[0]["data"]["scope"] == "read"


def test_oauth2_error_response_raises():
    session = FakeSession([FakeResponse(status_code=400, body={"error": "bad"})])
    auth = OAuth2ClientCredentialsAuth("https://auth/token", "cid", "sec", session=session)
    with pytest.raises(RuntimeError, match="status 400"):
        auth.apply({}, {})


# ------------------------------------------------------------------------ factory

def test_factory_selects_strategy_from_kwargs():
    factory = HttpConnectionFactory()
    assert isinstance(factory.create_auth(username="u", password="p"), BasicAuth)
    assert isinstance(factory.create_auth(token="t"), BearerAuth)
    assert isinstance(factory.create_auth(api_key="k"), ApiKeyAuth)
    assert isinstance(
        factory.create_auth(token_url="https://a/t", client_id="c", client_secret="s"),
        OAuth2ClientCredentialsAuth,
    )
    assert isinstance(factory.create_auth(token_provider=lambda: "t"), TokenProviderAuth)
    assert isinstance(factory.create_auth(), NoAuth)


def test_factory_rejects_ambiguous_and_partial_credentials():
    factory = HttpConnectionFactory()
    with pytest.raises(ValueError, match="Ambiguous"):
        factory.create_auth(token="t", api_key="k")
    with pytest.raises(ValueError, match="both username and password"):
        factory.create_auth(username="u")
    with pytest.raises(ValueError, match="client_id"):
        factory.create_auth(token_url="https://a/t")


def test_factory_connection_defaults_and_overrides():
    factory = HttpConnectionFactory(timeout=5, headers={"X-App": "kindling"})
    conn = factory.create_connection("https://api.example.com/", timeout=10)
    assert conn.base_url == "https://api.example.com"
    assert conn.timeout == 10
    assert conn.default_headers == {"X-App": "kindling"}


# --------------------------------------------------------------------- connection

def make_connection(responses, **kwargs):
    session = FakeSession(responses)
    conn = HttpConnection("https://api.example.com", session=session, **kwargs)
    return conn, session


def test_request_joins_url_and_applies_auth():
    conn, session = make_connection(
        [FakeResponse(body={"ok": True})], auth=BearerAuth("tok"),
    )
    conn.get("/v1/users", params={"limit": 5})
    call = session.calls[0]
    assert call["url"] == "https://api.example.com/v1/users"
    assert call["params"] == {"limit": 5}
    assert call["headers"]["Authorization"] == "Bearer tok"


def test_request_refreshes_auth_on_401():
    tokens = iter(["stale", "fresh"])
    auth = TokenProviderAuth(lambda: next(tokens))
    conn, session = make_connection(
        [FakeResponse(status_code=401, body={}), FakeResponse(body={"ok": True})], auth=auth,
    )
    conn.get("/v1/thing")
    assert session.calls[0]["headers"]["Authorization"] == "Bearer stale"
    assert session.calls[1]["headers"]["Authorization"] == "Bearer fresh"


def test_request_raises_on_error_status():
    conn, _ = make_connection([FakeResponse(status_code=500, body={"err": 1})])
    with pytest.raises(RuntimeError, match="status 500"):
        conn.get("/boom")


def test_fetch_records_single_page_with_record_path():
    conn, _ = make_connection(
        [FakeResponse(body={"data": {"items": [{"id": 1}, {"id": 2}]}})],
    )
    records = conn.fetch_records("/v1/items", record_path="data.items")
    assert records == [{"id": 1}, {"id": 2}]


def test_fetch_records_missing_record_path_raises():
    conn, _ = make_connection([FakeResponse(body={"data": []})])
    with pytest.raises(KeyError, match="items"):
        conn.fetch_records("/v1/items", record_path="data.items")


def test_fetch_records_single_object_wrapped_in_list():
    conn, _ = make_connection([FakeResponse(body={"id": 1, "name": "solo"})])
    assert conn.fetch_records("/v1/me") == [{"id": 1, "name": "solo"}]


def test_fetch_records_jsonl_and_csv():
    jsonl = '{"id": 1}\n{"id": 2}\n'
    conn, _ = make_connection([
        FakeResponse(text=jsonl, headers={"Content-Type": "application/x-ndjson"}),
    ])
    assert conn.fetch_records("/v1/events") == [{"id": 1}, {"id": 2}]

    csv_text = "id,name\n1,a\n2,b\n"
    conn, _ = make_connection([
        FakeResponse(text=csv_text, headers={"Content-Type": "text/csv"}),
    ])
    assert conn.fetch_records("/v1/export") == [
        {"id": "1", "name": "a"}, {"id": "2", "name": "b"},
    ]


# --------------------------------------------------------------------- pagination

def page(items, **extra):
    return FakeResponse(body={"data": items, **extra})


def test_page_number_paginator_walks_until_short_page():
    conn, session = make_connection([
        page([{"id": 1}, {"id": 2}]), page([{"id": 3}]),
    ])
    records = conn.fetch_records(
        "/v1/items", record_path="data",
        paginator=PageNumberPaginator(size_param="per_page", page_size=2),
    )
    assert [r["id"] for r in records] == [1, 2, 3]
    assert session.calls[0]["params"] == {"page": 1, "per_page": 2}
    assert session.calls[1]["params"] == {"page": 2, "per_page": 2}


def test_offset_paginator():
    conn, session = make_connection([
        page([{"id": 1}, {"id": 2}]), page([]),
    ])
    conn.fetch_records("/v1/items", record_path="data", paginator=OffsetPaginator(limit=2))
    assert session.calls[0]["params"] == {"offset": 0, "limit": 2}
    assert session.calls[1]["params"] == {"offset": 2, "limit": 2}


def test_cursor_paginator_follows_and_stops():
    conn, session = make_connection([
        page([{"id": 1}], meta={"next": "abc"}),
        page([{"id": 2}], meta={"next": None}),
    ])
    records = conn.fetch_records(
        "/v1/items", record_path="data",
        paginator=CursorPaginator(cursor_param="cursor", cursor_path="meta.next"),
    )
    assert [r["id"] for r in records] == [1, 2]
    assert session.calls[1]["params"]["cursor"] == "abc"


def test_link_header_paginator_follows_absolute_url():
    conn, session = make_connection([
        FakeResponse(
            body=[{"id": 1}],
            links={"next": {"url": "https://api.example.com/v1/items?page=2"}},
        ),
        FakeResponse(body=[{"id": 2}]),
    ])
    records = conn.fetch_records("/v1/items", paginator=LinkHeaderPaginator())
    assert [r["id"] for r in records] == [1, 2]
    assert session.calls[1]["url"] == "https://api.example.com/v1/items?page=2"


def test_max_records_and_max_pages_limits():
    conn, _ = make_connection([page([{"id": i} for i in range(5)])])
    records = conn.fetch_records("/v1/items", record_path="data", max_records=3)
    assert len(records) == 3

    conn, session = make_connection([
        page([{"id": 1}]), page([{"id": 2}]), page([{"id": 3}]),
    ])
    conn.fetch_records(
        "/v1/items", record_path="data",
        paginator=PageNumberPaginator(), max_pages=2,
    )
    assert len(session.calls) == 2
