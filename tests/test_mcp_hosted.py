"""The hosted MCP server (``teehr mcp --http``, ADR-0024 phase 2): sign-in, the role gate, and
tools calling the API as the request's caller."""

import asyncio
import base64
import json
import time

import httpx
import pytest
from mcp.server.auth.provider import AccessToken
from starlette.testclient import TestClient

from teehr import mcp_server
from teehr.mcp_server import ApiTokenVerifier, caller_client, http_app

API = "http://cp.test"
PUBLIC = "https://mcp.example.org/mcp"
ISSUER = "https://auth.example.org/realms/teehr"


def jwt(exp: float) -> str:
    """A token shaped like a JWT with an ``exp`` (unsigned: the fake API checks nothing)."""
    body = base64.urlsafe_b64encode(json.dumps({"exp": int(exp)}).encode()).rstrip(b"=")
    return f"h.{body.decode()}.s"


class FakeAPI:
    """``GET /v1/me``: who each token is; everything else echoes the token it was sent."""

    def __init__(self, users: dict[str, dict]):
        self.users, self.seen = users, []

    def handle(self, request: httpx.Request) -> httpx.Response:
        token = request.headers.get("authorization", "").removeprefix("Bearer ")
        self.seen.append((request.url.path, token))
        user = self.users.get(token)
        if user is None:
            return httpx.Response(401, json={"detail": "not signed in"})
        if request.url.path == "/v1/me":
            return httpx.Response(200, json={"subject": user["username"], **user})
        return httpx.Response(200, json=[])


def verify(verifier, token):
    return asyncio.run(verifier.verify_token(token))


def test_the_api_decides_who_a_token_is():
    fake = FakeAPI({"good": {"username": "alice", "roles": []}})
    verifier = ApiTokenVerifier(API, transport=httpx.MockTransport(fake.handle))
    access = verify(verifier, "good")
    assert access is not None and access.subject == "alice" and access.client_id == "oidc"
    assert verify(verifier, "bad") is None


def test_the_role_gate():
    fake = FakeAPI({"tester": {"username": "t", "roles": ["mcp-user"]},
                    "other": {"username": "o", "roles": ["jupyter-user"]},
                    "tpat_x": {"username": "p", "roles": ["mcp-user"]}})  # fmt: skip
    verifier = ApiTokenVerifier(API, "mcp-user", httpx.MockTransport(fake.handle))
    assert verify(verifier, "tester").subject == "t"
    assert verify(verifier, "other") is None
    personal = verify(verifier, "tpat_x")
    assert personal.subject == "p" and personal.client_id == "personal"


def test_answers_are_cached_but_not_past_a_tokens_expiry():
    live, expired = jwt(time.time() + 3600), jwt(time.time() - 10)
    fake = FakeAPI({live: {"username": "a", "roles": []}, expired: {"username": "b", "roles": []}})
    verifier = ApiTokenVerifier(API, transport=httpx.MockTransport(fake.handle))
    for _ in range(3):
        verify(verifier, live)
        verify(verifier, expired)
    assert sum(1 for p, t in fake.seen if t == live) == 1  # asked once
    assert sum(1 for p, t in fake.seen if t == expired) == 3  # never cached past exp


def test_tools_call_the_api_as_the_requests_caller(monkeypatch):
    fake = FakeAPI({"alice-token": {"username": "alice", "roles": []}})
    api = caller_client(API, httpx.MockTransport(fake.handle))
    access = AccessToken(token="alice-token", client_id="oidc", scopes=[], subject="alice")
    monkeypatch.setattr(mcp_server, "get_access_token", lambda: access)
    assert api.me()["username"] == "alice"
    assert fake.seen[-1] == ("/v1/me", "alice-token")


@pytest.fixture
def hosted():
    fake = FakeAPI({"tester": {"username": "t", "roles": ["mcp-user"], "projects": []},
                    "other": {"username": "o", "roles": []}})  # fmt: skip
    app = http_app(
        API, PUBLIC, ISSUER, required_role="mcp-user",
        transport=httpx.MockTransport(fake.handle),
        verify_transport=httpx.MockTransport(fake.handle),
    )  # fmt: skip
    with TestClient(app, base_url="https://mcp.example.org") as client:
        yield client, fake


HEADERS = {"accept": "application/json, text/event-stream", "content-type": "application/json"}
INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "test", "version": "1"}}}  # fmt: skip


def test_without_a_token_clients_are_sent_to_sign_in(hosted):
    client, _ = hosted
    resp = client.post("/mcp", json=INIT, headers=HEADERS)
    assert resp.status_code == 401
    challenge = resp.headers["www-authenticate"]
    assert "resource_metadata=" in challenge and "oauth-protected-resource" in challenge
    meta = client.get("/.well-known/oauth-protected-resource/mcp").json()
    assert meta["resource"] == PUBLIC
    assert [s.rstrip("/") for s in meta["authorization_servers"]] == [ISSUER]


def test_signed_in_callers_with_the_role_get_the_tools(hosted):
    client, fake = hosted
    auth = {**HEADERS, "authorization": "Bearer tester"}
    assert client.post("/mcp", json=INIT, headers=auth).status_code == 200
    listed = client.post("/mcp", headers=auth,
                         json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).json()  # fmt: skip
    names = {t["name"] for t in listed["result"]["tools"]}
    assert {"whoami", "list_datasets"} <= names
    called = client.post("/mcp", headers=auth, json={
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {"name": "whoami", "arguments": {}}}).json()  # fmt: skip
    assert "result" in called and not called["result"].get("isError")
    assert ("/v1/me", "tester") in fake.seen  # the tool called as the caller
    refused = {**HEADERS, "authorization": "Bearer other"}  # signed in, but no mcp-user
    assert client.post("/mcp", json=INIT, headers=refused).status_code == 401


def test_requests_for_other_hosts_are_refused(hosted):
    client, _ = hosted
    resp = client.post("/mcp", json=INIT, headers={**HEADERS, "authorization": "Bearer tester",
                                                   "host": "evil.example.org"})  # fmt: skip
    assert resp.status_code in (400, 421)


def test_health():
    app = http_app(
        API, PUBLIC, ISSUER, transport=httpx.MockTransport(lambda r: httpx.Response(401))
    )
    with TestClient(app, base_url="https://mcp.example.org") as client:
        assert client.get("/healthz").json() == {"status": "ok"}
