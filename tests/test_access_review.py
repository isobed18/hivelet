"""Failing security review tests for hivelet.access.Guard (do not fix here)."""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from hivelet.access import COOKIE, Guard

NAME = "desk.example.ts.net"
TOKEN = "t" * 40


@pytest.fixture
def guarded_app():
    app = FastAPI()

    @app.get("/")
    def page():
        return "page"

    @app.get("/api/quotas")
    def quotas():
        return {"quotas": []}

    @app.post("/act")
    def act():
        return "done"

    @app.websocket("/api/terminal")
    async def terminal(socket: WebSocket):
        if not socket.headers.get("origin"):
            await socket.close(code=1008)
            return
        await socket.accept()
        await socket.send_text("ready")
        await socket.close()

    app.add_middleware(Guard, token=TOKEN, allowed_hosts=[NAME])
    return app


def _client(app, host="127.0.0.1:8790", peer="127.0.0.1", scheme="http"):
    return TestClient(app, base_url=f"{scheme}://{host}", client=(peer, 5000), follow_redirects=False)


def test_proxy_rewriting_host_with_x_forwarded_proto_must_not_bypass_auth(guarded_app):
    # A proxy rewriting Host to 127.0.0.1:8790 with X-Forwarded-Proto/Via/CF-Connecting-IP
    # is treated as local=True and skips token auth.
    response = _client(guarded_app).post("/act", headers={"x-forwarded-proto": "https"})
    assert response.status_code in (401, 403)


def test_cross_site_origin_scheme_mismatch_must_be_refused_for_post_and_ws(guarded_app):
    # Origin netloc matches Host, but scheme differs (http -> https) and Sec-Fetch-Site is cross-site.
    headers = {
        "authorization": f"Bearer {TOKEN}",
        "x-forwarded-proto": "https",
        "origin": f"http://{NAME}",
        "sec-fetch-site": "cross-site",
    }
    assert _client(guarded_app, NAME).post("/act", headers=headers).status_code == 403
    with pytest.raises(WebSocketDisconnect), _client(guarded_app, NAME).websocket_connect(
        "/api/terminal", headers=headers
    ) as ws:
        ws.receive_text()


def test_malformed_host_with_userinfo_must_be_refused(guarded_app):
    # urlsplit("//evil.example@127.0.0.1:8790").hostname returns "127.0.0.1".
    response = _client(guarded_app).post("/act", headers={"host": "evil.example@127.0.0.1:8790"})
    assert response.status_code == 403


def test_sign_in_cookie_must_be_secure_for_direct_https_and_forwarded_variants(guarded_app):
    direct = _client(guarded_app, NAME, scheme="https").get(f"/?token={TOKEN}")
    assert "secure" in direct.headers.get("set-cookie", "").casefold()

    rfc7239 = _client(guarded_app, NAME).get(
        f"/?token={TOKEN}", headers={"forwarded": "for=203.0.113.5;proto=https"}
    )
    assert "secure" in rfc7239.headers.get("set-cookie", "").casefold()


def test_sign_in_must_not_emit_protocol_relative_open_redirect(guarded_app):
    # Direct ASGI scope with a double-slash path produces Location: //evil.example.
    sent: list[dict] = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "https",
        "path": "//evil.example",
        "raw_path": b"//evil.example",
        "query_string": f"token={TOKEN}".encode(),
        "headers": [(b"host", NAME.encode()), (b"x-forwarded-proto", b"https")],
        "client": ("127.0.0.1", 5000),
        "server": (NAME, 443),
    }
    asyncio.run(guarded_app(scope, receive, send))
    start = next(msg for msg in sent if msg["type"] == "http.response.start")
    location = dict(start["headers"]).get(b"location", b"").decode()
    assert not location.startswith("//")


def test_cross_site_navigation_must_not_reach_api_endpoints(guarded_app):
    # Cross-site top-level GET navigation reaches side-effecting /api/* endpoints.
    headers = {"sec-fetch-site": "cross-site", "sec-fetch-mode": "navigate"}
    assert _client(guarded_app).get("/api/quotas", headers=headers).status_code == 403


def test_unrelated_malformed_cookie_must_not_break_valid_token_cookie(guarded_app):
    # SimpleCookie stops parsing at an unrelated cookie name containing brackets.
    response = _client(guarded_app, NAME).get("/", headers={"cookie": f"bad[k]=1; {COOKIE}={TOKEN}"})
    assert response.status_code == 200
