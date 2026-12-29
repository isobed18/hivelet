"""Only the operator's own machine, dashboard and signed-in devices reach the API."""

from __future__ import annotations

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from hivelet.access import COOKIE, Guard, load_token

NAME = "desk.example.ts.net"
TOKEN = "t" * 40


@pytest.fixture
def app():
    app = FastAPI()

    @app.get("/")
    def page():
        return "page"

    @app.post("/act")
    def act():
        return "done"

    @app.websocket("/ws")
    async def ws(socket: WebSocket):
        await socket.accept()
        await socket.send_text("hi")
        await socket.close()

    app.add_middleware(Guard, token=TOKEN, allowed_hosts=[NAME])
    return app


def client(app, host="127.0.0.1:8790", peer="127.0.0.1"):
    return TestClient(app, base_url=f"http://{host}", client=(peer, 5000), follow_redirects=False)


@pytest.mark.parametrize("host", ["127.0.0.1:8790", "localhost:8790", "[::1]:8790"])
def test_local_processes_and_the_dashboard_need_nothing(app, host):
    local = client(app)
    local.headers["host"] = host
    assert local.get("/").is_success and local.post("/act").is_success
    assert local.post("/act", headers={"origin": f"http://{host}"}).is_success


@pytest.mark.parametrize("host", ["evil.example", "127.0.0.1.evil.example", "localhost.evil.example:8790", ""])
def test_rebound_host_names_are_refused(app, host):
    response = client(app).get("/", headers={"host": host})
    assert response.status_code == 403


@pytest.mark.parametrize("headers", [
    {"origin": "https://evil.example"}, {"origin": "null"}, {"origin": "http://127.0.0.1:9999"},
    {"sec-fetch-site": "cross-site"}, {"sec-fetch-site": "same-site"},
])
def test_other_web_pages_cannot_act(app, headers):
    assert client(app).post("/act", headers=headers).status_code == 403
    with pytest.raises(WebSocketDisconnect), client(app).websocket_connect("/ws", headers=headers) as ws:
        ws.receive_text()


def test_a_link_to_the_dashboard_still_opens(app):
    headers = {"sec-fetch-site": "cross-site", "sec-fetch-mode": "navigate"}
    assert client(app).get("/", headers=headers).is_success


def test_other_devices_sign_in_with_the_token(app):
    remote = client(app, NAME)
    assert remote.get("/").status_code == 401 and remote.get("/?token=wrong").status_code == 401
    signed = remote.get(f"/?token={TOKEN}&project=p1", headers={"x-forwarded-proto": "https"})
    assert signed.status_code == 303 and signed.headers["location"] == "/?project=p1"
    cookie = signed.headers["set-cookie"].casefold()
    assert "httponly" in cookie and "samesite=strict" in cookie and "secure" in cookie
    assert client(app, NAME).get("/", headers={"cookie": f"{COOKIE}={TOKEN}"}).is_success
    assert client(app, NAME).post("/act", headers={"authorization": f"Bearer {TOKEN}"}).is_success
    assert client(app, NAME).post("/act", headers={
        "authorization": f"Bearer {TOKEN}", "origin": "https://evil.example"}).status_code == 403


def test_a_remote_address_cannot_pretend_to_be_local(app):
    assert client(app, "localhost:8790", peer="192.168.1.20").get("/").status_code == 403
    assert client(app, "localhost:8790").get("/", headers={"x-forwarded-for": "203.0.113.5"}).status_code == 403
    assert client(app, NAME, peer="192.168.1.20").get("/").status_code == 401


def test_token_file_is_created_once(tmp_path):
    first = load_token(tmp_path / "home")
    assert len(first) >= 40 and load_token(tmp_path / "home") == first


def test_without_a_token_no_other_device_gets_in(app):
    open_app = FastAPI()
    open_app.add_middleware(Guard, allowed_hosts=[NAME])
    assert client(open_app, NAME).get("/?token=").status_code == 401
    assert client(open_app, NAME).get("/", headers={"authorization": "Bearer "}).status_code == 401
