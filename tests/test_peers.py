"""Peer configuration and mail between two offline decks."""

import os
import secrets
import socket
import threading

import httpx
import pytest
import uvicorn
from starlette.responses import RedirectResponse, Response

from hivelet import peers
from hivelet.cli import main
from hivelet.server import AgentSpec, create_app
from test_server_api import make_runtime, wait_until


@pytest.mark.parametrize("url", [
    "http://desk.example", "http://127.0.0.1.example", "http://localhost.example",
    "http://localhost@desk.example", "https://user:pass@desk.example", "https://desk.example/?token=x",
    "https://[::1]ignored", "http://[::1]example:80", "https://desk.example:",
    "file:///home", "ftp://127.0.0.1", "https://desk.example/path", "https://desk.example:99999",
])
def test_invalid_peer_url(url):
    with pytest.raises(ValueError) as error:
        peers.Peer(url)
    assert url not in str(error.value)


def test_private_peer_file(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("HIVELET_HOME", str(tmp_path))
    token = secrets.token_urlsafe(32)
    path = tmp_path / "input"
    path.write_text(token + "\n", encoding="ascii")
    assert main(["peer", "add", "desk", "https://desk.example", "--token-file", str(path)]) == 0
    path.unlink()
    assert main(["peer", "add", "forward", "http://[::1]:18790"]) == 0
    assert main(["peer", "list"]) == 0
    output = capsys.readouterr()
    assert output.out.splitlines() == ["desk  https://desk.example", "forward  http://[::1]:18790"]
    peer = peers.lookup(tmp_path, "desk")
    assert peer.token == token and token not in repr(peer) + output.err
    if os.name != "nt":
        assert (tmp_path / "peers.json").stat().st_mode & 0o077 == 0
    assert main(["peer", "remove", "desk"]) == 0
    assert token not in (tmp_path / "peers.json").read_text()
    with pytest.raises(ValueError, match="Unknown peer"):
        peers.lookup(tmp_path, "desk")


class Deck:
    """Real HTTP server with an isolated home, fake providers and a stable port across restarts."""

    def __init__(self, home, name):
        self.home, self.name = home, name
        self.port = 0
        self.posts = 0
        self.requests = []
        self.response = None
        self.token = None
        self.start()

    def start(self):
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", self.port))
        self.port = sock.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        env = make_runtime(self.home)
        self.runtime, self.fake = env.runtime, env.adapters["codex"]
        self.runtime.port = self.port
        self.store = self.runtime.store
        if not self.runtime.list_projects():
            self.runtime.create_project(self.name, root_path=str(self.home))
            self.runtime.upsert_agents(self.name, [AgentSpec(name=self.name, provider="codex")])
        self.client = httpx.Client(base_url=self.url, trust_env=False, timeout=15)
        app = create_app(self.runtime, token=self.token, allowed_hosts=["127.0.0.1"])

        async def proxy(scope, receive, send):
            if scope["type"] == "http":
                self.requests.append((scope["method"], scope["path"]))
                if self.response:
                    return await self.response(scope, receive, send)
                if self.token:
                    scope["headers"].append((b"x-forwarded-for", b"192.0.2.1"))
                if scope["method"] == "POST" and scope["path"] == f"/api/agents/{self.name}/messages":
                    self.posts += 1
            await app(scope, receive, send)

        self.server = uvicorn.Server(uvicorn.Config(proxy, log_level="error", ws="none"))
        self.thread = threading.Thread(target=self.server.run, kwargs={"sockets": [sock]}, daemon=True)
        self.thread.start()
        wait_until(lambda: self.server.started)

    def stop(self):
        self.client.close()
        self.server.should_exit = True
        self.thread.join(10)
        assert not self.thread.is_alive()

    def link(self, other, token=None):
        peers.save(self.home, "other", peers.Peer(other.url, token))
        assert main(["peer", "agent", "Away", "--peer", "other", "--agent", other.name,
                     "--remote-project", other.name, "--project", self.name, "--port", str(self.port)]) == 0

    def send(self, key, intent="task", **extra):
        return self.client.post("/api/agents/Away/messages", json={
            "project_id": self.name, "sender": self.name, "channel": "agent", "intent": intent,
            "idempotency_key": key, "body": f"{key}\nsecond line \u03bb", **extra,
        }).raise_for_status().json()

    def receipt(self, mid):
        return self.client.get(f"/api/messages/{mid}").raise_for_status().json()["message"]

    def accepted(self, mid):
        return self.store._one("SELECT remote_id FROM peer_deliveries WHERE message_id=?", (mid,))


@pytest.fixture
def decks(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVELET_HOME", str(tmp_path))
    a = Deck(tmp_path / "a", "Here")
    try:
        b = Deck(tmp_path / "b", "There")
        try:
            yield a, b
        finally:
            b.stop()
    finally:
        a.stop()


def test_bidirectional_peer_mail_and_duplicate_send(decks):
    a, b = decks
    a.link(b)
    b.link(a)
    shown = {agent["name"]: agent["peer"] for agent in a.runtime.overview(a.name)["agents"]}
    assert shown == {"Here": None, "Away": "other"}
    b.runtime.edit_root = b.home.resolve()
    b.runtime.full_access = True
    for sender, receiver, intent in [(a, b, "task"), (b, a, "ask")]:
        mid = sender.send("stable", intent)["message"]["id"]
        assert sender.send("stable", intent)["deduplicated"]
        assert sender.runtime.wait_idle(15)
        reply = sender.receipt(mid)
        assert reply["delivery_state"] == "answered", reply
        assert f"[Hivelet {intent} from {sender.name} on {socket.gethostname()}," in reply["reply_body"]
        assert reply["reply_body"].endswith("stable\nsecond line \u03bb")
        assert sender.store.get_message_by_key(f"receipt:{mid}").recipient == sender.name
        assert receiver.posts == 1
        remote = receiver.store.get_message_by_key(f"peer:{mid}")
        assert remote.body == "stable\nsecond line \u03bb" and remote.channel == "peer"
        assert receiver.store.get_message_by_key(f"receipt:{remote.id}") is None
        assert receiver.fake.requests[-1].full_access == (receiver is b)
    info = a.client.get("/api/overview").raise_for_status().json()
    agent = next(item for item in info["agents"] if item["name"] == "Away")
    assert not agent["needs_reset"] and not agent["has_provider_session"] and "attach_command" not in agent
    assert not agent["capabilities"]["supports_interactive_cli_attach"]
    assert "remote" not in {q["provider"] for q in info["quotas"]}
    assert ("remote", "default") not in a.runtime.continuation._cache
    with pytest.raises(httpx.HTTPStatusError):
        a.send("settings", model_override="other")
    assert a.client.put("/api/agents/Away/live", json={"project_id": a.name, "live": True}).status_code == 422


def test_report_finishes_on_acceptance_and_rides_next_turn(decks):
    a, b = decks
    a.link(b)
    mid = a.send("note", "report")["message"]["id"]
    assert a.runtime.wait_idle(10)
    assert a.receipt(mid)["delivery_state"] == "answered"
    assert a.receipt(mid)["reply_body"] is None
    assert not b.fake.requests and not a.fake.requests
    assert b.store.get_message_by_key(f"peer:{mid}").delivery_state == "queued"
    b.runtime.edit_root, b.runtime.full_access = b.home.resolve(), True
    follow = a.send("next")["message"]["id"]
    assert a.runtime.wait_idle(10)
    assert "report from Here on " in a.receipt(follow)["reply_body"]
    assert b.store.get_message_by_key(f"peer:{mid}").delivery_state == "answered"


def test_restart_sender_polls_same_receipt_and_preserves_queue(decks, tmp_path):
    a, b = decks
    a.link(b)
    b.fake.hold = tmp_path / "release"
    mid = a.send("first")["message"]["id"]
    wait_until(lambda: a.accepted(mid))
    queued = a.send("second")
    assert queued["steering_mode"] == "queued_next_turn"
    a.stop()
    a.start()
    wait_until(lambda: a.runtime.active_turn_count() == 2)
    b.fake.hold.touch()
    assert a.runtime.wait_idle(15)
    assert "first" in a.receipt(mid)["reply_body"]
    assert "second" in a.receipt(queued["message"]["id"])["reply_body"]
    assert b.posts == 2 and len(b.fake.requests) == 2
    assert len(a.store.list_turns(agent_id=a.runtime.resolve_agent("Away").id)) == 2


def test_restart_receiver_with_queued_task(decks):
    a, b = decks
    a.link(b)
    b.runtime.session_action(b.name, "stop")
    mid = a.send("queued")["message"]["id"]
    wait_until(lambda: a.accepted(mid))
    b.stop()
    wait_until(lambda: "not reachable since" in a.runtime.agent_dict(a.runtime.resolve_agent("Away"))["current_task"])
    b.start()
    b.runtime.session_action(b.name, "resume")
    assert a.runtime.wait_idle(15)
    assert "queued" in a.receipt(mid)["reply_body"]
    assert len(b.fake.requests) == 1 and b.posts == 1


def test_restart_receiver_with_running_provider_reports_interruption(decks, tmp_path):
    a, b = decks
    a.link(b)
    b.fake.hold = tmp_path / "hold"
    mid = a.send("working")["message"]["id"]
    wait_until(lambda: a.accepted(mid) and b.store.get_message_by_key(f"peer:{mid}").delivery_state == "delivered")
    b.stop()
    b.start()
    assert a.runtime.wait_idle(10)
    assert "Remote agent failed" in a.receipt(mid)["error"]
    assert not b.fake.requests and b.posts == 1


def test_stop_client_and_resume_next_mail(decks):
    a, b = decks
    a.link(b)
    b.runtime.session_action(b.name, "stop")
    mid = a.send("stop")["message"]["id"]
    wait_until(lambda: a.accepted(mid))
    assert a.runtime.session_action("Away", "stop")["stopped_process"]
    assert a.runtime.wait_idle(10)
    assert a.receipt(mid)["delivery_state"] == "failed"
    next_mid = a.send("next")["message"]["id"]
    a.runtime.session_action("Away", "resume")
    b.runtime.session_action(b.name, "resume")
    assert a.runtime.wait_idle(15)
    assert "next" in a.receipt(next_mid)["reply_body"]


def test_wrong_token_then_valid_token_and_provider_failure(decks):
    a, b = decks
    b.stop()
    b.token = secrets.token_urlsafe(32)
    b.start()
    wrong = secrets.token_urlsafe(32)
    a.link(b, wrong)
    mid = a.send("denied")["message"]["id"]
    assert a.runtime.wait_idle(10)
    assert "HTTP 401" in a.receipt(mid)["error"]
    assert b.posts == 1 and not b.fake.requests
    peers.save(a.home, "other", peers.Peer(b.url, b.token))
    b.fake.fail_next = True
    mid = a.send("fail")["message"]["id"]
    assert a.runtime.wait_idle(10)
    assert "simulated provider failure" in a.receipt(mid)["error"]
    assert "failed" in a.store.get_message_by_key(f"receipt:{mid}").body
    for deck in decks:
        with deck.store.atomic() as db:
            dump = "\n".join(db.iterdump())
        assert b.token not in dump and wrong not in dump


def test_refusals_and_redirects_never_contact_a_second_host(decks):
    a, b = decks
    peer = peers.Peer(b.url, secrets.token_urlsafe(32))
    mid = "msg_" + "a" * 32
    target = a.url.replace("127.0.0.1", "localhost") + "/elsewhere"

    def no_retry(_):
        pytest.fail("A refusal must end the turn immediately.")

    for status in (301, 302, 303, 307, 308, 401, 403):
        b.response = RedirectResponse(target, status_code=status) if status < 400 else Response(status_code=status)
        for remote_id in (None, mid):
            with pytest.raises(peers.Refused, match="redirected" if status < 400 else f"HTTP {status}"):
                peers.deliver(peer, b.name, {"intent": "task"}, remote_id, sleep=no_retry)
    assert b.requests == [("POST", "/api/agents/There/messages"), ("GET", f"/api/messages/{mid}")] * 7
    assert not a.requests


def test_lost_post_receipt_and_first_poll_run_the_remote_agent_once(decks, monkeypatch):
    _, b = decks
    payload = {"project_id": b.name, "sender": "Here on desk", "channel": "peer",
               "intent": "task", "idempotency_key": "peer:lost", "body": "do this once"}
    original = peers.request
    polls = []

    def lose_response(peer, path, body=None):
        message = original(peer, path, body)
        if body is None:
            polls.append(path)
            if len(polls) == 1:
                raise ConnectionResetError
        elif b.posts == 1:
            raise ConnectionResetError
        return message

    monkeypatch.setattr(peers, "request", lose_response)
    b.runtime.session_action(b.name, "stop")

    def advance(_):
        if b.posts == 2:
            b.runtime.session_action(b.name, "resume")
            assert b.runtime.wait_idle(10)

    answer = peers.deliver(peers.Peer(b.url), b.name, payload, sleep=advance)
    mid = b.store.get_message_by_key("peer:lost").id
    assert polls == [f"/api/messages/{mid}"] * 2
    assert b.posts == 2 and len(b.fake.requests) == 1 and answer.endswith("do this once")


def test_ipv6_default_port(monkeypatch):
    def inspect_connection(client):
        assert (client.host, client.port) == ("::1", 80)
        raise ConnectionRefusedError

    monkeypatch.setattr(peers.http.client.HTTPConnection, "connect", inspect_connection)
    with pytest.raises(ConnectionRefusedError):
        peers.request(peers.Peer("http://[::1]"), "/health")


def test_long_outage(monkeypatch, capsys):
    clock = [1000]
    waits, keys = [], []

    def sleep(seconds):
        waits.append(seconds)
        clock[0] += seconds

    def offline(peer, path, payload):
        keys.append(payload["idempotency_key"])
        raise ConnectionResetError

    monkeypatch.setattr(peers, "request", offline)
    with pytest.raises(peers.Refused, match="not reachable since"):
        peers.deliver(None, "worker", {"idempotency_key": "key"}, now=lambda: clock[0], sleep=sleep)
    assert sum(waits) == peers.OUTAGE_SECONDS and waits[:3] == [1, 2, 4] and max(waits) == 30
    assert set(keys) == {"key"} and "1000" in capsys.readouterr().out
    # A restart must not give an unconfirmed POST a new retry window.
    keys.clear()
    with pytest.raises(peers.Refused, match="not reachable since"):
        peers.deliver(None, "worker", {"idempotency_key": "key"}, since=1000, now=lambda: clock[0], sleep=sleep)
    assert not keys
