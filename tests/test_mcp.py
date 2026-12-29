"""Drive the stdio subprocess through a real loopback API backed by the offline adapters."""

from __future__ import annotations

import json
import os
import queue
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

import pytest
import uvicorn

from hivelet.quota import ProviderQuotaRecord, QuotaStatus, format_iso_utc, utc_now
from hivelet.server import create_app
from test_server_api import env, team, wait_until  # noqa: F401

META = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}


@contextmanager
def running(runtime, port=0):
    server = uvicorn.Server(uvicorn.Config(create_app(runtime), port=port, log_level="error", lifespan="off"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        wait_until(lambda: server.started)
        yield server.servers[0].sockets[0].getsockname()[1]
    finally:
        server.should_exit = True
        thread.join(10)
        assert not thread.is_alive()


class Client:
    def __init__(self, process):
        self.process = process
        self.counter = 0
        self.lines = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        for line in self.process.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def send(self, message):
        raw = message if isinstance(message, bytes) else json.dumps(message, ensure_ascii=False).encode()
        self.process.stdin.write(raw + b"\n")
        self.process.stdin.flush()

    def receive(self, request_id):
        line = self.lines.get(timeout=15)
        assert line is not None, self.process.stderr.read()
        response = json.loads(line.decode("utf-8"))
        assert response["jsonrpc"] == "2.0" and response["id"] == request_id, response
        return response

    def request(self, method, params=None):
        self.counter += 1
        self.send({"jsonrpc": "2.0", "id": self.counter, "method": method, "params": params or {}})
        return self.receive(self.counter)

    def initialize(self, version="2025-11-25"):
        result = self.request("initialize", {"protocolVersion": version, "capabilities": {},
                                             "clientInfo": {"name": "test", "version": "1"}})["result"]
        assert result["serverInfo"]["name"] == "hivelet" and result["capabilities"] == {"tools": {}}
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return result["protocolVersion"]

    def tool(self, tool, *, error=False, **values):
        response = self.request("tools/call", {"name": tool, "arguments": values})
        result = response["result"]
        assert result["isError"] is error, response
        assert result["content"][0]["type"] == "text"
        return result["content"][0]["text"]


@contextmanager
def client(root, port, *flags, identity=None):
    child = {k: v for k, v in os.environ.items() if not k.startswith("HIVELET_")}
    child.update(PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"), PYTHONIOENCODING="ascii",
                 HIVELET_PORT=str(port), HIVELET_HOME=str(root / "home"))
    if identity:
        child.update(HIVELET_AGENT=identity[0], HIVELET_PROJECT=identity[1])
    command = [sys.executable, "-m", "hivelet.cli", "mcp", *flags]
    with subprocess.Popen(command, cwd=root, env=child, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as process:
        rpc = Client(process)
        try:
            yield rpc
        finally:
            process.stdin.close()
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
            assert process.returncode == 0, process.stderr.read()
            assert rpc.lines.get(timeout=5) is None  # no stray protocol output


@pytest.mark.parametrize("version", ["2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25", "unsupported"])
def test_legacy_discovery(tmp_path, version):
    with client(tmp_path, 1) as rpc:
        assert rpc.initialize(version) == ("2025-11-25" if version == "unsupported" else version)
        assert rpc.request("ping")["result"] == {}
        tools = {t["name"]: t for t in rpc.request("tools/list")["result"]["tools"]}
        assert set(tools) == {"team", "send", "inbox", "reply", "check", "add_agent", "stop_agent",
                              "hand_over_lead", "wait_for_mail"}
        assert {k for k, v in tools.items() if v["annotations"]["readOnlyHint"]} == {"team", "check"}
        assert tools["wait_for_mail"]["inputSchema"]["properties"]["timeout"]["maximum"] == 50


def test_modern_discovery_and_calls_without_handshake(env, team):  # noqa: F811
    with running(env.runtime) as port, client(team.root, port, "--join", "Lead") as rpc:
        assert rpc.request("server/discover")["error"]["code"] == -32602
        unsupported = {**META, "io.modelcontextprotocol/protocolVersion": "unknown"}
        error = rpc.request("tools/list", {"_meta": unsupported})["error"]
        assert error["code"] == -32022 and "2026-07-28" in error["data"]["supported"]
        result = rpc.request("server/discover", {"_meta": META})["result"]
        assert result["supportedVersions"] == error["data"]["supported"]
        assert result["ttlMs"] == 0 and result["cacheScope"] == "private"
        assert result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"] == "hivelet"
        assert rpc.request("tools/list", {"_meta": META})["result"]["resultType"] == "complete"
        result = rpc.request("tools/call", {"_meta": META, "name": "team"})["result"]
        assert result["resultType"] == "complete" and "Lead (" in result["content"][0]["text"]
        assert rpc.request("tools/call", {"name": "team"})["error"]["code"] == -32602


def test_malformed_input_and_notifications_do_not_break_stdio(tmp_path):
    with client(tmp_path, 1) as rpc:
        for line, code in [(b"{", -32700), (b"\xff", -32700), (b"NaN", -32700), ([], -32600), ({}, -32600),
                           ({"jsonrpc": "2.0", "method": "ping", "id": False}, -32600)]:
            rpc.send(line)
            assert rpc.receive(None)["error"]["code"] == code
        assert rpc.request("initialize")["error"]["code"] == -32602
        rpc.initialize()
        rpc.send({"jsonrpc": "2.0", "method": "notifications/unknown"})
        assert rpc.request("unknown")["error"]["code"] == -32601
        for params in [{"name": "missing"}, {"name": "team", "arguments": []}, ["not an object"]]:
            assert rpc.request("tools/call", params)["error"]["code"] == -32602
        assert "kind" in rpc.tool("send", to="Lead", text="hi", kind="oops", error=True)
        assert "Missing" in rpc.tool("send", error=True)
        assert "Unexpected" in rpc.tool("team", sender="Lead", error=True)
        for timeout in [True, "1", 0, 51]:
            assert "50" in rpc.tool("wait_for_mail", timeout=timeout, error=True)
        rpc.send({"jsonrpc": "2.0", "id": "✓", "method": "ping"})
        assert rpc.receive("✓")["result"] == {}


def test_join_new_folder_and_recover_from_server_outages(env, tmp_path):  # noqa: F811
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with client(tmp_path, port, "--join", "Lead", "--provider", "codex") as rpc:
        rpc.initialize()
        assert f"hivelet up --port {port}" in rpc.tool("team", error=True)
        with running(env.runtime, port):
            assert "Lead (codex, idle, orchestrator, live session, you)" in rpc.tool("team")
        assert f"hivelet up --port {port}" in rpc.tool("inbox", error=True)
        with running(env.runtime, port):
            assert rpc.tool("inbox") == "No new mail."
            assert len(env.runtime.list_projects()) == 1


def test_team_and_fake_provider_round_trip(env, team):  # noqa: F811
    env.observed.record(ProviderQuotaRecord(
        provider="codex", account_label="default", status=QuotaStatus.OK, remaining_pct=72,
        reset_at="2026-12-16T00:00:00Z", summary="Test", source="observed_cli_event",
        observed_at=format_iso_utc(utc_now()),
    ))
    with running(env.runtime) as port, client(team.root, port, "--join", "Lead") as rpc:
        rpc.initialize()
        view = rpc.tool("team")
        assert "codex quota: 72% left, resets 2026-12-16T00:00:00Z" in view and "Implementation" in view
        assert "Builder (codex)" in rpc.tool("add_agent", name="Builder", provider="codex", role="Tests",
                                            model="fake", effort="high")
        agent = env.runtime.resolve_agent("Builder")
        assert agent.model == "fake" and agent.reasoning_effort == "high" and agent.role == "Tests"
        assert "unsupported" in rpc.tool("add_agent", name="Other", provider="codex", effort="bad", error=True)
        task = {"to": "Builder", "kind": "task", "text": "Türkçe\n📬", "key": "stable"}
        message_id = rpc.tool("send", **task).split()[2]
        assert message_id in rpc.tool("send", **task)
        assert env.runtime.wait_idle(10)
        assert len(env.adapters["codex"].requests) == 1
        assert rpc.tool("check", message_id=message_id) .endswith("the answer.]\n\n" + task["text"])
        assert "receipt" in rpc.tool("inbox")
        assert "Stopped Builder" in rpc.tool("stop_agent", name="Builder")
        assert "Builder (codex, stopped)" in rpc.tool("team")
        assert "No such session" in rpc.tool("stop_agent", name="Missing", error=True)


def test_managed_terminal_gets_guide_on_first_inbox(env, team, monkeypatch):  # noqa: F811
    rt = env.runtime
    pid = team.project["id"]
    _, _, session = rt.mail.member("forge", pid)
    with running(rt) as port, client(team.root, port, identity=("forge", pid)) as rpc:
        monkeypatch.setattr(rt, "port", port)
        monkeypatch.setitem(rt._terminals, session.id, object())
        rpc.initialize()
        assert "hivelet MCP tools" in rpc.tool("inbox")
        assert rpc.tool("inbox") == "No new mail."


def test_managed_operator_report_is_delivered_once_without_a_turn(env, team):  # noqa: F811
    with running(env.runtime) as port, client(team.root, port, identity=("forge", team.project["id"])) as rpc:
        rpc.initialize()
        report = {"to": "operator", "kind": "report", "text": "Finished", "key": "done"}
        mid = rpc.tool("send", **report).split()[2]
        assert mid in rpc.tool("send", **report)
        assert rpc.tool("check", message_id=mid) == "delivered"
        message = env.runtime.store.get_message(mid)
        assert (message.channel, message.sender, message.session_id) == ("result", "forge", None)
        assert "cannot be woken" in rpc.tool("send", to="operator", kind="ask", text="Ready?", error=True)


def test_managed_tools_follow_project_role_even_after_discovery(env, team):  # noqa: F811
    pid = team.project["id"]
    basic = {"team", "send", "inbox", "reply", "check"}
    with running(env.runtime) as port, client(team.root, port, identity=("forge", pid)) as rpc:
        rpc.initialize()

        def names():
            return {tool["name"] for tool in rpc.request("tools/list")["result"]["tools"]}

        assert names() == basic
        assert "unavailable" in rpc.tool("wait_for_mail", error=True)
        assert "unavailable" in rpc.tool("add_agent", name="Another", provider="codex", error=True)
        env.runtime.swarm.configure(pid, "forge")
        assert names() == basic | {"add_agent", "stop_agent", "hand_over_lead"}
        assert "Another" in rpc.tool("add_agent", name="Another", provider="codex")
        env.runtime.swarm.configure(pid, "atlas")
        assert "unavailable" in rpc.tool("stop_agent", name="Another", error=True)
        assert names() == basic
        other = env.runtime.send_message("atlas", "private", project_id=pid, dispatch=False)
        assert "No such sent message" in rpc.tool("check", message_id=other["message"]["id"], error=True)


def test_managed_orchestrator_cannot_take_an_agent_from_another_project(env, team):  # noqa: F811
    pid, rt = team.project["id"], env.runtime
    other = rt.create_project("other", root_path=str(team.root.parent))
    foreign = rt.store.create_agent("Private", "claude", model="opus")
    rt.store.get_or_create_durable_session(foreign.id, other.id)
    rt.swarm.configure(pid, "forge")
    with running(rt) as port, client(team.root, port, identity=("forge", pid)) as rpc:
        rpc.initialize()
        assert "another project" in rpc.tool("add_agent", name="private", provider="claude", model="haiku", error=True)
        assert "both" in rpc.tool("send", to="Private", kind="task", text="hello", error=True).casefold()
        for name in ("user", "Operator", "hivelet"):
            assert "reserved" in rpc.tool("add_agent", name=name, provider="codex", error=True)
        assert "nova" in rpc.tool("add_agent", name="nova", provider="antigravity", role="Checks")
    assert rt.store.get_agent(foreign.id).model == "opus"
    assert rt.store.get_default_session(foreign.id, pid) is None


def test_two_clients_wait_cancel_reply_and_identity(env, team):  # noqa: F811
    with running(env.runtime) as port, client(team.root, port, "--join", "Lead") as lead:
        lead.initialize()
        assert env.runtime.mail.whoami(str(team.root))["agent"] == "Lead"
        with client(team.root, port) as local:
            local.initialize()
            assert "live session, you" in local.tool("team")
        with client(team.root, port, "--join", "Ignored", identity=("forge", team.project["id"])) as worker:
            worker.initialize()
            view = worker.tool("team")
            assert "forge (codex, idle, you)" in view and "Ignored" not in view
            wait = {"jsonrpc": "2.0", "method": "tools/call", "params": {"name": "wait_for_mail"}}
            lead.send({**wait, "id": "cancel"})
            wait_until(lambda: bool(env.runtime.mail._listened))
            lead.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": "cancel"}})
            assert lead.tool("wait_for_mail", timeout=1) == "No mail yet."
            lead.send({**wait, "id": "read"})
            assert lead.request("ping")["result"] == {}
            mid = worker.tool("send", to="Lead", kind="ask", text="Which branch?").split()[2]
            result = lead.receive("read")["result"]["content"][0]["text"]
            assert "Which branch?" in result and mid in result and "reply needed" in result
            assert lead.tool("inbox") == "No new mail."
            assert worker.tool("check", message_id=mid) == "delivered"
            assert "delivered" in lead.tool("reply", message_id=mid, text="Here ✓")
            assert worker.tool("check", message_id=mid) == "answered\nHere ✓"
            assert env.runtime.wait_idle(10)
            worker.tool("send", to="Lead", kind="report", text="Done.")
            assert "Done." in lead.tool("inbox")
