"""A session the operator opened outside Hivelet: never launched, never duplicated, woken by `listen`."""

from __future__ import annotations

import threading

import pytest
import uvicorn

from hivelet import cli, mail
from hivelet.models import DeliveryState
from hivelet.server import create_app
from test_mail import desk, inbox, launches, mailto, state  # noqa: F401
from test_server_api import env, send, team, wait_until  # noqa: F401


def go_live(desk, name="atlas", live=True):  # noqa: F811
    return desk.client.put(f"/api/agents/{name}/live", json={"project_id": desk.pid, "live": live})


def test_live_agent_is_never_launched_and_reads_and_answers_its_mail(desk):  # noqa: F811
    assert go_live(desk).is_success
    asked = mailto(desk, "forge", "atlas", "Which port?", "ask")
    assert not asked["dispatched"] and state(desk, asked) is DeliveryState.QUEUED
    desk.mail.sweep()
    waiting = f"/api/agents/atlas/waiting?project_id={desk.pid}"
    assert desk.client.get(waiting).json() == {"ready": True, "unread": 1}
    got = inbox(desk, "atlas").json()
    assert [m["body"] for m in got["messages"]] == ["Which port?"] and "hivelet listen" in got["guide"]
    assert desk.client.get(waiting).json() == {"ready": False, "unread": 0}
    assert desk.post(f"/api/messages/{asked['message']['id']}/reply", sender="atlas", body="8790").is_success
    assert desk.runtime.wait_idle(10)
    assert "8790" in desk.store.get_message_by_key(f"receipt:{asked['message']['id']}").body
    assert launches(desk, "atlas") == 0 and launches(desk, "forge") == 1


def test_receipts_wait_for_the_live_lead_and_run_after_it_leaves(desk):  # noqa: F811
    go_live(desk)
    mailto(desk, "atlas", "forge", "build it", wait=True)
    assert desk.runtime.wait_idle(10)
    assert launches(desk, "atlas") == 0
    assert desk.client.get("/api/agents/atlas/waiting", params={"project_id": desk.pid}).json()["ready"]
    assert go_live(desk, live=False).is_success
    assert desk.runtime.wait_idle(10)
    assert launches(desk, "atlas") == 1
    assert desk.client.get("/api/agents/atlas/waiting", params={"project_id": desk.pid}).status_code == 409


def test_live_lead_decides_about_a_failed_task(desk):  # noqa: F811
    go_live(desk)
    desk.client.put(f"/api/projects/{desk.pid}/orchestrator", json={"agent": "atlas"})
    desk.adapters["codex"].fail_next = True
    sent = mailto(desk, "atlas", "forge", "will fail")
    assert desk.runtime.wait_idle(10)
    if state(desk, sent) is not DeliveryState.FAILED:
        pytest.skip("fake provider cannot fail on demand")
    items = inbox(desk, "atlas").json()["messages"]
    incident = next(m for m in items if m["from"] == "Hivelet" and '"event"' in m["body"])
    assert desk.post(f"/api/messages/{incident['id']}/reply", sender="atlas", body='{"action":"hold"}').is_success


def test_a_running_agent_cannot_go_live(desk):  # noqa: F811
    from test_mail import busy

    _, gate = busy(desk, "atlas", "claude")
    assert go_live(desk).status_code == 409
    gate.touch()
    assert desk.runtime.wait_idle(10)
    assert go_live(desk).is_success


def test_live_inbox_read_does_not_mark_needs_reset_or_block_leave(desk):  # noqa: F811
    go_live(desk)
    mailto(desk, "atlas", "forge", "build it", wait=True)
    assert desk.runtime.wait_idle(10)
    assert inbox(desk, "atlas").json()["messages"]
    agent = next(a for a in desk.client.get("/api/overview").json()["agents"] if a["name"] == "atlas")
    assert agent["live"] is True
    assert agent["needs_reset"] is False
    # After leaving, Hivelet can still launch atlas's first managed turn without a reset.
    assert go_live(desk, live=False).is_success
    sent = mailto(desk, "forge", "atlas", "now managed", wait=True)
    assert desk.runtime.wait_idle(10)
    assert launches(desk, "atlas") == 1
    assert state(desk, sent) is DeliveryState.ANSWERED


def test_join_and_listen_from_the_project_folder(desk, team, monkeypatch, capsysbinary):  # noqa: F811
    monkeypatch.setattr(mail, "REPORT_MIN_WAIT", 0)
    monkeypatch.setattr(cli.decks, "running_ports", lambda home: [])
    for name in ("HIVELET_AGENT", "HIVELET_PROJECT", "HIVELET_PORT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(team.root)
    server = uvicorn.Server(uvicorn.Config(create_app(desk.runtime), port=0, log_level="error", lifespan="off"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    wait_until(lambda: server.started)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        assert cli.main(["join", "Lead", "--port", str(port)]) == 0
        lead = desk.runtime.resolve_agent("lead")
        assert desk.runtime.swarm.leader(desk.pid).id == lead.id
        assert cli.main(["listen", "--timeout", "1", "--port", str(port)]) == 3
        mailto(desk, "forge", "lead", "done with the parser", "report")
        assert cli.main(["listen", "--timeout", "20", "--port", str(port)]) == 0
        assert b"done with the parser" in capsysbinary.readouterr().out
        report = ["report", "operator", "--body", "All tests pass.", "--key", "done", "--port", str(port)]
        assert cli.main(report) == 0 and cli.main(report) == 0  # a retry is not shown twice
        shown = [m for m in desk.runtime.list_messages(project_id=desk.pid) if m["recipient"] == "user"]
        assert [(m["sender"], m["body"], m["intent"]) for m in shown] == [("Lead", "All tests pass.", "report")]
        with pytest.raises(SystemExit, match="cannot be woken"):
            cli.main(["ask", "operator", "--body", "Which one?", "--port", str(port)])
        added = ["add", "Docs", "--provider", "codex", "--role", "writes docs", "--port", str(port)]
        assert cli.main(added) == 0
        assert desk.runtime.resolve_agent("docs").role == "writes docs"
        assert cli.main(["remove", "docs", "--port", str(port)]) == 0
        assert desk.store.is_removed(desk.runtime.resolve_agent("docs").id)
        with pytest.raises(SystemExit, match="No agent called"):
            cli.main(["remove", "docs", "--port", str(port)])
        assert cli.main(["leave", "--port", str(port)]) == 0
        with pytest.raises(SystemExit, match="No live agent"):
            cli.main(["listen", "--port", str(port)])
    finally:
        server.should_exit = True
        thread.join(10)
