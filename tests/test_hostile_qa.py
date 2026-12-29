"""Regression tests from adversarial stranger QA: hostile names, readonly storage, midnight, Ctrl+C."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import urllib.parse
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from hivelet import cli, issues
from hivelet.models import DeliveryState, TurnState
from hivelet.server import HiveletRuntime, create_app
from test_server_api import REPO_ROOT, FakeAdapter, hold_next_turns, wait_until

SRC = str(REPO_ROOT / "src")


@pytest.fixture
def qa_env(tmp_path):
    root = tmp_path / "proje ğüş \u0131"
    root.mkdir()
    adapters = {"claude": FakeAdapter("claude"), "codex": FakeAdapter("codex")}
    runtime = HiveletRuntime(db_path=tmp_path / "qa.db", data_dir=tmp_path / "data", adapters=adapters)
    runtime._wake_sweeper.set()
    client = TestClient(create_app(runtime), base_url="http://127.0.0.1:8790", client=("127.0.0.1", 5000))
    proj = client.post("/api/projects", json={"name": "proje ğüş \u0131", "root_path": str(root)}).json()["project"]
    yield runtime, client, proj, root
    runtime.shutdown()


def test_hostile_names_allow_unicode_quotes_long_and_reject_slashes_and_control_chars(qa_env):
    _rt, client, proj, _root = qa_env
    pid = proj["id"]

    # Slashes and control chars must be refused at creation so routes never break.
    for bad in ("a/b", "a\\b", "bad\nname", "bad\x00name", "   "):
        assert client.post("/api/projects", json={"name": bad}).status_code == 422
        resp = client.post(f"/api/projects/{pid}/agents", json={"agents": [{"name": bad, "provider": "claude"}]})
        assert resp.status_code == 422

    # Spaces, Unicode (Turkish), quotes, and 200-char names work end-to-end.
    long_name = 'Agent "ğüş \u0131" ' + "x" * 186
    assert len(long_name) == 200
    assert client.post(
        f"/api/projects/{pid}/agents", json={"agents": [{"name": long_name, "provider": "claude"}]}
    ).status_code == 200
    quoted = urllib.parse.quote(long_name, safe="")
    assert client.put(f"/api/agents/{quoted}/live", json={"project_id": pid, "live": True}).status_code == 200

    # Empty / whitespace messages refused; 200KB message accepted.
    assert client.post(f"/api/agents/{quoted}/messages", json={"project_id": pid, "body": ""}).status_code == 422
    assert client.post(f"/api/agents/{quoted}/messages", json={"project_id": pid, "body": "  \n\t "}).status_code == 422
    big = client.post(f"/api/agents/{quoted}/messages", json={"project_id": pid, "body": "A" * 200_000})
    assert big.status_code == 200


def test_two_sessions_same_name_while_listening_leave_twice_and_removed_name_reuse(qa_env, monkeypatch):
    rt, client, proj, _root = qa_env
    pid = proj["id"]
    client.post(f"/api/projects/{pid}/agents", json={"agents": [{"name": "Lead", "provider": "claude"}]})

    # First join succeeds and marks Lead live.
    r1 = client.put("/api/agents/Lead/live", json={"project_id": pid, "live": True})
    assert r1.status_code == 200 and r1.json()["changed"] is True

    # While session 1 is actively listening, a second join with the same name is refused (409).
    assert client.get("/api/agents/Lead/waiting", params={"project_id": pid}).status_code == 200
    r2 = client.put("/api/agents/Lead/live", json={"project_id": pid, "live": True})
    assert r2.status_code == 409 and "already joined and listening" in r2.json()["detail"]

    # Leaving once changes state; leaving twice does not wipe guide_version and reports changed=False.
    lv1 = client.put("/api/agents/Lead/live", json={"project_id": pid, "live": False})
    assert lv1.status_code == 200 and lv1.json()["changed"] is True
    session_id = lv1.json()["session_id"]
    with rt.store.atomic() as db:
        db.execute("UPDATE sessions SET guide_version=2 WHERE id=?", (session_id,))
    lv2 = client.put("/api/agents/Lead/live", json={"project_id": pid, "live": False})
    assert lv2.status_code == 200 and lv2.json()["changed"] is False
    assert rt.store._one("SELECT guide_version FROM sessions WHERE id=?", (session_id,))["guide_version"] == 2

    # Removing Lead prevents upsert_agents from silently updating the removed row.
    assert client.delete(f"/api/projects/{pid}/agents/Lead").status_code == 200
    recreate = client.post(f"/api/projects/{pid}/agents", json={"agents": [{"name": "Lead", "provider": "claude"}]})
    assert recreate.status_code == 409 and "removed" in recreate.json()["detail"]


def test_readonly_database_and_unwritable_parent_fail_in_one_line(tmp_path):
    env = dict(os.environ, PYTHONPATH=SRC, HIVELET_HOME=str(tmp_path / "home"))

    # 1. Read-only SQLite file
    ro_db = tmp_path / "ro.db"
    ro_db.write_bytes(b"")
    ro_db.chmod(stat.S_IREAD)
    try:
        res1 = subprocess.run(
            [sys.executable, "-m", "hivelet.cli", "up", "--db", str(ro_db), "--port", "18917"],
            env=env, capture_output=True, text=True, timeout=60,
        )
    finally:
        ro_db.chmod(stat.S_IWRITE | stat.S_IREAD)
    assert res1.returncode == 1
    assert "Traceback" not in res1.stderr
    assert len([line for line in res1.stderr.splitlines() if line.strip()]) == 1

    # 2. Unwritable parent path (parent is a regular file, not a directory)
    not_a_dir = tmp_path / "file_parent"
    not_a_dir.write_text("x", encoding="utf-8")
    res2 = subprocess.run(
        [sys.executable, "-m", "hivelet.cli", "up", "--db", str(not_a_dir / "x.db"), "--port", "18918"],
        env=env, capture_output=True, text=True, timeout=60,
    )
    assert res2.returncode == 1
    assert "Traceback" not in res2.stderr
    assert len([line for line in res2.stderr.splitlines() if line.strip()]) == 1


def test_quota_reset_near_midnight_and_non_iso_phrases_do_not_crash():
    assert cli._local("5pm UTC") == "5pm UTC"
    formatted = cli._local("2026-12-29T00:00:05Z")
    assert ":" in formatted
    line = cli._quota_line({
        "provider": "claude", "account_label": "default", "remaining_pct": 50.0,
        "reset_at": None, "windows": [{"minutes": 300, "remaining_pct": 50.0, "reset_at": "5pm UTC"}],
        "summary": "ok", "is_stale": False,
    })
    assert "5-hour window 50% left, resets 5pm UTC" in line
    now_midnight = datetime(2026, 12, 28, 23, 59, 50, tzinfo=UTC)
    assert issues.format_age("2026-12-28T23:59:10Z", now=now_midnight) == "1m"
    assert issues.format_age("2026-12-29T00:00:05Z", now=now_midnight) == "1m"


def test_ctrl_c_in_cli_returns_130_without_traceback(monkeypatch):
    monkeypatch.setattr(cli, "cmd_listen", lambda _args: (_ for _ in ()).throw(KeyboardInterrupt()))
    assert cli.main(["listen", "--from", "Lead", "--project", "demo", "--port", "18919"]) == 130


def test_server_killed_mid_turn_recovers_on_restart(tmp_path):
    db = tmp_path / "midturn.db"
    root = tmp_path / "repo"
    root.mkdir()
    adapters = {"claude": FakeAdapter("claude")}
    rt1 = HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters=adapters, port=18919)
    rt1._wake_sweeper.set()
    proj = rt1.create_project("demo", root_path=str(root))
    rt1.upsert_agents(proj.id, [type("S", (), {
        "name": "Atlas", "provider": "claude", "model": None, "reasoning_effort": None,
        "account_ref": None, "role": None, "parent_agent_id": None, "parent_name": None,
        "parent_agent_name": None, "model_fields_set": set(),
    })()])
    gate = hold_next_turns(type("E", (), {"adapters": adapters, "tmp": tmp_path})(), "claude")
    sent = rt1.send_message("Atlas", "work in flight", project_id=proj.id)
    tid, mid = sent["turn"]["id"], sent["message"]["id"]
    wait_until(lambda: rt1.store.get_turn(tid).state is TurnState.RUNNING, timeout=5)
    # Simulate abrupt kill: terminate processes and drop lock without settling the turn.
    rt1.process_manager.close()
    rt1.store.close()
    rt1._db_lock.release()
    gate.touch()

    rt2 = HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters={"claude": FakeAdapter("claude")})
    rt2._wake_sweeper.set()
    try:
        assert rt2.store.get_turn(tid).state is TurnState.FAILED
        assert rt2.store.get_message(mid).delivery_state is DeliveryState.FAILED
        assert "restarted while this turn was running" in (rt2.store.get_message(mid).error or "")
    finally:
        rt2.shutdown()
