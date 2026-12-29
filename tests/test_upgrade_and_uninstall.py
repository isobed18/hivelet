"""Offline tests for Antigravity --effort, database schema versioning, and dashboard version headers."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from hivelet import __version__
from hivelet.adapters import AntigravityAdapter, TurnRequest
from hivelet.server import HiveletRuntime, create_app
from hivelet.store import SCHEMA_VERSION, SchemaVersionError, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = str(REPO_ROOT / "src")


def test_antigravity_effort_capabilities_interactive_and_conflict_error():
    adapter = AntigravityAdapter()
    assert adapter.capabilities.reasoning_efforts == ("none", "low", "medium", "high", "xhigh", "max")
    assert adapter.interactive_settings("Check", "gemini-4-neon-low", "low") == [
        "--model", "gemini-4-neon-low", "--effort", "low",
    ]
    req = TurnRequest(
        "agt", "ses", "trn", os.getcwd(), "Reply with OK",
        provider_session_id="conv-1", model="gemini-4-neon-low", reasoning_effort="low",
    )
    cmd = adapter.build_command(req)
    assert cmd == [
        adapter.executable, "--input-format", "stream-json", "--output-format", "stream-json",
        "--conversation", "conv-1", "--model", "gemini-4-neon-low", "--effort", "low",
    ]

    # Exact agy 1.6.4 error when --model suffix conflicts with --effort: empty conversation_id must not crash parsing.
    conflict_stdout = json.dumps({
        "event": "result",
        "result": {
            "conversation_id": "",
            "status": "ERROR",
            "response": "",
            "error": 'invalid model selection (--model "gemini-4-neon-low" --effort "high"): '
                     "--model gemini-4-neon-low conflicts with --effort=high",
        },
    }) + "\n"
    res = adapter.parse_result(
        TurnRequest("agt", "ses", "trn", os.getcwd(), "hi", model="gemini-4-neon-low", reasoning_effort="high"),
        stdout=conflict_stdout, stderr="", returncode=1,
    )
    assert not res.succeeded and res.provider_error
    assert "conflicts with --effort=high" in res.stderr


def test_old_database_upgrades_cleanly_and_stamps_schema_version(tmp_path: Path):
    db = tmp_path / "old.db"
    # Pre-upgrade schema (user_version 0, missing later columns on agents/turns/messages/sessions).
    conn = sqlite3.connect(db)
    conn.executescript("""
        CREATE TABLE projects (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, repo_url TEXT,
            root_path TEXT, created_at TEXT NOT NULL);
        CREATE TABLE agents (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, provider TEXT NOT NULL,
            model TEXT, account_ref TEXT, role TEXT, parent_agent_id TEXT,
            created_by TEXT, created_at TEXT NOT NULL);
        CREATE TABLE sessions (id TEXT PRIMARY KEY, agent_id TEXT NOT NULL, project_id TEXT NOT NULL,
            provider_session_ref TEXT, state TEXT NOT NULL, is_default INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE messages (id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
            project_id TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
            recipient_agent_id TEXT, session_id TEXT, channel TEXT NOT NULL, thread_ref TEXT,
            is_dm INTEGER NOT NULL DEFAULT 0, in_reply_to TEXT, body TEXT NOT NULL,
            delivery_state TEXT NOT NULL, error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE turns (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, agent_id TEXT NOT NULL,
            message_id TEXT NOT NULL, state TEXT NOT NULL, model TEXT, process_id TEXT,
            created_at TEXT NOT NULL, started_at TEXT, ended_at TEXT);
        INSERT INTO projects VALUES ('prj_1', 'demo', NULL, NULL, '2026-12-01T00:00:00+00:00');
    """)
    conn.commit()
    conn.close()

    store = Store(db)
    try:
        assert store.get_project("prj_1").name == "demo"
        assert int(store._conn.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION
        for table, col in (("agents", "removed_at"), ("agents", "reasoning_effort"),
                           ("turns", "reasoning_effort"), ("messages", "intent"), ("sessions", "live")):
            assert col in {r["name"] for r in store._all(f"PRAGMA table_info({table})")}
    finally:
        store.close()


def test_newer_database_schema_refuses_cleanly_in_store_and_cli(tmp_path: Path):
    db = tmp_path / "future.db"
    conn = sqlite3.connect(db)
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    conn.commit()
    conn.close()

    with pytest.raises(SchemaVersionError, match="newer than this Hivelet supports"):
        Store(db)

    env = dict(os.environ, PYTHONPATH=SRC, HIVELET_HOME=str(tmp_path / "home"))
    res = subprocess.run(
        [sys.executable, "-m", "hivelet.cli", "up", "--db", str(db), "--port", "18924"],
        env=env, capture_output=True, text=True, timeout=15,
    )
    assert res.returncode == 1
    assert "Traceback" not in res.stderr
    assert "newer than this Hivelet supports" in res.stderr


def test_dashboard_headers_expose_version_and_no_cache(tmp_path: Path):
    rt = HiveletRuntime(db_path=tmp_path / "rd.db", data_dir=tmp_path / "data")
    rt._wake_sweeper.set()
    try:
        client = TestClient(create_app(rt), base_url="http://127.0.0.1:8790", client=("127.0.0.1", 5000))
        for path in ("/", "/app.js", "/styles.css"):
            r = client.get(path)
            assert r.status_code == 200
            assert r.headers.get("cache-control") == "no-cache"
            assert r.headers.get("x-hivelet-version") == __version__
        ov = client.get("/api/overview")
        assert ov.status_code == 200
        assert ov.headers.get("x-hivelet-version") == __version__
    finally:
        rt.shutdown()
