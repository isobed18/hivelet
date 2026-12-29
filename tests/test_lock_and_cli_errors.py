"""Offline tests for exclusive per-database OS locks and one-line CLI error paths."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request

import pytest
import uvicorn
from fastapi.testclient import TestClient

from hivelet import cli
from hivelet.adapters.claude import ClaudeAdapter
from hivelet.github_onboarding import GitHubOnboardingService
from hivelet.lock import DatabaseLock, DatabaseLockError, DatabaseOwnedError
from hivelet.server import HiveletRuntime, create_app
from hivelet.store import Store
from test_server_api import REPO_ROOT, FakeAdapter, wait_until

SRC = str(REPO_ROOT / "src")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_health(port: int, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=0.5) as resp:
                if resp.status == 200:
                    return
        except OSError:
            time.sleep(0.1)
    raise AssertionError(f"Server on port {port} did not become healthy within {timeout}s")


def _single_line(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.strip()]


# ---------------------------------------------------------------------- database lock


def test_two_servers_on_same_db_refuses_second_with_running_url(tmp_path):
    db = tmp_path / "one.db"
    port = _free_port()
    env = dict(os.environ, PYTHONPATH=SRC, HIVELET_HOME=str(tmp_path / "home"))
    first = subprocess.Popen(
        [sys.executable, "-m", "hivelet.cli", "up", "--db", str(db), "--port", str(port)],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        _wait_health(port)
        second = subprocess.run(
            [sys.executable, "-m", "hivelet.cli", "up", "--db", str(db), "--port", str(_free_port())],
            env=env, capture_output=True, text=True, timeout=60,
        )
        assert second.returncode == 1
        assert "Traceback" not in second.stderr
        lines = _single_line(second.stderr)
        assert len(lines) == 1
        assert f"already running on http://127.0.0.1:{port}" in lines[0]
        # First server stayed healthy and untouched.
        assert first.poll() is None
        _wait_health(port)
    finally:
        first.terminate()
        try:
            first.wait(timeout=5)
        except subprocess.TimeoutExpired:
            first.kill()
            first.wait(timeout=5)


def test_lock_released_by_os_after_hard_kill(tmp_path):
    db = tmp_path / "crash.db"
    code = (
        "import sys, time; from hivelet.lock import DatabaseLock\n"
        "lock = DatabaseLock(sys.argv[1], url='http://127.0.0.1:18911')\n"
        "lock.acquire(); print('locked', flush=True); time.sleep(60)\n"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", code, str(db)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        env={**os.environ, "PYTHONPATH": SRC},
    )
    lock = DatabaseLock(db)
    try:
        assert holder.stdout.readline().strip() == "locked"
        with pytest.raises(DatabaseOwnedError, match="already running on http://127.0.0.1:18911"):
            lock.acquire()
    finally:
        holder.kill()
        holder.communicate()

    assert lock.path.exists()  # leftover file means nothing once the OS releases the lock

    def acquired() -> bool:
        try:
            lock.acquire()
            return True
        except DatabaseOwnedError:
            return False

    wait_until(acquired, timeout=5.0)
    lock.release()


def test_shutdown_releases_lock_and_leftover_lock_file_is_harmless(tmp_path):
    db = tmp_path / "clean.db"
    adapters = {"claude": FakeAdapter("claude")}
    first = HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters=adapters, port=18912)
    with pytest.raises(DatabaseOwnedError, match="already running on http://127.0.0.1:18912"):
        HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters=adapters, port=18913)
    first.shutdown()
    assert (tmp_path / "clean.db.lock").exists()
    second = HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters=adapters, port=18913)
    second.shutdown()


def test_hard_linked_database_refused_by_runtime_and_attach(tmp_path, capsys):
    db, alias = tmp_path / "real.db", tmp_path / "alias.db"
    Store(db).close()
    os.link(db, alias)
    for path in (db, alias):
        with pytest.raises(DatabaseLockError, match="hard link"):
            HiveletRuntime(db_path=path, data_dir=tmp_path / "data", adapters={"claude": FakeAdapter("claude")})
        assert cli.main(["attach", "atlas", "--db", str(path), "--print-only"]) == 1
        assert "hard link" in capsys.readouterr().err
    assert not (tmp_path / "alias.db-wal").exists()


# ---------------------------------------------------------------------- port in use & CLI errors


def test_up_when_port_is_taken_prints_one_clear_line_and_releases_db_lock(tmp_path):
    db = tmp_path / "port_taken.db"
    env = dict(os.environ, PYTHONPATH=SRC, HIVELET_HOME=str(tmp_path / "home"))
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        blocker.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    taken_port = blocker.getsockname()[1]
    try:
        res = subprocess.run(
            [sys.executable, "-m", "hivelet.cli", "up", "--db", str(db), "--port", str(taken_port)],
            env=env, capture_output=True, text=True, timeout=60,
        )
        assert res.returncode == 1
        assert "Traceback" not in res.stderr
        lines = _single_line(res.stderr)
        assert len(lines) == 1
        assert f"Port {taken_port} on 127.0.0.1 is already in use" in lines[0]
        # Lock must have been released on bind failure.
        lock = DatabaseLock(db)
        lock.acquire()
        lock.release()
    finally:
        blocker.close()


def test_commands_when_no_server_runs_exit_nonzero_with_one_line(tmp_path, monkeypatch, capsys):
    dead_port = _free_port()
    monkeypatch.setenv("HIVELET_HOME", str(tmp_path / "home"))
    for var in ("HIVELET_AGENT", "HIVELET_PROJECT", "HIVELET_PORT"):
        monkeypatch.delenv(var, raising=False)

    # Direct status / handoff / receipt / checkpoint commands return int != 0
    for argv in (
        ["status", "--url", f"http://127.0.0.1:{dead_port}"],
        ["receipt", "msg_missing", "--port", str(dead_port)],
    ):
        rc = cli.main(argv)
        err = capsys.readouterr().err
        assert rc != 0 and "Traceback" not in err and len(_single_line(err)) == 1

    # Mail, issues, join, leave, listen exit via SystemExit with one clear line
    for argv in (
        ["ask", "Forge", "--body", "hi", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["task", "Forge", "--body", "do", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["report", "Forge", "--body", "ok", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["inbox", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["reply", "msg_1", "--body", "ok", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["wait", "msg_1", "--timeout", "1", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["team", "--from", "Atlas", "--project", "p1", "--port", str(dead_port)],
        ["issues", "--project", "p1", "--port", str(dead_port)],
        ["join", "Lead", "--project", "p1", "--port", str(dead_port)],
        ["leave", "--from", "Lead", "--project", "p1", "--port", str(dead_port)],
        ["listen", "--timeout", "1", "--from", "Lead", "--project", "p1", "--port", str(dead_port)],
    ):
        with pytest.raises(SystemExit) as exc:
            cli.main(argv)
        msg = str(exc.value)
        assert "Traceback" not in msg and len(_single_line(msg)) == 1 and str(dead_port) in msg


def test_commands_with_unknown_project_print_one_clear_line(tmp_path, monkeypatch, capsys):
    db = tmp_path / "server.db"
    adapters = {"claude": FakeAdapter("claude")}
    runtime = HiveletRuntime(db_path=db, data_dir=tmp_path / "data", adapters=adapters)
    runtime._wake_sweeper.set()
    app = create_app(runtime)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="error", lifespan="off"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    wait_until(lambda: server.started)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        # `status --project bogus` must report the 404 detail, NOT "not reachable".
        rc = cli.main(["status", "--url", f"http://127.0.0.1:{port}", "--project", "bogus"])
        out = capsys.readouterr()
        assert rc == 1 and out.out == ""
        assert "no project" in out.err and "not reachable" not in out.err and len(_single_line(out.err)) == 1

        # `team --project bogus` must not print partial quota lines before failing.
        with pytest.raises(SystemExit) as exc:
            cli.main(["team", "--from", "Atlas", "--project", "bogus", "--port", str(port)])
        out = capsys.readouterr()
        assert out.out == "" and "no project" in str(exc.value) and len(_single_line(str(exc.value))) == 1

        # `issues --project bogus` and `join --project bogus` fail cleanly with one line.
        for argv in (
            ["issues", "--project", "bogus", "--port", str(port)],
            ["join", "Lead", "--project", "bogus", "--port", str(port)],
        ):
            with pytest.raises(SystemExit) as exc:
                cli.main(argv)
            assert "bogus" in str(exc.value) and len(_single_line(str(exc.value))) == 1
    finally:
        server.should_exit = True
        thread.join(10)
        runtime.shutdown()


def test_missing_gh_git_provider_cli_and_file_print_one_clear_line(tmp_path, monkeypatch, capsys):
    # 1. Missing `gh` and missing `git` on `hivelet issues`
    def raise_missing(args, timeout, env):
        raise FileNotFoundError(args[0])

    runtime = HiveletRuntime(
        db_path=tmp_path / "missing.db",
        data_dir=tmp_path / "data",
        adapters={"claude": FakeAdapter("claude")},
        github_service=GitHubOnboardingService(command_runner=raise_missing),
    )
    runtime._wake_sweeper.set()
    app = create_app(runtime)
    client = TestClient(app)
    root = tmp_path / "repo"
    root.mkdir()
    proj_url = client.post(
        "/api/projects", json={"name": "with-url", "repo_url": "https://github.com/acme/demo.git"}
    ).json()["project"]
    proj_git = client.post(
        "/api/projects", json={"name": "with-root", "root_path": str(root)}
    ).json()["project"]

    def fake_call(_args, method, path, payload=None):
        resp = client.request(method, path, json=payload)
        data = resp.json()
        if resp.status_code != 200:
            raise SystemExit(f"Not accepted: {data.get('detail', resp.status_code)}")
        return data

    monkeypatch.setattr(cli, "_call", fake_call)

    with pytest.raises(SystemExit) as exc_gh:
        cli.main(["issues", "--project", proj_url["id"]])
    assert "gh" in str(exc_gh.value) and len(_single_line(str(exc_gh.value))) == 1

    with pytest.raises(SystemExit) as exc_git:
        cli.main(["issues", "--project", proj_git["id"]])
    assert "git" in str(exc_git.value) and len(_single_line(str(exc_git.value))) == 1

    # 2. Missing `--file` on mail command
    with pytest.raises(SystemExit) as exc_file:
        cli.main([
            "task", "Forge", "--file", str(tmp_path / "no-such-file.txt"),
            "--from", "Atlas", "--project", proj_url["id"], "--port", "18999",
        ])
    assert "Could not read" in str(exc_file.value) and len(_single_line(str(exc_file.value))) == 1

    runtime.shutdown()

    # 3. Missing provider CLI on `hivelet attach`
    attach_db = tmp_path / "attach.db"
    with Store(attach_db) as store:
        proj = store.create_project("demo", root_path=str(root))
        agent = store.create_agent("Atlas", "claude")
        session = store.get_or_create_durable_session(agent.id, proj.id)
        store.set_provider_session_ref(session.id, "11111111-1111-4111-8111-111111111111")

    missing_exe = str(tmp_path / "definitely-missing-claude-cli")
    monkeypatch.setattr(
        cli, "discover_adapters", lambda: ({"claude": ClaudeAdapter(missing_exe)}, {"claude": False})
    )
    rc = cli.main(["attach", "Atlas", "--db", str(attach_db), "--project", "demo"])
    err = capsys.readouterr().err
    assert rc == 1
    assert "Traceback" not in err
    assert "not installed or not on PATH" in err
