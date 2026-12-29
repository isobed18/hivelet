"""Exercise recovery with real Windows child processes and synthetic provider replies."""

import json
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest
import uvicorn

from hivelet.models import DeliveryState
from hivelet.process_manager import ProcessManager
from hivelet.server import create_app
from test_server_api import TestClient, create_project, create_team, make_runtime, wait_until


def setup_server(first, root):
    project = first.runtime.store.create_project("demo", root_path=str(root))
    for name, provider in (("lead", "claude"), ("worker", "codex")):
        agent = first.runtime.store.create_agent(name, provider)
        first.runtime.store.get_or_create_durable_session(agent.id, project.id)
    return project.id


def test_retry_only_wakes_a_waiting_handoff_once(tmp_path):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    data = dict(project_id=pid, channel="agent", sender="lead", idempotency_key="one")
    with TestClient(create_app(first.runtime)):
        pending = first.runtime.send_message("worker", "same task", **data, dispatch=False)
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: first.runtime.send_message("worker", "same task", **data), range(8)))
        assert first.runtime.wait_idle(10)
        assert {r["message"]["id"] for r in results} == {pending["message"]["id"]}
        assert all(r["deduplicated"] for r in results)
        assert len(first.adapters["codex"].requests) == 1
        assert first.runtime.store.get_message(pending["message"]["id"]).delivery_state == DeliveryState.ANSWERED


def test_restart_leaves_superseded_and_stopped_queues_alone(tmp_path):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    with TestClient(create_app(first.runtime)):
        for name, action in [("worker", "new"), ("lead", "stop")]:
            first.runtime.send_message(name, "old task", project_id=pid, dispatch=False)
            first.runtime.session_action(name, action, project_id=pid)
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert second.runtime.wait_idle(10)
        assert not second.adapters["claude"].requests
        assert not second.adapters["codex"].requests


def test_known_spawn_failure_does_not_claim_a_native_session(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    with TestClient(create_app(first.runtime)):
        with monkeypatch.context() as patch:
            patch.setattr(first.adapters["codex"], "executable", str(tmp_path / "missing-provider.exe"))
            failed = first.runtime.send_message("worker", "unlaunchable", project_id=pid, wait=True)
        assert failed["message"]["delivery_state"] == "failed"
        fresh = first.runtime.send_message("worker", "explicit new task", project_id=pid, wait=True)
        assert fresh["message"]["delivery_state"] == "answered"
        assert fresh["session"]["id"] == failed["session"]["id"]


def test_restart_never_relaunches_a_claimed_turn_before_delivery(tmp_path):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    with TestClient(create_app(first.runtime)):
        item = first.runtime.send_message("worker", "may have launched", project_id=pid, dispatch=False)
        first.runtime._before_launch(item["session"]["id"], item["turn"]["id"])
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert second.runtime.wait_idle(10)
        assert not second.adapters["codex"].requests
        msg = second.runtime.store.get_message(item["message"]["id"])
        assert msg.delivery_state == DeliveryState.FAILED and "unconfirmed" in msg.error


@pytest.mark.parametrize("phase", ["checkpoint", "incident", "failure"])
def test_restart_completes_only_unconsumed_outcomes(tmp_path, monkeypatch, phase):
    from dataclasses import replace

    first = make_runtime(tmp_path)
    rt = first.runtime
    pid = setup_server(first, tmp_path)
    rt.swarm.configure(pid, "lead")
    decision = json.dumps(dict(action="replace", name="successor", character="worker",
                               provider="antigravity", model="exact", body="  next action\n"))
    adapter = first.adapters["claude"]
    parse = adapter.parse_result
    monkeypatch.setattr(adapter, "parse_result", lambda req, **kw: replace(parse(req, **kw), response=decision))
    with TestClient(create_app(rt)):
        # Simulate process loss after the durable result but before any downstream hook.
        hook = rt._deliver_outcome

        def interrupted(mid):
            channel = rt.store.get_message(mid).channel
            if channel != phase and phase != "failure":
                hook(mid)

        monkeypatch.setattr(rt, "_deliver_outcome", interrupted)
        first.adapters["codex"].fail_next = phase == "failure"
        source = rt.send_message("worker", "original", project_id=pid, wait=True)["message"]["id"]
        if phase != "failure":
            rt.swarm.capture(source)
        assert rt.wait_idle(10)
        assert not first.adapters["antigravity"].requests
    second = make_runtime(tmp_path)
    assert not any(a.requests for a in second.adapters.values())
    with TestClient(create_app(second.runtime)):
        assert second.runtime.wait_idle(10)
        assert not second.adapters["codex"].requests
        if phase == "incident":
            calls = second.adapters["antigravity"].requests
            assert [(r.model, r.message) for r in calls] == [("exact", "  next action\n")]
        else:
            calls = second.adapters["claude"].requests
            assert len(calls) == 1 and json.loads(calls[0].message)["task"] == "original"
    third = make_runtime(tmp_path)
    with TestClient(create_app(third.runtime)):
        assert third.runtime.wait_idle(10)
        assert not any(a.requests for a in third.adapters.values())


def test_overview_can_omit_slow_quota_probes(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    probes = []
    monkeypatch.setattr(first.runtime, "quotas", lambda: probes.append(1) or [])
    with TestClient(create_app(first.runtime)) as client:
        create_team(client, create_project(client, tmp_path / "repo")["id"])
        data = client.get("/api/overview?include_quotas=false").json()
        assert data["agents"] and "quotas" not in data and not probes
        assert client.get("/api/quotas").json() == {"quotas": []}
        assert client.get("/api/overview").json()["quotas"] == []
        assert len(probes) == 2


def test_live_dashboard_receives_handoff_while_usage_is_blocked(tmp_path, monkeypatch):
    """Exercise real HTTP, SQLite, Windows job control and Chromium without provider credentials."""
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as api:
        if not Path(api.chromium.executable_path).is_file():
            pytest.skip("Requires a local Playwright Chromium installation")
        first = make_runtime(tmp_path)
        project = setup_server(first, tmp_path)
        started, ready = Event(), Event()
        probes = []

        def slow_usage():
            probes.append(1)
            started.set()
            ready.wait(20)
            return [{"provider": "codex", "status": "ok", "remaining_pct": 41}]

        monkeypatch.setattr(first.runtime, "quotas", slow_usage)
        server = uvicorn.Server(uvicorn.Config(create_app(first.runtime), log_config=None, access_log=False, ws="none"))
        with socket.socket() as sock, ThreadPoolExecutor(max_workers=1) as pool:
            sock.bind(("127.0.0.1", 0))
            url = f"http://127.0.0.1:{sock.getsockname()[1]}"
            serving = pool.submit(server.run, sockets=[sock])
            try:
                wait_until(lambda: server.started)
                browser = api.chromium.launch()
                page = browser.new_page()
                page.set_default_timeout(8000)
                page.goto(url)
                assert started.wait(3)
                page.get_by_role("button", name="Open conversation with worker").first.wait_for()
                payload = {"project_id": project, "channel": "agent", "sender": "lead",
                           "idempotency_key": "local-check", "body": "  preserve this task\n"}
                endpoint = url + "/api/agents/worker/messages"
                assert page.request.post(endpoint, data=payload).ok
                assert page.request.post(endpoint, data=payload).json()["deduplicated"]
                page.locator("#handoff-list").get_by_text("answered", exact=False).first.wait_for()
                assert [r.message for r in first.adapters["codex"].requests] == [payload["body"]]
                assert len(probes) == 1
                ready.set()
                page.locator("#quota-pills").get_by_text("41%", exact=False).first.wait_for()
                browser.close()
            finally:
                ready.set()
                server.should_exit = True
                serving.result(10)


def test_job_cleanup_does_not_block_other_sessions(tmp_path, monkeypatch):
    with ProcessManager() as manager, ThreadPoolExecutor(max_workers=2) as pool:
        entered, release = Event(), Event()
        terminate = manager._jobs.terminate

        def delayed(job, proc):
            if proc.pid == child.status.pid:
                entered.set()
                release.wait(5)
            terminate(job, proc)

        child = manager.start("one", "s", "turn", [sys.executable, "-c", "import time; time.sleep(30)"],
                              cwd=str(tmp_path), stdin=b"")
        monkeypatch.setattr(manager._jobs, "terminate", delayed)
        stop = pool.submit(manager.stop, "one", "s")
        try:
            assert entered.wait(3)
            assert pool.submit(manager.status, "other", "s").result(1) is None
        finally:
            release.set()
        assert stop.result(5)


def test_cleanup_timeout_releases_exited_process_slot(tmp_path, monkeypatch):
    with ProcessManager() as manager:
        with monkeypatch.context() as patch:
            def timeout(*args):
                raise TimeoutError("synthetic accounting timeout")

            patch.setattr(manager._jobs, "terminate", timeout)
            child = manager.start("one", "s", "turn", [sys.executable, "-c", "pass"], cwd=str(tmp_path), stdin=b"")
            with pytest.raises(TimeoutError, match="accounting"):
                child.result(5)
            assert manager.status("one", "s") is None
        again = manager.start("one", "s", "next", [sys.executable, "-c", "pass"], cwd=str(tmp_path), stdin=b"")
        assert again.result(5).returncode == 0
