"""Offline succession boundaries and Windows native profile isolation."""

import json
import os
import sys
from dataclasses import replace

import pytest

from hivelet.attach import launch_interactive_terminal, resolve_attach_target, run_interactive_attach
from hivelet.models import DeliveryState, TurnState
from hivelet.server import create_app
from test_delivery_recovery import setup_server
from test_server_api import TestClient, hold_next_turns, make_runtime, wait_until


def choose_successor(first, monkeypatch, **fields):
    choice = dict(action="replace", name="successor", character="worker", provider="codex",
                  model="explicit", body="  continue\n")
    choice.update(fields)
    adapter = first.adapters["claude"]
    parse = adapter.parse_result
    monkeypatch.setattr(adapter, "parse_result",
                        lambda req, **kw: replace(parse(req, **kw), response=json.dumps(choice)))


def test_unlaunched_handoff_cannot_start_a_checkpoint_before_its_first_turn(tmp_path):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    rt = first.runtime
    rt.swarm.configure(pid, "lead")
    with TestClient(create_app(rt)) as client:
        data = dict(project_id=pid, channel="agent", sender="lead", idempotency_key="first")
        pending = rt.send_message("worker", "task", **data, dispatch=False)["message"]
        assert client.post(f"/api/messages/{pending['id']}/takeover").status_code == 409
        assert not first.adapters["codex"].requests
        rt.send_message("worker", "task", **data, wait=True)
        assert rt.wait_idle(10)
        assert [r.message for r in first.adapters["codex"].requests] == ["task"]


@pytest.mark.parametrize("next_action", ["queued", "answered", "new"])
def test_late_replacement_cannot_overtake_reissued_work(tmp_path, monkeypatch, next_action):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    rt = first.runtime
    rt.swarm.configure(pid, "lead")
    choose_successor(first, monkeypatch)
    with TestClient(create_app(rt)):
        rt.send_message("worker", "establish", project_id=pid, wait=True)
        gate = hold_next_turns(first, "claude")
        first.adapters["codex"].fail_next = True
        try:
            source = rt.send_message("worker", "task", project_id=pid, wait=True)["message"]["id"]
            wait_until(lambda: bool(first.adapters["claude"].requests))
            if next_action == "new":
                rt.session_action("worker", "new", project_id=pid)
            else:
                rt.send_message("worker", "task", project_id=pid, dispatch=next_action == "answered", wait=True)
        finally:
            gate.touch()
        assert rt.wait_idle(10)
        assert rt.store.get_agent_by_name("successor") is None
        assert rt.store.get_message(source).delivery_state == DeliveryState.FAILED


def test_claim_fails_when_default_binding_changes_mid_launch(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    rt = first.runtime
    with TestClient(create_app(rt)):
        claim = rt.store.claim_launch

        def supersede(turn_id):
            rt.session_action("worker", "new", project_id=pid)
            return claim(turn_id)

        monkeypatch.setattr(rt.store, "claim_launch", supersede)
        task = rt.send_message("worker", "old", project_id=pid, wait=True)
        assert task["message"]["delivery_state"] == "queued"
        assert not rt.store.list_processes()


def test_outcome_write_failure_rolls_back_first_native_binding(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    rt = first.runtime

    def fail(*args):
        raise RuntimeError("synthetic rollback")

    with TestClient(create_app(rt)):
        monkeypatch.setattr(rt, "_queue_outcome", fail)
        task = rt.send_message("worker", "first", project_id=pid, wait=True)
        assert rt.store.get_turn(task["turn"]["id"]).state == TurnState.RUNNING
        assert not rt.store.get_session(task["session"]["id"]).provider_session_ref
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert second.runtime.store.get_message(task["message"]["id"]).delivery_state == DeliveryState.FAILED
        assert not second.adapters["codex"].requests


def test_successor_commit_survives_lost_dispatch_and_duplicate_original(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    rt = first.runtime
    rt.swarm.configure(pid, "lead")
    choose_successor(first, monkeypatch)
    original = dict(project_id=pid, channel="agent", sender="lead", idempotency_key="durable-source")
    with TestClient(create_app(rt)):
        agent = first.adapters["codex"]
        rt.send_message("worker", "establish", project_id=pid, wait=True)
        agent.fail_next = True

        def lose_dispatch(session):
            raise RuntimeError("synthetic loss after commit")

        monkeypatch.setattr(rt, "_dispatch_queued", lose_dispatch)
        failed = rt.send_message("worker", "task", **original, wait=True)["message"]
        assert rt.wait_idle(10)
        row = rt.store._one("SELECT task_id FROM replacements WHERE source_id=?", (failed["id"],))
        assert row and rt.store.get_message(row["task_id"]).delivery_state == DeliveryState.QUEUED
        assert rt.store._one("SELECT 1 FROM pending_outcomes WHERE reason='answered'")

    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        retry = second.runtime.send_message("worker", "task", **original)
        assert retry["deduplicated"] and not retry["dispatched"]
        assert second.runtime.wait_idle(10)
        assert second.runtime.store.get_message(row["task_id"]).delivery_state == DeliveryState.ANSWERED
        assert second.runtime.store.get_message(failed["id"]).delivery_state == DeliveryState.FAILED
        assert [r.message for r in second.adapters["codex"].requests] == ["  continue\n"]
        assert len(second.runtime.store._all("SELECT * FROM replacements")) == 1
        assert not second.runtime.store._all("SELECT * FROM pending_outcomes")


def make_profiled(tmp_path, monkeypatch, provider, alias):
    root = tmp_path / "profiles"
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(root))
    first = make_runtime(tmp_path)
    pid = setup_server(first, tmp_path)
    agent = first.runtime.store.create_agent("named", provider, account_ref=alias)
    first.runtime.store.get_or_create_durable_session(agent.id, pid)
    return first, pid, root / provider / alias


@pytest.mark.parametrize("provider", ["codex", "claude", "antigravity"])
def test_unconfigured_profile_never_runs_default_login(tmp_path, monkeypatch, provider):
    first, pid, _ = make_profiled(tmp_path, monkeypatch, provider, "missing")
    with TestClient(create_app(first.runtime)):
        item = first.runtime.send_message("named", "do not launch", project_id=pid, wait=True)
        assert item["message"]["delivery_state"] == "failed"
        assert not first.runtime.store.list_processes()


@pytest.mark.parametrize(("provider", "key"), [("codex", "CODEX_HOME"), ("claude", "CLAUDE_CONFIG_DIR")])
def test_profile_matches_probe_and_resume_and_cannot_be_rebound(tmp_path, monkeypatch, provider, key):
    first, pid, home = make_profiled(tmp_path, monkeypatch, provider, "blue")
    home.mkdir(parents=True)
    adapter = first.adapters[provider]
    native = adapter.build_command
    child = (
        "import os,sys,json;sys.stdin.buffer.read();"
        f"print(json.dumps(dict(session_id='native-blue',result=os.getenv('{key}', 'missing'))))"
    )
    monkeypatch.setattr(adapter, "build_command", lambda req: [*native(req)[:2], child])
    monkeypatch.setenv(key, str(tmp_path / "ambient"))
    probes = {}
    collect = first.runtime.quota.collect_one

    def probe(p, label, **kw):
        probes[(p, label)] = kw.get("env")
        return collect(p, label, **kw)

    monkeypatch.setattr(first.runtime.quota, "collect_one", probe)
    with TestClient(create_app(first.runtime)) as client:
        for _ in range(2):
            item = first.runtime.send_message("named", "task", project_id=pid, wait=True)
            assert item["message"]["reply_body"] == str(home)
        assert adapter.requests[-1].provider_session_id == "native-blue"
        assert os.environ[key] == str(tmp_path / "ambient")
        first.runtime.quotas()
        assert probes[(provider, "blue")][key] == str(home)
        response = client.post(f"/api/projects/{pid}/agents", json={"agents": [
            {"name": "named", "provider": provider, "account_ref": "default"},
        ]})
        assert response.status_code == 409
        public = first.runtime.attach("named", project_id=pid)
        assert str(home) not in str(public)
        assert not public["command"] and public["command_str"].startswith("hivelet attach ")
        plan = resolve_attach_target(first.runtime.store, "named", project_id=pid, adapters=first.adapters)
        environments = []

        def check_env(argv, **options):
            assert argv == plan.command
            environments.append(options["env"][key])
            return 0

        assert run_interactive_attach(plan, runner=check_env) == 0
        windows = os.name == "nt"  # elsewhere the operator runs the printed command
        assert launch_interactive_terminal(plan, spawner=check_env)["launched"] is windows
        assert environments == [str(home)] * (2 if windows else 1)


def test_profile_terminal_uses_same_home_as_managed_turn(tmp_path, monkeypatch):
    first, pid, home = make_profiled(tmp_path, monkeypatch, "codex", "blue")
    home.mkdir(parents=True)
    rt = first.runtime
    rt.edit_root = tmp_path.resolve()
    with TestClient(create_app(rt)):
        session = rt.send_message("named", "first", project_id=pid, wait=True)["session"]
        child = "import os; print('PROFILE='+os.path.basename(os.getenv('CODEX_HOME', 'missing'))); input()"
        monkeypatch.setattr(first.adapters["codex"], "build_interactive_attach_command",
                            lambda ref, cwd: [sys.executable, "-c", child])
        terminal = rt.open_terminal(session["id"])
        try:
            wait_until(lambda: "PROFILE=blue" in terminal.read_since(0)[1], 5)
        finally:
            terminal.close()
            wait_until(lambda: session["id"] not in rt._terminals)


@pytest.mark.parametrize("account", [None, "missing", "green"])
def test_named_succession_never_silently_uses_default(tmp_path, monkeypatch, account):
    first, pid, home = make_profiled(tmp_path, monkeypatch, "codex", "blue")
    home.mkdir(parents=True)
    (home.parent / "green").mkdir()
    rt = first.runtime
    rt.swarm.configure(pid, "lead")
    choose_successor(first, monkeypatch, account_ref=account)
    with TestClient(create_app(rt)):
        item = rt.send_message("named", "first", project_id=pid, wait=True)
        rt.swarm.capture(item["message"]["id"])
        assert rt.wait_idle(10)
        event = json.loads(first.adapters["claude"].requests[0].message)
        assert event["account_selection_required"] and "blue" not in event["instructions"]
        successor = rt.store.get_agent_by_name("successor")
        if account == "green":
            assert successor.account_ref == account
            assert first.adapters["codex"].requests[-1].model == "explicit"
            assert rt.store.get_session(item["session"]["id"]).state.value == "stopped"
        else:
            assert successor is None and len(first.adapters["codex"].requests) == 2
            assert rt.store.get_session(item["session"]["id"]).state.value == "idle"


def test_alias_cannot_silently_change_directory_after_restart(tmp_path, monkeypatch):
    first, pid, home = make_profiled(tmp_path, monkeypatch, "codex", "blue")
    home.mkdir(parents=True)
    with TestClient(create_app(first.runtime)):
        first.runtime.send_message("named", "bind", project_id=pid, wait=True)
    other = tmp_path / "other"
    (other / "codex" / "blue").mkdir(parents=True)
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(other))
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert not second.runtime.attach("named", project_id=pid)["supported"]
        item = second.runtime.send_message("named", "resume", project_id=pid, wait=True)
        assert item["message"]["delivery_state"] == "failed"
        assert len(second.runtime.store.list_processes()) == 1
