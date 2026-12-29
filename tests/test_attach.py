"""Interactive attach contracts."""

import base64
import json
import re
import shlex
import subprocess
import sys
from collections.abc import Iterator
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from hivelet import attach
from hivelet import store as store_module
from hivelet.adapters import AntigravityAdapter, ClaudeAdapter
from hivelet.attach import launch_interactive_terminal, resolve_attach_target, run_interactive_attach
from hivelet.models import Agent, Project, Session, utcnow
from hivelet.process_manager import ProcessManager, ProcessStatus
from hivelet.store import NotFoundError, Store

WINDOWS = pytest.mark.skipif(sys.platform != "win32", reason="requires Windows Job Objects")


@pytest.fixture
def world(tmp_path) -> Iterator[tuple[Store, Agent, Project, Session]]:
    repo = tmp_path / "sample repo"
    repo.mkdir()
    with Store(tmp_path / "demo.sqlite3") as store:
        project = store.create_project("demo", root_path=str(repo))
        agent = store.create_agent("demo-claude", "claude")
        session = store.get_or_create_durable_session(agent.id, project.id)
        session = store.set_provider_session_ref(session.id, "native-demo-1")
        yield store, agent, project, session


@pytest.mark.parametrize("lookup", ["agent_name", "agent_id", "session_id"])
def test_resolve_exact_attach_target(world, lookup):
    store, agent, project, session = world
    targets = {"agent_name": agent.name, "agent_id": agent.id, "session_id": session.id}
    executable = "C:/Provider Files/claude.exe"
    plan = resolve_attach_target(store, targets[lookup], adapters={"claude": ClaudeAdapter(executable)})
    expected = [executable, "--resume", session.provider_session_ref, "--name", "demo-claude"]
    quote = subprocess.list2cmdline if sys.platform == "win32" else shlex.join
    assert plan.to_dict() == {
        "supported": True,
        "command": expected,
        "command_str": quote(expected),
        "cwd": project.root_path,
        "launched": False,
        "note": plan.note,
        "session_id": session.id,
        "provider_session_ref": session.provider_session_ref,
        "agent_id": agent.id,
        "agent_name": agent.name,
        "provider": "claude",
        "active_turn_running": False,
    }


def test_project_scope_and_latest_durable_session(world, monkeypatch):
    store, agent, project, original = world
    monkeypatch.setattr(store_module, "utcnow", lambda: original.updated_at)
    other = store.create_project("another-demo", root_path=project.root_path)
    other_session = store.get_or_create_durable_session(agent.id, other.id)
    store.set_provider_session_ref(other_session.id, "native-demo-2")
    assert resolve_attach_target(store, agent.name).session_id == other_session.id
    assert resolve_attach_target(store, agent.id, project_id=project.id).session_id == original.id

    # The original is older by creation time, but has the latest update.
    monkeypatch.setattr(store_module, "utcnow", lambda: original.updated_at + timedelta(seconds=1))
    store.set_provider_session_ref(original.id, "native-demo-1")
    assert resolve_attach_target(store, agent.id).session_id == original.id
    store.create_agent(original.id, "codex")
    assert resolve_attach_target(store, original.id, project_id=other.id).agent_id == agent.id


def test_unknown_target_raises(world):
    store, *_ = world
    with pytest.raises(NotFoundError, match="No agent or session"):
        resolve_attach_target(store, "absent-agent")


def test_missing_provider_session_ref_is_unsupported(world):
    store, _, project, _ = world
    agent = store.create_agent("fresh", "codex")
    session = store.get_or_create_durable_session(agent.id, project.id)
    plan = resolve_attach_target(store, agent.name, project_id=project.id)
    assert not plan.supported
    assert plan.provider_session_ref is None
    assert plan.command == []
    assert plan.session_id == session.id
    assert "first managed turn" in plan.note
    spawner = Mock()
    assert launch_interactive_terminal(plan, spawner=spawner)["launched"] is False
    spawner.assert_not_called()


def test_attach_without_session_is_read_only(world):
    store, _, project, _ = world
    agent = store.create_agent("fresh", "codex")
    plan = resolve_attach_target(store, agent.id, project_id=project.id)
    assert not plan.supported
    assert plan.session_id == ""
    assert store.list_sessions(agent_id=agent.id) == []
    assert "first managed turn" in plan.note


def test_missing_project_directory_is_unsupported(world, tmp_path):
    store, agent, _, _ = world
    project = store.create_project("missing", root_path=str(tmp_path / "missing"))
    session = store.get_or_create_durable_session(agent.id, project.id)
    store.set_provider_session_ref(session.id, "native-demo-2")
    plan = resolve_attach_target(store, session.id)
    assert not plan.supported
    assert str(tmp_path / "missing") == plan.cwd
    assert "working directory" in plan.note
    runner = Mock()
    with pytest.raises(RuntimeError, match="working directory"):
        run_interactive_attach(plan, runner=runner)
    runner.assert_not_called()


@pytest.mark.parametrize("provider, registry_key", [("agy", "antigravity"), ("antigravity", "agy")])
def test_antigravity_adapter_aliases(world, provider, registry_key):
    store, _, project, _ = world
    agent = store.create_agent("demo-alt", provider)
    session = store.get_or_create_durable_session(agent.id, project.id)
    store.set_provider_session_ref(session.id, "agy-demo-session")
    plan = resolve_attach_target(store, session.id, adapters={registry_key: AntigravityAdapter()})
    assert plan.supported
    assert plan.command == [AntigravityAdapter.executable_name, "--conversation", "agy-demo-session"]


def test_active_turn_blocks_attach_until_stopped(world):
    store, agent, _, session = world
    processes = Mock(spec=ProcessManager)
    processes.status.return_value = ProcessStatus(agent.id, session.id, "turn-demo", 12345, utcnow())
    plan = resolve_attach_target(store, agent.id, process_manager=processes)
    processes.status.assert_called_once_with(agent.id, session.id)
    assert plan.active_turn_running
    assert plan.supported

    runner, spawner = Mock(return_value=17), Mock()
    with pytest.raises(RuntimeError, match="managed turn is still running"):
        run_interactive_attach(plan, runner=runner)
    assert launch_interactive_terminal(plan, spawner=spawner)["launched"] is False
    runner.assert_not_called()
    spawner.assert_not_called()

    stop = Mock(side_effect=RuntimeError("stop failed"))
    with pytest.raises(RuntimeError, match="stop failed"):
        run_interactive_attach(plan, stop_active_callback=stop, runner=runner)
    runner.assert_not_called()

    def stop_active_turn():
        assert not runner.called
        processes.stop(agent.id, session.id)

    assert run_interactive_attach(plan, stop_active_callback=stop_active_turn, runner=runner) == 17
    processes.stop.assert_called_once_with(agent.id, session.id)
    runner.assert_called_once_with(plan.command, cwd=plan.cwd)


def test_dry_run_never_looks_up_or_spawns_terminal(world, monkeypatch):
    store, agent, *_ = world
    plan = resolve_attach_target(store, agent.id)
    lookup, spawn = Mock(), Mock()
    monkeypatch.setattr(attach, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(attach.shutil, "which", lookup)
    result = launch_interactive_terminal(plan, dry_run=True, spawner=spawn)
    assert result["supported"] is True
    assert result["launched"] is False
    assert result["command"] == plan.command
    assert "Dry run" in result["note"]
    lookup.assert_not_called()
    spawn.assert_not_called()


def test_windows_terminal_receives_exact_argv(world, monkeypatch):
    store, agent, *_ = world
    path = "C:/Windows Apps/wt.exe"
    lookup, spawn = Mock(return_value=path), Mock()
    monkeypatch.setattr(attach, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(attach.shutil, "which", lookup)
    plan = resolve_attach_target(store, agent.id, adapters={"claude": ClaudeAdapter("C:/Provider Files/claude.exe")})

    result = launch_interactive_terminal(plan, spawner=spawn)
    assert result["launched"] is True
    assert result["command_str"] == subprocess.list2cmdline(plan.command)
    lookup.assert_called_once_with("wt.exe")
    spawn.assert_called_once_with([path, "-d", plan.cwd, "--", *plan.command], cwd=plan.cwd)


@WINDOWS
def test_powershell_fallback_preserves_literal_argv(world, monkeypatch):
    store, agent, _, session = world
    store.set_provider_session_ref(session.id, 'native-"id"&$example')
    executable = "C:/Provider\u2019s Files/claude.exe"
    plan = resolve_attach_target(store, agent.id, adapters={"claude": ClaudeAdapter(executable)})
    monkeypatch.setattr(attach.shutil, "which", lambda _: None)
    spawn = Mock()
    assert launch_interactive_terminal(plan, spawner=spawn)["launched"] is True
    argv, = spawn.call_args.args
    assert spawn.call_args.kwargs == {"cwd": plan.cwd, "creationflags": subprocess.CREATE_NEW_CONSOLE}
    assert argv[:5] == ["powershell.exe", "-NoLogo", "-NoProfile", "-NoExit", "-EncodedCommand"]
    script = base64.b64decode(argv[5]).decode("utf-16-le")
    payload = re.search(r"FromBase64String\('([^']+)'\)", script)
    assert payload is not None
    assert json.loads(base64.b64decode(payload[1])) == [plan.command[0], subprocess.list2cmdline(plan.command[1:])]
