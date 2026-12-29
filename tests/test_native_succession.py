"""Real Windows jobs, loopback checkpoint API and native adapters with synthetic provider CLIs."""

import json
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import uvicorn

from hivelet.adapters.antigravity import AntigravityAdapter
from hivelet.adapters.claude import ClaudeAdapter
from hivelet.adapters.codex import CodexAdapter
from hivelet.server import AgentSpec, create_app
from test_server_api import make_runtime, wait_until


@pytest.mark.parametrize("target,alias", [("antigravity", "default"), ("codex", "green"), ("antigravity", "green")])
def test_child_yields_to_orchestrator_and_successor_resumes(tmp_path, monkeypatch, target, alias):
    profiles = tmp_path / "profiles"
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(profiles))
    for directory in ("codex/blue", "claude/control", "codex/green", "antigravity/green"):
        (profiles / directory).mkdir(parents=True)
    rt = make_runtime(tmp_path).runtime
    rt.adapters.update(claude=ClaudeAdapter("claude"), codex=CodexAdapter("codex"),
                       antigravity=AntigravityAdapter("antigravity"))
    project = rt.store.create_project("demo", root_path=str(tmp_path))
    rt.upsert_agents(project.id, [
        AgentSpec(name="worker", provider="codex", account_ref="blue", model="initial"),
        AgentSpec(name="lead", provider="claude", account_ref="control", model="lead-model"),
    ])
    rt.swarm.configure(project.id, "lead")
    server = uvicorn.Server(uvicorn.Config(create_app(rt), log_config=None, access_log=False, ws="none"))
    start = rt.process_manager.start
    script = Path(__file__).parent / "fixtures" / "succession_cli.py"
    launches = []

    def launch(agent_id, session_id, turn_id, command, **options):
        # Replace only the executable. Keep adapter argv, stdin, parsing, binding and job control.
        launches.append(command)
        cmd = [sys.executable, "-I", str(script), port, target, alias, *command]
        return start(agent_id, session_id, turn_id, cmd, **options)

    monkeypatch.setattr(rt.process_manager, "start", launch)
    with socket.socket() as sock, ThreadPoolExecutor(max_workers=1) as pool:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
        serving = pool.submit(server.run, sockets=[sock])
        try:
            wait_until(lambda: server.started)
            task = "  verify Ω\nwithout rewriting\n"
            item = rt.send_message("worker", task, project_id=project.id, wait=True, wait_timeout=10)
            assert rt.wait_idle(10)
            assert item["reply"] and item["reply"]["body"] == "Yielded"
            mid = item["message"]["id"]
            checkpoint = "  λ — verified\n" + task
            assert rt.swarm.latest(mid)["body"] == checkpoint
            events = [m for m in rt.store.list_messages(thread_ref=mid)
                      if m.channel == "incident" and not m.in_reply_to]
            assert len(events) == 1 and json.loads(events[0].body)["task"] == task
            decision = json.loads(rt.store.get_message_by_key(f"reply:{events[0].id}").body)
            assert decision["provider"] == target and decision["account_ref"] == alias
            original = rt.store.get_session(item["session"]["id"])
            assert original.provider_session_ref == "thread-initial"
            successor = rt.store.get_agent_by_name("next")
            if target == "antigravity" and alias != "default":
                assert successor is None and original.state.value == "idle"
                assert [cmd[0] for cmd in launches] == ["codex", "claude"]
                return
            assert original.state.value == "stopped"
            assert (successor.provider, successor.account_ref, successor.model) == (target, alias, "requested")
            handoff = rt.store.get_message_by_key(f"replacement:{events[0].id}")
            assert handoff.thread_ref == mid and handoff.body == checkpoint + "\n  check the result  "
            assert rt.store.get_message_by_key(f"reply:{handoff.id}").body.endswith("the answer.]\n\n" + handoff.body)
            again = rt.send_message("next", "follow up", project_id=project.id, wait=True, wait_timeout=10)
            assert again["reply"]["body"] == "follow up"
            assert rt.wait_idle(10)
            calls = [cmd for cmd in launches if cmd[0] == target and "requested" in cmd]
            assert len(calls) == 2
            flag, ref = ("resume", "thread-requested") if target == "codex" else ("--conversation", "conversation-next")
            assert flag not in calls[0] and calls[1][calls[1].index(flag) + 1] == ref
            assert again["session"]["provider_session_ref"] == ref
        finally:
            server.should_exit = True
            serving.result(10)
