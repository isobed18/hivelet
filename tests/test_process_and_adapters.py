"""Windows lifecycle tests and offline provider/steering contracts."""

from concurrent.futures import Future
from dataclasses import dataclass, replace
import errno
import io
import json
import os
import subprocess
import sys
from threading import Condition, Timer
from time import monotonic, sleep
from types import SimpleNamespace
from uuid import UUID

import pytest

from hivelet.adapters import (
    AntigravityAdapter, ClaudeAdapter, CodexAdapter, ProviderProtocolError, TurnRequest,
)
from platforms import assert_pids_dead
from hivelet.process_manager import ProcessManager, ProcessOutput, SessionBusyError, end_orphan
from hivelet.steering import SessionIdentityError, SessionSteeringCoordinator


WINDOWS = pytest.mark.skipif(os.name != "nt", reason="requires Windows subprocesses and Job Objects")
PROVIDERS = [ClaudeAdapter, CodexAdapter, AntigravityAdapter]
PROVIDER_ID = "3d68f001-0000-4000-8000-000000000001"
OTHER_ID = "3d68f001-0000-4000-8000-000000000002"
MESSAGE = "  --resume literal text\r\nnext line λ\n\n"


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_plain_text_exit_preserves_limit_signal(adapter_type):
    adapter = adapter_type()
    result = adapter.parse_result(request("turn"), stdout="usage limit reached", stderr="429", returncode=7)
    assert not result.succeeded and result.returncode == 7
    assert "429" in result.stderr and "usage limit reached" in result.stderr
    long = adapter.parse_result(request("turn"), stdout="error", stderr="x" * 4000, returncode=7)
    assert len(long.stderr) == 2000
    with pytest.raises(ProviderProtocolError):
        adapter.parse_result(request("turn"), stdout="error", stderr="", returncode=0)


@pytest.mark.parametrize(("adapter", "event"), [
    (CodexAdapter(), {"type": "turn.failed", "error": {"message": "quota exceeded"}}),
    (AntigravityAdapter(), {"event": "error", "message": "quota exceeded"}),
])
def test_stream_failure_preserves_limit_signal(adapter, event):
    result = adapter.parse_result(request("turn"), stdout=json.dumps(event), stderr="", returncode=0)
    assert not result.succeeded and "quota exceeded" in result.stderr


def wait_for_file(path):
    deadline = monotonic() + 10
    while not path.exists() and monotonic() < deadline:
        sleep(0.01)
    assert path.exists(), "Python subprocess tree did not start"


TREE = """
import os, pathlib, subprocess, sys, time
child = subprocess.Popen(
    [sys.executable, '-c', 'import time; time.sleep(60)'],
    stdin=subprocess.DEVNULL, stdout=sys.stdout, stderr=sys.stderr,
    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
)
ready = pathlib.Path(sys.argv[1])
staged = ready.with_suffix('.staged')
staged.write_text(f'{os.getpid()} {child.pid}', encoding='ascii')
staged.replace(ready)
if sys.argv[2] == 'wait':
    time.sleep(60)
"""


@pytest.mark.parametrize("action", ["stop", "interrupt", "natural_exit",
                                    pytest.param("taskkill_fallback", marks=WINDOWS)])
def test_headless_process_tree_cleanup(tmp_path, monkeypatch, action):
    real_popen = subprocess.Popen
    calls = []

    def record_popen(*args, **kwargs):
        calls.append(kwargs.copy())
        return real_popen(*args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", record_popen)
    ready = tmp_path / "tree.ready"
    wait_mode = "exit" if action == "natural_exit" else "wait"
    with ProcessManager() as manager:
        running = manager.start(
            "agent", "session", "turn", [sys.executable, "-c", TREE, str(ready), wait_mode],
            cwd=str(tmp_path), stdin=b"",
        )
        wait_for_file(ready)
        pids = {running.status.pid, *map(int, ready.read_text(encoding="ascii").split())}
        assert len(pids) >= 2
        if os.name == "nt":
            assert calls[0]["creationflags"] & subprocess.CREATE_NO_WINDOW
        else:
            assert calls[0]["start_new_session"]
        assert calls[0]["shell"] is False
        assert all(calls[0][stream] == subprocess.PIPE for stream in ("stdin", "stdout", "stderr"))
        if wait_mode == "wait":
            assert manager.status("agent", "session") == running.status
            assert not manager.interrupt_turn("agent", "session", "stale-turn")
        if action == "interrupt":
            assert manager.interrupt_turn("agent", "session", "turn")
        elif action == "stop":
            assert manager.stop("agent", "session")
        elif action == "taskkill_fallback":
            native_terminate = manager._jobs.api.TerminateJobObject
            with monkeypatch.context() as patch:
                patch.setattr(manager._jobs.api, "TerminateJobObject", lambda *_: False)
                assert manager.stop("agent", "session")
            assert manager._jobs.api.TerminateJobObject is native_terminate
            assert calls[1]["creationflags"] & subprocess.CREATE_NO_WINDOW
        output = running.result(10)
        assert output.interrupted is (wait_mode == "wait")
        assert manager.status("agent", "session") is None
        assert_pids_dead(pids)


def test_duplicate_launch_is_rejected_until_tree_is_reaped(tmp_path):
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    with ProcessManager() as manager:
        first = manager.start("agent", "session", "first", command, cwd=str(tmp_path), stdin=b"")
        with pytest.raises(SessionBusyError):
            manager.start("agent", "session", "duplicate", command, cwd=str(tmp_path), stdin=b"")
        assert manager.status("agent", "session") == first.status
        assert manager.stop("agent", "session")
        next_turn = manager.start(
            "agent", "session", "next", [sys.executable, "-c", "print(input())"],
            cwd=str(tmp_path), stdin=b"same session\n",
        )
        output = next_turn.result(10)
        assert output.returncode == 0
        assert output.stdout.splitlines() == ["same session"]


@WINDOWS
def test_job_close_kills_tree_when_supervisor_exits_abruptly(tmp_path):
    supervisor = """
import os, pathlib, sys, time
from hivelet.process_manager import ProcessManager

manager = ProcessManager()
ready = pathlib.Path(sys.argv[2])
turn = manager.start('agent', 'session', 'turn', [sys.executable, '-c', sys.argv[1],
                     str(ready), 'wait'], cwd=str(ready.parent), stdin=b'')
deadline = time.monotonic() + 40
while True:
    try:
        tree = ready.read_bytes()
        break
    except OSError:  # not written yet, or being renamed right now
        if time.monotonic() > deadline:
            raise
        time.sleep(0.01)
os.write(1, str(turn.status.pid).encode('ascii') + b' ' + tree)
os._exit(0)
"""
    run = subprocess.run(
        [sys.executable, "-c", supervisor, TREE, str(tmp_path / "tree.ready")],
        capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW, timeout=60,
    )
    assert run.returncode == 0, run.stderr.decode(errors="replace")
    pids = set(map(int, run.stdout.split()))
    assert len(pids) >= 2
    assert_pids_dead(pids, timeout=5)


@pytest.mark.skipif(os.name == "nt", reason="A Windows Job Object already ends the tree")
def test_next_start_ends_a_turn_left_by_a_killed_server(tmp_path):
    ready = tmp_path / "tree.ready"
    command = [sys.executable, "-c", TREE, str(ready), "wait"]
    orphan = subprocess.Popen(command, start_new_session=True, stdout=subprocess.DEVNULL)
    wait_for_file(ready)
    pids = {orphan.pid, *map(int, ready.read_text(encoding="ascii").split())}
    assert not end_orphan(orphan.pid, [sys.executable, "-c", "something else"])  # a reused PID
    assert orphan.poll() is None
    Timer(0.1, orphan.wait).start()  # in real use init collects it
    assert end_orphan(orphan.pid, command)
    assert_pids_dead(pids)
    assert not end_orphan(orphan.pid, command)


@WINDOWS
def test_failed_job_assignment_never_runs_unsupervised_provider(tmp_path, monkeypatch):
    captured = []

    def reject_job(job, process):
        captured.append(process.pid)
        raise OSError("simulated job assignment failure")

    with ProcessManager() as manager:
        monkeypatch.setattr(manager._jobs, "assign", reject_job)
        ready = tmp_path / "should-not-exist"
        with pytest.raises(OSError, match="simulated job assignment failure"):
            manager.start(
                "agent", "session", "turn", [sys.executable, "-c", TREE, str(ready), "wait"],
                cwd=str(tmp_path), stdin=b"",
            )
        assert captured and not ready.exists()
        assert_pids_dead(captured)
        assert manager.status("agent", "session") is None


def request(turn_id, message=MESSAGE, provider_session_id=None, model=None, session_id="session"):
    return TurnRequest("agent", session_id, turn_id, os.getcwd(), message, provider_session_id, model)


def json_lines(*events):
    return "\n".join(map(json.dumps, events)) + "\n"


def provider_output(adapter, provider_id, response="  reply\r\n"):
    if isinstance(adapter, ClaudeAdapter):
        return json.dumps({"type": "result", "session_id": provider_id, "result": response})
    if isinstance(adapter, CodexAdapter):
        return json_lines(
            {"type": "thread.started", "thread_id": provider_id},
            {"type": "item.completed", "item": {"type": "reasoning", "text": "skip"}},
            {"type": "item.completed", "item": {"type": "agent_message", "text": response}},
            {"type": "turn.completed"},
        )
    return json_lines(
        {"event": "init", "conversation_id": provider_id},
        {"event": "result", "result": {
            "conversation_id": provider_id, "response": response, "status": "SUCCESS",
        }},
    )


@dataclass
class FakeLaunch:
    command: list[str]
    stdin: bytes
    done: Future[ProcessOutput]

    def result(self):
        return self.done.result(10)


class FakeProcesses:
    def __init__(self):
        self.changed = Condition()
        self.active = {}
        self.launches = {}
        self.events = []

    def start(self, agent_id, session_id, turn_id, command, *, cwd, stdin):
        with self.changed:
            assert (agent_id, session_id) not in self.active
            self.active[agent_id, session_id] = turn_id
            launch = FakeLaunch(command, stdin, Future())
            self.launches[turn_id] = launch
            self.events.append(("start", turn_id))
            self.changed.notify_all()
            return launch

    def wait_for(self, turn_id):
        with self.changed:
            assert self.changed.wait_for(lambda: turn_id in self.launches, timeout=10)
            return self.launches[turn_id]

    def finish(self, turn_id, stdout, *, returncode=0):
        with self.changed:
            assert self.active.pop(("agent", "session")) == turn_id
            self.launches[turn_id].done.set_result(ProcessOutput(returncode, stdout, "", False))

    def interrupt_turn(self, agent_id, session_id, turn_id):
        with self.changed:
            if self.active.get((agent_id, session_id)) != turn_id:
                return False
            del self.active[agent_id, session_id]
            self.events.append(("interrupt", turn_id))
            self.launches[turn_id].done.set_result(ProcessOutput(1, "partial output", "", True))
            return True


def assert_input(adapter, launch, expected):
    if isinstance(adapter, AntigravityAdapter):
        assert json.loads(launch.stdin) == {"event": "user", "message": {"content": expected}}
    else:
        assert launch.stdin == expected.encode("utf-8")
    assert expected not in launch.command


def assert_resume(adapter, launch, provider_id):
    if isinstance(adapter, ClaudeAdapter):
        assert launch.command[1:6] == ["-p", "--output-format", "json", "--resume", provider_id]
        assert "--session-id" not in launch.command
    elif isinstance(adapter, CodexAdapter):
        assert launch.command[1:5] == ["exec", "resume", provider_id, "--json"]
        assert launch.command[-1] == "-"
    else:
        assert launch.command[1:7] == [
            "--input-format", "stream-json", "--output-format", "stream-json", "--conversation", provider_id,
        ]


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_provider_multi_turn_exact_session_and_interactive_attach(adapter_type):
    adapter = adapter_type(r"C:\path with spaces\provider.exe")
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    first = coordinator.submit(adapter, request("first", model="chosen-model"))
    launch = processes.wait_for("first")
    assert_input(adapter, launch, MESSAGE)
    assert launch.command[0] == adapter.executable
    assert launch.command[launch.command.index("--model") + 1] == "chosen-model"
    provider_id = PROVIDER_ID
    if isinstance(adapter, ClaudeAdapter):
        provider_id = launch.command[launch.command.index("--session-id") + 1]
        assert UUID(provider_id).version == 4
    elif isinstance(adapter, CodexAdapter):
        assert launch.command[1:3] == ["exec", "--json"]
    else:
        assert "--conversation" not in launch.command
    processes.finish("first", provider_output(adapter, provider_id))
    assert first.result(10).provider_session_id == provider_id
    assert first.result().response == "  reply\r\n"

    second = coordinator.submit(adapter, request("second", "exact follow-up \n"))
    resume = processes.wait_for("second")
    assert_resume(adapter, resume, provider_id)
    assert_input(adapter, resume, "exact follow-up \n")
    assert resume.command[resume.command.index("--model") + 1] == "chosen-model"
    processes.finish("second", provider_output(adapter, provider_id))
    assert second.result(10).provider_session_id == provider_id
    assert second.result().succeeded
    assert "--model" not in adapter.build_command(request("native-model", provider_session_id=provider_id))

    attach = {ClaudeAdapter: "--resume", CodexAdapter: "resume", AntigravityAdapter: "--conversation"}
    assert adapter.capabilities.supports_interactive_cli_attach
    assert adapter.build_interactive_attach_command(provider_id, os.getcwd()) == [
        adapter.executable, attach[adapter_type], provider_id,
    ]


@pytest.mark.parametrize(("adapter_type", "flag", "value"), [
    (ClaudeAdapter, "--permission-mode", "acceptEdits"),
    (CodexAdapter, "--sandbox", "workspace-write"),
])
@pytest.mark.parametrize("native_id", [None, PROVIDER_ID])
def test_native_workspace_edit_permissions_are_opt_in(adapter_type, flag, value, native_id):
    adapter = adapter_type()
    turn = request("edit", provider_session_id=native_id, model="chosen")
    assert flag not in adapter.build_command(turn)
    argv = adapter.build_command(replace(turn, workspace_edits=True))
    assert argv[argv.index(flag) + 1] == value
    assert argv[argv.index("--model") + 1] == "chosen"
    if native_id:
        assert native_id in argv


@pytest.mark.parametrize(("adapter_type", "flags", "edit_flag"), [
    (ClaudeAdapter, ["--dangerously-skip-permissions"], "acceptEdits"),
    (CodexAdapter, ["--dangerously-bypass-approvals-and-sandbox"], "workspace-write"),
    (AntigravityAdapter, ["--dangerously-skip-permissions"], None),
])
def test_full_access_uses_each_cli_bypass_flag_only_on_opt_in(adapter_type, flags, edit_flag):
    adapter = adapter_type()
    turn = request("go", provider_session_id=PROVIDER_ID, model="chosen")
    assert flags[-1] not in adapter.build_command(replace(turn, workspace_edits=True))
    argv = adapter.build_command(replace(turn, workspace_edits=True, full_access=True))
    start = argv.index(flags[0])
    assert argv[start:start + len(flags)] == flags
    assert edit_flag is None or edit_flag not in argv
    assert argv[argv.index("--model") + 1] == "chosen" and PROVIDER_ID in " ".join(argv)


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_busy_first_turn_queues_until_provider_id_is_confirmed(adapter_type):
    adapter = adapter_type()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    first = coordinator.submit(adapter, request("first"))
    launch = processes.wait_for("first")
    steering = coordinator.steer(adapter, request("steer"), interrupt=True)
    assert processes.events == [("start", "first")]
    provider_id = launch.command[-1] if isinstance(adapter, ClaudeAdapter) else PROVIDER_ID
    processes.finish("first", provider_output(adapter, provider_id))
    assert first.result(10).succeeded
    assert_resume(adapter, processes.wait_for("steer"), provider_id)
    processes.finish("steer", provider_output(adapter, provider_id))
    assert steering.result(10).steering_mode == "queued_next_turn"


@pytest.mark.parametrize("adapter_type", [ClaudeAdapter, CodexAdapter])
def test_interrupt_then_steer_prioritizes_resume_and_keeps_queued_turns(adapter_type):
    adapter = adapter_type()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    active = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID))
    processes.wait_for("active")
    queued = coordinator.steer(adapter, request("queued", "queued text"))
    urgent = coordinator.steer(adapter, request("urgent"), interrupt=True)

    assert active.result(10).interrupted
    launch = processes.wait_for("urgent")
    assert processes.events == [("start", "active"), ("interrupt", "active"), ("start", "urgent")]
    assert_resume(adapter, launch, PROVIDER_ID)
    assert_input(adapter, launch, MESSAGE)
    processes.finish("urgent", provider_output(adapter, PROVIDER_ID))
    assert urgent.result(10).steering_mode == "interrupt_and_resume"
    launch = processes.wait_for("queued")
    assert_resume(adapter, launch, PROVIDER_ID)
    assert_input(adapter, launch, "queued text")
    processes.finish("queued", provider_output(adapter, PROVIDER_ID))
    assert queued.result(10).steering_mode == "queued_next_turn"


def test_antigravity_queues_busy_interrupt_request_in_existing_session():
    adapter = AntigravityAdapter()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    current = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID))
    processes.wait_for("active")
    queued = coordinator.steer(adapter, request("queued"), interrupt=True)
    assert processes.events == [("start", "active")]
    processes.finish("active", provider_output(adapter, PROVIDER_ID))
    assert current.result(10).succeeded
    launch = processes.wait_for("queued")
    assert_resume(adapter, launch, PROVIDER_ID)
    assert_input(adapter, launch, MESSAGE)
    processes.finish("queued", provider_output(adapter, PROVIDER_ID))
    assert queued.result(10).steering_mode == "queued_next_turn"


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_resume_rejects_a_different_reported_session(adapter_type):
    adapter = adapter_type()
    with pytest.raises(ProviderProtocolError, match="different session ID"):
        adapter.parse_result(
            request("turn", provider_session_id=PROVIDER_ID),
            stdout=provider_output(adapter, OTHER_ID), stderr="", returncode=0,
        )


def test_failed_first_turn_never_restarts_as_a_fresh_session():
    processes = FakeProcesses()
    adapter = CodexAdapter()
    coordinator = SessionSteeringCoordinator(processes)
    with pytest.raises(SessionIdentityError):
        coordinator.steer(adapter, request("unknown"))
    initial = coordinator.submit(adapter, request("initial"))
    processes.wait_for("initial")
    queued = coordinator.steer(adapter, request("queued"), interrupt=True)
    processes.finish("initial", "", returncode=1)
    assert not initial.result(10).succeeded
    with pytest.raises(SessionIdentityError):
        queued.result(10)
    with pytest.raises(SessionIdentityError):
        coordinator.submit(adapter, request("retry")).result(10)
    assert processes.events == [("start", "initial")]

    resumed = coordinator.submit(adapter, request("resume", provider_session_id=PROVIDER_ID))
    assert_resume(adapter, processes.wait_for("resume"), PROVIDER_ID)
    with pytest.raises(SessionIdentityError, match="another Hivelet session"):
        coordinator.submit(adapter, request("alias", provider_session_id=PROVIDER_ID, session_id="alias"))
    processes.finish("resume", provider_output(adapter, PROVIDER_ID))
    assert resumed.result(10).succeeded


@pytest.mark.parametrize(("adapter_type", "options"), [
    (ClaudeAdapter, ["--effort", "high"]),
    (CodexAdapter, ["-c", 'model_reasoning_effort="high"']),
    (AntigravityAdapter, ["--effort", "high"]),
])
def test_effort_and_model_are_exact_on_create_resume_and_queued_override(adapter_type, options):
    adapter = adapter_type()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    first = replace(request("first", model="chosen"), reasoning_effort="high")
    initial = coordinator.submit(adapter, first)
    launched = processes.wait_for("first")
    model_index = launched.command.index("--model")
    assert launched.command[model_index:model_index + 4] == ["--model", "chosen", *options]
    provider_id = launched.command[model_index - 1] if adapter_type is ClaudeAdapter else PROVIDER_ID
    override = coordinator.steer(adapter, replace(request("override", model="other"), reasoning_effort="low"))
    queued = coordinator.submit(adapter, request("queued"))
    processes.finish("first", provider_output(adapter, provider_id))
    assert initial.result(10).succeeded
    changed = processes.wait_for("override")
    assert_resume(adapter, changed, provider_id)
    assert "other" in changed.command and options[1].replace("high", "low") in changed.command
    processes.finish("override", "", returncode=1)
    assert not override.result(10).succeeded
    resumed = processes.wait_for("queued")
    assert_resume(adapter, resumed, provider_id)
    index = resumed.command.index("--model")
    assert resumed.command[index:index + 4] == ["--model", "chosen", *options]
    assert_input(adapter, resumed, MESSAGE)
    processes.finish("queued", provider_output(adapter, provider_id))
    assert queued.result(10).succeeded
    assert processes.events == [("start", name) for name in ("first", "override", "queued")]


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_invalid_settings_never_interrupt_or_launch(adapter_type):
    adapter = adapter_type()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    active = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID))
    processes.wait_for("active")
    invalid = [request("bad", model=m) for m in ("", "  ", "--last", "model\x00", "name\n")]
    invalid.append(replace(request("bad"), reasoning_effort='high"\nother="setting'))
    if adapter_type is AntigravityAdapter:
        invalid.append(replace(request("bad"), reasoning_effort="ultra"))
    for bad in invalid:
        with pytest.raises(ValueError):
            adapter.build_command(bad)
        with pytest.raises(ValueError):
            coordinator.steer(adapter, bad, interrupt=True)
    assert processes.events == [("start", "active")]
    processes.finish("active", provider_output(adapter, PROVIDER_ID))
    assert active.result(10).succeeded


def test_new_claude_session_must_echo_requested_uuid_before_queue_can_resume():
    processes = FakeProcesses()
    adapter = ClaudeAdapter()
    coordinator = SessionSteeringCoordinator(processes)
    first = coordinator.submit(adapter, request("first"))
    launch = processes.wait_for("first")
    assert launch.command[-1] != OTHER_ID
    queued = coordinator.steer(adapter, request("queued"), interrupt=True)
    assert queued.steering_mode == "queued_next_turn"
    processes.finish("first", provider_output(adapter, OTHER_ID))
    with pytest.raises(ProviderProtocolError, match="different session ID"):
        first.result(10)
    with pytest.raises(SessionIdentityError):
        queued.result(10)
    assert processes.events == [("start", "first")]


def test_failed_first_claude_launch_does_not_expose_generated_id_as_resumable():
    processes = FakeProcesses()
    adapter = ClaudeAdapter()
    coordinator = SessionSteeringCoordinator(processes)
    first = coordinator.submit(adapter, request("first"))
    processes.wait_for("first")
    processes.finish("first", "", returncode=1)
    assert first.result(10).provider_session_id is None
    with pytest.raises(SessionIdentityError):
        coordinator.submit(adapter, request("next")).result(10)
    assert processes.events == [("start", "first")]


@pytest.mark.parametrize("adapter_type", PROVIDERS)
def test_reported_model_mismatch_fails_without_replaying_or_rebinding(adapter_type):
    adapter = adapter_type()
    processes = FakeProcesses()
    coordinator = SessionSteeringCoordinator(processes)
    active = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID, model="chosen"))
    processes.wait_for("active")
    lines = provider_output(adapter, PROVIDER_ID).splitlines()
    lines[0] = json.dumps({**json.loads(lines[0]), "model": "substitute"})
    processes.finish("active", "\n".join(lines))
    with pytest.raises(ProviderProtocolError, match="different model"):
        active.result(10)
    assert processes.events == [("start", "active")]
    next_turn = coordinator.submit(adapter, request("next"))
    launch = processes.wait_for("next")
    assert_resume(adapter, launch, PROVIDER_ID)
    assert "chosen" in launch.command
    processes.finish("next", provider_output(adapter, PROVIDER_ID))
    assert next_turn.result(10).succeeded


@pytest.mark.parametrize(("adapter_type", "stdout"), [
    (ClaudeAdapter, json_lines({"type": "system", "session_id": PROVIDER_ID})),
    (CodexAdapter, json_lines({"type": "thread.started", "thread_id": PROVIDER_ID}, {"type": "turn.completed"})),
    (AntigravityAdapter, json_lines({"event": "result", "result": {
        "conversation_id": PROVIDER_ID, "status": "SUCCESS",
    }})),
    (AntigravityAdapter, json_lines({"event": "init", "conversation_id": OTHER_ID})
     + provider_output(AntigravityAdapter(), PROVIDER_ID)),
])
def test_incomplete_or_conflicting_success_is_not_an_answer(adapter_type, stdout):
    with pytest.raises(ProviderProtocolError):
        adapter_type().parse_result(request("turn"), stdout=stdout, stderr="", returncode=0)


@pytest.mark.parametrize(("adapter_type", "stdout"), [
    (ClaudeAdapter, json_lines({"type": "result", "subtype": "error_max_turns", "session_id": PROVIDER_ID})),
    (CodexAdapter, json_lines({"type": "error"}) + provider_output(CodexAdapter(), PROVIDER_ID)),
    (AntigravityAdapter, json_lines({"event": "error"}) + provider_output(AntigravityAdapter(), PROVIDER_ID)),
])
def test_provider_failure_with_zero_exit_is_not_an_answer(adapter_type, stdout):
    result = adapter_type().parse_result(request("turn"), stdout=stdout, stderr="", returncode=0)
    assert result.provider_error and not result.succeeded


def test_antigravity_distinguishes_native_crashes_from_protocol_errors():
    adapter = AntigravityAdapter()
    resumed = request("turn", provider_session_id=PROVIDER_ID)
    crash = adapter.parse_result(resumed, stdout="", stderr="", returncode=0xC0000005)
    assert not crash.provider_error and not crash.succeeded
    assert crash.provider_session_id == PROVIDER_ID
    rejected = adapter.parse_result(resumed, stdout=json_lines({"event": "error"}), stderr="", returncode=0)
    assert rejected.provider_error and not rejected.succeeded


def test_lost_interrupt_race_queues_once_instead_of_claiming_an_interrupt(monkeypatch):
    processes = FakeProcesses()
    adapter = CodexAdapter()
    coordinator = SessionSteeringCoordinator(processes)
    active = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID))
    processes.wait_for("active")
    monkeypatch.setattr(processes, "interrupt_turn", lambda *_: False)
    follow = coordinator.steer(adapter, request("follow"), interrupt=True)
    assert follow.steering_mode == "queued_next_turn"
    processes.finish("active", provider_output(adapter, PROVIDER_ID))
    assert active.result(10).succeeded
    assert_resume(adapter, processes.wait_for("follow"), PROVIDER_ID)
    processes.finish("follow", provider_output(adapter, PROVIDER_ID))
    assert follow.result(10).steering_mode == "queued_next_turn"
    assert processes.events == [("start", "active"), ("start", "follow")]


def test_failed_urgent_launch_releases_queue_without_retrying_or_switching_model(monkeypatch):
    processes = FakeProcesses()
    adapter = CodexAdapter()
    coordinator = SessionSteeringCoordinator(processes)
    active = coordinator.submit(adapter, request("active", provider_session_id=PROVIDER_ID, model="original"))
    processes.wait_for("active")
    queued = coordinator.steer(adapter, request("queued"))
    start = processes.start

    def fail_urgent(agent_id, session_id, turn_id, command, **kwargs):
        if turn_id == "urgent":
            assert "chosen" in command and PROVIDER_ID in command
            processes.events.append(("failed", turn_id))
            raise OSError("simulated launch failure")
        return start(agent_id, session_id, turn_id, command, **kwargs)

    monkeypatch.setattr(processes, "start", fail_urgent)
    urgent = coordinator.steer(adapter, request("urgent", model="chosen"), interrupt=True)
    assert active.result(10).interrupted
    with pytest.raises(OSError, match="simulated launch failure"):
        urgent.result(10)
    launch = processes.wait_for("queued")
    assert_resume(adapter, launch, PROVIDER_ID)
    assert "original" in launch.command
    processes.finish("queued", provider_output(adapter, PROVIDER_ID))
    assert queued.result(10).succeeded
    assert processes.events == [
        ("start", "active"), ("interrupt", "active"), ("failed", "urgent"), ("start", "queued"),
    ]


def test_prompt_pipe_closed_by_a_stopping_process_is_not_an_error():
    """Windows reports EINVAL while ``poll`` still says that the process runs."""
    class ClosedPipe(io.BytesIO):
        def write(self, data):
            raise OSError(errno.EINVAL, "Invalid argument")

    process = SimpleNamespace(stdin=ClosedPipe(), stdout=io.BytesIO(b"line\n"), stderr=io.BytesIO(b"err"),
                              poll=lambda: None)
    assert ProcessManager()._stream(process, None, b"prompt") == (b"line\n", b"err")
