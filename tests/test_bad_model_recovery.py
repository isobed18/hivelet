"""Offline tests for wrong-model recovery on first task (no manual reset when no work started)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from hivelet.adapters import AntigravityAdapter, ClaudeAdapter, CodexAdapter
from hivelet.models import DeliveryState
from hivelet.server import AgentSpec, HiveletRuntime

SCRIPT = r"""
import json, pathlib, sys
state_path = pathlib.Path(sys.argv[1])
state = json.loads(state_path.read_text(encoding="utf-8"))
call = state["calls"]
state["calls"] = call + 1
state["argvs"].append(sys.argv[2:])
plan = state["plan"][min(call, len(state["plan"]) - 1)]
state_path.write_text(json.dumps(state), encoding="utf-8")
if plan.get("stderr"):
    sys.stderr.write(plan["stderr"])
if plan.get("stdout"):
    sys.stdout.write(plan["stdout"])
sys.exit(plan.get("returncode", 0))
"""


def _wrap(adapter_cls, script: Path, state_file: Path):
    class Scripted(adapter_cls):
        def __init__(self):
            super().__init__(sys.executable)

        def prepare_launch(self, request):
            cmd, expected = super().prepare_launch(request)
            return [sys.executable, str(script), str(state_file), *cmd[1:]], expected

    return Scripted()


@pytest.mark.parametrize("provider,adapter_cls,bad_plan,ok_plan", [
    (
        "antigravity",
        AntigravityAdapter,
        {
            "returncode": 1,
            "stdout": json.dumps({
                "event": "result",
                "result": {
                    "conversation_id": "",
                    "status": "ERROR",
                    "response": "",
                    "error": 'invalid model selection (--model "bad-model-xyz" --effort ""): '
                             "model bad-model-xyz is not recognized as a known model or custom model in settings",
                },
            }) + "\n",
        },
        {
            "returncode": 0,
            "stdout": json.dumps({
                "event": "result",
                "result": {"conversation_id": "conv-good-1", "status": "SUCCESS", "response": "OK"},
            }) + "\n",
        },
    ),
    (
        "claude",
        ClaudeAdapter,
        {
            "returncode": 1,
            "stdout": json.dumps({
                "type": "result",
                "subtype": "error_during_execution",
                "is_error": True,
                "result": "There's an issue with the selected model (bad-model-xyz). "
                          "It may not exist or you may not have access to it.",
            }),
        },
        {
            "returncode": 0,
            "stdout": json.dumps({
                "type": "result",
                "subtype": "success",
                "session_id": "11111111-1111-4111-8111-111111111111",
                "result": "OK",
            }),
        },
    ),
    (
        "codex",
        CodexAdapter,
        {
            "returncode": 1,
            "stdout": json.dumps({
                "type": "turn.failed",
                "error": {"message": "The model `bad-model-xyz` does not exist or you do not have access to it."},
            }) + "\n",
        },
        {
            "returncode": 0,
            "stdout": "\n".join([
                json.dumps({"type": "thread.started", "thread_id": "thr-good-1"}),
                json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "OK"}}),
                json.dumps({"type": "turn.completed"}),
            ]) + "\n",
        },
    ),
])
def test_wrong_model_on_first_task_names_model_and_works_after_fix_without_reset(
    tmp_path: Path, monkeypatch, provider: str, adapter_cls, bad_plan: dict, ok_plan: dict,
):
    if provider == "claude":
        monkeypatch.setattr("hivelet.adapters.claude.uuid4", lambda: "11111111-1111-4111-8111-111111111111")
    script = tmp_path / "run.py"
    script.write_text(SCRIPT, encoding="utf-8")
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps({"calls": 0, "argvs": [], "plan": [bad_plan, ok_plan]}), encoding="utf-8")
    root = tmp_path / "repo"
    root.mkdir()

    rt = HiveletRuntime(
        db_path=tmp_path / "rd.db",
        data_dir=tmp_path / "data",
        adapters={provider: _wrap(adapter_cls, script, state_file)},
    )
    rt._wake_sweeper.set()
    try:
        proj = rt.create_project("demo", root_path=str(root))
        rt.upsert_agents(proj.id, [AgentSpec(name="Worker", provider=provider, model="bad-model-xyz")])

        first = rt.send_message("Worker", "hello", project_id=proj.id, wait=True)
        assert rt.wait_idle(10)
        assert first["message"]["delivery_state"] == "failed"
        error = first["message"]["error"] or ""
        assert "bad-model-xyz" in error
        assert "model" in error.lower()

        # No work started: session must NOT require a manual reset.
        overview_agent = next(a for a in rt.overview(proj.id, include_quotas=False)["agents"] if a["name"] == "Worker")
        assert overview_agent["needs_reset"] is False

        # Fix the model and send the next task directly without resetting the session.
        rt.upsert_agents(proj.id, [AgentSpec(name="Worker", provider=provider, model="good-model")])
        second = rt.send_message("Worker", "hello again", project_id=proj.id, wait=True)
        assert rt.wait_idle(10)
        assert second["message"]["delivery_state"] == "answered"
        assert second["reply"]["body"] == "OK"
    finally:
        rt.shutdown()


def test_uncertain_first_turn_failure_still_requires_manual_reset(tmp_path: Path):
    script = tmp_path / "run.py"
    script.write_text(SCRIPT, encoding="utf-8")
    state_file = tmp_path / "state.json"
    # Generic crash (NOT a rejected model): work may have started, so needs_reset must stay True.
    state_file.write_text(json.dumps({"calls": 0, "argvs": [], "plan": [
        {"returncode": 1, "stderr": "network timeout mid-turn"},
    ]}), encoding="utf-8")
    root = tmp_path / "repo"
    root.mkdir()

    rt = HiveletRuntime(
        db_path=tmp_path / "rd.db",
        data_dir=tmp_path / "data",
        adapters={"antigravity": _wrap(AntigravityAdapter, script, state_file)},
    )
    rt._wake_sweeper.set()
    try:
        proj = rt.create_project("demo", root_path=str(root))
        rt.upsert_agents(proj.id, [AgentSpec(name="Worker", provider="antigravity", model="gemini-4-neon-low")])
        first = rt.send_message("Worker", "hello", project_id=proj.id, wait=True)
        assert rt.wait_idle(10)
        assert first["message"]["delivery_state"] == DeliveryState.FAILED.value
        overview_agent = next(a for a in rt.overview(proj.id, include_quotas=False)["agents"] if a["name"] == "Worker")
        assert overview_agent["needs_reset"] is True
    finally:
        rt.shutdown()


def test_default_port_prefers_running_deck_in_hivelet_home_and_operator_report_wording(
    tmp_path: Path, monkeypatch, capsys,
):
    from hivelet import cli, decks

    home = tmp_path / "home"
    monkeypatch.setenv("HIVELET_HOME", str(home))
    monkeypatch.delenv("HIVELET_PORT", raising=False)
    monkeypatch.setattr(decks, "running_ports", lambda _: [18931])
    assert cli._default_port() == 18931

    monkeypatch.setattr(cli, "_send", lambda *a, **k: {"message": {"id": "msg_1", "recipient": "the operator"}})
    args = cli.build_parser().parse_args(["report", "operator", "--body", "Done", "--from", "Lead", "--project", "p1"])
    assert cli.cmd_mail(args) == 0
    out = capsys.readouterr().out
    assert "It is shown in the dashboard." in out
    assert "next turn" not in out


def test_quoted_model_errors_and_port_choice(monkeypatch: pytest.MonkeyPatch) -> None:
    from hivelet import cli
    def failed(stderr: str, response: str = "") -> SimpleNamespace:
        return SimpleNamespace(stderr=stderr, response=response, succeeded=False)

    adapter = CodexAdapter()
    assert adapter.invalid_model(failed("The 'gpt-x' model is not supported when using Codex"), "gpt-x")
    assert not adapter.invalid_model(failed("test_models.py: ValueError: invalid model"), "gpt-x")
    assert not adapter.invalid_model(failed("network error", "I fixed the invalid model gpt-x"), "gpt-x")

    monkeypatch.delenv("HIVELET_PORT", raising=False)
    for running, expected in (([18931], 18931), ([8791, 8790], 8790), ([], 8790)):
        monkeypatch.setattr(cli.decks, "running_ports", lambda home, ports=running: ports)
        assert cli._default_port() == expected
