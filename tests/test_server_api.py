"""Offline API tests for the Hivelet localhost server, Slack surface and CLI.

Every provider turn runs a fake headless provider: a Python child launched through the real
``ProcessManager``. No provider CLI, network call or popup
window is involved. GitHub is a mocked ``gh``/``git`` command runner.
"""

from __future__ import annotations

import hashlib
import hmac
import io
import json
import sqlite3
import subprocess
import sys
import time
import tomllib
import warnings
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from hivelet.adapters.base import (
    BaseProviderAdapter,
    ProviderCapabilities,
    TurnRequest,
    TurnResult,
    json_object,
    session_argument,
)
from hivelet.cli import build_parser, format_overview, main
from hivelet.github_onboarding import CommandResult
from hivelet.models import DeliveryState, ProcessState, SessionState, TurnState
from hivelet.quota import (
    AntigravityQuotaProbe,
    ClaudeQuotaProbe,
    CodexQuotaProbe,
    ObservedLimitStore,
    ProviderQuotaRecord,
    QuotaService,
    QuotaStatus,
    format_iso_utc,
    utc_now,
)
from hivelet.server import HiveletRuntime, create_app
from hivelet.slack_surface import explicit_route
from hivelet.store import Store
from platforms import pid_alive

with warnings.catch_warnings():
    # The installed starlette warns at import time that its httpx transport is deprecated (not ours).
    warnings.filterwarnings("ignore", message="Using `httpx` with `starlette.testclient`")
    from fastapi.testclient import TestClient


REPO_ROOT = Path(__file__).resolve().parent.parent

FAKE_PROVIDER = r"""
import json, pathlib, sys, time, uuid
session_id, hold, mode = sys.argv[1], sys.argv[2], sys.argv[3]
data = sys.stdin.buffer.read().decode("utf-8")
if hold:
    gate = pathlib.Path(hold)
    deadline = time.monotonic() + 30
    while not gate.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
if mode == "fail":
    sys.stderr.write("simulated provider failure\n")
    sys.exit(3)
sys.stdout.write(json.dumps({"session_id": session_id or str(uuid.uuid4()), "result": "echo:" + data}))
"""


class FakeAdapter(BaseProviderAdapter):
    """Headless fake provider: echoes stdin, mints/resumes a session id, can be held or failed."""

    executable_name = "python"

    def __init__(self, provider: str, *, interrupt: bool = True) -> None:
        super().__init__(sys.executable)
        self.capabilities = ProviderCapabilities(
            provider=provider,
            supports_session_resume=True,
            supports_next_turn_queue=True,
            supports_mid_turn_interrupt_steer=interrupt,
            supports_native_auto_compaction=True,
            headless_windows=True,
            supports_interactive_cli_attach=True,
            notes="offline fake provider",
            reasoning_efforts=("low", "high") if provider != "antigravity" else (),
        )
        self.hold: Path | None = None
        self.fail_next = False
        self.requests: list[TurnRequest] = []

    def build_command(self, request: TurnRequest) -> list[str]:
        mode = "fail" if self.fail_next else "ok"
        self.fail_next = False
        self.requests.append(request)
        hold = str(self.hold) if self.hold else ""
        return [self.executable, "-c", FAKE_PROVIDER, request.provider_session_id or "", hold, mode]

    def build_interactive_attach_command(self, provider_session_id: str, cwd: str) -> list[str]:
        return [self.executable, "--resume", session_argument(provider_session_id)]

    def parse_result(self, request: TurnRequest, *, stdout: str, stderr: str, returncode: int) -> TurnResult:
        result = json_object(stdout) if stdout.strip() or returncode == 0 else {}
        return self.make_result(
            request,
            reported_id=result.get("session_id"),
            response=result.get("result", ""),
            stderr=stderr,
            returncode=returncode,
        )


class FakeGh:
    """Mocked ``gh``/``git`` runner with the ``CommandRunner`` signature."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, args, timeout_seconds=30.0, env=None) -> CommandResult:
        args = list(args)
        self.calls.append(args)
        if args[:3] == ["gh", "auth", "status"]:
            hosts = {
                "github.com": [{"active": True, "state": "success", "login": "octo-tester", "scopes": "repo, read:org"}]
            }
            return CommandResult(0, json.dumps({"hosts": hosts}), "")
        if args[:3] == ["gh", "repo", "list"]:
            repos = [
                {
                    "nameWithOwner": "acme/widget",
                    "isPrivate": True,
                    "defaultBranchRef": {"name": "main"},
                    "url": "https://github.com/acme/widget",
                    "description": "Widget service",
                }
            ]
            return CommandResult(0, json.dumps(repos), "")
        if args[:3] == ["gh", "repo", "clone"]:
            dest = Path(args[4])
            (dest / ".git").mkdir(parents=True)
            (dest / "pyproject.toml").write_text("[project]\nname = 'widget'\n", encoding="utf-8")
            (dest / "tests").mkdir()
            (dest / "tests" / "test_widget.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
            return CommandResult(0, "", "")
        if args[0] == "git" and "remote" in args:
            return CommandResult(0, "https://github.com/acme/widget.git\n", "")
        if args[0] == "git" and "rev-parse" in args:
            return CommandResult(0, "main\n", "")
        return CommandResult(1, "", f"unexpected command {args!r}")


def _no_agy(args, timeout_seconds=10.0, env=None):
    raise FileNotFoundError("agy not installed in tests")


def make_runtime(tmp_path: Path, *, db: Path | None = None) -> SimpleNamespace:
    adapters = {
        "claude": FakeAdapter("claude"),
        "codex": FakeAdapter("codex"),
        "antigravity": FakeAdapter("antigravity", interrupt=False),
    }
    observed = ObservedLimitStore()
    quota = QuotaService(
        observed_store=observed,
        probes={
            "claude": ClaudeQuotaProbe(observed_store=observed),
            "codex": CodexQuotaProbe(observed_store=observed),
            "antigravity": AntigravityQuotaProbe(observed_store=observed, command_runner=_no_agy),
        },
    )
    gh = FakeGh()
    runtime = HiveletRuntime(
        db_path=db or tmp_path / "hivelet.db",
        adapters=adapters,
        quota_collector=quota,
        github_runner=gh,
        quota_ttl_seconds=0,
    )
    return SimpleNamespace(runtime=runtime, adapters=adapters, observed=observed, gh=gh, tmp=tmp_path)


@pytest.fixture
def env(tmp_path):
    ctx = make_runtime(tmp_path)
    with TestClient(create_app(ctx.runtime)) as client:
        ctx.client = client
        yield ctx
    ctx.runtime.shutdown()


def wait_until(predicate, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def create_project(client: TestClient, root: Path, name: str = "demo") -> dict:
    root.mkdir(parents=True, exist_ok=True)
    r = client.post("/api/projects", json={"name": name, "root_path": str(root)})
    assert r.status_code == 201, r.text
    return r.json()["project"]


def create_team(client: TestClient, project_id: str) -> dict[str, dict]:
    agents = [
        # child listed before its parent: parent_name must resolve in a second pass
        {"name": "forge", "provider": "codex", "role": "Implementation", "parent_name": "atlas"},
        {"name": "atlas", "provider": "claude", "role": "Lead", "model": "lead-model"},
        {"name": "nova", "provider": "agy", "role": "Research", "parent_name": "atlas"},
    ]
    r = client.post(f"/api/projects/{project_id}/agents", json={"agents": agents})
    assert r.status_code == 200, r.text
    return {a["name"]: a for a in r.json()["agents"]}


@pytest.fixture
def team(env):
    project = create_project(env.client, env.tmp / "repo")
    agents = create_team(env.client, project["id"])
    return SimpleNamespace(project=project, agents=agents, root=env.tmp / "repo")


def send(client: TestClient, agent: str, project_id: str, body: str, **extra) -> dict:
    r = client.post(f"/api/agents/{agent}/messages", json={"project_id": project_id, "body": body, **extra})
    assert r.status_code == 200, r.text
    return r.json()


def last_incident(env) -> dict:
    """The latest orchestrator incident event. Completion receipts to the lead are plain-text notices."""
    return json.loads(next(r.message for r in reversed(env.adapters["claude"].requests) if r.message.startswith("{")))


def turn_state(env, turn_id: str) -> TurnState:
    return env.runtime.store.get_turn(turn_id).state


def hold_next_turns(env, provider: str) -> Path:
    gate = env.tmp / f"release-{uuid4().hex}"
    env.adapters[provider].hold = gate
    return gate


# ---------------------------------------------------------------------- health, static, overview


def test_health_and_static_dashboard(env):
    health = env.client.get("/health").json()
    assert health == {"status": "ok", "version": "0.1.0", "active_turns": 0}

    index = env.client.get("/")
    assert index.status_code == 200 and "text/html" in index.headers["content-type"]
    assert env.client.get("/app.js").status_code == 200
    assert env.client.get("/styles.css").status_code == 200
    assert index.headers["cache-control"] == "no-cache"
    assert env.client.get("/app.js?v=2").headers["cache-control"] == "no-cache"

    bare = TestClient(create_app(env.runtime, static_dir=env.tmp / "no-web"))  # no lifespan: shared runtime
    placeholder = bare.get("/")
    assert placeholder.status_code == 200 and "Hivelet" in placeholder.text


def test_overview_shape_and_separate_honest_quotas(env, team):
    data = env.client.get("/api/overview").json()
    assert set(data) == {"projects", "agents", "quotas", "handoffs", "results", "other_projects", "embedded_cli",
                         "workers", "orchestrator",
                         "full_access", "profile_capabilities"}
    assert [p["name"] for p in data["projects"]] == ["demo"]
    assert data["projects"][0]["agent_count"] == 3

    atlas = next(a for a in data["agents"] if a["name"] == "atlas")
    for key in (
        "id", "name", "provider", "model", "account_ref", "role", "parent_agent_id", "created_at", "status",
        "current_task", "session_id", "session_state", "provider_session_ref", "active_turn_id", "active_pid",
        "capabilities", "project_id",
    ):  # fmt: skip
        assert key in atlas
    assert atlas["status"] == "idle" and atlas["current_task"] == "" and atlas["model"] == "lead-model"
    assert atlas["session_state"] == "idle" and atlas["project_id"] == team.project["id"]
    assert atlas["capabilities"]["supports_mid_turn_interrupt_steer"] is True
    assert set(atlas["capabilities"]) >= {
        "provider", "supports_session_resume", "supports_next_turn_queue", "supports_mid_turn_interrupt_steer",
        "supports_native_auto_compaction", "headless_windows", "supports_interactive_cli_attach", "notes",
    }  # fmt: skip
    nova = next(a for a in data["agents"] if a["name"] == "nova")
    assert nova["provider"] == "antigravity"
    assert nova["capabilities"]["supports_mid_turn_interrupt_steer"] is False

    quotas = {q["provider"]: q for q in data["quotas"]}
    assert set(quotas) == {"claude", "codex", "antigravity"}
    assert len(data["quotas"]) == 3  # one entry per (provider, account): never blended
    for q in quotas.values():
        assert q["status"] == "unknown" and q["remaining_pct"] is None
        assert {"account_label", "resets_at", "reset_label", "observed_at", "source", "note"} <= set(q)

    now = utc_now()
    env.observed.record(
        ProviderQuotaRecord(
            provider="codex", account_label="default", status=QuotaStatus.LOW, remaining_pct=12,
            reset_at="2026-12-16T00:00:00Z", summary="observed limit warning", source="observed_cli_event",
            observed_at=format_iso_utc(now),
        )
    )  # fmt: skip
    env.observed.record(
        ProviderQuotaRecord(
            provider="claude", account_label="default", status=QuotaStatus.OK, remaining_pct=80, reset_at=None,
            summary="old observation", source="observed_cli_event",
            observed_at=format_iso_utc(now - timedelta(hours=2)),
        )
    )  # fmt: skip
    quotas = {q["provider"]: q for q in env.client.get("/api/overview").json()["quotas"]}
    assert quotas["codex"]["status"] == "low" and quotas["codex"]["remaining_pct"] == 12
    assert quotas["codex"]["resets_at"] == "2026-12-16T00:00:00Z"
    assert quotas["claude"]["status"] == "stale"
    assert quotas["antigravity"]["status"] == "unknown" and quotas["antigravity"]["remaining_pct"] is None


# ---------------------------------------------------------------------- projects & team hierarchy


def test_multi_provider_team_hierarchy_and_upsert(env, team):
    atlas, forge, nova = team.agents["atlas"], team.agents["forge"], team.agents["nova"]
    assert forge["parent_agent_id"] == atlas["id"] and nova["parent_agent_id"] == atlas["id"]
    assert atlas["parent_agent_id"] is None
    assert {a["provider"] for a in team.agents.values()} == {"claude", "codex", "antigravity"}
    assert all(a["session_id"] for a in team.agents.values())

    projects = env.client.get("/api/projects").json()["projects"]
    assert [p["id"] for p in projects] == [team.project["id"]]

    r = env.client.post(
        f"/api/projects/{team.project['id']}/agents",
        json={"agents": [{"name": "atlas", "provider": "claude", "role": "Lead+"}]},
    )
    updated = r.json()["agents"][0]
    assert updated["id"] == atlas["id"] and updated["role"] == "Lead+" and updated["model"] == "lead-model"
    assert updated["session_id"] == atlas["session_id"]  # upsert never churns the durable session

    bad_provider = {"agents": [{"name": "x", "provider": "nope"}]}
    assert env.client.post(f"/api/projects/{team.project['id']}/agents", json=bad_provider).status_code == 422
    bad_parent = {"agents": [{"name": "y", "provider": "claude", "parent_name": "ghost"}]}
    assert env.client.post(f"/api/projects/{team.project['id']}/agents", json=bad_parent).status_code == 422
    assert env.client.post("/api/projects", json={"name": "demo"}).status_code == 409
    assert (
        env.client.post(
            "/api/projects/prj_missing/agents", json={"agents": [{"name": "z", "provider": "claude"}]}
        ).status_code
        == 404
    )


# ---------------------------------------------------------------------- messages & durable sessions


def test_turns_reuse_durable_session_and_persist_provider_ref(env, team):
    pid = team.project["id"]
    body = "  --resume literal text\r\nnext line λ\n\n"
    first = send(env.client, "atlas", pid, body, wait=True)
    assert first["dispatched"] and not first["deduplicated"]
    session_id = first["session"]["id"]
    assert first["session"]["id"] == team.agents["atlas"]["session_id"]
    assert first["message"]["body"] == body
    assert first["message"]["delivery_state"] == "answered" and first["turn"]["state"] == "completed"
    assert first["message"]["reply_body"] == "echo:" + body  # provider got the exact, unmodified body
    ref = first["session"]["provider_session_ref"]
    assert ref

    second = send(env.client, team.agents["atlas"]["id"], pid, "second turn", wait=True, channel="cli", is_dm=False)
    assert second["session"]["id"] == session_id and second["session"]["provider_session_ref"] == ref
    requests = env.adapters["claude"].requests
    assert [r.provider_session_id for r in requests] == [None, ref]  # resumed the exact native session
    assert requests[0].model == "lead-model"
    turns = env.runtime.store.list_turns(session_id=session_id)
    assert [t.state for t in turns] == [TurnState.COMPLETED, TurnState.COMPLETED]
    procs = env.runtime.store.list_processes(session_id=session_id)
    assert [p.state for p in procs] == [ProcessState.EXITED, ProcessState.EXITED]
    assert turns[0].process_id == procs[0].id

    timeline = env.client.get("/api/messages", params={"project_id": pid, "agent_id": "atlas"}).json()["messages"]
    assert [m["body"] for m in timeline] == [body, "second turn"]  # replies folded into their message
    assert timeline[1]["reply_body"] == "echo:second turn" and timeline[1]["turn_state"] == "completed"
    assert env.client.get("/api/messages", params={"provider": "codex"}).json()["messages"] == []
    limited = env.client.get("/api/messages", params={"agent_id": "atlas", "limit": 1}).json()["messages"]
    assert [m["body"] for m in limited] == ["second turn"]

    overview = env.client.get("/api/overview", params={"project_id": pid}).json()
    atlas = next(a for a in overview["agents"] if a["name"] == "atlas")
    assert atlas["provider_session_ref"] == ref and atlas["current_task"] == "second turn"


def test_restart_resumes_persisted_provider_session(tmp_path):
    db = tmp_path / "hivelet.db"
    first = make_runtime(tmp_path, db=db)
    with TestClient(create_app(first.runtime)) as client:
        project = create_project(client, tmp_path / "repo")
        create_team(client, project["id"])
        ref = send(client, "atlas", project["id"], "before restart", wait=True)["session"]["provider_session_ref"]

    second = make_runtime(tmp_path, db=db)
    with TestClient(create_app(second.runtime)) as client:
        after = send(client, "atlas", project["id"], "after restart", wait=True)
    assert after["message"]["delivery_state"] == "answered"
    assert after["session"]["provider_session_ref"] == ref
    assert second.adapters["claude"].requests[0].provider_session_id == ref


def test_idempotent_retry_never_duplicates_a_turn(env, team):
    pid = team.project["id"]
    first = send(env.client, "atlas", pid, "do the thing", idempotency_key="ui_key_1", wait=True)
    retry = send(env.client, "atlas", pid, "do the thing", idempotency_key="ui_key_1", wait=True)
    assert retry["deduplicated"] is True and retry["dispatched"] is False
    assert retry["message"]["id"] == first["message"]["id"]
    assert retry["turn"]["id"] == first["turn"]["id"]
    assert len(env.runtime.store.list_turns(session_id=first["session"]["id"])) == 1
    assert len(env.adapters["claude"].requests) == 1

    conflict = env.client.post(
        "/api/agents/atlas/messages", json={"project_id": pid, "body": "different", "idempotency_key": "ui_key_1"}
    )
    assert conflict.status_code == 409


def test_turn_settings_survive_queue_restart_and_do_not_change_native_defaults(tmp_path):
    first = make_runtime(tmp_path)
    with TestClient(create_app(first.runtime)) as client:
        pid = create_project(client, tmp_path / "repo")["id"]
        create_team(client, pid)
        params = {"project_id": pid, "body": "review", "model_override": "chosen", "reasoning_effort": "high",
                  "idempotency_key": "review-1", "dispatch": False}
        url = "/api/agents/forge/messages"
        queued = client.post(url, json=params).json()
        assert queued["turn"]["reasoning_effort"] == "high"
        assert client.post(url, json=params).json()["deduplicated"]
        for change in [{"model_override": "different"}, {"reasoning_effort": "low"}]:
            assert client.post(url, json={**params, **change}).status_code == 409

    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)) as client:
        assert second.runtime.wait_idle(10)
        follow = send(client, "forge", pid, "next", wait=True)
        assert follow["message"]["delivery_state"] == "answered"
        initial, resumed = second.adapters["codex"].requests
        assert (initial.model, initial.reasoning_effort) == ("chosen", "high")
        assert (resumed.model, resumed.reasoning_effort) == (None, None)
        assert resumed.provider_session_id == follow["session"]["provider_session_ref"]


def test_old_turn_table_migrates_and_unconfirmed_launch_stays_blocked_after_restart(tmp_path):
    first = make_runtime(tmp_path)
    with TestClient(create_app(first.runtime)) as client:
        pid = create_project(client, tmp_path / "repo")["id"]
        create_team(client, pid)
        first.adapters["claude"].fail_next = True
        failed = send(client, "atlas", pid, "initial", wait=True)
        assert failed["message"]["delivery_state"] == "failed"
        queued = send(client, "atlas", pid, "pending", dispatch=False)
    with sqlite3.connect(tmp_path / "hivelet.db") as db:
        db.execute("ALTER TABLE turns DROP COLUMN reasoning_effort")
    db.close()
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert second.runtime.wait_idle(10)
        turn = second.runtime.store.get_turn(queued["turn"]["id"])
        assert turn.reasoning_effort is None and turn.state is TurnState.FAILED
        assert "provider session ID" in turn.error
        assert not second.runtime.store.list_processes(state=ProcessState.RUNNING)
        assert len(second.runtime.store.list_processes()) == 1


def test_explicit_recipient_wins_over_names_in_body(env, team):
    pid = team.project["id"]
    body = "codex and claude: ask @forge and atlas to check agy"
    result = send(env.client, "nova", pid, body, wait=True)
    assert result["message"]["recipient"] == "nova"
    assert result["session"]["id"] == team.agents["nova"]["session_id"]
    assert result["message"]["reply_body"] == "echo:" + body
    assert env.adapters["claude"].requests == [] and env.adapters["codex"].requests == []
    assert len(env.adapters["antigravity"].requests) == 1
    for other in ("atlas", "forge"):
        assert env.client.get("/api/messages", params={"agent_id": other}).json()["messages"] == []

    missing = env.client.post("/api/agents/ghost/messages", json={"project_id": pid, "body": "hi"})
    assert missing.status_code == 404
    empty = env.client.post("/api/agents/nova/messages", json={"project_id": pid, "body": "   "})
    assert empty.status_code == 422


def test_failed_turn_marks_message_not_session(env, team):
    pid = team.project["id"]
    first = send(env.client, "forge", pid, "establish", wait=True)
    ref = first["session"]["provider_session_ref"]
    env.adapters["codex"].fail_next = True
    failed = send(env.client, "forge", pid, "will fail", wait=True)
    assert failed["message"]["delivery_state"] == "failed" and "code 3" in failed["message"]["error"]
    assert failed["turn"]["state"] == "failed"
    assert failed["session"]["state"] == "idle" and failed["session"]["id"] == first["session"]["id"]
    assert failed["session"]["provider_session_ref"] == ref
    forge = next(a for a in env.client.get("/api/overview").json()["agents"] if a["name"] == "forge")
    assert forge["status"] == "failed"

    ok = send(env.client, "forge", pid, "recovers", wait=True)
    assert ok["session"]["id"] == first["session"]["id"] and ok["session"]["provider_session_ref"] == ref
    assert ok["message"]["delivery_state"] == "answered"
    assert env.adapters["codex"].requests[-1].provider_session_id == ref


def test_unconfirmed_first_turn_failure_never_silently_rotates(env, team):
    pid = team.project["id"]
    env.adapters["antigravity"].fail_next = True
    failed = send(env.client, "nova", pid, "first turn fails", wait=True)
    assert failed["message"]["delivery_state"] == "failed"

    # No native session was ever confirmed, so nothing may be silently re-minted behind the user's back.
    blocked = send(env.client, "nova", pid, "second try", wait=True)
    assert blocked["message"]["delivery_state"] == "failed"
    assert "provider session" in blocked["message"]["error"]
    assert blocked["session"]["id"] == failed["session"]["id"]

    reset = env.client.post("/api/agents/nova/session/reset", json={"project_id": pid, "reason": "retry"}).json()
    ok = send(env.client, "nova", pid, "after explicit reset", wait=True)
    assert ok["session"]["id"] == reset["session"]["id"] and ok["message"]["delivery_state"] == "answered"


# ---------------------------------------------------------------------- busy steering


def _start_busy_turn(env, agent: str, provider: str, pid: str) -> tuple[dict, dict, Path]:
    first = send(env.client, agent, pid, "establish session", wait=True)
    gate = hold_next_turns(env, provider)
    busy = send(env.client, agent, pid, "long running work")
    wait_until(lambda: turn_state(env, busy["turn"]["id"]) is TurnState.RUNNING)
    return first, busy, gate


def test_queued_next_turn_steering_keeps_same_session(env, team):
    pid = team.project["id"]
    first, busy, gate = _start_busy_turn(env, "atlas", "claude", pid)
    assert env.client.get("/health").json()["active_turns"] == 1
    overview_agent = next(a for a in env.client.get("/api/overview").json()["agents"] if a["name"] == "atlas")
    assert overview_agent["status"] == "active" and overview_agent["active_pid"]
    assert overview_agent["active_turn_id"] == busy["turn"]["id"]

    steer = send(env.client, "atlas", pid, "also check the tests", steering_mode="queued_next_turn")
    assert steer["steering_mode"] == "queued_next_turn" and steer["dispatched"]
    assert turn_state(env, steer["turn"]["id"]) is TurnState.QUEUED

    gate.write_text("go", encoding="utf-8")
    assert env.runtime.wait_idle(30)
    store = env.runtime.store
    t_busy, t_steer = store.get_turn(busy["turn"]["id"]), store.get_turn(steer["turn"]["id"])
    assert t_busy.state is TurnState.COMPLETED and t_steer.state is TurnState.COMPLETED
    assert t_busy.ended_at <= t_steer.started_at
    assert {t.session_id for t in (t_busy, t_steer)} == {first["session"]["id"]}
    ref = first["session"]["provider_session_ref"]
    assert store.get_session(first["session"]["id"]).provider_session_ref == ref
    assert [r.provider_session_id for r in env.adapters["claude"].requests][1:] == [ref, ref]


def test_explicit_cross_provider_handoff_returns_once_to_busy_agent(env, team):
    pid = team.project["id"]
    first, busy, gate = _start_busy_turn(env, "atlas", "claude", pid)
    context = {"channel": "agent", "thread_ref": "review"}
    outbound = send(env.client, "forge", pid, "inspect", sender="atlas", idempotency_key="review-out", wait=True,
                    **context)
    assert outbound["message"]["delivery_state"] == "answered"
    assert len(env.adapters["claude"].requests) == 2  # the receipt waits behind the running turn
    body = "  findings for atlas, mentioning nova\r\n"
    handoff = dict(context, sender="forge", idempotency_key="review-return")
    queued = send(env.client, "atlas", pid, body, **handoff)
    assert queued["steering_mode"] == "queued_next_turn"
    assert send(env.client, "atlas", pid, body, **handoff)["deduplicated"]
    routes = env.client.get("/api/overview", params={"project_id": pid}).json()["handoffs"]
    assert len(routes) == 2 and routes[0]["delivery_state"] == "queued"
    assert routes[0]["sender_id"] == routes[1]["recipient_id"]
    assert routes[0]["recipient_id"] == routes[1]["sender_id"]
    assert all("body" not in route for route in routes)
    assert turn_state(env, busy["turn"]["id"]) is TurnState.RUNNING
    gate.touch()
    assert env.runtime.wait_idle(10)
    assert turn_state(env, queued["turn"]["id"]) is TurnState.COMPLETED
    requests = env.adapters["claude"].requests
    assert len(requests) == 4 and requests[-1].message == body
    assert requests[2].message.startswith("Receipt: forge answered your handoff")
    assert requests[-1].provider_session_id == first["session"]["provider_session_ref"]
    assert not env.adapters["antigravity"].requests
    assert [r.message.split()[0] for r in env.adapters["codex"].requests] == ["inspect", "Receipt:"]


def test_orchestrator_writes_exact_replacement_task_only_on_incident(env, team, monkeypatch):
    pid = team.project["id"]
    agent = env.adapters["claude"]
    decision = {
        "action": "replace", "name": "forge-2", "character": "forge", "provider": "antigravity",
        "model": "specific-model", "body": "  Continue from the fixture.\r\nλ\n",
    }
    original = agent.parse_result

    def respond(request, **kwargs):
        from dataclasses import replace

        return replace(original(request, **kwargs), response=json.dumps(decision))

    monkeypatch.setattr(agent, "parse_result", respond)
    assert env.client.put(f"/api/projects/{pid}/orchestrator", json={"agent": "atlas"}).is_success
    send(env.client, "atlas", pid, "regular message", wait=True)
    assert not env.adapters["antigravity"].requests
    first = send(env.client, "forge", pid, "start", wait=True)
    env.adapters["codex"].fail_next = True
    failed = send(env.client, "forge", pid, "exact original\n", wait=True)["message"]
    assert env.runtime.wait_idle(10)
    assert failed["delivery_state"] == "failed"
    event = json.loads(next(r.message for r in agent.requests if r.message.startswith("{")))
    assert event["task"] == "exact original\n" and event["source_id"] == failed["id"]
    replacement = env.runtime.resolve_agent("forge-2")
    assert env.runtime.agent_dict(replacement)["character"] == "forge"
    assert env.runtime.agent_dict(replacement)["created_by"] == "atlas"
    assert replacement.role == "Continues forge's task; created by atlas"
    assert replacement.parent_agent_id == team.agents["atlas"]["id"]
    assert env.runtime.resolve_agent("forge").provider == "codex"
    assert env.runtime.store.get_session(first["session"]["id"]).provider_session_ref == (
        first["session"]["provider_session_ref"]
    )
    calls = env.adapters["antigravity"].requests
    assert len(calls) == 1 and calls[0].message == decision["body"] and calls[0].model == decision["model"]
    assert calls[0].provider_session_id is None
    assert env.client.post(f"/api/messages/{failed['id']}/takeover").is_success
    # Regular message, incident and the successor's completion receipt. Takeover adds nothing.
    assert len(agent.requests) == 3 and agent.requests[-1].message.startswith("Receipt: forge-2 answered")
    assert len(calls) == 1
    assert env.client.post("/api/agents/atlas/messages", json={
        "body": "forged", "project_id": pid, "channel": "incident",
    }).status_code == 422


def test_operator_removal_hides_agent_and_notifies_orchestrator_once(env, team):
    pid = team.project["id"]
    assert env.client.put(f"/api/projects/{pid}/orchestrator", json={"agent": "atlas"}).is_success
    send(env.client, "forge", pid, "plain", wait=True)
    send(env.client, "forge", pid, "tuned", model_override="chosen", reasoning_effort="high", wait=True)
    agents = {a["name"]: a for a in env.client.get(f"/api/overview?project_id={pid}").json()["agents"]}
    assert agents["atlas"]["is_orchestrator"] and not agents["forge"]["is_orchestrator"]
    assert (agents["forge"]["last_model"], agents["forge"]["last_effort"]) == ("chosen", "high")
    assert agents["forge"]["created_by"] is None
    assert agents["forge"]["attach_command"].startswith("hivelet attach forge --project demo --db ")
    waiting = send(env.client, "forge", pid, "later", dispatch=False)["message"]

    assert env.client.request("DELETE", f"/api/projects/{pid}/agents/atlas").status_code == 409
    r = env.client.request("DELETE", f"/api/projects/{pid}/agents/forge", json={"reason": "no longer needed"})
    assert r.status_code == 200, r.text
    assert r.json()["removed"] == team.agents["forge"]["id"]
    notice = env.runtime.store.get_message(r.json()["notice_id"])
    assert (notice.sender, notice.recipient, notice.channel) == ("Hivelet", "atlas", "notice")
    assert "removed agent forge" in notice.body and "no longer needed" in notice.body
    assert env.runtime.store.get_message(waiting["id"]).delivery_state is DeliveryState.FAILED
    assert env.runtime.wait_idle(10)
    assert "removed agent forge" in env.adapters["claude"].requests[-1].message

    names = {a["name"] for a in env.client.get(f"/api/overview?project_id={pid}").json()["agents"]}
    assert names == {"atlas", "nova"}
    blocked = env.client.post("/api/agents/forge/messages", json={"project_id": pid, "body": "still there?"})
    assert blocked.status_code == 409
    assert env.client.post("/api/agents/forge/session/resume", json={"project_id": pid}).status_code == 409
    assert env.client.request("DELETE", f"/api/projects/{pid}/agents/forge").status_code == 404
    assert env.client.post("/api/agents/atlas/messages", json={
        "body": "forged", "project_id": pid, "channel": "notice",
    }).status_code == 422


def test_orchestrator_handoffs_wake_the_orchestrator_once_without_chains(env, team):
    pid = team.project["id"]
    lead = env.adapters["claude"]
    assert env.client.put(f"/api/projects/{pid}/orchestrator", json={"agent": "atlas"}).is_success
    task = send(env.client, "nova", pid, "research λ", channel="agent", sender="atlas", idempotency_key="t1", wait=True)
    assert env.runtime.wait_idle(10)
    receipt = env.runtime.store.get_message_by_key(f"receipt:{task['message']['id']}")
    assert (receipt.sender, receipt.recipient, receipt.channel) == ("Hivelet", "atlas", "notice")
    for part in ("Receipt: nova answered", "echo:[Hivelet task from atlas", "research λ"):
        assert part in receipt.body
    assert len(lead.requests) == 1 and lead.requests[0].message == receipt.body

    # Peer handoffs wake their own sender. They and the receipt's answer never wake the orchestrator again.
    send(env.client, "forge", pid, "peer", channel="agent", sender="nova", idempotency_key="t2", wait=True)
    assert env.runtime.wait_idle(10)
    assert len(lead.requests) == 1

    env.adapters["codex"].fail_next = True
    failed = send(env.client, "forge", pid, "will fail", channel="agent", sender="atlas",
                  idempotency_key="t3", wait=True)
    assert env.runtime.wait_idle(10)
    assert "Receipt: forge failed" in env.runtime.store.get_message_by_key(f"receipt:{failed['message']['id']}").body
    assert env.client.post("/api/agents/atlas/messages", json={
        "body": "x", "project_id": pid, "idempotency_key": "receipt:forged",
    }).status_code == 422


def test_succession_captures_real_turn_boundary_and_preserves_native_history(env, team, monkeypatch):
    from dataclasses import replace

    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    original = send(env.client, "forge", pid, "write step 1", wait=True)
    source = original["message"]["id"]
    old = original["session"]
    checkpoint = "  step 1 verified. Continue at step 2. Check: indigo\n"
    brief = "  indigo: implement step 2 only.\n"

    def reply_as(provider, body):
        adapter = env.adapters[provider]
        parse = adapter.parse_result
        monkeypatch.setattr(adapter, "parse_result", lambda req, **kw: replace(parse(req, **kw), response=body))

    reply_as("codex", checkpoint)
    reply_as("claude", json.dumps({
        "action": "replace", "name": "next", "character": "forge", "provider": "antigravity",
        "model": "specific-model", "body": brief,
    }))
    route = f"/api/messages/{source}/takeover"
    initial = env.client.post(route)
    assert initial.status_code == 200
    assert env.runtime.wait_idle(10)
    assert env.client.post(route).json() == initial.json()
    assert len(env.adapters["codex"].requests) == 2
    assert env.adapters["codex"].requests[-1].provider_session_id == old["provider_session_ref"]
    event = last_incident(env)
    assert event["event"] == "succession" and event["checkpoint"] == checkpoint
    assert event["task"] == "write step 1"
    calls = env.adapters["antigravity"].requests
    assert len(calls) == 1 and calls[0].message == brief and not calls[0].provider_session_id
    archived = env.runtime.store.get_session(old["id"])
    assert archived.state == SessionState.STOPPED and archived.provider_session_ref == old["provider_session_ref"]
    assert env.runtime.store.get_message(source).delivery_state == DeliveryState.ANSWERED
    route = env.runtime.overview(pid)["handoffs"][0]
    assert route["predecessor"] == "forge" and route["replaces_message_id"] == source
    assert env.runtime.agent_dict(env.runtime.resolve_agent("forge"))["task_message_id"] == source


def test_checkpoint_queued_during_first_turn_keeps_identity_and_explicit_settings(env, team):
    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    gate = hold_next_turns(env, "codex")
    task = send(env.client, "forge", pid, "start", model_override="chosen", reasoning_effort="high")
    try:
        wait_until(lambda: turn_state(env, task["turn"]["id"]) is TurnState.RUNNING)
        assert env.client.post(f"/api/messages/{task['message']['id']}/takeover").is_success
        assert len(env.adapters["codex"].requests) == 1
        assert not env.adapters["claude"].requests
    finally:
        gate.touch()
    assert env.runtime.wait_idle(10)
    first, capture = env.adapters["codex"].requests
    assert not first.provider_session_id and capture.provider_session_id
    assert (capture.model, capture.reasoning_effort) == ("chosen", "high")
    assert len(env.adapters["claude"].requests) == 1


def test_unusable_checkpoint_preserves_last_answer_for_the_orchestrator(env, team, monkeypatch):
    from dataclasses import replace

    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    task = send(env.client, "forge", pid, "unfinished", wait=True)
    adapter = env.adapters["codex"]
    parse = adapter.parse_result
    monkeypatch.setattr(adapter, "parse_result", lambda req, **kw: replace(parse(req, **kw), response="  "))
    assert env.client.post(f"/api/messages/{task['message']['id']}/takeover").is_success
    assert env.runtime.wait_idle(10)
    event = last_incident(env)
    assert event["event"] == "checkpoint_unavailable" and event["checkpoint"] is None
    assert event["last_answer"] == task["reply"]["body"]


def test_agent_checkpoint_cli_waits_for_exit_and_rejects_changed_replay(env, team, monkeypatch):
    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    gate = hold_next_turns(env, "codex")
    task = send(env.client, "forge", pid, "run")
    source = task["message"]["id"]
    wait_until(lambda: turn_state(env, task["turn"]["id"]) is TurnState.RUNNING)
    path = f"/api/messages/{source}/checkpoints"
    data = {"sender": "forge", "project": pid, "key": "rev1", "body": "  proof λ\n"}
    try:
        assert env.client.post(path, json={**data, "sender": "nova"}).status_code == 422
        assert env.client.post(path, json=data).is_success
        assert env.client.post(path, json={**data, "body": "changed"}).status_code == 409

        class LocalConnection:
            def __init__(self, host, port, timeout):
                assert (host, port) == ("127.0.0.1", 8790)

            def request(self, method, url, body, headers):
                assert method == "POST" and url == path
                self.response = env.client.post(url, content=body, headers=headers)

            def getresponse(self):
                return SimpleNamespace(status=self.response.status_code, read=self.response.read)

            def close(self):
                pass

        monkeypatch.setattr("hivelet.cli.http.client.HTTPConnection", LocalConnection)
        args = ["checkpoint", source, "--project", pid, "--from", "forge", "--key", "rev2", "--yield"]
        for _ in range(2):
            monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(b"  exact proof\r\n")))
            assert main(args) == 0
        assert not env.adapters["claude"].requests
    finally:
        gate.touch()
    assert env.runtime.wait_idle(10)
    calls = env.adapters["claude"].requests
    assert len(calls) == 1 and json.loads(calls[0].message)["checkpoint"] == "  exact proof\r\n"
    assert env.runtime.store.get_session(task["session"]["id"]).state == SessionState.IDLE
    second = send(env.client, "forge", pid, "other task", wait=True)
    assert env.client.post(path, json={**data, "key": "rev3"}).status_code == 409
    assert env.runtime.swarm.latest(second["message"]["id"]) is None


def test_failed_capture_uses_saved_checkpoint_once_instead_of_starting_fresh(env, team):
    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    task = send(env.client, "forge", pid, "do not repeat", wait=True)
    source = task["message"]["id"]
    path = f"/api/messages/{source}"
    assert env.client.post(path + "/checkpoints", json={
        "sender": "forge", "project": pid, "key": "revision", "body": "progress before limit",
    }).is_success
    env.adapters["codex"].fail_next = True
    assert env.client.post(path + "/takeover").is_success
    assert env.runtime.wait_idle(10)
    event = last_incident(env)
    assert event["event"] == "checkpoint_unavailable" and event["checkpoint"] == "progress before limit"
    assert event["source_id"] == source and event["task"] == "do not repeat"
    assert env.client.post(path + "/takeover").is_success
    assert len(env.adapters["codex"].requests) == 2 and len(env.adapters["claude"].requests) == 1


def test_recovery_resumes_pending_yield_once(env, team, monkeypatch):
    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    task = send(env.client, "forge", pid, "continue me", wait=True)
    source = task["message"]["id"]
    with monkeypatch.context() as patch:
        patch.setattr(env.runtime.swarm, "request", lambda *_: None)
        assert env.client.post(f"/api/messages/{source}/checkpoints", json={
            "sender": "forge", "project": pid, "key": "saved", "body": "last step", "relinquish": True,
        }).is_success
    for _ in range(2):
        env.runtime.swarm.recover()
    notice = env.runtime.store.get_message_by_key(f"incident:{source}")
    assert notice.delivery_state == DeliveryState.QUEUED
    assert json.loads(notice.body)["checkpoint"] == "last step"
    assert not env.adapters["claude"].requests
    env.runtime._dispatch_queued(env.runtime.store.get_session(notice.session_id))
    assert env.runtime.wait_idle(10)
    assert len(env.adapters["claude"].requests) == 1


def test_live_native_worker_visibility_and_reporting(env, team, monkeypatch):
    pid = team.project["id"]
    worker = {"conversation_id": "opaque", "type_name": "Browser", "log_uri": "never-collect"}
    event = {"event": "step_update", "step_update": {
        "state": "ACTIVE", "subagent_info": {"subagents": [worker]},
    }}
    code = FAKE_PROVIDER.replace("if hold:", f"print({json.dumps(event)!r}, flush=True)\nif hold:")
    monkeypatch.setattr(sys.modules[__name__], "FAKE_PROVIDER", code)
    parse = env.adapters["antigravity"].parse_result

    def parse_stream(request, *, stdout, **kwargs):
        first, final = stdout.split("\n", 1)
        assert json.loads(first) == event
        return parse(request, stdout=final, **kwargs)

    monkeypatch.setattr(env.adapters["antigravity"], "parse_result", parse_stream)
    gate = hold_next_turns(env, "antigravity")
    try:
        send(env.client, "nova", pid, "task")
        wait_until(lambda: env.runtime.swarm.workers(pid), 5)
        rows = env.client.get("/api/overview", params={"project_id": pid}).json()["workers"]
        assert len(rows) == 1 and rows[0]["name"].startswith("Browser") and rows[0]["state"] == "active"
        assert "opaque" not in str(rows) and "never-collect" not in str(rows)
        assert env.client.post(f"/api/workers/{rows[0]['id']}/visibility?detached=true").is_success
        assert env.runtime.swarm.workers(pid)[0]["detached"] and env.runtime.active_turn_count() == 1
    finally:
        gate.touch()
    assert env.runtime.wait_idle(10)
    assert env.runtime.swarm.workers(pid)[0]["state"] == "unobserved"
    assert env.runtime.agent_dict(env.runtime.resolve_agent("nova"))["status"] == "idle"
    path = f"/api/projects/{pid}/agents/atlas/workers"
    start = env.client.post(path, json={"name": "Robin", "state": "active"}).json()
    end = env.client.post(path, json={"name": "Robin", "state": "removed"}).json()
    assert start == end and env.runtime.swarm.workers(pid)[0]["state"] == "removed"


def test_incident_does_not_loop_on_exhausted_leader_or_ordinary_messages(env, team, monkeypatch):
    pid = team.project["id"]
    env.runtime.swarm.configure(pid, "atlas")
    monkeypatch.setattr(sys.modules[__name__], "FAKE_PROVIDER", FAKE_PROVIDER.replace(
        "simulated provider failure", "usage limit reached",
    ))
    env.adapters["codex"].fail_next = True
    env.adapters["claude"].fail_next = True
    send(env.client, "forge", pid, "original", wait=True)
    assert env.runtime.wait_idle(10)
    calls = env.adapters["claude"].requests
    assert len(calls) == 1 and json.loads(calls[0].message)["event"] == "quota_exhausted"
    assert not env.adapters["antigravity"].requests
    assert len(env.runtime.store.list_agents()) == 3


def test_terminal_blocks_cross_origin_connections(env, team):
    from starlette.websockets import WebSocketDisconnect

    env.runtime.edit_root = team.root.resolve()
    with pytest.raises(WebSocketDisconnect), env.client.websocket_connect(
        "/api/terminal", headers={"origin": "http://unrelated.invalid"}
    ):
        pytest.fail("Unexpected terminal connection")


def test_detached_terminal_reuses_live_process_and_releases_queued_work(env, team, monkeypatch):
    from fastapi.testclient import TestClient

    pid = team.project["id"]
    env.runtime.edit_root = team.root.resolve()
    result = send(env.client, "atlas", pid, "first", wait=True)
    session = result["session"]["id"]
    monkeypatch.setattr(env.adapters["claude"], "build_interactive_attach_command",
                        lambda ref, cwd: [sys.executable, "-c", "print('PTY READY'); print(input())"])
    browser = TestClient(env.client.app, base_url="http://127.0.0.1", client=("127.0.0.1", 50000))

    def connect():
        return browser.websocket_connect("ws://127.0.0.1/api/terminal", headers={"origin": "http://127.0.0.1"})

    with connect() as ws:
        ws.send_json({"session": session})
        assert ws.receive_json()["type"] == "ready"
        terminal = env.runtime._terminals[session]
        wait_until(lambda: "PTY READY" in terminal.read_since(0)[1], 5)
        with connect() as duplicate:
            duplicate.send_json({"session": session})
            assert duplicate.receive_json()["type"] == "error"
        ws.send_json({"type": "detach"})
        wait_until(lambda: not terminal.attached)
    assert env.runtime.agent_dict(env.runtime.resolve_agent("atlas"))["terminal"] == "detached"
    queued = send(env.client, "atlas", pid, "second")
    assert not queued["dispatched"] and queued["message"]["delivery_state"] == "queued"
    assert env.client.post("/api/agents/atlas/session/reset", json={"project_id": pid}).status_code == 409
    with connect() as ws:
        ws.send_json({"session": session})
        assert ws.receive_json()["type"] == "ready"
        assert env.runtime._terminals[session] is terminal
        assert "PTY READY" in ws.receive_json()["data"]
        ws.send_json({"type": "input", "data": "done\r"})
        wait_until(lambda: session not in env.runtime._terminals)
    wait_until(lambda: turn_state(env, queued["turn"]["id"]) is TurnState.COMPLETED)
    assert len(env.adapters["claude"].requests) == 2
    assert env.adapters["claude"].requests[-1].provider_session_id == result["session"]["provider_session_ref"]


def test_cli_handoff_uses_local_queue_and_returns_only_a_receipt(env, team, monkeypatch, capsys):
    class LocalConnection:
        def __init__(self, host, port, timeout):
            assert (host, port) == ("127.0.0.1", 8790)

        def request(self, method, path, data, headers):
            assert method == "POST" and path == "/api/agents/forge/messages"
            self.response = env.client.post(path, content=data, headers=headers)

        def getresponse(self):
            return SimpleNamespace(status=self.response.status_code, read=self.response.read)

        def close(self):
            pass

    monkeypatch.setattr("hivelet.cli.http.client.HTTPConnection", LocalConnection)
    pid = team.project["id"]
    body = "  exact handoff\r\nλ\n"
    argv = ["handoff", "forge", "--project", pid, "--from", "atlas", "--key", "task-review", "--effort", "low"]
    for duplicate in (False, True):
        monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(body.encode())))
        assert main(argv) == 0
        receipt = json.loads(capsys.readouterr().out)
        assert set(receipt) == {"message_id", "delivery_state", "deduplicated"}
        assert receipt["deduplicated"] is duplicate
    assert env.runtime.wait_idle(10)
    (request,) = env.adapters["codex"].requests
    assert request.message == body and request.reasoning_effort == "low"
    (woken,) = env.adapters["claude"].requests
    assert woken.message.startswith("Receipt: forge answered your handoff")


def test_agent_default_effort_and_second_edit_root(env, team):
    pid = team.project["id"]
    spec = {"name": "atlas", "provider": "claude", "model": "lead-model", "reasoning_effort": "high"}
    other = create_project(env.client, env.tmp / "second-root", name="second-root")
    env.runtime.edit_root = team.root.resolve()
    env.runtime.extra_edit_roots = ((env.tmp / "second-root").resolve(),)
    url = f"/api/projects/{pid}/agents"
    assert env.client.post(url, json={"agents": [{**spec, "reasoning_effort": "bogus"}]}).status_code == 422
    saved = env.client.post(url, json={"agents": [spec]}).json()["agents"][0]
    assert (saved["model"], saved["reasoning_effort"]) == ("lead-model", "high")
    # Updating something else keeps the configured effort.
    env.client.post(url, json={"agents": [{"name": "atlas", "provider": "claude", "role": "Lead"}]})
    send(env.client, "atlas", pid, "default", wait=True)
    send(env.client, "atlas", other["id"], "explicit", reasoning_effort="low", wait=True)
    third = create_project(env.client, env.tmp / "third", name="third")
    send(env.client, "atlas", third["id"], "outside", wait=True)
    requests = env.adapters["claude"].requests
    assert [r.reasoning_effort for r in requests] == ["high", "low", "high"]
    assert [r.workspace_edits for r in requests] == [True, True, False]


def test_full_access_is_scoped_to_edit_root_and_trusted_channels(env, team):
    pid = team.project["id"]
    env.runtime.edit_root = team.root.resolve()
    env.runtime.full_access = True
    assert env.client.put(f"/api/projects/{pid}/orchestrator", json={"agent": "atlas"}).is_success
    send(env.client, "atlas", pid, "edit", wait=True)
    send(env.client, "atlas", pid, "from Slack", channel="slack", wait=True)
    send(env.client, "nova", pid, "task", channel="agent", sender="atlas", idempotency_key="fa1", wait=True)
    assert env.runtime.wait_idle(10)
    # ui turn, Slack turn, then the receipt notice that wakes the orchestrator.
    assert [r.full_access for r in env.adapters["claude"].requests] == [True, False, True]
    assert env.adapters["antigravity"].requests[-1].full_access
    other = create_project(env.client, env.tmp / "elsewhere", name="elsewhere")
    send(env.client, "atlas", other["id"], "outside", wait=True)
    assert not env.adapters["claude"].requests[-1].full_access
    assert env.client.get("/api/overview").json()["full_access"] is True
    env.adapters["claude"].interactive_full_access = ("--bypass",)
    commands = [env.client.post("/api/agents/atlas/attach", json={"project_id": p}).json()["command"]
                for p in (pid, other["id"])]
    assert commands[0][-1] == "--bypass" and "--bypass" not in commands[1]


def test_handoffs_do_not_create_sessions_in_an_unrelated_project(env, team):
    other = create_project(env.client, env.tmp / "second", name="second")
    payload = {"channel": "agent", "sender": "atlas", "body": "inspect", "idempotency_key": "review"}
    for extra in ({}, {"project_id": other["id"]}):
        result = env.client.post("/api/agents/forge/messages", json={**payload, **extra})
        assert result.status_code == 422
    assert not env.runtime.store.list_sessions(project_id=other["id"])
    assert not env.adapters["codex"].requests


def test_edit_opt_in_is_scoped_to_the_exact_project_directory(env, team):
    env.runtime.edit_root = team.root.resolve()
    send(env.client, "atlas", team.project["id"], "edit", wait=True)
    other = create_project(env.client, env.tmp / "another", name="another")
    send(env.client, "atlas", other["id"], "elsewhere", wait=True)
    send(env.client, "atlas", team.project["id"], "from Slack", channel="slack", wait=True)
    assert [r.workspace_edits for r in env.adapters["claude"].requests] == [True, False, False]


def test_receipt_by_id_tracks_the_same_delivery_without_resubmission(env, team):
    pid = team.project["id"]
    body = "  preserve λ and whitespace\r\n"
    gate = hold_next_turns(env, "codex")
    sent = send(env.client, "forge", pid, body, channel="agent", sender="atlas", idempotency_key="receipt-test")
    path = "/api/messages/" + sent["message"]["id"]
    wait_until(lambda: turn_state(env, sent["turn"]["id"]) is TurnState.RUNNING)
    assert env.client.get(path).json()["message"] == {
        "id": sent["message"]["id"], "delivery_state": "delivered", "reply_body": None, "error": None,
    }
    gate.touch()
    assert env.runtime.wait_idle(10)
    receipt = env.client.get(path).json()["message"]
    assert receipt["delivery_state"] == "answered" and receipt["reply_body"].endswith("the answer.]\n\n" + body)
    assert env.client.get("/api/messages/msg_missing").status_code == 404
    assert len(env.adapters["codex"].requests) == 1


def test_invalid_steer_fails_before_interrupt_and_first_turn_steering_reports_queue(env, team):
    pid = team.project["id"]
    gate = hold_next_turns(env, "claude")
    active = send(env.client, "atlas", pid, "opening")
    wait_until(lambda: turn_state(env, active["turn"]["id"]) is TurnState.RUNNING)
    queued = send(env.client, "atlas", pid, "follow", steering_mode="interrupt_and_resume")
    assert queued["steering_mode"] == "queued_next_turn"
    gate.touch()
    assert env.runtime.wait_idle(10)
    gate = hold_next_turns(env, "claude")
    active = send(env.client, "atlas", pid, "continue")
    wait_until(lambda: turn_state(env, active["turn"]["id"]) is TurnState.RUNNING)
    for setting in ({"model_override": ""}, {"reasoning_effort": "invalid"}):
        invalid = send(env.client, "atlas", pid, "steer", steering_mode="interrupt_and_resume", **setting)
        assert not invalid["dispatched"] and invalid["steering_mode"] is None
        assert invalid["message"]["delivery_state"] == "failed" and invalid["turn"]["process_id"] is None
    assert turn_state(env, active["turn"]["id"]) is TurnState.RUNNING
    gate.touch()
    assert env.runtime.wait_idle(10)
    assert turn_state(env, active["turn"]["id"]) is TurnState.COMPLETED


def test_interrupt_and_resume_steering_keeps_same_session(env, team):
    pid = team.project["id"]
    first, busy, _ = _start_busy_turn(env, "atlas", "claude", pid)
    env.adapters["claude"].hold = None

    steer = send(
        env.client, "atlas", pid, "stop that, do this instead", steering_mode="interrupt_and_resume", wait=True
    )
    assert steer["steering_mode"] == "interrupt_and_resume"
    assert steer["message"]["delivery_state"] == "answered"
    assert steer["message"]["reply_body"] == "echo:stop that, do this instead"
    assert steer["session"]["id"] == first["session"]["id"]
    assert steer["session"]["provider_session_ref"] == first["session"]["provider_session_ref"]

    store = env.runtime.store
    assert env.runtime.wait_idle(30)
    interrupted = store.get_turn(busy["turn"]["id"])
    assert interrupted.state is TurnState.INTERRUPTED and "interrupt" in interrupted.error
    assert store.get_message(busy["message"]["id"]).delivery_state is DeliveryState.FAILED
    killed = store.get_process(interrupted.process_id)
    assert killed.state is ProcessState.KILLED and not pid_alive(killed.pid)
    assert store.get_session(first["session"]["id"]).state is SessionState.IDLE
    assert env.runtime.process_manager.status(team.agents["atlas"]["id"], first["session"]["id"]) is None


def test_interrupt_falls_back_to_queue_without_mid_turn_support(env, team):
    pid = team.project["id"]
    _, busy, gate = _start_busy_turn(env, "nova", "antigravity", pid)
    steer = send(env.client, "nova", pid, "steer me", steering_mode="interrupt_and_resume")
    assert steer["steering_mode"] == "queued_next_turn"
    assert turn_state(env, steer["turn"]["id"]) is TurnState.QUEUED
    gate.write_text("go", encoding="utf-8")
    assert env.runtime.wait_idle(30)
    assert turn_state(env, busy["turn"]["id"]) is TurnState.COMPLETED  # never interrupted
    assert turn_state(env, steer["turn"]["id"]) is TurnState.COMPLETED


# ---------------------------------------------------------------------- explicit session lifecycle


def test_stop_holds_queued_messages_until_explicit_resume(env, team):
    pid = team.project["id"]
    first, busy, _ = _start_busy_turn(env, "atlas", "claude", pid)
    session_id = first["session"]["id"]
    running_pid = env.runtime.store.get_process(env.runtime.store.get_turn(busy["turn"]["id"]).process_id).pid

    stop = env.client.post("/api/agents/atlas/session/stop", json={"project_id": pid, "reason": "pause"}).json()
    assert stop["stopped_process"] is True
    assert stop["session"]["id"] == session_id and stop["session"]["state"] == "stopped"
    assert not pid_alive(running_pid)
    assert env.runtime.wait_idle(30)
    assert turn_state(env, busy["turn"]["id"]) is TurnState.INTERRUPTED

    env.adapters["claude"].hold = None
    held = send(env.client, "atlas", pid, "queued while stopped")
    assert held["dispatched"] is False and held["message"]["delivery_state"] == "queued"
    assert held["session"]["id"] == session_id
    time.sleep(0.3)
    assert turn_state(env, held["turn"]["id"]) is TurnState.QUEUED  # never auto-started
    atlas = next(a for a in env.client.get("/api/overview").json()["agents"] if a["name"] == "atlas")
    assert atlas["status"] == "stopped"

    resume = env.client.post("/api/agents/atlas/session/resume", json={"project_id": pid}).json()
    assert resume["session"]["id"] == session_id and resume["redispatched"] == 1
    assert env.runtime.wait_idle(30)
    message = env.runtime.store.get_message(held["message"]["id"])
    assert message.delivery_state is DeliveryState.ANSWERED
    assert env.adapters["claude"].requests[-1].provider_session_id == first["session"]["provider_session_ref"]


def test_reset_and_new_are_the_only_ways_to_a_new_session(env, team):
    pid = team.project["id"]
    first = send(env.client, "forge", pid, "hello", wait=True)
    old_id = first["session"]["id"]

    reset = env.client.post("/api/agents/forge/session/reset", json={"project_id": pid, "reason": "clean slate"}).json()
    new_id = reset["session"]["id"]
    assert new_id != old_id and reset["previous_session_id"] == old_id
    assert reset["session"]["supersedes_session_id"] == old_id and reset["session"]["provider_session_ref"] is None
    assert env.runtime.store.get_session(old_id).state is SessionState.RESET

    after = send(env.client, "forge", pid, "fresh start", wait=True)
    assert after["session"]["id"] == new_id
    assert env.adapters["codex"].requests[-1].provider_session_id is None

    created = env.client.post("/api/agents/forge/session/new", json={"project_id": pid, "reason": "side quest"}).json()
    assert created["session"]["id"] not in (old_id, new_id) and created["stopped_process"] is False
    assert env.runtime.store.get_session(new_id).is_default is False
    assert env.client.post("/api/agents/forge/session/explode", json={"project_id": pid}).status_code == 422


def test_shutdown_stops_managed_processes(tmp_path):
    ctx = make_runtime(tmp_path)
    client = TestClient(create_app(ctx.runtime))
    project = create_project(client, tmp_path / "repo")
    create_team(client, project["id"])
    ctx.client, ctx.tmp = client, tmp_path
    _, busy, _ = _start_busy_turn(ctx, "atlas", "claude", project["id"])
    process = ctx.runtime.store.get_process(ctx.runtime.store.get_turn(busy["turn"]["id"]).process_id)
    assert pid_alive(process.pid)

    ctx.runtime.shutdown()
    assert not pid_alive(process.pid)
    with Store(tmp_path / "hivelet.db") as store:
        assert store.get_process(process.id).state is ProcessState.KILLED
        assert store.get_turn(busy["turn"]["id"]).state is TurnState.INTERRUPTED


# ---------------------------------------------------------------------- interactive attach


def test_attach_dry_run_returns_exact_command(env, team):
    pid = team.project["id"]
    ref = send(env.client, "atlas", pid, "establish", wait=True)["session"]["provider_session_ref"]
    plan = env.client.post("/api/agents/atlas/attach", json={"project_id": pid, "launch": False}).json()
    expected = env.adapters["claude"].build_interactive_attach_command(ref, str(team.root))
    assert plan["supported"] is True and plan["launched"] is False
    assert plan["command"] == expected
    assert plan["command_str"] == subprocess.list2cmdline(expected)
    assert plan["cwd"] == str(team.root)
    assert plan["session_id"] == team.agents["atlas"]["session_id"] and plan["provider_session_ref"] == ref

    fresh = env.client.post("/api/agents/forge/attach", json={"project_id": pid}).json()
    assert fresh["supported"] is False and fresh["command"] == [] and fresh["launched"] is False
    assert "session" in fresh["note"].lower()


# ---------------------------------------------------------------------- GitHub onboarding


def test_github_status_repos_and_onboarding(env):
    status = env.client.get("/api/github/status").json()
    assert status["authenticated"] is True and status["scopes"] == ["read:org", "repo"]
    assert status["account"] and status["account"] != "octo-tester"  # display handle is masked

    repos = env.client.get("/api/github/repos", params={"limit": 10}).json()["repos"]
    assert [r["full_name"] for r in repos] == ["acme/widget"]

    local = env.tmp / "checkouts" / "widget"
    onboard = env.client.post("/api/github/onboard", json={"full_name": "acme/widget", "local_path": str(local)}).json()
    project = onboard["project"]
    assert project["name"] == "acme/widget" and project["root_path"] == str(local)
    assert onboard["repo"]["action"] == "cloned"
    assert any("python" in lang.lower() for lang in onboard["detected_stack"]["languages"])
    assert "acme/widget" in onboard["proposal_prompt"] and "(private)" in onboard["proposal_prompt"]

    team = onboard["proposed_team"]
    assert team[0]["provider"] == "claude" and {m["provider"] for m in team[1:]} == {"codex"}
    assert all(m["parent_name"] == team[0]["name"] for m in team[1:]) and len(team) == 3

    created = env.client.post(f"/api/projects/{project['id']}/agents", json={"agents": team}).json()["agents"]
    lead = next(a for a in created if a["name"] == team[0]["name"])
    assert all(a["parent_agent_id"] == lead["id"] for a in created if a["id"] != lead["id"])

    again = env.client.post("/api/github/onboard", json={"full_name": "acme/widget", "local_path": str(local)}).json()
    assert again["project"]["id"] == project["id"] and again["repo"]["action"] == "attached"

    default_path = env.client.post("/api/github/onboard", json={"full_name": "acme/gadget"})
    assert default_path.status_code == 200
    assert Path(default_path.json()["project"]["root_path"]) == env.tmp / "repos" / "acme__gadget"
    assert env.client.post("/api/github/onboard", json={"full_name": "../etc"}).status_code == 422


# ---------------------------------------------------------------------- Slack surface


def _slack_event(text: str, ts: str, **extra) -> dict:
    event = {"type": "app_mention", "channel": "C0DEMO", "user": "U0USER", "text": text, "ts": ts, **extra}
    return {"type": "event_callback", "event": event}


def test_slack_events_route_explicitly_and_dedupe(env, team):
    env.runtime.slack_default_project = team.project["id"]
    challenge = env.client.post("/api/slack/events", json={"type": "url_verification", "challenge": "abc"})
    assert challenge.json() == {"challenge": "abc"}

    event = _slack_event("<@U0BOT> @atlas please ask codex to review", "1765800000.000100")
    first = env.client.post("/api/slack/events", json=event).json()
    assert first["ok"] and first["agent"] == "atlas" and first["deduplicated"] is False
    retry = env.client.post("/api/slack/events", json=event).json()
    assert retry["deduplicated"] is True and retry["message_id"] == first["message_id"]
    stored = env.runtime.store.get_message(first["message_id"])
    assert stored.body == "please ask codex to review" and stored.recipient == "atlas"
    assert stored.channel == "slack" and stored.session_id == team.agents["atlas"]["session_id"]
    assert stored.idempotency_key == "slack:C0DEMO:1765800000.000100"

    explicit = env.client.post("/api/slack/events", json=_slack_event("@atlas hi", "1765800000.000200", agent="forge"))
    assert explicit.json()["agent"] == "forge"
    assert env.runtime.store.get_message(explicit.json()["message_id"]).body == "@atlas hi"

    implicit = env.client.post("/api/slack/events", json=_slack_event("hey codex, ask atlas", "1765800000.000300"))
    assert implicit.json()["ok"] is False
    bot = env.client.post("/api/slack/events", json=_slack_event("@atlas loop", "1765800000.000400", bot_id="B1"))
    assert bot.json()["ok"] is False
    assert env.runtime.wait_idle(30)
    assert len(env.client.get("/api/messages", params={"agent_id": "atlas"}).json()["messages"]) == 1


def test_slack_signature_verification(env, monkeypatch):
    secret = "test-signing-secret"
    monkeypatch.setenv("HIVELET_SLACK_SIGNING_SECRET", secret)
    body = json.dumps({"type": "url_verification", "challenge": "xyz"}).encode()
    assert env.client.post("/api/slack/events", content=body).status_code == 401

    ts = str(int(time.time()))
    sig = "v0=" + hmac.new(secret.encode(), b"v0:" + ts.encode() + b":" + body, hashlib.sha256).hexdigest()
    headers = {"X-Slack-Request-Timestamp": ts, "X-Slack-Signature": sig, "Content-Type": "application/json"}
    ok = env.client.post("/api/slack/events", content=body, headers=headers)
    assert ok.status_code == 200 and ok.json() == {"challenge": "xyz"}


def test_explicit_route_parsing():
    assert explicit_route({"text": "@atlas: do it"}).body == "do it"
    assert explicit_route({"text": "<@U1> <@U2|bot> @nova  keep  spacing\n"}).body == "keep  spacing\n"
    assert explicit_route({"text": "please @atlas do it"}) is None
    assert explicit_route({"text": "x", "agent": " forge "}).agent == "forge"


# ---------------------------------------------------------------------- CLI


def test_cli_parsing_and_script_entrypoint():
    up = build_parser().parse_args(["up"])
    assert (up.host, up.port, up.db) == ("127.0.0.1", 8790, None)
    attach = build_parser().parse_args(["attach", "atlas", "--project", "demo", "--print-only"])
    assert (attach.target, attach.project, attach.print_only) == ("atlas", "demo", True)
    status = build_parser().parse_args(["status"])
    assert status.url == "http://127.0.0.1:8790"

    scripts = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["scripts"]
    assert scripts == {"hivelet": "hivelet.cli:main"}


def test_cli_attach_print_only(tmp_path, capsys):
    db = tmp_path / "hivelet.db"
    root = tmp_path / "repo"
    root.mkdir()
    ref = str(uuid4())
    with Store(db) as store:
        project = store.create_project("demo", root_path=str(root))
        agent = store.create_agent("atlas", "claude")
        session = store.get_or_create_durable_session(agent.id, project.id)
        store.set_provider_session_ref(session.id, ref)

    assert main(["attach", "atlas", "--project", "demo", "--db", str(db), "--print-only"]) == 0
    out = capsys.readouterr().out
    assert f"--resume {ref}" in out and f"cwd: {root}" in out

    assert main(["attach", "ghost", "--db", str(db), "--print-only"]) == 1
    assert main(["status", "--url", "http://127.0.0.1:9"]) == 1


def test_cli_status_formatting():
    text = format_overview(
        {
            "projects": [{"id": "prj_1", "name": "demo", "root_path": None}],
            "agents": [
                {"name": "atlas", "provider": "claude", "status": "active", "model": None, "session_id": "ses_1",
                 "session_state": "active", "current_task": "write tests"},
            ],
            "quotas": [
                {"provider": "codex", "account_label": "default", "status": "unknown", "remaining_pct": None,
                 "note": "n/a"},
            ],
        }
    )  # fmt: skip
    assert "atlas" in text and "write tests" in text and "never blended" in text and "codex" in text
