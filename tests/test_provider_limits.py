"""Error texts and usage payloads of Claude Code 2.1.355 and Antigravity 1.6.4, and holds per model group."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from hivelet import continuation
from hivelet.adapters import AntigravityAdapter, ClaudeAdapter
from hivelet.continuation import MARGIN
from hivelet.quota import (
    AntigravityQuotaProbe,
    ClaudeQuotaProbe,
    CommandResult,
    ProviderQuotaRecord,
    QuotaWindow,
    model_group,
    parse_observed_cli_limit,
)
from hivelet.server import HiveletRuntime
from hivelet.store import Store

CLI = r"""
import json, pathlib, sys
sys.stdin.read()
path = pathlib.Path(sys.argv[1])
plan = json.loads(path.read_text(encoding="utf-8"))
step = plan.pop(0)
path.write_text(json.dumps(plan), encoding="utf-8")
sys.stderr.write(step.get("stderr", ""))
sys.stdout.write(step["stdout"])
sys.exit(step.get("returncode", 0))
"""
SID = "11111111-1111-4111-8111-111111111111"
SID2 = "22222222-2222-4222-8222-222222222222"
GEMINI, SONNET = "gemini-4-neon-high", "claude-sonnet-5-5-high"


def claude_ok(text, sid=SID):
    return {"stdout": json.dumps({"type": "result", "subtype": "success", "session_id": sid, "result": text})}


def claude_error(**fields):
    return {"returncode": 1, "stdout": json.dumps(
        {"type": "result", "subtype": "error_during_execution", "is_error": True, "session_id": SID, **fields})}


def agy_ok(text, cid="conv"):
    return {"stdout": json.dumps({"event": "result", "result": {
        "conversation_id": cid, "status": "SUCCESS", "response": text}}) + "\n"}


def agy_error(error, cid="conv"):
    return {"returncode": 1, "stdout": "".join(json.dumps(event) + "\n" for event in (
        {"event": "init", "conversation_id": cid}, {"event": "error", "error": error}))}


class Deck:
    def __init__(self, tmp_path, provider, plan):
        script, self.plan = tmp_path / "cli.py", tmp_path / "plan.json"
        script.write_text(CLI, encoding="utf-8")
        self.plan.write_text(json.dumps(plan), encoding="utf-8")
        adapter = {"claude": ClaudeAdapter, "antigravity": AntigravityAdapter}[provider](sys.executable)
        prepare = adapter.prepare_launch
        adapter.prepare_launch = lambda request: (
            [sys.executable, str(script), str(self.plan)], prepare(request)[1])
        self.provider, self.now = provider, datetime(2030, 1, 1, tzinfo=UTC)
        self.rt = HiveletRuntime(db_path=tmp_path / "rd.db", data_dir=tmp_path / "data", adapters={provider: adapter})
        self.rt.continuation.now = lambda: self.now
        self.rt._wake_sweeper.set()
        (tmp_path / "repo").mkdir()
        self.pid = self.rt.create_project("demo", root_path=str(tmp_path / "repo")).id
        self.rt.quota.collect_one = lambda *_, **__: self.probe()

    def after(self, seconds):
        return (self.now + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def windows(self, *windows):
        """Each window is (minutes, percent left, seconds to reset, group)."""
        made = [QuotaWindow(m, float(p), self.after(s), *g) for m, p, s, *g in windows]
        low = min(made, key=lambda w: (bool(w.group), w.remaining_pct))
        self.probe = lambda: ProviderQuotaRecord(
            self.provider, "default", "ok", low.remaining_pct, low.reset_at, "", "fake", self.after(0),
            windows=tuple(made))

    def agy(self, gemini, other):
        """Each group is (percent left, seconds to reset) of its 5-hour window."""
        def group(name, pct, reset):
            return {"name": name, "buckets": [
                {"id": "w", "name": "Weekly", "window": "weekly", "remaining_fraction": 0.9,
                 "reset_time": self.after(500000)},
                {"id": "5h", "name": "Five Hour", "window": "5h", "remaining_fraction": pct / 100,
                 "reset_time": self.after(reset)}]}
        payload = json.dumps({"command": {"data": {"groups": [
            group("Gemini Models", *gemini), group("Claude and GPT models", *other)]}}})
        probe = AntigravityQuotaProbe(command_runner=lambda *_: CommandResult(0, payload, ""))
        self.probe = lambda: probe.probe("default", now=self.now)

    def add(self, name, model=None, ref=None):
        self.rt.upsert_agents(self.pid, [SimpleNamespace(
            name=name, provider=self.provider, model=model, reasoning_effort=None, account_ref=None, role=None,
            parent_agent_id=None, parent_name=None, parent_agent_name=None, model_fields_set={"model"})])
        if ref:
            session = self.rt.store.get_default_session(self.rt.resolve_agent(name).id, self.pid)
            self.rt.store.set_provider_session_ref(session.id, ref)

    def say(self, name, body="work"):
        """Return the answer, or the hold as (reason, minutes, reset)."""
        sent = self.rt.send_message(name, body, project_id=self.pid, wait=True)
        assert self.rt.wait_idle(10)
        self.last = sent["message"]["id"]
        return sent["reply"]["body"] if sent.get("reply") else self.hold(name)

    def hold(self, name):
        agents = self.rt.overview(self.pid, include_quotas=False)["agents"]
        hold = next(a["hold"] for a in agents if a["name"] == name)
        return hold and (hold["reason"], hold["window_minutes"], hold["resets_at"])

    def recover(self, seconds):
        self.now += timedelta(seconds=seconds + MARGIN)

    def resumed(self, mid):
        self.rt.continuation.sweep()
        assert self.rt.wait_idle(10)
        reply = self.rt.store.get_message_by_key("reply:" + mid)
        return reply and reply.body


@pytest.fixture
def deck(tmp_path, monkeypatch):
    monkeypatch.setattr(continuation, "antigravity_default_model", lambda: None)
    made = []

    def make(provider, *plan):
        made.append(Deck(tmp_path, provider, plan))
        return made[0]

    yield make
    for d in made:
        d.rt.shutdown()


@pytest.mark.parametrize("error,minutes", [
    ({"subtype": "success", "result": "You've hit your session limit \u00b7 resets 5pm (UTC)"}, 300),
    # The weekly window is the reported one, although the short window reads lower.
    ({"result": None, "errors": ["You've hit your weekly limit \u00b7 resets Jan 8, 2pm (UTC)"]}, 10080),
])
def test_claude_limit_takes_the_named_window_and_resumes_once(deck, error, minutes):
    failure = claude_error(**error) | {"stderr": "WARN log noise " * 50}
    d = deck("claude", claude_ok("ok"), failure, claude_ok("resumed"))
    d.windows((300, 50, 3600), (10080, 50, 86400))
    d.add("Worker", ref=SID)
    assert d.say("Worker") == "ok"
    d.windows((300, 15, 3600), (10080, 20, 86400))
    reset = {300: 3600, 10080: 86400}[minutes]
    assert d.say("Worker") == ("quota_exhausted", minutes, d.after(reset))
    d.recover(reset)
    d.windows((300, 100, 18000), (10080, 100, 604800))
    assert d.resumed(d.last) == "resumed"
    assert json.loads(d.plan.read_text(encoding="utf-8")) == []


def test_opus_limit_holds_only_opus(deck):
    failure = claude_error(result="You've hit your Opus limit \u00b7 resets Jan 4, 2pm (UTC)")
    d = deck("claude", claude_ok("ok"), failure,
             claude_ok("sonnet ran", SID2), claude_ok("resumed"))
    d.windows((300, 70, 3600), (10080, 60, 604800), (10080, 10, 7200, "opus"), (10080, 80, 7200, "sonnet"))
    d.add("Opus", "claude-opus-5-6", SID)
    d.add("Sonnet", "claude-sonnet-5-6", SID2)
    assert d.say("Opus") == "ok"
    assert d.say("Opus") == ("quota_exhausted", 10080, d.after(7200))
    held = d.last
    assert d.say("Sonnet") == "sonnet ran"
    # A low Opus limit also holds the next Opus task before it starts.
    assert d.say("Opus", "next")[1:] == (10080, d.after(7200))
    d.recover(7200)
    d.windows((300, 70, 3600), (10080, 60, 604800), (10080, 100, 604800, "opus"))
    d.rt.continuation.cancel(d.last)
    assert d.resumed(held) == "resumed"


def test_claude_probe_reads_model_limits(monkeypatch):
    limits = {name: {"utilization": used, "resets_at": "2030-01-04T14:00:00Z"} for name, used in (
        ("five_hour", 30), ("seven_day", 40), ("seven_day_opus", 99), ("seven_day_sonnet", 20))}
    response = {"type": "control_response", "response": {
        "subtype": "success", "request_id": "quota",
        "response": {"rate_limits_available": True, "rate_limits": limits}}}
    monkeypatch.setattr(subprocess, "run", lambda *_, **__: subprocess.CompletedProcess(
        [], 0, json.dumps(response).encode()))
    record = ClaudeQuotaProbe(executable="synthetic").probe(now=datetime(2030, 1, 1, tzinfo=UTC))
    assert [(w.minutes, w.remaining_pct, w.group) for w in record.windows] == [
        (300, 70, ""), (10080, 60, ""), (10080, 1, "opus"), (10080, 80, "sonnet")]
    assert record.remaining_pct == 60  # one model's limit is not the account's headline


@pytest.mark.parametrize("error", [
    "You've reached your quota limit. Resets in 20 minutes.",
    {"code": "RESOURCE_EXHAUSTED", "message": "Model quota exhausted"},  # the reset comes from the usage command
])
def test_antigravity_limit_holds_and_resumes_only_its_group(deck, error):
    d = deck("antigravity", agy_ok("ok"), agy_error(error), agy_ok("other ran", "conv2"), agy_ok("resumed"))
    d.agy((60, 1200), (100, 9999))
    d.add("Gem", GEMINI)
    d.add("Other", SONNET)
    assert d.say("Gem") == "ok"
    d.agy((1, 1200), (100, 9999))
    assert d.say("Gem")[::2] == ("quota_exhausted", d.after(1200))
    held = d.last
    assert d.say("Other") == "other ran"
    # The other group running dry must not keep this one waiting.
    d.recover(1200)
    d.agy((100, 18000), (0, 9999))
    assert d.resumed(held) == "resumed"
    assert d.say("Other", "next") == ("quota_low", 300, d.after(9999))


def test_antigravity_unset_and_unlisted_models(deck, monkeypatch):
    d = deck("antigravity", agy_ok("unset ran", "a"), agy_ok("unlisted ran", "b"),
             agy_error("You've reached your quota limit. Resets 2030-01-01T02:00:00Z.", "b"),
             agy_ok("other ran", "c"), agy_ok("resumed", "b"))
    d.agy((0, 3600), (100, 18000))
    for name, model in (("Unset", None), ("Unlisted", "new-model-x"), ("Other", SONNET), ("Gem", GEMINI)):
        d.add(name, model)
    assert d.say("Gem") == ("quota_low", 300, d.after(3600))
    d.rt.continuation.cancel(d.last)
    assert d.say("Unset") == "unset ran"
    assert d.say("Unlisted") == "unlisted ran"
    assert d.say("Unlisted") == ("quota_exhausted", None, "2030-01-01T02:00:00Z")
    held = d.last
    assert d.say("Other") == "other ran"
    # With a known default the unset model follows that group.
    monkeypatch.setattr(continuation, "antigravity_default_model", lambda: "Gemini Neon (High)")
    assert d.say("Unset", "next") == ("quota_low", 300, d.after(3600))
    d.rt.continuation.cancel(d.last)
    d.recover(7200)
    d.agy((100, 3600), (100, 18000))
    assert d.resumed(held) == "resumed"


@pytest.mark.parametrize("provider,failure", [
    ("claude", claude_error(api_error_status=529, error="overloaded_error", result=(
        'API Error: 529 {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}'))),
    ("claude", claude_error(result="Context limit reached \u00b7 /compact to continue")),
    ("claude", claude_error(errors=['API Error: 400 {"type":"error","error":{"type":"invalid_request_error",'
                                    '"message":"Prompt is too long"}}'])),
    ("antigravity", agy_error("Our servers are experiencing high traffic right now, please try again in a minute.")),
    ("antigravity", agy_error("503 Service Unavailable: Servers are overloaded")),
    ("antigravity", agy_error("the input token count exceeds the maximum number of tokens allowed")),
])
def test_overload_and_context_errors_fail_without_a_hold(deck, provider, failure):
    d = deck(provider, claude_ok("ok") if provider == "claude" else agy_ok("ok"), failure)
    d.windows((300, 50, 3600))
    d.add("Worker", ref=SID if provider == "claude" else None)
    assert d.say("Worker") == "ok"
    assert d.say("Worker") is None
    assert d.rt.store.get_message(d.last).delivery_state.value == "failed"
    assert d.rt.store._all("SELECT * FROM quota_holds") == []


def test_limit_texts():
    now = datetime(2030, 1, 1, tzinfo=UTC)

    def parse(text, provider="antigravity"):
        return parse_observed_cli_limit(provider, "default", text, observed_at=now)

    assert parse("You've reached your quota limit. Resets in 6 days, 9 hours.").reset_at == "2030-01-07T09:00:00Z"
    for text in ("RESOURCE_EXHAUSTED: Model quota exhausted", "individual quota reached"):
        assert parse(text).status.value == "exhausted"
    for text in ("API Error: 529 Overloaded", "HTTP 503 Service Unavailable: capacity exhausted",
                 "server_is_overloaded", "Context window 100% used", "Prompt is too long: automatic compaction failed"):
        assert parse(text, "claude") is None
    assert parse("You've hit your session limit. Switch to Sonnet.", "claude").windows[0].group == ""
    assert [model_group("antigravity", m) for m in (
        GEMINI, "Orchestrator (Neon)", SONNET, "gpt-oss", "Claude and GPT models", "new-x", None)] == [
        "gemini", "gemini", "claude-gpt", "claude-gpt", "claude-gpt", "new-x", "unknown"]
    assert [model_group(*m) for m in (("claude", "opus"), ("claude", "haiku"), ("codex", "opus"))] == ["opus", "", ""]


def test_existing_hold_survives_the_new_column(tmp_path):
    with sqlite3.connect(tmp_path / "old.db") as conn:
        conn.executescript("""
            CREATE TABLE quota_holds (
                provider TEXT NOT NULL, account TEXT NOT NULL,
                window_minutes INTEGER, remaining_pct REAL, resets_at TEXT,
                next_check REAL, checks_left INTEGER NOT NULL, ready_until REAL,
                PRIMARY KEY (provider, account)
            );
            CREATE TABLE quota_waits (
                turn_id TEXT PRIMARY KEY, provider TEXT NOT NULL, account TEXT NOT NULL,
                model TEXT, effort TEXT, resume_ref TEXT, exhausted_process TEXT
            );
            INSERT INTO quota_holds VALUES ('codex', 'default', 300, 0.0, '2030-01-01T01:00:00Z', 100.0, 4, NULL);
            INSERT INTO quota_waits VALUES ('t', 'codex', 'default', NULL, NULL, 'ref', NULL);
        """)
    conn.close()
    for _ in range(2):  # opening twice changes nothing
        store = Store(tmp_path / "old.db")
        assert [tuple(r) for r in store._all("SELECT * FROM quota_holds")] == [
            ("codex", "default", 300, 0.0, "2030-01-01T01:00:00Z", 100.0, 4, None, "")]
        assert store._one("SELECT model_group FROM quota_waits")["model_group"] == ""
        store.close()
