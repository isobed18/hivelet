"""Offline quota continuation, exercising real launch claims with the fake provider."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event

import pytest

import test_server_api as api
from hivelet.continuation import MARGIN, RECHECK
from hivelet.models import DeliveryState, TurnState
from hivelet.quota import ProviderQuotaRecord, QuotaWindow
from hivelet.server import create_app
from hivelet.store import SessionStateError
from hivelet.swarm import Checkpoint
from test_continuation_ownership import redeliver
from test_delivery_recovery import setup_server


class Desk:
    def __init__(self, root):
        self.root = root
        self.now = datetime(2030, 1, 1, tzinfo=UTC)
        self.probes = []
        self.windows = []
        self.age = 0
        self.open()
        self.pid = setup_server(self.ctx, root)
        self.rt.swarm.configure(self.pid, "lead")

    def open(self):
        self.ctx = api.make_runtime(self.root)
        self.rt = self.ctx.runtime
        self.store = self.rt.store
        self.quota = self.rt.continuation
        self.quota.now = lambda: self.now
        self.rt.quota.collect_one = self.probe
        self.rt._wake_sweeper.set()

    def restart(self):
        self.idle()
        self.rt.shutdown()
        self.open()
        self.rt.start()
        self.idle()

    def idle(self):
        assert self.rt.wait_idle(10)

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)
        self.quota.sweep()
        self.idle()

    def after(self, seconds):
        return (self.now + timedelta(seconds=seconds)).isoformat() if seconds is not None else None

    def set(self, pct, seconds=600, minutes=300):
        self.windows = [] if pct is None else [QuotaWindow(minutes, pct, self.after(seconds))]

    def probe(self, provider, label, **_):
        windows = self.windows if provider == "codex" and label == "default" else []
        if provider == "codex":
            self.probes.append((self.now, label))
        w = windows[0] if windows else None
        return ProviderQuotaRecord(
            provider, label, "ok" if w else "unknown", w.remaining_pct if w else None,
            w.reset_at if w else None, "fake", "fake", self.after(-self.age), windows=tuple(windows),
        )

    def task(self, body="work", **options):
        return self.rt.send_message("worker", body, project_id=self.pid, sender="lead", channel="agent",
                                    idempotency_key=body, **options)

    def hold(self):
        agents = self.rt.overview(self.pid, include_quotas=False)["agents"]
        return next(a["hold"] for a in agents if a["name"] == "worker")

    def notices(self):
        return [m for m in self.store.timeline(self.pid) if m.channel == "notice" and not m.in_reply_to]

    @property
    def worker(self):
        return self.ctx.adapters["codex"]


@pytest.fixture
def desk(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "FAKE_PROVIDER", api.FAKE_PROVIDER.replace(
        "simulated provider failure", "usage limit reached, retry after 120s"))
    d = Desk(tmp_path)
    try:
        yield d
    finally:
        d.rt.shutdown()


def test_later_window_shared_hold_and_concurrent_wake(desk):
    d = desk
    d.set(1, 60)
    d.windows.append(QuotaWindow(10080, 3, d.after(7200)))
    one = d.task()
    two = d.task("next")
    d.idle()
    assert not one["dispatched"] and not two["dispatched"] and not d.worker.requests
    assert d.hold() == dict(reason="quota_low", provider="codex", window_minutes=10080,
                            remaining_pct=3, resets_at=d.after(7200), checks_left=4)
    notice, = d.notices()
    for detail in ("worker", "codex", "weekly limit", "3%", "resets ", "another provider", "cancel"):
        assert detail in notice.body
    assert not d.rt.mail.unread(d.rt.mail.member("worker", d.pid)[2])
    d.restart()
    d.rt.quotas(refresh=True)
    d.advance(7200 + MARGIN - 1)
    assert len(d.probes) == 1 and len(d.notices()) == 1 and not d.worker.requests
    d.set(50, 1200, 10080)
    d.now += timedelta(seconds=1)
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda _: d.quota.sweep(), range(12)))
    d.idle()
    assert [req.message for req in d.worker.requests] == ["work", "next"]
    assert d.hold() is None and len(d.probes) == 2
    d.restart()
    assert not d.worker.requests


@pytest.mark.parametrize("pct,age", [(None, 0), (1, 301), (4, 0)])
def test_fresh_unknown_stale_or_above_floor_launch_once(desk, pct, age):
    d = desk
    d.set(pct)
    d.age = age
    assert d.task(wait=True)["reply"]
    assert len(d.probes) == 1


def test_gate_reuses_dashboard_reading_and_refreshes_after_five_minutes(desk):
    d = desk
    d.set(20)
    d.rt.quotas()
    d.set(2)
    d.rt.quotas(refresh=True)
    assert not d.rt.mail.hook("worker", d.pid)
    d.advance(300)
    assert d.task(wait=True)["reply"] and len(d.probes) == 1
    d.advance(1)
    assert not d.task("held")["dispatched"] and len(d.probes) == 2


def test_exhaustion_keeps_identity_checkpoint_queue_and_one_receipt(desk):
    d = desk
    d.set(40)
    native = d.task("first", wait=True)["session"]["provider_session_ref"]
    d.idle()
    gate = api.hold_next_turns(d.ctx, "codex")
    d.worker.fail_next = True
    try:
        task = d.task(model_override="chosen", reasoning_effort="high")
        mid = task["message"]["id"]
        api.wait_until(lambda: d.store.get_message(mid).delivery_state == DeliveryState.DELIVERED)
        d.rt.swarm.save(mid, Checkpoint(sender="worker", project=d.pid, key="step", body="already tested"))
        d.task("queued behind")
    finally:
        gate.touch()
    d.idle()
    assert d.hold()["reason"] == "quota_exhausted"
    assert d.store.get_message(mid).delivery_state == DeliveryState.QUEUED
    assert d.store.get_message_by_key("receipt:" + mid) is None
    assert d.store.get_message_by_key("incident:" + mid) is None
    attempt = d.quota.wait(task["turn"]["id"])["exhausted_process"]
    assert d.store.get_process(attempt).exit_code == 3
    d.restart()
    d.advance(120 + MARGIN - 1)
    assert not d.worker.requests
    d.advance(1)
    resume, later = d.worker.requests
    assert resume.provider_session_id == later.provider_session_id == native
    assert (resume.model, resume.reasoning_effort) == ("chosen", "high")
    assert "Inspect" in resume.message and "Do not repeat" in resume.message and "already tested" in resume.message
    assert later.message == "queued behind"
    assert d.store.get_message(mid).body == "work"
    answer = d.store.get_message_by_key("reply:" + mid)
    assert answer.body == "echo:" + resume.message and answer.body in d.store.get_message_by_key("receipt:" + mid).body
    d.restart()
    assert not d.worker.requests and d.store.get_message(mid).delivery_state == DeliveryState.ANSWERED


def test_real_codex_limit_message_takes_its_reset_from_the_usage_command(tmp_path, monkeypatch):
    # Seen with codex-cli 0.180.0: log noise first, a local time without a zone last, and 1% still reported as left.
    noise = "2029-12-31T20:39:44.504238Z ERROR codex_core::tools::router: failed to find lines: " + "x" * 600
    limit = "You\u2019ve hit your usage limit. Visit https://example.test/usage or try again at Jan 1st, 2030 3:59 AM."
    monkeypatch.setattr(api, "FAKE_PROVIDER", api.FAKE_PROVIDER.replace(
        '"simulated provider failure', json.dumps(noise + "\n" + limit)[:-1]))
    d = Desk(tmp_path)
    try:
        d.set(40)
        d.task("first", wait=True)
        d.idle()
        d.set(1, 3600, 300)
        d.windows.append(QuotaWindow(10080, 75, d.after(9000)))
        d.worker.fail_next = True
        mid = d.task("limited", wait=True)["message"]["id"]
        d.idle()
        held = d.hold()
        assert (held["reason"], held["window_minutes"], held["resets_at"]) == ("quota_exhausted", 300, d.after(3600))
        d.set(100)
        d.advance(3600 + MARGIN)
        assert d.store.get_message(mid).delivery_state == DeliveryState.ANSWERED
    finally:
        d.rt.shutdown()


def test_no_provisional_session_and_no_second_continuation(desk):
    d = desk
    d.worker.fail_next = True
    first = d.task(wait=True)
    assert first["message"]["delivery_state"] == "failed" and not d.hold()
    d.idle()
    d.rt.session_action("worker", "reset", project_id=d.pid)
    d.advance(301)
    d.set(40)
    d.task("confirm", wait=True)
    d.worker.fail_next = True
    mid = d.task("limited", wait=True)["message"]["id"]
    d.worker.fail_next = True
    d.advance(120 + MARGIN)
    assert d.store.get_message(mid).delivery_state == DeliveryState.FAILED
    assert "failed" in d.store.get_message_by_key("receipt:" + mid).body
    d.restart()
    d.advance(3600)
    assert not d.worker.requests


def test_retry_budget_survives_restart_and_follows_changed_reset(desk):
    d = desk
    d.set(1, 90)
    mid = d.task()["message"]["id"]
    d.set(1, 1800)
    new_reset = d.after(1800)
    d.advance(90 + MARGIN)
    assert d.hold()["checks_left"] == 3 and d.hold()["resets_at"] == new_reset
    d.restart()
    d.advance(1800 - 90 - 1)
    assert len(d.probes) == 2
    d.set(None)
    d.advance(1)
    assert d.hold()["checks_left"] == 2
    d.restart()
    d.advance(RECHECK - 1)
    assert len(d.probes) == 3
    d.advance(1)
    assert d.hold()["checks_left"] == 1
    d.restart()
    d.advance(RECHECK)
    assert d.hold() is None and not d.worker.requests
    assert d.store.get_message(mid).delivery_state == DeliveryState.FAILED
    assert "three further checks" in d.store.get_message_by_key("receipt:" + mid).body
    assert d.store.get_message_by_key("incident:" + mid)
    d.restart()
    d.advance(3600)
    assert len(d.probes) == 5 and not d.worker.requests


def test_missing_reset_holds_until_cancelled(desk):
    d = desk
    d.set(0, None)
    mid = d.task()["message"]["id"]
    d.idle()
    assert "No usable reset time" in d.notices()[0].body
    d.restart()
    d.advance(86400)
    assert len(d.probes) == 1 and d.hold()["resets_at"] is None
    with api.TestClient(create_app(d.rt)) as client:
        assert client.post(f"/api/messages/{mid}/cancel-hold").status_code == 200
        assert client.post(f"/api/messages/{mid}/cancel-hold").status_code == 409
        d.idle()
        assert d.store.get_message_by_key("incident:" + mid) is None
        assert d.store.get_message_by_key("receipt:" + mid)
        assert not d.hold() and not d.worker.requests


def test_warn_once_per_agent_window_across_restart(desk):
    d = desk
    d.set(10, 900)
    d.task(wait=True)
    warning = str(d.rt.mail.hook("worker", d.pid))
    assert "checkpoint" in warning and "stop cleanly" in warning and "10% left, resets " in warning
    assert not d.rt.mail.hook("worker", d.pid)
    d.restart()
    assert not d.rt.mail.hook("worker", d.pid)
    d.advance(901)
    d.set(9, 600)
    assert "9%" in str(d.rt.mail.hook("worker", d.pid))
    d.advance(301)
    d.set(5, 7200, 10080)
    assert "weekly limit" in str(d.rt.mail.hook("worker", d.pid))


def test_restart_after_atomic_continuation_claim_never_launches_again(desk, monkeypatch):
    d = desk
    d.set(40)
    d.task("confirm", wait=True)
    d.worker.fail_next = True
    task = d.task(wait=True)
    d.idle()
    tid = task["turn"]["id"]
    with monkeypatch.context() as patch:
        patch.setattr(d.rt, "_dispatch_queued", lambda _: None)
        d.advance(120 + MARGIN)
        d.rt._before_launch(task["session"]["id"], tid)
    with pytest.raises(SessionStateError):
        d.quota.cancel(task["message"]["id"])
    d.restart()
    assert d.store.get_turn(tid).state == TurnState.FAILED and not d.worker.requests


def test_reassign_held_task_and_redeliver_cancelled_work(desk):
    d = desk
    d.set(0)
    mid = d.task()["message"]["id"]
    d.idle()
    notice = d.rt.swarm.capture(mid)
    d.idle()
    d.rt.swarm.decide(d.store.get_message(notice), json.dumps(dict(
        action="replace", name="successor", provider="claude", character="worker", model="chosen", body="handoff",
    )))
    d.idle()
    assert d.store.has_continuation(mid)
    assert any(req.message == "handoff" for req in d.ctx.adapters["claude"].requests)
    old = d.task("other")["message"]["id"]
    d.quota.cancel(old)
    d.idle()
    redeliver(d.rt, d.store.get_message(old))
    assert d.store.has_continuation(old)
    d.restart()
    d.set(90)
    d.advance(600 + MARGIN)
    retry, = d.worker.requests
    assert retry.message == "other" and retry.turn_id != d.store.get_turn_for_message(old).id
    assert d.store.get_message(old).delivery_state == d.store.get_message(mid).delivery_state == DeliveryState.FAILED


def test_ready_before_claim_survives_restart(desk, monkeypatch):
    d = desk
    d.set(1, 90)
    d.task()
    d.idle()
    d.set(70)
    with monkeypatch.context() as patch:
        patch.setattr(d.rt, "_dispatch_queued", lambda _: None)
        d.advance(90 + MARGIN)
    assert not d.worker.requests
    d.set(None)
    d.restart()
    assert len(d.probes) == 2 and len(d.worker.requests) == 1


def test_restart_while_probing_consumes_one_check(desk, monkeypatch):
    d = desk
    d.set(1, 90)
    d.task()
    d.idle()
    d.now += timedelta(seconds=90 + MARGIN)
    with monkeypatch.context() as patch:
        patch.setattr(d.quota, "_probe", lambda _: pytest.fail("simulated exit"))
        with pytest.raises(pytest.fail.Exception, match="simulated exit"):
            d.quota.sweep()
    d.restart()
    d.set(80)
    d.advance(RECHECK - 1)
    assert d.hold()["checks_left"] == 3 and not d.worker.requests
    d.advance(1)
    assert len(d.worker.requests) == 1


def test_separate_profiles_and_pinned_model(desk, monkeypatch):
    d = desk
    profiles = d.root / "profiles"
    (profiles / "codex" / "other").mkdir(parents=True)
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(profiles))
    agent = d.store.create_agent("peer", "codex", account_ref="other")
    d.store.get_or_create_durable_session(agent.id, d.pid)
    d.set(1, 60)
    d.task(model_override="pinned")
    d.idle()
    assert d.rt.send_message("peer", "independent", project_id=d.pid, wait=True)["reply"]
    assert [account for _, account in d.probes] == ["default", "other"]
    with d.store.atomic() as db:
        db.execute("UPDATE agents SET model='changed' WHERE name='worker'")
    d.restart()
    d.set(90)
    d.advance(60 + MARGIN)
    request, = d.worker.requests
    assert request.model == "pinned" and d.probes[-1][1] == "default"


def test_short_window_alone_cannot_confirm_weekly_recovery(desk):
    d = desk
    d.set(0, 90, 10080)
    d.task()
    d.set(80)
    d.advance(90 + MARGIN)
    assert not d.worker.requests and d.hold()["checks_left"] == 3
    d.set(80, 900, 10080)
    d.advance(RECHECK)
    assert len(d.worker.requests) == 1


def test_no_confirmation_when_provider_session_changed(desk):
    d = desk
    d.set(50)
    d.task("first", wait=True)
    d.worker.fail_next = True
    task = d.task(wait=True)
    d.idle()
    d.store.set_provider_session_ref(task["session"]["id"], "different")
    d.restart()
    d.advance(120 + MARGIN)
    assert not d.store.list_processes(state="running")
    assert d.store.get_message(task["message"]["id"]).delivery_state == DeliveryState.FAILED


def test_cancel_while_wake_probe_is_in_flight(desk, monkeypatch):
    d = desk
    d.set(0, 90)
    mid = d.task()["message"]["id"]
    d.idle()
    started, release = Event(), Event()
    real = d.quota._probe

    def probe(key):
        if key[0] == "codex":
            started.set()
            assert release.wait(5)
        return real(key)

    monkeypatch.setattr(d.quota, "_probe", probe)
    d.set(80)
    d.now += timedelta(seconds=90 + MARGIN)
    with ThreadPoolExecutor(max_workers=1) as pool:
        wake = pool.submit(d.quota.sweep)
        try:
            assert started.wait(5)
            d.quota.cancel(mid)
        finally:
            release.set()
        wake.result(5)
    d.idle()
    assert not d.worker.requests and d.store.get_message(mid).delivery_state == DeliveryState.FAILED
    d.restart()
    assert not d.worker.requests
