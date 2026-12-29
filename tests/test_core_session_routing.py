"""Offline tests for durable sessions, idempotent routing and Agent/Session/Turn/Process separation.

No network, no provider CLIs, no secrets, no real session logs: every ID and body here is synthetic.
"""

from __future__ import annotations

import sqlite3
import threading
from datetime import timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

import hivelet.router as router_module
from hivelet.models import (
    DeliveryState,
    Envelope,
    ProcessState,
    ProviderCapabilities,
    QuotaSnapshot,
    QuotaStatus,
    SessionState,
    TurnState,
    utcnow,
)
from hivelet.router import MessageRouter, UnknownRecipientError
from hivelet.store import (
    IdempotencyConflictError,
    InvalidTransitionError,
    SessionStateError,
    Store,
    StoreError,
)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "hivelet.db"


@pytest.fixture
def store(db_path: Path):
    s = Store(db_path)
    yield s
    s.close()


@pytest.fixture
def world(store: Store):
    """One project, the team agents, plus agents literally named after providers to stress routing."""
    project = store.create_project("demo", repo_url="https://example.invalid/demo.git")
    other = store.create_project("other")
    agents = {
        "atlas": store.create_agent("atlas", "claude", model="model-a", account_ref="acct-1"),
        "forge": store.create_agent("forge", "codex", account_ref="acct-2"),
        "nova": store.create_agent("nova", "agy", account_ref="acct-3"),
        "codex": store.create_agent("codex", "codex", account_ref="acct-2"),
        "claude": store.create_agent("claude", "claude", account_ref="acct-1"),
        "agy": store.create_agent("agy", "agy", account_ref="acct-3"),
    }
    return {"project": project, "other": other, "agents": agents, "router": MessageRouter(store)}


def env(world, recipient: str = "atlas", **kw) -> Envelope:
    kw.setdefault("sender", "owner")
    return Envelope(project_id=kw.pop("project_id", world["project"].id), recipient=recipient, **kw)


def turn_count(store: Store, agent_id: str) -> int:
    return len(store.list_turns(agent_id=agent_id))


# ---------------------------------------------------------------------------------------------- storage


def test_wal_and_foreign_keys_enabled(store: Store):
    assert store.journal_mode == "wal"
    assert store.pragma("journal_mode") == "wal"
    assert store.pragma("foreign_keys") == 1


def test_foreign_keys_are_enforced(store: Store, world):
    with pytest.raises(sqlite3.IntegrityError):
        store.get_or_create_durable_session("agt_missing", world["project"].id)


def test_partial_unique_index_allows_only_one_default_session(store: Store, world):
    a, p = world["agents"]["atlas"], world["project"]
    store.get_or_create_durable_session(a.id, p.id)
    with pytest.raises(sqlite3.IntegrityError), store.atomic() as c:
        c.execute(
            "INSERT INTO sessions (id, agent_id, project_id, state, is_default, created_at, updated_at)"
            " VALUES ('ses_dup', ?, ?, 'idle', 1, 'x', 'x')",
            (a.id, p.id),
        )
    assert len(store.list_sessions(agent_id=a.id)) == 1


# ---------------------------------------------------------------------------------------------- durable sessions


def test_ordinary_prompts_reuse_one_durable_session(store: Store, world):
    r = world["router"]
    results = [r.send(env(world, idempotency_key=f"ui:{i}"), f"prompt {i}") for i in range(10)]
    session_ids = {res.session.id for res in results}
    assert len(session_ids) == 1
    assert {res.turn.session_id for res in results} == session_ids
    assert len(store.list_sessions(agent_id=world["agents"]["atlas"].id)) == 1
    assert turn_count(store, world["agents"]["atlas"].id) == 10


def test_dms_channels_and_surfaces_share_the_durable_session(world):
    r = world["router"]
    surfaces = [
        dict(channel="slack", is_dm=False, thread_ref="C1/100.1"),
        dict(channel="slack", is_dm=True, thread_ref="D9/200.2"),
        dict(channel="ui", is_dm=True),
        dict(channel="api"),
        dict(channel="agent", sender="nova"),
    ]
    sessions = {r.send(env(world, idempotency_key=f"s:{i}", **kw), "hello").session.id for i, kw in enumerate(surfaces)}
    assert len(sessions) == 1


def test_thread_replies_reuse_session(world):
    r = world["router"]
    first = r.send(env(world, channel="slack", thread_ref="C1/100.0", idempotency_key="slack:C1:100.0"), "start")
    for i in range(1, 4):
        reply = r.send(
            env(world, channel="slack", thread_ref="C1/100.0", idempotency_key=f"slack:C1:100.{i}"), f"reply {i}"
        )
        assert reply.session.id == first.session.id
    other_thread = r.send(env(world, channel="slack", thread_ref="C1/999.0", idempotency_key="slack:C1:999.0"), "x")
    assert other_thread.session.id == first.session.id


def test_retry_with_same_key_is_deduplicated_without_new_turn(store: Store, world):
    r = world["router"]
    key = MessageRouter.idempotency_key("slack", "C1", "100.1")
    first = r.send(env(world, idempotency_key=key), "do the thing")
    for _ in range(3):
        again = r.send(env(world, idempotency_key=key), "do the thing")
        assert again.deduplicated is True
        assert again.message.id == first.message.id
        assert again.turn.id == first.turn.id
        assert again.session.id == first.session.id
    assert first.deduplicated is False
    assert len(store.list_messages()) == 1
    assert turn_count(store, world["agents"]["atlas"].id) == 1


def test_reconnect_with_fresh_store_instance_reuses_session_and_dedupes(db_path: Path):
    s1 = Store(db_path)
    p = s1.create_project("demo")
    s1.create_agent("atlas", "claude")
    first = MessageRouter(s1).send(
        Envelope(project_id=p.id, sender="owner", recipient="atlas", idempotency_key="slack:C1:1.0"), "hi"
    )
    s1.close()  # process restart / reconnect

    s2 = Store(db_path)
    try:
        r2 = MessageRouter(s2)
        redelivered = r2.send(
            Envelope(project_id=p.id, sender="owner", recipient="atlas", idempotency_key="slack:C1:1.0"), "hi"
        )
        assert redelivered.deduplicated and redelivered.message.id == first.message.id
        nxt = r2.send(
            Envelope(project_id=p.id, sender="owner", recipient="atlas", idempotency_key="slack:C1:2.0"), "next"
        )
        assert nxt.session.id == first.session.id
        assert len(s2.list_sessions()) == 1
    finally:
        s2.close()


def test_model_override_is_recorded_per_turn_without_new_session(store: Store, world):
    r = world["router"]
    base = r.send(env(world, idempotency_key="k1"), "normal")
    override = r.send(env(world, idempotency_key="k2", model="model-b"), "use another model")
    assert override.session.id == base.session.id
    assert base.turn.model is None and override.turn.model == "model-b"
    assert store.get_agent(world["agents"]["atlas"].id).model == "model-a"  # agent config never swapped


def test_busy_session_queues_next_turn_instead_of_forking(store: Store, world):
    r = world["router"]
    running = r.send(env(world, idempotency_key="k1"), "long task")
    r.deliver(running.message.id)
    steer = r.send(env(world, idempotency_key="k2", model="model-b"), "also consider X")
    assert steer.session.id == running.session.id  # contrast: Orbit forks '<slug>-worker' here
    assert [m.id for m in r.queued_for(running.session.id)] == [steer.message.id]
    assert len(store.list_sessions(agent_id=world["agents"]["atlas"].id)) == 1


def test_failure_never_rotates_session(store: Store, world):
    r = world["router"]
    res = r.send(env(world, idempotency_key="k1"), "x")
    r.deliver(res.message.id)
    failed = r.fail(res.message.id, error="provider exited 1 with empty stdout")
    assert failed.delivery_state is DeliveryState.FAILED
    assert store.get_turn(res.turn.id).state is TurnState.FAILED
    session = store.get_session(res.session.id)
    assert session.state is SessionState.IDLE and session.is_default
    assert r.send(env(world, idempotency_key="k2"), "y").session.id == res.session.id


def test_sessions_are_scoped_per_agent_and_project(world):
    r = world["router"]
    a1 = r.send(env(world, "atlas", idempotency_key="1"), "x").session
    a2 = r.send(env(world, "atlas", project_id=world["other"].id, idempotency_key="2"), "x").session
    f1 = r.send(env(world, "forge", idempotency_key="3"), "x").session
    assert len({a1.id, a2.id, f1.id}) == 3
    assert (a1.agent_id, a1.project_id) == (world["agents"]["atlas"].id, world["project"].id)


def test_concurrent_get_or_create_yields_single_session(store: Store, world):
    a, p = world["agents"]["atlas"], world["project"]
    ids: list[str] = []
    barrier = threading.Barrier(8)

    def worker():
        barrier.wait()
        ids.append(store.get_or_create_durable_session(a.id, p.id).id)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(ids)) == 1


# ---------------------------------------------------------------------------------------------- explicit lifecycle


def test_explicit_new_session_becomes_default_and_keeps_old(store: Store, world):
    r, a, p = world["router"], world["agents"]["atlas"], world["project"]
    old = r.send(env(world, idempotency_key="1"), "x").session
    new = store.create_new_session(a.id, p.id, reason="owner asked for a fresh context")
    assert new.id != old.id and new.is_default and new.supersedes_session_id == old.id
    old_now = store.get_session(old.id)
    assert not old_now.is_default and old_now.state is SessionState.IDLE
    assert store.get_or_create_durable_session(a.id, p.id).id == new.id
    assert r.send(env(world, idempotency_key="2"), "y").session.id == new.id


def test_reset_retires_session_and_interrupts_open_work(store: Store, world):
    r = world["router"]
    running = r.send(env(world, idempotency_key="1"), "running")
    r.deliver(running.message.id)
    queued = r.send(env(world, idempotency_key="2"), "queued")

    replacement = store.reset_session(running.session.id, reason="explicit reset")
    old = store.get_session(running.session.id)
    assert old.state is SessionState.RESET and not old.is_default and old.ended_at is not None
    assert replacement.is_default and replacement.supersedes_session_id == old.id
    for res in (running, queued):
        assert store.get_turn(res.turn.id).state is TurnState.INTERRUPTED
        assert store.get_message(res.message.id).delivery_state is DeliveryState.FAILED
    assert r.send(env(world, idempotency_key="3"), "after").session.id == replacement.id
    with pytest.raises(SessionStateError):
        store.resume_session(old.id)
    with pytest.raises(SessionStateError):
        store.reset_session(old.id, reason="again")


def test_stop_is_final_until_explicit_resume(store: Store, world):
    r, a, p = world["router"], world["agents"]["atlas"], world["project"]
    res = r.send(env(world, idempotency_key="1"), "work")
    r.deliver(res.message.id)
    stopped = store.stop_session(res.session.id, reason="owner stop")
    assert stopped.state is SessionState.STOPPED
    assert store.get_turn(res.turn.id).state is TurnState.INTERRUPTED
    assert store.get_message(res.message.id).delivery_state is DeliveryState.FAILED

    # A late result from the killed process cannot resurrect the turn (contrast: Orbit rotates + re-runs).
    with pytest.raises(InvalidTransitionError):
        r.answer(res.message.id, reply_body="late output")
    assert store.stop_session(res.session.id).state is SessionState.STOPPED  # idempotent

    # No churn: the stopped default is returned, not replaced; new work queues but cannot start.
    assert store.get_or_create_durable_session(a.id, p.id).id == res.session.id
    waiting = r.send(env(world, idempotency_key="2"), "queued while stopped")
    assert waiting.session.id == res.session.id
    with pytest.raises(SessionStateError):
        r.deliver(waiting.message.id)
    assert store.get_message(waiting.message.id).delivery_state is DeliveryState.QUEUED  # rolled back
    assert store.get_turn(waiting.turn.id).state is TurnState.QUEUED

    resumed = store.resume_session(res.session.id)
    assert resumed.id == res.session.id and resumed.state is SessionState.IDLE and resumed.ended_at is None
    assert r.deliver(waiting.message.id).delivery_state is DeliveryState.DELIVERED
    assert len(store.list_sessions(agent_id=a.id)) == 1


def test_provider_session_ref_survives_stop_and_resume(store: Store, world):
    s = world["router"].send(env(world, idempotency_key="1"), "x").session
    store.set_provider_session_ref(s.id, "native-0000")
    store.stop_session(s.id)
    assert store.resume_session(s.id).provider_session_ref == "native-0000"


# ---------------------------------------------------------------------------------------------- idempotency


@pytest.mark.parametrize(("channel", "retry_channel", "retry_thread", "conflict"), [
    ("agent", "agent", "a", False),
    ("agent", "agent", "b", True),
    ("agent", "cli", "a", True),
    ("cli", "agent", "a", True),
    ("cli", "web", "b", False),
])
def test_delivery_retry_scope(world, channel, retry_channel, retry_thread, conflict):
    def send(surface, ref):
        return world["router"].send(env(world, channel=surface, thread_ref=ref, idempotency_key="retry"), "same body")

    original = send(channel, "a")
    if conflict:
        with pytest.raises(IdempotencyConflictError):
            send(retry_channel, retry_thread)
    else:
        retry = send(retry_channel, retry_thread)
        assert retry.deduplicated and retry.message.id == original.message.id


def test_same_key_different_content_is_a_conflict(store: Store, world):
    r = world["router"]
    r.send(env(world, idempotency_key="k"), "original")
    with pytest.raises(IdempotencyConflictError):
        r.send(env(world, idempotency_key="k"), "different body")
    with pytest.raises(IdempotencyConflictError):
        r.send(env(world, "forge", idempotency_key="k"), "original")
    assert len(store.list_messages()) == 1


def test_duplicate_after_answer_returns_final_state_without_requeue(store: Store, world):
    r = world["router"]
    res = r.send(env(world, idempotency_key="k"), "x")
    r.deliver(res.message.id)
    r.answer(res.message.id)
    dup = r.send(env(world, idempotency_key="k"), "x")
    assert dup.deduplicated and dup.message.delivery_state is DeliveryState.ANSWERED
    assert dup.turn.state is TurnState.COMPLETED
    assert turn_count(store, world["agents"]["atlas"].id) == 1


def test_no_key_means_no_dedupe(store: Store, world):
    r = world["router"]
    a = r.send(env(world), "same")
    b = r.send(env(world), "same")
    assert a.message.id != b.message.id and not a.deduplicated and not b.deduplicated
    assert a.session.id == b.session.id


def test_idempotency_key_helper():
    assert MessageRouter.idempotency_key("slack", "C1", "100.1") == "slack:C1:100.1"
    with pytest.raises(ValueError):
        MessageRouter.idempotency_key("slack", "C1", "")
    with pytest.raises(ValueError):
        MessageRouter.idempotency_key("slack")


# ---------------------------------------------------------------------------------------------- routing


def test_explicit_recipient_wins_over_provider_names_in_text(store: Store, world):
    body = "ask codex and claude to check agy — cc @forge @nova @all orbit <!here>"
    res = world["router"].send(env(world, "atlas", idempotency_key="k"), body)
    atlas = world["agents"]["atlas"]
    assert res.message.recipient == "atlas" and res.message.recipient_agent_id == atlas.id
    assert res.turn.agent_id == atlas.id
    for name, agent in world["agents"].items():
        expected = 1 if name == "atlas" else 0
        assert turn_count(store, agent.id) == expected, name
        assert len(store.list_sessions(agent_id=agent.id)) == expected, name
    assert len(store.list_messages()) == 1


def test_body_is_stored_byte_for_byte(store: Store, world):
    body = "  <@U123> **bold** `code`\n\tline 2 — ünïcødé 🚀 @codex /compact  \n"
    res = world["router"].send(env(world, idempotency_key="k"), body)
    assert res.message.body == body
    assert store.get_message(res.message.id).body == body


def test_unknown_recipient_fails_loudly_and_persists_nothing(store: Store, world):
    with pytest.raises(UnknownRecipientError):
        world["router"].send(env(world, "ghost", idempotency_key="k"), "please route me to atlas")
    assert store.list_messages() == [] and store.list_sessions() == []


def test_recipient_lookup_is_case_insensitive_exact_name(world):
    res = world["router"].send(env(world, "Atlas", idempotency_key="k"), "x")
    assert res.message.recipient_agent_id == world["agents"]["atlas"].id


def test_envelope_requires_explicit_recipient(world):
    with pytest.raises(ValidationError):
        Envelope(project_id=world["project"].id, sender="owner", recipient="  ")


def test_router_never_inspects_message_text():
    src = Path(router_module.__file__).read_text(encoding="utf-8")
    assert "import re" not in src and "re.compile" not in src


# ---------------------------------------------------------------------------------------------- delivery states


def test_delivery_lifecycle_with_verbatim_reply(store: Store, world):
    r = world["router"]
    res = r.send(env(world, is_dm=True, channel="ui", idempotency_key="k"), "status?")
    assert res.message.delivery_state is DeliveryState.QUEUED and res.turn.state is TurnState.QUEUED

    delivered = r.deliver(res.message.id)
    assert delivered.delivery_state is DeliveryState.DELIVERED
    assert store.get_turn(res.turn.id).state is TurnState.RUNNING
    assert store.get_session(res.session.id).state is SessionState.ACTIVE

    answered, reply = r.answer(res.message.id, reply_body="all green")
    assert answered.delivery_state is DeliveryState.ANSWERED
    assert store.get_turn(res.turn.id).state is TurnState.COMPLETED
    assert store.get_session(res.session.id).state is SessionState.IDLE
    assert reply.body == "all green" and reply.in_reply_to == res.message.id
    assert (reply.sender, reply.recipient, reply.is_dm) == ("atlas", "owner", True)
    assert store.get_turn_for_message(reply.id) is None  # replies never trigger work
    assert [m.id for m in store.dm_history("owner", "atlas")] == [res.message.id, reply.id]


def test_fail_from_queued_and_from_delivered(store: Store, world):
    r = world["router"]
    q = r.send(env(world, idempotency_key="1"), "a")
    assert r.fail(q.message.id, error="no capacity").delivery_state is DeliveryState.FAILED
    assert store.get_turn(q.turn.id).state is TurnState.FAILED
    d = r.send(env(world, idempotency_key="2"), "b")
    r.deliver(d.message.id)
    assert r.fail(d.message.id, error="exit 1").error == "exit 1"


def test_invalid_transitions_are_rejected_atomically(store: Store, world):
    r = world["router"]
    res = r.send(env(world, idempotency_key="k"), "x")
    with pytest.raises(InvalidTransitionError):
        r.answer(res.message.id)  # queued -> answered is not allowed
    assert store.get_message(res.message.id).delivery_state is DeliveryState.QUEUED
    assert store.get_turn(res.turn.id).state is TurnState.QUEUED
    r.deliver(res.message.id)
    with pytest.raises(InvalidTransitionError):
        r.deliver(res.message.id)
    r.answer(res.message.id)
    with pytest.raises(InvalidTransitionError):
        r.fail(res.message.id, error="too late")
    assert store.get_message(res.message.id).delivery_state is DeliveryState.ANSWERED


# ---------------------------------------------------------------------------------------------- separation


def test_agent_session_turn_process_are_distinct_linked_records(store: Store, world):
    r, atlas = world["router"], world["agents"]["atlas"]
    first = r.send(env(world, idempotency_key="1"), "one")
    proc1 = store.register_process(
        atlas.id, session_id=first.session.id, pid=4242, command=["cli", "-p"], pid_create_time=1.5
    )
    r.deliver(first.message.id, process_id=proc1.id)
    r.answer(first.message.id)
    store.end_process(proc1.id, exit_code=0)

    second = r.send(env(world, idempotency_key="2"), "two")
    proc2 = store.register_process(atlas.id, session_id=second.session.id, pid=4343)
    r.deliver(second.message.id, process_id=proc2.id)

    t1, t2 = store.get_turn(first.turn.id), store.get_turn(second.turn.id)
    assert atlas.id.startswith("agt_") and first.session.id.startswith("ses_")
    assert t1.id.startswith("trn_") and proc1.id.startswith("prc_") and first.message.id.startswith("msg_")
    assert t1.session_id == t2.session_id == first.session.id  # process churn != session churn
    assert (t1.process_id, t2.process_id) == (proc1.id, proc2.id)
    assert (t1.message_id, t2.message_id) == (first.message.id, second.message.id)
    assert t1.agent_id == atlas.id
    p1 = store.get_process(proc1.id)
    assert p1.state is ProcessState.EXITED and p1.exit_code == 0 and p1.command == ["cli", "-p"]
    assert p1.pid_create_time == 1.5
    assert [p.id for p in store.list_processes(session_id=first.session.id, state=ProcessState.RUNNING)] == [proc2.id]


def test_process_must_belong_to_turn_agent(store: Store, world):
    r = world["router"]
    res = r.send(env(world, idempotency_key="1"), "x")
    foreign = store.register_process(world["agents"]["forge"].id, session_id=None, pid=1)
    with pytest.raises(StoreError):
        r.deliver(res.message.id, process_id=foreign.id)
    assert store.get_message(res.message.id).delivery_state is DeliveryState.QUEUED


def test_process_end_is_terminal(store: Store, world):
    p = store.register_process(world["agents"]["atlas"].id, session_id=None, pid=7)
    assert store.end_process(p.id, state=ProcessState.KILLED).state is ProcessState.KILLED
    with pytest.raises(InvalidTransitionError):
        store.end_process(p.id, state=ProcessState.EXITED)
    with pytest.raises(InvalidTransitionError):
        store.end_process(p.id, state=ProcessState.RUNNING)


# ---------------------------------------------------------------------------------------------- queries


def test_timeline_and_message_filters(store: Store, world):
    r, p = world["router"], world["project"]
    m1 = r.send(env(world, "atlas", channel="slack", thread_ref="T1", idempotency_key="1"), "a").message
    m2 = r.send(env(world, "forge", channel="slack", thread_ref="T1", idempotency_key="2"), "b").message
    m3 = r.send(env(world, "nova", is_dm=True, channel="ui", idempotency_key="3"), "c").message
    m4 = r.send(env(world, "atlas", project_id=world["other"].id, idempotency_key="4"), "d").message
    r.deliver(m2.id)

    assert [m.id for m in store.timeline(p.id)] == [m1.id, m2.id, m3.id]
    assert [m.id for m in store.timeline(p.id, limit=2)] == [m2.id, m3.id]  # newest N, oldest-first
    assert [m.id for m in store.list_messages(thread_ref="T1")] == [m1.id, m2.id]
    assert [m.id for m in store.list_messages(dm_only=True)] == [m3.id]
    assert [m.id for m in store.list_messages(delivery_state=DeliveryState.DELIVERED)] == [m2.id]
    assert [m.id for m in store.list_messages(provider="codex")] == [m2.id]
    assert [m.id for m in store.list_messages(participant="atlas")] == [m1.id, m4.id]
    assert [m.id for m in store.list_messages(participant="atlas", project_id=p.id)] == [m1.id]


def test_session_and_agent_filters_by_project_provider_and_status(store: Store, world):
    r, p = world["router"], world["project"]
    busy = r.send(env(world, "atlas", idempotency_key="1"), "x")
    r.send(env(world, "forge", idempotency_key="2"), "y")
    r.send(env(world, "nova", project_id=world["other"].id, idempotency_key="3"), "z")
    r.deliver(busy.message.id)

    assert {s.agent_id for s in store.list_sessions(project_id=p.id)} == {
        world["agents"]["atlas"].id,
        world["agents"]["forge"].id,
    }
    assert [s.id for s in store.list_sessions(states=[SessionState.ACTIVE])] == [busy.session.id]
    assert len(store.list_sessions(provider="codex")) == 1
    assert len(store.list_sessions(states=["idle"], default_only=True)) == 2

    assert [a.name for a in store.list_agents(project_id=p.id)] == ["atlas", "forge"]
    assert [a.name for a in store.list_agents(status="active")] == ["atlas"]
    assert [a.name for a in store.list_agents(project_id=p.id, status="idle")] == ["forge"]
    assert [a.name for a in store.list_agents(provider="agy")] == ["agy", "nova"]
    with pytest.raises(ValueError):
        store.list_agents(status="busy")


def test_conversation_history_includes_turns_and_replies(store: Store, world):
    r = world["router"]
    q = r.send(env(world, idempotency_key="1"), "question")
    r.deliver(q.message.id)
    _, reply = r.answer(q.message.id, reply_body="answer")
    r.send(env(world, "forge", idempotency_key="2"), "unrelated")
    convo = store.conversation(q.session.id)
    assert [(m.body, t.id if t else None) for m, t in convo] == [("question", q.turn.id), ("answer", None)]
    assert reply.id == convo[1][0].id


# ---------------------------------------------------------------------------------------------- quota & caps


def test_quota_is_honest_unknown_stale_and_never_blended(store: Store):
    assert store.latest_quota("claude", "acct-1").status is QuotaStatus.UNKNOWN
    now = utcnow()
    store.record_quota(
        QuotaSnapshot(
            provider="claude",
            account_ref="acct-1",
            status=QuotaStatus.KNOWN,
            window="5h",
            used_pct=40.0,
            observed_at=now,
            source="cli:/usage",
        )
    )
    assert store.latest_quota("claude", "acct-1", now=now).used_pct == 40.0
    assert store.latest_quota("claude", "acct-2").status is QuotaStatus.UNKNOWN  # other account: not blended
    assert store.latest_quota("codex", "acct-1").status is QuotaStatus.UNKNOWN  # other provider: not blended
    later = now + timedelta(hours=1)
    assert store.latest_quota("claude", "acct-1", now=later).status is QuotaStatus.STALE


def test_quota_snapshot_validation_refuses_guesses():
    with pytest.raises(ValidationError):
        QuotaSnapshot(provider="codex", account_ref="a", status=QuotaStatus.UNKNOWN, used_pct=10)
    with pytest.raises(ValidationError):
        QuotaSnapshot(provider="codex", account_ref="a", status=QuotaStatus.KNOWN, used_pct=10)  # no source
    with pytest.raises(ValidationError):
        QuotaSnapshot(
            provider="codex",
            account_ref="a",
            status=QuotaStatus.KNOWN,
            used_pct=120,
            observed_at=utcnow(),
            source="cli",
        )


def test_provider_capabilities_defaults_are_conservative():
    caps = ProviderCapabilities(provider="agy", native_resume=False)
    assert caps.mid_turn_steer is False and caps.quota_source is None and caps.headless is True


def test_key_colliding_with_a_reply_is_a_conflict(world):
    r = world["router"]
    q = r.send(env(world, idempotency_key="1"), "q")
    r.deliver(q.message.id)
    _, reply = r.answer(q.message.id, reply_body="a")
    with pytest.raises(IdempotencyConflictError):
        r.send(
            Envelope(
                project_id=world["project"].id, sender="atlas", recipient="owner", idempotency_key=reply.idempotency_key
            ),
            "a",
        )
