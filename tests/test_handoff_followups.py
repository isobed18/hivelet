"""Follow a task through its worker's questions, including receipt turns and inbox reads."""

import pytest

from hivelet.continuation import MARGIN
from hivelet.models import TurnState
from hivelet.server import create_app
from test_quota_continuation import Desk
from test_server_api import TestClient, hold_next_turns, wait_until


@pytest.fixture
def desk(tmp_path):
    d = Desk(tmp_path)
    for name, provider in (("Docs", "antigravity"), ("Api", "codex"), ("Owner", "claude")):
        agent = d.store.create_agent(name, provider)
        d.store.get_or_create_durable_session(agent.id, d.pid)
    try:
        yield d
    finally:
        d.rt.shutdown()


def send(d, sender, name, text, **options):
    return d.rt.send_message(name, text, sender=sender, project_id=d.pid, channel="agent",
                             idempotency_key=text, **options)["message"]["id"]


def start(d, sender, name, text):
    gate = hold_next_turns(d.ctx, d.rt.resolve_agent(name).provider)
    mid = send(d, sender, name, text)
    wait_until(lambda: d.store.get_turn_for_message(mid).state is TurnState.RUNNING)
    return mid, gate


def receipts(d, mid):
    return [m for m in d.notices() if m.thread_ref == mid]


def test_docs_finishes_after_api_answers_once_across_restart(desk):
    d = desk
    task, docs = start(d, "lead", "Docs", "still waiting for Api")
    question = send(d, "Docs", "Api", "schema?", intent="ask", dispatch=False)
    docs.touch()
    d.idle()
    interim, = receipts(d, task)
    assert "Docs is still waiting for Api" in interim.body and "woken again" in interim.body
    assert "Decide the next step" not in interim.body
    d.restart()
    d.restart()
    first, final = receipts(d, task)
    assert first.id == interim.id and final.recipient == "lead"
    answer = d.store.get_message_by_key("reply:" + receipts(d, question)[0].id)
    assert answer.body in final.body and "schema?" in answer.body
    assert len(d.notices()) == 3


@pytest.mark.parametrize("cancel", [True, False])
def test_quota_hold_and_live_sender(desk, cancel):
    d = desk
    d.rt.mail.set_live("lead", d.pid, True)
    d.set(0, 60)
    task, docs = start(d, "lead", "Docs", "write docs")
    child = send(d, "Docs", "Api", "schema?")
    docs.touch()
    d.restart()
    assert len(receipts(d, task)) == 1
    d.rt.mail.read("lead", d.pid)
    if cancel:
        d.quota.cancel(child)
        d.idle()
    else:
        d.set(80)
        d.advance(60 + MARGIN)
    final = receipts(d, task)[1]
    assert ("cancelled" if cancel else "schema?") in final.body
    assert [m["id"] for m in d.rt.mail.read("lead", d.pid)["messages"]] == [final.id]


def test_nested_receipt_extends_work_and_failure_propagates_only_up(desk):
    d = desk
    outer, lead = start(d, "Owner", "lead", "coordinate")
    task, docs = start(d, "lead", "Docs", "write")
    lead.touch()
    wait_until(lambda: receipts(d, outer))
    send(d, "Docs", "Api", "first", dispatch=False)
    docs.touch()
    d.idle()
    assert len(receipts(d, outer)) == 1
    gate = hold_next_turns(d.ctx, "antigravity")
    send(d, "Docs", "Api", "first")
    wait_until(lambda: d.rt.mail.host_turn(d.rt.mail.member("Docs", d.pid)[2]))
    d.worker.fail_next = True
    send(d, "Docs", "Api", "second", dispatch=False)
    gate.touch()
    d.idle()
    assert len(receipts(d, task)) == len(receipts(d, outer)) == 1
    send(d, "Docs", "Api", "second")
    d.idle()
    assert len(receipts(d, task)) == len(receipts(d, outer)) == 2
    assert "failed your handoff" in receipts(d, outer)[1].body
    assert len(d.notices()) == 6


def test_last_receipt_read_during_operator_turn_uses_reader_answer(desk):
    d = desk
    task, docs = start(d, "lead", "Docs", "write")
    child = send(d, "Docs", "Api", "schema", dispatch=False)
    docs.touch()
    d.idle()
    gate = hold_next_turns(d.ctx, "antigravity")
    host = d.rt.send_message("Docs", "finished chapter", project_id=d.pid)["message"]["id"]
    wait_until(lambda: d.store.get_turn_for_message(host).state is TurnState.RUNNING)
    send(d, "Docs", "Api", "schema", wait=True)
    assert d.rt.mail.read("Docs", d.pid)["messages"][0]["id"] == receipts(d, child)[0].id
    gate.touch()
    d.idle()
    assert "finished chapter" in receipts(d, task)[1].body
    assert not receipts(d, host)


def test_question_read_before_task_ends_needs_no_followup(desk):
    d = desk
    task, docs = start(d, "lead", "Docs", "write")
    send(d, "Docs", "Api", "schema", intent="ask", wait=True)
    assert d.rt.mail.read("Docs", d.pid)["messages"][0]["intent"] == "receipt"
    docs.touch()
    d.idle()
    only, = receipts(d, task)
    assert "answered your handoff" in only.body
    assert "interim" not in only.body


def test_two_questions_recover_last_receipt_outcome_once(desk, monkeypatch):
    d = desk
    task, docs = start(d, "lead", "Docs", "write")
    send(d, "Docs", "Api", "first", dispatch=False)
    send(d, "Docs", "worker", "second", dispatch=False)
    docs.touch()
    d.idle()
    send(d, "Docs", "worker", "second")
    d.idle()
    interim, = receipts(d, task)
    assert "waiting for Api, worker" in interim.body
    deliver = d.rt._deliver_outcome

    def lose_server(mid):
        if d.store.get_message(mid).channel != "notice":
            deliver(mid)

    monkeypatch.setattr(d.rt, "_deliver_outcome", lose_server)
    send(d, "Docs", "Api", "first")
    d.idle()
    assert len(receipts(d, task)) == 1
    d.restart()
    d.restart()
    _, final = receipts(d, task)
    assert "first" in final.body
    assert len(d.notices()) == 4


def test_orchestrator_working_for_someone_can_finish_after_failure(desk):
    d = desk
    task, lead = start(d, "Owner", "lead", "coordinate")
    send(d, "lead", "Api", "schema", dispatch=False)
    lead.touch()
    d.idle()
    d.worker.fail_next = True
    send(d, "lead", "Api", "schema")
    d.idle()
    _, final = receipts(d, task)
    assert "failed your handoff" in final.body
    assert "profile_capabilities" not in final.body


def test_external_send_cannot_take_the_followup_key(desk):
    with TestClient(create_app(desk.rt)) as client:
        result = client.post("/api/agents/Docs/messages", json={
            "project_id": desk.pid, "body": "early", "idempotency_key": "followup:msg_example",
        })
        assert result.status_code == 422 and "Reserved" in result.json()["detail"]


def test_an_answer_collected_in_the_same_turn_makes_the_task_final(desk):
    d = desk
    task, docs = start(d, "lead", "Docs", "write")
    question = send(d, "Docs", "Api", "first")
    wait_until(lambda: d.rt.mail.collect(question, "Docs")["done"])
    docs.touch()
    d.idle()
    receipt, = receipts(d, task)
    assert "interim" not in receipt.body and "still waiting" not in receipt.body
