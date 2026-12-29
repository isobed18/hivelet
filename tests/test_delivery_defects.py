"""Work that was lost, stuck or held without anyone being told. Offline, with the fake providers."""

from __future__ import annotations

import json

import pytest

from hivelet import continuation
from hivelet.adapters import AntigravityAdapter, ClaudeAdapter, CodexAdapter
from hivelet.continuation import MARGIN
from hivelet.models import DeliveryState, TurnState
from hivelet.quota import QuotaWindow
from hivelet.store import SessionStateError
from test_quota_continuation import desk  # noqa: F401
from test_server_api import env, hold_next_turns, send, team, wait_until  # noqa: F401


def receipts(d):
    return [m.body for m in d.store.timeline(d.pid) if m.channel == "notice" and m.body.startswith("Receipt:")]


def start_busy(d, body="long work"):
    """A task from lead that runs until the server or an operator ends it."""
    d.set(90)
    d.worker.hold = d.root / "never"
    sent = d.task(body)
    turn = sent["turn"]["id"]
    for _ in range(500):
        if d.store.get_turn(turn).state is TurnState.RUNNING:
            return sent["message"]["id"]
        d.rt.wait_for_turn(turn, 0.02)
    raise AssertionError("the task did not start")


def test_clean_shutdown_tells_the_sender_like_a_crash_does(desk):  # noqa: F811
    d = desk
    start_busy(d)
    d.rt.shutdown()
    d.open()
    d.rt.start()
    d.idle()
    text, = receipts(d)
    assert "failed your handoff" in text and "shut down mid-turn" in text
    d.restart()
    assert len(receipts(d)) == 1


def test_clean_shutdown_releases_mail_the_reader_had_taken(desk):  # noqa: F811
    d = desk
    start_busy(d)
    question = d.task("a question", intent="ask", dispatch=False)["message"]["id"]
    assert [m["id"] for m in d.rt.mail.read("worker", d.pid)["messages"]] == [question]
    d.rt.shutdown()
    d.open()
    assert d.store.get_message(question).delivery_state is DeliveryState.FAILED
    assert len(receipts(d)) == 2


@pytest.mark.parametrize("action", ["stop", "reset"])
def test_ending_a_session_tells_the_sender_of_the_aborted_task(desk, action):  # noqa: F811
    d = desk
    start_busy(d)
    d.rt.session_action("worker", action, project_id=d.pid)
    d.idle()
    text, = receipts(d)
    assert "failed your handoff" in text and f"session {'stopped' if action == 'stop' else 'reset'}" in text


def test_removing_an_agent_tells_the_senders_of_its_queue(desk):  # noqa: F811
    d = desk
    d.task(dispatch=False)
    d.rt.remove_agent(d.pid, "worker")
    d.idle()
    text, = receipts(d)
    assert "removed by the operator" in text


def test_interrupting_a_task_tells_its_sender(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.task("first", wait=True)
    start_busy(d)
    d.worker.hold = None
    d.rt.send_message("worker", "do this instead", project_id=d.pid, steering_mode="interrupt_and_resume", wait=True)
    d.idle()
    assert any("failed your handoff" in text and "interrupt" in text for text in receipts(d))


def test_answer_text_about_limits_is_not_a_quota_hold(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.task("first", wait=True)
    parse = d.worker.parse_result

    def fail(request, **output):
        output.update(stderr="stream disconnected", returncode=1)
        result = parse(request, **output)
        return type(result)(**{**result.__dict__, "response": "I fixed the 429 rate limit handling."})

    d.worker.parse_result = fail
    message = d.task(wait=True)["message"]["id"]
    d.idle()
    assert d.store.get_message(message).delivery_state is DeliveryState.FAILED
    assert d.hold() is None


def test_error_while_settling_does_not_leave_a_turn_running(desk, monkeypatch):  # noqa: F811
    d = desk
    d.set(90)
    monkeypatch.setattr(d.quota, "exhausted", lambda *_: 1 / 0)
    d.worker.fail_next = True
    message = d.task(wait=True)["message"]["id"]
    d.idle()
    assert d.store.get_message(message).delivery_state is DeliveryState.FAILED
    assert len(receipts(d)) == 1


def test_joining_shows_a_task_held_before_it_started(desk):  # noqa: F811
    d = desk
    d.set(1)
    message = d.task()["message"]["id"]
    assert d.hold()
    d.rt.mail.set_live("worker", d.pid, True)
    assert [m["id"] for m in d.rt.mail.read("worker", d.pid)["messages"]] == [message]
    d.advance(600 + MARGIN)
    assert not d.worker.requests and d.store._all("SELECT * FROM quota_holds") == []


def test_joining_is_refused_while_a_task_waits_mid_way(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.task("first", wait=True)
    d.worker.fail_next = True
    d.task(wait=True)
    assert d.hold()["reason"] == "quota_exhausted"
    with pytest.raises(SessionStateError, match="cancel"):
        d.rt.mail.set_live("worker", d.pid, True)


def test_stopped_session_does_not_keep_probing(desk):  # noqa: F811
    d = desk
    d.set(1)
    d.task()
    d.rt.session_action("worker", "stop", project_id=d.pid)
    d.set(90)
    d.advance(600 + MARGIN)
    probes = len(d.probes)
    for _ in range(5):
        d.advance(601)
    assert len(d.probes) == probes
    d.rt.session_action("worker", "resume", project_id=d.pid)
    d.idle()
    assert [r.message for r in d.worker.requests] == ["work"]


# ---------------------------------------------------------------- one retry for receipts, notices and reports


def ago(d):
    """Let the retry delay pass."""
    d.store._conn.execute("UPDATE redeliveries SET not_before=0 WHERE not_before IS NOT NULL")
    d.rt.mail.sweep()
    d.idle()


def lead_requests(d):
    return [r.message for r in d.ctx.adapters["claude"].requests]


def waiting_for(d, name):
    return [m.body for m in d.rt.mail.unread(d.rt.mail.member(name, d.pid)[2])]


def test_failed_receipt_is_delivered_again_once_after_a_restart(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.rt.send_message("lead", "hello", project_id=d.pid, wait=True)
    d.ctx.adapters["claude"].fail_next = True
    d.quota.exhausted = lambda *_: (False, False)  # any failure that is not a limit
    d.task(wait=True)
    d.idle()
    assert len(lead_requests(d)) == 2
    d.rt.mail.sweep()  # too early
    d.restart()
    assert lead_requests(d) == []
    ago(d)
    text, = lead_requests(d)
    assert text.startswith("Receipt: worker answered")
    ago(d)
    assert len(lead_requests(d)) == 1 and waiting_for(d, "lead") == []


def test_receipt_cut_off_by_a_clean_shutdown_is_delivered_again(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.rt.send_message("lead", "hello", project_id=d.pid, wait=True)
    d.ctx.adapters["claude"].hold = d.root / "never"
    message = d.task(wait=True)["message"]["id"]
    receipt = d.store.get_turn_for_message(d.store.get_message_by_key(f"receipt:{message}").id).id
    for _ in range(500):
        if d.store.get_turn(receipt).state is TurnState.RUNNING:
            break
        d.rt.wait_for_turn(receipt, 0.02)
    d.rt.shutdown()
    d.open()
    d.rt.start()
    ago(d)
    text, = lead_requests(d)
    assert text.startswith("Receipt: worker answered")


def test_second_failure_parks_the_content_and_tells_the_orchestrator_once(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.quota.exhausted = lambda *_: (False, False)
    d.rt.send_message("worker", "hello", project_id=d.pid, wait=True)
    d.worker.fail_next = True
    d.rt.send_message("worker", "the build is green", project_id=d.pid, sender="lead", channel="agent",
                      intent="report", idempotency_key="r")
    report = d.store.get_message_by_key("r")
    d.rt._dispatch(d.rt.resolve_agent("worker"), d.store.get_session(report.session_id), report,
                   d.store.get_turn_for_message(report.id), None, wake=True)
    d.idle()
    d.worker.fail_next = True
    ago(d)
    for _ in range(3):
        ago(d)
    assert len(d.worker.requests) == 3
    assert waiting_for(d, "worker") == ["the build is green"]
    notice, = [m for m in d.notices() if "could not be delivered" in m.body]
    assert notice.recipient == "lead" and report.id in notice.body and "simulated" not in notice.body
    worker = next(a for a in d.rt.overview(d.pid, include_quotas=False)["agents"] if a["name"] == "worker")
    assert worker["status"] == "failed" and "usage limit" in worker["last_error"]
    d.restart()
    ago(d)
    assert not d.worker.requests


def test_orchestrators_own_lost_receipt_does_not_start_a_chain(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.quota.exhausted = lambda *_: (False, False)
    d.rt.send_message("lead", "hello", project_id=d.pid, wait=True)
    for _ in range(2):
        d.ctx.adapters["claude"].fail_next = True
        if _ == 0:
            d.task(wait=True)
            d.idle()
        else:
            ago(d)
    for _ in range(3):
        ago(d)
    assert len(lead_requests(d)) == 3
    assert len(waiting_for(d, "lead")) == 1


def test_a_task_is_never_repeated(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.quota.exhausted = lambda *_: (False, False)
    d.worker.fail_next = True
    message = d.task(wait=True)["message"]["id"]
    d.idle()
    ago(d)
    assert len(d.worker.requests) == 1
    assert d.store.get_message(message).delivery_state is DeliveryState.FAILED


def test_folded_report_survives_the_failed_turn_that_carried_it(env, team, monkeypatch):  # noqa: F811
    rt, pid = env.runtime, team.project["id"]
    rt._wake_sweeper.set()
    rt.edit_root, rt.full_access, rt.port = team.root.resolve(), True, 18790
    send(env.client, "forge", pid, "hello", wait=True)
    send(env.client, "forge", pid, "branch is ready", sender="atlas", channel="agent", intent="report",
         idempotency_key="r")
    env.adapters["codex"].fail_next = True
    carrier = send(env.client, "forge", pid, "do it", wait=True)
    assert rt.wait_idle(10)
    assert carrier["message"]["delivery_state"] == "failed"
    report = rt.store.get_message_by_key("r")
    assert report.delivery_state is DeliveryState.QUEUED
    rt.store._conn.execute("UPDATE redeliveries SET not_before=0")
    rt.mail.sweep()
    assert rt.wait_idle(10)
    assert "branch is ready" in rt.store.get_message_by_key("reply:" + report.id).body


# ---------------------------------------------------------------- order within one session


def test_later_task_on_another_model_does_not_overtake_a_held_one(desk, monkeypatch):  # noqa: F811
    d = desk
    monkeypatch.setattr(continuation, "model_group", lambda _, model: model or "")
    d.windows = [QuotaWindow(300, 1, d.after(600), "big"), QuotaWindow(300, 90, d.after(600), "small")]
    first = d.task("first", model_override="big")["message"]["id"]
    d.task("second", model_override="small")
    d.idle()
    assert not d.worker.requests
    d.windows = [QuotaWindow(300, 90, d.after(1200), "big"), QuotaWindow(300, 90, d.after(1200), "small")]
    d.advance(600 + MARGIN)
    assert [r.message for r in d.worker.requests] == ["first", "second"]
    # Cancelling the held task releases the one behind it.
    d.windows = [QuotaWindow(300, 1, d.after(600), "big"), QuotaWindow(300, 90, d.after(600), "small")]
    d.now += continuation.FRESH * 2
    first = d.task("third", model_override="big")["message"]["id"]
    d.task("fourth", model_override="small")
    assert len(d.worker.requests) == 2
    d.quota.cancel(first)
    d.idle()
    assert [r.message for r in d.worker.requests][2:] == ["fourth"]


# ---------------------------------------------------------------- first contact with a CLI that is not logged in


def claude_logged_out(request, **_):
    return ClaudeAdapter().parse_result(request, stderr="", returncode=1, stdout=json.dumps({
        "type": "result", "subtype": "success", "is_error": True, "session_id": request.provider_session_id or "x",
        "api_error": "no_credential", "result": "Not logged in \u00b7 Please run /login"}))


def codex_logged_out(request, **_):
    return CodexAdapter().parse_result(request, stdout="", returncode=1, stderr=(
        "WARNING: proceeding, even though we could not create PATH aliases\n"
        "Error: Not logged in. Run `codex login` or set CODEX_API_KEY.\n"))


def agy_logged_out(request, **_):
    return AntigravityAdapter().parse_result(
        request, stdout="", returncode=1, stderr="Error: authentication required. Run 'agy login' to log in.\n")


@pytest.mark.parametrize("name,provider,logged_out,real,command", [
    ("atlas", "claude", claude_logged_out, ClaudeAdapter, "claude auth login"),
    ("forge", "codex", codex_logged_out, CodexAdapter, "codex login"),
    ("nova", "antigravity", agy_logged_out, AntigravityAdapter, "agy login"),
])
def test_logged_out_cli_says_what_to_do_and_works_after_login(
    env, team, name, provider, logged_out, real, command,  # noqa: F811
):
    adapter, pid = env.adapters[provider], team.project["id"]
    adapter.logged_out, adapter.login_command = real.logged_out, real.login_command
    parse, adapter.parse_result = adapter.parse_result, logged_out
    gate = hold_next_turns(env, provider)
    first = send(env.client, name, pid, "hello")
    second = send(env.client, name, pid, "anyone there?")  # queued before the first one failed
    gate.touch()
    assert env.runtime.wait_idle(10)
    for sent in (first, second):
        error = env.runtime.store.get_message(sent["message"]["id"]).error
        assert f"is not logged in. Run `{command}` in a terminal, then send the message again." in error
        assert "WARNING" not in error and "/login" not in error
    agent = next(a for a in env.client.get("/api/overview").json()["agents"] if a["name"] == name)
    assert not agent["needs_reset"] and command in agent["last_error"]
    adapter.parse_result = parse
    fixed = send(env.client, name, pid, "hello again", wait=True)
    assert fixed["message"]["reply_body"] == "echo:hello again"


def test_shutdown_while_reading_a_notice_releases_the_question_before_retry(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.rt.send_message("worker", "hello", project_id=d.pid, wait=True)
    gate = hold_next_turns(d.ctx, "codex")
    notice = d.rt.send_message("worker", "notice", project_id=d.pid, channel="notice")
    wait_until(lambda: d.store.get_turn(notice["turn"]["id"]).state is TurnState.RUNNING)
    question = d.task("question", intent="ask", dispatch=False)["message"]["id"]
    assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == question
    d.rt.shutdown()
    gate.touch()
    d.open()
    assert d.store.get_message(question).delivery_state is DeliveryState.FAILED
    assert d.store.get_message(notice["message"]["id"]).delivery_state is DeliveryState.QUEUED
    ago(d)
    assert d.store.get_message(question).delivery_state is DeliveryState.FAILED


def test_restart_finishes_inbox_answers_after_the_reader_committed(desk, monkeypatch):  # noqa: F811
    d = desk
    start_busy(d)
    question = d.task("question", intent="ask", dispatch=False)["message"]["id"]
    assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == question
    monkeypatch.setattr(d.rt.mail, "host_finished", lambda *_: None)
    d.worker.hold.touch()
    d.restart()
    assert d.store.get_message(question).delivery_state is DeliveryState.ANSWERED
    assert d.store.get_message_by_key("reply:" + question).body.endswith("long work")
    assert d.store.get_message_by_key("receipt:" + question)
    d.restart()
    assert not lead_requests(d)


@pytest.mark.parametrize("action", ["reset", "remove"])
def test_ending_a_quota_held_reader_releases_its_questions(desk, action):  # noqa: F811
    d = desk
    d.set(90)
    d.task("first", wait=True)
    d.idle()
    d.worker.fail_next = True
    start_busy(d)
    question = d.task("question", intent="ask", dispatch=False)["message"]["id"]
    assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == question
    d.worker.hold.touch()
    d.idle()
    assert d.hold()["reason"] == "quota_exhausted"
    if action == "reset":
        d.rt.session_action("worker", action, project_id=d.pid)
    else:
        d.rt.remove_agent(d.pid, "worker")
    d.idle()
    assert d.store.get_message(question).delivery_state is DeliveryState.FAILED
    assert d.store.get_message_by_key("receipt:" + question)


def test_reader_cannot_take_a_question_after_it_finished(desk, monkeypatch):  # noqa: F811
    d = desk
    start_busy(d)
    question = d.task("question", intent="ask", dispatch=False)["message"]["id"]
    claim = d.rt.mail._claim

    def finish_before_claim(message, host):
        d.worker.hold.touch()
        d.idle()
        return claim(message, host)

    monkeypatch.setattr(d.rt.mail, "_claim", finish_before_claim)
    assert not d.rt.mail.read("worker", d.pid)["messages"]
    assert d.store.get_message(question).delivery_state is DeliveryState.QUEUED


def test_steering_preserves_mail_read_by_an_interrupted_task(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.task("first", wait=True)
    task = start_busy(d)
    report = d.task("important update", intent="report", dispatch=False)["message"]["id"]
    assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == report
    d.worker.hold = None
    d.rt.send_message("worker", "new work", project_id=d.pid, steering_mode="interrupt_and_resume", wait=True)
    d.idle()
    assert d.store.get_message(task).delivery_state is DeliveryState.FAILED
    assert d.store.get_message(report).delivery_state is DeliveryState.QUEUED
    ago(d)
    assert "important update" in d.store.get_message_by_key("reply:" + report).body
    assert sum(r.message == "long work" for r in d.worker.requests) == 1


@pytest.mark.parametrize("incident_fails", [False, True])
def test_failure_wakes_sender_once_unless_the_incident_itself_fails(desk, incident_fails):  # noqa: F811
    d = desk
    d.set(90)
    d.quota.exhausted = lambda *_: (False, False)
    d.rt.send_message("lead", "hello", project_id=d.pid, wait=True)
    d.ctx.adapters["claude"].fail_next = incident_fails
    d.worker.fail_next = True
    mid = d.task(wait=True)["message"]["id"]
    d.idle()
    wakes = lead_requests(d)[1:]
    assert len(wakes) == (2 if incident_fails else 1)
    event = json.loads(wakes[0])
    assert event["source_id"] == mid
    assert event["error"] == d.store.get_message(mid).error
    receipt = d.store.get_message_by_key("receipt:" + mid)
    assert event["error"] in receipt.body
    if incident_fails:
        assert wakes[1] == receipt.body
    d.restart()
    assert not lead_requests(d)


def test_restart_reports_a_lost_handoff_to_its_orchestrator_once(desk):  # noqa: F811
    d = desk
    mid = d.task(dispatch=False)["message"]["id"]
    d.rt.router.deliver(mid)
    d.restart()
    wake, = lead_requests(d)
    event = json.loads(wake)
    assert event["event"] == "process_lost" and event["source_id"] == mid
    assert event["error"] in d.store.get_message_by_key("receipt:" + mid).body
    assert not d.worker.requests
    d.restart()
    assert not lead_requests(d)


@pytest.mark.parametrize("carrier", ["notice", "task"])
def test_quota_timeout_preserves_mail_without_repeating_the_task(desk, carrier):  # noqa: F811
    d = desk
    d.set(90)
    d.rt.send_message("worker", "first", project_id=d.pid, wait=True)
    d.worker.fail_next = True
    if carrier == "notice":
        mail = d.rt.send_message("worker", "update", project_id=d.pid, channel="notice")["message"]["id"]
    else:
        task = start_busy(d)
        mail = d.task("update", intent="report", dispatch=False)["message"]["id"]
        assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == mail
        d.worker.hold.touch()
    d.idle()
    assert d.hold()["reason"] == "quota_exhausted"
    d.set(None)
    d.advance(120 + MARGIN)
    for _ in range(continuation.RETRIES):
        d.advance(continuation.RECHECK)
    assert d.hold() is None
    assert d.store.get_message(mail).delivery_state is DeliveryState.QUEUED
    if carrier == "task":
        assert d.store.get_message(task).delivery_state is DeliveryState.FAILED
    ago(d)
    assert "update" in d.store.get_message_by_key("reply:" + mail).body
    assert len(d.worker.requests) == 3


def test_reading_at_expiry_cannot_restart_the_check_budget_forever(desk):  # noqa: F811
    d = desk
    d.set(1, 60)
    mid = d.task()["message"]["id"]
    d.set(90)
    d.age = continuation.FRESH.total_seconds()
    for _ in range(1 + continuation.RETRIES):
        d.advance(continuation.RECHECK)
    assert d.hold() is None
    assert d.store.get_message(mid).delivery_state is DeliveryState.FAILED
    assert not d.worker.requests


def test_recovered_model_does_not_keep_probing_behind_an_indefinite_hold(desk, monkeypatch):  # noqa: F811
    d = desk
    monkeypatch.setattr(continuation, "model_group", lambda _, model: model or "")
    d.windows = [QuotaWindow(300, 1, None, "big"), QuotaWindow(300, 1, d.after(60), "small")]
    first = d.task("first", model_override="big")["message"]["id"]
    d.task("second", model_override="small")
    d.windows = [QuotaWindow(300, 1, None, "big"), QuotaWindow(300, 90, d.after(3600), "small")]
    d.advance(60 + MARGIN)
    count = len(d.probes)
    for _ in range(3):
        d.advance(continuation.FRESH.total_seconds() + 1)
    assert len(d.probes) == count
    assert not d.worker.requests
    d.quota.cancel(first)
    d.advance(1)
    assert [r.message for r in d.worker.requests] == ["second"]


def test_terminal_exit_does_not_deadlock_a_concurrent_launch(desk, monkeypatch):  # noqa: F811
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    d = desk
    d.rt.edit_root = d.root.resolve()
    d.set(90)
    session = d.rt.send_message("worker", "first", project_id=d.pid, wait=True)["session"]
    monkeypatch.setattr("hivelet.server.Terminal", lambda command, cwd, finished, **kw:
                        SimpleNamespace(start=lambda: None, finished=finished))
    terminal = d.rt.open_terminal(session["id"])
    assert not d.task()["dispatched"]
    submitting = Event()
    submit = d.rt.coordinator.submit

    def queued(*args):
        submitting.set()
        return submit(*args)

    monkeypatch.setattr(d.rt.coordinator, "submit", queued)
    with ThreadPoolExecutor() as pool:
        # Another launch holds the coordinator lock while acquiring the runtime lock.
        with d.rt.coordinator._lock:
            closing = pool.submit(terminal.finished)
            assert submitting.wait(5)
            assert d.rt._lock.acquire(timeout=1)
            d.rt._lock.release()
        closing.result(timeout=5)
    d.idle()
    assert d.store.get_message_by_key("work").delivery_state is DeliveryState.ANSWERED


def test_explicit_reply_during_settlement_does_not_strand_other_questions(desk, monkeypatch):  # noqa: F811
    d = desk
    start_busy(d)
    for body in ("first question", "second question"):
        d.task(body, intent="ask", dispatch=False)
    assert len(d.rt.mail.read("worker", d.pid)["messages"]) == 2
    select = d.store._all
    answered = []

    def reply_after_selection(sql, *args):
        rows = select(sql, *args)
        if "SELECT r.message_id FROM mail_reads" in sql and len(rows) == 2:
            answered.append(rows[0]["message_id"])
            d.rt.mail.reply(answered[0], "worker", "specific answer")
        return rows

    monkeypatch.setattr(d.store, "_all", reply_after_selection)
    d.worker.hold.touch()
    d.idle()
    assert d.store.get_message_by_key("reply:" + answered[0]).body == "specific answer"
    for key in ("first question", "second question"):
        assert d.store.get_message_by_key(key).delivery_state is DeliveryState.ANSWERED


def test_cancelling_a_held_task_keeps_the_receipt_it_was_reading(desk):  # noqa: F811
    d = desk
    d.set(90)
    d.rt.send_message("worker", "first", project_id=d.pid, wait=True)
    d.worker.fail_next = True
    mid = start_busy(d)
    notice = d.rt.send_message("worker", "result", project_id=d.pid, channel="notice", dispatch=False)
    assert d.rt.mail.read("worker", d.pid)["messages"][0]["id"] == notice["message"]["id"]
    d.worker.hold.touch()
    d.idle()
    d.quota.cancel(mid)
    d.idle()
    assert d.store.get_message(mid).delivery_state is DeliveryState.FAILED
    assert waiting_for(d, "worker") == ["result"]
    d.set(90)
    d.advance(continuation.FRESH.total_seconds() + 1)
    ago(d)
    assert "result" in d.worker.requests[-1].message
