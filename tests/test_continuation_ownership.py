"""Two SQLite writers, an abrupt supervisor exit and the normal Windows startup path."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from hivelet.models import DeliveryState, Envelope, TurnState
from hivelet.router import MessageRouter
from hivelet.server import create_app
from hivelet.store import IdempotencyConflictError, SessionStateError, Store
from hivelet.swarm import Swarm
from test_delivery_recovery import setup_server
from test_server_api import TestClient, hold_next_turns, make_runtime, wait_until

TASK = "  continue λ\nwithout changes\n"
BRIEF = "  verify Ω\n"
DECISION = json.dumps(dict(action="replace", provider="codex", name="next", character="worker",
                           model="next-model", body=BRIEF))


def failed_task(rt, project):
    task = rt.router.send(Envelope(project_id=project, sender="user", recipient="worker", channel="ui",
                                   model="original-model", reasoning_effort="high"), TASK)
    rt.store.set_provider_session_ref(task.session.id, "worker-session")
    rt.router.deliver(task.message.id)
    return rt.router.fail(task.message.id, error="synthetic failure")


def redeliver(rt, source):
    """Use the recovery module when present. Otherwise exercise just its committed queue contract."""
    try:
        from hivelet.recovery import Recovery
    except ModuleNotFoundError as exc:
        if exc.name != "hivelet.recovery":
            raise
    else:
        return Recovery(rt).redeliver(source.id, confirm_repeat=True)

    turn = rt.store.get_turn_for_message(source.id)
    with rt.store.atomic():
        sent = rt.router.send(Envelope(
            project_id=source.project_id, sender=source.sender, recipient=source.recipient,
            channel=source.channel, idempotency_key=f"redeliver:{source.id}", thread_ref=source.thread_ref,
            is_dm=source.is_dm, model=turn.model, reasoning_effort=turn.reasoning_effort,
        ), source.body)
    rt._dispatch(rt.store.get_agent(turn.agent_id), sent.session, sent.message, sent.turn, "queued_next_turn")


def compete(path, source_id, order):
    """Independent connections share no runtime locks. Stop at each post-commit dispatch boundary."""
    ready = Barrier(2, timeout=10)
    dispatches = []
    stores = [Store(path), Store(path)]  # Leave both connections open until os._exit.

    def retry_dispatch(*args):
        dispatches.append("retry")
        return False, None

    def writer(action):
        store = stores[0 if action == "retry" else 1]
        rt = SimpleNamespace(store=store, router=MessageRouter(store), installed={"codex": True}, _terminals={},
                             _dispatch=retry_dispatch, _dispatch_queued=lambda *_: dispatches.append("successor"),
                             _send_payload=lambda *a, **kw: None)
        source = store.get_message(source_id)
        notice = store.get_message_by_key(f"incident:{source.id}")
        if order == "race":
            ready.wait()
        if action == "retry":
            try:
                redeliver(rt, source)
            except SessionStateError:
                assert store._one("SELECT 1 FROM replacements WHERE source_id=?", (source.id,))
        else:
            Swarm(rt).decide(notice, DECISION)

    if order == "race":
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(writer, ("retry", "successor")))
    else:
        writer(order)
        writer("retry" if order == "successor" else "successor")
    assert len(dispatches) == 1, dispatches
    assert order == "race" or dispatches == [order]
    os._exit(23)


@pytest.mark.parametrize("order", ["retry", "successor", "race"])
def test_one_owner_after_crash_before_dispatch(tmp_path, order):
    first = make_runtime(tmp_path)
    rt = first.runtime
    project = setup_server(first, tmp_path)
    rt.swarm.configure(project, "lead")
    with TestClient(create_app(rt)):
        source = failed_task(rt, project)
        notice = rt.swarm.request(source.id, "failed", defer=True)
        rt.router.deliver(notice)
        with rt.store.atomic():
            answered, _ = rt.router.answer(notice, reply_body=DECISION)
            rt._queue_outcome(answered, "answered")
        db = rt.store.path

    # Exit without running any shutdown or outcome cleanup after the competing commits.
    child = subprocess.run([sys.executable, "-B", __file__, str(db), source.id, order], timeout=25)
    assert child.returncode == 23
    for restart in range(2):
        env = make_runtime(tmp_path)
        rt = env.runtime
        with TestClient(create_app(rt)):
            assert rt.wait_idle(10)
            retry = rt.store.get_message_by_key(f"redeliver:{source.id}")
            replacement = rt.store._one("SELECT task_id FROM replacements WHERE source_id=?", (source.id,))
            assert bool(retry) != bool(replacement)
            owner = retry or rt.store.get_message(replacement["task_id"])
            assert owner.delivery_state == DeliveryState.ANSWERED
            assert rt.store.get_message(source.id).delivery_state == DeliveryState.FAILED
            assert not rt.store._all("SELECT * FROM pending_outcomes")
            requests = env.adapters["codex"].requests
            assert len(requests) == (1 if restart == 0 else 0)
            if requests:
                req = requests[0]
                assert (req.message, req.model, req.reasoning_effort, req.provider_session_id) == (
                    (TASK, "original-model", "high", "worker-session") if retry else (BRIEF, "next-model", None, None)
                )


def test_restart_skips_stale_incident_after_redelivery_commit(tmp_path, monkeypatch):
    first = make_runtime(tmp_path)
    rt = first.runtime
    project = setup_server(first, tmp_path)
    rt.swarm.configure(project, "lead")
    with TestClient(create_app(rt)):
        source = failed_task(rt, project)
        notice = rt.swarm.request(source.id, "failed", defer=True)
        monkeypatch.setattr(rt, "_dispatch", lambda *_: (False, None))
        redeliver(rt, source)
    second = make_runtime(tmp_path)
    with TestClient(create_app(second.runtime)):
        assert second.runtime.wait_idle(10)
        assert not second.runtime.store.list_processes(agent_id=second.runtime.store.get_agent_by_name("lead").id)
        assert [r.message for r in second.adapters["codex"].requests] == [TASK]
        assert second.runtime.store.get_message(notice).delivery_state == DeliveryState.FAILED
        assert not second.runtime.store.get_turn_for_message(notice).started_at


@pytest.mark.parametrize("prefix", ["reply:", "redeliver:"])
def test_public_send_cannot_forge_recovery_ownership(tmp_path, prefix):
    first = make_runtime(tmp_path)
    project = setup_server(first, tmp_path)
    with TestClient(create_app(first.runtime)) as client:
        source = failed_task(first.runtime, project)
        response = client.post("/api/agents/lead/messages", json=dict(
            project_id=project, idempotency_key=prefix + source.id, body="unrelated", dispatch=False,
        ))
        assert response.status_code == 422
        assert not first.runtime.store.get_message_by_key(prefix + source.id)


def test_redelivery_cannot_drop_effort_or_claim_other_work(tmp_path):
    first = make_runtime(tmp_path)
    rt = first.runtime
    project = setup_server(first, tmp_path)
    with TestClient(create_app(rt)):
        source = failed_task(rt, project)
        attempt = Envelope(project_id=project, sender=source.sender, recipient=source.recipient,
                           idempotency_key=f"redeliver:{source.id}", channel="ui", model="original-model",
                           is_dm=source.is_dm)
        with pytest.raises(IdempotencyConflictError):
            rt.router.send(attempt, source.body)
        attempt = attempt.model_copy(update={"reasoning_effort": "high"})
        with pytest.raises(IdempotencyConflictError):
            rt.router.send(attempt, source.body.strip())
        assert not rt.store.has_continuation(source.id)
        rt.router.send(attempt, source.body)
        assert rt.store.has_continuation(source.id)
        rt.swarm.configure(project, "lead")
        assert rt.swarm.request(source.id, "failed") is None
        assert not rt.store.get_message_by_key(f"incident:{source.id}")


def test_stopped_first_turn_requires_explicit_reset_and_preserves_held_queue_until_then(tmp_path):
    first = make_runtime(tmp_path)
    rt = first.runtime
    project = setup_server(first, tmp_path)
    with TestClient(create_app(rt)) as client:
        gate = hold_next_turns(first, "codex")
        task = rt.send_message("worker", TASK, project_id=project)
        wait_until(lambda: rt.store.get_turn(task["turn"]["id"]).state == TurnState.RUNNING)
        rt.session_action("worker", "stop", project_id=project)
        gate.touch()
        assert rt.wait_idle(10)
        held = rt.send_message("worker", "held", project_id=project)["message"]

        def overview():
            agents = client.get("/api/overview?include_quotas=false").json()["agents"]
            return next(a for a in agents if a["name"] == "worker")

        before = overview()
        assert before["needs_reset"] and not before["has_provider_session"]
        assert before["status"] == "stopped" and before["turn_count"] == 2 and before["queued_count"] == 1
        body = dict(project_id=project, expected_session_id=before["session_id"])
        endpoint = "/api/agents/worker/session/"
        assert client.post(endpoint + "resume", json=body).status_code == 409
        assert rt.store.get_message(held["id"]).delivery_state == DeliveryState.QUEUED
        reset = client.post(endpoint + "reset", json=body).json()
        assert reset["previous_session_id"] == before["session_id"] and reset["redispatched"] == 0
        assert rt.store.get_message(held["id"]).delivery_state == DeliveryState.FAILED
        assert not overview()["needs_reset"] and overview()["turn_count"] == 0
        assert len(first.adapters["codex"].requests) == 1
        redeliver(rt, rt.store.get_message(task["message"]["id"]))
        assert rt.wait_idle(10)
        assert client.post(endpoint + "reset", json=body).status_code == 409
        assert overview()["session_id"] == reset["session"]["id"] and overview()["has_provider_session"]
        assert [r.message for r in first.adapters["codex"].requests] == [TASK, TASK]


def test_reset_ui_after_restart_between_claim_and_delivery(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    web = Path(__file__).resolve().parents[1] / "src" / "hivelet" / "web"
    first = make_runtime(tmp_path)
    project = setup_server(first, tmp_path)
    with TestClient(create_app(first.runtime)):
        item = first.runtime.send_message("worker", TASK, project_id=project, dispatch=False)
        assert first.runtime.store.claim_launch(item["turn"]["id"])

    second = make_runtime(tmp_path)
    requests = []
    with TestClient(create_app(second.runtime)) as client, playwright.sync_playwright() as api:
        if not Path(api.chromium.executable_path).is_file():
            pytest.skip("Requires local Chromium")

        def serve(route):
            request = route.request
            path = urlsplit(request.url).path
            if path in ("/", "/app.js", "/styles.css"):
                route.fulfill(path=web / (path[1:] or "index.html"))
            elif request.method == "GET" and path.startswith("/api/"):
                route.fulfill(json=client.get(request.url).json())
            elif request.method == "POST" and path.endswith("/session/reset"):
                requests.append(request.post_data_json)
                response = client.post(path, json=requests[-1])
                route.fulfill(status=response.status_code, json=response.json())
            else:
                route.abort()

        browser = api.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(6000)
        page.route("**/*", serve)
        page.goto("http://127.0.0.1/")
        page.get_by_role("button", name="Open conversation with worker").first.click()
        page.locator("#composer-notice button").click()
        assert not requests
        page.locator("#session-action-confirm-btn").click()
        page.locator("#composer-notice").wait_for(state="hidden")
        assert len(requests) == 1 and requests[0]["expected_session_id"] == item["session"]["id"]
        assert not second.runtime.store.list_processes()
        assert second.runtime.store.get_message(item["message"]["id"]).delivery_state == DeliveryState.FAILED
        browser.close()


if __name__ == "__main__":
    compete(*sys.argv[1:])
