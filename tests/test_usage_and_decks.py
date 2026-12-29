"""Project usage shares, limits and the list of projects from other databases."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from hivelet import decks
from hivelet.models import DeliveryState
from hivelet.store import Store
from test_server_api import env, send, team  # noqa: F401

RESET = datetime.now(UTC) + timedelta(hours=3)


def reading(used, *, provider="claude", reset=RESET):
    return [{"provider": provider, "account_label": "default", "is_stale": False,
             "windows": [{"minutes": 300, "remaining_pct": 100 - used, "reset_at": reset.isoformat()}]}]


@pytest.fixture
def meter(env, team, monkeypatch):  # noqa: F811
    env.runtime._wake_sweeper.set()
    monkeypatch.setattr(env.runtime, "quotas", lambda **_: [])
    env.pid, env.usage = team.project["id"], env.runtime.usage
    env.item = lambda pid=env.pid: env.usage.summary(pid)[0]
    env.limit = lambda pct, provider="claude": env.client.put(
        f"/api/projects/{env.pid}/limits", json={"provider": provider, "max_pct": pct})
    return env


def work(meter, *projects):
    meter.usage._active = {(p, "claude", "default") for p in projects}


def test_growth_is_assigned_to_the_projects_that_were_working(meter):
    other = meter.runtime.create_project("other").id
    meter.usage.observe(reading(40))
    assert meter.item()["used_pct"] == 0  # used before Hivelet looked
    work(meter, meter.pid)
    meter.usage.observe(reading(46, reset=RESET + timedelta(seconds=30)))
    work(meter, meter.pid, other)
    meter.usage.observe(reading(50))
    meter.usage.observe(reading(60))  # nobody here was working
    assert meter.item()["used_pct"] == 8 and meter.item(other)["used_pct"] == 2
    work(meter, meter.pid)
    meter.usage.observe(reading(3, reset=RESET + timedelta(hours=5)))
    assert meter.item()["used_pct"] == 3 and meter.item(other)["used_pct"] == 0


def test_limit_holds_work_and_tells_senders_until_it_is_raised(meter):
    assert meter.limit(30, "codex").status_code == 422  # no 5-hour reading to enforce
    meter.usage.observe(reading(10))
    assert meter.limit(5).is_success and not meter.item()["reached"]
    work(meter, meter.pid)
    meter.usage.observe(reading(16))
    assert meter.item()["reached"]
    held = send(meter.client, "atlas", meter.pid, "waits")
    assert not held["dispatched"] and held["message"]["delivery_state"] == "queued"
    refused = meter.client.post("/api/agents/atlas/messages", json={
        "project_id": meter.pid, "body": "x", "sender": "forge", "channel": "agent", "idempotency_key": "k"})
    assert refused.status_code == 409 and "another provider" in refused.json()["detail"]
    assert send(meter.client, "forge", meter.pid, "codex is free", wait=True)["reply"]
    meter.usage.release()
    assert not meter.adapters["claude"].requests
    assert meter.limit(None).is_success
    meter.usage.release()
    assert meter.runtime.wait_idle(10)
    assert meter.runtime.store.get_message(held["message"]["id"]).delivery_state is DeliveryState.ANSWERED


def test_projects_of_other_databases_are_listed_by_name(tmp_path, monkeypatch):
    home = tmp_path / "home"
    for index, name in enumerate(("mine", "vibe", "stopped")):
        with Store(tmp_path / f"{name}.db") as store:
            store.create_project(name)
        decks.register(home, tmp_path / f"{name}.db", 9000 + index)
    decks.register(home, tmp_path / "gone.db", 9009)
    monkeypatch.setattr(decks, "_listening", lambda port: port == 9001)
    found = {p["name"]: p["url"] for p in decks.others(home, tmp_path / "mine.db")}
    assert found["stopped"] is None and found["vibe"].startswith("http://127.0.0.1:9001/?project=prj_")
    assert set(found) == {"vibe", "stopped"} and not (tmp_path / "gone.db").exists()
