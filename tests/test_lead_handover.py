"""The lead passes the project to a teammate, for example when its own quota runs low."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from hivelet.models import DeliveryState
from hivelet.quota import ProviderQuotaRecord, QuotaWindow
from test_mail import busy, desk, inbox, launches, mailto, state  # noqa: F401
from test_server_api import env, send, team, wait_until  # noqa: F401


@pytest.fixture
def led(desk):  # noqa: F811
    assert desk.client.put(f"/api/projects/{desk.pid}/orchestrator", json={"agent": "atlas"}).is_success
    desk.lead = lambda: desk.runtime.swarm.leader(desk.pid).name
    desk.hand = lambda sender="atlas", to="forge", body="Goal: ship it.", key="k": desk.post(
        f"/api/projects/{desk.pid}/lead", sender=sender, to=to, body=body, key=key)
    return desk


def quota(desk, **left):  # noqa: F811
    now = datetime.now(UTC)
    reset = (now + timedelta(hours=2)).isoformat()

    def collect(provider, label="default", **_):
        pct = left.get(provider)
        windows = () if pct is None else (QuotaWindow(300, pct, reset),)
        return ProviderQuotaRecord(provider, label, "ok" if windows else "unknown", pct, reset if windows else None,
                                   "fake", "fake", now.isoformat(), windows=windows)

    desk.runtime.quota.collect_one = collect
    desk.runtime.continuation._cache.clear()


def test_role_brief_and_later_answers_move_to_the_new_lead(led):
    _, gate = busy(led, "nova", "antigravity")
    given = mailto(led, "atlas", "nova", "write the tests")
    handed = led.hand()
    assert handed.is_success and led.lead() == "forge"
    gate.touch()
    assert led.runtime.wait_idle(10)
    receipt = led.store.get_message_by_key(f"receipt:{given['message']['id']}")
    assert receipt.recipient == "forge" and "atlas's handoff" in receipt.body
    brief = handed.json()["message"]["id"]
    assert "Goal: ship it." in led.store.get_message(brief).body
    assert led.store.get_message_by_key(f"receipt:{brief}") is None  # the old lead is not woken by it
    assert launches(led, "atlas") == 0
    shown = [m for m in led.store.timeline(led.pid) if m.channel == "result"]
    assert [m.sender for m in shown] == ["atlas"] and "forge (codex) leads" in shown[0].body
    # Work given out after the handover is the old lead's own again.
    later = mailto(led, "atlas", "nova", "one more thing", wait=True)
    assert led.runtime.wait_idle(10)
    assert led.store.get_message_by_key(f"receipt:{later['message']['id']}").recipient == "atlas"


def test_unread_receipts_travel_with_the_brief(led):
    _, gate = busy(led, "atlas", "claude")
    done = mailto(led, "atlas", "nova", "small job", wait=True)
    wait_until(lambda: led.store.get_message_by_key(f"receipt:{done['message']['id']}"))
    receipt = led.store.get_message_by_key(f"receipt:{done['message']['id']}")
    question = mailto(led, "nova", "atlas", "which port?", "ask")
    brief = led.hand().json()["message"]["id"]
    assert receipt.id in led.store.get_message(brief).body
    assert led.store.get_message(receipt.id).delivery_state is DeliveryState.ANSWERED
    assert state(led, question) is DeliveryState.QUEUED  # addressed to atlas, who still answers it
    gate.touch()
    assert led.runtime.wait_idle(10)
    assert launches(led, "atlas") == 2 and state(led, question) is DeliveryState.ANSWERED


def test_only_the_lead_hands_over_and_a_retry_does_nothing_twice(led):
    assert led.hand(sender="nova").status_code == 409
    assert led.hand(to="atlas").status_code == 422
    assert led.hand(body="  ").status_code == 422
    first = led.hand()
    assert led.runtime.wait_idle(10)
    again = led.hand()
    assert again.json()["deduplicated"] and again.json()["message"]["id"] == first.json()["message"]["id"]
    assert led.hand(key="other").status_code == 409 and led.lead() == "forge"
    assert launches(led, "forge") == 1
    # It can come back the same way.
    assert led.hand(sender="forge", to="atlas").is_success and led.lead() == "atlas"
    assert led.runtime.wait_idle(10)


def test_a_new_lead_that_cannot_start_gives_the_lead_back(led):
    _, gate = busy(led, "atlas", "claude")
    done = mailto(led, "atlas", "nova", "small job", wait=True)
    wait_until(lambda: led.store.get_message_by_key(f"receipt:{done['message']['id']}"))
    led.adapters["codex"].fail_next = True
    brief = led.hand().json()["message"]["id"]
    wait_until(lambda: led.store.get_message(brief).delivery_state is DeliveryState.FAILED)
    wait_until(lambda: led.store.get_message_by_key(f"receipt:{brief}"))
    assert led.lead() == "atlas"
    unread = led.store.get_message_by_key(f"receipt:{done['message']['id']}")
    assert unread.recipient == "atlas" and unread.delivery_state is DeliveryState.QUEUED  # not lost
    gate.touch()
    assert led.runtime.wait_idle(10)
    receipt = led.store.get_message_by_key(f"receipt:{brief}")
    assert receipt.recipient == "atlas" and "You lead the project again" in receipt.body


def test_low_quota_tells_the_lead_to_hand_over_once_and_rejects_an_empty_target(led):
    quota(led, claude=18, codex=6, antigravity=90)
    refused = led.hand()
    assert refused.status_code == 409 and "little quota" in refused.json()["detail"] and led.lead() == "atlas"
    told = send(led.client, "atlas", led.pid, "go on", wait=True)["reply"]["body"]
    assert "18% left" in told and "hivelet lead NAME" in told
    assert "hivelet lead" not in send(led.client, "atlas", led.pid, "and now?", wait=True)["reply"]["body"]
    assert "hivelet lead" not in send(led.client, "nova", led.pid, "hello", wait=True)["reply"]["body"]
    quota(led, claude=9, codex=6, antigravity=90)  # the last call comes at the usual threshold
    _, gate = busy(led, "atlas", "claude")
    assert "hivelet lead NAME" not in str(led.client.post(
        f"/api/agents/{led.runtime.resolve_agent('atlas').id}/mail-hook?project_id={led.pid}", json={}).json())
    gate.touch()
    assert led.runtime.wait_idle(10)
    assert led.hand(to="nova").is_success and led.lead() == "nova"
    assert led.runtime.wait_idle(10)


def test_a_live_lead_reads_the_advice_in_its_inbox(led):
    led.client.put("/api/agents/atlas/live", json={"project_id": led.pid, "live": True})
    quota(led, claude=15)
    assert "hivelet lead NAME" in inbox(led, "atlas").json()["notice"]
    assert inbox(led, "atlas").json()["notice"] == ""
