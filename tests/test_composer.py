"""Optional browser regression test. Intercept every request, including static assets."""

from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

WEB = Path(__file__).resolve().parents[1] / "src" / "hivelet" / "web"


def test_composer_scopes_drafts_and_ignores_stale_responses():
    playwright = pytest.importorskip("playwright.sync_api")
    delayed = []
    forwarded = []
    launches = []
    errors = []
    reply = " Full answer λ\n" * 70

    def serve(route):
        url = urlsplit(route.request.url)
        params = parse_qs(url.query)
        if url.path in ("/", "/app.js", "/styles.css"):
            route.fulfill(path=WEB / (url.path[1:] or "index.html"))
        elif url.path == "/api/overview":
            project = params.get("project_id", ["one"])[0]
            route.fulfill(json={
                "projects": [{"id": "one", "orchestrator": "lead"}, {"id": "two"}],
                "workers": [{"id": "child", "parent_id": "lead", "name": "Browser", "state": "active"}],
                "quotas": [{"provider": "codex", "status": "ok", "remaining_pct": 41, "windows": [
                    {"minutes": 300, "remaining_pct": 41}, {"minutes": 10080, "remaining_pct": 86},
                ]}],
                "handoffs": [{"id": "msg", "sender_id": "lead", "recipient_id": "review",
                              "predecessor": "writer", "replaces_message_id": "old-task",
                              "project_id": project, "delivery_state": "delivered"}],
                "agents": [
                    {"id": "lead", "provider": "claude", "project_id": project, "status": "active",
                     "capabilities": {"reasoning_efforts": ["high"], "supports_mid_turn_interrupt_steer": True}},
                    {"id": "review", "provider": "antigravity", "project_id": project, "parent_agent_id": "lead",
                     "task_message_id": "current",
                     "provider_session_ref": "synthetic-session", "session_id": "review-session",
                     "current_task": "Very long work item " * 10},
                ],
            })
        elif url.path == "/api/agents/review/attach":
            launches.append(route.request.post_data_json)
            route.fulfill(json={"launched": True, "note": "Started a local terminal."})
        elif url.path == "/api/messages":
            if params.get("agent_id") == ["lead"] and not delayed:
                delayed.append(route)
            else:
                route.fulfill(json={"messages": [{
                    "id": "current", "body": "current conversation", "channel": "agent", "sender": "lead",
                    "recipient": "review", "recipient_agent_id": "review", "project_id": "one",
                    "reply_body": reply, "delivery_state": "answered",
                }]})
        elif url.path == "/api/agents/lead/messages":
            if route.request.post_data_json.get("channel") == "agent":
                forwarded.append(route.request.post_data_json)
                route.fulfill(json={"message": {"delivery_state": "delivered"}})
            else:
                delayed.append(route)
        else:
            route.abort()

    with playwright.sync_playwright() as browser_api:
        if not Path(browser_api.chromium.executable_path).is_file():
            pytest.skip("Requires a local Playwright Chromium installation")
        browser = browser_api.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(5000)
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.route("**/*", serve)
        page.goto("http://127.0.0.1/")
        page.get_by_role("button", name="Open conversation with review").first.wait_for()
        assert page.locator(".graph-node").count() == 3
        assert "Browser" in page.locator(".native-worker").inner_text()
        assert page.locator(".graph-node").get_by_role("button", name="Open CLI").count() == 2
        page.get_by_role("button", name="Open conversation with review").first.click()
        page.locator("#session-menu-btn").click()
        page.get_by_role("menuitem", name="Open CLI in its own window").click()
        page.get_by_text("Started a local terminal.").wait_for()
        assert launches == [{"project_id": "one", "launch": True}]
        page.get_by_role("button", name="Close", exact=True).click()
        page.get_by_role("button", name="Team", exact=True).click()
        assert page.locator(".route-path").count() == 1
        assert "delivered" in page.locator("#handoff-list").inner_text()
        assert "Takes over from writer" in page.locator("#handoff-list").inner_text()
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
        page.set_viewport_size({"width": 1280, "height": 720})
        page.get_by_role("button", name="Conversations", exact=True).click()
        lead = page.locator(".agent-card[data-agent-id=lead] .agent-name")
        review = page.locator(".agent-card[data-agent-id=review] .agent-name")
        body = page.locator("#composer-input")
        lead.click()
        assert page.locator("#interrupt-steer-btn").is_hidden()  # no confirmed native ID
        body.fill("  exact message\n")
        page.locator("#turn-summary").click()
        page.locator("#turn-model").fill("chosen")
        page.locator("#turn-effort").select_option("high")
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
        assert page.locator(".team-members > .team-branch").count() == 1
        assert "5h 41%" in page.locator("#quota-pills").inner_text()
        page.locator(".quota-pill").click()
        details = page.locator("#quota-detail").inner_text().splitlines()
        assert len(details) == 3
        assert "5h" in details[1] and "41%" in details[1]
        assert "7d" in details[2] and "86%" in details[2]
        page.set_viewport_size({"width": 1280, "height": 720})
        review.click()
        page.get_by_text("current conversation", exact=True).wait_for()
        delayed[0].fulfill(json={"messages": [{"id": "stale", "body": "wrong conversation"}]})
        assert page.locator("#turn-effort").is_disabled()
        assert body.input_value() == ""
        assert "current conversation" in page.locator("#message-timeline").inner_text()
        page.get_by_role("button", name="Show more").click()
        assert page.get_by_role("button", name="Request handoff").is_visible()
        assert page.locator(".message-reply-body").text_content() == reply
        page.locator(".reply-forward summary").click()
        page.get_by_label("Forward reply from review").select_option("lead")
        page.get_by_role("button", name="Forward reply", exact=True).click()
        page.get_by_text("review → lead · delivered").wait_for()
        assert forwarded == [{
            "body": reply, "channel": "agent", "sender": "review", "project_id": "one",
            "thread_ref": "current", "idempotency_key": "forward:current:lead",
        }]
        page.get_by_role("button", name="Open conversation with lead").press("Enter")
        playwright.expect(body).to_have_value("  exact message\n")
        page.get_by_role("button", name="Show less").click()
        assert page.locator(".message-reply-body").text_content() == reply
        with page.expect_request("**/api/agents/lead/messages"):
            page.locator("#queue-next-btn").click()
        body.fill("new draft")
        payload = delayed[1].request.post_data_json
        assert payload["body"] == "  exact message\n"
        assert payload["model_override"] == "chosen" and payload["reasoning_effort"] == "high"
        assert payload["project_id"] == "one"
        delayed[1].fulfill(json={
            "message": {"delivery_state": "queued"}, "dispatched": True, "steering_mode": "queued_next_turn",
        })
        page.get_by_text("Queued for lead").wait_for()
        assert body.input_value() == "new draft"
        with page.expect_request("**/api/agents/lead/messages"):
            page.locator("#queue-next-btn").click()
        delayed[2].fulfill(json={"message": {"delivery_state": "failed", "error": "Unsupported effort"}})
        page.get_by_text("Unsupported effort").wait_for()
        assert body.input_value() == "new draft"
        page.locator("#project-select").select_option("two")
        lead.click()
        assert body.input_value() == "" and page.locator("#turn-model").input_value() == ""
        page.locator("#project-select").select_option("one")
        lead.click()
        assert body.input_value() == "new draft"
        assert not errors
        browser.close()


def test_ui_announces_team_changes_and_removes_agents():
    playwright = pytest.importorskip("playwright.sync_api")
    errors = []
    removals = []
    notice = "Hivelet removed Forge2.\n  Reason: <done> & dusted"
    agents = [
        {"id": "atlas", "name": "Atlas", "provider": "claude", "project_id": "one", "is_orchestrator": True,
         "role": "Coordinates the team.", "model": None, "last_model": None, "last_effort": None,
         "created_by": None, "session_id": "s1", "provider_session_ref": "ref-1"},
        {"id": "nova", "name": "Nova", "provider": "claude", "project_id": "one", "parent_agent_id": "atlas",
         "model": "sonnet", "last_model": None, "last_effort": "high", "created_by": "Atlas"},
        {"id": "forge2", "name": "Forge2", "provider": "codex", "project_id": "one", "parent_agent_id": "nova"},
    ]
    # Atlas -> Forge2 skips Nova's row, so its arrow has to go around Nova.
    handoffs = [{"id": "old", "sender_id": "atlas", "recipient_id": "forge2", "project_id": "one",
                 "delivery_state": "delivered"}]

    def serve(route):
        url = urlsplit(route.request.url)
        if url.path in ("/", "/app.js", "/styles.css"):
            route.fulfill(path=WEB / (url.path[1:] or "index.html"))
        elif url.path == "/api/overview":
            route.fulfill(json={"projects": [{"id": "one", "name": "Hivelet", "orchestrator": "atlas"}],
                                "agents": agents, "handoffs": handoffs, "workers": [], "quotas": []})
        elif url.path == "/api/messages":
            route.fulfill(json={"messages": [{
                "id": "n1", "body": notice, "channel": "notice", "sender": "Hivelet", "recipient": "Atlas",
                "project_id": "one", "delivery_state": "delivered",
            }]})
        elif route.request.method == "DELETE":
            removals.append((url.path, route.request.post_data_json))
            if url.path.endswith("/atlas"):
                route.fulfill(status=409, json={"detail": "Atlas is the project orchestrator."})
            else:
                agents[:] = [a for a in agents if a["id"] != "forge2"]
                route.fulfill(json={"removed": "forge2", "notice_id": "n1"})
        else:
            route.abort()

    with playwright.sync_playwright() as browser_api:
        if not Path(browser_api.chromium.executable_path).is_file():
            pytest.skip("Requires a local Playwright Chromium installation")
        browser = browser_api.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(8000)
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.route("**/*", serve)
        page.goto("http://127.0.0.1/")
        node = page.locator(".graph-node")
        nova = node.filter(has=page.get_by_role("button", name="Open conversation with Nova"))
        nova.wait_for()
        assert page.locator(".toast").count() == 0  # the first load is silent

        assert "Lead" in node.first.inner_text()
        assert "Coordinates the team." in node.first.inner_text()
        assert "Claude · sonnet · effort high" in nova.inner_text()
        assert "Waiting for Forge2" in node.first.inner_text()
        assert page.locator(".route-path").count() == 1

        assert page.evaluate("""() => {
            const boxes = [...document.querySelectorAll('.graph-node')].map(n =>
                [n.offsetLeft, n.offsetTop, n.offsetLeft + n.offsetWidth, n.offsetTop + n.offsetHeight]);
            return [...document.querySelectorAll('.route-path')].every(path => {
                for (let at = 0; at <= path.getTotalLength(); at += 2) {
                    const {x, y} = path.getPointAtLength(at);
                    if (boxes.some(([l, t, r, b]) => x > l && x < r && y > t && y < b)) return false;
                }
                return true;
            });
        }""")

        # Without the embedded terminal, the exact project-scoped command is offered.
        node.first.get_by_role("button", name="Open CLI").click()
        assert page.locator("#cli-command-code").inner_text() == "hivelet attach Atlas --project Hivelet"
        page.get_by_role("button", name="Close", exact=True).click()

        handoffs.insert(0, {"id": "new", "sender_id": "nova", "recipient_id": "atlas", "project_id": "one",
                            "delivery_state": "queued"})
        agents.append({"id": "forge3", "name": "Forge3", "provider": "codex", "project_id": "one",
                       "parent_agent_id": "atlas", "created_by": "Atlas"})
        page.get_by_text("Nova → Atlas: handoff queued").wait_for()
        page.get_by_text("Atlas created Forge3").wait_for()
        assert page.locator(".route-path.is-fresh").count() == 1
        assert page.locator(".graph-route.is-fresh").count() == 1

        node.first.get_by_role("button", name="Remove Atlas").click()
        page.locator("#session-action-confirm-btn").click()
        page.get_by_text("Atlas is the project orchestrator.", exact=True).wait_for()
        page.get_by_role("button", name="Cancel").click()

        node.get_by_role("button", name="Remove Forge2").click()
        assert page.locator("#session-action-title").inner_text() == "Remove Forge2?"
        page.locator("#session-action-reason").fill("done")
        page.locator("#session-action-confirm-btn").click()
        page.get_by_text("Forge2 removed. The lead was notified.").wait_for()
        assert removals == [("/api/projects/one/agents/atlas", None),
                            ("/api/projects/one/agents/forge2", {"reason": "done"})]
        page.get_by_role("button", name="Remove Forge2").wait_for(state="detached")

        agents[:] = [a for a in agents if a["id"] != "forge3"]
        page.get_by_text("Forge3 was removed").wait_for()
        assert page.get_by_text("Forge2 was removed").count() == 0

        page.set_viewport_size({"width": 398, "height": 844})
        assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
        page.get_by_role("button", name="Conversations", exact=True).click()
        assert page.locator(".is-notice .message-body").text_content() == notice
        assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
        assert not errors
        browser.close()
