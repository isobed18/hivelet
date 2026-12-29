"""Offline verification tests for Hivelet minimal localhost UI assets (Issue #4).

Verifies static assets under src/hivelet/web/ without requiring a running server,
network access, or any Node build toolchain.
"""

from __future__ import annotations

import re
import runpy
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from hivelet.quota import QuotaService
from hivelet.server import HiveletRuntime

REPO_ROOT = Path(__file__).resolve().parent.parent
WEB_DIR = REPO_ROOT / "src" / "hivelet" / "web"
INDEX_HTML = WEB_DIR / "index.html"
STYLES_CSS = WEB_DIR / "styles.css"
APP_JS = WEB_DIR / "app.js"

SECRET_PATTERNS = (
    re.compile(r"\bsk-[A-Za-z0-9_\-]{12,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{12,}"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{12,}"),
    re.compile(r"\bAIza[0-9A-Za-z\-_]{16,}"),
    re.compile(r"\bxox[bpa]-[A-Za-z0-9\-]{10,}"),
    re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
)


class _HtmlInspector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.ids: set[str] = set()
        self.stylesheets: list[str] = []
        self.scripts: list[str] = []
        self.tags: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.tags.append(tag)
        attr_map = dict(attrs)
        el_id = attr_map.get("id")
        if el_id:
            self.ids.add(el_id)
        if tag == "link" and (attr_map.get("rel") or "").lower() == "stylesheet":
            href = attr_map.get("href")
            if href:
                self.stylesheets.append(href)
        if tag == "script":
            src = attr_map.get("src")
            if src:
                self.scripts.append(src)


def _read_asset(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _windows_creationflags() -> int:
    if sys.platform == "win32":
        return int(getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return 0


def test_web_ui_assets_exist_and_non_empty() -> None:
    for asset in (INDEX_HTML, STYLES_CSS, APP_JS):
        assert asset.is_file(), f"Missing UI asset: {asset}"
        assert asset.stat().st_size > 200, f"UI asset unexpectedly empty: {asset}"


def test_index_html_references_local_assets_only() -> None:
    html = _read_asset(INDEX_HTML)
    assert html.lstrip().lower().startswith("<!doctype html>")

    inspector = _HtmlInspector()
    inspector.feed(html)

    assert "styles.css" in [url.partition("?")[0] for url in inspector.stylesheets]
    assert "app.js" in [url.partition("?")[0] for url in inspector.scripts]

    for ref in inspector.stylesheets + inspector.scripts:
        assert not ref.startswith(("http://", "https://", "//")), (
            f"Localhost UI must not depend on external CDN asset: {ref}"
        )


def test_all_cached_dom_ids_exist_in_index_html() -> None:
    html = _read_asset(INDEX_HTML)
    js = _read_asset(APP_JS)

    inspector = _HtmlInspector()
    inspector.feed(html)

    match = re.search(r"function cacheDom\(\)\s*\{\s*const ids = \[(.*?)\];", js, re.DOTALL)
    assert match is not None, "cacheDom() id registry not found in app.js"
    cached_ids = re.findall(r'"([^"]+)"', match.group(1))
    assert len(cached_ids) >= 20

    missing = sorted(set(cached_ids) - inspector.ids)
    assert not missing, f"app.js references DOM IDs missing from index.html: {missing}"


def test_app_js_clean_syntax_and_safe_dom_practices() -> None:
    js = _read_asset(APP_JS)
    assert '"use strict";' in js
    assert "eval(" not in js
    assert "new Function(" not in js
    assert ".innerHTML" not in js, "Use safe textContent/DOM nodes instead of innerHTML"

    # Structural balance check (always runs even if Node is absent)
    assert js.count("{") == js.count("}"), "Unbalanced curly braces in app.js"
    assert js.count("(") == js.count(")"), "Unbalanced parentheses in app.js"

    node_bin = shutil.which("node")
    if node_bin:
        kwargs: dict[str, object] = {
            "capture_output": True,
            "text": True,
            "timeout": 15,
        }
        flags = _windows_creationflags()
        if flags:
            kwargs["creationflags"] = flags
        result = subprocess.run([node_bin, "--check", str(APP_JS)], **kwargs)  # type: ignore[arg-type]
        assert result.returncode == 0, f"node --check failed:\n{result.stderr}"


def test_no_secrets_tokens_or_emails_in_ui_assets() -> None:
    for asset in (INDEX_HTML, STYLES_CSS, APP_JS):
        content = _read_asset(asset)
        for pattern in SECRET_PATTERNS:
            found = pattern.search(content)
            assert found is None, (
                f"Potential sensitive token/email leaked in {asset.name}: {found.group(0)!r}"
            )


def test_key_ux_controls_and_founder_mandate_present() -> None:
    html = _read_asset(INDEX_HTML)
    js = _read_asset(APP_JS)

    assert "Connect repo" in html and "Add agent" in html
    assert 'id="project-select"' in html
    assert 'id="quota-pills"' in html

    # Onboarding modal controls
    assert "Connect &amp; Propose Team" in html
    assert "Start Team" in html
    assert 'id="repo-search-input"' in html
    assert 'id="propose-provider-select"' in html

    # The CLI opens in the browser or in its own window
    assert "Open CLI" in html and "Open CLI in its own window" in html
    assert 'id="cli-modal"' in html
    assert 'id="graph-view"' in html and 'id="terminal-screen"' in html
    assert '"/api/terminal"' in js and "Detach" in js
    assert "hivelet attach ${agent.name}" not in js  # unscoped aliases can select a different database

    # Busy steering controls & idempotency
    assert "Send next" in html
    assert "Stop and send now" in html
    assert "supports_mid_turn_interrupt_steer" in js
    assert "idempotency_key" in js

    # Session lifecycle tucked safely inside "..." dropdown menu
    assert 'id="session-menu"' in html
    assert 'data-session-action="new"' in html
    assert 'data-session-action="reset"' in html
    assert "POLL_INTERVAL_MS = 3000" in js


def test_rest_api_contract_endpoints_wired() -> None:
    js = _read_asset(APP_JS)
    expected_fragments = (
        "/api/overview",
        "/api/messages?",
        "/messages",
        "/session/",
        "/attach",
        "/api/github/status",
        "/api/github/repos",
        "/api/github/onboard",
        "/api/projects/",
        "/agents",
    )
    for fragment in expected_fragments:
        assert fragment in js, f"Expected REST API path fragment missing from app.js: {fragment}"


def test_styles_css_status_dots_quotas_and_responsive_layout() -> None:
    css = _read_asset(STYLES_CSS)
    for token in (
        ".status-active",
        ".status-idle",
        ".status-stopped",
        ".status-failed",
        ".status-waiting",
        ".status-live",
        ".quota-meter",
        ".quota-window.is-low",
        ".quota-window.is-out",
        ".delivery-queued",
        ".delivery-delivered",
        ".delivery-answered",
        ".delivery-failed",
        "@media",
        "prefers-color-scheme: dark",
    ):
        assert token in css, f"Expected CSS rule missing from styles.css: {token}"


def test_first_look_answers_who_works_who_waits_and_what_needs_the_operator() -> None:
    playwright = pytest.importorskip("playwright.sync_api")
    soon = (datetime.now(UTC) + timedelta(minutes=30)).isoformat()
    errors: list[str] = []
    saved: list[dict] = []
    released: list[str] = []
    offline = {"now": False}
    version = {"now": "1"}
    project = {"id": "one", "name": "todo-app", "orchestrator": "planner", "permissions": {"mode": "full", "flags": {}}}
    agents = [
        {"id": "planner", "name": "Planner", "provider": "claude", "live": True, "listening": False, "queued_count": 2},
        {"id": "api", "name": "Api", "provider": "codex", "status": "active", "current_task": "Add due dates"},
        {"id": "web", "name": "Web", "provider": "claude", "status": "idle"},
        {"id": "docs", "name": "Docs", "provider": "codex", "status": "idle", "task_message_id": "held",
         "hold": {"reason": "quota_low", "provider": "codex", "window_minutes": 300, "remaining_pct": 2,
                  "resets_at": soon, "checks_left": 4}},
        {"id": "tests", "name": "Tests", "provider": "antigravity", "status": "failed",
         "last_error": "provider exited (code 1): Database locked"},
        {"id": "away", "name": "Away", "provider": "remote", "status": "active",
         "peer": "desk", "role": "Builder on desk (site)", "current_task": "Peer not reachable since earlier today"},
    ]
    for agent in agents:
        agent |= {"project_id": "one", "parent_agent_id": None if agent["id"] == "planner" else "planner"}
    handoffs = [
        {"id": "q", "sender_id": "web", "recipient_id": "api", "intent": "ask", "delivery_state": "queued"},
        {"id": "r", "sender_id": "api", "recipient_id": "web", "intent": "report", "delivery_state": "queued"},
        {"id": "t", "sender_id": "planner", "recipient_id": "web", "intent": "task", "delivery_state": "answered"},
    ]
    quotas = [{"provider": "codex", "status": "low", "remaining_pct": 2,
               "windows": [{"minutes": 300, "remaining_pct": 2, "reset_at": soon}]},
              {"provider": "antigravity", "status": "ok", "remaining_pct": 40, "windows": [
                  {"label": "Alpha", "minutes": 300, "remaining_pct": 90, "reset_at": soon},
                  {"label": "Alpha", "minutes": 10080, "remaining_pct": 60, "reset_at": soon},
                  {"label": "Beta", "minutes": 300, "remaining_pct": 40, "reset_at": soon}]}]
    results: list[dict] = []
    report = "\n".join(f"Line {n} of the result" for n in range(60))

    def serve(route):
        path = urlsplit(route.request.url).path
        if path in ("/", "/app.js", "/styles.css"):
            route.fulfill(path=WEB_DIR / (path[1:] or "index.html"))
        elif offline["now"]:
            route.abort()
        elif path == "/api/overview":
            route.fulfill(headers={"X-Hivelet-Version": version["now"]},
                          json={"projects": [project], "agents": agents, "handoffs": handoffs, "workers": [],
                                "results": results, "quotas": quotas})
        elif path == "/api/messages" and "agent_id=planner" in route.request.url:
            route.fulfill(json={"messages": [
                {"id": f"m{n}", "body": report if n == 1 else "Later", "channel": "result" if n == 1 else "ui",
                 "sender": "Planner", "recipient": "user", "project_id": "one", "delivery_state": "delivered"}
                for n in range(30)]})
        elif path == "/api/messages":
            route.fulfill(json={"messages": [
                {"id": task, "body": task, "channel": "agent", "sender": "Planner", "recipient": "Docs",
                 "recipient_agent_id": "docs", "project_id": "one", "delivery_state": "queued"}
                for task in ("held", "next")]})
        elif path.startswith("/api/messages/"):
            released.append(path)
            agents[3] |= {"hold": None, "status": "failed", "last_error": "Quota hold cancelled."}
            route.fulfill(json={})
        elif path == "/api/projects/one/agents":
            saved.extend(route.request.post_data_json["agents"])
            route.fulfill(json={"agents": saved})
        else:
            route.abort()

    with playwright.sync_playwright() as api:
        if not Path(api.chromium.executable_path).is_file():
            pytest.skip("Requires a local Playwright Chromium installation")
        browser = api.chromium.launch()
        page = browser.new_page(viewport={"width": 1280, "height": 800})
        page.set_default_timeout(8000)
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.route("**/*", serve)
        page.goto("http://hivelet.invalid/")

        def node(name):
            return page.locator(".graph-node").filter(
                has=page.get_by_role("button", name=f"Open conversation with {name}", exact=True))

        node("Api").wait_for()
        assert "Working" in node("Api").inner_text() and "Add due dates" in node("Api").inner_text()
        assert "Waiting for Api" in node("Web").inner_text()
        assert "Waiting for quota until" in node("Docs").inner_text()
        assert "Your session" in node("Planner").inner_text() and "Mail waits" in node("Planner").inner_text()
        assert node("Planner").get_by_role("button", name="Open CLI").count() == 0
        assert page.locator(".route-path").count() == 1  # reports and finished work draw no arrow
        assert "2% left" in page.locator(".quota-window.is-low").inner_text()
        assert "resets" in page.locator(".quota-window").last.inner_text()
        # One reading for each model group. The details list every limit.
        readings = page.locator(".quota-left").all_text_contents()
        assert readings == ["Beta 5h 40% left", "Alpha 7d 60% left", "5h 2% left"]
        page.locator(".quota-pill").nth(0).click()
        assert "Alpha 5h · 90% left" in page.locator("#quota-detail").inner_text()
        page.locator(".quota-pill").nth(0).click()
        assert page.locator(".attention-row strong").all_inner_texts() == ["Planner has 2 messages", "Tests failed"]

        assert page.locator("#results").is_hidden()
        results.append({"id": "m1", "project_id": "one", "sender": "Planner", "sender_id": "planner",
                        "body": "Line 0 of the result Line 1", "created_at": soon})
        row = page.locator(".result-row")
        row.wait_for()
        assert "Planner" in row.inner_text() and "Line 0 of the result" in row.inner_text()
        row.click()
        card = page.locator(".message-item.is-result")
        card.get_by_text("Line 59 of the result").wait_for()
        assert "Result for you" in card.inner_text()
        assert card.get_by_role("button", name="Show less").count() == 1
        assert page.evaluate("document.querySelector('.is-result').getBoundingClientRect().top") < 300
        page.get_by_role("button", name="Team", exact=True).click()

        assert "on desk" in node("Away").inner_text() and "Cannot reach desk" in node("Away").inner_text()
        assert page.locator(".attention-row span").last.inner_text() == "Database locked"
        assert "on desk" in page.locator(".agent-card[data-agent-id=away]").inner_text()
        # Only the sending client is controlled here.
        assert node("Away").get_by_role("button", name="Open CLI").count() == 0
        node("Away").get_by_role("button", name="Open conversation with Away").press("Enter")
        assert "not reachable since" in page.locator("#selected-subtitle").inner_text()
        assert page.locator("#header-open-cli-btn").is_hidden()
        assert page.locator("#turn-settings").is_hidden()
        page.locator("#session-menu-btn").press("Enter")
        assert page.get_by_role("menuitem").all_inner_texts() == ["Stop", "Remove agent\u2026"]
        page.keyboard.press("Escape")
        page.get_by_role("button", name="Team", exact=True).click()
        # Without a usable reset time the hold never ends by itself, so it needs the operator.
        agents[3]["hold"] |= {"resets_at": None, "checks_left": 0, "window_minutes": None, "remaining_pct": None}
        page.locator(".attention-row strong", has_text="Docs waits for quota").wait_for()
        assert "until" not in node("Docs").locator(".agent-state").inner_text()
        node("Docs").get_by_role("button", name="Open conversation with Docs").click()
        assert page.locator("#composer-notice").inner_text() == "Waiting for quota. New messages wait too."
        page.get_by_role("button", name="Let the lead reassign it").wait_for()
        assert page.locator(".message-actions button").all_inner_texts() == ["Cancel", "Let the lead reassign it"]
        page.get_by_role("button", name="Cancel", exact=True).click()
        page.get_by_text("Task cancelled").wait_for()
        assert released == ["/api/messages/held/cancel-hold"]
        page.get_by_role("button", name="Team", exact=True).click()
        assert "Ready" in node("Docs").inner_text()
        assert page.locator(".attention-row").count() == 2

        # Hivelet does not run the operator's own session.
        node("Planner").get_by_role("button", name="Open conversation with Planner").press("Enter")
        assert page.locator("#header-open-cli-btn").is_hidden()
        assert "not listening" in page.locator("#composer-notice").inner_text()
        page.locator("#session-menu-btn").press("Enter")
        assert page.get_by_role("menuitem").all_inner_texts() == ["Remove agent…"]
        page.keyboard.press("Escape")
        assert page.evaluate("document.activeElement.id") == "session-menu-btn"

        # Keyboard focus survives a redraw.
        web = page.locator(".agent-card[data-agent-id=web]")
        web.focus()
        agents[2]["status"] = "active"
        web.get_by_text("Working").wait_for()
        assert page.evaluate("document.activeElement.dataset.agentId") == "web"

        page.get_by_role("button", name="Add agent").click()
        assert page.evaluate("document.getElementById('app-shell').inert")
        name = page.get_by_label("Agent name")
        name.fill("api")
        page.locator("#start-team-btn").click()
        page.get_by_text("There is already an agent called api").wait_for()
        assert not saved
        name.fill("Styles")
        page.locator("#start-team-btn").click()
        page.locator("#connect-repo-modal").wait_for(state="hidden")
        assert saved == [{"name": "Styles", "provider": "claude", "parent_agent_name": "Planner"}]

        offline["now"] = True
        page.get_by_text("This is the last known state.").wait_for()
        offline["now"] = False
        page.locator("#offline-bar").wait_for(state="hidden")
        version["now"] = "2"
        page.get_by_text("Hivelet was updated. Reload this page").wait_for()
        assert page.locator(".is-offline").count() == 0
        agents.clear()
        page.get_by_role("button", name="Team", exact=True).click()
        page.get_by_text("Add the first agent to todo-app.").wait_for()
        assert not errors
        browser.close()


def test_first_run_gives_the_join_command_and_names_missing_clis() -> None:
    playwright = pytest.importorskip("playwright.sync_api")

    def serve(route):
        path = urlsplit(route.request.url).path
        if path in ("/", "/app.js", "/styles.css"):
            route.fulfill(path=WEB_DIR / (path[1:] or "index.html"))
        elif path == "/api/overview":
            route.fulfill(json={"projects": [], "agents": [], "handoffs": [], "workers": []})
        elif path == "/api/quotas":
            # The exact notes QuotaService gives when the executable was not found.
            route.fulfill(json={"quotas": quotas})
        else:
            route.fulfill(json={"messages": []})

    service = QuotaService(agy_executable="no-such-cli-on-this-computer")
    quotas = [HiveletRuntime._quota_dict(service.collect_one(p, "default")) for p in ("claude", "antigravity")]
    quotas.append({"provider": "codex", "account_label": "default", "status": "unknown", "source": "probe_unavailable",
                   "summary": "Codex app-server returned no usable quota windows."})
    with playwright.sync_playwright() as api:
        if not Path(api.chromium.executable_path).is_file():
            pytest.skip("Requires a local Playwright Chromium installation")
        browser = api.chromium.launch()
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.set_default_timeout(8000)
        page.route("**/*", serve)
        page.goto("http://localhost:8790/")
        page.get_by_text("Not found on this computer: Claude, Antigravity.").wait_for()
        command = page.locator(".first-run code")
        assert command.inner_text() == "hivelet join Lead --provider codex"
        page.get_by_role("button", name="Claude Code").press("Enter")
        assert command.inner_text() == "hivelet join Lead --provider claude"
        assert page.evaluate("document.activeElement.textContent") == "Claude Code"
        assert page.locator(".first-run").get_by_role("button", name="Connect repo").is_visible()
        assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
        page.goto("http://localhost:8800/")
        page.get_by_text("--port 8800").wait_for()
        browser.close()


def test_demo_deck_still_fits_the_runtime() -> None:
    demo = runpy.run_path(str(REPO_ROOT / "examples" / "demo_deck.py"))
    for provider in demo["WINDOWS"]:
        assert demo["DemoQuota"]().collect_one(provider).to_dict()["windows"]
