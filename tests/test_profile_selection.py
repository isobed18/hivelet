"""Capability discovery and team configuration must not authenticate, enumerate or launch any CLI."""

import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from hivelet.profiles import profile_capability
from hivelet.server import PROVIDERS, create_app
from test_server_api import TestClient, create_project, make_runtime


def test_overview_explains_profiles_without_usage_or_discovery(tmp_path, monkeypatch):
    rt = make_runtime(tmp_path).runtime
    monkeypatch.setattr(rt, "quotas", lambda: pytest.fail("unexpected quota probe"))
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(tmp_path))
    (tmp_path / "codex" / "unused").mkdir(parents=True)
    with TestClient(create_app(rt)) as client:
        caps = client.get("/api/overview?include_quotas=false").json()["profile_capabilities"]
        assert {p: info["selector"] for p, info in caps.items()} == {
            "claude": "CLAUDE_CONFIG_DIR", "codex": "CODEX_HOME", "antigravity": None,
        }
        assert all(info["verifies_login"] is False for info in caps.values())
        assert not caps["antigravity"]["supports_named_profiles"]
        assert "no verified named profile selector" in caps["antigravity"]["note"]
        assert "unused" not in json.dumps(caps) and tmp_path.name not in json.dumps(caps)


@pytest.mark.parametrize("provider,alias", [("agy", "blue"), ("claude", "missing"), ("codex", "")])
def test_bad_explicit_profile_rejects_team_before_any_inserts(tmp_path, monkeypatch, provider, alias):
    rt = make_runtime(tmp_path).runtime
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(tmp_path))
    (tmp_path / "antigravity" / "blue").mkdir(parents=True)
    with TestClient(create_app(rt)) as client:
        project = create_project(client, tmp_path)
        response = client.post(f"/api/projects/{project['id']}/agents", json={"agents": [
            dict(name="first", provider="codex"), dict(name="last", provider=provider, account_ref=alias),
        ]})
        assert response.status_code == 422 and tmp_path.name not in response.text
        assert not rt.store.list_agents()


def test_named_team_cannot_carry_an_alias_between_providers_implicitly(tmp_path, monkeypatch):
    rt = make_runtime(tmp_path).runtime
    monkeypatch.setenv("HIVELET_PROFILES_DIR", str(tmp_path))
    for provider in ("codex", "claude"):
        (tmp_path / provider / "blue").mkdir(parents=True)
    with TestClient(create_app(rt)) as client:
        path = f"/api/projects/{create_project(client, tmp_path)['id']}/agents"

        def save(provider, **kwargs):
            return client.post(path, json={"agents": [dict(name="writer", provider=provider, **kwargs)]})

        assert save("codex", account_ref="blue").status_code == 200
        assert save("codex", role="writer").json()["agents"][0]["account_ref"] == "blue"
        rejected = client.post(path, json={"agents": [
            dict(name="partial", provider="codex"), dict(name="writer", provider="claude"),
        ]})
        assert rejected.status_code == 422
        assert rt.store.get_agent_by_name("partial") is None
        assert save("claude", account_ref=None).status_code == 422
        assert save("codex", account_ref=None).status_code == 422
        assert rt.store.get_agent_by_name("writer").provider == "codex"
        assert save("claude", account_ref="blue").status_code == 200
        assert save("agy", account_ref="default").status_code == 200


def test_old_unsupported_profile_explains_unknown_quota(tmp_path):
    rt = make_runtime(tmp_path).runtime
    rt.store.create_agent("old", "antigravity", account_ref="legacy")
    with TestClient(create_app(rt)) as client:
        entries = client.get("/api/quotas").json()["quotas"]
        record = next(q for q in entries if q["account_label"] == "legacy")
        assert record["status"] == "unknown" and record["remaining_pct"] is None
        assert record["note"] == profile_capability("antigravity")["note"]


def test_team_editor_only_sends_operator_selected_profiles():
    playwright = pytest.importorskip("playwright.sync_api")
    web = Path(__file__).resolve().parents[1] / "src" / "hivelet" / "web"
    submitted = []

    def serve(route):
        path = urlsplit(route.request.url).path
        if path in ("/", "/app.js", "/styles.css"):
            route.fulfill(path=web / (path[1:] or "index.html"))
        elif path == "/api/overview":
            route.fulfill(json={"profile_capabilities": {p: profile_capability(p) for p in PROVIDERS}})
        elif path == "/api/github/status":
            route.fulfill(json={"authenticated": True})
        elif path == "/api/github/repos":
            route.fulfill(json={"repos": [{"full_name": "offline/demo"}]})
        elif path == "/api/github/onboard":
            route.fulfill(json={"project": {"id": "one"}, "proposed_team": [
                {"name": "writer", "provider": "codex", "model": "exact", "account_ref": "untrusted"},
                {"name": "reader", "provider": "antigravity"},
            ]})
        elif path == "/api/projects/one/agents":
            submitted.extend(route.request.post_data_json["agents"])
            route.fulfill(json={"agents": submitted})
        else:
            route.abort()

    with playwright.sync_playwright() as api:
        if not Path(api.chromium.executable_path).is_file():
            pytest.skip("Requires local Chromium")
        browser = api.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(5000)
        page.route("**/*", serve)
        page.goto("http://hivelet.invalid/")
        page.locator("#connect-repo-btn").click()
        page.locator(".repo-row").click()
        page.locator("#propose-team-btn").click()
        profiles = page.get_by_label("CLI profile alias")
        assert profiles.first.is_editable() and profiles.first.input_value() == ""
        assert not profiles.last.is_editable() and "current" in profiles.last.get_attribute("title").lower()
        profiles.first.fill("blue")
        provider = page.locator(".proposed-agent-row select").first
        provider.select_option("antigravity")
        assert provider.input_value() == "codex" and profiles.first.input_value() == "blue"
        profiles.first.fill("")
        provider.select_option("antigravity")
        assert not profiles.first.is_editable()
        provider.select_option("codex")
        profiles.first.fill("blue")
        for width in (1200, 390):
            page.set_viewport_size({"width": width, "height": 840})
            assert page.locator("#proposed-team-list").evaluate("el => el.scrollWidth <= el.clientWidth")
        with page.expect_response("**/api/projects/one/agents"):
            page.locator("#start-team-btn").click()
        assert submitted == [dict(name="writer", provider="codex", model="exact", account_ref="blue"),
                             dict(name="reader", provider="antigravity")]
        browser.close()
