"""Comprehensive offline unit tests for Hivelet quota collector & GitHub onboarding.

Zero real network calls, zero real credentials, zero real account identifiers.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import subprocess
import sys
from typing import Any, Mapping, Optional, Sequence

import pytest

from hivelet import github_onboarding, quota
from hivelet.cli import _quota_line
from hivelet.github_onboarding import (
    CommandResult as GhCommandResult,
    DetectedStack,
    GitHubOnboardingError,
    GitHubOnboardingService,
    RepoAttachError,
    RepoSummary,
    build_team_proposal_prompt,
    detect_repo_stack,
    extract_github_full_name_from_remote,
    sanitize_display_handle,
    validate_repo_full_name,
)
from hivelet.quota import (
    AntigravityQuotaProbe,
    ClaudeQuotaProbe,
    CodexQuotaProbe,
    CommandResult as QuotaCommandResult,
    ObservedLimitStore,
    ProviderQuotaRecord,
    QuotaService,
    QuotaStatus,
    QuotaWindow,
    format_iso_utc,
    parse_observed_cli_limit,
    redact_sensitive_text,
    sanitize_account_label,
)


FIXED_NOW = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)


def _make_agy_usage_json(buckets: list[dict[str, Any]]) -> str:
    return json.dumps(
        {
            "conversation_id": "conv-test",
            "status": "ok",
            "command": {
                "name": "usage",
                "data": {
                    "description": "Account quota usage",
                    "groups": [
                        {
                            "name": "Models",
                            "description": "Model quota buckets",
                            "buckets": buckets,
                        }
                    ],
                },
            },
        }
    )


# ---------------------------------------------------------------------------
# Quota status taxonomy, staleness, and privacy hygiene tests
# ---------------------------------------------------------------------------


def test_quota_status_ok_low_exhausted_from_antigravity_probe() -> None:
    def make_probe(fraction: float, reset_time: str = "2026-12-15T18:00:00Z") -> AntigravityQuotaProbe:
        payload = _make_agy_usage_json(
            [
                {
                    "id": "bucket-primary",
                    "name": "Primary",
                    "description": "Primary window",
                    "window": "5h",
                    "remaining_fraction": fraction,
                    "reset_time": reset_time,
                }
            ]
        )

        def runner(
            args: Sequence[str],
            timeout: float,
            env: Optional[Mapping[str, str]],
        ) -> QuotaCommandResult:
            assert list(args) == ["agy", "usage", "--json"]
            return QuotaCommandResult(returncode=0, stdout=payload, stderr="")

        return AntigravityQuotaProbe(command_runner=runner, stale_after_seconds=600)

    ok_rec = make_probe(0.75).probe("default", now=FIXED_NOW)
    assert ok_rec.status == QuotaStatus.OK
    assert ok_rec.remaining_pct == 75.0
    assert ok_rec.reset_at == "2026-12-15T18:00:00Z"
    assert ok_rec.source == "agy_usage_cli"
    assert ok_rec.observed_at == "2026-12-15T12:00:00Z"
    assert not ok_rec.is_stale_at(FIXED_NOW)

    low_rec = make_probe(0.15).probe("default", now=FIXED_NOW)
    assert low_rec.status == QuotaStatus.LOW
    assert low_rec.remaining_pct == 15.0

    exhausted_rec = make_probe(0.0).probe("default", now=FIXED_NOW)
    assert exhausted_rec.status == QuotaStatus.EXHAUSTED
    assert exhausted_rec.remaining_pct == 0.0


def test_antigravity_limits_name_their_group_and_window() -> None:
    def bucket(name, window, fraction, reset="2026-12-15T17:00:00Z"):
        return {"name": name, "window": window, "remaining_fraction": fraction, "reset_time": reset}

    payload = json.dumps({"command": {"data": {"groups": [
        {"name": "Alpha Models", "buckets": [bucket("Short", "5h", 0.5), bucket("Long", "weekly", 0.25)]},
        {"name": "Beta models", "buckets": [bucket("Small", "5h", 1.0), bucket("Big", "5h", 0.02, "tomorrow"),
                                            bucket("Extra", "monthly", 0.75)]},
    ]}}})
    probe = AntigravityQuotaProbe(command_runner=lambda *_: QuotaCommandResult(returncode=0, stdout=payload, stderr=""))
    data = probe.probe("default", now=FIXED_NOW).to_dict(now=FIXED_NOW)

    assert [(b["label"], b["minutes"], b["remaining_pct"]) for b in data["windows"]] == [
        ("Alpha", 300, 50.0), ("Alpha", 10080, 25.0),
        ("Beta Small", 300, 100.0), ("Beta Big", 300, 2.0), ("Beta Extra", None, 75.0),
    ]
    assert data["windows"][3]["reset_at"] is None  # not a time
    assert data["remaining_pct"] == 2.0

    line = _quota_line(data)
    assert "Alpha 5-hour window 50% left, resets " in line and "Alpha week 25% left" in line
    assert "Beta Big 5-hour window 2% left; Beta Extra 75% left" in line


def test_antigravity_probe_uses_tightest_bucket_never_averages() -> None:
    payload = _make_agy_usage_json(
        [
            {
                "id": "b1",
                "name": "Flash",
                "window": "5h",
                "remaining_fraction": 0.90,
                "reset_time": "2026-12-15T17:00:00Z",
            },
            {
                "id": "b2",
                "name": "Pro",
                "window": "5h",
                "remaining_fraction": 0.10,
                "reset_time": "2026-12-15T15:30:00Z",
            },
        ]
    )

    def runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> QuotaCommandResult:
        return QuotaCommandResult(returncode=0, stdout=payload, stderr="")

    probe = AntigravityQuotaProbe(command_runner=runner)
    record = probe.probe("default", now=FIXED_NOW)

    # Tightest bucket is 10%, NOT the average (50%).
    assert record.remaining_pct == 10.0
    assert record.status == QuotaStatus.LOW
    assert record.reset_at == "2026-12-15T15:30:00Z"


def test_stale_transition_past_ttl_and_is_stale_property() -> None:
    past = datetime.now(timezone.utc) - timedelta(seconds=120)
    stale_record = ProviderQuotaRecord(
        provider="claude",
        account_label="default",
        status=QuotaStatus.EXHAUSTED,
        remaining_pct=0.0,
        reset_at="2026-12-15T14:00:00Z",
        summary="429 rate limit exceeded",
        source="observed_runtime_event",
        observed_at=format_iso_utc(past),
        stale_after_seconds=60,
    )
    assert stale_record.is_stale is True
    transitioned = stale_record.with_freshness_applied()
    assert transitioned.status == QuotaStatus.STALE
    assert transitioned.observed_at == stale_record.observed_at
    assert transitioned.source == "observed_runtime_event"
    assert transitioned.reset_at == "2026-12-15T14:00:00Z"

    # Fresh observation within TTL remains fresh.
    fresh_record = ProviderQuotaRecord(
        provider="codex",
        account_label="work",
        status=QuotaStatus.OK,
        remaining_pct=85.0,
        reset_at=None,
        summary="85% remaining",
        source="observed_runtime_event",
        observed_at=format_iso_utc(FIXED_NOW),
        stale_after_seconds=300,
    )
    assert fresh_record.is_stale_at(FIXED_NOW + timedelta(seconds=299)) is False
    assert fresh_record.with_freshness_applied(FIXED_NOW + timedelta(seconds=299)).status == QuotaStatus.OK
    assert fresh_record.is_stale_at(FIXED_NOW + timedelta(seconds=301)) is True
    assert fresh_record.with_freshness_applied(FIXED_NOW + timedelta(seconds=301)).status == QuotaStatus.STALE

    # UNKNOWN stays UNKNOWN even past TTL (no observation ever existed).
    unknown_record = ProviderQuotaRecord(
        provider="claude",
        account_label="default",
        status=QuotaStatus.UNKNOWN,
        remaining_pct=None,
        reset_at=None,
        summary="No supported source",
        source="unsupported",
        observed_at=format_iso_utc(FIXED_NOW),
        stale_after_seconds=60,
    )
    assert unknown_record.with_freshness_applied(FIXED_NOW + timedelta(hours=2)).status == QuotaStatus.UNKNOWN


def test_unknown_when_no_supported_source_or_probe_unavailable() -> None:
    store = ObservedLimitStore()
    claude = ClaudeQuotaProbe(observed_store=store)
    codex = CodexQuotaProbe(observed_store=store)

    c_rec = claude.probe("default", now=FIXED_NOW)
    assert c_rec.status == QuotaStatus.UNKNOWN
    assert c_rec.remaining_pct is None
    assert c_rec.reset_at is None
    assert c_rec.source == "unsupported"

    x_rec = codex.probe("work", now=FIXED_NOW)
    assert x_rec.status == QuotaStatus.UNKNOWN
    assert x_rec.remaining_pct is None
    assert x_rec.reset_at is None
    assert x_rec.source == "unsupported"

    def missing_binary(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> QuotaCommandResult:
        raise FileNotFoundError("agy not installed")

    agy_missing = AntigravityQuotaProbe(observed_store=store, command_runner=missing_binary)
    a_rec = agy_missing.probe("default", now=FIXED_NOW)
    assert a_rec.status == QuotaStatus.UNKNOWN
    assert a_rec.remaining_pct is None
    assert a_rec.source == "probe_unavailable"


def test_claude_control_uses_no_prompt_or_transcript_scan(monkeypatch):
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        assert "--no-session-persistence" in cmd and "--safe-mode" in cmd
        assert kwargs["stderr"] == subprocess.DEVNULL
        request = json.loads(kwargs["input"])
        assert request["type"] == "control_request"
        assert request["request"] == {"subtype": "get_usage", "skip_behaviors": True}
        response = {"type": "control_response", "response": {
            "subtype": "success", "request_id": request["request_id"],
            "response": {"rate_limits_available": True, "rate_limits": {
                "five_hour": {"utilization": 83, "resets_at": "2026-12-15T16:00:00+02:00"},
                "seven_day": {"utilization": 5}, "other": {"utilization": 99},
            }},
        }}
        return subprocess.CompletedProcess(cmd, 0, json.dumps(response).encode())

    monkeypatch.setattr(subprocess, "run", run)
    probe = ClaudeQuotaProbe(executable="synthetic")
    record = probe.probe(now=FIXED_NOW)
    assert record.source == "claude_get_usage" and record.status == QuotaStatus.LOW
    assert record.reset_at == "2026-12-15T14:00:00Z"
    assert [(w.minutes, w.remaining_pct) for w in record.windows] == [(300, 17), (10080, 95)]
    assert probe.probe("another").status == QuotaStatus.UNKNOWN
    assert len(calls) == 1


@pytest.mark.parametrize("value", [-1, 101, True, "25%", None, float("nan")])
def test_claude_invalid_percentages_remain_unknown(monkeypatch, value):
    event = {"type": "control_response", "response": {"subtype": "success", "request_id": "quota",
             "response": {"rate_limits_available": True, "rate_limits": {"five_hour": {"utilization": value}}}}}
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: subprocess.CompletedProcess([], 0, json.dumps(event).encode()))
    assert ClaudeQuotaProbe(executable="test").probe().status == QuotaStatus.UNKNOWN


def test_codex_rpc_uses_only_rate_limit_endpoint_and_ignores_notifications(monkeypatch):
    class Server:
        stdout = io.BytesIO(
            b'{"id":1,"result":{}}\n{"method":"other","params":{}}\n'
            b'{"id":2,"result":{"rateLimits":{"primary":{"usedPercent":30,"windowDurationMins":300}}}}\n'
        )
        stdin = io.BytesIO()

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def wait(self, timeout):
            assert self.stdin.closed

    server = Server()
    sent = []

    def capture():
        sent.extend(json.loads(line)["method"] for line in server.stdin.getvalue().splitlines())
        io.BytesIO.close(server.stdin)

    monkeypatch.setattr(server.stdin, "close", capture)

    def launch(args, **kwargs):
        assert args == ["codex.exe", "app-server", "--listen", "stdio://"]
        assert kwargs["creationflags"] == quota.windows_creationflags()
        return server

    monkeypatch.setattr(subprocess, "Popen", launch)
    record = CodexQuotaProbe(executable="codex.exe").probe()
    assert record.remaining_pct == 70
    assert sent == ["initialize", "initialized", "account/rateLimits/read"]


def test_codex_native_windows_are_separate_and_never_reused_for_another_label(monkeypatch):
    calls = []

    def limits(executable, env):
        calls.append((executable, env))
        return {
            "primary": {"usedPercent": 83, "windowDurationMins": 300, "resetsAt": 1893456000},
            "secondary": {"usedPercent": 25, "windowDurationMins": 10080, "resetsAt": 1893542400},
            "irrelevant": "ignored",
        }

    monkeypatch.setattr("hivelet.quota.read_codex_limits", limits)
    probe = CodexQuotaProbe(executable="codex.exe")
    record = probe.probe()
    assert record.remaining_pct == 17 and record.status == QuotaStatus.LOW
    assert [(w.minutes, w.remaining_pct) for w in record.windows] == [(300, 17), (10080, 75)]
    data = record.to_dict()
    assert data["windows"][0]["reset_at"] == record.reset_at
    assert data["windows"][1]["reset_at"] != record.reset_at
    assert "ignored" not in str(data)
    assert probe.probe("another").status == QuotaStatus.UNKNOWN
    assert calls == [("codex.exe", None)]


@pytest.mark.parametrize("bad", [None, True, "85", -2, 133, float("nan")])
def test_codex_invalid_native_values_do_not_become_percentages(monkeypatch, bad):
    monkeypatch.setattr("hivelet.quota.read_codex_limits", lambda *_: {
        "primary": {"usedPercent": bad, "windowDurationMins": 300},
    })
    record = CodexQuotaProbe(executable="codex.exe").probe()
    assert record.status == QuotaStatus.UNKNOWN and record.remaining_pct is None and not record.windows


def test_antigravity_crash_reports_unknown_with_exit_status():
    probe = AntigravityQuotaProbe(command_runner=lambda *_: QuotaCommandResult(0xC0000005, "", ""))
    record = probe.probe("default", now=FIXED_NOW)
    assert record.status == QuotaStatus.UNKNOWN and record.remaining_pct is None
    assert "0xC0000005" in record.summary


def test_antigravity_probe_records_429_stderr_on_nonzero_exit() -> None:
    store = ObservedLimitStore()

    def rate_limited_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> QuotaCommandResult:
        return QuotaCommandResult(
            returncode=1,
            stdout="",
            stderr="HTTP 429 Too Many Requests; retry-after: 300",
        )

    probe = AntigravityQuotaProbe(observed_store=store, command_runner=rate_limited_runner)
    record = probe.probe("default", now=FIXED_NOW)
    assert record.status == QuotaStatus.EXHAUSTED
    assert record.reset_at == "2026-12-15T12:05:00Z"
    assert record.source == "observed_runtime_event"
    assert store.get("antigravity", "default", now=FIXED_NOW) is not None
    assert store.get("antigravity", "work", now=FIXED_NOW) is None


def test_observed_limit_parsing_429_and_reset_windows() -> None:
    # ISO timestamp extraction
    rec_iso = parse_observed_cli_limit(
        "claude",
        "work",
        "HTTP 429 Too Many Requests: rate limit exceeded. Resets at 2026-12-15T15:00:00Z",
        observed_at=FIXED_NOW,
    )
    assert rec_iso is not None
    assert rec_iso.status == QuotaStatus.EXHAUSTED
    assert rec_iso.remaining_pct == 0.0
    assert rec_iso.reset_at == "2026-12-15T15:00:00Z"
    assert rec_iso.source == "observed_runtime_event"

    # Relative duration extraction (Retry-After seconds)
    rec_rel_secs = parse_observed_cli_limit(
        "codex",
        "default",
        "Error 429: rate_limit_exceeded, Retry-After: 120",
        observed_at=FIXED_NOW,
    )
    assert rec_rel_secs is not None
    assert rec_rel_secs.status == QuotaStatus.EXHAUSTED
    assert rec_rel_secs.reset_at == "2026-12-15T12:02:00Z"

    # Relative hours + minutes extraction
    rec_rel_hm = parse_observed_cli_limit(
        "claude",
        "personal",
        "You have hit your limit. Resets in 2h 30m.",
        observed_at=FIXED_NOW,
    )
    assert rec_rel_hm is not None
    assert rec_rel_hm.status == QuotaStatus.EXHAUSTED
    assert rec_rel_hm.reset_at == "2026-12-15T14:30:00Z"

    # Named reset window phrase (including timezone parenthetical)
    rec_named = parse_observed_cli_limit(
        "claude",
        "default",
        "Usage limit reached; resets 10pm (UTC)",
        observed_at=FIXED_NOW,
    )
    assert rec_named is not None
    assert rec_named.status == QuotaStatus.EXHAUSTED
    assert rec_named.reset_at == "10pm (UTC)"

    # Percentage used/remaining parsing
    rec_low = parse_observed_cli_limit(
        "codex",
        "team",
        "Quota warning: 88% used in current window",
        observed_at=FIXED_NOW,
    )
    assert rec_low is not None
    assert rec_low.status == QuotaStatus.LOW
    assert rec_low.remaining_pct == 12.0

    # Ordinary non-limit CLI output must return None (never guess!)
    assert parse_observed_cli_limit("claude", "default", "Build succeeded in 1.2s") is None


def test_strict_separation_across_providers_and_accounts_zero_blending(monkeypatch) -> None:
    store = ObservedLimitStore(default_stale_after_seconds=600)
    # Two distinct Claude accounts: 'default' exhausted, 'work' untouched (unknown).
    store.record_cli_output(
        "claude",
        "default",
        "HTTP 429 rate limit exceeded, resets in 30 minutes",
        observed_at=FIXED_NOW,
    )
    # Codex 'default' has an old event that will be stale at FIXED_NOW + 20m.
    store.record_cli_output(
        "codex",
        "default",
        "Usage limit reached; try again in 15 minutes",
        observed_at=FIXED_NOW - timedelta(minutes=25),
    )

    def windows(executable, env):
        if not env:
            return ()
        return (QuotaWindow(300, {"first": 85, "second": 12}[env["CLAUDE_CONFIG_DIR"]], None),)

    monkeypatch.setattr("hivelet.quota.read_claude_windows", windows)

    def agy_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> QuotaCommandResult:
        assert not env, "Never run agy usage for a named alias"
        payload = _make_agy_usage_json(
            [
                {
                    "id": "main",
                    "name": "Main",
                    "window": "5h",
                    "remaining_fraction": 0.42,
                    "reset_time": "2026-12-15T18:00:00Z",
                }
            ]
        )
        return QuotaCommandResult(returncode=0, stdout=payload, stderr="")

    service = QuotaService(
        observed_store=store,
        probes={
            "claude": ClaudeQuotaProbe(executable="synthetic", observed_store=store, stale_after_seconds=600),
            "codex": CodexQuotaProbe(observed_store=store, stale_after_seconds=600),
            "antigravity": AntigravityQuotaProbe(
                observed_store=store,
                command_runner=agy_runner,
                stale_after_seconds=600,
            ),
        },
        stale_after_seconds=600,
    )
    service.register_account("claude", "default")
    service.register_account("claude", "work")
    service.register_account("codex", "default")
    service.register_account("codex", "backup")
    service.register_account("claude", "first", env={"CLAUDE_CONFIG_DIR": "first"})
    service.register_account("claude", "second", env={"CLAUDE_CONFIG_DIR": "second"})
    service.register_account("antigravity", "default")
    service.register_account("antigravity", "work", env={"AGY_PROFILE": "work"})

    records = service.collect_all(now=FIXED_NOW)

    assert set(records.keys()) == {
        ("claude", "first"),
        ("claude", "second"),
        ("claude", "default"),
        ("claude", "work"),
        ("codex", "default"),
        ("codex", "backup"),
        ("antigravity", "default"),
        ("antigravity", "work"),
    }

    assert records[("claude", "default")].status == QuotaStatus.EXHAUSTED
    assert records[("claude", "default")].remaining_pct == 0.0
    assert records[("claude", "work")].status == QuotaStatus.UNKNOWN
    assert records[("claude", "work")].remaining_pct is None

    assert records[("codex", "default")].status == QuotaStatus.STALE
    assert records[("codex", "backup")].status == QuotaStatus.UNKNOWN

    assert records[("claude", "first")].status == QuotaStatus.OK
    assert records[("claude", "first")].remaining_pct == 85.0
    assert records[("claude", "second")].status == QuotaStatus.LOW
    assert records[("claude", "second")].remaining_pct == 12.0
    assert records[("antigravity", "default")].remaining_pct == 42.0
    assert records[("antigravity", "work")].status == QuotaStatus.UNKNOWN
    assert records[("antigravity", "work")].remaining_pct is None

    # Snapshot serialization preserves separate records with zero aggregate/blended entries.
    snapshot = service.collect_snapshot(now=FIXED_NOW)
    assert len(snapshot) == 8
    assert all("provider" in item and "account_label" in item for item in snapshot)
    assert not hasattr(service, "combined_quota")
    assert not hasattr(service, "average_quota")


def test_legacy_provider_limits_file_loader_and_staleness(tmp_path: Path) -> None:
    limits_file = tmp_path / "provider_limits.json"
    old_ts = (FIXED_NOW - timedelta(hours=3)).timestamp()
    fresh_ts = (FIXED_NOW - timedelta(minutes=2)).timestamp()
    limits_file.write_text(
        json.dumps(
            {
                "claude": {
                    "provider": "claude",
                    "summary": "Hit your limit for user@example.com with Bearer sk-secretvalue123456",
                    "resets": "5pm (UTC)",
                    "recorded_at": fresh_ts,
                },
                "codex": {
                    "provider": "codex",
                    "summary": "Rate limit exceeded (429)",
                    "resets": None,
                    "recorded_at": old_ts,
                },
            }
        ),
        encoding="utf-8",
    )

    store = ObservedLimitStore(default_stale_after_seconds=900)
    loaded = store.load_legacy_provider_limits_file(limits_file, account_label="default")
    assert set(loaded.keys()) == {("claude", "default"), ("codex", "default")}

    claude_rec = store.get("claude", "default", now=FIXED_NOW)
    assert claude_rec is not None
    assert claude_rec.status == QuotaStatus.EXHAUSTED
    assert claude_rec.source == "provider_limits_file"
    assert claude_rec.reset_at == "5pm (UTC)"
    assert "user@example.com" not in claude_rec.summary
    assert "sk-secretvalue123456" not in claude_rec.summary

    # Old codex entry transitions to stale; other accounts are NOT affected.
    codex_rec = store.get("codex", "default", now=FIXED_NOW)
    assert codex_rec is not None
    assert codex_rec.status == QuotaStatus.STALE
    assert store.get("claude", "work", now=FIXED_NOW) is None


def test_privacy_rejects_emails_and_tokens_in_account_label() -> None:
    assert sanitize_account_label("work-primary") == "work-primary"
    with pytest.raises(ValueError):
        sanitize_account_label("alice@example.com")
    with pytest.raises(ValueError):
        sanitize_account_label("sk-ant-api03-secret12345")
    with pytest.raises(ValueError):
        sanitize_account_label("ghp_1234567890abcdef")

    scrubbed = redact_sensitive_text(
        "Auth failed for bob@corp.test using Bearer gho_1234567890abcdef"
    )
    assert "bob@corp.test" not in scrubbed
    assert "gho_1234567890abcdef" not in scrubbed


@pytest.mark.skipif(sys.platform != "win32", reason="The flag exists only on Windows")
def test_windows_create_no_window_passed_in_both_modules(monkeypatch: pytest.MonkeyPatch) -> None:
    captured_kwargs: list[dict[str, Any]] = []

    class FakeCompleted:
        returncode = 0
        stdout = "{}"
        stderr = ""

    def fake_run(argv: Sequence[str], **kwargs: Any) -> FakeCompleted:
        captured_kwargs.append(kwargs)
        return FakeCompleted()

    monkeypatch.setattr(subprocess, "run", fake_run)

    quota.run_probe_command(["agy", "usage", "--json"])
    github_onboarding.run_cli_command(["gh", "auth", "status", "--json", "hosts"])

    assert len(captured_kwargs) == 2
    for kwargs in captured_kwargs:
        assert kwargs.get("creationflags") == 0x08000000
        assert kwargs.get("stdin") == subprocess.DEVNULL


# ---------------------------------------------------------------------------
# GitHub Onboarding Service tests (100% offline mocked gh / git)
# ---------------------------------------------------------------------------


def test_github_check_auth_status_authenticated_and_redacted() -> None:
    calls: list[list[str]] = []

    def runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        calls.append(list(args))
        payload = {
            "hosts": {
                "github.com": [
                    {
                        "state": "success",
                        "active": True,
                        "host": "github.com",
                        "login": "octocat-dev",
                        "tokenSource": "keyring",
                        "scopes": "repo, read:org, gist",
                        "gitProtocol": "https",
                    }
                ]
            }
        }
        return GhCommandResult(returncode=0, stdout=json.dumps(payload), stderr="")

    svc = GitHubOnboardingService(command_runner=runner)
    status = svc.check_auth_status()

    assert calls == [["gh", "auth", "status", "--json", "hosts"]]
    assert "--show-token" not in calls[0]
    assert status.authenticated is True
    assert status.account_handle == "oc***v"
    assert "octocat-dev" not in (status.account_handle or "")
    assert status.scopes == ("gist", "read:org", "repo")
    assert status.error is None


def test_github_check_auth_status_unauthenticated_and_missing_cli() -> None:
    def unauth_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        return GhCommandResult(returncode=1, stdout="", stderr="You are not logged into any GitHub hosts.")

    svc = GitHubOnboardingService(command_runner=unauth_runner)
    status = svc.check_auth_status()
    assert status.authenticated is False
    assert status.account_handle is None
    assert status.scopes == ()
    assert status.error is not None

    def missing_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        raise FileNotFoundError("gh not found")

    svc_missing = GitHubOnboardingService(command_runner=missing_runner)
    status_missing = svc_missing.check_auth_status()
    assert status_missing.authenticated is False
    assert "FileNotFoundError" in (status_missing.error or "")

    assert sanitize_display_handle("alice@example.com") == "al***e"
    assert sanitize_display_handle("ghp_1234567890abcdef") == "[redacted]"


def test_github_list_authorized_repos() -> None:
    captured_args: list[list[str]] = []

    def runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        captured_args.append(list(args))
        items = [
            {
                "nameWithOwner": "acme/hivelet-demo",
                "isPrivate": True,
                "defaultBranchRef": {"name": "main"},
                "url": "https://github.com/acme/hivelet-demo",
                "description": "Demo repo for onboarding",
            },
            {
                "nameWithOwner": "acme/empty-sandbox",
                "isPrivate": False,
                "defaultBranchRef": None,
                "url": "https://github.com/acme/empty-sandbox",
                "description": None,
            },
        ]
        return GhCommandResult(returncode=0, stdout=json.dumps(items), stderr="")

    svc = GitHubOnboardingService(command_runner=runner)
    repos = svc.list_authorized_repos(limit=25)

    assert "--limit" in captured_args[0]
    assert "25" in captured_args[0]
    assert len(repos) == 2
    assert repos[0] == RepoSummary(
        full_name="acme/hivelet-demo",
        private=True,
        default_branch="main",
        url="https://github.com/acme/hivelet-demo",
        description="Demo repo for onboarding",
    )
    assert repos[1].default_branch == ""
    assert repos[1].private is False
    assert repos[1].description == ""

    with pytest.raises(ValueError):
        svc.list_authorized_repos(limit=0)


def test_github_list_authorized_repos_error() -> None:
    def failing_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        return GhCommandResult(returncode=1, stdout="", stderr="HTTP 401 unauthorized")

    svc = GitHubOnboardingService(command_runner=failing_runner)
    with pytest.raises(GitHubOnboardingError):
        svc.list_authorized_repos()


def test_detect_repo_stack_multilang_and_ignores_build_dirs(tmp_path: Path) -> None:
    # Create a multi-stack sample repository
    (tmp_path / "pyproject.toml").write_text("[tool.pytest.ini_options]\n", encoding="utf-8")
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "app.py").write_text("print('hi')\n", encoding="utf-8")
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_app.py").write_text("def test_ok(): pass\n", encoding="utf-8")
    (tmp_path / "package.json").write_text(
        json.dumps(
            {
                "name": "web",
                "scripts": {"test": "vitest"},
                "devDependencies": {"typescript": "^5.0.0", "vitest": "^2.0.0"},
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "tsconfig.json").write_text("{}", encoding="utf-8")
    (tmp_path / "Cargo.toml").write_text("[package]\nname = 'demo'\n", encoding="utf-8")
    (tmp_path / "go.mod").write_text("module example.com/demo\n", encoding="utf-8")
    (tmp_path / "Dockerfile").write_text("FROM python:3.12-slim\n", encoding="utf-8")
    (tmp_path / ".github" / "workflows").mkdir(parents=True)
    (tmp_path / ".github" / "workflows" / "ci.yml").write_text("name: CI\n", encoding="utf-8")

    # Files inside ignored directories must NOT trigger false stack detections.
    (tmp_path / "node_modules" / "fake_rust").mkdir(parents=True)
    (tmp_path / ".venv" / "lib").mkdir(parents=True)

    stack = detect_repo_stack(tmp_path)
    assert "Python" in stack.languages
    assert "TypeScript" in stack.languages
    assert "Rust" in stack.languages
    assert "Go" in stack.languages
    assert stack.has_docker is True
    assert stack.has_tests is True
    assert "Docker" in stack.tools
    assert "Node.js" in stack.tools
    assert "Cargo" in stack.tools
    assert "Go Modules" in stack.tools
    assert "GitHub Actions" in stack.tools
    assert "pytest" in stack.test_indicators
    assert "vitest" in stack.test_indicators
    assert "tests/" in stack.test_indicators


def test_attach_or_clone_repo_clones_and_attaches_safely(tmp_path: Path) -> None:
    calls: list[list[str]] = []

    def clone_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        calls.append(list(args))
        if args[0] == "gh" and args[1:3] == ["repo", "clone"]:
            target = Path(args[4])
            target.mkdir(parents=True, exist_ok=True)
            (target / ".git").mkdir(exist_ok=True)
            return GhCommandResult(returncode=0, stdout="", stderr="")
        if args[0] == "git" and "get-url" in args:
            return GhCommandResult(
                returncode=0,
                stdout="https://github.com/acme/demo-repo.git\n",
                stderr="",
            )
        if args[0] == "git" and "rev-parse" in args:
            return GhCommandResult(returncode=0, stdout="main\n", stderr="")
        return GhCommandResult(returncode=1, stdout="", stderr="unexpected command")

    svc = GitHubOnboardingService(command_runner=clone_runner)
    dest = tmp_path / "demo-repo"

    # 1. Clone into non-existent directory
    cloned = svc.attach_or_clone_repo("acme/demo-repo", dest)
    assert cloned.action == "cloned"
    assert cloned.full_name == "acme/demo-repo"
    assert cloned.local_path == dest
    assert cloned.current_branch == "main"
    assert any(c[:4] == ["gh", "repo", "clone", "acme/demo-repo"] for c in calls)

    # 2. Re-attaching to the existing valid checkout does NOT re-clone
    calls.clear()
    attached = svc.attach_or_clone_repo("acme/demo-repo", dest)
    assert attached.action == "attached"
    assert attached.full_name == "acme/demo-repo"
    assert not any(c[0] == "gh" for c in calls)


def test_attach_or_clone_repo_refuses_other_projects_and_non_git_dirs(tmp_path: Path) -> None:
    # A. Existing non-git directory with user files must never be touched
    non_git_dir = tmp_path / "my-notes"
    non_git_dir.mkdir()
    (non_git_dir / "README.txt").write_text("important", encoding="utf-8")

    def unused_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        raise AssertionError("Should not invoke CLI for non-git dir")

    svc_non_git = GitHubOnboardingService(command_runner=unused_runner)
    with pytest.raises(RepoAttachError, match="non-git"):
        svc_non_git.attach_or_clone_repo("acme/demo-repo", non_git_dir)

    # B. Existing git repo pointing to a DIFFERENT repository must be refused
    other_project = tmp_path / "other-project"
    other_project.mkdir()
    (other_project / ".git").mkdir()

    def other_remote_runner(
        args: Sequence[str],
        timeout: float,
        env: Optional[Mapping[str, str]],
    ) -> GhCommandResult:
        if "get-url" in args:
            return GhCommandResult(
                returncode=0,
                stdout="git@github.com:acme/paused-project.git\n",
                stderr="",
            )
        return GhCommandResult(returncode=0, stdout="main\n", stderr="")

    svc_other = GitHubOnboardingService(command_runner=other_remote_runner)
    with pytest.raises(RepoAttachError, match="Refusing to touch another project"):
        svc_other.attach_or_clone_repo("acme/demo-repo", other_project)

    # C. Path traversal / malformed repo names rejected
    with pytest.raises(ValueError):
        validate_repo_full_name("../evil/repo")
    with pytest.raises(ValueError):
        validate_repo_full_name("just-one-part")

    # D. Remote URL extractor handles HTTPS, SSH, and dotted repo names
    assert extract_github_full_name_from_remote("https://github.com/acme/my.repo.git") == "acme/my.repo"
    assert extract_github_full_name_from_remote("git@github.com:acme/my.repo.git") == "acme/my.repo"
    assert extract_github_full_name_from_remote("https://github.com/acme/demo") == "acme/demo"


def test_build_team_proposal_prompt_is_transparent_and_respects_ownership() -> None:
    repo = RepoSummary(
        full_name="acme/hivelet-demo",
        private=True,
        default_branch="main",
        url="https://github.com/acme/hivelet-demo",
        description="Harmless test repo for multi-provider onboarding",
    )
    stack = DetectedStack(
        languages=("Python", "TypeScript"),
        tools=("Docker", "Node.js", "pytest"),
        has_docker=True,
        has_tests=True,
        test_indicators=("pytest", "tests/"),
        config_files=("Dockerfile", "package.json", "pyproject.toml"),
    )

    prompt = build_team_proposal_prompt(repo, stack)
    assert "acme/hivelet-demo" in prompt
    assert "private" in prompt
    assert "Python, TypeScript" in prompt
    assert "Docker: yes" in prompt
    assert "pytest" in prompt
    assert "without rewriting or judging it" in prompt
    assert "two distinct providers" in prompt
