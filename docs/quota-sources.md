# Quota and reset-window sources

How Hivelet collects local quota readings (`src/hivelet/quota.py`), checked against **Claude Code 2.1.355**,
**Codex 0.180.0**, and **Antigravity CLI 1.6.4** on 28–29 December 2026.

## Rules

1. **Never guess missing limits.** When a probe is unsupported, fails, or returns unparseable output, Hivelet reports
   `status = "unknown"` (`remaining_pct = None`, `reset_at = None`).
2. **Keep providers and accounts separate.** Every record is keyed by `(provider, account_label)`. Readings are never
   averaged or blended across providers or accounts.
3. **Mark stale data explicitly.** Any `ok`, `low`, or `exhausted` observation transitions to `stale` once
   `now - observed_at > stale_after_seconds` (default 900 seconds). `unknown` stays `unknown`.
4. **No secrets or PII.** Account profiles use local aliases only (`default`, `work`, etc.). Emails, bearer tokens, and
   API keys are scrubbed from summaries.
5. **Headless on Windows.** Local probes run with `subprocess.CREATE_NO_WINDOW` and resolve executables via `shutil.which`.

## Record fields and status

Each `ProviderQuotaRecord` carries: `provider`, `account_label`, `status`, `remaining_pct` (0–100 or `null`), `windows`
(`minutes`, `remaining_pct`, `reset_at`), `buckets` (per-group display limits with `label`, `minutes`, `remaining_pct`,
`reset_at`), `reset_at`, `summary`, `source`, `observed_at` (ISO-8601 UTC), `stale_after_seconds`, and `is_stale`.

| Status | Meaning |
| --- | --- |
| `ok` | Fresh reading above `low_threshold_pct` (default `20.0%`). |
| `low` | Fresh reading with `0 < remaining_pct <= 20.0%`, or an explicit low-quota runtime message. |
| `exhausted` | Fresh reading at `0%`, HTTP `429`, or an explicit rate/usage limit error from the CLI. |
| `stale` | Observation older than `stale_after_seconds`; preserves `observed_at`, `source`, and `reset_at`. |
| `unknown` | No supported source, probe unavailable, or no valid observation yet. |

## Sources by provider

| Provider | Native probe | Multi-account isolation | Fallback |
| --- | --- | --- | --- |
| **Claude Code** (`claude`) | Stream-JSON `control_request` (`get_usage`, `skip_behaviors: true`) | Active login for `default`; isolated `CLAUDE_CONFIG_DIR` for named aliases | Observed runtime limits |
| **Codex** (`codex`) | `codex app-server --listen stdio://` (`account/rateLimits/read`) | Active login for `default`; isolated `CODEX_HOME` for named aliases | Observed runtime limits |
| **Antigravity** (`agy`) | `agy usage --json` | Current CLI login only (`default`) | Observed runtime limits |

### Claude Code

Checked on Claude Code **2.1.355**. Hivelet sends one stream-JSON `control_request` (`subtype: "get_usage"`,
`skip_behaviors: true`) with `--no-session-persistence --strict-mcp-config --safe-mode --restricted`. No prompt is sent.
When `rate_limits_available` is `true`, `five_hour` (300 min) and `seven_day` (10080 min) are converted to
`100 - utilization` with their `resets_at` timestamps (`source = "claude_get_usage"`). The lower remaining percentage sets
the headline.

### Codex

Checked on Codex **0.180.0**. Hivelet starts `codex app-server --listen stdio://`, initializes the
[Codex app-server protocol](https://learn.chatgpt.com/docs/app-server), and calls `account/rateLimits/read` without
starting a turn (`source = "codex_app_server"`). Valid `primary` and `secondary` windows use `100 - usedPercent`,
`windowDurationMins`, and UTC `resetsAt`. The lowest remaining percentage sets the headline.

### Antigravity

Checked on Antigravity CLI **1.6.4**. `agy usage --json` returns model groups under `command.data.groups[].buckets[]`,
each with `window`, `remaining_fraction` (0.0–1.0), and optional `reset_time` (`source = "agy_usage_cli"`). Hivelet
converts each fraction to a percentage, records every bucket in `buckets` for the dashboard and `hivelet team`, and
uses the minimum bucket for the account headline (never averaging). Holds currently follow the headline reading. Named
aliases never run `agy usage`; see [provider capabilities](provider-capabilities.md#selecting-a-native-profile).

### Runtime limit capture

When a managed turn fails with an explicit limit error (`429`, `rate limit`, `usage limit`, `quota exceeded`,
`hit your limit`, `too many requests`), `ObservedLimitStore` inspects only the line reporting the limit and extracts any
ISO-8601 timestamp, relative duration (`retry after`, `try again in`, `resets in`), or named reset phrase
(`source = "observed_runtime_event"`).

For read-only compatibility with older local snapshots, `ObservedLimitStore.load_legacy_provider_limits_file` can also
load a JSON map of `{provider: {summary, resets, recorded_at}}` scoped to one explicit `account_label`
(`source = "provider_limits_file"`).
