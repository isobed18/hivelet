"""Honest per-provider and per-account quota and reset-window collector.

Design invariants (Hivelet Issue #3):
- Every quota record is scoped strictly to a single ``(provider, account_label)``.
- Limits are NEVER guessed when no supported local source exists (status='unknown').
- Limits are NEVER combined, merged, or averaged across providers or accounts.
- Observations older than ``stale_after_seconds`` transition explicitly to ``stale``.
- Secrets, tokens, raw emails, and org IDs are never stored in records or labels.
- Subprocess probes on Windows always pass ``subprocess.CREATE_NO_WINDOW``.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from enum import Enum
import json
import queue
import threading
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Callable, Mapping, Optional, Sequence


DEFAULT_STALE_AFTER_SECONDS = 900  # 15 minutes
DEFAULT_LOW_THRESHOLD_PCT = 20.0

_ACCOUNT_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SENSITIVE_LABEL_PREFIXES = (
    "sk-",
    "sk_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "aiza",
    "bearer ",
    "xoxb-",
    "xoxp-",
    "xapp-",
)

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_SECRET_TOKEN_RE = re.compile(
    r"(?:Bearer\s+[A-Za-z0-9._\-]+|"
    r"\b(?:sk-[A-Za-z0-9_\-]{8,}|gh[pousr]_[A-Za-z0-9]{10,}|"
    r"AIza[0-9A-Za-z\-_]{16,}|xox[bpa]-[A-Za-z0-9\-]{10,}))",
    re.IGNORECASE,
)

_ISO_TIMESTAMP_RE = re.compile(
    r"\b(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))\b"
)
_RELATIVE_DURATION_RE = re.compile(
    r"(?:retry[- ]?after[:\s]+|try again in\s+|resets?\s+in\s+|wait\s+)"
    r"(?:(\d+)\s*(?:days?|d)\b)?"
    r"[\s,]*(?:and\s+)?(?:(\d+)\s*(?:hours?|hrs?|h)\b)?"
    r"[\s,]*(?:and\s+)?(?:(\d+)\s*(?:minutes?|mins?|m)\b)?"
    r"[\s,]*(?:and\s+)?(?:(\d+)\s*(?:seconds?|secs?|s)?\b)?",
    re.IGNORECASE,
)
_NAMED_RESET_RE = re.compile(
    r"\bresets?\s+(?:at\s+|on\s+)?([A-Za-z0-9:.,/\- ]{1,40}?(?:(?:UTC|GMT|[ap]m)\b(?:\s*\([A-Za-z/_+-]{2,20}\))?|\([A-Za-z/_+-]{2,20}\)))",
    re.IGNORECASE,
)
_PCT_REMAINING_RE = re.compile(
    r"\b(\d{1,3}(?:\.\d+)?)\s*%\s*(?:remaining|left)\b",
    re.IGNORECASE,
)
_PCT_USED_RE = re.compile(
    r"\b(\d{1,3}(?:\.\d+)?)\s*%\s*(?:used|utilized|consumed)\b",
    re.IGNORECASE,
)
# Transient server overload and context-size failures are not subscription quota limits.
_NON_QUOTA_ERROR_RE = re.compile(
    r"(?:"
    r"overloaded_error|server_is_overloaded|servers?\s+(?:are|is)\s+overloaded|"
    r"temporarily overloaded|high traffic right now|service unavailable|"
    r"(?:api\s+error|http(?:/\d(?:\.\d)?)?|status|code)[:=\s]+(?:503|529)\b|"
    r"\b(?:503|529)\s+(?:overloaded|service unavailable|server)|"
    r"context[\s_-]*(?:length|window|limit)|prompt is too long|"
    r"input token count exceeds|maximum (?:number of )?tokens|maximum context|"
    r"too many total text bytes|max_tokens exceed|invalid_request_error"
    r")",
    re.IGNORECASE,
)
_EXHAUSTED_SIGNAL_RE = re.compile(
    r"(?<!\.)\b(?:"
    r"429|too[\s_]+many[\s_]+requests|rate[-_\s]?limit(?:ed|_error|_exceeded)?|usage limit|"
    r"quota\s+(?:exceeded|exhausted|limit|reached)|"
    r"(?:hit|reached)\s+your\s+(?:[a-z0-9-]+\s+){0,4}limit|"
    r"(?:usage|quota|session|weekly|5-hour|five-hour|spend|rate|model)\s+limit\s+reached|"
    r"out of (?:quota|extra usage|usage credits)|"
    r"credits?\s+exhausted|insufficient_quota|resource_exhausted|quota_exhausted|"
    r"exhausted your capacity|capacity exhausted"
    r")\b",
    re.IGNORECASE,
)
_LOW_SIGNAL_RE = re.compile(
    r"\b(?:quota low|low quota|approaching (?:your )?(?:usage |rate )?limit|nearly out of quota)\b",
    re.IGNORECASE,
)


class QuotaStatus(str, Enum):
    """Exact status taxonomy for honest quota reporting."""

    OK = "ok"
    LOW = "low"
    EXHAUSTED = "exhausted"
    STALE = "stale"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class CommandResult:
    """Minimal result shape returned by a subprocess command runner."""

    returncode: int
    stdout: str
    stderr: str


CommandRunner = Callable[[Sequence[str], float, Optional[Mapping[str, str]]], CommandResult]


def utc_now() -> datetime:
    """Return the current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    """Format a datetime as canonical ISO-8601 UTC ending in ``Z``."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_iso_utc(value: str) -> datetime:
    """Parse an ISO-8601 timestamp into a timezone-aware UTC datetime."""
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def normalize_provider(provider: str) -> str:
    """Normalize a provider identifier to a clean lowercase slug."""
    slug = provider.strip().lower()
    if slug in ("agy", "antigravity"):
        return "antigravity"
    if slug in ("claude", "claude-code", "claude_code"):
        return "claude"
    if slug in ("codex", "openai-codex", "codex-cli"):
        return "codex"
    if not slug or not _ACCOUNT_LABEL_RE.match(slug):
        raise ValueError(f"Invalid provider identifier: {provider!r}")
    return slug


def sanitize_account_label(account_label: str) -> str:
    """Validate that ``account_label`` is a non-sensitive alias, never an email or secret."""
    label = account_label.strip()
    if not label:
        raise ValueError("account_label must be non-empty")
    lowered = label.lower()
    if "@" in label:
        raise ValueError("account_label must be a non-sensitive alias, not an email address")
    if any(lowered.startswith(prefix) for prefix in _SENSITIVE_LABEL_PREFIXES):
        raise ValueError("account_label must not contain tokens or credentials")
    if not _ACCOUNT_LABEL_RE.match(label):
        raise ValueError(
            "account_label must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ (non-sensitive alias)"
        )
    return label


def redact_sensitive_text(text: str, *, max_length: int = 240) -> str:
    """Scrub emails, bearer tokens, and secret-like strings from freeform text."""
    scrubbed = _EMAIL_RE.sub("[redacted-email]", text)
    scrubbed = _SECRET_TOKEN_RE.sub("[redacted-secret]", scrubbed)
    scrubbed = " ".join(scrubbed.split())
    if len(scrubbed) > max_length:
        scrubbed = scrubbed[: max_length - 3].rstrip() + "..."
    return scrubbed


def windows_creationflags() -> int:
    """Return ``CREATE_NO_WINDOW`` on Windows to guarantee zero popup windows."""
    if sys.platform == "win32":
        return int(getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return 0


def run_probe_command(
    args: Sequence[str],
    timeout_seconds: float = 10.0,
    env: Optional[Mapping[str, str]] = None,
) -> CommandResult:
    """Run a read-only local probe command headlessly without console popups."""
    if not args:
        raise ValueError("Probe command args must be non-empty")

    argv = list(args)
    resolved = shutil.which(argv[0])
    if resolved:
        argv[0] = resolved

    kwargs: dict[str, Any] = {
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "timeout": timeout_seconds,
    }
    if env is not None:
        kwargs["env"] = dict(env)

    creationflags = windows_creationflags()
    if creationflags:
        kwargs["creationflags"] = creationflags

    completed = subprocess.run(argv, **kwargs)
    return CommandResult(
        returncode=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
    )


def classify_remaining_pct(
    remaining_pct: float,
    *,
    low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
) -> QuotaStatus:
    """Classify a numeric remaining percentage into exhausted / low / ok."""
    clamped = max(0.0, min(100.0, float(remaining_pct)))
    if clamped <= 0.0:
        return QuotaStatus.EXHAUSTED
    if clamped <= low_threshold_pct:
        return QuotaStatus.LOW
    return QuotaStatus.OK


@dataclass(frozen=True)
class QuotaWindow:
    minutes: int | None
    remaining_pct: float
    reset_at: str | None
    # The models it limits, as named by model_group(). Empty means the whole account.
    group: str = ""
    label: str = ""


# Providers with separate limits for some models, and the words that name those models.
_MODEL_GROUPS = {
    "claude": (("opus", "opus"), ("sonnet", "sonnet")),
    "antigravity": (("gemini", "gemini|orchestrator"), ("claude-gpt", "claude|gpt")),
}


def model_group(provider: str, name: str | None) -> str:
    """The limit group of a model. Antigravity limits only groups, so an unlisted name is its own group."""
    for group, words in _MODEL_GROUPS.get(provider, ()):
        if re.search(words, name or "", re.IGNORECASE):
            return group
    return (name or "unknown").lower() if provider == "antigravity" else ""


def antigravity_default_model() -> str | None:
    """The model agy uses when Hivelet passes none."""
    path = Path.home() / ".gemini" / "antigravity-cli" / "settings.json"
    try:
        model = json.loads(path.read_text(encoding="utf-8")).get("model")
    except (OSError, ValueError, AttributeError):
        return None
    return model if isinstance(model, str) else None


@dataclass(frozen=True)
class ProviderQuotaRecord:
    """Quota observation for a single ``(provider, account_label)`` pair."""

    provider: str
    account_label: str
    status: QuotaStatus
    remaining_pct: Optional[float]
    reset_at: Optional[str]
    summary: str
    source: str
    observed_at: str
    stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS
    windows: tuple[QuotaWindow, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "provider", normalize_provider(self.provider))
        object.__setattr__(self, "account_label", sanitize_account_label(self.account_label))
        if not isinstance(self.status, QuotaStatus):
            object.__setattr__(self, "status", QuotaStatus(str(self.status)))
        if self.remaining_pct is not None:
            clamped = round(max(0.0, min(100.0, float(self.remaining_pct))), 2)
            object.__setattr__(self, "remaining_pct", clamped)
        object.__setattr__(self, "summary", redact_sensitive_text(self.summary))
        if self.stale_after_seconds < 0:
            raise ValueError("stale_after_seconds must be non-negative")
        # Validate observed_at is parseable ISO-8601 UTC.
        parse_iso_utc(self.observed_at)

    @property
    def key(self) -> tuple[str, str]:
        """Unique isolation key for this quota record."""
        return (self.provider, self.account_label)

    def is_stale_at(self, now: Optional[datetime] = None) -> bool:
        """Return True when ``now - observed_at`` exceeds ``stale_after_seconds``."""
        reference = now if now is not None else utc_now()
        if reference.tzinfo is None:
            reference = reference.replace(tzinfo=timezone.utc)
        else:
            reference = reference.astimezone(timezone.utc)
        observed = parse_iso_utc(self.observed_at)
        age_seconds = (reference - observed).total_seconds()
        return age_seconds > float(self.stale_after_seconds)

    @property
    def is_stale(self) -> bool:
        """Return True when this observation has exceeded its freshness TTL."""
        return self.is_stale_at()

    def with_freshness_applied(self, now: Optional[datetime] = None) -> "ProviderQuotaRecord":
        """Return a copy transitioned to ``QuotaStatus.STALE`` if TTL expired.

        ``UNKNOWN`` records remain ``UNKNOWN`` because no limit was ever observed.
        """
        if self.status == QuotaStatus.UNKNOWN:
            return self
        if self.status == QuotaStatus.STALE:
            return self
        if self.is_stale_at(now=now):
            return replace(
                self,
                status=QuotaStatus.STALE,
                summary=redact_sensitive_text(f"Stale observation: {self.summary}"),
            )
        return self

    def to_dict(self, *, now: Optional[datetime] = None) -> dict[str, Any]:
        """Serialize this record for API / localhost dashboard consumption."""
        return {
            "provider": self.provider,
            "account_label": self.account_label,
            "status": self.status.value,
            "remaining_pct": self.remaining_pct,
            "windows": [
                dict(asdict(w), label=w.label or w.group) for w in self.windows
            ],
            "reset_at": self.reset_at,
            "summary": self.summary,
            "source": self.source,
            "observed_at": self.observed_at,
            "stale_after_seconds": self.stale_after_seconds,
            "is_stale": self.is_stale_at(now=now),
        }


def extract_reset_window(text: str, *, observed_at: datetime) -> Optional[str]:
    """Extract a reset timestamp or window string from provider CLI output."""
    iso_match = _ISO_TIMESTAMP_RE.search(text)
    if iso_match:
        try:
            return format_iso_utc(parse_iso_utc(iso_match.group(1)))
        except ValueError:
            pass

    rel_match = _RELATIVE_DURATION_RE.search(text)
    if rel_match:
        days_str, hours_str, mins_str, secs_str = rel_match.groups()
        if days_str or hours_str or mins_str or secs_str:
            total_seconds = (
                int(days_str or 0) * 86400
                + int(hours_str or 0) * 3600
                + int(mins_str or 0) * 60
                + int(secs_str or 0)
            )
            if total_seconds > 0:
                return format_iso_utc(observed_at + timedelta(seconds=total_seconds))

    named_match = _NAMED_RESET_RE.search(text)
    if named_match:
        return redact_sensitive_text(named_match.group(1), max_length=64)

    return None


def parse_observed_cli_limit(
    provider: str,
    account_label: str,
    text: str,
    *,
    observed_at: Optional[datetime] = None,
    stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
    low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
) -> Optional[ProviderQuotaRecord]:
    """Parse sanitized CLI stdout/stderr for explicit quota or rate-limit events.

    Returns ``None`` when no explicit quota/rate-limit signal is present (never guesses).
    """
    if not text or not text.strip():
        return None

    # Only the line that reports the limit counts. Other lines can carry log times and unrelated numbers.
    lines = [line for line in text.splitlines() if not _NON_QUOTA_ERROR_RE.search(line)]
    signal = next((line for line in lines
                   if _EXHAUSTED_SIGNAL_RE.search(line) or _LOW_SIGNAL_RE.search(line)), "\n".join(lines))
    clean_text = redact_sensitive_text(signal, max_length=400)
    now_dt = observed_at if observed_at is not None else utc_now()
    observed_iso = format_iso_utc(now_dt)
    reset_at = extract_reset_window(clean_text, observed_at=now_dt)

    remaining_pct: Optional[float] = None
    pct_rem = _PCT_REMAINING_RE.search(clean_text)
    if pct_rem:
        remaining_pct = max(0.0, min(100.0, float(pct_rem.group(1))))
    else:
        pct_used = _PCT_USED_RE.search(clean_text)
        if pct_used:
            remaining_pct = max(0.0, min(100.0, 100.0 - float(pct_used.group(1))))

    named = re.search(r"\b(?:opus|sonnet)(?: weekly)? limit\b", clean_text, re.IGNORECASE)
    window = QuotaWindow(
        _named_minutes(clean_text), remaining_pct,
        reset_at if _ISO_TIMESTAMP_RE.fullmatch(reset_at or "") else None,
        model_group(provider, named[0] if named else None),
    )
    if _EXHAUSTED_SIGNAL_RE.search(clean_text):
        status = QuotaStatus.EXHAUSTED
        if remaining_pct is None:
            remaining_pct = 0.0
        return ProviderQuotaRecord(
            windows=(replace(window, remaining_pct=0.0),),
            provider=provider,
            account_label=account_label,
            status=status,
            remaining_pct=remaining_pct,
            reset_at=reset_at,
            summary=clean_text,
            source="observed_runtime_event",
            observed_at=observed_iso,
            stale_after_seconds=stale_after_seconds,
        )

    if remaining_pct is not None:
        status = classify_remaining_pct(remaining_pct, low_threshold_pct=low_threshold_pct)
        return ProviderQuotaRecord(
            windows=(window,),
            provider=provider,
            account_label=account_label,
            status=status,
            remaining_pct=remaining_pct,
            reset_at=reset_at,
            summary=clean_text,
            source="observed_runtime_event",
            observed_at=observed_iso,
            stale_after_seconds=stale_after_seconds,
        )

    if _LOW_SIGNAL_RE.search(clean_text):
        return ProviderQuotaRecord(
            provider=provider,
            account_label=account_label,
            status=QuotaStatus.LOW,
            remaining_pct=None,
            reset_at=reset_at,
            summary=clean_text,
            source="observed_runtime_event",
            observed_at=observed_iso,
            stale_after_seconds=stale_after_seconds,
        )

    return None


def _named_minutes(text: str) -> int | None:
    if re.search(r"\b(?:5[- ]?hour|five[- ]?hour|session) limit\b", text, re.IGNORECASE):
        return 300
    return 10080 if re.search(r"\b(?:weekly|opus|sonnet|7[- ]?day) limit\b", text, re.IGNORECASE) else None


class ObservedLimitStore:
    """Stores honest runtime quota/rate-limit observations per ``(provider, account_label)``.

    Records are strictly isolated by ``(provider, account_label)`` and never blended.
    """

    def __init__(self, *, default_stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS) -> None:
        self._default_stale_after_seconds = default_stale_after_seconds
        self._records: dict[tuple[str, str], ProviderQuotaRecord] = {}

    def record(self, record: ProviderQuotaRecord) -> ProviderQuotaRecord:
        """Store an observation strictly under its ``(provider, account_label)`` key."""
        self._records[record.key] = record
        return record

    def record_cli_output(
        self,
        provider: str,
        account_label: str,
        text: str,
        *,
        observed_at: Optional[datetime] = None,
        stale_after_seconds: Optional[int] = None,
        low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
    ) -> Optional[ProviderQuotaRecord]:
        """Parse CLI stderr/stdout and store an observation if an explicit limit event occurred."""
        ttl = (
            self._default_stale_after_seconds
            if stale_after_seconds is None
            else stale_after_seconds
        )
        parsed = parse_observed_cli_limit(
            provider=provider,
            account_label=account_label,
            text=text,
            observed_at=observed_at,
            stale_after_seconds=ttl,
            low_threshold_pct=low_threshold_pct,
        )
        if parsed is not None:
            self.record(parsed)
        return parsed

    def get(
        self,
        provider: str,
        account_label: str,
        *,
        now: Optional[datetime] = None,
    ) -> Optional[ProviderQuotaRecord]:
        """Retrieve a single ``(provider, account_label)`` observation with staleness applied."""
        key = (normalize_provider(provider), sanitize_account_label(account_label))
        existing = self._records.get(key)
        if existing is None:
            return None
        return existing.with_freshness_applied(now=now)

    def clear(self, provider: str, account_label: str) -> None:
        """Remove a stored observation for a single ``(provider, account_label)``."""
        key = (normalize_provider(provider), sanitize_account_label(account_label))
        self._records.pop(key, None)

    def list_records(self, *, now: Optional[datetime] = None) -> list[ProviderQuotaRecord]:
        """Return all stored records separately, sorted by ``(provider, account_label)``."""
        return [
            self._records[key].with_freshness_applied(now=now)
            for key in sorted(self._records.keys())
        ]

    def load_legacy_provider_limits_file(
        self,
        path: Path | str,
        *,
        account_label: str = "default",
        stale_after_seconds: Optional[int] = None,
    ) -> dict[tuple[str, str], ProviderQuotaRecord]:
        """Read-only loader for legacy ``provider_limits.json`` snapshots.

        Expected schema per provider key:
            ``{"provider": str, "summary": str, "resets": str | None, "recorded_at": float}``

        Imported entries are strictly scoped to the provided ``account_label`` and never
        broadcast across other accounts.
        """
        file_path = Path(path)
        if not file_path.exists():
            return {}

        safe_label = sanitize_account_label(account_label)
        ttl = (
            self._default_stale_after_seconds
            if stale_after_seconds is None
            else stale_after_seconds
        )
        raw = json.loads(file_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}

        loaded: dict[tuple[str, str], ProviderQuotaRecord] = {}
        for provider_key, entry in raw.items():
            if not isinstance(entry, dict):
                continue
            raw_provider = str(entry.get("provider") or provider_key)
            try:
                provider = normalize_provider(raw_provider)
            except ValueError:
                continue

            recorded_at_val = entry.get("recorded_at")
            if not isinstance(recorded_at_val, (int, float)):
                continue
            observed_dt = datetime.fromtimestamp(float(recorded_at_val), tz=timezone.utc)
            observed_iso = format_iso_utc(observed_dt)

            raw_summary = str(entry.get("summary") or "").strip()
            clean_summary = redact_sensitive_text(raw_summary) if raw_summary else "Limit recorded"
            resets_raw = entry.get("resets")
            reset_at = (
                redact_sensitive_text(str(resets_raw), max_length=64)
                if isinstance(resets_raw, str) and resets_raw.strip()
                else extract_reset_window(clean_summary, observed_at=observed_dt)
            )

            parsed = parse_observed_cli_limit(
                provider=provider,
                account_label=safe_label,
                text=clean_summary,
                observed_at=observed_dt,
                stale_after_seconds=ttl,
            )
            if parsed is not None:
                record = replace(
                    parsed,
                    reset_at=reset_at or parsed.reset_at,
                    windows=(),
                    source="provider_limits_file",
                )
            else:
                record = ProviderQuotaRecord(
                    provider=provider,
                    account_label=safe_label,
                    status=QuotaStatus.UNKNOWN,
                    remaining_pct=None,
                    reset_at=reset_at,
                    summary=clean_summary,
                    source="provider_limits_file",
                    observed_at=observed_iso,
                    stale_after_seconds=ttl,
                )

            self.record(record)
            loaded[record.key] = record

        return loaded


class BaseQuotaProbe:
    """Base interface for per-provider local quota collectors."""

    provider: str = ""

    def __init__(
        self,
        *,
        observed_store: Optional[ObservedLimitStore] = None,
        command_runner: CommandRunner = run_probe_command,
        stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
        low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
    ) -> None:
        self.observed_store = observed_store
        self.command_runner = command_runner
        self.stale_after_seconds = stale_after_seconds
        self.low_threshold_pct = low_threshold_pct

    def _unknown_record(
        self,
        account_label: str,
        *,
        summary: str,
        source: str = "unsupported",
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        reference = now if now is not None else utc_now()
        return ProviderQuotaRecord(
            provider=self.provider,
            account_label=account_label,
            status=QuotaStatus.UNKNOWN,
            remaining_pct=None,
            reset_at=None,
            summary=summary,
            source=source,
            observed_at=format_iso_utc(reference),
            stale_after_seconds=self.stale_after_seconds,
        )

    def _check_observed(
        self,
        account_label: str,
        *,
        now: Optional[datetime] = None,
    ) -> Optional[ProviderQuotaRecord]:
        if self.observed_store is None:
            return None
        return self.observed_store.get(self.provider, account_label, now=now)

    def probe(
        self,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        raise NotImplementedError


def read_claude_windows(executable: str, env: Mapping[str, str] | None) -> tuple[QuotaWindow, ...]:
    """One SDK control request. No prompt, session persistence, or transcript scan."""
    request = {
        "type": "control_request", "request_id": "quota",
        "request": {"subtype": "get_usage", "skip_behaviors": True},
    }
    result = subprocess.run(
        [executable, "-p", "--input-format", "stream-json", "--output-format", "stream-json",
         "--verbose", "--no-session-persistence", "--strict-mcp-config", "--safe-mode", "--restricted"],
        input=(json.dumps(request) + "\n").encode(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        timeout=12, creationflags=windows_creationflags(), env=env, check=True,
    )
    for line in result.stdout.splitlines():
        event = json.loads(line)
        if not isinstance(event, dict) or event.get("type") != "control_response":
            continue
        response = event.get("response")
        if not isinstance(response, dict) or response.get("request_id") != "quota" or response.get("subtype") != "success":
            continue
        usage = response.get("response")
        if not isinstance(usage, dict) or usage.get("rate_limits_available") is not True:
            return ()
        limits = usage.get("rate_limits")
        if not isinstance(limits, dict):
            return ()
        windows = []
        for name, minutes, group in (("five_hour", 300, ""), ("seven_day", 10080, ""),
                                     ("seven_day_opus", 10080, "opus"), ("seven_day_sonnet", 10080, "sonnet")):
            bucket = limits.get(name)
            if not isinstance(bucket, dict):
                continue
            used = bucket.get("utilization")
            if type(used) not in (float, int) or not 0 <= used <= 100:
                continue
            reset = bucket.get("resets_at")
            try:
                reset = format_iso_utc(parse_iso_utc(reset)) if isinstance(reset, str) else None
            except (ValueError, OverflowError):
                reset = None
            windows.append(QuotaWindow(minutes, round(100 - used, 2), reset, group))
        return tuple(windows)
    return ()


class ClaudeQuotaProbe(BaseQuotaProbe):
    provider = "claude"

    def __init__(self, *, executable: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.executable = executable

    def probe(
        self,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        safe_label = sanitize_account_label(account_label)
        observed = self._check_observed(safe_label, now=now)
        if self.executable and (safe_label == "default" or (env and env.get("CLAUDE_CONFIG_DIR"))):
            try:
                windows = read_claude_windows(self.executable, env)
            except (ValueError, OSError, subprocess.SubprocessError):
                windows = ()
            if windows:
                # A limit of one model is not the account's headline.
                tightest = min(windows, key=lambda w: (bool(w.group), w.remaining_pct))
                return ProviderQuotaRecord(
                    provider=self.provider, account_label=safe_label,
                    status=classify_remaining_pct(tightest.remaining_pct, low_threshold_pct=self.low_threshold_pct),
                    remaining_pct=tightest.remaining_pct, reset_at=tightest.reset_at,
                    summary="Claude Code subscription windows.", source="claude_get_usage",
                    observed_at=format_iso_utc(now or utc_now()), stale_after_seconds=self.stale_after_seconds,
                    windows=windows,
                )
            return observed or self._unknown_record(
                safe_label, summary="Claude Code returned no subscription windows for this profile.",
                source="probe_unavailable", now=now,
            )
        if observed is not None:
            return observed
        return self._unknown_record(
            safe_label,
            summary="No Claude Code profile configured for this account.",
            source="unsupported",
            now=now,
        )


def read_codex_limits(executable: str, env: Mapping[str, str] | None) -> dict:
    """Read only the native rate-limit RPC. Keep stdin open until the response arrives."""
    replies = queue.Queue()
    with subprocess.Popen(
        [executable, "app-server", "--listen", "stdio://"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        creationflags=windows_creationflags(), env=env,
    ) as process:
        def receive():
            try:
                for line in process.stdout:
                    event = json.loads(line)
                    if isinstance(event, dict) and "method" not in event and event.get("id") in (1, 2):
                        replies.put(event)
                        if event["id"] == 2:
                            break
            except (ValueError, OSError):
                pass
            finally:
                replies.put(None)

        def request(payload):
            process.stdin.write((json.dumps(payload) + "\n").encode())
            process.stdin.flush()
            if "id" in payload:
                event = replies.get(timeout=5)
                if not event or event["id"] != payload["id"] or not isinstance(event.get("result"), dict):
                    raise ValueError("Codex rate-limit request failed")
                return event["result"]

        reader = threading.Thread(target=receive, daemon=True)
        reader.start()
        try:
            request({"method": "initialize", "id": 1, "params": {"clientInfo": {"name": "hivelet", "version": "0.1.0"}}})
            request({"method": "initialized"})
            result = request({"method": "account/rateLimits/read", "id": 2})
            return result.get("rateLimits", {})
        finally:
            try:
                process.stdin.close()
                process.wait(timeout=1)
            except (OSError, subprocess.TimeoutExpired):
                process.kill()
                process.wait()
            reader.join(timeout=1)


def codex_windows(limits: object) -> tuple[QuotaWindow, ...]:
    windows = []
    if isinstance(limits, dict):
        for key in ("primary", "secondary"):
            raw = limits.get(key)
            if not isinstance(raw, dict):
                continue
            used, minutes = raw.get("usedPercent"), raw.get("windowDurationMins")
            if type(used) not in (int, float) or not 0 <= used <= 100 or type(minutes) is not int or minutes <= 0:
                continue
            reset = raw.get("resetsAt")
            reset_at = None
            if type(reset) is int and 0 < reset < 253402300800:
                reset_at = format_iso_utc(datetime.fromtimestamp(reset, tz=timezone.utc))
            windows.append(QuotaWindow(minutes, round(100 - used, 2), reset_at))
    return tuple(windows)


class CodexQuotaProbe(BaseQuotaProbe):
    """Use the native app server only when the runtime has resolved a CLI."""

    provider = "codex"

    def __init__(self, *, executable: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.executable = executable

    def probe(
        self,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        safe_label = sanitize_account_label(account_label)
        observed = self._check_observed(safe_label, now=now)
        if self.executable and (safe_label == "default" or (env and env.get("CODEX_HOME"))):
            try:
                windows = codex_windows(read_codex_limits(self.executable, env))
            except (queue.Empty, ValueError, OSError, subprocess.SubprocessError):
                windows = ()
            if windows:
                tightest = min(windows, key=lambda w: w.remaining_pct)
                return ProviderQuotaRecord(
                    provider=self.provider, account_label=safe_label,
                    status=classify_remaining_pct(tightest.remaining_pct, low_threshold_pct=self.low_threshold_pct),
                    remaining_pct=tightest.remaining_pct, reset_at=tightest.reset_at,
                    summary="Remaining quota by window from Codex app-server.",
                    source="codex_app_server", observed_at=format_iso_utc(now or utc_now()),
                    stale_after_seconds=self.stale_after_seconds, windows=windows,
                )
            if observed is None:
                return self._unknown_record(
                    safe_label, summary="Codex app-server returned no usable quota windows.",
                    source="probe_unavailable", now=now,
                )
        if observed is not None:
            return observed
        return self._unknown_record(
            safe_label,
            summary=(
                "No Codex app-server profile is configured for this account."
            ),
            source="unsupported",
            now=now,
        )


class AntigravityQuotaProbe(BaseQuotaProbe):
    """Honest quota collector for Antigravity via ``agy usage --json``.

    Falls back to ``ObservedLimitStore`` when the CLI is unavailable or fails,
    and returns ``unknown`` if neither source provides data.
    """

    provider = "antigravity"

    def __init__(
        self,
        *,
        executable: str = "agy",
        timeout_seconds: float = 12.0,
        observed_store: Optional[ObservedLimitStore] = None,
        command_runner: CommandRunner = run_probe_command,
        stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
        low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
    ) -> None:
        super().__init__(
            observed_store=observed_store,
            command_runner=command_runner,
            stale_after_seconds=stale_after_seconds,
            low_threshold_pct=low_threshold_pct,
        )
        self.executable = executable
        self.timeout_seconds = timeout_seconds

    def probe(
        self,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        safe_label = sanitize_account_label(account_label)
        reference = now if now is not None else utc_now()

        # Neither a custom runner nor an environment mapping proves which login agy usage reads.
        if safe_label != "default":
            return self._check_observed(safe_label, now=reference) or self._unknown_record(
                safe_label, summary="Antigravity usage supports only the current CLI login.", now=reference,
            )
        try:
            result = self.command_runner(
                [self.executable, "usage", "--json"],
                self.timeout_seconds,
                env,
            )
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
            observed = self._check_observed(safe_label, now=reference)
            if observed is not None:
                return observed
            return self._unknown_record(
                safe_label,
                summary=f"Antigravity quota probe unavailable ({type(exc).__name__}).",
                source="probe_unavailable",
                now=reference,
            )

        if result.returncode == 0 and result.stdout.strip():
            parsed = self._parse_agy_usage_json(
                result.stdout,
                account_label=safe_label,
                now=reference,
            )
            if parsed is not None:
                return parsed

        # If CLI emitted an explicit rate-limit error on stderr/stdout, record it honestly.
        combined_err = "\n".join(part for part in (result.stderr, result.stdout) if part)
        if combined_err.strip() and self.observed_store is not None:
            event = self.observed_store.record_cli_output(
                self.provider,
                safe_label,
                combined_err,
                observed_at=reference,
                stale_after_seconds=self.stale_after_seconds,
                low_threshold_pct=self.low_threshold_pct,
            )
            if event is not None:
                return event

        observed = self._check_observed(safe_label, now=reference)
        if observed is not None:
            return observed

        summary = "Antigravity usage probe returned no parseable quota buckets."
        if result.returncode:
            code = result.returncode & 0xFFFFFFFF
            status = f"0x{code:08X}" if code >= 0xC0000000 else str(result.returncode)
            summary = f"Antigravity usage probe exited with code {status}."
        return self._unknown_record(
            safe_label,
            summary=summary,
            source="probe_unavailable",
            now=reference,
        )

    def _parse_agy_usage_json(
        self,
        raw_stdout: str,
        *,
        account_label: str,
        now: datetime,
    ) -> Optional[ProviderQuotaRecord]:
        try:
            payload = json.loads(raw_stdout)
        except json.JSONDecodeError:
            return None

        if not isinstance(payload, dict):
            return None

        command = payload.get("command")
        data = command.get("data") if isinstance(command, dict) else payload.get("data")
        if not isinstance(data, dict):
            return None

        groups = data.get("groups")
        if not isinstance(groups, list):
            return None

        parsed_buckets: list[tuple[float, Optional[str], str]] = []
        shown: list[tuple[str, str, QuotaWindow]] = []
        for group in groups:
            if not isinstance(group, dict):
                continue
            buckets = group.get("buckets")
            if not isinstance(buckets, list):
                continue
            for bucket in buckets:
                if not isinstance(bucket, dict):
                    continue
                fraction = bucket.get("remaining_fraction")
                if not isinstance(fraction, (int, float)):
                    continue
                pct = round(max(0.0, min(100.0, float(fraction) * 100.0)), 2)
                reset_raw = bucket.get("reset_time")
                reset_iso: Optional[str] = None
                if isinstance(reset_raw, str) and reset_raw.strip():
                    try:
                        reset_iso = format_iso_utc(parse_iso_utc(reset_raw))
                    except ValueError:
                        reset_iso = redact_sensitive_text(reset_raw, max_length=64)
                bucket_name = redact_sensitive_text(
                    str(bucket.get("name") or bucket.get("id") or "bucket"),
                    max_length=48,
                )
                parsed_buckets.append((pct, reset_iso, bucket_name))
                group_name = redact_sensitive_text(str(group.get("name") or ""), max_length=48)
                shown.append((group_name, bucket_name, QuotaWindow(
                    _window_minutes(bucket.get("window")), pct,
                    reset_iso if _ISO_TIMESTAMP_RE.fullmatch(reset_iso or "") else None,
                    model_group(self.provider, group_name or bucket_name),
                )))

        if not parsed_buckets:
            return None

        # Within a single (provider, account_label), report the tightest (minimum) bucket
        # rather than averaging across buckets.
        tightest_pct, tightest_reset, tightest_name = min(
            parsed_buckets,
            key=lambda item: item[0],
        )
        status = classify_remaining_pct(
            tightest_pct,
            low_threshold_pct=self.low_threshold_pct,
        )
        bucket_parts = [f"{name}: {pct:.0f}%" for pct, _reset, name in parsed_buckets[:4]]
        if len(parsed_buckets) > 4:
            bucket_parts.append(f"+{len(parsed_buckets) - 4} more")
        summary = f"Lowest bucket {tightest_name} ({tightest_pct:.0f}% remaining); " + ", ".join(
            bucket_parts
        )

        return ProviderQuotaRecord(
            provider=self.provider,
            account_label=account_label,
            status=status,
            remaining_pct=tightest_pct,
            reset_at=tightest_reset,
            summary=summary,
            source="agy_usage_cli",
            observed_at=format_iso_utc(now),
            stale_after_seconds=self.stale_after_seconds,
            windows=_label_windows(shown),
        )


def _window_minutes(window: Any) -> int | None:
    text = str(window or "").strip().lower()
    if text in ("weekly", "week"):
        return 10080
    if text in ("daily", "day"):
        return 1440
    match = re.fullmatch(r"(\d{1,4})\s*([mhd])", text)
    return int(match[1]) * {"m": 1, "h": 60, "d": 1440}[match[2]] if match else None


def _label_windows(shown: list[tuple[str, str, QuotaWindow]]) -> tuple[QuotaWindow, ...]:
    """The group name is enough unless it has two buckets of the same length or an unknown length."""
    lengths = [(group, bucket.minutes) for group, _, bucket in shown]
    several = len({group for group, _, _ in shown}) > 1
    labelled = []
    for group, name, bucket in shown:
        short = re.sub(r"\s*\bmodels?$", "", group, flags=re.IGNORECASE)
        if bucket.minutes is None or lengths.count((group, bucket.minutes)) > 1:
            short = f"{short} {name}".strip() if several else name
        labelled.append(replace(bucket, label=short))
    return tuple(labelled)


@dataclass(frozen=True)
class AccountTarget:
    """Registered ``(provider, account_label)`` target with optional isolated env."""

    provider: str
    account_label: str
    env: Optional[Mapping[str, str]] = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "provider", normalize_provider(self.provider))
        object.__setattr__(self, "account_label", sanitize_account_label(self.account_label))

    @property
    def key(self) -> tuple[str, str]:
        return (self.provider, self.account_label)


class QuotaService:
    """Aggregates quota records strictly separately per ``(provider, account_label)``.

    By design, this service NEVER combines, averages, or blends quota across different
    providers or across different accounts of the same provider.
    """

    def __init__(
        self,
        *,
        observed_store: Optional[ObservedLimitStore] = None,
        probes: Optional[Mapping[str, BaseQuotaProbe]] = None,
        codex_executable: str | None = None,
        claude_executable: str | None = None,
        agy_executable: str = "agy",
        stale_after_seconds: int = DEFAULT_STALE_AFTER_SECONDS,
        low_threshold_pct: float = DEFAULT_LOW_THRESHOLD_PCT,
    ) -> None:
        self.observed_store = (
            observed_store
            if observed_store is not None
            else ObservedLimitStore(default_stale_after_seconds=stale_after_seconds)
        )
        self.stale_after_seconds = stale_after_seconds
        self.low_threshold_pct = low_threshold_pct
        if probes is not None:
            self._probes: dict[str, BaseQuotaProbe] = {
                normalize_provider(name): probe for name, probe in probes.items()
            }
        else:
            self._probes = {
                "claude": ClaudeQuotaProbe(
                    executable=claude_executable,
                    observed_store=self.observed_store,
                    stale_after_seconds=stale_after_seconds,
                    low_threshold_pct=low_threshold_pct,
                ),
                "codex": CodexQuotaProbe(
                    executable=codex_executable,
                    observed_store=self.observed_store,
                    stale_after_seconds=stale_after_seconds,
                    low_threshold_pct=low_threshold_pct,
                ),
                "antigravity": AntigravityQuotaProbe(
                    executable=agy_executable,
                    observed_store=self.observed_store,
                    stale_after_seconds=stale_after_seconds,
                    low_threshold_pct=low_threshold_pct,
                ),
            }
        self._targets: dict[tuple[str, str], AccountTarget] = {}

    def register_account(
        self,
        provider: str,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
    ) -> AccountTarget:
        """Register a ``(provider, account_label)`` profile for separate quota collection."""
        target = AccountTarget(provider=provider, account_label=account_label, env=env)
        self._targets[target.key] = target
        return target

    def collect_one(
        self,
        provider: str,
        account_label: str = "default",
        *,
        env: Optional[Mapping[str, str]] = None,
        now: Optional[datetime] = None,
    ) -> ProviderQuotaRecord:
        """Collect quota strictly for a single ``(provider, account_label)`` pair."""
        norm_provider = normalize_provider(provider)
        safe_label = sanitize_account_label(account_label)
        reference = now if now is not None else utc_now()

        target = self._targets.get((norm_provider, safe_label))
        effective_env = env if env is not None else (target.env if target is not None else None)

        probe = self._probes.get(norm_provider)
        if probe is None:
            observed = self.observed_store.get(norm_provider, safe_label, now=reference)
            if observed is not None:
                return observed.with_freshness_applied(now=reference)
            return ProviderQuotaRecord(
                provider=norm_provider,
                account_label=safe_label,
                status=QuotaStatus.UNKNOWN,
                remaining_pct=None,
                reset_at=None,
                summary=f"No quota collector registered for provider '{norm_provider}'.",
                source="unsupported",
                observed_at=format_iso_utc(reference),
                stale_after_seconds=self.stale_after_seconds,
            )

        record = probe.probe(safe_label, env=effective_env, now=reference)
        return record.with_freshness_applied(now=reference)

    def collect_all(
        self,
        targets: Optional[Sequence[tuple[str, str] | AccountTarget]] = None,
        *,
        now: Optional[datetime] = None,
    ) -> dict[tuple[str, str], ProviderQuotaRecord]:
        """Collect separate records for every target, keyed strictly by ``(provider, account_label)``."""
        reference = now if now is not None else utc_now()
        keys_to_collect: list[tuple[str, str]] = []

        if targets is not None:
            for item in targets:
                if isinstance(item, AccountTarget):
                    keys_to_collect.append(item.key)
                else:
                    prov, label = item
                    keys_to_collect.append((normalize_provider(prov), sanitize_account_label(label)))
        else:
            all_keys = set(self._targets.keys())
            for rec in self.observed_store.list_records(now=reference):
                all_keys.add(rec.key)
            keys_to_collect = sorted(all_keys)

        results: dict[tuple[str, str], ProviderQuotaRecord] = {}
        for provider, account_label in keys_to_collect:
            results[(provider, account_label)] = self.collect_one(
                provider,
                account_label,
                now=reference,
            )
        return results

    def collect_snapshot(
        self,
        targets: Optional[Sequence[tuple[str, str] | AccountTarget]] = None,
        *,
        now: Optional[datetime] = None,
    ) -> list[dict[str, Any]]:
        """Return a deterministic list of serialized per-account quota records."""
        reference = now if now is not None else utc_now()
        records = self.collect_all(targets=targets, now=reference)
        return [
            records[key].to_dict(now=reference)
            for key in sorted(records.keys())
        ]
