"""Domain model for the Hivelet core.

Four identities are kept strictly separate, in storage, logs and UI:

- ``Agent``: a named worker (``atlas``) bound to one provider CLI. Long-lived, project-independent.
- ``Session``: the durable conversation of one agent inside one project. One *default* session per
  ``(agent, project)``; only explicit ``new``/``reset`` lifecycle calls ever mint another one.
- ``Turn``: one unit of work inside a session, triggered by exactly one message.
- ``ProcessRecord``: one OS process launched to execute turn(s). Dies and restarts freely without
  touching session identity.

Routing metadata (sender, recipient, channel, thread, idempotency key, per-turn model) lives in
dedicated fields. ``Message.body`` is the raw, unmodified text and is never parsed for routing.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


def utcnow() -> datetime:
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    """Prefixed IDs make Agent/Session/Turn/Process/Message distinguishable at a glance in logs."""
    return f"{prefix}_{uuid.uuid4().hex}"


class DeliveryState(StrEnum):
    QUEUED = "queued"
    DELIVERED = "delivered"
    ANSWERED = "answered"
    FAILED = "failed"


class SessionState(StrEnum):
    ACTIVE = "active"  # a turn is running
    IDLE = "idle"  # ready for the next turn
    STOPPED = "stopped"  # explicitly stopped; only an explicit resume brings it back
    RESET = "reset"  # terminal: superseded by a replacement session


class TurnState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    INTERRUPTED = "interrupted"
    COMPLETED = "completed"
    FAILED = "failed"


class ProcessState(StrEnum):
    RUNNING = "running"
    EXITED = "exited"
    KILLED = "killed"
    LOST = "lost"  # PID dead or recycled after a crash/reboot; we never saw it exit


class QuotaStatus(StrEnum):
    KNOWN = "known"
    UNKNOWN = "unknown"
    STALE = "stale"


DELIVERY_TRANSITIONS: dict[DeliveryState, frozenset[DeliveryState]] = {
    DeliveryState.QUEUED: frozenset({DeliveryState.DELIVERED, DeliveryState.FAILED}),
    DeliveryState.DELIVERED: frozenset({DeliveryState.ANSWERED, DeliveryState.FAILED}),
    DeliveryState.ANSWERED: frozenset(),
    DeliveryState.FAILED: frozenset(),
}

TURN_TRANSITIONS: dict[TurnState, frozenset[TurnState]] = {
    TurnState.QUEUED: frozenset({TurnState.RUNNING, TurnState.FAILED, TurnState.INTERRUPTED}),
    TurnState.RUNNING: frozenset({TurnState.COMPLETED, TurnState.FAILED, TurnState.INTERRUPTED}),
    TurnState.INTERRUPTED: frozenset(),
    TurnState.COMPLETED: frozenset(),
    TurnState.FAILED: frozenset(),
}

# Sessions that may still receive turns. STOPPED holds queued work until an explicit resume.
LIVE_SESSION_STATES: frozenset[SessionState] = frozenset({SessionState.ACTIVE, SessionState.IDLE})


class _Record(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Project(_Record):
    id: str
    name: str
    repo_url: str | None = None
    root_path: str | None = None
    created_at: datetime


class Agent(_Record):
    id: str
    name: str  # routing handle, e.g. "atlas"; unique
    provider: str  # "claude" | "codex" | "agy" | ...
    model: str | None = None  # configured default; never swapped by the harness
    reasoning_effort: str | None = None  # configured default; an explicit turn setting wins
    account_ref: str | None = None  # opaque local label for the provider account, never a credential
    role: str | None = None
    parent_agent_id: str | None = None  # team hierarchy for the UI only, not routing
    created_at: datetime


class Session(_Record):
    id: str
    agent_id: str
    project_id: str
    state: SessionState
    is_default: bool
    provider_session_ref: str | None = None  # native CLI session/thread id, if the provider has one
    supersedes_session_id: str | None = None
    reason: str | None = None  # why it was created/stopped/reset (explicit caller-supplied text)
    created_at: datetime
    updated_at: datetime
    ended_at: datetime | None = None


class Turn(_Record):
    id: str
    session_id: str
    agent_id: str
    message_id: str | None = None
    process_id: str | None = None
    state: TurnState
    model: str | None = None  # explicit per-turn override as requested; recorded, never substituted
    reasoning_effort: str | None = None
    error: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    ended_at: datetime | None = None


class ProcessRecord(_Record):
    id: str
    agent_id: str
    session_id: str | None = None
    pid: int | None = None
    pid_create_time: float | None = None  # distinguishes our process from a recycled PID after reboot
    command: list[str] = Field(default_factory=list)
    cwd: str | None = None
    state: ProcessState
    exit_code: int | None = None
    started_at: datetime
    ended_at: datetime | None = None


class Envelope(_Record):
    """Harness routing metadata. Kept apart from the body so routing never depends on message text."""

    project_id: str
    sender: str
    recipient: str  # explicit agent handle; always authoritative
    idempotency_key: str | None = None
    # ask and task wake the recipient; a report waits for its next turn or a quiet moment
    intent: Literal["ask", "task", "report"] = "task"
    channel: str = "api"  # surface the message arrived on: api | ui | slack | cli | agent
    thread_ref: str | None = None  # surface thread pointer; never part of session identity
    is_dm: bool = False
    model: str | None = None  # optional explicit per-turn model override
    reasoning_effort: str | None = None

    @model_validator(mode="after")
    def _non_empty(self) -> Envelope:
        for field in ("project_id", "sender", "recipient"):
            if not getattr(self, field).strip():
                raise ValueError(f"{field} must be non-empty")
        if self.idempotency_key is not None and not self.idempotency_key.strip():
            raise ValueError("idempotency_key must be non-empty when given")
        return self


class Message(_Record):
    id: str
    idempotency_key: str
    project_id: str
    sender: str
    recipient: str
    recipient_agent_id: str | None = None
    session_id: str | None = None
    channel: str
    intent: str = "task"
    thread_ref: str | None = None
    is_dm: bool = False
    in_reply_to: str | None = None
    body: str  # raw, unmodified
    delivery_state: DeliveryState
    error: str | None = None
    created_at: datetime
    updated_at: datetime


class EnqueueResult(_Record):
    message: Message
    session: Session
    turn: Turn | None
    deduplicated: bool


class ProviderCapabilities(_Record):
    """What a provider CLI can actually do. Reported honestly; the UI shows gaps rather than faking them."""

    provider: str
    native_resume: bool  # can continue a native session across process launches
    queue_next_turn: bool = True  # harness can always queue; this is about native support
    mid_turn_steer: bool = False  # can inject input into a running turn without killing it
    headless: bool = True
    native_auto_compaction: bool = False  # if True the harness must never trigger/override compaction
    quota_source: str | None = None  # supported quota source, e.g. "cli:/usage"; None => always unknown


class QuotaSnapshot(_Record):
    """Per (provider, account) quota window. Never blended across providers or accounts."""

    provider: str
    account_ref: str
    status: QuotaStatus
    window: str | None = None  # e.g. "5h", "weekly"
    used_pct: float | None = Field(default=None, ge=0, le=100)
    resets_at: datetime | None = None
    observed_at: datetime | None = None
    source: str | None = None

    @model_validator(mode="after")
    def _honest(self) -> QuotaSnapshot:
        if self.status is QuotaStatus.UNKNOWN and self.used_pct is not None:
            raise ValueError("an unknown quota cannot carry a usage figure")
        if self.status is not QuotaStatus.UNKNOWN and (self.observed_at is None or not self.source):
            raise ValueError("known/stale quota requires observed_at and source")
        return self

    @classmethod
    def unknown(cls, provider: str, account_ref: str) -> QuotaSnapshot:
        return cls(provider=provider, account_ref=account_ref, status=QuotaStatus.UNKNOWN)
