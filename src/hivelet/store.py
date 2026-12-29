"""Durable SQLite (WAL) store for Hivelet.

Invariants enforced here (not by callers):

- At most one *default* session per ``(agent_id, project_id)`` (partial UNIQUE index).
  ``get_or_create_durable_session`` returns it whatever the surface, thread, retry or reconnect;
  only ``create_new_session`` / ``reset_session`` ever mint another one.
- At most one message per ``idempotency_key`` and at most one turn per message (UNIQUE constraints).
  A duplicate delivery returns the existing message/turn with ``deduplicated=True``.
- Delivery and turn state changes follow ``DELIVERY_TRANSITIONS`` / ``TURN_TRANSITIONS``.
- Nothing rotates, resets or stops a session implicitly: failures mark turns/messages, not sessions.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from hivelet.models import (
    DELIVERY_TRANSITIONS,
    TURN_TRANSITIONS,
    Agent,
    DeliveryState,
    Envelope,
    Message,
    ProcessRecord,
    ProcessState,
    Project,
    QuotaSnapshot,
    QuotaStatus,
    Session,
    SessionState,
    Turn,
    TurnState,
    new_id,
    utcnow,
)


class StoreError(Exception):
    pass


class NotFoundError(StoreError):
    pass


class InvalidTransitionError(StoreError):
    pass


class SessionStateError(StoreError):
    pass


class IdempotencyConflictError(StoreError):
    """Same idempotency key reused for a different message: a caller bug, never silently merged."""


QUOTA_HOLDS = """
CREATE TABLE IF NOT EXISTS quota_holds (
    provider TEXT NOT NULL, account TEXT NOT NULL,
    window_minutes INTEGER, remaining_pct REAL, resets_at TEXT,
    next_check REAL, checks_left INTEGER NOT NULL, ready_until REAL,
    model_group TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (provider, account, model_group)
)
"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS projects (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL UNIQUE COLLATE NOCASE,
    repo_url    TEXT,
    root_path   TEXT,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
    id               TEXT PRIMARY KEY,
    name             TEXT NOT NULL UNIQUE COLLATE NOCASE,
    provider         TEXT NOT NULL,
    model            TEXT,
    account_ref      TEXT,
    role             TEXT,
    parent_agent_id  TEXT REFERENCES agents(id),
    created_at       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS remote_agents (
    agent_id TEXT PRIMARY KEY REFERENCES agents(id),
    project_id TEXT NOT NULL REFERENCES projects(id),
    peer TEXT NOT NULL,
    remote_agent TEXT NOT NULL,
    remote_project TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id                     TEXT PRIMARY KEY,
    agent_id               TEXT NOT NULL REFERENCES agents(id),
    project_id             TEXT NOT NULL REFERENCES projects(id),
    state                  TEXT NOT NULL CHECK (state IN ('active','idle','stopped','reset')),
    is_default             INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0,1)),
    provider_session_ref   TEXT,
    supersedes_session_id  TEXT REFERENCES sessions(id),
    reason                 TEXT,
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL,
    ended_at               TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_sessions_default
    ON sessions(agent_id, project_id) WHERE is_default = 1;
CREATE INDEX IF NOT EXISTS ix_sessions_project ON sessions(project_id, state);

CREATE TABLE IF NOT EXISTS orchestration (
    project_id TEXT PRIMARY KEY REFERENCES projects(id),
    agent_id TEXT NOT NULL REFERENCES agents(id)
);
-- A lead that passed the project on. message_id is its brief; answers to anything it sent before go to the new lead.
CREATE TABLE IF NOT EXISTS lead_moves (
    message_id TEXT PRIMARY KEY REFERENCES messages(id),
    project_id TEXT NOT NULL REFERENCES projects(id),
    from_id TEXT NOT NULL REFERENCES agents(id),
    to_id TEXT NOT NULL REFERENCES agents(id)
);
CREATE TABLE IF NOT EXISTS profile_bindings (
    provider TEXT NOT NULL,
    alias TEXT NOT NULL,
    location TEXT NOT NULL,
    PRIMARY KEY (provider, alias)
);
CREATE TABLE IF NOT EXISTS replacements (
    source_id TEXT PRIMARY KEY REFERENCES messages(id),
    agent_id TEXT NOT NULL UNIQUE REFERENCES agents(id),
    character TEXT NOT NULL,
    task_id TEXT NOT NULL UNIQUE REFERENCES messages(id)
);
CREATE TABLE IF NOT EXISTS checkpoints (
    source_id TEXT NOT NULL REFERENCES messages(id),
    request_key TEXT NOT NULL,
    body TEXT NOT NULL,
    relinquish INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    PRIMARY KEY (source_id, request_key)
);
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id),
    parent_id TEXT NOT NULL REFERENCES agents(id),
    turn_id TEXT REFERENCES turns(id),
    name TEXT NOT NULL,
    state TEXT NOT NULL,
    detached INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_workers_parent ON workers(project_id, parent_id);

CREATE TABLE IF NOT EXISTS processes (
    id               TEXT PRIMARY KEY,
    agent_id         TEXT NOT NULL REFERENCES agents(id),
    session_id       TEXT REFERENCES sessions(id),
    pid              INTEGER,
    pid_create_time  REAL,
    command          TEXT NOT NULL DEFAULT '[]',
    cwd              TEXT,
    state            TEXT NOT NULL CHECK (state IN ('running','exited','killed','lost')),
    exit_code        INTEGER,
    started_at       TEXT NOT NULL,
    ended_at         TEXT
);

CREATE TABLE IF NOT EXISTS messages (
    id                  TEXT PRIMARY KEY,
    idempotency_key     TEXT NOT NULL UNIQUE,
    project_id          TEXT NOT NULL REFERENCES projects(id),
    sender              TEXT NOT NULL,
    recipient           TEXT NOT NULL,
    recipient_agent_id  TEXT REFERENCES agents(id),
    session_id          TEXT REFERENCES sessions(id),
    channel             TEXT NOT NULL,
    thread_ref          TEXT,
    is_dm               INTEGER NOT NULL DEFAULT 0,
    in_reply_to         TEXT REFERENCES messages(id),
    body                TEXT NOT NULL,
    delivery_state      TEXT NOT NULL CHECK (delivery_state IN ('queued','delivered','answered','failed')),
    error               TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_messages_project ON messages(project_id, created_at);
CREATE INDEX IF NOT EXISTS ix_messages_session ON messages(session_id, created_at);

CREATE TABLE IF NOT EXISTS peer_deliveries (
    message_id TEXT PRIMARY KEY REFERENCES messages(id),
    remote_id TEXT,
    since REAL
);

CREATE TABLE IF NOT EXISTS pending_outcomes (
    message_id TEXT PRIMARY KEY REFERENCES messages(id),
    leader_id TEXT NOT NULL REFERENCES agents(id),
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS handoff_waits (
    parent_id TEXT NOT NULL REFERENCES messages(id),
    child_id TEXT NOT NULL REFERENCES messages(id),
    interim INTEGER NOT NULL DEFAULT 0,
    settled_by TEXT REFERENCES messages(id),
    PRIMARY KEY (parent_id, child_id)
);
CREATE INDEX IF NOT EXISTS ix_wait_child ON handoff_waits(child_id);
CREATE INDEX IF NOT EXISTS ix_wait_settled ON handoff_waits(settled_by);

-- Shares of each provider's 5-hour window. See usage.py for how an account figure is divided.
CREATE TABLE IF NOT EXISTS usage_limits (
    project_id TEXT NOT NULL REFERENCES projects(id),
    provider TEXT NOT NULL,
    max_pct REAL NOT NULL,
    PRIMARY KEY (project_id, provider)
);
CREATE TABLE IF NOT EXISTS usage_marks (
    provider TEXT NOT NULL,
    account TEXT NOT NULL,
    reset_at TEXT NOT NULL,
    used_pct REAL NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY (provider, account)
);
CREATE TABLE IF NOT EXISTS project_usage (
    project_id TEXT NOT NULL REFERENCES projects(id),
    provider TEXT NOT NULL,
    account TEXT NOT NULL,
    used_pct REAL NOT NULL,
    PRIMARY KEY (project_id, provider, account)
);

-- Mail an agent read itself. turn_id is the turn it was working in, if Hivelet managed one.
CREATE TABLE IF NOT EXISTS mail_reads (
    message_id TEXT PRIMARY KEY REFERENCES messages(id),
    turn_id TEXT REFERENCES turns(id),
    read_at TEXT NOT NULL
);

-- Receipts, notices and reports whose turn failed. One more try at not_before; NULL means both tries failed.
CREATE TABLE IF NOT EXISTS redeliveries (
    message_id TEXT PRIMARY KEY REFERENCES messages(id),
    not_before REAL, error TEXT NOT NULL, told INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS issue_links (
    project_id   TEXT NOT NULL REFERENCES projects(id),
    issue_number INTEGER NOT NULL CHECK (issue_number > 0),
    agent_id     TEXT NOT NULL REFERENCES agents(id),
    message_id   TEXT NOT NULL REFERENCES messages(id),
    linked_at    TEXT NOT NULL,
    PRIMARY KEY (project_id, issue_number)
);
CREATE TABLE IF NOT EXISTS issue_watches (
    project_id      TEXT PRIMARY KEY REFERENCES projects(id),
    enabled         INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1)),
    seeded          INTEGER NOT NULL DEFAULT 0 CHECK (seeded IN (0,1)),
    last_checked_at TEXT
);
CREATE TABLE IF NOT EXISTS issue_watch_seen (
    project_id   TEXT NOT NULL REFERENCES projects(id),
    issue_number INTEGER NOT NULL,
    seen_at      TEXT NOT NULL,
    PRIMARY KEY (project_id, issue_number)
);

CREATE TABLE IF NOT EXISTS turns (
    id          TEXT PRIMARY KEY,
    session_id  TEXT NOT NULL REFERENCES sessions(id),
    agent_id    TEXT NOT NULL REFERENCES agents(id),
    message_id  TEXT UNIQUE REFERENCES messages(id),
    process_id  TEXT REFERENCES processes(id),
    state       TEXT NOT NULL CHECK (state IN ('queued','running','interrupted','completed','failed')),
    model       TEXT,
    reasoning_effort TEXT,
    error       TEXT,
    created_at  TEXT NOT NULL,
    started_at  TEXT,
    ended_at    TEXT
);
CREATE INDEX IF NOT EXISTS ix_turns_session ON turns(session_id, state);

CREATE TABLE IF NOT EXISTS quota_waits (
    turn_id TEXT PRIMARY KEY REFERENCES turns(id),
    provider TEXT NOT NULL, account TEXT NOT NULL,
    model TEXT, effort TEXT, resume_ref TEXT,
    exhausted_process TEXT REFERENCES processes(id),
    model_group TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS quota_signals (
    recipient TEXT NOT NULL, provider TEXT NOT NULL, account TEXT NOT NULL,
    window_minutes INTEGER NOT NULL, resets_at TEXT NOT NULL,
    PRIMARY KEY (recipient, provider, account, window_minutes)
);

CREATE TABLE IF NOT EXISTS quota_snapshots (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    provider     TEXT NOT NULL,
    account_ref  TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('known','unknown','stale')),
    window       TEXT,
    used_pct     REAL,
    resets_at    TEXT,
    observed_at  TEXT,
    source       TEXT
);
CREATE INDEX IF NOT EXISTS ix_quota_lookup ON quota_snapshots(provider, account_ref, id);
"""


def _ts(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _dt(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


SCHEMA_VERSION = 1


class SchemaVersionError(sqlite3.DatabaseError):
    """The database was created by a newer Hivelet schema than this binary supports."""


class Store:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._lock = threading.RLock()
        self._tx_depth = 0
        self._conn = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=30)
        self._conn.row_factory = sqlite3.Row
        user_version = int(self._conn.execute("PRAGMA user_version").fetchone()[0])
        if user_version > SCHEMA_VERSION:
            self._conn.close()
            raise SchemaVersionError(
                f"Database schema version {user_version} is newer than this Hivelet supports "
                f"(v{SCHEMA_VERSION}). Upgrade Hivelet or use a separate --db file."
            )
        self.journal_mode = str(self._conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]).lower()
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)
        self._conn.execute(QUOTA_HOLDS)
        with self._tx() as c:
            if "reasoning_effort" not in {row["name"] for row in c.execute("PRAGMA table_info(turns)")}:
                c.execute("ALTER TABLE turns ADD COLUMN reasoning_effort TEXT")
            # Operator removal hides an agent but keeps its name reserved and its history intact.
            if "removed_at" not in {row["name"] for row in c.execute("PRAGMA table_info(agents)")}:
                c.execute("ALTER TABLE agents ADD COLUMN removed_at TEXT")
            if "reasoning_effort" not in {row["name"] for row in c.execute("PRAGMA table_info(agents)")}:
                c.execute("ALTER TABLE agents ADD COLUMN reasoning_effort TEXT")
            if "intent" not in {row["name"] for row in c.execute("PRAGMA table_info(messages)")}:
                c.execute("ALTER TABLE messages ADD COLUMN intent TEXT NOT NULL DEFAULT 'task'")
            if "guide_version" not in {row["name"] for row in c.execute("PRAGMA table_info(sessions)")}:
                c.execute("ALTER TABLE sessions ADD COLUMN guide_version INTEGER")
            # Open in the operator's own CLI: Hivelet never starts a second process for it.
            if "live" not in {row["name"] for row in c.execute("PRAGMA table_info(sessions)")}:
                c.execute("ALTER TABLE sessions ADD COLUMN live INTEGER NOT NULL DEFAULT 0")
            # SQLite cannot widen a primary key, so the table is copied.
            if "model_group" not in {row["name"] for row in c.execute("PRAGMA table_info(quota_holds)")}:
                c.execute("ALTER TABLE quota_holds RENAME TO quota_holds_old")
                c.execute(QUOTA_HOLDS)
                c.execute("INSERT INTO quota_holds SELECT *, '' FROM quota_holds_old")
                c.execute("DROP TABLE quota_holds_old")
                c.execute("ALTER TABLE quota_waits ADD COLUMN model_group TEXT NOT NULL DEFAULT ''")
            if user_version < SCHEMA_VERSION:
                c.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def pragma(self, name: str) -> Any:
        return self._conn.execute(f"PRAGMA {name}").fetchone()[0]

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """Serialised write transaction; nested calls join the outer transaction."""
        with self._lock:
            if self._tx_depth:
                self._tx_depth += 1
                try:
                    yield self._conn
                finally:
                    self._tx_depth -= 1
                return
            self._conn.execute("BEGIN IMMEDIATE")
            self._tx_depth = 1
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")
            finally:
                self._tx_depth = 0

    def atomic(self) -> AbstractContextManager[sqlite3.Connection]:
        """Group several store calls into one all-or-nothing transaction."""
        return self._tx()

    def _one(self, sql: str, params: Iterable[Any] = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, tuple(params)).fetchone()

    def _all(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, tuple(params)).fetchall()

    # ------------------------------------------------------------------ row mapping

    @staticmethod
    def _project(r: sqlite3.Row) -> Project:
        return Project(
            id=r["id"],
            name=r["name"],
            repo_url=r["repo_url"],
            root_path=r["root_path"],
            created_at=_dt(r["created_at"]),
        )

    @staticmethod
    def _agent(r: sqlite3.Row) -> Agent:
        return Agent(
            id=r["id"],
            name=r["name"],
            provider=r["provider"],
            model=r["model"],
            reasoning_effort=r["reasoning_effort"],
            account_ref=r["account_ref"],
            role=r["role"],
            parent_agent_id=r["parent_agent_id"],
            created_at=_dt(r["created_at"]),
        )

    @staticmethod
    def _session(r: sqlite3.Row) -> Session:
        return Session(
            id=r["id"],
            agent_id=r["agent_id"],
            project_id=r["project_id"],
            state=SessionState(r["state"]),
            is_default=bool(r["is_default"]),
            provider_session_ref=r["provider_session_ref"],
            supersedes_session_id=r["supersedes_session_id"],
            reason=r["reason"],
            created_at=_dt(r["created_at"]),
            updated_at=_dt(r["updated_at"]),
            ended_at=_dt(r["ended_at"]),
        )

    @staticmethod
    def _turn(r: sqlite3.Row) -> Turn:
        return Turn(
            id=r["id"],
            session_id=r["session_id"],
            agent_id=r["agent_id"],
            message_id=r["message_id"],
            process_id=r["process_id"],
            state=TurnState(r["state"]),
            model=r["model"],
            reasoning_effort=r["reasoning_effort"],
            error=r["error"],
            created_at=_dt(r["created_at"]),
            started_at=_dt(r["started_at"]),
            ended_at=_dt(r["ended_at"]),
        )

    @staticmethod
    def _process(r: sqlite3.Row) -> ProcessRecord:
        return ProcessRecord(
            id=r["id"],
            agent_id=r["agent_id"],
            session_id=r["session_id"],
            pid=r["pid"],
            pid_create_time=r["pid_create_time"],
            command=json.loads(r["command"] or "[]"),
            cwd=r["cwd"],
            state=ProcessState(r["state"]),
            exit_code=r["exit_code"],
            started_at=_dt(r["started_at"]),
            ended_at=_dt(r["ended_at"]),
        )

    @staticmethod
    def _message(r: sqlite3.Row) -> Message:
        return Message(
            id=r["id"],
            idempotency_key=r["idempotency_key"],
            project_id=r["project_id"],
            sender=r["sender"],
            recipient=r["recipient"],
            recipient_agent_id=r["recipient_agent_id"],
            session_id=r["session_id"],
            channel=r["channel"],
            intent=r["intent"],
            thread_ref=r["thread_ref"],
            is_dm=bool(r["is_dm"]),
            in_reply_to=r["in_reply_to"],
            body=r["body"],
            delivery_state=DeliveryState(r["delivery_state"]),
            error=r["error"],
            created_at=_dt(r["created_at"]),
            updated_at=_dt(r["updated_at"]),
        )

    # ------------------------------------------------------------------ projects & agents

    def create_project(self, name: str, *, repo_url: str | None = None, root_path: str | None = None) -> Project:
        pid = new_id("prj")
        with self._tx() as c:
            c.execute(
                "INSERT INTO projects (id, name, repo_url, root_path, created_at) VALUES (?,?,?,?,?)",
                (pid, name, repo_url, root_path, _ts(utcnow())),
            )
        return self.get_project(pid)

    def get_project(self, project_id: str) -> Project:
        r = self._one("SELECT * FROM projects WHERE id = ?", (project_id,))
        if r is None:
            raise NotFoundError(f"project {project_id} not found")
        return self._project(r)

    def get_project_by_name(self, name: str) -> Project | None:
        r = self._one("SELECT * FROM projects WHERE name = ?", (name,))
        return self._project(r) if r else None

    def create_agent(
        self,
        name: str,
        provider: str,
        *,
        model: str | None = None,
        reasoning_effort: str | None = None,
        account_ref: str | None = None,
        role: str | None = None,
        parent_agent_id: str | None = None,
    ) -> Agent:
        aid = new_id("agt")
        with self._tx() as c:
            c.execute(
                "INSERT INTO agents (id, name, provider, model, reasoning_effort, account_ref, role, parent_agent_id,"
                " created_at)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (aid, name, provider, model, reasoning_effort, account_ref, role, parent_agent_id, _ts(utcnow())),
            )
        return self.get_agent(aid)

    def get_agent(self, agent_id: str) -> Agent:
        r = self._one("SELECT * FROM agents WHERE id = ?", (agent_id,))
        if r is None:
            raise NotFoundError(f"agent {agent_id} not found")
        return self._agent(r)

    def is_removed(self, agent_id: str) -> bool:
        r = self._one("SELECT removed_at FROM agents WHERE id = ?", (agent_id,))
        return bool(r and r["removed_at"])

    def remove_agent(self, agent_id: str) -> None:
        with self._tx() as c:
            if not c.execute(
                "UPDATE agents SET removed_at = ? WHERE id = ? AND removed_at IS NULL", (_ts(utcnow()), agent_id)
            ).rowcount:
                raise NotFoundError(f"agent {agent_id} not found or already removed")

    def get_agent_by_name(self, name: str) -> Agent | None:
        r = self._one("SELECT * FROM agents WHERE name = ?", (name.strip(),))
        return self._agent(r) if r else None

    def list_agents(
        self, *, project_id: str | None = None, provider: str | None = None, status: str | None = None
    ) -> list[Agent]:
        """Filter by project (agents with a session there), provider, and derived status active|idle."""
        if status not in (None, "active", "idle"):
            raise ValueError("status must be 'active', 'idle' or None")
        where, params = ["a.removed_at IS NULL"], []
        if provider:
            where.append("a.provider = ?")
            params.append(provider)
        if project_id:
            where.append("EXISTS (SELECT 1 FROM sessions s WHERE s.agent_id = a.id AND s.project_id = ?)")
            params.append(project_id)
        if status:
            active_q = "EXISTS (SELECT 1 FROM sessions s WHERE s.agent_id = a.id AND s.state = 'active'"
            if project_id:
                active_q += " AND s.project_id = ?"
                params.append(project_id)
            active_q += ")"
            where.append(active_q if status == "active" else f"NOT {active_q}")
        sql = "SELECT a.* FROM agents a" + (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY a.name"
        return [self._agent(r) for r in self._all(sql, params)]

    # ------------------------------------------------------------------ sessions

    def get_session(self, session_id: str) -> Session:
        r = self._one("SELECT * FROM sessions WHERE id = ?", (session_id,))
        if r is None:
            raise NotFoundError(f"session {session_id} not found")
        return self._session(r)

    def _insert_session(
        self,
        c: sqlite3.Connection,
        agent_id: str,
        project_id: str,
        *,
        is_default: bool,
        reason: str | None,
        supersedes: str | None = None,
    ) -> str:
        sid = new_id("ses")
        now = _ts(utcnow())
        c.execute(
            "INSERT INTO sessions (id, agent_id, project_id, state, is_default, supersedes_session_id, reason,"
            " created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (sid, agent_id, project_id, SessionState.IDLE.value, int(is_default), supersedes, reason, now, now),
        )
        return sid

    def get_default_session(self, agent_id: str, project_id: str) -> Session | None:
        r = self._one(
            "SELECT * FROM sessions WHERE agent_id = ? AND project_id = ? AND is_default = 1", (agent_id, project_id)
        )
        return self._session(r) if r else None

    def get_or_create_durable_session(self, agent_id: str, project_id: str) -> Session:
        """The one durable default session for (agent, project). Never churns.

        A STOPPED default session is returned as-is (work queues until an explicit resume);
        it is never silently replaced.
        """
        with self._tx() as c:
            r = c.execute(
                "SELECT id FROM sessions WHERE agent_id = ? AND project_id = ? AND is_default = 1",
                (agent_id, project_id),
            ).fetchone()
            if r is not None:
                sid = r["id"]
            else:
                sid = self._insert_session(c, agent_id, project_id, is_default=True, reason="durable default")
        return self.get_session(sid)

    def create_new_session(self, agent_id: str, project_id: str, *, reason: str, make_default: bool = True) -> Session:
        """Explicit 'new': mint a fresh session. The previous default stays intact but is no longer default."""
        with self._tx() as c:
            prev = None
            if make_default:
                row = c.execute(
                    "SELECT id FROM sessions WHERE agent_id = ? AND project_id = ? AND is_default = 1",
                    (agent_id, project_id),
                ).fetchone()
                if row:
                    prev = row["id"]
                    c.execute("UPDATE sessions SET is_default = 0, updated_at = ? WHERE id = ?", (_ts(utcnow()), prev))
            sid = self._insert_session(c, agent_id, project_id, is_default=make_default, reason=reason, supersedes=prev)
        return self.get_session(sid)

    def _abort_open_turns(self, c: sqlite3.Connection, session_id: str, why: str, *, include_queued: bool) -> None:
        states = ["running", "queued"] if include_queued else ["running"]
        now = _ts(utcnow())
        rows = c.execute(
            f"SELECT id, message_id FROM turns WHERE session_id = ? AND state IN ({','.join('?' * len(states))})",
            (session_id, *states),
        ).fetchall()
        for r in rows:
            c.execute(
                "UPDATE turns SET state = 'interrupted', error = ?, ended_at = ? WHERE id = ?", (why, now, r["id"])
            )
            if r["message_id"]:
                c.execute(
                    "UPDATE messages SET delivery_state = 'failed', error = ?, updated_at = ?"
                    " WHERE id = ? AND delivery_state IN ('queued','delivered')",
                    (why, now, r["message_id"]),
                )
                # The runtime delivers this, or the next start does. No incident: an operator decided it.
                c.execute(
                    "INSERT OR IGNORE INTO pending_outcomes SELECT id, recipient_agent_id, 'cancelled' FROM messages"
                    " WHERE id = ? AND delivery_state = 'failed' AND recipient_agent_id IS NOT NULL",
                    (r["message_id"],),
                )

    def reset_session(self, session_id: str, *, reason: str) -> Session:
        """Explicit 'reset': retire the session (terminal) and return its replacement.

        Open turns in the retired session are interrupted and their messages marked failed, so nothing
        is silently carried over or replayed; callers resend explicitly if they want to.
        """
        with self._tx() as c:
            old = self.get_session(session_id)
            if old.state is SessionState.RESET:
                raise SessionStateError(f"session {session_id} is already reset")
            now = _ts(utcnow())
            self._abort_open_turns(c, session_id, f"session reset: {reason}", include_queued=True)
            c.execute(
                "UPDATE sessions SET state = 'reset', is_default = 0, reason = ?, updated_at = ?, ended_at = ?"
                " WHERE id = ?",
                (reason, now, now, session_id),
            )
            new_sid = self._insert_session(
                c, old.agent_id, old.project_id, is_default=old.is_default, reason=reason, supersedes=session_id
            )
        return self.get_session(new_sid)

    def stop_session(self, session_id: str, *, reason: str | None = None) -> Session:
        """Explicit 'stop': final until resume_session. Running turns are interrupted; queued ones wait."""
        with self._tx() as c:
            s = self.get_session(session_id)
            if s.state is SessionState.RESET:
                raise SessionStateError(f"session {session_id} is reset and cannot be stopped")
            if s.state is not SessionState.STOPPED:
                now = _ts(utcnow())
                self._abort_open_turns(
                    c, session_id, f"session stopped: {reason or 'explicit stop'}", include_queued=False
                )
                c.execute(
                    "UPDATE sessions SET state = 'stopped', reason = ?, updated_at = ?, ended_at = ? WHERE id = ?",
                    (reason, now, now, session_id),
                )
        return self.get_session(session_id)

    def resume_session(self, session_id: str) -> Session:
        """Explicit 'resume' of a stopped session: same id, same provider_session_ref."""
        with self._tx() as c:
            s = self.get_session(session_id)
            if s.state is SessionState.RESET:
                raise SessionStateError(f"session {session_id} was reset; create a new session instead")
            if s.state is SessionState.STOPPED:
                c.execute(
                    "UPDATE sessions SET state = 'idle', ended_at = NULL, updated_at = ? WHERE id = ?",
                    (_ts(utcnow()), session_id),
                )
        return self.get_session(session_id)

    def set_provider_session_ref(self, session_id: str, ref: str) -> Session:
        with self._tx() as c:
            self.get_session(session_id)
            c.execute(
                "UPDATE sessions SET provider_session_ref = ?, updated_at = ? WHERE id = ?",
                (ref, _ts(utcnow()), session_id),
            )
        return self.get_session(session_id)

    def list_sessions(
        self,
        *,
        project_id: str | None = None,
        agent_id: str | None = None,
        provider: str | None = None,
        states: Iterable[SessionState | str] | None = None,
        default_only: bool = False,
    ) -> list[Session]:
        where, params = [], []
        if project_id:
            where.append("s.project_id = ?")
            params.append(project_id)
        if agent_id:
            where.append("s.agent_id = ?")
            params.append(agent_id)
        if provider:
            where.append("a.provider = ?")
            params.append(provider)
        if states is not None:
            st = [SessionState(x).value for x in states]
            where.append(f"s.state IN ({','.join('?' * len(st))})")
            params.extend(st)
        if default_only:
            where.append("s.is_default = 1")
        sql = "SELECT s.* FROM sessions s JOIN agents a ON a.id = s.agent_id"
        sql += (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY s.created_at, s.rowid"
        return [self._session(r) for r in self._all(sql, params)]

    # ------------------------------------------------------------------ processes

    def register_process(
        self,
        agent_id: str,
        *,
        session_id: str | None,
        pid: int | None,
        command: list[str] | None = None,
        cwd: str | None = None,
        pid_create_time: float | None = None,
    ) -> ProcessRecord:
        prc = new_id("prc")
        with self._tx() as c:
            c.execute(
                "INSERT INTO processes (id, agent_id, session_id, pid, pid_create_time, command, cwd, state,"
                " started_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    prc,
                    agent_id,
                    session_id,
                    pid,
                    pid_create_time,
                    json.dumps(command or []),
                    cwd,
                    ProcessState.RUNNING.value,
                    _ts(utcnow()),
                ),
            )
        return self.get_process(prc)

    def end_process(
        self, process_id: str, *, state: ProcessState = ProcessState.EXITED, exit_code: int | None = None
    ) -> ProcessRecord:
        if state is ProcessState.RUNNING:
            raise InvalidTransitionError("end_process needs a terminal state")
        with self._tx() as c:
            p = self.get_process(process_id)
            if p.state is not ProcessState.RUNNING:
                raise InvalidTransitionError(f"process {process_id} already {p.state}")
            c.execute(
                "UPDATE processes SET state = ?, exit_code = ?, ended_at = ? WHERE id = ?",
                (state.value, exit_code, _ts(utcnow()), process_id),
            )
        return self.get_process(process_id)

    def get_process(self, process_id: str) -> ProcessRecord:
        r = self._one("SELECT * FROM processes WHERE id = ?", (process_id,))
        if r is None:
            raise NotFoundError(f"process {process_id} not found")
        return self._process(r)

    def list_processes(
        self, *, session_id: str | None = None, agent_id: str | None = None, state: ProcessState | None = None
    ) -> list[ProcessRecord]:
        where, params = [], []
        for col, val in (("session_id", session_id), ("agent_id", agent_id)):
            if val:
                where.append(f"{col} = ?")
                params.append(val)
        if state:
            where.append("state = ?")
            params.append(ProcessState(state).value)
        sql = "SELECT * FROM processes" + (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY rowid"
        return [self._process(r) for r in self._all(sql, params)]

    # ------------------------------------------------------------------ messages & turns

    def has_continuation(self, source_id: str) -> bool:
        """Both ownership records commit with their task. Check inside the writer transaction."""
        return self._one(
            "SELECT 1 FROM replacements WHERE source_id=? UNION ALL "
            "SELECT 1 FROM messages WHERE idempotency_key=? LIMIT 1",
            (source_id, f"redeliver:{source_id}"),
        ) is not None

    def enqueue_message(
        self,
        envelope: Envelope,
        body: str,
        *,
        idempotency_key: str,
        recipient_agent_id: str | None,
        session_id: str | None,
        create_turn: bool,
        delivery_state: DeliveryState = DeliveryState.QUEUED,
        in_reply_to: str | None = None,
    ) -> tuple[Message, Turn | None, bool]:
        """Persist a message (and its turn) exactly once per idempotency key.

        Returns ``(message, turn, deduplicated)``. A replay with the same key and the same content returns
        the stored rows untouched; a replay with different content raises IdempotencyConflictError.
        """
        with self._tx() as c:
            existing = c.execute("SELECT * FROM messages WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
            if existing is not None:
                msg = self._message(existing)
                if {msg.channel, envelope.channel} & {"agent", "peer"} and (
                    msg.channel != envelope.channel or msg.thread_ref != envelope.thread_ref
                ):
                    raise IdempotencyConflictError("Idempotency key already used for a different handoff or delivery")
                same = (msg.project_id, msg.sender, msg.recipient, msg.intent, msg.body) == (
                    envelope.project_id,
                    envelope.sender,
                    envelope.recipient,
                    envelope.intent,
                    body,
                )
                turn = self.get_turn_for_message(msg.id)
                if turn and (turn.model, turn.reasoning_effort) != (envelope.model, envelope.reasoning_effort):
                    raise IdempotencyConflictError("Idempotency key already used with different provider settings")
                if not same:
                    raise IdempotencyConflictError(
                        f"idempotency key {idempotency_key!r} already used for a different message {msg.id}"
                    )
                return msg, turn, True

            if idempotency_key.startswith("redeliver:"):
                source_id = idempotency_key.removeprefix("redeliver:")
                if self.has_continuation(source_id):
                    raise SessionStateError("This task already belongs to a successor.")
                original = self.get_message(source_id)
                prior = self.get_turn_for_message(source_id)
                if (not prior or original.delivery_state is not DeliveryState.FAILED
                        or original.channel in ("incident", "checkpoint", "notice")):
                    raise SessionStateError("Only a failed task can be redelivered.")
                if (original.project_id, original.recipient_agent_id, original.sender, original.channel,
                    original.thread_ref, original.is_dm, original.body, prior.model, prior.reasoning_effort) != (
                    envelope.project_id, recipient_agent_id, envelope.sender, envelope.channel,
                    envelope.thread_ref, envelope.is_dm, body, envelope.model, envelope.reasoning_effort,
                ):
                    raise IdempotencyConflictError("Redelivery must preserve the task, route and turn settings.")
            mid = new_id("msg")
            now = _ts(utcnow())
            c.execute(
                "INSERT INTO messages (id, idempotency_key, project_id, sender, recipient, recipient_agent_id,"
                " session_id, channel, intent, thread_ref, is_dm, in_reply_to, body, delivery_state, created_at,"
                " updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    mid,
                    idempotency_key,
                    envelope.project_id,
                    envelope.sender,
                    envelope.recipient,
                    recipient_agent_id,
                    session_id,
                    envelope.channel,
                    envelope.intent,
                    envelope.thread_ref,
                    int(envelope.is_dm),
                    in_reply_to,
                    body,
                    DeliveryState(delivery_state).value,
                    now,
                    now,
                ),
            )
            turn_id = None
            if create_turn:
                if not (session_id and recipient_agent_id):
                    raise StoreError("a turn needs both a session and a recipient agent")
                turn_id = new_id("trn")
                c.execute(
                    "INSERT INTO turns"
                    " (id, session_id, agent_id, message_id, state, model, reasoning_effort, created_at)"
                    " VALUES (?,?,?,?,?,?,?,?)",
                    (
                        turn_id, session_id, recipient_agent_id, mid, TurnState.QUEUED.value,
                        envelope.model, envelope.reasoning_effort, now,
                    ),
                )
        return self.get_message(mid), (self.get_turn(turn_id) if turn_id else None), False

    def get_message(self, message_id: str) -> Message:
        r = self._one("SELECT * FROM messages WHERE id = ?", (message_id,))
        if r is None:
            raise NotFoundError(f"message {message_id} not found")
        return self._message(r)

    def get_message_by_key(self, idempotency_key: str) -> Message | None:
        r = self._one("SELECT * FROM messages WHERE idempotency_key = ?", (idempotency_key,))
        return self._message(r) if r else None

    def transition_message(self, message_id: str, to: DeliveryState, *, error: str | None = None) -> Message:
        to = DeliveryState(to)
        with self._tx() as c:
            msg = self.get_message(message_id)
            if to not in DELIVERY_TRANSITIONS[msg.delivery_state]:
                raise InvalidTransitionError(f"message {message_id}: {msg.delivery_state} -> {to} not allowed")
            c.execute(
                "UPDATE messages SET delivery_state = ?, error = ?, updated_at = ? WHERE id = ?",
                (to.value, error, _ts(utcnow()), message_id),
            )
        return self.get_message(message_id)

    def get_turn(self, turn_id: str) -> Turn:
        r = self._one("SELECT * FROM turns WHERE id = ?", (turn_id,))
        if r is None:
            raise NotFoundError(f"turn {turn_id} not found")
        return self._turn(r)

    def get_turn_for_message(self, message_id: str) -> Turn | None:
        r = self._one("SELECT * FROM turns WHERE message_id = ?", (message_id,))
        return self._turn(r) if r else None

    def _check_turn(self, turn: Turn, to: TurnState) -> None:
        if to not in TURN_TRANSITIONS[turn.state]:
            raise InvalidTransitionError(f"turn {turn.id}: {turn.state} -> {to} not allowed")

    def claim_launch(self, turn_id: str) -> bool:
        """Record the start of a launch attempt without claiming confirmed delivery."""
        with self._tx() as db:
            # A queued incident can outlive an operator's redelivery across a supervisor crash.
            incident = db.execute(
                "SELECT m.thread_ref FROM turns t JOIN messages m ON m.id=t.message_id"
                " WHERE t.id=? AND t.state='queued' AND t.started_at IS NULL AND m.channel='incident'"
                " AND m.idempotency_key='incident:' || m.thread_ref", (turn_id,),
            ).fetchone()
            if incident and self.has_continuation(incident["thread_ref"]):
                raise SessionStateError("The task already has a continuation. Decision superseded before launch.")
            return bool(db.execute(
                "UPDATE turns SET started_at=? WHERE id=? AND state='queued' AND started_at IS NULL"
                " AND EXISTS (SELECT 1 FROM sessions s WHERE s.id=turns.session_id"
                " AND s.is_default=1 AND s.state IN ('idle','active'))"
                " AND NOT EXISTS (SELECT 1 FROM replacements r WHERE r.source_id=turns.message_id)",
                (_ts(utcnow()), turn_id),
            ).rowcount)

    def start_turn(self, turn_id: str, *, process_id: str | None = None) -> Turn:
        with self._tx() as c:
            turn = self.get_turn(turn_id)
            self._check_turn(turn, TurnState.RUNNING)
            session = self.get_session(turn.session_id)
            if session.state not in (SessionState.ACTIVE, SessionState.IDLE):
                raise SessionStateError(f"session {session.id} is {session.state}; resume it explicitly first")
            if process_id is not None:
                proc = self.get_process(process_id)
                if proc.agent_id != turn.agent_id or proc.session_id not in (None, turn.session_id):
                    raise StoreError(f"process {process_id} does not belong to turn {turn_id}'s agent/session")
            now = _ts(utcnow())
            c.execute(
                "UPDATE turns SET state = 'running', process_id = ?, started_at = ? WHERE id = ?",
                (process_id, now, turn_id),
            )
            c.execute("UPDATE sessions SET state = 'active', updated_at = ? WHERE id = ?", (now, turn.session_id))
        return self.get_turn(turn_id)

    def finish_turn(self, turn_id: str, state: TurnState, *, error: str | None = None) -> Turn:
        state = TurnState(state)
        if state not in (TurnState.COMPLETED, TurnState.FAILED, TurnState.INTERRUPTED):
            raise InvalidTransitionError("finish_turn needs a terminal state")
        with self._tx() as c:
            turn = self.get_turn(turn_id)
            self._check_turn(turn, state)
            now = _ts(utcnow())
            c.execute(
                "UPDATE turns SET state = ?, error = ?, ended_at = ? WHERE id = ?", (state.value, error, now, turn_id)
            )
            still_running = c.execute(
                "SELECT 1 FROM turns WHERE session_id = ? AND state = 'running' LIMIT 1", (turn.session_id,)
            ).fetchone()
            if not still_running:
                # Turn failure never rotates or resets the session: it just goes idle.
                c.execute(
                    "UPDATE sessions SET state = 'idle', updated_at = ? WHERE id = ? AND state = 'active'",
                    (now, turn.session_id),
                )
        return self.get_turn(turn_id)

    def list_turns(
        self, *, session_id: str | None = None, agent_id: str | None = None, state: TurnState | None = None
    ) -> list[Turn]:
        where, params = [], []
        for col, val in (("session_id", session_id), ("agent_id", agent_id)):
            if val:
                where.append(f"{col} = ?")
                params.append(val)
        if state:
            where.append("state = ?")
            params.append(TurnState(state).value)
        sql = "SELECT * FROM turns" + (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY created_at, rowid"
        return [self._turn(r) for r in self._all(sql, params)]

    # ------------------------------------------------------------------ timeline / DM / history queries

    def list_messages(
        self,
        *,
        project_id: str | None = None,
        participant: str | None = None,
        session_id: str | None = None,
        thread_ref: str | None = None,
        dm_only: bool = False,
        delivery_state: DeliveryState | None = None,
        provider: str | None = None,
        limit: int | None = None,
    ) -> list[Message]:
        where, params = [], []
        if project_id:
            where.append("m.project_id = ?")
            params.append(project_id)
        if participant:
            where.append("(m.sender = ? COLLATE NOCASE OR m.recipient = ? COLLATE NOCASE)")
            params.extend([participant, participant])
        if session_id:
            where.append("m.session_id = ?")
            params.append(session_id)
        if thread_ref:
            where.append("m.thread_ref = ?")
            params.append(thread_ref)
        if dm_only:
            where.append("m.is_dm = 1")
        if delivery_state:
            where.append("m.delivery_state = ?")
            params.append(DeliveryState(delivery_state).value)
        if provider:
            where.append("a.provider = ?")
            params.append(provider)
        base = "SELECT m.*, m.rowid AS _rid FROM messages m LEFT JOIN agents a ON a.id = m.recipient_agent_id"
        base += f" WHERE {' AND '.join(where)}" if where else ""
        if limit:
            # newest N, still returned oldest-first for a readable timeline
            sql = f"SELECT * FROM ({base} ORDER BY m.created_at DESC, _rid DESC LIMIT ?) ORDER BY created_at, _rid"
            params.append(int(limit))
        else:
            sql = f"{base} ORDER BY m.created_at, _rid"
        return [self._message(r) for r in self._all(sql, params)]

    def timeline(self, project_id: str, *, limit: int | None = 200) -> list[Message]:
        return self.list_messages(project_id=project_id, limit=limit)

    def dm_history(self, a: str, b: str, *, project_id: str | None = None) -> list[Message]:
        where = [
            "is_dm = 1",
            "((sender = ? COLLATE NOCASE AND recipient = ? COLLATE NOCASE)"
            " OR (sender = ? COLLATE NOCASE AND recipient = ? COLLATE NOCASE))",
        ]
        params: list[Any] = [a, b, b, a]
        if project_id:
            where.append("project_id = ?")
            params.append(project_id)
        sql = f"SELECT * FROM messages WHERE {' AND '.join(where)} ORDER BY created_at, rowid"
        return [self._message(r) for r in self._all(sql, params)]

    def conversation(self, session_id: str) -> list[tuple[Message, Turn | None]]:
        """Messages addressed into a session plus the replies to them, in order, each with its turn."""
        rows = self._all(
            "SELECT * FROM messages WHERE session_id = ?"
            " OR in_reply_to IN (SELECT id FROM messages WHERE session_id = ?) ORDER BY created_at, rowid",
            (session_id, session_id),
        )
        return [(m, self.get_turn_for_message(m.id)) for m in (self._message(r) for r in rows)]

    # ------------------------------------------------------------------ quota

    def record_quota(self, snap: QuotaSnapshot) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO quota_snapshots (provider, account_ref, status, window, used_pct, resets_at,"
                " observed_at, source) VALUES (?,?,?,?,?,?,?,?)",
                (
                    snap.provider,
                    snap.account_ref,
                    snap.status.value,
                    snap.window,
                    snap.used_pct,
                    _ts(snap.resets_at),
                    _ts(snap.observed_at),
                    snap.source,
                ),
            )

    def latest_quota(
        self,
        provider: str,
        account_ref: str,
        *,
        stale_after: timedelta = timedelta(minutes=15),
        now: datetime | None = None,
    ) -> QuotaSnapshot:
        """Latest snapshot for exactly this (provider, account); 'unknown' if none, 'stale' if too old."""
        r = self._one(
            "SELECT * FROM quota_snapshots WHERE provider = ? AND account_ref = ? ORDER BY id DESC LIMIT 1",
            (provider, account_ref),
        )
        if r is None:
            return QuotaSnapshot.unknown(provider, account_ref)
        snap = QuotaSnapshot(
            provider=r["provider"],
            account_ref=r["account_ref"],
            status=QuotaStatus(r["status"]),
            window=r["window"],
            used_pct=r["used_pct"],
            resets_at=_dt(r["resets_at"]),
            observed_at=_dt(r["observed_at"]),
            source=r["source"],
        )
        now = now or utcnow()
        if snap.status is QuotaStatus.KNOWN and snap.observed_at and now - snap.observed_at > stale_after:
            return snap.model_copy(update={"status": QuotaStatus.STALE})
        return snap
