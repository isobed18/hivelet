"""Localhost FastAPI runtime that wires the Hivelet core into one process.

``HiveletRuntime`` owns the durable ``Store``, the explicit-recipient ``MessageRouter``, the headless
``ProcessManager``, the per-provider adapters, the ``SessionSteeringCoordinator``, the honest quota
collector and GitHub onboarding. ``create_app`` exposes it as the REST API the localhost UI speaks.

Invariants kept here:

- Binds ``127.0.0.1`` by default. Nothing in this module talks to a remote service except ``gh``/``git``
  during explicit GitHub onboarding.
- ``Message.body`` is never read for routing, never rewritten, never judged. The explicit recipient wins.
- Ordinary messages, DMs and retries reuse the ``(agent, project)`` durable default session; the native
  provider session id from each successful turn is persisted so later turns and restarts resume it.
- Failures and interrupts mark the turn and message only. Sessions change solely through the explicit
  ``new``/``reset``/``stop``/``resume`` actions. Models are never swapped and native auto-compaction is
  left to the provider.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from hivelet import __version__, decks, handoffs, peers
from hivelet.access import Guard
from hivelet.adapters import AntigravityAdapter, BaseProviderAdapter, ClaudeAdapter, CodexAdapter
from hivelet.adapters.base import TurnRequest, TurnResult
from hivelet.adapters.remote import RemoteAdapter
from hivelet.continuation import QuotaContinuation
from hivelet.github_onboarding import (
    GitHubOnboardingError,
    GitHubOnboardingService,
    RepoAttachError,
    RepoSummary,
    build_team_proposal_prompt,
    detect_repo_stack,
    validate_repo_full_name,
)
from hivelet.issues import Issues
from hivelet.lock import DatabaseLock, real_database_path
from hivelet.mail import Mail, permissions
from hivelet.models import (
    Agent,
    DeliveryState,
    Envelope,
    Message,
    ProcessState,
    Project,
    Session,
    SessionState,
    Turn,
    TurnState,
)
from hivelet.process_manager import ProcessManager, end_orphan
from hivelet.profiles import native_profile, profile_capability
from hivelet.quota import (
    QuotaService,
    normalize_provider,
    redact_sensitive_text,
    sanitize_account_label,
)
from hivelet.router import MessageRouter, UnknownRecipientError
from hivelet.slack_surface import register_slack_routes
from hivelet.steering import SessionIdentityError, SessionSteeringCoordinator
from hivelet.store import (
    IdempotencyConflictError,
    InvalidTransitionError,
    NotFoundError,
    SessionStateError,
    Store,
)
from hivelet.swarm import Checkpoint, Swarm, WorkerReport
from hivelet.terminal import Terminal, register_terminal
from hivelet.usage import SAMPLE_SECONDS, Usage

try:  # optional: exact-session attach helpers (issue #4 sibling branch)
    from hivelet.attach import launch_interactive_terminal, resolve_attach_target
except ImportError:  # pragma: no cover - exercised only before hivelet.attach is merged
    launch_interactive_terminal = None
    resolve_attach_target = None

log = logging.getLogger("hivelet.server")

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8790
PROVIDERS: tuple[str, ...] = ("claude", "codex", "antigravity")
SESSION_ACTIONS: tuple[str, ...] = ("new", "reset", "stop", "resume")
SteeringModeIn = Literal["queued_next_turn", "interrupt_and_resume"]
TASK_SUMMARY_CHARS = 100


def default_home() -> Path:
    """Hivelet's local data directory (``HIVELET_HOME`` or ``~/.hivelet``)."""
    return Path(os.environ.get("HIVELET_HOME") or Path.home() / ".hivelet")


def default_db_path() -> Path:
    return default_home() / "hivelet.db"


# ---------------------------------------------------------------------- adapter discovery

# (env var, path below it) pairs for the places each CLI installs itself.
_EXECUTABLE_CANDIDATES: dict[str, tuple[tuple[str, str], ...]] = {
    "claude": (
        ("APPDATA", r"npm\node_modules\@anthropic-ai\claude-code\bin\claude.exe"),
        ("USERPROFILE", r".local\bin\claude.exe"),
        ("LOCALAPPDATA", r"Programs\claude\claude.exe"),
        ("HOME", ".local/bin/claude"),
    ),
    "codex": (
        ("LOCALAPPDATA", r"Programs\OpenAI\Codex\bin\codex.exe"),
        ("APPDATA", r"npm\node_modules\@openai\codex\bin\codex.exe"),
        ("HOME", ".local/bin/codex"),
    ),
    "antigravity": (
        ("LOCALAPPDATA", r"agy\bin\agy.exe"),
        ("LOCALAPPDATA", r"Programs\agy\bin\agy.exe"),
        ("HOME", ".local/bin/agy"),
    ),
}

_ADAPTER_TYPES: dict[str, type[BaseProviderAdapter]] = {
    "claude": ClaudeAdapter,
    "codex": CodexAdapter,
    "antigravity": AntigravityAdapter,
}


def discover_executable(
    provider: str,
    *,
    env: Mapping[str, str] | None = None,
    which: Callable[[str], str | None] = shutil.which,
) -> str | None:
    """Locate a provider's native program on PATH or in its default per-user install folder."""
    adapter_type = _ADAPTER_TYPES[provider]
    found = which(adapter_type.executable_name)
    if found:
        return found
    env = os.environ if env is None else env
    for var, relative in _EXECUTABLE_CANDIDATES.get(provider, ()):
        base = env.get(var)
        if base and (candidate := Path(base) / relative).is_file():
            return str(candidate)
    return None


def discover_adapters(
    *,
    env: Mapping[str, str] | None = None,
    which: Callable[[str], str | None] = shutil.which,
) -> tuple[dict[str, BaseProviderAdapter], dict[str, bool]]:
    """One adapter per supported provider, plus whether its executable was actually found.

    Missing executables keep the bare name, so a turn fails honestly instead of being
    rerouted to another provider.
    """
    adapters: dict[str, BaseProviderAdapter] = {}
    installed: dict[str, bool] = {}
    for provider, adapter_type in _ADAPTER_TYPES.items():
        path = discover_executable(provider, env=env, which=which)
        adapters[provider] = adapter_type(path) if path else adapter_type()
        installed[provider] = path is not None
    return adapters, installed


def canonical_provider(provider: str) -> str:
    """``agy`` -> ``antigravity`` etc.; raises ValueError for malformed identifiers."""
    return normalize_provider(provider)


def capabilities_dict(adapter: BaseProviderAdapter | None, *, installed: bool | None = None) -> dict[str, Any]:
    if adapter is None:
        return {"provider": None, "notes": "No adapter registered for this provider.", "installed": False}
    caps = adapter.capabilities
    return {
        "provider": caps.provider,
        "supports_session_resume": caps.supports_session_resume,
        "supports_next_turn_queue": caps.supports_next_turn_queue,
        "supports_mid_turn_interrupt_steer": caps.supports_mid_turn_interrupt_steer,
        "supports_native_auto_compaction": caps.supports_native_auto_compaction,
        "headless_windows": caps.headless_windows,
        "supports_interactive_cli_attach": caps.supports_interactive_cli_attach,
        "reasoning_efforts": list(caps.reasoning_efforts),
        "notes": caps.notes,
        "installed": installed,
    }


# ---------------------------------------------------------------------- attach planning


def build_attach_plan(
    store: Store,
    target: str,
    *,
    project_id: str | None = None,
    adapters: Mapping[str, BaseProviderAdapter],
    process_manager: ProcessManager | None = None,
) -> dict[str, Any]:
    """Resolve an agent/session to the exact interactive CLI command, without launching anything.

    Uses ``hivelet.attach`` when it is installed; otherwise resolves through the store and the
    provider adapter directly. Never creates a session.
    """
    plan_obj = None
    if resolve_attach_target is not None:
        try:
            plan_obj = resolve_attach_target(
                store, target, project_id=project_id, adapters=adapters, process_manager=process_manager
            )
        except TypeError:  # signature drift: fall back rather than guess
            plan_obj = None
    if plan_obj is not None:
        plan = plan_obj.to_dict()
        plan["_plan"] = plan_obj
    else:
        plan = _fallback_attach_plan(store, target, project_id=project_id, adapters=adapters, pm=process_manager)
    plan["session_id"] = plan.get("session_id") or None
    plan.setdefault("launched", False)
    if plan.get("session_id") and not plan.get("active_turn_running"):
        # A running managed process recorded by another Hivelet process also counts as busy.
        running = store.list_processes(session_id=plan["session_id"], state=ProcessState.RUNNING)
        if running:
            plan["active_turn_running"] = True
            plan["note"] = "Stop the managed turn or wait for it to finish before attaching."
    return plan


def _fallback_attach_plan(
    store: Store,
    target: str,
    *,
    project_id: str | None,
    adapters: Mapping[str, BaseProviderAdapter],
    pm: ProcessManager | None,
) -> dict[str, Any]:
    session: Session | None
    try:
        session = store.get_session(target)
        agent = store.get_agent(session.agent_id)
    except NotFoundError:
        agent = _find_agent(store, target)
        if project_id is not None:
            session = store.get_default_session(agent.id, project_id)
        else:
            defaults = store.list_sessions(agent_id=agent.id, default_only=True)
            session = max(defaults, key=lambda s: s.updated_at, default=None)

    cwd = ""
    resolved_project = session.project_id if session is not None else project_id
    if resolved_project:
        cwd = store.get_project(resolved_project).root_path or ""
    ref = session.provider_session_ref if session is not None else None
    busy = bool(session is not None and pm is not None and pm.status(agent.id, session.id) is not None)
    try:
        adapter = adapters.get(canonical_provider(agent.provider))
    except ValueError:
        adapter = None

    command: list[str] = []
    if session is None:
        note = "Send a first managed turn to establish a session before attaching."
    elif agent.account_ref not in (None, "default"):
        note = "Named profiles require the profile-aware attach helper."
    elif not cwd or not Path(cwd).is_dir():
        note = "The project working directory is missing or is not an accessible directory."
    elif not ref:
        note = "The provider session ID is unavailable until the first managed turn establishes it."
    elif adapter is None or not adapter.capabilities.supports_interactive_cli_attach:
        note = f"Interactive attach is unavailable for provider {agent.provider!r}."
    else:
        try:
            command = [
                *adapter.build_interactive_attach_command(ref, cwd),
                *adapter.interactive_settings(agent.name, agent.model, agent.reasoning_effort),
            ]
        except ValueError:
            note = "The stored provider session ID is invalid for interactive attach."
        else:
            note = (
                "Stop the managed turn or wait for it to finish before attaching."
                if busy
                else "Ready to resume the existing provider session."
            )
    return {
        "supported": bool(command),
        "agent_id": agent.id,
        "agent_name": agent.name,
        "provider": agent.provider,
        "session_id": session.id if session is not None else None,
        "provider_session_ref": ref,
        "cwd": cwd,
        "command": command,
        "command_str": subprocess.list2cmdline(command) if command else "",
        "active_turn_running": busy,
        "note": note,
        "launched": False,
    }


def _find_agent(store: Store, ref: str) -> Agent:
    try:
        return store.get_agent(ref)
    except NotFoundError:
        agent = store.get_agent_by_name(ref)
        if agent is None:
            raise NotFoundError(f"no agent with id or name {ref!r}") from None
        return agent


def _launch_attach(plan: dict[str, Any]) -> dict[str, Any]:
    """Open the interactive CLI in a new terminal window. Only called on an explicit launch."""
    plan_obj = plan.pop("_plan", None)
    if plan_obj is not None and launch_interactive_terminal is not None:
        launched = launch_interactive_terminal(plan_obj)
        launched["session_id"] = launched.get("session_id") or None
        return launched
    try:
        subprocess.Popen(plan["command"], cwd=plan["cwd"], creationflags=getattr(subprocess, "CREATE_NEW_CONSOLE", 0))
    except OSError as exc:
        plan["note"] = f"{plan['note']} Could not start a terminal ({type(exc).__name__}); run the command manually."
        return plan
    plan["launched"] = True
    plan["note"] = f"{plan['note']} Started a new console window."
    return plan


# ---------------------------------------------------------------------- runtime


def needs_reset(session: Session, turns: list[Turn]) -> bool:
    """An attempted launch ended without confirming an ID. Unstarted queue entries are irrelevant."""
    started = [t for t in turns if t.started_at is not None]
    return (session.is_default and session.provider_session_ref is None and bool(started)
            and all(t.state not in (TurnState.QUEUED, TurnState.RUNNING) for t in started))


class TurnHeldError(RuntimeError):
    """The turn must not launch now (session stopped/reset or runtime closing). It stays queued."""


@dataclass
class _Dispatch:
    agent_id: str
    provider: str
    account_label: str
    session_id: str
    message_id: str
    turn_id: str
    steering_mode: str | None
    done: threading.Event = field(default_factory=threading.Event)
    result: TurnResult | None = None
    error: str | None = None
    held: bool = False
    adapter: BaseProviderAdapter | None = None
    request: TurnRequest | None = None
    guided: bool = False


class _GatedProcessManager:
    """ProcessManager facade handed to the coordinator so every launch is gated and recorded.

    Before launch the runtime checks the session is still live (a stopped session holds its queue);
    after launch it records the ``ProcessRecord`` and moves the message to ``delivered``.
    """

    def __init__(self, manager: ProcessManager, runtime: HiveletRuntime) -> None:
        self._manager = manager
        self._runtime = runtime

    def start(self, agent_id: str, session_id: str, turn_id: str, command: list[str], *, cwd: str, stdin: bytes):
        with self._runtime._lock:
            dispatch = self._runtime._inflight[turn_id]
        current = self._runtime.store.get_agent(agent_id)
        if (canonical_provider(current.provider), current.account_ref or "default") != (
            dispatch.provider, dispatch.account_label,
        ):
            raise SessionIdentityError("The provider or profile changed during enqueue. No CLI was launched.")
        profile = native_profile(self._runtime.store, dispatch.provider, dispatch.account_label, bind=True)
        self._runtime._before_launch(session_id, turn_id)
        store, mail = self._runtime.store, self._runtime.mail
        message = store.get_message(dispatch.message_id)
        project = store.get_project(message.project_id)
        options, reports = {}, []
        if dispatch.provider != "remote":
            env = mail.environment(current, project, profile.environment() if profile else None)
            options = {"env": env} if env else {}
        if dispatch.provider != "remote" and not self._runtime.continuation.resuming(turn_id):
            text, reports, dispatch.guided = mail.compose(message)
            if mail.redelivery(message.id):
                text = ("[Hivelet: second delivery. The turn that carried this message failed. "
                        "Do not repeat work you already did.]\n\n" + text)
            if text != message.body:
                stdin = dispatch.adapter.encode_input(replace(dispatch.request, message=text))
        try:
            running = self._manager.start(agent_id, session_id, turn_id, command, cwd=cwd, stdin=stdin, **options)
        except (FileNotFoundError, PermissionError):
            # A rejected spawn never accepted input. Leave the failed turn visible
            # without treating it as a lost native conversation on the next request.
            with self._runtime.store.atomic() as db:
                db.execute("UPDATE turns SET started_at=NULL WHERE id=? AND state='queued'", (turn_id,))
            raise
        try:
            self._runtime._after_launch(agent_id, session_id, turn_id, command, cwd, running.status.pid)
            mail.launched(reports, turn_id)
        except BaseException:
            self._manager.stop(agent_id, session_id)
            raise
        return running

    def interrupt_turn(self, agent_id: str, session_id: str, turn_id: str) -> bool:
        return self._manager.interrupt_turn(agent_id, session_id, turn_id)

    def status(self, agent_id: str, session_id: str):
        return self._manager.status(agent_id, session_id)

    def stop(self, agent_id: str, session_id: str) -> bool:
        return self._manager.stop(agent_id, session_id)


def _one_line(text: str, limit: int = TASK_SUMMARY_CHARS) -> str:
    line = " ".join(text.split())
    return line if len(line) <= limit else line[: limit - 1].rstrip() + "…"


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "repo"


def _valid_label(kind: str, raw: str) -> str:
    name = raw.strip()
    if not name:
        raise ValueError(f"{kind} name must be non-empty")
    # Slashes split Starlette path parameters even when percent-encoded; control chars corrupt CLI/logs.
    if "/" in name or "\\" in name or any(ord(ch) < 32 or ord(ch) == 127 for ch in name):
        raise ValueError(f"{kind} name must not contain slashes or control characters")
    return name


class HiveletRuntime:
    """Everything the localhost server needs, wired once. Thread-safe; call ``shutdown()`` when done."""

    def __init__(
        self,
        *,
        store: Store | None = None,
        db_path: str | Path | None = None,
        data_dir: str | Path | None = None,
        peer_home: Path | None = None,
        edit_root: Path | None = None,
        extra_edit_roots: Sequence[Path] = (),
        full_access: bool = False,
        host: str | None = None,
        port: int | None = None,
        adapters: Mapping[str, BaseProviderAdapter] | None = None,
        process_manager: ProcessManager | None = None,
        quota_collector: QuotaService | None = None,
        github_runner: Callable[..., Any] | None = None,
        github_service: GitHubOnboardingService | None = None,
        quota_ttl_seconds: float = 60.0,
        quota_floor: float = 3,
        slack_default_project: str | None = None,
    ) -> None:
        self._db_lock: DatabaseLock | None = None
        if store is None:
            db = real_database_path(db_path if db_path is not None else default_db_path())
            db.parent.mkdir(parents=True, exist_ok=True)
            url = f"http://{host or DEFAULT_HOST}:{port}" if port else None
            self._db_lock = DatabaseLock(db, url=url)
            self._db_lock.acquire()
            try:
                store = Store(db)
            except BaseException:
                self._db_lock.release()
                raise
            self._owns_store = True
        else:
            self._owns_store = False
        try:
            self._init_runtime(
                store=store, db_path=db_path, data_dir=data_dir, peer_home=peer_home, edit_root=edit_root,
                extra_edit_roots=extra_edit_roots, full_access=full_access, port=port,
                adapters=adapters, process_manager=process_manager, quota_collector=quota_collector,
                github_runner=github_runner, github_service=github_service,
                quota_ttl_seconds=quota_ttl_seconds, quota_floor=quota_floor,
                slack_default_project=slack_default_project,
            )
        except BaseException:
            if self._owns_store:
                store.close()
            if self._db_lock is not None:
                self._db_lock.release()
            raise

    def _init_runtime(
        self,
        *,
        store: Store,
        db_path: str | Path | None,
        data_dir: str | Path | None,
        peer_home: Path | None,
        edit_root: Path | None,
        extra_edit_roots: Sequence[Path],
        full_access: bool,
        port: int | None,
        adapters: Mapping[str, BaseProviderAdapter] | None,
        process_manager: ProcessManager | None,
        quota_collector: QuotaService | None,
        github_runner: Callable[..., Any] | None,
        github_service: GitHubOnboardingService | None,
        quota_ttl_seconds: float,
        quota_floor: float,
        slack_default_project: str | None,
    ) -> None:
        self.store = store
        if data_dir is not None:
            self.data_dir = Path(data_dir)
        elif db_path is not None:
            self.data_dir = Path(db_path).resolve().parent
        else:
            self.data_dir = default_home()
        self.peer_home = (peer_home or self.data_dir).resolve()
        self.router = MessageRouter(store)
        self.edit_root = edit_root.resolve(strict=True) if edit_root else None
        if extra_edit_roots and self.edit_root is None:
            raise ValueError("extra_edit_roots requires edit_root")
        self.extra_edit_roots = tuple(root.resolve(strict=True) for root in extra_edit_roots)
        if full_access and self.edit_root is None:
            raise ValueError("full_access requires edit_root")
        self.full_access = full_access
        self.port = port

        if adapters is None:
            self.adapters, self.installed = discover_adapters()
        else:
            self.adapters = {canonical_provider(name): adapter for name, adapter in adapters.items()}
            self.installed = {name: True for name in self.adapters}

        self.remote = RemoteAdapter(store, self.peer_home)
        self._owns_process_manager = process_manager is None
        self.process_manager = process_manager or ProcessManager()
        # The store resolves each turn against the agent configuration, including native defaults.
        self.coordinator = SessionSteeringCoordinator(
            _GatedProcessManager(self.process_manager, self), inherit_initial_settings=False
        )
        self.quota = quota_collector or QuotaService(
            codex_executable=(
                self.adapters["codex"].executable if adapters is None and self.installed["codex"] else None
            ),
            claude_executable=(
                self.adapters["claude"].executable if adapters is None and self.installed["claude"] else None
            ),
            agy_executable=self.adapters["antigravity"].executable if adapters is None else "agy",
        )
        if github_service is not None:
            self.github = github_service
        elif github_runner is not None:
            self.github = GitHubOnboardingService(command_runner=github_runner)
        else:
            self.github = GitHubOnboardingService()
        self.quota_ttl_seconds = quota_ttl_seconds
        self._quota_lock = threading.Lock()
        self.slack_default_project = slack_default_project or os.environ.get("HIVELET_SLACK_PROJECT") or None

        self._lock = threading.RLock()
        self._inflight: dict[str, _Dispatch] = {}  # turn_id -> dispatch
        self._terminals: dict[str, Terminal] = {}
        self._process_records: dict[str, str] = {}  # turn_id -> ProcessRecord.id
        self._quota_cache: tuple[float, list[dict[str, Any]]] | None = None
        self._started = False
        self._closing = False
        self._closed = False
        self.swarm = Swarm(self)
        self.mail = Mail(self)
        self.usage = Usage(self)
        self.continuation = QuotaContinuation(self, quota_floor)
        self.issues = Issues(self)
        self._sweeper: threading.Thread | None = None
        self._sampler: threading.Thread | None = None
        self._wake_sweeper = threading.Event()
        if self._owns_process_manager:
            self.process_manager.on_event = self._stream
        self.swarm.finish()
        self._recovering = True
        self._recover_after_restart()
        self.swarm.recover()
        self._recovering = False

    # ------------------------------------------------------------------ lifecycle

    def _stream(self, status, line):
        if line.startswith(b'{"remote_id":') and self.store.get_agent(status.agent_id).provider == "remote":
            self.remote.progress(status.turn_id, line)
        else:
            self.swarm.stream(status, line)

    def _recover_after_restart(self) -> None:
        """Mark work orphaned by a crash/reboot honestly. Sessions themselves are left untouched."""
        for proc in self.store.list_processes(state=ProcessState.RUNNING):
            try:
                end_orphan(proc.pid, proc.command)
            except (OSError, TimeoutError):
                log.exception("could not end a turn left by the previous server")
            self.store.end_process(proc.id, state=ProcessState.LOST)
        lost = self.store.list_turns(state=TurnState.RUNNING)
        lost.extend(t for t in self.store.list_turns(state=TurnState.QUEUED) if t.started_at is not None)
        for turn in lost:
            session = self.store.get_session(turn.session_id)
            if (turn.message_id and self.store.get_agent(turn.agent_id).provider == "remote"
                    and session.is_default and session.state in (SessionState.IDLE, SessionState.ACTIVE)):
                # A client can safely repeat an unconfirmed POST or resume a known receipt.
                with self.store.atomic() as db:
                    db.execute("UPDATE turns SET state='queued',started_at=NULL,process_id=NULL WHERE id=?", (turn.id,))
                    db.execute("UPDATE messages SET delivery_state='queued' WHERE id=?", (turn.message_id,))
                    db.execute("UPDATE sessions SET state='idle' WHERE id=?", (session.id,))
                continue
            if turn.message_id:
                error = ("Hivelet restarted during launch. Delivery is unconfirmed. Check before retrying."
                         if turn.state is TurnState.QUEUED else "Hivelet restarted while this turn was running")
                with self.store.atomic():
                    if not self.mail.redeliver(turn.id, error):
                        self._queue_outcome(self.router.fail(turn.message_id, error=error), "process_lost")
                self.mail.host_finished(turn.id, None, "Hivelet restarted while the reader was working.")
            else:
                self.store.finish_turn(turn.id, TurnState.FAILED, error="Hivelet restarted mid-turn")
        # The reader can commit or return to the retry queue before its inbox is settled.
        for row in self.store._all(
            "SELECT DISTINCT r.turn_id,t.message_id,t.state FROM mail_reads r JOIN messages m ON m.id=r.message_id"
            " JOIN turns t ON t.id=r.turn_id LEFT JOIN redeliveries d ON d.message_id=t.message_id"
            " WHERE m.delivery_state='delivered' AND (t.state IN ('interrupted','failed','completed')"
            " OR (t.state='queued' AND d.message_id IS NOT NULL))"
        ):
            if row["state"] == "queued" and self.continuation.resuming(row["turn_id"]):
                continue
            reply = self.store.get_message_by_key(f"reply:{row['message_id']}") if row["state"] == "completed" else None
            self.mail.host_finished(row["turn_id"], reply.body if reply else None,
                                    "Hivelet restarted while the reader was working.")
        self._deliver_outcomes()

    def _deliver_outcomes(self) -> None:
        for row in self.store._all("SELECT message_id FROM pending_outcomes ORDER BY rowid"):
            self._deliver_outcome(row["message_id"])

    def _queue_outcome(self, message: Message, reason: str) -> None:
        """Commit an obligation alongside the result. Bodies stay in the original message rows."""
        with self.store.atomic() as db:
            if reason == "answered":
                handoffs.answered(db, message.id)
            # Without an orchestrator the sender still gets its receipt; leader_id then matches no lead.
            db.execute(
                "INSERT INTO pending_outcomes SELECT ?, COALESCE("
                "(SELECT agent_id FROM orchestration WHERE project_id=?), ?), ?",
                (message.id, message.project_id, message.recipient_agent_id, reason),
            )

    def _deliver_outcome(self, message_id: str) -> None:
        """Replay only unconsumed hooks. Every downstream enqueue has a stable idempotency key."""
        row = self.store._one("SELECT * FROM pending_outcomes WHERE message_id=?", (message_id,))
        if row is None:
            return
        message = self.store.get_message(message_id)
        if row["reason"] == "cancelled":
            # A reset or removal can end a paused reader with no process left to settle its inbox.
            turn = self.store.get_turn_for_message(message_id)
            if turn and not turn.started_at and self.continuation.resuming(turn.id):
                self.mail.host_finished(turn.id, None, message.error)
        lead = self.swarm.leader(message.project_id)
        if lead and lead.id == row["leader_id"]:
            if row["reason"] == "answered":
                reply = self.store.get_message_by_key(f"reply:{message_id}")
                if reply and reply.in_reply_to == message_id:
                    self.swarm.answered(message, reply.body)
            elif row["reason"] != "cancelled":
                self.swarm.request(message_id, row["reason"])
        if row["reason"] == "answered":
            reply = self.store.get_message_by_key(f"reply:{message_id}")
            self.swarm.report(message, "answered", reply.body if reply else "")
            for parent in handoffs.finished(self.store, message_id):
                self.swarm.report(parent, "answered", reply.body if reply else "", followup=message_id)
        else:
            self.swarm.report(message, "failed", message.error)
        with self.store.atomic() as db:
            db.execute("DELETE FROM pending_outcomes WHERE message_id=?", (message_id,))

    def start(self) -> None:
        """Re-dispatch turns that were queued for live sessions before the last shutdown."""
        if self._started:
            return
        self._started = True
        self.continuation.sweep()
        for session in self.store.list_sessions(states=(SessionState.IDLE, SessionState.ACTIVE), default_only=True):
            self._dispatch_queued(session)
        self._sweeper = threading.Thread(target=self._sweep_mail, name="hivelet-mail", daemon=True)
        self._sweeper.start()
        self._sampler = threading.Thread(target=self._sample_usage, name="hivelet-usage", daemon=True)
        self._sampler.start()

    def _sample_usage(self) -> None:
        """Slow outside calls, away from the loop that delivers mail: usage figures and watched GitHub issues."""
        while not self._wake_sweeper.wait(SAMPLE_SECONDS):
            try:
                if self.usage.sample_due():
                    self.quotas()
            except Exception:
                if not self._closing:
                    log.exception("usage sample failed")
            try:
                self.issues.poll()
            except Exception:
                if not self._closing:
                    log.exception("issue check failed")

    def _sweep_mail(self) -> None:
        while not self._wake_sweeper.wait(5):
            try:
                self.usage.note_activity()
                self.usage.release()
                self.continuation.sweep()
                self.mail.sweep()
            except Exception:  # one bad row must not silence every other agent's mail
                if not self._closing:
                    log.exception("mail sweep failed")

    def shutdown(self, timeout: float = 15.0) -> None:
        """Stop every managed process tree (zero orphans), then release the store."""
        if self._closed:
            return
        self._closing = True
        self._wake_sweeper.set()
        if self._sweeper:
            self._sweeper.join(timeout)
        with self._lock:
            pending = list(self._inflight.values())
            for terminal in self._terminals.values():
                terminal.close()
        try:
            if self._owns_process_manager:
                self.process_manager.close()
            else:
                for d in pending:
                    self.process_manager.stop(d.agent_id, d.session_id)
        except Exception:  # keep shutting down; report once
            log.exception("error while stopping managed processes")
        deadline = time.monotonic() + timeout
        for d in pending:
            d.done.wait(max(0.0, deadline - time.monotonic()))
        settled = all(d.done.is_set() for d in pending)
        self._closed = True
        if self._owns_store:
            self.store.close()
        if self._db_lock is not None and settled:
            self._db_lock.release()

    def set_server_url(self, url: str) -> None:
        if self._db_lock is not None:
            self._db_lock.set_url(url)

    # ------------------------------------------------------------------ lookups

    def resolve_agent(self, ref: str) -> Agent:
        return _find_agent(self.store, ref)

    def resolve_project(self, ref: str) -> Project:
        try:
            return self.store.get_project(ref)
        except NotFoundError:
            project = self.store.get_project_by_name(ref)
            if project is None:
                raise NotFoundError(f"no project with id or name {ref!r}") from None
            return project

    def list_projects(self) -> list[Project]:
        rows = self.store._all("SELECT * FROM projects ORDER BY created_at, rowid")
        return [Store._project(r) for r in rows]

    def _latest_default_session(self, agent_id: str) -> Session | None:
        sessions = self.store.list_sessions(agent_id=agent_id, default_only=True)
        return max(sessions, key=lambda s: s.updated_at, default=None)

    def _project_for(self, agent: Agent, project_ref: str | None) -> Project:
        if project_ref:
            return self.resolve_project(project_ref)
        session = self._latest_default_session(agent.id)
        if session is None:
            raise ValueError(f"project_id is required: agent {agent.name!r} has no session yet")
        return self.store.get_project(session.project_id)

    def in_edit_root(self, cwd: str) -> bool:
        """Exact match only: a trusted root never extends to its subfolders or siblings."""
        return self.edit_root is not None and Path(cwd).resolve() in (self.edit_root, *self.extra_edit_roots)

    def workspace_for(self, project: Project) -> str:
        """The working directory turns run in: the project root, or a private workspace folder."""
        if project.root_path:
            return project.root_path
        path = self.data_dir / "workspaces" / _slug(project.name)
        path.mkdir(parents=True, exist_ok=True)
        return str(path)

    # ------------------------------------------------------------------ projects & agents

    def create_project(self, name: str, *, repo_url: str | None = None, root_path: str | None = None) -> Project:
        cleaned = _valid_label("project", name)
        if self.store.get_project_by_name(cleaned) is not None:
            raise IdempotencyConflictError(f"a project named {cleaned!r} already exists")
        return self.store.create_project(cleaned, repo_url=repo_url, root_path=root_path)

    def add_remote(self, spec: PeerAgentIn) -> Agent:
        project = self.resolve_project(spec.project)
        peers.lookup(self.peer_home, spec.peer)
        name = spec.name.strip()
        if not name or not spec.agent.strip() or not spec.remote_project.strip():
            raise ValueError("Supply both agent names and the remote project.")
        with self.store.atomic() as db:
            if self.store.get_agent_by_name(name):
                raise IdempotencyConflictError("That local agent name is already in use.")
            agent = self.store.create_agent(name, "remote", role=f"{spec.agent} on {spec.peer} ({spec.remote_project})")
            db.execute("INSERT INTO remote_agents VALUES (?,?,?,?,?)",
                       (agent.id, project.id, spec.peer, spec.agent, spec.remote_project))
            self.store.get_or_create_durable_session(agent.id, project.id)
        return agent

    def upsert_agents(self, project_ref: str, specs: list[AgentSpec]) -> tuple[Project, list[Agent]]:
        """Create or update agents, resolve ``parent_name`` in a second pass, ensure durable sessions."""
        project = self.resolve_project(project_ref)
        prepared: list[tuple[AgentSpec, str, str | None]] = []
        for spec in specs:
            _valid_label("agent", spec.name)
            provider = canonical_provider(spec.provider)
            if provider not in self.adapters:
                raise ValueError(f"unsupported provider {spec.provider!r}; known: {sorted(self.adapters)}")
            efforts = self.adapters[provider].capabilities.reasoning_efforts
            if spec.reasoning_effort is not None and spec.reasoning_effort not in efforts:
                raise ValueError(f"unsupported reasoning effort for {provider}: {spec.reasoning_effort!r}")
            account = sanitize_account_label(spec.account_ref) if spec.account_ref is not None else None
            if "account_ref" in spec.model_fields_set:
                native_profile(self.store, provider, account)
            prepared.append((spec, provider, account))

        # A later binding conflict must not leave a partially reconfigured team.
        with self.store.atomic():
            return self._save_agents(project, prepared)

    def _save_agents(
        self, project: Project, prepared: list[tuple[AgentSpec, str, str | None]],
    ) -> tuple[Project, list[Agent]]:
        agents: dict[str, Agent] = {}
        for spec, provider, account in prepared:
            name = spec.name.strip()
            existing = self.store.get_agent_by_name(name)
            if existing is None:
                if name.casefold() in ("user", "operator", "hivelet"):
                    raise ValueError(f"{name!r} is reserved for the operator and Hivelet.")
                agent = self.store.create_agent(
                    name,
                    provider,
                    model=spec.model,
                    reasoning_effort=spec.reasoning_effort,
                    account_ref=account,
                    role=spec.role,
                    parent_agent_id=spec.parent_agent_id,
                )
            else:
                if self.store.is_removed(existing.id):
                    raise SessionStateError(
                        f"{existing.name} was removed by the operator. Choose a different agent name."
                    )
                agent = self._update_agent(existing, spec, provider, account)
            agents[name.casefold()] = agent

        for spec, _, _ in prepared:
            parent_name = spec.parent_name or spec.parent_agent_name
            if not parent_name:
                continue
            child = agents[spec.name.strip().casefold()]
            parent = agents.get(parent_name.strip().casefold()) or self.store.get_agent_by_name(parent_name)
            if parent is None:
                raise ValueError(f"parent agent {parent_name!r} for {child.name!r} does not exist")
            if parent.id == child.id:
                raise ValueError(f"agent {child.name!r} cannot be its own parent")
            agents[child.name.casefold()] = self._set_parent(child, parent.id)

        for agent in agents.values():
            self.store.get_or_create_durable_session(agent.id, project.id)
        return project, list(agents.values())

    def _update_agent(self, agent: Agent, spec: AgentSpec, provider: str, account: str | None) -> Agent:
        if agent.provider == "remote":
            raise ValueError("Choose a different name. This agent belongs to another deck.")
        given = spec.model_fields_set
        values = {
            "provider": provider,
            "model": spec.model if "model" in given else agent.model,
            "reasoning_effort": spec.reasoning_effort if "reasoning_effort" in given else agent.reasoning_effort,
            "account_ref": account if "account_ref" in given else agent.account_ref,
            "role": spec.role if "role" in given else agent.role,
            "parent_agent_id": spec.parent_agent_id if "parent_agent_id" in given else agent.parent_agent_id,
        }
        with self.store.atomic() as c:
            current = self.store.get_agent(agent.id)
            if (current.account_ref not in (None, "default") and account is None
                    and ("account_ref" in given or provider != canonical_provider(current.provider))):
                raise ValueError("Choose a profile or explicitly select default to clear a named profile.")
            changed = (provider != canonical_provider(current.provider)
                       or (values["account_ref"] or "default") != (current.account_ref or "default"))
            if changed and c.execute(
                "SELECT 1 FROM sessions s LEFT JOIN turns t ON s.id=t.session_id WHERE s.agent_id=? AND "
                "(s.provider_session_ref IS NOT NULL OR t.state IN ('queued','running') OR t.started_at IS NOT NULL)"
                " LIMIT 1", (agent.id,),
            ).fetchone():
                raise IdempotencyConflictError("Provider or account already in use. Create a new agent instead.")
            c.execute(
                "UPDATE agents SET provider = ?, model = ?, reasoning_effort = ?, account_ref = ?, role = ?,"
                " parent_agent_id = ? WHERE id = ?",
                (*values.values(), agent.id),
            )
        return self.store.get_agent(agent.id)

    def _set_parent(self, agent: Agent, parent_id: str) -> Agent:
        with self.store.atomic() as c:
            c.execute("UPDATE agents SET parent_agent_id = ? WHERE id = ?", (parent_id, agent.id))
        return self.store.get_agent(agent.id)

    # ------------------------------------------------------------------ messaging

    def send_message(
        self,
        agent_ref: str,
        body: str,
        *,
        project_id: str | None = None,
        sender: str = "user",
        idempotency_key: str | None = None,
        steering_mode: str = "queued_next_turn",
        model_override: str | None = None,
        reasoning_effort: str | None = None,
        is_dm: bool = True,
        channel: str = "ui",
        intent: str = "task",
        thread_ref: str | None = None,
        issue_number: int | None = None,
        issue_again: bool = False,
        dispatch: bool = True,
        wait: bool = False,
        wait_timeout: float = 600.0,
    ) -> dict[str, Any]:
        """Enqueue ``body`` for exactly the named agent and (optionally) run it as the next turn."""
        if not body.strip():
            raise ValueError("message body must be non-empty")
        if issue_again and issue_number is None:
            raise ValueError("issue_again requires issue_number")
        if issue_number is not None and issue_number < 1:
            raise ValueError("issue_number must be a positive integer")
        agent = self.resolve_agent(agent_ref)
        if self.store.is_removed(agent.id):
            raise SessionStateError(f"{agent.name} was removed by the operator and no longer receives messages.")
        if channel in ("agent", "peer") and (not project_id or not idempotency_key):
            raise ValueError("Agent handoffs require an explicit project and an idempotency key")
        project = self._project_for(agent, project_id)
        if agent.provider == "remote":
            if channel == "peer":
                raise ValueError("A peer message must target a local agent on the receiving deck.")
            if model_override is not None or reasoning_effort is not None:
                raise ValueError("Configure models and reasoning effort on the receiving deck.")
            if not self.store.get_default_session(agent.id, project.id):
                raise ValueError("The remote agent must belong to this project.")
        if channel == "agent":
            source = self.resolve_agent(sender)
            if source.provider == "remote":
                raise ValueError("Remote senders must use the peer channel.")
            if self.store.is_removed(source.id):
                raise SessionStateError(f"{source.name} was removed by the operator and cannot hand off work.")
            if any(self.store.get_default_session(a.id, project.id) is None for a in (source, agent)):
                raise ValueError("Both agents must already belong to the handoff project")
            if source.id == agent.id:
                raise ValueError("An agent cannot send mail to itself.")
            sender = source.name
        if channel in ("agent", "peer"):
            if not self.store.get_default_session(agent.id, project.id):
                raise ValueError("The recipient must belong to this project.")
            if intent != "report" and self.store.get_message_by_key(idempotency_key) is None:
                self.mail.check_rate(project)
                limited = self.usage.blocked(project.id, canonical_provider(agent.provider), agent.account_ref)
                if limited and not self.mail.is_live(self.store.get_default_session(agent.id, project.id).id):
                    raise SessionStateError(f"{limited} Give this to a teammate on another provider, or send a report.")
        envelope = Envelope(
            project_id=project.id,
            sender=sender,
            recipient=agent.name,
            idempotency_key=idempotency_key or None,
            channel=channel,
            intent=intent,
            thread_ref=thread_ref,
            is_dm=is_dm,
            model=model_override,
            reasoning_effort=reasoning_effort,
        )
        with self.store.atomic():
            is_replay = bool(idempotency_key and self.store.get_message_by_key(idempotency_key) is not None)
            if issue_number is not None and not is_replay:
                self.issues.check_available(project.id, issue_number, again=issue_again)
            enq = self.router.send(envelope, body)
            if channel == "agent" and intent != "report" and not enq.deduplicated:
                handoffs.sent(self.store, source.id, enq.message)
            if issue_number is not None and not enq.deduplicated:
                self.issues.record_link(project.id, issue_number, agent.id, enq.message.id)
        message, session, turn = enq.message, enq.session, enq.turn
        if enq.deduplicated:
            # Only an explicit handoff retry can wake its own unsent queue head.
            # Never interrupt an active turn, bypass earlier work or reopen an old binding.
            if not (dispatch and channel in ("agent", "peer") and turn and turn.state is TurnState.QUEUED
                    and session.is_default and session.state in (SessionState.IDLE, SessionState.ACTIVE)
                    and self.router.queued_for(session.id)[:1] == [message]):
                return self._send_payload(
                    message.id, session.id, deduplicated=True, dispatched=False, steering_mode=None,
                )
            steering_mode = "queued_next_turn"
        if session.state is SessionState.STOPPED or not dispatch or turn is None:
            return self._send_payload(message.id, session.id, deduplicated=False, dispatched=False, steering_mode=None)

        dispatched, mode = self._dispatch(agent, session, message, turn, steering_mode)
        if dispatched and wait:
            self.wait_for_turn(turn.id, timeout=wait_timeout)
        return self._send_payload(
            message.id, session.id, deduplicated=enq.deduplicated, dispatched=dispatched, steering_mode=mode,
        )

    def _send_payload(
        self, message_id: str, session_id: str, *, deduplicated: bool, dispatched: bool, steering_mode: str | None
    ) -> dict[str, Any]:
        message = self.store.get_message(message_id)
        turn = self.store.get_turn_for_message(message_id)
        reply = self.store.get_message_by_key(f"reply:{message_id}")
        return {
            "message": self.message_dict(message, turn=turn, reply=reply),
            "session": self.store.get_session(session_id).model_dump(mode="json"),
            "turn": turn.model_dump(mode="json") if turn else None,
            "reply": reply.model_dump(mode="json") if reply else None,
            "deduplicated": deduplicated,
            "dispatched": dispatched,
            "steering_mode": steering_mode,
        }

    def _dispatch(
        self, agent: Agent, session: Session, message: Message, turn: Turn, steering_mode: str | None,
        *, wake: bool = False,
    ) -> tuple[bool, str | None]:
        if self._recovering:
            return False, None  # startup drains the durable queues after all outcomes are reconciled
        if message.intent == "report" and not wake and agent.provider != "remote":
            return False, None  # the mail sweep decides when a report is worth a turn
        if self.mail.is_live(session.id):
            return False, "queued_next_turn"  # `hivelet listen` or `inbox` hands it over
        if self.mail.deferred(message.id):
            return False, None
        provider = canonical_provider(agent.provider)
        adapter = self.remote if provider == "remote" else self.adapters.get(provider)
        if adapter is None:
            self._fail_turn(message.id, turn.id, f"no adapter registered for provider {agent.provider!r}")
            return False, None
        cwd = (str(self.peer_home) if provider == "remote"
               else self.workspace_for(self.store.get_project(session.project_id)))
        if self.usage.blocked(session.project_id, provider, agent.account_ref):
            self.usage.held.add(session.id)
            return False, None  # stays queued until the window resets or the limit changes
        model = turn.model if turn.model is not None else agent.model
        effort = turn.reasoning_effort if turn.reasoning_effort is not None else agent.reasoning_effort
        if self.continuation.blocked((provider, agent.account_ref or "default"), turn, model, effort):
            self.continuation.notify()
            return False, None
        with self._lock:
            if session.id in self._terminals:
                return False, "queued_next_turn"
            if self._closing:
                return False, None
            if turn.id in self._inflight:
                return False, self._inflight[turn.id].steering_mode
            if self.store.get_turn(turn.id).state is not TurnState.QUEUED:
                return False, None
            busy = any(d.session_id == session.id for d in self._inflight.values())
            interrupt = (
                busy
                and steering_mode == "interrupt_and_resume"
                and adapter.capabilities.supports_mid_turn_interrupt_steer
            )
            mode = ("interrupt_and_resume" if interrupt else "queued_next_turn") if busy else None
            dispatch = _Dispatch(
                agent_id=agent.id,
                provider=provider,
                account_label=agent.account_ref or "default",
                session_id=session.id,
                message_id=message.id,
                turn_id=turn.id,
                steering_mode=mode,
            )
            self._inflight[turn.id] = dispatch
        in_root = self.in_edit_root(cwd)
        # Receipts count too, so an agent woken by an answer can act on it with the permissions it already had.
        edit_channels = ("ui", "agent", "peer", "cli", "notice")
        project = self.store.get_project(session.project_id)
        request = TurnRequest(
            agent_id=agent.id,
            session_id=session.id,
            turn_id=turn.id,
            cwd=cwd,
            message=message.body,  # verbatim
            provider_session_id=session.id if provider == "remote" else session.provider_session_ref,
            model=model,
            reasoning_effort=effort,
            workspace_edits=in_root and provider in ("claude", "codex") and message.channel in edit_channels,
            full_access=self.full_access and in_root and message.channel in edit_channels,
            mail_hook=self.mail.hook_url(agent, project),
            mail_hook_dir=self.mail.hook_dir(session.id),
            mail_mcp=self.mail.mcp_settings(agent, project),
        )
        request = self.continuation.request(request, message.id)
        dispatch.adapter, dispatch.request = adapter, request
        try:
            if interrupt:
                future = self.coordinator.steer(adapter, request, interrupt=True)
            else:
                future = self.coordinator.submit(adapter, request)
        except Exception as exc:
            with self._lock:
                self._inflight.pop(turn.id, None)
            self._fail_turn(message.id, turn.id, f"{type(exc).__name__}: {exc}")
            dispatch.done.set()
            return False, None
        dispatch.steering_mode = future.steering_mode
        future.add_done_callback(lambda f, d=dispatch: self._on_turn_done(d, f))
        return True, dispatch.steering_mode

    def _dispatch_queued(self, session: Session) -> int:
        """Submit a live session's queued turns in order (after resume or restart)."""
        count = 0
        for message in self.router.queued_for(session.id):
            turn = self.store.get_turn_for_message(message.id)
            if turn is None or turn.state is not TurnState.QUEUED or message.recipient_agent_id is None:
                continue
            with self._lock:
                if turn.id in self._inflight:
                    continue
            agent = self.store.get_agent(message.recipient_agent_id)
            dispatched, _ = self._dispatch(
                agent, self.store.get_session(session.id), message, turn, None,
                wake=bool(self.continuation.wait(turn.id)),
            )
            count += int(dispatched)
        return count

    def wait_for_turn(self, turn_id: str, timeout: float | None = None) -> bool:
        with self._lock:
            d = self._inflight.get(turn_id)
        return True if d is None else d.done.wait(timeout)

    def wait_idle(self, timeout: float = 60.0) -> bool:
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                pending = list(self._inflight.values())
            if not pending:
                return True
            for d in pending:
                if not d.done.wait(max(0.0, deadline - time.monotonic())):
                    return False

    def active_turn_count(self) -> int:
        with self._lock:
            return len(self._inflight)

    # ------------------------------------------------------------------ coordinator hooks

    def _before_launch(self, session_id: str, turn_id: str) -> None:
        if self._closing:
            raise TurnHeldError("Hivelet is shutting down; the turn stays queued")
        session = self.store.get_session(session_id)
        if not session.is_default or session.state not in (SessionState.ACTIVE, SessionState.IDLE):
            raise TurnHeldError(f"session {session_id} is {session.state}; the turn waits for an explicit resume")
        if self.store.get_turn(turn_id).state is not TurnState.QUEUED:
            raise TurnHeldError(f"turn {turn_id} is no longer queued")
        if self.mail.is_live(session_id):
            raise TurnHeldError("This session is open in the operator's own CLI, which reads the mail itself.")
        agent = self.store.get_agent(session.agent_id)
        limited = self.usage.blocked(session.project_id, canonical_provider(agent.provider), agent.account_ref)
        if limited:
            self.usage.held.add(session_id)
            raise TurnHeldError(limited)
        if agent.provider != "remote" and session.provider_session_ref is None and any(
            turn.started_at is not None for turn in self.store.list_turns(session_id=session_id)
        ):
            raise SessionIdentityError("No confirmed provider session ID after a prior launch. Reset explicitly.")
        turn = self.store.get_turn(turn_id)
        key = canonical_provider(agent.provider), agent.account_ref or "default"
        with self._lock:
            dispatch = self._inflight.get(turn_id)
        if not self.continuation.claim(turn, key, dispatch.request if dispatch else None):
            raise TurnHeldError("This launch is held, already claimed or no longer queued.")

    def _after_launch(
        self, agent_id: str, session_id: str, turn_id: str, command: list[str], cwd: str, pid: int
    ) -> None:
        with self._lock:
            dispatch = self._inflight[turn_id]
        proc = self.store.register_process(agent_id, session_id=session_id, pid=pid, command=command, cwd=cwd)
        with self._lock:
            self._process_records[turn_id] = proc.id
        try:
            self.router.deliver(dispatch.message_id, process_id=proc.id)
        except (SessionStateError, InvalidTransitionError) as exc:
            raise TurnHeldError(str(exc)) from exc

    def _on_turn_done(self, dispatch: _Dispatch, future: Future[TurnResult]) -> None:
        try:
            self.swarm.finish(dispatch.turn_id)
            self._settle(dispatch, future)
            self.continuation.notify()
        except Exception as exc:  # bookkeeping must never kill the coordinator's worker thread
            dispatch.error = f"{type(exc).__name__}: {exc}"
            log.exception("failed to settle turn %s", dispatch.turn_id)
            if self.store.get_turn(dispatch.turn_id).state is TurnState.RUNNING:
                self._fail_turn(dispatch.message_id, dispatch.turn_id, dispatch.error)
                self._reader_stopped(dispatch, dispatch.error)
        finally:
            with self._lock:
                self._inflight.pop(dispatch.turn_id, None)
            dispatch.done.set()

    def _settle(self, dispatch: _Dispatch, future: Future[TurnResult]) -> None:
        with self._lock:
            proc_id = self._process_records.pop(dispatch.turn_id, None)
        exc = future.exception()
        if self._closing and dispatch.provider == "remote" and (exc or not future.result().succeeded):
            if proc_id:
                self._end_process(proc_id, ProcessState.KILLED, None)
            return  # Leave the client turn for startup recovery.
        if exc is not None:
            if proc_id:
                self._end_process(proc_id, ProcessState.KILLED, None)
            if isinstance(exc, TurnHeldError) and self.store.get_turn(dispatch.turn_id).started_at is None:
                dispatch.held = True
                return
            dispatch.error = f"{type(exc).__name__}: {exc}"
            self._fail_turn(dispatch.message_id, dispatch.turn_id, dispatch.error)
            self._reader_stopped(dispatch, dispatch.error)
            return

        result = future.result()
        dispatch.result = result
        limited = False
        if not result.succeeded and not result.interrupted:
            limited, held = self.continuation.exhausted(dispatch, result, proc_id)
            if held:
                return
        if proc_id:
            state = ProcessState.KILLED if result.interrupted else ProcessState.EXITED
            self._end_process(proc_id, state, result.returncode)
        if result.succeeded:
            with self.store.atomic():
                if self.store.get_turn(dispatch.turn_id).state is not TurnState.RUNNING:
                    return
                if result.provider_session_id and dispatch.provider != "remote":
                    session = self.store.get_session(dispatch.session_id)
                    if session.provider_session_ref != result.provider_session_id:
                        self.store.set_provider_session_ref(session.id, result.provider_session_id)
                message = self.store.get_message(dispatch.message_id)
                no_reply = message.intent == "report" and (dispatch.provider == "remote" or message.channel == "peer")
                answered, _ = self.router.answer(message.id, reply_body=None if no_reply else result.response)
                self._queue_outcome(answered, "answered")
            self._deliver_outcome(dispatch.message_id)
            self.mail.host_finished(dispatch.turn_id, result.response)
        elif result.interrupted:
            why = (
                "interrupted: Hivelet shut down mid-turn; the session is unchanged"
                if self._closing
                else "interrupted by interrupt_and_resume steering; the session is unchanged"
            )
            self._interrupt_turn(dispatch.message_id, dispatch.turn_id, why)
            self._reader_stopped(dispatch, why)
        else:
            detail = redact_sensitive_text((result.stderr or result.response or "").strip(), max_length=400)
            label = "provider reported an error" if result.provider_error else "provider exited"
            login = dispatch.adapter.logged_out_command(result)
            bad_model = dispatch.adapter.invalid_model(result, dispatch.request.model)
            if login:
                profile = ("" if dispatch.account_label == "default"
                           else f" for profile {dispatch.account_label} (see docs/profiles.md)")
                error = (f"{dispatch.provider.capitalize()} is not logged in. "
                         f"Run `{login}` in a terminal{profile}, then send the message again.")
            elif bad_model:
                agent_name = self.store.get_agent(dispatch.agent_id).name
                error = (f"{dispatch.provider.capitalize()} rejected model {dispatch.request.model!r}. "
                         f"Update it (for example `hivelet add {agent_name} --provider {dispatch.provider} "
                         "--model ...`) and send the message again.")
            elif result.returncode & 0xFFFFFFFF == 0xC0000005:
                error = f"{dispatch.provider} CLI crashed (Windows access violation 0xC0000005). Check the CLI version."
            else:
                error = f"{label} (code {result.returncode})" + (f": {detail}" if detail else "")
            dispatch.error = error
            self._fail_turn(dispatch.message_id, dispatch.turn_id, error, "quota_exhausted" if limited else "failed")
            if login or (bad_model and dispatch.request.provider_session_id is None):
                # Like a rejected spawn: no conversation began, so the next message may start one.
                with self.store.atomic() as db:
                    db.execute("UPDATE turns SET started_at=NULL WHERE id=?", (dispatch.turn_id,))
            self._reader_stopped(dispatch, error)

    def _reader_stopped(self, dispatch: _Dispatch, error: str) -> None:
        """The turn ended without a result: repeat its guide later and release mail it had read."""
        if dispatch.guided:
            self.mail.forget_guide(dispatch.session_id)
        if not self._closing:
            self.mail.host_finished(dispatch.turn_id, None, error)

    def _end_process(self, proc_id: str, state: ProcessState, exit_code: int | None) -> None:
        if self.store.get_process(proc_id).state is ProcessState.RUNNING:
            self.store.end_process(proc_id, state=state, exit_code=exit_code)

    def _fail_turn(self, message_id: str, turn_id: str, error: str, reason: str = "failed") -> None:
        """Fail one turn + message. Never rotates, resets or stops the session."""
        with self.store.atomic():
            if self.store.get_turn(turn_id).state in (TurnState.QUEUED, TurnState.RUNNING):
                if reason != "cancelled" and self.mail.redeliver(turn_id, error):
                    return
                self._queue_outcome(self.router.fail(message_id, error=error), reason)
            else:
                return
        if not self._closing:
            self._deliver_outcome(message_id)

    def _interrupt_turn(self, message_id: str, turn_id: str, why: str) -> None:
        with self.store.atomic():
            if self.store.get_turn(turn_id).state not in (TurnState.QUEUED, TurnState.RUNNING):
                return  # an explicit stop/reset already closed it out
            if self.mail.redeliver(turn_id, why):
                return
            self.store.finish_turn(turn_id, TurnState.INTERRUPTED, error=why)
            if self.store.get_message(message_id).delivery_state in (DeliveryState.QUEUED, DeliveryState.DELIVERED):
                failed = self.store.transition_message(message_id, DeliveryState.FAILED, error=why)
                self._queue_outcome(failed, "cancelled")
        if not self._closing:
            self._deliver_outcome(message_id)

    # ------------------------------------------------------------------ explicit session lifecycle

    def session_action(
        self, agent_ref: str, action: str, *, project_id: str | None = None, reason: str | None = None,
        expected_session_id: str | None = None,
    ) -> dict[str, Any]:
        if action not in SESSION_ACTIONS:
            raise ValueError(f"action must be one of {SESSION_ACTIONS}")
        agent = self.resolve_agent(agent_ref)
        if self.store.is_removed(agent.id):
            raise SessionStateError(f"{agent.name} was removed by the operator.")
        project = self._project_for(agent, project_id)
        if expected_session_id is None:
            session = self.store.get_or_create_durable_session(agent.id, project.id)
        else:
            session = self.store.get_default_session(agent.id, project.id)
            if session is None or session.id != expected_session_id:
                raise SessionStateError("The session changed. Refresh before changing it.")
        with self._lock:
            if session.id in self._terminals:
                raise SessionStateError("Exit the interactive CLI before changing this session.")
        stopped_process = False
        redispatched = 0
        if action == "stop":
            result = self.store.stop_session(session.id, reason=reason or "explicit stop")
            stopped_process = self._stop_process(agent.id, session.id)
        elif action == "reset":
            with self.store.atomic():
                if not self.store.get_session(session.id).is_default:
                    raise SessionStateError("The session changed. Refresh before resetting it.")
                result = self.store.reset_session(session.id, reason=reason or "explicit reset")
            stopped_process = self._stop_process(agent.id, session.id)
        elif action == "new":
            result = self.store.create_new_session(agent.id, project.id, reason=reason or "explicit new session")
        else:
            with self.store.atomic():
                current = self.store.get_session(session.id)
                if agent.provider != "remote" and needs_reset(current, self.store.list_turns(session_id=current.id)):
                    raise SessionStateError("No confirmed provider session. Reset explicitly before resuming work.")
                result = self.store.resume_session(session.id)
            redispatched = self._dispatch_queued(result)
        self._deliver_outcomes()
        return {
            "session": self.store.get_session(result.id).model_dump(mode="json"),
            "previous_session_id": session.id if result.id != session.id else None,
            "stopped_process": stopped_process,
            "redispatched": redispatched,
        }

    def remove_agent(self, project_ref: str, agent_ref: str, *, reason: str | None = None) -> dict[str, Any]:
        """Operator removal: stop the agent's sessions, hide it and tell the project orchestrator once."""
        project = self.resolve_project(project_ref)
        agent = self.resolve_agent(agent_ref)
        if self.store.is_removed(agent.id):
            raise NotFoundError(f"{agent.name} was already removed")
        if self.store.get_default_session(agent.id, project.id) is None:
            raise ValueError(f"{agent.name} is not a member of {project.name}")
        lead = self.swarm.leader(project.id)
        # Removal is global, so an agent leading any project must be replaced there first.
        if self.store._one("SELECT 1 FROM orchestration WHERE agent_id = ?", (agent.id,)):
            raise SessionStateError("Choose a different project orchestrator before removing this one.")
        sessions = [
            s for s in self.store.list_sessions(agent_id=agent.id)
            if s.state in (SessionState.IDLE, SessionState.ACTIVE)
        ]
        with self._lock:
            if any(s.id in self._terminals for s in sessions):
                raise SessionStateError("Exit the interactive CLI before removing this agent.")
        if any(t.state is TurnState.RUNNING for s in sessions for t in self.store.list_turns(session_id=s.id)):
            raise SessionStateError(f"{agent.name} is running a turn. Stop it first, then remove it.")
        note = (reason or "").strip()
        for session in self.store.list_sessions(agent_id=agent.id):
            # Queued work would otherwise wait forever for a resume that removal forbids.
            for queued in self.store.list_turns(session_id=session.id):
                if queued.state is TurnState.QUEUED and queued.message_id:
                    self._fail_turn(queued.message_id, queued.id, f"{agent.name} was removed by the operator",
                                    "cancelled")
        for session in sessions:
            self.store.stop_session(session.id, reason=f"Removed by operator{': ' + note if note else ''}")
            self._stop_process(agent.id, session.id)
        self.store.remove_agent(agent.id)
        notice_id = None
        if lead:
            body = (
                f"The operator removed agent {agent.name} ({agent.provider}"
                f"{', ' + agent.model if agent.model else ''}) from project {project.name}. "
                "Its sessions are stopped and it no longer receives messages."
                + (f" Operator reason: {note}" if note else "")
                + " Acknowledge in one line. Do not recreate it unless the operator asks."
            )
            notice = self.send_message(
                lead.id, body, project_id=project.id, sender="Hivelet", channel="notice",
                idempotency_key=f"removed:{agent.id}", is_dm=False,
            )
            notice_id = notice["message"]["id"]
        return {"removed": agent.id, "name": agent.name, "notice_id": notice_id}

    def _stop_process(self, agent_id: str, session_id: str) -> bool:
        try:
            return self.process_manager.stop(agent_id, session_id)
        except Exception:
            log.exception("failed to stop process for session %s", session_id)
            return False

    # ------------------------------------------------------------------ attach

    def open_terminal(self, session_id: str) -> Terminal:
        with self._lock:
            if self._closing or not self.edit_root:
                raise ValueError("Interactive terminals are disabled.")
            terminal = self._terminals.get(session_id)
            if terminal:
                if terminal.attached or terminal.done.is_set():
                    raise ValueError("The CLI is attached in another tab or exiting.")
                terminal.attached = True
                return terminal
            try:
                session = self.store.get_session(session_id)
            except NotFoundError:
                raise ValueError("Session unavailable.") from None
            current = self.store.get_default_session(session.agent_id, session.project_id)
            if not current or current.id != session_id or not session.provider_session_ref:
                raise ValueError("Send a managed turn first to establish the current session.")
            if self.mail.is_live(session_id):
                raise ValueError("This session is already open in your own CLI.")
            plan = build_attach_plan(
                self.store, session_id, adapters=self.adapters, process_manager=self.process_manager,
            )
            self._grant_interactive(plan)
            if not plan["supported"] or not self.in_edit_root(plan["cwd"]):
                raise ValueError("CLI unavailable for this project root.")
            if plan["active_turn_running"] or any(d.session_id == session_id for d in self._inflight.values()):
                raise ValueError("Wait for the current managed turn to finish before attaching.")

            def finished():
                with self._lock:
                    self._terminals.pop(session_id, None)
                # Launch takes the coordinator lock before the runtime lock.
                if not self._closing:
                    latest = self.store.get_session(session_id)
                    if latest.state in (SessionState.IDLE, SessionState.ACTIVE):
                        self._dispatch_queued(latest)

            native = plan.get("_plan")
            named = native if native and native.profile else None
            agent, project = self.store.get_agent(session.agent_id), self.store.get_project(session.project_id)
            env = self.mail.environment(agent, project, named.profile.environment() if named else None)
            adapter = self.adapters[canonical_provider(agent.provider)]
            hooks = adapter.mail_hook_settings(self.mail.hook_url(agent, project), self.mail.hook_dir(session_id))
            command = [*(named.command if named else plan["command"]), *hooks, *self.mail.mcp_settings(agent, project)]
            terminal = Terminal(command, plan["cwd"], finished, **({"env": env} if env else {}))
            self._terminals[session_id] = terminal
            terminal.start()
            return terminal

    def _grant_interactive(self, plan: dict[str, Any]) -> None:
        """Give an interactive session the same operator-chosen full access as managed turns."""
        if not (self.full_access and plan["supported"] and self.in_edit_root(plan["cwd"])):
            return
        flags = list(self.adapters[canonical_provider(plan["provider"])].interactive_full_access)
        native = plan.get("_plan")
        if native:
            command = [*native.command, *flags]
            printable = native.command_str if native.profile else subprocess.list2cmdline(command)
            plan["_plan"] = replace(native, command=command, command_str=printable)
            if native.profile:
                return  # keep the profile-aware command that build_attach_plan exposed
        plan["command"] = [*plan["command"], *flags]
        plan["command_str"] = subprocess.list2cmdline(plan["command"])

    def attach(self, agent_ref: str, *, project_id: str | None = None, launch: bool = False) -> dict[str, Any]:
        agent = self.resolve_agent(agent_ref)
        resolved_project = self.resolve_project(project_id).id if project_id else None
        plan = build_attach_plan(
            self.store,
            agent.id,
            project_id=resolved_project,
            adapters=self.adapters,
            process_manager=self.process_manager,
        )
        self._grant_interactive(plan)
        if plan["session_id"] in self._terminals:
            plan.update(active_turn_running=True, note="Reattach to the existing dashboard CLI.")
        elif plan["session_id"] and self.mail.is_live(plan["session_id"]):
            plan.update(active_turn_running=True, note="This session is already open in your own CLI.")
        if (
            launch
            and plan.get("supported")
            and plan.get("provider_session_ref")
            and not plan.get("active_turn_running")
        ):
            plan = _launch_attach(plan)
        plan.pop("_plan", None)
        plan["attach_command"] = self.attach_command(agent, plan.get("project_id") or resolved_project)
        return plan

    def attach_command(self, agent: Agent, project_id: str | None) -> str:
        """The exact `hivelet attach` line for this server, including a non-default database."""
        parts = ["hivelet", "attach", agent.name]
        if project_id:
            parts += ["--project", self.store.get_project(project_id).name]
        db = Path(self.store.path).resolve()
        if db != default_db_path().resolve():
            parts += ["--db", str(db)]
        return subprocess.list2cmdline(parts)

    # ------------------------------------------------------------------ read models

    def message_dict(
        self, message: Message, *, turn: Turn | None = None, reply: Message | None = None
    ) -> dict[str, Any]:
        data = message.model_dump(mode="json")
        data["agent_name"] = message.recipient
        data["turn_id"] = turn.id if turn else None
        data["turn_state"] = turn.state.value if turn else None
        data["turn_error"] = turn.error if turn else None
        data["reply_id"] = reply.id if reply else None
        data["reply_body"] = reply.body if reply else None
        data["reply_created_at"] = reply.created_at.isoformat() if reply else None
        return data

    def list_messages(
        self,
        *,
        project_id: str | None = None,
        agent_ref: str | None = None,
        provider: str | None = None,
        limit: int = 100,
        include_replies: bool = False,
    ) -> list[dict[str, Any]]:
        participant = self.resolve_agent(agent_ref).name if agent_ref else None
        project = self.resolve_project(project_id).id if project_id else None
        prov = canonical_provider(provider) if provider else None
        messages = self.store.list_messages(project_id=project, participant=participant, provider=prov)
        if not include_replies:
            messages = [m for m in messages if m.in_reply_to is None]
        messages = messages[-limit:] if limit > 0 else messages
        out = []
        for m in messages:
            reply = self.store.get_message_by_key(f"reply:{m.id}")
            out.append(self.message_dict(m, turn=self.store.get_turn_for_message(m.id), reply=reply))
        return out

    def project_dict(self, project: Project) -> dict[str, Any]:
        data = project.model_dump(mode="json")
        lead = self.swarm.leader(project.id)
        data["orchestrator"] = lead.id if lead else None
        data["agent_count"] = len(self.store.list_agents(project_id=project.id))
        data["permissions"] = permissions(self, project)
        data["usage"] = self.usage.summary(project.id)
        return data

    def agent_dict(self, agent: Agent, *, project_id: str | None = None) -> dict[str, Any]:
        if project_id:
            session = self.store.get_default_session(agent.id, project_id)
        else:
            session = self._latest_default_session(agent.id)
        try:
            provider = canonical_provider(agent.provider)
        except ValueError:
            provider = agent.provider
        data = agent.model_dump(mode="json")
        # Only orchestrator-created replacements have a known creator: the lead recorded as parent.
        origin = self.store._one(
            "SELECT p.name FROM replacements r JOIN agents a ON a.id = r.agent_id"
            " JOIN agents p ON p.id = a.parent_agent_id WHERE r.agent_id = ?", (agent.id,),
        )
        peer = provider == "remote" and self.store._one("SELECT peer FROM remote_agents WHERE agent_id=?", (agent.id,))
        lead_project = session.project_id if session else project_id
        lead = self.swarm.leader(lead_project) if lead_project else None
        data.update(
            created_by=origin["name"] if origin else None,
            is_orchestrator=bool(lead and lead.id == agent.id),
            last_model=None,
            last_effort=None,
            character=self.swarm.character(agent),
            provider=provider,
            account_label=None if provider == "remote" else agent.account_ref or "default",
            peer=peer["peer"] if peer else None,
            project_id=session.project_id if session else project_id,
            session_id=session.id if session else None,
            session_state=session.state.value if session else None,
            provider_session_ref=session.provider_session_ref if session else None,
            has_provider_session=bool(session and session.provider_session_ref),
            needs_reset=False,
            turn_count=0,
            hold=self.continuation.info(session.id) if session else None,
            queued_count=0,
            live=False,
            listening=False,
            last_error=None,
            active_turn_id=None,
            active_pid=None,
            status="idle",
            current_task="",
            capabilities=capabilities_dict(self.remote if provider == "remote" else self.adapters.get(provider),
                                           installed=self.installed.get(provider)),
        )
        if session is None:
            return data
        if provider != "remote":
            data["attach_command"] = self.attach_command(agent, session.project_id)
        data["live"] = self.mail.is_live(session.id)
        data["listening"] = self.mail.listening(session.id)

        with self._lock:
            terminal = self._terminals.get(session.id)
            if terminal:
                data["terminal"] = "attached" if terminal.attached else "detached"
                data["active_pid"] = terminal.pty.pid
        turns = self.store.list_turns(session_id=session.id)
        data["turn_count"] = len(turns)
        data["queued_count"] = sum(t.state is TurnState.QUEUED for t in turns)
        data["needs_reset"] = provider != "remote" and not data["live"] and needs_reset(session, turns)
        running = next((t for t in reversed(turns) if t.state is TurnState.RUNNING), None)
        queued = next((t for t in turns if t.state is TurnState.QUEUED), None)
        latest = turns[-1] if turns else None
        if latest is not None:
            # Explicit per-turn settings only. None means the provider's own default, never a guess.
            data["last_model"] = latest.model
            data["last_effort"] = latest.reasoning_effort
        status = self.process_manager.status(agent.id, session.id)
        if running:
            data["active_turn_id"] = running.id
        if status is not None:
            data["active_pid"] = status.pid

        if session.state in (SessionState.STOPPED, SessionState.RESET):
            data["status"] = "stopped"
        elif running or status is not None or terminal:
            data["status"] = "active"
        elif latest is not None and latest.state is TurnState.FAILED:
            data["status"] = "failed"
        if latest and latest.state in (TurnState.FAILED, TurnState.INTERRUPTED) and latest.error:
            data["last_error"] = redact_sensitive_text(latest.error)
        lost = self.store._one(
            "SELECT r.error FROM redeliveries r JOIN messages m ON m.id=r.message_id"
            " WHERE m.session_id=? AND m.delivery_state='queued' AND r.not_before IS NULL LIMIT 1", (session.id,))
        if lost and data["status"] == "idle":
            data["status"] = "failed"
            data["last_error"] = redact_sensitive_text(f"Mail in its inbox could not be delivered: {lost['error']}")

        task_turn = running or queued or latest
        if task_turn is not None and task_turn.message_id:
            task = self.store.get_message(task_turn.message_id)
            if task.channel == "checkpoint" and task.idempotency_key == f"checkpoint:{task.thread_ref}":
                task = self.store.get_message(task.thread_ref)
            if task.channel == "incident":
                data["current_task"] = "Review succession request"
            else:
                data["task_message_id"] = task.id
                data["current_task"] = _one_line(task.body)
                if running and provider == "remote":
                    row = self.store._one("SELECT since FROM peer_deliveries WHERE message_id=?", (task.id,))
                    if row and row["since"] is not None:
                        data["current_task"] = f"Peer not reachable since {peers.timestamp(row['since'])}"
        return data

    def quotas(self, *, refresh: bool = False) -> list[dict[str, Any]]:
        """Separate per-(provider, account) quota entries. Never blended; unknown when unobserved."""
        # Concurrent browser tabs must share one headless probe per cache interval.
        with self._quota_lock:
            return self._collect_quotas(refresh)

    def _collect_quotas(self, refresh: bool) -> list[dict[str, Any]]:
        cached = self._quota_cache
        if cached is not None and not refresh and time.monotonic() - cached[0] < self.quota_ttl_seconds:
            return cached[1]
        targets: set[tuple[str, str]] = set()
        for agent in self.store.list_agents():
            if agent.provider == "remote":
                continue
            try:
                targets.add(
                    (canonical_provider(agent.provider), sanitize_account_label(agent.account_ref or "default"))
                )
            except ValueError:
                continue
        observed = getattr(self.quota, "observed_store", None)
        if observed is not None:
            targets.update(rec.key for rec in observed.list_records())
        for provider in PROVIDERS:
            if not any(p == provider for p, _ in targets):
                targets.add((provider, "default"))

        with ThreadPoolExecutor(max_workers=3) as pool:
            entries = list(pool.map(self.continuation.reading, sorted(targets)))
        self._quota_cache = (time.monotonic(), entries)
        self.usage.observe(entries)
        return entries

    @staticmethod
    def _quota_dict(record: Any, *, now=None) -> dict[str, Any]:
        data = record.to_dict(now=now)
        reset_at = data.get("reset_at")
        return {
            "provider": data["provider"],
            "account_label": data["account_label"],
            "status": data["status"],
            "remaining_pct": data["remaining_pct"],
            "windows": data.get("windows", []),
            "resets_at": reset_at,
            "reset_at": reset_at,
            "reset_label": f"Resets {reset_at}" if reset_at else "Reset window unknown",
            "observed_at": data["observed_at"],
            "source": data["source"],
            "note": data["summary"],
            "summary": data["summary"],
            "is_stale": data["is_stale"],
        }

    @staticmethod
    def _unknown_quota(provider: str, label: str, note: str) -> dict[str, Any]:
        return {
            "provider": provider,
            "account_label": label,
            "status": "unknown",
            "remaining_pct": None,
            "resets_at": None,
            "reset_at": None,
            "reset_label": "Reset window unknown",
            "observed_at": None,
            "source": "unsupported",
            "note": note,
            "summary": note,
            "is_stale": False,
        }

    def overview(self, project_id: str | None = None, *, include_quotas: bool = True) -> dict[str, Any]:
        project = self.resolve_project(project_id).id if project_id else None
        agents = self.store.list_agents(project_id=project)
        # Keep agent activity independent of the selected DM and exclude reply rows.
        routes = self.store._all(
            "SELECT m.id, m.project_id, a.id AS sender_id, m.recipient_agent_id AS recipient_id,"
            " m.delivery_state, m.intent, m.created_at, m.updated_at, r.source_id AS replaces_message_id,"
            " original.recipient AS predecessor"
            " FROM messages m JOIN agents a ON a.name = m.sender LEFT JOIN replacements r ON r.task_id=m.id"
            " LEFT JOIN messages original ON original.id=r.source_id"
            " WHERE m.channel = 'agent' AND m.in_reply_to IS NULL AND (? IS NULL OR m.project_id = ?)"
            " ORDER BY m.updated_at DESC, m.rowid DESC LIMIT 200",
            (project, project),
        )
        results = self.store._all(
            "SELECT m.id, m.project_id, m.sender, a.id AS sender_id, m.body, m.created_at"
            " FROM messages m LEFT JOIN agents a ON a.name = m.sender"
            " WHERE m.channel = 'result' AND (? IS NULL OR m.project_id = ?)"
            " ORDER BY m.created_at DESC, m.rowid DESC LIMIT 5",
            (project, project),
        )
        leader = self.swarm.leader(project) if project else None
        return {
            "projects": [self.project_dict(p) for p in self.list_projects()],
            "other_projects": decks.others(default_home(), Path(self.store.path)) if self.port else [],
            "profile_capabilities": {p: profile_capability(p) for p in PROVIDERS},
            "agents": [self.agent_dict(a, project_id=project) for a in agents],
            "handoffs": [dict(route) for route in routes],
            "results": [{**dict(result), "body": _one_line(result["body"])} for result in results],
            "workers": self.swarm.workers(project),
            "orchestrator": leader.id if leader else None,
            "full_access": self.full_access,
            "embedded_cli": bool(self.edit_root),
            **({"quotas": self.quotas()} if include_quotas else {}),
        }

    # ------------------------------------------------------------------ GitHub onboarding

    def github_status(self) -> dict[str, Any]:
        status = self.github.check_auth_status()
        return {
            "authenticated": status.authenticated,
            "account": status.account_handle,
            "account_handle": status.account_handle,
            "scopes": list(status.scopes),
            "host": status.host,
            "note": status.error or ("GitHub CLI authenticated." if status.authenticated else ""),
            "error": status.error,
        }

    def github_repos(self, limit: int = 50) -> list[dict[str, Any]]:
        return [repo.to_dict() for repo in self.github.list_authorized_repos(limit=limit)]

    def github_onboard(
        self, full_name: str, *, local_path: str | None = None, propose_with_provider: str = "claude"
    ) -> dict[str, Any]:
        name = validate_repo_full_name(full_name)
        lead_provider = canonical_provider(propose_with_provider)
        if lead_provider not in self.adapters:
            raise ValueError(f"unsupported provider {propose_with_provider!r}")
        owner, repo = name.split("/", 1)
        dest = Path(local_path) if local_path else self.data_dir / "repos" / f"{owner}__{repo}"
        attached = self.github.attach_or_clone_repo(name, dest)
        stack = detect_repo_stack(attached.local_path)

        summary = None
        try:
            summary = next(
                (r for r in self.github.list_authorized_repos(limit=200) if r.full_name.lower() == name.lower()), None
            )
        except GitHubOnboardingError:
            summary = None
        if summary is None:
            summary = RepoSummary(
                full_name=name,
                private=True,  # unknown visibility: assume private, never advertise it as public
                default_branch=attached.current_branch or "",
                url=f"https://github.com/{name}",
                description="",
            )
        prompt = build_team_proposal_prompt(summary, stack)

        project = self.store.get_project_by_name(name)
        if project is None:
            project = self.store.create_project(name, repo_url=summary.url, root_path=str(attached.local_path))
        return {
            "project": self.project_dict(project),
            "repo": attached.to_dict(),
            "detected_stack": stack.to_dict(),
            "proposal_prompt": prompt,
            "proposed_team": self.propose_team(repo, lead_provider, has_tests=stack.has_tests),
        }

    def propose_team(self, repo: str, lead_provider: str, *, has_tests: bool) -> list[dict[str, Any]]:
        """Editable multi-provider starter team: a lead plus specialists on a second provider."""
        second = next(
            (p for p in ("codex", "claude", "antigravity") if p != lead_provider and p in self.adapters), lead_provider
        )
        prefix = _slug(repo)
        lead = f"{prefix}-lead"
        team = [
            {
                "name": lead,
                "role": "Tech Lead & Reviewer",
                "provider": lead_provider,
                "model": None,
                "parent_name": None,
                "parent_agent_name": None,
            },
            {
                "name": f"{prefix}-builder",
                "role": "Implementation",
                "provider": second,
                "model": None,
                "parent_name": lead,
                "parent_agent_name": lead,
            },
        ]
        if has_tests:
            team.append(
                {
                    "name": f"{prefix}-tester",
                    "role": "Tests & Verification",
                    "provider": second,
                    "model": None,
                    "parent_name": lead,
                    "parent_agent_name": lead,
                }
            )
        return team


# ---------------------------------------------------------------------- request bodies


class ProjectIn(BaseModel):
    name: str
    repo_url: str | None = None
    root_path: str | None = None


class AgentSpec(BaseModel):
    name: str
    provider: str
    model: str | None = None
    reasoning_effort: str | None = None
    role: str | None = None
    account_ref: str | None = None
    parent_agent_id: str | None = None
    parent_name: str | None = None
    parent_agent_name: str | None = None


class PeerAgentIn(BaseModel):
    name: str
    project: str
    peer: str
    agent: str
    remote_project: str


class AgentsIn(BaseModel):
    agents: list[AgentSpec] = Field(min_length=1)


class MessageIn(BaseModel):
    project_id: str | None = None
    body: str
    sender: str = "user"
    idempotency_key: str | None = None
    steering_mode: SteeringModeIn = "queued_next_turn"
    model_override: str | None = None
    reasoning_effort: str | None = None
    is_dm: bool = True
    channel: str = "ui"
    intent: Literal["ask", "task", "report"] = "task"
    thread_ref: str | None = None
    issue_number: int | None = Field(default=None, ge=1)
    issue_again: bool = False
    dispatch: bool = True
    wait: bool = False


class IssueWatchIn(BaseModel):
    enabled: bool


class LimitIn(BaseModel):
    provider: str
    max_pct: float | None = Field(default=None, gt=0, le=100)


class ReplyIn(BaseModel):
    sender: str
    body: str


class ResultIn(BaseModel):
    sender: str
    body: str
    key: str = Field(min_length=1, max_length=200)


class LiveIn(BaseModel):
    project_id: str
    live: bool


class SessionActionIn(BaseModel):
    project_id: str | None = None
    reason: str | None = None
    expected_session_id: str | None = None


class AttachIn(BaseModel):
    project_id: str | None = None
    launch: bool = False


class OrchestratorIn(BaseModel):
    agent: str | None


class HandOverIn(BaseModel):
    sender: str
    to: str
    body: str = Field(min_length=1, max_length=32000)
    key: str = Field(min_length=1, max_length=160)


class RemoveAgentIn(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


class OnboardIn(BaseModel):
    full_name: str
    local_path: str | None = None
    propose_with_provider: str = "claude"


# ---------------------------------------------------------------------- app factory

_PLACEHOLDER_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Hivelet</title></head>
<body><h1>Hivelet</h1><p>The local API is running. The dashboard assets are not installed.</p>
<p><a href="/health">/health</a> · <a href="/api/overview">/api/overview</a></p></body></html>
"""


def _error(status: int) -> Callable[[Request, Exception], JSONResponse]:
    def handler(_: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"detail": str(exc), "error": type(exc).__name__}, status_code=status)

    return handler


def create_app(
    runtime: HiveletRuntime | None = None,
    *,
    db_path: str | Path | None = None,
    static_dir: str | Path | None = None,
    peer_home: Path | None = None,
    edit_root: Path | None = None,
    extra_edit_roots: Sequence[Path] = (),
    full_access: bool = False,
    host: str | None = None,
    port: int | None = None,
    adapters: Mapping[str, BaseProviderAdapter] | None = None,
    quota_collector: QuotaService | None = None,
    github_runner: Callable[..., Any] | None = None,
    token: str | None = None,
    allowed_hosts: Sequence[str] = (),
) -> FastAPI:
    """Build the localhost API. Pass a ``runtime`` (tests) or let one be built from the arguments."""
    if runtime is None:
        runtime = HiveletRuntime(
            db_path=db_path, peer_home=peer_home,
            adapters=adapters, quota_collector=quota_collector, github_runner=github_runner,
            edit_root=edit_root, extra_edit_roots=extra_edit_roots, full_access=full_access, host=host, port=port,
        )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        runtime.start()
        try:
            yield
        finally:
            runtime.shutdown()

    app = FastAPI(title="Hivelet", version=__version__, lifespan=lifespan)

    @app.middleware("http")
    async def revalidate_dashboard(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Hivelet-Version"] = __version__
        if request.url.path in ("/", "/index.html", "/app.js", "/styles.css"):
            response.headers["Cache-Control"] = "no-cache"
        if request.url.path in ("/", "/index.html"):
            response.headers["X-Frame-Options"] = "DENY"
        return response

    app.add_middleware(Guard, token=token, allowed_hosts=allowed_hosts)
    app.state.runtime = runtime
    for exc_type, status in (
        (NotFoundError, 404),
        (UnknownRecipientError, 404),
        (IdempotencyConflictError, 409),
        (SessionStateError, 409),
        (InvalidTransitionError, 409),
        (RepoAttachError, 409),
        (GitHubOnboardingError, 502),
        (ValueError, 422),
    ):
        app.add_exception_handler(exc_type, _error(status))

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "version": __version__, "active_turns": runtime.active_turn_count()}

    @app.get("/api/overview")
    def overview(project_id: str | None = None, include_quotas: bool = True) -> dict[str, Any]:
        return runtime.overview(project_id, include_quotas=include_quotas)

    @app.get("/api/quotas")
    def quotas() -> dict[str, Any]:
        return {"quotas": runtime.quotas()}

    @app.get("/api/projects")
    def list_projects() -> dict[str, Any]:
        return {"projects": [runtime.project_dict(p) for p in runtime.list_projects()]}

    @app.put("/api/projects/{project_id}/orchestrator")
    def set_orchestrator(project_id: str, payload: OrchestratorIn):
        project = runtime.resolve_project(project_id)
        runtime.swarm.configure(project.id, payload.agent)
        return {"enabled": payload.agent is not None}

    @app.post("/api/projects/{project_id}/lead")
    def hand_over_lead(project_id: str, payload: HandOverIn) -> dict[str, Any]:
        if not payload.body.strip():
            raise ValueError("Write a brief for the new lead.")
        return runtime.swarm.hand_over(project_id, payload.sender, payload.to, payload.body, payload.key)

    @app.put("/api/projects/{project_id}/limits")
    def set_usage_limit(project_id: str, payload: LimitIn) -> dict[str, Any]:
        project = runtime.resolve_project(project_id)
        runtime.usage.set_limit(project.id, canonical_provider(payload.provider), payload.max_pct)
        return {"usage": runtime.usage.summary(project.id)}

    @app.post("/api/messages/{message_id}/cancel-hold")
    def cancel_hold(message_id: str):
        runtime.continuation.cancel(message_id)
        return {"cancelled": message_id}

    @app.post("/api/messages/{message_id}/takeover")
    def request_takeover(message_id: str):
        notice = runtime.swarm.capture(message_id)
        if not notice:
            raise ValueError("Select a project orchestrator and a task owned by another agent.")
        return {"notice_id": notice}

    @app.post("/api/messages/{message_id}/checkpoints")
    def save_checkpoint(message_id: str, payload: Checkpoint):
        runtime.swarm.save(message_id, payload)
        return {"saved": True, "succession_requested": payload.relinquish}

    @app.post("/api/projects/{project_id}/agents/{agent_id}/workers")
    def report_worker(project_id: str, agent_id: str, payload: WorkerReport):
        project = runtime.resolve_project(project_id)
        parent = runtime.resolve_agent(agent_id)
        session = runtime.store.get_default_session(parent.id, project.id)
        if not session:
            raise ValueError("Worker parent must belong to this project.")
        key = runtime.swarm.record(parent.id, project.id, f"report/{payload.name}", payload.name, payload.state)
        return {"id": key}

    @app.post("/api/workers/{worker_id}/visibility")
    def worker_visibility(worker_id: str, detached: bool):
        runtime.swarm.detach(worker_id, detached)
        return {"detached": detached}

    @app.post("/api/projects", status_code=201)
    def create_project(payload: ProjectIn) -> dict[str, Any]:
        project = runtime.create_project(payload.name, repo_url=payload.repo_url, root_path=payload.root_path)
        return {"project": runtime.project_dict(project)}

    @app.post("/api/peer-agents")
    def add_remote(payload: PeerAgentIn):
        return {"agent": runtime.add_remote(payload)}

    @app.post("/api/projects/{project_id}/agents")
    def upsert_agents(project_id: str, payload: AgentsIn) -> dict[str, Any]:
        project, agents = runtime.upsert_agents(project_id, payload.agents)
        return {
            "project": runtime.project_dict(project),
            "agents": [runtime.agent_dict(a, project_id=project.id) for a in agents],
        }

    @app.get("/api/messages")
    def list_messages(
        project_id: str | None = None,
        agent_id: str | None = None,
        provider: str | None = None,
        limit: int = Query(100, ge=1, le=1000),
        include_replies: bool = False,
    ) -> dict[str, Any]:
        messages = runtime.list_messages(
            project_id=project_id, agent_ref=agent_id, provider=provider, limit=limit, include_replies=include_replies
        )
        return {"messages": messages}

    @app.get("/api/messages/{message_id}")
    def message_receipt(message_id: str, sender: str | None = None, project_id: str | None = None) -> dict[str, Any]:
        """Fetch one durable delivery, including its reply, without re-enqueueing it."""
        with runtime.store.atomic():
            message = runtime.store.get_message(message_id)
            if sender is not None and (message.sender, message.project_id) != (sender, project_id):
                raise NotFoundError("No such sent message in this project.")
            reply = runtime.store.get_message_by_key(f"reply:{message.id}")
            return {"message": {
                "id": message.id,
                "delivery_state": message.delivery_state.value,
                "reply_body": reply.body if reply and reply.in_reply_to == message.id else None,
                "error": message.error,
            }}

    @app.post("/api/projects/{project_id}/results")
    def report_to_operator(project_id: str, payload: ResultIn) -> dict[str, Any]:
        project = runtime.resolve_project(project_id)
        message = runtime.mail.report_to_operator(project, payload.sender, payload.body, payload.key)
        return {"message": {"id": message.id}}

    @app.post("/api/agents/{agent_id}/messages")
    def send_message(agent_id: str, payload: MessageIn, wait: bool = False) -> dict[str, Any]:
        if payload.channel in ("incident", "checkpoint", "notice", "github", "result") or (
            payload.idempotency_key or ""
        ).startswith(
            ("incident:", "replacement:", "checkpoint:", "removed:", "receipt:", "reply:", "redeliver:", "issue-watch:",
             "result:", "undelivered:", "followup:", "lead:")
        ):
            raise ValueError("Reserved orchestration metadata.")
        return runtime.send_message(
            agent_id,
            payload.body,
            project_id=payload.project_id,
            sender=payload.sender,
            idempotency_key=payload.idempotency_key,
            steering_mode=payload.steering_mode,
            model_override=payload.model_override,
            reasoning_effort=payload.reasoning_effort,
            is_dm=payload.is_dm,
            channel=payload.channel,
            intent=payload.intent,
            thread_ref=payload.thread_ref,
            issue_number=payload.issue_number,
            issue_again=payload.issue_again,
            dispatch=payload.dispatch,
            wait=payload.wait or wait,
        )

    @app.post("/api/agents/{agent_id}/inbox")
    def read_inbox(agent_id: str, project_id: str) -> dict[str, Any]:
        return runtime.mail.read(agent_id, project_id)

    @app.get("/api/whoami")
    def whoami(cwd: str) -> dict[str, Any]:
        return runtime.mail.whoami(cwd)

    @app.get("/api/agents/{agent_id}/waiting")
    def waiting_mail(agent_id: str, project_id: str) -> dict[str, Any]:
        return runtime.mail.waiting(agent_id, project_id)

    @app.put("/api/agents/{agent_id}/live")
    def set_live(agent_id: str, payload: LiveIn) -> dict[str, Any]:
        session, changed = runtime.mail.set_live(agent_id, payload.project_id, payload.live)
        return {"session_id": session.id, "live": payload.live, "changed": changed}

    @app.post("/api/messages/{message_id}/reply")
    def reply_to_mail(message_id: str, payload: ReplyIn) -> dict[str, Any]:
        return {"message_id": runtime.mail.reply(message_id, payload.sender, payload.body).id, "delivered": True}

    @app.post("/api/messages/{message_id}/collect")
    def collect_answer(message_id: str, agent: str) -> dict[str, Any]:
        return runtime.mail.collect(message_id, agent)

    @app.post("/api/agents/{agent_id}/mail-hook")
    def mail_hook(agent_id: str, project_id: str) -> dict[str, Any]:
        return runtime.mail.hook(agent_id, project_id)

    @app.delete("/api/projects/{project_id}/agents/{agent_id}")
    def remove_agent(project_id: str, agent_id: str, payload: RemoveAgentIn | None = None) -> dict[str, Any]:
        payload = payload or RemoveAgentIn()
        return runtime.remove_agent(project_id, agent_id, reason=payload.reason)

    @app.post("/api/agents/{agent_id}/session/{action}")
    def session_action(agent_id: str, action: str, payload: SessionActionIn | None = None) -> dict[str, Any]:
        payload = payload or SessionActionIn()
        return runtime.session_action(agent_id, action, project_id=payload.project_id, reason=payload.reason,
                                      expected_session_id=payload.expected_session_id)

    @app.post("/api/agents/{agent_id}/attach")
    def attach(agent_id: str, payload: AttachIn | None = None) -> dict[str, Any]:
        payload = payload or AttachIn()
        return runtime.attach(agent_id, project_id=payload.project_id, launch=payload.launch)

    @app.get("/api/github/status")
    def github_status() -> dict[str, Any]:
        return runtime.github_status()

    @app.get("/api/github/repos")
    def github_repos(limit: int = Query(50, ge=1, le=1000)) -> dict[str, Any]:
        return {"repos": runtime.github_repos(limit)}

    @app.post("/api/github/onboard")
    def github_onboard(payload: OnboardIn) -> dict[str, Any]:
        return runtime.github_onboard(
            payload.full_name, local_path=payload.local_path, propose_with_provider=payload.propose_with_provider
        )

    @app.get("/api/projects/{project_id}/issues")
    def list_project_issues(project_id: str, limit: int = Query(50, ge=1, le=100)) -> dict[str, Any]:
        return runtime.issues.list_open(project_id, limit=limit)

    @app.get("/api/projects/{project_id}/issues/{number}")
    def get_project_issue(project_id: str, number: int) -> dict[str, Any]:
        return runtime.issues.get_one(project_id, number)

    @app.put("/api/projects/{project_id}/issues/watch")
    def set_project_issue_watch(project_id: str, payload: IssueWatchIn) -> dict[str, Any]:
        return runtime.issues.set_watch(project_id, payload.enabled)

    register_slack_routes(app, runtime)
    register_terminal(app, runtime)

    web = Path(static_dir) if static_dir is not None else Path(__file__).parent / "web"
    if (web / "index.html").is_file():
        app.mount("/", StaticFiles(directory=web, html=True), name="web")
    else:

        @app.get("/", response_class=HTMLResponse)
        def placeholder() -> str:
            return _PLACEHOLDER_HTML

    return app


def is_loopback(host: str) -> bool:
    return host in ("127.0.0.1", "localhost", "::1") or host.startswith("127.")


__all__ = [
    "DEFAULT_HOST",
    "DEFAULT_PORT",
    "HiveletRuntime",
    "TurnHeldError",
    "build_attach_plan",
    "create_app",
    "discover_adapters",
    "is_loopback",
]
