"""Serialize turns and steering against a single durable provider identity."""

from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass, field, replace
import os
from threading import Lock, Thread

from .adapters.base import (
    BaseProviderAdapter, ProviderProtocolError, SteeringMode, TurnRequest, TurnResult,
    session_argument,
)
from .process_manager import ProcessManager


class SessionIdentityError(RuntimeError):
    """A turn would resume an unknown session or change an existing binding."""


class TurnFuture(Future[TurnResult]):
    """The actual queue/interrupt decision is available immediately after submission."""

    steering_mode: SteeringMode | None = None


@dataclass
class _PendingTurn:
    request: TurnRequest
    stdin: bytes
    future: TurnFuture = field(default_factory=TurnFuture)


@dataclass
class _Session:
    adapter: BaseProviderAdapter
    cwd: str
    provider_session_id: str | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    launched: bool = False
    worker_running: bool = False
    active_turn_id: str | None = None
    pending: deque[_PendingTurn] = field(default_factory=deque)


class SessionSteeringCoordinator:
    """Run turns in order, with an immediate slot for confirmed interrupts.

    A fresh session starts only through submit(). Persist provider_session_id
    from a successful result and supply it on the first request after restart.
    A caller remains responsible for coordinating use of an external terminal.
    """

    def __init__(self, process_manager: ProcessManager, *, inherit_initial_settings: bool = True) -> None:
        self._processes = process_manager
        self._inherit_initial_settings = inherit_initial_settings
        self._lock = Lock()
        self._sessions: dict[tuple[str, str], _Session] = {}
        self._owners: dict[tuple[str, str], tuple[str, str]] = {}

    def submit(self, adapter: BaseProviderAdapter, request: TurnRequest) -> TurnFuture:
        """Start a turn or queue it behind work already using the session."""
        return self._enqueue(adapter, request, steering=False, interrupt=False)

    def steer(
        self, adapter: BaseProviderAdapter, request: TurnRequest, *, interrupt: bool = False
    ) -> TurnFuture:
        """Send the message to the existing session, optionally interrupting its active turn."""
        return self._enqueue(adapter, request, steering=True, interrupt=interrupt)

    def _bind(self, key: tuple[str, str], session: _Session, provider_session_id: str) -> None:
        identity = (session.adapter.capabilities.provider, session_argument(provider_session_id))
        owner = self._owners.get(identity)
        if owner is not None and owner != key:
            raise SessionIdentityError("Provider session is bound to another Hivelet session")
        self._owners[identity] = key
        session.provider_session_id = provider_session_id

    def _enqueue(
        self, adapter: BaseProviderAdapter, request: TurnRequest, *, steering: bool, interrupt: bool
    ) -> TurnFuture:
        key = (request.agent_id, request.session_id)
        cwd = os.path.abspath(request.cwd)
        requested_id = request.provider_session_id
        capabilities = adapter.capabilities
        adapter.validate_request(request)
        pending = _PendingTurn(replace(request, cwd=cwd), adapter.encode_input(request))
        with self._lock:
            session = self._sessions.get(key)
            if session is None:
                if steering and requested_id is None:
                    raise SessionIdentityError("Steering requires an existing session")
                session = _Session(adapter, cwd)
                if self._inherit_initial_settings:
                    session.model = request.model
                    session.reasoning_effort = request.reasoning_effort
            if session.adapter is not adapter or os.path.normcase(session.cwd) != os.path.normcase(cwd):
                raise SessionIdentityError("Session already uses a different adapter or working directory")

            busy = session.active_turn_id is not None or bool(session.pending)
            if (busy or steering) and not (
                capabilities.supports_session_resume and capabilities.supports_next_turn_queue
            ):
                raise SessionIdentityError("Provider does not support queuing into the same session")
            if requested_id is not None:
                if not capabilities.supports_session_resume:
                    raise SessionIdentityError("Provider does not support session resume")
                if session.provider_session_id is None and not busy:
                    self._bind(key, session, requested_id)
                elif requested_id != session.provider_session_id:
                    raise SessionIdentityError("Requested ID differs from the session binding")
            if busy or steering:
                pending.future.steering_mode = "queued_next_turn"
            stopped = (
                interrupt and capabilities.supports_mid_turn_interrupt_steer
                and session.provider_session_id is not None and session.active_turn_id is not None
                and self._processes.interrupt_turn(*key, session.active_turn_id)
            )
            if stopped:
                pending.future.steering_mode = "interrupt_and_resume"
                pending.future.set_running_or_notify_cancel()
                session.pending.appendleft(pending)
            else:
                session.pending.append(pending)
            self._sessions[key] = session
            if not session.worker_running:
                session.worker_running = True
                try:
                    Thread(target=self._run, args=(key, session), daemon=True).start()
                except BaseException:
                    session.worker_running = False
                    session.pending.pop()
                    raise
        return pending.future

    def _run(self, key: tuple[str, str], session: _Session) -> None:
        while True:
            with self._lock:
                if not session.pending:
                    session.worker_running = False
                    return
                pending = session.pending.popleft()
                if not pending.future.running() and not pending.future.set_running_or_notify_cancel():
                    continue
                request = pending.request
                session.active_turn_id = request.turn_id
                request = replace(
                    request, provider_session_id=session.provider_session_id,
                    model=session.model if request.model is None else request.model,
                    reasoning_effort=(
                        session.reasoning_effort if request.reasoning_effort is None else request.reasoning_effort
                    ),
                )
            try:
                result = self._execute(key, session, pending, request)
            except Exception as exc:
                with self._lock:
                    session.active_turn_id = None
                pending.future.set_exception(exc)
            else:
                with self._lock:
                    session.active_turn_id = None
                pending.future.set_result(result)

    def _execute(
        self, key: tuple[str, str], session: _Session, pending: _PendingTurn, request: TurnRequest
    ) -> TurnResult:
        mode = pending.future.steering_mode
        if request.provider_session_id is None and session.launched:
            raise SessionIdentityError("No confirmed provider session ID. Supply the saved ID to resume.")
        adapter = session.adapter
        command, expected = adapter.prepare_launch(request)
        with self._lock:
            running = self._processes.start(*key, request.turn_id, command, cwd=request.cwd, stdin=pending.stdin)
            session.launched = True
        output = running.result()
        if output.interrupted:
            return TurnResult(
                *key, request.turn_id, request.provider_session_id, output.returncode,
                stderr=output.stderr, interrupted=True, steering_mode=mode,
            )
        result = adapter.parse_result(
            expected, stdout=output.stdout, stderr=output.stderr, returncode=output.returncode,
        )
        if adapter.logged_out_command(result) or (
            request.provider_session_id is None and adapter.invalid_model(result, request.model)
        ):
            session.launched = False  # no conversation began
        if result.succeeded:
            if not result.provider_session_id or (
                expected.provider_session_id is not None
                and result.provider_session_id != expected.provider_session_id
            ):
                raise ProviderProtocolError("Successful turn must confirm the same provider session")
            with self._lock:
                self._bind(key, session, result.provider_session_id)
        # A failed first launch may still report a provisional ID. Never hand it to a caller as resumable.
        return replace(
            result, steering_mode=mode,
            provider_session_id=result.provider_session_id if result.succeeded else request.provider_session_id,
        )
