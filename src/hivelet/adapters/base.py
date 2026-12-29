"""Contracts for one headless turn in a provider-owned session."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
import json
import re
import sys
from pathlib import Path
from typing import Literal


SteeringMode = Literal["interrupt_and_resume", "queued_next_turn"]


@dataclass(frozen=True)
class ProviderCapabilities:
    provider: str
    supports_session_resume: bool
    supports_next_turn_queue: bool
    supports_mid_turn_interrupt_steer: bool
    supports_native_auto_compaction: bool
    headless_windows: bool
    supports_interactive_cli_attach: bool
    notes: str = ""
    reasoning_efforts: tuple[str, ...] = ()


@dataclass(frozen=True)
class TurnRequest:
    agent_id: str
    session_id: str
    turn_id: str
    cwd: str
    message: str
    provider_session_id: str | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    workspace_edits: bool = False
    # Operator opt-in (`up --full-access`): the provider's own bypass flag, never set by an agent.
    full_access: bool = False
    # Local URL a CLI can call between tool calls to learn about new teammate mail.
    mail_hook: str | None = None
    # Holds hook files for a CLI that cannot take its hooks on the command line.
    mail_hook_dir: str | None = None
    mail_mcp: tuple[str, ...] = ()


@dataclass(frozen=True)
class TurnResult:
    agent_id: str
    session_id: str
    turn_id: str
    provider_session_id: str | None
    returncode: int
    response: str = ""
    stderr: str = ""
    interrupted: bool = False
    steering_mode: SteeringMode | None = None
    provider_error: bool = False

    @property
    def succeeded(self) -> bool:
        return self.returncode == 0 and not self.interrupted and not self.provider_error


class ProviderProtocolError(RuntimeError):
    """The provider did not confirm the expected session or result shape."""


def native_name(name: str) -> str:
    return f"{name}.exe" if sys.platform == "win32" else name


def _argument(value: str, name: str) -> str:
    if not isinstance(value, str) or not value or value.startswith("-") or not value.isprintable() or " " in value:
        raise ValueError(f"A concrete {name} is required")
    return value


def session_argument(session_id: str) -> str:
    return _argument(session_id, "provider session ID")


def check_model(request: TurnRequest, event: dict) -> None:
    """Compare explicit model metadata only. Never infer it from generated text."""
    if request.model is not None and "model" in event and event["model"] != request.model:
        raise ProviderProtocolError("Provider reported a different model from the explicit selection")


def json_object(value: str) -> dict:
    try:
        result = json.loads(value)
    except ValueError as exc:
        raise ProviderProtocolError("Invalid JSON in provider output") from exc
    if not isinstance(result, dict):
        raise ProviderProtocolError("Expected a JSON object in provider output")
    return result


def failure_detail(stderr: str, error: object) -> str:
    """The provider's own message. Its log lines can quote anything, also words that look like a quota limit."""
    if isinstance(error, dict):
        parts = [str(error[k]) for k in ("code", "type", "message")
                 if isinstance(error.get(k), str) and error[k].strip()]
        error = ": ".join(parts)
    return (error if isinstance(error, str) and error.strip() else stderr)[:2000]


class BaseProviderAdapter(ABC):
    """Pass message text unchanged and leave native compaction and settings intact.

    An adapter must never judge or rewrite messages, fall back to another model,
    or replace a requested resume with a new provider session.
    """

    capabilities: ProviderCapabilities
    executable_name: str
    # What the CLI prints when nobody is logged in, and the command that fixes it.
    logged_out: str | None = None
    login_command = ""
    # What the CLI prints when it rejects an explicit --model before starting any work.
    bad_model: str | None = None

    def logged_out_command(self, result: TurnResult) -> str | None:
        found = self.logged_out and not result.succeeded and re.search(self.logged_out, result.stderr, re.MULTILINE)
        return self.login_command if found else None

    def invalid_model(self, result: TurnResult, model: str | None) -> bool:
        if not (self.bad_model and model and not result.succeeded):
            return False
        # The line must also name the model: a failed turn can quote "invalid model" from the user's own code.
        return any(model.casefold() in line.casefold() and re.search(self.bad_model, line, re.IGNORECASE)
                   for line in result.stderr.splitlines())

    def __init__(self, executable: str | Path | None = None) -> None:
        self.executable = str(executable) if executable is not None else self.executable_name

    def validate_request(self, request: TurnRequest) -> None:
        """Validate before stopping a live process as well as when building argv."""
        if request.model is not None:
            _argument(request.model, "model")
        if request.reasoning_effort is not None and request.reasoning_effort not in self.capabilities.reasoning_efforts:
            raise ValueError(f"Unsupported reasoning effort for {self.capabilities.provider}")

    def prepare_launch(self, request: TurnRequest) -> tuple[list[str], TurnRequest]:
        """Return argv and the request with the identity expected when parsing output."""
        return self.build_command(request), request

    @abstractmethod
    def build_command(self, request: TurnRequest) -> list[str]:
        """Return argv for a single headless turn, launched in request.cwd."""

    # The CLI's own bypass flag for interactive sessions, used only with `up --full-access`.
    interactive_full_access: tuple[str, ...] = ()

    def mail_hook_settings(self, url: str | None, folder: str | None = None) -> list[str]:
        """Session-only argv that makes the CLI check for teammate mail while it works."""
        return []

    @staticmethod
    def mail_hook_command(url: str) -> str:
        """Prints the server's answer. Any failure prints nothing, so the agent simply continues."""
        return f"{'curl.exe' if sys.platform == 'win32' else 'curl'} -sf -m 3 -X POST {url}"

    def interactive_settings(self, name: str, model: str | None, effort: str | None) -> list[str]:
        """Extra argv that applies the agent's configured defaults to an interactive resume."""
        return []

    @abstractmethod
    def build_interactive_attach_command(self, provider_session_id: str, cwd: str) -> list[str]:
        """Return argv for the caller's terminal, launched with the given cwd."""

    def encode_input(self, request: TurnRequest) -> bytes:
        return request.message.encode("utf-8")

    @abstractmethod
    def parse_result(
        self, request: TurnRequest, *, stdout: str, stderr: str, returncode: int
    ) -> TurnResult:
        """Read the provider's machine-readable identity and response."""

    def text_failure(self, request: TurnRequest, returncode: int, stderr: str, line: str) -> TurnResult:
        return self.make_result(
            request, reported_id=None, response="", stderr=f"{line}\n{stderr}".strip()[:2000], returncode=returncode,
        )

    def make_result(
        self,
        request: TurnRequest,
        *,
        reported_id: object,
        response: object,
        stderr: str,
        returncode: int,
        provider_error: bool = False,
    ) -> TurnResult:
        expected_id = request.provider_session_id
        if reported_id is not None:
            if not isinstance(reported_id, str):
                raise ProviderProtocolError("Invalid provider session ID")
            try:
                session_argument(reported_id)
            except ValueError as exc:
                raise ProviderProtocolError("Invalid provider session ID") from exc
            if expected_id is not None and expected_id != reported_id:
                raise ProviderProtocolError("Provider returned a different session ID")
        if returncode == 0 and not provider_error and reported_id is None:
            raise ProviderProtocolError("Provider did not report a session ID")
        if not isinstance(response, str):
            raise ProviderProtocolError("Provider response was not text")
        return TurnResult(
            request.agent_id, request.session_id, request.turn_id,
            reported_id or expected_id, returncode, response, stderr,
            provider_error=provider_error,
        )
