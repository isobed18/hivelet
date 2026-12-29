"""Plan and explicitly open an existing native provider conversation."""

from __future__ import annotations

import base64
import json
import shlex
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from .adapters import AntigravityAdapter, BaseProviderAdapter, ClaudeAdapter, CodexAdapter
from .models import Agent, Session
from .process_manager import ProcessManager
from .profiles import NativeProfile, native_profile
from .store import NotFoundError, Store

_DEFAULT_ADAPTERS: Mapping[str, BaseProviderAdapter] = {
    "claude": ClaudeAdapter(),
    "codex": CodexAdapter(),
    "antigravity": AntigravityAdapter(),
}


@dataclass(frozen=True)
class AttachPlan:
    supported: bool
    agent_id: str
    agent_name: str
    provider: str
    session_id: str
    provider_session_ref: str | None
    cwd: str
    command: list[str]
    command_str: str
    active_turn_running: bool
    note: str
    profile: NativeProfile | None = None

    def to_dict(self, launched: bool = False, extra_note: str | None = None) -> dict[str, Any]:
        result = asdict(self)
        result.pop("profile")
        if self.profile:
            # Bare native argv would resume against the caller's ambient login.
            result["command"] = []
        result["launched"] = launched
        if extra_note:
            result["note"] = " ".join(filter(None, (self.note, extra_note)))
        return result


def _find_target(store: Store, target: str, project_id: str | None) -> tuple[Agent, Session | None]:
    try:
        session = store.get_session(target)
    except NotFoundError:
        pass
    else:
        return store.get_agent(session.agent_id), session

    try:
        agent = store.get_agent(target)
    except NotFoundError:
        agent = store.get_agent_by_name(target)
        if agent is None:
            raise NotFoundError(f"No agent or session matches {target!r}") from None

    if project_id is not None:
        return agent, store.get_default_session(agent.id, project_id)
    sessions = store.list_sessions(agent_id=agent.id, default_only=True)
    # Store returns creation order. Prefer the newer session on timestamp ties.
    return agent, max(reversed(sessions), key=lambda session: session.updated_at, default=None)


def resolve_attach_target(
    store: Store,
    target: str,
    *,
    project_id: str | None = None,
    adapters: Mapping[str, BaseProviderAdapter] | None = None,
    process_manager: ProcessManager | None = None,
) -> AttachPlan:
    """Find an existing session without creating one or starting a process."""
    agent, session = _find_target(store, target, project_id)
    resolved_project_id = session.project_id if session is not None else project_id
    cwd = (store.get_project(resolved_project_id).root_path or "") if resolved_project_id is not None else ""
    session_id = session.id if session is not None else ""
    ref = session.provider_session_ref if session is not None else None
    busy = (
        session is not None and process_manager is not None
        and process_manager.status(agent.id, session.id) is not None
    )

    provider = agent.provider.casefold()
    alias = {"agy": "antigravity", "antigravity": "agy"}.get(provider)
    registry = _DEFAULT_ADAPTERS if adapters is None else adapters
    adapter = registry.get(provider)
    if adapter is None and alias is not None:
        adapter = registry.get(alias)

    try:
        valid_cwd = bool(cwd) and Path(cwd).is_dir()
    except (OSError, ValueError):
        valid_cwd = False

    command: list[str] = []
    profile = None
    if provider == "remote":
        note = "Open the terminal on the receiving deck."
    elif session is None:
        note = "Send a first managed turn to establish a session before attaching."
    elif not valid_cwd:
        note = "The project working directory is missing or is not an accessible directory."
    elif not ref:
        note = "The provider session ID is unavailable until the first managed turn establishes it."
    elif adapter is None or not adapter.capabilities.supports_interactive_cli_attach:
        note = f"Interactive attach is unavailable for provider {agent.provider!r}."
    else:
        try:
            profile = native_profile(store, provider, agent.account_ref)
            command = [
                *adapter.build_interactive_attach_command(ref, cwd),
                *adapter.interactive_settings(agent.name, agent.model, agent.reasoning_effort),
            ]
        except ValueError:
            note = "The stored provider session ID or profile is invalid for interactive attach."
        else:
            note = (
                "Stop the managed turn or wait for it to finish before attaching."
                if busy else "Ready to resume the existing provider session."
            )

    quote = subprocess.list2cmdline if sys.platform == "win32" else shlex.join
    printable = ["hivelet", "attach", session_id, "--db", str(Path(store.path).resolve())] if (
        command and profile
    ) else command
    return AttachPlan(
        bool(command), agent.id, agent.name, agent.provider, session_id, ref,
        cwd, command, quote(printable), busy, note, profile,
    )


def run_interactive_attach(
    plan: AttachPlan,
    *,
    stop_active_callback: Callable[[], None] | None = None,
    runner: Callable[..., int] | None = None,
) -> int:
    """Resume in the caller's terminal with its input and output streams."""
    if not plan.supported:
        raise RuntimeError(plan.note)
    if plan.active_turn_running:
        if stop_active_callback is None:
            raise RuntimeError("A managed turn is still running. Stop it or wait for it to finish before attaching.")
        stop_active_callback()
    run = subprocess.call if runner is None else runner
    options = {"env": plan.profile.environment()} if plan.profile else {}
    return run(plan.command, cwd=plan.cwd, **options)


def _powershell_command(command: list[str]) -> list[str]:
    # Give .NET the executable and the native argument string as literal values.
    # PowerShell's native argument parser can reinterpret quotes in provider IDs.
    payload = json.dumps([command[0], subprocess.list2cmdline(command[1:])])
    encoded_payload = base64.b64encode(payload.encode("utf-8")).decode("ascii")
    script = (
        f"$json = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('{encoded_payload}'))\n"
        "$argv = ConvertFrom-Json -InputObject $json\n"
        "$process = New-Object System.Diagnostics.ProcessStartInfo\n"
        "$process.FileName = $argv[0]\n"
        "$process.Arguments = $argv[1]\n"
        "$process.UseShellExecute = $false\n"
        "$child = [System.Diagnostics.Process]::Start($process)\n"
        "$child.WaitForExit()"
    )
    encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    return ["powershell.exe", "-NoLogo", "-NoProfile", "-NoExit", "-EncodedCommand", encoded]


def launch_interactive_terminal(
    plan: AttachPlan,
    *,
    dry_run: bool = False,
    spawner: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Open a terminal only on an explicit launch of a supported, idle session."""
    if not plan.supported or plan.active_turn_running:
        return plan.to_dict()
    if dry_run:
        return plan.to_dict(extra_note="Dry run. No terminal was opened.")
    if sys.platform != "win32":
        return plan.to_dict(extra_note="Open the command in your terminal from the project directory.")

    spawn = subprocess.Popen if spawner is None else spawner
    if plan.profile:
        # An existing Windows Terminal host may reuse its own environment.
        try:
            spawn(plan.command, cwd=plan.cwd, env=plan.profile.environment(),
                  creationflags=subprocess.CREATE_NEW_CONSOLE)
        except OSError:
            return plan.to_dict(extra_note="Could not open the profile's native console.")
        return plan.to_dict(launched=True, extra_note="Started a profile-specific console.")
    terminal = shutil.which("wt.exe")
    if terminal:
        try:
            spawn([terminal, "-d", plan.cwd, "--", *plan.command], cwd=plan.cwd)
        except OSError:
            pass
        else:
            return plan.to_dict(launched=True, extra_note="Started Windows Terminal.")
    try:
        spawn(_powershell_command(plan.command), cwd=plan.cwd, creationflags=subprocess.CREATE_NEW_CONSOLE)
    except OSError:
        return plan.to_dict(extra_note="Could not start a terminal. Run the command from the project directory.")
    return plan.to_dict(launched=True, extra_note="Started a PowerShell console.")
