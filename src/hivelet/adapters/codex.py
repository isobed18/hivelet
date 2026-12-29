"""Codex exec with JSONL result and exact thread resume."""

import json

from .base import (
    BaseProviderAdapter, ProviderCapabilities, ProviderProtocolError, TurnRequest, TurnResult,
    check_model, failure_detail, json_object, native_name, session_argument,
)


class CodexAdapter(BaseProviderAdapter):
    executable_name = native_name("codex")
    logged_out = r"^Error: Not logged in|log out and sign in again"
    login_command = "codex login"
    bad_model = (
        r"model_not_found|does not exist or you do not have access|"
        r"not supported when using Codex|unknown model|invalid model"
    )
    capabilities = ProviderCapabilities(
        provider="codex",
        supports_session_resume=True,
        supports_next_turn_queue=True,
        supports_mid_turn_interrupt_steer=True,
        supports_native_auto_compaction=True,
        headless_windows=True,
        supports_interactive_cli_attach=True,
        reasoning_efforts=("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"),
        notes="Interrupt stops the exec process and resumes the saved thread by ID.",
    )

    def build_command(self, request: TurnRequest) -> list[str]:
        self.validate_request(request)
        command = [self.executable, "exec"]
        if request.full_access:
            command.append("--dangerously-bypass-approvals-and-sandbox")
            command.extend(self.mail_hook_settings(request.mail_hook))
        elif request.workspace_edits:
            command.extend(["--sandbox", "workspace-write"])
        command.extend(request.mail_mcp)
        if request.provider_session_id is not None:
            command.extend(["resume", session_argument(request.provider_session_id)])
        command.append("--json")
        if request.model is not None:
            command.extend(["--model", request.model])
        if request.reasoning_effort is not None:
            command.extend(["-c", f'model_reasoning_effort="{request.reasoning_effort}"'])
        return [*command, "-"]

    interactive_full_access = ("--dangerously-bypass-approvals-and-sandbox",)

    def mail_hook_settings(self, url: str | None, folder: str | None = None) -> list[str]:
        # A session-only hook has no stored trust, so Codex skips it without the second flag.
        # Used only under full access, where the agent may already run any command.
        if not url:
            return []
        hook = f'{{type="command",command={json.dumps(self.mail_hook_command(url))},timeout=5}}'
        return ["--dangerously-bypass-hook-trust", "-c", f"hooks.PostToolUse=[{{hooks=[{hook}]}}]"]

    def build_interactive_attach_command(self, provider_session_id: str, cwd: str) -> list[str]:
        return [self.executable, "resume", session_argument(provider_session_id)]

    def parse_result(
        self, request: TurnRequest, *, stdout: str, stderr: str, returncode: int
    ) -> TurnResult:
        thread_id = None
        response = None
        completed = False
        failed = False
        for line in stdout.split("\n"):
            if not line.strip():
                continue
            try:
                event = json_object(line)
            except ProviderProtocolError:
                if not returncode:
                    raise
                return self.text_failure(request, returncode, stderr, line)
            event_type = event.get("type")
            if completed and event_type in ("thread.started", "turn.started", "turn.completed", "item.completed"):
                raise ProviderProtocolError("Codex emitted extra events after turn completion")
            if event_type in ("thread.started", "turn.started", "turn.completed"):
                check_model(request, event)
            if event_type == "thread.started":
                reported_id = event.get("thread_id")
                if not isinstance(reported_id, str) or not reported_id or thread_id is not None:
                    raise ProviderProtocolError("Codex reported an invalid or conflicting thread ID")
                thread_id = reported_id
            elif event_type == "item.completed":
                item = event.get("item")
                if isinstance(item, dict) and item.get("type") == "agent_message":
                    check_model(request, item)
                    response = item.get("text")
            elif event_type == "turn.completed":
                completed = True
            elif event_type in ("turn.failed", "error"):
                failed = True
                stderr = failure_detail(stderr, event.get("error") or event.get("message"))
        if returncode == 0 and not (completed or failed):
            raise ProviderProtocolError("Codex did not report a terminal turn event")
        if returncode == 0 and not failed and response is None:
            raise ProviderProtocolError("Codex completed without an agent message")
        return self.make_result(
            request, reported_id=thread_id, response="" if response is None else response, stderr=stderr,
            returncode=returncode, provider_error=failed,
        )
