"""Claude Code print mode with exact-ID resume."""

import json
from dataclasses import replace
from uuid import uuid4

from .base import (
    BaseProviderAdapter, ProviderCapabilities, ProviderProtocolError, TurnRequest, TurnResult,
    check_model, failure_detail, json_object, native_name, session_argument,
)


class ClaudeAdapter(BaseProviderAdapter):
    executable_name = native_name("claude")
    logged_out = r"Please run /login"
    login_command = "claude auth login"
    bad_model = (
        r"issue with the selected model|not available to this account|"
        r"don't have access to the model|not_found_error[^\n]*model|"
        r"model[^\n]*not_found_error|model[^\n]{0,40}does not exist"
    )
    capabilities = ProviderCapabilities(
        provider="claude",
        supports_session_resume=True,
        supports_next_turn_queue=True,
        supports_mid_turn_interrupt_steer=True,
        supports_native_auto_compaction=True,
        headless_windows=True,
        supports_interactive_cli_attach=True,
        reasoning_efforts=("low", "medium", "high", "xhigh", "max"),
        notes="Interrupt stops the print process and resumes the saved conversation by ID.",
    )

    def build_command(self, request: TurnRequest) -> list[str]:
        return self.prepare_launch(request)[0]

    def prepare_launch(self, request: TurnRequest) -> tuple[list[str], TurnRequest]:
        self.validate_request(request)
        command = [self.executable, "-p", "--output-format", "json"]
        if request.provider_session_id is None:
            # The chosen UUID is an expectation, not yet a resumable binding.
            session_id = str(uuid4())
            command.extend(["--session-id", session_id])
            request = replace(request, provider_session_id=session_id)
        else:
            command.extend(["--resume", session_argument(request.provider_session_id)])
        if request.model is not None:
            command.extend(["--model", request.model])
        if request.reasoning_effort is not None:
            command.extend(["--effort", request.reasoning_effort])
        if request.full_access:
            command.extend(self.interactive_full_access)
        elif request.workspace_edits:
            command.extend(["--permission-mode", "acceptEdits"])
        command.extend(self.mail_hook_settings(request.mail_hook))
        command.extend(request.mail_mcp)
        return command, request

    interactive_full_access = ("--dangerously-skip-permissions",)

    def mail_hook_settings(self, url: str | None, folder: str | None = None) -> list[str]:
        if not url:
            return []
        hook = {"type": "http", "url": url, "timeout": 3}
        return ["--settings", json.dumps({"hooks": {"PostToolUse": [{"hooks": [hook]}]}})]

    def interactive_settings(self, name: str, model: str | None, effort: str | None) -> list[str]:
        # The name identifies the session in /resume and Remote Control.
        return ["--name", name, *(["--model", model] if model else []), *(["--effort", effort] if effort else [])]

    def build_interactive_attach_command(self, provider_session_id: str, cwd: str) -> list[str]:
        return [self.executable, "--resume", session_argument(provider_session_id)]

    def parse_result(
        self, request: TurnRequest, *, stdout: str, stderr: str, returncode: int
    ) -> TurnResult:
        try:
            result = json_object(stdout) if stdout.strip() or returncode == 0 else {}
        except ProviderProtocolError:
            if not returncode:
                raise
            return self.text_failure(request, returncode, stderr, stdout)
        check_model(request, result)
        failed = result.get("is_error", False) is not False or result.get("subtype", "success") != "success"
        if returncode == 0 and not failed and (result.get("type") != "result" or "result" not in result):
            raise ProviderProtocolError("Claude did not report a terminal result with a response")
        response = result.get("result", "")
        if failed:
            errors = result.get("errors")
            parts = [*(errors if isinstance(errors, list) else ()), response, failure_detail("", result.get("error"))]
            stderr = failure_detail(stderr, "\n".join(p for p in parts if isinstance(p, str) and p.strip()))
            response = ""
        return self.make_result(
            request, reported_id=result.get("session_id"), response=response,
            stderr=stderr, returncode=returncode, provider_error=failed,
        )
