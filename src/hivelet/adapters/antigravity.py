"""Antigravity CLI stdin streaming with exact conversation resume."""

import json
from pathlib import Path

from .base import (
    BaseProviderAdapter, ProviderCapabilities, ProviderProtocolError, TurnRequest, TurnResult,
    check_model, failure_detail, json_object, native_name, session_argument,
)


class AntigravityAdapter(BaseProviderAdapter):
    executable_name = native_name("agy")
    logged_out = r"^Error: authentication required"
    login_command = "agy login"
    bad_model = (
        r"invalid model selection|is not recognized as a known model|"
        r"conflicts with --effort|--effort(?:=\S+)? is not supported for model"
    )
    capabilities = ProviderCapabilities(
        provider="antigravity",
        supports_session_resume=True,
        supports_next_turn_queue=True,
        supports_mid_turn_interrupt_steer=False,
        supports_native_auto_compaction=True,
        headless_windows=True,
        supports_interactive_cli_attach=True,
        reasoning_efforts=("none", "low", "medium", "high", "xhigh", "max"),
        notes="Headless stdin accepts sequential turns. Hivelet queues steering for this adapter.",
    )

    def build_command(self, request: TurnRequest) -> list[str]:
        self.validate_request(request)
        command = [self.executable, "--input-format", "stream-json", "--output-format", "stream-json"]
        if request.provider_session_id is not None:
            command.extend(["--conversation", session_argument(request.provider_session_id)])
        if request.model is not None:
            command.extend(["--model", request.model])
        if request.reasoning_effort is not None:
            command.extend(["--effort", request.reasoning_effort])
        if request.full_access:
            command.append("--dangerously-skip-permissions")
            command.extend(self.mail_hook_settings(request.mail_hook, request.mail_hook_dir))
        return command

    interactive_full_access = ("--dangerously-skip-permissions",)

    def interactive_settings(self, name: str, model: str | None, effort: str | None) -> list[str]:
        return [*(["--model", model] if model else []), *(["--effort", effort] if effort else [])]

    def mail_hook_settings(self, url: str | None, folder: str | None = None) -> list[str]:
        # The CLI reads hooks only from a workspace folder. A separate one keeps the project untouched.
        if not url or not folder:
            return []
        target = Path(folder) / ".agents" / "hooks.json"
        text = json.dumps({"hivelet-mail": {"PreInvocation": [
            {"type": "command", "command": self.mail_hook_command(url), "timeout": 5}]}})
        if not target.is_file() or target.read_text(encoding="utf-8") != text:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        return ["--add-dir", str(folder)]

    def build_interactive_attach_command(self, provider_session_id: str, cwd: str) -> list[str]:
        return [self.executable, "--conversation", session_argument(provider_session_id)]

    def encode_input(self, request: TurnRequest) -> bytes:
        event = {"event": "user", "message": {"content": request.message}}
        return (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")

    def parse_result(
        self, request: TurnRequest, *, stdout: str, stderr: str, returncode: int
    ) -> TurnResult:
        init_id = None
        result = None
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
            if event.get("event") == "init":
                if init_id is not None or result is not None:
                    raise ProviderProtocolError("Antigravity emitted an unexpected init event")
                check_model(request, event)
                init_id = event.get("conversation_id")
            elif event.get("event") == "error":
                failed = True
                stderr = failure_detail(stderr, event.get("error") or event.get("message"))
            elif event.get("event") == "result":
                if result is not None or not isinstance(event.get("result"), dict):
                    raise ProviderProtocolError("Antigravity emitted an invalid or extra turn result")
                result = event["result"]
                check_model(request, event)
                check_model(request, result)
        if result is None:
            if returncode == 0 and not failed:
                raise ProviderProtocolError("Antigravity did not report a terminal turn event")
            # A native process crash before the stream starts is not a provider rejection.
            return self.make_result(
                request, reported_id=init_id, response="", stderr=stderr, returncode=returncode, provider_error=failed,
            )
        conversation_id = result.get("conversation_id")
        if conversation_id == "":
            conversation_id = None
        if init_id is not None and conversation_id is not None and init_id != conversation_id:
            raise ProviderProtocolError("Antigravity reported conflicting conversation IDs")
        failed = failed or result.get("status") != "SUCCESS"
        if returncode == 0 and not failed and "response" not in result:
            raise ProviderProtocolError("Antigravity completed without a response")
        response = result.get("response", "")
        if failed:
            stderr = failure_detail(stderr, result.get("error") or result.get("message") or response)
            response = ""
        return self.make_result(
            request, reported_id=conversation_id or init_id, response=response,
            stderr=stderr, returncode=returncode, provider_error=failed,
        )
