"""MCP tools over newline-delimited JSON-RPC. Only the CLI talks to Hivelet."""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from copy import copy
from typing import Any

from hivelet import __version__, cli
from hivelet.managed_mcp import LEAD_TOOLS, MAIL_TOOLS

MODERN = "2026-07-28"
LEGACY = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
META = "io.modelcontextprotocol/"
INFO = {"name": "hivelet", "version": __version__}
CAPABILITIES = {"tools": {}}


def _tool(name: str, description: str, required: tuple[str, ...] = (), optional: tuple[str, ...] = (),
          *, read_only: bool = False) -> dict[str, Any]:
    fields = {key: {"type": "string", "minLength": 1} for key in required + optional}
    if name == "send":
        fields["kind"]["enum"] = ["ask", "task", "report"]
    if name == "add_agent":
        fields["provider"]["enum"] = ["claude", "codex", "antigravity"]
    if name == "wait_for_mail":
        fields["timeout"] = {"type": "integer", "minimum": 1, "maximum": 50, "default": 50}
    return {
        "name": name, "description": description, "annotations": {"readOnlyHint": read_only},
        "inputSchema": {"type": "object", "properties": fields, "required": list(required),
                        "additionalProperties": False},
    }


TOOLS = [
    _tool("team", "Show teammates, roles, current work and provider quotas with reset times.", read_only=True),
    _tool("send", "Ask a question or assign a task to wake a teammate. Report sends information quietly. "
          'Use to="operator" and kind="report" to show a finished result on the dashboard. '
          "Reuse the same key when retrying. Returns a message ID for check.", ("to", "text", "kind"), ("key",)),
    _tool("inbox", "Read and claim new mail. Use reply for each question or task marked for an answer."),
    _tool("reply", "Answer a question or task read from inbox or wait_for_mail.", ("message_id", "text")),
    _tool("check", "Look up a sent message by ID and show its state and answer without consuming mail.",
          ("message_id",), read_only=True),
    _tool("add_agent", "Add a teammate or update an existing agent by name. Use a fresh name for a new agent.",
          ("name", "provider"), ("role", "model", "effort")),
    _tool("stop_agent", "Stop the agent's current project session, interrupting any running work.", ("name",)),
    _tool("hand_over_lead", "As the lead, pass the project to a teammate, for example when your own quota runs low. "
          "Text is the brief: goal, decisions, who does what, what is open, next step.", ("name", "text"), ("key",)),
    _tool("wait_for_mail", "For a joined session without background commands. Wait up to timeout seconds "
          "and read incoming mail. Prefer hivelet listen in the background when available.", optional=("timeout",)),
]


def _validate(schema: dict, values: dict) -> None:
    for key in schema["required"]:
        if key not in values:
            raise ValueError(f"Missing argument: {key}.")
    for key, value in values.items():
        field = schema["properties"].get(key)
        if not field:
            raise ValueError(f"Unexpected argument: {key}.")
        if field["type"] == "integer":
            if type(value) is not int or not field["minimum"] <= value <= field["maximum"]:
                raise ValueError(f"{key} must be an integer from {field['minimum']} to {field['maximum']}.")
        elif not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} must be non-empty text.")
        elif "enum" in field and value not in field["enum"]:
            raise ValueError(f"Choose {key} from {', '.join(field['enum'])}.")


def _mail(args: argparse.Namespace) -> str:
    inbox = cli._inbox(args)
    text = "\n\n".join(
        f"{m['intent']} from {m['from']} ({m['id']}){' [reply needed]' if m['needs_reply'] else ''}\n{m['body']}"
        for m in inbox["messages"]
    ) or "No new mail."
    guide = inbox["guide"] if args.managed else ""
    return "\n\n".join(part for part in (guide, inbox["notice"], text) if part)


def _run(args: argparse.Namespace, name: str, values: dict, cancelled: threading.Event) -> str:
    if name == "team":
        return "\n".join(cli._team_lines(args))
    if name == "send":
        sent = cli._send(args, **values)
        message = sent["message"]
        action = "Already sent" if sent["deduplicated"] else "Sent"
        return f"{action} {values['kind']} {message['id']} to {message['recipient']}."
    if name == "inbox":
        return _mail(args)
    if name == "reply":
        cli._reply(args, **values)
        return "Answer delivered."
    if name == "check":
        path = f"/api/messages/{cli._quoted(values['message_id'])}"
        if args.managed:
            path += f"?sender={cli._quoted(args.sender)}&project_id={cli._quoted(args.project)}"
        receipt = cli._call(args, "GET", path)["message"]
        answer = receipt["reply_body"] or receipt["error"] or ""
        return f"{receipt['delivery_state']}\n{answer}".rstrip()
    if name == "add_agent":
        spec = dict(values)
        if "effort" in spec:
            spec["reasoning_effort"] = spec.pop("effort")
        if args.managed:
            everyone = cli._call(args, "GET", "/api/overview?include_quotas=false")["agents"]
            team = {a["id"] for a in cli._overview(args, args.project)["agents"]}
            if any(a["name"].casefold() == spec["name"].strip().casefold() and a["id"] not in team for a in everyone):
                raise ValueError("That name belongs to an agent of another project. Choose a different name.")
        agent = cli._add(args, **spec)
        return f"{agent['name']} ({agent['provider']}) is on the team."
    if name == "stop_agent":
        agents = cli._overview(args, args.project)["agents"]
        agent = next((a for a in agents if a["name"].casefold() == values["name"].casefold()), None)
        if not agent or not agent["session_id"]:
            raise ValueError("No such session in this project. Check team for agent names.")
        cli._call(args, "POST", f"/api/agents/{cli._quoted(agent['id'])}/session/stop",
                  {"project_id": args.project, "expected_session_id": agent["session_id"]})
        return f"Stopped {agent['name']}."
    if name == "hand_over_lead":
        return cli._hand_over(args, **values)
    if name == "wait_for_mail":
        while not cancelled.is_set() and time.monotonic() < args.deadline:
            if cli._waiting(args) and not cancelled.is_set():
                return _mail(args)
            cancelled.wait(min(1, args.deadline - time.monotonic()))
        return "No mail yet."
    raise ValueError("Unknown tool.")


def _error(code: int, message: str, **data: Any) -> dict:
    error = {"code": code, "message": message}
    if data:
        error["data"] = data
    return {"error": error}


def _result(data: dict, modern: bool) -> dict:
    if modern:
        data = {**data, "resultType": "complete", "_meta": {META + "serverInfo": INFO}}
    return {"result": data}


class Server:
    def __init__(self, args: argparse.Namespace, pool: ThreadPoolExecutor):
        self.args = args
        # Capture launch identity before --join can populate it for a standalone client.
        self.args.managed = bool(args.sender and args.project)
        self.pool = pool
        self.lock = threading.Lock()
        self.join_lock = threading.Lock()
        self.pending: dict[int | str, tuple[str, threading.Event]] = {}
        self.initialized = False

    def tools(self) -> list[dict]:
        if not self.args.managed:
            return TOOLS
        allowed = MAIL_TOOLS
        args = copy(self.args)
        args.port = args.port or cli._default_port()
        with suppress(SystemExit):
            agents = cli._overview(args, args.project)["agents"]
            if any(a["name"] == args.sender and a["is_orchestrator"] for a in agents):
                allowed += LEAD_TOOLS
        return [tool for tool in TOOLS if tool["name"] in allowed]

    def join(self, deadline: float | None = None) -> None:
        # A managed agent may inherit the operator's MCP configuration.
        with self.join_lock:
            if self.args.name and not (self.args.sender and self.args.project):
                args = copy(self.args)
                args.port = args.port or cli._default_port()
                args.deadline = deadline
                project = cli._join(args)
                self.args.port = args.port
                self.args.project, self.args.sender = project["id"], self.args.name

    def write(self, request_id: int | str | None, response: dict | None) -> None:
        with self.lock:
            pending = self.pending.pop(request_id, None)
            if response is None or (pending and pending[1].is_set()):
                return
            message = {"jsonrpc": "2.0", "id": request_id, **response}
            line = json.dumps(message, ensure_ascii=False, allow_nan=False).encode("utf-8", "backslashreplace")
            sys.stdout.buffer.write(line + b"\n")
            sys.stdout.buffer.flush()

    def call(self, request_id: int | str, tool: dict, values: dict, modern: bool,
             cancelled: threading.Event, started: float) -> None:
        self.write(request_id, self.invoke(tool, values, modern, cancelled, started))

    def invoke(self, tool: dict, values: dict, modern: bool, cancelled: threading.Event, started: float) -> dict | None:
        try:
            _validate(tool["inputSchema"], values)
            if cancelled.is_set():
                return None
            deadline = started + values.get("timeout", 50) if tool["name"] == "wait_for_mail" else None
            self.join(deadline)
            args = copy(self.args)
            args.deadline = deadline
            cli._identify(args)
            if args.managed and tool["name"] not in MAIL_TOOLS and tool not in self.tools():
                raise ValueError("This tool is unavailable for this managed agent.")
            if cancelled.is_set():
                return None
            text = _run(args, tool["name"], values, cancelled)
            failed = False
        except (ValueError, SystemExit) as exc:
            text, failed = str(exc), True
        except Exception:
            return _error(-32603, "Unexpected Hivelet response.")
        return _result({"content": [{"type": "text", "text": text}], "isError": failed}, modern)

    def receive(self, message: Any) -> None:
        if (not isinstance(message, dict) or message.get("jsonrpc") != "2.0"
                or not isinstance(message.get("method"), str)):
            self.write(None, _error(-32600, "Invalid request."))
            return
        method, params = message["method"], message.get("params", {})
        if "id" not in message:
            if method == "notifications/cancelled" and isinstance(params, dict):
                target = params.get("requestId")
                with self.lock:
                    if type(target) in (int, str) and target in self.pending:
                        self.pending[target][1].set()
            return
        request_id = message["id"]
        if type(request_id) not in (int, str):
            self.write(None, _error(-32600, "Invalid request ID."))
            return
        if request_id in self.pending:
            self.write(None, _error(-32600, "Request ID already in use."))
            return
        response = self.dispatch(request_id, method, params)
        if response is not None:
            self.write(request_id, response)

    def dispatch(self, request_id: int | str, method: str, params: dict) -> dict | None:
        if not isinstance(params, dict) or not isinstance(params.get("_meta", {}), dict):
            return _error(-32602, "Expected object parameters.")
        if method == "initialize":
            version = params.get("protocolVersion")
            if not isinstance(version, str) or not version:
                return _error(-32602, "Missing protocolVersion.")
            self.initialized = True
            return _result({"protocolVersion": version if version in LEGACY else LEGACY[0],
                            "serverInfo": INFO, "capabilities": CAPABILITIES}, False)

        meta = params.get("_meta", {})
        modern = META + "protocolVersion" in meta or method == "server/discover"
        if modern:
            version = meta.get(META + "protocolVersion")
            if not isinstance(version, str) or not isinstance(meta.get(META + "clientCapabilities"), dict):
                return _error(-32602, "Expected protocolVersion and clientCapabilities in MCP metadata.")
            if version != MODERN:
                return _error(-32022, "Unsupported protocol version", requested=version, supported=[MODERN, *LEGACY])
        elif not self.initialized and method != "ping":
            return _error(-32602, "Initialize first or supply MCP request metadata.")
        if method == "server/discover":
            return _result({"supportedVersions": [MODERN, *LEGACY], "capabilities": CAPABILITIES,
                            "ttlMs": 0, "cacheScope": "private"}, True)
        if method == "ping":
            return _result({}, modern)
        if method == "tools/list":
            return _result({"tools": self.tools()}, modern)
        if method != "tools/call":
            return _error(-32601, "Method not found.")
        tool = next((t for t in TOOLS if t["name"] == params.get("name")), None)
        if tool is None:
            return _error(-32602, "Unknown tool. See tools/list.")
        values = params.get("arguments", {})
        if not isinstance(values, dict):
            return _error(-32602, "Expected an arguments object.")
        cancelled = threading.Event()
        with self.lock:
            self.pending[request_id] = (tool["name"], cancelled)
        self.pool.submit(self.call, request_id, tool, values, modern, cancelled, time.monotonic())
        return None


def _invalid_constant(value: str) -> None:
    raise ValueError(value)


def serve(args: argparse.Namespace) -> int:
    with ThreadPoolExecutor(max_workers=2) as pool:
        server = Server(args, pool)
        with suppress(SystemExit):  # Keep discovery available and retry the join on the next tool call.
            server.join()
        for line in sys.stdin.buffer:
            try:
                message = json.loads(line.decode("utf-8"), parse_constant=_invalid_constant)
            except (ValueError, RecursionError):
                server.write(None, _error(-32700, "Parse error."))
                continue
            server.receive(message)
        with server.lock:
            for name, event in server.pending.values():
                if name == "wait_for_mail":
                    event.set()
    return 0
