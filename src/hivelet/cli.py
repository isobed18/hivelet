"""``hivelet`` command line: run the localhost server, inspect it, attach to a durable session.

- ``hivelet up``      start the API + dashboard on ``127.0.0.1:8790``
- ``hivelet doctor``  check this computer; ``hivelet skill`` teaches your own CLI to lead a team
- ``hivelet status``  summarise projects, agents, sessions and per-provider quotas from a running server
- ``hivelet handoff`` queue stdin for a named teammate through the localhost message API
- ``hivelet receipt`` look up that message and its reply without sending it again
- ``hivelet ask|task|report|inbox|reply|wait|team``  mail between agents; identity comes from Hivelet
- ``hivelet join|leave|listen``  take part from a CLI session you opened yourself
- ``hivelet mcp``     serve tools over stdio for a local MCP client
- ``hivelet attach``  open an agent's exact native provider session in *this* terminal

``attach`` reads the store directly and never starts a managed process or creates a session.
"""

from __future__ import annotations

import argparse
import errno
import http.client
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from hivelet import __version__, decks, peers
from hivelet.access import load_token
from hivelet.lock import DatabaseLockError, real_database_path
from hivelet.server import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    build_attach_plan,
    default_db_path,
    default_home,
    discover_adapters,
    is_loopback,
)
from hivelet.setup import SKILL_FOLDERS, cmd_doctor, cmd_skill
from hivelet.store import NotFoundError, Store


def _default_port() -> int:
    value = os.environ.get("HIVELET_PORT", "")
    if value.isdecimal():
        return int(value)
    running = decks.running_ports(default_home())
    # With several decks running, any other choice would be a guess.
    return running[0] if running and DEFAULT_PORT not in running else DEFAULT_PORT


def _identity(parser: argparse.ArgumentParser) -> None:
    """Hivelet sets these for agents it launches. A joined session is found by its project folder."""
    parser.add_argument("--from", dest="sender", default=os.environ.get("HIVELET_AGENT"), help="your agent name")
    parser.add_argument("--project", default=os.environ.get("HIVELET_PROJECT"), help="project id or name")
    parser.add_argument("--port", type=int, default=None, help="local Hivelet port")
    parser.set_defaults(identify=True)


def _offline(port: int) -> str:
    command = "hivelet up" if port == DEFAULT_PORT else f"hivelet up --port {port}"
    return f"Hivelet did not answer on port {port}. Start it with `{command}`."


def _identify(args: argparse.Namespace) -> None:
    if args.port is None and ((args.sender and args.project) or os.environ.get("HIVELET_PORT")):
        args.port = _default_port()
    if args.sender and args.project:
        return
    problem = _offline(args.port or DEFAULT_PORT)
    ports = [args.port] if args.port else list(dict.fromkeys([*decks.running_ports(default_home()), DEFAULT_PORT]))
    for port in ports:
        args.port = port
        try:
            found = _call(args, "GET", "/api/whoami?" + urllib.parse.urlencode({"cwd": os.getcwd()}))
        except SystemExit as exc:
            if "Not accepted" in str(exc):
                problem = str(exc)
            continue
        args.sender, args.project = args.sender or found["agent"], args.project or found["project_id"]
        return
    raise SystemExit(problem)


def _body(parser: argparse.ArgumentParser) -> None:
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--body", help="message text (default: UTF-8 stdin)")
    source.add_argument("--file", type=Path, help="read the message from this UTF-8 file")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="hivelet", description="Local-first multi-provider CLI agent harness.")
    parser.add_argument("--version", action="version", version=f"hivelet {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    up = sub.add_parser("up", help="start the localhost API and dashboard")
    up.add_argument("--host", default=DEFAULT_HOST, help=f"bind address (default {DEFAULT_HOST})")
    up.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"port (default {DEFAULT_PORT})")
    up.add_argument("--db", type=Path, default=None, help="SQLite database path (default ~/.hivelet/hivelet.db)")
    up.add_argument(
        "--edit-root", type=Path, action="append",
        help="enable native Claude and Codex edits for this project root; repeat for more projects",
    )
    up.add_argument(
        "--full-access", action="store_true",
        help="with --edit-root: launch agents there with their CLI's own permission bypass (trusted machine only)",
    )

    up.add_argument(
        "--allow-host", action="append", default=[], metavar="NAME",
        help="also answer to this host name, for example your Tailscale name; such requests need the access token",
    )
    sub.add_parser("doctor", help="check that Git and the provider CLIs work on this computer")
    skill = sub.add_parser("skill", help="teach your own Claude Code or Codex to lead a team")
    skill.add_argument("--provider", choices=list(SKILL_FOLDERS), default="claude")

    access = sub.add_parser("access", help="show how your other devices sign in")
    access.add_argument("--rotate", action="store_true", help="replace the token; restart the server afterwards")
    access.add_argument("--host", action="append", default=[], metavar="NAME", help="host name to print a link for")

    peer = sub.add_parser("peer", help="connect agents on another Hivelet server")
    actions = peer.add_subparsers(dest="action", required=True)
    add = actions.add_parser("add", help="save or update a peer")
    add.add_argument("name")
    add.add_argument("url", help="HTTPS base URL or loopback HTTP URL")
    add.add_argument("--token-file", type=Path, help="file containing the other deck's access token")
    actions.add_parser("list", help="list peer names and URLs")
    remove = actions.add_parser("remove", help="forget a peer and its credentials")
    remove.add_argument("name")
    agent = actions.add_parser("agent", help="add a remote teammate to a local project")
    agent.add_argument("name", metavar="LOCALNAME")
    agent.add_argument("--peer", required=True)
    agent.add_argument("--agent", required=True, metavar="REMOTE")
    agent.add_argument("--remote-project", required=True)
    agent.add_argument("--project", required=True)
    agent.add_argument("--port", type=int, default=_default_port(), help="local Hivelet port")

    status = sub.add_parser("status", help="summarise a running Hivelet server")
    status.add_argument("--url", default=f"http://{DEFAULT_HOST}:{DEFAULT_PORT}", help="server base URL")
    status.add_argument("--project", default=None, help="limit to one project id")
    status.add_argument("--json", action="store_true", help="print the raw overview JSON")

    handoff = sub.add_parser("handoff", help="send UTF-8 stdin to a project teammate without waiting for a reply")
    handoff.add_argument("target", help="recipient agent name or id")
    handoff.add_argument("--from", dest="sender", required=True, help="sending agent name")
    handoff.add_argument("--project", required=True, help="shared project id or name")
    handoff.add_argument("--key", required=True, help="unique message key, reused when retrying the same handoff")
    handoff.add_argument("--thread", help="optional conversation label")
    handoff.add_argument("--model", help="explicit model for this turn")
    handoff.add_argument("--effort", help="explicit reasoning effort for this turn")
    handoff.add_argument("--port", type=int, default=DEFAULT_PORT, help="local Hivelet port")

    for intent, text in (
        ("ask", "ask a teammate a question; wakes them"),
        ("task", "give a teammate work; wakes them and reports back when done"),
        ("report", "send information that can wait; does not interrupt"),
    ):
        mail = sub.add_parser(intent, help=text)
        mail.add_argument("target", help="recipient agent name")
        mail.add_argument("--key", default=None, help="stable key when retrying the same message")
        mail.add_argument("--thread", help="optional conversation label")
        if intent == "task":
            mail.add_argument("--issue", type=int, default=None, help="link this task to a GitHub issue number")
            mail.add_argument("--again", action="store_true", help="allow handing out an already linked issue again")
        _body(mail)
        _identity(mail)
    inbox = sub.add_parser("inbox", help="read teammate mail that arrived while you work")
    _identity(inbox)
    reply = sub.add_parser("reply", help="answer a message read from the inbox")
    reply.add_argument("message_id")
    _body(reply)
    _identity(reply)
    wait = sub.add_parser("wait", help="wait briefly for the answer to a message you sent")
    wait.add_argument("message_id")
    wait.add_argument("--timeout", type=int, default=30, help="seconds, at most 60 (default 30)")
    _identity(wait)
    team = sub.add_parser("team", help="list this project's agents and what they are doing")
    _identity(team)
    add = sub.add_parser("add", help="add a teammate, or change the role, model or effort of an existing one")
    add.add_argument("name")
    add.add_argument("--provider", required=True, choices=("claude", "codex", "antigravity"))
    add.add_argument("--role", help="what this agent is responsible for")
    add.add_argument("--model", help="model id for its CLI (default: the CLI's own)")
    add.add_argument("--effort", dest="reasoning_effort", help="reasoning effort (default: the CLI's own)")
    _identity(add)
    remove = sub.add_parser("remove", help="stop a teammate and take it off the team; its history stays")
    remove.add_argument("name")
    _identity(remove)
    lead = sub.add_parser("lead", help="as the lead, hand the project to a teammate with a brief")
    lead.add_argument("name")
    lead.add_argument("--key", default=None, help="stable key when retrying the same handover")
    _body(lead)
    _identity(lead)
    issues = sub.add_parser("issues", help="list or inspect open GitHub issues for this project (read-only)")
    issues.add_argument("number", type=int, nargs="?", default=None, help="GitHub issue number to inspect")
    issues.add_argument("--watch", choices=("on", "off"), default=None, help="report new issues to the orchestrator")
    issues.add_argument("--limit", type=int, default=50, help="maximum open issues to list (default 50)")
    issues.add_argument("--project", default=os.environ.get("HIVELET_PROJECT"), help="project id or name")
    issues.add_argument("--from", dest="sender", default=os.environ.get("HIVELET_AGENT"), help="your agent name")
    issues.add_argument("--port", type=int, default=None, help="local Hivelet port")

    join = sub.add_parser("join", help="take part in this folder's project from the CLI session you are in")
    join.add_argument("name", help="agent name for this session, for example Lead")
    join.add_argument("--provider", default="claude", help="claude, codex or antigravity (default claude)")
    join.add_argument("--project", help="project id or name (default: the project of the current folder)")
    join.add_argument("--port", type=int, default=None, help="local Hivelet port")
    leave = sub.add_parser("leave", help="give this session back to Hivelet, which then runs its waiting mail")
    _identity(leave)
    listen = sub.add_parser("listen", help="wait until mail arrives for this joined session, then print it")
    listen.add_argument("--timeout", type=int, default=0, help="give up after this many seconds (default: never)")
    _identity(listen)

    mcp = sub.add_parser("mcp", help="serve Hivelet tools to an MCP client over stdio")
    _identity(mcp)
    mcp.set_defaults(identify=False)
    mcp.add_argument("--join", dest="name", metavar="NAME", help="join this folder's project on startup")
    mcp.add_argument("--provider", default="claude", help="provider for a new live agent (default claude)")

    checkpoint = sub.add_parser("checkpoint", help="save UTF-8 stdin for the current task or yield it to a successor")
    checkpoint.add_argument("message_id", help="original task id from status --json")
    checkpoint.add_argument("--from", dest="sender", required=True)
    checkpoint.add_argument("--project", required=True)
    checkpoint.add_argument("--key", required=True, help="stable key for this checkpoint revision")
    checkpoint.add_argument("--yield", dest="relinquish", action="store_true", help="yield after this turn")
    checkpoint.add_argument("--port", type=int, default=DEFAULT_PORT)

    receipt = sub.add_parser("receipt", help="look up one local handoff without sending it again")
    receipt.add_argument("message_id", help="message_id from the handoff receipt")
    receipt.add_argument("--port", type=int, default=DEFAULT_PORT, help="local Hivelet port")
    receipt.add_argument("--reply", action="store_true", help="write only the exact reply as UTF-8 when answered")

    attach = sub.add_parser("attach", help="resume an agent's native provider session in this terminal")
    attach.add_argument("target", help="agent name, agent id or session id")
    attach.add_argument("--project", default=None, help="project id or name (default: most recent session)")
    attach.add_argument("--db", type=Path, default=None, help="SQLite database path")
    attach.add_argument("--print-only", action="store_true", help="print the command instead of running it")
    return parser


def _bind_socket(host: str, port: int) -> socket.socket:
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    last_error: OSError | None = None
    for family, socktype, proto, _, sockaddr in infos:
        sock = socket.socket(family, socktype, proto)
        if os.name != "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        elif hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            sock.bind(sockaddr)
            sock.listen(128)
            sock.set_inheritable(False)
            return sock
        except OSError as exc:
            sock.close()
            last_error = exc
    assert last_error is not None
    raise last_error


def _error_detail(raw: bytes) -> str:
    try:
        data = json.loads(raw.decode("utf-8", errors="replace"))
    except ValueError:
        return ""
    if isinstance(data, dict) and data.get("detail"):
        return str(data["detail"])
    return ""


def cmd_up(args: argparse.Namespace) -> int:
    import uvicorn

    from hivelet.server import create_app

    if not is_loopback(args.host):
        print(
            f"warning: {args.host} is reachable from your network over plain HTTP. Other devices need the access "
            "token and a name given with --allow-host. Prefer a private tunnel such as Tailscale.", file=sys.stderr,
        )
    roots = args.edit_root or []
    if roots and (args.host not in ("127.0.0.1", "localhost", "::1") or not all(r.is_dir() for r in roots)):
        print("--edit-root requires a local directory and loopback host.", file=sys.stderr)
        return 2
    if args.full_access and not roots:
        print("--full-access requires --edit-root.", file=sys.stderr)
        return 2
    if args.full_access:
        print("warning: full access lets agents run any command in the edit root without prompts.", file=sys.stderr)
    db_path = args.db or default_db_path()
    try:
        token = load_token(default_home())
        app = create_app(
            db_path=db_path, edit_root=roots[0] if roots else None,
            extra_edit_roots=roots[1:], full_access=args.full_access, host=args.host, port=args.port,
            peer_home=default_home(), token=token, allowed_hosts=args.allow_host,
        )
    except DatabaseLockError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (sqlite3.Error, OSError) as exc:
        detail = getattr(exc, "strerror", None) or str(exc)
        print(f"Could not open Hivelet storage ({db_path}): {detail}.", file=sys.stderr)
        return 1
    try:
        sock = _bind_socket(args.host, args.port)
    except OSError as exc:
        app.state.runtime.shutdown()
        in_use = exc.errno in (errno.EADDRINUSE, 10048, 10013) or getattr(exc, "winerror", None) in (10048, 10013)
        if in_use:
            print(f"Port {args.port} on {args.host} is already in use. Choose another with --port.", file=sys.stderr)
        else:
            print(f"Could not bind {args.host}:{args.port}: {exc.strerror or exc}.", file=sys.stderr)
        return 1
    actual_port = sock.getsockname()[1]
    app.state.runtime.port = actual_port
    app.state.runtime.set_server_url(f"http://{args.host}:{actual_port}")
    try:
        decks.register(default_home(), db_path, actual_port)
    except OSError as exc:
        sock.close()
        app.state.runtime.shutdown()
        print(f"Could not update {default_home()}: {exc.strerror or exc}.", file=sys.stderr)
        return 1
    print(f"Hivelet {__version__} on http://{args.host}:{actual_port}", flush=True)
    # No access log: sign-in links carry the access token in the query string.
    config = uvicorn.Config(app, host=args.host, port=actual_port, log_level="info", access_log=False)
    server = uvicorn.Server(config)
    try:
        server.run(sockets=[sock])
    finally:
        sock.close()
    return 0


def cmd_access(args: argparse.Namespace) -> int:
    try:
        if args.rotate:
            (default_home() / "access-token").unlink(missing_ok=True)
        token = load_token(default_home())
    except OSError as exc:
        print(f"Could not read or write access token in {default_home()}: {exc.strerror or exc}.", file=sys.stderr)
        return 1
    for host in args.host:
        _say(f"https://{host}/?token={token}")
    if not args.host:
        _say(token)
    print("Anyone with this token can run agents here. Start the server with --allow-host for each name.",
          file=sys.stderr)
    return 0


def cmd_peer(args: argparse.Namespace) -> int:
    home = default_home()
    try:
        if args.action == "agent":
            _call(args, "POST", "/api/peer-agents", {
                "name": args.name, "peer": args.peer, "agent": args.agent,
                "remote_project": args.remote_project, "project": args.project,
            })
        elif args.action == "list":
            for name, peer in sorted(peers.load(home).items()):
                _say(f"{name}  {peer.url}")
        elif args.action == "remove":
            peers.save(home, args.name, None)
        else:
            token = args.token_file.read_text(encoding="utf-8-sig").strip() if args.token_file else None
            peers.save(home, args.name, peers.Peer(args.url, token))
    except (OSError, UnicodeError, subprocess.SubprocessError):
        raise SystemExit("Cannot read the token file or save private peer settings.") from None
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    return 0


def fetch_overview(url: str, project: str | None = None, timeout: float = 10.0) -> dict[str, Any]:
    endpoint = url.rstrip("/") + "/api/overview"
    if project:
        endpoint += "?" + urllib.parse.urlencode({"project_id": project})
    with urllib.request.urlopen(endpoint, timeout=timeout) as response:  # localhost API only
        return json.loads(response.read().decode("utf-8"))


def format_overview(data: dict[str, Any]) -> str:
    lines = []
    projects = data.get("projects", [])
    lines.append(f"Projects ({len(projects)})")
    for p in projects:
        lines.append(f"  {p['name']}  [{p['id']}]  {p.get('root_path') or '-'}")
    agents = data.get("agents", [])
    lines.append(f"Agents ({len(agents)})")
    for a in agents:
        model = "" if a["provider"] == "remote" else " model=" + (a.get("model") or "provider default")
        lines.append(
            f"  {a['name']:<20} {a['provider']:<12} {a['status']:<8}{model}"
            f"  session={a.get('session_id') or '-'} ({a.get('session_state') or 'none'})"
        )
        if a.get("current_task"):
            lines.append(f"      task: {a['current_task']}")
    quotas = data.get("quotas", [])
    lines.append(f"Quotas ({len(quotas)}, per provider/account, never blended)")
    for q in quotas:
        pct = "-" if q.get("remaining_pct") is None else f"{q['remaining_pct']:.0f}% left"
        lines.append(f"  {q['provider']:<12} {q['account_label']:<12} {q['status']:<9} {pct:<10} {q.get('note') or ''}")
    return "\n".join(lines)


def cmd_status(args: argparse.Namespace) -> int:
    try:
        data = fetch_overview(args.url, args.project)
    except urllib.error.HTTPError as exc:
        detail = _error_detail(exc.read())
        print(f"Not accepted: {detail or f'HTTP {exc.code}'}", file=sys.stderr)
        return 1
    except (urllib.error.URLError, OSError):
        print(f"Hivelet is not reachable at {args.url}. Start it with `hivelet up`.", file=sys.stderr)
        return 1
    print(json.dumps(data, indent=2) if args.json else format_overview(data))
    return 0


def cmd_handoff(args: argparse.Namespace) -> int:
    """Post once to loopback. Never follow redirects or wait on another agent's turn."""
    if not args.key.strip() or not args.project.strip():
        print("An explicit project and non-empty handoff key are required.", file=sys.stderr)
        return 2
    path = f"/api/agents/{urllib.parse.quote(args.target, safe='')}/messages"
    connection = http.client.HTTPConnection(DEFAULT_HOST, args.port, timeout=10)
    try:
        payload = {
            "body": sys.stdin.buffer.read().decode("utf-8"),
            "project_id": args.project,
            "sender": args.sender,
            "channel": "agent",
            "thread_ref": args.thread,
            "idempotency_key": args.key,
            "model_override": args.model,
            "reasoning_effort": args.effort,
        }
        connection.request("POST", path, json.dumps(payload), {"Content-Type": "application/json"})
        response = connection.getresponse()
        if response.status != 200:
            detail = _error_detail(response.read())
            suffix = f": {detail}" if detail else ""
            print(f"Handoff rejected (HTTP {response.status}){suffix}.", file=sys.stderr)
            return 1
        data = json.loads(response.read())
        message = data["message"]
        receipt = {
            "message_id": message["id"],
            "delivery_state": message["delivery_state"],
            "deduplicated": data["deduplicated"],
        }
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError):
        print("No valid handoff receipt. Check the local server and retry with the same key.", file=sys.stderr)
        return 1
    finally:
        connection.close()
    print(json.dumps(receipt))
    return int(receipt["delivery_state"] == "failed")


def _call(args: argparse.Namespace, method: str, path: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """One loopback request. Exits with the server's own explanation when it refuses."""
    timeout = 60
    if deadline := getattr(args, "deadline", None):
        timeout = max(0.01, min(timeout, deadline - time.monotonic()))
    connection = http.client.HTTPConnection(DEFAULT_HOST, args.port, timeout=timeout)
    try:
        connection.request(method, path, json.dumps(payload) if payload is not None else None,
                           {"Content-Type": "application/json"})
        response = connection.getresponse()
        data = json.loads(response.read())
        if not isinstance(data, dict):
            raise ValueError("Expected a JSON object")
    except (OSError, http.client.HTTPException, ValueError) as exc:
        raise SystemExit(_offline(args.port)) from exc
    finally:
        connection.close()
    if not 200 <= response.status < 300:
        raise SystemExit(f"Not accepted: {data.get('detail', response.status)}")
    return data


def _quoted(value: str) -> str:
    return urllib.parse.quote(value, safe="")


def _text(args: argparse.Namespace) -> str:
    if args.body is not None:
        return args.body
    try:
        raw = args.file.read_bytes() if args.file else sys.stdin.buffer.read()
    except OSError as exc:
        raise SystemExit(f"Could not read {args.file}: {exc.strerror or exc}.") from None
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise SystemExit("The message must be UTF-8. Write it to a UTF-8 file and use --file.") from None


def _say(text: str) -> None:
    sys.stdout.buffer.write((text + "\n").encode("utf-8"))


def _send(args: argparse.Namespace, to: str, text: str, kind: str, key: str | None = None,
          thread: str | None = None, **extra: Any) -> dict[str, Any]:
    if to.casefold() == "operator":
        if kind != "report":
            raise SystemExit("The operator cannot be woken. End your turn with the question, or send a report.")
        sent = _call(args, "POST", f"/api/projects/{_quoted(args.project)}/results",
                     {"sender": args.sender, "body": text, "key": key or uuid4().hex})
        return {"message": {**sent["message"], "recipient": "the operator"}, "deduplicated": False}
    return _call(args, "POST", f"/api/agents/{_quoted(to)}/messages", {
        "body": text, "project_id": args.project, "sender": args.sender, "channel": "agent",
        "intent": kind, "thread_ref": thread, "idempotency_key": key or f"mail:{uuid4().hex}", **extra,
    })


def cmd_mail(args: argparse.Namespace) -> int:
    extra: dict[str, Any] = {}
    if getattr(args, "issue", None) is not None:
        extra = {"issue_number": args.issue, "issue_again": args.again}
    elif getattr(args, "again", False):
        raise SystemExit("--again requires --issue.")
    message = _send(args, args.target, _text(args), args.command, args.key, args.thread, **extra)["message"]
    follow = (
        "It is shown in the dashboard." if args.target.casefold() == "operator" else {
            "ask": "You are woken when they answer. Do not wait for it.",
            "task": "You are woken when it is done.",
            "report": "They will see it at their next turn.",
        }[args.command]
    )
    _say(f"Sent {args.command} {message['id']} to {message['recipient']}. {follow}")
    return 0


def _inbox(args: argparse.Namespace) -> dict[str, Any]:
    query = urllib.parse.urlencode({"project_id": args.project})
    return _call(args, "POST", f"/api/agents/{_quoted(args.sender)}/inbox?{query}")


def cmd_inbox(args: argparse.Namespace) -> int:
    data = _inbox(args)
    if data["guide"]:
        _say(data["guide"] + "\n")
    if data["notice"]:
        _say(data["notice"] + "\n")
    if not data["messages"]:
        _say("No new mail.")
    for item in data["messages"]:
        _say(f"--- {item['intent']} from {item['from']}, {item['id']}\n{item['body']}")
        if item["needs_reply"]:
            _say(f"(Answer with: hivelet reply {item['id']} --body \"...\")")
        _say("")
    return 0


def _reply(args: argparse.Namespace, message_id: str, text: str) -> None:
    _call(args, "POST", f"/api/messages/{_quoted(message_id)}/reply", {"sender": args.sender, "body": text})


def cmd_reply(args: argparse.Namespace) -> int:
    _reply(args, args.message_id, _text(args))
    _say("Answer delivered.")
    return 0


def cmd_wait(args: argparse.Namespace) -> int:
    path = f"/api/messages/{_quoted(args.message_id)}/collect?" + urllib.parse.urlencode({"agent": args.sender})
    end = time.monotonic() + max(1, min(args.timeout, 60))
    while True:
        data = _call(args, "POST", path)
        if data["done"]:
            _say(data["reply"] or data["error"] or f"({data['state']}, no text)")
            return int(data["state"] == "failed")
        if data["mail"]:
            _say(f"No answer yet ({data['state']}), but {data['mail']} message(s) need you first. Run: hivelet inbox")
            return 3
        if time.monotonic() >= end:
            _say(f"No answer yet ({data['state']}). Do not wait again. Do other work or end your turn; "
                 "the answer wakes you.")
            return 3
        time.sleep(2)


def _overview(args: argparse.Namespace, project: str) -> dict[str, Any]:
    query = urllib.parse.urlencode({"project_id": project, "include_quotas": "false"})
    return _call(args, "GET", f"/api/overview?{query}")


def _join(args: argparse.Namespace) -> dict[str, Any]:
    """Register the current CLI session. Creates the project and the agent only when they are missing."""
    if args.port is None:
        args.port = _default_port()
    projects = _call(args, "GET", "/api/projects")["projects"]
    here = Path.cwd().resolve()
    if args.project:
        project = next((p for p in projects if args.project in (p["id"], p["name"])), None)
        if project is None:
            raise SystemExit(f"No project called {args.project}.")
    else:
        project = next((p for p in projects if p["root_path"] and Path(p["root_path"]).resolve() == here), None)
        if project is None:
            project = _call(args, "POST", "/api/projects", {"name": here.name, "root_path": str(here)})["project"]
    team = _overview(args, project["id"])["agents"]
    if not any(a["name"].casefold() == args.name.casefold() for a in team):
        _call(args, "POST", f"/api/projects/{_quoted(project['id'])}/agents",
              {"agents": [{"name": args.name, "provider": args.provider, "role": "Orchestrator, run by the operator"}]})
    _call(args, "PUT", f"/api/agents/{_quoted(args.name)}/live", {"project_id": project["id"], "live": True})
    if project["orchestrator"] is None:
        _call(args, "PUT", f"/api/projects/{_quoted(project['id'])}/orchestrator", {"agent": args.name})
    return project


def cmd_join(args: argparse.Namespace) -> int:
    project = _join(args)
    _say(f"Joined {project['name']} as {args.name}. Hivelet will not start a second copy of this session.\n"
         "Run `hivelet team` to see the others and `hivelet listen` in the background to be woken by mail.")
    return 0


def cmd_leave(args: argparse.Namespace) -> int:
    data = _call(args, "PUT", f"/api/agents/{_quoted(args.sender)}/live", {"project_id": args.project, "live": False})
    if data.get("changed", True):
        _say(f"{args.sender} left. Hivelet runs its turns again.")
    else:
        _say(f"{args.sender} is not joined as a live session.")
    return 0


def _waiting(args: argparse.Namespace) -> bool:
    path = f"/api/agents/{_quoted(args.sender)}/waiting?" + urllib.parse.urlencode({"project_id": args.project})
    return _call(args, "GET", path)["ready"]


def cmd_listen(args: argparse.Namespace) -> int:
    """Ends when there is mail, so a CLI that reports finished background commands is woken by it."""
    started = last_seen = time.monotonic()
    seen_once = False
    while True:
        try:
            ready = _waiting(args)
            last_seen = time.monotonic()
            seen_once = True
        except SystemExit as exc:
            # A restart of Hivelet must not end the wait, but an initial offline server, refusal or long outage must.
            if not seen_once or "Not accepted" in str(exc) or time.monotonic() - last_seen > 900:
                raise
            ready = False
        if ready:
            return cmd_inbox(args)
        if args.timeout and time.monotonic() - started >= args.timeout:
            _say("No mail yet.")
            return 3
        time.sleep(3)


def _quota_line(item: dict[str, Any]) -> str:
    parts = []
    # Antigravity has limits of the same length for several model groups, so each one is named.
    for window in item.get("windows", []):
        minutes = window.get("minutes")
        length = {300: "5-hour window", 10080: "week"}.get(minutes, f"{minutes} min") if minutes else ""
        label = " ".join(filter(None, (window.get("label"), length)))
        if window.get("remaining_pct") is not None:
            reset = f", resets {_local(window['reset_at'])}" if window.get("reset_at") else ""
            parts.append(f"{label} {window['remaining_pct']:g}% left{reset}")
    if not parts and item.get("remaining_pct") is not None:
        reset = f", resets {item['reset_at']}" if item.get("reset_at") else ""
        parts.append(f"{item['remaining_pct']:g}% left{reset}")
    account = "" if item["account_label"] == "default" else f" [{item['account_label']}]"
    stale = " (old reading)" if item.get("is_stale") else ""
    return f"{item['provider']}{account} quota: {'; '.join(parts) or item['summary']}{stale}"


def _local(value: str) -> str:
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone()
    except ValueError:
        return value
    return moment.strftime("%H:%M" if moment.date() == datetime.now().astimezone().date() else "%a %d %b %H:%M")


def _team_lines(args: argparse.Namespace) -> Iterator[str]:
    data = _overview(args, args.project)
    for item in _call(args, "GET", "/api/quotas")["quotas"]:
        yield _quota_line(item)
    for item in next((p.get("usage", []) for p in data["projects"] if args.project in (p["id"], p["name"])), []):
        if item["max_pct"] is not None:
            yield (f"{item['provider']} budget: about {item['used_pct']:g}% used of {item['max_pct']:g}% allowed "
                   f"in this 5-hour window{' (reached: use another provider)' if item['reached'] else ''}")
    for agent in data["agents"]:
        marks = [agent["provider"], agent["status"]]
        marks += ["orchestrator"] if agent["is_orchestrator"] else []
        marks += ["live session"] if agent.get("live") else []
        marks += ["you"] if agent["name"].casefold() == args.sender.casefold() else []
        yield f"{agent['name']} ({', '.join(marks)}): {agent.get('role') or 'no role set'}"
        if agent["current_task"]:
            yield f"    {'now' if agent['status'] == 'active' else 'last'}: {agent['current_task']}"


def cmd_team(args: argparse.Namespace) -> int:
    for line in _team_lines(args):
        _say(line)
    return 0


def _add(args: argparse.Namespace, **spec: str | None) -> dict[str, Any]:
    spec = {key: value for key, value in spec.items() if value is not None}
    return _call(args, "POST", f"/api/projects/{_quoted(args.project)}/agents", {"agents": [spec]})["agents"][0]


def cmd_add(args: argparse.Namespace) -> int:
    agent = _add(args, name=args.name, provider=args.provider, role=args.role, model=args.model,
                 reasoning_effort=args.reasoning_effort)
    _say(f"{agent['name']} ({agent['provider']}) is on the team. Give it work: hivelet task {agent['name']} "
         "--body \"...\"")
    return 0


def cmd_remove(args: argparse.Namespace) -> int:
    agent = next((a for a in _overview(args, args.project)["agents"]
                  if a["name"].casefold() == args.name.casefold()), None)
    if agent is None:
        raise SystemExit(f"No agent called {args.name} in this project. See hivelet team.")
    _call(args, "DELETE", f"/api/projects/{_quoted(args.project)}/agents/{_quoted(agent['id'])}", {})
    _say(f"{agent['name']} was removed.")
    return 0


def _hand_over(args: argparse.Namespace, name: str, text: str, key: str | None = None) -> str:
    message = _call(args, "POST", f"/api/projects/{_quoted(args.project)}/lead",
                    {"sender": args.sender, "to": name, "body": text, "key": key or uuid4().hex})["message"]
    return (f"{message['recipient']} leads the project now. Answers to work you gave out go there. "
            "End your turn and say in one line that you handed over.")


def cmd_lead(args: argparse.Namespace) -> int:
    _say(_hand_over(args, args.name, _text(args), args.key))
    return 0


def cmd_issues(args: argparse.Namespace) -> int:
    from hivelet.issues import run_cli

    if not args.project:
        _identify(args)
    elif args.port is None:
        args.port = _default_port()
    return run_cli(args, _call, _say)


def cmd_checkpoint(args: argparse.Namespace) -> int:
    connection = http.client.HTTPConnection(DEFAULT_HOST, args.port, timeout=10)
    try:
        path = "/api/messages/" + urllib.parse.quote(args.message_id, safe="") + "/checkpoints"
        data = {
            "sender": args.sender, "project": args.project, "key": args.key,
            "body": sys.stdin.buffer.read().decode("utf-8"), "relinquish": args.relinquish,
        }
        connection.request("POST", path, json.dumps(data), {"Content-Type": "application/json"})
        response = connection.getresponse()
        if response.status != 200:
            detail = _error_detail(response.read())
            suffix = f": {detail}" if detail else ""
            print(f"Checkpoint rejected (HTTP {response.status}){suffix}.", file=sys.stderr)
            return 1
        receipt = json.loads(response.read())
        if receipt["saved"] is not True or receipt["succession_requested"] is not args.relinquish:
            raise ValueError("Invalid checkpoint receipt")
        print(json.dumps({"saved": True, "succession_requested": args.relinquish}))
        return 0
    except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError):
        print("Checkpoint unconfirmed. Retry with the same key.", file=sys.stderr)
        return 1
    finally:
        connection.close()


def cmd_receipt(args: argparse.Namespace) -> int:
    connection = http.client.HTTPConnection(DEFAULT_HOST, args.port, timeout=10)
    try:
        connection.request("GET", "/api/messages/" + urllib.parse.quote(args.message_id, safe=""))
        response = connection.getresponse()
        if response.status != 200:
            detail = _error_detail(response.read())
            suffix = f": {detail}" if detail else ""
            print(f"Could not retrieve receipt (HTTP {response.status}){suffix}.", file=sys.stderr)
            return 1
        message = json.loads(response.read())["message"]
        state, reply = message["delivery_state"], message["reply_body"]
        if message["id"] != args.message_id or state not in ("queued", "delivered", "answered", "failed"):
            raise ValueError("Unexpected receipt")
        if args.reply:
            if state != "answered" or not isinstance(reply, str):
                print(f"No reply available ({state}).", file=sys.stderr)
                return 2 if state in ("queued", "delivered") else 1
            sys.stdout.buffer.write(reply.encode("utf-8"))
        else:
            print(json.dumps(message))
        return int(state == "failed")
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError):
        print("No valid receipt from the local Hivelet server.", file=sys.stderr)
        return 1
    finally:
        connection.close()


def cmd_attach(args: argparse.Namespace) -> int:
    db = args.db or default_db_path()
    if not Path(db).is_file():
        print(f"No Hivelet database at {db}.", file=sys.stderr)
        return 1
    try:
        real_db = real_database_path(db)
    except DatabaseLockError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    adapters, _ = discover_adapters()
    with Store(real_db) as store:
        project_id = None
        if args.project:
            project = store.get_project_by_name(args.project)
            project_id = project.id if project else args.project
        try:
            plan = build_attach_plan(store, args.target, project_id=project_id, adapters=adapters)
        except NotFoundError as exc:
            print(str(exc), file=sys.stderr)
            return 1
    native = plan.pop("_plan", None)

    if not plan.get("supported"):
        print(f"Cannot attach: {plan.get('note')}", file=sys.stderr)
        return 2
    if args.print_only:
        print(plan["command_str"])
        print(f"cwd: {plan['cwd']}")
        return 0
    if plan.get("active_turn_running"):
        print(plan.get("note"), file=sys.stderr)
        return 2
    print(f"Attaching to {plan.get('agent_name')} ({plan.get('provider')}) in {plan['cwd']}", file=sys.stderr)
    try:
        if native and native.profile:
            from hivelet.attach import run_interactive_attach

            return run_interactive_attach(native)
        return subprocess.call(plan["command"], cwd=plan["cwd"])
    except FileNotFoundError:
        exe = (native.command[0] if native and native.command else plan["command"][0])
        print(f"Provider CLI {exe!r} is not installed or not on PATH.", file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"Could not start provider CLI: {exc.strerror or exc}.", file=sys.stderr)
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "mcp":
            from hivelet.mcp import serve

            return serve(args)
        if getattr(args, "identify", False):
            _identify(args)
        handlers = {
            "doctor": cmd_doctor, "skill": cmd_skill,
            "up": cmd_up, "peer": cmd_peer, "status": cmd_status, "access": cmd_access, "attach": cmd_attach,
            "ask": cmd_mail, "task": cmd_mail, "report": cmd_mail, "inbox": cmd_inbox, "reply": cmd_reply,
            "wait": cmd_wait, "team": cmd_team, "issues": cmd_issues,
            "add": cmd_add, "remove": cmd_remove, "lead": cmd_lead,
            "join": cmd_join, "leave": cmd_leave, "listen": cmd_listen,
            "handoff": cmd_handoff, "receipt": cmd_receipt, "checkpoint": cmd_checkpoint,
        }
        return handlers[args.command](args)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
