"""Optional Slack messaging surface: inbound Slack events -> explicit-recipient Hivelet messages.

Slack is just another surface. It never owns session identity: every event lands in the recipient
agent's durable ``(agent, project)`` session exactly like a UI or CLI message.

Recipient resolution is explicit only:

1. an ``agent`` field on the event payload, or
2. an ``@<agent_name>`` address at the very start of the text (after any leading Slack bot mention
   tokens such as ``<@U012ABC>``).

The rest of the text is never scanned for agent or provider names. With an ``agent`` field the text is
passed through verbatim; with an ``@name`` address only that leading address is removed and the
remainder is passed through verbatim.

Slack's own event identity ``(channel, ts)`` becomes the idempotency key, so Slack retries and
reconnect redeliveries never create a second turn.

No tokens or secrets live in code. If ``HIVELET_SLACK_SIGNING_SECRET`` is set, request signatures
are verified (HMAC-SHA256, 5 minute replay window). Replies are not posted back to Slack here.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from hivelet.router import MessageRouter

if TYPE_CHECKING:
    from hivelet.server import HiveletRuntime

SIGNING_SECRET_ENV = "HIVELET_SLACK_SIGNING_SECRET"
PROJECT_ENV = "HIVELET_SLACK_PROJECT"
MAX_CLOCK_SKEW_SECONDS = 300

# Leading Slack user/bot mention tokens, then an explicit "@agent" address and its separator.
_ADDRESS_RE = re.compile(r"^\s*(?:<@[A-Z0-9]+(?:\|[^>]*)?>\s*)*@(?P<agent>[A-Za-z0-9][A-Za-z0-9._-]*)[:,]?(?:\s+|$)")


@dataclass(frozen=True)
class SlackRoute:
    agent: str
    body: str


def explicit_route(event: Mapping[str, Any]) -> SlackRoute | None:
    """Return the explicit recipient and body for an event, or None when no recipient is explicit."""
    text = event.get("text")
    if not isinstance(text, str):
        return None
    agent = event.get("agent")
    if isinstance(agent, str) and agent.strip():
        return SlackRoute(agent=agent.strip(), body=text)
    match = _ADDRESS_RE.match(text)
    if match is None:
        return None
    return SlackRoute(agent=match.group("agent"), body=text[match.end() :])


def verify_signature(
    secret: str, *, timestamp: str | None, signature: str | None, raw_body: bytes, now: float | None = None
) -> bool:
    """Slack v0 request signing: ``v0=HMAC_SHA256(secret, "v0:{ts}:{body}")``."""
    if not timestamp or not signature:
        return False
    try:
        ts = int(timestamp)
    except ValueError:
        return False
    if abs((time.time() if now is None else now) - ts) > MAX_CLOCK_SKEW_SECONDS:
        return False
    base = b"v0:" + timestamp.encode("ascii") + b":" + raw_body
    expected = "v0=" + hmac.new(secret.encode("utf-8"), base, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


class SlackSurface:
    """Translate Slack Events API payloads into ``runtime.send_message`` calls."""

    def __init__(self, runtime: HiveletRuntime, *, project: str | None = None) -> None:
        self.runtime = runtime
        self._project = project

    @property
    def project(self) -> str | None:
        return (
            self._project or getattr(self.runtime, "slack_default_project", None) or os.environ.get(PROJECT_ENV) or None
        )

    def handle(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        kind = payload.get("type")
        if kind == "url_verification":
            return {"challenge": payload.get("challenge", "")}
        if kind != "event_callback":
            return {"ok": False, "ignored": f"unsupported payload type {kind!r}"}
        event = payload.get("event")
        if not isinstance(event, Mapping):
            return {"ok": False, "ignored": "missing event"}
        return self.handle_event(event)

    def handle_event(self, event: Mapping[str, Any]) -> dict[str, Any]:
        if event.get("type") not in ("app_mention", "message"):
            return {"ok": False, "ignored": f"unsupported event type {event.get('type')!r}"}
        if event.get("bot_id") or event.get("subtype"):
            return {"ok": False, "ignored": "bot or system message"}  # never loop on our own output
        channel, ts = event.get("channel"), event.get("ts")
        if not channel or not ts:
            return {"ok": False, "ignored": "event has no channel/ts identity"}
        route = explicit_route(event)
        if route is None:
            return {"ok": False, "ignored": "no explicit recipient (use the agent field or a leading @agent)"}
        project = event.get("hivelet_project") or self.project
        if not project:
            return {"ok": False, "ignored": f"no Hivelet project configured (set {PROJECT_ENV})"}

        result = self.runtime.send_message(
            route.agent,
            route.body,
            project_id=str(project),
            sender=f"slack:{event.get('user') or 'unknown'}",
            idempotency_key=MessageRouter.idempotency_key("slack", str(channel), str(ts)),
            channel="slack",
            thread_ref=str(event.get("thread_ts") or ts),
            is_dm=event.get("channel_type") == "im",
        )
        return {
            "ok": True,
            "agent": route.agent,
            "message_id": result["message"]["id"],
            "session_id": result["session"]["id"],
            "deduplicated": result["deduplicated"],
            "dispatched": result["dispatched"],
        }


def register_slack_routes(app: FastAPI, runtime: HiveletRuntime, *, project: str | None = None) -> SlackSurface:
    """Mount ``POST /api/slack/events``. Harmless when Slack is not configured."""
    surface = SlackSurface(runtime, project=project)

    @app.post("/api/slack/events")
    async def slack_events(request: Request) -> JSONResponse:
        raw = await request.body()
        secret = os.environ.get(SIGNING_SECRET_ENV)
        if secret and not verify_signature(
            secret,
            timestamp=request.headers.get("X-Slack-Request-Timestamp"),
            signature=request.headers.get("X-Slack-Signature"),
            raw_body=raw,
        ):
            return JSONResponse({"detail": "invalid Slack signature"}, status_code=401)
        try:
            payload = json.loads(raw or b"{}")
        except ValueError:
            return JSONResponse({"detail": "invalid JSON"}, status_code=400)
        if not isinstance(payload, dict):
            return JSONResponse({"detail": "invalid payload"}, status_code=400)
        # send_message does blocking store work; keep it off the event loop.
        return JSONResponse(await run_in_threadpool(surface.handle, payload))

    app.state.slack_surface = surface
    return surface
