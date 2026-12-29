"""Who may talk to the server.

A browser on this computer can be made to send requests to 127.0.0.1 by any web page, so being local is not
enough. Three rules, checked before any route runs:

1. The Host header must be a name this server is meant to have. This stops DNS rebinding.
2. A request a web page can cause (it carries Origin or Sec-Fetch-Site) must come from the dashboard itself.
3. Anything that is not plain loopback, meaning another client address or an ``--allow-host`` name, needs the
   access token. That includes a local tunnel or proxy that publishes the server under another name.

Local processes stay trusted, as they already run as this user.
"""

from __future__ import annotations

import ipaddress
import os
import re
import secrets
from collections.abc import Iterable
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit

from starlette.datastructures import Headers
from starlette.responses import JSONResponse, RedirectResponse

from hivelet.slack_surface import SIGNING_SECRET_ENV

COOKIE = "hivelet_token"
LOCAL_NAMES = frozenset({"localhost", "127.0.0.1", "::1"})
# Slack signs its requests itself, see slack_surface.py.
SIGNED_PATHS = frozenset({"/api/slack/events"})
# A proxy that rewrites Host to localhost still leaves one of these, or an X-Forwarded-* header.
FORWARDED = ("forwarded", "x-real-ip", "via", "cf-connecting-ip", "true-client-ip")
_HOST = re.compile(r"(\[[0-9a-fA-F:]+\]|[A-Za-z0-9.-]+)(:[0-9]{1,5})?")


def _hostname(host: str) -> str | None:
    match = _HOST.fullmatch(host)
    return match[1].strip("[]").casefold() if match else None


def _proxied(headers: Headers) -> bool:
    return any(key in headers for key in FORWARDED) or any(key.startswith("x-forwarded-") for key in headers)


def _https(scope, headers: Headers) -> bool:
    return (scope.get("scheme") in ("https", "wss") or headers.get("x-forwarded-proto") == "https"
            or "proto=https" in headers.get("forwarded", "").casefold())


def _loopback(address: str) -> bool:
    try:
        return ipaddress.ip_address(address).is_loopback
    except ValueError:
        return False


def load_token(home: Path) -> str:
    """The access token for other devices, created on first use and readable by this user only."""
    path = home / "access-token"
    if path.is_file() and (token := path.read_text(encoding="ascii").strip()):
        return token
    home.mkdir(parents=True, exist_ok=True)
    token = secrets.token_urlsafe(32)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="ascii") as file:
        file.write(token)
    return token


class Guard:
    """ASGI middleware. It also covers websockets, which FastAPI's http middleware does not see."""

    def __init__(self, app, *, token: str | None = None, allowed_hosts: Iterable[str] = ()) -> None:
        self.app = app
        self.token = token
        self.allowed = frozenset(name.casefold() for name in allowed_hosts)

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        host = headers.get("host", "")
        name = _hostname(host)
        client = (scope.get("client") or ("", 0))[0]
        local = name in LOCAL_NAMES and _loopback(client) and not _proxied(headers)
        signed = scope["path"] in SIGNED_PATHS and bool(os.environ.get(SIGNING_SECRET_ENV))
        if signed:
            await self.app(scope, receive, send)
            return
        if not local and name not in self.allowed:
            await self._refuse(scope, receive, send, 403, "This Hivelet server does not answer to that host name.")
            return
        if not self._same_origin(scope, headers, host):
            await self._refuse(scope, receive, send, 403, "Requests from other web pages are not accepted.")
            return
        if not local:
            query = dict(parse_qsl(scope.get("query_string", b"").decode("latin-1")))
            page = scope["type"] == "http" and scope["method"] == "GET" and scope["path"] == "/"
            if page and self._valid(query.get("token")):
                await self._sign_in(scope, receive, send, query, secure=_https(scope, headers))
                return
            if not self._valid(self._presented(headers)):
                await self._refuse(scope, receive, send, 401, "Open the sign-in link printed by `hivelet access`.")
                return
        await self.app(scope, receive, send)

    @staticmethod
    def _same_origin(scope, headers: Headers, host: str) -> bool:
        origin = headers.get("origin")
        if origin is not None and (origin == "null" or urlsplit(origin).netloc.casefold() != host.casefold()):
            return False
        if headers.get("sec-fetch-site") in (None, "same-origin", "none"):
            return True
        # Following a link to the dashboard page is fine. Reaching the API that way is not.
        return (scope["type"] == "http" and scope["method"] == "GET" and scope["path"] == "/"
                and headers.get("sec-fetch-mode") == "navigate")

    @staticmethod
    def _presented(headers: Headers) -> str | None:
        scheme, _, value = headers.get("authorization", "").partition(" ")
        if scheme.casefold() == "bearer" and value:
            return value.strip()
        for part in headers.get("cookie", "").split(";"):
            name, _, value = part.strip().partition("=")
            if name == COOKIE:
                return value
        return None

    def _valid(self, value: str | None) -> bool:
        return bool(self.token and value) and secrets.compare_digest(value.encode(), self.token.encode())

    async def _sign_in(self, scope, receive, send, query: dict[str, str], *, secure: bool) -> None:
        """Move the token from the link into a cookie, so it does not stay in the address bar."""
        query.pop("token")
        response = RedirectResponse("/" + (f"?{urlencode(query)}" if query else ""), status_code=303)
        response.set_cookie(COOKIE, self.token, max_age=90 * 86400, httponly=True, samesite="strict", secure=secure)
        response.headers["Referrer-Policy"] = "no-referrer"
        await response(scope, receive, send)

    @staticmethod
    async def _refuse(scope, receive, send, status: int, detail: str) -> None:
        if scope["type"] == "websocket":
            await receive()
            await send({"type": "websocket.close", "code": 1008})
            return
        await JSONResponse({"detail": detail}, status_code=status)(scope, receive, send)


__all__ = ["Guard", "load_token"]
