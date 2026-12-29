"""Private endpoints for other decks. Only the local CLI writes this file."""

from __future__ import annotations

import http.client
import ipaddress
import json
import os
import re
import ssl
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote, urlsplit


@dataclass(frozen=True)
class Peer:
    url: str
    token: str | None = field(default=None, repr=False)

    def __post_init__(self):
        try:
            url = urlsplit(self.url)
            host = url.hostname
            port = url.port
        except ValueError:
            raise ValueError("Invalid peer URL.") from None
        if (not host or url.path not in ("", "/") or port == 0
                or not re.fullmatch(r"(?:\[[0-9a-fA-F:.]+\]|[a-zA-Z0-9.-]+)(?::[0-9]{1,5})?", url.netloc)
                or re.search(r"[\s?#\\%\x00-\x1f\x7f]", self.url)):
            raise ValueError("Use the base URL only, without credentials, a path or a sign-in link.")
        try:
            local = ipaddress.ip_address(host).is_loopback
        except ValueError:
            local = host == "localhost"
        if url.scheme != "https" and not (url.scheme == "http" and local):
            raise ValueError("Use HTTPS or a loopback HTTP address for an SSH tunnel.")
        if self.token is not None and not re.fullmatch(r"[!-~]+", self.token):
            raise ValueError("The token file must contain one non-empty access token.")


def load(home: Path) -> dict[str, Peer]:
    try:
        data = json.loads((home / "peers.json").read_text(encoding="utf-8"))
        return {name: Peer(**entry) for name, entry in data.items()}
    except FileNotFoundError:
        return {}
    except (OSError, AttributeError, TypeError, ValueError):
        raise ValueError("Cannot read peers.json. Check its format and permissions.") from None


def lookup(home: Path, name: str) -> Peer:
    peer = load(home).get(name)
    if peer is None:
        raise ValueError("Unknown peer. Check 'hivelet peer list' on the sending deck.")
    return peer


def _private_windows(path: Path) -> None:
    # Windows ignores mode 0600. Remove inherited permissions before writing credentials.
    system = Path(os.environ["SYSTEMROOT"]) / "System32"
    sid = subprocess.check_output([system / "whoami.exe", "/user", "/fo", "csv", "/nh"]).strip().split(b'"')[-2]
    subprocess.run([system / "icacls.exe", path, "/inheritance:r", "/grant:r", f"*{sid.decode('ascii')}:F"],
                   capture_output=True, check=True)


def save(home: Path, name: str, peer: Peer | None) -> None:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
        raise ValueError("Use letters, numbers, dots, dashes or underscores for a peer name.")
    peers = load(home)
    if peer is None:
        if peers.pop(name, None) is None:
            raise ValueError("Unknown peer.")
    else:
        peers[name] = peer
    home.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, filename = tempfile.mkstemp(dir=home)
    path = Path(filename)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            if os.name == "nt":
                _private_windows(path)
            json.dump({key: asdict(value) for key, value in peers.items()}, file, indent=2)
        os.replace(path, home / "peers.json")
    finally:
        path.unlink(missing_ok=True)


# Also run as an isolated stdlib-only child. Never echo response headers, error pages or tracebacks.
OUTAGE_SECONDS = 900


class Refused(Exception):
    pass


def request(peer: Peer, path: str, payload: dict | None = None) -> dict:
    url = urlsplit(peer.url)
    connection = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    host = "127.0.0.1" if url.hostname == "localhost" and url.scheme == "http" else url.hostname
    # With port=None http.client parses the last component of a bare IPv6 address as the port.
    client = connection(host, url.port or connection.default_port, timeout=10)
    headers = {"Content-Type": "application/json"}
    if peer.token:
        headers["Authorization"] = f"Bearer {peer.token}"
    try:
        if payload is None:
            client.request("GET", path, headers=headers)
        else:
            client.request("POST", path, json.dumps(payload), headers)
        response = client.getresponse()
        status = response.status
        if status in (401, 403):
            raise Refused(f"Peer denied access (HTTP {status}). Check its token and --allow-host.")
        if 300 <= status < 400:
            raise Refused("Peer redirected the request. Use the final deck URL.")
        if status >= 500:
            raise OSError("Peer unavailable")
        if status != 200:
            raise Refused(f"Peer refused the message (HTTP {status}). Check the project, agent and mail limits.")
        return json.loads(response.read())["message"]
    finally:
        client.close()


def progress(remote_id, since):
    print(json.dumps({"remote_id": remote_id, "since": since}), flush=True)


def deliver(peer, agent, payload, remote_id=None, since=None, *, now=time.time, sleep=time.sleep):
    """Retry only the unconfirmed operation. Once accepted, only fetch this message's receipt."""
    delay = 1
    while True:
        if since is not None and now() - since >= OUTAGE_SECONDS:
            raise Refused(f"Peer not reachable since {timestamp(since)}. Check the deck and tunnel.")
        try:
            if remote_id:
                message = request(peer, f"/api/messages/{remote_id}")
                if message["id"] != remote_id:
                    raise Refused("Peer returned a different receipt.")
            else:
                message = request(peer, f"/api/agents/{quote(agent, safe='')}/messages", payload)
                if not re.fullmatch(r"msg_[0-9a-f]{32}", message["id"]):
                    raise Refused("Peer returned an invalid message ID.")
                remote_id = message["id"]
                progress(remote_id, None)
        except ssl.SSLCertVerificationError:
            raise Refused("Could not verify the peer's HTTPS certificate.") from None
        except (OSError, http.client.HTTPException):
            if since is None:
                since = now()
                progress(remote_id, since)
            left = OUTAGE_SECONDS - (now() - since)
            sleep(max(0, min(delay, left)))
            delay = min(delay * 2, 30)
            continue
        if since is not None:
            since, delay = None, 1
            progress(remote_id, None)
        state = message["delivery_state"]
        if state == "failed":
            raise Refused("Remote agent failed. " + (message["error"] or "Check the receiving deck."))
        if state not in ("queued", "delivered", "answered"):
            raise Refused("Peer returned an invalid delivery state.")
        if payload["intent"] == "report":
            return ""
        if state == "answered":
            return message["reply_body"] or ""
        sleep(2)


def timestamp(since):
    return datetime.fromtimestamp(since, UTC).isoformat(timespec="seconds")


def main():
    try:
        job = json.load(sys.stdin.buffer)
        peer = lookup(Path(job.pop("home")), job.pop("peer"))
    except (ValueError, KeyError, TypeError):
        print("Cannot load peer settings. Check hivelet peer list.", file=sys.stderr)
        return 1
    try:
        answer = deliver(peer, **job)
        if peer.token:
            answer = answer.replace(peer.token, "[redacted]")
        print(json.dumps({"answer": answer}))
        return 0
    except Refused as exc:
        error = str(exc)
        if peer.token:
            error = error.replace(peer.token, "[redacted]")
        print(error[:400], file=sys.stderr)
    except Exception:
        print("Invalid peer response. Check the URL and Hivelet version.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
