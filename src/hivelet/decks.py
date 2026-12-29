"""Remember which databases this user runs, so one dashboard can list the projects of all of them."""

from __future__ import annotations

import json
import os
import socket
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any


def _file(home: Path) -> Path:
    return home / "decks.json"


def _read(home: Path) -> dict[str, int]:
    try:
        data = json.loads(_file(home).read_text(encoding="utf-8"))
        return {str(db): int(port) for db, port in data.items()}
    except (OSError, ValueError, AttributeError, TypeError):
        return {}


def register(home: Path, db: Path, port: int) -> None:
    decks = _read(home)
    decks[str(db.resolve())] = port
    home.mkdir(parents=True, exist_ok=True)
    temporary = _file(home).with_suffix(f".{os.getpid()}.tmp")
    temporary.write_text(json.dumps(decks, indent=2), encoding="utf-8")
    os.replace(temporary, _file(home))


def running_ports(home: Path) -> list[int]:
    return [port for port in dict.fromkeys(_read(home).values()) if _listening(port)]


def _listening(port: int) -> bool:
    with socket.socket() as probe:
        probe.settimeout(0.2)
        return probe.connect_ex(("127.0.0.1", port)) == 0


def others(home: Path, current: Path) -> list[dict[str, Any]]:
    """Project names only, read without writing to the other database."""
    out = []
    decks = {db: port for db, port in _read(home).items() if Path(db) != current.resolve()}
    for db, port in decks.items():
        try:
            with closing(sqlite3.connect(f"{Path(db).as_uri()}?mode=ro", uri=True, timeout=1)) as connection:
                rows = connection.execute("SELECT id, name FROM projects ORDER BY name").fetchall()
        except sqlite3.Error:
            continue
        # Two decks can share a port at different times. Without a match nobody can tell which one answers.
        shared = sum(p == port for p in decks.values()) > 1
        running = not shared and _listening(port)
        out += [{"id": pid, "name": name, "url": f"http://127.0.0.1:{port}/?project={pid}" if running else None}
                for pid, name in rows]
    return out
