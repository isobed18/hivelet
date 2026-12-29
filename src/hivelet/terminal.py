"""Detachable provider terminals. Only existing server-resolved sessions can be opened."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import Callable
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from .pty_session import open_pty

REPLAY_LIMIT = 128 * 1024


class Terminal:
    """Drain output even when no browser is attached. Keep only a bounded in-memory tail."""

    def __init__(self, command: list[str], cwd: str, on_exit: Callable[[], None],
                 *, env: dict[str, str] | None = None):
        self.on_exit = on_exit
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.attached = True
        self.tail = ""
        self.offset = 0
        self.started = self.last_output = time.monotonic()
        self.last_typed = float("-inf")
        self.pty = open_pty(command, cwd, env)

    def start(self):
        threading.Thread(target=self._drain, daemon=True).start()

    def _drain(self):
        try:
            while not self.done.is_set():
                data = self.pty.read()
                if data:
                    with self.lock:
                        self.tail = (self.tail + data)[-REPLAY_LIMIT:]
                        self.offset += len(data)
                        self.last_output = time.monotonic()
                elif not self.pty.alive():
                    break
                else:
                    self.done.wait(0.04)
        except (OSError, RuntimeError, EOFError):
            pass
        finally:
            with contextlib.suppress(OSError, TimeoutError):
                self.pty.end()
            self.done.set()
            self.on_exit()

    def read_since(self, offset: int) -> tuple[int, str]:
        with self.lock:
            return self.offset, self.tail[-(self.offset - offset):] if offset < self.offset else ""

    def send(self, frame: dict):
        if frame.get("type") == "resize":
            cols, rows = frame.get("cols"), frame.get("rows")
            if type(cols) is int and type(rows) is int and 30 <= cols <= 400 and 8 <= rows <= 160:
                self.pty.resize(cols, rows)
        elif frame.get("type") == "input":
            data = frame.get("data")
            if isinstance(data, str) and 0 < len(data) <= 65536:
                self.last_typed = time.monotonic()
                self.pty.write(data)

    def age(self) -> float:
        return time.monotonic() - self.started

    def quiet_for(self) -> float:
        return time.monotonic() - self.last_output

    def typed_ago(self) -> float:
        return time.monotonic() - self.last_typed

    def type_line(self, line: str):
        """Submit one line as a paste, then Enter separately so the CLI does not treat Enter as text."""
        self.pty.write(f"\x1b[200~{line}\x1b[201~")
        time.sleep(0.4)
        self.pty.write("\r")

    def close(self):
        self.done.set()


def register_terminal(app: FastAPI, runtime: Any):
    @app.websocket("/api/terminal")
    async def connect(ws: WebSocket):
        # access.Guard has checked the caller. A terminal also needs proof that the dashboard opened it.
        if not ws.headers.get("origin") or not runtime.edit_root:
            await ws.close(code=1008)
            return
        await ws.accept()
        terminal = None
        try:
            request = await asyncio.wait_for(ws.receive_json(), 8)
            if not isinstance(request, dict) or not isinstance(request.get("session"), str):
                return
            terminal = await asyncio.to_thread(runtime.open_terminal, request["session"])
            await ws.send_json({"type": "ready"})
            offset = 0
            while True:
                offset, output = terminal.read_since(offset)
                if output:
                    await ws.send_json({"type": "output", "data": output})
                if terminal.done.is_set():
                    await ws.send_json({"type": "exit"})
                    break
                try:
                    frame = await asyncio.wait_for(ws.receive_json(), 0.05)
                except TimeoutError:
                    continue
                if not isinstance(frame, dict) or frame.get("type") == "detach":
                    break
                if frame.get("type") == "end":
                    terminal.close()
                    break
                await asyncio.to_thread(terminal.send, frame)
        except (WebSocketDisconnect, TimeoutError):
            pass
        except ValueError as exc:
            await ws.send_json({"type": "error", "message": str(exc)})
        except (RuntimeError, OSError, ImportError):
            with contextlib.suppress(RuntimeError, OSError):
                await ws.send_json({"type": "error", "message": "The native CLI could not start or disconnected."})
        finally:
            if terminal:
                terminal.attached = False
            with contextlib.suppress(RuntimeError, OSError):
                await ws.close()
