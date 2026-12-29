"""The published example must start: it uses internal classes, so a refactoring can break it silently."""

from __future__ import annotations

import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

EXAMPLE = Path(__file__).parents[1] / "examples" / "demo_deck.py"


@pytest.mark.parametrize("extra", [[], ["--empty"]])
def test_demo_deck_starts(extra: list[str], tmp_path: Path) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    log = tmp_path / "log.txt"
    with log.open("wb") as out:
        process = subprocess.Popen([sys.executable, str(EXAMPLE), "--port", str(port), *extra],
                                   stdout=out, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 60
            while True:
                assert process.poll() is None, log.read_text(encoding="utf-8", errors="replace")
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/overview", timeout=5) as response:
                        assert response.status == 200
                        break
                except (urllib.error.URLError, OSError):
                    assert time.monotonic() < deadline, log.read_text(encoding="utf-8", errors="replace")
                    time.sleep(0.2)
        finally:
            process.kill()
            process.wait(timeout=30)
