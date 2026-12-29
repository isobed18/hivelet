"""The server refuses unknown hosts, so the test client has to look like a browser tab on this computer."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True, scope="session")
def loopback_client():
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        yield
        return

    patch = pytest.MonkeyPatch()
    original = TestClient.__init__

    def __init__(self, app, base_url="http://127.0.0.1", *args, client=("127.0.0.1", 50000), **kwargs):
        original(self, app, base_url, *args, client=client, **kwargs)

    patch.setattr(TestClient, "__init__", __init__)
    yield
    patch.undo()
