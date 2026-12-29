"""Offline receipt command checks. No server or provider account required."""

import json
from types import SimpleNamespace

import pytest

from hivelet.cli import main


def mock_receipt(monkeypatch, state, *, status=200, message_id="msg_test", reply=None):
    class LocalConnection:
        def __init__(self, host, port, timeout):
            assert (host, port) == ("127.0.0.1", 8790)

        def request(self, method, path):
            assert (method, path) == ("GET", "/api/messages/msg_test")

        def getresponse(self):
            data = {"message": {"id": message_id, "delivery_state": state, "reply_body": reply, "error": None}}
            return SimpleNamespace(status=status, read=lambda: json.dumps(data).encode())

        def close(self):
            pass

    monkeypatch.setattr("hivelet.cli.http.client.HTTPConnection", LocalConnection)


def test_exact_reply_preserves_bytes(monkeypatch, capsysbinary):
    reply = "  result λ\r\n\n"
    mock_receipt(monkeypatch, "answered", reply=reply)
    assert main(["receipt", "msg_test", "--reply"]) == 0
    assert capsysbinary.readouterr().out == reply.encode()


@pytest.mark.parametrize(("state", "code"), [("queued", 2), ("delivered", 2), ("failed", 1)])
def test_unanswered_lookup_is_honest(monkeypatch, capsys, state, code):
    mock_receipt(monkeypatch, state)
    assert main(["receipt", "msg_test"]) == int(state == "failed")
    assert json.loads(capsys.readouterr().out)["delivery_state"] == state
    assert main(["receipt", "msg_test", "--reply"]) == code
    output = capsys.readouterr()
    assert output.out == "" and state in output.err


@pytest.mark.parametrize("kwargs", [{"message_id": "msg_other"}, {"status": 404}, {"status": 302}])
def test_missing_or_mismatched_receipt_never_prints_a_reply(monkeypatch, capsys, kwargs):
    mock_receipt(monkeypatch, "answered", reply="other content", **kwargs)
    assert main(["receipt", "msg_test", "--reply"]) == 1
    assert capsys.readouterr().out == ""
