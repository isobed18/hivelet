"""A managed peer client. Its queue identity is local. Native sessions stay on the other deck."""

import json
import socket
import sys
from pathlib import Path

from hivelet import peers
from hivelet.store import Store

from .base import BaseProviderAdapter, ProviderCapabilities, TurnRequest, TurnResult, json_object


class RemoteAdapter(BaseProviderAdapter):
    capabilities = ProviderCapabilities(
        provider="remote", supports_session_resume=True, supports_next_turn_queue=True,
        supports_mid_turn_interrupt_steer=False, supports_native_auto_compaction=False,
        headless_windows=True, supports_interactive_cli_attach=False,
    )

    def __init__(self, store: Store, home: Path):
        super().__init__(sys.executable)
        self.store, self.home = store, home

    def build_command(self, request: TurnRequest) -> list[str]:
        return [self.executable, "-I", "-S", "-X", "utf8", str(Path(peers.__file__).resolve())]

    def build_interactive_attach_command(self, provider_session_id, cwd):
        raise ValueError("Open the terminal on the receiving deck.")

    def encode_input(self, request: TurnRequest) -> bytes:
        message = self.store.get_message(self.store.get_turn(request.turn_id).message_id)
        route = self.store._one(
            "SELECT a.*, d.remote_id, d.since FROM remote_agents a LEFT JOIN peer_deliveries d ON d.message_id=?"
            " WHERE a.agent_id=? AND a.project_id=?", (message.id, request.agent_id, message.project_id))
        if not route:
            raise ValueError("Missing peer route for this project.")
        return json.dumps({
            "home": str(self.home), "peer": route["peer"], "agent": route["remote_agent"],
            "remote_id": route["remote_id"], "since": route["since"],
            "payload": {
                "channel": "peer", "sender": f"{message.sender} on {socket.gethostname()}",
                "idempotency_key": f"peer:{message.id}", "intent": message.intent, "thread_ref": message.thread_ref,
                "project_id": route["remote_project"], "body": message.body,
            },
        }).encode()

    def progress(self, turn_id, line):
        data = json.loads(line)
        with self.store.atomic() as db:
            db.execute("INSERT OR REPLACE INTO peer_deliveries SELECT message_id, ?, ? FROM turns WHERE id=?",
                       (data["remote_id"], data["since"], turn_id))

    def parse_result(self, request, *, stdout, stderr, returncode) -> TurnResult:
        answer = json_object(stdout.splitlines()[-1])["answer"] if not returncode else ""
        return self.make_result(request, reported_id=request.session_id, response=answer,
                                stderr=stderr, returncode=returncode)
