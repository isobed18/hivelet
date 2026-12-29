"""A demo dashboard with invented data: no provider CLI, account, network call or quota is used.

    pip install -e .
    python examples/demo_deck.py            the project "todo-app": a lead and four workers
    python examples/demo_deck.py --empty    what a new user sees first

Open http://127.0.0.1:8899. Everything is kept in a temporary folder and deleted when you press Ctrl+C.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
import time
from datetime import timedelta
from pathlib import Path

import uvicorn

from hivelet.adapters.base import BaseProviderAdapter, ProviderCapabilities, json_object
from hivelet.github_onboarding import CommandResult
from hivelet.quota import ProviderQuotaRecord, QuotaStatus, QuotaWindow, format_iso_utc, utc_now
from hivelet.server import AgentSpec, HiveletRuntime, create_app

PROVIDER = r"""
import json, sys, time, uuid
session, reply, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
sys.stdin.buffer.read()
time.sleep(seconds)
if not reply:
    sys.exit("Error: the test database is locked by another process.")
print(json.dumps({"session_id": session or str(uuid.uuid4()), "result": reply}))
"""

TEAM = [
    dict(name="Planner", provider="claude", role="Plans the work and reviews it"),
    dict(name="Api", provider="codex", role="Backend", parent_name="Planner"),
    dict(name="Web", provider="claude", role="Frontend", parent_name="Planner"),
    dict(name="Tests", provider="codex", role="Checks every change", parent_name="Planner"),
    dict(name="Docs", provider="antigravity", model="gemini", role="Writes the guide", parent_name="Planner"),
]

LIST_TASK = "Build the list page: add, tick off and delete a todo. Keep it usable with the keyboard."
API_TASK = "Add due dates to the todos API and a migration for existing rows."
CHECK_TASK = "Check the list page at phone and desktop width."
TEST_TASK = "Run the full test suite against the due date branch."
DOCS_TASK = "Describe due dates in the user guide."

RESULT = ("The list page is ready to try: open list.html.\n\n"
          "Web built it and Tests checked it at phone and desktop width. Due dates come next.")

# Task text -> (answer, seconds). An empty answer is a failed turn.
SCRIPT = {
    LIST_TASK: ("The list page works. Enter adds a todo, Space ticks it off, Delete removes it.\n\n"
                "Changed: list.html, list.js. I checked it at 390 and 1280 pixels.", 0),
    API_TASK: ("Done.", 86400),
    CHECK_TASK: ("Both widths work. No console errors.", 0),
    TEST_TASK: ("", 0),
}
ANYTHING_ELSE = ("This is a demo, so no provider was called. A real agent would answer here.", 2)

NOW = utc_now()
# Percent left and reset time per window. Gemini is low enough to hold new work.
QUOTA = {
    "claude": {300: (62, NOW + timedelta(hours=2, minutes=10)), 10080: (71, NOW + timedelta(days=3))},
    "codex": {300: (14, NOW + timedelta(minutes=50)), 10080: (48, NOW + timedelta(days=5))},
}
WINDOWS = {provider: [QuotaWindow(minutes, left, format_iso_utc(reset)) for minutes, (left, reset) in limits.items()]
           for provider, limits in QUOTA.items()}
# Antigravity has separate limits for each model group.
WINDOWS["antigravity"] = [
    QuotaWindow(300, 2, format_iso_utc(NOW + timedelta(hours=4)), "gemini", "Gemini"),
    QuotaWindow(10080, 44, format_iso_utc(NOW + timedelta(days=2)), "gemini", "Gemini"),
    QuotaWindow(300, 90, format_iso_utc(NOW + timedelta(hours=4)), "claude-gpt", "Claude and GPT"),
]


class DemoAdapter(BaseProviderAdapter):
    def __init__(self, provider: str) -> None:
        super().__init__(sys.executable)
        self.capabilities = ProviderCapabilities(
            provider=provider, supports_session_resume=True, supports_next_turn_queue=True,
            supports_mid_turn_interrupt_steer=True, supports_native_auto_compaction=True, headless_windows=True,
            supports_interactive_cli_attach=False, notes="This is a demo agent, so there is no CLI to open.",
        )

    def build_command(self, request):
        task = next((task for task in SCRIPT if task in request.message), None)
        reply, seconds = SCRIPT.get(task, ANYTHING_ELSE)
        return [self.executable, "-c", PROVIDER, request.provider_session_id or "", reply, str(seconds)]

    def build_interactive_attach_command(self, provider_session_id, cwd):
        raise ValueError(self.capabilities.notes)

    def parse_result(self, request, *, stdout, stderr, returncode):
        result = json_object(stdout) if returncode == 0 else {}
        return self.make_result(request, reported_id=result.get("session_id"), response=result.get("result", ""),
                                stderr=stderr, returncode=returncode)


class DemoQuota:
    def collect_one(self, provider, account_label="default", **_):
        windows = WINDOWS[provider]
        low = min(windows, key=lambda w: w.remaining_pct)
        return ProviderQuotaRecord(
            provider=provider, account_label=account_label, remaining_pct=low.remaining_pct, reset_at=low.reset_at,
            status=QuotaStatus.LOW if low.remaining_pct <= 20 else QuotaStatus.OK, windows=tuple(windows),
            summary="Invented demo reading", source="demo", observed_at=format_iso_utc(utc_now()),
        )


def add_team(runtime: HiveletRuntime, root: Path) -> None:
    project = runtime.create_project("todo-app", root_path=str(root))
    runtime.upsert_agents(project.id, [AgentSpec(**spec) for spec in TEAM])
    runtime.swarm.configure(project.id, "Planner")
    runtime.quotas()

    def mail(sender, recipient, body, intent="task", wait=False):
        runtime.send_message(recipient, body, project_id=project.id, sender=sender, channel="agent",
                             intent=intent, idempotency_key=f"demo:{body}", wait=wait)
        time.sleep(0.05)  # keep the order of the list stable

    # The lead is a CLI session the operator opened, so Hivelet never starts it.
    runtime.mail.set_live("Planner", project.id, True)
    mail("Planner", "Web", LIST_TASK, wait=True)
    mail("Planner", "Tests", CHECK_TASK, wait=True)
    mail("Planner", "Tests", TEST_TASK, wait=True)
    runtime.mail.report_to_operator(project, "Planner", RESULT, "demo")
    mail("Planner", "Api", API_TASK)
    mail("Planner", "Docs", DOCS_TASK)
    mail("Web", "Api", "Which date format does the API return? I need it for the due date field.", "ask")
    mail("Web", "Planner", "Should overdue todos move to the top of the list?", "ask")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=8899)
    parser.add_argument("--empty", action="store_true", help="start without a project")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="hivelet-demo-", ignore_cleanup_errors=True) as folder:
        root = Path(folder) / "todo-app"
        root.mkdir()
        runtime = HiveletRuntime(
            db_path=Path(folder) / "hivelet.db", quota_collector=DemoQuota(),
            adapters={provider: DemoAdapter(provider) for provider in WINDOWS},
            github_runner=lambda *_, **__: CommandResult(1, "", "The demo does not connect to GitHub."),
        )
        if not args.empty:
            add_team(runtime, root)
        print(f"Demo dashboard: http://127.0.0.1:{args.port}  (Ctrl+C stops it)")
        uvicorn.run(create_app(runtime), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
