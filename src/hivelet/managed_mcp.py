"""Per-launch stdio bridge for managed providers without shell mail."""

import json
import os
import sys
from pathlib import Path

IDENTITY = ("HIVELET_AGENT", "HIVELET_PROJECT", "HIVELET_PORT")
MAIL_TOOLS = ("team", "send", "inbox", "reply", "check")
LEAD_TOOLS = ("add_agent", "stop_agent", "hand_over_lead")


def settings(provider: str, identity: dict[str, str]) -> tuple[str, ...]:
    # Isolated Python ignores PYTHONPATH and the agent's working directory.
    server = {"command": sys.executable, "args": ["-I", str(Path(__file__).resolve())]}
    if provider == "claude":
        config = json.dumps({"mcpServers": {"hivelet": server}})
        # Named tools only: a pattern also matches a project's own server called "hivelet__something".
        tools = ",".join(f"mcp__hivelet__{tool}" for tool in MAIL_TOOLS + LEAD_TOOLS)
        return "--mcp-config", config, "--allowedTools", tools
    if provider == "codex":
        # Codex merges this with a "hivelet" entry of the user, whose env would otherwise pick the agent.
        env = "{" + ",".join(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in identity.items()) + "}"
        server.update(enabled_tools=MAIL_TOOLS + LEAD_TOOLS, default_tools_approval_mode="approve")
        fields = ",".join(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in server.items())
        return "-c", "mcp_servers.hivelet={" + fields + ",env=" + env + "}"
    return ()


if __name__ == "__main__":
    if not all(os.environ.get(key) for key in IDENTITY):
        sys.exit("Missing managed Hivelet identity.")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from hivelet.cli import main

    sys.exit(main(["mcp"]))
