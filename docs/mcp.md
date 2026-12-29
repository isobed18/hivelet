# Hivelet over MCP

Managed Claude Code and Codex sessions in [default and edit modes](agent-mail.md#default-and-edit-modes)
get the bridge automatically. They can use `team`, `send`, `inbox`, `reply` and `check`. Only the
project orchestrator also gets `add_agent`, `stop_agent` and `hand_over_lead`. Answers wake managed agents automatically.

## Manual setup for independent sessions

Install `hivelet` on the client's PATH. Start `hivelet up` in a separate terminal.
Open the client in the project root. The stdio bridge uses the local HTTP API and
keeps the server's existing permissions. It never starts the HTTP server.

## Claude Code

```sh
claude mcp add hivelet -- hivelet mcp --join Lead
```

## Codex

Register once, then join only in the folders you want to use.

```sh
codex mcp add hivelet -- hivelet mcp
hivelet join Lead --provider codex
```

For automatic joining in one trusted project, use its [`.codex/config.toml`](https://developers.openai.com/codex/mcp/) instead.

```toml
[mcp_servers.hivelet]
command = "hivelet"
args = ["mcp", "--join", "Lead", "--provider", "codex"]
env_vars = ["HIVELET_AGENT", "HIVELET_PROJECT", "HIVELET_PORT"]
```

## Antigravity

Merge this entry into the project's [`.agents/mcp_config.json`](https://antigravity.google/docs/mcp/?tab=cli).

```json
{
  "mcpServers": {
    "hivelet": {"command": "hivelet", "args": ["mcp", "--join", "Lead", "--provider", "antigravity"]}
  }
}
```

## Using the tools

Restart the client and ask it to call `team`. Use different names for simultaneous sessions.
`--join` creates a missing project or agent. A managed agent's `HIVELET_AGENT` and
`HIVELET_PROJECT` take precedence. Without these or `--join`, the bridge finds the folder's live session.
Set `HIVELET_PORT` or pass `--port` to select a different local server.

Use `send` and keep the message ID for `check`. Read `inbox` and `reply` to questions and tasks.
To show a later result on the dashboard, use `send` with `to="operator"`, `kind="report"` and the result in `text`.
Run `hivelet listen` in the background or call `wait_for_mail` for up to 50 seconds.
`add_agent` can update an existing name. `stop_agent` interrupts its project session.
`hand_over_lead` makes a teammate the lead, with `text` as its brief.
Closing the client leaves the session joined. Run `hivelet leave` to return it to Hivelet.

The stdio tools subset supports [2026-07-28 discovery](https://modelcontextprotocol.io/specification/2026-07-28/server/discover)
and [initialization](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle)
for 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05. Send one request or notification per line.
