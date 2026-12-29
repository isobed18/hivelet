# Agent mail, permissions and usage limits

## Mail

To reach an agent on another computer, [add it as a remote teammate](remote.md#send-work-to-an-agent-on-another-deck).

If a teammate is still waiting for answers, the first receipt is interim. Leave the next step
on hold until Hivelet sends one final receipt with the teammate's response, even if they had
to ask more questions along the way. This automatic follow-up works on one deck only, and
agents still use `report operator` for later results requested by a person.

### Default and edit modes

Managed Claude Code and Codex turns and Hivelet terminals get the Hivelet MCP server
for that launch. No setup command is needed. Hivelet sets the agent, project and port, so an agent cannot
choose its sender. It leaves shell and file permissions and CLI configuration files alone.

- Call `team` for teammates and quota. Call `send` with `to`, `text` and `kind` (`ask`, `task` or `report`).
  Reuse the same optional `key` when retrying.
- If you finish the operator's request after your first answer, call `send` once with
  `to="operator"`, `kind="report"` and the result in `text`. The dashboard shows the result
  without starting a turn. The operator only accepts reports.
- Call `inbox` while working. Use `reply` with `message_id` and `text` to answer mail read there.
  Use `check` with `message_id` for a sent message. Answers wake the sender automatically.
- Only the project orchestrator gets `add_agent`, `stop_agent` and `hand_over_lead`. Managed agents do not need
  `wait_for_mail`. The same mail limits, receipts and [quota holds](quota-continuation.md) apply.

A task runs with the permissions of the agent that receives it. Agents of one project start with the same
mode, but a remote teammate, your own joined session or a provider with looser settings of its own may be
allowed more than the sender. Add such a teammate only if the whole team may give it work.

Hivelet marks agent mail with its sender. A line inside mail that looks like such a mark is shown with `> `.
This helps an agent to tell mail from your instructions, but it cannot stop an agent from following bad advice.

[Claude Code](https://code.claude.com/docs/en/cli-reference) gets an inline `--mcp-config` and an
`--allowedTools` list that names only the Hivelet tools. Your other MCP servers and rules still apply.
[Codex](https://developers.openai.com/codex/mcp/) uses a `-c mcp_servers.hivelet` override
with an explicit tool list and `default_tools_approval_mode="approve"` scoped to this server. An own Codex server
called `hivelet` that uses `url` conflicts with it and stops the launch. Rename or remove that entry.
The agent name, project id, port and install path are visible in the process arguments. No token is.
Between-tools hooks stay in full access mode. In default and edit modes agents should check
the inbox before finishing.

[Antigravity](https://antigravity.google/docs/settings/?tab=cli) reads MCP servers from separate
configuration files. Its session-only `--settings` does not register them. Hivelet leaves this
mode unchanged. See [manual MCP setup](mcp.md) for independently opened clients.

### Full access

Agents under `--edit-root DIR --full-access` get a `hivelet` command and a short guide
in their first turn. Hivelet sets their identity, so no ids or ports are needed.

| Command | Wakes the recipient? | Sender hears back? |
| --- | --- | --- |
| `hivelet ask NAME --body "..."` | Yes | Yes, the answer wakes the sender |
| `hivelet task NAME --body "..."` | Yes | Yes, when the work is done or fails |
| `hivelet report NAME --body "..."` | No. Read with the next turn, once the project is quiet, or after 10 minutes | No |
| `hivelet report operator --body "..."` | No. Shown in the dashboard as a finished result | No |

- `hivelet inbox` reads mail in the middle of a turn. A message read there does not start another turn.
- `hivelet reply ID` answers it. Unanswered questions get the turn's final response.
- `hivelet wait ID` waits at most one minute. Agents are told not to wait: they end their turn and the answer
  wakes them.
- A working agent learns about new mail between two tool calls, through a session-only hook: `--settings` for Claude,
  `-c hooks.PostToolUse` with `--dangerously-bypass-hook-trust` for Codex, and an extra workspace folder in the
  Hivelet data directory for Antigravity. The Codex flag also runs hooks from the project that were never approved.
- On Windows the command is `hivelet.exe`. A `.cmd` file would cut multi-line text at the first line.
- An open CLI gets one typed line telling it to read its inbox. Hivelet does not type while a person is
  typing there or while a provider dialog is open.
- A project may send 60 waking agent messages per hour. Reports are not limited.
- If the turn that carries a receipt, notice or report fails, Hivelet delivers it once more after about two
  minutes, also across a restart. After a second failure it stays in the agent's inbox, starts no more turns, and
  the project orchestrator is told once. Questions and tasks are never repeated: their sender gets the error.

## Permissions

`--full-access` applies only to the folders given with `--edit-root`, on this computer. The dashboard shows
the mode next to the project name. Agents are then launched, headless and interactive, with:

| Provider | Flag |
| --- | --- |
| Claude | `--dangerously-skip-permissions` |
| Codex | `--dangerously-bypass-approvals-and-sandbox` |
| Antigravity | `--dangerously-skip-permissions` |

## Usage limits

Each project can set a limit per provider: the largest share of the current 5-hour window this project may use.
Providers report usage per account, so the share is an estimate. Growth is assigned to the projects working at
that moment, and other use of the same account at that time is counted too. At the limit, new turns wait for the
reset and teammates are told to choose another provider. Running turns and open CLIs are not stopped.
Antigravity does not report a single 5-hour figure, so it cannot be limited yet. API credit limits do not exist yet.

## GitHub issues

An orchestrator can pull open GitHub issues for the project's repository through the server's read-only `gh`
integration (using the project's `repo_url`, or the `origin` remote of `root_path`):

- `hivelet issues` lists open issues with number, author, author association, labels, age, and the agent
  and message currently linked to each issue.
- `hivelet issues 12` prints one issue and its comments (capped).
- `hivelet task NAME --issue 12 --body "..."` links the task message to issue `#12`. A second hand-out for
  the same issue is refused unless `--again` is passed.
- `hivelet issues --watch on|off` toggles per-project polling (default `off`). When enabled, the server
  checks every 10 minutes and sends the project orchestrator one `report` per new issue containing only the
  issue number, untrusted title, and author association. Hivelet never starts work from an issue by itself.
- Every issue title, body, and comment is wrapped in an explicit untrusted-data block with embedded block
  markers neutralised and length capped, and is never passed into subprocess argv or a shell string.
- Hivelet writes nothing to GitHub; comments, labels, and closing stay with the agent and the operator.

## Several databases

Each `hivelet up` records its database and port in `~/.hivelet/decks.json`. The project menu lists the
projects of the others and opens the ones that are running.
