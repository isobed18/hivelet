# Local provider capabilities

Checked on Windows against **Claude Code 2.1.355**, **Codex 0.180.0**, and **Antigravity CLI 1.6.4** on 28–29 December
2026 (`--version` and `--help` probes with `CREATE_NO_WINDOW`). Provider turn, resume, and response tests run offline
against fixtures.

## Selecting a native profile

When adding an agent in the dashboard, enter a lowercase alias in **Profile alias** for Claude or Codex. Leave it blank
(or enter `default`) to use the current CLI login. Clear the field before switching providers. Once an agent has started
work, the server rejects profile changes; add a new agent instead. See [profile setup](profiles.md).

| Provider | Named selection | Notes |
| --- | --- | --- |
| [Claude Code](https://code.claude.com/docs/en/env-vars) | `CLAUDE_CONFIG_DIR` | Provisioned directory; binding checked across restarts |
| [Codex](https://developers.openai.com/codex/auth/) | `CODEX_HOME` | Provisioned directory; OS keyring can still share a login across folders |
| [Antigravity](https://antigravity.google/docs/install/?tab=cli) | Current CLI login only | No shared account selector verified across headless launch, resume, and `agy usage` ([CLI reference](https://antigravity.google/docs/cli/reference/), [headless protocol](https://antigravity.google/docs/cli/headless/)); Hivelet rejects named aliases |

## Headless commands and session identity

All commands run with the project workspace as `cwd`. Pass a full executable path to the adapter constructor if the binary
is outside `PATH`.

| Provider | New headless session | Resume headlessly | Interactive attach |
| --- | --- | --- | --- |
| Claude Code | `claude -p --output-format json --session-id <uuid>` | `claude -p --output-format json --resume <id>` | `claude --resume <id>` |
| Codex | `codex exec --json -` | `codex exec resume <id> --json -` | `codex resume <id>` |
| Antigravity | `agy --input-format stream-json --output-format stream-json` | Add `--conversation <id>` | `agy --conversation <id>` |

- **Codex on native Windows** can be read-only even with `--edit-root`, and may fail to run commands that read files. Hivelet passes `--sandbox workspace-write`, but Codex
  falls back to read-only while its own Windows sandbox is not set up
  ([openai/codex#34958](https://github.com/openai/codex/issues/34958)). Seen with 0.180.0. The agent then says so and sends
  its code as text. Set up the sandbox in Codex, use WSL, or let a Claude agent write the files. `--full-access` also works,
  because it runs Codex without a sandbox.
- **Claude Code** reads the UTF-8 prompt from stdin, writes one JSON result with `session_id` (which must echo the
  generated UUID on turn 1), and resumes with `--resume`. ([headless docs](https://code.claude.com/docs/en/headless))
- **Codex** reads the UTF-8 prompt from stdin via `-`, emits `thread.started` (`thread_id`) and `item.completed`
  (`agent_message`) JSONL events, and resumes with `exec resume <id>`. ([non-interactive docs](https://learn.chatgpt.com/docs/non-interactive-mode))
- **Antigravity** receives one JSON `user` event on stdin (then EOF) and emits `init` and `result` (`conversation_id`,
  `status`, `response`). ([headless docs](https://antigravity.google/docs/cli/headless/))

A generated UUID or unconfirmed first turn cannot authorize resume. If the server restarts after a first turn started
without saving a native ID, the session requires an explicit reset before launching again.

## Explicit model and reasoning settings

All three adapters pass an explicit model with `--model <id>`. Omission leaves selection to the CLI. Blank or flag-shaped
values fail before launch. Hivelet never falls back to another model; if a protocol reports a conflicting model ID, the
turn fails.

| Adapter | Accepted `reasoning_effort` values | Argv passed |
| --- | --- | --- |
| Claude Code | `low`, `medium`, `high`, `xhigh`, `max` | `--effort <value>` |
| Codex | `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `ultra` | `-c model_reasoning_effort="<value>"` |
| Antigravity | `none`, `low`, `medium`, `high`, `xhigh`, `max` | `--effort <value>` |

Individual model and effort support depends on the installed CLI and account ([Claude CLI reference](https://code.claude.com/docs/en/cli-reference),
[Codex config reference](https://learn.chatgpt.com/docs/config-file/config-reference)). On Antigravity, `--effort` must
not conflict with an effort suffix in `--model` (for example `--model gemini-4-neon-low --effort high`). Per-turn
overrides are persisted across queueing and restarts without changing the agent's default.

## Steering and native auto-compaction

| Provider | Next-turn queue | Interrupt and resume | Native auto-compaction |
| --- | --- | --- | --- |
| Claude Code | Yes | Yes (established session) | Preserved ([context docs](https://code.claude.com/docs/en/how-claude-code-works#the-context-window)) |
| Codex | Yes | Yes (established session) | Preserved ([config reference](https://learn.chatgpt.com/docs/config-file/config-reference)) |
| Antigravity | Yes | Queues for next turn | Preserved ([compact docs](https://antigravity.google/docs/commands/compact/)) |

- `queued_next_turn` waits for the active turn and process tree to exit. While turn 1 is still establishing a native ID,
  all adapters queue; if turn 1 fails without an ID, queued turns fail with `SessionIdentityError`.
- `interrupt_and_resume` terminates the active Claude or Codex process tree and starts a new turn with the same native ID
  and the steering message. Unflushed output from the interrupted turn may be lost, while side effects already executed
  remain.
- Hivelet leaves native compaction and provider settings untouched (no `--autocompact` or compaction config overrides).

## Process lifecycle and interactive attach

- On **Windows**, `ProcessManager` starts each native `.exe` suspended with `CREATE_NO_WINDOW` and assigns it to a
  non-inheritable Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) before resuming. Launch fails if Job assignment fails.
  Cleanup waits on the Job and falls back to headless `taskkill /PID <pid> /T /F` if needed.
  ([Windows Job Objects](https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects))
- On **macOS and Linux**, each turn runs in its own session (`start_new_session=True`). If the server is killed abruptly,
  the next server start terminates any left-over turn whose PID and argv still match.
- At most one managed process runs per Hivelet session. Before opening an interactive CLI with `hivelet attach`, let
  the managed turn finish or stop it; exit the interactive CLI (or use `hivelet join`) before sending managed turns.
