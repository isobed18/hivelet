<img src="docs/images/logo.svg" width="56" alt="">

# Hivelet

**Use your Claude Code, Codex and Antigravity subscriptions as if they were one.** You don't have to watch the usage limits.

You talk to one agent, the lead. It sees how much is left on each subscription and gives the work to whoever has room.
When one is about to run out, the lead can get a handoff from that agent and continue on another provider. If the lead itself
runs low, it can hand the project over too. The agents message each other directly, so you stop copying things between terminals.

Each subscription keeps its own limits. You just stop leaving two of them idle while the third runs out.

It runs natively on Windows, without WSL or tmux, and on macOS and Linux.

![Demo: the lead sees how much each subscription has left and gives out the work by that](docs/images/demo.gif)

<sub>After the intro, a real run. Only the quota numbers were set for the recording. Not affiliated with Anthropic, OpenAI or
Google; their names and logos belong to them.</sub>

I built it because I had several subscriptions, used them one at a time in separate terminals, and kept checking which one
still had usage left. It is a small tool for one person, not a company platform.

## What it does

- **Quota is part of the plan.** The lead sees what is left in each window and when it resets. When a subscription runs
  out, its tasks wait and start once by themselves after the reset, while other providers keep working.
- **Work moves between providers.** An agent that runs low, or whose context is full, writes a handoff and the lead can
  give the rest to a fresh agent on another provider. A lead whose own quota runs low can hand over the whole project.
- **Agents message each other directly.** `ask` and `task` wake a teammate and the answer wakes the sender. `report`
  waits for a quiet moment. Agents do not spend turns polling. A working agent hears about new mail between two tool calls.
- **Your own CLI session can be the lead.** Open Claude Code (or Codex, or Antigravity) as usual and join the project.
  Hivelet never starts a second copy of a session you have open.
- **Every message has a receipt.** Queued, delivered, answered or failed. Retries with the same key do nothing twice, and
  a restart does not repeat work that may already have run.
- **It uses the official CLIs and your existing logins.** No API keys, no token extraction, no account switching. If a
  provider changes its rules for headless use, those rules apply here too.
- **GitHub issues**, read-only: the lead can list them, hand one out, and be told about new ones.
- **Other computers:** open the dashboard over SSH or Tailscale, or add an agent on another machine as a teammate.
- **MCP server and CLI** for the same things, plus a dashboard where you can see who works, who waits and what needs you.

## Install

You need Python 3.12 or newer, Git, and at least one of these CLIs, installed and logged in:
[Claude Code](https://code.claude.com/docs/en/setup), [Codex](https://developers.openai.com/codex/cli/),
[Antigravity CLI](https://antigravity.google/docs/install/?tab=cli).

```sh
pipx install git+https://github.com/isobed18/hivelet
```

Or from a clone, in a virtual environment: `pip install .`. There is no build step and nothing else to install.

Then run `hivelet doctor`. It checks Git and the CLIs it finds.

## Start

In your project folder, start the server and leave it running:

```sh
hivelet up --edit-root .
```

Claude and Codex agents may now edit files in this folder and message each other. For agents that also run tests and tools
on their own, for Antigravity agents that message others, and for Codex on native Windows, add `--full-access`. It uses each
CLI's own "skip permissions" flag. **Use that only for a project and a computer you trust with it.** See
[Permissions](#permissions).

Open <http://127.0.0.1:8790>. Then choose how to lead:

**From your own CLI.** Open it in the same folder and tell it:

> Run `hivelet join Lead`, then `hivelet team`. You lead this project. Add a Codex agent called Api and an
> Antigravity agent called Check with `hivelet add`, give them work with `hivelet task`, and run
> `hivelet listen` in the background so that you wake up when they answer.

`hivelet skill` (or `hivelet skill --provider codex`) installs a short guide, so that next time "lead this project with
a Codex agent" is enough.

Use `hivelet join Lead --provider codex` or `--provider antigravity` if your lead is not Claude.

**From the dashboard.** Choose **Connect repo**, or **Add agent** in a project, make one agent the lead and write to it.

Want to look first? `python examples/demo_deck.py` in a clone starts a deck with invented agents on port 8899. It uses no
provider and no quota.

![The team view: a lead, four agents, quota per provider and what needs you](docs/images/team-dark.png)

## Commands

| Command | What it does |
| --- | --- |
| `hivelet team` | Who is here, what they do, and the quota left per subscription with reset times |
| `hivelet add NAME --provider P --role "..."`, `remove NAME` | Add, update or remove a teammate (optional `--model`, `--effort`) |
| `hivelet ask / task / report NAME --body "..."` | Question, work, or information that can wait |
| `hivelet report operator --body "..."` | Show you a finished result in the dashboard |
| `hivelet inbox`, `hivelet reply ID` | Read and answer mail |
| `hivelet listen` | Ends when mail arrives. Run it in the background of a joined session |
| `hivelet lead NAME --file PATH` | As the lead, hand the project to a teammate with a brief |
| `hivelet issues [N]` | Open GitHub issues, or one of them |
| `hivelet mcp` | The same tools for an MCP client |
| `hivelet doctor`, `hivelet skill` | Check this computer, and teach your own CLI to lead |
| `hivelet access`, `hivelet peer` | Other devices, and agents on other computers |

More: [agent mail and limits](docs/agent-mail.md), [quota holds](docs/quota-continuation.md), [MCP](docs/mcp.md),
[other computers](docs/remote.md), [several logins per provider](docs/profiles.md),
[what each CLI supports](docs/provider-capabilities.md).

## Permissions

| Start with | Agents may |
| --- | --- |
| `hivelet up` | Message each other, and work with each CLI's default headless permissions |
| `hivelet up --edit-root DIR` | Also edit files in that folder (Claude and Codex) |
| `hivelet up --edit-root DIR --full-access` | Run anything in that folder's projects without asking |

Without `--full-access`, Claude and Codex agents get the team mail as MCP tools for that launch only. Antigravity has no
such option, so its agents can do tasks there but cannot start a conversation themselves.
`--edit-root` is not a sandbox; see [Security](SECURITY.md). The server listens on this computer only, refuses requests
from other websites, and asks every other device for a token.

## Known limits

- **Young software.** It has a large offline test suite on Windows, Linux and macOS, but real use so far is mostly on
  Windows, by one person. Expect rough edges, and please report them.
- **Quota figures come from the CLIs.** They can be late or missing, and Hivelet says so instead of guessing. The share
  used by one project is an estimate, because providers report per account.
- **Quota holds** were seen working with a real Codex limit, for tasks that had not started yet. Continuing one that runs
  out halfway, and real Claude and Antigravity limits, are only covered by offline tests.
- **A lead you run yourself must listen.** Nothing can start a turn in a terminal you opened. Without `hivelet listen`
  in the background, mail waits until you or it looks.
- **Between computers,** messages travel but files do not. Use Git. I have connected
  from a second PC. The automatic tests use two servers on one computer.
- **On macOS and Linux,** if the server is killed (not stopped), a running agent turn goes on until the next start of
  Hivelet, which ends it.
- **Codex on native Windows** may be read-only without `--full-access`, until
  [its own sandbox is set up](docs/provider-capabilities.md#headless-commands-and-session-identity). It can still answer
  questions and send code as text.
- **Antigravity** supports one login here.
- Agents run in the same folder. Ask the lead to use Git worktrees when two of them edit at once.

## Update and remove

Stop `hivelet up` before upgrading or uninstalling (on Windows, a running `hivelet.exe` locks the binary):

```sh
pipx install --force git+https://github.com/isobed18/hivelet   # update
pipx uninstall hivelet                                              # remove
```

Your database and settings live in `~/.hivelet` (or `$HIVELET_HOME`): `hivelet.db`, `access-token`, `decks.json`,
and `peers.json`. Updating keeps them; delete that folder after uninstalling for a full removal.

To run in the background without keeping a terminal open: on Windows PowerShell,
`Start-Process -WindowStyle Hidden hivelet -ArgumentList "up","--edit-root","."`; on macOS/Linux,
`nohup hivelet up --edit-root . >/dev/null 2>&1 &`.

## Development

```sh
pip install -e ".[dev]"
python -m pytest
python -m ruff check src tests examples
```

The tests use fake providers and spend no quota. Issues and small pull requests are welcome. Much of the code was
written by Claude, Codex and Antigravity agents that Hivelet was coordinating at the time.

## Licence

[MIT](LICENSE)
