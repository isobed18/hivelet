# Several logins for one provider

By default every agent uses the login its CLI already has. Claude Code and Codex can also run from a second
configuration folder, for example a work and a private subscription. Use logins that belong to you and that the
provider allows. Hivelet never switches an agent to another login by itself, also not when quota runs out.

1. Choose a private folder outside your repositories and set `HIVELET_PROFILES_DIR` to its absolute path before you
   start the server.
2. For a lowercase alias like `blue`, create the folder below and sign in once with the provider's own CLI while the
   variable points to it.

   | Provider | Variable | Folder |
   | --- | --- | --- |
   | [Claude Code](https://code.claude.com/docs/en/env-vars) | `CLAUDE_CONFIG_DIR` | `claude/blue` |
   | [Codex](https://developers.openai.com/codex/auth/) | `CODEX_HOME` | `codex/blue` |

3. Enter `blue` as the profile alias when you add the agent in the dashboard.

- An agent keeps its login once it has started work. Add a new agent to use another one.
- A missing or moved folder stops the launch. Hivelet does not fall back to the default login.
- Hivelet does not read login files. It selects a folder; only the provider knows who is signed in. A system keyring can
  make two Codex folders share one login.
- Quota is read per login. Antigravity supports only its current login.
