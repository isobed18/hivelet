# Security

Hivelet starts coding agents on your computer. Please read this before you rely on it.

- **`--full-access` means what it says.** Agents in that folder can run any command as you. A prompt hidden in a file, web
  page or issue can mislead them. Hivelet marks GitHub issue text as untrusted, but it cannot make an agent safe.
- **`--edit-root` is not a sandbox.** Use a virtual machine or a separate user account if you need one.
- **A task runs with the recipient's permissions.** Agents can give work to every teammate in their project, also to
  a remote one or to your own joined session. If that teammate may do more, the sender can ask it to.
- **The server listens on `127.0.0.1`.** Other programs of the same user can reach it. Requests from other websites are
  refused, and other devices need the access token. Do not put the port on the internet.
- **Local data is not encrypted.** Messages, tasks and results are in `~/.hivelet`. Hivelet does not read or store
  provider logins.

To report a vulnerability, use **Security > Report a vulnerability** on GitHub instead of a public issue. If you do
not see that button, open an issue that only asks for a private contact, without any details. Only the latest version gets
fixes.
