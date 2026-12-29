# Reach Hivelet from another device

Leave Hivelet listening on loopback. Choose one of these routes between devices you trust.
Anyone with access to the dashboard can send work to your agents with the permissions of the host deck.

## SSH forwarding

Start `hivelet up` on the computer running the agents. From the second computer, replace
`HOST` with your SSH destination and keep this command running.

```sh
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18790:127.0.0.1:8790 HOST
```

Open <http://127.0.0.1:18790/> on the second computer. SSH authenticates you and forwards the
connection to loopback, so no Hivelet token or extra server flag is needed. Other processes on
that computer can use the forwarded port too. Close the SSH connection to stop forwarding.
See the [OpenSSH forwarding options](https://man.openbsd.org/ssh.1#L).

## Tailscale Serve

Connect both devices to your tailnet. On the computer running the agents, check
`tailscale serve status` first to avoid replacing another service. Then run

```sh
tailscale serve --bg 8790
tailscale serve status
```

Follow the HTTPS setup prompt if needed. Use the full DNS name from the HTTPS URL as `NAME`,
without the scheme, port or slash. Start the deck and use another terminal there for the second command.

```sh
hivelet up --allow-host NAME
hivelet access --host NAME
```

Open the printed sign-in link privately on your other device. Hivelet sets a cookie and removes
the token from the URL. Keep the link out of logs, chat and screenshots. If it leaks, run
`hivelet access --rotate` privately, restart the deck and refresh any saved credentials.

Serve stays active across restarts. Run `tailscale serve --https=443 off` to turn off this proxy.
Use tailnet access rules to limit who can connect. Avoid Funnel, which exposes a service publicly.
See [Tailscale Serve](https://tailscale.com/docs/features/tailscale-serve) and the
[Serve command reference](https://tailscale.com/docs/reference/tailscale-cli/serve).

## Send work to an agent on another deck

Run Hivelet on both computers. On the receiving deck, choose an existing agent and project.
On the sending computer, use the same Hivelet home as your local server. Pick one route.

**SSH.** With the tunnel above open, save the forwarded address.

```sh
hivelet peer add desk http://127.0.0.1:18790
```

**HTTPS.** Copy the receiving deck's `access-token` file over a trusted channel to a private
file outside your repository. Replace `NAME` with the full DNS name and `PATH` with that file's
path. Use only the base URL here. Keep the sign-in link and raw token out of command arguments.

```sh
hivelet peer add desk https://NAME --token-file PATH
```

The CLI copies the token into the sending deck's private `peers.json` in `HIVELET_HOME`
(default `~/.hivelet`). You can delete the transfer copy. The file contains plain text and
the token grants access to the whole receiving deck. After rotating it, repeat `peer add`
with the new file. Only loopback URLs can use HTTP.

### Add the teammate

Run these commands on the sending computer. Replace `REMOTE` and `P` with the receiving
agent and project, and `LOCAL` with your sending project. `Away` is a new local name.

```sh
hivelet peer list
hivelet peer agent Away --peer desk --agent REMOTE --remote-project P --project LOCAL
```

Add `--port PORT` to `peer agent` if your local server uses a different port. Registration
creates the local row. The first message checks the destination. From a local agent session,
use [ordinary mail](agent-mail.md) or select Away in the dashboard.

```sh
hivelet ask Away --body "Which tests cover this change?"
hivelet task Away --key review-change --body "Review the change and report any failing tests."
hivelet report Away --body "The test fixture is ready."
```

The receiver sees the sender's name and computer name. Work uses the receiving project's files,
permissions, model and quota. Files do not sync. Open terminals and change provider settings on
the receiving deck. Questions and tasks return the answer or failure to the sender. A report
finishes locally as soon as the other deck queues it and needs no answer. To let agents initiate
work in both directions, repeat the setup on the other computer targeting a local provider there.

### Interruptions and cleanup

- To retry an uncertain send, repeat the same command with the same `--key`. Use a fresh key
  for new work. Check the local message with `hivelet receipt MESSAGE_ID`.
- The client retries an unconfirmed post with a key derived from the local message ID. Once it
  gets a remote ID, it polls only that receipt, including after a sending server restart.
- During an outage the dashboard shows when the peer became unreachable. Retries back off
  to 30 seconds and stop after 15 minutes of lost contact. A reachable agent may work longer.
  Redirects, certificate verification failures and HTTP 401 or 403 end the attempt immediately.
- Stopping Away stops the local client. Work already accepted can still run on the other deck.
  Check there before reassigning it. Queued work survives a receiving server restart. If that
  restart interrupts a running provider process, the sender gets a failure and work is not replayed.
- Remove the local teammate from the dashboard or with `hivelet remove Away` when done. Run `hivelet peer remove desk`
  to forget the address and token. This leaves message history and the receiving agent intact.

## Verification

Peer mail was tested with **two servers on one computer**, using separate homes, loopback ports
and fake providers. Tests covered both directions, duplicate sends, lost responses, server restarts,
stop and resume, incorrect tokens, redirects and provider failure. A fake clock covered a long outage.
Local access tests covered host and origin checks, sign-in cookies and bearer authentication.

The Serve syntax was checked against Tailscale's documentation. The author has connected from a second
PC, but there is no recorded test of mail between two physical machines or of an end-to-end HTTPS connection.
