# Quota holds and continuation

Hivelet checks the selected provider and local profile before starting a managed turn.
It reuses a reading up to five minutes old, then probes once. Unknown or stale readings
allow ordinary work to start. A window with **3% or less** remaining holds the turn in
its queue. The runtime option `quota_floor` changes this threshold. The separate project
usage limit still applies.

Some limits cover only some models: the weekly Opus and Sonnet limits of Claude, and the
two Antigravity groups (Gemini, Claude and GPT). They hold only turns that use those models.
An Antigravity agent without a model follows the default in the CLI's own settings file. A
model Hivelet cannot place in a group starts normally and is held when the CLI reports a
limit; it then resumes once every group in the reading is above the threshold.

Work for one agent keeps its order: a later task on another model waits behind a held one.
Cancel the hold to let it run.

## During a turn

At **10% or less**, the between-tools hook warns the agent once per window. It gives the
reported reset time and asks the agent to save progress with a commit or
`hivelet checkpoint`, finish the current unit and stop cleanly.

## When the lead runs low

The lead is told earlier, at **20% or less**, at the start of its next turn, between two tool calls or in its inbox.
It can hand the project over with `hivelet lead NAME --file PATH` (`hand_over_lead` over MCP). The file is a brief
for the new lead. The lead decides when and to whom, and may keep the role if the reset is close.

- Unread receipts and reports go along with the brief, and later answers to work the old lead gave out go to the new
  lead. Questions addressed to the old lead stay with it.
- The old lead stays on the team. The dashboard shows who took over.
- A teammate that has 10% or less itself, or cannot send mail in this project, is refused.
- If the new lead's first turn fails, the role goes back to the old one.
- A lead that is already stopped by its limit cannot hand over. Choose another lead in the dashboard.

Overload (503, 529) and context-length errors are failures, never quota holds.
If the CLI reports exhaustion, Hivelet records the exited process. With a confirmed
native session, the original task keeps its queue position. After recovery, Hivelet
sends one continuation to that session using the same profile, model and reasoning effort.
It asks the agent to inspect current state, avoid repeating finished work and continue,
including the latest checkpoint for this task if available. The sender gets the final
answer on the original task. A first launch without a confirmed session or a second
exhaustion fails normally. Native compaction and paid usage settings stay untouched.

## While waiting

The orchestrator gets a hold notice for the affected provider, profile, model group and window.
Independent work can go to another provider. In the overview, each agent's `hold` shows
`reason`, `provider`, `window_minutes`, `remaining_pct`, `resets_at` and `checks_left`.
The last field includes the first reset check. A missing window length is shown as null.

Hivelet waits for the latest blocking reset plus 30 seconds. It probes that profile once
per held group and requires fresh evidence of recovery. If quota is still low or unknown, it checks up
to three more times, at least ten minutes apart, respecting any later reset. If recovery
is still unconfirmed, work stops and the sender and orchestrator are notified. Without
an unambiguous reset time, work stays held with no timer and Hivelet reports it immediately.

A stopped session is not probed; its task is checked again on resume. If you join the
agent from your own CLI, a task that never started appears in its inbox. Joining is refused
while a task waits in the middle of its work.

## Cancel or reassign

- Send `POST /api/messages/{id}/cancel-hold` to cancel a waiting task. Use the original
  message ID. A launch already claimed cannot be cancelled this way.
- Send `POST /api/messages/{id}/takeover` to cancel and request a replacement decision
  from the project orchestrator. Review the checkpoint before reissuing work.

Holds, check budgets and launch claims survive a server restart. A replaced or redelivered
task cannot resume. If the server exits after claiming a launch, verify the work before
retrying. Hivelet will report the interrupted delivery and will not launch it again.
