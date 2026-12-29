"""Offline provider stand-ins. Executed as children of Hivelet's normal process manager."""

import json
import os
import sys
from http.client import HTTPConnection
from pathlib import Path


def emit(**event):
    print(json.dumps(event))


def argument(flag):
    return argv[argv.index(flag) + 1]


def api(path, data=None):
    conn = HTTPConnection("127.0.0.1", int(port), timeout=5)
    try:
        conn.request("POST" if data else "GET", "/api/" + path, json.dumps(data) if data else None,
                     {"Content-Type": "application/json"})
        response = conn.getresponse()
        assert response.status == 200, response.status
        return json.load(response)
    finally:
        conn.close()


def yield_task():
    assert Path(os.environ["CODEX_HOME"]).name == "blue"
    overview = api("overview?include_quotas=false")
    actor = next(a for a in overview["agents"] if a["name"] == "worker")
    path = f"messages/{actor['task_message_id']}/checkpoints"
    checkpoint = dict(sender=actor["name"], project=actor["project_id"], key="publish",
                      body="  λ — verified\n" + prompt, relinquish=True)
    # Retrying a lost acknowledgement must not create a second incident.
    for _ in range(2):
        assert api(path, checkpoint)["succession_requested"]
    return "Yielded"


def orchestrate():
    assert Path(os.environ["CLAUDE_CONFIG_DIR"]).name == "control"
    if not prompt.startswith("{"):
        return "Acknowledged"
    event = json.loads(prompt)
    assert event["event"] == "succession" and event["account_selection_required"]
    assert event["profile_capabilities"]["antigravity"]["selector"] is None
    return json.dumps(dict(action="replace", character=event["character"], name="next",
                           provider=target, account_ref=alias, model="requested",
                           body=event["checkpoint"] + "\n  check the result  "))


port, target, alias, provider, *argv = sys.argv[1:]
prompt = sys.stdin.buffer.read().decode("utf-8")
model = argument("--model")
if provider == "claude":
    sid = argument("--resume" if "--resume" in argv else "--session-id")
    emit(type="result", session_id=sid, model=model, result=orchestrate())
elif provider == "codex":
    assert argv[0] == "exec" and argv[-1] == "-" and "--json" in argv
    if model == "initial":
        answer = yield_task()
    else:
        assert Path(os.environ["CODEX_HOME"]).name == alias
        answer = prompt
    emit(type="thread.started", thread_id="thread-" + model, model=model)
    emit(type="item.completed", item=dict(type="agent_message", text=answer))
    emit(type="turn.completed")
elif provider == "antigravity":
    assert argument("--input-format") == argument("--output-format") == "stream-json"
    emit(event="init", conversation_id="conversation-next", model=model)
    emit(event="result", result=dict(status="SUCCESS", conversation_id="conversation-next",
                                     response=json.loads(prompt)["message"]["content"]))
else:
    raise AssertionError(provider)
