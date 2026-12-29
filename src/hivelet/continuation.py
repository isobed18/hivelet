"""Quota holds for managed turns, one per profile and model group. The original message owns the answer."""

from __future__ import annotations

import threading
from collections import defaultdict
from dataclasses import replace
from datetime import timedelta
from queue import Empty, SimpleQueue

from .models import Envelope, ProcessState, SessionState, TurnState
from .profiles import native_profile
from .quota import (
    antigravity_default_model,
    model_group,
    normalize_provider,
    parse_iso_utc,
    parse_observed_cli_limit,
    utc_now,
)
from .store import SessionStateError

FRESH = timedelta(minutes=5)
MARGIN = 30
RECHECK = 600
RETRIES = 3
HOLD = " WHERE provider=? AND account=? AND model_group=?"

LOW = 10  # percent left at which an agent is told to finish cleanly
LEAD_LOW = 20

# Only the original queued, unclaimed delivery can be woken, and only where Hivelet may start a turn.
WAITING = (
    " FROM quota_waits w JOIN turns t ON w.turn_id=t.id JOIN sessions s ON s.id=t.session_id"
    " WHERE t.state='queued' AND t.started_at IS NULL"
    " AND s.is_default=1 AND s.live=0 AND s.state IN ('idle','active')"
    " AND w.provider=? AND w.account=? AND w.model_group=?"
)


def _time(value):
    if not value:
        return None
    try:
        return parse_iso_utc(value)
    except ValueError:
        return None  # A named reset without an unambiguous date is not a deadline.


def _group(provider, model):
    if provider == "antigravity" and not model:
        model = antigravity_default_model()
    return model_group(provider, model)


def _windows(reading, group):
    """The limits that cover a model group: its own and those of the whole account."""
    if reading.get("windows"):
        return [w for w in reading["windows"] if w.get("group", "") in ("", group)]
    if reading.get("remaining_pct") is not None:
        return [{"minutes": None, "remaining_pct": reading["remaining_pct"], "reset_at": reading.get("reset_at")}]
    return []


def _evidence(reading, group):
    """After a reported limit, a group the reading does not list can only be judged by all limits."""
    return _windows(reading, group) or reading.get("windows") or []


def _blocker(windows, floor):
    low = [w for w in windows if w["remaining_pct"] is not None and w["remaining_pct"] <= floor]
    # An unknown reset cannot be bounded by a different, known window.
    def deadline(window):
        reset = _time(window["reset_at"])
        return (reset is None, reset)

    return max(low, key=deadline, default=None)


def _describe(minutes, pct, reset):
    other = f"{minutes}-minute limit" if minutes else "limit"
    window = {300: "5-hour limit", 10080: "weekly limit"}.get(minutes, other)
    at = _time(reset)
    when = f", resets {at.astimezone():%a %d %b %H:%M}" if at else ""
    return f"{window}, {'unknown amount' if pct is None else f'{pct:g}%'} left{when}"


class QuotaContinuation:
    def __init__(self, runtime, floor=3):
        self.runtime = runtime
        self.store = runtime.store
        self.floor = floor
        self.now = utc_now
        self._locks = defaultdict(threading.RLock)
        self._cache = {}
        self._notices = SimpleQueue()

    def _hold(self, lane):
        """A lane is a profile key plus the model group of the turn."""
        return self.store._one("SELECT * FROM quota_holds" + HOLD, lane)

    def _lane(self, key, turn_id, model):
        wait = self.wait(turn_id)
        return *key, wait["model_group"] if wait else _group(key[0], model)

    def _ready(self, hold):
        return hold["ready_until"] is not None and hold["ready_until"] > self.now().timestamp()

    def _probe(self, key):
        provider, label = key
        try:
            profile = native_profile(self.store, provider, label)
        except ValueError as exc:
            return self.runtime._unknown_quota(*key, str(exc))
        try:
            options = {"env": profile.environment()} if profile else {}
            record = self.runtime.quota.collect_one(provider, label, **options)
            if record.key != key:
                return self.runtime._unknown_quota(*key, "Quota profile mismatch.")
            return self.runtime._quota_dict(record, now=self.now())
        except Exception as exc:
            return self.runtime._unknown_quota(*key, f"Quota probe failed ({type(exc).__name__}).")

    def _fresh(self, entry):
        observed = _time(entry.get("observed_at"))
        return (observed and not entry.get("is_stale") and entry["status"] not in ("unknown", "stale")
                and timedelta(0) <= self.now() - observed <= FRESH)

    def reading(self, key):
        """Launch checks, dashboard refreshes and tool hooks share one probe per profile."""
        with self._locks[key]:
            previous = self._cache.get(key)
            hold = self._hold((*key, ""))
            if hold and not self._ready(hold):
                if not previous:
                    return self.runtime._unknown_quota(*key, "Waiting for the reported reset.")
                entry = previous[1]
                return entry if self._fresh(entry) else dict(entry, is_stale=True, status="stale")
            if previous and self.now() - previous[0] <= FRESH:
                entry = previous[1]
                observed = getattr(self.runtime.quota, "observed_store", None)
                if observed and entry["status"] == "unknown":
                    event = observed.get(*key, now=self.now())
                    if event:
                        return self.runtime._quota_dict(event, now=self.now())
                return entry
            entry = self._probe(key)
            # Age successful readings from observation. Throttle failed probes from the attempt.
            stamp = _time(entry["observed_at"]) if self._fresh(entry) else self.now()
            self._cache[key] = stamp, entry
            return entry

    def _signal(self, db, recipient, key, minutes, reset):
        args = (recipient, *key, minutes or 0)
        row = db.execute(
            "SELECT resets_at FROM quota_signals WHERE recipient=? AND provider=? AND account=? AND window_minutes=?",
            args).fetchone()
        if row:
            old = _time(row["resets_at"])
            if row["resets_at"] == (reset or "") or (old and old > self.now()):
                return False
        db.execute("INSERT OR REPLACE INTO quota_signals VALUES (?,?,?,?,?)", (*args, reset or ""))
        return True

    def short(self, agent):
        """Why this agent has too little quota to take on a project, or nothing."""
        key = normalize_provider(agent.provider), agent.account_ref or "default"
        entry = self.reading(key)
        if not self._fresh(entry):
            return ""
        return ", ".join(_describe(w["minutes"], w["remaining_pct"], w["reset_at"])
                         for w in _windows(entry, _group(key[0], agent.model))
                         if w["remaining_pct"] is not None and w["remaining_pct"] <= LOW)

    def warning(self, agent, hand_over=""):
        """Once per window. A lead hears it earlier, while it can still hand the project over."""
        if agent.provider == "remote":
            return ""
        key = normalize_provider(agent.provider), agent.account_ref or "default"
        entry = self.reading(key)
        if not self._fresh(entry):
            return ""
        warnings = []
        with self.store.atomic() as db:
            for w in _windows(entry, _group(key[0], agent.model)):
                minutes, pct, reset = w["minutes"], w["remaining_pct"], w["reset_at"]
                recipient = f"{agent.id} {w.get('group', '')}".rstrip()
                if pct is None or pct > (LEAD_LOW if hand_over else LOW):
                    continue
                if self._signal(db, recipient if pct <= LOW else f"lead:{recipient}", key, minutes, reset):
                    warnings.append(_describe(minutes, pct, reset))
        if not warnings:
            return ""
        if hand_over:
            return f"{key[0]}: {', '.join(warnings)}. {hand_over}"
        return (f"{key[0]}: {', '.join(warnings)}. Save progress now (commit or `hivelet checkpoint`), "
                "finish the current unit and stop cleanly.")

    def _notice(self, db, message, hold):
        leader = self.runtime.swarm.leader(message.project_id)
        if not leader and message.channel == "agent" and hold["next_check"] is None:
            leader = self.store.get_agent_by_name(message.sender)
        if not leader or message.channel == "notice":
            return
        minutes, reset = hold["window_minutes"], hold["resets_at"]
        key, group = (hold["provider"], hold["account"]), hold["model_group"]
        if not self._signal(db, f"hold:{leader.id} {group}".rstrip(), key, minutes, reset):
            return
        detail = f"{group} {_describe(minutes, hold['remaining_pct'], reset)}".lstrip()
        note = "" if hold["next_check"] else " No usable reset time. Automatic checks are paused."
        after = " It starts by itself after the reset."
        notice = self.runtime.router.send(Envelope(
            project_id=message.project_id, sender="Hivelet", recipient=leader.name,
            channel="notice", thread_ref=message.id,
        ), f"{message.recipient}'s task {message.id} waits for {key[0]} quota ({detail}).{note or after} "
           "Do not send it again. Give other work to another provider, or cancel the hold before you reassign it.")
        self._notices.put(notice)

    def notify(self):
        # Never submit a second turn while inside the coordinator's launch lock.
        while True:
            try:
                item = self._notices.get_nowait()
            except Empty:
                return
            agent = self.store.get_agent(item.session.agent_id)
            if item.session.state in (SessionState.ACTIVE, SessionState.IDLE):
                self.runtime._dispatch(agent, item.session, item.message, item.turn, None)

    def _start(self, db, lane, window):
        reset = _time(window["reset_at"])
        due = reset.timestamp() + MARGIN if reset else None
        db.execute("DELETE FROM quota_holds" + HOLD + " AND ready_until IS NOT NULL", lane)
        db.execute("INSERT OR IGNORE INTO quota_holds VALUES (?,?,?,?,?,?,?,NULL,?)",
                   (*lane[:2], window["minutes"], window["remaining_pct"], window["reset_at"], due,
                    1 + RETRIES if due else 0, lane[2]))
        return self._hold(lane)

    def _behind(self, turn):
        """A task held on another model keeps its place before later work in the same session."""
        return any(not self._ready(hold) for hold in self.store._all(
            "SELECT h.ready_until FROM turns t JOIN quota_waits w ON w.turn_id=t.id"
            " JOIN quota_holds h USING(provider,account,model_group) WHERE t.session_id=? AND t.state='queued'"
            " AND t.started_at IS NULL AND t.rowid<(SELECT rowid FROM turns WHERE id=?)", (turn.session_id, turn.id)))

    def blocked(self, key, turn, model, effort):
        if key[0] == "remote":
            return False
        with self._locks[key]:
            lane = self._lane(key, turn.id, model)
            hold = self._hold(lane)
            if not hold or self._ready(hold):
                entry = self.reading(key) if not hold else self._cache.get(key, (None, {}))[1]
                window = _blocker(_windows(entry, lane[2]), self.floor) if self._fresh(entry) else None
                if not window:
                    return self._behind(turn)
                hold = None
            with self.store.atomic() as db:
                current = self.store.get_turn(turn.id)
                if current.state != TurnState.QUEUED or current.started_at:
                    return True
                if not hold:
                    hold = self._start(db, lane, window)
                db.execute("INSERT OR IGNORE INTO quota_waits VALUES (?,?,?,?,?,NULL,NULL,?)",
                           (turn.id, *key, model, effort, lane[2]))
                self._notice(db, self.store.get_message(turn.message_id), hold)
            return True

    def exhausted(self, dispatch, result, proc_id) -> tuple[bool, bool]:
        """Return whether the provider reported exhaustion and whether we can safely resume."""
        if dispatch.provider == "remote":
            return False, False
        key = dispatch.provider, dispatch.account_label
        # An answer can discuss limits. It counts only when the provider gave no error text.
        event = parse_observed_cli_limit(*key, result.stderr or result.response, observed_at=self.now())
        if not event:
            return False, False
        with self._locks[key]:
            observed = getattr(self.runtime.quota, "observed_store", None)
            if observed is not None:
                observed.record(event)
            self.runtime._quota_cache = None
            previous = self._cache.get(key)
            known = previous[1] if previous and self._fresh(previous[1]) else {}
            reading = self.runtime._quota_dict(event, now=self.now())
            group = _group(key[0], dispatch.request.model)
            window = reading["windows"][0] if reading["windows"] else None
            if window and key[0] == "antigravity":
                window["group"] = window["label"] = group  # It has no limit for the whole account.
            elif window:
                group = group or window["group"]
            if window and event.status.value == "exhausted" and not _time(window["reset_at"]):
                # Messages such as "try again at 3:59 AM" carry no usable date. The CLI's usage command does.
                probed = self._probe(key)
                dated = [w for w in _evidence(probed, group) if w["remaining_pct"] is not None and _time(w["reset_at"])]
                if self._fresh(probed) and dated:
                    best = min(dated, key=lambda w: (
                        w["group"] != window["group"], w["minutes"] != window["minutes"], w["remaining_pct"]))
                    window.update(minutes=best["minutes"], reset_at=best["reset_at"])
            if window:
                # The message says nothing about the limits of other models.
                others = [w for w in known.get("windows", []) if w["group"] != window["group"]]
                reading["windows"] = [window, *others]
            self._cache[key] = self.now(), reading
            if event.status.value != "exhausted":
                return False, False
            lane = *key, group
            window = _blocker([window, *_windows(known, group)], self.floor) or window
            with self.store.atomic() as db:
                turn = self.store.get_turn(dispatch.turn_id)
                session = self.store.get_session(dispatch.session_id)
                if (turn.state != TurnState.RUNNING or not session.provider_session_ref or not session.is_default
                        or result.provider_session_id != session.provider_session_ref):
                    return True, False
                if self.resuming(turn.id):
                    return True, False
                if proc_id:
                    self.runtime._end_process(proc_id, ProcessState.EXITED, result.returncode)
                hold = self._start(db, lane, window)
                db.execute("INSERT OR REPLACE INTO quota_waits VALUES (?,?,?,?,?,?,?,?)", (
                    turn.id, *key, dispatch.request.model, dispatch.request.reasoning_effort,
                    session.provider_session_ref, proc_id, group))
                # Keep one receipt and the original queue position. The exited process records attempt one.
                db.execute("UPDATE turns SET state='queued',started_at=NULL,process_id=NULL WHERE id=?", (turn.id,))
                db.execute("UPDATE messages SET delivery_state='queued' WHERE id=?", (turn.message_id,))
                db.execute("UPDATE sessions SET state='idle' WHERE id=? AND state='active'", (session.id,))
                self._notice(db, self.store.get_message(turn.message_id), hold)
            return True, True

    def wait(self, turn_id):
        return self.store._one("SELECT * FROM quota_waits WHERE turn_id=?", (turn_id,))

    def resuming(self, turn_id):
        row = self.wait(turn_id)
        return bool(row and row["resume_ref"])

    def interrupted(self, session_id):
        return self.store._one("SELECT 1 FROM quota_waits w JOIN turns t ON t.id=w.turn_id"
                               " WHERE t.session_id=? AND t.state='queued' AND w.resume_ref IS NOT NULL", (session_id,))

    def request(self, request, message_id):
        wait = self.wait(request.turn_id)
        if not wait:
            return request
        request = replace(request, model=wait["model"], reasoning_effort=wait["effort"])
        if not wait["resume_ref"]:
            return request
        checkpoint = self.runtime.swarm.latest(message_id)
        body = ("The provider limit stopped you. Inspect the current state first. "
                "Do not repeat finished work. Continue the interrupted task.")
        if checkpoint:
            body += "\n\nYour last checkpoint:\n" + checkpoint["body"]
        return replace(request, message=body)

    def claim(self, turn, key, request):
        # The coordinator may have queued this turn before its predecessor exhausted the account.
        with self._locks[key]:
            settings = request or turn
            if self.blocked(key, turn, settings.model, settings.reasoning_effort):
                return False
            return self._claim(turn, self._lane(key, turn.id, settings.model))

    def _claim(self, turn, lane):
        with self.store.atomic() as db:
            current = self.store.get_turn(turn.id)
            if current.state != TurnState.QUEUED or current.started_at:
                return False
            wait = self.wait(turn.id)
            hold = self._hold(lane)
            if hold and not self._ready(hold):
                return False
            if wait:
                if self.store.has_continuation(turn.message_id):
                    self.runtime.router.fail(turn.message_id, error="Held task already reassigned.")
                    return False
                session = self.store.get_session(turn.session_id)
                if (lane[:2] != (wait["provider"], wait["account"]) or
                        (wait["resume_ref"] and session.provider_session_ref != wait["resume_ref"])):
                    raise SessionStateError("The held task's provider or native session changed.")
            claimed = self.store.claim_launch(turn.id)
            if claimed and hold and not db.execute("SELECT 1" + WAITING, lane).fetchone():
                db.execute("DELETE FROM quota_holds" + HOLD, lane)
            return claimed

    def info(self, session_id):
        row = self.store._one(
            "SELECT CASE WHEN w.resume_ref IS NULL THEN 'quota_low' ELSE 'quota_exhausted' END AS reason,"
            " h.provider,h.window_minutes,h.remaining_pct,h.resets_at,h.checks_left"
            " FROM quota_waits w JOIN quota_holds h USING(provider,account,model_group) JOIN turns t ON t.id=w.turn_id"
            " WHERE t.session_id=? AND t.state='queued' AND h.ready_until IS NULL"
            " ORDER BY t.created_at LIMIT 1", (session_id,))
        return dict(row) if row else None

    def cancel(self, message_id, *, takeover=False):
        with self.store.atomic():
            turn = self.store.get_turn_for_message(message_id)
            if not turn or turn.state != TurnState.QUEUED or turn.started_at or not self.wait(turn.id):
                raise SessionStateError("This task is not waiting for quota.")
            error = "Quota hold cancelled for reassignment." if takeover else "Quota hold cancelled."
            self.runtime.router.fail(message_id, error=error)
            self.runtime.mail.redeliver(turn.id, error, include_own=False)
            self.runtime._queue_outcome(self.store.get_message(message_id), "requested" if takeover else "cancelled")
        self.runtime._deliver_outcome(message_id)
        self.runtime.mail.host_finished(turn.id, None, error)
        self._wake(turn.session_id)

    def _wake(self, session_id):
        session = self.store.get_session(session_id)
        if session.is_default and session.state in (SessionState.ACTIVE, SessionState.IDLE):
            self.runtime._dispatch_queued(session)

    def sweep(self):
        for row in self.store._all("SELECT provider,account,model_group FROM quota_holds"):
            with self._locks[row["provider"], row["account"]]:
                sessions, failed = self._check(tuple(row))
            for turn_id, message_id, error in failed:
                self.runtime._deliver_outcome(message_id)
                self.runtime.mail.host_finished(turn_id, None, error)
            for sid in sessions:
                self._wake(sid)
        self.notify()

    def _check(self, lane):
        """Reserve a probe before I/O. Even a crash during the probe consumes its slot."""
        pending = "SELECT t.id,t.message_id,t.session_id" + WAITING
        delete = "DELETE FROM quota_holds" + HOLD
        key = lane[:2]
        now = self.now().timestamp()
        with self.store.atomic() as db:
            hold = self._hold(lane)
            if not hold:
                return (), ()
            rows = db.execute(pending, lane).fetchall()
            if not rows:
                db.execute(delete, lane)
                return (), ()
            if hold["next_check"] is None or hold["next_check"] > now:
                return (), ()
            # Reconfirm recovered quota only when an earlier model hold no longer blocks every launch.
            if hold["ready_until"] and all(self._behind(self.store.get_turn(r["id"])) for r in rows):
                return (), ()
            left = hold["checks_left"] - 1
            db.execute("UPDATE quota_holds SET next_check=?,checks_left=?,ready_until=NULL" + HOLD,
                       (now + RECHECK, max(0, left), *lane))

        entry = self._probe(key) if left >= 0 else self.runtime._unknown_quota(*key, "Probe budget spent.")
        self._cache[key] = self.now(), entry
        self.runtime._quota_cache = None
        windows = _evidence(entry, lane[2]) if self._fresh(entry) else []
        window = _blocker(windows, self.floor)
        confirmed = any(w["remaining_pct"] is not None and
                        hold["window_minutes"] in (None, w["minutes"]) for w in windows)
        with self.store.atomic() as db:
            rows = db.execute(pending, lane).fetchall()
            if not rows:
                db.execute(delete, lane)
                return (), ()
            if (confirmed and not window
                    and _time(entry["observed_at"]) >= _time(hold["resets_at"])
                    and _time(entry["observed_at"]) + FRESH > self.now()):
                # A restart between the positive probe and claim must neither re-probe nor bypass the gate.
                until = (_time(entry["observed_at"]) + FRESH).timestamp()
                db.execute("UPDATE quota_holds SET next_check=?,ready_until=?,checks_left=?" + HOLD,
                           (until, until, 1 + RETRIES, *lane))
                return {row["session_id"] for row in rows}, ()
            if window:
                reset = _time(window["reset_at"])
                due = max(now + RECHECK, reset.timestamp() + MARGIN) if reset else None
                db.execute("UPDATE quota_holds SET window_minutes=?,remaining_pct=?,resets_at=?,next_check=?,"
                           " checks_left=?" + HOLD,
                           (window["minutes"], window["remaining_pct"], window["reset_at"], due,
                            left if reset else 0, *lane))
                if not reset:
                    for row in rows:
                        self._notice(db, self.store.get_message(row["message_id"]), self._hold(lane))
                    return (), ()
            if left > 0:
                return (), ()
            error = f"{key[0]} quota did not recover after the reset and three further checks. Work stopped."
            failed = []
            for row in rows:
                if not self.runtime.mail.redeliver(row["id"], error):
                    message = self.runtime.router.fail(row["message_id"], error=error)
                    self.runtime._queue_outcome(message, "quota_timeout")
                failed.append((row["id"], row["message_id"], error))
            db.execute(delete, lane)
            return {row["session_id"] for row in rows}, failed
