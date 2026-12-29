"""Per-project share of a provider's 5-hour window, and an operator limit on it.

Providers report one percentage per account, not per session. Hivelet samples that figure and
assigns each increase to the projects that were using the account at the time, split evenly. Use of
the same account outside Hivelet during that time is counted too, so the estimate errs high and a
limit stops early rather than late.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .server import HiveletRuntime

WINDOW_MINUTES = 300
SAMPLE_SECONDS = 60.0
SAME_WINDOW = timedelta(minutes=10)  # reported reset times drift by seconds between probes


def _time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class Usage:
    def __init__(self, runtime: HiveletRuntime) -> None:
        self.runtime = runtime
        self.store = runtime.store
        self.held: set[str] = set()  # sessions with work waiting for a limit
        self._active: set[tuple[str, str, str]] = set()  # (project, provider, account) since the last sample

    def set_limit(self, project_id: str, provider: str, max_pct: float | None) -> None:
        if provider == "remote":
            raise ValueError("Set usage limits on the receiving deck.")
        if max_pct is not None and self._mark(provider, "default") is None:
            self.runtime.quotas()
            if not self.store._one("SELECT 1 FROM usage_marks WHERE provider=? LIMIT 1", (provider,)):
                raise ValueError(f"{provider} does not report a 5-hour window here, so a limit could not be enforced.")
        with self.store.atomic() as db:
            db.execute("DELETE FROM usage_limits WHERE project_id=? AND provider=?", (project_id, provider))
            if max_pct is not None:
                db.execute("INSERT INTO usage_limits VALUES (?,?,?)", (project_id, provider, max_pct))

    def _mark(self, provider: str, account: str) -> Any:
        return self.store._one("SELECT * FROM usage_marks WHERE provider=? AND account=?", (provider, account))

    # -------------------------------------------------------------- measuring

    def note_activity(self) -> None:
        runtime = self.runtime
        with runtime._lock:
            sessions = {d.session_id for d in runtime._inflight.values() if d.provider != "remote"}
            sessions |= {sid for sid, t in runtime._terminals.items() if t.quiet_for() < 10}
        for sid in sessions:
            session = self.store.get_session(sid)
            agent = self.store.get_agent(session.agent_id)
            self._active.add((session.project_id, agent.provider, agent.account_ref or "default"))

    def sample_due(self) -> bool:
        limited = {(r["project_id"], r["provider"]) for r in self.store._all("SELECT * FROM usage_limits")}
        return any((project, provider) in limited for project, provider, _ in self._active)

    def observe(self, entries: list[dict[str, Any]]) -> None:
        self.note_activity()
        now = datetime.now(UTC)
        for entry in entries:
            window = next((w for w in entry.get("windows", [])
                           if w.get("minutes") == WINDOW_MINUTES and not w.get("group")), None)
            if not window or window.get("remaining_pct") is None or not window.get("reset_at") or entry["is_stale"]:
                continue
            key = (entry["provider"], entry["account_label"])
            used, reset = 100.0 - float(window["remaining_pct"]), window["reset_at"]
            users = sorted(p for p, *account in self._active if tuple(account) == key)
            with self.store.atomic() as db:
                mark = self._mark(*key)
                same = mark is not None and abs(_time(mark["reset_at"]) - _time(reset)) < SAME_WINDOW
                if same:
                    reset, growth = mark["reset_at"], used - mark["used_pct"]
                else:
                    # A fresh window starts at zero, but only a recent sample proves nobody else used it first.
                    recent = mark is not None and now - _time(mark["observed_at"]) < SAME_WINDOW
                    growth = used if recent else 0.0
                    db.execute("DELETE FROM project_usage WHERE provider=? AND account=?", key)
                if growth > 0:
                    for project in users:
                        db.execute(
                            "INSERT INTO project_usage VALUES (?,?,?,?) ON CONFLICT(project_id, provider, account)"
                            " DO UPDATE SET used_pct=used_pct+excluded.used_pct",
                            (project, *key, growth / len(users)))
                db.execute("INSERT OR REPLACE INTO usage_marks VALUES (?,?,?,?,?)",
                           (*key, reset, max(used, mark["used_pct"]) if same else used, now.isoformat()))
            self._active = {a for a in self._active if a[1:] != key}

    # -------------------------------------------------------------- limiting

    def summary(self, project_id: str) -> list[dict[str, Any]]:
        rows = self.store._all(
            "SELECT m.provider, m.account, m.reset_at, COALESCE(u.used_pct, 0) AS used, l.max_pct FROM usage_marks m"
            " LEFT JOIN project_usage u ON u.provider=m.provider AND u.account=m.account AND u.project_id=?"
            " LEFT JOIN usage_limits l ON l.provider=m.provider AND l.project_id=?"
            " ORDER BY m.provider, m.account", (project_id, project_id))
        now = datetime.now(UTC)
        out = []
        for row in rows:
            current = _time(row["reset_at"]) > now
            used = round(row["used"], 1) if current else 0.0
            out.append({
                "provider": row["provider"], "account_label": row["account"], "used_pct": used,
                "max_pct": row["max_pct"], "resets_at": row["reset_at"] if current else None,
                "reached": row["max_pct"] is not None and used >= row["max_pct"],
            })
        return out

    def blocked(self, project_id: str, provider: str, account: str | None) -> str | None:
        for item in self.summary(project_id):
            if item["reached"] and (item["provider"], item["account_label"]) == (provider, account or "default"):
                return (f"This project reached the operator's {item['max_pct']:g}% limit for {provider} in the current "
                        f"5-hour window, which resets at {item['resets_at']}.")
        return None

    def release(self) -> None:
        """Start held work again after a reset or a raised limit."""
        for sid in list(self.held):
            session = self.store.get_session(sid)
            agent = self.store.get_agent(session.agent_id)
            if self.blocked(session.project_id, agent.provider, agent.account_ref) is None:
                self.held.discard(sid)
                if session.is_default and session.state.value in ("idle", "active"):
                    self.runtime._dispatch_queued(session)
