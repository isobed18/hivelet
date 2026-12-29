"""Track work delegated during a teammate's task, including turns handling its receipts."""

from .models import Message
from .store import Store


def sent(store: Store, sender_id: str, child: Message) -> None:
    """Only a fresh send can add an edge. Its parent always predates it."""
    with store.atomic() as db:
        turn = db.execute(
            "SELECT id, message_id FROM turns WHERE session_id=(SELECT id FROM sessions"
            " WHERE agent_id=? AND project_id=? AND is_default=1) AND state='running'",
            (sender_id, child.project_id),
        ).fetchone()
        if not turn:
            return
        host = store.get_message(turn["message_id"])
        parents = set()
        if host.channel == "agent" and host.intent != "report":
            parents.add(host.id)
        for receipt in _receipts(db, host.id):
            parents.update(r[0] for r in db.execute(
                "SELECT parent_id FROM handoff_waits WHERE child_id=? AND settled_by IS NULL",
                (receipt["thread_ref"],)))
        db.executemany("INSERT INTO handoff_waits(parent_id, child_id) VALUES (?,?)",
                       [(parent, child.id) for parent in parents])


def _receipts(db, host_id):
    return db.execute(
        "SELECT thread_ref, idempotency_key FROM messages WHERE channel='notice' AND sender='Hivelet'"
        " AND (id=? OR id IN (SELECT message_id FROM mail_reads WHERE turn_id="
        " (SELECT id FROM turns WHERE message_id=?)))"
        " AND idempotency_key IN ('receipt:' || thread_ref, 'followup:' || thread_ref)",
        (host_id, host_id),
    ).fetchall()


def answered(db, host_id: str) -> None:
    """Consume a final receipt only when its reader succeeds, before deciding if this answer is interim."""
    for receipt in _receipts(db, host_id):
        child = receipt["thread_ref"]
        if receipt["idempotency_key"] == f"receipt:{child}" and db.execute(
            "SELECT 1 FROM handoff_waits WHERE parent_id=? AND interim=1", (child,),
        ).fetchone():
            continue
        db.execute("UPDATE handoff_waits SET settled_by=? WHERE child_id=? AND settled_by IS NULL",
                   (host_id, child))
    # Preserve the original receipt even if a pending outcome is replayed after a restart.
    db.execute("UPDATE handoff_waits SET interim=1 WHERE parent_id=? AND settled_by IS NULL", (host_id,))


def waiting_for(store: Store, parent_id: str) -> list[str]:
    return [row[0] for row in store._all(
        "SELECT DISTINCT recipient FROM handoff_waits JOIN messages ON id=child_id"
        " WHERE parent_id=? AND interim=1 ORDER BY recipient", (parent_id,))]


def finished(store: Store, host_id: str):
    """Only the turn consuming the last outstanding answer can finish an interim task."""
    for row in store._all(
        "SELECT DISTINCT parent_id FROM handoff_waits w WHERE settled_by=?"
        " AND EXISTS (SELECT 1 FROM handoff_waits WHERE parent_id=w.parent_id AND interim=1)"
        " AND NOT EXISTS (SELECT 1 FROM handoff_waits WHERE parent_id=w.parent_id AND settled_by IS NULL)",
        (host_id,),
    ):
        yield store.get_message(row["parent_id"])
