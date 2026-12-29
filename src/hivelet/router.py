"""MessageRouter: explicit-recipient routing with idempotent, state-tracked delivery.

Rules:

1. The explicit ``Envelope.recipient`` is the only routing input. The message body is opaque: it is
   never parsed for agent/provider names, never rewritten, never judged. A message to ``atlas`` that
   says "ask codex and claude to check agy" goes to ``atlas`` and nowhere else.
2. Every message lands in the recipient's durable default session for the project. Surface, thread,
   DM vs channel, retries, reconnects and per-turn model overrides never change the session.
3. Same idempotency key => same message, same turn, ``deduplicated=True``. No duplicate work.
4. Delivery state moves ``queued -> delivered -> answered | failed``, in lock-step with the turn.
   A failure marks the message and turn; it never rotates, resets or stops the session.
"""

from __future__ import annotations

from hivelet.models import (
    DeliveryState,
    EnqueueResult,
    Envelope,
    Message,
    TurnState,
    new_id,
)
from hivelet.store import IdempotencyConflictError, NotFoundError, Store


class UnknownRecipientError(LookupError):
    """The explicit recipient is not a registered agent. We fail loudly instead of guessing from text."""


class MessageRouter:
    def __init__(self, store: Store) -> None:
        self.store = store

    @staticmethod
    def idempotency_key(surface: str, *parts: str) -> str:
        """Stable key from a surface's own event identity, e.g. ('slack', channel_id, ts).

        Retries and reconnects redeliver the same surface identity, so they map to the same key.
        """
        if not surface or not parts or any(not str(p).strip() for p in parts):
            raise ValueError("surface and every identity part must be non-empty")
        return ":".join([surface, *map(str, parts)])

    def send(self, envelope: Envelope, body: str) -> EnqueueResult:
        """Persist and queue ``body`` for ``envelope.recipient``. Idempotent per idempotency key."""
        store = self.store
        if envelope.idempotency_key:
            existing = store.get_message_by_key(envelope.idempotency_key)
            if existing is not None:
                if existing.session_id is None:
                    raise IdempotencyConflictError(
                        f"idempotency key {envelope.idempotency_key!r} belongs to reply {existing.id}"
                    )
                # Re-run through the store for the content check; returns the stored rows untouched.
                msg, turn, dedup = store.enqueue_message(
                    envelope,
                    body,
                    idempotency_key=envelope.idempotency_key,
                    recipient_agent_id=existing.recipient_agent_id,
                    session_id=existing.session_id,
                    create_turn=False,
                )
                return EnqueueResult(
                    message=msg, session=store.get_session(msg.session_id), turn=turn, deduplicated=dedup
                )

        agent = store.get_agent_by_name(envelope.recipient)
        if agent is None:
            raise UnknownRecipientError(f"no agent named {envelope.recipient!r}")
        store.get_project(envelope.project_id)  # raises NotFoundError for an unknown project

        key = envelope.idempotency_key or new_id("idem")  # no key => caller opted out of dedupe
        with store.atomic():
            session = store.get_or_create_durable_session(agent.id, envelope.project_id)
            msg, turn, dedup = store.enqueue_message(
                envelope,
                body,
                idempotency_key=key,
                recipient_agent_id=agent.id,
                session_id=session.id,
                create_turn=True,
            )
        return EnqueueResult(message=msg, session=store.get_session(session.id), turn=turn, deduplicated=dedup)

    def _turn_id(self, message: Message) -> str:
        turn = self.store.get_turn_for_message(message.id)
        if turn is None:
            raise NotFoundError(f"message {message.id} has no turn")
        return turn.id

    def deliver(self, message_id: str, *, process_id: str | None = None) -> Message:
        """queued -> delivered; its turn starts running (optionally linked to the executing process).

        Raises SessionStateError (and changes nothing) if the session is stopped or reset.
        """
        with self.store.atomic():
            msg = self.store.get_message(message_id)
            self.store.start_turn(self._turn_id(msg), process_id=process_id)
            return self.store.transition_message(message_id, DeliveryState.DELIVERED)

    def answer(self, message_id: str, *, reply_body: str | None = None) -> tuple[Message, Message | None]:
        """delivered -> answered; turn completed. An optional reply is recorded verbatim, without a turn."""
        with self.store.atomic():
            msg = self.store.get_message(message_id)
            turn_id = self._turn_id(msg)
            if self.store.get_turn(turn_id).state is not TurnState.COMPLETED:  # already closed if read from the inbox
                self.store.finish_turn(turn_id, TurnState.COMPLETED)
            answered = self.store.transition_message(message_id, DeliveryState.ANSWERED)
            reply = None
            if reply_body is not None:
                reply_env = Envelope(
                    project_id=msg.project_id,
                    sender=msg.recipient,
                    recipient=msg.sender,
                    channel=msg.channel,
                    thread_ref=msg.thread_ref,
                    is_dm=msg.is_dm,
                )
                reply, _, _ = self.store.enqueue_message(
                    reply_env,
                    reply_body,
                    idempotency_key=f"reply:{msg.id}",
                    recipient_agent_id=None,
                    session_id=None,
                    create_turn=False,
                    delivery_state=DeliveryState.DELIVERED,
                    in_reply_to=msg.id,
                )
        return answered, reply

    def fail(self, message_id: str, *, error: str) -> Message:
        """queued|delivered -> failed; the turn fails too. The session is left exactly as it was."""
        with self.store.atomic():
            msg = self.store.get_message(message_id)
            self.store.finish_turn(self._turn_id(msg), TurnState.FAILED, error=error)
            return self.store.transition_message(message_id, DeliveryState.FAILED, error=error)

    def queued_for(self, session_id: str) -> list[Message]:
        """Next-turn queue for a session (steering without killing the running turn)."""
        return self.store.list_messages(session_id=session_id, delivery_state=DeliveryState.QUEUED)
