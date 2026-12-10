"""PostgreSQL ownership, publishing leases, and bounded recovery for SQS notifications."""

from dataclasses import dataclass
from datetime import timedelta
from random import uniform
from uuid import UUID, uuid4

from sqlalchemy import and_, func, or_, select, update

from cloud_native_operations_platform.job_history import record_event
from cloud_native_operations_platform.job_queue import DispatchMessage, jobs, queue_transaction
from cloud_native_operations_platform.models import OutboxEvent


PUBLISH_LEASE = timedelta(seconds=15)
RECONCILE_AGE = timedelta(minutes=2)
MAX_SEND_ATTEMPTS = 8
MAX_REPLAYS = 3
REPORT_LIMIT = 20
events = OutboxEvent.__table__
current_job = (
    (jobs.c.id == events.c.job_id) & (jobs.c.dispatch_generation == events.c.generation)
    & (jobs.c.queue_transport == "sqs") & (jobs.c.status == "pending")
)
replayable = or_(
    events.c.state == "parked",
    and_(events.c.state == "sent", events.c.sent_at <= func.clock_timestamp() - RECONCILE_AGE),
)


@dataclass(frozen=True)
class Publication:
    message: DispatchMessage
    token: UUID
    attempt: int
    traceparent: str | None = None


class Outbox:
    def __init__(self, session_factory):
        self.sessions = session_factory

    def reserve(self) -> Publication | None:
        with queue_transaction(self.sessions) as session:
            row = session.execute(
                select(OutboxEvent, jobs.c.traceparent).join(jobs, current_job)
                .where(
                    jobs.c.run_after <= func.clock_timestamp(),
                    events.c.next_attempt_at <= func.clock_timestamp(),
                    or_(events.c.state == "ready",
                        (events.c.state == "sending") & (events.c.claim_expires_at <= func.clock_timestamp())),
                )
                .order_by(events.c.next_attempt_at, events.c.event_id).limit(1)
                .with_for_update(of=events, skip_locked=True)
            ).one_or_none()
            if row is None:
                return None
            event, traceparent = row
            if event.send_attempts >= MAX_SEND_ATTEMPTS:
                event.state, event.claim_token, event.claim_expires_at = "parked", None, None
                return None
            token = uuid4()
            event.claim_token, event.state = token, "sending"
            event.claim_expires_at = func.clock_timestamp() + PUBLISH_LEASE
            event.send_attempts += 1
            return Publication(DispatchMessage(event.event_id, event.job_id, event.generation),
                               token, event.send_attempts, traceparent)

    def finish(self, publication: Publication, *, sent: bool) -> str | None:
        with queue_transaction(self.sessions) as session:
            owner = (events.c.event_id == publication.message.event_id, events.c.state == "sending",
                     events.c.claim_token == publication.token)
            if session.scalar(select(events.c.event_id).where(*owner).with_for_update()) is None:
                return None
            values = {"claim_token": None, "claim_expires_at": None}
            if sent:
                values.update(state="sent", sent_at=func.clock_timestamp())
            elif publication.attempt == MAX_SEND_ATTEMPTS:
                values.update(state="parked")
            else:
                delay = min(60, 2 ** publication.attempt * uniform(0.8, 1.2))
                values.update(state="ready", next_attempt_at=func.clock_timestamp() + timedelta(seconds=delay))
            return session.scalar(
                update(events).where(*owner, events.c.claim_expires_at > func.clock_timestamp())
                .values(**values).returning(events.c.state)
            )

    def report(self):
        with queue_transaction(self.sessions) as session:
            counts = session.execute(
                select(events.c.state, func.count()).join(jobs, current_job).group_by(events.c.state)
            ).all()
            eligible = (
                select(events.c.event_id).join(jobs, current_job)
                .where(replayable, events.c.replays < MAX_REPLAYS, jobs.c.run_after <= func.clock_timestamp())
                .order_by(events.c.next_attempt_at, events.c.event_id).limit(REPORT_LIMIT)
            )
            age = session.scalar(select(func.extract(
                "epoch", func.clock_timestamp() - func.min(jobs.c.run_after),
            )).select_from(jobs).where(jobs.c.queue_transport == "sqs", jobs.c.status == "pending",
                                      jobs.c.run_after <= func.clock_timestamp()))
            return {"current": dict(counts), "oldest_due_seconds": int(age or 0),
                    "replay_candidates": [str(value) for value in session.scalars(eligible)]}

    def rearm(self, event_id: UUID) -> bool:
        with queue_transaction(self.sessions) as session:
            # Serialize with the consumer and transport rollback by locking the job first.
            job = session.execute(
                select(jobs.c.id, jobs.c.attempt_count, jobs.c.dispatch_generation).join(events, current_job)
                .where(events.c.event_id == event_id, jobs.c.run_after <= func.clock_timestamp())
                .with_for_update(of=jobs)
            ).one_or_none()
            if job is None:
                return False
            rearmed = session.scalar(
                update(events).where(events.c.event_id == event_id, replayable, events.c.replays < MAX_REPLAYS)
                .values(state="ready", send_attempts=0, replays=events.c.replays + 1,
                        sent_at=None, next_attempt_at=func.clock_timestamp())
                .returning(events.c.event_id)
            )
            if rearmed is None:
                return False
            record_event(session, job.id, "dispatch_rearmed", "pending", "pending",
                         job.attempt_count, "sqs", job.dispatch_generation)
            return True

    def transfer_to_postgres(self, job_id: int) -> bool:
        with queue_transaction(self.sessions) as session:
            job = session.execute(
                update(jobs).where(jobs.c.id == job_id, jobs.c.queue_transport == "sqs", jobs.c.status == "pending")
                .values(queue_transport="postgres", updated_at=func.clock_timestamp())
                .returning(jobs.c.dispatch_generation, jobs.c.attempt_count)
            ).one_or_none()
            if job is None:
                return False
            session.execute(
                update(events).where(events.c.job_id == job_id, events.c.generation == job.dispatch_generation)
                .values(state="cancelled", claim_token=None, claim_expires_at=None)
            )
            record_event(session, job_id, "transport_changed", "pending", "pending",
                         job.attempt_count, "postgres", job.dispatch_generation)
            return True
