from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

from sqlalchemy import Text, case, cast, func, insert, select, text, update
from sqlalchemy.orm import Session

from cloud_native_operations_platform.job_history import record_event
from cloud_native_operations_platform.models import Job, OutboxEvent


LEASE_DURATION = timedelta(seconds=30)
MAX_PAYLOAD_BYTES = 1024 * 1024
RECOVERY_BATCH_SIZE = 50
LOCK_TIMEOUT_MS = 1000
STATEMENT_TIMEOUT_MS = 3000
IDLE_TRANSACTION_TIMEOUT_MS = 5000
jobs = Job.__table__


@dataclass(frozen=True)
class Claim:
    job_id: int
    attempt_count: int
    max_attempts: int
    token: UUID
    payload: dict[str, Any] | None
    transport: str = "postgres"
    generation: int = 0
    traceparent: str | None = None


@dataclass(frozen=True)
class DispatchMessage:
    event_id: UUID
    job_id: int
    generation: int


def enqueue(session: Session, job_id: int, generation: int, due: datetime) -> None:
    # Inline defaults avoid RETURNING so an API can enqueue with INSERT alone.
    session.execute(insert(OutboxEvent.__table__).inline().values(
        event_id=uuid4(), job_id=job_id, generation=generation, next_attempt_at=due,
    ))


@dataclass(frozen=True)
class Recovery:
    job_id: int
    attempt_count: int
    status: str


def failure_status(attempt_count: int, max_attempts: int, retryable: bool) -> str:
    return "pending" if retryable and attempt_count < max_attempts else "failed"


def outcome_values(
    status: str, attempt_count: int, result: dict[str, Any] | None, error_code: str | None
) -> dict[str, Any]:
    values = {
        "status": status,
        "claim_token": None,
        "lease_expires_at": None,
        "result": result,
        "last_error_code": error_code,
        "finished_at": None if status == "pending" else func.clock_timestamp(),
        "updated_at": func.clock_timestamp(),
    }
    if status == "pending":
        # Start with 5 and 10 seconds, and cap exponential backoff at one minute.
        delay = timedelta(seconds=min(60, 5 * 2 ** min(attempt_count - 1, 4)))
        values["run_after"] = func.clock_timestamp() + delay
    return values


def set_transaction_limits(session: Session) -> None:
    session.execute(
        text(
            "SELECT set_config('lock_timeout', :lock, true), "
            "set_config('statement_timeout', :statement, true), "
            "set_config('idle_in_transaction_session_timeout', :idle, true)"
        ),
        {
            "lock": f"{LOCK_TIMEOUT_MS}ms",
            "statement": f"{STATEMENT_TIMEOUT_MS}ms",
            "idle": f"{IDLE_TRANSACTION_TIMEOUT_MS}ms",
        },
    )


@contextmanager
def queue_transaction(session_factory: Callable[[], Session]) -> Iterator[Session]:
    with session_factory() as session, session.begin():
        set_transaction_limits(session)
        yield session


def claim_statement(predicate):
    bounded_payload = case(
        (func.octet_length(cast(jobs.c.payload, Text)) <= MAX_PAYLOAD_BYTES, jobs.c.payload),
        else_=None,
    )
    return (
        update(jobs)
        .where(predicate)
        .values(
            status="running",
            claim_token=uuid4(),
            lease_expires_at=func.clock_timestamp() + LEASE_DURATION,
            attempt_count=jobs.c.attempt_count + 1,
            updated_at=func.clock_timestamp(),
        )
        .returning(
            jobs.c.id.label("job_id"), jobs.c.attempt_count, jobs.c.max_attempts,
            jobs.c.claim_token.label("token"), bounded_payload.label("payload"),
            jobs.c.queue_transport.label("transport"), jobs.c.dispatch_generation.label("generation"),
            jobs.c.traceparent,
        )
    )


def record_claim(session, row) -> Claim | None:
    if row is None:
        return None
    claim = Claim(**row)
    record_event(session, claim.job_id, "claimed", "pending", "running",
                 claim.attempt_count, claim.transport, claim.generation)
    return claim


def write_outcome(session, predicate, transport, status, attempt_count, event_type, result=None, error_code=None):
    values = outcome_values(status, attempt_count, result, error_code)
    schedule = transport == "sqs" and status == "pending"
    if schedule:
        values["dispatch_generation"] = jobs.c.dispatch_generation + 1
    row = session.execute(
        update(jobs).where(predicate).values(**values)
        .returning(jobs.c.id, jobs.c.dispatch_generation, jobs.c.run_after)
    ).one_or_none()
    if row is None:
        return False
    if schedule:
        enqueue(session, row.id, row.dispatch_generation, row.run_after)
    record_event(session, row.id, event_type, "running", status, attempt_count,
                 transport, row.dispatch_generation, reason=error_code)
    return True


class JobQueue:
    def __init__(self, session_factory: Callable[[], Session]):
        self.session_factory = session_factory

    def claim(self) -> Claim | None:
        candidate = (
            select(jobs.c.id)
            .where(
                jobs.c.status == "pending",
                jobs.c.queue_transport == "postgres",
                jobs.c.run_after <= func.statement_timestamp(),
                jobs.c.attempt_count < jobs.c.max_attempts,
            )
            .order_by(jobs.c.run_after, jobs.c.id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .cte("candidate")
        )
        with queue_transaction(self.session_factory) as session:
            row = session.execute(claim_statement(jobs.c.id == candidate.c.id)).mappings().one_or_none()
            return record_claim(session, row)

    def claim_event(self, message: DispatchMessage) -> Claim | Literal["ack", "defer", "poison"]:
        with queue_transaction(self.session_factory) as session:
            event = session.get(OutboxEvent, message.event_id)
            if event is None or (event.job_id, event.generation) != (message.job_id, message.generation):
                return "poison"
            row = session.execute(
                select(jobs.c.status, jobs.c.queue_transport, jobs.c.dispatch_generation,
                       jobs.c.attempt_count, jobs.c.max_attempts)
                .where(jobs.c.id == message.job_id).with_for_update()
            ).one_or_none()
            if row is None or row.dispatch_generation < message.generation:
                return "poison"
            if (row.queue_transport != "sqs" or row.dispatch_generation > message.generation
                    or row.status in {"succeeded", "failed"}):
                return "ack"
            if row.status != "pending" or row.attempt_count >= row.max_attempts:
                return "defer"
            claimed = session.execute(claim_statement(
                (jobs.c.id == message.job_id) & (jobs.c.run_after <= func.clock_timestamp())
            )).mappings().one_or_none()
            return record_claim(session, claimed) or "defer"

    def succeed(self, claim: Claim, result: dict[str, Any]) -> bool:
        return self._finish(claim, "succeeded", result=result)

    def fail(self, claim: Claim, error_code: str, *, retryable: bool) -> str | None:
        status = failure_status(claim.attempt_count, claim.max_attempts, retryable)
        return status if self._finish(claim, status, error_code=error_code) else None

    def _finish(
        self, claim: Claim, status: str, *,
        result: dict[str, Any] | None = None, error_code: str | None = None,
    ) -> bool:
        owner = (
            jobs.c.id == claim.job_id,
            jobs.c.status == "running",
            jobs.c.claim_token == claim.token,
            jobs.c.queue_transport == claim.transport,
            jobs.c.dispatch_generation == claim.generation,
        )
        with queue_transaction(self.session_factory) as session:
            # Acquire the row lock before checking the wall clock. A wait can outlast the lease.
            if session.scalar(select(jobs.c.id).where(*owner).with_for_update()) is None:
                return False
            return write_outcome(
                session, (jobs.c.id == claim.job_id) & (jobs.c.lease_expires_at > func.clock_timestamp()),
                claim.transport, status, claim.attempt_count,
                "retry_scheduled" if status == "pending" else status, result, error_code,
            )

    def recover_expired(self, *, transport: Literal["postgres", "sqs"] = "postgres") -> list[Recovery]:
        expired = (
            select(jobs.c.id, jobs.c.attempt_count, jobs.c.max_attempts)
            .where(jobs.c.queue_transport == transport, jobs.c.status == "running",
                   jobs.c.lease_expires_at <= func.statement_timestamp())
            .order_by(jobs.c.lease_expires_at, jobs.c.id)
            .limit(RECOVERY_BATCH_SIZE)
            .with_for_update(skip_locked=True)
        )
        recovered = []
        with queue_transaction(self.session_factory) as session:
            if transport == "sqs":
                from cloud_native_operations_platform.database import migration_heads
                from cloud_native_operations_platform.kind_demo import check_schema

                check_schema(session.connection(), migration_heads())
            for row in session.execute(expired).all():
                status = failure_status(row.attempt_count, row.max_attempts, retryable=True)
                recovered_job = write_outcome(
                    session, (jobs.c.id == row.id) & (jobs.c.lease_expires_at <= func.clock_timestamp()),
                    transport, status, row.attempt_count, "lease_recovered", error_code="lease_expired",
                )
                if recovered_job:
                    recovered.append(Recovery(row.id, row.attempt_count, status))
        return recovered
