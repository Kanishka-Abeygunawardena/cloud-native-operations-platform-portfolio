from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger, CheckConstraint, DateTime, ForeignKey, Identity, Index, LargeBinary, String,
    UniqueConstraint, Uuid, func, text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from cloud_native_operations_platform.database import Base


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        CheckConstraint("status IN ('pending', 'running', 'succeeded', 'failed')", name="ck_jobs_status"),
        CheckConstraint(
            "max_attempts > 0 AND attempt_count BETWEEN 0 AND max_attempts",
            name="ck_jobs_attempts",
        ),
        CheckConstraint(
            "(status = 'running' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL"
            " AND attempt_count > 0) OR"
            " (status <> 'running' AND claim_token IS NULL AND lease_expires_at IS NULL)",
            name="ck_jobs_lease",
        ),
        CheckConstraint(
            "(status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)",
            name="ck_jobs_finished",
        ),
        CheckConstraint("(status = 'succeeded') = (result IS NOT NULL)", name="ck_jobs_result"),
        CheckConstraint(
            "(queue_transport = 'postgres' AND dispatch_generation >= 0) OR "
            "(queue_transport = 'sqs' AND dispatch_generation >= 1)", name="ck_jobs_transport",
        ),
        CheckConstraint("traceparent IS NULL OR (traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$' AND substring(traceparent from 4 for 32) <> repeat('0', 32) AND substring(traceparent from 37 for 16) <> repeat('0', 16))", name="ck_jobs_traceparent"),
        Index("ix_jobs_pending_due", "run_after", "id", postgresql_where=text("status = 'pending'")),
        Index("ix_jobs_running_lease", "lease_expires_at", "id", postgresql_where=text("status = 'running'")),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    status: Mapped[str] = mapped_column(String(32), default="pending", nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    queue_transport: Mapped[str] = mapped_column(String(8), server_default="postgres")
    dispatch_generation: Mapped[int] = mapped_column(server_default=text("0"))
    attempt_count: Mapped[int] = mapped_column(server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(server_default=text("3"))
    run_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    claim_token: Mapped[UUID | None] = mapped_column(Uuid)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    result: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    last_error_code: Mapped[str | None] = mapped_column(String(32))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    traceparent: Mapped[str | None] = mapped_column(String(55), nullable=True)


class OutboxEvent(Base):
    __tablename__ = "job_outbox"
    __table_args__ = (
        UniqueConstraint("job_id", "generation", name="uq_job_outbox_generation"),
        CheckConstraint("generation > 0 AND send_attempts BETWEEN 0 AND 8 AND replays BETWEEN 0 AND 3",
                        name="ck_job_outbox_budget"),
        CheckConstraint("state IN ('ready', 'sending', 'sent', 'parked', 'cancelled')", name="ck_job_outbox_state"),
        CheckConstraint(
            "(state = 'sending' AND claim_token IS NOT NULL AND claim_expires_at IS NOT NULL) OR "
            "(state <> 'sending' AND claim_token IS NULL AND claim_expires_at IS NULL)",
            name="ck_job_outbox_claim",
        ),
        Index("ix_job_outbox_due", "next_attempt_at", "event_id", postgresql_where=text("state IN ('ready', 'sending')")),
    )

    event_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("jobs.id"))
    generation: Mapped[int]
    state: Mapped[str] = mapped_column(String(10), server_default="ready")
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    send_attempts: Mapped[int] = mapped_column(server_default=text("0"))
    replays: Mapped[int] = mapped_column(server_default=text("0"))
    claim_token: Mapped[UUID | None]
    claim_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class JobRequestKey(Base):
    __tablename__ = "job_request_keys"
    __table_args__ = (
        CheckConstraint("octet_length(key_digest) = 32", name="ck_job_request_key_digest"),
    )

    key_digest: Mapped[bytes] = mapped_column(LargeBinary(), primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("jobs.id"), unique=True)
    accepted_updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class JobHistory(Base):
    __tablename__ = "job_history"
    __table_args__ = (
        CheckConstraint("attempt >= 0 AND generation >= 0", name="ck_job_history_counters"),
        CheckConstraint("transport IN ('postgres', 'sqs')", name="ck_job_history_transport"),
        CheckConstraint(
            "event_type IN ('accepted', 'claimed', 'succeeded', 'retry_scheduled', 'failed', "
            "'lease_recovered', 'dispatch_rearmed', 'transport_changed')",
            name="ck_job_history_event_type",
        ),
        CheckConstraint(
            "(from_status IS NULL OR from_status IN ('pending', 'running', 'succeeded', 'failed')) "
            "AND to_status IN ('pending', 'running', 'succeeded', 'failed')",
            name="ck_job_history_status",
        ),
        CheckConstraint(
            "reason IS NULL OR reason IN ('handler_error', 'permanent_handler_error', 'payload_too_large', "
            "'unsupported_payload', 'lease_expired')",
            name="ck_job_history_reason",
        ),
        Index("ix_job_history_job_event", "job_id", "event_id"),
    )

    event_id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    job_id: Mapped[int] = mapped_column(ForeignKey("jobs.id"))
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.clock_timestamp())
    event_type: Mapped[str] = mapped_column(String(24))
    from_status: Mapped[str | None] = mapped_column(String(32))
    to_status: Mapped[str] = mapped_column(String(32))
    attempt: Mapped[int]
    transport: Mapped[str] = mapped_column(String(8))
    generation: Mapped[int]
    reason: Mapped[str | None] = mapped_column(String(32))
