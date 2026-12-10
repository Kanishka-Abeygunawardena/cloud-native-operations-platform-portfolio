"""Add transactional request keys and job lifecycle history."""

from alembic import op
import sqlalchemy as sa


revision = "724a8fa945bd"
down_revision = "61e440a715c3"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "job_request_keys",
        sa.Column("key_digest", sa.LargeBinary(), primary_key=True),
        sa.Column("job_id", sa.Integer(), sa.ForeignKey("jobs.id"), unique=True, nullable=False),
        sa.Column("accepted_updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("octet_length(key_digest) = 32", name="ck_job_request_key_digest"),
    )
    op.create_table(
        "job_history",
        sa.Column("event_id", sa.BigInteger(), sa.Identity(always=True), primary_key=True),
        sa.Column("job_id", sa.Integer(), sa.ForeignKey("jobs.id"), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), server_default=sa.func.clock_timestamp(), nullable=False),
        sa.Column("event_type", sa.String(24), nullable=False),
        sa.Column("from_status", sa.String(32)),
        sa.Column("to_status", sa.String(32), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("transport", sa.String(8), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("reason", sa.String(32)),
        sa.CheckConstraint("attempt >= 0 AND generation >= 0", name="ck_job_history_counters"),
        sa.CheckConstraint("transport IN ('postgres', 'sqs')", name="ck_job_history_transport"),
        sa.CheckConstraint(
            "event_type IN ('accepted', 'claimed', 'succeeded', 'retry_scheduled', 'failed', "
            "'lease_recovered', 'dispatch_rearmed', 'transport_changed')",
            name="ck_job_history_event_type",
        ),
        sa.CheckConstraint(
            "(from_status IS NULL OR from_status IN ('pending', 'running', 'succeeded', 'failed')) "
            "AND to_status IN ('pending', 'running', 'succeeded', 'failed')",
            name="ck_job_history_status",
        ),
        sa.CheckConstraint(
            "reason IS NULL OR reason IN ('handler_error', 'permanent_handler_error', 'payload_too_large', "
            "'unsupported_payload', 'lease_expired')",
            name="ck_job_history_reason",
        ),
    )
    op.create_index("ix_job_history_job_event", "job_history", ["job_id", "event_id"])


def downgrade():
    connection = op.get_bind()
    connection.exec_driver_sql("LOCK TABLE jobs, job_request_keys, job_history IN ACCESS EXCLUSIVE MODE")
    if connection.scalar(sa.text(
        "SELECT EXISTS (SELECT 1 FROM job_request_keys) OR EXISTS (SELECT 1 FROM job_history)"
    )):
        raise RuntimeError("Cannot discard committed request keys or job history.")
    op.drop_table("job_history")
    op.drop_table("job_request_keys")
