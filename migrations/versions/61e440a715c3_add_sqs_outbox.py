"""Add per-job transport and a durable local SQS outbox."""

from alembic import op
import sqlalchemy as sa


revision = "61e440a715c3"
down_revision = "8d931afb0c42"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("jobs", sa.Column("queue_transport", sa.String(8), server_default="postgres", nullable=False))
    op.add_column("jobs", sa.Column("dispatch_generation", sa.Integer(), server_default="0", nullable=False))
    op.create_check_constraint(
        "ck_jobs_transport", "jobs",
        "(queue_transport = 'postgres' AND dispatch_generation >= 0) OR "
        "(queue_transport = 'sqs' AND dispatch_generation >= 1)",
    )
    op.create_table(
        "job_outbox",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column("job_id", sa.Integer(), sa.ForeignKey("jobs.id"), nullable=False),
        sa.Column("generation", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(10), server_default="ready", nullable=False),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("send_attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column("replays", sa.Integer(), server_default="0", nullable=False),
        sa.Column("claim_token", sa.Uuid()),
        sa.Column("claim_expires_at", sa.DateTime(timezone=True)),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("job_id", "generation", name="uq_job_outbox_generation"),
        sa.CheckConstraint("generation > 0 AND send_attempts BETWEEN 0 AND 8 AND replays BETWEEN 0 AND 3",
                           name="ck_job_outbox_budget"),
        sa.CheckConstraint("state IN ('ready', 'sending', 'sent', 'parked', 'cancelled')", name="ck_job_outbox_state"),
        sa.CheckConstraint(
            "(state = 'sending' AND claim_token IS NOT NULL AND claim_expires_at IS NOT NULL) OR "
            "(state <> 'sending' AND claim_token IS NULL AND claim_expires_at IS NULL)",
            name="ck_job_outbox_claim",
        ),
    )
    op.create_index("ix_job_outbox_due", "job_outbox", ["next_attempt_at", "event_id"],
                    postgresql_where=sa.text("state IN ('ready', 'sending')"))


def downgrade():
    connection = op.get_bind()
    connection.exec_driver_sql("LOCK TABLE jobs, job_outbox IN ACCESS EXCLUSIVE MODE")
    if connection.scalar(sa.text(
        "SELECT EXISTS (SELECT 1 FROM job_outbox) OR "
        "EXISTS (SELECT 1 FROM jobs WHERE queue_transport = 'sqs')"
    )):
        raise RuntimeError("Switch transports without downgrading a database that contains outbox history.")
    op.drop_table("job_outbox")
    op.drop_constraint("ck_jobs_transport", "jobs", type_="check")
    op.drop_column("jobs", "dispatch_generation")
    op.drop_column("jobs", "queue_transport")
