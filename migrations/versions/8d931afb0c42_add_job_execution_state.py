"""Add durable queue state to jobs.

Revision ID: 8d931afb0c42
Revises: f0c54f3ad450
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB


revision = "8d931afb0c42"
down_revision = "f0c54f3ad450"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False))
    op.add_column("jobs", sa.Column("max_attempts", sa.Integer(), server_default=sa.text("3"), nullable=False))
    op.add_column("jobs", sa.Column("run_after", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False))
    op.add_column("jobs", sa.Column("claim_token", sa.Uuid()))
    op.add_column("jobs", sa.Column("lease_expires_at", sa.DateTime(timezone=True)))
    op.add_column("jobs", sa.Column("result", JSONB()))
    op.add_column("jobs", sa.Column("last_error_code", sa.String(32)))
    op.add_column("jobs", sa.Column("finished_at", sa.DateTime(timezone=True)))

    op.create_check_constraint("ck_jobs_status", "jobs", "status IN ('pending', 'running', 'succeeded', 'failed')")
    op.create_check_constraint("ck_jobs_attempts", "jobs", "max_attempts > 0 AND attempt_count BETWEEN 0 AND max_attempts")
    op.create_check_constraint(
        "ck_jobs_lease", "jobs",
        "(status = 'running' AND claim_token IS NOT NULL AND lease_expires_at IS NOT NULL"
        " AND attempt_count > 0) OR"
        " (status <> 'running' AND claim_token IS NULL AND lease_expires_at IS NULL)",
    )
    op.create_check_constraint("ck_jobs_finished", "jobs", "(status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)")
    op.create_check_constraint("ck_jobs_result", "jobs", "(status = 'succeeded') = (result IS NOT NULL)")
    op.create_index("ix_jobs_pending_due", "jobs", ["run_after", "id"], postgresql_where=sa.text("status = 'pending'"))
    op.create_index(
        "ix_jobs_running_lease", "jobs", ["lease_expires_at", "id"], postgresql_where=sa.text("status = 'running'")
    )


def downgrade() -> None:
    op.drop_index("ix_jobs_running_lease", table_name="jobs")
    op.drop_index("ix_jobs_pending_due", table_name="jobs")
    for name in ("ck_jobs_result", "ck_jobs_finished", "ck_jobs_lease", "ck_jobs_attempts", "ck_jobs_status"):
        op.drop_constraint(name, "jobs", type_="check")
    for column in (
        "finished_at", "last_error_code", "result", "lease_expires_at",
        "claim_token", "run_after", "max_attempts", "attempt_count",
    ):
        op.drop_column("jobs", column)
