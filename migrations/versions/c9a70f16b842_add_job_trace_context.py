"""Persist optional internal trace context without changing job behavior."""
from alembic import op
import sqlalchemy as sa

revision = "c9a70f16b842"
down_revision = "724a8fa945bd"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("jobs", sa.Column("traceparent", sa.String(55), nullable=True))
    op.create_check_constraint("ck_jobs_traceparent", "jobs", "traceparent IS NULL OR (traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$' AND substring(traceparent from 4 for 32) <> repeat('0', 32) AND substring(traceparent from 37 for 16) <> repeat('0', 16))")


def downgrade():
    connection = op.get_bind()
    connection.exec_driver_sql("LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
    if connection.scalar(sa.text("SELECT EXISTS (SELECT 1 FROM jobs WHERE traceparent IS NOT NULL)")):
        raise RuntimeError("Cannot discard persisted trace context.")
    op.drop_constraint("ck_jobs_traceparent", "jobs", type_="check")
    op.drop_column("jobs", "traceparent")
