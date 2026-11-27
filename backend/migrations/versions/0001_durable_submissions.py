"""Create the initial durable submission tables.

Revision ID: 0001
Revises:
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workspaces",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.String(100), nullable=False, unique=True),
        sa.Column("max_active_leases", sa.Integer(), nullable=False),
        sa.Column("max_waiting_jobs", sa.Integer(), nullable=False),
        sa.CheckConstraint("max_active_leases > 0", name="ck_workspace_active_positive"),
        sa.CheckConstraint("max_waiting_jobs > 0", name="ck_workspace_waiting_positive"),
    )
    op.create_table(
        "users",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("workspace_id", sa.Uuid(), sa.ForeignKey("workspaces.id"), nullable=False),
        sa.Column("github_numeric_id", sa.BigInteger(), nullable=False, unique=True),
        sa.Column("display_name", sa.String(100), nullable=False),
        sa.Column("role", sa.String(20), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.CheckConstraint("role IN ('contributor', 'operator')", name="ck_user_role"),
    )
    op.create_table(
        "workload_versions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.String(100), nullable=False),
        sa.Column("version", sa.String(50), nullable=False),
        sa.Column("description", sa.String(500), nullable=False),
        sa.Column("image_repository", sa.String(200), nullable=False),
        sa.Column("image_digest", sa.String(71), nullable=False),
        sa.Column("command", postgresql.JSONB(), nullable=False),
        sa.Column("input_schema", postgresql.JSONB(), nullable=False),
        sa.Column("result_schema", postgresql.JSONB(), nullable=False),
        sa.Column("resource_profile", postgresql.JSONB(), nullable=False),
        sa.Column("supported_platforms", postgresql.JSONB(), nullable=False),
        sa.Column("artifacts", postgresql.JSONB(), nullable=False),
        sa.Column("execution_policy", postgresql.JSONB(), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.UniqueConstraint("name", "version", name="uq_workload_name_version"),
    )
    op.create_table(
        "jobs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("workspace_id", sa.Uuid(), sa.ForeignKey("workspaces.id"), nullable=False),
        sa.Column("owner_id", sa.Uuid(), sa.ForeignKey("users.id"), nullable=False),
        sa.Column("workload_version_id", sa.Uuid(), sa.ForeignKey("workload_versions.id"), nullable=False),
        sa.Column("resolved_parameters", postgresql.JSONB(), nullable=False),
        sa.Column("resolved_limits", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("label", sa.String(128)),
        sa.Column("group_id", sa.Uuid()),
        sa.Column("current_attempt_id", sa.Uuid()),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("ready_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("cancellation_requested_at", sa.DateTime(timezone=True)),
        sa.Column("authoritative_attempt_id", sa.Uuid()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("parent_job_id", sa.Uuid(), sa.ForeignKey("jobs.id")),
        sa.CheckConstraint("attempt_count >= 0 AND max_attempts > 0", name="ck_job_attempt_budget"),
        sa.CheckConstraint(
            "status IN ('QUEUED','RUNNING','RETRY_WAIT','CANCEL_REQUESTED','SUCCEEDED','FAILED','CANCELLED')",
            name="ck_job_status",
        ),
    )
    op.create_index("ix_jobs_ready", "jobs", ["ready_at", "created_at", "id"], postgresql_where=sa.text("status IN ('QUEUED','RETRY_WAIT')"))
    op.create_index("ix_jobs_workspace_created", "jobs", ["workspace_id", "created_at", "id"])
    op.create_table(
        "submission_keys",
        sa.Column("workspace_id", sa.Uuid(), sa.ForeignKey("workspaces.id"), primary_key=True),
        sa.Column("actor_id", sa.Uuid(), sa.ForeignKey("users.id"), primary_key=True),
        sa.Column("operation", sa.String(30), primary_key=True),
        sa.Column("key", sa.String(128), primary_key=True),
        sa.Column("canonical_request_hash", sa.String(64), nullable=False),
        sa.Column("job_id", sa.Uuid(), sa.ForeignKey("jobs.id"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
    )
    op.create_table(
        "job_events",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True),
        sa.Column("job_id", sa.Uuid(), sa.ForeignKey("jobs.id"), nullable=False),
        sa.Column("attempt_id", sa.Uuid()),
        sa.Column("event_type", sa.String(50), nullable=False),
        sa.Column("safe_details", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
    )
    op.create_index("ix_job_events_job_id_id", "job_events", ["job_id", "id"])


def downgrade() -> None:
    op.drop_index("ix_job_events_job_id_id", table_name="job_events")
    op.drop_table("job_events")
    op.drop_table("submission_keys")
    op.drop_index("ix_jobs_workspace_created", table_name="jobs")
    op.drop_index("ix_jobs_ready", table_name="jobs")
    op.drop_table("jobs")
    op.drop_table("workload_versions")
    op.drop_table("users")
    op.drop_table("workspaces")
