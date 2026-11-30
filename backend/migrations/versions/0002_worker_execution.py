"""Add workers, attempts, and authoritative metrics.

Revision ID: 0002
Revises: 0001
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workers",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("workspace_id", sa.Uuid(), sa.ForeignKey("workspaces.id"), nullable=False),
        sa.Column("name", sa.String(100), nullable=False),
        sa.Column("credential_hash", sa.String(64), nullable=False, unique=True),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("supported_versions", postgresql.JSONB(), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("workspace_id", "name", name="uq_worker_workspace_name"),
    )
    op.create_table(
        "attempts",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("job_id", sa.Uuid(), sa.ForeignKey("jobs.id"), nullable=False),
        sa.Column("attempt_no", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.Uuid(), sa.ForeignKey("workers.id"), nullable=False),
        sa.Column("claim_request_id", sa.Uuid(), nullable=False),
        sa.Column("phase", sa.String(20), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("attempt_deadline_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("container_id", sa.String(64)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("exit_code", sa.Integer()),
        sa.Column("error_code", sa.String(50)),
        sa.Column("completion_manifest_hash", sa.String(64)),
        sa.Column("cleanup_confirmed", sa.Boolean(), nullable=False),
        sa.UniqueConstraint("job_id", "id", name="uq_attempt_job_id"),
        sa.UniqueConstraint("job_id", "attempt_no", name="uq_attempt_job_number"),
        sa.UniqueConstraint("worker_id", "claim_request_id", name="uq_attempt_worker_claim"),
        sa.CheckConstraint("attempt_no > 0", name="ck_attempt_no_positive"),
        sa.CheckConstraint("status IN ('ACTIVE','SUCCEEDED','FAILED','LOST','CANCELLED')", name="ck_attempt_status"),
        sa.CheckConstraint("phase IN ('STARTING','EXECUTING','PUBLISHING')", name="ck_attempt_phase"),
    )
    op.create_index(
        "ix_attempts_active_lease_expiry", "attempts", ["lease_expires_at"],
        postgresql_where=sa.text("status = 'ACTIVE'"),
    )
    op.create_foreign_key(
        "fk_jobs_current_attempt", "jobs", "attempts", ["id", "current_attempt_id"], ["job_id", "id"]
    )
    op.create_foreign_key(
        "fk_jobs_authoritative_attempt", "jobs", "attempts", ["id", "authoritative_attempt_id"], ["job_id", "id"]
    )
    op.create_table(
        "job_results",
        sa.Column("job_id", sa.Uuid(), sa.ForeignKey("jobs.id"), primary_key=True),
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("validated_metrics", postgresql.JSONB(), nullable=False),
        sa.Column("manifest_hash", sa.String(64), nullable=False),
        sa.Column("committed_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["job_id", "attempt_id"], ["attempts.job_id", "attempts.id"], name="fk_job_results_attempt"),
    )


def downgrade() -> None:
    op.drop_table("job_results")
    op.drop_constraint("fk_jobs_authoritative_attempt", "jobs", type_="foreignkey")
    op.drop_constraint("fk_jobs_current_attempt", "jobs", type_="foreignkey")
    op.drop_index("ix_attempts_active_lease_expiry", table_name="attempts")
    op.drop_table("attempts")
    op.drop_table("workers")
