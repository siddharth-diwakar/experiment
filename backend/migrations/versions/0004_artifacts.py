"""Store attempt-scoped artifact metadata.

Revision ID: 0004
Revises: 0003
"""

from alembic import op
import sqlalchemy as sa


revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "artifacts",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("attempt_id", sa.Uuid(), sa.ForeignKey("attempts.id"), nullable=False),
        sa.Column("name", sa.String(128), nullable=False),
        sa.Column("storage_key", sa.String(180), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), nullable=False),
        sa.Column("sha256", sa.String(64), nullable=False),
        sa.Column("state", sa.String(20), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("attempt_id", "name", name="uq_artifact_attempt_name"),
        sa.CheckConstraint("size_bytes >= 0", name="ck_artifact_size_nonnegative"),
        sa.CheckConstraint("state IN ('STAGED','COMMITTED','EXPIRED')", name="ck_artifact_state"),
    )


def downgrade() -> None:
    op.drop_table("artifacts")
