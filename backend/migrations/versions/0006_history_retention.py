"""Persist bounded attempt logs and their expiry state.

Revision ID: 0006
Revises: 0005
"""

from alembic import op
import sqlalchemy as sa


revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("attempts", sa.Column("logs_truncated", sa.Boolean(), nullable=False, server_default=sa.text("false")))
    op.create_table(
        "log_chunks",
        sa.Column("attempt_id", sa.Uuid(), sa.ForeignKey("attempts.id"), primary_key=True),
        sa.Column("sequence", sa.Integer(), primary_key=True),
        sa.Column("stream", sa.String(6), nullable=False),
        sa.Column("payload", sa.LargeBinary()),
        sa.Column("size_bytes", sa.Integer(), nullable=False),
        sa.Column("payload_hash", sa.String(64), nullable=False),
        sa.Column("ingested_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("expired_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("sequence > 0", name="ck_log_sequence_positive"),
        sa.CheckConstraint("stream IN ('stdout','stderr')", name="ck_log_stream"),
        sa.CheckConstraint("size_bytes >= 0 AND size_bytes <= 16384", name="ck_log_chunk_size"),
    )


def downgrade() -> None:
    op.drop_table("log_chunks")
    op.drop_column("attempts", "logs_truncated")
