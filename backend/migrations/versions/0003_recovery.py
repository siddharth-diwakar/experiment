"""Record terminal job failure reasons.

Revision ID: 0003
Revises: 0002
"""

from alembic import op
import sqlalchemy as sa


revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("failure_code", sa.String(50)))


def downgrade() -> None:
    op.drop_column("jobs", "failure_code")
