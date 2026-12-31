"""p3_r2_budget_request_digest

Revision ID: c3d4e5f6a709
Revises: b2c3d4e5f608
Create Date: 2026-12-31 10:20:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "c3d4e5f6a709"
down_revision = "b2c3d4e5f608"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("ai_budget_reservations") as batch_op:
        batch_op.add_column(sa.Column("request_digest", sa.String(length=64), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table("ai_budget_reservations") as batch_op:
        batch_op.drop_column("request_digest")
