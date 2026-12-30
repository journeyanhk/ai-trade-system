"""td_02_ai_budget_month_locks

Revision ID: a1b2c3d4e5f7
Revises: f6a7b8c9d0e1
Create Date: 2026-12-30 13:13:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
import core.database


revision = "a1b2c3d4e5f7"
down_revision = "f6a7b8c9d0e1"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ai_budget_month_locks",
        sa.Column("billing_month", sa.String(length=7), nullable=False),
        sa.Column("created_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("billing_month"),
    )


def downgrade() -> None:
    op.drop_table("ai_budget_month_locks")
