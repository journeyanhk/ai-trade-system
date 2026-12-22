"""p1_01_ai_budget_reservations

Revision ID: c3d4e5f6a7b8
Revises: b2c3d4e5f6a7
Create Date: 2026-12-22 18:45:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
import core.database


revision = "c3d4e5f6a7b8"
down_revision = "b2c3d4e5f6a7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ai_budget_reservations",
        sa.Column("reservation_id", sa.String(length=64), nullable=False),
        sa.Column("billing_month", sa.String(length=7), nullable=False),
        sa.Column("task_type", sa.String(length=64), nullable=False),
        sa.Column("model_tier", sa.String(length=32), nullable=False),
        sa.Column("estimated_cost_usd", sa.Numeric(precision=24, scale=8), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("trace_id", sa.String(length=64), nullable=False),
        sa.Column("created_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.Column("updated_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("reservation_id"),
    )
    with op.batch_alter_table("ai_budget_usage") as batch_op:
        batch_op.add_column(sa.Column("reservation_id", sa.String(length=64), nullable=True))
        batch_op.create_unique_constraint("uq_ai_budget_usage_reservation_id", ["reservation_id"])
        batch_op.create_foreign_key(
            "fk_ai_budget_usage_reservation_id",
            "ai_budget_reservations",
            ["reservation_id"],
            ["reservation_id"],
        )


def downgrade() -> None:
    with op.batch_alter_table("ai_budget_usage") as batch_op:
        batch_op.drop_constraint("fk_ai_budget_usage_reservation_id", type_="foreignkey")
        batch_op.drop_constraint("uq_ai_budget_usage_reservation_id", type_="unique")
        batch_op.drop_column("reservation_id")
    op.drop_table("ai_budget_reservations")
