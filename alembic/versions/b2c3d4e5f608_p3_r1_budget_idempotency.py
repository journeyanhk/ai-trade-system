"""p3_r1_budget_idempotency

Revision ID: b2c3d4e5f608
Revises: a1b2c3d4e5f7
Create Date: 2026-12-30 13:50:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "b2c3d4e5f608"
down_revision = "a1b2c3d4e5f7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("ai_budget_reservations") as batch_op:
        batch_op.add_column(sa.Column("idempotency_key", sa.String(length=128), nullable=True))
        batch_op.create_unique_constraint("uq_ai_budget_reservations_idempotency_key", ["idempotency_key"])


def downgrade() -> None:
    with op.batch_alter_table("ai_budget_reservations") as batch_op:
        batch_op.drop_constraint("uq_ai_budget_reservations_idempotency_key", type_="unique")
        batch_op.drop_column("idempotency_key")
