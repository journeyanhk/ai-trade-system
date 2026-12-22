"""p1_03_audit_chain_head_and_event_unique

Revision ID: d4e5f6a7b8c9
Revises: c3d4e5f6a7b8
Create Date: 2026-12-22 19:00:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
import core.database


revision = "d4e5f6a7b8c9"
down_revision = "c3d4e5f6a7b8"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "audit_chain_head",
        sa.Column("chain_id", sa.String(length=32), nullable=False),
        sa.Column("last_seq_no", sa.Integer(), nullable=False),
        sa.Column("last_hash", sa.String(length=64), nullable=False),
        sa.Column("updated_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("chain_id"),
    )
    with op.batch_alter_table("audit_logs") as batch_op:
        batch_op.create_unique_constraint("uq_audit_logs_event_id", ["event_id"])


def downgrade() -> None:
    with op.batch_alter_table("audit_logs") as batch_op:
        batch_op.drop_constraint("uq_audit_logs_event_id", type_="unique")
    op.drop_table("audit_chain_head")
