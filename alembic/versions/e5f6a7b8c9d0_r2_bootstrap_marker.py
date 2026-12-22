"""r2_p0_01_system_bootstrap_state

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9
Create Date: 2026-12-22 19:15:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
import core.database


revision = "e5f6a7b8c9d0"
down_revision = "d4e5f6a7b8c9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "system_bootstrap_state",
        sa.Column("bootstrap_id", sa.String(length=32), nullable=False),
        sa.Column("initialized", sa.Boolean(), nullable=False),
        sa.Column("bootstrap_version", sa.String(length=16), nullable=False),
        sa.Column("expected_accounts_json", sa.JSON(), nullable=False),
        sa.Column("expected_kill_switches_json", sa.JSON(), nullable=False),
        sa.Column("initialized_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.Column("updated_at", core.database.UTCDatetime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("bootstrap_id"),
    )


def downgrade() -> None:
    op.drop_table("system_bootstrap_state")
