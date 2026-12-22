"""p0_02_config_active_unique_constraint

Revision ID: b2c3d4e5f6a7
Revises: a8d8de4e9b06
Create Date: 2026-12-22 18:35:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "b2c3d4e5f6a7"
down_revision = "a8d8de4e9b06"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "config_snapshots",
        sa.Column("scope", sa.String(length=32), nullable=False, server_default="GLOBAL"),
    )
    op.create_index(
        "uq_config_active_per_scope",
        "config_snapshots",
        ["scope"],
        unique=True,
        postgresql_where=sa.text("status = 'ACTIVE'"),
        sqlite_where=sa.text("status = 'ACTIVE'"),
    )


def downgrade() -> None:
    op.drop_index("uq_config_active_per_scope", table_name="config_snapshots")
    op.drop_column("config_snapshots", "scope")
