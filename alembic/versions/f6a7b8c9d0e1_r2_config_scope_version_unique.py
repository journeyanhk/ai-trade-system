"""r2_p0_03_config_scope_version_unique

Revision ID: f6a7b8c9d0e1
Revises: e5f6a7b8c9d0
Create Date: 2026-12-22 19:25:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa


revision = "f6a7b8c9d0e1"
down_revision = "e5f6a7b8c9d0"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        op.execute("DROP INDEX IF EXISTS uq_config_active_per_scope")
        op.execute(
            """
            CREATE TABLE config_snapshots_new (
                config_version_id VARCHAR(64) NOT NULL PRIMARY KEY,
                scope VARCHAR(32) NOT NULL DEFAULT 'GLOBAL',
                version_num INTEGER NOT NULL,
                config_hash VARCHAR(64) NOT NULL,
                payload_json JSON NOT NULL,
                status VARCHAR(32) NOT NULL,
                change_reason TEXT NOT NULL,
                approved_by VARCHAR(64) NOT NULL,
                approved_at DATETIME NOT NULL,
                effective_at DATETIME NOT NULL,
                created_at DATETIME NOT NULL,
                CONSTRAINT uq_config_scope_version UNIQUE (scope, version_num)
            )
            """
        )
        op.execute(
            """
            INSERT INTO config_snapshots_new (
                config_version_id, scope, version_num, config_hash, payload_json,
                status, change_reason, approved_by, approved_at, effective_at, created_at
            )
            SELECT
                config_version_id, scope, version_num, config_hash, payload_json,
                status, change_reason, approved_by, approved_at, effective_at, created_at
            FROM config_snapshots
            """
        )
        op.execute("DROP TABLE config_snapshots")
        op.execute("ALTER TABLE config_snapshots_new RENAME TO config_snapshots")
        op.create_index(
            "uq_config_active_per_scope",
            "config_snapshots",
            ["scope"],
            unique=True,
            sqlite_where=sa.text("status = 'ACTIVE'"),
        )
    else:
        op.drop_constraint("config_snapshots_version_num_key", "config_snapshots", type_="unique")
        op.create_unique_constraint("uq_config_scope_version", "config_snapshots", ["scope", "version_num"])


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "sqlite":
        op.execute("DROP INDEX IF EXISTS uq_config_active_per_scope")
        op.execute(
            """
            CREATE TABLE config_snapshots_old (
                config_version_id VARCHAR(64) NOT NULL PRIMARY KEY,
                scope VARCHAR(32) NOT NULL DEFAULT 'GLOBAL',
                version_num INTEGER NOT NULL UNIQUE,
                config_hash VARCHAR(64) NOT NULL,
                payload_json JSON NOT NULL,
                status VARCHAR(32) NOT NULL,
                change_reason TEXT NOT NULL,
                approved_by VARCHAR(64) NOT NULL,
                approved_at DATETIME NOT NULL,
                effective_at DATETIME NOT NULL,
                created_at DATETIME NOT NULL
            )
            """
        )
        op.execute(
            """
            INSERT INTO config_snapshots_old (
                config_version_id, scope, version_num, config_hash, payload_json,
                status, change_reason, approved_by, approved_at, effective_at, created_at
            )
            SELECT
                config_version_id, scope, version_num, config_hash, payload_json,
                status, change_reason, approved_by, approved_at, effective_at, created_at
            FROM config_snapshots
            """
        )
        op.execute("DROP TABLE config_snapshots")
        op.execute("ALTER TABLE config_snapshots_old RENAME TO config_snapshots")
        op.create_index(
            "uq_config_active_per_scope",
            "config_snapshots",
            ["scope"],
            unique=True,
            sqlite_where=sa.text("status = 'ACTIVE'"),
        )
    else:
        op.drop_constraint("uq_config_scope_version", "config_snapshots", type_="unique")
        op.create_unique_constraint("config_snapshots_version_num_key", "config_snapshots", ["version_num"])
