"""配置快照管理、人工审批与历史回滚服务（PostgreSQL 为唯一运行期权威来源）。"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import desc, select
from sqlalchemy.orm import Session

from core.config_schema import BundleConfig, load_and_validate_config_dir
from core.logging_audit import AuditService
from core.models import ApprovalRequest, AssetUniverseVersion, ConfigSnapshot
from core.security import ActorRole, PermissionGuard
from core.time_utils import utc_now
from core.types import TraceContext, new_id


class ConfigService:
    """管理只读运行配置快照、版本与历史回滚。"""

    @staticmethod
    def get_active_snapshot(db: Session) -> ConfigSnapshot | None:
        return db.execute(
            select(ConfigSnapshot)
            .where(ConfigSnapshot.status == "ACTIVE")
            .order_by(desc(ConfigSnapshot.version_num))
            .limit(1)
        ).scalar_one_or_none()

    @staticmethod
    def parse_snapshot_bundle(snapshot: ConfigSnapshot) -> BundleConfig:
        return BundleConfig.model_validate(snapshot.payload_json)

    @staticmethod
    def bootstrap_initial_config(
        db: Session,
        *,
        config_dir: Path,
        approved_by: str,
        trace: TraceContext,
    ) -> tuple[ConfigSnapshot, bool]:
        """首次启动初始化配置快照；若已有 ACTIVE 快照则幂等返回，不覆盖已审批配置。"""
        existing = ConfigService.get_active_snapshot(db)
        if existing is not None:
            return existing, False

        bundle = load_and_validate_config_dir(config_dir)
        PermissionGuard.assert_paper_only(
            bundle.rules.system.trading_mode,
            bundle.rules.system.allow_live_trading,
        )

        now = utc_now()
        snapshot = ConfigSnapshot(
            config_version_id=new_id("cfg"),
            version_num=1,
            config_hash=bundle.compute_hash(),
            payload_json=bundle.model_dump(mode="json"),
            status="ACTIVE",
            change_reason="首次系统初始化默认配置基线 (V2.2)",
            approved_by=approved_by,
            approved_at=now,
            effective_at=now,
            created_at=now,
        )
        db.add(snapshot)
        db.flush()

        # 同步记录初始三级资产池历史版本（防幸存者偏差）
        core_symbols = bundle.markets.asset_pools.get("core_pool", {}).get("symbols", [])
        db.add(
            AssetUniverseVersion(
                universe_version_id=new_id("uni"),
                pool_type="CORE_POOL",
                symbols_json=core_symbols,
                effective_at=now,
                approved_by=approved_by,
                created_at=now,
            )
        )

        cfg_trace = TraceContext(
            trace_id=trace.trace_id,
            correlation_id=trace.correlation_id,
            event_id=new_id("evt"),
            config_version_id=snapshot.config_version_id,
        )
        AuditService.append(
            db,
            event_type="CONFIG_BOOTSTRAP",
            actor_role=ActorRole.HUMAN_ADMIN.value,
            actor_id=approved_by,
            action="INIT_CONFIG_SNAPSHOT",
            resource_type="config_snapshot",
            resource_id=snapshot.config_version_id,
            trace=cfg_trace,
            detail={"version_num": 1, "config_hash": snapshot.config_hash},
        )
        return snapshot, True

    @staticmethod
    def apply_approved_bundle(
        db: Session,
        *,
        bundle: BundleConfig,
        actor_role: ActorRole,
        actor_id: str,
        is_human_approved: bool,
        change_reason: str,
        trace: TraceContext,
    ) -> ConfigSnapshot:
        """经人工审批后发布新配置快照，旧快照保留为 SUPERSEDED。"""
        PermissionGuard.assert_can_approve_config_or_risk(
            actor_role, is_human_approved=is_human_approved
        )
        PermissionGuard.assert_paper_only(
            bundle.rules.system.trading_mode,
            bundle.rules.system.allow_live_trading,
        )

        latest = db.execute(
            select(ConfigSnapshot).order_by(desc(ConfigSnapshot.version_num)).limit(1)
        ).scalar_one_or_none()
        next_ver = 1 if latest is None else latest.version_num + 1

        # 标记现有 ACTIVE 快照为 SUPERSEDED
        active_rows = db.execute(
            select(ConfigSnapshot).where(ConfigSnapshot.status == "ACTIVE")
        ).scalars().all()
        for row in active_rows:
            row.status = "SUPERSEDED"

        now = utc_now()
        new_snap = ConfigSnapshot(
            config_version_id=new_id("cfg"),
            version_num=next_ver,
            config_hash=bundle.compute_hash(),
            payload_json=bundle.model_dump(mode="json"),
            status="ACTIVE",
            change_reason=change_reason,
            approved_by=actor_id,
            approved_at=now,
            effective_at=now,
            created_at=now,
        )
        db.add(new_snap)
        db.add(
            ApprovalRequest(
                request_id=new_id("apr"),
                target_type="CONFIG_SNAPSHOT",
                target_id=new_snap.config_version_id,
                requested_by=actor_id,
                reason=change_reason,
                payload_json={"version_num": next_ver, "config_hash": new_snap.config_hash},
                status="APPROVED",
                reviewed_by=actor_id,
                reviewed_at=now,
                created_at=now,
            )
        )
        db.flush()

        AuditService.append(
            db,
            event_type="CONFIG_UPDATE",
            actor_role=actor_role.value,
            actor_id=actor_id,
            action="APPROVE_CONFIG_SNAPSHOT",
            resource_type="config_snapshot",
            resource_id=new_snap.config_version_id,
            trace=trace,
            detail={"version_num": next_ver, "config_hash": new_snap.config_hash, "reason": change_reason},
        )
        return new_snap

    @staticmethod
    def rollback_to_version(
        db: Session,
        *,
        target_version_num: int,
        actor_role: ActorRole,
        actor_id: str,
        is_human_approved: bool,
        reason: str,
        trace: TraceContext,
    ) -> ConfigSnapshot:
        """回滚到历史配置版本（生成新的激活版本并保留完整历史）。"""
        PermissionGuard.assert_can_approve_config_or_risk(
            actor_role, is_human_approved=is_human_approved
        )
        target = db.execute(
            select(ConfigSnapshot).where(ConfigSnapshot.version_num == target_version_num)
        ).scalar_one_or_none()
        if target is None:
            raise ValueError(f"目标历史配置版本不存在: v{target_version_num}")

        bundle = BundleConfig.model_validate(target.payload_json)
        return ConfigService.apply_approved_bundle(
            db,
            bundle=bundle,
            actor_role=actor_role,
            actor_id=actor_id,
            is_human_approved=is_human_approved,
            change_reason=f"回滚至 v{target_version_num}: {reason}",
            trace=trace,
        )

    @staticmethod
    def list_history(db: Session) -> list[ConfigSnapshot]:
        return list(
            db.execute(select(ConfigSnapshot).order_by(desc(ConfigSnapshot.version_num))).scalars().all()
        )
