"""配置快照管理、人工审批与历史回滚服务（PostgreSQL 为唯一运行期权威来源）。"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import desc, func, select, text
from sqlalchemy.orm import Session

from core.config_schema import BundleConfig, load_and_validate_config_dir
from core.logging_audit import AuditService
from core.models import ApprovalRequest, AssetUniverseVersion, ConfigSnapshot
from core.security import ActorRole, PermissionGuard
from core.time_utils import utc_now
from core.types import TraceContext, new_id


class ConfigIntegrityError(RuntimeError):
    """配置快照缺失、存在多个 ACTIVE 版本或哈希校验不一致。"""


class ConfigService:
    """管理只读运行配置快照、版本与历史回滚。"""

    @staticmethod
    def get_active_snapshot(db: Session, *, scope: str = "GLOBAL", verify_hash: bool = True) -> ConfigSnapshot | None:
        rows = list(
            db.execute(
                select(ConfigSnapshot)
                .where(ConfigSnapshot.scope == scope, ConfigSnapshot.status == "ACTIVE")
                .order_by(desc(ConfigSnapshot.version_num))
            ).scalars().all()
        )
        if len(rows) > 1:
            raise ConfigIntegrityError(
                f"检测到作用域 {scope!r} 存在 {len(rows)} 个 ACTIVE 配置快照，系统拒绝运行"
            )
        if not rows:
            return None
        snap = rows[0]
        if verify_hash:
            bundle = BundleConfig.model_validate(snap.payload_json)
            if bundle.compute_hash() != snap.config_hash:
                raise ConfigIntegrityError(
                    f"配置快照 {snap.config_version_id} 哈希校验失败，可能已被篡改"
                )
        return snap

    @staticmethod
    def count_all_snapshots(db: Session, *, scope: str = "GLOBAL") -> int:
        return int(
            db.execute(
                select(func.count())
                .select_from(ConfigSnapshot)
                .where(ConfigSnapshot.scope == scope)
            ).scalar_one()
        )

    @staticmethod
    def parse_snapshot_bundle(snapshot: ConfigSnapshot) -> BundleConfig:
        bundle = BundleConfig.model_validate(snapshot.payload_json)
        if bundle.compute_hash() != snapshot.config_hash:
            raise ConfigIntegrityError(
                f"配置快照 {snapshot.config_version_id} 哈希与内容不一致"
            )
        return bundle

    @staticmethod
    def bootstrap_initial_config(
        db: Session,
        *,
        config_dir: Path,
        approved_by: str = "SYSTEM_BOOTSTRAP",
        trace: TraceContext,
        scope: str = "GLOBAL",
    ) -> tuple[ConfigSnapshot, bool]:
        """仅当数据库尚未初始化过任何配置快照时从 YAML 初始化；明确标记 SYSTEM_BOOTSTRAP，不伪装人工审批。"""
        existing = ConfigService.get_active_snapshot(db, scope=scope)
        if existing is not None:
            return existing, False

        total_existing = ConfigService.count_all_snapshots(db, scope=scope)
        if total_existing > 0:
            raise ConfigIntegrityError(
                f"数据库已完成初始化（存在 {total_existing} 条历史快照），但当前缺少 ACTIVE 配置；禁止自动将本地 YAML 作为人工审批结果生效"
            )

        bundle = load_and_validate_config_dir(config_dir)
        PermissionGuard.assert_paper_only(
            bundle.rules.system.trading_mode,
            bundle.rules.system.allow_live_trading,
        )

        now = utc_now()
        bootstrap_identity = "SYSTEM_BOOTSTRAP"
        snapshot = ConfigSnapshot(
            config_version_id=new_id("cfg"),
            scope=scope,
            version_num=1,
            config_hash=bundle.compute_hash(),
            payload_json=bundle.model_dump(mode="json"),
            status="ACTIVE",
            change_reason="首次系统初始化默认配置基线 (SYSTEM_BOOTSTRAP)",
            approved_by=bootstrap_identity,
            approved_at=now,
            effective_at=now,
            created_at=now,
        )
        db.add(snapshot)
        db.flush()

        core_symbols = bundle.markets.asset_pools.get("core_pool", {}).get("symbols", [])
        db.add(
            AssetUniverseVersion(
                universe_version_id=new_id("uni"),
                pool_type="CORE_POOL",
                symbols_json=core_symbols,
                effective_at=now,
                approved_by=bootstrap_identity,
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
            actor_role=ActorRole.SYSTEM_CORE.value,
            actor_id=bootstrap_identity,
            action="INIT_CONFIG_SNAPSHOT",
            resource_type="config_snapshot",
            resource_id=snapshot.config_version_id,
            trace=cfg_trace,
            detail={
                "version_num": 1,
                "config_hash": snapshot.config_hash,
                "approval_type": "SYSTEM_BOOTSTRAP",
            },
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
        scope: str = "GLOBAL",
    ) -> ConfigSnapshot:
        """经人工审批后完整重校验配置，并在同一事务中原子发布新配置快照。"""
        PermissionGuard.assert_can_approve_config_or_risk(
            actor_role, is_human_approved=is_human_approved
        )
        # 发布前完整重新校验（防止构造后被外部修改属性绕过 Pydantic 校验）
        validated_bundle = BundleConfig.model_validate(bundle.model_dump(mode="json"))
        PermissionGuard.assert_paper_only(
            validated_bundle.rules.system.trading_mode,
            validated_bundle.rules.system.allow_live_trading,
        )

        # PostgreSQL 事务级咨询锁，串行化同一 scope 的版本分配与 ACTIVE 切换
        if db.bind and db.bind.dialect.name != "sqlite":
            db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:sc))"), {"sc": f"cfg:{scope}"})

        latest_stmt = (
            select(ConfigSnapshot)
            .where(ConfigSnapshot.scope == scope)
            .order_by(desc(ConfigSnapshot.version_num))
            .limit(1)
        )
        if db.bind and db.bind.dialect.name != "sqlite":
            latest_stmt = latest_stmt.with_for_update()

        latest = db.execute(latest_stmt).scalar_one_or_none()
        next_ver = 1 if latest is None else latest.version_num + 1

        active_stmt = select(ConfigSnapshot).where(
            ConfigSnapshot.scope == scope, ConfigSnapshot.status == "ACTIVE"
        )
        if db.bind and db.bind.dialect.name != "sqlite":
            active_stmt = active_stmt.with_for_update()

        active_rows = db.execute(active_stmt).scalars().all()
        if len(active_rows) > 1:
            raise ConfigIntegrityError("审批前检查失败：存在多个 ACTIVE 配置快照")
        for row in active_rows:
            row.status = "SUPERSEDED"
        db.flush()

        now = utc_now()
        new_snap = ConfigSnapshot(
            config_version_id=new_id("cfg"),
            scope=scope,
            version_num=next_ver,
            config_hash=validated_bundle.compute_hash(),
            payload_json=validated_bundle.model_dump(mode="json"),
            status="ACTIVE",
            change_reason=change_reason,
            approved_by=f"HUMAN_APPROVED:{actor_id}",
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
                payload_json={
                    "version_num": next_ver,
                    "config_hash": new_snap.config_hash,
                    "approval_type": "HUMAN_APPROVED",
                },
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
            trace=TraceContext(
                trace_id=trace.trace_id,
                correlation_id=trace.correlation_id,
                event_id=new_id("evt"),
                config_version_id=new_snap.config_version_id,
            ),
            detail={
                "version_num": next_ver,
                "config_hash": new_snap.config_hash,
                "approval_type": "HUMAN_APPROVED",
                "reason": change_reason,
            },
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
        scope: str = "GLOBAL",
    ) -> ConfigSnapshot:
        """回滚到历史配置版本（创建新版本并保留完整历史）。"""
        PermissionGuard.assert_can_approve_config_or_risk(
            actor_role, is_human_approved=is_human_approved
        )
        target = db.execute(
            select(ConfigSnapshot).where(
                ConfigSnapshot.scope == scope,
                ConfigSnapshot.version_num == target_version_num,
            )
        ).scalar_one_or_none()
        if target is None:
            raise ValueError(f"目标历史配置版本不存在: v{target_version_num}")

        bundle = ConfigService.parse_snapshot_bundle(target)
        return ConfigService.apply_approved_bundle(
            db,
            bundle=bundle,
            actor_role=actor_role,
            actor_id=actor_id,
            is_human_approved=is_human_approved,
            change_reason=f"回滚至 v{target_version_num}: {reason}",
            trace=trace,
            scope=scope,
        )

    @staticmethod
    def list_history(db: Session, *, scope: str = "GLOBAL") -> list[ConfigSnapshot]:
        return list(
            db.execute(
                select(ConfigSnapshot)
                .where(ConfigSnapshot.scope == scope)
                .order_by(desc(ConfigSnapshot.version_num))
            ).scalars().all()
        )
