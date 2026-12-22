"""系统启动初始化闭环与安全降级编排。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agents.budget import AIBudgetService
from core.config_schema import BundleConfig
from core.config_service import ConfigIntegrityError, ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService, get_logger, setup_structured_logging
from core.models import SystemHeartbeat
from core.security import ActorRole, PermissionGuard
from core.settings import AppSettings, get_settings
from core.time_utils import utc_now
from core.types import TraceContext
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService


@dataclass
class BootstrapResult:
    status: str  # READY | DEGRADED
    trading_mode: str
    db_healthy: bool
    duckdb_healthy: bool
    config_version_id: str | None
    config_version_num: int | None
    config_hash: str | None
    accounts_count: int
    degraded_reason: str | None = None
    active_config: BundleConfig | None = None


def bootstrap_system(
    settings: AppSettings | None = None,
    *,
    approved_by: str = "human_admin",
) -> tuple[BootstrapResult, DatabaseManager, DuckDBParquetStore]:
    """执行 PHASE 1 启动初始化闭环，数据库不可用时进入安全降级模式。"""
    cfg_settings = settings or get_settings()
    PermissionGuard.assert_paper_only(cfg_settings.trading_mode)
    setup_structured_logging(cfg_settings.log_dir, cfg_settings.log_level)
    log = get_logger("bootstrap")

    db_mgr = DatabaseManager(cfg_settings.database_url)
    duck_store = DuckDBParquetStore(cfg_settings.duckdb_path, cfg_settings.parquet_root)

    db_ok, db_err = db_mgr.check_health()
    duck_ok, duck_err = duck_store.check_health()

    if not db_ok:
        log.error("system_degraded_db_unavailable", reason=db_err)
        return (
            BootstrapResult(
                status="DEGRADED",
                trading_mode=cfg_settings.trading_mode,
                db_healthy=False,
                duckdb_healthy=duck_ok,
                config_version_id=None,
                config_version_num=None,
                config_hash=None,
                accounts_count=0,
                degraded_reason=db_err,
            ),
            db_mgr,
            duck_store,
        )

    trace = TraceContext()
    try:
        with db_mgr.session() as db:
            snapshot, created = ConfigService.bootstrap_initial_config(
                db,
                config_dir=cfg_settings.config_dir,
                approved_by=approved_by,
                trace=trace,
            )
            active_bundle = ConfigService.parse_snapshot_bundle(snapshot)
            accounts = AccountService.initialize_isolated_accounts(
                db,
                config=active_bundle,
                config_version_id=snapshot.config_version_id,
                trace=trace,
            )
            KillSwitchService.ensure_initialized(
                db, scopes=["GLOBAL"] + [a.account_id for a in accounts]
            )

            # 更新系统核心心跳
            hb = db.get(SystemHeartbeat, "core_platform")
            now = utc_now()
            details: dict[str, Any] = {
                "trading_mode": cfg_settings.trading_mode,
                "config_version_id": snapshot.config_version_id,
                "duckdb_healthy": duck_ok,
                "duckdb_error": duck_err,
            }
            if hb is None:
                hb = SystemHeartbeat(
                    service_name="core_platform",
                    status="READY" if duck_ok else "DEGRADED",
                    last_heartbeat_at=now,
                    details_json=details,
                )
                db.add(hb)
            else:
                hb.status = "READY" if duck_ok else "DEGRADED"
                hb.last_heartbeat_at = now
                hb.details_json = details

            AuditService.append(
                db,
                event_type="SYSTEM_STARTUP",
                actor_role=ActorRole.SYSTEM_CORE.value,
                actor_id="bootstrap",
                action="SYSTEM_BOOTSTRAPPED",
                resource_type="system",
                resource_id="core_platform",
                trace=TraceContext(
                    trace_id=trace.trace_id,
                    correlation_id=trace.correlation_id,
                    config_version_id=snapshot.config_version_id,
                ),
                detail={"config_created": created, "accounts_count": len(accounts)},
            )

            budget_status = AIBudgetService.get_status(db, active_bundle.research.ai_budget)
            log.info(
                "system_bootstrapped",
                config_version_id=snapshot.config_version_id,
                version_num=snapshot.version_num,
                accounts_count=len(accounts),
                ai_budget_state=budget_status.state,
            )

            return (
                BootstrapResult(
                    status="READY" if duck_ok else "DEGRADED",
                    trading_mode=cfg_settings.trading_mode,
                    db_healthy=True,
                    duckdb_healthy=duck_ok,
                    config_version_id=snapshot.config_version_id,
                    config_version_num=snapshot.version_num,
                    config_hash=snapshot.config_hash,
                    accounts_count=len(accounts),
                    degraded_reason=duck_err,
                    active_config=active_bundle,
                ),
                db_mgr,
                duck_store,
            )
    except ConfigIntegrityError as exc:
        log.error("system_degraded_config_integrity", reason=str(exc))
        return (
            BootstrapResult(
                status="DEGRADED",
                trading_mode=cfg_settings.trading_mode,
                db_healthy=True,
                duckdb_healthy=duck_ok,
                config_version_id=None,
                config_version_num=None,
                config_hash=None,
                accounts_count=0,
                degraded_reason=f"config_integrity_error: {exc}",
            ),
            db_mgr,
            duck_store,
        )
