"""系统启动初始化闭环、状态机分类与缺失状态安全降级编排 (R2-P0-01)。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from sqlalchemy import func, select

from agents.budget import AIBudgetService
from core.config_schema import BundleConfig, load_and_validate_config_dir
from core.config_service import ConfigIntegrityError, ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService, get_logger, setup_structured_logging
from core.models import (
    ConfigSnapshot,
    KillSwitchState,
    PaperAccount,
    RiskBudgetSnapshot,
    SystemBootstrapState,
    SystemHeartbeat,
)
from core.security import ActorRole, PermissionGuard
from core.settings import AppSettings, get_settings
from core.time_utils import utc_now
from core.types import TraceContext
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService


class BootstrapPhase(str, Enum):
    FIRST_INITIALIZATION = "FIRST_INITIALIZATION"
    NORMAL_RESTART = "NORMAL_RESTART"
    INCOMPLETE_STATE = "INCOMPLETE_STATE"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"


@dataclass
class BootstrapResult:
    status: str  # READY | DEGRADED | RECOVERY_REQUIRED
    bootstrap_phase: BootstrapPhase
    trading_mode: str
    db_healthy: bool
    duckdb_healthy: bool
    config_version_id: str | None
    config_version_num: int | None
    config_hash: str | None
    accounts_count: int
    missing_states: list[str] = field(default_factory=list)
    recovery_instructions: list[str] = field(default_factory=list)
    degraded_reason: str | None = None
    active_config: BundleConfig | None = None


def _inspect_missing_states(
    db,
    *,
    expected_accounts: list[str],
    expected_ks: list[str],
) -> tuple[list[str], list[str], ConfigSnapshot | None]:
    missing: list[str] = []
    instructions: list[str] = []

    snap: ConfigSnapshot | None = None
    try:
        snap = ConfigService.get_active_snapshot(db)
        if snap is None:
            missing.append("active_config_snapshot")
            instructions.append("缺少 ACTIVE 配置快照：请检查 config_snapshots 表并由人工审批激活或从备份恢复。")
        else:
            ConfigService.parse_snapshot_bundle(snap)
    except ConfigIntegrityError as exc:
        missing.append(f"config_integrity:{exc}")
        instructions.append("配置快照完整性异常：禁止自动覆盖，请人工核查或恢复备份。")

    accounts = {a.account_id: a for a in AccountService.list_accounts(db)}
    for acc_id in expected_accounts:
        acc = accounts.get(acc_id)
        if acc is None:
            missing.append(f"paper_account:{acc_id}")
            instructions.append(f"缺少模拟账户 {acc_id}：禁止自动重建初始资金，请从备份恢复。")
        elif acc.initial_equity <= 0 or not acc.is_active:
            missing.append(f"paper_account_invalid:{acc_id}")
            instructions.append(f"模拟账户 {acc_id} 状态异常或未激活：请人工核查后恢复。")

    budget_accs = set(
        db.execute(select(RiskBudgetSnapshot.account_id)).scalars().all()
    )
    for acc_id in expected_accounts:
        if acc_id in accounts and acc_id not in budget_accs:
            missing.append(f"risk_budget_snapshot:{acc_id}")
            instructions.append(f"缺少账户 {acc_id} 风险预算快照：请人工核查恢复。")

    ks_missing, _ = KillSwitchService.inspect_states(db, expected_ks)
    for m in ks_missing:
        missing.append(f"kill_switch:{m}")
        instructions.append(f"缺少 Kill Switch 记录 {m}：禁止自动重置为 NORMAL，默认保持阻断并请从备份恢复。")

    return missing, instructions, snap


def bootstrap_system(
    settings: AppSettings | None = None,
    *,
    approved_by: str = "SYSTEM_BOOTSTRAP",
) -> tuple[BootstrapResult, DatabaseManager, DuckDBParquetStore]:
    """严格区分首次初始化、正常重启、不完整状态与需人工恢复状态。"""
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
                bootstrap_phase=BootstrapPhase.RECOVERY_REQUIRED,
                trading_mode=cfg_settings.trading_mode,
                db_healthy=False,
                duckdb_healthy=duck_ok,
                config_version_id=None,
                config_version_num=None,
                config_hash=None,
                accounts_count=0,
                missing_states=["database_unavailable"],
                recovery_instructions=["PostgreSQL/数据库不可达，系统拒绝新增风险，请恢复数据库连通性。"],
                degraded_reason=db_err,
            ),
            db_mgr,
            duck_store,
        )

    trace = TraceContext()
    yaml_bundle = load_and_validate_config_dir(cfg_settings.config_dir)
    expected_accounts = [a.account_id for a in yaml_bundle.markets.isolated_accounts]
    expected_ks = ["GLOBAL"] + expected_accounts

    with db_mgr.session() as db:
        marker = db.get(SystemBootstrapState, "GLOBAL")
        cfg_cnt = db.execute(select(func.count()).select_from(ConfigSnapshot)).scalar_one()
        acc_cnt = db.execute(select(func.count()).select_from(PaperAccount)).scalar_one()
        ks_cnt = db.execute(select(func.count()).select_from(KillSwitchState)).scalar_one()

        # 情况 1：完全空白的数据库 -> FIRST_INITIALIZATION
        if marker is None and cfg_cnt == 0 and acc_cnt == 0 and ks_cnt == 0:
            snapshot, _ = ConfigService.bootstrap_initial_config(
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
            KillSwitchService.ensure_initialized(db, scopes=expected_ks)
            now = utc_now()
            db.add(
                SystemBootstrapState(
                    bootstrap_id="GLOBAL",
                    initialized=True,
                    bootstrap_version="V2.2",
                    expected_accounts_json=expected_accounts,
                    expected_kill_switches_json=expected_ks,
                    initialized_at=now,
                    updated_at=now,
                )
            )
            phase = BootstrapPhase.FIRST_INITIALIZATION
            snap = snapshot
        else:
            # 情况 2/3：已有初始化标记，或兼容老库（部分/全部表已有数据）
            exp_accs = marker.expected_accounts_json if marker else expected_accounts
            exp_ks = marker.expected_kill_switches_json if marker else expected_ks
            missing, instructions, snap = _inspect_missing_states(
                db, expected_accounts=exp_accs, expected_ks=exp_ks
            )
            if missing:
                phase = (
                    BootstrapPhase.RECOVERY_REQUIRED
                    if marker is not None
                    else BootstrapPhase.INCOMPLETE_STATE
                )
                log.error(
                    "system_recovery_required_missing_states",
                    bootstrap_phase=phase.value,
                    missing_states=missing,
                )
                return (
                    BootstrapResult(
                        status="RECOVERY_REQUIRED",
                        bootstrap_phase=phase,
                        trading_mode=cfg_settings.trading_mode,
                        db_healthy=True,
                        duckdb_healthy=duck_ok,
                        config_version_id=snap.config_version_id if snap else None,
                        config_version_num=snap.version_num if snap else None,
                        config_hash=snap.config_hash if snap else None,
                        accounts_count=acc_cnt,
                        missing_states=missing,
                        recovery_instructions=instructions,
                        degraded_reason=f"missing_critical_states:{','.join(missing)}",
                    ),
                    db_mgr,
                    duck_store,
                )

            # 兼容原始 PHASE 1 数据库升级：若无 marker 但全部关键状态完整，补写持久化标记
            if marker is None:
                now = utc_now()
                db.add(
                    SystemBootstrapState(
                        bootstrap_id="GLOBAL",
                        initialized=True,
                        bootstrap_version="V2.2-UPGRADED",
                        expected_accounts_json=expected_accounts,
                        expected_kill_switches_json=expected_ks,
                        initialized_at=now,
                        updated_at=now,
                    )
                )

            phase = BootstrapPhase.NORMAL_RESTART
            assert snap is not None
            active_bundle = ConfigService.parse_snapshot_bundle(snap)
            accounts = AccountService.list_accounts(db)

        # 更新系统核心心跳
        hb = db.get(SystemHeartbeat, "core_platform")
        now = utc_now()
        details: dict[str, Any] = {
            "trading_mode": cfg_settings.trading_mode,
            "bootstrap_phase": phase.value,
            "config_version_id": snap.config_version_id,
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
                config_version_id=snap.config_version_id,
            ),
            detail={"bootstrap_phase": phase.value, "accounts_count": len(accounts)},
        )

        budget_status = AIBudgetService.get_status(db, active_bundle.research.ai_budget)
        log.info(
            "system_bootstrapped",
            bootstrap_phase=phase.value,
            config_version_id=snap.config_version_id,
            version_num=snap.version_num,
            accounts_count=len(accounts),
            ai_budget_state=budget_status.state,
        )

        return (
            BootstrapResult(
                status="READY" if duck_ok else "DEGRADED",
                bootstrap_phase=phase,
                trading_mode=cfg_settings.trading_mode,
                db_healthy=True,
                duckdb_healthy=duck_ok,
                config_version_id=snap.config_version_id,
                config_version_num=snap.version_num,
                config_hash=snap.config_hash,
                accounts_count=len(accounts),
                degraded_reason=duck_err,
                active_config=active_bundle,
            ),
            db_mgr,
            duck_store,
        )
