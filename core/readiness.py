"""统一确定性运行就绪度与风险许可判断服务 (P0-01)。"""

from __future__ import annotations

from dataclasses import dataclass, field

from core.config_service import ConfigIntegrityError, ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.settings import AppSettings
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService


@dataclass(frozen=True)
class OperationalReadinessReport:
    service_alive: bool
    infrastructure_ready: bool
    execution_enabled: bool
    allow_new_risk: bool
    risk_reduction_available: bool
    trading_mode: str
    degraded_reasons: list[str] = field(default_factory=list)
    config_version_id: str | None = None
    config_version_num: int | None = None
    config_hash: str | None = None
    audit_tail_valid: bool | None = None
    active_kill_switches: list[str] = field(default_factory=list)


class OperationalReadinessService:
    """确定性评估系统基础设施就绪度与风险许可（绝不硬编码 allow_new_risk=True）。"""

    @staticmethod
    def evaluate(
        *,
        settings: AppSettings,
        db_mgr: DatabaseManager,
        duck_store: DuckDBParquetStore,
        execution_subsystem_enabled: bool = False,
        verify_full_audit: bool = False,
    ) -> OperationalReadinessReport:
        reasons: list[str] = []
        active_ks: list[str] = []
        cfg_ver_id: str | None = None
        cfg_ver_num: int | None = None
        cfg_hash: str | None = None
        audit_ok: bool | None = None

        db_ok, _ = db_mgr.check_health()
        duck_ok, _ = duck_store.check_health()

        if not duck_ok:
            reasons.append("duckdb_unavailable")

        if not db_ok:
            reasons.append("database_unavailable")
            return OperationalReadinessReport(
                service_alive=True,
                infrastructure_ready=False,
                execution_enabled=False,
                allow_new_risk=False,
                risk_reduction_available=False,
                trading_mode=settings.trading_mode,
                degraded_reasons=reasons,
            )

        with db_mgr.session() as db:
            # 1. 配置快照完整性检查
            try:
                snap = ConfigService.get_active_snapshot(db)
                if snap is None:
                    reasons.append("missing_active_config")
                else:
                    ConfigService.parse_snapshot_bundle(snap)
                    cfg_ver_id = snap.config_version_id
                    cfg_ver_num = snap.version_num
                    cfg_hash = snap.config_hash
            except ConfigIntegrityError:
                reasons.append("config_integrity_error")
            except Exception:
                reasons.append("config_validation_failed")

            # 2. A/B/C 账户与 Kill Switch 完整性检查（缺失不得默认未触发）
            accounts = AccountService.list_accounts(db)
            if len(accounts) < 3:
                reasons.append("missing_isolated_accounts")

            required_scopes = ["GLOBAL", "A_SPOT", "B_PERP", "C_PORTFOLIO"]
            missing_ks, active_ks = KillSwitchService.inspect_states(db, required_scopes)
            for m in missing_ks:
                reasons.append(f"missing_kill_switch_state:{m}")
            for a in active_ks:
                reasons.append(f"kill_switch_active:{a}")

            # 3. 审计链检查（普通状态查询仅校验链尾，避免全量扫描；verify-audit 可选全量）
            if verify_full_audit:
                audit_ok, _ = AuditService.verify_chain(db)
            else:
                audit_ok, _ = AuditService.verify_tail(db)
            if not audit_ok:
                reasons.append("audit_chain_corrupted")

        infra_ready = len([r for r in reasons if not r.startswith("kill_switch_active:")]) == 0
        # PHASE 1.1 尚未实现交易执行系统，execution_enabled 与 allow_new_risk 默认均为 False
        exec_enabled = bool(execution_subsystem_enabled and infra_ready and not active_ks)
        allow_new = bool(exec_enabled and len(reasons) == 0)
        if not execution_subsystem_enabled:
            reasons.append("execution_engine_not_implemented_phase1")

        return OperationalReadinessReport(
            service_alive=True,
            infrastructure_ready=infra_ready,
            execution_enabled=exec_enabled,
            allow_new_risk=allow_new,
            risk_reduction_available=True,  # 数据库可用时，熔断不阻断减仓/平仓
            trading_mode=settings.trading_mode,
            degraded_reasons=reasons,
            config_version_id=cfg_ver_id,
            config_version_num=cfg_ver_num,
            config_hash=cfg_hash,
            audit_tail_valid=audit_ok,
            active_kill_switches=active_ks,
        )
