"""统一确定性运行就绪度与风险许可判断服务 (R2-P0-01 & R2-P1-04)。"""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy import select

from core.config_service import ConfigIntegrityError, ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import RiskBudgetSnapshot, SystemBootstrapState
from core.settings import AppSettings
from core.time_utils import utc_now
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService
from risk.kill_switch.service import KillSwitchService

EXPECTED_ACCOUNT_IDS = ["A_SPOT", "B_PERP", "C_PORTFOLIO"]
EXPECTED_KILL_SWITCH_SCOPES = ["GLOBAL", "A_SPOT", "B_PERP", "C_PORTFOLIO"]


@dataclass(frozen=True)
class OperationalReadinessReport:
    service_alive: bool
    infrastructure_ready: bool
    execution_enabled: bool
    allow_new_risk: bool
    risk_reduction_permitted: bool
    risk_reduction_available: bool
    trading_mode: str
    bootstrap_phase: str
    missing_states: list[str] = field(default_factory=list)
    degraded_reasons: list[str] = field(default_factory=list)
    config_version_id: str | None = None
    config_version_num: int | None = None
    config_hash: str | None = None
    audit_tail_valid: bool | None = None
    audit_full_last_status: str = "NOT_CHECKED"  # NOT_CHECKED | VALID | CORRUPTED
    audit_full_last_checked_at: str | None = None
    active_kill_switches: list[str] = field(default_factory=list)


class OperationalReadinessService:
    """确定性评估系统基础设施就绪度、完整性与风险许可。"""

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
        missing_states: list[str] = []
        active_ks: list[str] = []
        cfg_ver_id: str | None = None
        cfg_ver_num: int | None = None
        cfg_hash: str | None = None
        audit_tail_ok: bool | None = None
        audit_full_status = "NOT_CHECKED"
        audit_full_checked_at: str | None = None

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
                risk_reduction_permitted=True,
                risk_reduction_available=False,
                trading_mode=settings.trading_mode,
                bootstrap_phase="RECOVERY_REQUIRED",
                missing_states=["database_unavailable"],
                degraded_reasons=reasons,
            )

        with db_mgr.session() as db:
            marker = db.get(SystemBootstrapState, "GLOBAL")
            expected_accs = marker.expected_accounts_json if marker else EXPECTED_ACCOUNT_IDS
            expected_ks = marker.expected_kill_switches_json if marker else EXPECTED_KILL_SWITCH_SCOPES

            # 1. 配置快照完整性检查
            try:
                snap = ConfigService.get_active_snapshot(db)
                if snap is None:
                    reasons.append("missing_active_config")
                    missing_states.append("active_config_snapshot")
                else:
                    ConfigService.parse_snapshot_bundle(snap)
                    cfg_ver_id = snap.config_version_id
                    cfg_ver_num = snap.version_num
                    cfg_hash = snap.config_hash
            except ConfigIntegrityError:
                reasons.append("config_integrity_error")
                missing_states.append("config_integrity_error")
            except Exception:
                reasons.append("config_validation_failed")
                missing_states.append("config_validation_failed")

            # 2. 账户集合、关键字段及风险预算完整性检查
            accounts_map = {a.account_id: a for a in AccountService.list_accounts(db)}
            budget_accs = set(db.execute(select(RiskBudgetSnapshot.account_id)).scalars().all())
            for acc_id in expected_accs:
                acc = accounts_map.get(acc_id)
                if acc is None:
                    reasons.append(f"missing_account:{acc_id}")
                    missing_states.append(f"paper_account:{acc_id}")
                else:
                    if (
                        acc.initial_equity is None
                        or acc.initial_equity <= 0
                        or acc.current_equity is None
                        or acc.peak_equity is None
                        or acc.daily_start_equity is None
                        or acc.daily_cutoff_date_shanghai is None
                        or not acc.is_active
                    ):
                        reasons.append(f"invalid_account_state:{acc_id}")
                        missing_states.append(f"paper_account_invalid:{acc_id}")
                    if acc_id not in budget_accs:
                        reasons.append(f"missing_risk_budget:{acc_id}")
                        missing_states.append(f"risk_budget_snapshot:{acc_id}")

            # 3. Kill Switch 完整性检查
            missing_ks, active_ks = KillSwitchService.inspect_states(db, expected_ks)
            for m in missing_ks:
                reasons.append(f"missing_kill_switch_state:{m}")
                missing_states.append(f"kill_switch:{m}")
            for a in active_ks:
                reasons.append(f"kill_switch_active:{a}")

            # 4. 审计链检查（严格区分局部链尾 vs 全量历史检查）
            audit_tail_ok, _ = AuditService.verify_tail(db)
            if not audit_tail_ok:
                reasons.append("audit_tail_corrupted")
            if verify_full_audit:
                full_ok, _ = AuditService.verify_chain(db)
                audit_full_status = "VALID" if full_ok else "CORRUPTED"
                audit_full_checked_at = utc_now().isoformat()
                if not full_ok:
                    reasons.append("audit_full_chain_corrupted")

            if marker is None:
                phase_str = "UNINITIALIZED" if not accounts_map else "INCOMPLETE_STATE"
                if not accounts_map and not cfg_ver_id:
                    reasons.append("system_not_bootstrapped")
            elif missing_states:
                phase_str = "RECOVERY_REQUIRED"
            else:
                phase_str = "NORMAL_RESTART"

        non_ks_reasons = [r for r in reasons if not r.startswith("kill_switch_active:")]
        infra_ready = len(non_ks_reasons) == 0 and len(missing_states) == 0
        # PHASE 1 未实现执行器，execution_enabled、allow_new_risk、risk_reduction_available 均为 False
        exec_enabled = bool(execution_subsystem_enabled and infra_ready and not active_ks)
        allow_new = bool(exec_enabled and len(reasons) == 0)
        risk_reduction_permitted = True  # 风控策略层绝不禁止未来必要的减仓/平仓
        risk_reduction_avail = bool(execution_subsystem_enabled and infra_ready)
        if not execution_subsystem_enabled:
            reasons.append("execution_engine_not_implemented_phase1")

        return OperationalReadinessReport(
            service_alive=True,
            infrastructure_ready=infra_ready,
            execution_enabled=exec_enabled,
            allow_new_risk=allow_new,
            risk_reduction_permitted=risk_reduction_permitted,
            risk_reduction_available=risk_reduction_avail,
            trading_mode=settings.trading_mode,
            bootstrap_phase=phase_str,
            missing_states=missing_states,
            degraded_reasons=reasons,
            config_version_id=cfg_ver_id,
            config_version_num=cfg_ver_num,
            config_hash=cfg_hash,
            audit_tail_valid=audit_tail_ok,
            audit_full_last_status=audit_full_status,
            audit_full_last_checked_at=audit_full_checked_at,
            active_kill_switches=active_ks,
        )
