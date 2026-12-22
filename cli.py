"""AITraderSys 命令行入口（严格分离初始化 bootstrap 与只读查询 status/readiness/verify-audit）。"""

from __future__ import annotations

import argparse
import json
import sys

import uvicorn

from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.readiness import OperationalReadinessService
from core.settings import get_settings
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService


def main() -> int:
    parser = argparse.ArgumentParser(description="AITraderSys V2.2 CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("bootstrap", help="显式执行首次初始化（幂等创建配置快照、账户与 Kill Switch）")
    sub.add_parser("readiness", help="只读检查基础设施就绪度与风险许可")
    sub.add_parser("status", help="只读查询当前配置快照与 A/B/C 账户状态（无写入副作用）")
    sub.add_parser("verify-audit", help="只读校验审计日志链式哈希完整性（无写入副作用）")

    serve_p = sub.add_parser("serve", help="启动 FastAPI 状态服务")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8000)

    args = parser.parse_args()
    settings = get_settings()

    if args.command == "bootstrap":
        res, _, _ = bootstrap_system(settings)
        print(json.dumps({
            "status": res.status,
            "bootstrap_phase": res.bootstrap_phase.value,
            "trading_mode": res.trading_mode,
            "db_healthy": res.db_healthy,
            "duckdb_healthy": res.duckdb_healthy,
            "config_version_id": res.config_version_id,
            "config_version_num": res.config_version_num,
            "config_hash": res.config_hash,
            "accounts_count": res.accounts_count,
            "missing_states": res.missing_states,
            "recovery_instructions": res.recovery_instructions,
            "degraded_reason": res.degraded_reason,
        }, ensure_ascii=False, indent=2))
        return 0 if (res.db_healthy and res.duckdb_healthy and res.status == "READY") else 1

    db_mgr = DatabaseManager(settings.database_url)
    duck_store = DuckDBParquetStore(settings.duckdb_path, settings.parquet_root)

    if args.command == "readiness":
        report = OperationalReadinessService.evaluate(
            settings=settings, db_mgr=db_mgr, duck_store=duck_store
        )
        print(json.dumps({
            "service_alive": report.service_alive,
            "infrastructure_ready": report.infrastructure_ready,
            "bootstrap_phase": report.bootstrap_phase,
            "execution_enabled": report.execution_enabled,
            "allow_new_risk": report.allow_new_risk,
            "risk_reduction_permitted": report.risk_reduction_permitted,
            "risk_reduction_available": report.risk_reduction_available,
            "missing_states": report.missing_states,
            "degraded_reasons": report.degraded_reasons,
            "config_version_num": report.config_version_num,
            "audit_tail_valid": report.audit_tail_valid,
            "audit_full_last_status": report.audit_full_last_status,
        }, ensure_ascii=False, indent=2))
        return 0 if report.infrastructure_ready else 1

    if args.command == "status":
        report = OperationalReadinessService.evaluate(
            settings=settings, db_mgr=db_mgr, duck_store=duck_store
        )
        if "database_unavailable" in report.degraded_reasons:
            print(json.dumps({"status": "DEGRADED", "degraded_reasons": report.degraded_reasons}, ensure_ascii=False))
            return 1
        with db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db) if report.config_version_id else None
            accounts = AccountService.list_accounts(db)
            print(json.dumps({
                "status": "READY" if report.infrastructure_ready else "DEGRADED",
                "infrastructure_ready": report.infrastructure_ready,
                "execution_enabled": report.execution_enabled,
                "allow_new_risk": report.allow_new_risk,
                "config_version_num": snap.version_num if snap else None,
                "config_hash": snap.config_hash if snap else None,
                "accounts": [
                    {
                        "account_id": a.account_id,
                        "current_equity": str(a.current_equity),
                        "peak_equity": str(a.peak_equity),
                    }
                    for a in accounts
                ],
            }, ensure_ascii=False, indent=2))
        return 0 if report.infrastructure_ready else 1

    if args.command == "verify-audit":
        db_ok, _ = db_mgr.check_health()
        if not db_ok:
            print(json.dumps({"valid": False, "error": "database_unavailable"}, ensure_ascii=False))
            return 1
        with db_mgr.session() as db:
            ok, bad_seq = AuditService.verify_chain(db)
            total = AuditService.count(db)
            print(json.dumps({"valid": ok, "total_records": total, "bad_seq_no": bad_seq}, ensure_ascii=False))
            return 0 if ok else 2

    if args.command == "serve":
        uvicorn.run("api.app:app", host=args.host, port=args.port, reload=False)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
