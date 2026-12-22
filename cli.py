"""AITraderSys 命令行入口（用于初始化、闭环验证、审计校验与启动服务）。"""

from __future__ import annotations

import argparse
import json
import sys

import uvicorn

from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.logging_audit import AuditService
from core.settings import get_settings
from portfolio.accounts import AccountService


def main() -> int:
    parser = argparse.ArgumentParser(description="AITraderSys V2.2 CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("bootstrap", help="加载配置、校验风控并初始化账户快照")
    sub.add_parser("status", help="查询当前系统配置快照与 A/B/C 账户状态")
    sub.add_parser("verify-audit", help="校验审计日志链式哈希完整性")

    serve_p = sub.add_parser("serve", help="启动 FastAPI 状态服务")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8000)

    args = parser.parse_args()
    settings = get_settings()

    if args.command == "bootstrap":
        res, _, _ = bootstrap_system(settings)
        print(json.dumps({
            "status": res.status,
            "trading_mode": res.trading_mode,
            "db_healthy": res.db_healthy,
            "duckdb_healthy": res.duckdb_healthy,
            "config_version_id": res.config_version_id,
            "config_version_num": res.config_version_num,
            "config_hash": res.config_hash,
            "accounts_count": res.accounts_count,
            "degraded_reason": res.degraded_reason,
        }, ensure_ascii=False, indent=2))
        return 0 if res.db_healthy else 1

    if args.command == "status":
        res, db_mgr, _ = bootstrap_system(settings)
        if not res.db_healthy:
            print(json.dumps({"status": "DEGRADED", "reason": res.degraded_reason}, ensure_ascii=False))
            return 1
        with db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db)
            accounts = AccountService.list_accounts(db)
            print(json.dumps({
                "status": res.status,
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
        return 0

    if args.command == "verify-audit":
        _, db_mgr, _ = bootstrap_system(settings)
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
