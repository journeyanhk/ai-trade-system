"""PHASE 1 FastAPI 健康检查、内部只读状态接口及轻量级中文状态页。"""

from __future__ import annotations

import hmac
from fastapi import Depends, FastAPI, Header, HTTPException, status
from fastapi.responses import HTMLResponse
from sqlalchemy import desc, select

from agents.budget import AIBudgetService
from core.bootstrap import BootstrapResult, bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.logging_audit import AuditService
from core.models import AuditLog, KillSwitchState, SystemHeartbeat
from core.readiness import OperationalReadinessService
from core.settings import AppSettings, get_settings
from core.time_utils import to_shanghai
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService


def create_app(settings: AppSettings | None = None) -> FastAPI:
    cfg = settings or get_settings()
    app = FastAPI(
        title="AITraderSys V2.2 — PHASE 1 基础设施状态服务",
        version="0.1.0",
    )

    boot_res, db_mgr, duck_store = bootstrap_system(cfg)
    app.state.settings = cfg
    app.state.boot_result = boot_res
    app.state.db_mgr = db_mgr
    app.state.duck_store = duck_store

    def require_admin_token(x_admin_token: str | None = Header(default=None)) -> str:
        expected = app.state.settings.admin_api_token
        if not x_admin_token or not hmac.compare_digest(x_admin_token, expected):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="未授权访问：缺少或无效的 X-Admin-Token",
            )
        return "human_admin"

    @app.get("/health")
    def health():
        db_ok, db_err = app.state.db_mgr.check_health()
        duck_ok, duck_err = app.state.duck_store.check_health()
        overall = "OK" if (db_ok and duck_ok) else "DEGRADED"
        return {
            "status": overall,
            "trading_mode": app.state.settings.trading_mode,
            "database": {"healthy": db_ok, "error": db_err},
            "duckdb": {"healthy": duck_ok, "error": duck_err},
        }

    @app.get("/status", dependencies=[Depends(require_admin_token)])
    def system_status():
        report = OperationalReadinessService.evaluate(
            settings=app.state.settings,
            db_mgr=app.state.db_mgr,
            duck_store=app.state.duck_store,
        )
        if not report.infrastructure_ready and "database_unavailable" in report.degraded_reasons:
            return {
                "status": "DEGRADED",
                "service_alive": report.service_alive,
                "infrastructure_ready": report.infrastructure_ready,
                "execution_enabled": report.execution_enabled,
                "allow_new_risk": report.allow_new_risk,
                "risk_reduction_available": report.risk_reduction_available,
                "degraded_reasons": report.degraded_reasons,
                "trading_mode": report.trading_mode,
            }
        with app.state.db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db) if report.config_version_id else None
            bundle = ConfigService.parse_snapshot_bundle(snap) if snap else None
            budget = (
                AIBudgetService.get_status(db, bundle.research.ai_budget)
                if bundle
                else None
            )
            hb = db.get(SystemHeartbeat, "core_platform")
            return {
                "status": "READY" if report.infrastructure_ready else "DEGRADED",
                "service_alive": report.service_alive,
                "infrastructure_ready": report.infrastructure_ready,
                "execution_enabled": report.execution_enabled,
                "allow_new_risk": report.allow_new_risk,
                "risk_reduction_available": report.risk_reduction_available,
                "degraded_reasons": report.degraded_reasons,
                "active_kill_switches": report.active_kill_switches,
                "trading_mode": report.trading_mode,
                "active_config": {
                    "config_version_id": report.config_version_id,
                    "version_num": report.config_version_num,
                    "config_hash": report.config_hash,
                    "effective_at_shanghai": to_shanghai(snap.effective_at).isoformat() if snap else None,
                },
                "ai_budget": {
                    "billing_month": budget.billing_month,
                    "spent_usd": str(budget.spent_usd),
                    "monthly_limit_usd": str(budget.monthly_limit_usd),
                    "state": budget.state,
                } if budget else None,
                "audit_chain_valid": report.audit_tail_valid,
                "last_heartbeat_shanghai": to_shanghai(hb.last_heartbeat_at).isoformat() if hb else None,
            }

    @app.get("/accounts", dependencies=[Depends(require_admin_token)])
    def list_accounts():
        db_ok, db_err = app.state.db_mgr.check_health()
        if not db_ok:
            raise HTTPException(status_code=503, detail=f"数据库不可用（安全降级）: {db_err}")
        with app.state.db_mgr.session() as db:
            rows = AccountService.list_accounts(db)
            return [
                {
                    "account_id": r.account_id,
                    "name": r.name,
                    "market_type": r.market_type,
                    "initial_equity": str(r.initial_equity),
                    "current_equity": str(r.current_equity),
                    "peak_equity": str(r.peak_equity),
                    "daily_start_equity": str(r.daily_start_equity),
                    "daily_cutoff_date_shanghai": r.daily_cutoff_date_shanghai.isoformat(),
                    "allow_short": r.allow_short,
                    "default_leverage": str(r.default_leverage),
                    "margin_mode": r.margin_mode,
                    "is_active": r.is_active,
                }
                for r in rows
            ]

    @app.get("/config/active", dependencies=[Depends(require_admin_token)])
    def get_active_config():
        with app.state.db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db)
            if snap is None:
                raise HTTPException(status_code=404, detail="未找到激活的配置快照")
            return {
                "config_version_id": snap.config_version_id,
                "version_num": snap.version_num,
                "config_hash": snap.config_hash,
                "approved_by": snap.approved_by,
                "effective_at_utc": snap.effective_at.isoformat(),
                "effective_at_shanghai": to_shanghai(snap.effective_at).isoformat(),
                "payload": snap.payload_json,
            }

    @app.get("/config/history", dependencies=[Depends(require_admin_token)])
    def get_config_history():
        with app.state.db_mgr.session() as db:
            snaps = ConfigService.list_history(db)
            return [
                {
                    "config_version_id": s.config_version_id,
                    "version_num": s.version_num,
                    "config_hash": s.config_hash,
                    "status": s.status,
                    "change_reason": s.change_reason,
                    "approved_by": s.approved_by,
                    "effective_at_shanghai": to_shanghai(s.effective_at).isoformat(),
                }
                for s in snaps
            ]

    @app.get("/risk/kill-switch", dependencies=[Depends(require_admin_token)])
    def get_kill_switches():
        with app.state.db_mgr.session() as db:
            rows = db.execute(
                select(KillSwitchState).order_by(KillSwitchState.scope.asc())
            ).scalars().all()
            return [
                {
                    "scope": r.scope,
                    "is_active": r.is_active,
                    "trigger_level": r.trigger_level,
                    "reason": r.reason,
                    "updated_at_shanghai": to_shanghai(r.updated_at).isoformat(),
                }
                for r in rows
            ]

    @app.get("/audit", dependencies=[Depends(require_admin_token)])
    def get_recent_audit(limit: int = 20):
        with app.state.db_mgr.session() as db:
            rows = db.execute(
                select(AuditLog).order_by(desc(AuditLog.seq_no)).limit(min(limit, 100))
            ).scalars().all()
            return [
                {
                    "seq_no": r.seq_no,
                    "event_type": r.event_type,
                    "actor_role": r.actor_role,
                    "action": r.action,
                    "resource_type": r.resource_type,
                    "resource_id": r.resource_id,
                    "trace_id": r.trace_id,
                    "record_hash": r.record_hash,
                    "created_at_shanghai": to_shanghai(r.created_at).isoformat(),
                }
                for r in rows
            ]

    @app.get("/ui", response_class=HTMLResponse)
    def internal_status_page():
        db_ok, _ = app.state.db_mgr.check_health()
        accounts_html = ""
        cfg_ver = "N/A"
        if db_ok:
            with app.state.db_mgr.session() as db:
                snap = ConfigService.get_active_snapshot(db)
                if snap:
                    cfg_ver = f"v{snap.version_num} ({snap.config_hash[:12]}...)"
                for a in AccountService.list_accounts(db):
                    accounts_html += (
                        f"<tr><td>{a.account_id}</td><td>{a.name}</td>"
                        f"<td>{a.market_type}</td><td>{a.current_equity} USDT</td>"
                        f"<td>{a.default_leverage}x</td></tr>"
                    )
        html = f"""<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><title>AITraderSys V2.2 — PHASE 1 状态面板</title>
<style>body{{font-family:sans-serif;max-width:900px;margin:24px auto;padding:0 16px;background:#f8fafc;color:#0f172a}}
table{{width:100%;border-collapse:collapse;background:#fff;margin-top:12px}}th,td{{border:1px solid #cbd5e1;padding:8px;text-align:left}}
.badge{{display:inline-block;padding:4px 10px;border-radius:6px;background:#dcfce7;color:#166534;font-weight:600}}</style>
</head>
<body>
<h1>AITraderSys V2.2 — 基础设施内部状态页 (PHASE 1)</h1>
<p>运行模式：<span class="badge">{app.state.settings.trading_mode.upper()} ONLY</span> | 数据库健康：<b>{db_ok}</b> | 当前配置快照：<code>{cfg_ver}</code></p>
<h2>A/B/C 隔离模拟账户</h2>
<table><thead><tr><th>账户ID</th><th>名称</th><th>市场类型</th><th>当前权益</th><th>默认杠杆</th></tr></thead>
<tbody>{accounts_html}</tbody></table>
</body></html>"""
        return HTMLResponse(content=html)

    return app


app = create_app()
