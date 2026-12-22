"""PHASE 1.1 FastAPI 健康/就绪检查、鉴权管理接口及只读内部状态页（无隐式写入副作用）。"""

from __future__ import annotations

import hmac
from fastapi import Depends, FastAPI, Header, HTTPException, Response, status
from fastapi.responses import HTMLResponse
from sqlalchemy import desc, select

from agents.budget import AIBudgetService
from core.bootstrap import bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.models import AuditLog, KillSwitchState, SystemHeartbeat
from core.readiness import OperationalReadinessService
from core.settings import AppSettings, get_settings
from core.time_utils import to_shanghai
from data.storage.duckdb_store import DuckDBParquetStore
from portfolio.accounts import AccountService


def create_app(settings: AppSettings | None = None, *, run_bootstrap: bool = False) -> FastAPI:
    cfg = settings or get_settings()
    app = FastAPI(
        title="AITraderSys V2.2 — 基础设施状态服务",
        version="0.1.1",
    )

    if run_bootstrap:
        _, db_mgr, duck_store = bootstrap_system(cfg)
    else:
        db_mgr = DatabaseManager(cfg.database_url)
        duck_store = DuckDBParquetStore(cfg.duckdb_path, cfg.parquet_root)

    app.state.settings = cfg
    app.state.db_mgr = db_mgr
    app.state.duck_store = duck_store

    def require_admin_token(
        x_admin_token: str | None = Header(default=None),
        authorization: str | None = Header(default=None),
    ) -> str:
        expected = app.state.settings.admin_api_token
        token = x_admin_token
        if not token and authorization and authorization.lower().startswith("bearer "):
            token = authorization[7:].strip()
        if not token or not hmac.compare_digest(token, expected):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="未授权访问：缺少或无效的管理凭据",
            )
        return "human_admin"

    @app.get("/health")
    def health():
        """公开存活探针：仅返回最小状态，不暴露内部数据库错误详情。"""
        return {
            "status": "ALIVE",
            "service_alive": True,
            "trading_mode": app.state.settings.trading_mode,
        }

    @app.get("/readiness")
    def readiness(response: Response):
        """独立就绪检查：关键依赖或配置缺失时返回 503，不暴露内部错误堆栈。"""
        report = OperationalReadinessService.evaluate(
            settings=app.state.settings,
            db_mgr=app.state.db_mgr,
            duck_store=app.state.duck_store,
        )
        if not report.infrastructure_ready:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "infrastructure_ready": report.infrastructure_ready,
            "bootstrap_phase": report.bootstrap_phase,
            "execution_enabled": report.execution_enabled,
            "allow_new_risk": report.allow_new_risk,
            "risk_reduction_permitted": report.risk_reduction_permitted,
            "risk_reduction_available": report.risk_reduction_available,
            "missing_states": report.missing_states,
            "degraded_reasons": report.degraded_reasons,
        }

    @app.get("/status", dependencies=[Depends(require_admin_token)])
    def system_status():
        report = OperationalReadinessService.evaluate(
            settings=app.state.settings,
            db_mgr=app.state.db_mgr,
            duck_store=app.state.duck_store,
        )
        if "database_unavailable" in report.degraded_reasons:
            return {
                "status": "DEGRADED",
                "service_alive": report.service_alive,
                "infrastructure_ready": report.infrastructure_ready,
                "bootstrap_phase": report.bootstrap_phase,
                "execution_enabled": report.execution_enabled,
                "allow_new_risk": report.allow_new_risk,
                "risk_reduction_permitted": report.risk_reduction_permitted,
                "risk_reduction_available": report.risk_reduction_available,
                "missing_states": report.missing_states,
                "degraded_reasons": report.degraded_reasons,
                "trading_mode": report.trading_mode,
            }
        with app.state.db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db) if report.config_version_id else None
            bundle = ConfigService.parse_snapshot_bundle(snap) if snap else None
            budget = AIBudgetService.get_status(db, bundle.research.ai_budget) if bundle else None
            hb = db.get(SystemHeartbeat, "core_platform")
            return {
                "status": "READY" if report.infrastructure_ready else "DEGRADED",
                "service_alive": report.service_alive,
                "infrastructure_ready": report.infrastructure_ready,
                "bootstrap_phase": report.bootstrap_phase,
                "execution_enabled": report.execution_enabled,
                "allow_new_risk": report.allow_new_risk,
                "risk_reduction_permitted": report.risk_reduction_permitted,
                "risk_reduction_available": report.risk_reduction_available,
                "missing_states": report.missing_states,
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
                "audit_tail_valid": report.audit_tail_valid,
                "audit_full_last_status": report.audit_full_last_status,
                "audit_full_last_checked_at": report.audit_full_last_checked_at,
                "last_heartbeat_shanghai": to_shanghai(hb.last_heartbeat_at).isoformat() if hb else None,
            }

    @app.get("/accounts", dependencies=[Depends(require_admin_token)])
    def list_accounts():
        db_ok, _ = app.state.db_mgr.check_health()
        if not db_ok:
            raise HTTPException(status_code=503, detail="服务降级：数据库暂不可用")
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

    @app.get("/ui", response_class=HTMLResponse, dependencies=[Depends(require_admin_token)])
    def internal_status_page():
        report = OperationalReadinessService.evaluate(
            settings=app.state.settings,
            db_mgr=app.state.db_mgr,
            duck_store=app.state.duck_store,
        )
        accounts_html = ""
        cfg_ver = "N/A"
        if "database_unavailable" not in report.degraded_reasons:
            with app.state.db_mgr.session() as db:
                if report.config_version_num:
                    cfg_ver = f"v{report.config_version_num} ({(report.config_hash or '')[:12]}...)"
                for a in AccountService.list_accounts(db):
                    accounts_html += (
                        f"<tr><td>{a.account_id}</td><td>{a.name}</td>"
                        f"<td>{a.market_type}</td><td>{a.current_equity} USDT</td>"
                        f"<td>{a.default_leverage}x</td></tr>"
                    )
        html = f"""<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><title>AITraderSys V2.2 — 状态面板</title>
<style>body{{font-family:sans-serif;max-width:900px;margin:24px auto;padding:0 16px;background:#f8fafc;color:#0f172a}}
table{{width:100%;border-collapse:collapse;background:#fff;margin-top:12px}}th,td{{border:1px solid #cbd5e1;padding:8px;text-align:left}}
.badge{{display:inline-block;padding:4px 10px;border-radius:6px;background:#dcfce7;color:#166534;font-weight:600}}</style>
</head>
<body>
<h1>AITraderSys V2.2 — 基础设施内部状态页</h1>
<p>运行模式：<span class="badge">{app.state.settings.trading_mode.upper()} ONLY</span> | 基础设施就绪：<b>{report.infrastructure_ready}</b> | 允许新增风险：<b>{report.allow_new_risk}</b> | 配置快照：<code>{cfg_ver}</code></p>
<h2>A/B/C 隔离模拟账户</h2>
<table><thead><tr><th>账户ID</th><th>名称</th><th>市场类型</th><th>当前权益</th><th>默认杠杆</th></tr></thead>
<tbody>{accounts_html}</tbody></table>
</body></html>"""
        return HTMLResponse(content=html)

    return app


app = create_app(run_bootstrap=False)
