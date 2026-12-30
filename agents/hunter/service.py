"""PHASE 3 Market Hunter 服务：仅消费只读冻结数据视图，经由统一 AI 网关生成可追溯研究假设。"""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy.orm import Session

from agents.gateway import AIGateway
from agents.hunter.models import HunterRunReport, ResearchHypothesis
from agents.hunter.scanner import DeterministicAnomalyScanner
from agents.hunter.store import HunterRunStore
from core.security import ActorRole, SecurityViolationError
from core.types import new_id


class MarketHunterService:
    """受控 Market Hunter：禁止持有可写数据句柄，仅绑定 HUNTER_AGENT 只读视图。"""

    def __init__(
        self,
        *,
        readonly_view: Any,
        gateway: AIGateway,
        run_store: HunterRunStore,
        scanner: DeterministicAnomalyScanner | None = None,
    ) -> None:
        actor_role = getattr(readonly_view, "_actor_role", None)
        if actor_role != ActorRole.HUNTER_AGENT:
            raise SecurityViolationError(
                f"TD-P3-AUTH: MarketHunterService 仅接受固定 HUNTER_AGENT 角色的 ReadOnlyResearchDataView，实际={actor_role!r}"
            )
        self.readonly_view = readonly_view
        self.gateway = gateway
        self.run_store = run_store
        self.scanner = scanner or DeterministicAnomalyScanner()

    def run_once(
        self,
        db: Session,
        *,
        dataset_version_id: str,
        decision_time: datetime,
        trace_id: str | None = None,
        timeframe: str = "1h",
        funding_timeframe: str = "8h",
        estimated_cost_usd: Decimal = Decimal("0.05"),
        billing_month: str | None = None,
    ) -> HunterRunReport:
        run_id = new_id("hrun")
        tid = trace_id or new_id("tr_hunter")

        scan = self.scanner.scan(
            self.readonly_view,
            dataset_version_id=dataset_version_id,
            decision_time=decision_time,
            timeframe=timeframe,
            funding_timeframe=funding_timeframe,
        )

        # 无异常信号时不调用 LLM，节约预算
        if not scan.signals:
            report = HunterRunReport(
                run_id=run_id,
                trace_id=tid,
                dataset_version_id=scan.dataset_version_id,
                manifest_digest=scan.manifest_digest,
                decision_time=decision_time,
                status="NO_ANOMALIES",
                scanned_symbols=scan.scanned_symbols,
                skipped_reasons=scan.skipped_reasons,
            )
            self.run_store.save_run(report)
            return report

        signal_by_id = {s.signal_id: s for s in scan.signals}
        allowed_symbols = set(scan.scanned_symbols)
        user_payload = {
            "dataset_version_id": scan.dataset_version_id,
            "manifest_digest": scan.manifest_digest,
            "signals": [s.model_dump(mode="json") for s in scan.signals],
        }
        gw_res = self.gateway.call(
            db,
            task_type="market_hunter_synthesis",
            trace_id=tid,
            system_prompt=(
                "You are Market Hunter, a read-only crypto quant researcher. "
                "Output strict JSON: {\"hypotheses\": [{\"symbol\": ..., \"title\": ..., \"rationale\": ..., "
                "\"evidence_signal_ids\": [...], \"confidence_label\": \"LOW|MEDIUM|HIGH\"}]}. "
                "Never emit order, sizing, or leverage instructions."
            ),
            user_prompt=json.dumps(user_payload, ensure_ascii=False),
            estimated_cost_usd=estimated_cost_usd,
            billing_month=billing_month,
        )

        hypotheses: list[ResearchHypothesis] = []
        rejections: list[str] = []
        try:
            parsed = json.loads(gw_res.content)
            raw_list = parsed.get("hypotheses", []) if isinstance(parsed, dict) else []
            if not isinstance(raw_list, list):
                raise ValueError("hypotheses 字段必须为列表")
        except Exception as exc:
            report = HunterRunReport(
                run_id=run_id,
                trace_id=tid,
                dataset_version_id=scan.dataset_version_id,
                manifest_digest=scan.manifest_digest,
                decision_time=decision_time,
                status="FAILED",
                scanned_symbols=scan.scanned_symbols,
                skipped_reasons=scan.skipped_reasons,
                signals=scan.signals,
                rejection_reasons=(f"invalid_ai_json:{exc}",),
                ai_usage_id=gw_res.usage_id,
                ai_model_tier=gw_res.model_tier,
                ai_cost_usd=gw_res.cost_usd,
            )
            self.run_store.save_run(report)
            return report

        for idx, item in enumerate(raw_list):
            if not isinstance(item, dict):
                rejections.append(f"hyp[{idx}]:not_dict")
                continue
            sym = str(item.get("symbol") or "").upper()
            ev_ids = tuple(str(x) for x in (item.get("evidence_signal_ids") or ()))
            if sym not in allowed_symbols:
                rejections.append(f"hyp[{idx}]:unknown_symbol:{sym}")
                continue
            if not ev_ids or any(eid not in signal_by_id for eid in ev_ids):
                rejections.append(f"hyp[{idx}]:invalid_evidence_signal_ids")
                continue
            conf = str(item.get("confidence_label") or "LOW").upper()
            if conf not in {"LOW", "MEDIUM", "HIGH"}:
                conf = "LOW"
            hypotheses.append(
                ResearchHypothesis(
                    hypothesis_id=new_id("hyp"),
                    dataset_version_id=scan.dataset_version_id,
                    manifest_digest=scan.manifest_digest,
                    symbol=sym,
                    title=str(item.get("title") or "").strip(),
                    rationale=str(item.get("rationale") or "").strip(),
                    evidence_signal_ids=ev_ids,
                    confidence_label=conf,  # type: ignore[arg-type]
                )
            )

        status = "COMPLETED" if hypotheses else "REJECTED"
        report = HunterRunReport(
            run_id=run_id,
            trace_id=tid,
            dataset_version_id=scan.dataset_version_id,
            manifest_digest=scan.manifest_digest,
            decision_time=decision_time,
            status=status,
            scanned_symbols=scan.scanned_symbols,
            skipped_reasons=scan.skipped_reasons,
            signals=scan.signals,
            hypotheses=tuple(hypotheses),
            rejection_reasons=tuple(rejections),
            ai_usage_id=gw_res.usage_id,
            ai_model_tier=gw_res.model_tier,
            ai_cost_usd=gw_res.cost_usd,
        )
        self.run_store.save_run(report)
        return report
