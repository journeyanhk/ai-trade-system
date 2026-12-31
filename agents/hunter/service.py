"""PHASE 3 R1 Market Hunter 服务：完整证据归属校验、严格 AI Output Schema、统一失败持久化与受控运行时入口。"""

from __future__ import annotations

import json
import re
from datetime import datetime
from decimal import Decimal
from typing import Any, Callable

from pydantic import ValidationError
from sqlalchemy.orm import Session

from agents.budget import AIBudgetConflictError, AIBudgetExhaustedError, AIBudgetService
from agents.gateway import (
    AIGateway,
    AILoopLimitExceededError,
    DuplicateIdempotentCallError,
    ProviderBillingUnknownError,
    ProviderFailedBeforeDispatchError,
)
from agents.hunter.eligibility import ResearchDataEligibility
from agents.hunter.models import AIHypothesisEnvelope, HunterRunReport, ResearchHypothesis
from agents.hunter.scanner import DeterministicAnomalyScanner
from agents.hunter.store import HunterRunStore
from core.security import ActorRole, SecurityViolationError
from core.types import new_id

_SECRET_PATTERNS = [
    re.compile(r"(?i)(sk-[a-z0-9_-]{6,})"),
    re.compile(r"(?i)(bearer\s+[a-z0-9._-]+)"),
    re.compile(r"(?i)(postgresql(\+[a-z0-9]+)?://\S+)"),
    re.compile(r"(?i)(password\s*=\s*\S+)"),
    re.compile(r"(/Users/\S+|/home/\S+|/private/\S+)"),
]


def _sanitize_error_message(msg: str) -> str:
    out = str(msg)
    for pat in _SECRET_PATTERNS:
        out = pat.sub("[REDACTED]", out)
    return out[:240]


class MarketHunterService:
    """受控 Market Hunter：禁止持有可写数据句柄，仅绑定 HUNTER_AGENT 只读视图。"""

    def __init__(
        self,
        *,
        readonly_view: Any,
        gateway: AIGateway,
        run_store: HunterRunStore,
        scanner: DeterministicAnomalyScanner | None = None,
        config_version_id: str | None = None,
        config_hash: str | None = None,
        session_factory: Callable[[], Any] | None = None,
        formal_runtime: bool = False,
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
        self.config_version_id = config_version_id
        self.config_hash = config_hash
        self._session_factory = session_factory
        self._formal_runtime = formal_runtime

    @classmethod
    def from_runtime(
        cls,
        *,
        platform_data_service: Any,
        db_mgr: Any,
        provider: Any,
        actor_identity: str,
        run_store: HunterRunStore,
        scanner: DeterministicAnomalyScanner | None = None,
    ) -> "MarketHunterService":
        """R3-A1/A2 正式运行时受控组装入口：强制绑定 ACTIVE 配置快照、HUNTER_AGENT 只读视图与独立事务工厂。"""
        from core.config_service import ConfigService

        with db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db)
            if snap is None:
                raise RuntimeError("ACTIVE_CONFIG_MISSING: 数据库缺少 ACTIVE 配置快照，禁止回退 YAML")
            bundle = ConfigService.parse_snapshot_bundle(snap)
            cfg_ver_id = snap.config_version_id
            cfg_hash = snap.config_hash

        ro_view = platform_data_service.create_dataset_research_view(
            actor_identity=actor_identity,
            actor_role=ActorRole.HUNTER_AGENT,
        )
        gw = AIGateway(provider=provider, budget_cfg=bundle.research.ai_budget)
        return cls(
            readonly_view=ro_view,
            gateway=gw,
            run_store=run_store,
            scanner=scanner,
            config_version_id=cfg_ver_id,
            config_hash=cfg_hash,
            session_factory=db_mgr.session,
            formal_runtime=True,
        )

    def _persist(self, report: HunterRunReport) -> HunterRunReport:
        return self.run_store.save_run(report)

    def run_once(
        self,
        db: Session | None = None,
        *,
        dataset_version_id: str,
        decision_time: datetime,
        trace_id: str | None = None,
        logical_task_id: str | None = None,
        timeframe: str = "1h",
        funding_timeframe: str = "8h",
        estimated_cost_usd: Decimal = Decimal("0.05"),
        billing_month: str | None = None,
        run_id: str | None = None,
        session_factory: Callable[[], Any] | None = None,
        idempotency_key: str | None = None,
    ) -> HunterRunReport:
        if self._formal_runtime:
            if db is not None:
                raise SecurityViolationError("MH-R2-04: 正式运行时禁止传入调用方 db 回退单事务预算路径")
            if billing_month is not None:
                raise SecurityViolationError("R3-A2: 正式运行时禁止调用方自行指定 billing_month")
            if idempotency_key is not None:
                raise SecurityViolationError("R5-A1: 正式运行时禁止调用方自行指定 idempotency_key")
            eff_billing_month = AIBudgetService.current_billing_month()
            eff_sf = self._session_factory
        else:
            eff_billing_month = billing_month
            eff_sf = session_factory or self._session_factory

        rid = run_id or new_id("hrun")
        tid = trace_id or new_id("tr_hunter")
        eff_task_id = logical_task_id or rid

        # R4-A2 / R5-A3: 原子申请运行权（仅胜者允许扫描、调用 Provider 与写主报告，杜绝并发覆盖与历史报告重跑）
        self.run_store.claim_run(
            run_id=rid,
            logical_task_id=eff_task_id,
            trace_id=tid,
            dataset_version_id=dataset_version_id,
            decision_time=decision_time,
        )

        # R5-A1: 正式运行时强制由受信任的 eff_task_id + dataset_version_id 派生稳定幂等 Key，禁止为 None
        if self._formal_runtime:
            eff_idem_key: str | None = f"hunter_task:{eff_task_id}:{dataset_version_id}"
        else:
            eff_idem_key = idempotency_key or (
                f"hunter_task:{logical_task_id}:{dataset_version_id}"
                if logical_task_id is not None
                else (f"hunter:{rid}:{dataset_version_id}" if run_id is not None else None)
            )

        def _persist_terminal(report: HunterRunReport) -> HunterRunReport:
            return self.run_store.finalize_claimed_run(report)

        def _cov(scan_obj: Any | None) -> dict[str, Any]:
            if scan_obj is None:
                return {
                    "series_count": 0,
                    "completed_detectors_count": 0,
                    "skipped_detectors_count": 0,
                    "quality_rejected_count": 0,
                    "coverage_status": "INSUFFICIENT",
                }
            return {
                "series_count": scan_obj.series_count,
                "completed_detectors_count": scan_obj.completed_detectors_count,
                "skipped_detectors_count": scan_obj.skipped_detectors_count,
                "quality_rejected_count": scan_obj.quality_rejected_count,
                "coverage_status": scan_obj.coverage_status,
            }

        def _fail(status: str, err_code: str, reason: str, mf_digest: str = "", syms: tuple[str, ...] = (), sigs: tuple[Any, ...] = (), skipped: tuple[str, ...] = (), scan_obj: Any | None = None) -> HunterRunReport:
            return _persist_terminal(
                HunterRunReport(
                    run_id=rid,
                    trace_id=tid,
                    dataset_version_id=dataset_version_id,
                    manifest_digest=mf_digest,
                    decision_time=decision_time,
                    status=status,  # type: ignore[arg-type]
                    error_code=err_code,
                    config_version_id=self.config_version_id,
                    config_hash=self.config_hash,
                    scanned_symbols=syms,
                    skipped_reasons=skipped,
                    signals=sigs,
                    rejection_reasons=(reason,),
                    **_cov(scan_obj),
                )
            )

        try:
            summary = self.readonly_view.get_dataset_summary(dataset_version_id)
            elig = ResearchDataEligibility.evaluate(summary)
            if not elig.eligible:
                return _persist_terminal(
                    HunterRunReport(
                        run_id=rid,
                        trace_id=tid,
                        dataset_version_id=dataset_version_id,
                        manifest_digest=str(summary.get("manifest_digest") or ""),
                        decision_time=decision_time,
                        status="QUALITY_REJECTED",
                        error_code=elig.reason_code or "QUALITY_REJECTED",
                        config_version_id=self.config_version_id,
                        config_hash=self.config_hash,
                        scanned_symbols=(),
                        coverage_status="QUALITY_REJECTED",
                        quality_rejected_count=1,
                        rejection_reasons=elig.reasons,
                    )
                )
            scan = self.scanner.scan(
                self.readonly_view,
                dataset_version_id=dataset_version_id,
                decision_time=decision_time,
                timeframe=timeframe,
                funding_timeframe=funding_timeframe,
            )
        except SecurityViolationError as exc:
            return _fail("FAILED", "PERMISSION_DENIED", _sanitize_error_message(str(exc)))
        except Exception as exc:
            return _fail("FAILED", "SCAN_ERROR", _sanitize_error_message(f"{type(exc).__name__}:{exc}"))

        if scan.insufficient_data:
            return _persist_terminal(
                HunterRunReport(
                    run_id=rid,
                    trace_id=tid,
                    dataset_version_id=scan.dataset_version_id,
                    manifest_digest=scan.manifest_digest,
                    decision_time=decision_time,
                    status="INSUFFICIENT_DATA",
                    error_code="INSUFFICIENT_DATA",
                    config_version_id=self.config_version_id,
                    config_hash=self.config_hash,
                    scanned_symbols=scan.scanned_symbols,
                    series_count=scan.series_count,
                    completed_detectors_count=scan.completed_detectors_count,
                    skipped_detectors_count=scan.skipped_detectors_count,
                    coverage_status=scan.coverage_status,  # type: ignore[arg-type]
                    skipped_reasons=scan.skipped_reasons,
                )
            )

        if not scan.signals:
            return _persist_terminal(
                HunterRunReport(
                    run_id=rid,
                    trace_id=tid,
                    dataset_version_id=scan.dataset_version_id,
                    manifest_digest=scan.manifest_digest,
                    decision_time=decision_time,
                    status="NO_ANOMALIES",
                    config_version_id=self.config_version_id,
                    config_hash=self.config_hash,
                    scanned_symbols=scan.scanned_symbols,
                    series_count=scan.series_count,
                    completed_detectors_count=scan.completed_detectors_count,
                    skipped_detectors_count=scan.skipped_detectors_count,
                    coverage_status=scan.coverage_status,  # type: ignore[arg-type]
                    skipped_reasons=scan.skipped_reasons,
                )
            )

        signal_by_id = {s.signal_id: s for s in scan.signals}
        allowed_symbols = set(scan.scanned_symbols)
        user_payload = {
            "dataset_version_id": scan.dataset_version_id,
            "manifest_digest": scan.manifest_digest,
            "signals": [s.model_dump(mode="json") for s in scan.signals],
        }
        sys_prompt = (
            "You are Market Hunter, a read-only crypto quant researcher. "
            "Output strict JSON: {\"hypotheses\": [{\"symbol\": ..., \"title\": ..., \"rationale\": ..., "
            "\"evidence_signal_ids\": [...], \"confidence_label\": \"LOW|MEDIUM|HIGH\"}]}. "
            "Never emit order, sizing, or leverage instructions."
        )
        try:
            if eff_sf is not None:
                gw_res = self.gateway.call_with_isolated_tx(
                    eff_sf,
                    task_type="market_hunter_synthesis",
                    trace_id=tid,
                    logical_task_id=eff_task_id,
                    system_prompt=sys_prompt,
                    user_prompt=json.dumps(user_payload, ensure_ascii=False),
                    estimated_cost_usd=estimated_cost_usd,
                    billing_month=eff_billing_month,
                    idempotency_key=eff_idem_key,
                )
            else:
                if db is None:
                    raise ValueError("必须提供 db 或 session_factory")
                gw_res = self.gateway.call(
                    db,
                    task_type="market_hunter_synthesis",
                    trace_id=tid,
                    logical_task_id=eff_task_id,
                    system_prompt=sys_prompt,
                    user_prompt=json.dumps(user_payload, ensure_ascii=False),
                    estimated_cost_usd=estimated_cost_usd,
                    billing_month=eff_billing_month,
                    idempotency_key=eff_idem_key,
                )
        except AIBudgetExhaustedError as exc:
            return _fail("FAILED", "BUDGET_EXHAUSTED", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)
        except AIBudgetConflictError as exc:
            return _fail("FAILED", "IDEMPOTENCY_CONFLICT", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)
        except DuplicateIdempotentCallError as exc:
            return _fail("FAILED", "DUPLICATE_DISPATCH", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)
        except AILoopLimitExceededError as exc:
            return _fail("FAILED", "LOOP_LIMIT_EXCEEDED", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)
        except ProviderFailedBeforeDispatchError as exc:
            return _fail("FAILED", "PROVIDER_PRE_DISPATCH_ERROR", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)
        except (ProviderBillingUnknownError, Exception) as exc:
            return _fail("FAILED", "BILLING_UNKNOWN", _sanitize_error_message(f"billing_unknown:{type(exc).__name__}"), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons, scan)

        try:
            parsed = json.loads(gw_res.content)
            if not isinstance(parsed, dict):
                raise ValueError("AI JSON 根对象必须为 dict")
            envelope = AIHypothesisEnvelope.model_validate(parsed)
        except (ValueError, ValidationError, TypeError):
            return _persist_terminal(
                HunterRunReport(
                    run_id=rid,
                    trace_id=tid,
                    dataset_version_id=scan.dataset_version_id,
                    manifest_digest=scan.manifest_digest,
                    decision_time=decision_time,
                    status="FAILED",
                    error_code="INVALID_AI_OUTPUT",
                    config_version_id=self.config_version_id,
                    config_hash=self.config_hash,
                    scanned_symbols=scan.scanned_symbols,
                    series_count=scan.series_count,
                    completed_detectors_count=scan.completed_detectors_count,
                    skipped_detectors_count=scan.skipped_detectors_count,
                    coverage_status=scan.coverage_status,  # type: ignore[arg-type]
                    skipped_reasons=scan.skipped_reasons,
                    signals=scan.signals,
                    rejection_reasons=("invalid_ai_output:schema_validation_failed",),
                    ai_usage_id=gw_res.usage_id,
                    ai_model_tier=gw_res.model_tier,
                    ai_cost_usd=gw_res.cost_usd,
                )
            )

        hypotheses: list[ResearchHypothesis] = []
        rejections: list[str] = []
        for idx, draft in enumerate(envelope.hypotheses):
            sym = draft.symbol.upper()
            if sym not in allowed_symbols:
                rejections.append(f"hyp[{idx}]:unknown_symbol:{sym}")
                continue
            bad_ev = False
            ev_sigs = []
            for eid in draft.evidence_signal_ids:
                sig = signal_by_id.get(eid)
                if sig is None:
                    rejections.append(f"hyp[{idx}]:unknown_signal_id:{eid}")
                    bad_ev = True
                    break
                # P3-P1-01: 严禁跨资产证据冒充（BTC 异常不得用于证明 ETH）
                if sig.symbol != sym:
                    rejections.append(f"hyp[{idx}]:cross_asset_evidence_forbidden:{sig.symbol}->{sym}")
                    bad_ev = True
                    break
                if draft.market_type and sig.market_type != draft.market_type.lower():
                    rejections.append(f"hyp[{idx}]:market_type_mismatch:{sig.market_type}->{draft.market_type}")
                    bad_ev = True
                    break
                ev_sigs.append(sig)
            if bad_ev or not ev_sigs:
                continue
            # MH-R2-08: 所有引用证据必须属于同一 (exchange, market_type, symbol)，禁止混用 spot 与 perp
            ex_set = {s.exchange for s in ev_sigs}
            mt_set = {s.market_type for s in ev_sigs}
            if len(ex_set) > 1 or len(mt_set) > 1:
                rejections.append(f"hyp[{idx}]:mixed_market_evidence_forbidden:{sorted(ex_set)}:{sorted(mt_set)}")
                continue
            if draft.exchange and next(iter(ex_set)) != draft.exchange.lower():
                rejections.append(f"hyp[{idx}]:exchange_mismatch:{next(iter(ex_set))}->{draft.exchange}")
                continue
            hypotheses.append(
                ResearchHypothesis(
                    hypothesis_id=new_id("hyp"),
                    dataset_version_id=scan.dataset_version_id,
                    manifest_digest=scan.manifest_digest,
                    exchange=next(iter(ex_set)),
                    market_type=next(iter(mt_set)),
                    symbol=sym,
                    title=draft.title,
                    rationale=draft.rationale,
                    evidence_signal_ids=tuple(draft.evidence_signal_ids),
                    confidence_label=draft.confidence_label,
                )
            )

        status = "COMPLETED" if hypotheses else "REJECTED"
        err_code = None if hypotheses else "ALL_HYPOTHESES_REJECTED"
        return _persist_terminal(
            HunterRunReport(
                run_id=rid,
                trace_id=tid,
                dataset_version_id=scan.dataset_version_id,
                manifest_digest=scan.manifest_digest,
                decision_time=decision_time,
                status=status,  # type: ignore[arg-type]
                error_code=err_code,
                config_version_id=self.config_version_id,
                config_hash=self.config_hash,
                scanned_symbols=scan.scanned_symbols,
                skipped_reasons=scan.skipped_reasons,
                signals=scan.signals,
                hypotheses=tuple(hypotheses),
                rejection_reasons=tuple(rejections),
                ai_usage_id=gw_res.usage_id,
                ai_model_tier=gw_res.model_tier,
                ai_cost_usd=gw_res.cost_usd,
                **_cov(scan),
            )
        )
