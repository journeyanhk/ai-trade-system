"""PHASE 3 R1 Market Hunter 服务：完整证据归属校验、严格 AI Output Schema、统一失败持久化与受控运行时入口。"""

from __future__ import annotations

import json
import re
from datetime import datetime
from decimal import Decimal
from typing import Any, Callable

from pydantic import ValidationError
from sqlalchemy.orm import Session

from agents.budget import AIBudgetConflictError, AIBudgetExhaustedError
from agents.gateway import (
    AIGateway,
    AILoopLimitExceededError,
    DuplicateIdempotentCallError,
    ProviderBillingUnknownError,
)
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

    @classmethod
    def from_runtime(
        cls,
        *,
        platform_data_service: Any,
        actor_identity: str,
        gateway: AIGateway,
        run_store: HunterRunStore,
        config_version_id: str,
        config_hash: str,
        scanner: DeterministicAnomalyScanner | None = None,
    ) -> "MarketHunterService":
        """正式运行时受控组装入口：通过 PlatformDataService 固定 HUNTER_AGENT 只读视图。"""
        ro_view = platform_data_service.create_dataset_research_view(
            actor_identity=actor_identity,
            actor_role=ActorRole.HUNTER_AGENT,
        )
        return cls(
            readonly_view=ro_view,
            gateway=gateway,
            run_store=run_store,
            scanner=scanner,
            config_version_id=config_version_id,
            config_hash=config_hash,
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
        timeframe: str = "1h",
        funding_timeframe: str = "8h",
        estimated_cost_usd: Decimal = Decimal("0.05"),
        billing_month: str | None = None,
        run_id: str | None = None,
        session_factory: Callable[[], Any] | None = None,
        idempotency_key: str | None = None,
    ) -> HunterRunReport:
        rid = run_id or new_id("hrun")
        tid = trace_id or new_id("tr_hunter")

        def _fail(status: str, err_code: str, reason: str, mf_digest: str = "", syms: tuple[str, ...] = (), sigs: tuple[Any, ...] = (), skipped: tuple[str, ...] = ()) -> HunterRunReport:
            return self._persist(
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
                )
            )

        try:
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
            return self._persist(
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
                    skipped_reasons=scan.skipped_reasons,
                )
            )

        if not scan.signals:
            return self._persist(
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
            if session_factory is not None:
                gw_res = self.gateway.call_with_isolated_tx(
                    session_factory,
                    task_type="market_hunter_synthesis",
                    trace_id=tid,
                    system_prompt=sys_prompt,
                    user_prompt=json.dumps(user_payload, ensure_ascii=False),
                    estimated_cost_usd=estimated_cost_usd,
                    billing_month=billing_month,
                    idempotency_key=idempotency_key,
                )
            else:
                if db is None:
                    raise ValueError("必须提供 db 或 session_factory")
                gw_res = self.gateway.call(
                    db,
                    task_type="market_hunter_synthesis",
                    trace_id=tid,
                    system_prompt=sys_prompt,
                    user_prompt=json.dumps(user_payload, ensure_ascii=False),
                    estimated_cost_usd=estimated_cost_usd,
                    billing_month=billing_month,
                    idempotency_key=idempotency_key,
                )
        except AIBudgetExhaustedError as exc:
            return _fail("FAILED", "BUDGET_EXHAUSTED", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)
        except AIBudgetConflictError as exc:
            return _fail("FAILED", "IDEMPOTENCY_CONFLICT", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)
        except DuplicateIdempotentCallError as exc:
            return _fail("FAILED", "DUPLICATE_DISPATCH", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)
        except AILoopLimitExceededError as exc:
            return _fail("FAILED", "LOOP_LIMIT_EXCEEDED", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)
        except ProviderBillingUnknownError as exc:
            return _fail("FAILED", "BILLING_UNKNOWN", _sanitize_error_message(str(exc)), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)
        except Exception as exc:
            return _fail("FAILED", "PROVIDER_ERROR", _sanitize_error_message(f"{type(exc).__name__}:{exc}"), scan.manifest_digest, scan.scanned_symbols, scan.signals, scan.skipped_reasons)

        # P3-P1-01: 严格 JSON + Pydantic Schema 校验
        try:
            parsed = json.loads(gw_res.content)
            if not isinstance(parsed, dict):
                raise ValueError("AI JSON 根对象必须为 dict")
            envelope = AIHypothesisEnvelope.model_validate(parsed)
        except (ValueError, ValidationError, TypeError) as exc:
            return self._persist(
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
                    skipped_reasons=scan.skipped_reasons,
                    signals=scan.signals,
                    rejection_reasons=(f"invalid_ai_output:{exc}",),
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
        return self._persist(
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
            )
        )
