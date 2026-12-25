"""PHASE 2.5-F 确定性线性 USDT 永续资金费用现金流计算（纯计算，严禁浮点和账户扣款）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Sequence

from core.types import to_decimal


class FundingCostEligibility(str, Enum):
    COMPUTABLE = "COMPUTABLE"
    MISSING_REFERENCE_PRICE = "MISSING_REFERENCE_PRICE"
    NOT_SETTLED_RATE = "NOT_SETTLED_RATE"
    UNSUPPORTED_CONTRACT_TYPE = "UNSUPPORTED_CONTRACT_TYPE"
    AMBIGUOUS = "AMBIGUOUS"
    FUTURE_REFERENCE_PRICE = "FUTURE_REFERENCE_PRICE"


@dataclass(frozen=True)
class FundingSettlementEvent:
    """单次资金费用结算经济事件。"""

    exchange: str
    market_type: str
    symbol: str
    contract_type: str  # 仅支持 LINEAR_USDT_PERP
    settlement_time: datetime
    information_available_time: datetime
    rate_kind: str  # 正式已结算仅允许 SETTLED
    settled_funding_rate: Decimal
    settlement_reference_price: Decimal | None
    settlement_price_source: str | None
    settlement_price_time: datetime | None
    funding_event_identity: str
    funding_revision_id: str
    availability_basis: str
    funding_interval_status: str = "UNKNOWN"
    data_quality: str = "OK"

    def __post_init__(self) -> None:
        object.__setattr__(self, "settlement_time", self.settlement_time.astimezone(timezone.utc))
        object.__setattr__(self, "information_available_time", self.information_available_time.astimezone(timezone.utc))
        if self.settlement_price_time is not None:
            object.__setattr__(self, "settlement_price_time", self.settlement_price_time.astimezone(timezone.utc))
        object.__setattr__(self, "settled_funding_rate", to_decimal(self.settled_funding_rate, field_name="settled_funding_rate"))
        if self.settlement_reference_price is not None:
            object.__setattr__(
                self,
                "settlement_reference_price",
                to_decimal(self.settlement_reference_price, field_name="settlement_reference_price"),
            )


@dataclass(frozen=True)
class FundingPositionSnapshot:
    """某时间点（结算前/后）的线性永续持仓快照。"""

    position_snapshot_identity: str
    snapshot_time: datetime
    signed_quantity: Decimal  # >0 多头, <0 空头, =0 空仓
    position_side: str | None = None  # LONG | SHORT | FLAT
    leverage: Decimal = Decimal("1")
    is_boundary_ambiguous: bool = False  # 结算瞬间同时存在开平仓且缺少顺序证据

    def __post_init__(self) -> None:
        object.__setattr__(self, "snapshot_time", self.snapshot_time.astimezone(timezone.utc))
        qty = to_decimal(self.signed_quantity, field_name="signed_quantity")
        object.__setattr__(self, "signed_quantity", qty)
        if self.position_side is not None:
            side = self.position_side.strip().upper()
            if (side == "LONG" and qty < Decimal("0")) or (side == "SHORT" and qty > Decimal("0")) or (side == "FLAT" and qty != Decimal("0")):
                raise ValueError(f"position_side={side} 与 signed_quantity={qty} 方向冲突")
            object.__setattr__(self, "position_side", side)


@dataclass(frozen=True)
class FundingCostResult:
    """确定性单次资金费用计算结果（正数=收入，负数=支出）。"""

    calculation_status: FundingCostEligibility
    funding_cashflow: Decimal | None
    settlement_time: datetime
    information_available_time: datetime
    accounting_recorded_time: datetime
    funding_event_id: str
    funding_revision_id: str
    settlement_reference_price: Decimal | None
    signed_quantity: Decimal
    notional: Decimal | None
    funding_rate: Decimal
    data_quality: str
    availability_basis: str
    calculation_model_version: str
    assumption_flags: tuple[str, ...] = field(default_factory=tuple)


class FundingCashflowCalculator:
    """线性 USDT 永续确定性资金费用计算器（不重复乘杠杆/周期，支持去重与修订差额重算）。"""

    MODEL_VERSION = "linear_usdt_perp_v1"

    def __init__(self) -> None:
        # 追踪已计入的 funding_event_identity -> 最新 FundingCostResult（防止重复计费并支持修订差额）
        self._applied: dict[str, FundingCostResult] = {}

    def calculate_single(
        self,
        *,
        event: FundingSettlementEvent,
        position: FundingPositionSnapshot,
        accounting_recorded_time: datetime | None = None,
    ) -> FundingCostResult:
        rec_time = (accounting_recorded_time or event.information_available_time).astimezone(timezone.utc)
        flags: list[str] = []
        if event.funding_interval_status == "UNKNOWN":
            flags.append("INTERVAL_UNKNOWN_NO_ANNUALIZATION")
        if event.availability_basis == "UNVERIFIED_FINAL_ONLY":
            flags.append("POST_HOC_UNVERIFIED_COST_RECONSTRUCTION")

        def _reject(status: FundingCostEligibility) -> FundingCostResult:
            return FundingCostResult(
                calculation_status=status,
                funding_cashflow=None,
                settlement_time=event.settlement_time,
                information_available_time=event.information_available_time,
                accounting_recorded_time=rec_time,
                funding_event_id=event.funding_event_identity,
                funding_revision_id=event.funding_revision_id,
                settlement_reference_price=event.settlement_reference_price,
                signed_quantity=position.signed_quantity,
                notional=None,
                funding_rate=event.settled_funding_rate,
                data_quality=event.data_quality,
                availability_basis=event.availability_basis,
                calculation_model_version=self.MODEL_VERSION,
                assumption_flags=tuple(flags),
            )

        if event.contract_type != "LINEAR_USDT_PERP":
            return _reject(FundingCostEligibility.UNSUPPORTED_CONTRACT_TYPE)
        if event.rate_kind != "SETTLED":
            return _reject(FundingCostEligibility.NOT_SETTLED_RATE)
        if position.is_boundary_ambiguous:
            return _reject(FundingCostEligibility.AMBIGUOUS)
        if event.settlement_reference_price is None or not event.settlement_reference_price.is_finite() or event.settlement_reference_price <= Decimal("0"):
            return _reject(FundingCostEligibility.MISSING_REFERENCE_PRICE)
        if event.settlement_price_time is not None and event.settlement_price_time > event.settlement_time:
            return _reject(FundingCostEligibility.FUTURE_REFERENCE_PRICE)

        # 精确 Decimal 公式：不重复乘杠杆，不重复乘周期小时数
        notional = abs(position.signed_quantity) * event.settlement_reference_price
        cashflow = -position.signed_quantity * event.settlement_reference_price * event.settled_funding_rate
        return FundingCostResult(
            calculation_status=FundingCostEligibility.COMPUTABLE,
            funding_cashflow=cashflow,
            settlement_time=event.settlement_time,
            information_available_time=event.information_available_time,
            accounting_recorded_time=rec_time,
            funding_event_id=event.funding_event_identity,
            funding_revision_id=event.funding_revision_id,
            settlement_reference_price=event.settlement_reference_price,
            signed_quantity=position.signed_quantity,
            notional=notional,
            funding_rate=event.settled_funding_rate,
            data_quality=event.data_quality,
            availability_basis=event.availability_basis,
            calculation_model_version=self.MODEL_VERSION,
            assumption_flags=tuple(flags),
        )

    def apply_or_adjust(
        self,
        *,
        event: FundingSettlementEvent,
        position: FundingPositionSnapshot,
        accounting_recorded_time: datetime | None = None,
    ) -> tuple[FundingCostResult, Decimal]:
        """按 funding_event_identity 去重计费；同事件新修订仅返回差额 delta（绝不整笔重复相加）。"""
        res = self.calculate_single(event=event, position=position, accounting_recorded_time=accounting_recorded_time)
        if res.calculation_status != FundingCostEligibility.COMPUTABLE or res.funding_cashflow is None:
            return res, Decimal("0")
        prev = self._applied.get(event.funding_event_identity)
        if prev is None:
            self._applied[event.funding_event_identity] = res
            return res, res.funding_cashflow
        if prev.funding_revision_id == res.funding_revision_id and prev.funding_cashflow == res.funding_cashflow:
            return res, Decimal("0")
        delta = res.funding_cashflow - (prev.funding_cashflow or Decimal("0"))
        self._applied[event.funding_event_identity] = res
        return res, delta

    def total_applied_cashflow(self) -> Decimal:
        return sum(
            (r.funding_cashflow for r in self._applied.values() if r.funding_cashflow is not None),
            Decimal("0"),
        )

    def calculate_series(
        self,
        *,
        events: Sequence[FundingSettlementEvent],
        position_snapshots: Sequence[FundingPositionSnapshot],
    ) -> list[tuple[FundingCostResult, Decimal]]:
        """按每个结算事件动态选取结算前最新持仓快照（支持开/平/部分减仓与跨日/跨月累计）。"""
        sorted_events = sorted(events, key=lambda e: (e.settlement_time, e.funding_event_identity))
        sorted_pos = sorted(position_snapshots, key=lambda p: p.snapshot_time)
        out: list[tuple[FundingCostResult, Decimal]] = []
        for ev in sorted_events:
            # 寻找 <= settlement_time 的最新持仓快照；若精确等于 settlement_time 且标记 ambiguous 则拒算
            candidates = [p for p in sorted_pos if p.snapshot_time <= ev.settlement_time]
            if not candidates:
                pos = FundingPositionSnapshot(
                    position_snapshot_identity="flat_before_open",
                    snapshot_time=ev.settlement_time,
                    signed_quantity=Decimal("0"),
                    position_side="FLAT",
                )
            else:
                pos = candidates[-1]
            out.append(self.apply_or_adjust(event=ev, position=pos))
        return out
