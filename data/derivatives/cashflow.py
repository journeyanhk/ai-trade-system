"""PHASE 2.5-F 确定性线性 USDT 永续资金费用现金流计算（纯计算，严禁浮点和账户扣款）。"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Sequence

from core.types import to_decimal
from data.contracts import DataConflictError, DataContractError
from data.derivatives.funding import compute_funding_economic_event_id

VALID_CALCULATION_MODES = frozenset({"OBSERVED_SETTLEMENT", "POST_HOC_RECONSTRUCTION"})
ALLOWED_BASES_BY_MODE: dict[str, frozenset[str]] = {
    "OBSERVED_SETTLEMENT": frozenset({"OBSERVED_LIVE"}),
    "POST_HOC_RECONSTRUCTION": frozenset({"OBSERVED_LIVE", "UNVERIFIED_FINAL_ONLY"}),
}
TRUSTED_SETTLEMENT_PRICE_SOURCES = frozenset(
    {
        "mark_price",
        "mark_price_exact",
        "mark_price_settlement",
        "exchange_settlement_mark_price",
        "mark_price_1m_close",
    }
)


def _require_utc(dt: datetime, field_name: str) -> datetime:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"P0-05: 时间字段 {field_name!r} 必须为带时区 UTC datetime（拒绝 naive datetime）")
    return dt.astimezone(timezone.utc)


class FundingCostEligibility(str, Enum):
    COMPUTABLE = "COMPUTABLE"
    MISSING_REFERENCE_PRICE = "MISSING_REFERENCE_PRICE"
    MISSING_POSITION_EVIDENCE = "MISSING_POSITION_EVIDENCE"
    FUTURE_POSITION = "FUTURE_POSITION"
    NOT_SETTLED_RATE = "NOT_SETTLED_RATE"
    UNSUPPORTED_CONTRACT_TYPE = "UNSUPPORTED_CONTRACT_TYPE"
    INSTRUMENT_MISMATCH = "INSTRUMENT_MISMATCH"
    INVALID_TIMING = "INVALID_TIMING"
    AMBIGUOUS = "AMBIGUOUS"
    FUTURE_REFERENCE_PRICE = "FUTURE_REFERENCE_PRICE"
    INELIGIBLE_SOURCE = "INELIGIBLE_SOURCE"
    UNTRUSTED_REFERENCE_PRICE_SOURCE = "UNTRUSTED_REFERENCE_PRICE_SOURCE"
    MISSING_POSITION_IDENTITY = "MISSING_POSITION_IDENTITY"
    STALE_REFERENCE_PRICE = "STALE_REFERENCE_PRICE"
    BAD_DATA_QUALITY = "BAD_DATA_QUALITY"


INVALID_DATA_QUALITIES = frozenset({"CORRUPT", "INCOMPLETE", "FAILED", "INVALID", "BAD"})
VALID_POSITION_SIDES = frozenset({"LONG", "SHORT", "FLAT"})
DEFAULT_MAX_PRICE_AGE_SECONDS = 300.0


def _require_strict_positive_int(val: Any, field_name: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int) or val < 1:
        raise DataContractError(
            f"R3-P0-02: {field_name} 必须为严格正整数（拒绝 bool/float/Decimal/str），收到 {val!r}"
        )
    return val


@dataclass(frozen=True)
class OpeningFlatProof:
    """R3-P0-03-C: 受控初始空仓证明对象（禁止仅凭无来源布尔值假造 verified_opening_flat）。"""

    proof_id: str
    exchange: str
    market_type: str
    symbol: str
    effective_from: datetime
    source: str
    effective_to: datetime | None = None

    def __post_init__(self) -> None:
        if not self.proof_id.strip() or not self.source.strip():
            raise DataContractError("R3-P0-03: OpeningFlatProof 必须包含非空 proof_id 与 source")
        if not self.exchange.strip() or not self.market_type.strip() or not self.symbol.strip():
            raise DataContractError("R3-P0-03: OpeningFlatProof 必须绑定完整 exchange/market_type/symbol")
        ef = _require_utc(self.effective_from, "effective_from")
        object.__setattr__(self, "effective_from", ef)
        if self.effective_to is None:
            raise DataContractError(
                "FINAL-P0-03: OpeningFlatProof 必须提供明确 effective_to 结束边界（禁止无限覆盖未来）"
            )
        et = _require_utc(self.effective_to, "effective_to")
        if et <= ef:
            raise DataContractError("FINAL-P0-03: OpeningFlatProof effective_to 必须严格晚于 effective_from")
        object.__setattr__(self, "effective_to", et)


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
    funding_revision_num: int = 1
    funding_interval_status: str = "UNKNOWN"
    data_quality: str = "OK"

    def __post_init__(self) -> None:
        object.__setattr__(self, "settlement_time", _require_utc(self.settlement_time, "settlement_time"))
        object.__setattr__(self, "information_available_time", _require_utc(self.information_available_time, "information_available_time"))
        if self.settlement_price_time is not None:
            object.__setattr__(self, "settlement_price_time", _require_utc(self.settlement_price_time, "settlement_price_time"))
        _require_strict_positive_int(self.funding_revision_num, "funding_revision_num")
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
    boundary_order_verified: bool = False  # snapshot_time == settlement_time 时必须显式证明先后顺序
    exchange: str | None = None
    market_type: str | None = None
    symbol: str | None = None
    quantity_unit: str = "BASE"

    def __post_init__(self) -> None:
        object.__setattr__(self, "snapshot_time", _require_utc(self.snapshot_time, "snapshot_time"))
        qty = to_decimal(self.signed_quantity, field_name="signed_quantity")
        object.__setattr__(self, "signed_quantity", qty)
        if self.quantity_unit.strip().upper() != "BASE":
            raise DataContractError(f"当前线性 USDT 永续仅支持 BASE 数量单位，拒绝 {self.quantity_unit!r}")
        if self.position_side is not None:
            side = self.position_side.strip().upper()
            if side not in VALID_POSITION_SIDES:
                raise DataContractError(f"R3-P0-03: 非法 position_side={self.position_side!r}，仅允许 LONG/SHORT/FLAT 或 None")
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
    funding_revision_num: int = 1
    position_snapshot_identity: str = ""
    settlement_price_source: str | None = None
    settlement_price_time: datetime | None = None
    calculation_mode: str = "OBSERVED_SETTLEMENT"


class FundingSettlementEventFactory:
    """R2-P0-02: 唯一正式 FundingSettlementEvent 构造工厂，强制重算经济事件身份。"""

    @staticmethod
    def from_settled_record(
        record: Mapping[str, Any],
        *,
        settlement_reference_price: Decimal | str | None = None,
        settlement_price_source: str | None = None,
        settlement_price_time: datetime | None = None,
        contract_type: str = "LINEAR_USDT_PERP",
        funding_revision_num: int | None = None,
    ) -> FundingSettlementEvent:
        rate_kind = str(record.get("rate_kind") or "").strip().upper()
        if rate_kind != "SETTLED":
            raise DataContractError(f"R2-P0-02: 仅允许从 SETTLED 资金费率记录构建结算事件，收到 {rate_kind!r}")
        exchange = str(record["exchange"]).strip().lower()
        market_type = str(record["market_type"]).strip().lower()
        symbol = str(record["symbol"]).strip().upper()
        settle_time = record.get("funding_time") or record.get("event_time")
        if not isinstance(settle_time, datetime):
            raise DataContractError("R2-P0-02: 缺少有效的 funding_time / event_time")
        settle_time = _require_utc(settle_time, "funding_time")
        info_avail = record.get("available_time") or record.get("received_time")
        if not isinstance(info_avail, datetime):
            raise DataContractError("R2-P0-02: 缺少有效的 available_time / received_time")
        info_avail = _require_utc(info_avail, "available_time")
        rx_time = record.get("received_time")
        if isinstance(rx_time, datetime):
            rx_utc = _require_utc(rx_time, "received_time")
            if rx_utc > info_avail:
                info_avail = rx_utc

        # 严禁信任外部传入的 funding_event_identity，必须由确定性规则重算
        recomputed_id = compute_funding_economic_event_id(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            settlement_time=settle_time,
            economic_event_kind=rate_kind,
        )
        ver_str = str(record.get("data_version") or "").strip().lower()
        if funding_revision_num is None:
            if not ver_str or not (ver_str.startswith("v") and ver_str[1:].isdigit() and int(ver_str[1:]) >= 1):
                raise DataContractError(
                    f"FINAL-P0-03: 非法或缺失 data_version={record.get('data_version')!r}，禁止回退为 v1"
                )
            funding_revision_num = int(ver_str[1:])
        else:
            _require_strict_positive_int(funding_revision_num, "funding_revision_num")
            if not ver_str:
                ver_str = f"v{funding_revision_num}"

        ref_px = (
            to_decimal(settlement_reference_price, field_name="settlement_reference_price")
            if settlement_reference_price is not None
            else (
                to_decimal(record["mark_price"], field_name="mark_price")
                if record.get("mark_price") is not None
                else None
            )
        )
        px_src = settlement_price_source
        px_time = settlement_price_time
        if px_src is None and ref_px is not None and record.get("mark_price") is not None:
            px_src = "mark_price"

        return FundingSettlementEvent(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            contract_type=contract_type,
            settlement_time=settle_time,
            information_available_time=info_avail,
            rate_kind=rate_kind,
            settled_funding_rate=to_decimal(record["funding_rate"], field_name="funding_rate"),
            settlement_reference_price=ref_px,
            settlement_price_source=px_src,
            settlement_price_time=px_time,
            funding_event_identity=recomputed_id,
            funding_revision_id=str(record.get("revision_id") or f"{recomputed_id}:{ver_str}"),
            availability_basis=str(record.get("availability_basis") or "UNVERIFIED_FINAL_ONLY"),
            funding_revision_num=funding_revision_num,
            funding_interval_status=str(record.get("funding_interval_status") or "UNKNOWN"),
            data_quality=str(record.get("data_quality") or "OK"),
        )


class FundingCashflowCalculator:
    """线性 USDT 永续确定性资金费用计算器（不重复乘杠杆/周期，支持去重、修订顺序保护与差额重算）。"""

    MODEL_VERSION = "linear_usdt_perp_v1"

    def __init__(self) -> None:
        # 仅进程内上下文生命周期；按 (calculation_mode, context_id, funding_event_identity) 隔离
        self._applied: dict[tuple[str, str, str], FundingCostResult] = {}

    def calculate_single(
        self,
        *,
        event: FundingSettlementEvent,
        position: FundingPositionSnapshot,
        accounting_recorded_time: datetime | None = None,
        calculation_mode: str = "OBSERVED_SETTLEMENT",
        max_price_age_seconds: float | None = DEFAULT_MAX_PRICE_AGE_SECONDS,
    ) -> FundingCostResult:
        mode = str(calculation_mode).strip().upper()
        if mode not in VALID_CALCULATION_MODES:
            raise DataContractError(
                f"R2-P0-03: 非法 calculation_mode={calculation_mode!r}，仅允许 {sorted(VALID_CALCULATION_MODES)}"
            )
        rec_time = _require_utc(accounting_recorded_time, "accounting_recorded_time") if accounting_recorded_time is not None else event.information_available_time
        flags: list[str] = []
        if event.funding_interval_status == "UNKNOWN":
            flags.append("INTERVAL_UNKNOWN_NO_ANNUALIZATION")
        if event.availability_basis == "UNVERIFIED_FINAL_ONLY":
            flags.append("POST_HOC_UNVERIFIED_COST_RECONSTRUCTION")

        canonical_event_id = compute_funding_economic_event_id(
            exchange=event.exchange,
            market_type=event.market_type,
            symbol=event.symbol,
            settlement_time=event.settlement_time,
            economic_event_kind=event.rate_kind,
        )

        def _reject(status: FundingCostEligibility) -> FundingCostResult:
            return FundingCostResult(
                calculation_status=status,
                funding_cashflow=None,
                settlement_time=event.settlement_time,
                information_available_time=event.information_available_time,
                accounting_recorded_time=rec_time,
                funding_event_id=canonical_event_id,
                funding_revision_id=event.funding_revision_id,
                settlement_reference_price=event.settlement_reference_price,
                signed_quantity=position.signed_quantity,
                notional=None,
                funding_rate=event.settled_funding_rate,
                data_quality=event.data_quality,
                availability_basis=event.availability_basis,
                calculation_model_version=self.MODEL_VERSION,
                assumption_flags=tuple(flags),
                funding_revision_num=event.funding_revision_num,
                position_snapshot_identity=position.position_snapshot_identity,
                settlement_price_source=event.settlement_price_source,
                settlement_price_time=event.settlement_price_time,
                calculation_mode=mode,
            )

        if event.contract_type != "LINEAR_USDT_PERP" or event.market_type != "perp":
            return _reject(FundingCostEligibility.UNSUPPORTED_CONTRACT_TYPE)
        if event.rate_kind != "SETTLED":
            return _reject(FundingCostEligibility.NOT_SETTLED_RATE)
        allowed_bases = ALLOWED_BASES_BY_MODE[mode]
        if event.availability_basis not in allowed_bases:
            return _reject(FundingCostEligibility.INELIGIBLE_SOURCE)
        if str(event.data_quality).strip().upper() in INVALID_DATA_QUALITIES:
            return _reject(FundingCostEligibility.BAD_DATA_QUALITY)
        if (
            not position.exchange
            or not position.market_type
            or not position.symbol
            or not position.position_snapshot_identity
        ):
            return _reject(FundingCostEligibility.MISSING_POSITION_IDENTITY)
        if position.exchange.strip().lower() != event.exchange.strip().lower():
            return _reject(FundingCostEligibility.INSTRUMENT_MISMATCH)
        if position.market_type.strip().lower() != event.market_type.strip().lower():
            return _reject(FundingCostEligibility.INSTRUMENT_MISMATCH)
        if position.symbol.strip().upper() != event.symbol.strip().upper():
            return _reject(FundingCostEligibility.INSTRUMENT_MISMATCH)
        if position.snapshot_time > event.settlement_time:
            return _reject(FundingCostEligibility.FUTURE_POSITION)
        if position.is_boundary_ambiguous:
            return _reject(FundingCostEligibility.AMBIGUOUS)
        if position.snapshot_time == event.settlement_time and not position.boundary_order_verified:
            return _reject(FundingCostEligibility.AMBIGUOUS)
        if event.information_available_time < event.settlement_time or rec_time < event.information_available_time:
            return _reject(FundingCostEligibility.INVALID_TIMING)
        if (
            event.settlement_reference_price is None
            or not event.settlement_reference_price.is_finite()
            or event.settlement_reference_price <= Decimal("0")
            or not event.settlement_price_source
            or event.settlement_price_time is None
        ):
            return _reject(FundingCostEligibility.MISSING_REFERENCE_PRICE)
        if event.settlement_price_source.strip().lower() not in TRUSTED_SETTLEMENT_PRICE_SOURCES:
            return _reject(FundingCostEligibility.UNTRUSTED_REFERENCE_PRICE_SOURCE)
        if event.settlement_price_time > event.settlement_time:
            return _reject(FundingCostEligibility.FUTURE_REFERENCE_PRICE)
        if position.signed_quantity != Decimal("0"):
            if (
                max_price_age_seconds is None
                or isinstance(max_price_age_seconds, bool)
                or not math.isfinite(float(max_price_age_seconds))
                or float(max_price_age_seconds) < 0.0
            ):
                raise DataContractError(
                    f"FINAL-P0-03: 正式非零持仓费用计算禁止关闭价格时效保护或传入非法阈值: {max_price_age_seconds!r}"
                )
            age_sec = (event.settlement_time - event.settlement_price_time).total_seconds()
            if age_sec > float(max_price_age_seconds):
                return _reject(FundingCostEligibility.STALE_REFERENCE_PRICE)

        # 精确 Decimal 公式：不重复乘杠杆，不重复乘周期小时数
        notional = abs(position.signed_quantity) * event.settlement_reference_price
        cashflow = -position.signed_quantity * event.settlement_reference_price * event.settled_funding_rate
        return FundingCostResult(
            calculation_status=FundingCostEligibility.COMPUTABLE,
            funding_cashflow=cashflow,
            settlement_time=event.settlement_time,
            information_available_time=event.information_available_time,
            accounting_recorded_time=rec_time,
            funding_event_id=canonical_event_id,
            funding_revision_id=event.funding_revision_id,
            settlement_reference_price=event.settlement_reference_price,
            signed_quantity=position.signed_quantity,
            notional=notional,
            funding_rate=event.settled_funding_rate,
            data_quality=event.data_quality,
            availability_basis=event.availability_basis,
            calculation_model_version=self.MODEL_VERSION,
            assumption_flags=tuple(flags),
            funding_revision_num=event.funding_revision_num,
            position_snapshot_identity=position.position_snapshot_identity,
            settlement_price_source=event.settlement_price_source,
            settlement_price_time=event.settlement_price_time,
            calculation_mode=mode,
        )

    def apply_or_adjust(
        self,
        *,
        event: FundingSettlementEvent,
        position: FundingPositionSnapshot,
        accounting_recorded_time: datetime | None = None,
        calculation_mode: str = "OBSERVED_SETTLEMENT",
        context_id: str = "default",
        max_price_age_seconds: float | None = DEFAULT_MAX_PRICE_AGE_SECONDS,
    ) -> tuple[FundingCostResult, Decimal]:
        """P0-04 / R2-P0-03 / FINAL-P0-03: 按 (mode, context, event_id) 隔离，支持跨物理分区证明升级幂等去重。"""
        mode = str(calculation_mode).strip().upper()
        res = self.calculate_single(
            event=event,
            position=position,
            accounting_recorded_time=accounting_recorded_time,
            calculation_mode=mode,
            max_price_age_seconds=max_price_age_seconds,
        )
        if res.calculation_status != FundingCostEligibility.COMPUTABLE or res.funding_cashflow is None:
            return res, Decimal("0")
        # FINAL-P0-03-A: 正式累计入口强制重算规范化经济事件身份，禁止外部伪造 ID 重复收费
        canonical_event_id = compute_funding_economic_event_id(
            exchange=event.exchange,
            market_type=event.market_type,
            symbol=event.symbol,
            settlement_time=event.settlement_time,
            economic_event_kind=event.rate_kind,
        )
        key = (mode, str(context_id), canonical_event_id)
        prev = self._applied.get(key)
        if prev is None:
            self._applied[key] = res
            return res, res.funding_cashflow

        # 数值比较修订号（禁止字符串 'v2' vs 'v10' 错序）
        if res.funding_revision_num < prev.funding_revision_num:
            # 反序重放旧修订 -> 不得回退权威费用，返回当前权威结果及 delta=0
            return prev, Decimal("0")
        if res.funding_revision_num == prev.funding_revision_num:
            # FINAL-P0-03-B: 经济内容相同（含跨物理分区 unknown:v1 -> 8h:v1 证明升级）不得误报冲突或重复扣费
            same_economic_content = (
                prev.funding_rate == res.funding_rate
                and prev.settlement_reference_price == res.settlement_reference_price
                and prev.signed_quantity == res.signed_quantity
            )
            if same_economic_content:
                return prev, Decimal("0")
            raise DataConflictError(
                f"P0-04: 相同资金费用事件 ({event.funding_event_identity}) 同修订 v{res.funding_revision_num} 经济内容冲突"
            )
        delta = res.funding_cashflow - (prev.funding_cashflow or Decimal("0"))
        self._applied[key] = res
        return res, delta

    def total_applied_cashflow(
        self,
        *,
        calculation_mode: str | None = None,
        context_id: str | None = None,
    ) -> Decimal:
        mode_filter = str(calculation_mode).strip().upper() if calculation_mode is not None else None
        return sum(
            (
                r.funding_cashflow
                for (m, c, _), r in self._applied.items()
                if r.funding_cashflow is not None
                and (mode_filter is None or m == mode_filter)
                and (context_id is None or c == context_id)
            ),
            Decimal("0"),
        )

    def calculate_series(
        self,
        *,
        events: Sequence[FundingSettlementEvent],
        position_snapshots: Sequence[FundingPositionSnapshot],
        opening_position_flat: bool = False,
        opening_flat_proof: OpeningFlatProof | None = None,
        calculation_mode: str = "OBSERVED_SETTLEMENT",
        context_id: str = "default",
        max_price_age_seconds: float | None = DEFAULT_MAX_PRICE_AGE_SECONDS,
    ) -> list[tuple[FundingCostResult, Decimal]]:
        """按 (settlement_time, funding_event_identity, funding_revision_num) 确定性排序，隔离标的并拒绝同刻冲突快照。"""
        mode = str(calculation_mode).strip().upper()
        sorted_events = sorted(
            events,
            key=lambda e: (
                e.settlement_time,
                compute_funding_economic_event_id(
                    exchange=e.exchange,
                    market_type=e.market_type,
                    symbol=e.symbol,
                    settlement_time=e.settlement_time,
                    economic_event_kind=e.rate_kind,
                ),
                e.funding_revision_num,
            ),
        )
        sorted_pos = sorted(position_snapshots, key=lambda p: p.snapshot_time)
        out: list[tuple[FundingCostResult, Decimal]] = []
        for ev in sorted_events:
            # 仅匹配同标的持仓快照（严禁通配符持仓应用于任意交易对）
            candidates = [
                p
                for p in sorted_pos
                if p.snapshot_time <= ev.settlement_time
                and p.exchange is not None
                and p.market_type is not None
                and p.symbol is not None
                and p.exchange.strip().lower() == ev.exchange.strip().lower()
                and p.market_type.strip().lower() == ev.market_type.strip().lower()
                and p.symbol.strip().upper() == ev.symbol.strip().upper()
            ]
            if not candidates:
                proof_matches = (
                    opening_flat_proof is not None
                    and opening_flat_proof.exchange.strip().lower() == ev.exchange.strip().lower()
                    and opening_flat_proof.market_type.strip().lower() == ev.market_type.strip().lower()
                    and opening_flat_proof.symbol.strip().upper() == ev.symbol.strip().upper()
                    and opening_flat_proof.effective_from <= ev.settlement_time
                    and (opening_flat_proof.effective_to is None or ev.settlement_time < opening_flat_proof.effective_to)
                )
                if not proof_matches:
                    missing_res = FundingCostResult(
                        calculation_status=FundingCostEligibility.MISSING_POSITION_EVIDENCE,
                        funding_cashflow=None,
                        settlement_time=ev.settlement_time,
                        information_available_time=ev.information_available_time,
                        accounting_recorded_time=ev.information_available_time,
                        funding_event_id=ev.funding_event_identity,
                        funding_revision_id=ev.funding_revision_id,
                        settlement_reference_price=ev.settlement_reference_price,
                        signed_quantity=Decimal("0"),
                        notional=None,
                        funding_rate=ev.settled_funding_rate,
                        data_quality=ev.data_quality,
                        availability_basis=ev.availability_basis,
                        calculation_model_version=self.MODEL_VERSION,
                        funding_revision_num=ev.funding_revision_num,
                        position_snapshot_identity="missing_position_evidence",
                        settlement_price_source=ev.settlement_price_source,
                        settlement_price_time=ev.settlement_price_time,
                        calculation_mode=mode,
                    )
                    out.append((missing_res, Decimal("0")))
                    continue
                pos = FundingPositionSnapshot(
                    position_snapshot_identity=f"opening_flat:{opening_flat_proof.proof_id}",
                    snapshot_time=ev.settlement_time,
                    signed_quantity=Decimal("0"),
                    position_side="FLAT",
                    boundary_order_verified=True,
                    exchange=ev.exchange,
                    market_type=ev.market_type,
                    symbol=ev.symbol,
                )
            else:
                latest_ts = candidates[-1].snapshot_time
                same_ts = [p for p in candidates if p.snapshot_time == latest_ts]
                if len(same_ts) > 1:
                    # R3-P0-03-E: 顺序无关冲突检测（包含数量、方向、边界顺序验证标记）
                    distinct_states = {
                        (
                            p.signed_quantity,
                            p.position_side,
                            p.boundary_order_verified,
                            p.is_boundary_ambiguous,
                        )
                        for p in same_ts
                    }
                    if len(distinct_states) > 1:
                        raise DataConflictError(
                            f"R3-P0-03: 同一结算事件 {ev.funding_event_identity} 在 {latest_ts.isoformat()} 存在冲突的同刻持仓快照"
                        )
                # FINAL-P0-03-G: 同刻等价快照按 position_snapshot_identity 确定性排序，消除输入顺序依赖
                pos = sorted(same_ts, key=lambda p: p.position_snapshot_identity)[-1]
            out.append(
                self.apply_or_adjust(
                    event=ev,
                    position=pos,
                    calculation_mode=mode,
                    context_id=context_id,
                    max_price_age_seconds=max_price_age_seconds,
                )
            )
        return out
