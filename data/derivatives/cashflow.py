"""PHASE 2.5-F 确定性线性 USDT 永续资金费用现金流计算（纯计算，严禁浮点和账户扣款）。"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Mapping, Sequence

from core.types import to_decimal
from data.contracts import DataConflictError, DataContractError, validate_market_row
from data.derivatives.funding import compute_funding_economic_event_id

_PIT_QUERY_METADATA_WHITELIST = frozenset({"query_mode", "dataset_version_id"})


def _validate_formal_market_record(expected_data_type: str, record: Mapping[str, Any]) -> dict[str, Any]:
    """R5 FINAL-P0-03-B: 复用正式契约校验，仅剥离明确 PIT 查询元数据白名单，严禁删改身份掩盖篡改。"""
    if not isinstance(record, Mapping):
        raise DataContractError(f"FINAL-P0-03-B: 正式 {expected_data_type} 记录必须为 Mapping")
    raw_dt = record.get("data_type")
    if raw_dt is None or str(raw_dt).strip().lower() != expected_data_type:
        raise DataContractError(
            f"FINAL-P0-03-B: 期望正式记录 data_type={expected_data_type!r}，收到 {raw_dt!r}"
        )
    if record.get("is_final") is not True:
        raise DataContractError(
            f"FINAL-P0-03-B: 正式 {expected_data_type} 记录必须显式为 is_final=True，收到 {record.get('is_final')!r}"
        )
    if not str(record.get("revision_id") or "").strip():
        raise DataContractError(f"FINAL-P0-03-B: 正式 {expected_data_type} 记录缺少非空 revision_id")
    if not str(record.get("content_hash") or "").strip():
        raise DataContractError(f"FINAL-P0-03-B: 正式 {expected_data_type} 记录缺少非空 content_hash")
    if not str(record.get("availability_basis") or "").strip():
        raise DataContractError(f"FINAL-P0-03-B: 正式 {expected_data_type} 记录缺少 availability_basis")
    payload = {k: v for k, v in record.items() if k not in _PIT_QUERY_METADATA_WHITELIST}
    return validate_market_row(expected_data_type, payload)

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
class SettlementPriceEvidence:
    """FINAL-P0-03-B/C: 正式不可变结算参考价格证据（绑定工具、来源、适用时间、可见时间与价格修订身份）。"""

    exchange: str
    market_type: str
    symbol: str
    price_source: str
    settlement_reference_price: Decimal
    price_time: datetime
    information_available_time: datetime
    price_revision_id: str
    price_revision_num: int = 1
    data_quality: str = "OK"
    price_evidence_id: str = ""
    availability_basis: str | None = None
    price_event_key: str | None = None

    def __post_init__(self) -> None:
        if not self.exchange.strip() or not self.market_type.strip() or not self.symbol.strip():
            raise DataContractError("FINAL-P0-03: SettlementPriceEvidence 必须绑定完整 exchange/market_type/symbol")
        if self.price_source.strip().lower() not in TRUSTED_SETTLEMENT_PRICE_SOURCES:
            raise DataContractError(f"FINAL-P0-03: 不可信价格来源: {self.price_source!r}")
        if not self.price_revision_id.strip():
            raise DataContractError("FINAL-P0-03: SettlementPriceEvidence 必须提供非空 price_revision_id")
        _require_strict_positive_int(self.price_revision_num, "price_revision_num")
        px = to_decimal(self.settlement_reference_price, field_name="settlement_reference_price")
        if not px.is_finite() or px <= Decimal("0"):
            raise DataContractError(f"FINAL-P0-03: 结算参考价格必须为有限正数: {self.settlement_reference_price!r}")
        pt = _require_utc(self.price_time, "price_time")
        avail = _require_utc(self.information_available_time, "information_available_time")
        if avail < pt:
            raise DataContractError("FINAL-P0-03: 价格信息可见时间不得早于价格适用时间")
        if str(self.data_quality).strip().upper() in INVALID_DATA_QUALITIES:
            raise DataContractError(f"FINAL-P0-03: 不可用价格数据质量: {self.data_quality!r}")
        object.__setattr__(self, "settlement_reference_price", px)
        object.__setattr__(self, "price_time", pt)
        object.__setattr__(self, "information_available_time", avail)
        raw = "|".join([
            self.exchange.strip().lower(),
            self.market_type.strip().lower(),
            self.symbol.strip().upper(),
            self.price_source.strip().lower(),
            str(px),
            pt.isoformat(),
            avail.isoformat(),
            self.price_revision_id.strip(),
            str(self.price_revision_num),
        ])
        recomputed = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
        if self.price_evidence_id and self.price_evidence_id != recomputed:
            raise DataContractError(
                f"FINAL-P0-03: price_evidence_id 不匹配: 传入={self.price_evidence_id!r} != 重算={recomputed!r}"
            )
        object.__setattr__(self, "price_evidence_id", recomputed)

    @classmethod
    def from_mark_price_record(
        cls,
        record: Mapping[str, Any],
        *,
        price_revision_num: int | None = None,
    ) -> "SettlementPriceEvidence":
        px = record.get("mark_price")
        if px is None:
            raise DataContractError("FINAL-P0-03: Mark 价格记录缺失 mark_price")
        raw_dt = record.get("data_type")
        if raw_dt is None or str(raw_dt).strip().lower() != "mark_price":
            raise DataContractError(
                f"FINAL-P0-03: 正式 Mark 价格证据必须显式提供 data_type='mark_price'，收到 {raw_dt!r}"
            )
        if record.get("is_final") is not True:
            raise DataContractError(
                f"FINAL-P0-03: 正式 Mark 价格证据必须显式提供 is_final=True，收到 {record.get('is_final')!r}"
            )
        if "content_hash" in record and not str(record.get("content_hash") or "").strip():
            raise DataContractError("FINAL-P0-03: Mark 价格记录 content_hash 不得为空")
        for req_key in ("exchange", "market_type", "symbol"):
            if not str(record.get(req_key) or "").strip():
                raise DataContractError(f"FINAL-P0-03: Mark 价格记录缺少有效 {req_key}")
        rev_id = str(record.get("revision_id") or "").strip()
        if not rev_id:
            raise DataContractError("FINAL-P0-03: 正式 Mark 价格记录必须提供真实非空 revision_id")
        ver_str = str(record.get("data_version") or "").strip().lower()
        if not (ver_str.startswith("v") and ver_str[1:].isdigit() and int(ver_str[1:]) >= 1):
            raise DataContractError(f"FINAL-P0-03: 非法 Mark 价格 data_version={record.get('data_version')!r}")
        parsed_ver = int(ver_str[1:])
        if price_revision_num is None:
            price_revision_num = parsed_ver
        else:
            _require_strict_positive_int(price_revision_num, "price_revision_num")
            if price_revision_num != parsed_ver:
                raise DataContractError(
                    f"FINAL-P0-03: 显式 price_revision_num={price_revision_num} 与物理 data_version={ver_str!r} 不一致"
                )
        pt = record.get("close_time") or record.get("event_time")
        avail = record.get("available_time") or record.get("received_time")
        if not isinstance(pt, datetime) or not isinstance(avail, datetime):
            raise DataContractError("FINAL-P0-03: Mark 价格记录缺少有效适用时间或可见时间")
        avail_utc = _require_utc(avail, "available_time")
        rx_raw = record.get("received_time")
        if isinstance(rx_raw, datetime):
            rx_utc = _require_utc(rx_raw, "received_time")
            if rx_utc > avail_utc:
                avail_utc = rx_utc
        basis_str = (
            str(record["availability_basis"]).strip()
            if record.get("availability_basis") is not None and str(record["availability_basis"]).strip()
            else None
        )
        tf_str = str(record.get("timeframe") or "").strip()
        pe_key = (
            f"{str(record['exchange']).strip().lower()}|{str(record['market_type']).strip().lower()}|"
            f"{str(record['symbol']).strip().upper()}|mark_price|{tf_str}|{pt.astimezone(timezone.utc).isoformat()}|"
            f"{basis_str or ''}"
            if tf_str
            else None
        )
        return cls(
            exchange=str(record["exchange"]),
            market_type=str(record["market_type"]),
            symbol=str(record["symbol"]),
            price_source="mark_price",
            settlement_reference_price=to_decimal(px, field_name="mark_price"),
            price_time=pt,
            information_available_time=avail_utc,
            price_revision_id=rev_id,
            price_revision_num=price_revision_num,
            data_quality=str(record.get("data_quality") or "OK"),
            availability_basis=basis_str,
            price_event_key=pe_key,
        )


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
    physical_chain_id: str | None = None
    economic_revision_num: int | None = None
    price_evidence: SettlementPriceEvidence | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "settlement_time", _require_utc(self.settlement_time, "settlement_time"))
        object.__setattr__(self, "information_available_time", _require_utc(self.information_available_time, "information_available_time"))
        if self.settlement_price_time is not None:
            object.__setattr__(self, "settlement_price_time", _require_utc(self.settlement_price_time, "settlement_price_time"))
        _require_strict_positive_int(self.funding_revision_num, "funding_revision_num")
        if self.economic_revision_num is not None:
            _require_strict_positive_int(self.economic_revision_num, "economic_revision_num")
        if self.physical_chain_id is None and ":" in self.funding_revision_id:
            prefix = self.funding_revision_id.split(":", 1)[0].strip().lower()
            if prefix:
                object.__setattr__(self, "physical_chain_id", prefix)
        object.__setattr__(self, "settled_funding_rate", to_decimal(self.settled_funding_rate, field_name="settled_funding_rate"))
        if self.price_evidence is not None:
            if (
                self.price_evidence.exchange.strip().lower() != self.exchange.strip().lower()
                or self.price_evidence.market_type.strip().lower() != self.market_type.strip().lower()
                or self.price_evidence.symbol.strip().upper() != self.symbol.strip().upper()
            ):
                raise DataContractError("FINAL-P0-03: price_evidence 标的工具与 FundingSettlementEvent 不一致")
            if self.settlement_reference_price is not None and to_decimal(self.settlement_reference_price, field_name="settlement_reference_price") != self.price_evidence.settlement_reference_price:
                raise DataContractError("FINAL-P0-03: 严禁外部价格覆盖已绑定的 price_evidence")
            object.__setattr__(self, "settlement_reference_price", self.price_evidence.settlement_reference_price)
            object.__setattr__(self, "settlement_price_source", self.price_evidence.price_source)
            object.__setattr__(self, "settlement_price_time", self.price_evidence.price_time)
        elif self.settlement_reference_price is not None:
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
    physical_chain_id: str | None = None
    economic_revision_num: int | None = None
    price_evidence_id: str | None = None
    price_revision_id: str | None = None
    price_revision_num: int | None = None
    price_event_key: str | None = None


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
        physical_chain_id: str | None = None,
        economic_revision_num: int | None = None,
        price_evidence: SettlementPriceEvidence | None = None,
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
        if not ver_str or not (ver_str.startswith("v") and ver_str[1:].isdigit() and int(ver_str[1:]) >= 1):
            raise DataContractError(
                f"FINAL-P0-03: 非法或缺失 data_version={record.get('data_version')!r}，禁止旁路或回退为 v1"
            )
        parsed_ver = int(ver_str[1:])
        if funding_revision_num is None:
            funding_revision_num = parsed_ver
        else:
            _require_strict_positive_int(funding_revision_num, "funding_revision_num")
            if funding_revision_num != parsed_ver:
                raise DataContractError(
                    f"FINAL-P0-03: 显式 funding_revision_num={funding_revision_num} 与物理 data_version={ver_str!r} 不一致"
                )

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
        # 正式物理修订链身份由已验证记录元数据构造，绝不从 rev_<hash> 字符串猜测或允许外部覆盖
        tf_label = str(record.get("timeframe") or "unknown").strip()
        basis_label = str(record.get("availability_basis") or "UNVERIFIED_FINAL_ONLY").strip()
        computed_chain = f"{exchange}|{market_type}|{symbol}|{tf_label}|{basis_label}"
        if physical_chain_id is not None and physical_chain_id != computed_chain:
            raise DataContractError(
                f"FINAL-P0-03: 外部 physical_chain_id={physical_chain_id!r} 与正式计算链 {computed_chain!r} 不一致"
            )
        resolved_chain = computed_chain
        if price_evidence is not None and price_evidence.information_available_time > info_avail:
            info_avail = price_evidence.information_available_time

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
            availability_basis=basis_label,
            funding_revision_num=funding_revision_num,
            funding_interval_status=str(record.get("funding_interval_status") or "UNKNOWN"),
            data_quality=str(record.get("data_quality") or "OK"),
            physical_chain_id=resolved_chain,
            economic_revision_num=economic_revision_num,
            price_evidence=price_evidence,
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
        effective_info_avail = event.information_available_time
        if event.price_evidence is not None and event.price_evidence.information_available_time > effective_info_avail:
            effective_info_avail = event.price_evidence.information_available_time
        if effective_info_avail < event.settlement_time or rec_time < effective_info_avail:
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
            information_available_time=effective_info_avail,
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
            physical_chain_id=event.physical_chain_id,
            economic_revision_num=event.economic_revision_num,
            price_evidence_id=event.price_evidence.price_evidence_id if event.price_evidence else None,
            price_revision_id=event.price_evidence.price_revision_id if event.price_evidence else None,
            price_revision_num=event.price_evidence.price_revision_num if event.price_evidence else None,
            price_event_key=event.price_evidence.price_event_key if event.price_evidence else None,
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
        if prev.price_evidence_id is not None and res.price_evidence_id is None:
            raise DataConflictError(
                "FINAL-P0-03-B: 禁止使用缺少价格修订证据的结果覆盖已绑定可信价格修订的权威状态"
            )
        if prev.price_event_key is not None and res.price_event_key is None:
            raise DataConflictError(
                f"P2.5 P0: 禁止使用缺少价格事件身份的结果覆盖已绑定价格事件 ({prev.price_event_key!r}) 的权威状态"
            )
        if (
            prev.price_event_key is not None
            and res.price_event_key is not None
            and prev.price_event_key != res.price_event_key
        ):
            raise DataConflictError(
                f"P2.5 P0: 不可比较的不同价格事件链 ({prev.price_event_key!r} vs {res.price_event_key!r})，禁止按局部版本号比较或覆盖"
            )

        # FINAL-P0-03-A: 跨物理分区修订链协调（严禁直接比较不同分区的局部版本号）
        cross_chain = (
            prev.physical_chain_id is not None
            and res.physical_chain_id is not None
            and prev.physical_chain_id != res.physical_chain_id
        )
        same_economic_content = (
            prev.funding_rate == res.funding_rate
            and prev.settlement_reference_price == res.settlement_reference_price
            and prev.signed_quantity == res.signed_quantity
        )
        # 统一联合修订判断（同链与跨链共用，严禁任一维度发生交叉回退）
        def _check_joint_price_regression(f_cmp: int) -> None:
            if prev.price_revision_num is None or res.price_revision_num is None:
                return
            if f_cmp > 0 and res.price_revision_num < prev.price_revision_num:
                raise DataConflictError(
                    f"FINAL-P0-03: 交叉版本回退拒绝：Funding 升级不得使价格修订 v{prev.price_revision_num}->v{res.price_revision_num} 回退"
                )
            if f_cmp < 0 and res.price_revision_num > prev.price_revision_num:
                raise DataConflictError(
                    f"FINAL-P0-03: 交叉版本回退拒绝：Funding 回退不得携更高价格修订 v{prev.price_revision_num}->v{res.price_revision_num}"
                )

        if cross_chain:
            if same_economic_content:
                # FINAL-P0-03-A/B: 经济内容相同但存在更高权威顺序时，先校验联合价格不回退再更新，且返回对象与 _applied[key] 一致
                if (
                    prev.economic_revision_num is not None
                    and res.economic_revision_num is not None
                    and res.economic_revision_num > prev.economic_revision_num
                ):
                    _check_joint_price_regression(1)
                    self._applied[key] = res
                    return res, Decimal("0")
                return prev, Decimal("0")
            if prev.economic_revision_num is not None and res.economic_revision_num is not None:
                if res.economic_revision_num < prev.economic_revision_num:
                    _check_joint_price_regression(-1)
                    return prev, Decimal("0")
                if res.economic_revision_num > prev.economic_revision_num:
                    _check_joint_price_regression(1)
                    delta = res.funding_cashflow - (prev.funding_cashflow or Decimal("0"))
                    self._applied[key] = res
                    return res, delta
                raise DataConflictError(
                    f"FINAL-P0-03: 跨物理分区同经济修订号 e{res.economic_revision_num} 内容冲突 ({canonical_event_id})"
                )
            raise DataConflictError(
                f"FINAL-P0-03: 跨物理分区 ({prev.physical_chain_id!r} vs {res.physical_chain_id!r}) "
                f"不同经济内容缺少权威 economic_revision_num，拒绝按局部版本号猜测顺序"
            )

        # 同链优先使用权威 economic_revision_num（若双方均提供），否则使用同链数值 funding_revision_num
        prev_ord = prev.economic_revision_num if (prev.economic_revision_num is not None and res.economic_revision_num is not None) else prev.funding_revision_num
        curr_ord = res.economic_revision_num if (prev.economic_revision_num is not None and res.economic_revision_num is not None) else res.funding_revision_num
        if curr_ord < prev_ord:
            _check_joint_price_regression(-1)
            # 反序重放旧修订 -> 不得回退权威费用，返回当前权威结果及 delta=0
            return prev, Decimal("0")
        if curr_ord == prev_ord:
            # FINAL-P0-03-C: Funding 修订号相同且存在独立价格修订证据时，按 price_revision_num 差额调整
            if (
                prev.funding_rate == res.funding_rate
                and prev.signed_quantity == res.signed_quantity
                and prev.price_revision_num is not None
                and res.price_revision_num is not None
            ):
                if res.price_revision_num < prev.price_revision_num:
                    return prev, Decimal("0")
                if res.price_revision_num > prev.price_revision_num:
                    delta = res.funding_cashflow - (prev.funding_cashflow or Decimal("0"))
                    self._applied[key] = res
                    return res, delta
            if same_economic_content:
                return prev, Decimal("0")
            raise DataConflictError(
                f"P0-04: 相同资金费用事件 ({canonical_event_id}) 同修订 v{curr_ord} 经济内容冲突"
            )
        _check_joint_price_regression(1)
        delta = res.funding_cashflow - (prev.funding_cashflow or Decimal("0"))
        self._applied[key] = res
        return res, delta

    def apply_verified_settlement(
        self,
        *,
        funding_record: Mapping[str, Any],
        mark_price_record: Mapping[str, Any] | None,
        position: FundingPositionSnapshot,
        accounting_recorded_time: datetime | None = None,
        calculation_mode: str = "OBSERVED_SETTLEMENT",
        context_id: str = "default",
        max_price_age_seconds: float | None = DEFAULT_MAX_PRICE_AGE_SECONDS,
    ) -> tuple[FundingCostResult, Decimal]:
        """R5 FINAL-P0-03-B: 正式受控资金费用结算入口（复用契约验证、强制价格证据与来源资格检查）。"""
        mode = str(calculation_mode).strip().upper()
        if mode not in VALID_CALCULATION_MODES:
            raise DataContractError(
                f"R2-P0-03: 非法 calculation_mode={calculation_mode!r}，仅允许 {sorted(VALID_CALCULATION_MODES)}"
            )
        verified_funding = _validate_formal_market_record("funding_rate", funding_record)
        if str(verified_funding.get("rate_kind") or "").strip().upper() != "SETTLED":
            raise DataContractError("FINAL-P0-03-B: 正式费用入口仅允许 SETTLED 资金费率记录")
        if mark_price_record is None:
            raise DataContractError(
                "FINAL-P0-03-B: 正式受控结算入口必须提供真实 mark_price_record 价格证据，严禁仅凭裸价格参数计算"
            )
        verified_mark = _validate_formal_market_record("mark_price", mark_price_record)
        mark_basis = str(verified_mark.get("availability_basis") or "").strip()
        if mark_basis not in ALLOWED_BASES_BY_MODE[mode]:
            raise DataContractError(
                f"FINAL-P0-03-B: calculation_mode={mode} 不允许使用 availability_basis={mark_basis!r} 的 Mark 价格证据"
            )
        mark_tf = str(verified_mark.get("timeframe") or "").strip()
        if mark_tf != "snapshot":
            raise DataContractError(
                f"P2.5 P0: 正式受控结算入口仅接受 timeframe='snapshot' 的 Mark 价格证据，收到 {mark_tf!r}"
            )
        mark_ev_t = verified_mark.get("event_time")
        settle_t = verified_funding.get("event_time")
        if not isinstance(mark_ev_t, datetime) or not isinstance(settle_t, datetime):
            raise DataContractError("P2.5 P0: 正式 Funding/Mark 缺少有效 event_time")
        if _require_utc(mark_ev_t, "mark.event_time") != _require_utc(settle_t, "funding.event_time"):
            raise DataContractError(
                f"P2.5 P0: Mark 价格事件时间 {_require_utc(mark_ev_t, 'mark.event_time').isoformat()} "
                f"与 Funding 结算时间 {_require_utc(settle_t, 'funding.event_time').isoformat()} 不一致，禁止跨事件覆盖"
            )
        px_ev = SettlementPriceEvidence.from_mark_price_record(verified_mark)
        funding_ev = FundingSettlementEventFactory.from_settled_record(
            verified_funding,
            price_evidence=px_ev,
        )
        return self.apply_or_adjust(
            event=funding_ev,
            position=position,
            accounting_recorded_time=accounting_recorded_time,
            calculation_mode=mode,
            context_id=context_id,
            max_price_age_seconds=max_price_age_seconds,
        )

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
