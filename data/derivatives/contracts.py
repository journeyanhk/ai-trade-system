"""PHASE 2.5-C & 2.5-D 永续合约 Mark/Index/Premium/Spread/Open Interest 契约与确定性指标计算。"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from core.types import PrecisionError, quantize_price, quantize_qty, to_decimal
from data.contracts import DataContractError, VALID_AVAILABILITY_BASES

VALID_OI_UNITS = {"BASE", "CONTRACTS", "QUOTE"}
VALID_REF_KINDS = {"MARK_PRICE", "INDEX_PRICE", "PREMIUM_INDEX"}


def _ensure_utc(v: Any, field_name: str) -> datetime:
    if not isinstance(v, datetime) or v.tzinfo is None or v.utcoffset() is None:
        raise DataContractError(f"时间字段 {field_name!r} 必须为带时区 UTC datetime: {v!r}")
    return v.astimezone(timezone.utc)


def _pos_price(v: Any, field_name: str) -> str:
    d = to_decimal(v, field_name=field_name)
    if not d.is_finite() or d <= Decimal("0"):
        raise DataContractError(f"价格字段 {field_name!r} 必须为有限正数: {v!r}")
    return str(quantize_price(d, field_name=field_name))


def _content_hash(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def compute_spread_metrics(bid_price: Any, ask_price: Any) -> dict[str, Decimal]:
    """确定性买卖价差指标（分母为 mid_price；比例与 bps 严格分离）。"""
    try:
        bid = to_decimal(bid_price, field_name="bid_price")
        ask = to_decimal(ask_price, field_name="ask_price")
    except PrecisionError as exc:
        raise DataContractError(str(exc)) from exc
    if not bid.is_finite() or not ask.is_finite():
        raise DataContractError("bid_price / ask_price 必须为有限数值")
    if bid <= Decimal("0") or ask < bid:
        raise DataContractError(f"非法报价关系: bid={bid}, ask={ask}")
    mid = (bid + ask) / Decimal("2")
    abs_spread = ask - bid
    rel_spread = abs_spread / mid
    spread_bps = rel_spread * Decimal("10000")
    return {
        "mid_price": mid,
        "absolute_spread": abs_spread,
        "relative_spread": rel_spread,
        "spread_bps": spread_bps,
    }


def compute_mark_index_basis(mark_price: Any, index_price: Any) -> dict[str, Decimal]:
    """本地计算的 Mark-Index Basis（不等于交易所官方 Premium Index）。"""
    try:
        mark = to_decimal(mark_price, field_name="mark_price")
        idx = to_decimal(index_price, field_name="index_price")
    except PrecisionError as exc:
        raise DataContractError(str(exc)) from exc
    if not mark.is_finite() or not idx.is_finite() or mark <= Decimal("0") or idx <= Decimal("0"):
        raise DataContractError(f"非法 mark/index 价格: mark={mark}, index={idx}")
    basis = (mark - idx) / idx
    return {
        "mark_index_basis": basis,
        "mark_index_basis_bps": basis * Decimal("10000"),
    }


class _BaseDerivativeRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    exchange: str
    market_type: str = "perp"
    symbol: str
    event_time: datetime
    available_time: datetime
    received_time: datetime
    source_publish_time: datetime | None = None
    availability_basis: str
    data_version: str = "v1"
    revision_id: str | None = None
    content_hash: str | None = None

    @field_validator("event_time", "available_time", "received_time", mode="before")
    @classmethod
    def _chk_utc(cls, v: Any, info) -> datetime:
        return _ensure_utc(v, info.field_name)

    @field_validator("source_publish_time", mode="before")
    @classmethod
    def _chk_pub_utc(cls, v: Any) -> datetime | None:
        return _ensure_utc(v, "source_publish_time") if v is not None else None

    @model_validator(mode="after")
    def _chk_base(self) -> "_BaseDerivativeRecord":
        if self.market_type != "perp":
            raise DataContractError(f"永续衍生品记录 market_type 必须为 'perp'，当前为 {self.market_type!r}")
        if self.availability_basis not in VALID_AVAILABILITY_BASES:
            raise DataContractError(f"非法的 availability_basis: {self.availability_basis!r}")
        if not self.symbol or not self.symbol.strip():
            raise DataContractError("symbol 不能为空")
        self.symbol = self.symbol.strip().upper()
        return self


class MarkPriceSnapshotRecord(_BaseDerivativeRecord):
    price_kind: str = "MARK_PRICE"
    mark_price: str

    @field_validator("mark_price", mode="before")
    @classmethod
    def _chk_mp(cls, v: Any) -> str:
        return _pos_price(v, "mark_price")

    @model_validator(mode="after")
    def _finalize(self) -> "MarkPriceSnapshotRecord":
        if self.price_kind != "MARK_PRICE":
            raise DataContractError("MarkPriceSnapshotRecord price_kind 必须为 MARK_PRICE")
        self.content_hash = _content_hash(self.model_dump(exclude={"received_time", "revision_id", "content_hash"}))
        self.revision_id = self.revision_id or self.content_hash[:16]
        return self


class IndexPriceSnapshotRecord(_BaseDerivativeRecord):
    price_kind: str = "INDEX_PRICE"
    index_price: str

    @field_validator("index_price", mode="before")
    @classmethod
    def _chk_ip(cls, v: Any) -> str:
        return _pos_price(v, "index_price")

    @model_validator(mode="after")
    def _finalize(self) -> "IndexPriceSnapshotRecord":
        if self.price_kind != "INDEX_PRICE":
            raise DataContractError("IndexPriceSnapshotRecord price_kind 必须为 INDEX_PRICE")
        self.content_hash = _content_hash(self.model_dump(exclude={"received_time", "revision_id", "content_hash"}))
        self.revision_id = self.revision_id or self.content_hash[:16]
        return self


class PremiumIndexRecord(_BaseDerivativeRecord):
    price_kind: str = "PREMIUM_INDEX"
    premium_index: str
    mark_price: str | None = None
    index_price: str | None = None

    @field_validator("premium_index", mode="before")
    @classmethod
    def _chk_pi(cls, v: Any) -> str:
        d = to_decimal(v, field_name="premium_index")
        if not d.is_finite():
            raise DataContractError("premium_index 必须为有限数值")
        return str(d)

    @field_validator("mark_price", "index_price", mode="before")
    @classmethod
    def _chk_opt_px(cls, v: Any, info) -> str | None:
        return _pos_price(v, info.field_name) if v is not None else None

    @model_validator(mode="after")
    def _finalize(self) -> "PremiumIndexRecord":
        self.content_hash = _content_hash(self.model_dump(exclude={"received_time", "revision_id", "content_hash"}))
        self.revision_id = self.revision_id or self.content_hash[:16]
        return self


class PriceReferenceBarRecord(_BaseDerivativeRecord):
    """Mark / Index / Premium 参考 K 线（严禁伪造交易成交量，严禁覆盖原生交易 OHLCV）。"""

    reference_kind: str  # MARK_PRICE | INDEX_PRICE | PREMIUM_INDEX
    timeframe: str
    open_time: datetime
    close_time: datetime
    open: str
    high: str
    low: str
    close: str
    is_final: bool

    @field_validator("open_time", "close_time", mode="before")
    @classmethod
    def _chk_oc(cls, v: Any, info) -> datetime:
        return _ensure_utc(v, info.field_name)

    @field_validator("open", "high", "low", "close", mode="before")
    @classmethod
    def _chk_vals(cls, v: Any, info) -> str:
        d = to_decimal(v, field_name=info.field_name)
        if not d.is_finite():
            raise DataContractError(f"{info.field_name} 必须为有限数值")
        return str(d)

    @model_validator(mode="after")
    def _chk_ref_bar(self) -> "PriceReferenceBarRecord":
        rk = self.reference_kind.strip().upper()
        if rk not in VALID_REF_KINDS:
            raise DataContractError(f"非法的 reference_kind: {self.reference_kind!r}")
        self.reference_kind = rk
        o, h, l, c = Decimal(self.open), Decimal(self.high), Decimal(self.low), Decimal(self.close)
        if rk in {"MARK_PRICE", "INDEX_PRICE"} and min(o, h, l, c) <= Decimal("0"):
            raise DataContractError(f"{rk} 参考价格必须全部大于 0")
        if h < max(o, c) or l > min(o, c) or h < l:
            raise DataContractError("参考 K 线高低关系非法")
        if self.close_time <= self.open_time:
            raise DataContractError("close_time 必须晚于 open_time")
        self.content_hash = _content_hash(self.model_dump(exclude={"received_time", "revision_id", "content_hash"}))
        self.revision_id = self.revision_id or self.content_hash[:16]
        return self


class OpenInterestRecord(_BaseDerivativeRecord):
    """Open Interest 状态记录（允许合法零 OI；拒绝负值/NaN/Inf/未知单位；缺失价值保留 None）。"""

    observed_time: datetime
    open_interest: str
    open_interest_unit: str  # BASE | CONTRACTS | QUOTE
    open_interest_value: str | None = None
    value_currency: str | None = None
    period: str | None = None  # None 表示当前快照；'5m'/'15m'/'1h'/... 表示历史区间观测
    source_field: str = "openInterest"

    @field_validator("observed_time", mode="before")
    @classmethod
    def _chk_obs(cls, v: Any) -> datetime:
        return _ensure_utc(v, "observed_time")

    @field_validator("open_interest", mode="before")
    @classmethod
    def _chk_oi(cls, v: Any) -> str:
        d = to_decimal(v, field_name="open_interest")
        if not d.is_finite() or d < Decimal("0"):
            raise DataContractError(f"open_interest 必须为有限非负数: {v!r}")
        return str(quantize_qty(d, field_name="open_interest"))

    @field_validator("open_interest_value", mode="before")
    @classmethod
    def _chk_oi_val(cls, v: Any) -> str | None:
        if v is None:
            return None
        d = to_decimal(v, field_name="open_interest_value")
        if not d.is_finite() or d < Decimal("0"):
            raise DataContractError(f"open_interest_value 必须为有限非负数: {v!r}")
        return str(d)

    @model_validator(mode="after")
    def _chk_unit(self) -> "OpenInterestRecord":
        unit = self.open_interest_unit.strip().upper()
        if unit not in VALID_OI_UNITS:
            raise DataContractError(f"非法的 open_interest_unit: {self.open_interest_unit!r}")
        self.open_interest_unit = unit
        if self.event_time > self.received_time:
            raise DataContractError("OpenInterest event_time 不得晚于 received_time")
        self.content_hash = _content_hash(self.model_dump(exclude={"received_time", "revision_id", "content_hash"}))
        self.revision_id = self.revision_id or self.content_hash[:16]
        return self
