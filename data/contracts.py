"""PHASE 2.1 统一量化行情数据契约、整型版本解析与严格时间/精度校验。"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from core.types import PrecisionError, quantize_money, quantize_price, quantize_qty, to_decimal

_VERSION_RE = re.compile(r"^[vV]?(\d+)$")


class DataContractError(ValueError):
    """行情数据违反契约（空值、非 UTC、逻辑错误、版本非法或未来时间异常）。"""


class MarketDataType(str, Enum):
    OHLCV = "ohlcv"
    FUNDING_RATE = "funding_rate"
    OPEN_INTEREST = "open_interest"
    MARK_PRICE = "mark_price"
    SPREAD = "spread"
    ORDER_BOOK = "order_book"
    TRADES = "trades"


class MarketType(str, Enum):
    SPOT = "spot"
    PERP = "perp"


def parse_data_version_num(version: str | int) -> int:
    """将 'v1'/'v2'/'v10' 或整数解析为确定性可比整数，解决字符串 'v10' < 'v2' 错序问题。"""
    if isinstance(version, bool) or version is None:
        raise DataContractError(f"非法的 data_version: {version!r}")
    if isinstance(version, int):
        if version <= 0:
            raise DataContractError(f"data_version 必须为正整数: {version}")
        return version
    s = str(version).strip()
    m = _VERSION_RE.match(s)
    if not m:
        raise DataContractError(f"data_version 格式非法（应为 'v1'/'v2'/'v10' 或正整数）: {version!r}")
    num = int(m.group(1))
    if num <= 0:
        raise DataContractError(f"data_version 版本号必须 >= 1: {version!r}")
    return num


def _ensure_utc_dt(v: Any, field_name: str) -> datetime:
    if not isinstance(v, datetime):
        raise DataContractError(f"时间字段 {field_name!r} 必须为 datetime，当前为 {type(v).__name__}")
    if v.tzinfo is None or v.utcoffset() is None:
        raise DataContractError(f"时间字段 {field_name!r} 必须带时区（禁止 naive datetime）: {v!r}")
    return v.astimezone(timezone.utc)


def _dec_str(v: Any, field_name: str, quant_fn) -> str:
    try:
        return str(quant_fn(v, field_name=field_name))
    except PrecisionError as exc:
        raise DataContractError(str(exc)) from exc


class BaseMarketRecord(BaseModel):
    model_config = ConfigDict(extra="allow")

    source: str
    exchange: str
    market_type: str
    symbol: str
    data_type: str
    timeframe: str
    event_time: datetime
    available_time: datetime
    received_time: datetime
    data_version: str
    data_version_num: int | None = None
    revision_id: str | None = None
    is_final: bool = True

    @field_validator("source", "exchange", "market_type", "symbol", "data_type", "timeframe", "data_version")
    @classmethod
    def check_non_empty_str(cls, v: str, info) -> str:
        if not isinstance(v, str) or not v.strip():
            raise DataContractError(f"契约字段 {info.field_name!r} 不能为空")
        return v.strip()

    @field_validator("event_time", "available_time", "received_time", mode="before")
    @classmethod
    def check_utc_dt(cls, v: Any, info) -> datetime:
        return _ensure_utc_dt(v, info.field_name)

    @model_validator(mode="after")
    def populate_and_validate_base(self) -> "BaseMarketRecord":
        parsed_num = parse_data_version_num(self.data_version)
        if self.data_version_num is not None and self.data_version_num != parsed_num:
            raise DataContractError(
                f"data_version={self.data_version!r} 与 data_version_num={self.data_version_num} 不一致"
            )
        self.data_version_num = parsed_num
        if self.received_time < self.event_time:
            raise DataContractError("received_time 不得早于 event_time")
        return self


class OHLCVRecord(BaseMarketRecord):
    open_time: datetime | None = None
    close_time: datetime
    open: str
    high: str
    low: str
    close: str
    volume: str
    quote_volume: str | None = None
    trade_count: int | None = None

    @field_validator("close_time", mode="before")
    @classmethod
    def check_close_utc(cls, v: Any) -> datetime:
        return _ensure_utc_dt(v, "close_time")

    @field_validator("open_time", mode="before")
    @classmethod
    def check_open_utc(cls, v: Any) -> datetime | None:
        return _ensure_utc_dt(v, "open_time") if v is not None else None

    @field_validator("open", "high", "low", "close", mode="before")
    @classmethod
    def check_prices(cls, v: Any, info) -> str:
        return _dec_str(v, info.field_name, quantize_price)

    @field_validator("volume", mode="before")
    @classmethod
    def check_vol(cls, v: Any) -> str:
        return _dec_str(v, "volume", quantize_qty)

    @field_validator("quote_volume", mode="before")
    @classmethod
    def check_qvol(cls, v: Any) -> str | None:
        return _dec_str(v, "quote_volume", quantize_money) if v is not None else None

    @model_validator(mode="after")
    def validate_ohlcv_logic(self) -> "OHLCVRecord":
        o = Decimal(self.open)
        h = Decimal(self.high)
        l = Decimal(self.low)
        c = Decimal(self.close)
        vol = Decimal(self.volume)
        if min(o, h, l, c) <= Decimal("0"):
            raise DataContractError("OHLC 价格必须全部大于 0")
        if h < max(o, c) or l > min(o, c) or h < l:
            raise DataContractError(f"OHLC 价格高低关系非法: O={o}, H={h}, L={l}, C={c}")
        if vol < Decimal("0"):
            raise DataContractError(f"成交量不能为负数: {vol}")
        if self.open_time is not None and self.close_time < self.open_time:
            raise DataContractError("close_time 不得早于 open_time")
        if self.available_time < self.close_time:
            raise DataContractError(
                f"未来数据风险：available_time ({self.available_time}) 不得早于 close_time ({self.close_time})"
            )
        return self


class FundingRateRecord(BaseMarketRecord):
    funding_rate: str
    rate_kind: str = Field(default="SETTLED")  # PREDICTED | SETTLED
    next_funding_time: datetime | None = None

    @field_validator("funding_rate", mode="before")
    @classmethod
    def check_rate(cls, v: Any) -> str:
        return str(to_decimal(v, field_name="funding_rate"))

    @field_validator("rate_kind")
    @classmethod
    def check_kind(cls, v: str) -> str:
        norm = v.strip().upper()
        if norm not in {"PREDICTED", "SETTLED"}:
            raise DataContractError(f"rate_kind 必须为 PREDICTED 或 SETTLED，当前为 {v!r}")
        return norm


class SpreadSnapshotRecord(BaseMarketRecord):
    bid_price: str
    ask_price: str
    spread: str | None = None

    @field_validator("bid_price", "ask_price", mode="before")
    @classmethod
    def check_px(cls, v: Any, info) -> str:
        return _dec_str(v, info.field_name, quantize_price)

    @model_validator(mode="after")
    def validate_spread(self) -> "SpreadSnapshotRecord":
        bid = Decimal(self.bid_price)
        ask = Decimal(self.ask_price)
        if bid <= Decimal("0") or ask < bid:
            raise DataContractError(f"买卖价差非法: bid={bid}, ask={ask}")
        if self.spread is None:
            self.spread = str(quantize_price(ask - bid, field_name="spread"))
        return self


def validate_market_row(data_type: str, row: dict[str, Any]) -> dict[str, Any]:
    """按数据类型校验并规范化单条行情记录，返回含整型 data_version_num 的字典。"""
    dtype = data_type.strip().lower()
    if dtype == MarketDataType.OHLCV.value:
        return OHLCVRecord(**row).model_dump(mode="python")
    if dtype == MarketDataType.FUNDING_RATE.value:
        return FundingRateRecord(**row).model_dump(mode="python")
    if dtype == MarketDataType.SPREAD.value:
        return SpreadSnapshotRecord(**row).model_dump(mode="python")
    return BaseMarketRecord(**row).model_dump(mode="python")
