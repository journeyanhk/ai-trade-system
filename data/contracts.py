"""PHASE 2.1 统一量化行情数据契约、整型版本解析、内容哈希与显式 Arrow Schema。"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from core.types import PrecisionError, new_id, quantize_money, quantize_price, quantize_qty, to_decimal

_VERSION_RE = re.compile(r"^[vV]?(\d+)$")

SCHEMA_VERSION = "2.1.0"

TIMEFRAME_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
    "8h": 28800,
    "1d": 86400,
}

VALID_MARKET_TYPES = {"spot", "perp"}
VALID_AVAILABILITY_BASES = {
    "OBSERVED_LIVE",
    "EXCHANGE_HISTORY_RECONSTRUCTED",
    "ESTIMATED_CONSERVATIVE_MODEL",
    "UNVERIFIED_FINAL_ONLY",
}
IMPLEMENTED_DATA_TYPES = {"ohlcv", "funding_rate", "spread", "mark_price", "index_price", "open_interest"}
KNOWN_DATA_TYPES = IMPLEMENTED_DATA_TYPES | {"order_book", "trades", "premium_index"}
VALID_RATE_KINDS = {"PREDICTED", "INDICATIVE", "SETTLED"}


class DataContractError(ValueError):
    """行情数据违反契约（空值、非 UTC、逻辑错误、版本非法或未来时间异常）。"""


class NotImplementedDataContractError(DataContractError):
    """未知或尚未实现专用契约的数据类型，禁止静默退回基础模型。"""


class DataConflictError(DataContractError):
    """相同业务事件与版本号但内容哈希冲突，禁止静默覆盖。"""


class MarketDataType(str, Enum):
    OHLCV = "ohlcv"
    FUNDING_RATE = "funding_rate"
    OPEN_INTEREST = "open_interest"
    MARK_PRICE = "mark_price"
    INDEX_PRICE = "index_price"
    SPREAD = "spread"
    ORDER_BOOK = "order_book"
    TRADES = "trades"


class AvailabilityBasis(str, Enum):
    OBSERVED_LIVE = "OBSERVED_LIVE"
    EXCHANGE_HISTORY_RECONSTRUCTED = "EXCHANGE_HISTORY_RECONSTRUCTED"
    ESTIMATED_CONSERVATIVE_MODEL = "ESTIMATED_CONSERVATIVE_MODEL"
    UNVERIFIED_FINAL_ONLY = "UNVERIFIED_FINAL_ONLY"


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


def compute_record_content_hash(payload: dict[str, Any], *, exclude_fields: set[str]) -> str:
    """基于业务与版本关键字段计算确定性 SHA-256（排除 received_time/revision_id/content_hash）。"""
    clean = {}
    for k, v in payload.items():
        if k in exclude_fields:
            continue
        if isinstance(v, datetime):
            clean[k] = v.astimezone(timezone.utc).isoformat()
        else:
            clean[k] = v
    raw = json.dumps(clean, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _finalize_derived_identity(record: BaseModel) -> None:
    """统一计算并验证 content_hash 与 revision_id，禁止外部传入与业务内容不一致的派生字段。"""
    exclude = {
        "received_time",
        "revision_id",
        "content_hash",
        "request_start_time",
        "request_end_time",
        "observed_time",
    }
    if (
        getattr(record, "availability_basis", None) == AvailabilityBasis.OBSERVED_LIVE.value
        and getattr(record, "available_time", None) == getattr(record, "received_time", None)
    ):
        exclude.add("available_time")
    expected_hash = compute_record_content_hash(
        record.model_dump(mode="python"),
        exclude_fields=exclude,
    )
    expected_rev = f"rev_{expected_hash[:12]}"
    cur_hash = getattr(record, "content_hash", None)
    cur_rev = getattr(record, "revision_id", None)
    if cur_hash is not None and cur_hash != expected_hash:
        raise DataContractError(
            f"外部传入 content_hash ({cur_hash}) 与规范化业务内容指纹 ({expected_hash}) 不一致"
        )
    if cur_rev is not None and cur_rev != expected_rev:
        raise DataContractError(
            f"外部传入 revision_id ({cur_rev}) 与规范化身份 ({expected_rev}) 不一致"
        )
    object.__setattr__(record, "content_hash", expected_hash)
    object.__setattr__(record, "revision_id", expected_rev)


class BaseMarketRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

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
    content_hash: str | None = None
    is_final: bool
    source_publish_time: datetime | None = None
    availability_basis: str = AvailabilityBasis.OBSERVED_LIVE.value
    latency_model_version: str | None = None
    request_start_time: datetime | None = None
    request_end_time: datetime | None = None
    source_field: str | None = None
    observed_time: datetime | None = None
    schema_version: str = SCHEMA_VERSION

    @field_validator("source", "exchange", "market_type", "symbol", "data_type", "timeframe", "data_version")
    @classmethod
    def check_non_empty_str(cls, v: str, info) -> str:
        if not isinstance(v, str) or not v.strip():
            raise DataContractError(f"契约字段 {info.field_name!r} 不能为空")
        return v.strip()

    @field_validator("market_type")
    @classmethod
    def check_market_type(cls, v: str) -> str:
        norm = v.strip().lower()
        if norm not in VALID_MARKET_TYPES:
            raise DataContractError(f"不支持的 market_type: {v!r}（仅允许 {sorted(VALID_MARKET_TYPES)}）")
        return norm

    @field_validator("timeframe")
    @classmethod
    def check_timeframe(cls, v: str, info) -> str:
        # 严禁将月线 '1M' 静默转为分钟线 '1m'
        if not isinstance(v, str) or not v.strip():
            raise DataContractError("timeframe 不能为空")
        raw = v.strip()
        if raw != raw.lower():
            raise DataContractError(
                f"timeframe 严格区分大小写，拒绝非标准写法: {v!r}（仅允许 {sorted(TIMEFRAME_SECONDS)}）"
            )
        dtype = str((info.data or {}).get("data_type", "")).strip().lower()
        if raw == "unknown" and dtype == "funding_rate":
            return raw
        if raw == "snapshot" and dtype in {"mark_price", "index_price", "open_interest"}:
            return raw
        if raw not in TIMEFRAME_SECONDS:
            raise DataContractError(f"不支持的 timeframe: {v!r}（仅允许 {sorted(TIMEFRAME_SECONDS)}）")
        return raw

    @field_validator("availability_basis")
    @classmethod
    def check_basis(cls, v: str) -> str:
        norm = v.strip().upper()
        if norm not in VALID_AVAILABILITY_BASES:
            raise DataContractError(f"非法的 availability_basis: {v!r}")
        return norm

    @field_validator("event_time", "available_time", "received_time", mode="before")
    @classmethod
    def check_utc_dt(cls, v: Any, info) -> datetime:
        return _ensure_utc_dt(v, info.field_name)

    @field_validator("source_publish_time", "request_start_time", "request_end_time", "observed_time", mode="before")
    @classmethod
    def check_opt_utc_dt(cls, v: Any, info) -> datetime | None:
        return _ensure_utc_dt(v, info.field_name) if v is not None else None

    @model_validator(mode="after")
    def populate_base_metadata(self) -> "BaseMarketRecord":
        parsed_num = parse_data_version_num(self.data_version)
        if self.data_version_num is not None and self.data_version_num != parsed_num:
            raise DataContractError(
                f"data_version={self.data_version!r} 与 data_version_num={self.data_version_num} 不一致"
            )
        self.data_version_num = parsed_num
        # 事前预测/指示性资金费率 (PREDICTED / INDICATIVE) 的观测/接收时间可早于目标结算时间 event_time
        is_pre_settle_funding = (
            self.data_type == "funding_rate"
            and str(getattr(self, "rate_kind", "")).upper() in {"PREDICTED", "INDICATIVE"}
        )
        if not is_pre_settle_funding and self.received_time < self.event_time:
            raise DataContractError("received_time 不得早于 event_time")
        if (
            self.availability_basis == AvailabilityBasis.ESTIMATED_CONSERVATIVE_MODEL.value
            and not self.latency_model_version
        ):
            raise DataContractError("ESTIMATED_CONSERVATIVE_MODEL 必须提供 latency_model_version")
        return self


class OHLCVRecord(BaseMarketRecord):
    open_time: datetime
    close_time: datetime
    open: str
    high: str
    low: str
    close: str
    volume: str
    quote_volume: str | None = None
    trade_count: int | None = None

    @field_validator("open_time", "close_time", mode="before")
    @classmethod
    def check_oc_utc(cls, v: Any, info) -> datetime:
        return _ensure_utc_dt(v, info.field_name)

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

    @field_validator("trade_count")
    @classmethod
    def check_trade_count(cls, v: int | None) -> int | None:
        if v is not None and v < 0:
            raise DataContractError(f"trade_count 不能为负数: {v}")
        return v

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
        if self.quote_volume is not None and Decimal(self.quote_volume) < Decimal("0"):
            raise DataContractError(f"quote_volume 不能为负数: {self.quote_volume}")

        # 周期对齐与 [open_time, close_time) 半开区间约定
        tf_sec = TIMEFRAME_SECONDS[self.timeframe]
        if self.event_time != self.open_time:
            raise DataContractError(
                f"OHLCV event_time ({self.event_time}) 必须等于 open_time ({self.open_time})"
            )
        if self.open_time.microsecond != 0 or int(self.open_time.timestamp()) % tf_sec != 0:
            raise DataContractError(
                f"open_time ({self.open_time}) 未按周期 {self.timeframe} ({tf_sec}s) 精确对齐（禁止亚秒偏移）"
            )
        expected_close = self.open_time + timedelta(seconds=tf_sec)
        if self.close_time != expected_close:
            raise DataContractError(
                f"close_time ({self.close_time}) 必须等于 open_time + {tf_sec}s ({expected_close})"
            )

        if self.is_final and self.available_time < self.close_time:
            raise DataContractError(
                f"未来数据风险：已完成 K 线 available_time ({self.available_time}) 不得早于 close_time ({self.close_time})"
            )
        if not self.is_final and self.available_time < self.open_time:
            raise DataContractError("未完成 K 线 available_time 不得早于 open_time")

        _finalize_derived_identity(self)
        return self


class FundingRateRecord(BaseMarketRecord):
    funding_rate: str
    rate_kind: str  # PREDICTED | INDICATIVE | SETTLED (禁止默认)
    next_funding_time: datetime | None = None
    funding_interval_hours: int | None = None
    funding_interval_status: str | None = None  # CONFIRMED | ESTIMATED | UNKNOWN
    interval_evidence_id: str | None = None
    interval_evidence_type: str | None = None
    interval_source: str | None = None
    interval_verified_at: datetime | None = None
    schedule_version_id: str | None = None
    interval_inference_method: str | None = None

    @field_validator("funding_rate", mode="before")
    @classmethod
    def check_rate(cls, v: Any) -> str:
        return str(to_decimal(v, field_name="funding_rate"))

    @field_validator("rate_kind")
    @classmethod
    def check_kind(cls, v: str) -> str:
        if not isinstance(v, str) or not v.strip():
            raise DataContractError("FundingRate 必须显式提供 rate_kind (PREDICTED | INDICATIVE | SETTLED)")
        norm = v.strip().upper()
        if norm not in VALID_RATE_KINDS:
            raise DataContractError(f"rate_kind 必须为 {sorted(VALID_RATE_KINDS)} 之一，当前为 {v!r}")
        return norm

    @field_validator("next_funding_time", "interval_verified_at", mode="before")
    @classmethod
    def check_nft_utc(cls, v: Any, info) -> datetime | None:
        return _ensure_utc_dt(v, info.field_name) if v is not None else None

    @field_validator("funding_interval_hours")
    @classmethod
    def check_interval_hours(cls, v: int | None) -> int | None:
        if v is not None and (v <= 0 or v > 24):
            raise DataContractError(f"funding_interval_hours 必须在 1..24 之间: {v}")
        return v

    @model_validator(mode="after")
    def validate_funding_logic(self) -> "FundingRateRecord":
        if self.market_type != "perp":
            raise DataContractError("FundingRateRecord 仅适用于 perp 永续合约市场")
        if self.rate_kind == "SETTLED" and self.available_time < self.event_time:
            raise DataContractError("SETTLED 资金费率不得早于结算时间 event_time 对外可用")
        # R3-P1-02 / R2-P0-01: 严禁仅根据 timeframe 隐式生成 CONFIRMED；缺省一律保守标为 UNKNOWN
        if self.funding_interval_status is None:
            self.funding_interval_status = "UNKNOWN"
        else:
            norm_st = self.funding_interval_status.strip().upper()
            if norm_st not in {"CONFIRMED", "ESTIMATED", "UNKNOWN"}:
                raise DataContractError(f"非法的 funding_interval_status: {self.funding_interval_status!r}")
            self.funding_interval_status = norm_st
        if self.timeframe == "unknown" and self.funding_interval_status != "UNKNOWN":
            raise DataContractError("timeframe='unknown' 时 funding_interval_status 必须为 UNKNOWN")
        if self.funding_interval_status == "UNKNOWN" and self.funding_interval_hours is not None:
            raise DataContractError("未知周期不得保留非空 funding_interval_hours")
        if self.funding_interval_status == "CONFIRMED":
            if self.funding_interval_hours is None:
                raise DataContractError("CONFIRMED 周期必须显式提供 funding_interval_hours")
            # R2-P0-01: CONFIRMED 必须绑定正式可追溯证据（不允许无证据 CONFIRMED）
            if self.interval_evidence_type != "EXCHANGE_OFFICIAL_SCHEDULE":
                raise DataContractError("R2-P0-01: CONFIRMED 必须具备 interval_evidence_type='EXCHANGE_OFFICIAL_SCHEDULE'")
            if not self.interval_evidence_id or not self.interval_source or not self.schedule_version_id or self.interval_verified_at is None:
                raise DataContractError(
                    "R2-P0-01: CONFIRMED 必须完整提供 interval_evidence_id、interval_source、schedule_version_id 与 interval_verified_at"
                )
        if self.funding_interval_status == "ESTIMATED":
            if self.funding_interval_hours is None:
                raise DataContractError("R2-P0-01: ESTIMATED 必须显式提供 funding_interval_hours")
            if not self.interval_inference_method:
                raise DataContractError("R2-P0-01: ESTIMATED 必须提供 interval_inference_method")
        if self.timeframe != "unknown" and self.funding_interval_hours is not None:
            expected_tf = f"{self.funding_interval_hours}h"
            if self.timeframe != expected_tf:
                raise DataContractError(
                    f"timeframe ({self.timeframe}) 与 funding_interval_hours ({self.funding_interval_hours}) 冲突"
                )
        _finalize_derived_identity(self)
        return self


class SpreadSnapshotRecord(BaseMarketRecord):
    bid_price: str
    ask_price: str
    spread: str | None = None

    @field_validator("bid_price", "ask_price", mode="before")
    @classmethod
    def check_px(cls, v: Any, info) -> str:
        return _dec_str(v, info.field_name, quantize_price)

    @field_validator("spread", mode="before")
    @classmethod
    def check_spread_str(cls, v: Any) -> str | None:
        return _dec_str(v, "spread", quantize_price) if v is not None else None

    @model_validator(mode="after")
    def validate_spread(self) -> "SpreadSnapshotRecord":
        bid = Decimal(self.bid_price)
        ask = Decimal(self.ask_price)
        if bid <= Decimal("0") or ask < bid:
            raise DataContractError(f"买卖价差非法: bid={bid}, ask={ask}")
        expected_spread = str(quantize_price(ask - bid, field_name="spread"))
        if self.spread is not None and self.spread != expected_spread:
            raise DataContractError(
                f"spread ({self.spread}) 与 ask - bid ({expected_spread}) 不一致"
            )
        self.spread = expected_spread
        _finalize_derived_identity(self)
        return self


class MarkPriceRecord(BaseMarketRecord):
    mark_price: str
    open: str | None = None
    high: str | None = None
    low: str | None = None
    close: str | None = None
    open_time: datetime | None = None
    close_time: datetime | None = None

    @field_validator("mark_price", "open", "high", "low", "close", mode="before")
    @classmethod
    def check_mark_px(cls, v: Any, info) -> str | None:
        if v is None:
            return None
        d = to_decimal(v, field_name=info.field_name)
        if not d.is_finite() or d <= Decimal("0"):
            raise DataContractError(f"{info.field_name} 必须为有限正数: {v!r}")
        return _dec_str(d, info.field_name, quantize_price)

    @field_validator("open_time", "close_time", mode="before")
    @classmethod
    def check_ref_oc(cls, v: Any, info) -> datetime | None:
        return _ensure_utc_dt(v, info.field_name) if v is not None else None

    @model_validator(mode="after")
    def validate_mark(self) -> "MarkPriceRecord":
        if self.market_type != "perp":
            raise DataContractError("MarkPriceRecord 仅适用于 perp 市场")
        if self.timeframe != "snapshot":
            if None in (self.open, self.high, self.low, self.close, self.open_time, self.close_time):
                raise DataContractError("R2-P0-04: MarkPrice 参考 K 线必须提供完整 open/high/low/close/open_time/close_time")
            o, h, l, c = Decimal(self.open), Decimal(self.high), Decimal(self.low), Decimal(self.close)
            if h < max(o, c) or l > min(o, c) or h < l:
                raise DataContractError("MarkPrice 参考 K 线高低关系非法")
            tf_sec = TIMEFRAME_SECONDS[self.timeframe]
            if self.event_time != self.open_time or self.close_time != self.open_time + timedelta(seconds=tf_sec):
                raise DataContractError("MarkPrice 参考 K 线 UTC 半开边界非法")
            open_epoch_us = int(self.open_time.timestamp() * 1_000_000)
            if open_epoch_us % (tf_sec * 1_000_000) != 0:
                raise DataContractError(
                    f"R3-P0-04: MarkPrice 参考 K 线 open_time ({self.open_time.isoformat()}) 未对齐 UTC 标准 {self.timeframe} 桶"
                )
            if Decimal(self.mark_price) != c:
                raise DataContractError("R3-P0-04: MarkPrice 参考 K 线 mark_price 必须等于 close")
            if self.is_final and self.available_time < self.close_time:
                raise DataContractError("已完成 MarkPrice 参考 K 线 available_time 不得早于 close_time")
        _finalize_derived_identity(self)
        return self


class IndexPriceRecord(BaseMarketRecord):
    index_price: str
    open: str | None = None
    high: str | None = None
    low: str | None = None
    close: str | None = None
    open_time: datetime | None = None
    close_time: datetime | None = None

    @field_validator("index_price", "open", "high", "low", "close", mode="before")
    @classmethod
    def check_index_px(cls, v: Any, info) -> str | None:
        if v is None:
            return None
        d = to_decimal(v, field_name=info.field_name)
        if not d.is_finite() or d <= Decimal("0"):
            raise DataContractError(f"{info.field_name} 必须为有限正数: {v!r}")
        return _dec_str(d, info.field_name, quantize_price)

    @field_validator("open_time", "close_time", mode="before")
    @classmethod
    def check_ref_oc(cls, v: Any, info) -> datetime | None:
        return _ensure_utc_dt(v, info.field_name) if v is not None else None

    @model_validator(mode="after")
    def validate_index(self) -> "IndexPriceRecord":
        if self.market_type != "perp":
            raise DataContractError("IndexPriceRecord 仅适用于 perp 市场")
        if self.timeframe != "snapshot":
            if None in (self.open, self.high, self.low, self.close, self.open_time, self.close_time):
                raise DataContractError("R2-P0-04: IndexPrice 参考 K 线必须提供完整 open/high/low/close/open_time/close_time")
            o, h, l, c = Decimal(self.open), Decimal(self.high), Decimal(self.low), Decimal(self.close)
            if h < max(o, c) or l > min(o, c) or h < l:
                raise DataContractError("IndexPrice 参考 K 线高低关系非法")
            tf_sec = TIMEFRAME_SECONDS[self.timeframe]
            if self.event_time != self.open_time or self.close_time != self.open_time + timedelta(seconds=tf_sec):
                raise DataContractError("IndexPrice 参考 K 线 UTC 半开边界非法")
            open_epoch_us = int(self.open_time.timestamp() * 1_000_000)
            if open_epoch_us % (tf_sec * 1_000_000) != 0:
                raise DataContractError(
                    f"R3-P0-04: IndexPrice 参考 K 线 open_time ({self.open_time.isoformat()}) 未对齐 UTC 标准 {self.timeframe} 桶"
                )
            if Decimal(self.index_price) != c:
                raise DataContractError("R3-P0-04: IndexPrice 参考 K 线 index_price 必须等于 close")
            if self.is_final and self.available_time < self.close_time:
                raise DataContractError("已完成 IndexPrice 参考 K 线 available_time 不得早于 close_time")
        _finalize_derived_identity(self)
        return self


class OpenInterestMarketRecord(BaseMarketRecord):
    open_interest: str
    open_interest_unit: str
    open_interest_value: str | None = None
    value_currency: str | None = None
    period: str | None = None

    @field_validator("open_interest", mode="before")
    @classmethod
    def check_oi(cls, v: Any) -> str:
        d = to_decimal(v, field_name="open_interest")
        if not d.is_finite() or d < Decimal("0"):
            raise DataContractError(f"open_interest 必须为有限非负数: {v!r}")
        return _dec_str(d, "open_interest", quantize_qty)

    @field_validator("open_interest_value", mode="before")
    @classmethod
    def check_oi_val(cls, v: Any) -> str | None:
        if v is None:
            return None
        d = to_decimal(v, field_name="open_interest_value")
        if not d.is_finite() or d < Decimal("0"):
            raise DataContractError(f"open_interest_value 必须为有限非负数: {v!r}")
        return str(d)

    @model_validator(mode="after")
    def validate_oi(self) -> "OpenInterestMarketRecord":
        if self.market_type != "perp":
            raise DataContractError("OpenInterestMarketRecord 仅适用于 perp 市场")
        unit = self.open_interest_unit.strip().upper()
        if unit not in {"BASE", "CONTRACTS", "QUOTE"}:
            raise DataContractError(f"非法的 open_interest_unit: {self.open_interest_unit!r}")
        self.open_interest_unit = unit
        if self.event_time > self.received_time:
            raise DataContractError("OpenInterest event_time 不得晚于 received_time")
        if self.open_interest_value is not None and not self.value_currency:
            raise DataContractError("R2-P1-03: 提供 open_interest_value 时必须明确 value_currency")
        if self.period is not None and self.timeframe != self.period:
            raise DataContractError(f"R2-P1-03: OI period ({self.period}) 与 timeframe ({self.timeframe}) 不一致")
        _finalize_derived_identity(self)
        return self


_UTC_TS = pa.timestamp("us", tz="UTC")

_BASE_ARROW_FIELDS = [
    pa.field("source", pa.string(), nullable=False),
    pa.field("exchange", pa.string(), nullable=False),
    pa.field("market_type", pa.string(), nullable=False),
    pa.field("symbol", pa.string(), nullable=False),
    pa.field("data_type", pa.string(), nullable=False),
    pa.field("timeframe", pa.string(), nullable=False),
    pa.field("event_time", _UTC_TS, nullable=False),
    pa.field("available_time", _UTC_TS, nullable=False),
    pa.field("received_time", _UTC_TS, nullable=False),
    pa.field("data_version", pa.string(), nullable=False),
    pa.field("data_version_num", pa.int64(), nullable=False),
    pa.field("revision_id", pa.string(), nullable=False),
    pa.field("content_hash", pa.string(), nullable=False),
    pa.field("is_final", pa.bool_(), nullable=False),
    pa.field("source_publish_time", _UTC_TS, nullable=True),
    pa.field("availability_basis", pa.string(), nullable=False),
    pa.field("latency_model_version", pa.string(), nullable=True),
    pa.field("request_start_time", _UTC_TS, nullable=True),
    pa.field("request_end_time", _UTC_TS, nullable=True),
    pa.field("source_field", pa.string(), nullable=True),
    pa.field("observed_time", _UTC_TS, nullable=True),
    pa.field("schema_version", pa.string(), nullable=False),
]

ARROW_SCHEMAS: dict[str, pa.Schema] = {
    "ohlcv": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("open_time", _UTC_TS, nullable=False),
            pa.field("close_time", _UTC_TS, nullable=False),
            pa.field("open", pa.string(), nullable=False),
            pa.field("high", pa.string(), nullable=False),
            pa.field("low", pa.string(), nullable=False),
            pa.field("close", pa.string(), nullable=False),
            pa.field("volume", pa.string(), nullable=False),
            pa.field("quote_volume", pa.string(), nullable=True),
            pa.field("trade_count", pa.int64(), nullable=True),
        ]
    ),
    "funding_rate": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("funding_rate", pa.string(), nullable=False),
            pa.field("rate_kind", pa.string(), nullable=False),
            pa.field("next_funding_time", _UTC_TS, nullable=True),
            pa.field("funding_interval_hours", pa.int64(), nullable=True),
            pa.field("funding_interval_status", pa.string(), nullable=False),
            pa.field("interval_evidence_id", pa.string(), nullable=True),
            pa.field("interval_evidence_type", pa.string(), nullable=True),
            pa.field("interval_source", pa.string(), nullable=True),
            pa.field("interval_verified_at", _UTC_TS, nullable=True),
            pa.field("schedule_version_id", pa.string(), nullable=True),
            pa.field("interval_inference_method", pa.string(), nullable=True),
        ]
    ),
    "spread": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("bid_price", pa.string(), nullable=False),
            pa.field("ask_price", pa.string(), nullable=False),
            pa.field("spread", pa.string(), nullable=False),
        ]
    ),
    "mark_price": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("mark_price", pa.string(), nullable=False),
            pa.field("open", pa.string(), nullable=True),
            pa.field("high", pa.string(), nullable=True),
            pa.field("low", pa.string(), nullable=True),
            pa.field("close", pa.string(), nullable=True),
            pa.field("open_time", _UTC_TS, nullable=True),
            pa.field("close_time", _UTC_TS, nullable=True),
        ]
    ),
    "index_price": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("index_price", pa.string(), nullable=False),
            pa.field("open", pa.string(), nullable=True),
            pa.field("high", pa.string(), nullable=True),
            pa.field("low", pa.string(), nullable=True),
            pa.field("close", pa.string(), nullable=True),
            pa.field("open_time", _UTC_TS, nullable=True),
            pa.field("close_time", _UTC_TS, nullable=True),
        ]
    ),
    "open_interest": pa.schema(
        _BASE_ARROW_FIELDS
        + [
            pa.field("open_interest", pa.string(), nullable=False),
            pa.field("open_interest_unit", pa.string(), nullable=False),
            pa.field("open_interest_value", pa.string(), nullable=True),
            pa.field("value_currency", pa.string(), nullable=True),
            pa.field("period", pa.string(), nullable=True),
        ]
    ),
}


def validate_market_row(data_type: str, row: dict[str, Any]) -> dict[str, Any]:
    """正式行情记录强制契约校验；未知或未实现类型明确拒绝，绝不静默退回基础模型。"""
    dtype = data_type.strip().lower()
    if dtype not in IMPLEMENTED_DATA_TYPES:
        raise NotImplementedDataContractError(
            f"数据类型 {data_type!r} 未知或尚未实现专用契约，禁止正式写入"
        )
    try:
        if dtype == MarketDataType.OHLCV.value:
            return OHLCVRecord(**row).model_dump(mode="python")
        if dtype == MarketDataType.FUNDING_RATE.value:
            return FundingRateRecord(**row).model_dump(mode="python")
        if dtype == MarketDataType.MARK_PRICE.value:
            return MarkPriceRecord(**row).model_dump(mode="python")
        if dtype == MarketDataType.INDEX_PRICE.value:
            return IndexPriceRecord(**row).model_dump(mode="python")
        if dtype == MarketDataType.OPEN_INTEREST.value:
            return OpenInterestMarketRecord(**row).model_dump(mode="python")
        return SpreadSnapshotRecord(**row).model_dump(mode="python")
    except ValidationError as exc:
        raise DataContractError(f"行情数据契约校验失败: {exc}") from exc


def to_arrow_table(data_type: str, rows: list[dict[str, Any]]) -> pa.Table:
    """使用显式 PyArrow Schema 构造 Table，确保空字段类型与跨文件读一致性。"""
    dtype = data_type.strip().lower()
    schema = ARROW_SCHEMAS.get(dtype)
    if schema is None:
        raise NotImplementedDataContractError(f"未定义数据类型 {data_type!r} 的显式 Arrow Schema")
    return pa.Table.from_pylist(rows, schema=schema)


def compute_business_signature(data_type: str, rec: dict[str, Any]) -> tuple[Any, ...]:
    """统一生成业务签名（排除版本号与请求观察元数据），避免多模块偏差。"""
    dtype = data_type.strip().lower()
    if dtype == "ohlcv":
        return (
            rec["open"],
            rec["high"],
            rec["low"],
            rec["close"],
            rec["volume"],
            rec.get("quote_volume"),
            rec.get("trade_count"),
            rec["is_final"],
        )
    if dtype == "funding_rate":
        nft = rec.get("next_funding_time")
        nft_iso = (
            nft.astimezone(timezone.utc).isoformat()
            if isinstance(nft, datetime)
            else (str(nft) if nft is not None else None)
        )
        return (
            rec["funding_rate"],
            rec["rate_kind"],
            rec["is_final"],
            nft_iso,
            rec.get("funding_interval_hours"),
            rec.get("funding_interval_status"),
            rec.get("timeframe"),
        )
    if dtype == "spread":
        return (rec["bid_price"], rec["ask_price"], rec["is_final"])
    if dtype == "mark_price":
        return (rec["mark_price"], rec.get("open"), rec.get("high"), rec.get("low"), rec.get("close"), rec["is_final"])
    if dtype == "index_price":
        return (rec["index_price"], rec.get("open"), rec.get("high"), rec.get("low"), rec.get("close"), rec["is_final"])
    if dtype == "open_interest":
        return (rec["open_interest"], rec["open_interest_unit"], rec.get("open_interest_value"), rec.get("value_currency"), rec.get("period"), rec["is_final"])
    return (rec["content_hash"],)


def is_legacy_funding_signature(sig: tuple[Any, ...] | list[Any]) -> bool:
    """R2-P0-02: 识别 336faa5 旧版 3 字段 Funding 业务签名。"""
    return len(sig) == 3


def funding_signatures_equivalent(old_sig: tuple[Any, ...] | list[Any], new_sig: tuple[Any, ...] | list[Any]) -> bool:
    """R2-P0-02: 兼容旧版 3 字段与新版 7 字段 Funding 业务签名比较（避免升级后误报冲突）。"""
    if len(old_sig) == len(new_sig):
        return tuple(old_sig) == tuple(new_sig)
    if len(old_sig) == 3 and len(new_sig) >= 3:
        return tuple(old_sig[:3]) == tuple(new_sig[:3])
    if len(new_sig) == 3 and len(old_sig) >= 3:
        return tuple(old_sig[:3]) == tuple(new_sig[:3])
    return False


def compute_business_hash(data_type: str, rec: dict[str, Any]) -> str:
    """基于统一业务签名计算确定性 SHA-256（用于 TD-P2-04 原始观察身份校验）。"""
    sig = compute_business_signature(data_type, rec)
    raw = json.dumps(list(sig), separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()
