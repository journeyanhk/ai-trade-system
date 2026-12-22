"""精确数值、比例校验与全链路追踪上下文规范。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any


MONEY_QUANT = Decimal("0.00000001")   # 8 位小数
PRICE_QUANT = Decimal("0.00000001")   # 8 位小数
QTY_QUANT = Decimal("0.00000001")     # 8 位小数
RATIO_QUANT = Decimal("0.000001")     # 6 位小数


class PrecisionError(ValueError):
    """数值或比例不符合精确度规范。"""


def to_decimal(value: Any, *, field_name: str = "value") -> Decimal:
    """严格转换为 Decimal，禁止 None/NaN/Inf 静默替换为 0。"""
    if value is None or isinstance(value, bool):
        raise PrecisionError(f"字段 '{field_name}' 缺失或类型非法（禁止静默替换为 0）: {value!r}")
    if isinstance(value, float):
        # 禁止直接将未格式化 float 混入账本，提示显式传字符串或 Decimal
        raise PrecisionError(f"字段 '{field_name}' 禁止直接使用 float ({value!r})，请使用 Decimal 或字符串")
    try:
        d = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise PrecisionError(f"字段 '{field_name}' 无法解析为 Decimal: {value!r}") from exc
    if not d.is_finite():
        raise PrecisionError(f"字段 '{field_name}' 必须为有限数值: {value!r}")
    return d


def quantize_money(value: Any, *, field_name: str = "amount") -> Decimal:
    return to_decimal(value, field_name=field_name).quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)


def quantize_price(value: Any, *, field_name: str = "price") -> Decimal:
    return to_decimal(value, field_name=field_name).quantize(PRICE_QUANT, rounding=ROUND_HALF_UP)


def quantize_qty(value: Any, *, field_name: str = "quantity") -> Decimal:
    return to_decimal(value, field_name=field_name).quantize(QTY_QUANT, rounding=ROUND_HALF_UP)


def validate_ratio(
    value: Any,
    *,
    field_name: str = "ratio",
    min_val: Decimal = Decimal("0"),
    max_val: Decimal = Decimal("1"),
    max_scale: int = 6,
) -> Decimal:
    """校验小数比例（如 0.25% = 0.0025），拒绝负数、超限、百分比混用及超精度值。"""
    raw = to_decimal(value, field_name=field_name)
    exponent = raw.as_tuple().exponent
    if isinstance(exponent, int) and -exponent > max_scale:
        raise PrecisionError(
            f"比例字段 '{field_name}'={raw} 小数位数超出最大精度 {max_scale} 位"
        )
    d = raw.quantize(RATIO_QUANT, rounding=ROUND_HALF_UP)
    if d < min_val or d > max_val:
        raise PrecisionError(
            f"比例字段 '{field_name}'={d} 超出允许范围 [{min_val}, {max_val}]（必须使用小数比例，如 0.0025 表示 0.25%）"
        )
    return d


def new_id(prefix: str = "") -> str:
    uid = uuid.uuid4().hex
    return f"{prefix}_{uid}" if prefix else uid


@dataclass(frozen=True)
class TraceContext:
    """全链路追踪上下文。"""

    trace_id: str = field(default_factory=lambda: new_id("trc"))
    correlation_id: str = field(default_factory=lambda: new_id("cor"))
    event_id: str = field(default_factory=lambda: new_id("evt"))
    account_id: str | None = None
    strategy_version_id: str | None = None
    config_version_id: str | None = None

    def to_dict(self) -> dict[str, str | None]:
        return {
            "trace_id": self.trace_id,
            "correlation_id": self.correlation_id,
            "event_id": self.event_id,
            "account_id": self.account_id,
            "strategy_version_id": self.strategy_version_id,
            "config_version_id": self.config_version_id,
        }
