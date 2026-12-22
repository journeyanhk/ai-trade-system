"""统一时间规范：存储使用 UTC，展示、复盘与日内风控界线使用 Asia/Shanghai (UTC+8)。"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

UTC_TZ = timezone.utc
SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def utc_now() -> datetime:
    """返回带 UTC 时区的当前时间。"""
    return datetime.now(tz=UTC_TZ)


def ensure_utc(dt: datetime) -> datetime:
    """强制校验并转换为带 UTC 时区的 datetime，拒绝 naive datetime。"""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"禁止使用无时区 naive datetime: {dt!r}")
    return dt.astimezone(UTC_TZ)


def to_shanghai(dt: datetime) -> datetime:
    """将带时区时间转换为北京时间 (Asia/Shanghai)。"""
    return ensure_utc(dt).astimezone(SHANGHAI_TZ)


def shanghai_trading_day(dt: datetime) -> date:
    """根据北京时间 00:00 日界线返回所属交易日日期。"""
    return to_shanghai(dt).date()


def shanghai_day_bounds_utc(target_day: date) -> tuple[datetime, datetime]:
    """返回指定北京时间自然日 [00:00:00, 次日 00:00:00) 对应的 UTC 起止时间。"""
    start_local = datetime.combine(target_day, time(0, 0, 0), tzinfo=SHANGHAI_TZ)
    end_local = start_local + timedelta(days=1)
    return start_local.astimezone(UTC_TZ), end_local.astimezone(UTC_TZ)
