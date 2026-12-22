"""PHASE 2.2 Binance 公开市场数据适配器（Spot + USDT-M Perp，严格时间/完成/风控校验）。"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import urlparse, urlunparse

import httpx

from core.security import SecurityViolationError
from core.time_utils import utc_now
from data.collectors.base import ExchangeAdapter, ExchangeAdapterError, ExchangeRateLimitError
from data.contracts import (
    AvailabilityBasis,
    DataContractError,
    TIMEFRAME_SECONDS,
    validate_market_row,
)

SPOT_BASE_URL = "https://api.binance.com"
PERP_BASE_URL = "https://fapi.binance.com"

_RESERVED_EXCHANGES = {"okx", "bybit", "hyperliquid"}


def _sanitize_url(url: str | None) -> str | None:
    if not url:
        return None
    parsed = urlparse(url)
    if parsed.password or parsed.username:
        host_port = parsed.hostname or ""
        if parsed.port:
            host_port = f"{host_port}:{parsed.port}"
        return urlunparse(parsed._replace(netloc=f"***:***@{host_port}"))
    return url


def _ms_to_utc(ms: int | str) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc)


def _utc_to_ms(dt: datetime, name: str = "time") -> int:
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise DataContractError(f"请求时间参数 {name!r} 必须为带时区 datetime: {dt!r}")
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def _parse_positive_decimal(val: Any) -> Decimal | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        d = Decimal(str(val).strip())
        return d if d > Decimal("0") else None
    except (InvalidOperation, ValueError):
        return None


class BinancePublicAdapter(ExchangeAdapter):
    """Binance 公开 REST 行情适配器（Spot + USDT-M Perp，无需交易密钥）。"""

    exchange_name = "binance"
    public_only = True

    def __init__(
        self,
        *,
        timeout_seconds: float = 10.0,
        max_retries: int = 3,
        backoff_base_seconds: float = 0.5,
        default_418_cooldown_seconds: float = 60.0,
        max_clock_skew_seconds: float = 5.0,
        proxy_url: str | None = None,
        transport: httpx.BaseTransport | None = None,
        clock_fn=utc_now,
        sleep_fn=time.sleep,
        api_key: str | None = None,
        api_secret: str | None = None,
        passphrase: str | None = None,
    ) -> None:
        super().__init__(api_key=api_key, api_secret=api_secret, passphrase=passphrase)
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self.default_418_cooldown_seconds = default_418_cooldown_seconds
        self.max_clock_skew_seconds = max_clock_skew_seconds
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self.cooldown_until: datetime | None = None
        self.last_clock_offset_seconds: float | None = None

        effective_proxy = proxy_url or os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
        self._sanitized_proxy = _sanitize_url(effective_proxy)
        client_kwargs: dict[str, Any] = {
            "timeout": timeout_seconds,
            "headers": {"User-Agent": "AITraderSys-PublicData/0.2.2"},
        }
        if transport is not None:
            client_kwargs["transport"] = transport
        elif effective_proxy:
            client_kwargs["proxy"] = effective_proxy

        self._client = httpx.Client(**client_kwargs)

    def close(self) -> None:
        self._client.close()

    @staticmethod
    def _parse_retry_after(raw_val: str | None, fallback: float) -> float:
        if not raw_val:
            return fallback
        try:
            v = float(raw_val.strip())
            return v if v > 0 else fallback
        except (ValueError, TypeError):
            return fallback

    def _get_json(self, base_url: str, path: str, params: dict[str, Any] | None = None) -> Any:
        now = self._clock_fn()
        if self.cooldown_until is not None and now < self.cooldown_until:
            raise ExchangeRateLimitError(
                f"Binance 处于 HTTP 418 冷却受限状态至 {self.cooldown_until.isoformat()}，拒绝阻塞请求: {path}"
            )

        url = f"{base_url}{path}"
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.get(url, params=params)
                if resp.status_code == 418:
                    cooldown_sec = self._parse_retry_after(
                        resp.headers.get("Retry-After"), self.default_418_cooldown_seconds
                    )
                    self.cooldown_until = self._clock_fn() + timedelta(seconds=cooldown_sec)
                    raise ExchangeRateLimitError(
                        f"Binance 触发 HTTP 418 IP 封禁预警，进入 {cooldown_sec}s 冷却受限状态: {path}"
                    )
                if resp.status_code == 429:
                    if attempt >= self.max_retries:
                        raise ExchangeRateLimitError(
                            f"Binance 公开接口触发 HTTP 429 限流且重试耗尽: {path}"
                        )
                    delay = self._parse_retry_after(
                        resp.headers.get("Retry-After"),
                        self.backoff_base_seconds * (2**attempt),
                    )
                    self._sleep_fn(delay)
                    continue
                if resp.status_code >= 500:
                    if attempt >= self.max_retries:
                        raise ExchangeAdapterError(
                            f"Binance 服务端异常 (HTTP {resp.status_code}): {path}"
                        )
                    self._sleep_fn(self.backoff_base_seconds * (2**attempt))
                    continue
                if resp.status_code >= 400:
                    raise ExchangeAdapterError(
                        f"Binance 请求被拒绝 (HTTP {resp.status_code}): {path}"
                    )
                try:
                    data = resp.json()
                except ValueError as exc:
                    raise ExchangeAdapterError(f"Binance 返回非法 JSON 响应: {path}") from exc
                if isinstance(data, dict) and "code" in data and int(data["code"]) < 0:
                    raise ExchangeAdapterError(
                        f"Binance API 错误响应: code={data.get('code')}, msg={data.get('msg')}"
                    )
                return data
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt >= self.max_retries:
                    raise ExchangeAdapterError(
                        f"Binance 网络请求失败 ({exc.__class__.__name__}, proxy={self._sanitized_proxy}): {path}"
                    ) from exc
                self._sleep_fn(self.backoff_base_seconds * (2**attempt))
        raise ExchangeAdapterError(f"Binance 请求失败: {path} ({last_exc})")

    def check_server_time(self, *, market_type: str = "spot") -> tuple[datetime, float, bool]:
        """校验本地时钟与交易所服务器时间偏差，返回 (server_time_utc, offset_sec, is_healthy)。"""
        mtype = market_type.strip().lower()
        if mtype == "spot":
            base_url, path = SPOT_BASE_URL, "/api/v3/time"
        elif mtype == "perp":
            base_url, path = PERP_BASE_URL, "/fapi/v1/time"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        req_start = self._clock_fn()
        data = self._get_json(base_url, path)
        req_end = self._clock_fn()
        if not isinstance(data, dict) or "serverTime" not in data:
            raise ExchangeAdapterError(f"Binance 时间接口返回格式异常: {data!r}")
        server_time = _ms_to_utc(data["serverTime"])
        local_mid = req_start + (req_end - req_start) / 2
        offset = (server_time - local_mid).total_seconds()
        self.last_clock_offset_seconds = offset
        is_healthy = abs(offset) <= self.max_clock_skew_seconds
        return server_time, offset, is_healthy

    def fetch_ohlcv(
        self,
        *,
        symbol: str,
        market_type: str,
        timeframe: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 500,
        observation_mode: str = "historical_backfill",  # live | historical_backfill
        latency_model_version: str | None = None,
        estimated_latency_seconds: float | None = None,
        verify_clock_skew: bool = False,
    ) -> list[dict[str, Any]]:
        if not isinstance(timeframe, str) or timeframe.strip() != timeframe or timeframe not in TIMEFRAME_SECONDS or timeframe == "8h":
            raise DataContractError(f"Binance OHLCV 不支持或非标准大小写周期: {timeframe!r}")
        mtype = market_type.strip().lower()
        if mtype == "spot":
            base_url, path, src = SPOT_BASE_URL, "/api/v3/klines", "binance_spot_rest"
        elif mtype == "perp":
            base_url, path, src = PERP_BASE_URL, "/fapi/v1/klines", "binance_perp_rest"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "interval": timeframe,
            "limit": min(max(limit, 1), 1000),
        }
        if start_time is not None:
            s_ms = _utc_to_ms(start_time, "start_time")
            params["startTime"] = s_ms
        if end_time is not None:
            e_ms = _utc_to_ms(end_time, "end_time")
            params["endTime"] = e_ms
        if start_time is not None and end_time is not None and start_time > end_time:
            raise DataContractError("start_time 不得晚于 end_time")

        clock_ok = True
        if verify_clock_skew:
            _, _, clock_ok = self.check_server_time(market_type=mtype)

        req_start = self._clock_fn()
        raw_klines = self._get_json(base_url, path, params)
        req_end = self._clock_fn()

        if not isinstance(raw_klines, list):
            raise ExchangeAdapterError(f"Binance K 线响应应为数组，实际为 {type(raw_klines).__name__}")

        tf_delta = timedelta(seconds=TIMEFRAME_SECONDS[timeframe])
        expected_span_ms = int(tf_delta.total_seconds() * 1000)

        records: list[dict[str, Any]] = []
        for k in raw_klines:
            if not isinstance(k, (list, tuple)) or len(k) < 9:
                raise ExchangeAdapterError(f"Binance K 线元素结构非法: {k!r}")
            if any(k[idx] is None for idx in (0, 1, 2, 3, 4, 5, 6, 7, 8)):
                raise ExchangeAdapterError(f"Binance K 线关键字段为空: {k!r}")

            open_ms = int(k[0])
            raw_close_ms = int(k[6])
            # 校验 Binance 原始 closeTime == open_ms + interval_ms - 1
            if raw_close_ms != open_ms + expected_span_ms - 1:
                raise ExchangeAdapterError(
                    f"Binance 原始 closeTime ({raw_close_ms}) 与周期 {timeframe} 边界 ({open_ms + expected_span_ms - 1}) 不一致"
                )

            open_time = _ms_to_utc(open_ms)
            close_time = open_time + tf_delta

            # 保守完成确认：必须请求开始时间与响应结束时间均 >= close_time，且时钟未异常
            is_final = bool(clock_ok and req_start >= close_time and req_end >= close_time)

            if not is_final:
                basis = AvailabilityBasis.OBSERVED_LIVE.value
                avail_time = req_end
                src_pub = None
                lat_ver = None
            elif observation_mode == "live":
                basis = AvailabilityBasis.OBSERVED_LIVE.value
                avail_time = req_end
                src_pub = None
                lat_ver = None
            elif latency_model_version is not None and estimated_latency_seconds is not None:
                if estimated_latency_seconds < 0:
                    raise DataContractError("estimated_latency_seconds 不能为负数")
                basis = AvailabilityBasis.ESTIMATED_CONSERVATIVE_MODEL.value
                avail_time = close_time + timedelta(seconds=estimated_latency_seconds)
                src_pub = None  # 禁止把模型估算伪装为真实首次发布时间
                lat_ver = latency_model_version
            else:
                # 历史 REST 回补无可靠发布时间证据 -> 严格标记 UNVERIFIED_FINAL_ONLY
                basis = AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value
                avail_time = close_time
                src_pub = None
                lat_ver = None

            row = {
                "source": src,
                "exchange": self.exchange_name,
                "market_type": mtype,
                "symbol": symbol.upper(),
                "data_type": "ohlcv",
                "timeframe": timeframe,
                "event_time": open_time,
                "open_time": open_time,
                "close_time": close_time,
                "available_time": avail_time,
                "received_time": req_end,
                "data_version": "v1",
                "is_final": is_final,
                "open": str(k[1]),
                "high": str(k[2]),
                "low": str(k[3]),
                "close": str(k[4]),
                "volume": str(k[5]),
                "quote_volume": str(k[7]),
                "trade_count": int(k[8]),
                "availability_basis": basis,
                "source_publish_time": src_pub,
                "latency_model_version": lat_ver,
                "request_start_time": req_start,
                "request_end_time": req_end,
            }
            records.append(validate_market_row("ohlcv", row))
        return records

    def fetch_funding_rate_history(
        self,
        *,
        symbol: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
        funding_interval_hours: int | None = None,
    ) -> list[dict[str, Any]]:
        """仅拉取历史已结算资金费率 (SETTLED)，严格限定在请求区间内，绝不混入当前观察快照。"""
        sym = symbol.upper()
        params: dict[str, Any] = {"symbol": sym, "limit": min(max(limit, 1), 1000)}
        if start_time is not None:
            params["startTime"] = _utc_to_ms(start_time, "start_time")
        if end_time is not None:
            params["endTime"] = _utc_to_ms(end_time, "end_time")
        if start_time is not None and end_time is not None and start_time > end_time:
            raise DataContractError("start_time 不得晚于 end_time")

        req_start = self._clock_fn()
        settled_list = self._get_json(PERP_BASE_URL, "/fapi/v1/fundingRate", params)
        req_end = self._clock_fn()
        if not isinstance(settled_list, list):
            raise ExchangeAdapterError("Binance fundingRate 响应应为数组")

        # 若未显式传入周期，从相邻两条结算时间差推导（至少需要2条），否则回退配置/默认并注明
        inferred_hours = funding_interval_hours
        if inferred_hours is None and len(settled_list) >= 2:
            t_a = int(settled_list[0]["fundingTime"])
            t_b = int(settled_list[1]["fundingTime"])
            diff_h = round(abs(t_b - t_a) / 3600000)
            if diff_h in {1, 4, 8}:
                inferred_hours = diff_h
        tf_str = f"{inferred_hours}h" if inferred_hours in {1, 4, 8} else "8h"

        records: list[dict[str, Any]] = []
        for item in settled_list:
            if not isinstance(item, dict):
                raise ExchangeAdapterError(f"fundingRate 元素格式非法: {item!r}")
            ret_sym = item.get("symbol")
            if ret_sym and str(ret_sym).upper() != sym:
                raise ExchangeAdapterError(f"响应 symbol ({ret_sym}) 与请求 ({sym}) 不一致")
            ft = _ms_to_utc(item["fundingTime"])
            if start_time is not None and ft < start_time:
                continue
            if end_time is not None and ft > end_time:
                continue
            row = {
                "source": "binance_perp_rest",
                "exchange": self.exchange_name,
                "market_type": "perp",
                "symbol": sym,
                "data_type": "funding_rate",
                "timeframe": tf_str,
                "event_time": ft,
                "available_time": ft,
                "received_time": req_end,
                "data_version": "v1",
                "is_final": True,
                "funding_rate": str(item["fundingRate"]),
                "rate_kind": "SETTLED",
                # 不自行编造 next_funding_time；无真实来源时保持 None
                "next_funding_time": None,
                "funding_interval_hours": inferred_hours,
                # 历史 REST 无法证明首次发布时间，标为 UNVERIFIED_FINAL_ONLY
                "availability_basis": AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
                "source_publish_time": None,
                "request_start_time": req_start,
                "request_end_time": req_end,
                "source_field": "fundingRate",
            }
            records.append(validate_market_row("funding_rate", row))
        return records

    def fetch_current_funding_snapshot(
        self,
        *,
        symbol: str,
        funding_interval_hours: int | None = None,
    ) -> dict[str, Any]:
        """拉取 /fapi/v1/premiumIndex 当前指示性观察快照 (INDICATIVE)。"""
        sym = symbol.upper()
        req_start = self._clock_fn()
        prem = self._get_json(PERP_BASE_URL, "/fapi/v1/premiumIndex", {"symbol": sym})
        req_end = self._clock_fn()
        if not isinstance(prem, dict) or "lastFundingRate" not in prem:
            raise ExchangeAdapterError(f"premiumIndex 响应格式异常: {prem!r}")
        if str(prem.get("symbol", "")).upper() != sym:
            raise ExchangeAdapterError(f"响应 symbol ({prem.get('symbol')}) 与请求 ({sym}) 不一致")

        next_ft = _ms_to_utc(prem["nextFundingTime"]) if prem.get("nextFundingTime") else None
        obs_time = _ms_to_utc(prem["time"]) if prem.get("time") else req_end
        tf_str = f"{funding_interval_hours}h" if funding_interval_hours in {1, 4, 8} else "8h"

        row = {
            "source": "binance_perp_rest",
            "exchange": self.exchange_name,
            "market_type": "perp",
            "symbol": sym,
            "data_type": "funding_rate",
            "timeframe": tf_str,
            "event_time": next_ft or obs_time,
            "available_time": req_end,
            "received_time": req_end,
            "data_version": "v1",
            "is_final": True,
            "funding_rate": str(prem["lastFundingRate"]),
            "rate_kind": "INDICATIVE",
            "next_funding_time": next_ft,
            "funding_interval_hours": funding_interval_hours,
            "availability_basis": AvailabilityBasis.OBSERVED_LIVE.value,
            "source_publish_time": None,
            "request_start_time": req_start,
            "request_end_time": req_end,
            "source_field": "lastFundingRate",
            "observed_time": obs_time,
        }
        return validate_market_row("funding_rate", row)

    def fetch_funding_rate(
        self,
        *,
        symbol: str,
        include_predicted: bool | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """兼容接口：传入历史区间时强制只返回 SETTLED，绝不混入当前实时观察快照。"""
        has_history_range = (start_time is not None or end_time is not None)
        should_include_live = (not has_history_range) if include_predicted is None else (include_predicted and not has_history_range)
        records = self.fetch_funding_rate_history(
            symbol=symbol, start_time=start_time, end_time=end_time, limit=limit
        )
        if should_include_live:
            records.append(self.fetch_current_funding_snapshot(symbol=symbol))
        return records

    def fetch_spread(
        self,
        *,
        symbol: str,
        market_type: str,
    ) -> dict[str, Any]:
        mtype = market_type.strip().lower()
        if mtype == "spot":
            base_url, path, src = SPOT_BASE_URL, "/api/v3/ticker/bookTicker", "binance_spot_rest"
        elif mtype == "perp":
            base_url, path, src = PERP_BASE_URL, "/fapi/v1/ticker/bookTicker", "binance_perp_rest"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        sym = symbol.upper()
        req_start = self._clock_fn()
        data = self._get_json(base_url, path, {"symbol": sym})
        req_end = self._clock_fn()
        if not isinstance(data, dict) or "bidPrice" not in data or "askPrice" not in data:
            raise ExchangeAdapterError(f"bookTicker 响应格式异常: {data!r}")
        if str(data.get("symbol", "")).upper() != sym:
            raise ExchangeAdapterError(f"响应 symbol ({data.get('symbol')}) 与请求 ({sym}) 不一致")

        src_pub = _ms_to_utc(data["time"]) if "time" in data else None
        row = {
            "source": src,
            "exchange": self.exchange_name,
            "market_type": mtype,
            "symbol": sym,
            "data_type": "spread",
            "timeframe": "1m",
            "event_time": req_end,
            "available_time": req_end,
            "received_time": req_end,
            "data_version": "v1",
            "is_final": True,
            "bid_price": str(data["bidPrice"]),
            "ask_price": str(data["askPrice"]),
            "availability_basis": AvailabilityBasis.OBSERVED_LIVE.value,
            "source_publish_time": src_pub,
            "request_start_time": req_start,
            "request_end_time": req_end,
        }
        return validate_market_row("spread", row)

    def fetch_exchange_info(
        self,
        *,
        market_type: str,
        symbols: list[str] | None = None,
        strict: bool = False,
    ) -> list[dict[str, Any]]:
        mtype = market_type.strip().lower()
        if mtype == "spot":
            base_url, path = SPOT_BASE_URL, "/api/v3/exchangeInfo"
        elif mtype == "perp":
            base_url, path = PERP_BASE_URL, "/fapi/v1/exchangeInfo"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        info = self._get_json(base_url, path)
        if not isinstance(info, dict) or "symbols" not in info:
            raise ExchangeAdapterError("exchangeInfo 响应格式异常")

        target_set = {s.upper() for s in symbols} if symbols else None
        out: list[dict[str, Any]] = []
        for s in info.get("symbols", []):
            sym = str(s.get("symbol", "")).upper()
            if target_set is not None and sym not in target_set:
                continue

            filters = {f["filterType"]: f for f in s.get("filters", []) if isinstance(f, dict) and "filterType" in f}
            price_f = filters.get("PRICE_FILTER", {})
            lot_f = filters.get("LOT_SIZE", {})
            notional_f = filters.get("NOTIONAL") or filters.get("MIN_NOTIONAL") or {}

            tick_size = _parse_positive_decimal(price_f.get("tickSize"))
            step_size = _parse_positive_decimal(lot_f.get("stepSize"))
            min_qty = _parse_positive_decimal(lot_f.get("minQty"))
            min_notional = _parse_positive_decimal(
                notional_f.get("minNotional") or notional_f.get("notional")
            )
            quote_asset = s.get("quoteAsset")
            contract_type = s.get("contractType") if mtype == "perp" else None

            missing_fields: list[str] = []
            if tick_size is None:
                missing_fields.append("tick_size")
            if step_size is None:
                missing_fields.append("step_size")
            if min_qty is None:
                missing_fields.append("min_qty")
            if min_notional is None:
                missing_fields.append("min_notional")
            if quote_asset != "USDT":
                missing_fields.append(f"quote_asset:{quote_asset}")
            if mtype == "perp" and contract_type != "PERPETUAL":
                missing_fields.append(f"contract_type:{contract_type}")

            if missing_fields and strict:
                raise DataContractError(
                    f"交易规则不完整 ({sym}/{mtype}): 缺失或非法字段 {missing_fields}"
                )

            eligibility_status = "ELIGIBLE" if not missing_fields else "INCOMPLETE"
            out.append(
                {
                    "exchange": self.exchange_name,
                    "market_type": mtype,
                    "symbol": sym,
                    "status": s.get("status"),
                    "base_asset": s.get("baseAsset"),
                    "quote_asset": quote_asset,
                    "contract_type": contract_type,
                    "tick_size": tick_size,
                    "step_size": step_size,
                    "min_qty": min_qty,
                    "min_notional": min_notional,
                    "eligibility_status": eligibility_status,
                    "missing_fields": missing_fields,
                }
            )
        return out


def create_public_exchange_adapter(
    exchange: str,
    **kwargs: Any,
) -> ExchangeAdapter:
    """统一公开行情适配器工厂（严禁传入任何密钥）。"""
    if any(k in kwargs and kwargs[k] is not None for k in ("api_key", "api_secret", "passphrase")):
        raise SecurityViolationError("禁止向公开行情适配器工厂传入任何交易所密钥")
    name = exchange.strip().lower()
    if name == "binance":
        return BinancePublicAdapter(**kwargs)
    if name in _RESERVED_EXCHANGES:
        raise NotImplementedError(f"交易所 {name!r} 已预留接口，第一阶段暂未实现")
    raise ExchangeAdapterError(f"未知交易所: {exchange!r}")
