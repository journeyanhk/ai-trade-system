"""PHASE 2.2 Binance 公开市场数据适配器（现货 + USDT 本位永续）及预留多交易所工厂。"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import httpx

from core.security import SecurityViolationError
from core.time_utils import utc_now
from data.collectors.base import ExchangeAdapter, ExchangeAdapterError, ExchangeRateLimitError
from data.contracts import AvailabilityBasis, TIMEFRAME_SECONDS, validate_market_row

SPOT_BASE_URL = "https://api.binance.com"
PERP_BASE_URL = "https://fapi.binance.com"

_RESERVED_EXCHANGES = {"okx", "bybit", "hyperliquid"}


def _ms_to_utc(ms: int | str) -> datetime:
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc)


def _utc_to_ms(dt: datetime) -> int:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"时间参数必须带时区: {dt!r}")
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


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
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn

        effective_proxy = proxy_url or os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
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

    def _get_json(self, base_url: str, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{base_url}{path}"
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.get(url, params=params)
                if resp.status_code in {418, 429}:
                    if attempt >= self.max_retries:
                        raise ExchangeRateLimitError(
                            f"Binance 公开接口触发限流 (HTTP {resp.status_code}): {path}"
                        )
                    retry_after = resp.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after else self.backoff_base_seconds * (2**attempt)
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
                        f"Binance 请求被拒绝 (HTTP {resp.status_code}): {path} - {resp.text[:200]}"
                    )
                return resp.json()
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt >= self.max_retries:
                    raise ExchangeAdapterError(f"Binance 网络请求失败: {path} ({exc})") from exc
                self._sleep_fn(self.backoff_base_seconds * (2**attempt))
        raise ExchangeAdapterError(f"Binance 请求失败: {path} ({last_exc})")

    def fetch_ohlcv(
        self,
        *,
        symbol: str,
        market_type: str,
        timeframe: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        mtype = market_type.strip().lower()
        tf = timeframe.strip().lower()
        if tf not in TIMEFRAME_SECONDS or tf == "8h":
            raise ExchangeAdapterError(f"Binance OHLCV 不支持周期: {timeframe!r}")
        if mtype == "spot":
            base_url, path, src = SPOT_BASE_URL, "/api/v3/klines", "binance_spot_rest"
        elif mtype == "perp":
            base_url, path, src = PERP_BASE_URL, "/fapi/v1/klines", "binance_perp_rest"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "interval": tf,
            "limit": min(max(limit, 1), 1000),
        }
        if start_time is not None:
            params["startTime"] = _utc_to_ms(start_time)
        if end_time is not None:
            params["endTime"] = _utc_to_ms(end_time)

        raw_klines = self._get_json(base_url, path, params)
        rx_time = self._clock_fn()
        tf_delta = timedelta(seconds=TIMEFRAME_SECONDS[tf])

        records: list[dict[str, Any]] = []
        for k in raw_klines:
            open_time = _ms_to_utc(k[0])
            # Binance 返回 closeTime 为 open + interval - 1ms，规范化为半开区间 [open_time, close_time)
            close_time = open_time + tf_delta
            is_final = rx_time >= close_time
            available_time = close_time if is_final else rx_time
            basis = (
                AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value
                if is_final and (rx_time - close_time) > timedelta(minutes=2)
                else AvailabilityBasis.OBSERVED_LIVE.value
            )
            row = {
                "source": src,
                "exchange": self.exchange_name,
                "market_type": mtype,
                "symbol": symbol.upper(),
                "data_type": "ohlcv",
                "timeframe": tf,
                "event_time": open_time,
                "open_time": open_time,
                "close_time": close_time,
                "available_time": available_time,
                "received_time": rx_time,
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
                "source_publish_time": close_time if is_final else None,
            }
            records.append(validate_market_row("ohlcv", row))
        return records

    def fetch_funding_rate(
        self,
        *,
        symbol: str,
        include_predicted: bool = True,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sym = symbol.upper()
        records: list[dict[str, Any]] = []

        # 1. 历史已结算费率 (SETTLED)
        params: dict[str, Any] = {"symbol": sym, "limit": min(max(limit, 1), 1000)}
        if start_time is not None:
            params["startTime"] = _utc_to_ms(start_time)
        if end_time is not None:
            params["endTime"] = _utc_to_ms(end_time)

        settled_list = self._get_json(PERP_BASE_URL, "/fapi/v1/fundingRate", params)
        rx_time = self._clock_fn()
        for item in settled_list:
            ft = _ms_to_utc(item["fundingTime"])
            row = {
                "source": "binance_perp_rest",
                "exchange": self.exchange_name,
                "market_type": "perp",
                "symbol": sym,
                "data_type": "funding_rate",
                "timeframe": "8h",
                "event_time": ft,
                "available_time": ft,
                "received_time": rx_time,
                "data_version": "v1",
                "is_final": True,
                "funding_rate": str(item["fundingRate"]),
                "rate_kind": "SETTLED",
                "next_funding_time": ft + timedelta(hours=8),
                "availability_basis": (
                    AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value
                    if (rx_time - ft) > timedelta(minutes=2)
                    else AvailabilityBasis.OBSERVED_LIVE.value
                ),
                "source_publish_time": ft,
            }
            records.append(validate_market_row("funding_rate", row))

        # 2. 当前实时事前预测费率 (PREDICTED)
        if include_predicted:
            prem = self._get_json(PERP_BASE_URL, "/fapi/v1/premiumIndex", {"symbol": sym})
            rx_pred = self._clock_fn()
            next_ft = _ms_to_utc(prem["nextFundingTime"])
            pred_row = {
                "source": "binance_perp_rest",
                "exchange": self.exchange_name,
                "market_type": "perp",
                "symbol": sym,
                "data_type": "funding_rate",
                "timeframe": "8h",
                "event_time": next_ft,
                "available_time": rx_pred,
                "received_time": rx_pred,
                "data_version": "v1",
                "is_final": True,
                "funding_rate": str(prem["lastFundingRate"]),
                "rate_kind": "PREDICTED",
                "next_funding_time": next_ft,
                "availability_basis": AvailabilityBasis.OBSERVED_LIVE.value,
                "source_publish_time": rx_pred,
            }
            records.append(validate_market_row("funding_rate", pred_row))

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

        data = self._get_json(base_url, path, {"symbol": symbol.upper()})
        rx_time = self._clock_fn()
        ev_time = _ms_to_utc(data["time"]) if "time" in data else rx_time
        row = {
            "source": src,
            "exchange": self.exchange_name,
            "market_type": mtype,
            "symbol": symbol.upper(),
            "data_type": "spread",
            "timeframe": "1m",
            "event_time": ev_time,
            "available_time": rx_time,
            "received_time": rx_time,
            "data_version": "v1",
            "is_final": True,
            "bid_price": str(data["bidPrice"]),
            "ask_price": str(data["askPrice"]),
            "availability_basis": AvailabilityBasis.OBSERVED_LIVE.value,
            "source_publish_time": ev_time,
        }
        return validate_market_row("spread", row)

    def fetch_exchange_info(
        self,
        *,
        market_type: str,
        symbols: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        mtype = market_type.strip().lower()
        if mtype == "spot":
            base_url, path = SPOT_BASE_URL, "/api/v3/exchangeInfo"
        elif mtype == "perp":
            base_url, path = PERP_BASE_URL, "/fapi/v1/exchangeInfo"
        else:
            raise ExchangeAdapterError(f"不支持的 market_type: {market_type!r}")

        info = self._get_json(base_url, path)
        target_set = {s.upper() for s in symbols} if symbols else None
        out: list[dict[str, Any]] = []
        for s in info.get("symbols", []):
            sym = s.get("symbol", "")
            if target_set is not None and sym not in target_set:
                continue
            filters = {f["filterType"]: f for f in s.get("filters", [])}
            price_f = filters.get("PRICE_FILTER", {})
            lot_f = filters.get("LOT_SIZE", {})
            notional_f = filters.get("NOTIONAL") or filters.get("MIN_NOTIONAL") or {}
            min_notional = notional_f.get("minNotional") or notional_f.get("notional") or "0"
            out.append(
                {
                    "exchange": self.exchange_name,
                    "market_type": mtype,
                    "symbol": sym,
                    "status": s.get("status"),
                    "base_asset": s.get("baseAsset"),
                    "quote_asset": s.get("quoteAsset"),
                    "tick_size": Decimal(str(price_f.get("tickSize", "0.00000001"))),
                    "step_size": Decimal(str(lot_f.get("stepSize", "0.00000001"))),
                    "min_qty": Decimal(str(lot_f.get("minQty", "0.00000001"))),
                    "min_notional": Decimal(str(min_notional)),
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
