"""PHASE 2.2 统一公开行情适配器抽象接口、安全边界与受控存储初始化 (TD-P2-01)。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

from core.config_schema import BundleConfig
from core.security import ActorRole, DataZone, SecurityViolationError
from data.storage.duckdb_store import DuckDBParquetStore


class ExchangeAdapterError(RuntimeError):
    """交易所公开接口请求、限流或解析异常。"""


class ExchangeRateLimitError(ExchangeAdapterError):
    """触发交易所公开接口限流且重试耗尽。"""


class ExchangeAdapter(ABC):
    """统一交易所公开市场数据抽象接口（严禁持有密钥或实现真实下单）。"""

    exchange_name: str
    public_only: bool = True

    def __init__(self, *, api_key: str | None = None, api_secret: str | None = None, passphrase: str | None = None) -> None:
        if api_key or api_secret or passphrase:
            raise SecurityViolationError(
                "安全红线拦截：当前仅允许公开市场数据适配器，严禁传入或持有任何交易所交易密钥"
            )

    @abstractmethod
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
        """拉取公开 OHLCV K 线并转换为严格符合 PHASE 2.1 契约的记录列表。"""
        raise NotImplementedError

    @abstractmethod
    def fetch_funding_rate_history(
        self,
        *,
        symbol: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
        funding_interval_hours: int | None = None,
    ) -> list[dict[str, Any]]:
        """拉取历史已结算资金费率 (SETTLED)，严格限定在请求时间区间内，绝不混入当前观察快照。"""
        raise NotImplementedError

    @abstractmethod
    def fetch_current_funding_snapshot(
        self,
        *,
        symbol: str,
        funding_interval_hours: int | None = None,
    ) -> dict[str, Any]:
        """拉取当前指示性资金费率观察快照 (INDICATIVE)。"""
        raise NotImplementedError

    @abstractmethod
    def fetch_funding_rate(
        self,
        *,
        symbol: str,
        include_predicted: bool = True,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """兼容接口：传入历史区间时不得混入当前实时观察快照。"""
        raise NotImplementedError

    @abstractmethod
    def fetch_spread(
        self,
        *,
        symbol: str,
        market_type: str,
    ) -> dict[str, Any]:
        """拉取公开最优买卖盘口快照并转换为 SpreadSnapshotRecord 契约字典。"""
        raise NotImplementedError

    @abstractmethod
    def fetch_exchange_info(
        self,
        *,
        market_type: str,
        symbols: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """拉取公开交易规则（tick_size, step_size, min_qty, min_notional, status）。"""
        raise NotImplementedError


def initialize_trusted_data_store(
    store: DuckDBParquetStore,
    *,
    config: BundleConfig,
    actor_role: ActorRole,
    freeze: bool = True,
) -> None:
    """TD-P2-01: 由受信任系统组件统一完成核心/观察池数据区域注册并冻结为只读。"""
    if actor_role not in {ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN}:
        raise SecurityViolationError(
            f"权限拦截：角色 {actor_role.value} 无权初始化受信任数据存储区"
        )
    primary_exchange = config.markets.primary_exchange
    core_symbols = config.markets.asset_pools.get("core_pool", {}).get("symbols", [])
    timeframes = config.markets.supported_timeframes

    for symbol in core_symbols:
        for tf in timeframes:
            for mtype in ("spot", "perp"):
                store.register_resource_zone(
                    exchange=primary_exchange,
                    market_type=mtype,
                    symbol=symbol,
                    data_type="ohlcv",
                    timeframe=tf,
                    zone=DataZone.HISTORICAL_RESEARCH,
                    actor_role=actor_role,
                )
            for funding_tf in ("unknown", "1h", "4h", "8h"):
                store.register_resource_zone(
                    exchange=primary_exchange,
                    market_type="perp",
                    symbol=symbol,
                    data_type="funding_rate",
                    timeframe=funding_tf,
                    zone=DataZone.HISTORICAL_RESEARCH,
                    actor_role=actor_role,
                )
            for dtype_ref in ("mark_price", "index_price"):
                for ref_tf in ("snapshot", "1h"):
                    store.register_resource_zone(
                        exchange=primary_exchange,
                        market_type="perp",
                        symbol=symbol,
                        data_type=dtype_ref,
                        timeframe=ref_tf,
                        zone=DataZone.LIVE_OBSERVATION if ref_tf == "snapshot" else DataZone.HISTORICAL_RESEARCH,
                        actor_role=actor_role,
                    )
            for oi_tf in ("snapshot", "5m", "15m", "1h", "4h", "1d"):
                store.register_resource_zone(
                    exchange=primary_exchange,
                    market_type="perp",
                    symbol=symbol,
                    data_type="open_interest",
                    timeframe=oi_tf,
                    zone=DataZone.LIVE_OBSERVATION if oi_tf == "snapshot" else DataZone.HISTORICAL_RESEARCH,
                    actor_role=actor_role,
                )
            for mtype in ("spot", "perp"):
                store.register_resource_zone(
                    exchange=primary_exchange,
                    market_type=mtype,
                    symbol=symbol,
                    data_type="spread",
                    timeframe="1m",
                    zone=DataZone.LIVE_OBSERVATION,
                    actor_role=actor_role,
                )

    if freeze:
        store.freeze_resource_registry()
