"""PHASE 2.4 多周期 K 线聚合强制回归测试矩阵 (MTF-01 ~ MTF-22)。"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from core.config_schema import load_and_validate_config_dir
from core.security import ActorRole, DataZone, SecurityViolationError
from data.aggregation import (
    SERIES_DERIVED_AGGREGATION,
    AggregationService,
    InvalidTimeframeError,
    MissingComponentError,
    OHLCVAggregator,
    TimeframeSpec,
    reconcile_native_vs_derived,
)
from data.collectors.base import initialize_trusted_data_store
from data.collectors.ingestion import MarketIngestionService
from data.contracts import DataContractError, TIMEFRAME_SECONDS, validate_market_row
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _make_bar(
    open_dt: datetime,
    timeframe: str,
    *,
    o: str = "100.0",
    h: str = "105.0",
    l: str = "95.0",
    c: str = "102.0",
    v: str = "1.5",
    qv: str | None = "150.0",
    tc: int | None = 10,
    rx: datetime | None = None,
    avail: datetime | None = None,
    pub: datetime | None = None,
    basis: str = "OBSERVED_LIVE",
    symbol: str = "BTCUSDT",
    market_type: str = "spot",
    exchange: str = "binance",
    is_final: bool = True,
    data_version: str = "v1",
) -> dict[str, Any]:
    close_dt = open_dt + timedelta(seconds=TIMEFRAME_SECONDS[timeframe])
    rx_dt = rx or (close_dt + timedelta(seconds=5))
    av_dt = avail or close_dt
    raw = {
        "source": "offline_fixture",
        "exchange": exchange,
        "market_type": market_type,
        "symbol": symbol,
        "data_type": "ohlcv",
        "timeframe": timeframe,
        "event_time": open_dt,
        "open_time": open_dt,
        "close_time": close_dt,
        "available_time": av_dt,
        "received_time": rx_dt,
        "source_publish_time": pub,
        "availability_basis": basis,
        "latency_model_version": None,
        "data_version": data_version,
        "is_final": is_final,
        "open": Decimal(o),
        "high": Decimal(h),
        "low": Decimal(l),
        "close": Decimal(c),
        "volume": Decimal(v),
        "quote_volume": Decimal(qv) if qv is not None else None,
        "trade_count": tc,
    }
    return validate_market_row("ohlcv", raw)


def _setup_store(tmp_path: Path, name: str = "mtf") -> tuple[DuckDBParquetStore, MarketIngestionService, AggregationService]:
    store = DuckDBParquetStore(
        duckdb_path=tmp_path / f"{name}.duckdb",
        parquet_root=tmp_path / f"pq_{name}",
    )
    cfg = load_and_validate_config_dir(Path("./config"))
    initialize_trusted_data_store(store, config=cfg, actor_role=ActorRole.SYSTEM_CORE, freeze=True)
    return store, MarketIngestionService(store), AggregationService(store)


def test_mtf_01_02_03_04_basic_aggregations() -> None:
    # MTF-01: 60x 1m -> 1h
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    bars_1m = [
        _make_bar(t0 + timedelta(minutes=i), "1m", o=str(100 + i), h=str(110 + i), l=str(90 + i), c=str(101 + i), v="0.1", qv="10", tc=1)
        for i in range(60)
    ]
    res_1h = OHLCVAggregator(TimeframeSpec("1m", "1h")).aggregate_bucket(
        target_open=t0, components=bars_1m, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert res_1h.status == "COMPLETE"
    assert res_1h.series_kind == SERIES_DERIVED_AGGREGATION
    assert Decimal(res_1h.record["open"]) == Decimal("100")
    assert Decimal(res_1h.record["high"]) == Decimal("169")
    assert Decimal(res_1h.record["low"]) == Decimal("90")
    assert Decimal(res_1h.record["close"]) == Decimal("160")
    assert Decimal(res_1h.record["volume"]) == Decimal("6")
    assert Decimal(res_1h.record["quote_volume"]) == Decimal("600")
    assert res_1h.record["trade_count"] == 60
    assert res_1h.lineage is not None and res_1h.lineage.source_event_count == 60

    # MTF-02: 12x 5m -> 1h
    bars_5m = [_make_bar(t0 + timedelta(minutes=5 * i), "5m", v="2", qv="200", tc=5) for i in range(12)]
    res_5_1h = OHLCVAggregator(TimeframeSpec("5m", "1h")).aggregate_bucket(
        target_open=t0, components=bars_5m, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert res_5_1h.status == "COMPLETE"
    assert Decimal(res_5_1h.record["volume"]) == Decimal("24")
    assert res_5_1h.record["trade_count"] == 60

    # MTF-03: 4x 1h -> 4h
    bars_1h = [_make_bar(t0 + timedelta(hours=i), "1h", o=str(100 + i * 10), h=str(110 + i * 10), l=str(95 + i * 10), c=str(105 + i * 10)) for i in range(4)]
    res_4h = OHLCVAggregator(TimeframeSpec("1h", "4h")).aggregate_bucket(
        target_open=t0, components=bars_1h, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert res_4h.status == "COMPLETE"
    assert Decimal(res_4h.record["open"]) == Decimal("100")
    assert Decimal(res_4h.record["close"]) == Decimal("135")
    assert res_4h.lineage.expected_component_count == 4

    # MTF-04: 24x 1h -> 1d
    bars_24h = [_make_bar(t0 + timedelta(hours=i), "1h", v="1", qv="100", tc=2) for i in range(24)]
    res_1d = OHLCVAggregator(TimeframeSpec("1h", "1d")).aggregate_bucket(
        target_open=t0, components=bars_24h, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert res_1d.status == "COMPLETE"
    assert Decimal(res_1d.record["volume"]) == Decimal("24")
    assert res_1d.record["trade_count"] == 48


def test_mtf_05_06_07_08_boundaries_ordering_dedup() -> None:
    # MTF-05: 跨 UTC 日界线 (20:00 -> 次日 00:00)
    t_cross_day = datetime(2026, 12, 1, 20, 0, tzinfo=timezone.utc)
    bars_cd = [_make_bar(t_cross_day + timedelta(hours=i), "1h") for i in range(4)]
    res_cd = OHLCVAggregator(TimeframeSpec("1h", "4h")).aggregate_bucket(
        target_open=t_cross_day, components=bars_cd, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert res_cd.target_close == datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc)

    # MTF-06: 跨月、跨年与闰日 (2024-02-28 20:00 -> 2024-02-29 00:00 -> 2024-03-01 00:00; 2026-12-31 -> 2027-01-01)
    for d0 in (
        datetime(2024, 2, 28, 0, 0, tzinfo=timezone.utc),
        datetime(2024, 2, 29, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 31, 0, 0, tzinfo=timezone.utc),
    ):
        bars_d = [_make_bar(d0 + timedelta(hours=i), "1h") for i in range(24)]
        res_d = OHLCVAggregator(TimeframeSpec("1h", "1d")).aggregate_bucket(
            target_open=d0, components=bars_d, data_zone=DataZone.LIVE_OBSERVATION
        )
        assert res_d.status == "COMPLETE"
        assert res_d.target_close == d0 + timedelta(days=1)

    # MTF-07: 来源输入乱序确定性一致
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    ordered = [_make_bar(t0 + timedelta(hours=i), "1h", o=str(10 + i), h=str(20 + i), l=str(5 + i), c=str(11 + i)) for i in range(4)]
    shuffled = list(ordered)
    random.Random(42).shuffle(shuffled)
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))
    r1 = agg.aggregate_bucket(target_open=t0, components=ordered, data_zone=DataZone.LIVE_OBSERVATION)
    r2 = agg.aggregate_bucket(target_open=t0, components=shuffled, data_zone=DataZone.LIVE_OBSERVATION)
    assert r1.business_hash == r2.business_hash

    # MTF-08: 相同来源重复输入不得重复累计成交量
    dup_bars = ordered + [ordered[0], ordered[2]]
    r_dup = agg.aggregate_bucket(target_open=t0, components=dup_bars, data_zone=DataZone.LIVE_OBSERVATION)
    assert Decimal(r_dup.record["volume"]) == Decimal("6")
    assert r_dup.record["trade_count"] == 40


def test_mtf_09_10_11_completeness_and_unfinalized_rejection() -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))

    # MTF-09: 缺少一根来源 K 线不得发布正式结果
    missing_one = [_make_bar(t0 + timedelta(hours=i), "1h") for i in (0, 1, 3)]
    res_inc = agg.aggregate_bucket(target_open=t0, components=missing_one, data_zone=DataZone.LIVE_OBSERVATION)
    assert res_inc.status == "INCOMPLETE"
    assert res_inc.record is None
    assert res_inc.missing_slots == (t0 + timedelta(hours=2),)
    with pytest.raises(MissingComponentError):
        agg.aggregate_bucket(target_open=t0, components=missing_one, data_zone=DataZone.LIVE_OBSERVATION, strict=True)

    # MTF-10: 缺失时间槽但总行数因重复看似充足 (4 行但缺 02:00)
    fake_four = missing_one + [missing_one[0]]
    assert len(fake_four) == 4
    res_fake = agg.aggregate_bucket(target_open=t0, components=fake_four, data_zone=DataZone.LIVE_OBSERVATION)
    assert res_fake.status == "INCOMPLETE"
    assert res_fake.missing_slots == (t0 + timedelta(hours=2),)

    # MTF-11: 存在未完成来源 K 线不得正式发布
    unfinal = [_make_bar(t0 + timedelta(hours=i), "1h", is_final=(i != 3)) for i in range(4)]
    with pytest.raises(DataContractError, match="MTF-11"):
        agg.aggregate_bucket(target_open=t0, components=unfinal, data_zone=DataZone.LIVE_OBSERVATION)

    # 禁止向下聚合与不可整除组合
    with pytest.raises(InvalidTimeframeError):
        TimeframeSpec("4h", "1h")
    with pytest.raises(InvalidTimeframeError):
        TimeframeSpec("1h", "1h")


def test_mtf_12_13_14_19_21_pit_revision_dedup_and_lineage(tmp_path: Path) -> None:
    store, ing, svc = _setup_store(tmp_path)
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)

    # 4 根 1h K 线，最后一根延迟到 04:30 接收 (MTF-12)
    # 随后 02:00 那根在 06:30 收到真实修订 close=200 (MTF-13)
    # 再随后 01:00 那根在 07:30 收到不改变 4h OHLCV 的修订 (close 从 102 改 103 但仍在 bucket 中间，不影响 4h open/high/low/close/vol) (MTF-21)
    for i in range(4):
        rx = datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc) if i == 3 else (t0 + timedelta(hours=i + 1, seconds=5))
        raw = _make_bar(t0 + timedelta(hours=i), "1h", o="100", h="110", l="90", c="102", v="1", qv="100", tc=10, rx=rx)
        ing.ingest_records(exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[raw])

    # MTF-12: 04:15 时最后一根尚未收到 -> INCOMPLETE
    r_early = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 4, 15, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert len(r_early) == 1 and r_early[0].status == "INCOMPLETE"

    # 05:00 时全部可见 -> COMPLETE v1 (close=102)
    r_v1 = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert r_v1[0].status == "COMPLETE"
    assert r_v1[0].record["data_version"] == "v1"
    assert Decimal(r_v1[0].record["close"]) == Decimal("102")
    assert r_v1[0].record["available_time"] >= datetime(2026, 12, 1, 4, 30, tzinfo=timezone.utc)

    # MTF-14: 相同数据重复聚合 -> 不生成重复业务版本
    r_dup = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert r_dup[0].record["data_version"] == "v1"
    assert r_dup[0].content_changed is False
    assert r_dup[0].lineage_changed is False

    # MTF-13: 06:30 收到 02:00 K 线真实修订 high=150
    rev_bar = _make_bar(
        t0 + timedelta(hours=2), "1h", o="100", h="150", l="90", c="102", v="1", qv="100", tc=10,
        rx=datetime(2026, 12, 1, 6, 30, tzinfo=timezone.utc),
    )
    ing.ingest_records(exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[rev_bar])

    # 05:30 历史 PIT 仍返回修订前 high=110
    r_before = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 5, 30, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        record_derived=False,
    )
    assert Decimal(r_before[0].record["high"]) == Decimal("110")

    # MTF-19: research_as_of / data_cutoff 正确限制修订可见性
    r_cutoff = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
        research_as_of=datetime(2026, 12, 1, 6, 0, tzinfo=timezone.utc),
        data_cutoff=datetime(2026, 12, 1, 5, 45, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
        record_derived=False,
    )
    assert Decimal(r_cutoff[0].record["high"]) == Decimal("110")

    # 07:00 时修订可见 -> 派生新版本 v2 (high=150)
    r_v2 = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 7, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert r_v2[0].record["data_version"] == "v2"
    assert Decimal(r_v2[0].record["high"]) == Decimal("150")
    assert r_v2[0].content_changed is True

    # MTF-21: 07:30 收到 01:00 来源修订 close=103（不改变 4h 的 open=100/high=150/low=90/close=102/vol=4）
    rev_noop = _make_bar(
        t0 + timedelta(hours=1), "1h", o="100", h="110", l="90", c="103", v="1", qv="100", tc=10,
        rx=datetime(2026, 12, 1, 7, 30, tzinfo=timezone.utc),
    )
    ing.ingest_records(exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h", records=[rev_noop])
    r_noop = svc.aggregate_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT",
        source_timeframe="1h", target_timeframe="4h",
        decision_time=datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.STRATEGIST_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert r_noop[0].record["data_version"] == "v2"  # 不制造重复业务版本
    assert r_noop[0].content_changed is False
    assert r_noop[0].lineage_changed is True  # 血缘变化被精确记录


def test_mtf_15_16_17_18_20_22_consistency_isolation_precision_and_security(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    # MTF-15: 1m->1h 与 1m->5m->1h 一致性
    bars_1m = [
        _make_bar(
            t0 + timedelta(minutes=i), "1m",
            o=str(Decimal("90000") + Decimal(i)),
            h=str(Decimal("90010") + Decimal(i)),
            l=str(Decimal("89990") + Decimal(i)),
            c=str(Decimal("90001") + Decimal(i)),
            v="0.12345678", qv="100.12", tc=3,
        )
        for i in range(60)
    ]
    direct_1h = OHLCVAggregator(TimeframeSpec("1m", "1h")).aggregate_bucket(
        target_open=t0, components=bars_1m, data_zone=DataZone.LIVE_OBSERVATION
    )
    bars_5m = [
        OHLCVAggregator(TimeframeSpec("1m", "5m")).aggregate_bucket(
            target_open=t0 + timedelta(minutes=5 * g),
            components=bars_1m[5 * g : 5 * (g + 1)],
            data_zone=DataZone.LIVE_OBSERVATION,
        ).record
        for g in range(12)
    ]
    via_5m_1h = OHLCVAggregator(TimeframeSpec("5m", "1h")).aggregate_bucket(
        target_open=t0, components=bars_5m, data_zone=DataZone.LIVE_OBSERVATION
    )
    assert direct_1h.business_hash == via_5m_1h.business_hash

    # MTF-16: BTC/ETH 混合与 Spot/Perp 混合拒绝
    agg = OHLCVAggregator(TimeframeSpec("1h", "4h"))
    mixed_sym = [_make_bar(t0 + timedelta(hours=i), "1h", symbol="ETHUSDT" if i == 2 else "BTCUSDT") for i in range(4)]
    with pytest.raises(DataContractError, match="跨标的"):
        agg.aggregate_bucket(target_open=t0, components=mixed_sym, data_zone=DataZone.LIVE_OBSERVATION)
    mixed_mkt = [_make_bar(t0 + timedelta(hours=i), "1h", market_type="perp" if i == 1 else "spot") for i in range(4)]
    with pytest.raises(DataContractError, match="跨市场"):
        agg.aggregate_bucket(target_open=t0, components=mixed_mkt, data_zone=DataZone.LIVE_OBSERVATION)

    # MTF-17: UNVERIFIED 或 ESTIMATED 不得经聚合升级为严格可信来源
    unver_bars = [_make_bar(t0 + timedelta(hours=i), "1h", basis="UNVERIFIED_FINAL_ONLY") for i in range(4)]
    with pytest.raises(DataContractError, match="MTF-17"):
        agg.aggregate_bucket(target_open=t0, components=unver_bars, data_zone=DataZone.LIVE_OBSERVATION)

    # MTF-18: 原生 4h 与派生 4h 独立保存并对账字段级差异
    native_4h = _make_bar(t0, "4h", o="100", h="106", l="95", c="102", v="6", qv="600", tc=40)
    derived_4h = agg.aggregate_bucket(
        target_open=t0,
        components=[_make_bar(t0 + timedelta(hours=i), "1h") for i in range(4)],
        data_zone=DataZone.LIVE_OBSERVATION,
    ).record
    rec = reconcile_native_vs_derived([native_4h], [derived_4h])
    assert rec["is_reconciled"] is False
    assert "high" in rec["field_diffs"][0]["fields"]

    # MTF-20: Decimal 精度、合法零成交量、可选字段缺失保留 None（不默填 0）
    zero_and_none = [
        _make_bar(t0 + timedelta(hours=i), "1h", o="9.5", h="10.5", l="9.0", c="10.0", v="0", qv=None if i == 2 else "10", tc=None if i == 1 else 1)
        for i in range(4)
    ]
    res_prec = agg.aggregate_bucket(target_open=t0, components=zero_and_none, data_zone=DataZone.LIVE_OBSERVATION)
    assert Decimal(res_prec.record["high"]) == Decimal("10.5")  # 禁止字符串比较 ("9.5" > "10.5")
    assert Decimal(res_prec.record["volume"]) == Decimal("0")
    assert res_prec.record["quote_volume"] is None
    assert res_prec.record["trade_count"] is None

    # MTF-22: 禁止跨数据区域聚合与绕过封存限制
    cross_zone_bars = [_make_bar(t0 + timedelta(hours=i), "1h") for i in range(4)]
    cross_zone_bars[1]["data_zone"] = DataZone.SEALED_HOLDOUT.value
    with pytest.raises(SecurityViolationError, match="跨数据区域"):
        agg.aggregate_bucket(target_open=t0, components=cross_zone_bars, data_zone=DataZone.LIVE_OBSERVATION)

    _, _, svc = _setup_store(tmp_path, "mtf_sec")
    with pytest.raises(SecurityViolationError, match="封存"):
        svc.query_derived_history(
            exchange="binance", market_type="spot", symbol="BTCUSDT",
            source_timeframe="1h", target_timeframe="4h",
            availability_basis="OBSERVED_LIVE",
            data_zone=DataZone.SEALED_HOLDOUT,
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
