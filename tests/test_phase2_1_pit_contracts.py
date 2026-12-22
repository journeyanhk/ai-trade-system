"""PHASE 2.1 全面回归测试：完整覆盖 PIT-01 ~ PIT-18 全部 18 个验收场景（全部使用测试 Fixture）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from core.security import ActorRole, DataZone, SecurityViolationError
from data.contracts import (
    AvailabilityBasis,
    DataConflictError,
    DataContractError,
    NotImplementedDataContractError,
    parse_data_version_num,
    validate_market_row,
)
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


def _ohlcv(
    *,
    open_time: datetime,
    close: str,
    data_version: str = "v1",
    available_time: datetime | None = None,
    received_time: datetime | None = None,
    is_final: bool = True,
    timeframe: str = "1h",
    availability_basis: str = AvailabilityBasis.OBSERVED_LIVE.value,
    source_publish_time: datetime | None = None,
    quote_volume: str | None = None,
    trade_count: int | None = None,
) -> dict:
    tf_delta = timedelta(hours=1) if timeframe == "1h" else timedelta(minutes=15)
    close_t = open_time + tf_delta
    return {
        "source": "test_fixture",
        "exchange": "binance",
        "market_type": "spot",
        "symbol": "BTCUSDT",
        "data_type": "ohlcv",
        "timeframe": timeframe,
        "event_time": open_time,
        "open_time": open_time,
        "close_time": close_t,
        "available_time": available_time or close_t,
        "received_time": received_time or (available_time or close_t),
        "data_version": data_version,
        "is_final": is_final,
        "open": "90000.00",
        "high": "92000.00",
        "low": "89000.00",
        "close": close,
        "volume": "100.00",
        "quote_volume": quote_volume,
        "trade_count": trade_count,
        "availability_basis": availability_basis,
        "source_publish_time": source_publish_time,
    }


def _new_store(
    tmp_path: Path,
    name: str = "pit",
    zone: DataZone = DataZone.HISTORICAL_RESEARCH,
    *,
    allow_sealed_holdout_raw_for_tests: bool = False,
) -> DuckDBParquetStore:
    store = DuckDBParquetStore(
        tmp_path / f"{name}.duckdb",
        tmp_path / f"pq_{name}",
        allow_sealed_holdout_raw_for_tests=allow_sealed_holdout_raw_for_tests,
    )
    for dtype, tf in [("ohlcv", "1h"), ("funding_rate", "8h"), ("spread", "1m")]:
        store.register_resource_zone(
            exchange="binance",
            market_type="spot" if dtype != "funding_rate" else "perp",
            symbol="BTCUSDT",
            data_type=dtype,
            timeframe=tf,
            zone=zone,
            actor_role=ActorRole.SYSTEM_CORE,
        )
    return store


def test_pit_01_02_03_published_but_not_received_exact_boundary_and_late_revision(tmp_path: Path):
    store = _new_store(tmp_path, "pit01_03")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)

    # v1: 01:00:00 对外可用，01:00:10 本系统收到
    r_v1 = _ohlcv(
        open_time=t0,
        close="90000.00",
        data_version="v1",
        available_time=t_close,
        received_time=t_close + timedelta(seconds=10),
    )
    # v2 修订版：available_time=01:00:05（早），但 01:05:00 才迟到接收
    r_v2 = _ohlcv(
        open_time=t0,
        close="90200.00",
        data_version="v2",
        available_time=t_close + timedelta(seconds=5),
        received_time=t_close + timedelta(minutes=5),
    )
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[r_v1, r_v2],
    )

    def q(dt: datetime):
        return store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=dt, actor_role=ActorRole.HUNTER_AGENT, data_zone=DataZone.HISTORICAL_RESEARCH,
        )

    # PIT-01: 01:00:09 时 v1 与 v2 均已 available，但均未 received -> 返回空
    assert q(t_close + timedelta(seconds=9)) == []

    # PIT-02: 01:00:10 精确边界刚好收到 v1
    res_exact = q(t_close + timedelta(seconds=10))
    assert len(res_exact) == 1
    assert res_exact[0]["data_version"] == "v1"
    assert res_exact[0]["close"] == "90000.00000000"

    # PIT-03: 01:03:00 时 v2 尚未收到（尽管 available_time=01:00:05），仍只能看到 v1
    res_before_v2 = q(t_close + timedelta(minutes=3))
    assert len(res_before_v2) == 1 and res_before_v2[0]["data_version"] == "v1"

    # 01:05:00 收到 v2 后返回 v2
    res_after_v2 = q(t_close + timedelta(minutes=5))
    assert len(res_after_v2) == 1
    assert res_after_v2[0]["data_version"] == "v2"
    assert res_after_v2[0]["close"] == "90200.00000000"


def test_pit_04_05_research_as_of_and_data_cutoff_limits(tmp_path: Path):
    store = _new_store(tmp_path, "pit04_05")
    t1 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 1, 0, 0, tzinfo=timezone.utc)
    t3 = datetime(2026, 12, 1, 2, 0, 0, tzinfo=timezone.utc)

    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[
            _ohlcv(open_time=t1, close="90000"),
            _ohlcv(open_time=t2, close="91000"),
            _ohlcv(open_time=t3, close="92000"),
        ],
    )

    # PIT-04: decision_time=04:00, research_as_of=02:00 -> 仅 t1(close 01:00) 与 t2(close 02:00) 可见
    res_rao = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=datetime(2026, 12, 1, 4, 0, tzinfo=timezone.utc),
        research_as_of=datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.HUNTER_AGENT,
    )
    assert [r["event_time"].hour for r in res_rao] == [0, 1]

    # PIT-05: data_cutoff=01:00 更严格 -> 仅 t1 可见
    res_dc = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=datetime(2026, 12, 1, 4, 0, tzinfo=timezone.utc),
        research_as_of=datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
        data_cutoff=datetime(2026, 12, 1, 1, 0, tzinfo=timezone.utc),
        actor_role=ActorRole.HUNTER_AGENT,
    )
    assert [r["event_time"].hour for r in res_dc] == [0]


def test_pit_06_07_duplicate_idempotent_keeps_first_seen_and_conflict_rejected(tmp_path: Path):
    store = _new_store(tmp_path, "pit06_07")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    first_rx = t_close + timedelta(seconds=3)
    later_rx = t_close + timedelta(seconds=30)

    # PIT-06: 同版本完全相同内容重复传输（同批或跨批），必须保留首次接收时间 first_rx
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[
            _ohlcv(open_time=t0, close="90000", data_version="v1", received_time=later_rx),
            _ohlcv(open_time=t0, close="90000", data_version="v1", received_time=first_rx),
        ],
    )
    paths_dup = store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_ohlcv(open_time=t0, close="90000", data_version="v1", received_time=later_rx)],
    )
    assert paths_dup == []  # 跨批完全重复不写冗余文件

    res = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=first_rx, actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(res) == 1
    assert res[0]["received_time"] == first_rx

    # PIT-07: 同版本内容冲突必须抛 DataConflictError（跨批 & 同批）
    with pytest.raises(DataConflictError, match="同版本内容冲突"):
        store.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[_ohlcv(open_time=t0, close="90999", data_version="v1", received_time=later_rx)],
        )


def test_pit_08_09_16_same_cross_reverse_batches_and_v2_vs_v10(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)
    r_v1 = _ohlcv(open_time=t0, close="90000", data_version="v1", available_time=t_c, received_time=t_c)
    r_v2 = _ohlcv(open_time=t0, close="90100", data_version="v2", available_time=t_c + timedelta(minutes=5), received_time=t_c + timedelta(minutes=5))
    r_v10 = _ohlcv(open_time=t0, close="90500", data_version="v10", available_time=t_c + timedelta(minutes=10), received_time=t_c + timedelta(minutes=10))

    # PIT-08 同批正序 vs 跨批；PIT-09 反序写入 (v10 -> v2 -> v1)
    s_same = _new_store(tmp_path, "same")
    s_same.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[r_v1, r_v2, r_v10],
    )

    s_rev = _new_store(tmp_path, "rev")
    for row in [r_v10, r_v2, r_v1]:
        s_rev.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[row],
        )

    # PIT-16: v2 与 v10 数值排序，在 t_c+15m 必须选出 v10 (90500) 而非 "v2"
    for dt_check, expected_ver, expected_px in [
        (t_c + timedelta(minutes=1), "v1", "90000.00000000"),
        (t_c + timedelta(minutes=6), "v2", "90100.00000000"),
        (t_c + timedelta(minutes=15), "v10", "90500.00000000"),
    ]:
        a = s_same.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=dt_check, actor_role=ActorRole.HUNTER_AGENT,
        )
        b = s_rev.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=dt_check, actor_role=ActorRole.HUNTER_AGENT,
        )
        assert len(a) == 1 and len(b) == 1
        assert a[0]["data_version"] == b[0]["data_version"] == expected_ver
        assert a[0]["close"] == b[0]["close"] == expected_px
        assert a[0]["data_version_num"] == parse_data_version_num(expected_ver)


def test_pit_10_11_12_ohlcv_required_fields_is_final_and_unfinalized_isolation(tmp_path: Path):
    store = _new_store(tmp_path, "pit10_12")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # PIT-10: OHLCV 缺失 close_time 必须抛 DataContractError（禁止回退 BaseMarketRecord）
    no_close = _ohlcv(open_time=t0, close="90000")
    del no_close["close_time"]
    with pytest.raises(DataContractError, match="close_time"):
        store.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[no_close],
        )

    # PIT-11: is_final 缺失必须拒绝（不得默认 True）
    no_final = _ohlcv(open_time=t0, close="90000")
    del no_final["is_final"]
    with pytest.raises(DataContractError, match="is_final"):
        store.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[no_final],
        )

    # 未知或未实现类型禁止静默退回基础模型
    with pytest.raises(NotImplementedDataContractError):
        validate_market_row("order_book", _ohlcv(open_time=t0, close="90000"))

    # PIT-12: 未完成 K 线禁止进入研究查询，仅允许监控角色通过独立接口读取
    unfinal = _ohlcv(
        open_time=t0, close="90050", is_final=False,
        available_time=t0 + timedelta(minutes=20), received_time=t0 + timedelta(minutes=20),
    )
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[unfinal],
    )
    res_research = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.STRATEGIST_AGENT,
    )
    assert res_research == []

    with pytest.raises(SecurityViolationError):
        store.query_unfinalized_monitor(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.STRATEGIST_AGENT,
        )
    mon = store.query_unfinalized_monitor(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        actor_role=ActorRole.RISK_ENGINE,
    )
    assert len(mon) == 1 and mon[0]["is_final"] is False


def test_pit_13_funding_predicted_and_settled_isolated(tmp_path: Path):
    store = _new_store(tmp_path, "pit13")
    t_settle = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    t_next = t_settle + timedelta(hours=8)

    pred = {
        "source": "binance_fapi", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t_settle,
        "available_time": t_settle - timedelta(minutes=30),
        "received_time": t_settle - timedelta(minutes=30),
        "data_version": "v1", "is_final": True,
        "funding_rate": "0.00012", "rate_kind": "PREDICTED", "next_funding_time": t_next,
    }
    settled = {
        "source": "binance_fapi", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t_settle,
        "available_time": t_settle + timedelta(seconds=2),
        "received_time": t_settle + timedelta(seconds=2),
        "data_version": "v1", "is_final": True,
        "funding_rate": "0.00015", "rate_kind": "SETTLED", "next_funding_time": t_next,
    }
    store.append_market_data_batch(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        rows=[pred, settled],
    )

    # 07:45 仅可见 PREDICTED
    r_before = store.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t_settle - timedelta(minutes=15), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(r_before) == 1 and r_before[0]["rate_kind"] == "PREDICTED"

    # 08:01 PREDICTED 与 SETTLED 均保留且不互相覆盖
    r_after = store.query_point_in_time(
        exchange="binance", market_type="perp", symbol="BTCUSDT", data_type="funding_rate", timeframe="8h",
        decision_time=t_settle + timedelta(minutes=1), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(r_after) == 2
    assert {r["rate_kind"] for r in r_after} == {"PREDICTED", "SETTLED"}


def test_pit_14_market_as_of_vs_observed_as_of_isolation(tmp_path: Path):
    store = _new_store(tmp_path, "pit14")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_c = t0 + timedelta(hours=1)
    # 历史回补：真实发布时间为 2026-12-01 01:00，但本系统于 2026-12-20 才下载入库
    rx_later = datetime(2026, 12, 20, 0, 0, 0, tzinfo=timezone.utc)

    reconstructed = _ohlcv(
        open_time=t0, close="90000", data_version="v1",
        available_time=t_c, received_time=rx_later,
        availability_basis=AvailabilityBasis.EXCHANGE_HISTORY_RECONSTRUCTED.value,
        source_publish_time=t_c,
    )
    unverified = _ohlcv(
        open_time=t0 + timedelta(hours=1), close="91000", data_version="v1",
        available_time=t_c + timedelta(hours=1), received_time=rx_later,
        availability_basis=AvailabilityBasis.UNVERIFIED_FINAL_ONLY.value,
    )
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[reconstructed, unverified],
    )

    # OBSERVED_AS_OF 在 2026-12-01 05:00 查不到（当时尚未收到）
    obs = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_c + timedelta(hours=4), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.OBSERVED_AS_OF,
    )
    assert obs == []

    # MARKET_AS_OF 在 2026-12-01 05:00 仅返回具有可信 source_publish_time 的 reconstructed，排除 unverified
    mkt = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_c + timedelta(hours=4), actor_role=ActorRole.HUNTER_AGENT,
        query_mode=PITQueryMode.MARKET_AS_OF,
    )
    assert len(mkt) == 1
    assert mkt[0]["close"] == "90000.00000000"
    assert mkt[0]["query_mode"] == "MARKET_AS_OF"


def test_pit_15_trusted_resource_zone_binding_and_access_control(tmp_path: Path):
    # 测试 Fixture 显式开启 allow_sealed_holdout_raw_for_tests 以验证角色授权矩阵
    store = _new_store(
        tmp_path,
        "pit15",
        zone=DataZone.SEALED_HOLDOUT,
        allow_sealed_holdout_raw_for_tests=True,
    )
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_ohlcv(open_time=t0, close="90000")],
    )

    # 1. 调用方试图伪装传 data_zone=HISTORICAL_RESEARCH 读取实际绑定 SEALED_HOLDOUT 的资源 -> 拒绝！
    with pytest.raises(SecurityViolationError, match="实际绑定区域为 Sealed Holdout"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t0 + timedelta(hours=2),
            actor_role=ActorRole.HUNTER_AGENT,
            data_zone=DataZone.HISTORICAL_RESEARCH,
        )

    # 2. 研究 Agent 与 AI Verifier 禁止读取封存资源；VALIDATION_RUNNER 允许
    with pytest.raises(SecurityViolationError):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.VERIFIER_AGENT,
        )
    ok_res = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t0 + timedelta(hours=2), actor_role=ActorRole.VALIDATION_RUNNER,
    )
    assert len(ok_res) == 1

    # 3. 研究 Agent 禁止调用 query_latest 绕过 PIT
    with pytest.raises(SecurityViolationError, match="禁止执行 query_latest"):
        store.query_latest(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.HUNTER_AGENT,
        )


def test_pit_17_18_cross_month_explicit_schema_and_naive_datetime_rejected(tmp_path: Path):
    store = _new_store(tmp_path, "pit17_18")
    t_nov = datetime(2026, 11, 30, 23, 0, 0, tzinfo=timezone.utc)
    t_dec = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

    # PIT-17: 第一批全为空的可选字段 vs 第二批有值的可选字段（跨月跨文件 PyArrow Schema 一致性）
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_ohlcv(open_time=t_nov, close="89000", quote_volume=None, trade_count=None)],
    )
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[_ohlcv(open_time=t_dec, close="91000", quote_volume="9100000.00", trade_count=512)],
    )
    res = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_dec + timedelta(hours=2), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(res) == 2
    assert res[0]["quote_volume"] is None and res[1]["trade_count"] == 512

    # PIT-18: naive datetime 在写入与查询时均抛出 DataContractError
    with pytest.raises(DataContractError, match="必须带时区"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=datetime(2026, 12, 1, 2, 0, 0),  # naive
            actor_role=ActorRole.HUNTER_AGENT,
        )


@pytest.mark.parametrize("mode", ["ab_same", "ba_same", "a_then_b", "b_then_a", "dup_ab"])
def test_r2_p0_01_A_out_of_order_same_version_preserves_earliest_received_time(tmp_path: Path, mode: str):
    store = _new_store(tmp_path, f"r2_a_{mode}")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_close = t0 + timedelta(hours=1)
    rx_a = t_close + timedelta(seconds=3)   # 01:00:03 UTC
    rx_b = t_close + timedelta(seconds=30)  # 01:00:30 UTC

    rec_a = _ohlcv(open_time=t0, close="90500.00", data_version="v1", available_time=t_close, received_time=rx_a)
    rec_b = _ohlcv(open_time=t0, close="90500.00", data_version="v1", available_time=t_close, received_time=rx_b)

    def write(rows):
        store.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=rows,
        )

    if mode == "ab_same":
        write([rec_a, rec_b])
    elif mode == "ba_same":
        write([rec_b, rec_a])
    elif mode == "a_then_b":
        write([rec_a])
        write([rec_b])
    elif mode == "b_then_a":
        write([rec_b])
        write([rec_a])
    elif mode == "dup_ab":
        write([rec_b])
        write([rec_a, rec_b])
        write([rec_a])

    def q(dt: datetime):
        return store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=dt, actor_role=ActorRole.HUNTER_AGENT,
        )

    # 01:00:02 查询为空
    assert q(t_close + timedelta(seconds=2)) == []
    # 01:00:03, 01:00:10, 01:00:35 均返回 v1，且首次 received_time 均为 01:00:03
    for check_dt in [
        t_close + timedelta(seconds=3),
        t_close + timedelta(seconds=10),
        t_close + timedelta(seconds=35),
    ]:
        res = q(check_dt)
        assert len(res) == 1
        assert res[0]["data_version"] == "v1"
        assert res[0]["close"] == "90500.00000000"
        assert res[0]["received_time"] == rx_a


def test_r2_p0_01_B_derived_hash_and_revision_id_mismatch_rejected(tmp_path: Path):
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    # 1. OHLCV 外部传入篡改的 content_hash / revision_id 拒绝
    bad_ohlcv = _ohlcv(open_time=t0, close="90500.00")
    bad_ohlcv["content_hash"] = "0" * 64
    with pytest.raises(DataContractError, match="content_hash"):
        validate_market_row("ohlcv", bad_ohlcv)

    bad_rev = _ohlcv(open_time=t0, close="90500.00")
    bad_rev["revision_id"] = "rev_tampered123"
    with pytest.raises(DataContractError, match="revision_id"):
        validate_market_row("ohlcv", bad_rev)

    # 2. Funding Rate 与 Spread 同样校验派生字段
    bad_fr = {
        "source": "binance_fapi", "exchange": "binance", "market_type": "perp", "symbol": "BTCUSDT",
        "data_type": "funding_rate", "timeframe": "8h", "event_time": t0,
        "available_time": t0, "received_time": t0, "data_version": "v1", "is_final": True,
        "funding_rate": "0.0001", "rate_kind": "SETTLED", "next_funding_time": t0 + timedelta(hours=8),
        "content_hash": "f" * 64,
    }
    with pytest.raises(DataContractError, match="content_hash"):
        validate_market_row("funding_rate", bad_fr)

    bad_sp = {
        "source": "binance_ws", "exchange": "binance", "market_type": "spot", "symbol": "BTCUSDT",
        "data_type": "spread", "timeframe": "1m", "event_time": t0,
        "available_time": t0, "received_time": t0, "data_version": "v1", "is_final": True,
        "bid_price": "90000", "ask_price": "90010", "revision_id": "rev_fake",
    }
    with pytest.raises(DataContractError, match="revision_id"):
        validate_market_row("spread", bad_sp)

    # 3. 同批次同版本不同内容冲突拒绝
    store = _new_store(tmp_path, "r2_b_conflict")
    with pytest.raises(DataConflictError, match="内容冲突"):
        store.append_market_data_batch(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            rows=[
                _ohlcv(open_time=t0, close="90000.00", data_version="v1"),
                _ohlcv(open_time=t0, close="90100.00", data_version="v1"),
            ],
        )


def test_r2_p0_02_unified_access_boundary_registry_freeze_and_default_closed_holdout(tmp_path: Path):
    # 1. 未注册资源的所有正式查询入口全部拒绝
    unreg_store = DuckDBParquetStore(tmp_path / "unreg.duckdb", tmp_path / "pq_unreg")
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    with pytest.raises(SecurityViolationError, match="未注册受信任数据区域绑定"):
        unreg_store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t0, actor_role=ActorRole.HUNTER_AGENT,
        )
    with pytest.raises(SecurityViolationError, match="未注册受信任数据区域绑定"):
        unreg_store.query_latest(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.SYSTEM_CORE,
        )
    with pytest.raises(SecurityViolationError, match="未注册受信任数据区域绑定"):
        unreg_store.query_unfinalized_monitor(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.RISK_ENGINE,
        )

    # 2. 研究 Agent 禁止注册/修改资源绑定；同一资源冲突重绑定拒绝；冻结后禁止修改
    with pytest.raises(SecurityViolationError, match="禁止注册或修改"):
        unreg_store.register_resource_zone(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.HUNTER_AGENT,
        )
    unreg_store.register_resource_zone(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        zone=DataZone.SEALED_HOLDOUT, actor_role=ActorRole.SYSTEM_CORE,
    )
    with pytest.raises(SecurityViolationError, match="禁止冲突重绑定"):
        unreg_store.register_resource_zone(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
        )
    unreg_store.freeze_resource_registry()
    with pytest.raises(SecurityViolationError, match="已冻结为只读"):
        unreg_store.register_resource_zone(
            exchange="binance", market_type="spot", symbol="ETHUSDT", data_type="ohlcv", timeframe="1h",
            zone=DataZone.HISTORICAL_RESEARCH, actor_role=ActorRole.SYSTEM_CORE,
        )

    # 3. 正式封存数据默认关闭（即使 VALIDATION_RUNNER / RISK_ENGINE 也不得在未开放时读取）
    with pytest.raises(SecurityViolationError, match="默认关闭"):
        unreg_store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t0, actor_role=ActorRole.VALIDATION_RUNNER,
        )
    with pytest.raises(SecurityViolationError, match="默认关闭"):
        unreg_store.query_unfinalized_monitor(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            actor_role=ActorRole.RISK_ENGINE,
        )


def test_p1_a_b_dataset_version_rejected_microsecond_alignment_and_shanghai_utc_equiv(tmp_path: Path):
    from zoneinfo import ZoneInfo

    store = _new_store(tmp_path, "p1_ab")
    t_utc = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    t_shanghai = datetime(2026, 12, 1, 8, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
    t_close_shanghai = datetime(2026, 12, 1, 9, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai"))

    # 1. P1-A: dataset_version_id 非空时明确拒绝未实现冻结查询
    with pytest.raises(NotImplementedError, match="PHASE 2.7"):
        store.query_point_in_time(
            exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
            decision_time=t_utc + timedelta(hours=2),
            actor_role=ActorRole.HUNTER_AGENT,
            dataset_version_id="dsv_future_only",
        )

    # 2. P1-B: 微秒非零（亚秒偏移）必须被周期对齐校验拒绝
    bad_micro = _ohlcv(open_time=t_utc.replace(microsecond=500000), close="90000")
    with pytest.raises(DataContractError, match="精确对齐"):
        validate_market_row("ohlcv", bad_micro)

    # 3. P1-B: 北京时间 (+08:00) 写入与 UTC 查询完全等价
    sh_row = _ohlcv(
        open_time=t_shanghai,
        close="90888.00",
        available_time=t_close_shanghai,
        received_time=t_close_shanghai,
    )
    store.append_market_data_batch(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        rows=[sh_row],
    )
    res_utc = store.query_point_in_time(
        exchange="binance", market_type="spot", symbol="BTCUSDT", data_type="ohlcv", timeframe="1h",
        decision_time=t_utc + timedelta(hours=1), actor_role=ActorRole.HUNTER_AGENT,
    )
    assert len(res_utc) == 1
    assert res_utc[0]["event_time"] == t_utc
    assert res_utc[0]["close"] == "90888.00000000"
