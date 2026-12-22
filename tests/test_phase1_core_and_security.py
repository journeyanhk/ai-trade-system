"""PHASE 1 核心校验、精度、时区、权限与 DuckDB/Parquet 测试。"""

from __future__ import annotations

import shutil
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from core.config_schema import ConfigValidationError, load_and_validate_config_dir
from core.security import ActorRole, DataAccessScope, DataZone, PermissionGuard, SecurityViolationError
from core.settings import AppSettings, LiveTradingForbiddenError
from core.time_utils import shanghai_day_bounds_utc, shanghai_trading_day, to_shanghai
from core.types import PrecisionError, quantize_money, to_decimal, validate_ratio
from data.storage.duckdb_store import DuckDBParquetStore
from strategies.registry.lifecycle import StrategyLifecycleStatus, validate_lifecycle_transition
from bot.paper.adapters import create_execution_adapter


def test_03_valid_config_load_and_hash():
    bundle = load_and_validate_config_dir(Path("./config"))
    assert bundle.rules.system.trading_mode == "paper"
    assert bundle.risk.risk_limits.default_risk_per_trade_ratio == Decimal("0.002500")
    assert bundle.risk.risk_limits.max_risk_per_trade_ratio == Decimal("0.005000")
    assert len(bundle.compute_hash()) == 64


def test_04_invalid_config_rejected(tmp_path: Path):
    cfg_dir = tmp_path / "config"
    shutil.copytree("./config", cfg_dir)
    # 破坏 YAML 结构为非法类型
    (cfg_dir / "rules.yaml").write_text("- not_a_mapping\n", encoding="utf-8")
    with pytest.raises(ConfigValidationError):
        load_and_validate_config_dir(cfg_dir)


def test_05_excessive_risk_config_rejected(tmp_path: Path):
    cfg_dir = tmp_path / "config"
    shutil.copytree("./config", cfg_dir)
    risk_path = cfg_dir / "risk.yaml"
    data = yaml.safe_load(risk_path.read_text(encoding="utf-8"))
    data["risk_limits"]["max_risk_per_trade_ratio"] = "0.02"  # 超过 0.005 硬上限
    risk_path.write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ConfigValidationError, match="超限风险配置拒绝"):
        load_and_validate_config_dir(cfg_dir)


def test_06_live_mode_rejected_everywhere(tmp_path: Path):
    # 1. 环境变量尝试开启 live
    with pytest.raises(LiveTradingForbiddenError):
        AppSettings(trading_mode="live")

    # 2. 执行适配器尝试开启 live
    with pytest.raises(LiveTradingForbiddenError):
        create_execution_adapter("live")

    # 3. 配置文件尝试开启 live
    cfg_dir = tmp_path / "config"
    shutil.copytree("./config", cfg_dir)
    rules_path = cfg_dir / "rules.yaml"
    data = yaml.safe_load(rules_path.read_text(encoding="utf-8"))
    data["system"]["trading_mode"] = "live"
    rules_path.write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(LiveTradingForbiddenError):
        load_and_validate_config_dir(cfg_dir)


def test_10_decimal_and_ratio_precision():
    assert quantize_money("10000.123456789") == Decimal("10000.12345679")
    assert validate_ratio("0.0025") == Decimal("0.002500")

    # 禁止 float 混入账本
    with pytest.raises(PrecisionError):
        to_decimal(0.25, field_name="equity")

    # 禁止 None 静默替换为 0
    with pytest.raises(PrecisionError):
        to_decimal(None, field_name="equity")

    # 禁止百分比数值（如 25）混用为比例
    with pytest.raises(PrecisionError):
        validate_ratio("25", field_name="risk_ratio")


def test_11_utc_and_shanghai_daily_cutoff():
    # 2026-12-22 15:59:59 UTC == 2026-12-22 23:59:59 CST (北京时间)
    dt1 = datetime(2026, 12, 22, 15, 59, 59, tzinfo=timezone.utc)
    # 2026-12-22 16:00:00 UTC == 2026-12-23 00:00:00 CST (北京时间跨日)
    dt2 = datetime(2026, 12, 22, 16, 0, 0, tzinfo=timezone.utc)

    assert shanghai_trading_day(dt1).isoformat() == "2026-12-22"
    assert shanghai_trading_day(dt2).isoformat() == "2026-12-23"
    assert to_shanghai(dt2).hour == 0

    start_utc, end_utc = shanghai_day_bounds_utc(shanghai_trading_day(dt2))
    assert start_utc == datetime(2026, 12, 22, 16, 0, 0, tzinfo=timezone.utc)
    assert end_utc == datetime(2026, 12, 23, 16, 0, 0, tzinfo=timezone.utc)


def test_15_unauthorized_modifications_and_holdout_blocked():
    # AI 严禁修改风控配置
    with pytest.raises(SecurityViolationError):
        PermissionGuard.assert_can_approve_config_or_risk(
            ActorRole.STRATEGIST_AGENT, is_human_approved=True
        )
    # 人工未审批也拒绝
    with pytest.raises(SecurityViolationError):
        PermissionGuard.assert_can_approve_config_or_risk(
            ActorRole.HUMAN_ADMIN, is_human_approved=False
        )
    # Hunter / Strategist 严禁访问 Sealed Holdout
    with pytest.raises(SecurityViolationError):
        PermissionGuard.assert_data_zone_access(ActorRole.HUNTER_AGENT, DataZone.SEALED_HOLDOUT)
    with pytest.raises(SecurityViolationError):
        PermissionGuard.assert_data_zone_access(ActorRole.STRATEGIST_AGENT, DataZone.SEALED_HOLDOUT)
    # AI Verifier 禁止自由读取 Sealed Holdout 原始测试集，仅允许读聚合审查报告
    with pytest.raises(SecurityViolationError):
        PermissionGuard.assert_data_zone_access(
            ActorRole.VERIFIER_AGENT, DataZone.SEALED_HOLDOUT, DataAccessScope.RAW_DATASET
        )
    PermissionGuard.assert_data_zone_access(
        ActorRole.VERIFIER_AGENT, DataZone.SEALED_HOLDOUT, DataAccessScope.AGGREGATED_REVIEW_REPORT
    )
    # 确定性 Validation Runner 允许读取 Sealed Holdout 原始测试集
    PermissionGuard.assert_data_zone_access(
        ActorRole.VALIDATION_RUNNER, DataZone.SEALED_HOLDOUT, DataAccessScope.RAW_DATASET
    )

    # AI 不得直接将策略升级为 PAPER_APPROVED
    with pytest.raises(SecurityViolationError):
        validate_lifecycle_transition(
            StrategyLifecycleStatus.PENDING_APPROVAL,
            StrategyLifecycleStatus.PAPER_APPROVED,
            actor_role=ActorRole.STRATEGIST_AGENT,
            is_human_approved=False,
        )


def test_duckdb_and_parquet_contract(tmp_path: Path):
    store = DuckDBParquetStore(tmp_path / "test.duckdb", tmp_path / "parquet")
    now = datetime(2026, 12, 22, 8, 0, 0, tzinfo=timezone.utc)
    p = store.write_test_fixture_parquet(
        exchange="binance",
        market_type="spot",
        symbol="BTCUSDT",
        timeframe="1h",
        rows=[
            {
                "source": "test_fixture",
                "symbol": "BTCUSDT",
                "exchange": "binance",
                "event_time": now,
                "available_time": now,
                "received_time": now,
                "data_version": "v1",
                "close": "95000.00",
            }
        ],
    )
    assert store.query_parquet_count(p) == 1
    ok, err = store.check_health()
    assert ok is True and err is None
