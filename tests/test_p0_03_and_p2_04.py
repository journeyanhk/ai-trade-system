"""P0-03 风险配置硬上限/跨字段/精度/边界值与 P2-04 执行占位状态回归测试。"""

from __future__ import annotations

import shutil
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from bot.paper.adapters import PaperOrderIntent, create_execution_adapter
from core.config_schema import ConfigValidationError, load_and_validate_config_dir


def _copy_config_and_mutate_risk(tmp_path: Path, mutator) -> Path:
    cfg_dir = tmp_path / "config"
    shutil.copytree("./config", cfg_dir)
    risk_path = cfg_dir / "risk.yaml"
    data = yaml.safe_load(risk_path.read_text(encoding="utf-8"))
    mutator(data)
    risk_path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return cfg_dir


@pytest.mark.parametrize(
    "field,bad_value",
    [
        ("max_single_symbol_exposure_ratio", "0.21"),
        ("max_single_strategy_exposure_ratio", "0.16"),
        ("max_total_exposure_ratio", "0.51"),
        ("max_correlated_group_exposure_ratio", "0.31"),
        ("max_concurrent_positions", 4),
        ("daily_loss_circuit_breaker_ratio", "0.025"),
        ("drawdown_circuit_breaker_ratio", "0.11"),
        ("default_leverage", "2"),
        ("default_risk_per_trade_ratio", "-0.001"),
        ("max_single_symbol_exposure_ratio", "0"),
        ("max_risk_per_trade_ratio", "NaN"),
        ("max_risk_per_trade_ratio", "Infinity"),
        ("default_risk_per_trade_ratio", "0.0025123"),  # 超出 6 位小数精度
    ],
)
def test_p0_03_risk_hard_ceilings_and_invalid_values_rejected(tmp_path: Path, field: str, bad_value):
    def mutate(d):
        d["risk_limits"][field] = bad_value

    cfg_dir = _copy_config_and_mutate_risk(tmp_path, mutate)
    with pytest.raises(ConfigValidationError):
        load_and_validate_config_dir(cfg_dir)


def test_p0_03_missing_required_risk_field_rejected(tmp_path: Path):
    def mutate(d):
        del d["risk_limits"]["max_total_exposure_ratio"]

    cfg_dir = _copy_config_and_mutate_risk(tmp_path, mutate)
    with pytest.raises(ConfigValidationError):
        load_and_validate_config_dir(cfg_dir)


def test_p0_03_cross_field_constraints_rejected(tmp_path: Path):
    # 单标的敞口(0.20) > 高相关组敞口(0.18) 违反跨字段约束
    def mutate(d):
        d["risk_limits"]["max_correlated_group_exposure_ratio"] = "0.18"
        d["risk_limits"]["max_single_symbol_exposure_ratio"] = "0.20"

    cfg_dir = _copy_config_and_mutate_risk(tmp_path, mutate)
    with pytest.raises(ConfigValidationError, match="单标的最大敞口不得超过高相关组最大敞口"):
        load_and_validate_config_dir(cfg_dir)


def test_p0_03_exact_boundary_values_accepted(tmp_path: Path):
    # 全部取 V2.2 允许的精确上限值应通过
    def mutate(d):
        d["risk_limits"]["default_risk_per_trade_ratio"] = "0.005"
        d["risk_limits"]["max_risk_per_trade_ratio"] = "0.005"
        d["risk_limits"]["max_total_planned_risk_ratio"] = "0.01"
        d["risk_limits"]["max_single_strategy_exposure_ratio"] = "0.15"
        d["risk_limits"]["max_single_symbol_exposure_ratio"] = "0.20"
        d["risk_limits"]["max_correlated_group_exposure_ratio"] = "0.30"
        d["risk_limits"]["max_total_exposure_ratio"] = "0.50"
        d["risk_limits"]["max_concurrent_positions"] = 3

    cfg_dir = _copy_config_and_mutate_risk(tmp_path, mutate)
    bundle = load_and_validate_config_dir(cfg_dir)
    assert bundle.risk.risk_limits.max_total_exposure_ratio == Decimal("0.500000")


def test_p2_04_execution_adapters_return_disabled_or_not_implemented():
    intent = PaperOrderIntent(
        account_id="A_SPOT",
        symbol="BTCUSDT",
        side="BUY",
        quantity=Decimal("0.01"),
        price=Decimal("90000"),
        strategy_version_id="stv_1",
        trace_id="trc_1",
    )
    paper_res = create_execution_adapter("paper").submit_order(intent)
    assert paper_res["status"] == "EXECUTION_DISABLED"

    replay_res = create_execution_adapter("paper_replay").submit_order(intent)
    assert replay_res["status"] == "NOT_IMPLEMENTED"
