# TEST_REPORT.md — PHASE 2.2 测试与覆盖率报告

- **分支**：`feature/phase2-data-center`
- **本地执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite + DuckDB 2.0.1 + PyArrow 27.0.0

## 1. 本地全量 `pytest` 结果
- **执行命令**：
  `.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`92 passed, 0 failed, 0 skipped`**
- **覆盖率**：`92%`（`2322` 行语句，已覆盖 PHASE 2.2 `ExchangeAdapter`、`BinancePublicAdapter` 限流退避、密钥拦截、预留交易所与 `TD-P2-01` 初始化冻结）。

## 2. Binance 公开接口实测探测
- 通过本地代理访问 Binance Spot & USDT-M Perp 公开端点（无密钥）：
  `LIVE_PUBLIC_PROBE_OK: spot_klines=2, latest_close=45400.78000000, spread=0.01000000, funding_count=2`（全部直接通过 PHASE 2.1 `validate_market_row` 契约校验）。
