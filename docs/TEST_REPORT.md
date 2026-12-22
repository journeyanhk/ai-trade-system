# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.2 — INDEPENDENT REVIEW PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **最新测试 Commit**：`58b644bb17ed1d06705bedaa14cc5b19339e7895`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**98 passed, 0 failed, 0 skipped**（总覆盖率 **92%**，2649 语句覆盖 2429）。
- **新增回归覆盖**：
  - `tests/test_phase2_2_review_fixes.py`：完整覆盖 `EX-01` ~ `EX-18`（历史终值不伪造首次发布时间、未验证终值排除出严格 PIT 与 `query_latest`、连续未完成缓存隔离、收盘转正与修订版本 `v1/v2` 分配、跨收盘边界保护、时钟偏差检查、异常 `closeTime` 拒绝、Funding 历史与 `INDICATIVE` 隔离及 4h 周期识别、`exchangeInfo` 缺字段校验、HTTP 418 冷却/429 重试/非法 JSON/代理脱敏、大小写敏感周期拒绝 `"1M"`、`TD-P2-01` 正式启动/重启无 YAML/异常降级）。
  - `tests/test_phase2_2_exchange_adapters.py`：适配 `observation_mode="live"`、`PERPETUAL` 与 `INDICATIVE` 契约，5 项核心测试全部通过。

### 2. Binance 公开接口实测探测
- **执行命令**：`PYTHONPATH=. .venv/bin/python scripts/probe_binance_public.py`
- **真实结果**：Spot/Perp `/api/v3/klines`、`/fapi/v1/klines`、`/api/v3/ticker/bookTicker`、`/fapi/v1/ticker/bookTicker`、`/fapi/v1/fundingRate`、`/fapi/v1/premiumIndex`、`/api/v3/exchangeInfo` & `/fapi/v1/exchangeInfo` 共 7 项探测全部返回 `status="SUCCESS"` 且 `contract_valid=true`。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 本地未安装 Docker 与 PostgreSQL 服务，本地跳过 `test_postgres_integration.py`，由 GitHub Actions CI 自动执行全量零跳过验证（结果见交付汇报）。
