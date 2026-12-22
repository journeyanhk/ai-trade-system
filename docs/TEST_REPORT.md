# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.2 — FINAL REVIEW PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **最新代码测试 Commit**：`4e9df2c`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**104 passed, 0 failed, 0 skipped**（总覆盖率 **92%**，2769 语句覆盖 2543）。
- **新增专项回归覆盖**：
  - `tests/test_phase2_2_final_review.py`：完整覆盖 `R2-EX-01` ~ `R2-EX-15`（`A → B → A` 修订、连续重复、反序早观察证据保护、`UNVERIFIED_FINAL_ONLY` 后补可信观察、`quote_volume`/`trade_count` 变更、Funding 多次观察恢复旧值、live 时钟修正/安全窗口/TTL 过期/503 降级、Funding 单条/周期变化 `unknown`、正式初始化后 4h Funding 读取、查询权限矩阵、未完成缓存受控副本与分区校验、`exchangeInfo` 非 `TRADING`/NaN/缺失标的状态、超长 `Retry-After` 非阻塞冷却及空响应探测非零退出码）。

### 2. Binance 公开接口实测探测
- **执行命令**：`PYTHONPATH=. .venv/bin/python scripts/probe_binance_public.py`
- **真实结果**：`overall_status="SUCCESS"`（退出码 `0`），7 项探测全部 `status="SUCCESS"`、`contract_valid=true`、`expected_result_valid=true`；`/fapi/v1/fundingRate` 实测推导 `8h`，`/fapi/v1/premiumIndex` 忠实标为 `unknown`。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 本地无 Docker / PostgreSQL 服务，本地忽略 `test_postgres_integration.py`，由 GitHub Actions CI 执行全量零跳过验证（见最新交付报告）。
