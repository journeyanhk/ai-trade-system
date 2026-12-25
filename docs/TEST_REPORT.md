# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — PERPETUAL MARKET DATA AND FUNDING COST FOUNDATIONS 测试结果

- **代码分支**：`feature/phase2-data-center`
- **PHASE 2.4 验收基线**：`336faa5c79a321e0523d8d37983f039e05bab998`（CI Run `51757251514`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**172 passed, 0 failed, 0 skipped**（耗时 `24.71s`，`96 warnings`）
- **总覆盖率**：**`TOTAL 5281 513 90%`**（5281 条语句，513 条未覆盖）

### 2. 测试状态分类
- **PASS**：全量 172 项单元/SQLite/并发/恢复测试（含既有 PHASE 1–2.4 全部回归与新增 `DERIV-01`~`36`）。
- **FAIL / SKIPPED**：`0` / `0`。
- **NOT RUN**：真实 Binance 衍生品公开端点低频实网探测；`100,000` / `1,000,000` 根规模离线压测；多年实盘历史全量下载。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.5 独立源码 Review 复核。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
