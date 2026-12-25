# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — SECOND INDEPENDENT INCREMENTAL SOURCE REVIEW 整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`83db863be65eb368f4c5437413c672c946ecf579`（CI Run `51762521373`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term
  ```
- **真实结果**：**195 passed, 0 failed, 0 skipped**（耗时 `25.91s`，`85 warnings`）
- **总覆盖率**：**`TOTAL 5787 575 90%`**（5787 条语句，575 条未覆盖）

### 2. 测试状态分类
- **PASS**：全量 195 项单元/SQLite/Mock HTTP→Parquet→PIT 端到端/子进程恢复测试（含 `DERIV-01`~`36`、`DERIV-R1` 与 `DERIV-R2-01`~`16` 独立函数矩阵）。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **NOT RUN**：`100k`/`1M` 根规模压测与多年历史全量下载。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.5 第三次独立增量源码 Review 复核。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
