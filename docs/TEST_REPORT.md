# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.4 — FIRST INDEPENDENT SOURCE REVIEW 整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **PHASE 2.3 验收基线**：`2f695cefa5637f429710ef28f614de61611d5653`（CI Run `51736996837`）
- **PHASE 2.4 首次审查基线**：`74075822b568f9c233da541d2fda1b957242e6a0`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **修复前**：新增 `tests/test_phase2_4_review_fixes.py` 执行结果为 **`4 failed in 1.09s`**。
- **修复后命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**149 passed, 0 failed, 0 skipped**（耗时 `23.18s`，`99 warnings`）
- **总覆盖率**：**`TOTAL 4616 459 90%`**（4616 条语句，459 条未覆盖）

### 2. 测试状态分类
- **PASS**：全量 149 项单元/SQLite/子进程恢复/并发测试（含 `MTF-01`~`22` 与 `MTF-R1-01`~`20`）。
- **FAIL / SKIPPED**：`0` / `0`。
- **NOT RUN**：`100,000` / `1,000,000` 规模离线压测（含 Outbox/WAL/Journal/Parquet/RSS）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算（由单一正式调度进程锁替代）。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 第二次独立增量源码 Review 复核。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
