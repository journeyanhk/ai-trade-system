# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.4 — SECOND INDEPENDENT SOURCE REVIEW (LIMITED CORRECTNESS PATCH) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **二次审查基线**：`5fe39914a491df0c0545f3556a07fb8065fb04cf`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **修复前**：`pytest tests/test_phase2_4_second_review.py` → **`11 failed, 1 passed in 2.04s`**。
- **修复后命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**161 passed, 0 failed, 0 skipped**（耗时 `24.02s`，`101 warnings`）
- **总覆盖率**：**`TOTAL 4709 465 90%`**（4709 条语句，465 条未覆盖）

### 2. 测试状态分类
- **PASS**：全量 161 项单元/SQLite/子进程恢复/同步并发测试（含 `MTF-01`~`22`、`MTF-R1-01`~`20` 与 `MTF-R2-01`~`12`）。
- **FAIL / SKIPPED**：`0` / `0`。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测（正式全量归档前门槛）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 第三次独立增量源码 Review 复核。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
