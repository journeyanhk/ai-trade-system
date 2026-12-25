# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.4 — FINAL LIMITED ACCEPTANCE GATES 测试结果

- **代码分支**：`feature/phase2-data-center`
- **三次审查基线**：`fba91dbda32237341156a15a70019231ed67d943`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **修复前**：`pytest tests/test_phase2_4_final_gates.py` → **`5 failed, 1 passed in 1.34s`**。
- **修复后命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**167 passed, 0 failed, 0 skipped**（耗时 `24.72s`，`90 warnings`）
- **总覆盖率**：**`TOTAL 4747 460 90%`**（4747 条语句，460 条未覆盖）

### 2. 测试状态分类
- **PASS**：全量 167 项单元/SQLite/真实文件锁/真实 SQLite `BEGIN IMMEDIATE` 写事务竞争/旧库升级/子进程精确比对重启测试（含 `MTF-01`~`22`、`MTF-R1-01`~`20`、`MTF-R2-01`~`12` 与 `MTF-FINAL-01`~`06`）。
- **FAIL / SKIPPED**：`0` / `0`。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测（正式多年历史归档前门槛）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 最终关闭复核。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
