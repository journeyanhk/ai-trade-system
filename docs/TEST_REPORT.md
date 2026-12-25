# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — THIRD INDEPENDENT INCREMENTAL SOURCE REVIEW 整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`ec5da2bf5c47dc16784c493b343675aca262a330`（CI Run `51771294552`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 前置失败回归证据
- `tests/test_phase2_5_r3_regressions.py`（修复前 against `ec5da2b`）：**`9 failed in 1.30s`**；修复后：**`9 passed in 0.57s`**。

### 2. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term
  ```
- **真实结果**：**211 passed, 0 failed, 0 skipped**（耗时 `25.72s`，`84 warnings`）
- **总覆盖率**：**`TOTAL 5958 622 90%`**（5958 条语句，622 条未覆盖）

### 3. 测试状态分类
- **PASS**：全量 211 项单元/SQLite/Mock HTTP→Parquet→PIT/真实子进程 `os._exit(9)` 崩溃恢复/跨进程调度锁竞争测试。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 第四次独立增量源码 Review 复核。

### 4. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
