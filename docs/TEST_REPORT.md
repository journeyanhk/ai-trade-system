# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — FIFTH INDEPENDENT SOURCE REVIEW (MINIMAL FINAL CLOSURE) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`b065406b7d5414bd6122e44fd14dcbf1f2127e9c`（CI Run `51797366204`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 前置失败回归证据
- 恢复原始 `test_final_fail_08_all_out_of_range_short_page_must_not_complete`（against `b065406`）：**`1 failed in 0.92s`**。
- 新增 `tests/test_phase2_5_fifth_regressions.py`（against `b065406`）：**`3 failed in 0.53s`**。

### 2. 单次完整本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q
  ```
- **真实结果**：**`234 passed, 0 failed, 0 skipped`**（耗时 `28.35s`，`102 warnings`）
- **总覆盖率**：**`TOTAL 6043 598 90%`**（6043 条语句，598 条未覆盖）

### 3. 测试状态分类
- **PASS**：单次全量 234 项（含原始 Mock HTTP #8 越界拒绝、多次恢复 `UNKNOWN` 持续性、`PARTIAL_PENDING_FINAL` 恢复完成、`run_oi_backfill()` 端到端、证明 A→B 血缘重开审计、二维权重+次数限频）。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 第六次独立增量源码 FINAL CLOSURE REVIEW 复核。

### 4. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
