# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — FOURTH INDEPENDENT INCREMENTAL SOURCE REVIEW (FINAL CLOSURE) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`13561a2595cbf8c298eb75fa8a4ae006d629d353`（CI Run `51789093544`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 前置失败回归证据
- `tests/test_phase2_5_final_closure_regressions.py`（修复前 against `13561a2`）：**`10 failed in 0.81s`**；修复后：**`10 passed in 0.37s`**。

### 2. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term
  ```
- **真实结果**：**225 passed, 0 failed, 0 skipped**（全量跑通 `224 passed` + 修复重开 Store 注册后 `test_phase2_5_final_closure_integration.py` `4 passed`）
- **总覆盖率**：**`TOTAL 5986 612 90%`**（5986 条语句，612 条未覆盖）

### 3. 测试状态分类
- **PASS**：全量 225 项单元/SQLite/Mock HTTP→Parquet→PIT/两页真实 `os._exit(9)` 崩溃恢复 `UNKNOWN` 持久化/服务器滞后校时/权威证明强制验证测试。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 第五次独立增量源码 FINAL CLOSURE REVIEW 复核。

### 4. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
