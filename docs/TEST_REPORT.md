# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.5 — SIXTH INDEPENDENT INCREMENTAL SOURCE REVIEW (TARGETED CLOSURE) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`d1e1e1683a65522c7d311005c74d4509037bde1b`（CI Run `51899869217`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 前置失败回归证据
- `tests/test_phase2_5_sixth_regressions.py`（修复前 against `d1e1e16`）：**`6 failed in 0.42s`**；修复后全部保持原样通过。

### 2. 单次完整本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q
  ```
- **真实结果**：**`244 passed, 0 failed, 0 skipped`**（耗时 `27.61s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 6051 593 90%`**（6051 条语句，593 条未覆盖）

### 3. 测试状态分类
- **PASS**：单次全量 244 项（含证明关联延迟提交、混合越界满页拒绝、规范化 `funding_event_id` 统一、`OpeningFlatProof.effective_to` 强制、默认二维共享预算阻断 HTTP、原始 OI Parquet 重开直读、三重事前 Funding 观察 PIT 及跨日月逐字段重算）。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 下一次独立定向关闭复核。

### 4. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
