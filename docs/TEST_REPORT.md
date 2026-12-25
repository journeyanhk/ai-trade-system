# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 — FINAL CLOSURE (CLOSE-01 / CLOSE-02) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **固定审查基线**：`dfabdb63ccf2798e386cd954d30488c4988652c7`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**140 passed, 0 failed, 0 skipped**（耗时 `21.60s`，`86 warnings`）
- **总覆盖率**：**`TOTAL 4099 420 90%`**（4099 条语句，420 条未覆盖）
- **新增关闭回归 (`tests/test_phase2_3_closure.py`)**：`CLOSE-01-A`、`CLOSE-01-B`、`CLOSE-02-A`、`CLOSE-02-B` 全部通过。
- **同步对齐**：`tests/test_phase2_3_third_review.py` 中 `R3-BF-09` 已对齐 `CLOSE-02` 非可绕过正式调度锁（两进程并发竞争时至少一个成功完成，另一个被 `SchedulerAlreadyRunningError` 明确拒绝）。

### 2. 明确 `NOT RUN` 与延期项目
- `100,000` / `1,000,000` 根 Fixture 压测（含 Outbox / SQLite WAL / Journal / Parquet / RSS 统计）：`NOT RUN`
- 跨进程共享 HTTP 请求权重预算：已由 `FINAL-GATE-02` / `CLOSE-02` 单一正式调度进程 OS 互斥锁替代（`NOT RUN`）
- 多年实盘历史全量下载：`NOT RUN`

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
