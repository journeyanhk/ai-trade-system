# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 — FINAL ACCEPTANCE GATES (FINAL-GATE-01 / FINAL-GATE-02 / FINAL-P1) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **第四次审查基线**：`e2c040823669647e32ab41cc9879babd149b58a3`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**137 passed, 0 failed, 0 skipped**（耗时 `21.86s`，`85 warnings`）
- **总覆盖率**：**`TOTAL 4053 419 90%`**（4053 条语句，419 条未覆盖）
- **新增最终验收门槛回归 (`tests/test_phase2_3_final_gates.py`)**：6 个测试函数全部通过，完整覆盖 `FINAL-GATE-01` Case 1~5、`FINAL-GATE-02` 正式调度进程 OS 互斥锁与 `FINAL-P1` 持久化统计口径。

### 2. 性能基准与 `NOT RUN` 说明
- **已实测**：10,000 根写入耗时 `6.760s`（`1479.3 rows/s`）、2,000 根重放 `1.280s`、峰值内存 `6.76 MB`、Parquet `1.41 MB`、索引 `8.96 MB`、全历史扫描次数 `0`。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测；跨进程共享 HTTP 请求权重预算（已采用 `FINAL-GATE-02` 单一正式调度进程锁替代）；多年实盘历史全量下载。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
