# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 — THIRD INDEPENDENT SOURCE REVIEW (FINAL LIMITED CORRECTNESS PATCH) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **三次审查基线**：`b8df82bbb66ce4fc4ec5317b03e5b4963c70f45c`
- **复现测试 Commit**：`bffb686`（修复前 `R3-BF-01`~`11`：**4 failed in 0.69s**）
- **修复提交序列**：`2fcbe08` -> `286ce44` -> `7779889`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**131 passed, 0 failed, 0 skipped**（耗时 `18.86s`，`86 warnings`）
- **总覆盖率**：**`TOTAL 3937 411 90%`**（3937 条语句，411 条未覆盖）
- **新增回归 (`tests/test_phase2_3_third_review.py`)**：`R3-BF-01` ~ `R3-BF-11` 全部通过。

### 2. 性能基准与 `NOT RUN` 说明
- **已实测**：10,000 根写入耗时 `6.760s`（`1479.3 rows/s`）、2,000 根重放 `1.280s`、峰值内存 `6.76 MB`、Parquet `1.41 MB`、索引 `8.96 MB`、全历史扫描次数 `0`。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测；跨进程共享 HTTP 请求权重预算；多年实盘历史全量下载。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
