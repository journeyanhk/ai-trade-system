# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 — SECOND INDEPENDENT REVIEW PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **复现测试 Commit**：`7572b9e`（修复前 `R2-BF-01`~`15`：**5 failed**）
- **修复提交序列**：`e9f716d` -> `e2af35f` -> `f5b7641`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**127 passed, 0 failed, 0 skipped**
- **新增回归 (`tests/test_phase2_3_second_review.py`)**：`R2-BF-01` ~ `R2-BF-15` 5 个测试函数全部通过，含真实子进程 `os._exit(9)` 崩溃后全新进程恢复成功证据。

### 2. 10,000 根性能基准实测（100k / 1M 基准 `NOT RUN`）
- 10,000 根写入耗时 `6.760s`（`1479.3 rows/s`）、2,000 根重放 `1.280s`、峰值内存 `6.76 MB`、Parquet `1.41 MB`、索引 `8.96 MB`、全历史扫描次数 `0`。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
