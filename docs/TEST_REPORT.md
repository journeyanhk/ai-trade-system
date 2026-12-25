# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 — INDEPENDENT REVIEW PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **复现测试 Commit**：`eaf416f`（修复前 `BF-01`~`BF-18`：**6 failed, 1 passed**）
- **修复提交序列**：`65bd332` -> `a1a609e` -> `b2c84c5`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**122 passed, 0 failed, 0 skipped**（总覆盖率 **90%**，3614 语句覆盖 3252）。
- **新增验收矩阵 (`tests/test_phase2_3_review_fixes.py`)**：完整覆盖 `BF-01` ~ `BF-18`（零全历史扫描、索引重建、`A05→A30→B30` 与 `A30→A05→B30`、底层跨版本观察冲突、多线程幂等、双进程并发、临时/未提交/孤儿/跨月崩溃隔离、服务端权重准入、共享短/长 429 与 418 冷却、游标保护、覆盖/完整性/研究资格分离、10,000 根批量写入与重放）。

### 2. 10,000 根性能基准实测（百万级基准 `NOT RUN`）
- 10,000 根写入耗时 `6.760s`（`1479.3 rows/s`）、2,000 根重放 `1.280s`、峰值内存 `6.76 MB`、Parquet `1.41 MB`、索引 `8.96 MB`、全历史扫描次数 `0`。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
