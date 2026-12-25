# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.2 — FINAL PIT REPLAY PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **复现测试 Commit**：`1d97874`
- **修复实现 Commit**：`bbb961c`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. R3-EX-01 ~ R3-EX-06 修复前后对比 (`tests/test_phase2_2_pit_replay_patch.py`)
- **修复前 (`1d97874`)**：**5 failed, 1 passed**（`R3-EX-01`、`R3-EX-02`、`R3-EX-03`、`R3-EX-05`、`R3-EX-06` 均精准复现失败；`R3-EX-04` 单版本早观察保持通过）。
- **修复后 (`bbb961c`)**：**6 passed in 1.07s**（`R3-EX-01` ~ `R3-EX-06` 全部通过）。

### 2. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**110 passed, 0 failed, 0 skipped**（总覆盖率 **92%**，2797 语句覆盖 2568）。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 本地无 Docker / PostgreSQL 服务，本地忽略 `test_postgres_integration.py`，由 GitHub Actions CI 执行全量零跳过验证（见交付报告）。
