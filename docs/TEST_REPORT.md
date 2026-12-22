# TEST_REPORT.md — PHASE 2.1 整改测试与覆盖率报告

- **分支与提交**：`feature/phase2-data-center`（基线 `794f7d1` -> 最新代码提交 `6c01a7c`）
- **本地执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite + DuckDB 2.0.1 + PyArrow 27.0.0（全部测试数据均为明确标记的测试 Fixture）

## 1. 本地测试结果
- **执行命令**：
  `.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`79 passed, 0 failed, 0 skipped`（耗时 5.58s）**
- **总覆盖率**：**`92%`**（`2096` 行语句，未覆盖 `163` 行）。

## 2. CI 验证状态
- `.github/workflows/ci.yml` 已启用 `feature/**` 分支自动触发，包含 `unit-and-sqlite-tests`、`postgres-16-integration`、`docker-compose-verification` 及 JUnit/Coverage 制品上传。
