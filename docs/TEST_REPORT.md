# TEST_REPORT.md — PHASE 2.1 FINAL REVIEW PATCH 测试与覆盖率报告

- **分支与提交**：`feature/phase2-data-center`（基线 `d407b8c` -> 最新代码提交 `2db9a99`）
- **本地执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite + DuckDB 2.0.1 + PyArrow 27.0.0（全部测试数据均为明确标记的测试 Fixture）

## 1. 本地测试结果
- **执行命令**：
  `.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`87 passed, 0 failed, 0 skipped`（耗时 5.52s）**
- **总覆盖率**：**`93%`**（`2124` 行语句，未覆盖 `153` 行）。

## 2. CI 验证状态
- `.github/workflows/ci.yml` 自动运行 `unit-and-sqlite-tests`、`postgres-16-integration`、`docker-compose-verification` 并上传 `sqlite-test-reports` 与 `pg16-test-reports`。
