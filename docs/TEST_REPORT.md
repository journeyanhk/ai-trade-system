# TEST_REPORT.md — PHASE 1.2 FINAL PATCH 测试与覆盖率报告

- **分支与基线**：`fix/phase1-review`（基线 `b92180f` -> R3 代码提交 `b4fb036`）
- **本地执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite 持久化测试库 + DuckDB 2.0.1 + PyArrow

## 1. 本地 SQLite 与单元测试结果
- **执行命令**：
  `pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`70 passed, 0 failed, 0 skipped`（耗时 4.80s）**
- **总覆盖率**：**`94%`**（`1695` 行语句，未覆盖 `109` 行，主要为 PostgreSQL 专属并发锁/临时库分支及 CLI `uvicorn.run` 入口）。

## 2. PostgreSQL 16、老库升级、备份恢复与 Docker Compose 结果
- **本地状态**：**`NOT RUN`**（本机无 Docker 与 PostgreSQL 服务，本地无 PG 连接时标记 `SKIPPED`，绝不回退 SQLite）。
- **GitHub Actions CI 状态**：由 `.github/workflows/ci.yml` 在隔离服务容器中运行 `unit-and-sqlite-tests`、`postgres-16-integration`（含动态临时空库测试、JUnit XML 零 `SKIPPED` 校验、老库升级、PG 备份恢复演练）与 `docker-compose-verification`，并上传 `sqlite-test-reports`（`junit-sqlite.xml`, `coverage.xml`）与 `pg16-test-reports`（`junit-pg16.xml`）。
