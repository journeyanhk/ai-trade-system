# TEST_REPORT.md — PHASE 1.2 测试与覆盖率报告

- **分支与提交**：`fix/phase1-review`（基线 `add3429` -> PHASE 1.1 `413589f` -> PHASE 1.2 代码提交 `1574106`）
- **本地执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite 持久化测试库 + DuckDB 2.0.1 + PyArrow

## 1. 本地 SQLite 与单元测试结果
- **执行命令**：
  `pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`63 passed, 0 failed, 0 skipped`（耗时 3.87s）**
- **总覆盖率**：**`93%`**（`1678` 行语句，未覆盖 `112` 行，主要为 PostgreSQL 专属并发锁分支及 CLI `uvicorn.run` 入口）。

## 2. PostgreSQL 16、老库升级、备份恢复与 Docker Compose 结果
- **本地状态**：**`NOT RUN`**（本机无 Docker 与 PostgreSQL 服务，且 `tests/test_postgres_integration.py` 在 `CI=true` 缺变量时强制 `FAIL`，本地缺变量时 `SKIPPED` 绝不回退 SQLite）。
- **GitHub Actions CI 状态**：已配置全部 3 个必需 Job（`unit-and-sqlite-tests`、`postgres-16-integration`、`docker-compose-verification`），包含 JUnit XML / Coverage XML 产物上传，实际运行结果见推送后的 GitHub Actions Run 链接。
