# CHANGELOG.md — 变更日志

## [0.1.0] - 2026-12-22 (PHASE 1)
- 初始化项目目录结构、`AGENTS.md`、`pyproject.toml`、`requirements.lock` 与 `config/*.yaml`。
- 实现 `core/`（精度、时间、Paper Only 守卫、配置快照/回滚、防篡改审计、数据库与启动降级）。
- 实现 Alembic 初始迁移 `a8d8de4e9b06_initial_v22_schema.py`（20 张 V2.2 核心表）。
- 实现 A/B/C 隔离账户、Kill Switch 持久化、AI 预算账本、策略生命周期枚举与 DuckDB/Parquet 存储验证。
- 实现 FastAPI 状态服务（`/health`, `/status`, `/accounts`, `/config/*`, `/risk/kill-switch`, `/audit`, `/ui`）与 CLI 工具。
- 编写 `Dockerfile`、`docker-compose.yml`、备份恢复脚本与 14 份开发文档。
