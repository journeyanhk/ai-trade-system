# RECOVERY.md — 备份、恢复与迁移回滚指南

## 1. 安全备份与恢复（P1-07）
- **备份**：`./scripts/backup_db.sh ./backups`（支持 `PG_DATABASE_URL`、`PG_CONTAINER` 或隔离 `SQLITE_DB_PATH`，自动执行 `gzip -t` 并生成 `.sha256` 校验文件）。
- **恢复**：`./scripts/restore_db.sh <backup_file.gz> [--force]`（校验 `.sha256` 与 `gzip -t`、非空目标保护需显式 `--force`、PostgreSQL 启用 `ON_ERROR_STOP=1`、恢复后自动核对 `paper_accounts` 行数）。

## 2. 数据库迁移与回滚（Alembic）
- **升级至最新**：`alembic upgrade head`
- **回滚上一版本**：`alembic downgrade -1`
- **回滚至空库**：`alembic downgrade base`

## 3. 服务重启恢复协议
- 重启后严格根据 `system_bootstrap_state` 区分 `FIRST_INITIALIZATION`、`NORMAL_RESTART`、`INCOMPLETE_STATE` 与 `RECOVERY_REQUIRED`；已初始化库缺失配置、账户或 Kill Switch 时拒绝自动重建或解除熔断。
- 关键依赖或核心状态缺失时 `/readiness` 返回 `503`，`execution_enabled=False`、`allow_new_risk=False`、`risk_reduction_available=False`（PHASE 1 未实现执行器，但风控策略层 `risk_reduction_permitted=True` 不禁止未来减仓）。
