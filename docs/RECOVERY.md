# RECOVERY.md — 备份、恢复与迁移回滚指南

## 1. 数据库备份与恢复（Docker PostgreSQL）
- **备份**：`./scripts/backup_db.sh ./backups`（生成 gzip 压缩 SQL 转储）。
- **恢复**：`./scripts/restore_db.sh ./backups/aitradersys_<TIMESTAMP>.sql.gz`。

## 2. 数据库迁移与回滚（Alembic）
- **升级至最新**：`.venv/bin/alembic upgrade head`
- **回滚上一版本**：`.venv/bin/alembic downgrade -1`
- **回滚至空库**：`.venv/bin/alembic downgrade base`

## 3. 服务重启恢复协议
- 服务重启后自动从数据库读取 `ACTIVE` 配置快照、`paper_accounts`（含 `peak_equity` 与 `daily_start_equity`）及 `kill_switch_states`，不重置权益高点或熔断状态。
- 数据库不可达时系统启动进入 `DEGRADED` 模式，拒绝新增任何风险。
