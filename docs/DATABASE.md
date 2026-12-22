# DATABASE.md — 数据库设计与迁移说明

- **权威业务库**：PostgreSQL 16（本地无 PG 服务时兼容持久化 SQLite 测试后端，通过 Alembic 管理迁移）。
- **初始迁移版本**：`a8d8de4e9b06_initial_v22_schema.py`（支持 `alembic upgrade head` 与 `alembic downgrade base`）。
- **核心表清单（20 张）**：
  - 配置与审批：`config_snapshots`, `approval_requests`, `asset_universe_versions`
  - 账户与风控：`paper_accounts`, `kill_switch_states`, `risk_budget_snapshots`, `risk_reservations`, `risk_reservation_events`, `risk_events`
  - 审计与监控：`audit_logs`, `system_heartbeats`, `ai_budget_usage`
  - 实验与防泄漏：`dataset_versions`, `data_snapshots`, `research_experiments`, `strategy_trials`, `experiment_metrics`, `rejection_reasons`, `benchmark_runs`, `holdout_access_log`
  - 策略生命周期：`strategy_registry`, `strategy_versions`
- **时序研究库**：Parquet 分区文件 + DuckDB 查询引擎（保留 7 个必填溯源时间字段）。
