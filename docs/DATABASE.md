# DATABASE.md — 数据库设计与迁移说明

- **权威业务库**：PostgreSQL 16（本地无 PG 服务时支持持久化 SQLite 测试后端，通过 Alembic 管理迁移）。
- **迁移链（Alembic）**：
  1. `a8d8de4e9b06`：初始 V2.2 架构（22 张核心业务表）
  2. `b2c3d4e5f6a7`：`P0-02` 为 `config_snapshots` 增加 `scope` 与部分唯一索引 `uq_config_active_per_scope`
  3. `c3d4e5f6a7b8`：`P1-01` 新增 `ai_budget_reservations` 表与 `ai_budget_usage.reservation_id` 唯一外键
  4. `d4e5f6a7b8c9`：`P1-03` 新增 `audit_chain_head` 协调表与 `audit_logs.event_id` 唯一约束
  5. `e5f6a7b8c9d0`：`R2-P0-01` 新增 `system_bootstrap_state` 持久化初始化标记表
  6. `f6a7b8c9d0e1`：`R2-P0-03` 将 `config_snapshots` 唯一约束升级为 `(scope, version_num)` 组合唯一
- **完整业务表清单（共 25 张）**：
  - 配置与审批（3）：`config_snapshots`, `approval_requests`, `asset_universe_versions`
  - 账户与风控（6）：`paper_accounts`, `kill_switch_states`, `risk_budget_snapshots`, `risk_reservations`, `risk_reservation_events`, `risk_events`
  - 审计与系统状态（4）：`audit_logs`, `audit_chain_head`, `system_bootstrap_state`, `system_heartbeats`
  - AI 预算（2）：`ai_budget_reservations`, `ai_budget_usage`
  - 实验与防泄漏（8）：`dataset_versions`, `data_snapshots`, `research_experiments`, `strategy_trials`, `experiment_metrics`, `rejection_reasons`, `benchmark_runs`, `holdout_access_log`
  - 策略生命周期（2）：`strategy_registry`, `strategy_versions`
- **时序研究库**：Parquet 月度不可变分区文件 + DuckDB 查询引擎。
