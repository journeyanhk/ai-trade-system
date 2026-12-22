# CHANGELOG.md — 变更日志

## [0.1.1] - 2026-12-22 (PHASE 1.1 审查整改)
- **P0-01**：新增 `OperationalReadinessService`，移除硬编码 `allow_new_risk=True`，Kill Switch 缺失视为阻断。
- **P0-02**：新增数据库级部分唯一索引 `uq_config_active_per_scope`、并发审批锁、哈希校验与已初始化无 `ACTIVE` 保护。
- **P0-03**：补全 V2.2 全部风险硬上限、跨字段约束与超精度拒绝。
- **P0-04**：新增不回退 SQLite 的 PostgreSQL 16 集成测试与 GitHub Actions CI（PG16 + Docker Compose）。
- **P1-01~P1-07 & P2-01~P2-05**：完善 AI 预算预占结算、月度增量分区 Parquet、审计链并发锁、生产凭据校验、只读/初始化分离、ValidationRunner vs AI Verifier 隔离、备份恢复脚本、依赖分离、可配置 Compose 与覆盖率报告。

## [0.1.0] - 2026-12-22 (PHASE 1)
- 初始化 V2.2 基础设施、Alembic 初始迁移、核心模型、测试与文档。
