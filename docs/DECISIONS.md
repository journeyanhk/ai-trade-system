# DECISIONS.md — 架构与技术决策记录

| 编号 | 决策事项 | 选型与原因 | 状态 |
| :--- | :--- | :--- | :--- |
| ADR-001 | 跨 PG/SQLite 测试兼容层 | 采用 SQLAlchemy 2.0 + Alembic + 自定义 `UTCDatetime`，在生产 Docker 使用 PostgreSQL 16，同时允许无 PG 服务的本地开发机通过持久化 SQLite 完整运行 Alembic 迁移与闭环测试。 | 已采纳 |
| ADR-002 | 防篡改审计日志 | `audit_logs` 引入单调 `seq_no` + SHA-256 `prev_hash`/`record_hash` 链式校验，任何事后篡改均可被 `verify-audit` 检出。 | 已采纳 |
| ADR-003 | 精度与比例强约束 | `core/types.py` 显式禁止 `float` 与 `None` 传入账本，禁止 `>1` 的百分比数值混入小数比例。 | 已采纳 |
