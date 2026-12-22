# SECURITY.md — 安全边界与权限模型

- **Paper Only 硬锁**：`AppSettings`、`RulesFileConfig`、`PermissionGuard.assert_paper_only` 与 `create_execution_adapter` 四重拦截拒绝任何 `live` 模式。
- **生产凭据校验（P1-04）**：非开发环境（`app_env` 非 `dev/development/test`）启动时强制拒绝默认或弱 `ADMIN_API_TOKEN`（<16位）及默认 PostgreSQL 密码。
- **统一接口鉴权与脱敏**：`/status`、`/accounts`、`/config/*`、`/risk/kill-switch`、`/audit`、`/ui` 统一要求 `X-Admin-Token` 或 `Bearer Token`；公开 `/health` 与 `/readiness` 不暴露内部数据库异常堆栈。
- **四区防泄漏分离（P1-06）**：`HUNTER_AGENT` / `STRATEGIST_AGENT` / `ANALYST_AGENT` 严禁访问 `Sealed Holdout`；`VERIFIER_AGENT` 仅可读取聚合审查报告，禁止自由读取原始封存测试集；仅 `VALIDATION_RUNNER`、`SYSTEM_CORE` 与 `HUMAN_ADMIN` 可受控访问原始封存集，且全部记录 `holdout_access_log`。
- **防篡改与并发审计（P1-03）**：`audit_logs` 采用 `audit_chain_head` 事务锁协调 + SHA-256 链式哈希 + `event_id` 幂等去重。
