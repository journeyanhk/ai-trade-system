# SECURITY.md — 安全边界与权限模型

- **Paper Only 硬锁**：
  - `AppSettings`、`RulesFileConfig`、`PermissionGuard.assert_paper_only` 与 `create_execution_adapter` 四重校验拒绝任何 `live` 模式。
  - 不存储、不读取任何真实交易所私钥。
- **权限角色（`ActorRole`）**：`SYSTEM_CORE`, `RISK_ENGINE`, `EXECUTION_BOT`, `HUNTER_AGENT`, `STRATEGIST_AGENT`, `VERIFIER_AGENT`, `ANALYST_AGENT`, `HUMAN_ADMIN`。
- **防数据泄漏**：`HUNTER_AGENT` / `STRATEGIST_AGENT` / `ANALYST_AGENT` 严禁访问 `Sealed Holdout` 区域；`VERIFIER_AGENT` 仅拥有只读验证权限。
- **防篡改审计**：`audit_logs` 采用 SHA-256 链式哈希（`prev_hash` -> `record_hash`），可通过 `cli.py verify-audit` 检验完整性。
- **接口鉴权与网络隔离**：受保护管理接口强制校验 `X-Admin-Token`；Docker Compose 中 PostgreSQL 仅绑定内部网络 `internal_net`，不暴露公网端口。
