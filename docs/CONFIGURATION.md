# CONFIGURATION.md — 配置管理与生效机制

- **三层配置体系**：
  1. `AGENTS.md`：约束 Agent 行为边界。
  2. `config/{rules,markets,risk,research}.yaml`：默认基线与待审批草案。
  3. PostgreSQL `config_snapshots`：运行期唯一权威只读配置来源。
- **变更与生效机制**：
  - 首次启动调用 `ConfigService.bootstrap_initial_config()`，经 Pydantic v2 严格校验与哈希计算后写入 `v1`（`ACTIVE`）。
  - 后续变更必须由 `HUMAN_ADMIN` 显式审批（`is_human_approved=True`），AI 角色修改直接被 `PermissionGuard` 拒绝。
  - 每次变更保留完整历史快照（旧版本置为 `SUPERSEDED`），支持通过 `ConfigService.rollback_to_version()` 回滚至任意历史版本。
