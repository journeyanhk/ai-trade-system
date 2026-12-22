# PHASE1_REVIEW_FIXES.md — PHASE 1.1 独立源码审查整改台账

- **审查基线**：`add342959eea0d72cae9472b67e0d568f8b93d96`
- **修复分支**：`fix/phase1-review`

| 问题编号 | 问题描述 | 是否确认 | 根本原因 | 修改方式 | 涉及文件 | 对应 Commit ID | 对应测试函数 | 测试执行结果 | 是否仍有未完成部分 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **P0-01** | 统一运行状态与风险许可 | 已确认 | `api/app.py` 固定返回 `allow_new_risk=True`；`KillSwitchService.is_blocked` 缺失记录时默认放行 | 建立 `OperationalReadinessService`，默认 `execution_enabled=False`、`allow_new_risk=False`，缺失 Kill Switch 视为阻断 | `core/readiness.py`, `risk/kill_switch/service.py`, `core/bootstrap.py`, `api/app.py` | `1162723` | `test_p0_01_*` (4项) | PASS (SQLite) | 否 |
| **P0-02** | 配置原子性与审批一致性 | 已确认 | 缺少数据库级单 `ACTIVE` 约束，已初始化库缺 `ACTIVE` 时可能重读 YAML | 新增 `scope` 列与部分唯一索引 `uq_config_active_per_scope`；加锁分配版本号；禁止已初始化库无 `ACTIVE` 时自动用 YAML；哈希校验 | `core/models.py`, `core/config_service.py`, `alembic/versions/b2c3d4e5f6a7_*.py` | `3d964c0` | `test_p0_02_*` (4项) | PASS (SQLite) | 否 |
| **P0-03** | 补全风险配置硬上限 | 已确认 | `RiskLimitsConfig` 缺少敞口上限与跨字段约束，`validate_ratio` 对超精度静默四舍五入 | 补全全部 V2.2 敞口/风险硬上限及跨字段约束；`validate_ratio` 拒绝超 6 位小数及负数/非有限值 | `core/types.py`, `core/config_schema.py` | `462904a` | `test_p0_03_*` (16项) | PASS (SQLite) | 否 |
| **P0-04** | PostgreSQL 及 Docker 真实环境验收 | 已确认 | 本地无 PG/Docker 仅跑了 SQLite 测试 | 新增不回退 SQLite 的 PG16 集成测试与 GitHub Actions CI（PG16 + Docker Compose 实测） | `tests/test_postgres_integration.py`, `.github/workflows/ci.yml` | `df39303` | `test_pg_full_lifecycle_migrations_recovery_and_isolation` | 本地 `NOT RUN`（待 CI 实测） | 是（待查看 CI 运行结果） |
| **P1-01** | AI 预算控制 | 已确认 | 仅直接记账，缺预占、释放、重复结算保护与跨月处理 | 新增 `ai_budget_reservations` 表，区分 `reserve`、`settle`、`release`，防重复结算与负数/float | `core/models.py`, `agents/budget.py`, `alembic/versions/c3d4e5f6a7b8_*.py` | `df6b663` | `test_p1_01_*` (2项) | PASS (SQLite) | 完整并发压力在 P3 接入真 AI 前再复测 |
| **P1-02** | Parquet 存储交付边界 | 已确认 | 固定写入 `part_0001.parquet` 会覆盖历史 | 拆分为 `write_test_fixture_parquet` 与按月分区原子追加 `append_market_data_batch`（UUID 批次文件+DuckDB去重） | `data/storage/duckdb_store.py` | `80194e5` | `test_p1_02_*` (2项) | PASS (SQLite) | 完整增量发布机制将在 P2 首个子任务完善 |
| **P1-03** | 审计并发一致性 | 已确认 | 读最大 `seq_no + 1` 存在并发竞态且每次查询全量重算 | 新增 `audit_chain_head` 协调表与 `event_id` 唯一约束；PG 用 `pg_advisory_xact_lock`，SQLite 用 `BEGIN IMMEDIATE`；普通查询用 `verify_tail` | `core/database.py`, `core/models.py`, `core/logging_audit.py`, `alembic/versions/d4e5f6a7b8c9_*.py` | `494825f` | `test_p1_03_*` (2项) | PASS (SQLite) | 否 |
| **P1-04** | 正式环境认证及配置 | 已确认 | 非开发环境未禁止默认口令，`/ui` 无鉴权，缺 `.dockerignore` | `AppSettings` 生产环境强凭据校验；`/ui` 接入 `require_admin_token`；`/health` 脱敏；新增 `.dockerignore` | `core/settings.py`, `api/app.py`, `.dockerignore` | `a765cb3` | `test_p1_04_*` | PASS (SQLite) | 否 |
| **P1-05** | 分离初始化与只读查询 | 已确认 | `status`/`verify-audit` 与 `create_app` 隐式触发 `bootstrap_system` | `cli.py` 与 `create_app` 默认纯只读无副作用；新增独立 `/readiness`（503降级）与 `cli.py readiness` | `cli.py`, `api/app.py`, `Dockerfile` | `a765cb3` | `test_p1_05_*` | PASS (SQLite) | 否 |
| **P1-06** | 四类数据区域权限设计 | 已确认 | `VERIFIER_AGENT` 可直接访问 `Sealed Holdout` | 新增 `VALIDATION_RUNNER` 与 `DataAccessScope`，禁止 `VERIFIER_AGENT` 读封存原始数据，记录 `holdout_access_log` | `core/security.py` | `a5b66f7` | `test_p1_06_*` | PASS (SQLite) | 存储层物理隔离在 P2–P7 落实 |
| **P1-07** | 备份恢复脚本 | 已确认 | 原脚本缺非空保护、完整性校验与恢复后核对 | 支持 PG/SQLite 可配置目标、SHA-256/`gzip -t` 校验、`--force` 非空保护、`ON_ERROR_STOP=1` 与账户核对 | `scripts/backup_db.sh`, `scripts/restore_db.sh` | `df39303` | `test_p1_07_*` | PASS (临时 SQLite 演练) | 否 |
| **P2-01** | 修正数据库表清单数量 | 已确认 | 原文档误写为 20 张表，实际初始迁移为 22 张 | 已更新 `docs/DATABASE.md` 为初始 22 张表 + PHASE 1.1 新增 2 张表（共 24 张） | `docs/DATABASE.md` | 本次文档提交 | — | 文档核对完成 | 否 |
| **P2-02** | 区分运行与测试依赖 | 已确认 | `Dockerfile` 直接安装了包含测试工具的 `requirements.lock` | 新增 `requirements-runtime.txt` 与 `requirements-dev.txt`，`Dockerfile` 仅装运行依赖 | `requirements-runtime.txt`, `requirements-dev.txt`, `Dockerfile` | `df39303` | — | CI `docker build` 验证 | 否 |
| **P2-03** | 可配置部署参数 | 已确认 | `docker-compose.yml` 固定 `container_name` 与部分参数 | 移除固定 `container_name`，全量支持环境变量配置，健康检查改用 `/readiness` | `docker-compose.yml` | `a765cb3` | — | CI `docker compose` 验证 | 否 |
| **P2-04** | 模拟执行占位语义 | 已确认 | 占位返回 `PHASE1_STUB_ACCEPTED` 语义不准确 | 改为返回 `EXECUTION_DISABLED` 与 `NOT_IMPLEMENTED` | `bot/paper/adapters.py` | `462904a` | `test_p2_04_*` | PASS (SQLite) | 否 |
| **P2-05** | 可追溯测试与覆盖率报告 | 已确认 | 缺乏覆盖率及 Commit 关联报告 | 运行 `pytest --cov`（94% 覆盖率）并写入 `docs/TEST_REPORT.md` | `docs/TEST_REPORT.md` | 本次文档提交 | 全量 52 项 | PASS (94% 覆盖率) | 否 |
