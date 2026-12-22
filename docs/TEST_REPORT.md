# TEST_REPORT.md — PHASE 1.1 测试与覆盖率报告

- **分支与基线**：`fix/phase1-review`（基线 `add3429` -> 最新代码提交 `df39303`）
- **执行环境**：macOS / Python 3.14.2 (`.venv`) / SQLite 持久化测试库 + DuckDB 2.0.1 + PyArrow

## 1. SQLite 与单元测试结果
- **执行命令**：
  `pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing`
- **结果**：**`52 passed, 0 failed, 0 skipped`（耗时 3.29s）**
- **总覆盖率**：**`94%`**（共 1549 行语句，未覆盖 88 行，主要集中在 PostgreSQL `with_for_update()` 分支、CLI `uvicorn.run` 入口及 `core/settings.py` 默认兜底路径）。

## 2. PostgreSQL 16 与 Docker Compose 测试状态
- **本地执行状态**：**`NOT RUN`**（本机未安装 Docker 与 PostgreSQL 服务，且集成测试 `tests/test_postgres_integration.py` 严格禁止回退 SQLite）。
- **CI 自动化验证**：已配置 `.github/workflows/ci.yml`（`postgres:16-alpine` 服务容器 + `docker compose build/up/restart` 实测），将在推送至 GitHub 后自动执行。

## 3. 原 18 项验收要求对应关系
1. 干净环境启动 -> `test_01_and_02_clean_start_and_alembic_migration` (`PASS`)
2. 数据库初始化及迁移 -> `test_01_and_02_clean_start_and_alembic_migration` + Alembic 4 迁移 (`PASS`)
3. 配置正常加载 -> `test_03_valid_config_load_and_hash` (`PASS`)
4. 错误配置拒绝 -> `test_04_invalid_config_rejected` (`PASS`)
5. 超限风险配置拒绝 -> `test_05` + `test_p0_03_*` (`PASS`)
6. 尝试启用实盘模式拒绝 -> `test_06_live_mode_rejected_everywhere` (`PASS`)
7. A/B/C 账户隔离 -> `test_07_08_09` + `test_state_recovery_and_isolation_exact_scenario` (`PASS`)
8. 重复初始化不产生重复账户 -> `test_07_08_09` + `test_state_recovery_and_isolation_exact_scenario` (`PASS`)
9. 账户及配置重启恢复 -> `test_07_08_09` + `test_state_recovery_and_isolation_exact_scenario` (`PASS`)
10. 百分比与金额精度 -> `test_10_decimal_and_ratio_precision` + `test_p0_03` (`PASS`)
11. UTC 及北京时间日界线 -> `test_11_utc_and_shanghai_daily_cutoff` (`PASS`)
12. 配置历史版本保留 -> `test_12_config_history_and_rollback` + `test_p0_02_*` (`PASS`)
13. Kill Switch 状态持久化 -> `test_13_kill_switch_persistence_and_human_reset` + `test_p0_01_*` (`PASS`)
14. AI 预算 80% 及 100% 边界 -> `test_14_ai_budget_80_and_100_boundaries` + `test_p1_01_*` (`PASS`)
15. 未授权修改拒绝 -> `test_15` + `test_p1_06_*` (`PASS`)
16. 审计日志完整性 -> `test_16` + `test_p1_03_*` (`PASS`)
17. 数据库异常安全降级 -> `test_17` + `test_p0_01` + `test_p1_05` (`PASS`)
18. 最小闭环 & API 鉴权 & DuckDB -> `test_18` + `test_p1_02_*` + `test_p1_04_*` (`PASS`)
