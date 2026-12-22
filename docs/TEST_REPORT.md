# TEST_REPORT.md — PHASE 1 测试报告

- **执行时间**：2026-12-22 (UTC+8)
- **测试环境**：macOS / Python 3.14.2 (`.venv`) / 持久化 SQLite 测试库 + DuckDB 2.0.1 + PyArrow
- **测试命令**：`.venv/bin/pytest`
- **测试结果**：`16 passed, 0 failed, 0 skipped`（耗时 7.32s）
- **覆盖范围**：干净环境启动、Alembic 正反向迁移、正常/错误/超限配置校验、四重 Paper Only 拦截、A/B/C 隔离与幂等重启恢复、Decimal 与比例精度、UTC/北京时间 00:00 日界线、配置历史与回滚、Kill Switch 持久化、AI 预算 80%/100% 边界、未授权与 Holdout 越权拦截、审计链篡改检测、数据库不可用安全降级、FastAPI 鉴权与 `/ui` 状态页、DuckDB/Parquet 契约读写。
