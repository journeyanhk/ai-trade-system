# ARCHITECTURE.md — 系统架构设计 (V2.2)

- **架构风格**：模块化单体（Modular Monolith）+ Docker Compose 服务与资源隔离。
- **核心分层**：
  - `core/`：配置快照服务、精度/时间工具、防篡改链式审计、权限守卫、数据库/健康检查。
  - `data/`：行情采集与 DuckDB/Parquet 时序存储。
  - `mood/`：确定性市场状态机。
  - `strategies/`：结构化策略定义、注册表、生命周期状态机与确定性解析引擎。
  - `lab/`：回测、Walk-Forward、独立封存测试与基准模块。
  - `portfolio/` & `risk/`：三账户隔离、风险原子预占、确定性风控墙与 Kill Switch。
  - `bot/`：模拟执行（`PaperExecutionAdapter` / `HistoricalReplayAdapter`）、对账与断线恢复。
  - `agents/`：研究型 Agent 与 AI 预算账本。
  - `api/` & `frontend/`：鉴权 REST 接口与中文管理后台（PHASE 1 提供 `/health`、`/status`、`/ui` 等只读状态页）。
