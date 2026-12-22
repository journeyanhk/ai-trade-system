# HANDOVER.md — 阶段交接文档 (PHASE 1 -> PHASE 2)

- **当前阶段**：PHASE 1（项目规则与基础设施）已完成并验证通过。
- **关键入口**：
  - CLI：`.venv/bin/python cli.py {bootstrap|status|verify-audit|serve}`
  - Web 状态页：启动 `serve` 后访问 `http://127.0.0.1:8000/ui` 或 `/health`
  - 自动化测试：`.venv/bin/pytest`
- **已知技术债务**：
  1. 本机未安装 Docker 与 PostgreSQL 服务，当前本地测试在持久化 SQLite 后端上完成；部署至云端/本地 Docker 后需在 PostgreSQL 16 上执行一次 `alembic upgrade head` 与 `pytest` 回归。
  2. `Dockerfile` 与 `docker-compose.yml` 已按 4 vCPU / 8GB RAM 规范编写，待宿主机具备 Docker 环境后执行 `docker compose up -d` 实测。
- **下一阶段建议**：获得批准后进入 PHASE 2（数据中心），实现 `ExchangeAdapter`、Binance 现货/永续公开行情采集、缺口检测与 Parquet/DuckDB 历史复现。
