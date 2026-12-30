# PHASE 3 — MARKET HUNTER & UNIFIED AI GATEWAY

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase3-market-hunter`
- **开发基线（`main`）**：`c0cf98b7a0246b6c9d1bf02bc10d3e49cc332b5e`（PR #2 已合并 PHASE 2）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**离线 Mock 验证，未调用真实付费 LLM，保持 `Paper Only`**）

## 一、已完成模块
1. **`TD-02` / `R2-P1-01` 空月份 AI 预算并发预占保护**：
   - 新增 `AIBudgetMonthLock`（`ai_budget_month_locks`）表与 Alembic 迁移 `a1b2c3d4e5f7_td02_ai_budget_month_locks.py`。
   - `AIBudgetService.reserve_budget()` 原子创建当月锁行并在 PG 下 `SELECT ... FOR UPDATE` 串行化预占；已在 `tests/test_postgres_integration.py` 增加真实 PG16 双连接 `$30 + $30` vs `$50` 并发测试。
2. **统一 AI 网关（`agents/gateway.py`）**：
   - `LLMProvider` 抽象 + 确定性 `OfflineMockProvider`（无真实外部 API 与密钥读取）。
   - 按 `config/research.yaml` 路由 `simple_task` / `complex_research` / `independent_verification`。
   - 强制 `max_calls_per_task` 防无限循环；预占 → 调用 → 如实结算（或调用失败释放预占）；80% 告警 / 100% 硬停；禁止 `allow_ai_budget_auto_increase=True`。
3. **Market Hunter（`agents/hunter/`）**：
   - `models.py`：`AnomalySignal`、`ResearchHypothesis`、`HunterRunReport`（纯研究结构化模型，无下单/杠杆指令）。
   - `scanner.py`：确定性异常检测（`PRICE_JUMP`、`VOLUME_SURGE`、`FUNDING_EXTREME`），仅消费 `ReadOnlyResearchDataView`，缺失值显式记录 `skipped_reasons`（严禁填 0）。
   - `store.py`：SQLite WAL 不可变运行报告存储（保留 `NO_ANOMALIES`、`REJECTED`、`FAILED`）。
   - `service.py`：强制绑定 `ActorRole.HUNTER_AGENT` 只读视图（`TD-P3-AUTH`）；无异常不调用 LLM；严格过滤幻觉标的与无效信号引用。

## 二、测试与限制
- 单次全量非 PG 测试：`363 passed, 0 failed, 0 skipped`（`40.53s`，`TOTAL 8290 781 91%`）。
- 未接入真实付费 LLM Provider；未开发 PHASE 4 `Mood Detector`。
