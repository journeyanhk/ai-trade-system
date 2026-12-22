# DEVELOPMENT_PLAN.md — 13 阶段开发计划

1. **PHASE 1**：项目规则与基础设施（已完成）
2. **PHASE 2**：数据中心（`ExchangeAdapter`、Binance 公开行情、质量校验与复现）
   - **首批强制任务（R2-P1-02 Point-in-Time 行情数据）**：严格区分“查询当前最新数据”与“查询历史决策时刻可用数据”；历史研究查询必须支持 `decision_time`, `research_as_of`, `available_time`, `received_time`, `data_cutoff`, `dataset_version`；先过滤决策时刻已可获得的数据再选择确定性排序的最新版本（正确处理 `v2` vs `v10` 等语义排序）；覆盖历史行情修订、原始版本保留、重复批次、禁止未来数据、跨月分区与发布完整性。
3. **PHASE 3**：Market Hunter（统一 AI 网关 + 每日异常发现）
   - **前置强制门槛（R2-P1-01 AI 预算并发）**：在首次接入任何付费 AI 模型前，必须解决空月份无预占记录时的跨连接并发竞态问题，建立按月稳定的锁行/月度配额表机制，并通过真实 PostgreSQL 多连接并发测试（50 美元预算下两个并发 30 美元申请不能同时获批 60 美元额度；禁止为测试调用付费模型）。
4. **PHASE 4**：Mood Detector（确定性市场状态机）
5. **PHASE 5**：Strategy Factory（结构化策略生成与版本记录）
6. **PHASE 6**：Backtest Lab（无未来数据、Walk-Forward、30% 封存、Benchmark）
7. **PHASE 7**：Winners Filter（独立只读 Verifier 与冻结规则筛选）
8. **PHASE 8**：Portfolio Manager（三账户隔离、相关性与敞口预算）
9. **PHASE 9**：Risk Wall（完整 12 项下单前校验与独立单元测试）
10. **PHASE 10**：Paper Trading Bot（A 现货 -> B 永续 -> C 组合状态机与对账）
11. **PHASE 11**：Night Shift（北京时间 02:00 研究调度与 07:30 前 8 份报告）
12. **PHASE 12**：中文 Web 管理后台（20 个模块与鉴权前端）
13. **PHASE 13**：压力测试与稳定性验证（14+ 极端场景与 `WHY THIS COULD FAIL`）
