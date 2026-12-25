# DEVELOPMENT_PLAN.md — 13 阶段开发计划

1. **PHASE 1**：项目规则与基础设施（已完成）
2. **PHASE 2（数据中心，7 个独立可验收子阶段）**：
   - **PHASE 2.1**：数据契约及 Point-in-Time（`data/contracts.py`、`query_latest` vs `query_point_in_time`、整型 `data_version_num` 排序、`TD-01` 落地）—— **APPROVED (`2c89d5a`)**
   - **PHASE 2.2**：交易所公开行情适配器（`ExchangeAdapter`、`BinancePublicAdapter`、`MarketIngestionService`、`PlatformDataService` 落地 `TD-P2-01` 与 `R3-P0-01`）—— **APPROVED WITH NON-BLOCKING COMMENTS (`2d7790c`, CI Run `51709571812`)**
   - **PHASE 2.3**：历史行情下载与增量补齐（不可变批次、时间区间分页、共享请求权重限频、断点续传、缺失检测、禁止静默填补）—— **已完成（待独立审查，已关闭 `TD-P2-03`、`TD-P2-04`、`R3-P1-01`）**
     - **前置验收要求（P1-C / TD-P2-03）**：历史指纹增量读取优化（避免每次追加扫描全部历史文件）、同分区写入并发协调、大规模重复批次幂等验证、中断恢复及批次发布完整性。
     - **前置验收要求（TD-P2-04）**：区分 `Market Event Identity` / `Observation Identity` / `Revision Identity` / `Ingestion Batch Identity`，建立完整原始观察身份受控索引（修复仅靠 `MIN(received_time)` 导致“01:00:30 A -> 01:00:05 A -> 01:00:30 B”误判或漏检冲突问题）。
     - **前置验收要求（R3-P1-01）**：正式 `live` 入口不得随意关闭时钟保护，历史下载临近收盘边界采用保守截止时间（PHASE 2.3 正式批量下载写入前完成）。
   - **PHASE 2.4**：多周期 K 线生成（仅聚合已完成 K 线，`available_time = max(component available/received_time)`）
   - **PHASE 2.5**：永续合约及资金费用数据（Funding Rate 事前/事后区分、OI、Mark Price、Spread）
     - **前置验收要求（R3-P1-02）**：`FundingRateRecord` 不得仅根据 `timeframe` 隐式生成 `CONFIRMED`，必须校验 `timeframe`、`funding_interval_hours`、`funding_interval_status` 三者一致性（PHASE 2.5 正式资金费用成本建模前完成）。
   - **PHASE 2.6**：数据质量及异常监控（缺失、重复、迟到、修订、5 倍异常价差、`TD-05` 同步）
   - **PHASE 2.7**：数据版本、快照及查询服务（`dataset_version_id` 冻结与可复现回放）
3. **PHASE 3**：Market Hunter（统一 AI 网关 + 每日异常发现）
   - **前置强制门槛（R2-P1-01 AI 预算并发）**：在首次接入任何付费 AI 模型前，必须解决空月份无预占记录时的跨连接并发竞态问题，建立按月稳定的锁行/月度配额表机制，并通过真实 PostgreSQL 多连接并发测试（50 美元预算下两个并发 30 美元申请不能同时获批 60 美元额度；禁止为测试调用付费模型）。
   - **前置强制门槛（R3-P1-03 只读视图绑定）**：`ReadOnlyResearchDataView` 必须绑定可信任务身份，不得由普通研究调用方自行选择高权限角色（PHASE 3 正式接入 AI 研究任务前完成）。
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
