# DEVELOPMENT_PLAN.md — 13 阶段开发计划

1. **PHASE 1**：项目规则与基础设施（已完成）
2. **PHASE 2（数据中心，7 个独立可验收子阶段）**：
   - **PHASE 2.1**：数据契约及 Point-in-Time（`data/contracts.py`、`query_latest` vs `query_point_in_time`、整型 `data_version_num` 排序、`TD-01` 落地）—— **APPROVED (`2c89d5a`)**
   - **PHASE 2.2**：交易所公开行情适配器（`ExchangeAdapter`、`BinancePublicAdapter`、`MarketIngestionService`、`PlatformDataService` 落地 `TD-P2-01` 与 `R3-P0-01`）—— **APPROVED WITH NON-BLOCKING COMMENTS (`2d7790c`, CI Run `51709571812`)**
   - **PHASE 2.3**：历史行情下载与增量补齐 —— **APPROVED WITH NON-BLOCKING COMMENTS (`2f695ce`, CI Run `51736996837`)**
     - **`TD-P2-03`（当前阶段要求已关闭，保留延期）**：增量指纹索引状态机、同分区并发协调、三阶段批次原子发布、中断恢复及 `CLOSE-01` 连续恢复保护已关闭；剩余延期：正式全量归档前执行 `100k`/`1M` 压测（统计 Outbox/WAL/Journal/Parquet/RSS）。
     - **`TD-P2-04`（当前阶段要求已关闭，保留延期）**：四重身份分离、所有有效观察身份持久化及底层跨版本冲突拦截已关闭；剩余延期：实时与回补并发写入时通过 `job_id` 与正式批次建立精确任务归属（缺基线任务继续返回 `"UNKNOWN"`）。
     - **`R3-P1-01`**：正式 `live` 入口禁止关闭时钟保护，历史下载临近收盘采用保守截止时间（已关闭）。
   - **PHASE 2.4**：多周期 K 线生成 —— **APPROVED WITH NON-BLOCKING COMMENTS (`336faa5`, CI Run `51757251514`)**
     - **`TD-P2-05`（PHASE 3 前完成）**：正式派生数据服务运行时能力隔离（研究任务仅持有只读派生查询视图，禁止自选 `SYSTEM_CORE` 身份、禁止持有 `DerivedBarStore` 写入能力、禁止自定义正式物化时钟/算法/发布参数，与 `TD-P2-01` 合并完成）。
     - **`TD-P2-06-A`（异步/多任务聚合前）**：将 `thread-local` 来源状态升级为显式不可变内部 `PreparedAggregation`。
     - **`TD-P2-06-B`（正式批量生产物化前）**：移除来源顺序证据中 `data_version_num=0`、时间为 `None` 的占位兜底。
     - **`TD-P2-06-C`（正式长期运行前）**：文件锁及 SQLite 锁竞争测试以明确同步点替代固定 `sleep`。
     - **`TD-P2-06-D`（正式部署历史库迁移前）**：增加真实上一版本数据库结构 DDL 升级测试。
   - **PHASE 2.5**：永续合约及资金费用数据（正式 `mark_price`/`index_price`/`open_interest` 契约与 Arrow Schema、Binance 公开适配器、移除无证据 `CONFIRMED`、稳定经济事件 ID、现金流修订防回退与资格保护）—— **已完成首次审查整改（待第二次独立增量 Review）**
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
