# PHASE 2 TECHNICAL DEBT — 遗留技术债与阶段门槛总表

> 本表汇总 PHASE 1 与 PHASE 2 遗留全部技术债。**未获项目负责人明确签字前，任何延期建议均不得标记为“负责人已批准延期”。**

| 编号 | 技术债事项 | 当前状态 | 已存在的保护 | 剩余风险 | 最迟解决阶段 | 是否阻断 PHASE 3 只读研究 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| TD-02 | AI 首月空预算行并发预占保护 | **CLOSED（PG16 并发已验）** | `ai_budget_month_locks` 单行锁 + 统一锁顺序（`month_lock -> reservation`）+ PG16 双连接 `$30+$30` 与 `reserve-vs-settle` 交叉验证 | 跨进程 `max_calls_per_task` 持久化限流待多 Agent 并发前完成 | **PHASE 3 首次接入任何付费 LLM 前** | 已闭环（仅限离线/单机） |
| TD-P3-AUTH | 正式研究运行时可信身份绑定 | PARTIAL | `PlatformDataService.create_dataset_research_view()` 禁止自选高权限角色与外部注入 | 仍依赖进程内调用方传入普通角色身份，缺少独立凭据签发绑定 | **PHASE 3 正式接入多 Agent 研究任务前** | 建议优先收口，不阻断受控单任务开发 |
| TD-03 / TD-P2-AUDIT | 正式封存允许接口（`ALLOW`）与全部管理操作统一独立审计 | PARTIAL | 正式生产封存永久关闭；拒绝路径（`DENY`）独立短事务审计 + Trigger Fail-Closed | 受控封存验证开放时，摘要 `ALLOW` 与全部管理操作尚未完全统一审计 | **PHASE 6 正式开放独立封存测试前** | 否（生产封存保持关闭） |
| TD-04 / TD-P2-MIG | 真实大型历史数据库升级迁移与复杂状态灾备恢复 | OPEN | 旧版单主键质量表、缺列质量报告、缺失 Journal 重建均明确抛 `MIGRATION_REQUIRED` / 阻断 | 缺乏真实大型多版本历史数据库自动化 DDL 升级脚本与演练 | **正式生产长期部署前** | 否 |
| TD-05 / TD-P2-DR | 长期存储及 Journal 证明灾备恢复 | OPEN | SQLite 同事务 `journal_outbox` + `os._exit(9)` 崩溃恢复验证 | 缺乏跨机/异地长期存储与多月 Journal 灾备恢复演练 | **正式云端 7×24 运行前** | 否 |
| TD-P2-03 | `100k` / `1M` 根离线 Fixture 性能压测 | NOT_RUN | 增量索引消除顺序分页全历史扫描（已验 10k 根） | 大规模归档下 Outbox/WAL/Parquet/RSS 内存与耗时未量化 | **正式多年全量历史归档前** | 否 |
| TD-P2-04 | 实时与回补并发写入精确 `job_id` 归属及正常重复 Observation 完整统计 | PARTIAL | 四重身份分离；缺基线任务返回 `"UNKNOWN"` | 混合并发写入下精确归属与重复观察完整统计指标未闭环 | **正式持续实时+回补并行采集前** | 否 |
| TD-P2-FUND-CAL | 历史 Funding 动态周期日历 | NOT_IMPLEMENTED | `FundingScheduleResolver` 严格区分 `CONFIRMED`/`ESTIMATED`/`UNKNOWN`，无证据拒绝推断 | 历史资金费率周期切换（如 8h↔4h）缺乏交易所官方动态日历源 | **PHASE 6 正式永续历史回测前** | 否 |
| TD-P2-EST | 完整历史估算延迟回放（`EXPLORATORY_ESTIMATED`） | NOT_IMPLEMENTED | 元数据隔离（`DSV-26`），原生/派生 `EXPLORATORY_ESTIMATED` 保守拒绝（`DSV-27`） | 探索性估算延迟回放研究模式不可用 | 按需（非必需） | 否 |
| TD-P2-RL | 正式官方端点多窗口限频矩阵 | MOCK_VERIFIED | `SharedWeightRateLimiter` + 418/429 非阻塞共享冷却 | 未在多真实窗口/多端点实网长期运行校准 | **正式实网持续采集前** | 否 |
| TD-P2-OI | OI 来源覆盖及保留期分类 | PARTIAL | `OpenInterestMarketRecord` 契约与基础采集已落地 | 长期历史保留期与来源缺口分类规则未细化 | **PHASE 5/6 OI 因子研究前** | 否 |
| TD-P2-HB | 正式采集任务与心跳可信绑定 | OPEN | 质量监控基础心跳/新鲜度阈值检查已存在 | 采集任务进程身份与心跳告警通道未强绑定 | **PHASE 11/云端 7×24 运行前** | 否 |
| TD-P2-CF-PIT | 正式费用消费者 PIT 观察证据绑定 | PARTIAL | `apply_verified_settlement()` 严格核验 `content_hash`/`revision_id`/`is_final`/时间顺序 | 未来回测/实盘仿真消费者需强制通过正式 PIT 视图获取并绑定观察证据 | **PHASE 6 永续回测与 PHASE 10 Paper B 前** | 否 |
| TD-P2-ACCT | 正式 Paper 账户资金费用流水 | NOT_IMPLEMENTED | 经济计算核心（`FundingCashflowCalculator`）独立验证通过 | 尚未与 `portfolio` A/B/C 模拟账户账本对接产生正式资金费用流水 | **PHASE 10 Paper Trading Bot（账户 B）** | 否 |
