# DATA_CONTRACTS.md — 数据区域与契约规范

- **四大逻辑数据区域（`DataZone`）**：
  1. `Historical Research`（前 70% 研究区）
  2. `Sealed Holdout`（后 30% 封存验证区，仅 `VALIDATION_RUNNER` 可读原始数据，`VERIFIER_AGENT` 仅可读聚合报告）
  3. `Live Observation`（实时公开市场观察区）
  4. `Forward Validation`（样本外前瞻模拟验证区）
- **Parquet 增量分区契约（P1-02）**：
  - 正式增量路径：`<parquet_root>/<exchange>/<market_type>/<symbol>/<data_type>/<timeframe>/<YYYY-MM>/part_<ts>_<uuid8>.parquet`（原子写入，绝不覆盖历史）。
  - 测试 Fixture 路径：`<parquet_root>/_test_fixtures/...`，严禁用于正式行情。
  - 必填字段：`source`, `symbol`, `exchange`, `market_type`, `data_type`, `timeframe`, `event_time`, `available_time`, `received_time`, `data_version`, `data_version_num`, `revision_id`, `content_hash`, `is_final`, `availability_basis`, `schema_version` (`2.1.0`)。
  - 时间字段必须带时区（`UTC`），禁止 `naive datetime` 与关键字段空值；OHLCV 采用 `[open_time, close_time)` 半开区间且 `is_final=True` 时 `available_time >= close_time`。
  - **历史修订与冲突语义**：同版本重复写入若 `received_time >= first_rx` 幂等跳过；若存在更早的可信观察证据（`received_time < first_rx`），追加保留最早首次可见时间；同版本内容不同直接抛 `DataConflictError`；派生 `content_hash` / `revision_id` 强制重算校验。
  - **显式 PyArrow Schema**：`ohlcv`、`funding_rate`、`spread` 均绑定固定 `ARROW_SCHEMAS`；周期对齐要求 `open_time.microsecond == 0`；未知或未实现类型禁止写入。
- **Point-in-Time 与查询模式矩阵（PHASE 2.1 & 2.2）**：
  1. `OBSERVED_AS_OF`：仅限 `OBSERVED_LIVE` 且同时满足 `available_time <= effective_cutoff` 与 `received_time <= effective_cutoff`（排除 `ESTIMATED_CONSERVATIVE_MODEL`、`UNVERIFIED_FINAL_ONLY` 及未完成 K 线）。
  2. `MARKET_AS_OF`：仅限 `EXCHANGE_HISTORY_RECONSTRUCTED` 且具备可信 `source_publish_time <= effective_cutoff`；绝不伪造 `received_time` 或 `source_publish_time`。
  3. `EXPLORATORY_ESTIMATED`：用于 `ESTIMATED_CONSERVATIVE_MODEL` 的独立探索性研究模式，**当前阶段明确抛出 `NotImplementedError` 拒绝调用**，禁止将估算记录静默作为严格历史或实时风控数据。
  4. **资源区域绑定与封存关闭**：由 `DuckDBParquetStore._resource_zones` 受信任注册表决定真实 `DataZone`（正式启动由 `PlatformDataService.initialize_from_runtime` 显式授权角色后从数据库 `ACTIVE` 配置注册并冻结，含 `1h`/`4h`/`8h` Funding）；未注册资源默认拒绝；`query_latest` 仅限运维/风控角色且仅允许白名单 `OBSERVED_LIVE` 与 `EXCHANGE_HISTORY_RECONSTRUCTED`；`Sealed Holdout` 原始数据在 PHASE 2.7 前默认关闭。
  5. **连续采集与 Funding 语义（PHASE 2.2）**：`MarketIngestionService` 基于当前最新有效状态处理 `A → B → A` 真实修订、支持受控访问未完成缓存（返回副本）；Funding Rate 严格区分 `CONFIRMED`/`ESTIMATED`/`UNKNOWN` 周期（无确认时标为 `unknown`，绝不默认回退 `8h`），不编造 `next_funding_time`。
  6. **数据集版本限制**：调用方传入非空 `dataset_version_id` 时明确抛出 `NotImplementedError`，完整冻结快照留待 PHASE 2.7 实现。
- **增量索引与三阶段发布契约（PHASE 2.3）**：
  1. **分区索引状态机**：`UNINITIALIZED` / `REBUILDING` / `READY` / `INCONSISTENT` / `RECOVERY_REQUIRED`；`READY` 分区严禁全历史 Parquet 扫描；存在未建索引历史文件时必须先执行受控 `rebuild_partition_index`。
  2. **三阶段原子发布**：`PREPARING` → `FILES_READY` → `COMMITTED`；正式查询（`query_latest`、`query_point_in_time`、`query_unfinalized_monitor`、`detect_gaps`）仅允许读取 `COMMITTED` 文件，且任一已提交文件缺失立即 `RECOVERY_REQUIRED` 拒绝返回半批数据。
  3. **SQLite 权威元数据、恢复日志与正式调度唯一性（PHASE 2.3 R3 & Final Gates）**：SQLite `logical_batches`/`batch_files`/`revision_index`/`observation_index` 为权威正式元数据；同事务写入 `journal_outbox` 并经跨进程 `_journal.lock` (`fcntl.flock`) **at-least-once 导出**（含稳定 `event_id` 供幂等消费）至 `commit_journal.jsonl`；生产 `normal_recovery` 预校验 journal 全部批次且禁止清空完好索引，已提交文件真实损坏锁定分区 `RECOVERY_REQUIRED` 阻断正式读写；正式下载调度唯一入口 `run_formal_backfill_job` 持有部署级 `FormalSchedulerLock` OS 互斥锁；任务表持久化 `attempt_inserted_rows`/`duplicate_hit_rows`/`job_committed_rows`/`archive_unique_events`（缺基线标记 `"UNKNOWN"`）；严格 PIT 资格强制拆分 `observed_source_coverage_complete`、`reconstructed_source_coverage_complete` 与 `verified_pit_eligible`。
- **多周期聚合与来源血缘契约（PHASE 2.4）**：
  1. **确定性周期规格（`TimeframeSpec`）**：严格支持 UTC `[open_time, close_time)` 下 `1m/5m/15m/1h/4h/1d` 向上整除聚合（禁止向下拆分或同周期聚合）。
  2. **完整性与精确数值**：全部组成槽位必须齐备且 `is_final=True`，重复记录按槽位幂等去重不重复累加成交量，缺失槽位返回 `INCOMPLETE`（`strict=True` 抛 `MissingComponentError`），严禁前向填充或伪造零成交量；全部价格/数量使用 `Decimal`，`quote_volume`/`trade_count` 仅在全部来源均非空时求和。
  3. **严格 PIT 与原生/派生隔离**：先按 `decision_time`/`research_as_of`/`data_cutoff`/`query_mode` 过滤来源再聚合；目标 `OBSERVED_LIVE` 可用时间不早于 `max(target_close_time, max(comp.available_time), max(comp.received_time), aggregation_time)`；禁止将 `UNVERIFIED_FINAL_ONLY`/`ESTIMATED_CONSERVATIVE_MODEL` 升级为严格 PIT 或跨数据区域混拼；派生序列标记 `DERIVED_AGGREGATION` 并与 `EXCHANGE_NATIVE` 完全隔离，提供 `reconcile_native_vs_derived` 字段级对账。
  4. **修订、独立血缘与正式派生持久化（PHASE 2.4 Final Gates）**：独立 `DerivedBarStore`（SQLite WAL + `fcntl.flock` + `RLock`）分离 `compute_as_of`（只读）、`materialize_derived_bars`（仅限 `SYSTEM_CORE`，单次来源快照并通过 `threading.local()` 绑定 `source_component_state`）、`query_derived_point_in_time`（严格模式白名单、无未来血缘兜底）、`query_derived_revision_audit` 与 `query_derived_lineage_audit`；`published_at` 在取得文件锁 + SQLite `BEGIN IMMEDIATE` + 冲突预检查后读取（明确为事务内最终发布准备时刻）；发布前严格校验组件状态与血缘/摘要一致性，旧库缺失 `source_state_json` 保守拒绝（`MIGRATION_REQUIRED`），同组件同版本号异值无论早/同/晚均拒。
- **永续合约与资金费用契约（PHASE 2.5）**：
  1. **关闭 `R3-P1-02`**：`FundingRateRecord` 缺省 `funding_interval_status` 一律保守标为 `UNKNOWN`，严禁仅根据 `timeframe` 隐式推导 `CONFIRMED`；`CONFIRMED` 必须提供正整数 `funding_interval_hours` 且源自 `EXCHANGE_OFFICIAL_SCHEDULE`；`timeframe` 与 `funding_interval_hours` 冲突立即拒绝。
  2. **业务签名完整性**：`compute_business_signature("funding_rate", ...)` 纳入 `next_funding_time`（UTC ISO）、`funding_interval_hours`、`funding_interval_status`、`timeframe`，防止费率相同但重要经济元数据变更被静默丢弃。
  3. **Mark/Index/Spread/OI 与现金流**：正式 `IMPLEMENTED_DATA_TYPES` 与 `ARROW_SCHEMAS` 已接入 `mark_price`、`index_price`、`open_interest`（继承 `BaseMarketRecord` 完整身份与 `snapshot` 周期白名单）；OI 为状态数据严禁求和、混合来源/标的或未来回填；`FundingCashflowCalculator` 区分离线 Fixture 接口与正式受控入口 `apply_verified_settlement()`（复用 `validate_market_row()` 核验 `content_hash`/`revision_id`/`data_version`/`is_final=True`/`availability_basis`，仅剥离 `_PIT_QUERY_METADATA_WHITELIST` = `{"query_mode", "dataset_version_id"}`，禁止无价格证据覆盖或仅凭裸价格参数计算）。
- **正式 Spread 与实时数据质量契约（PHASE 2.6 R5）**：
  1. **Spread 字段与价差单位**：正式 `SpreadSnapshotRecord` 使用 `bid_price`、`ask_price`、`spread`（`ask - bid`）；异常价差检测优先识别 `spread_bps` 与 `bid_price`/`ask_price`（兼容 `bid`/`ask`），调用 `compute_spread_bps()` 按精确 `Decimal` 计算相对价差 bps，禁止将裸绝对 `spread` 混入 bps 基准。
  2. **实时来源资格与时间守卫**：手工/离线 `evaluate_realtime_snapshot()` 固定标注 `query_mode="OFFLINE_REALTIME_DIAGNOSTIC"`、`trusted_data_zone="UNVERIFIED_DIAGNOSTIC"`，禁止无条件冒充 `LIVE_OBSERVATION`；正式实时入口 `evaluate_realtime_spread_from_store()` 从受信任 `DuckDBParquetStore` 通过严格 `OBSERVED_AS_OF` 读取并解析真实 `trusted_data_zone`；实时时间或心跳晚于 `now` 直接拒绝（禁止负年龄被视为新鲜）。
  3. **策略摘要与 Funding 覆盖可信资格**：`DataQualityMonitor.threshold_policy_digest()` 对全部 11 项生效阈值（含 `min_spread_samples` 与 `spread_baseline_lookback_seconds`，默认 `3600s`）生成确定性摘要并纳入 `report_content_digest`；`evaluate_realtime_spread_from_store()` 直接将 `start_time = now - spread_baseline_lookback_seconds` 传入 PIT 查询（禁止加载全历史）；`funding_rate` 在未接入可信适用周期规则证据前保留诊断 `completeness_ratio`，保守标记 `coverage_status="COVERAGE_UNVERIFIED"`、`coverage_verified=False`。
- **数据集版本、不可变 Manifest 与只读研究隔离契约（PHASE 2.7）**：
  1. `DatasetManifest` 采用确定性规范化 UTF-8 JSON（保留 `Decimal` 与 UTC 微秒精度）计算 `manifest_digest`，与运行元数据（`created_at`/`created_by`/`dataset_version_id`）严格分离。
  2. 指定 `dataset_version_id` 查询严格限于该冻结版本内已绑定记录与可见性证据，严禁回退 `latest`；冻结时间不等于历史 `decision_time`。
  3. 质量报告绑定强校验范围与摘要并保留 Funding `COVERAGE_UNVERIFIED`/`False`；派生序列绑定 `source_timeframe`/`aggregation_algorithm_version`/`lineage_event_id`/`component_revisions`。
  4. `SEALED_HOLDOUT` 默认关闭，普通 AI 研究角色（含 `VERIFIER_AGENT`）严禁读取原始数据，所有访问尝试经独立短事务 `HoldoutAccessAuditor` 审计（Fail-Closed）。
