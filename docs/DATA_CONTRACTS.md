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
  3. **不可变提交日志与观察身份**：`commit_journal.jsonl` 持久化每次 `BATCH_COMMITTED` 与 `OBS_EVIDENCE` 校验和，`normal_recovery` 仅基于可信日志恢复；`revision_index` 追踪 `[first_rx, last_rx]` 区间阻止迟到异值篡改历史 PIT；所有有效观察与所属修订原子提交。
