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
  - **历史修订与冲突语义**：同版本重复写入幂等保留首次 `received_time`；同版本内容不同直接抛 `DataConflictError` 拒绝覆盖；新版本独立存储。
  - **显式 PyArrow Schema**：`ohlcv`、`funding_rate`、`spread` 均绑定固定 `ARROW_SCHEMAS`；未知或未实现类型禁止写入。
- **Point-in-Time 双查询模式（PHASE 2.1）**：
  1. `OBSERVED_AS_OF`：同时要求 `available_time <= effective_cutoff` 且 `received_time <= effective_cutoff`，并排除 `UNVERIFIED_FINAL_ONLY` 与未完成 K 线（`is_final=False`）。
  2. `MARKET_AS_OF`：仅限 `EXCHANGE_HISTORY_RECONSTRUCTED` 且具备可信 `source_publish_time <= effective_cutoff` 的历史回补数据；绝不伪造 `received_time`。
  3. **资源区域绑定**：由 `DuckDBParquetStore._resource_zones` 受信任注册表决定真实 `DataZone`，未注册资源默认拒绝；`query_latest` 与 `query_unfinalized_monitor` 仅限运维/风控角色。
  4. **数据集版本限制**：当前仅预留 `dataset_version_id`、`revision_id`、`availability_basis`、`query_mode` 字段，完整不可变冻结快照留待 PHASE 2.7 实现。
