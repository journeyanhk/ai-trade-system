# DATA_CONTRACTS.md — 数据区域与契约规范

- **四大逻辑数据区域（`DataZone`）**：
  1. `Historical Research`（前 70% 研究区）
  2. `Sealed Holdout`（后 30% 封存验证区，仅 `VALIDATION_RUNNER` 可读原始数据，`VERIFIER_AGENT` 仅可读聚合报告）
  3. `Live Observation`（实时公开市场观察区）
  4. `Forward Validation`（样本外前瞻模拟验证区）
- **Parquet 增量分区契约（P1-02）**：
  - 正式增量路径：`<parquet_root>/<exchange>/<market_type>/<symbol>/<data_type>/<timeframe>/<YYYY-MM>/part_<ts>_<uuid8>.parquet`（原子写入，绝不覆盖历史）。
  - 测试 Fixture 路径：`<parquet_root>/_test_fixtures/...`，严禁用于正式行情。
  - 必填字段：`source`, `symbol`, `exchange`, `market_type`, `data_type`, `timeframe`, `event_time`, `available_time`, `received_time`, `data_version`, `data_version_num`, `is_final`。
  - 时间字段必须带时区（`UTC`），禁止 `naive datetime` 与关键字段空值；OHLCV 额外要求 `available_time >= close_time`。
- **Point-in-Time 双查询模式（PHASE 2.1）**：
  1. `query_latest`：查询当前最新可用数据（按整型 `data_version_num DESC, received_time DESC` 去重，解决 `"v2"` vs `"v10"` 字符串错序）。
  2. `query_point_in_time`：强制传入 `decision_time`、`actor_role`、`data_zone`，先按 `available_time <= min(decision_time, research_as_of, data_cutoff)` 与 `is_final = TRUE` 过滤，再按 `data_version_num DESC` 选择当时真实可获得的版本；禁止研究 Agent 访问 `Sealed Holdout`。
