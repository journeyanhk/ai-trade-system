# DATA_CONTRACTS.md — 数据区域与契约规范

- **四大逻辑数据区域（`DataZone`）**：
  1. `Historical Research`（前 70% 研究区）
  2. `Sealed Holdout`（后 30% 封存验证区，仅 `VALIDATION_RUNNER` 可读原始数据，`VERIFIER_AGENT` 仅可读聚合报告）
  3. `Live Observation`（实时公开市场观察区）
  4. `Forward Validation`（样本外前瞻模拟验证区）
- **Parquet 增量分区契约（P1-02）**：
  - 正式增量路径：`<parquet_root>/<exchange>/<market_type>/<symbol>/<data_type>/<timeframe>/<YYYY-MM>/part_<ts>_<uuid8>.parquet`（原子写入，绝不覆盖历史）。
  - 测试 Fixture 路径：`<parquet_root>/_test_fixtures/...`，严禁用于正式行情。
  - 必填字段：`source`, `symbol`, `exchange`, `market_type`, `data_type`, `timeframe`, `event_time`, `available_time`, `received_time`, `data_version`。
  - 时间字段必须带时区（`UTC`），禁止 `naive datetime` 与关键字段空值。
