# DATA_CONTRACTS.md — 数据区域与契约规范

- **四大逻辑数据区域（`DataZone`）**：
  1. `Historical Research`（前 70% 研究区）
  2. `Sealed Holdout`（后 30% 封存验证区，研究 Agent 禁止访问）
  3. `Live Observation`（实时公开市场观察区）
  4. `Forward Validation`（样本外前瞻模拟验证区）
- **行情元数据必填契约**：`source`, `symbol`, `exchange`, `event_time`, `available_time`, `received_time`, `data_version`。
- **时间与数值契约**：所有数据库时间戳必须带 `UTC` 时区；金额/价格/数量使用 `Decimal` / `NUMERIC(24,8)`；风险比例使用 `0.0025` 等小数形式；缺失值严禁静默替换为 `0`。
