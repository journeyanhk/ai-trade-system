# PHASE 2.6 — DATA QUALITY AND ANOMALY MONITORING

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **状态**：已完成 R5 最小生产边界补丁与单次全量 `297 passed`（90%），待独立验收（**未进入 PHASE 2.7**）

## 一、核心模块
- `data/validation/models.py`：`AnomalyType`、`AnomalySeverity`、`DataQualityStatus`、`DataAnomalyEvent`、`DataQualityReport`（含 `report_content_digest`、`threshold_policy_digest`、`coverage_status`、`coverage_verified`）。
- `data/validation/detector.py`：`DataQualityMonitor`、`compute_spread_bps()`（精确 `Decimal`）。
- `data/validation/store.py`：`DataQualityStore`（SQLite WAL、`quality_anomalies` 复合主键 `(report_id, anomaly_id)`、原子事务、空摘要拒绝与旧 Schema `MIGRATION_REQUIRED` 检测）。

## 二、正式 Spread 契约与实时入口边界（R5）
- 优先支持正式 `SpreadSnapshotRecord` 字段 `bid_price`/`ask_price`（兼容 `bid`/`ask`），调用 `compute_spread_bps()` 计算相对价差 `bps`，严禁将裸绝对 `spread`（`ask-bid`）混入 `bps` 基准。
- 手工/离线入口 `evaluate_realtime_snapshot()` 标注 `query_mode="OFFLINE_REALTIME_DIAGNOSTIC"`、`trusted_data_zone="UNVERIFIED_DIAGNOSTIC"`，严禁无条件宣称 `LIVE_OBSERVATION`。
- 正式受控实时入口 `evaluate_realtime_spread_from_store()` 从 `DuckDBParquetStore` 通过严格 `OBSERVED_AS_OF` 读取正式 `SpreadSnapshotRecord`，要求历史样本具有明确 `available_time`/`received_time`，并解析真实 `trusted_data_zone`。
- `check_realtime_freshness()`（60s）与 `check_heartbeat()`（120s）拒绝晚于 `now` 的未来时间戳（防止负年龄被视为新鲜）。

## 三、阈值策略摘要与 Funding 覆盖可信资格（R5 & R6）
- `threshold_policy_digest()` 对全部 11 项生效阈值（含 `min_spread_samples` 默认 `5` 与 `spread_baseline_lookback_seconds` 默认 `3600`）生成确定性摘要，绑定至 `DataQualityReport`、`report_content_digest` 与持久化列 `quality_reports.threshold_policy_digest`。
- `evaluate_realtime_spread_from_store()` 直接将 `start_time = now - timedelta(seconds=spread_baseline_lookback_seconds)` 传入 `query_point_in_time()`，严禁窗口外样本凑足基准或抬高中位数。
- `funding_rate` 序列在未接入可信适用周期规则证据前，保留诊断 `completeness_ratio`，保守标记 `coverage_status="COVERAGE_UNVERIFIED"`、`coverage_verified=False`，并纳入 `report_content_digest` 防止篡改。

## 四、测试与状态保留
- 单次全量非 PG pytest：**`301 passed, 0 failed, 0 skipped`（`30.13s`，`TOTAL 6875 657 90%`）**。
- 状态保留：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。
