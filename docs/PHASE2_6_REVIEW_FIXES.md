# PHASE 2.5 / PHASE 2.6 FINAL TWO-ISSUE CLOSURE PATCH (R6) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **唯一固定基线**：`53bd1b3cbde3a13609f8f62b16adad8d72197a4d`（CI Run `52058220854`）
- **状态**：已完成最后 1 个 PHASE 2.5 P0 与 1 个 PHASE 2.6 P1 修复、前置红测、补充验收与单次全量 `301 passed`（90%），待最终验收（**未进入 PHASE 2.7**）

## 零、R6 前置失败回归与闭环（`tests/test_phase2_5_2_6_r6_regressions.py` + `tests/test_phase2_5_2_6_r6_acceptance.py`）
修复前针对 `53bd1b3` 实际执行：**`2 failed in 0.48s`**（红绿 Blob 完全一致）；修复后全部通过：
1. **PHASE 2.5 P0（`b0154e8`）**：`SettlementPriceEvidence` 与 `FundingCostResult` 携带 `price_event_key`；`apply_verified_settlement()` 强制要求 Mark `timeframe="snapshot"` 且 `mark.event_time == funding.event_time`；`apply_or_adjust()` 拒绝不同 `price_event_key` 跨事件比较局部版本号（`07:59 v2` 不得覆盖 `08:00 v1`，最终保持 `-1.00`）；补强合法 `UNVERIFIED_FINAL_ONLY` Mark 因 `availability_basis` 被 `OBSERVED_SETTLEMENT` 拒绝的验收测试。
2. **PHASE 2.6 P1（`83853fc`）**：新增 `spread_baseline_lookback_seconds`（默认 `3600s`）并纳入 `threshold_policy_digest()`（共 11 项）；`evaluate_realtime_spread_from_store()` 直接将 `start_time = now - lookback` 传入 `query_point_in_time()`（验证窗口外 `20bps` 样本不污染窗口内 `2bps` 基准，`11bps` 触发 `CRITICAL`，样本不足 `DEGRADED`，空窗拒绝）。

- **单次完整全量 pytest**：**`301 passed, 0 failed, 0 skipped`（`30.13s`，`99 warnings`，`TOTAL 6875 657 90%`）**。

---

# PHASE 2.5 / PHASE 2.6 R5 — MINIMAL PRODUCTION BOUNDARY PATCH 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **唯一固定基线**：`d44d76c569d3a2f965e01f2fc5394a73825bfd9e`（CI Run `52056697104`）
- **状态**：已完成 R5 全部三项最小生产边界修复、前置红测、正式端到端集成验收与单次全量 `297 passed`（90%），待独立验收（**未进入 PHASE 2.7**）

## 零、R5 前置失败回归与闭环（`tests/test_phase2_5_2_6_r5_regressions.py` + `tests/test_phase2_5_2_6_r5_acceptance.py`）
修复前针对 `d44d76c` 实际执行：**`5 failed in 0.54s`**（红绿 Blob 完全一致，未改动前置回归测试文件）；修复后全部通过：
1. **PHASE 2.5 `FINAL-P0-03-B`**（`2cf8a4d`）：新增正式受控入口 `FundingCashflowCalculator.apply_verified_settlement()`，复用 `validate_market_row()` 校验 `content_hash`/`revision_id`/`data_version`/`is_final=True`/`availability_basis`（仅剥离 `_PIT_QUERY_METADATA_WHITELIST`），强制 `OBSERVED_SETTLEMENT` 拒绝 `UNVERIFIED_FINAL_ONLY` Mark 与缺失 `mark_price_record`，并禁止缺少价格修订证据的结果覆盖已绑定权威状态。
2. **PHASE 2.6 `P26-P1-01`**（`8650bb8`）：`check_spread_anomaly()` 优先支持正式 `SpreadSnapshotRecord` 字段 `bid_price`/`ask_price` 并支持 `require_explicit_times=True`；`check_realtime_freshness()`/`check_heartbeat()` 拒绝未来时间戳；`evaluate_realtime_snapshot()` 标记 `OFFLINE_REALTIME_DIAGNOSTIC` / `UNVERIFIED_DIAGNOSTIC`；新增正式入口 `evaluate_realtime_spread_from_store()` 并完成 `SpreadSnapshotRecord -> Ingestion -> SQLite/Parquet -> PIT -> Report -> Reopen` 端到端验收。
3. **PHASE 2.6 `P26-P1-02`**（`8650bb8`）：`min_spread_samples` 纳入 `threshold_policy_digest()`；新增 `coverage_status`/`coverage_verified`（`funding_rate` 保守标记 `COVERAGE_UNVERIFIED` / `False`，保留诊断完整率），纳入 `report_content_digest` 与持久化 DDL，检测等效 `d44d76c` 缺列旧库抛 `MIGRATION_REQUIRED`。

- **单次完整全量 pytest**：**`297 passed, 0 failed, 0 skipped`（`29.86s`，`99 warnings`，`TOTAL 6855 657 90%`）**。

---

# PHASE 2.5 / PHASE 2.6 FINAL TARGETED PATCH (R4) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **唯一固定基线**：`aa95535bb3bf29cf1f7a949779acec8865631dea`（CI Run `52051468675`）
- **状态**：已完成 R4 全部严格入口与质量接线修复、前置红测、正式端到端集成验收与单次全量 `289 passed`（90%），待独立验收（**未进入 PHASE 2.7**）

## 零、R4 前置失败回归与闭环（`tests/test_phase2_5_2_6_r4_regressions.py` + `tests/test_phase2_5_2_6_r4_acceptance.py`）
修复前针对 `aa95535` 实际执行：**`5 failed in 0.77s`**；修复后全量通过：
1. **PHASE 2.5 `FINAL-P0-03-A`**：`apply_or_adjust()` 在跨链同经济内容（`cross_chain and same_economic_content`）更新 `self._applied[key]` 前先执行 `_check_joint_price_regression(1)` 并返回 `res, Decimal("0")`（消除状态与返回对象不一致）；`unknown/e1/P3(10000) -> 8h/e3/P1(10000) -> 8h/e3/P2(10100)` 均拒绝回退并保持 `-1.00`。
2. **PHASE 2.5 `FINAL-P0-03-B`**：`SettlementPriceEvidence.from_mark_price_record()` 强制要求 `data_type == "mark_price"`、`is_final is True`、非空 `revision_id`/`exchange`/`market_type`/`symbol`，以及非空 `content_hash`（若提供）；补齐真实端到端 `Funding + Mark -> MarketIngestionService -> SQLite/Parquet -> PIT -> Evidence -> Factory -> apply_or_adjust()`（`-1.00 -> -1.01, delta=-0.01`）。
3. **PHASE 2.6 `P26-P1-01`**：`check_spread_anomaly()` 禁止将裸绝对 `spread`（`ask-bid`）混入 bps 基准，改由 `spread_bps` 或 `compute_spread_bps(bid, ask)` 计算并校验标的身份；新增正式入口 `evaluate_realtime_snapshot()`（组合 60s 新鲜度、120s 心跳、5x 价差，支持持久化与重开校验）。
4. **PHASE 2.6 `P26-P1-02`**：新增 `threshold_policy_digest` 绑定至 `DataQualityReport`、`report_content_digest` 与 `quality_reports` 表；`get_report()` 拒绝空 `report_content_digest`；检测等效 `aa95535` 缺列旧库抛 `MIGRATION_REQUIRED`；验证 `v1 A/A/A` 持久化 2 条重复异常与权限拒绝时 `quality_reports`/`quality_anomalies` 均为 0 行。

- **单次完整全量 pytest**：**`289 passed, 0 failed, 0 skipped`（`29.35s`，`98 warnings`，`TOTAL 6767 643 90%`）**。

---

# PHASE 2.5 / PHASE 2.6 FINAL LIMITED CLOSURE PATCH 整改报告 (R3)

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **唯一固定基线**：`ccd74c643e5096655487aab693cdd9adb073d856`（CI Run `52049948622`）
- **状态**：已完成 4 项最终限定收尾缺陷修复、前置红测与单次全量 `281 passed`（90%），待最终独立验收（**未进入 PHASE 2.7**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_2_6_r3_regressions.py`）
修复前针对 `ccd74c6` 实际执行：**`5 failed in 0.38s`**：
1. `test_r3_cl_01_explicit_rev_num_mismatch_rejected`：合法 `v1` 仍允许外部强行传入 `999`
2. `test_r3_cl_02_cross_chain_same_content_updates_authoritative_order`：`e1->e3->e2` 迟到旧 `e2` 覆盖 `e3`（`delta=-1`）
3. `test_r3_cl_03_report_tampered_anomaly_fails_digest_on_reopen`：删除异常明细后重开未抛 `DataConflictError`
4. `test_r3_cl_04_fc9c9df_legacy_quality_reports_schema_raises_migration_required`：等效 `fc9c9df` 旧表未抛 `MIGRATION_REQUIRED`
5. `test_r3_cl_05_evaluate_partition_populates_query_mode_and_trusted_zone`：正式报告 `query_mode=None`、`trusted_data_zone=None`

修复后上述 5 项全部保持原样通过。

## 二、闭环修复摘要
| 模块 | 编号 | 闭环内容 | 状态 |
| :--- | :--- | :--- | :--- |
| **PHASE 2.5** | **FINAL-P0-03** | 显式 `funding_revision_num`/`price_revision_num` 必须与 `data_version` 一致；外部 `physical_chain_id` 不得覆盖；`from_mark_price_record()` 校验 `data_type`/`is_final`/非空 `revision_id`（禁止合成 `mark:v1`）；跨链同内容更新若存在更高 `economic_revision_num` 同步保留最新权威顺序（`e1->e3->e2` 最终费用仍为 `-1`） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **PHASE 2.6** | **P26-P0-01** | 同槽位重复异常附加序号确保不被 `INSERT OR IGNORE` 丢失；`get_report()` 读取时校验 `persisted_digest == recomputed_digest`（篡改/删行抛 `DataConflictError`）；建表前检测等效 `fc9c9df` 旧版 `quality_reports` 缺列并抛 `MIGRATION_REQUIRED` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **PHASE 2.6** | **P26-P1-01/02** | 新增精确 `Decimal` `compute_spread_bps(bid, ask)` 工具；`evaluate_partition_from_store()` 正式填充 `query_mode` 与从可信资源注册表解析的 `trusted_data_zone` | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量 pytest
- **命令**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`281 passed, 0 failed, 0 skipped`（`28.90s`，`102 warnings`，`TOTAL 6712 647 90%`）**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

## 四、已登记的非阻断延期候选
- `observation_index` 全部正常重复观察的持续采集质量统计
- 正式历史 Funding 规则动态日历引擎
- 完整旧库在线自动迁移工具
- 10 万 / 100 万根 Fixture 完整性能压测
- `proof_links` 完整 Journal 灾难恢复
- 官方多窗口限额矩阵及持续采集绑定
- 完整告警推送、24/7 后台调度及正式模拟账户资金费用流水

---

## 历史记录
- **R2（`fc9c9df` → `ccd74c6`）**：CI Run `52049948622`，`276 passed`（`TOTAL 6677 640 90%`）。
- **R1（`ee3b723` → `fc9c9df`）**：CI Run `52045031251`，`267 passed`（`TOTAL 6607 639 90%`）。
