# PHASE 2.5 — SECOND INDEPENDENT INCREMENTAL SOURCE REVIEW 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`83db863be65eb368f4c5437413c672c946ecf579`（CI Run `51762521373`）
- **状态**：已完成 R2 全部 P0/P1 整改与 `DERIV-R2-01`~`16` 独立专项回归，待第三次独立增量源码 Review（**未进入 PHASE 2.6**）

## 一、R2-P0 / R2-P1 修复矩阵

| 编号 | 核心整改内容 | 状态标签 | 对应测试 |
| :--- | :--- | :--- | :--- |
| **R2-P0-01** | `FundingScheduleResolver` 新增 `resolve_as_of()`（同时校验规则有效期与知识可见时间 `verified_at <= decision_time`）与 `resolve_for_reconstruction()`；`FundingRateRecord` 与 `ARROW_SCHEMAS["funding_rate"]` 新增 6 个证据字段（`interval_evidence_id`、`interval_evidence_type`、`interval_source`、`interval_verified_at`、`schedule_version_id`、`interval_inference_method`）；`CONFIRMED` 强制绑定 `EXCHANGE_OFFICIAL_SCHEDULE` 证据；`ESTIMATED` 强制 `interval_inference_method`；`BinancePublicAdapter` 全链路贯通证据 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-01`, `02`, `03` |
| **R2-P0-02** | 新增唯一正式构造工厂 `FundingSettlementEventFactory.from_settled_record(...)`，强制校验 `rate_kind == "SETTLED"`、拒绝 naive 时间并重算确定性 `compute_funding_economic_event_id`（忽略调用方伪造 ID）；新增 `is_legacy_funding_signature()` 与 `funding_signatures_equivalent()` 兼容 `336faa5` 旧版 3 字段与新版 7 字段 Funding 签名 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-04`, `05`, `16` |
| **R2-P0-03** | `FundingCashflowCalculator` 强制 `VALID_CALCULATION_MODES`（`OBSERVED_SETTLEMENT` 仅允 `OBSERVED_LIVE`；`POST_HOC_RECONSTRUCTION` 允 `OBSERVED_LIVE` 与 `UNVERIFIED_FINAL_ONLY`）；强制 `TRUSTED_SETTLEMENT_PRICE_SOURCES` 白名单；`snapshot_time == settlement_time` 缺 `boundary_order_verified=True` 默认 `AMBIGUOUS`；`_applied` 改用 `(calculation_mode, context_id, funding_event_identity)` 复合隔离键；`calculate_series()` 按标的过滤持仓并拒绝同刻冲突快照 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-06`, `07`, `08`, `09`, `10` |
| **R2-P0-04** | `MarkPriceRecord`/`IndexPriceRecord` 及 `ARROW_SCHEMAS`、`compute_business_signature` 补齐完整参考 K 线 `open`/`high`/`low`/`close`/`open_time`/`close_time`；`_fetch_reference_klines` 收盘判定收紧为保守 `is_final = req_start >= close_dt` | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-11` |
| **R2-P1-01** | 新增受控 `DerivativesBackfillService`（`data/derivatives/backfill.py`），复用 `BackfillCheckpointStore`、`FormalSchedulerLock`、`trusted_scheduler_lock_path` 与 `MarketIngestionService` 完成历史 `SETTLED` Funding 分页回补与全新 Python 子进程幂等恢复验证 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-14` |
| **R2-P1-02** | `SharedWeightRateLimiter` 支持 `ip_global=True` 全局 `"__ip_global__"` HTTP 418 冷却，跨 Spot/Perp scope 同步阻断 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-15` |
| **R2-P1-03** | `resample_oi_state()` 强制 UTC-aware、`query_mode` 白名单、`research_as_of`/`data_cutoff` 裁剪、严格模式禁止混拼 `availability_basis`、使用数值型 `parse_data_version_num` 排序；`OpenInterestMarketRecord` 要求 `open_interest_value` 非空时必带 `value_currency` 且 `period == timeframe` | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R2-12`, `13` |

## 二、验证与状态说明
- **PASS**：本地全量单元与 SQLite 测试 **`195 passed, 0 failed, 0 skipped`（`25.91s`，`85 warnings`，覆盖率 `TOTAL 5787 575 90%`）**。
- **FAIL / SKIPPED**：`0` / `0`（PG16 由 GitHub Actions CI 执行）。
- **旧测试调整**：`tests/test_phase2_5_derivatives.py` 中 `_funding_row` 在 `CONFIRMED` 时补齐官方证据字段、`flat_pos` 补齐 `boundary_order_verified=True`，原业务断言完整保留。
- **LIVE_PROBE_NOT_RUN**：Binance 衍生品公开端点低频实网探测（CI 全部使用离线 Mock HTTP）。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 受交易所保留期限制。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.5 第三次独立增量源码 Review 复核。

---

## 历史记录：FIRST INDEPENDENT SOURCE REVIEW 整改摘要（基线 `b7e0879`）
- `P0-01`~`P0-05`、`P1-01`~`P1-03` 均已完成并通过 CI Run `51762521373`（`179 passed`，`TOTAL 5499 533 90%`），历史修复版本 `83db863be65eb368f4c5437413c672c946ecf579`。
