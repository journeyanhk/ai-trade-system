# PHASE 3 — MARKET HUNTER & UNIFIED AI GATEWAY (R5)

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase3-market-hunter`
- **R5 唯一固定基线**：`082f81e76e19e8c2f122f5465fb4a65d3e0954c0`（CI Run `52912360246`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**PHASE 3 未通过最终独立审批；离线 Mock 验证不等于真实 LLM 验证；研究异常不等于交易信号；保持 `Paper Only`**）

---

## 一、R5 核心整改摘要
- **工作包 A（正式身份与原子终态提交）**：正式 `from_runtime()` 拒绝调用方自行传入 `idempotency_key`（`SecurityViolationError`），并强制由受信任的 `eff_task_id` + `dataset_version_id` 派生稳定幂等 Key（永不为 `None`）；`HunterRunStore.claim_run()` 在 `BEGIN IMMEDIATE` 事务内同时检查 `hunter_run_claims` 与历史 `hunter_runs`（防止 R3 历史无 claim 报告被重跑）；新增原子 `finalize_claimed_run(report)`（单一 `BEGIN IMMEDIATE ... COMMIT` 事务内写入不可变 `hunter_runs` 并更新 `claim_status`，校验 `rowcount == 1`，任一步失败整体回滚），并将 `QUALITY_REJECTED`、`INSUFFICIENT_DATA`、`NO_ANOMALIES`、`INVALID_AI_OUTPUT`、`COMPLETED`、`REJECTED`、`_fail()` **全部**终态统一路由至 `finalize_claimed_run()`。
- **工作包 B（计数解耦与 Funding 时效守卫）**：`DeterministicAnomalyScanner` 将 `evaluated_series_count`（基于 6 元系列键集合 `evaluated_series_keys`）与 `completed_detectors_count`（检测器执行计数）解耦（单 OHLCV 系列运行双检测器返回 `1` 和 `2`）；新增 `max_funding_age_seconds: int = 86400`（严格相对 `decision_time` 计算），超过 24h 的陈旧 `SETTLED` Funding 记录 `funding_stale` 并跳过新鲜 `FUNDING_EXTREME` 信号。
- **工作包 C（严格结算入口与 PG16 `MH-R1-22`）**：`agents/budget.py` 抽取私有 `_settle_locked_reservation()`，普通 `settle_reservation()` 严格仅允许 `res.status == "RESERVED"`（拒绝 `BILLING_UNKNOWN`，包括 `actual_cost_usd=0`），仅受信任管理角色可经 `reconcile_unknown_reservation()` 对账；`tests/test_postgres_integration.py` 新增第 11 节 PG16 `MH-R1-22`（调用方业务事务未提交并回滚后，独立连接提交的 `Reservation` / `Usage` / `claim_status` 保持完好）；`tests/test_phase3_r5_acceptance.py` 新增 `V2` 修订已有 Funding `F1 -> F2` PIT 隔离与正式并发同 `run_id`（`threading.Event` 暂停）验收。

---

## 二、42 项完整验收追溯矩阵（`MH-R1-01..30` + `MH-R2-01..12`）

| 编号 | 原始验收语义 | 生产路径 | 真实完整 pytest Node ID | 关键判别断言 | 验证类型 | 结果 | 未覆盖边界 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| MH-R1-01 | 同 symbol Spot/Perp 禁混算假 `PRICE_JUMP` | `agents/hunter/scanner.py` | `tests/test_phase3_r1_regressions.py::test_r1_reg_01_spot_and_perp_same_symbol_must_not_mix` | `rep.signals == ()` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-02 | 双市场均合格时成交量基准互不污染 | `agents/hunter/scanner.py` | `tests/test_phase3_r3_acceptance.py::test_r3_c2_dual_eligible_spot_perp_volumes_and_separate_index_tamper` | `{"spot": 4, "perp": 5}` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-03 | 同周期原生与派生行情隔离 | `agents/hunter/scanner.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_03_04_origin_isolation_and_spot_only_universe` | 原生/派生 4h 各独立评估 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-04 | 同 symbol 同周期仅 Spot 合格拒绝 Perp | `agents/hunter/scanner.py` | `tests/test_phase3_r2_acceptance.py::test_mh_r1_02_04_14_22_spot_perp_volume_universe_unknown_signal_and_formal_tx` | Perp 命中 `universe_ineligible` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-05 | 缺失时槽禁单周期 `PRICE_JUMP` | `agents/hunter/scanner.py` | `tests/test_phase3_r1_regressions.py::test_r1_reg_02_missing_time_slot_must_not_trigger_single_bar_price_jump` | 无 `PRICE_JUMP` 信号 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-06 | OHLCV 成交量基准样本不足明确跳过 | `agents/hunter/scanner.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_03_non_consecutive_two_bars_must_return_insufficient_data` | 命中 `volume_baseline_insufficient(1)` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-07 | 非连续两根 K线且无 Funding 返回 `INSUFFICIENT_DATA` | `agents/hunter/scanner.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_03_non_consecutive_two_bars_must_return_insufficient_data` | `insufficient_data is True` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-08 | 平稳合格市场返回 `NO_ANOMALIES` 零调用 | `agents/hunter/service.py` | `tests/test_phase3_market_hunter.py::test_hunter_skips_llm_when_no_anomalies_and_synthesizes_grounded_hypotheses` | `status=="NO_ANOMALIES"`, `calls==0` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-09 | 研究资格不合格禁生成异常与假设 | `agents/hunter/eligibility.py` | `tests/test_phase3_r3_acceptance.py::test_r3_b1_eligibility_rejects_disallowed_qualification` | `QUALITY_REJECTED` | PARTIAL | PARTIAL | 完整窗口级实时质量重评与未来质量报告绑定留后续 |
| MH-R1-10 | 未来质量报告不得污染过去资格 | `agents/hunter/eligibility.py` | `tests/test_phase3_r4_acceptance.py::test_r4_e2_e3_future_isolation_and_full_14_field_fresh_interpreter` | 依赖冻结 PIT 截止 | PARTIAL | PARTIAL | 完整质量报告 PIT 选择器留后续 |
| MH-R1-11 | `INDICATIVE` 不得冒充 `SETTLED` | `agents/hunter/scanner.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | `signals == ()`, `insufficient_data` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-12 | 非 8h Funding 明确记录未支持原因 | `agents/hunter/scanner.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | `funding_unsupported_timeframe:4h` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-13 | 跨资产 BTC 证据冒充 ETH 拒绝 | `agents/hunter/service.py` | `tests/test_phase3_r1_regressions.py::test_r1_reg_03_cross_asset_evidence_spoofing_rejected` | `hypotheses == ()`, `REJECTED` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-14 | 合法 Schema/symbol 不存在 `signal_id` 拒绝 | `agents/hunter/service.py` | `tests/test_phase3_r2_acceptance.py::test_mh_r1_02_04_14_22_spot_perp_volume_universe_unknown_signal_and_formal_tx` | 命中 `unknown_signal_id:sig_missing_999` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-15 | 整数 `evidence_signal_ids`/禁止字段拦截 | `agents/hunter/models.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | `INVALID_AI_OUTPUT` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-16 | 全部假设拒绝保留原因与信号 | `agents/hunter/service.py` | `tests/test_phase3_r1_regressions.py::test_r1_reg_03_cross_asset_evidence_spoofing_rejected` | `REJECTED` 保留原因与信号 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-17 | Provider 异常保留失败运行记录 | `agents/hunter/service.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | `error_code=="BILLING_UNKNOWN"` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-18 | 预算耗尽零调用保留证据与覆盖 | `agents/hunter/service.py` | `tests/test_phase3_r4_acceptance.py::test_r4_d_rejected_partial_and_budget_failed_preserve_coverage` | `BUDGET_EXHAUSTED`, `PARTIAL`, `len(signals)==1` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-19 | 正式运行时固定 `HUNTER_AGENT` 防注入 | `agents/hunter/service.py` | `tests/test_phase3_market_hunter.py::test_hunter_rejects_non_hunter_role_view` | 非 Hunter 拒绝 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-20 | 正式 `from_runtime` 绑定 DB `ACTIVE` 快照 | `agents/hunter/service.py` | `tests/test_phase3_r3_acceptance.py::test_r3_a1_a2_from_runtime_binds_active_config_and_forbids_db_and_month` | `config_version_id`/`hash` 匹配，禁传 `billing_month` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-21 | PG16 并发预占(30) vs 结算(30) | `agents/budget.py` | `tests/test_postgres_integration.py::test_pg_full_lifecycle_migrations_concurrency_and_recovery` | `spent=30, reserved=0, remaining=20` | INTEGRATION_VERIFIED | PASS | CI 验证 |
| MH-R1-22 | 调用方回滚后已结算费用仍在 | `agents/gateway.py` | `tests/test_postgres_integration.py::test_pg_full_lifecycle_migrations_concurrency_and_recovery` | PG16 未提交业务事务回滚后 `Usage`/`Reservation`/`claim_status` 存在 | INTEGRATION_VERIFIED | PASS | PG16 实测由 CI 执行 |
| MH-R1-23 | `BILLING_UNKNOWN` 保留预占与受控对账 | `agents/budget.py` | `tests/test_phase3_r5_regressions.py::test_r5_reg_01_ordinary_settle_must_reject_billing_unknown_including_zero` `tests/test_phase3_r5_acceptance.py::test_r5_acc_02_billing_unknown_full_lifecycle` | 拒普通 settle/release（含 `0`），仅管理角色对账 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-24 | PG16 Provider 等待期间不持月份锁 | `agents/gateway.py` | `tests/test_postgres_integration.py::test_pg_full_lifecycle_migrations_concurrency_and_recovery` | 暂停期间同月预占 COMMIT | INTEGRATION_VERIFIED | PASS | CI 验证 |
| MH-R1-25 | 同 `logical_task_id` 跨 `trace_id` 幂等 | `agents/hunter/service.py` | `tests/test_phase3_r4_regressions.py::test_r4_reg_04_same_logical_task_no_explicit_key_different_trace_must_dedup` `tests/test_phase3_r5_regressions.py::test_r5_reg_02_formal_hunter_forbids_caller_idempotency_key_override` | 禁外部 Key 覆盖；`len(prov.calls) == 1` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-26 | 修订历史基准改变证据摘要 | `agents/hunter/scanner.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | `input_evidence_digest` 不同 | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-27 | SQLite 报告篡改重开检出 | `agents/hunter/store.py` | `tests/test_phase3_r1_regressions.py::test_r1_reg_04_sqlite_tampered_report_must_be_detected_on_reopen` | 抛 `ValueError` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-28 | 同 `run_id` 重复保存禁覆盖 | `agents/hunter/store.py` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | 抛 `ValueError("禁止覆盖")` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-29 | V2 修订已有 Funding/行情旧时点不变 | `agents/hunter/scanner.py` | `tests/test_phase3_r4_acceptance.py::test_r4_e2_e3_future_isolation_and_full_14_field_fresh_interpreter` `tests/test_phase3_r5_acceptance.py::test_r5_acc_04_funding_revision_f1_to_f2_pit_isolation` | 旧时点无 `F2`，晚时点见 `F2` | INTEGRATION_VERIFIED | PASS | — |
| MH-R1-30 | 全新 Python 解释器 14+ 字段复现 | `agents/hunter/scanner.py` | `tests/test_phase3_r4_acceptance.py::test_r4_e2_e3_future_isolation_and_full_14_field_fresh_interpreter` | 全部 16 字段 JSON 全等 | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-01 | 同 Key 双 Gateway 并发最多一次派发 | `agents/gateway.py` | `tests/test_phase3_r2_acceptance.py::test_mh_r2_01_03_concurrent_same_key_and_conflict` | `dispatch_count == 1` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-02 | 已 `RELEASED` 预占禁直接复用派发 | `agents/budget.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_01_released_idempotency_key_must_be_rejected` | `DuplicateIdempotentCallError` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-03 | 同 Key 不同请求语义明确冲突 | `agents/budget.py` | `tests/test_phase3_r2_acceptance.py::test_mh_r2_01_03_concurrent_same_key_and_conflict` | `AIBudgetConflictError` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-04 | 正式 Hunter 禁退回调用方同事务路径 | `agents/hunter/service.py` | `tests/test_phase3_r3_acceptance.py::test_r3_a1_a2_from_runtime_binds_active_config_and_forbids_db_and_month` | 传入 `db` 抛 `SecurityViolationError` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-05 | 未分类异常（`TimeoutError`）保留预占 | `agents/gateway.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_02_unclassified_provider_exception_must_keep_budget_reserved` | `status=="BILLING_UNKNOWN"`, `reserved=10` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-06 | `effective_cutoff` 按 Manifest 截止取 `min` | `agents/hunter/scanner.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_04_effective_cutoff_must_be_capped_by_manifest_cutoff` | `effective_cutoff == manifest_cutoff` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-07 | 未知检测周期禁绕过连续性守卫 | `agents/hunter/scanner.py` | `tests/test_phase3_r2_acceptance.py::test_mh_r2_07_unknown_timeframe_does_not_bypass_continuity_guard` | `price_jump_unsupported_timeframe(3h)` | MOCK_VERIFIED | PASS | 使用包装视图模拟 `3h` |
| MH-R2-08 | 同 symbol 不同 `market_type` 证据混用拒绝 | `agents/hunter/service.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_05_mixed_market_type_evidence_must_be_rejected` | `REJECTED` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-09 | 异常信息与 AI `ValidationError` 脱敏 | `agents/hunter/service.py` | `tests/test_phase3_r3_regressions.py::test_r3_reg_04_ai_validation_error_must_not_persist_raw_input_secret` `tests/test_phase3_r2_acceptance.py::test_mh_r2_09_11_error_sanitization_and_index_column_tamper` | 零敏感原文落盘 | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-10 | 旧 `hunter_runs` 缺列抛 `MIGRATION_REQUIRED` | `agents/hunter/store.py` | `tests/test_phase3_r2_regressions.py::test_r2_reg_06_legacy_hunter_db_missing_digest_column_requires_migration` `tests/test_phase3_r4_regressions.py::test_r4_reg_06_r2_legacy_report_digest_returns_migration_required` | 缺列/R2 旧报告均抛 `MIGRATION_REQUIRED` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-11 | `decision_time`/`created_at` 单独篡改检出 | `agents/hunter/store.py` | `tests/test_phase3_r3_acceptance.py::test_r3_c2_dual_eligible_spot_perp_volumes_and_separate_index_tamper` | 各自修改均抛 `ValueError` | INTEGRATION_VERIFIED | PASS | — |
| MH-R2-12 | 完整/部分/不足扫描覆盖状态与独立系列计数 | `agents/hunter/service.py` | `tests/test_phase3_r5_regressions.py::test_r5_reg_05_single_series_two_detectors_counts_1_and_2` `tests/test_phase3_r4_acceptance.py::test_r4_d_rejected_partial_and_budget_failed_preserve_coverage` | `evaluated_series_count=1`, `completed_detectors_count=2`, 全终态保留 `PARTIAL` | INTEGRATION_VERIFIED | PASS | — |

## 三、测试与覆盖率（R5）
- 前置失败回归（`d43f07d`）：`6 failed, 1 warning in 1.25s` → 修复后 `6 passed`（**红绿 Blob 严格一致**）。
- 专项验收：`tests/test_phase3_r5_acceptance.py`（`4 passed`：原子 `finalize_claimed_run` 触发器回滚、`BILLING_UNKNOWN` 全生命周期、正式 `from_runtime()` 并发同 `run_id` 暂停竞争、`V2` 修订 Funding `F1 -> F2` PIT 隔离）。
- 单次完整非 PG 测试：`410 passed, 0 failed, 0 skipped`（`43.38s`，`104 warnings`）。
