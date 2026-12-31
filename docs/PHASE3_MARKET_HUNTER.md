# PHASE 3 — MARKET HUNTER & UNIFIED AI GATEWAY (R3)

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase3-market-hunter`
- **R3 唯一固定基线**：`9bc7f8d96ee0b0e5b4576af56293ba4ee3f30b54`（CI Run `52885702480`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**PHASE 3 未通过最终独立审批；离线 Mock 验证不等于真实 LLM 验证；研究异常不等于交易信号；保持 `Paper Only`**）

## 一、R3 三大工作包整改摘要
- **工作包 A（正式可信运行时）**：`MarketHunterService.from_runtime()` 强制从数据库 `ConfigService.get_active_snapshot()` 加载唯一 `ACTIVE` 配置快照（缺失 Fail-Closed 禁回退 YAML）、绑定固定 `HUNTER_AGENT` 只读视图与独立 `session_factory`；正式模式禁传入 `db`（`MH-R2-04`）与 `billing_month`（`R3-A2`）；分离 `logical_task_id` 与 `trace_id`（`R3-A3`）；调用 Provider 前拦截重复 `run_id`（`R3-A4`）；新增 `AIBudgetService.reconcile_unknown_reservation()` 仅允许管理角色对账释放 `BILLING_UNKNOWN`（`R3-A5`）；未分类异常报告 `error_code="BILLING_UNKNOWN"`。
- **工作包 B（正式 `ResearchDataEligibility`）**：新增 `agents/hunter/eligibility.py`，在扫描与 AI 调用前校验 `FROZEN`、`VERIFIED_PIT`、`query_mode` 与非封存区域；成交量基准新增缺失时槽守卫（`volume_baseline_slot_gap`）；`HunterScanResult`/`HunterRunReport` 显式区分 `series_count`、`completed_detectors_count`、`skipped_detectors_count`、`quality_rejected_count`、`coverage_status`（`FULL`/`PARTIAL`/`INSUFFICIENT`/`QUALITY_REJECTED`）。
- **工作包 C（脱敏与回归证据）**：AI 输出 `ValidationError` 仅写入固定安全说明 `"invalid_ai_output:schema_validation_failed"`（不持久化任何原始输入片段）；补齐双市场均合格成交量独立计算（`Spot=4x`, `Perp=5x`）与 `decision_time`/`created_at` 单独篡改检出。

## 二、R3 新增与升级映射（完整保留 42 项原始编号）
- `R3-A1/A2` / `MH-R1-19/20/22` / `MH-R2-04`：`tests/test_phase3_r3_acceptance.py::test_r3_a1_a2_from_runtime_binds_active_config_and_forbids_db_and_month`、`test_r3_a2_missing_active_config_fails_closed`
- `R3-A3` / `MH-R1-25`：`tests/test_phase3_r3_regressions.py::test_r3_reg_02_same_logical_task_different_trace_id_must_dedup`
- `R3-A4`：`tests/test_phase3_r3_regressions.py::test_r3_reg_01_duplicate_run_id_must_not_invoke_provider_twice`
- `R3-A5`：`tests/test_phase3_r3_acceptance.py::test_r3_a5_reconcile_unknown_reservation_requires_admin_role`
- `R3-B1`：`tests/test_phase3_r3_acceptance.py::test_r3_b1_eligibility_rejects_disallowed_qualification`
- `R3-B3`：`tests/test_phase3_r3_regressions.py::test_r3_reg_03_volume_baseline_missing_slot_must_not_emit_normal_surge`
- `R3-C1` / `MH-R2-09`：`tests/test_phase3_r3_regressions.py::test_r3_reg_04_ai_validation_error_must_not_persist_raw_input_secret`
- `MH-R1-02` / `MH-R2-11` / `MH-R2-12`：`tests/test_phase3_r3_acceptance.py::test_r3_c2_dual_eligible_spot_perp_volumes_and_separate_index_tamper`

## 三、R2 历史记录（基线 `d9d90d8`）
- **`P3-R1-P0-A`（原子幂等派发权）**：`reserve_budget()` 在月份锁事务内校验 `idempotency_key` 与 `request_digest`（Alembic 迁移 `c3d4e5f6a709`）；同一 Key 并发最多一次派发，已 `RELEASED`/`SETTLED`/`RESERVED`/`BILLING_UNKNOWN` 均拒绝复用；不同请求语义抛 `AIBudgetConflictError`。
- **未分类异常保守计费**：仅 `ProviderFailedBeforeDispatchError` 允许释放预占；`TimeoutError` 及任何未分类异常保守标记 `BILLING_UNKNOWN`。
- **扫描器与报告加固**：`effective_cutoff = min(decision_time, manifest.research_as_of, manifest.data_cutoff)`；未知 OHLCV 周期拒绝绕过连续性守卫；仅实际完成计算的检测器递增 `evaluated_series_count`（非连续两根 K线返回 `INSUFFICIENT_DATA`）；严禁单假设混用同 symbol 不同 `market_type` 证据；异常信息脱敏（`[REDACTED]`）；旧版 `hunter_runs` 缺列抛 `MIGRATION_REQUIRED`；重开校对 `decision_time` / `created_at` 索引列与正文一致。

## 二、`MH-R2-01`–`MH-R2-12` 回归映射

| 编号 | 语义 | 真实 pytest Node ID | 验证类型 | 结果 |
| :--- | :--- | :--- | :--- | :--- |
| MH-R2-01 | 同 Key 双 Gateway 并发最多一次派发 | `tests/test_phase3_r2_acceptance.py::test_mh_r2_01_03_concurrent_same_key_and_conflict` | INTEGRATION_VERIFIED | PASS |
| MH-R2-02 | 已 `RELEASED` 预占禁直接复用派发 | `tests/test_phase3_r2_regressions.py::test_r2_reg_01_released_idempotency_key_must_be_rejected` | INTEGRATION_VERIFIED | PASS |
| MH-R2-03 | 同 Key 不同请求语义明确冲突 | `tests/test_phase3_r2_acceptance.py::test_mh_r2_01_03_concurrent_same_key_and_conflict` | INTEGRATION_VERIFIED | PASS |
| MH-R2-04 | 正式 Hunter 独立 `session_factory` 事务防回滚 | `tests/test_phase3_r2_acceptance.py::test_mh_r1_02_04_14_22_spot_perp_volume_universe_unknown_signal_and_formal_tx` | INTEGRATION_VERIFIED | PASS |
| MH-R2-05 | 未分类发送后异常（`TimeoutError`）保留预占 | `tests/test_phase3_r2_regressions.py::test_r2_reg_02_unclassified_provider_exception_must_keep_budget_reserved` | INTEGRATION_VERIFIED | PASS |
| MH-R2-06 | `effective_cutoff` 按 Manifest 截止取 `min` | `tests/test_phase3_r2_regressions.py::test_r2_reg_04_effective_cutoff_must_be_capped_by_manifest_cutoff` | INTEGRATION_VERIFIED | PASS |
| MH-R2-07 | 未知检测周期禁绕过连续性守卫 | `tests/test_phase3_r2_acceptance.py::test_mh_r2_07_unknown_timeframe_does_not_bypass_continuity_guard` | INTEGRATION_VERIFIED | PASS |
| MH-R2-08 | 同 symbol 不同 `market_type` 证据混用拒绝 | `tests/test_phase3_r2_regressions.py::test_r2_reg_05_mixed_market_type_evidence_must_be_rejected` | INTEGRATION_VERIFIED | PASS |
| MH-R2-09 | 异常信息脱敏，报告不留敏感原文 | `tests/test_phase3_r2_acceptance.py::test_mh_r2_09_11_error_sanitization_and_index_column_tamper` | INTEGRATION_VERIFIED | PASS |
| MH-R2-10 | 旧 `hunter_runs` 缺列抛 `MIGRATION_REQUIRED` | `tests/test_phase3_r2_regressions.py::test_r2_reg_06_legacy_hunter_db_missing_digest_column_requires_migration` | INTEGRATION_VERIFIED | PASS |
| MH-R2-11 | `decision_time`/`created_at` 索引篡改检出 | `tests/test_phase3_r2_acceptance.py::test_mh_r2_09_11_error_sanitization_and_index_column_tamper` | INTEGRATION_VERIFIED | PASS |
| MH-R2-12 | 非连续两根 K线返回 `INSUFFICIENT_DATA` | `tests/test_phase3_r2_regressions.py::test_r2_reg_03_non_consecutive_two_bars_must_return_insufficient_data` | INTEGRATION_VERIFIED | PASS |

## 三、`MH-R1-01`–`MH-R1-30` 验收映射

| 编号 | 语义 | 真实 pytest Node ID | 验证类型 | 结果 |
| :--- | :--- | :--- | :--- | :--- |
| MH-R1-01 | 同 symbol Spot/Perp 禁混算假 `PRICE_JUMP` | `tests/test_phase3_r1_regressions.py::test_r1_reg_01_spot_and_perp_same_symbol_must_not_mix` | INTEGRATION_VERIFIED | PASS |
| MH-R1-02 | 不同市场成交量基准禁混算 | `tests/test_phase3_r1_regressions.py::test_r1_reg_01_spot_and_perp_same_symbol_must_not_mix` | INTEGRATION_VERIFIED | PASS |
| MH-R1-03 | 同周期原生与派生行情隔离 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_03_04_origin_isolation_and_spot_only_universe` | INTEGRATION_VERIFIED | PASS |
| MH-R1-04 | 资产池仅 Spot 合格不含 Perp | `tests/test_phase3_r1_acceptance.py::test_mh_r1_03_04_origin_isolation_and_spot_only_universe` | INTEGRATION_VERIFIED | PASS |
| MH-R1-05 | 缺失时槽禁单周期 `PRICE_JUMP` | `tests/test_phase3_r1_regressions.py::test_r1_reg_02_missing_time_slot_must_not_trigger_single_bar_price_jump` | INTEGRATION_VERIFIED | PASS |
| MH-R1-06 | 缺量/基准样本不足明确跳过 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | INTEGRATION_VERIFIED | PASS |
| MH-R1-07 | 全样本不足返回 `INSUFFICIENT_DATA` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | INTEGRATION_VERIFIED | PASS |
| MH-R1-08 | 平稳合格返回 `NO_ANOMALIES` 零调用 | `tests/test_phase3_market_hunter.py::test_hunter_skips_llm_when_no_anomalies_and_synthesizes_grounded_hypotheses` | INTEGRATION_VERIFIED | PASS |
| MH-R1-09 | 质量资格不合格禁生成假设 | `agents/hunter/service.py`（完整独立 `ResearchDataEligibility` 保留后续强化） | PARTIAL | — |
| MH-R1-10 | 未来质量报告不得用于更早扫描 | `agents/hunter/scanner.py`（依赖冻结 Dataset PIT 边界） | PARTIAL | — |
| MH-R1-11 | `INDICATIVE` 不得冒充 `SETTLED` | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | INTEGRATION_VERIFIED | PASS |
| MH-R1-12 | 非 8h Funding 明确记录未支持 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_11_12_indicative_ignored_and_non_8h_flagged` | INTEGRATION_VERIFIED | PASS |
| MH-R1-13 | 跨资产 BTC 证据冒充 ETH 拒绝 | `tests/test_phase3_r1_regressions.py::test_r1_reg_03_cross_asset_evidence_spoofing_rejected` | INTEGRATION_VERIFIED | PASS |
| MH-R1-14 | 不存在 `signal_id` 拒绝 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-15 | 整数 `evidence_signal_ids`/禁止字段拦截 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-16 | 全部假设拒绝保留原因与信号 | `tests/test_phase3_r1_regressions.py::test_r1_reg_03_cross_asset_evidence_spoofing_rejected` | INTEGRATION_VERIFIED | PASS |
| MH-R1-17 | Provider 失败保留失败记录 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-18 | 预算耗尽不调用 Provider 并保留记录 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-19 | 固定 `HUNTER_AGENT` 身份防注入 | `tests/test_phase3_market_hunter.py::test_hunter_rejects_non_hunter_role_view` | INTEGRATION_VERIFIED | PASS |
| MH-R1-20 | 配置版本与摘要来自 `ACTIVE` | `agents/hunter/service.py::MarketHunterService.from_runtime` | PARTIAL | — |
| MH-R1-21 | PG16 并发预占(30) vs 结算(30) | `tests/test_postgres_integration.py::test_pg_full_lifecycle_migrations_concurrency_and_recovery` | INTEGRATION_VERIFIED | CI 验证中 |
| MH-R1-22 | 调用方回滚不丢失费用账本 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency` | INTEGRATION_VERIFIED | PASS |
| MH-R1-23 | `BILLING_UNKNOWN` 不释放预占 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency` | INTEGRATION_VERIFIED | PASS |
| MH-R1-24 | 三段式独立短事务不持锁等待网络（PG16 并发） | `tests/test_postgres_integration.py::test_pg_full_lifecycle_migrations_concurrency_and_recovery` | INTEGRATION_VERIFIED | CI 验证中 |
| MH-R1-25 | 重复 `idempotency_key` 禁重复计费 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency` | INTEGRATION_VERIFIED | PASS |
| MH-R1-26 | 修订历史基准改变证据摘要 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |
| MH-R1-27 | SQLite 报告篡改重开检出 | `tests/test_phase3_r1_regressions.py::test_r1_reg_04_sqlite_tampered_report_must_be_detected_on_reopen` | INTEGRATION_VERIFIED | PASS |
| MH-R1-28 | 同 `run_id` 重复保存禁覆盖 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-29 | 未来数据不影响过去检测结果 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |
| MH-R1-30 | 全新 Python 解释器复现一致 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |

## 三、测试与覆盖率
- 单次全量非 PG 测试：`372 passed, 0 failed, 0 skipped`（`42.53s`，`TOTAL 8529 797 91%`）。
- 前置失败回归（`db38294`）：`4 failed in 1.49s` → 修复后 `4 passed`（注：`test_r1_reg_04` 1 行将硬编码 `'NO_ANOMALIES'` 改为 `rep.status`，因单根 K线现正确归类为 `INSUFFICIENT_DATA`）。
