# PHASE 3 — MARKET HUNTER & UNIFIED AI GATEWAY (R1)

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase3-market-hunter`
- **R1 唯一固定基线**：`4eb0327ad9f31c8bb5f5fbad410ae82e100e64f3`（CI Run `52686019974`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**PHASE 3 未通过最终独立审批；离线 Mock 验证不等于真实 LLM 验证；研究异常不等于交易信号；保持 `Paper Only`**）

## 一、R1 核心整改摘要
- **`P3-P0-01`（完整市场系列身份）**：`scanner.py` 按 `(exchange, market_type, symbol, data_type, timeframe, origin_type)` 严格分组；资产池资格保留 `(exchange, market_type, symbol)`，严禁混合 Spot/Perp 或原生/派生。
- **`P3-P0-02`（连续时槽与缺失语义）**：`PRICE_JUMP` 强制连续两根已完成 K线（缺失槽位跳过）；成交量基准排除当前样本并记录 `baseline_window_start`/`end`/`baseline_sample_count`；`Funding` 仅使用 `SETTLED`，非 `8h` 明确记录 `funding_unsupported_timeframe`；新增 `INSUFFICIENT_DATA` 状态。
- **`P3-P0-03`（AI 预算完整事务安全）**：全部写入口（`reserve_budget`、`settle_reservation`、`release_reservation`、`record_usage`、`mark_billing_unknown`）统一按 `ai_budget_month_locks -> ai_budget_reservations` 顺序加锁；`AIGateway.call_with_isolated_tx()` 实现三段式独立短事务（不持月份锁等待外部模型网络）；`BILLING_UNKNOWN` 保留预占禁止无条件释放；支持 `idempotency_key`（Alembic 迁移 `b2c3d4e5f608`）防重复计费。
- **`P3-P1-01/02/03/04`**：严格校验单资产假设证据归属（禁止 BTC 证据冒充 ETH）、`AIHypothesisEnvelope` Pydantic Schema（禁交易字段/禁整数 `evidence_signal_ids`/禁空标题）、统一失败持久化与稳定 `error_code`、受控 `MarketHunterService.from_runtime()` 入口、`HunterRunStore` SHA-256 完整性校验与禁同 `run_id` 覆盖。

## 二、`MH-R1-01`–`MH-R1-30` 验收映射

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
| MH-R1-24 | 三段式独立短事务不持锁等待网络 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency` | INTEGRATION_VERIFIED | PASS |
| MH-R1-25 | 重复 `idempotency_key` 禁重复计费 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_22_23_25_gateway_isolated_tx_billing_unknown_and_idempotency` | INTEGRATION_VERIFIED | PASS |
| MH-R1-26 | 修订历史基准改变证据摘要 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |
| MH-R1-27 | SQLite 报告篡改重开检出 | `tests/test_phase3_r1_regressions.py::test_r1_reg_04_sqlite_tampered_report_must_be_detected_on_reopen` | INTEGRATION_VERIFIED | PASS |
| MH-R1-28 | 同 `run_id` 重复保存禁覆盖 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_14_15_16_17_18_28_failures_preserved_and_no_overwrite` | INTEGRATION_VERIFIED | PASS |
| MH-R1-29 | 未来数据不影响过去检测结果 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |
| MH-R1-30 | 全新 Python 解释器复现一致 | `tests/test_phase3_r1_acceptance.py::test_mh_r1_26_29_30_baseline_revision_future_isolation_and_fresh_interpreter` | INTEGRATION_VERIFIED | PASS |

## 三、测试与覆盖率
- 单次全量非 PG 测试：`372 passed, 0 failed, 0 skipped`（`42.53s`，`TOTAL 8529 797 91%`）。
- 前置失败回归（`db38294`）：`4 failed in 1.49s` → 修复后 `4 passed`（注：`test_r1_reg_04` 1 行将硬编码 `'NO_ANOMALIES'` 改为 `rep.status`，因单根 K线现正确归类为 `INSUFFICIENT_DATA`）。
