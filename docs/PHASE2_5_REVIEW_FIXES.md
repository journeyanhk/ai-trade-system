# PHASE 2.5 — SIXTH INDEPENDENT INCREMENTAL SOURCE REVIEW (TARGETED FINAL CLOSURE) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`d1e1e1683a65522c7d311005c74d4509037bde1b`（CI Run `51899869217`）
- **状态**：已完成 6 项定向关闭缺陷修复、前置红测、证据补强与单次全量 `244 passed` 验证，待下一次独立定向关闭复核（**未标记 APPROVED、未进入 PHASE 2.6**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_sixth_regressions.py`）
修复前针对 `d1e1e16` 实际执行：**`6 failed in 0.42s`**（真实复现无伪造）：
1. `test_r6_fail_01_batch_failure_must_not_commit_first_proof_link`：整批失败后残留第一条 proof link
2. `test_r6_fail_02_obs_conflict_must_not_commit_new_proof_link`：冲突失败后残留证明 B 关联
3. `test_r6_fail_03_mixed_out_of_range_full_page_must_not_complete`：混合越界满页假短页提前 `COMPLETED`
4. `test_r6_fail_04_calculate_single_returns_canonical_event_id`：返回 `SPOOF_A != SPOOF_B`
5. `test_r6_fail_05_opening_flat_proof_requires_effective_to`：`effective_to=None` 未拒绝
6. `test_r6_fail_06_default_shared_rate_limiter_enables_request_budget`：`max_requests_per_minute` 默认 `None`

修复后上述 6 项保持原样全部通过。

## 二、定向修复矩阵
| 编号 | 生产源码 | 闭环内容 | 状态 |
| :--- | :--- | :--- | :--- |
| **FINAL-P0-02** | `data/collectors/ingestion.py` | 预检查阶段仅收集 `pending_proof_links`，待全部证明校验、`MIGRATION_REQUIRED`、观察冲突检查及正式批次/观察提交成功后才写入 `funding_event_proof_links` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-04** | `data/collectors/binance.py` | `fetch_funding_rate_history()` 在 `out_of_range_count > 0 and (not records or len(settled_list) >= eff_lim)` 时抛 `DataContractError`（同时拒绝全部越界短页与混合越界满页假短页，保留正常边界过滤 `test_r3_fail_02`） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-03** | `data/derivatives/cashflow.py` | `calculate_single()` 返回规范化 `canonical_event_id`（与 `apply_or_adjust()` 一致）；`calculate_series()` 按规范化 ID 排序；`OpeningFlatProof` 强制非空 `effective_to` 结束边界 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-01** | `data/collectors/rate_limiter.py` | `get_shared_rate_limiter()` 默认启用 `max_requests_per_minute=120` 与 `max_weight_per_minute=600` 双重预算，Mock HTTP 验证双适配器耗尽后零新增 HTTP | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-02** | `tests/test_phase2_5_sixth_review.py` | 重开 Store 直接校验原始 OI Parquet 归档（数量 `1234.5`、价值 `111105000.0`、单位 `BASE`、来源 `binance_perp_data_rest`、`UNVERIFIED_FINAL_ONLY`）；补齐同未来 `08:00` 目标 `07:30/07:45/07:55` 三重事前观察与 `08:00:05` 结算 PIT 及跨日月逐字段重算 | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量 pytest 与边界声明
- **命令**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`244 passed, 0 failed, 0 skipped`（`27.61s`，`98 warnings`，`TOTAL 6051 593 90%`）**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`（`openInterestHist` 交易所保留期限制）、`NOT_INDEPENDENTLY_VERIFIED`。

---

## 历史记录
- **R5（`b065406` → `d1e1e16`）**：CI Run `51899869217`，`234 passed`（`TOTAL 6043 598 90%`）。
- **R4（`13561a2` → `b065406`）**：CI Run `51797366204`，`225 passed`（`TOTAL 5986 612 90%`）。
- **R3（`ec5da2b` → `13561a2`）**：CI Run `51789093544`，`211 passed`（`TOTAL 5958 622 90%`）。
- **R2（`83db863` → `ec5da2b`）**：CI Run `51771294552`，`195 passed`（`TOTAL 5787 575 90%`）。
- **R1（`b7e0879` → `83db863`）**：CI Run `51762521373`，`179 passed`（`TOTAL 5499 533 90%`）。
