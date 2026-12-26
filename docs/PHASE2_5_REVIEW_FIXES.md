# PHASE 2.5 — FIFTH INDEPENDENT SOURCE REVIEW (MINIMAL FINAL CLOSURE PATCH) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`b065406b7d5414bd6122e44fd14dcbf1f2127e9c`（CI Run `51797366204`）
- **状态**：已完成原始第 8 项 HTTP 回归恢复、剩余最小最终关闭整改与单次全量 pytest 验证，待第六次独立增量源码 FINAL CLOSURE REVIEW（**未标记 APPROVED、未进入 PHASE 2.6**）

## 一、前置失败回归（Commit 1）
1. **恢复原始 `test_final_fail_08_all_out_of_range_short_page_must_not_complete`**（完全恢复自 `260c86e265e265de0f19bef76d782ae55b289d5a`，Mock HTTP → `BinancePublicAdapter` → `DerivativesBackfillService` → Checkpoint，无 `_fetch_page` 替换）；原服务层测试保留为独立名称 `test_final_supp_08_service_layer_out_of_range_guard`。
   - 修复前针对 `b065406` 实测：**`1 failed in 0.92s`**（`Failed: DID NOT RAISE DataContractError`，因 `binance.py` 静默过滤为空数组导致误判完成）。
2. **新增 `tests/test_phase2_5_fifth_regressions.py`**（3 项）：
   - 修复前实测：**`3 failed in 0.53s`**（伪造外部 `funding_event_identity` 双重扣费、伪造证明 ID 入库、`max_price_age_seconds=None` 关闭时效保护）。
3. 修复后上述 4 项全部保持原样通过（无删改断言）。

## 二、最小最终关闭修复矩阵
| 编号 | 生产源码 | 闭环内容 | 状态 |
| :--- | :--- | :--- | :--- |
| **FINAL-P0-04** | `data/collectors/binance.py`、`data/derivatives/backfill.py` | 非空全部越界 Funding HTTP 响应显式抛 `DataContractError`（拒绝静默为空页），服务层捕获并标 `FAILED`/`OUT_OF_RANGE_RESPONSE_NO_PROGRESS`；仅恢复任务时继承已持久化 `UNKNOWN`（新建任务初始为确定归属）；跨多次恢复（暂停→重开→合法空页完成）持续保留 `job_committed_rows == "UNKNOWN"`；新增 `schedule_resolver` 参数透传；补齐 `PARTIAL_PENDING_FINAL` 同一 `job_id` 恢复完成 3 根 K 线 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-03** | `data/derivatives/cashflow.py` | `apply_or_adjust()` 强制重算规范化 `compute_funding_economic_event_id()`，伪造不同外部 ID 不得双重扣费；正式非零持仓拒绝 `max_price_age_seconds=None`/非有限/负数；`OpeningFlatProof` 支持 `effective_to` 区间上限；工厂不再无证据自动设置 `px_time = settle_time` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-02** | `data/storage/index_store.py`、`data/collectors/ingestion.py` | `record_funding_schedule_proof()` 强制 UTC-aware（拒绝 naive）并按与 `FundingIntervalEvidence.interval_evidence_id` 完全相同的公式重算拒绝不匹配 ID；新增 `funding_event_proof_links` 不可变关联表记录证明 A→B 升级血缘并支持重开 Store 审计 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-01** | `data/collectors/rate_limiter.py` | 新增可选 `max_requests_per_minute` 二维请求次数滑动窗口，与 `max_weight_per_minute` 同时校验 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-02** | `tests/test_phase2_5_fifth_review.py` | 实际执行 Mock HTTP `run_oi_backfill()` → SQLite/Parquet → 重开 Store → 严格 PIT 排除 `UNVERIFIED_FINAL_ONLY` | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量验证
- **命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q
  ```
- **真实结果**：**`234 passed, 0 failed, 0 skipped`（`28.35s`，`102 warnings`）**
- **覆盖率**：**`TOTAL 6043 598 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`（`openInterestHist` 交易所保留期限制）、`NOT_INDEPENDENTLY_VERIFIED`（待第六次独立增量 Review）。

---

## 历史记录
- **R4（`13561a2` → `b065406`）**：CI Run `51797366204`，`225 passed`（`TOTAL 5986 612 90%`）。
- **R3（`ec5da2b` → `13561a2`）**：CI Run `51789093544`，`211 passed`（`TOTAL 5958 622 90%`）。
- **R2（`83db863` → `ec5da2b`）**：CI Run `51771294552`，`195 passed`（`TOTAL 5787 575 90%`）。
- **R1（`b7e0879` → `83db863`）**：CI Run `51762521373`，`179 passed`（`TOTAL 5499 533 90%`）。
