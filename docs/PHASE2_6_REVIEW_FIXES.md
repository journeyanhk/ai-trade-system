# PHASE 2.5 最终收尾 & PHASE 2.6 第二次独立审查整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **统一基线**：`fc9c9dfa8c12829438d3374c9d52624223aa2e80`（CI Run `52045031251`）
- **状态**：已完成 PHASE 2.5 `FINAL-P0-03` 最终收尾及 PHASE 2.6 第二次独立审查全部 P0/P1 核心整改（含正式 `query_quality_evidence_as_of()` 全历史质量审计视图），单次全量 `276 passed`（90%），待独立验收（**未进入 PHASE 2.7**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_2_6_r2_regressions.py`）
修复前针对 `fc9c9df` 实际执行：**`5 failed in 0.62s`**：
1. `test_r2_fail_01_explicit_rev_num_must_not_bypass_invalid_data_version`：显式 `funding_revision_num=1` 绕过非法 `data_version`
2. `test_r2_fail_02_f2p1_to_f1p2_joint_conflict`：`F2/P1 -> F1/P2` 未抛 `DataConflictError`
3. `test_r2_fail_03_same_report_id_different_anomaly_details_must_conflict`：同 `report_id` 同统计异明细未拒绝覆盖
4. `test_r2_fail_04_evaluate_partition_detects_formal_revisions`：`evaluate_partition_from_store()` 仅查策略 PIT 返回 `0` 次修订
5. `test_r2_fail_05_indicative_must_not_satisfy_settled_coverage`：仅 `INDICATIVE` 误判 `SETTLED` 完整覆盖

修复后上述 5 项全部通过。

## 二、整改闭环矩阵
| 模块 | 编号 | 闭环内容 | 状态 |
| :--- | :--- | :--- | :--- |
| **PHASE 2.5** | **FINAL-P0-03** | `from_settled_record()` 与 `from_mark_price_record()` 无条件先校验 `data_version`（显式修订号不得旁路）；统一 `_check_joint_price_regression()`（同链与跨链双向防回退：`F1/P2 -> F2/P1` 与 `F2/P1 -> F1/P2` 均抛 `DataConflictError`）；`FundingCostResult.information_available_time` 返回完整 `effective_info_avail` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **PHASE 2.6** | **P26-P0-01** | 新增完整规范化 `report_content_digest`（涵盖全部异常明细）；同 ID 异明细抛 `DataConflictError`；建表前检测旧版单主键 `quality_anomalies` 并抛 `MIGRATION_REQUIRED`（不清库） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **PHASE 2.6** | **P26-P0-02** | 在 `DuckDBParquetStore` 新增受控 `query_quality_evidence_as_of()`（保留策略 PIT 语义完全不变，严格遵循角色/可信区域/已提交文件/有界 `[start_time, end_time)` 与双截止）；`evaluate_partition_from_store()` 正式接入，实测 `01:05 -> 0`、`01:15 -> 1`、`01:25 -> 2` 及 `research_as_of`/`data_cutoff` 独立裁剪至 `0` | `IMPLEMENTED` / `INTEGRATION_VERIFIED` |
| **PHASE 2.6** | **P26-P0-03** | `SETTLED` Funding 按结算时刻 `cur + grace` 判断应到（不延迟 `+8h`）；覆盖判定保留 `rate_kind`，`INDICATIVE` 不得替代 `SETTLED` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **PHASE 2.6** | **P26-P1-01/02** | 一次性构建 `by_et` 时间索引消除 O(N²) 扫描；`evaluate_partition_from_store()` 默认使用真实 `utc_now()` 作为 `evaluated_at`（与 `decision_time` 分离）；补齐判别性价差防泄漏回归（`1..5` + 未来 `500` + 当前 `16 bps` → 基准 `3`、阈值 `15`、`CRITICAL`）与权限拒绝无写入副作用回归 | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量 pytest
- **命令**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`276 passed, 0 failed, 0 skipped`（`28.58s`，`102 warnings`，`TOTAL 6677 640 90%`）**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## 历史记录
- **R1（`ee3b723` → `fc9c9df`）**：CI Run `52045031251`，`267 passed`（`TOTAL 6607 639 90%`）。
