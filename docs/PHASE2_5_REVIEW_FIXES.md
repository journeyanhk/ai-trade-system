# PHASE 2.5 — SEVENTH INDEPENDENT SOURCE REVIEW (TWO FINAL BLOCKERS ONLY) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`86634557d97bb859bbee3d42b5a77353a3417aa2`（CI Run `51902115503`）
- **状态**：已完成两大最终阻断项修复（原子证明关联事务 + 跨物理修订链独立判断与正式结算价格证据）、真实 SQLite 触发器前置红测、固定 `-18.10` 预期补强与单次全量 `250 passed` 验证，待最终审批（**未标记 APPROVED、未进入 PHASE 2.6**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_seventh_regressions.py`）
修复前针对 `8663455` 实际执行：**`3 failed in 1.25s`**（真实 SQLite `BEFORE INSERT` 触发器故障注入）：
1. `test_r7_fail_01_batch_proof_link_failure_must_rollback_formal_batch`：第 2 条 proof link 触发器中止后，第 1 条已独立提交且正式批次未回滚
2. `test_r7_fail_02_obs_upgrade_proof_failure_must_rollback_observation`：证明 B 写入触发器中止后，`observation_index` 行数已由 `1` 增至 `2`
3. `test_r7_fail_03_cross_physical_chain_local_version_must_not_hide_diff_rate`：`unknown/v2` 与 `8h/v1` 不同经济内容静默忽略未抛 `DataConflictError`

修复后上述 3 项保持原样全部通过。

## 二、两大最终阻断项修复矩阵
| 编号 | 生产源码 | 闭环内容 | 状态 |
| :--- | :--- | :--- | :--- |
| **FINAL-P0-02** | `data/storage/index_store.py`、`data/storage/duckdb_store.py`、`data/collectors/ingestion.py` | 将 `proof_links` 正式传入 `commit_logical_batch()` 与 `record_observation_evidence()`，在**同一 SQLite `BEGIN IMMEDIATE ... COMMIT` 事务**内与 `revision_index`、`observation_index`、`batch_files`、`batch_manifest`、`logical_batches`、`journal_outbox` 原子提交；移除 `ingestion.py` 提交后的独立 `link_funding_event_proof()` 循环 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-03** | `data/derivatives/cashflow.py`、`data/derivatives/__init__.py` | 显式识别 `physical_chain_id` 与权威 `economic_revision_num`：跨物理分区同经济内容幂等去重，不同经济内容缺少权威 `economic_revision_num` 抛 `DataConflictError`（具备权威顺序时按差额调整 `-2.00 -> -2.50, delta=-0.50`）；新增不可变 `SettlementPriceEvidence`（含 `from_mark_price_record()` 与规范化 SHA-256 `price_evidence_id`），支持独立价格修订差额（`10000 -> 10100, delta=-0.01`）、防外部价格篡改、防旧价格回退及同版异值冲突拒绝 | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量 pytest 与固定预期
- **跨月离线 Fixture**：`test_r6_ev_04` 补齐 `assert len(out1) == len(out2) == 3`、`price_evidence_id`/`price_revision_id` 逐字段比较及离线确定性预期 `Decimal("-18.10")`（非真实账户记录）。
- **单次完整命令**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`250 passed, 0 failed, 0 skipped`（`29.67s`，`98 warnings`，`TOTAL 6154 607 90%`）**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`（`openInterestHist` 交易所保留期限制）、`NOT_INDEPENDENTLY_VERIFIED`。

## 四、已登记的非阻断技术债候选（待负责人确认）
- 真实旧版 Funding 全套历史迁移 Fixture（早于正式历史迁移）
- 完整官方端点限额依据矩阵与多独立窗口预算（早于正式持续采集及多年历史归档）
- 正式任务强制可信 limiter 绑定与 OI 历史保留不足特殊分类
- 混合短页越界数据排除后再推断周期
- 重叠及等价 Funding 证明重建规则
- 10 万及 100 万根压力测试（早于大规模归档）
- 完整正式账户费用流水（早于实际 Paper 账户费用执行）

---

## 历史记录
- **R6（`d1e1e16` → `8663455`）**：CI Run `51902115503`，`244 passed`（`TOTAL 6051 593 90%`）。
- **R5（`b065406` → `d1e1e16`）**：CI Run `51899869217`，`234 passed`（`TOTAL 6043 598 90%`）。
- **R4（`13561a2` → `b065406`）**：CI Run `51797366204`，`225 passed`（`TOTAL 5986 612 90%`）。
- **R3（`ec5da2b` → `13561a2`）**：CI Run `51789093544`，`211 passed`（`TOTAL 5958 622 90%`）。
- **R2（`83db863` → `ec5da2b`）**：CI Run `51771294552`，`195 passed`（`TOTAL 5787 575 90%`）。
- **R1（`b7e0879` → `83db863`）**：CI Run `51762521373`，`179 passed`（`TOTAL 5499 533 90%`）。
