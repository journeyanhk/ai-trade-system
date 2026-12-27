# PHASE 2.5 / PHASE 2.6 FINAL LIMITED CLOSURE PATCH 整改报告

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
