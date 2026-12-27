# PHASE 2.5 剩余 `FINAL-P0-03` & PHASE 2.6 FIRST REVIEW 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **统一基线**：`ee3b723ad9a250166b9ace712b8bcf7b2366f9d0`（CI Run `52043399264`）
- **状态**：已完成 PHASE 2.5 剩余 1 组 P0 接线与 PHASE 2.6 首次独立审查核心整改，单次全量 `267 passed`（90%），待独立复核（**未进入 PHASE 2.7**）

## 一、PHASE 2.5 `FINAL-P0-03` 剩余正式入口闭环
- **前置失败回归**（`tests/test_phase2_5_final_wiring_regressions.py`）：修复前 **`3 failed in 0.35s`** → 修复后全部通过。
- **修复提交**（`44b8706`）：
  - `FundingSettlementEventFactory.from_settled_record()` 显式生成 `physical_chain_id = f"{exchange}|{market_type}|{symbol}|{tf}|{basis}"`，绝不从 `rev_<hash>` 猜测。
  - `SettlementPriceEvidence.from_mark_price_record()` 取 `max(available_time, received_time)` 作为价格可见时间；`calculate_single()` 校验 `accounting_recorded_time >= max(funding_avail, price_avail)`。
  - `apply_or_adjust()` 增加 Funding+Price 联合防回退（`Funding v1 + Price v2 -> Funding v2 + Price v1` 抛 `DataConflictError`）。

## 二、PHASE 2.6 首次审查整改矩阵
- **前置失败回归**（`tests/test_phase2_6_review_regressions.py`）：修复前 **`6 failed in 0.32s`** → 修复后全部通过。
- **修复提交**（`d25a3eb`）：

| 编号 | 闭环内容 | 状态 |
| :--- | :--- | :--- |
| **P26-P0-01** | `quality_anomalies` 主键升级为 `PRIMARY KEY (report_id, anomaly_id)`，重复异常跨报告完整保留；`record_report()` 精确重放幂等、同 ID 异值抛 `DataConflictError`；真实 SQLite 触发器验证原子回滚 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P0-02** | 保留 `query_point_in_time()` 策略 PIT 语义不变，支持透传 `research_as_of` / `data_cutoff` 并在 `detector.py` 按 `(event_time, subtype)` 检测多版本与重复（注：完整独立 `revision_index` 全历史审计视图仍作为后续增强） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P0-03** | 区分 `theoretical_slots`、`due_slots`、`pending_slots`、`observed_slots`、`missing_slots`；结合 `effective_cutoff` 与 `receive_grace_seconds`，未到期 K 线不报缺失 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P0-04** | 移除 `evaluate_partition_from_store()` 隐式 `SYSTEM_CORE` 默认值；校验记录 5 元身份一致性（`IDENTITY_MISMATCH`）；Funding 按 `rate_kind` 隔离 `INDICATIVE` 与 `SETTLED` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P1-01** | 补齐 `STALE_MARKET_DATA`（60s 实时 snapshot）、`HEARTBEAT_TIMEOUT`（120s）、`ABNORMAL_SPREAD`（5 倍中位数基准，严格排除未来样本） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P1-02** | 缺失槽位重置连续零成交量计数并跳过跨缺口单根跳价；同槽位 `[v1 A, v1 A, v2 B]` 精确分离 `duplicate_count=1` 与 `revision_count=1`；拒绝 `bool`/`NaN`/`Inf`/负数阈值 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **P26-P1-03** | 报告持久化 `detector_version`、`decision_time`、`research_as_of`、`data_cutoff`、`effective_cutoff` | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、单次完整全量验证
- **命令**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`267 passed, 0 failed, 0 skipped`（`28.48s`，`98 warnings`，`TOTAL 6607 639 90%`）**
- **登记技术债**：`proof_links` 的 Journal/Outbox 完整恢复测试、完整独立 `revision_index` 全历史质量审计视图、旧版 `DataQualityStore` Schema 在线迁移工具。
