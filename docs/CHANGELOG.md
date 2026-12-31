# CHANGELOG.md — 变更日志

## [0.3.5-dev] - 2026-12-31 (PHASE 3 R5 正式幂等身份、原子终态提交与严格结算收口)
- **`agents/hunter/service.py` & `store.py`**：正式 `from_runtime()` 拒绝调用方传入 `idempotency_key` 并强制派生稳定任务幂等 Key；`claim_run()` 在 `BEGIN IMMEDIATE` 内同时检查 `hunter_run_claims` 与历史 `hunter_runs`；新增原子 `finalize_claimed_run()` 并将全部终态分支统一收口。
- **`agents/hunter/scanner.py` & `budget.py`**：解耦 `evaluated_series_count` 与 `completed_detectors_count`；新增相对 `decision_time` 的 `max_funding_age_seconds=86400` 陈旧 Funding 守卫；抽取私有 `_settle_locked_reservation()`，普通 `settle_reservation()` 严格拒绝非 `RESERVED`（含 `BILLING_UNKNOWN` 及 `0` 金额）。
- **测试与文档**：新增 `tests/test_phase3_r5_regressions.py`、`tests/test_phase3_r5_acceptance.py` 及 PG16 `MH-R1-22`；更新 `PHASE3_MARKET_HUNTER.md` 42 行矩阵（`MH-R1-09`/`MH-R1-10` 诚实标为 `PARTIAL`）；单次全量 **`410 passed, 0 failed, 0 skipped`（`43.38s`）**。

## [0.3.4-dev] - 2026-12-31 (PHASE 3 R4 原子运行权、受控对账与覆盖统计闭环)
- **`agents/hunter/store.py` & `service.py`**：新增 `hunter_run_claims` 原子运行权申请（并发同 `run_id` 不覆写主报告）；无显式 Key 时以 `logical_task_id` 自动派生稳定幂等 Key；统一通过 `_cov(scan)` 向全部终态传递真实覆盖统计。
- **`agents/budget.py` & `scanner.py`**：移除公开 `allow_unknown_release` 布尔绕过；`reconcile_unknown_reservation()` 严格校验 `BILLING_UNKNOWN` 与显式 `actual_cost_usd`；Funding 计入 `series_count` 与跳过统计；R2 历史报告缺覆盖字段明确抛 `MIGRATION_REQUIRED`；更新 42 行验收矩阵；单次全量 **`400 passed, 0 failed, 0 skipped`（`43.30s`，`TOTAL 8717 795 91%`）**。

## [0.3.3-dev] - 2026-12-31 (PHASE 3 R3 可信运行时、研究资格守卫与证据闭环)
- **工作包 A**：`MarketHunterService.from_runtime()` 绑定数据库 `ACTIVE` 配置快照与固定 `HUNTER_AGENT` 只读视图，正式模式禁传 `db` 与 `billing_month`；分离 `logical_task_id` 与 `trace_id`；Provider 调用前拦截重复 `run_id`；新增 `reconcile_unknown_reservation()` 管理权限守卫；未分类发送后异常报告 `error_code="BILLING_UNKNOWN"`。
- **工作包 B/C**：新增 `agents/hunter/eligibility.py`（`ResearchDataEligibility`）；成交量基准增加缺失时槽守卫（`volume_baseline_slot_gap`）；`HunterScanResult`/`HunterRunReport` 增加结构化覆盖计数字段与 `coverage_status`；AI `ValidationError` 仅写固定安全说明；单次全量 **`391 passed, 0 failed, 0 skipped`（`42.64s`，`TOTAL 8680 797 91%`）**。

## [0.3.2-dev] - 2026-12-31 (PHASE 3 R2 原子幂等派发、保守计费与验收闭环)
- **`P3-R1-P0-A`**：月份锁内原子校验 `idempotency_key` 与 `request_digest`（Alembic 迁移 `c3d4e5f6a709`）；拒绝复用 `RELEASED` 预占；未分类发送后异常（如 `TimeoutError`）保守标记 `BILLING_UNKNOWN`；PG16 新增 `MH-R1-24` Provider 暂停期间同月并发预占测试。
- **`scanner`/`store`/`service`**：`effective_cutoff` 取 `min(decision_time, manifest.research_as_of, manifest.data_cutoff)`；未知 OHLCV 周期拒绝绕过连续性；仅实际计算检测器递增 `evaluated_series_count`；拒绝同 symbol 不同 `market_type` 证据混用；敏感异常脱敏；旧 `hunter_runs` 缺列抛 `MIGRATION_REQUIRED`；校验 `decision_time`/`created_at` 索引列；单次全量 **`382 passed, 0 failed, 0 skipped`（`44.41s`，`TOTAL 8579 788 91%`）**。

## [0.3.1-dev] - 2026-12-30 (PHASE 3 R1 正确性、证据绑定与 AI 预算事务安全整改)
- **`P3-P0-01/02`**：`agents/hunter/scanner.py` 按完整系列身份分组并保留 `(exchange, market_type, symbol)` 资产池资格；`PRICE_JUMP` 强制连续时槽；排除自身成交量基准并记录窗口与样本数；非 `8h` Funding 明确标记未支持；区分 `INSUFFICIENT_DATA` 与 `NO_ANOMALIES`。
- **`P3-P0-03`**：`agents/budget.py` 全部写入口统一 `month_lock -> reservation` 锁顺序；新增 `BILLING_UNKNOWN` 保留与 `idempotency_key`（Alembic 迁移 `b2c3d4e5f608`）；`agents/gateway.py` 新增 `call_with_isolated_tx()` 三段式独立短事务；PG16 新增 `reserve-vs-settle` 并发交叉测试。
- **`P3-P1-01/02/03/04`**：禁止跨资产证据冒充、严格 Pydantic 输出 Schema（禁交易字段）、统一失败持久化与稳定 `error_code`、`MarketHunterService.from_runtime()`、`HunterRunStore` 摘要完整性校验与禁同 `run_id` 覆盖；单次全量 **`372 passed, 0 failed, 0 skipped`（`42.53s`，`TOTAL 8529 797 91%`）**。

## [0.3.0-dev] - 2026-12-30 (PHASE 3 Market Hunter & 统一 AI 网关)
- **`TD-02`**：新增 `ai_budget_month_locks` 表与 Alembic 迁移 `a1b2c3d4e5f7`；`AIBudgetService.reserve_budget()` 修复空月份并发竞态，并在 `tests/test_postgres_integration.py` 增加真实 PG16 双连接 `$30+$30` vs `$50` 并发测试。
- 新增 `agents/gateway.py`（模型路由、`max_calls_per_task` 防死循环、原子预算预占/结算/释放、确定性 `OfflineMockProvider`）。
- 新增 `agents/hunter/`（`models.py`、`scanner.py`、`store.py`、`service.py`），强制绑定 `HUNTER_AGENT` 只读视图，无异常省预算，过滤幻觉标的并持久化全部失败/无信号记录；单次全量 **`363 passed, 0 failed, 0 skipped`（`40.53s`，`TOTAL 8290 781 91%`）**。

## [0.2.0-rc] - 2026-12-30 (PHASE 2 最终综合验收与发布准备，未打标/未合并)
- **PHASE 2.7 R7 独立审批通过**：`811eae9b44ee298f99291816d0de3424ea00aa77`（CI Run `52676585600`）获 `APPROVED WITH NON-BLOCKING COMMENTS`。
- **82 项验收矩阵语义终校**：修正 `DSV-04/14/30`、`DSV-R1-06/07/08`、`DSV-R2-01`、`DSV-R2-04` 语义与引用（`valid_refs=108`，`missing_refs=0`，`PARTIAL=['DSV-26', 'DSV-R2-04']`，`NOT_IMPLEMENTED=['DSV-27']`）。
- 新增 `docs/PHASE2_FINAL_ACCEPTANCE.md` 与 `docs/PHASE2_TECHNICAL_DEBT.md`；同步 `PROGRESS.md`、`DEVELOPMENT_PLAN.md`、`HANDOVER.md`、`TEST_REPORT.md` 与 `CHANGELOG.md`。无任何生产代码变更。

## [0.2.7-r7] - 2026-12-30 (PHASE 2.7 R7 验收追溯矩阵恢复与判别性测试闭环)
- **工作包 A**：新增 `scripts/verify_phase2_7_matrix.py` 校验 `.venv/bin/pytest --collect-only -q tests/test_phase2_7*.py`；全面恢复 `docs/PHASE2_7_DATASET_VERSIONING.md` 82 项原始编号语义与真实 Node ID（`valid_refs=105`，`missing_refs=0`）。
- **工作包 B**：新增 `tests/test_phase2_7_r7_concurrency_and_lineage.py`（读完 `A1` 后暂停原生交叉禁 `A1+B2`、真实双派生并发新血缘、同修订异 `received_time` 物理 Parquet 核验、`DSV-R1-02` 负向断言）与 `tests/test_phase2_7_r7_repro_and_pit_order.py`（新解释器全字段扩展复现、Funding/Mark 真实历史 PIT 顺序 `08:00:10/15/25` 与独立顺序均收敛 `-2.02`）。
- **工作包 C**：`data/datasets/service.py` 新增最小保守 `P1-03` 守卫（`VERIFIED_PIT` 禁止将存在 `pending_slots > 0` 的较早截止报告当作较晚冻结截止完整覆盖证明）；新增 `tests/test_phase2_7_r7_quality_and_audit.py`（含 `DSV-R2-04` 封存统一拒绝与独立审计）；单次全量 **`358 passed, 0 failed, 0 skipped`（`37.41s`，`TOTAL 7965 753 91%`）**。

## [0.2.7-r6] - 2026-12-30 (PHASE 2.7 R6 兼容性与全量集成证据收口)
- **工作包 A**：`data/validation/store.py` 移除静默 `ALTER TABLE quality_reports ADD COLUMN input_evidence_digest` 并将 `"input_evidence_digest"` 纳入 `req_qr_cols`（旧质量库明确抛 `MIGRATION_REQUIRED` 且不清库）；`data/datasets/service.py` 消除 `_freeze_internal()` 二次 `get_report()` 读取并在 `VERIFIED_PIT` 下无条件强制核验 `input_evidence_digest`。
- **工作包 B**：新增 `tests/test_phase2_7_r6_acceptance.py`（确定性暂停/恢复真实 `_capture_source_watermarks` 双原生并发、真实组件修订 L1→L2 血缘 PIT、重开逐条 Parquet 文件归属、单数据集全模块全新解释器复现）。
- **工作包 C**：补齐 `docs/PHASE2_7_DATASET_VERSIONING.md` 82 项原始编号（`DSV-01..32`、`DSV-R1-01..26`、`DSV-R2-01..24`）诚实映射；同步 `TEST_REPORT.md`/`PROGRESS.md`/`CHANGELOG.md`；单次全量 **`350 passed, 0 failed, 0 skipped`（`36.41s`，`TOTAL 7963 762 90%`）**。

## [0.2.7-r5] - 2026-12-30 (PHASE 2.7 R5 质量输入证据身份与兼容闭环)
- **`P0-B`**：`data/validation/models.py` 新增共享 `compute_quality_input_evidence_digest()`；`DataQualityMonitor.evaluate_partition_from_store()` 与 `quality_reports.input_evidence_digest` 独立持久化实际评估输入 SHA-256；`DatasetService` 冻结时独立重算并强制比对（`VERIFIED_PIT`），彻底拦截缺失槽补录与同事件更早 Observation 导致的等计数异集合误绑定。
- **`P1-B`**：`QualityReportBinding.to_canonical_dict()` 在 `input_evidence_digest is None` 时省略该键以无损兼容 R3 历史 Manifest 摘要；新增双原生序列并发、R3 Manifest 兼容及新解释器全模块复现验收；单次全量 **`344 passed, 0 failed, 0 skipped`（`37.16s`，`TOTAL 7967 765 90%`）**。

## [0.2.7-r4] - 2026-12-27 (PHASE 2.7 R4 最小生产补丁与集成证据)
- **`P0-A`**：`PlatformDataService.create_dataset_research_view()` 禁止调用方自选高权限角色（仅允许普通研究角色）；冻结阶段校验声明区域与市场 Store 实际注册区域一致（受控允许 `LIVE_OBSERVATION` 的 `snapshot` 资源归档至 `HISTORICAL_RESEARCH`）。
- **`P0-B`**：`QualityReportBinding` 新增 `input_evidence_digest`；按 `OBSERVED_AS_OF`/`MARKET_AS_OF` 区分可见性截止判断；核验 `VERIFIED_PIT` 报告 `revision_count` 与冻结实际修订计数一致（拒绝 `Q1` 覆盖早于截止补录的 `v2`）。
- **`P1-A/B/C`**：零候选无法归属 Parquet 文件时抛 `DataContractError`；新增双进程 A 崩溃 B 独立恢复、`MARKET_AS_OF` 质量与冻结、独立双服务并发冻结测试；诚实标注 `DSV-R2-07` 为 `MOCK_VERIFIED`；单次全量 **`339 passed, 0 failed, 0 skipped`（`35.02s`，`TOTAL 7935 764 90%`）**。

## [0.2.7-r3] - 2026-12-27 (PHASE 2.7 最终有界收口整改)
- **`P0-A`**：`PlatformDataService.initialize_from_runtime()` 支持绑定受信任 `dataset_service`；`create_dataset_research_view()` 移除外部传入 `dataset_service` 参数，未绑定时抛 `DataServiceUnavailableError`。
- **`P0-B`**：冻结阶段校验全部匹配原生记录可见时间 `<= quality_report.effective_cutoff`；存在质量绑定但 `quality_store=None` 时拒绝跳过验证。
- **`P0-C`**：`query_bound_universe_as_of()` 缺省 `decision_time=None` 回落至 `as_of_time`（再取冻结上限 `min`），并在冻结阶段执行 `verify_version_integrity()`。
- **`P1-A/B/C`**：多文件歧义拒绝静默回退；补齐真实子进程 `freeze_dataset()` `os._exit(9)`、原生 `4h` vs 派生 `4h`、资产池 A/B 上限裁剪与双派生水位重试；纠正文档中旧 Fixture 描述；单次全量 **`333 passed, 0 failed, 0 skipped`（`33.93s`，`TOTAL 7905 769 90%`）**。

## [0.2.7-r2] - 2026-12-27 (PHASE 2.7 第二次独立审查定向整改)
- **`R2-P0-01`**：移除生产 `DatasetService.freeze_sealed_holdout_fixture_only()`；`PlatformDataService` 构造期绑定 `dataset_service`；`query_bound_universe_as_of()` 统一封存授权与审计；`load_verified_manifest()` 校验 `data_zone` 一致性；只读视图剥离物理文件路径。
- **`R2-P0-02`**：`_capture_source_watermarks()` 同时覆盖原生已提交文件水位与派生业务修订/血缘水位。
- **`R2-P0-03`**：`VERIFIED_PIT` 拒绝缺失来源字段的手工质量报告；`unverified_series_keys` 区分 `origin_type`；正式查询强制校验 `verify_quality_store`。
- **`R2-P0-04`**：`AssetUniverseRegistry.verify_version_integrity()` 全量重算条目 SHA-256；`query_bound_universe_as_of()` 强制知识截止 `<= min(dt, research_as_of, data_cutoff)`。
- **`R2-P1-01/02/03`**：统一 PIT 排序为 `data_version_num DESC, received_time ASC` 并按 `(revision_id, received_time)` 精确映射 Parquet 文件；更新诚实状态矩阵；单次全量 **`326 passed, 0 failed, 0 skipped`（`33.39s`，`TOTAL 7890 758 90%`）**。

## [0.2.7-r1] - 2026-12-27 (PHASE 2.7 首次独立审查整改)
- **`P27-P0-01`**：保存完整 `lineage_history` 并在查询时严格按历史 `eff` 选择血缘（无可见血缘拒绝回退未来）；重算校验 `derived_series_keys` 防冒充；拒绝派生 `EXPLORATORY_ESTIMATED`。
- **`P27-P0-02`**：冻结前后捕获并重验原生分区提交水位（最多重试 3 次，并发持续变更抛 `DataConflictError`）。
- **`P27-P0-03`**：移除生产 `freeze_dataset()` 的 `allow_sealed_holdout_fixture` 布尔开关（独立 Fixture 入口隔离）；`HoldoutAccessAuditor` 分离真实 UTC `request_time` 与 `simulated_decision_time`；`PlatformDataService.create_dataset_research_view()` 正式接线；新增真实 SQLite Trigger 故障 Fail-Closed 验收。
- **`P27-P0-04`**：质量报告绑定核验 `query_mode`、`trusted_data_zone`、`effective_cutoff <= eff_cutoff`；记录 `unverified_series_keys`；支持 `load_verified_manifest(..., verify_quality_store=qs)` 摘要/丢失复核。
- **`P27-P1-01/02/03`**：DuckDB `filename=true` 逐记录精确文件归属且隔离无关窗口外文件；强制校验并绑定 `asset_universe_digest`/`rule_version` 与 `query_bound_universe_as_of()`；补齐新进程全字段复现与 Funding/Mark 正式费用互操作；单次全量 **`318 passed, 0 failed, 0 skipped`（`32.18s`，`TOTAL 7830 752 90%`）**。

## [0.2.7-dev] - 2026-12-27 (PHASE 2.7 数据集版本、不可变快照、研究隔离与可复现)
- **PHASE 2.5 APPROVED**：独立源码审查确认 `54e8a18f27018db9a5484d55c0ba8d94f702fd8d`（CI Run `52064071891`）为 `APPROVED WITH NON-BLOCKING COMMENTS`。
- 新增 `data/datasets/`（`models.py`、`store.py`、`universe.py`、`audit.py`、`service.py`、`__init__.py`）：不可变规范化 `DatasetManifest`、生命周期状态机、SQLite WAL + 文件锁原子冻结、Parquet/Manifest 完整性校验、历史资产池 `AssetUniverseRegistry`、独立短事务 Fail-Closed `HoldoutAccessAuditor`、原生/派生血缘与质量报告绑定、`ReadOnlyResearchDataView` 及探索性延迟隔离。
- 新增 `tests/test_phase2_7_dataset_versioning.py`（`DSV-01`~`DSV-32`）；单次全量 **`310 passed, 0 failed, 0 skipped`（`31.24s`，`TOTAL 7714 741 90%`）**；新增 `docs/PHASE2_7_DATASET_VERSIONING.md`。

## [0.2.5-final-micro-patch] - 2026-12-27 (PHASE 2.5 统一价格事件可比较性守卫 & PHASE 2.6 正式验收)
- **PHASE 2.6 APPROVED**：独立源码审查确认 `7003a41a2fc2e9059c20fdbc75ebfbfd2fb72a6d`（CI Run `52060867672`）为 `APPROVED WITH NON-BLOCKING COMMENTS`，正式结束。
- **PHASE 2.5 (`cfb7fa8`)**：将 `price_event_key` 可比较性判断（含缺失身份降级保护）提升至 `apply_or_adjust()` 进入 `cross_chain` 与 Funding 修订顺序比较之前的公共路径，消除 Funding 升级绕过跨来源 Mark 比较的问题；单次全量 **`302 passed, 0 failed, 0 skipped`（`29.39s`，`TOTAL 6877 657 90%`）**。

## [0.2.6-r6-two-issue-closure] - 2026-12-27 (PHASE 2.5 / 2.6 最终两项关闭补丁)
- **PHASE 2.5 (`b0154e8`)**：`SettlementPriceEvidence` 与 `FundingCostResult` 携带 `price_event_key`；`apply_verified_settlement()` 强制 Mark `timeframe="snapshot"` 且 `mark.event_time == funding.event_time`；`apply_or_adjust()` 拒绝不同 `price_event_key` 比较局部版本号（`07:59 v2` 不得覆盖 `08:00 v1`）；补强合法 `UNVERIFIED_FINAL_ONLY` Mark 来源资格拒绝验收。
- **PHASE 2.6 (`83853fc`)**：新增 `spread_baseline_lookback_seconds`（默认 `3600s`）纳入 `threshold_policy_digest()`（11 项）；`evaluate_realtime_spread_from_store()` 直接将 `start_time` 传入 `query_point_in_time()` 有界查询；单次全量 **`301 passed, 0 failed, 0 skipped`（`30.13s`，`TOTAL 6875 657 90%`）**。

## [0.2.6-r5-boundary-patch] - 2026-12-27 (PHASE 2.5 / 2.6 R5 最小生产边界补丁)
- **PHASE 2.5 (`2cf8a4d`)**：新增受控正式入口 `FundingCashflowCalculator.apply_verified_settlement()`，复用 `validate_market_row()` 重算核验 `content_hash`/`revision_id`/`data_version`/`is_final=True`/`availability_basis`（仅剥离 `_PIT_QUERY_METADATA_WHITELIST`），拒绝缺失 `mark_price_record` 与 `OBSERVED` 搭配 `UNVERIFIED_FINAL_ONLY` Mark，禁止缺少价格修订证据的结果覆盖权威状态。
- **PHASE 2.6 (`8650bb8`)**：`check_spread_anomaly()` 优先支持正式 `bid_price`/`ask_price`；新增 `evaluate_realtime_spread_from_store()`（`timeframe="1m"` 默认）并完成正式 `SpreadSnapshotRecord` E2E；`evaluate_realtime_snapshot()` 降级为 `OFFLINE_REALTIME_DIAGNOSTIC` / `UNVERIFIED_DIAGNOSTIC`；拒绝未来时间戳；`min_spread_samples` 纳入 `threshold_policy_digest()`；`funding_rate` 保守标为 `COVERAGE_UNVERIFIED` / `False` 并绑定摘要与旧库 `MIGRATION_REQUIRED`；同步 8 份文档；单次全量 **`297 passed, 0 failed, 0 skipped`（`29.86s`，`TOTAL 6855 657 90%`）**。

## [0.2.6-r4-strict-entry] - 2026-12-27 (PHASE 2.5 / 2.6 严格入口与质量接线最终定向补丁)
- **PHASE 2.5 (`9c8f695`)**：`apply_or_adjust()` 在跨链同经济内容更新前执行 `_check_joint_price_regression(1)` 并保持返回对象与 `_applied[key]` 一致；`SettlementPriceEvidence.from_mark_price_record()` 强制校验 `data_type='mark_price'`、`is_final=True`、非空身份字段与可选 `content_hash`；新增正式端到端 `Funding + Mark -> Ingestion -> SQLite/Parquet -> PIT -> Evidence -> Factory -> Cashflow` 验收测试。
- **PHASE 2.6 (`78ae65c`)**：`DataQualityMonitor` 新增 `threshold_policy_digest()` 并纳入 `DataQualityReport` / `report_content_digest` / `quality_reports` Schema（检测等效 `aa95535` 缺列旧库抛 `MIGRATION_REQUIRED`）；`get_report()` 拒绝空 `report_content_digest`；`check_spread_anomaly()` 禁止裸绝对 `spread` 混入 bps 基准并过滤标的身份；新增正式入口 `evaluate_realtime_snapshot()`；单次全量 **`289 passed, 0 failed, 0 skipped`（`29.35s`，`TOTAL 6767 643 90%`）**。

## [0.2.6-final-closure] - 2026-12-27 (PHASE 2.5 / 2.6 最终限定收尾补丁)
- **PHASE 2.5**：显式 `funding_revision_num`/`price_revision_num` 必须匹配 `data_version`；禁止外部覆盖 `physical_chain_id`；`from_mark_price_record()` 校验 `data_type`/`is_final`/非空 `revision_id`；跨链同内容更新同步保留最新 `economic_revision_num`（`e1->e3->e2` 终值 `-1`）。
- **PHASE 2.6**：重复异常带序号避免 `INSERT OR IGNORE` 丢失；`get_report()` 校验 `persisted_digest == recomputed_digest`；检测等效 `fc9c9df` 旧版 `quality_reports` 缺列并抛 `MIGRATION_REQUIRED`；`evaluate_partition_from_store()` 正式填充 `query_mode` 与可信 `trusted_data_zone`；单次全量 **`281 passed, 0 failed, 0 skipped`（`28.90s`，`TOTAL 6712 647 90%`）**。

## [0.2.6-patch2] - 2026-12-27 (PHASE 2.5 最终收尾 & PHASE 2.6 第二次独立审查整改)
- **PHASE 2.5 (`7c974b5`)**：`from_settled_record()` 与 `from_mark_price_record()` 无条件校验 `data_version`；统一 `_check_joint_price_regression()`（双向防回退）；返回 `effective_info_avail`。
- **PHASE 2.6**：`DuckDBParquetStore` 新增受控 `query_quality_evidence_as_of()`（保留策略 PIT 语义，实测 `01:05/01:15/01:25` 修订 `0/1/2` 与双截止裁剪）；`report_content_digest` 防同统计异明细覆盖；旧单主键表 `MIGRATION_REQUIRED` 检测；`SETTLED` Funding 按结算时刻应到且 `INDICATIVE` 不得替代覆盖；消除 O(N²) 扫描；分离真实 `evaluated_at` 与 `decision_time`；单次全量 **`276 passed, 0 failed, 0 skipped`（`28.58s`，`TOTAL 6677 640 90%`）**。

## [0.2.6-patch1] - 2026-12-27 (PHASE 2.5 剩余 `FINAL-P0-03` 闭环 & PHASE 2.6 首次审查整改)
- **PHASE 2.5 (`44b8706`)**：`FundingSettlementEventFactory.from_settled_record()` 显式生成 `physical_chain_id`；`SettlementPriceEvidence.from_mark_price_record()` 取 `max(available_time, received_time)`；`calculate_single()` 校验完整费用可见时间；`apply_or_adjust()` 增加 Funding+Price 联合防回退。
- **PHASE 2.6 (`d25a3eb`)**：`quality_anomalies` 复合主键 `(report_id, anomaly_id)` 且禁止静默覆盖不同内容报告；分离 `theoretical_slots`/`due_slots`/`pending_slots`；移除隐式 `SYSTEM_CORE` 默认；隔离 Funding `INDICATIVE`/`SETTLED`；补齐 60s 实时新鲜度、120s 心跳、5x 价差防泄漏；跨缺口重置零成交量与跳价；精确分离同槽重复与修订；单次全量 **`267 passed, 0 failed, 0 skipped`（`28.48s`，`TOTAL 6607 639 90%`）**。

## [0.2.6-dev] - 2026-12-27 (PHASE 2.5 正式验收 & PHASE 2.6 数据质量与异常监控)
- **PHASE 2.5 APPROVED**：项目负责人正式验收 `760d4c90eae0415b09a3ce7f21285f63c6f76707`（CI Run `52042813523`，`250 passed`，90%），批准启动 PHASE 2.6。
- 新增 `data/validation/`（`models.py`、`detector.py`、`store.py`、`__init__.py`）：
  - 确定性检测缺失槽位、重复记录、迟到数据、多版本修订、OHLC 完整性异常、精确 `Decimal` 跳价、连续零成交量停滞、UTC 时间桶错位、非法负值及交易所时钟偏移。
  - 新增 `DataQualityStore`（SQLite WAL），单事务原子持久化评估报告与全部异常事件（保留全部历史，禁止静默删除；`expected_slots==0` 时 `completeness_ratio` 保持 `None`）。
  - 新增 `evaluate_partition_from_store()` 无缝对接 `DuckDBParquetStore` 严格 PIT 读取路径。
- 新增 `tests/test_phase2_6_data_quality.py`；单次完整全量测试：**`255 passed, 0 failed, 0 skipped`（`28.42s`，`TOTAL 6469 632 90%`）**。

## [0.2.5-final-patch4] - 2026-12-27 (PHASE 2.5 第七次独立审查两大最终阻断项关闭)
- `FINAL-P0-02`：将 `proof_links` 正式传入 `commit_logical_batch()` 与 `record_observation_evidence()`，在同一 SQLite `BEGIN IMMEDIATE ... COMMIT` 事务内原子提交；真实触发器故障注入验证整批回滚及恢复重放幂等。
- `FINAL-P0-03`：增加 `physical_chain_id` 与权威 `economic_revision_num`（跨物理链不同经济内容缺少权威顺序抛 `DataConflictError`，具备权威顺序时按差额调整 `-0.50`）；新增不可变 `SettlementPriceEvidence` 支持独立价格修订差额 `-0.01`、防外部篡改与防回退；`test_r6_ev_04` 补齐离线确定性预期 `Decimal("-18.10")`。
- 单次完整全量测试：**`250 passed, 0 failed, 0 skipped`（`29.67s`，`TOTAL 6154 607 90%`）**。

## [0.2.5-final-patch3] - 2026-12-26 (PHASE 2.5 第六次独立增量审查定向关闭整改)
- `FINAL-P0-02`：`MarketIngestionService` 将 `pending_proof_links` 延迟至全部校验与正式批次/观察提交成功后写入，消除失败批次/冲突观察残留孤立 proof link。
- `FINAL-P0-04`：`fetch_funding_rate_history()` 拒绝全部越界及混合越界满页（`out_of_range_count > 0 and (not records or len(settled_list) >= eff_lim)`）。
- `FINAL-P0-03`：`calculate_single()` 与 `calculate_series()` 统一使用规范化 `canonical_event_id`；`OpeningFlatProof` 强制非空 `effective_to`。
- `FINAL-P1-01/02`：`get_shared_rate_limiter()` 默认启用 `max_requests_per_minute=120`；补齐原始 OI Parquet 重开直读、三重事前 Funding 观察 PIT 及跨日月逐字段重算；单次完整全量测试：**`244 passed, 0 failed, 0 skipped`（`27.61s`，`TOTAL 6051 593 90%`）**。

## [0.2.5-final-patch2] - 2026-12-26 (PHASE 2.5 第五次独立审查最小最终关闭整改)
- 恢复 `260c86e` 原始 Mock HTTP 第 8 项越界回归并保留服务层补充测试；`fetch_funding_rate_history()` 非空全部越界抛 `DataContractError`；`DerivativesBackfillService` 仅恢复时继承 `UNKNOWN` 并在多次恢复中持续保留、透传 `schedule_resolver`、补齐 `PARTIAL_PENDING_FINAL` 恢复完成。
- `apply_or_adjust()` 强制重算规范化 `compute_funding_economic_event_id()` 防止伪造 ID 双重收费；拒绝非零持仓 `max_price_age_seconds=None`；`OpeningFlatProof` 支持 `effective_to`；工厂移除无证据 `px_time=settle_time`。
- `record_funding_schedule_proof()` 强制 UTC-aware 与规范化 ID 重算校验；新增 `funding_event_proof_links` 表保留证明 A→B 升级关联；`SharedWeightRateLimiter` 新增可选 `max_requests_per_minute` 二维预算。
- 单次完整全量测试：**`234 passed, 0 failed, 0 skipped`（`28.35s`，`TOTAL 6043 598 90%`）**。

## [0.2.5-final-closure] - 2026-12-25 (PHASE 2.5 第四次独立增量审查 FINAL CLOSURE PATCH)
- `FINAL-P0-01`：`_fetch_reference_klines()` 默认执行 `_get_valid_clock_state(market_type="perp")` 并使用真实 `self.close_safety_window_seconds`。
- `FINAL-P0-02`：`MarketIngestionService` 写入 `CONFIRMED` Funding 前强制校验 `funding_schedule_proofs` 权威表及未来证明拒绝。
- `FINAL-P0-03`：工厂拒绝非法/缺失 `data_version`；费用默认强制 `DEFAULT_MAX_PRICE_AGE_SECONDS=300.0`；`unknown:v1 -> 8h:v1` 同经济内容幂等去重；同刻等价持仓按 `position_snapshot_identity` 确定性排序。
- `FINAL-P0-04`：未完成参考 K 线暂停 `PARTIAL_PENDING_FINAL`；全部区间外短页拒绝 `COMPLETED`；`update_checkpoint()` 新增 `mark_job_committed_unknown` 持久化 SQL `NULL`（两页崩溃重开后保持 `"UNKNOWN"`）；`resume_job()` 校验任务语义本身。
- `FINAL-P1-01/02`：`DerivativesBackfillService` 自动绑定共享限频器；`MIGRATION_REQUIRED` 前置到精确重放之前；OI 按 `(event_time, data_version_num, received_time)` 排序防晚到旧 `v2` 覆盖 `v10`；全量 **`225 passed, 0 failed, 0 skipped`（`TOTAL 5986 612 90%`）**。

## [0.2.5-patch3] - 2026-12-25 (PHASE 2.5 第三次独立增量审查生产贯通整改)
- `R3-P0-01`：`PartitionIndexStore` 新增不可变 `funding_schedule_proofs` 表及 `persist_to_index_store()` / `from_index_store()`；`interval_evidence_id` 哈希绑定 `exchange` + `symbol` + `verified_at`（24 位），重开 Store 可反查。
- `R3-P0-02`：`MarketIngestionService` 生产接入 `is_legacy_funding_signature()`，遇到旧版 3 字段 Funding 签名抛出 `MIGRATION_REQUIRED` 保守拒绝；`funding_revision_num` 严格正整数校验。
- `R3-P0-03`：正式计费拒绝通配符持仓（`MISSING_POSITION_IDENTITY`）；新增受控 `OpeningFlatProof`；严格 `position_side` 白名单；同刻冲突快照顺序无关检测；增加 `STALE_REFERENCE_PRICE` 与 `BAD_DATA_QUALITY`。
- `R3-P0-04`：参考 K 线强校验 UTC 标准时间桶、`event_time == open_time`、`close_time == open_time + timeframe`、`mark_price/index_price == close`；`_fetch_reference_klines()` 复用交易所服务器时钟偏移/RTT 保守下界判定 `is_final`。
- `R3-P0-05`：`DerivativesBackfillService` 增加完整持久化任务身份校验、`resume_job(job_id)`、严格 `[start_time, end_time)` 半开区间、端点 `effective_limit` 上限规范化、OI/Mark/Index 统一回补入口及崩溃恢复 `"UNKNOWN"` 归属统计。
- `R3-P1-01/02`：修复 HTTP 418 `ip_global=True` 与 `acquire()` 全局冷却检查，验证 Mock HTTP 418/429 跨适配器零新增请求；新增真实子进程 `os._exit(9)` 提交后检查点前崩溃恢复与跨进程 `FormalSchedulerLock` 竞争测试；全量 **`211 passed, 0 failed, 0 skipped`（`TOTAL 5958 622 90%`）**。

## [0.2.5-patch2] - 2026-12-25 (PHASE 2.5 第二次独立增量审查整改)
- `R2-P0-01`：`FundingScheduleResolver` 新增 `resolve_as_of()` / `resolve_for_reconstruction()`；`FundingRateRecord` 与 `ARROW_SCHEMAS["funding_rate"]` 贯通 6 个官方周期证据字段；`CONFIRMED` 强制官方证据，`ESTIMATED` 强制推断方法。
- `R2-P0-02`：新增 `FundingSettlementEventFactory.from_settled_record(...)` 重算确定性 `funding_event_identity`（严禁信任调用方 ID）；新增 `is_legacy_funding_signature()` / `funding_signatures_equivalent()` 兼容旧版 3 字段 Funding 签名。
- `R2-P0-03`：`FundingCashflowCalculator` 强制 `VALID_CALCULATION_MODES`、`TRUSTED_SETTLEMENT_PRICE_SOURCES`、精确边界默认 `AMBIGUOUS`、`(calculation_mode, context_id, event_id)` 复合隔离键、`calculate_series()` 标的隔离与同刻冲突拒绝。
- `R2-P0-04`：`MarkPriceRecord`/`IndexPriceRecord` 补齐完整参考 K 线 OHLC 与 `open_time`/`close_time`；`_fetch_reference_klines` 收紧为保守 `is_final = req_start >= close_dt`。
- `R2-P1-01/02/03`：新增受控 `DerivativesBackfillService`（支持跨进程锁与子进程幂等恢复）；`SharedWeightRateLimiter` 支持 HTTP 418 全局 IP 冷却 `"__ip_global__"`；OI 严格 PIT 与数值排序、`value_currency` 及 `period == timeframe` 强校验；新增 `tests/test_phase2_5_second_review.py`（`DERIV-R2-01`~`16`），全量 **`195 passed, 0 failed, 0 skipped`（`TOTAL 5787 575 90%`）**。

## [0.2.5-patch1] - 2026-12-25 (PHASE 2.5 首次独立审查整改)
- `P0-01`：`IMPLEMENTED_DATA_TYPES` 与 `ARROW_SCHEMAS` 正式接入 `mark_price`、`index_price`、`open_interest`；`BinancePublicAdapter` 新增 `fetch_funding_info`、`fetch_premium_index_bundle`、`fetch_open_interest`、`fetch_open_interest_hist`、`fetch_mark_price_klines`、`fetch_index_price_klines` 并完成 Mock HTTP→SQLite/Parquet→PIT 闭环。
- `P0-02`：彻底移除 `binance.py` 中仅凭调用参数 `funding_interval_hours` 生成 `CONFIRMED` 与 `round()` 推断，接入 `FundingScheduleResolver` 官方证据；严格拒绝 `1d`/`8h`、`1m`/`1h`、`4h`/`8h` 矛盾。
- `P0-03/04/05`：新增稳定 `compute_funding_economic_event_id`；`FundingCashflowCalculator` 增加整型 `funding_revision_num` 防回退（`v1→v2→v1` 保 `-2.5`，`v10` 优于 `v2`）、拒绝 naive 时间/错配 symbol/未来持仓/缺价来源/非法入账序，缺持仓默认 `MISSING_POSITION_EVIDENCE`。
- `P1-01/02/03`：OI 重采样拒绝混标/混周期/`UNVERIFIED`；分页器超 `max_pages` 返回 `MAX_PAGES_REACHED` 与 `next_cursor`；新增 `tests/test_phase2_5_review_fixes.py`，4 处依赖隐式 `CONFIRMED` 的旧测试升级为显式证据 Fixture；全量 **`179 passed`（90% 覆盖率）**。

## [0.2.5-dev] - 2026-12-25 (PHASE 2.5 永续合约行情与资金费用基础)
- **关闭 `R3-P1-02`**：`FundingRateRecord` 移除 `timeframe` 隐式 `CONFIRMED` 逻辑，缺省保守标为 `UNKNOWN`，强制校验 `timeframe`/`funding_interval_hours`/`funding_interval_status` 一致性。
- 扩展 `compute_business_signature("funding_rate", ...)` 纳入 `next_funding_time`（UTC ISO）、`funding_interval_hours`、`funding_interval_status`、`timeframe`。
- 新增 `data/derivatives/`（`funding.py`、`contracts.py`、`oi.py`、`cashflow.py`、`pagination.py`）：周期证据历史有效区间解析、Mark/Index/Premium/Spread/OI 契约、OI 状态重采样、真实结算事件分页与线性 USDT 永续纯 `Decimal` 资金费用现金流计算器。
- 新增 `tests/test_phase2_5_derivatives.py`（`DERIV-01`~`36`），全量 **`172 passed, 0 failed, 0 skipped`（`TOTAL 5281 513 90%`）**；新建 `docs/PHASE2_5_DERIVATIVES.md`。

## [0.2.4-accepted] - 2026-12-25 (PHASE 2.4 正式验收通过 & PHASE 2.5 授权)
- PHASE 2.4 独立复核结论：`APPROVED WITH NON-BLOCKING COMMENTS`（`336faa5c79a321e0523d8d37983f039e05bab998`，CI Run `51757251514`），`FINAL-GATE-01-A`/`01-B`/`02` 正式关闭。
- 登记延期技术债务：`TD-P2-05`、`TD-P2-06-A`/`B`/`C`/`D`（保留 `TD-P2-03`/`04`）。
- 正式授权进入 PHASE 2.5（永续合约行情、资金费用、Mark/Index/Spread、OI 与确定性资金费用现金流基础）。

## [0.2.4-final-gates] - 2026-12-25 (PHASE 2.4 最终关闭门槛)
- `FINAL-GATE-01-A`：`materialize_derived_bars()` 通过 `threading.local()` 复用单次来源快照（消除二次查询竞态）；`DerivedBarStore._validate_source_component_state()` 严格校验槽位数、`revision_id`/`content_hash` 与重算 `source_digest`。
- `FINAL-GATE-01-B`：旧库缺失 `source_state_json` 保守拒绝（`MIGRATION_REQUIRED`），候选槽位缺失/不一致及同来源版本异值（无论早/同/晚）一律拒绝。
- `FINAL-GATE-02`：`published_at` 移至文件锁 + SQLite `BEGIN IMMEDIATE` + 冲突预检查完成后取得（事务内最终发布准备时刻），真实锁与写事务竞争均验证不可倒填。
- 新增 `MTF-FINAL-01`~`06` 并补强 `MTF-R2-05`（子进程重启精确逐字段比对）与 `MTF-R2-06`（血缘表零新增断言），登记 `TD-P2-05`；全量 `167 passed`（90% 覆盖率）。

## [0.2.4-patch2] - 2026-12-25 (PHASE 2.4 二次独立审查限定整改)
- `R2-P0-01`：纠正 `materialize_derived_bars()` 取时顺序（先计算后取 `actual_completed_at`，获取发布锁后再取 `published_at`），禁止锁等待期间倒填可用时间。
- `R2-P0-02`：持久化逐组成 `source_state_json`，拦截反序物化回退权威来源状态（同时兼容 `A1→B→A2` 及精确重放幂等）。
- `R2-P0-03`：分离独立正式发布权限（`_PUBLISH_ALLOWED_ROLES = {SYSTEM_CORE}`），普通 AI 研究角色禁止直接发布正式派生行情。
- `R2-P0-04`：`MARKET_AS_OF` 血缘可见时间使用完整目标 `available_time`，删除无截止时间未来血缘兜底逻辑（fail-closed）。
- `R2-P1-01/02`：`OHLCVAggregator` 强制 `validate_market_row` 重算校验防伪造 `content_hash`/`revision_id`；严格 `query_mode`/`availability_basis` 白名单；新增受控 `query_derived_lineage_audit()`；新增 `MTF-R2-01`~`12`（全量 `161 passed`，90% 覆盖率）。

## [0.2.4-patch1] - 2026-12-25 (PHASE 2.4 首次独立审查 P0-01~04 & P1-01~04 整改)
- `P0-01`：引入受控实际完成时钟 `clock_fn`（默认 `utc_now()`），`OBSERVED_AS_OF` 校验目标 `available_time`/`received_time <= cutoff`。
- `P0-02`：分离 `compute_as_of`（只读）、`materialize_derived_bars`（发布）、`query_derived_point_in_time`（PIT 查询）、`query_derived_revision_audit`（受控审计）；`aggregate_point_in_time` 默认 `record_derived=False`。
- `P0-03`：新增独立 `DerivedBarStore`（SQLite WAL + `fcntl.flock` + `RLock`），支持原子发布回滚、并发无重复修订、`A→B→A` 重放幂等与跨进程重启恢复。
- `P0-04`：受控数据区域绑定、普通研究角色禁用完整审计、全部返回值深拷贝不可变。
- `P1-01~04`：完整目标 UTC 时间桶与半开区间 `[start_time, end_time)`、独立血缘事件与时点裁剪、强制重算哈希防伪造、6 元身份对账与空输入 `NO_DATA`；新增 `MTF-R1-01`~`20`（全量 `149 passed`，90% 覆盖率）。

## [0.2.4-dev] - 2026-12-25 (PHASE 2.4 多周期 K 线聚合与 PIT 血缘)
- 确认关闭 PHASE 2.3（`2f695cefa5637f429710ef28f614de61611d5653`，CI Run `51736996837`）。
- 新增 `data/aggregation/`（`TimeframeSpec`、`OHLCVAggregator`、`AggregationService`、`AggregationLineage`、`AggregationResult`、`InvalidTimeframeError`、`MissingComponentError`、`reconcile_native_vs_derived`）。
- 强制先按 `decision_time`/`research_as_of`/`data_cutoff`/`query_mode` 过滤来源再以精确 `Decimal` 聚合；禁止向下拆分、静默填补、混拼来源模式或跨数据区域聚合；区分 `EXCHANGE_NATIVE` 与 `DERIVED_AGGREGATION` 并跟踪业务内容与血缘变化。
- 新增 `tests/test_phase2_4_mtf_aggregation.py`（`MTF-01`~`22`），全量 `145 passed, 0 failed, 0 skipped`（`TOTAL 4389 462 89%`）。

## [0.2.3-final-closure] - 2026-12-25 (PHASE 2.3 CLOSE-01/02 最终关闭)
- `CLOSE-01`：持久化 `REBUILD_INCOMPLETE:` 标记，确保无 journal 重建中断后重复调用 `normal_recovery` 及进程重启均持续 `RECOVERY_REQUIRED` 拒绝 `READY` 与正式读写（`CLOSE-01-A`/`B`）。
- `CLOSE-02`：`FormalSchedulerLock` 写入真实 `os.getpid()` 且支持同线程重入；`run_formal_backfill_job` 拒绝异路径 `lock_path` 覆盖；`run_backfill`/`resume_job` 直接调用同样强制获取部署级 OS 互斥锁（`CLOSE-02-A`/`B`）；全量 `140 passed`（90%）。

## [0.2.3-final-gates] - 2026-12-25 (PHASE 2.3 最终验收门槛关闭)
- `FINAL-GATE-01`：`normal_recovery` 强制预校验 `commit_journal` 全部批次并基于稳定 `event_id` 执行 at-least-once 幂等消费，严禁半恢复误标 `READY` 或在 `REBUILDING` 中断后误信部分索引；`verify_archive_integrity()` 对已提交正式文件真实损坏持久化锁定 `RECOVERY_REQUIRED` 阻断正式读写（与孤儿/临时文件区分）。
- `FINAL-GATE-02`：新增 `FormalSchedulerLock` 与统一正式入口 `run_formal_backfill_job`，第二调度进程在发出首个 HTTP 请求前被 OS 级非阻塞 `flock` 拒绝。
- `FINAL-P1`：`backfill_jobs` 持久化 `attempt_inserted_rows`/`duplicate_hit_rows`/`pre_existing_events`/`job_committed_rows`/`archive_unique_events`（缺基线显式返回 `"UNKNOWN"`），新增 `tests/test_phase2_3_final_gates.py`（全量 `137 passed`，90% 覆盖率）。

## [0.2.3-patch3] - 2026-12-25 (PHASE 2.3 第三次独立审查最终限定整改)
- `R3-P0-01`：SQLite 正式元数据为权威，新增同事务 `journal_outbox` 与跨进程 `_journal.lock` 幂等导出 `commit_journal.jsonl`；生产 `normal_recovery` 禁止调用 `reset_partition_state_for_test()` 清空完好索引。
- `R3-P0-02`：修复底层 `append_market_data_batch` 在 `received_time >= first_rx` 提前 `continue` 丢失观察证据的缺陷；旧库 `last_rx` 迁移改为聚合 `observation_index` 的 `MIN`/`MAX`。
- `R3-P0-03`：`SharedWeightRateLimiter` 精确按 `request_seq` 释放乱序预占并单调 `max` 更新服务端权重；新增 `get_shared_rate_limiter()` 使多下载器实例默认共享预算与冷却。
- `R3-P1-01/02/03`：分离 `rows_written` / `attempt_inserted_rows` / `duplicate_hit_rows` / `logical_committed_rows`；统一 `run_backfill` 与 `resume_job` 语义校验；拆分 `observed_source_coverage_complete` / `reconstructed_source_coverage_complete` / `verified_pit_eligible` 禁止混拼来源；新增 `R3-BF-01`~`11`（全量 `131 passed`，90% 覆盖率）。

## [0.2.3-patch2] - 2026-12-25 (PHASE 2.3 第二次独立审查限定整改)
- `R2-P0-01`：引入不可变校验日志 `commit_journal.jsonl`，区分 `normal_recovery` 与 `legacy_migration`；禁止扫描磁盘重注册未提交/孤儿文件；`_committed_parquet_files` 遇缺失文件立即 `RECOVERY_REQUIRED`。
- `R2-P0-02`：观察证据与新修订原子提交；`revision_index` 追踪 `[first_rx, last_rx]` 拦截 `A05→A30→B20` 迟到异值；同批按 `(event_time, received_time)` 排序确保 `[A05,A30]` 与 `[A30,A05]` 顺序无关。
- `R2-P0-03`：`SharedWeightRateLimiter` 维护服务端确认权重 + 本地未确认预占；`HistoricalBackfillDownloader` 默认绑定受控共享限频器。
- `R2-P1-01/02/03`：跨进程 `job_lock` + SQL CAS、精确 `inserted_rows` 统计、PyArrow 物理行数校验、分离 `archive_complete`/`exploratory_research_eligible`/`verified_pit_eligible`、周期对齐与越界页/Funding 保护；新增 `R2-BF-01`~`15`（全量 `127 passed`）。

## [0.2.3-patch1] - 2026-12-25 (PHASE 2.3 独立审查整改)
- `P0-01`：新增分区索引状态机 (`UNINITIALIZED`/`REBUILDING`/`READY`/`INCONSISTENT`/`RECOVERY_REQUIRED`) 与 `rebuild_partition_index`，`READY` 分区严禁全历史 Parquet 扫描。
- `P0-02`：实现两级三阶段原子发布 (`PREPARING` → `FILES_READY` → `COMMITTED`)，正式查询与缺失检测仅读取 `COMMITTED` 文件，`verify_archive_integrity` 检出损坏/缺失/孤儿/临时文件。
- `P0-03`：统一 `compute_business_signature`/`compute_business_hash` 封装，在 `A05→A30` 等无新版本观察时持久化 `observation_id`，底层存储同步拦截跨版本观察冲突。
- `P0-04`：按 Spot/Perp 官方端点与 `limit` 计算真实权重，将 `X-MBX-USED-WEIGHT-1M` 纳入准入判定，短 429/长 429/418 同步共享冷却。
- `P1-01/02/03`：持久化任务语义参数与并发恢复锁，新增 `evaluate_partition_coverage` 分离完成/覆盖/完整性/研究资格，新增 `BF-01`~`BF-18`（全量 `122 passed`，90% 覆盖率）及 10k 基准实测。

## [0.2.3-dev] - 2026-12-25 (PHASE 2.3 历史行情下载与增量补齐)
- 新增 `data/storage/index_store.py` (`PartitionIndexStore`)：建立四重身份（`market_event_key`、`observation_id`、`revision_index`、`batch_manifest`）增量索引与可重入单分区并发互斥锁（`RLock` + `fcntl.flock`），正式关闭 `TD-P2-03` 与 `TD-P2-04`。
- 新增 `data/collectors/rate_limiter.py` (`SharedWeightRateLimiter`)：多任务共享请求权重滑动窗口、响应头权重对齐与冷却同步。
- 新增 `data/historical/downloader.py` (`BackfillCheckpointStore`、`HistoricalBackfillDownloader`)：受控时间区间分页、限流/异常断点续传、幂等重放、缺失检测与定向增量补齐（严禁静默填补）及 SHA-256 归档完整性校验。
- 落地 `R3-P1-01`：`BinancePublicAdapter` 禁止正式 `live` 入口关闭时钟保护，历史回补近收盘边界采用保守安全截止。
- 新增 `tests/test_phase2_3_historical_backfill.py`，全量 `115 passed`（91% 覆盖率）。

## [0.2.2-accepted] - 2026-12-25 (PHASE 2.2 正式验收 & PHASE 2.3 授权)
- PHASE 2.2 独立第四次增量源码 Review 结论：`APPROVED WITH NON-BLOCKING COMMENTS`（基线 `2d7790c4fed222d4db5586fb4656872cc17fd33b`，CI Run `51709571812`）。
- 正式授权进入 PHASE 2.3（历史行情下载与增量补齐），并纳入 `TD-P2-04` 完整原始观察身份受控索引强制前置要求。

## [0.2.2-patch3] - 2026-12-25 (PHASE 2.2 FINAL PIT REPLAY PATCH)
- `R3-P0-01`：按 `(event_time, subtype, availability_basis)` 独立追踪历史版本时间边界，修复 `A1 → B → A2` 后重放 `A1` 或全批重放误归属 `v3` 问题；拒绝历史状态区间内的异值迟到插入与同 `received_time` 异值冲突（顺序无关）；确保 `ESTIMATED`/`UNVERIFIED`/`OBSERVED_LIVE`/`EXCHANGE_HISTORY_RECONSTRUCTED` 相同 OHLCV 证据互不吞没。
- 新增 `tests/test_phase2_2_pit_replay_patch.py`（`R3-EX-01`~`R3-EX-06`），修复前 5 failed / 1 passed，修复后 6 passed，全量 `110 passed`（92% 覆盖率）。
- 将 `R3-P1-01`、`R3-P1-02`、`R3-P1-03` 登记至 `docs/DEVELOPMENT_PLAN.md` 后续阶段前置门槛。

## [0.2.2-patch2] - 2026-12-22 (PHASE 2.2 FINAL REVIEW PATCH)
- `R2-P0-01`：修复 `A → B → A` 真实连续修订，纳入 `quote_volume`/`trade_count` 签名，保护更早 `received_time` 证据与反序冲突检测，确保 `UNVERIFIED_FINAL_ONLY` 不阻止后续可信观察进入 `OBSERVED_AS_OF`。
- `R2-P0-02`：live 采集默认启用带 TTL 的交易所参考时钟缓存，结合 `offset`、`RTT` 与 `close_safety_window_seconds` 保守确认收盘，同步失败或过期保守保持 `is_final=False`。
- `R2-P0-03`：删除未经确认的 `8h` 默认回退，区分 `CONFIRMED`/`ESTIMATED`/`UNKNOWN` 周期，单条或周期变更标为 `unknown`，正式初始化注册 `1h`/`4h`/`8h` Funding。
- `R2-P1-01/02/03`：对齐查询权限矩阵与 `EXPLORATORY_ESTIMATED` 拒绝、移除 `initialize_from_runtime` 默认角色并隔离未完成缓存、校验 `TRADING` 状态/有限 Decimal/超长 `Retry-After` 与探测脚本空响应非零退出码。
- 新增 `tests/test_phase2_2_final_review.py`（`R2-EX-01`~`R2-EX-15`），全量 `104 passed`（92% 覆盖率）。

## [0.2.2-patch1] - 2026-12-22 (PHASE 2.2 独立审查整改)
- `P0-01`：移除 `2分钟` 启发式可信判定，新增 `ESTIMATED_CONSERVATIVE_MODEL`，将 `UNVERIFIED_FINAL_ONLY` 排除出严格 PIT 与 `query_latest`。
- `P0-02`：新增 `data/collectors/ingestion.py` (`MarketIngestionService`) 隔离未完成 K 线监控缓存并实现确定性修订版本管理（`v1/v2/...`）；`content_hash` 排除请求观察元数据。
- `P0-03`：K 线收盘增加 `request_start_time < close_time` 跨边界保护、`check_server_time` 时钟偏差检查及原始 `closeTime` 边界校验。
- `P0-04`：分离 `fetch_funding_rate_history`（`SETTLED`）与 `fetch_current_funding_snapshot`（`INDICATIVE`），取消硬编码 `8h` 周期与编造 `next_funding_time`。
- `P1-01~P1-04`：新增 `data/service.py` (`PlatformDataService.initialize_from_runtime`) 落地 `TD-P2-01`；严格 `exchangeInfo` (`INCOMPLETE`/`ELIGIBLE`)；HTTP 418 非阻塞冷却与代理脱敏；大小写敏感周期（拒绝 `"1M"`）。
- 新增 `tests/test_phase2_2_review_fixes.py`（`EX-01`~`EX-18`）与 `scripts/probe_binance_public.py`，全量 `98 passed`（92% 覆盖率）。

## [0.2.2-dev] - 2026-12-22 (PHASE 2.2 交易所公开行情适配器)
- 新增 `data/collectors/base.py`：`ExchangeAdapter` 统一抽象（严禁传入任何交易密钥）、`initialize_trusted_data_store`（落地 `TD-P2-01`，由受信任组件初始化并冻结资源绑定）。
- 新增 `data/collectors/binance.py`：`BinancePublicAdapter`（Spot + USDT-M Perp 公开 REST K线/Funding/Spread/ExchangeInfo，支持代理与限流退避重试）及多交易所预留工厂（`okx`, `bybit`, `hyperliquid`）。
- 移动 `httpx`/`httpcore` 至 `requirements-runtime.txt` 与 `requirements-runtime.lock`。
- 新增 `tests/test_phase2_2_exchange_adapters.py`（5 项测试），全量 `92 passed`（92% 覆盖率），并完成 Binance 公开接口实测连通。

## [0.2.1-patch2] - 2026-12-22 (PHASE 2.1 FINAL REVIEW PATCH)
- `R2-P0-01`：支持同版本跨批反序写入保留最早 `received_time` 证据；三类模型统一重算并校验 `content_hash` 与 `revision_id`。
- `R2-P0-02`：所有正式读取入口统一 `_authorize_formal_data_access` 边界；支持 `freeze_resource_registry` 与冲突重绑定拒绝；`Sealed Holdout` 原始数据默认关闭。
- `P1-A/P1-B/P1-C`：`dataset_version_id` 非空抛 `NotImplementedError`；微秒非零周期对齐拒绝；`P1-C` 登记至 PHASE 2.3 验收要求；本地 `87 passed`（93% 覆盖率）。

## [0.2.1-patch1] - 2026-12-22 (PHASE 2.1 审查整改)
- `CI`：工作流重命名为 `AI Trade System CI`，增加 `feature/**` 触发。
- `P0-01`：区分 `OBSERVED_AS_OF`（同时约束 `available_time` 与 `received_time`）与 `MARKET_AS_OF`（`source_publish_time` 校验与未验证终值过滤）。
- `P0-02/P1-01/P1-02/P1-03`：强制 OHLCV/Funding/Spread 完整契约、显式 `is_final` 与 `rate_kind`、周期对齐、未知类型拒绝及显式 PyArrow Schema。
- `P0-03/P0-04/P1-04/P1-05`：同版本幂等保首见、内容冲突抛 `DataConflictError`、受信任资源区绑定、预留冻结快照字段及 `PIT-01` ~ `PIT-18` 全部测试（`79 passed`）。

## [0.2.1-dev] - 2026-12-22 (PHASE 2.1 数据契约及 Point-in-Time)
- 同步 `main` 合并提交 `ad4ad3e` 并推送稳定标签 `v0.1.0`；基于 `main` 切出 `feature/phase2-data-center`。
- 新增 `data/contracts.py`：OHLCV、Funding Rate（区分 `PREDICTED`/`SETTLED`）、Spread 精确契约与整型 `parse_data_version_num`（解决 `v2` vs `v10` 错序）。
- 升级 `data/storage/duckdb_store.py`：分离 `query_latest` 与 `query_point_in_time`（`available_time <= min(decision_time, research_as_of, data_cutoff)`、`is_final=TRUE` 与四区权限硬拦截）。
- 新增 `tests/test_phase2_1_pit_contracts.py`（5 项核心测试），全量本地测试 `75 passed`。

## [0.1.3] - 2026-12-22 (PHASE 1.2 FINAL PATCH)
- **R3-01**：移除已初始化系统对本地 YAML 的强制依赖；`bootstrap_system` 仅在全 10 张核心表均为空时才读取 YAML，正常重启完全以数据库 `ACTIVE` 快照为准。
- **R3-02**：彻底删除 `backup_db.sh` / `restore_db.sh` 自动搜索 PostgreSQL 容器逻辑，强制显式指定模式与完整容器参数。
- **R3-03**：取消 `DROP SCHEMA public CASCADE`，PG 集成测试改为动态创建并清理隔离临时空库 `aitradersys_tmp_test_<hex>`，CI 缺变量/不安全条件/全量 `SKIPPED` 直接失败。

## [0.1.2] - 2026-12-22 (PHASE 1.2 二次审查最终整改)
- **R2-P0-01**：新增 `system_bootstrap_state` 与 `BootstrapPhase` 四态机，禁止已初始化库缺状态时自动重建，区分 `risk_reduction_permitted` 与 `risk_reduction_available`。
- **R2-P0-02**：新增 `pg_test_guard` 防止测试误清理正式数据库，CI 缺 PG 变量直接失败。
- **R2-P0-03**：配置发布前完整重校验、`(scope, version_num)` 组合唯一、PG 并发咨询锁、明确 `SYSTEM_BOOTSTRAP` 与 `HUMAN_APPROVED` 身份。
- **R2-P0-04 & R2-P1-05**：生成 `requirements-runtime.lock` / `requirements-dev.lock`；CI 补全真实容器重启/数据卷重建、PG16 备份恢复演练与原始 `a8d8de4e9b06` 老库升级兼容测试。
- **R2-P1-03 & R2-P1-04**：拒绝访问审计采用独立短事务持久化；明确区分 `audit_tail_valid` 与 `audit_full_last_status`。

## [0.1.1] - 2026-12-22 (PHASE 1.1 审查整改)
- **P0-01**：新增 `OperationalReadinessService`，移除硬编码 `allow_new_risk=True`，Kill Switch 缺失视为阻断。
- **P0-02**：新增数据库级部分唯一索引 `uq_config_active_per_scope`、并发审批锁、哈希校验与已初始化无 `ACTIVE` 保护。
- **P0-03**：补全 V2.2 全部风险硬上限、跨字段约束与超精度拒绝。
- **P0-04**：新增不回退 SQLite 的 PostgreSQL 16 集成测试与 GitHub Actions CI（PG16 + Docker Compose）。
- **P1-01~P1-07 & P2-01~P2-05**：完善 AI 预算预占结算、月度增量分区 Parquet、审计链并发锁、生产凭据校验、只读/初始化分离、ValidationRunner vs AI Verifier 隔离、备份恢复脚本、依赖分离、可配置 Compose 与覆盖率报告。

## [0.1.0] - 2026-12-22 (PHASE 1)
- 初始化 V2.2 基础设施、Alembic 初始迁移、核心模型、测试与文档。
