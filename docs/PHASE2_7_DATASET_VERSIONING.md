# PHASE 2.7 — DATASET VERSIONING, IMMUTABLE SNAPSHOTS, RESEARCH ISOLATION AND REPRODUCIBILITY

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **R6 唯一固定基线**：`8b9f5a0175a963945d8af3632b68b76c28cacfb2`（CI Run `52669621733`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**未标记为 APPROVED，未进入 PHASE 3**）

## 一、Manifest 结构与权威来源
- `DatasetManifest` 采用确定性规范化 UTF-8 JSON（`Decimal` 编码为 `{"__decimal__": "..."}`，UTC 时间微秒精度编码为 `{"__utc__": "..."}`，按键排序，无未转义拼接歧义）。
- `manifest_digest`（SHA-256）严格排除运行元数据（`created_at`、`created_by`、`dataset_version_id`），确保跨进程重算稳定一致。
- 包含：`series_specs`、`records`（含 `payload_json`、`revision_id`、`content_hash`、`file_path`、`lineage_history`）、`file_refs`（实际引用 Parquet 文件路径与 SHA-256）、`quality_bindings`（含 `query_mode`、`trusted_data_zone`、`effective_cutoff`、`coverage_status`、`coverage_verified`、`input_evidence_digest`）、`unverified_series_keys`、`asset_universe_version_id`/`asset_universe_digest`/`asset_universe_rule_version`、`latency_model`。

## 二、生命周期与原子冻结一致性边界
- 生命周期：`DRAFT` → `BUILDING` → `FROZEN`（发布后不可变） / `FAILED` / `INVALIDATED`（保留原始内容与审计，严禁物理删除）。
- 仅 `FROZEN` 版本允许正式研究查询；`BUILDING`/`FAILED`/`INVALIDATED`/不存在的版本一律拒绝。
- **一致性边界**：`DatasetService._freeze_internal()` 在捕获全部原生分区已提交文件水位与派生业务修订/血缘水位（`wm_before`）后读取来源，结束后重验水位（`wm_after`）；若检测到并发变更则最多重试 3 次，仍冲突则抛 `DataConflictError`（`DSV-R1-05`）。
- 真实子进程构建期间异常退出（`os._exit(9)`），新进程重开仅可见 `BUILDING` 状态，无任何部分 `FROZEN` 版本。

## 三、R6 兼容性与防御性收口
- **`data/validation/store.py`**：移除静默 `ALTER TABLE quality_reports ADD COLUMN input_evidence_digest`，并将 `"input_evidence_digest"` 纳入 `req_qr_cols`；等效 `30a5d01` 旧质量库重开明确抛 `DataContractError("MIGRATION_REQUIRED: ...")` 且不清空旧库。R5 报告人工篡改/清空 `input_evidence_digest` 后重开 `get_report()` 抛 `DataConflictError`。
- **`data/datasets/service.py`**：`_validate_quality_binding()` 返回 `(QualityReportBinding, DataQualityReport)`，消除 `_freeze_internal()` 内二次 `quality_store.get_report(rid)` 读取；`VERIFIED_PIT` 无条件强制报告非空、`input_evidence_digest` 非空且与冻结输入独立重算摘要完全一致。
- **质量截止与应到资格说明**：当前版本校验 `rep.effective_cutoff <= eff_cutoff` 及每条冻结原生记录的可见性截止 `<= rep.effective_cutoff`；未到应到时刻的 `PENDING` 槽位不得被误宣称为已完成覆盖。
- **R3 历史兼容**：`QualityReportBinding.to_canonical_dict()` 在 `input_evidence_digest is None` 时省略该键以无损兼容 R3 历史 Manifest 摘要。

## 四、82 项原始编号诚实逐项映射（`DSV-01..32`、`DSV-R1-01..26`、`DSV-R2-01..24`）

| 编号 | 原始语义 | 生产文件 / 函数 | 实际测试函数 | 关键断言 | 验证类型 | 实际结果 | 未覆盖边界 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| DSV-01 | `DRAFT`→`BUILDING`→`FROZEN` 生命周期 | `data/datasets/store.py::DatasetVersionStore` | `test_dsv_01_to_06_lifecycle_and_immutability` | 状态迁移合法，冻结后不可变 | INTEGRATION_VERIFIED | PASS | — |
| DSV-02 | `BUILDING`/`FAILED`/`INVALIDATED` 禁查 | `data/datasets/service.py::query_dataset_as_of` | `test_dsv_01_to_06_lifecycle_and_immutability` | 非 `FROZEN` 抛错拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-03 | `manifest_digest` 确定性且排除运行元数据 | `data/datasets/models.py::DatasetManifest` | `test_dsv_01_to_06_lifecycle_and_immutability` | 异 `created_at`/`id` 同摘要 | INTEGRATION_VERIFIED | PASS | — |
| DSV-04 | 禁止重复冻结覆盖同名版本 | `data/datasets/store.py::create_building_version` | `test_dsv_01_to_06_lifecycle_and_immutability` | 抛 `DataConflictError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-05 | 废弃保留原记录不物理删除 | `data/datasets/store.py::invalidate_version` | `test_dsv_01_to_06_lifecycle_and_immutability` | 状态为 `INVALIDATED` 且行仍存在 | INTEGRATION_VERIFIED | PASS | — |
| DSV-06 | 指定版本查询不回退 `latest` | `data/datasets/service.py::query_dataset_as_of` | `test_dsv_01_to_06_lifecycle_and_immutability` | 旧版仍返回 `v1` | INTEGRATION_VERIFIED | PASS | — |
| DSV-07 | 原生多修订 A→B→A 冻结与历史 PIT | `data/datasets/service.py::_freeze_internal` | `test_dsv_07_to_10_native_pit_and_dual_cutoff` | 各时点返回对应修订 | INTEGRATION_VERIFIED | PASS | — |
| DSV-08 | `research_as_of` 与 `data_cutoff` 双截止 | `data/datasets/service.py::query_dataset_as_of` | `test_dsv_07_to_10_native_pit_and_dual_cutoff` | 取 `min` 截止裁剪 | INTEGRATION_VERIFIED | PASS | — |
| DSV-09 | `OBSERVED_AS_OF` 过滤晚到达数据 | `data/datasets/service.py::query_dataset_as_of` | `test_dsv_07_to_10_native_pit_and_dual_cutoff` | 晚 `received_time` 不可见 | INTEGRATION_VERIFIED | PASS | — |
| DSV-10 | `MARKET_AS_OF` 按发布时间重建 | `data/datasets/service.py::query_dataset_as_of` | `test_r4_acc_02_market_as_of_quality_and_freeze` | 不误拒较晚本地接收 | INTEGRATION_VERIFIED | PASS | — |
| DSV-11 | 已提交 Parquet 缺失时冻结/校验拒绝 | `data/datasets/service.py::_freeze_internal` | `test_dsv_11_to_14_integrity_and_tamper` | 缺失文件抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-12 | Parquet 内容篡改校验失败 | `data/datasets/store.py::load_verified_manifest` | `test_dsv_11_to_14_integrity_and_tamper` | SHA-256 不匹配拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-13 | Manifest 内容篡改校验失败 | `data/datasets/store.py::load_verified_manifest` | `test_dsv_11_to_14_integrity_and_tamper` | 摘要不匹配拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-14 | 重开磁盘验证完整性 | `data/datasets/store.py::load_verified_manifest` | `test_dsv_11_to_14_integrity_and_tamper` | 新建 Store 校验通过 | INTEGRATION_VERIFIED | PASS | — |
| DSV-15 | 派生记录与血缘冻结 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | 冻结含 `lineage_history` | INTEGRATION_VERIFIED | PASS | — |
| DSV-16 | 质量报告存在性与市场窗口覆盖校验 | `data/datasets/service.py::_validate_quality_binding` | `test_dsv_15_to_18_quality_and_funding_unverified` | 不存在/不匹配拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-17 | Funding `UNKNOWN` 周期保留 `COVERAGE_UNVERIFIED` | `data/datasets/service.py::_validate_quality_binding` | `test_dsv_15_to_18_quality_and_funding_unverified` | `coverage_verified=False` 保留 | INTEGRATION_VERIFIED | PASS | — |
| DSV-18 | 质量报告不可伪装 `HEALTHY` | `data/datasets/service.py::_freeze_internal` | `test_dsv_15_to_18_quality_and_funding_unverified` | 状态如实透传 | INTEGRATION_VERIFIED | PASS | — |
| DSV-19 | 历史资产池版本注册与不可变 | `data/datasets/universe.py::AssetUniverseRegistry` | `test_dsv_19_to_22_universe_and_holdout_audit` | 同版本异内容拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-20 | 资产池按知识时间防幸存者偏差 | `data/datasets/universe.py::query_as_of` | `test_dsv_19_to_22_universe_and_holdout_audit` | 未来上架不可见 | INTEGRATION_VERIFIED | PASS | — |
| DSV-21 | `SEALED_HOLDOUT` 角色隔离 | `data/datasets/audit.py::HoldoutAccessAuditor` | `test_dsv_19_to_22_universe_and_holdout_audit` | 研究角色被拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-22 | 封存访问审计独立持久化 | `data/datasets/audit.py::HoldoutAccessAuditor` | `test_dsv_19_to_22_universe_and_holdout_audit` | 审计表落盘 | INTEGRATION_VERIFIED | PASS | — |
| DSV-23 | 正式 `MarketIngestionService` 集成 | `data/datasets/service.py::_freeze_internal` | `test_dsv_23_to_25_ingestion_and_crash_recovery` | 真实采集入库后冻结 | INTEGRATION_VERIFIED | PASS | — |
| DSV-24 | 子进程构建崩溃不产生半完成 `FROZEN` | `data/datasets/store.py::DatasetVersionStore` | `test_dsv_23_to_25_ingestion_and_crash_recovery` | 仅见 `BUILDING` | INTEGRATION_VERIFIED | PASS | — |
| DSV-25 | 并发写入下冻结不崩溃 | `data/datasets/service.py::_freeze_internal` | `test_dsv_23_to_25_ingestion_and_crash_recovery` | 无损坏且可读 | INTEGRATION_VERIFIED | PASS | — |
| DSV-26 | 延迟模型元数据记录与隔离 | `data/datasets/models.py::ExploratoryLatencyModel` | `test_dsv_26_27_exploratory_latency_guard` | 元数据独立字段保存 | PARTIAL | PASS | 仅元数据隔离，无真实估算引擎 |
| DSV-27 | 原生 `EXPLORATORY_ESTIMATED` 保守拒绝 | `data/datasets/service.py::_freeze_internal` | `test_dsv_26_27_exploratory_latency_guard` | 未实现抛 `DataContractError` | NOT_IMPLEMENTED | PASS | 估算回放未实现（故意拒绝） |
| DSV-28 | 只读研究视图禁写与隔离 | `data/datasets/service.py::ReadOnlyResearchDataView` | `test_dsv_28_to_32_readonly_view_and_repro` | 仅暴露只读查询 | INTEGRATION_VERIFIED | PASS | — |
| DSV-29 | 跨进程重开结果一致 | `data/datasets/store.py::load_verified_manifest` | `test_dsv_28_to_32_readonly_view_and_repro` | 摘要与记录相等 | INTEGRATION_VERIFIED | PASS | — |
| DSV-30 | `Decimal` 精度与 UTC 微秒往返无损 | `data/datasets/models.py::canonical_json_bytes` | `test_dsv_28_to_32_readonly_view_and_repro` | 编解码无浮点误差 | INTEGRATION_VERIFIED | PASS | — |
| DSV-31 | 多序列规范化排序摘要稳定 | `data/datasets/models.py::DatasetManifest` | `test_dsv_28_to_32_readonly_view_and_repro` | 乱序输入同摘要 | INTEGRATION_VERIFIED | PASS | — |
| DSV-32 | 空窗口/无匹配数据明确处理 | `data/datasets/service.py::query_dataset_as_of` | `test_dsv_28_to_32_readonly_view_and_repro` | 返回空列表不报错 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-01 | 派生多血缘历史保留 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | `len(lineage_history) == 2` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-02 | 无可见血缘禁回退未来血缘 | `data/datasets/service.py::query_dataset_as_of` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | 早于 `t_l1` 不泄露未来血缘 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-03 | 派生 `series_key` 确定性重算防冒充 | `data/datasets/service.py::_validate_and_resolve_derived_key` | `test_p27_r1_derived_key_spoof_rejected` | ETH 冒充 BTC 拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-04 | 派生缺 `source_timeframe`/`algo` 拒绝 | `data/datasets/service.py::_validate_and_resolve_derived_key` | `test_p27_r1_derived_key_spoof_rejected` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-05 | 冻结期间并发变更重试超限拒绝 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_06_09_deterministic_two_series_native_concurrency` | 触发重试并获得一致 v2 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-06 | 派生禁止 `EXPLORATORY_ESTIMATED` | `data/datasets/service.py::_validate_and_resolve_derived_key` | `test_p27_r1_derived_exploratory_rejected` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-07 | 独立短事务审计业务回滚不丢失 | `data/datasets/audit.py::HoldoutAccessAuditor` | `test_p27_r1_audit_trigger_fail_closed` | 回滚后审计仍在 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-08 | 审计 Trigger 故障 Fail-Closed | `data/datasets/audit.py::HoldoutAccessAuditor` | `test_p27_r1_audit_trigger_fail_closed` | 阻断受保护数据返回 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-09 | 生产 `freeze_dataset` 禁封存开关 | `data/datasets/service.py::freeze_dataset` | `test_p27_r1_no_sealed_fixture_switch` | 抛 `SecurityViolationError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-10 | 分离 `request_time` 与 `simulated_decision_time` | `data/datasets/audit.py::HoldoutAccessAuditor` | `test_p27_r1_audit_trigger_fail_closed` | 两字段独立落盘 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-11 | 正式研究视图绑定运行时服务 | `data/service.py::PlatformDataService` | `test_p27_r3_platform_data_service_no_injection` | 未绑定抛不可用错 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-12 | 冻结拒绝不匹配 `query_mode` 报告 | `data/datasets/service.py::_validate_quality_binding` | `test_p27_r1_quality_binding_guards` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-13 | 冻结拒绝诊断区域报告 | `data/datasets/service.py::_validate_quality_binding` | `test_p27_r1_quality_binding_guards` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-14 | 冻结拒绝未来截止报告 | `data/datasets/service.py::_validate_quality_binding` | `test_p27_r1_quality_binding_guards` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-15 | 拒绝 `OFFLINE_REALTIME_DIAGNOSTIC` | `data/datasets/service.py::_validate_quality_binding` | `test_p27_r1_quality_binding_guards` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-16 | 未绑定质量报告序列记入 `unverified` | `data/datasets/service.py::_freeze_internal` | `test_p27_r1_quality_binding_guards` | 不默认 `HEALTHY` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-17 | 重开时校验证质量报告存在与摘要 | `data/datasets/store.py::load_verified_manifest` | `test_r5_acc_03_cross_module_quality_digest_and_fresh_interpreter_repro` | `verify_quality_store` 通过 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-18 | 逐记录 Parquet 文件精确归属 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_19_reopened_per_record_attribution_and_parquet_files` | 物理文件含精确修订/哈希 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-19 | 窗口外无关 Parquet 不污染 `file_refs` | `data/datasets/service.py::_freeze_internal` | `test_p27_r1_file_attribution_excludes_unrelated` | 仅含引用文件 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-20 | 不存在资产池版本拒绝 | `data/datasets/service.py::_freeze_internal` | `test_p27_r1_universe_binding_guards` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-21 | 绑定资产池摘要防偷换 | `data/datasets/service.py::query_bound_universe_as_of` | `test_p27_r1_universe_binding_guards` | 篡改拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-22 | 只读视图强制 `verify_files=True` | `data/datasets/service.py::ReadOnlyResearchDataView` | `test_p27_r1_readonly_force_verify` | 调用方不可关闭 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-23 | 同版本异文件归属拒绝静默回退 | `data/datasets/service.py::_freeze_internal` | `test_r3_multi_file_ambiguity_rejected` | 多文件歧义抛错 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-24 | 新进程全字段复现一致 | `data/datasets/store.py::load_verified_manifest` | `test_r6_dsv_r2_22_23_full_cross_module_fresh_interpreter_repro` | JSON 逐字段全等 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-25 | 冻结记录与 `apply_verified_settlement` 互操作 | `data/derivatives/cashflow.py::apply_verified_settlement` | `test_r6_dsv_r2_22_23_full_cross_module_fresh_interpreter_repro` | `-1.00/-1.01/-2.02` 与 delta | INTEGRATION_VERIFIED | PASS | — |
| DSV-R1-26 | `DSV` 编号历史冻结不重新定义 | `docs/PHASE2_7_DATASET_VERSIONING.md` | 文档核验 | 全 82 项逐条列出 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-01 | 移除公开 `freeze_sealed_holdout_fixture_only` | `data/datasets/service.py::DatasetService` | `test_r2_no_public_sealed_fixture_method` | 方法不存在 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-02 | `PlatformDataService` 禁止注入服务 | `data/service.py::PlatformDataService` | `test_r3_platform_data_service_no_caller_injection` | 参数已移除 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-03 | 普通研究视图禁自选高权限角色 | `data/service.py::PlatformDataService` | `test_r4_ordinary_view_rejects_privileged_role` | 抛 `SecurityViolationError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-04 | 独立 `VALIDATION_RUNNER` 凭据签发 | — | — | 未实现签发中心 | NOT_IMPLEMENTED | — | 保留至 PHASE 3 |
| DSV-R2-05 | 冻结声明区域与注册区域一致性 | `data/datasets/service.py::_freeze_internal` | `test_r4_zone_mismatch_rejected` | 跨区冲突拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-06 | 双原生序列确定性并发不产生 A1+B2 | `data/datasets/service.py::_capture_source_watermarks` | `test_r6_dsv_r2_06_09_deterministic_two_series_native_concurrency` | 暂停恢复真实水位，一致 v2 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-07 | 双派生序列水位重试 | `data/datasets/service.py::_capture_source_watermarks` | `test_dsv_r2_07_derived_watermark_detects_concurrent_update_and_retries` | 检测水位变化并重试 | MOCK_VERIFIED | PASS | 使用 patch 控制水位序列 |
| DSV-R2-08 | 真实组件修订产生新血缘 L1→L2 | `data/aggregation/engine.py::AggregationService` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | 同 4h OHLCV 异 `source_digest` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-09 | 并发写入线程确实完成不悬空 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_06_09_deterministic_two_series_native_concurrency` | `assert not th.is_alive()` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-10 | 双进程 A 崩溃 B 独立恢复 | `data/datasets/store.py::DatasetVersionStore` | `test_r4_acc_01_two_process_crash_and_recovery` | 新进程仅见 `BUILDING` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-11 | `VERIFIED_PIT` 禁缺来源质量报告 | `data/datasets/service.py::_validate_quality_binding` | `test_r2_verified_pit_missing_quality_source_rejected` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-12 | 质量报告可见截止早于冻结修订拒绝 | `data/datasets/service.py::_freeze_internal` | `test_r3_quality_cutoff_before_revision_rejected` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-13 | 存在质量绑定但 `quality_store=None` 拒绝 | `data/datasets/service.py::_validate_quality_binding` | `test_r3_quality_store_none_fail_closed` | 抛 `DataContractError` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-14 | `input_evidence_digest` 独立重算防误绑 | `data/validation/models.py::compute_quality_input_evidence_digest` | `test_r5_reg_01_and_02` | 等计数异集合明确拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-15 | 资产池 `verify_version_integrity()` 校验 | `data/datasets/universe.py::AssetUniverseRegistry` | `test_r2_universe_tamper_rejected` | 条目篡改拒绝 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-16 | `query_bound_universe_as_of` 默认截止 | `data/datasets/service.py::query_bound_universe_as_of` | `test_r3_universe_default_decision_time` | 回落至 `as_of_time` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-17 | 只读视图剥离 `source_file_path` | `data/datasets/service.py::ReadOnlyResearchDataView` | `test_r2_readonly_strips_physical_path` | 返回无物理路径 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-18 | PIT 排序 `data_version_num DESC, received_time ASC` | `data/datasets/service.py::query_dataset_as_of` | `test_r2_pit_tie_break_earliest_rx` | 最早接收胜出 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-19 | 重开逐条核对修订与物理 Parquet 文件 | `data/datasets/service.py::_freeze_internal` | `test_r6_dsv_r2_19_reopened_per_record_attribution_and_parquet_files` | 每条物理存在且哈希匹配 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-20 | 派生组件修订后 PIT 精确选 L1/L2 | `data/datasets/service.py::query_dataset_as_of` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | `t_l1+1s→L1`, `t_l2+1s→L2` | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-21 | 无可见血缘不回退未来血缘 | `data/datasets/service.py::query_dataset_as_of` | `test_r6_dsv_r2_08_20_21_real_component_revision_lineage_pit` | `t_l1-1s` 返回空列表 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-22 | 单数据集全模块组合冻结 | `data/datasets/service.py::freeze_dataset` | `test_r6_dsv_r2_22_23_full_cross_module_fresh_interpreter_repro` | 含 1h/4h/Funding v1-2/Mark v1-2/Q/Uni | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-23 | 全新 Python 解释器逐项比对全模块 | `data/datasets/store.py::load_verified_manifest` | `test_r6_dsv_r2_22_23_full_cross_module_fresh_interpreter_repro` | `reproduced == baseline` 全等 | INTEGRATION_VERIFIED | PASS | — |
| DSV-R2-24 | 旧质量库缺 `input_evidence_digest` 拒绝 | `data/validation/store.py::DataQualityStore` | `test_r6_30a5d01_legacy_quality_db_missing_input_evidence_digest_column` | 抛 `MIGRATION_REQUIRED` 不清库 | INTEGRATION_VERIFIED | PASS | — |

## 五、未实现项与剩余限制
- `EXPLORATORY_ESTIMATED` 原生与派生估算回放：`NOT_IMPLEMENTED`（保守拒绝）。
- 实网长期运行 / 多年真实历史全量归档 / 百万根压测：`NOT_RUN`（保持 `LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`）。
- 正式生产 `VALIDATION_RUNNER` 独立进程凭据签发中心、动态历史 Funding 日历保留为后续阶段任务。
