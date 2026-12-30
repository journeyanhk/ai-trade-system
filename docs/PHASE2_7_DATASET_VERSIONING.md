# PHASE 2.7 — DATASET VERSIONING, IMMUTABLE SNAPSHOTS, RESEARCH ISOLATION AND REPRODUCIBILITY

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **R5 唯一固定基线**：`30a5d012e25ad57f8e0a8642496e82ab96e6c12f`（CI Run `52114397546`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**未标记为 APPROVED，未进入 PHASE 3**）

## 一、Manifest 结构与权威来源
- `DatasetManifest` 采用确定性规范化 UTF-8 JSON（`Decimal` 编码为 `{"__decimal__": "..."}`，UTC 时间微秒精度编码为 `{"__utc__": "..."}`，按键排序，无未转义拼接歧义）。
- `manifest_digest`（SHA-256）严格排除运行元数据（`created_at`、`created_by`、`dataset_version_id`），确保跨进程重算稳定一致。
- 包含：`series_specs`、`records`（含 `payload_json`、`revision_id`、`content_hash`、`file_path`、`lineage_history`）、`file_refs`（实际引用 Parquet 文件路径与 SHA-256）、`quality_bindings`（含 `query_mode`、`trusted_data_zone`、`effective_cutoff`、`coverage_status`、`coverage_verified`）、`unverified_series_keys`、`asset_universe_version_id`/`asset_universe_digest`/`asset_universe_rule_version`、`latency_model`。

## 二、生命周期与原子冻结一致性边界
- 生命周期：`DRAFT` → `BUILDING` → `FROZEN`（发布后不可变） / `FAILED` / `INVALIDATED`（保留原始内容与审计，严禁物理删除）。
- 仅 `FROZEN` 版本允许正式研究查询；`BUILDING`/`FAILED`/`INVALIDATED`/不存在的版本一律拒绝。
- **一致性边界**：`DatasetService._freeze_internal()` 在捕获全部原生分区已提交文件水位（`wm_before`）后读取原生与派生来源，结束后重验水位（`wm_after`）；若冻结期间检测到并发变更则最多重试 3 次，仍冲突则抛 `DataConflictError`（`DSV-R1-05`）。
- 真实子进程构建期间异常退出（`os._exit(9)`），新进程重开仅可见 `BUILDING` 状态，无任何部分 `FROZEN` 版本。

## 三、原生与派生 PIT 选择及血缘规则（R1 `P27-P0-01`）
- 冻结时间不等于历史 `decision_time`；查询有效截止 `eff = min(decision_time, research_as_of, data_cutoff, manifest.research_as_of, manifest.data_cutoff)`。
- `OBSERVED_AS_OF` 要求 `available_time <= eff`、`received_time <= eff`、`is_final=True`；`MARKET_AS_OF` 要求 `source_publish_time <= eff`、`is_final=True`。
- **派生血缘 PIT**：严禁信任外部传入的 `derived_series_keys`，必须通过 `make_derived_series_key()` 重算校验完整身份；Manifest `lineage_history` 保留冻结截止前全部可见血缘事件；查询时严格按 `lineage_available_time <= eff` 选择最新可见血缘，无可见血缘时 Fail-Closed 抛 `DataContractError`（严禁回退未来血缘）。

## 四、逐记录文件来源归属（R1 `P27-P1-01`）
- 通过 DuckDB `read_parquet(..., filename=true)` 将每条冻结原生记录精确映射到其真实来源 Parquet 文件 `file_path`（不再统一指向 `committed_files[0]`）。
- `manifest.file_refs` 仅包含被冻结记录实际引用的 Parquet 文件，窗口外无关文件不污染数据集业务身份。
- `ReadOnlyResearchDataView.query_dataset_as_of()` 强制 `verify_files=True`，调用方不可关闭完整性校验。

## 五、质量报告真实适用性绑定（R1 `P27-P0-04`）
- `_validate_quality_binding()` 强制校验：五元市场身份、时间窗口覆盖、`query_mode`（拒绝 `OFFLINE_REALTIME_DIAGNOSTIC`）、`trusted_data_zone`（拒绝 `UNVERIFIED_DIAGNOSTIC`）以及 `rep.effective_cutoff <= eff_cutoff`（拒绝绑定依赖未来修订的报告）。
- 多序列数据集未绑定质量报告的序列记录于 `unverified_series_keys`（绝不默认 `HEALTHY`）。
- `load_verified_manifest(..., verify_quality_store=qs)` 校验持久化质量报告仍存在且摘要未被修改。
- 保留 Funding `UNKNOWN` 周期诊断完整率 100% 与 `COVERAGE_UNVERIFIED` / `coverage_verified=False` 分离。

## 六、历史资产池正式绑定（R1 `P27-P1-02`）
- `freeze_dataset()` 校验 `asset_universe_version_id` 存在性并绑定 `asset_universe_digest` 与 `asset_universe_rule_version`。
- `query_bound_universe_as_of()` 仅解析冻结数据集本身绑定的资产池版本（禁止外部偷换），并核验摘要未被修改。

## 七、正式研究身份、封存授权与独立审计（R1/R2/R3 终版）
- 正式生产 `DatasetService.freeze_dataset()` 已移除 `allow_sealed_holdout_fixture` 布尔开关及公开 `freeze_sealed_holdout_fixture_only()` 方法，永久拒绝 `SEALED_HOLDOUT`。
- `PlatformDataService.initialize_from_runtime()` 支持启动期绑定受信任 `dataset_service`；`create_dataset_research_view()` 已移除外部传入 `dataset_service` 参数，未绑定时抛 `DataServiceUnavailableError`。
- `HoldoutAccessAuditor` 在独立短事务中记录真实系统 UTC `request_time` 与单独的 `simulated_decision_time`；业务事务回滚不丢失审计；真实 SQLite `BEFORE INSERT TRIGGER` 故障时 Fail-Closed 阻断任何受保护数据返回。

## 八、R3 / R4 / R5 收口强化摘要
- **`P0-A`（已 CLOSED）**：`PlatformDataService.initialize_from_runtime()` 支持启动期绑定受信任 `dataset_service`；`create_dataset_research_view()` 禁止外部注入服务并禁止普通研究消费者声明 `SYSTEM_CORE`/`HUMAN_ADMIN`/`VALIDATION_RUNNER`（未绑定时抛 `DataServiceUnavailableError`）；冻结校验声明区域与市场 Store 实际注册区域一致（仅受控允许 `LIVE_OBSERVATION` 的 `snapshot` 资源归档至 `HISTORICAL_RESEARCH`）。
- **`P0-B`（R5 真实输入摘要闭环）**：`data/validation/models.py` 提供共享确定性 `compute_quality_input_evidence_digest()`；`DataQualityMonitor.evaluate_partition_from_store()` 独立计算并持久化 `quality_reports.input_evidence_digest`；`DatasetService` 使用**同一函数**根据实际冻结输入重算 `frozen_ev_digest`，`VERIFIED_PIT` 强制双方非空且严格相等（彻底拦截缺失槽补录与同事件更早 Observation 导致同 `revision_count` 不同输入集合的误绑定）。
- **`P0-C`（已 CLOSED）**：`query_bound_universe_as_of()` 缺省 `decision_time=None` 回落至 `as_of_time`（再取冻结上限 `min`），并在冻结阶段执行 `verify_version_integrity()`。
- **`P1-B`**：`QualityReportBinding.to_canonical_dict()` 在 `input_evidence_digest is None` 时省略该键以无损兼容 R3 历史 Manifest 摘要；零候选无法归属已提交 Parquet 文件时抛 `DataContractError`。

## 九、DSV 验收状态诚实映射
| 范围 | 状态 | 说明 |
| :--- | :--- | :--- |
| `DSV-01`~`DSV-25`, `DSV-28`~`DSV-32` | `INTEGRATION_VERIFIED` / `PASS` | `tests/test_phase2_7_dataset_versioning.py` |
| `DSV-26`, `DSV-27` | `PARTIAL` / `NOT_IMPLEMENTED` | 延迟模型元数据隔离已验证，`EXPLORATORY_ESTIMATED` 严格回放未实现并保守拒绝 |
| `DSV-R1-01`~`03`, `DSV-R1-09`~`25` | `INTEGRATION_VERIFIED` / `PASS` | `r1_regressions` + `r1_acceptance` |
| `DSV-R2-01`, `02`, `03`, `05`, `06`, `09`, `10`, `11`, `12`, `13`, `14`, `15`, `16`, `17`, `18`, `22`, `23` | `INTEGRATION_VERIFIED` / `PASS` | `r2`/`r3`/`r4`/`r5` 回归与验收（含 R5 独立 `input_evidence_digest`、双原生序列并发、R3 Manifest 兼容、新解释器全模块复现） |
| `DSV-R2-07`（双派生水位重试） | `MOCK_VERIFIED` | `test_dsv_r2_07_derived_watermark_detects_concurrent_update_and_retries`（使用 patch 控制水位序列） |
| 实网长期运行 / 历史全量归档 / 百万根压测 | `NOT_RUN` | 保持 `LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED` |

## 十、未实现项与剩余限制
- `EXPLORATORY_ESTIMATED` 原生与派生估算回放：`NOT_IMPLEMENTED`（保守拒绝）。
- 正式生产 `VALIDATION_RUNNER` 独立进程凭据签发中心、动态历史 Funding 日历、多年真实历史归档、10 万/100 万根性能压测继续保留为后续阶段任务。
