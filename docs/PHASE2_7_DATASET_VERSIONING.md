# PHASE 2.7 — DATASET VERSIONING, IMMUTABLE SNAPSHOTS, RESEARCH ISOLATION AND REPRODUCIBILITY

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **R2 唯一固定基线**：`12050dc9aaede185256b1c88893909cdc1fce159`（CI Run `52089045277`）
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

## 七、正式研究身份、封存授权与独立审计（R1 `P27-P0-03`）
- 正式生产 `DatasetService.freeze_dataset()` 已移除 `allow_sealed_holdout_fixture` 布尔开关，永久拒绝 `SEALED_HOLDOUT`。
- 测试 Fixture 隔离使用独立方法 `freeze_sealed_holdout_fixture_only()`（未暴露于 `PlatformDataService` 或 `ReadOnlyResearchDataView`）。
- `PlatformDataService.create_dataset_research_view()` 正式接线至固定身份绑定的 `ReadOnlyResearchDataView`（无写/发布/失效/SQL/切角色能力）。
- `HoldoutAccessAuditor` 在独立短事务中记录真实系统 UTC `request_time` 与单独的 `simulated_decision_time`；业务事务回滚不丢失审计；真实 SQLite `BEFORE INSERT TRIGGER` 故障时 Fail-Closed 阻断任何受保护数据返回。

## 八、R2 整改强化摘要
- **`R2-P0-01`（可信身份与封存统一边界）**：从生产 `DatasetService` 移除公开方法 `freeze_sealed_holdout_fixture_only()`；`PlatformDataService` 构造期绑定 `dataset_service`；`query_bound_universe_as_of()` 统一执行封存授权与独立审计；`load_verified_manifest()` 核验 `dataset_versions.data_zone == manifest.data_zone`；`ReadOnlyResearchDataView` 剥离物理文件路径 `source_file_path`。
- **`R2-P0-02`（完整来源一致性水位）**：`_capture_source_watermarks()` 同时捕获原生已提交文件水位与派生业务修订/血缘水位（`(rev_count, max_ver, lineage_count, latest_lineage_id)`）。
- **`R2-P0-03`（质量适用性严格核验）**：`VERIFIED_PIT` 严禁接受缺失 `query_mode`/`trusted_data_zone`/`effective_cutoff` 的手工报告；`unverified_series_keys` 区分 `origin_type`（原生报告不覆盖派生质量资格）；`query_dataset_as_of()` 强制传入 `verify_quality_store=self.quality_store`。
- **`R2-P0-04`（资产池知识截止与条目完整性）**：`AssetUniverseRegistry.verify_version_integrity()` 全量重算 `asset_universe_entries` SHA-256；`query_bound_universe_as_of()` 强制知识截止 `<= min(decision_time, manifest.research_as_of, manifest.data_cutoff)`。
- **`R2-P1-01`（PIT 排序与观察文件归属）**：统一为 `data_version_num DESC, received_time ASC`（更早首次观察优先）；DuckDB `filename=true` 建立 `(revision_id, received_time) -> file_path` 映射。

## 九、DSV 验收状态诚实映射
| 范围 | 状态 | 说明 |
| :--- | :--- | :--- |
| `DSV-01`~`DSV-25`, `DSV-28`~`DSV-32` | `INTEGRATION_VERIFIED` / `PASS` | `tests/test_phase2_7_dataset_versioning.py` |
| `DSV-26`, `DSV-27` | `PARTIAL` / `NOT_IMPLEMENTED` | 延迟模型元数据隔离已验证，`EXPLORATORY_ESTIMATED` 严格回放未实现并保守拒绝 |
| `DSV-R1-01`~`03`, `DSV-R1-09`~`25` | `INTEGRATION_VERIFIED` / `PASS` | `tests/test_phase2_7_r1_regressions.py` + `tests/test_phase2_7_r1_acceptance.py` |
| `DSV-R2-02`, `03`, `05`, `07`, `11`, `13`, `14`, `15`, `17`, `18` | `INTEGRATION_VERIFIED` / `PASS` | `tests/test_phase2_7_r2_regressions.py` + `tests/test_phase2_7_r2_acceptance.py` |
| 实网长期运行 / 历史全量归档 / 百万根压测 | `NOT_RUN` | 保持 `LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED` |

## 十、未实现项与剩余限制
- `EXPLORATORY_ESTIMATED` 原生与派生估算回放：`NOT_IMPLEMENTED`（保守拒绝）。
- 正式生产 `VALIDATION_RUNNER` 独立进程凭据签发中心、动态历史 Funding 日历、多年真实历史归档、10 万/100 万根性能压测继续保留为后续阶段任务。
