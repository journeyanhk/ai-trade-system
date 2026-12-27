# PHASE 2.7 — DATASET VERSIONING, IMMUTABLE SNAPSHOTS, RESEARCH ISOLATION AND REPRODUCIBILITY

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **固定基线**：`54e8a18f27018db9a5484d55c0ba8d94f702fd8d`（CI Run `52064071891`）
- **状态**：`IMPLEMENTATION_SUBMITTED` / `INDEPENDENT_REVIEW_PENDING`（**未标记为 APPROVED，未进入 PHASE 3**）

## 一、核心模块
- `data/datasets/models.py`：`DatasetLifecycleStatus`（`DRAFT`/`BUILDING`/`FROZEN`/`INVALIDATED`/`FAILED`）、`DataQualification`（`RAW_ARCHIVE`/`EXPLORATORY_RESEARCH`/`VERIFIED_PIT`）、`DatasetOriginType`（`EXCHANGE_NATIVE`/`DERIVED_AGGREGATION`）、`DatasetSeriesSpec`、`ExploratoryLatencyModel`、`ManifestFileRef`、`ManifestRecordEntry`、`QualityReportBinding`、`DatasetManifest`、`DatasetVersionRecord` 及确定性规范化 JSON/SHA-256 编码器（区分内容摘要与 `created_at`/`created_by`/`dataset_version_id`）。
- `data/datasets/store.py`：`DatasetVersionStore`（SQLite WAL + `fcntl.flock` + `RLock`），支持单事务原子发布 `FROZEN`、幂等重复提交、同 ID 异内容冲突（`DSV-10`）、失效保留（`INVALIDATED`）、Manifest 原文/摘要完整性校验（`DSV-12`）与 Parquet 文件存在/SHA-256 校验（`DSV-11`）。
- `data/datasets/universe.py`：`AssetUniverseRegistry` 与 `AssetUniverseEntry`（绑定 `effective_from`/`effective_to`/`known_at`/`listing_status`/`eligibility_status`/`source_proof`/`rule_version`，严格防幸存者偏差与未来规则泄漏）。
- `data/datasets/audit.py`：`HoldoutAccessAuditor`（独立短事务 SQLite WAL 审计库，Fail-Closed，审计写入失败抛 `HoldoutAuditWriteError` 阻断封存数据暴露，仅 `SYSTEM_CORE`/`HUMAN_ADMIN` 可读审计）。
- `data/datasets/service.py`：`DatasetService`（单机锁原子冻结原生/派生/质量报告，严格按冻结 Manifest + `decision_time`/`research_as_of`/`data_cutoff` 查询，零回退 `latest`）与 `ReadOnlyResearchDataView`（绑定固定身份，无写/发布/失效/SQL/切角色/封存能力）。

## 二、DSV-01 至 DSV-32 验收覆盖
全部 32 项场景已在 `tests/test_phase2_7_dataset_versioning.py` 完成正式集成验收（复用 `MarketIngestionService`、`DuckDBParquetStore`、`AggregationService`、`DataQualityStore`、真实线程并发及 `os._exit(9)` 子进程异常退出恢复）：
- `DSV-01`~`DSV-08`、`DSV-30`：`test_dsv_01_02_03_04_05_06_07_08_30_freeze_pit_repro_and_aba`
- `DSV-09`~`DSV-12`：`test_dsv_09_10_11_12_lifecycle_conflict_and_integrity`
- `DSV-13`~`DSV-14`：`test_dsv_13_14_derived_lineage_freeze_and_isolation`
- `DSV-15`~`DSV-17`：`test_dsv_15_16_17_quality_binding_and_funding_unverified`
- `DSV-18`~`DSV-20`：`test_dsv_18_19_20_historical_asset_universe`
- `DSV-21`~`DSV-25`、`DSV-31`：`test_dsv_21_22_23_24_25_31_holdout_isolation_audit_and_readonly_view`
- `DSV-26`~`DSV-27`：`test_dsv_26_27_exploratory_latency_isolation`
- `DSV-28`~`DSV-29`、`DSV-32`：`test_dsv_28_29_32_concurrency_subprocess_crash_and_multi_type_bundle`

## 三、测试与状态保留
- **单次完整非 PG pytest**：**`310 passed, 0 failed, 0 skipped`（`31.24s`，`97 warnings`，`TOTAL 7714 741 90%`）**。
- **未实现/保留限制**：`EXPLORATORY_ESTIMATED` 原生严格 PIT 回放标记 `NOT_IMPLEMENTED` 并保守拒绝；`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。
