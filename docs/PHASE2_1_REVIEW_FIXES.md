# PHASE2_1_REVIEW_FIXES.md — PHASE 2.1 独立审查整改台账

- **分支与审查基线**：`feature/phase2-data-center`（基线 `794f7d1`）

## 1. 整改项与 Commit 对应
| 编号 | 问题描述 | 修改方式 | 涉及文件 | Commit ID |
| :--- | :--- | :--- | :--- | :--- |
| **CI** | 工作流名称与分支触发 | 改为 `AI Trade System CI`，增加 `feature/**` 分支触发 | `.github/workflows/ci.yml` | `48ac177` |
| **P0-01** | 迟到数据与 PIT 查询 | 区分 `OBSERVED_AS_OF`（同时要求 `available_time <= cutoff` 与 `received_time <= cutoff`）与 `MARKET_AS_OF`（要求可信 `source_publish_time` 且拒绝 `UNVERIFIED_FINAL_ONLY`） | `data/storage/duckdb_store.py`, `data/contracts.py` | `6c01a7c` |
| **P0-02** | 正式写入强制完整契约 | 移除 `strict_schema=False`；OHLCV 必填 `open_time`/`close_time`/`is_final`；未知/未实现类型抛 `NotImplementedDataContractError` | `data/contracts.py`, `data/storage/duckdb_store.py` | `3a90118` / `6c01a7c` |
| **P0-03** | 写入历史丢失与冲突 | 引入 `content_hash` 与 `revision_id`，同版本重复幂等保留首次 `received_time`，同版本内容冲突抛 `DataConflictError`，跨批/反序等价 | `data/contracts.py`, `data/storage/duckdb_store.py` | `3a90118` / `6c01a7c` |
| **P0-04** | 数据区域权限绑定 | 新增受信任 `_resource_zones` 注册表，未注册资源默认拒绝；`query_latest` 与 `query_unfinalized_monitor` 仅限运维/风控角色 | `data/storage/duckdb_store.py` | `6c01a7c` |
| **P1-01** | Funding Rate 契约 | 显式必填 `rate_kind` (`PREDICTED`\|`SETTLED`) 与带时区 `next_funding_time`，按 `rate_kind` 隔离去重键 | `data/contracts.py`, `data/storage/duckdb_store.py` | `3a90118` / `6c01a7c` |
| **P1-02** | 行情契约完善 | 校验 `timeframe` 对齐、`[open_time, close_time)` 语义、`trade_count >= 0`、`quote_volume >= 0`、`spread == ask - bid` | `data/contracts.py` | `3a90118` |
| **P1-03** | 显式 Parquet Schema | 新增 `ARROW_SCHEMAS` (`ohlcv`, `funding_rate`, `spread`) 与 `to_arrow_table`，消除空字段跨文件类型漂移 | `data/contracts.py`, `data/storage/duckdb_store.py` | `3a90118` / `6c01a7c` |
| **P1-04** | 数据集版本预留 | PIT 查询返回并预留 `dataset_version_id`, `revision_id`, `availability_basis`, `query_mode`（完整冻结留 PHASE 2.7） | `data/storage/duckdb_store.py` | `6c01a7c` |
| **P1-05** | 18 项回归测试 | 全部使用测试 Fixture 实现 `PIT-01` ~ `PIT-18` 并使用具体异常类型 | `tests/test_phase2_1_pit_contracts.py` | `6c01a7c` |

## 2. PIT-01 ~ PIT-18 与测试函数对应关系
- `PIT-01`, `PIT-02`, `PIT-03` -> `test_pit_01_02_03_published_but_not_received_exact_boundary_and_late_revision`
- `PIT-04`, `PIT-05` -> `test_pit_04_05_research_as_of_and_data_cutoff_limits`
- `PIT-06`, `PIT-07` -> `test_pit_06_07_duplicate_idempotent_keeps_first_seen_and_conflict_rejected`
- `PIT-08`, `PIT-09`, `PIT-16` -> `test_pit_08_09_16_same_cross_reverse_batches_and_v2_vs_v10`
- `PIT-10`, `PIT-11`, `PIT-12` -> `test_pit_10_11_12_ohlcv_required_fields_is_final_and_unfinalized_isolation`
- `PIT-13` -> `test_pit_13_funding_predicted_and_settled_isolated`
- `PIT-14` -> `test_pit_14_market_as_of_vs_observed_as_of_isolation`
- `PIT-15` -> `test_pit_15_trusted_resource_zone_binding_and_access_control`
- `PIT-17`, `PIT-18` -> `test_pit_17_18_cross_month_explicit_schema_and_naive_datetime_rejected`

## 3. 明确延期与未完成限制
- 完整历史回补与交易所采集：留 **PHASE 2.2 / 2.3**；多周期合成：留 **PHASE 2.4**；完整资金费与盘口：留 **PHASE 2.5**；数据质量监控：留 **PHASE 2.6**；完整冻结 `dataset_version_id` 与回放复现声明：留 **PHASE 2.7**。当前未完成冻结快照前，不宣称具备完整回测复现能力。

---

## PHASE 2.1 FINAL REVIEW PATCH（基线 `d407b8c`）

| 编号 | 问题描述 | 修改方式 | 涉及文件 | Commit ID |
| :--- | :--- | :--- | :--- | :--- |
| **R2-P0-01 (A/B)** | 同版本跨批反序丢失最早 `received_time`；派生字段未校验 | 若新记录 `received_time < first_rx` 且非未验证终值，追加更早观察证据并按 `received_time ASC` 选取；统一重算并严格校验 `content_hash` / `revision_id` | `data/contracts.py`, `data/storage/duckdb_store.py`, `tests/test_phase2_1_pit_contracts.py` | `f5ec873` |
| **R2-P0-02 (A/B/C)** | 监控接口缺区域检查；注册表可变；封存未默认关闭 | 提取统一 `_authorize_formal_data_access` 覆盖全部正式读取入口；增加 `freeze_resource_registry` 与冲突重绑定拒绝；`Sealed Holdout` 原始数据默认关闭 | `data/storage/duckdb_store.py`, `tests/test_phase2_1_pit_contracts.py` | `5b538e3` |
| **P1-A / P1-B** | `dataset_version_id` 仅回传；微秒非零截断 | `dataset_version_id` 非空抛 `NotImplementedError`；周期对齐要求 `open_time.microsecond == 0` | `data/contracts.py`, `data/storage/duckdb_store.py`, `tests/test_phase2_1_pit_contracts.py` | `2db9a99` |
| **P1-C** | 历史指纹增量优化与并发协调 | 登记至 `DEVELOPMENT_PLAN.md` PHASE 2.3 验收要求 | `docs/DEVELOPMENT_PLAN.md` | 本次文档提交 |
