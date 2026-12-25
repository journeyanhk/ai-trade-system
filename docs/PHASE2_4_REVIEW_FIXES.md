# PHASE 2.4 — FIRST INDEPENDENT SOURCE REVIEW 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **PHASE 2.3 正式验收基线**：`2f695cefa5637f429710ef28f614de61611d5653`（`APPROVED WITH NON-BLOCKING COMMENTS`，CI Run `51736996837`）
- **PHASE 2.4 首次审查基线**：`74075822b568f9c233da541d2fda1b957242e6a0`
- **复现测试提交**：`tests/test_phase2_4_review_fixes.py`（修复前 **`4 failed in 1.09s`**）

## 一、P0 / P1 修复矩阵

| 编号 | 核心整改内容 | 对应测试断言 | 状态 |
| :--- | :--- | :--- | :--- |
| **P0-01** | `AggregationService` 注入受控实际完成时钟 `clock_fn`（默认 `utc_now()`），禁止伪造为来源最早理论可计算时间；`OBSERVED_AS_OF` 同时校验目标 `available_time <= cutoff` 与 `received_time <= cutoff`；`MARKET_AS_OF` 校验 `source_publish_time <= cutoff` | `MTF-R1-01`（来源 04:30 可见、物化 05:10 完成，05:00 空、05:10 可见）, `MTF-R1-02`, `MTF-R1-10`~`12` | PASS |
| **P0-02** | 严格分离四类接口：`compute_as_of`（纯只读无副作用）、`materialize_derived_bars`（正式物化发布）、`query_derived_point_in_time`（正式 PIT 读取）、`query_derived_revision_audit`（受控审计）；`aggregate_point_in_time` 默认 `record_derived=False` | `MTF-R1-03`（05:00→07:00→05:30→08:00 仍仅 v1/v2）, `MTF-R1-04`（先未来后过去一致）, `MTF-R1-05`（A→B→A2 建 v3 后重放 A 不建 v4） | PASS |
| **P0-03** | 新增独立持久化存储 `data/aggregation/store.py` (`DerivedBarStore`)，位于 `<parquet_root>/_derived_aggregation/derived_bars.db`（SQLite WAL + `fcntl.flock` + `RLock`）；不可变 `derived_revisions` + 独立 `derived_lineage_events`；原子事务发布与回滚 | `MTF-R1-06`（原生 4h 与派生 4h 并存互不覆盖）, `MTF-R1-07`（全新 Python 子进程重启恢复）, `MTF-R1-08`（发布异常回滚无半发布）, `MTF-R1-09`（双线程并发无重复修订） | PASS |
| **P0-04** | `query_derived_point_in_time` 支持 `decision_time`/`research_as_of`/`data_cutoff`/`query_mode` 并强制绑定可信 `DataZone`（封存默认关闭）；`query_derived_revision_audit` 拒绝普通研究角色；全部返回值经 JSON 反序列化/深拷贝隔离 | `MTF-R1-17`（篡改 `record["close"]` 及 `lineage.aggregation_parameters` 不影响正式存储）, `MTF-R1-20`（未注册资源与研究角色越权被拒） | PASS |
| **P1-01** | 显式 `[start_time, end_time)` 构造完整目标 UTC 时间桶序列（不跳过全缺中间桶）；查询来源上界减去 `1us` 严格执行半开语义 | `MTF-R1-14`（`[00:00,12:00)` 中间缺桶返回 `COMPLETE`/`INCOMPLETE`/`COMPLETE`）, `MTF-R1-15`（`end_time=04:00` 不产生 `[04:00,08:00)`） | PASS |
| **P1-02** | 独立 `derived_lineage_events` 表记录 `lineage_version_id`/`lineage_available_time`/`lineage_recorded_at`；查询按 `lineage_available_time <= cutoff` 独立裁剪 | `MTF-R1-16`（07:30 仅血缘变化保留 v1，07:00 看旧血缘、08:00 看新血缘） | PASS |
| **P1-03** | `OHLCVAggregator` 强制严格 `isinstance(is_final, bool)` 并忽略外部伪造 `content_hash`，基于实际业务字段重算哈希检测冲突 | `MTF-R1-18`（伪造相同 `content_hash` 不同收盘价抛 `DataContractError`） | PASS |
| **P1-04** | `reconcile_native_vs_derived()` 按完整 6 元身份 `(exchange, market_type, symbol, data_type, timeframe, event_time)` 索引，拒绝歧义多修订与跨市场/跨标的混拼，空输入返回 `status="NO_DATA", is_reconciled=False` | `MTF-R1-19` | PASS |

## 二、测试状态严格分类
- **PASS**：本地全量单元与 SQLite 测试 **`149 passed, 0 failed, 0 skipped`（`23.18s`，`99 warnings`，覆盖率 `TOTAL 4616 459 90%`）**；`MTF-01`~`22` 与 `MTF-R1-01`~`20` 全部通过。
- **FAIL**：`0`。
- **SKIPPED**：`0`（本地按既有规范 `--ignore=tests/test_postgres_integration.py`，PG16 由 GitHub Actions CI 执行）。
- **NOT RUN**：`100,000` / `1,000,000` 规模离线压测（含 Outbox/WAL/Journal/Parquet/RSS）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算（由单一正式调度进程锁替代）。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 第二次独立增量源码 Review 复核。
