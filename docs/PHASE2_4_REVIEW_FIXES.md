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

## 三、SECOND INDEPENDENT SOURCE REVIEW (R2 限定整改)

- **二次审查基线**：`5fe39914a491df0c0545f3556a07fb8065fb04cf`
- **复现测试提交**：`tests/test_phase2_4_second_review.py`（Commit `639e06a318824f8133a241fbb81ac2de6aabb8b4`，修复前 `MTF-R2-01`~`12`：**11 failed, 1 passed**）

| 编号 | 核心整改内容 | 对应测试断言 | 状态 |
| :--- | :--- | :--- | :--- |
| **R2-P0-01** | `materialize_derived_bars()` 改为先记录 `aggregation_started_at` → 执行 `compute_as_of()` → 计算完成后取 `actual_completed_at` → `DerivedBarStore.publish_revision()` 获取发布锁后再取 `published_at`；禁止锁等待期间倒填可用时间 | `MTF-R2-01`（动态推进时钟 05:00:00→05:00:12→05:00:15，05:00:05 不可见）, `MTF-R2-02`（锁等待推进至 05:00:30，05:00:10 不可见） | PASS |
| **R2-P0-02** | `derived_revisions` 与 `derived_lineage_events` 新增 `source_state_json`（逐组成事件记录 `data_version_num`/`received_time`/`source_publish_time`/`revision_id`/`content_hash`）；非精确 `(business_hash, source_digest)` 重放时若任意组成事件早于当前权威状态则抛 `DataConflictError` | `MTF-R2-03`（先物化 B 后物化旧 A 被拒，重物化 B 保持 150）, `MTF-R2-04`（`threading.Event` 同步控制旧任务先算后发布被拒）, `MTF-R2-05`（A1→B→A2 保持 v1/v2/v3 且子进程重启一致） | PASS |
| **R2-P0-03** | 新增独立正式发布白名单 `_PUBLISH_ALLOWED_ROLES = {ActorRole.SYSTEM_CORE}`；`materialize_derived_bars()` 与 `aggregate_point_in_time(record_derived=True)` 在任何写入前强制鉴权 | `MTF-R2-06`（4 类 AI 研究角色直接发布与 `record_derived=True` 均抛 `SecurityViolationError`，表无新增；`SYSTEM_CORE` 成功）, `MTF-R2-12`（封存与未注册资源读写/发布均拒） | PASS |
| **R2-P0-04** | `MARKET_AS_OF` 与 `OBSERVED_AS_OF` 的 `lineage_available_time` 均取完整目标 `available_time`；**删除** `DerivedBarStore.query_point_in_time()` 中不含 `lineage_available_time <= cutoff` 的未来血缘兜底查询（无合法可见血缘立即 fail-closed 抛 `DataContractError`） | `MTF-R2-07`（pub=07:30, avail=08:00：07:45 仅见旧血缘，08:00 见新血缘）, `MTF-R2-08`（全部血缘推至未来后查询抛 `DataContractError`） | PASS |
| **R2-P1-01** | `OHLCVAggregator.aggregate_bucket()` 分离 `query_mode`/`dataset_version_id`/`data_zone` 附加元数据，对每条来源强制执行 `validate_market_row("ohlcv", ...)` 与 `data_version_num` 一致性校验，并仅使用验证后的 `content_hash`/`revision_id` 构建 `source_digest` | `MTF-R2-09`（负成交量/非法 OHLC/非法 `data_version_num`/伪造 `content_hash`/伪造 `revision_id`/错误 `data_type` 全部拒绝） | PASS |
| **R2-P1-02** | `query_derived_point_in_time()` 与 `DerivedBarStore.query_point_in_time()` 实施严格模式/来源白名单（拒绝 `None`/未知模式，禁止默认落入 `MARKET_AS_OF`）；新增受控 `query_derived_lineage_audit()` 返回同一业务版本的全部独立血缘事件 | `MTF-R2-10`（`None`/`"INVALID_MODE"`/`"UNKNOWN"` 均抛 `DataContractError`）, `MTF-R2-11`（业务审计仅 `v1`，血缘审计返回 3 条独立事件，研究角色被拒） | PASS |

### R2 严格测试状态分类
- **PASS**：本地全量单元与 SQLite 测试 **`161 passed, 0 failed, 0 skipped`（`24.02s`，`101 warnings`，覆盖率 `TOTAL 4709 465 90%`）**；`MTF-01`~`22`、`MTF-R1-01`~`20` 与 `MTF-R2-01`~`12` 全部通过。
- **FAIL / SKIPPED**：`0` / `0`（PG16 由 GitHub Actions CI 零跳过执行）。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测（正式全量归档前门槛）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 第三次独立增量源码 Review 复核。

## 四、THIRD INDEPENDENT SOURCE REVIEW (FINAL LIMITED ACCEPTANCE GATES)

- **三次审查基线**：`fba91dbda32237341156a15a70019231ed67d943`
- **复现测试提交**：`tests/test_phase2_4_final_gates.py`（修复前 `MTF-FINAL-01`~`06`：**5 failed, 1 passed in 1.34s**）

| 编号 | 核心整改内容 | 对应测试断言 | 状态 |
| :--- | :--- | :--- | :--- |
| **FINAL-GATE-01-A** | `materialize_derived_bars()` 消除二次 `store.query_point_in_time()` 调用，改为经 `threading.local()` 复用单次查询/校验组件构造 `source_component_state`；`DerivedBarStore._validate_source_component_state()` 在事务前严格校验槽位数、`revision_id`/`content_hash` 列表及重算 `source_digest` | `MTF-FINAL-01`（T1 计算 A 后补入同截止 B，T2 发布 B 后 T1 抛 `DataConflictError`，权威 `source_state_json` 与 B 血缘一致）, `MTF-FINAL-02`（缺失/缺槽/错 revision_id/错 content_hash/错 digest 均抛 `DataContractError` 且零写入） | PASS |
| **FINAL-GATE-01-B** | `_assert_not_regressing_source_state()` 移除缺证据跳过逻辑：候选证据缺失抛 `DataContractError`，旧库已有版本缺 `source_state_json` 保守抛 `DataConflictError("MIGRATION_REQUIRED: ...")`，槽位集合不一致抛 `DataConflictError`，同组件同版本号但 `content_hash`/`revision_id` 不同无论时间早/同/晚均抛 `DataConflictError` | `MTF-FINAL-03`（模拟旧库 `source_state_json=NULL` 重启两次均抛 `MIGRATION_REQUIRED` 且原 B 保留）, `MTF-FINAL-04`（早/同/晚均抛 `DataConflictError`） | PASS |
| **FINAL-GATE-02** | `DerivedBarStore.publish_revision()` 将 `published_at` 取时严格移至文件锁 + SQLite `BEGIN IMMEDIATE` + 冲突预检查全部完成之后（`published_at` 明确定义为**事务内最终发布准备时刻**，而非数据库提交完成后的时刻） | `MTF-FINAL-05`（真实文件锁竞争推进时钟至 05:00:40，05:00:20 不可见）, `MTF-FINAL-06`（真实独立 SQLite `BEGIN IMMEDIATE` 写事务阻塞推进时钟至 05:00:50，05:00:30 不可见、05:00:50 可见） | PASS |

### 加强现有测试证据
- **`MTF-R2-05`**：全新 Python 子进程重启后逐版本精确比对 `(data_version, business_hash, source_digest, source_revision_ids, source_content_hashes, high)`。
- **`MTF-R2-06`**：拒绝 4 类 AI 研究角色发布后额外断言 `derived_lineage_events` 记录数仍为 0。

### FINAL 严格测试状态分类
- **PASS**：本地全量单元与 SQLite 测试 **`167 passed, 0 failed, 0 skipped`（`24.72s`，`90 warnings`，覆盖率 `TOTAL 4747 460 90%`）**；`MTF-01`~`22`、`MTF-R1-01`~`20`、`MTF-R2-01`~`12` 与 `MTF-FINAL-01`~`06` 全部通过。
- **FAIL / SKIPPED**：`0` / `0`（PG16 由 GitHub Actions CI 零跳过执行）。
- **NOT RUN**：`100,000` / `1,000,000` 根规模离线压测（正式全量归档前门槛）；多年实盘历史全量下载；跨进程共享 HTTP 权重预算。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.4 最终关闭复核。
