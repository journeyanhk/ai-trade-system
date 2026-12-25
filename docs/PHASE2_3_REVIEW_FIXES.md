# PHASE 2.3 — INDEPENDENT REVIEW PATCH 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`0d16473376ff74dd1e16e67ab1302ceb2bbf3a90`
- **复现测试提交**：`eaf416f`（修复前 `BF-01`~`BF-18`：**6 failed, 1 passed**）
- **修复提交序列**：`65bd332` (`P0-01/02/03`) -> `a1a609e` (`P0-04`) -> `b2c84c5` (`P1-01/03`)

## 一、P0 / P1 修复说明与架构设计

| 编号 | 整改内容 | Commit | 对应测试 |
| :--- | :--- | :--- | :--- |
| **P0-01** | 新增 `partition_index_state` (`UNINITIALIZED` / `REBUILDING` / `READY` / `INCONSISTENT` / `RECOVERY_REQUIRED`)；`READY` 分区未命中索引直接视为新事件，严禁调用 `_load_existing_versions` / `_load_existing_fingerprints` 全历史扫描；旧 Parquet 存在但无索引时禁止直接写入，必须先调 `rebuild_partition_index` | `65bd332` | `BF-01`, `BF-02`, `BF-03` |
| **P0-02** | 建立两级逻辑批次与物理文件清单（`PREPARING` → `FILES_READY` → `COMMITTED` / `FAILED` / `RECOVERY_REQUIRED`）；基于 `sorted(observation_ids)` 生成确定性 `logical_key`；正式查询（`query_latest`、`query_point_in_time`、`query_unfinalized_monitor`、`detect_gaps`）仅读取 `COMMITTED` 清单文件；`verify_archive_integrity` 检出缺失、SHA-256 损坏、孤儿 `part_*.parquet` 及 `.tmp_part_*` 残留 | `65bd332`, `b2c84c5` | `BF-09` ~ `BF-13` |
| **P0-03** | 在 `data/contracts.py` 统一封装 `compute_business_signature` 与 `compute_business_hash`；同业务内容新观察时刻（`A05 → A30`）虽不建新版本，但调用 `record_observation_evidence` 持久化 `observation_id`，使后续 `B30` 明确抛 `DataConflictError`；底层 `append_market_data_batch` 同样拦截同 `observation_id` 跨版本冲突 | `65bd332` | `BF-04`, `BF-05`, `BF-06` |
| **P0-04** | 按 Spot/Perp 官方端点规则与 `limit` 计算真实权重；`SharedWeightRateLimiter` 按 `scope` 独立追踪预算，将 `X-MBX-USED-WEIGHT-1M`（防乱序、跨分钟归零）纳入准入判定；单次申请超容量直接抛 `ValueError`；短 429/长 429/418 均同步共享冷却 | `a1a609e` | `BF-14`, `BF-15` |
| **P1-01** | `backfill_jobs` 持久化 `availability_basis`、`latency_model_version`、`estimated_latency_seconds`、`page_limit`；`job_lock` 防止同 `job_id` 并发 `resume_job`；恢复时禁止静默改变可信模式 | `b2c84c5` | `BF-11`, `BF-16` |
| **P1-02** | 新增 4 线程并发幂等、双进程 (`spawn`) 争抢同一分区、以及 10,000 根 K 线增量写入/重放/内存/磁盘/索引大小与 0 次全历史扫描实测 | `eaf416f`, `65bd332` | `BF-07`, `BF-08`, `BF-18` |
| **P1-03** | 新增 `evaluate_partition_coverage`，严格分离 `download_status`、`coverage_status` (`COMPLETE`/`PARTIAL`/`EMPTY`)、`integrity_status` (`VERIFIED`/`RECOVERY_REQUIRED`) 与 `research_eligible`；缺失保留记录，绝不静默填补 | `b2c84c5` | `BF-16`, `BF-17` |

## 二、真实故障注入与多进程并发记录
- **多进程并发 (`BF-08`)**：使用 `subprocess.Popen` 启动 2 个独立 OS 进程（显式注入 `PYTHONPATH=cwd`）同时向 `binance/spot/BTCUSDT/ohlcv/1h` 写入，通过 `fcntl.flock` + `RLock` 互斥协调全部成功落盘 6 条唯一记录。
- **跨月崩溃注入 (`BF-12`)**：使用 `os.replace` 注入第二个月分片写入异常，验证逻辑批次未进入 `COMMITTED`，第一个月文件不可被 `query_point_in_time` 读取。
- **孤儿与临时文件注入 (`BF-09`, `BF-10`, `BF-13`)**：写入 `.tmp_part_crash.parquet` 与未提交 `part_uncommitted_orphan.parquet`，确认正式查询均返回空，且 `verify_archive_integrity` 准确报 `RECOVERY_REQUIRED`。

## 三、性能测试真实实测数据 (`BF-18`)
- **测试规模**：10,000 根 1h OHLCV（分 10 批写入，含跨月共 23 个物理 Parquet 文件）+ 2,000 根重复重放
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）
- **写入耗时 / 吞吐量**：`6.760s`（`1479.3 rows/s`）
- **2,000 根重复重放耗时**：`1.280s`（`written_paths == []`）
- **峰值内存 (`tracemalloc`)**：`6.76 MB`
- **磁盘占用**：Parquet `1.41 MB`，增量索引 `ingestion_index.db` `8.96 MB`
- **全历史扫描次数**：`0`（`monkeypatch` 断言通过）
- **百万级离线基准**：`NOT RUN`（当前仅在本地运行 10,000 根基准；100,000 / 1,000,000 根离线压测留待真实归档阶段前按需离线执行）

## 四、SECOND INDEPENDENT REVIEW (R2 限定整改)

- **二次审查基线**：`1253b98b2e30f5f6cc14765c7ee0742ff7e07a6f`
- **复现测试提交**：`7572b9e`（修复前 `R2-BF-01`~`15`：**5 failed**）
- **修复提交序列**：`e9f716d` (`R2-P0-01`, `R2-P0-02`) -> `e2af35f` (`R2-P0-03`) -> `f5b7641` (`R2-P1-01/02/03`)

| 编号 | 核心整改内容 | Commit | 对应测试 |
| :--- | :--- | :--- | :--- |
| **R2-P0-01** | 新增不可变校验日志 `commit_journal.jsonl`；区分 `normal_recovery` 与 `legacy_migration`（禁止扫描磁盘 `part_*.parquet` 重注册未提交/孤儿文件，无日志直接 `RECOVERY_REQUIRED`）；`_committed_parquet_files` 发现任一已提交文件缺失立即 `RECOVERY_REQUIRED` 拒绝返回半批数据 | `e9f716d` | `R2-BF-01` ~ `R2-BF-04` |
| **R2-P0-02** | 新增 `extra_observation_entries` 使同批新修订与观察证据原子提交；`record_observation_evidence` 事务内校验目标修订存在；`revision_index` 增加 `last_rx` 拦截 `A05→A30→B20` 迟到异值；同批按 `(event_time, received_time)` 排序确保 `[A05,A30]` 与 `[A30,A05]` 顺序无关 | `e9f716d` | `R2-BF-05` ~ `R2-BF-07` |
| **R2-P0-03** | `SharedWeightRateLimiter` 维护服务端已确认权重 + 本地未确认预占（`590/600` 后连续 6 次 `weight=2` 第 6 次必拒）；`HistoricalBackfillDownloader` 默认强制绑定受控共享限频器 | `e2af35f`, `f5b7641` | `R2-BF-08`, `R2-BF-09` |
| **R2-P1-01/02/03** | `BackfillCheckpointStore.job_lock` 升级跨进程 `fcntl.flock` 与原子 CAS 保护；`rows_written` 统计实际 `inserted_rows`；`verify_archive_integrity` 校验 PyArrow 物理行数；`evaluate_partition_coverage` 分离 `archive_complete`/`exploratory_research_eligible`/`verified_pit_eligible`；周期未对齐/全部越界页/无确认 Funding 明确拒绝 | `f5b7641` | `R2-BF-10` ~ `R2-BF-15` |

### `BF-01`~`BF-18` 与 `R2-BF-01`~`R2-BF-15` 逐项断言与未覆盖说明
- `BF-01`~`BF-03`：断言 `READY` 分区 `scan_calls == 0`、索引重置拒写及重建后 `v2` 接续。
- `BF-04`~`BF-06`：断言 `A05→A30→B30`、`A30→A05→B30` 及底层跨版本 `v2` 同观察身份冲突均抛 `DataConflictError`。
- `BF-07`~`BF-08`：断言 6 线程并发幂等仅落盘 1 条、2 个独立 `subprocess.Popen` 进程争抢同分区落盘 6 条唯一记录。
- `BF-09`~`BF-13`：断言 `.tmp_part_*` 与孤儿文件不可查询、跨月第二分片崩溃后第一分片不可读、物理文件损坏检出 `RECOVERY_REQUIRED`。
- `BF-14`~`BF-15`：断言超容量抛 `ValueError`、`X-MBX-USED-WEIGHT-1M` 准入与短/长 429 共享冷却阻断第 2 个适配器。
- `BF-16`~`BF-18`：断言越界页拒绝、空页 `EMPTY`、`10,000` 根写入与重放 `0` 次全历史扫描。
- `R2-BF-01`~`R2-BF-15`：断言跨月失败恢复后第一分片不可读、半批缺失抛错、无日志 `RECOVERY_REQUIRED`、发布前崩溃无幽灵观察、`A05→A30→B20` 拒绝、`[A30,A05]` 顺序无关、`590/600` 第 6 次拒绝、真实 `os._exit(9)` 子进程崩溃后全新进程恢复成功、`UNVERIFIED` 严格 PIT 资格为 `False`、行数篡改检出 `RECOVERY_REQUIRED`、周期未对齐与 Funding 批量拒绝。
- **未覆盖场景**：`100,000` / `1,000,000` 规模离线压测（`NOT RUN`）；跨进程共享请求权重预算（`NOT RUN`，当前约束为单一受控调度进程）；多年实盘历史全量下载（`NOT RUN`）。

## 五、THIRD INDEPENDENT SOURCE REVIEW (R3 最终限定整改)

- **三次审查基线**：`b8df82bbb66ce4fc4ec5317b03e5b4963c70f45c`
- **复现测试提交**：`bffb686`（修复前 `R3-BF-01`~`11`：**4 failed in 0.69s**）
- **修复提交序列**：`2fcbe08` (`R3-P0-01`, `R3-P0-02`) -> `286ce44` (`R3-P0-03`) -> `7779889` (`R3-P1-01/02/03`)

| 编号 | 核心整改内容 | Commit | 对应测试 |
| :--- | :--- | :--- | :--- |
| **R3-P0-01** | 以 SQLite 正式元数据为权威，新增同事务持久化 `journal_outbox`（`exported=0 -> 1`），通过跨进程 `fcntl.flock` (`_journal.lock`) 幂等导出 `commit_journal.jsonl`；生产 `normal_recovery` 仅补刷 outbox 并核验完好已提交批次，**禁止调用 `reset_partition_state_for_test()` 清空完好 SQLite 索引** | `2fcbe08` | `R3-BF-01`, `R3-BF-02` |
| **R3-P0-02** | 修复底层 `DuckDBParquetStore.append_market_data_batch` 中 `received_time >= first_rx` 提前 `continue` 导致丢失观察证据的缺陷（同批 `[A05_v1, A30_v1]` 与 `[A30_v1, A05_v1]` 均保留 `A30` 并拦截后续 `B30_v2`）；旧版 `revision_index` 迁移 `last_rx` 时从 `observation_index` 聚合真实 `MIN`/`MAX` 而非盲目复制 `first_rx` | `2fcbe08` | `R3-BF-03` ~ `R3-BF-06` |
| **R3-P0-03** | `SharedWeightRateLimiter` 按精确 `request_seq` 释放本地未确认预占（乱序响应不误清更早未确认请求），同时间桶服务端权重单调取 `max`；新增 `get_shared_rate_limiter()` / `reset_shared_rate_limiters_for_test()`，两个独立 `HistoricalBackfillDownloader` 实例默认共享同一 Spot 预算与 429/418 冷却 | `286ce44` | `R3-BF-07`, `R3-BF-08` |
| **R3-P1-01** | 严格分离崩溃恢复后的任务统计口径：`rows_written`（本轮实际新增）、`attempt_inserted_rows`、`duplicate_hit_rows` 与 `logical_committed_rows`（区间内唯一已提交总行数）；验证双进程并发恢复同一未完成 `job_id` | `7779889` | `R3-BF-09` |
| **R3-P1-02** | 抽取统一 `_validate_job_semantics` 并在 `run_backfill` 与 `resume_job` 中强制调用（拦截遗留 `funding_rate` 检查点与未对齐 `start_time`/`end_time`/`cursor_time`） | `7779889` | `R3-BF-10` |
| **R3-P1-03** | 拆分严格 PIT 来源完整性：`observed_source_coverage_complete`、`reconstructed_source_coverage_complete`、`archive_complete`、`eligible_for_exploratory_derivation` 与 `verified_pit_eligible`，禁止将 `OBSERVED_LIVE` 与 `EXCHANGE_HISTORY_RECONSTRUCTED` 混拼凑成完整严格 PIT | `7779889` | `R3-BF-11` |

### `R3-BF-01`~`R3-BF-11` 修复前后实测对比
- **修复前 (`bffb686`)**：`4 failed in 0.69s`（`R3-BF-01/02` 日志删除后恢复误清空完好索引、`R3-BF-05` 底层丢弃 `A30`、`R3-BF-07` 乱序 ACK 误清 `seq_a`、`R3-BF-10` `resume_job` 绕过 `data_type == "ohlcv"` 校验）。
- **修复后 (`7779889`)**：全量本地测试 **`131 passed, 0 failed, 0 skipped` (`18.86s`), `86 warnings`, 覆盖率 `TOTAL 3937 411 90%`**。

## 六、FINAL ACCEPTANCE GATES (FINAL-GATE-01 / FINAL-GATE-02 / FINAL-P1)

- **第四次审查基线**：`e2c040823669647e32ab41cc9879babd149b58a3`
- **回归测试文件**：`tests/test_phase2_3_final_gates.py`

| 编号 | 核心整改内容 | 具体故障场景实际断言 |
| :--- | :--- | :--- |
| **FINAL-GATE-01 Case 1 & 5** | `rebuild_partition_index(..., mode="normal_recovery")` 存在 `commit_journal` 时强制预校验全部 `BATCH_COMMITTED` 文件（存在/SHA-256/物理行数）后再幂等重放，严禁仅因 SQLite 已有 Batch A 就误标 `READY`；`_enqueue_outbox`/`_append_journal` 绑定稳定 `event_id`，明确为 **at-least-once 导出 + 幂等消费**（不宣称严格 exact-once） | Batch A+B 已提交，删除 Batch B 并重复注入 journal 行：第 1、2 次恢复均抛 `RECOVERY_REQUIRED` 且状态保持 `RECOVERY_REQUIRED`，正式 PIT 拒返半恢复 Batch A；恢复 Batch B 后受控恢复完整 A+B 且无重复批次 |
| **FINAL-GATE-01 Case 2** | `rebuild_partition_index` 先读取 `prev_state` 再设 `REBUILDING`；若上次重建中断 (`REBUILDING`) 且缺少 `commit_journal`，拒绝将部分索引标为 `READY` | 独立子进程 `os._exit(9)` 中断于 `REBUILDING` 后，新进程正式 PIT 抛 `REBUILDING`、`normal_recovery` 抛 `RECOVERY_REQUIRED` |
| **FINAL-GATE-01 Case 3** | SQLite 同事务持久化 `journal_outbox`，即使进程在导出 `commit_journal.jsonl` 前异常退出，新进程仍保留已提交数据及观察证据并可补刷 outbox | 独立子进程在 `flush_journal_outbox` 前 `os._exit(9)` 后，新进程确认 `journal` 不存在但 PIT 返回 1 条且 `flush_journal_outbox() == 1` |
| **FINAL-GATE-01 Case 4** | `verify_archive_integrity()` 区分 `orphan_files`/`tmp_files` 与已提交正式文件真实损坏 (`committed_corruption=True`)，真实损坏立即将分区持久化锁定为 `RECOVERY_REQUIRED` | 孤儿文件仅报审计异常 (`committed_corruption=False`) 不锁区；篡改已提交 Parquet 字节后 `committed_corruption=True` 且分区锁定为 `RECOVERY_REQUIRED`，正式 PIT 读取与正式写入双双被阻断 |
| **FINAL-GATE-02** | 新增 `FormalSchedulerLock` 与统一正式运行入口 `run_formal_backfill_job`（部署级 OS `fcntl.flock(..., LOCK_EX | LOCK_NB)` 互斥锁）；进程内多个 `HistoricalBackfillDownloader` 继续通过 `get_shared_rate_limiter()` 共享预算与冷却 | 独立子进程持有正式调度锁时，第二进程以不同 `job_id` 调 `run_formal_backfill_job` 在发出首个 HTTP 请求前抛 `SchedulerAlreadyRunningError`（`http_calls == []`）；第一进程 `SIGKILL` 退出后新进程正常取锁完成 |
| **FINAL-P1** | `backfill_jobs` 持久化 `attempt_inserted_rows`、`duplicate_hit_rows`、`pre_existing_events`、`job_committed_rows`、`archive_unique_events`；旧任务缺少 `pre_existing_events` 时明确返回 `"UNKNOWN"` | 子进程提交 3 条后在更新检查点前 `os._exit(9)`，新进程恢复后：即时返回、`get_job()`、重开 `BackfillCheckpointStore`、重复 `resume_job()` 四路径统计完全一致（`rows_written=0`, `attempt_inserted_rows=0`, `duplicate_hit_rows=3`, `job_committed_rows=3`, `archive_unique_events=3`, `cursor_time=t3`）；遗留无基线任务 `job_committed_rows == "UNKNOWN"` |

- **全量验证结果**：**`137 passed, 0 failed, 0 skipped` (`21.86s`), `85 warnings`, 覆盖率 `TOTAL 4053 419 90%`**
- **明确 `NOT RUN`**：`100,000` / `1,000,000` 规模离线压测；跨进程共享 HTTP 请求权重预算（已由 `FINAL-GATE-02` / `CLOSE-02` 单一正式调度进程锁替代）；多年实盘历史全量下载。

## 七、FINAL CLOSURE (CLOSE-01 / CLOSE-02 两个剩余执行路径关闭)

- **固定审查基线**：`dfabdb63ccf2798e386cd954d30488c4988652c7`
- **回归测试文件**：`tests/test_phase2_3_closure.py`

| 编号 | 核心整改内容 | 具体故障场景实际断言 |
| :--- | :--- | :--- |
| **CLOSE-01** | `PartitionIndexStore` 新增 `get_partition_last_error()`；`rebuild_partition_index()` 在启动重建时持久化 `REBUILD_INCOMPLETE: rebuild in progress` 并在异常捕获时保留 `REBUILD_INCOMPLETE:` 前缀，确保重复调用 `normal_recovery` 或进程重启后，无完整 `commit_journal` 均持续保持 `RECOVERY_REQUIRED` 拒绝 `READY`（同时保留完好索引无 journal 不清空行为） | **`CLOSE-01-A`**：无 journal 且 `REBUILDING` 状态下连续 3 次恢复及重实例化 Store 后第 4 次恢复均抛 `RECOVERY_REQUIRED`，每次均断言 `state == "RECOVERY_REQUIRED"`、`last_error` 以 `REBUILD_INCOMPLETE:` 开头、正式 PIT 读取阻断、正式写入阻断。<br>**`CLOSE-01-B`**：独立子进程重建 Batch A+B 在 A 提交后、`os._exit(9)` 注入崩溃并移除 journal，新进程连续 2 次恢复均拒绝且正式 PIT 阻断；恢复 journal 后完整恢复 2 批 2 行 |
| **CLOSE-02** | `FormalSchedulerLock` 写入真实 `os.getpid()` 并支持同线程重入；新增 `trusted_scheduler_lock_path(store)` 统一锁路径；`run_formal_backfill_job` 拒绝任意 `lock_path` 覆盖；`HistoricalBackfillDownloader.run_backfill()` 与 `resume_job()` 直接调用时强制获取部署级 OS 互斥锁，无 `test_mode` 绕过 | **`CLOSE-02-A`**：子进程持锁时（校验 `pid=<真实PID>`），另一调用直接执行 `run_backfill()` 与 `resume_job()` 均抛 `SchedulerAlreadyRunningError` 且 `http_calls == []`。<br>**`CLOSE-02-B`**：传入异路径 `lock_path` 被抛 `SchedulerAlreadyRunningError` 拒绝且 `http_calls == []`；持锁进程 `SIGKILL` 退出后新任务正常完成 |

### 非阻断技术债务登记（延期）
- 实时采集与历史回补并发写入时，后续通过 `job_id` 与正式批次建立精确任务归属（当前无可信基线的历史任务 `job_committed_rows` 继续明确 `"UNKNOWN"`）。
- 正式全量归档前重新执行 `100,000` / `1,000,000` 根 Fixture 压测，统计新版本 Outbox、SQLite WAL、Journal、Parquet 及进程 RSS（`NOT RUN`）。
- 完整快照及独立研究资格仍留待 PHASE 2.7。
