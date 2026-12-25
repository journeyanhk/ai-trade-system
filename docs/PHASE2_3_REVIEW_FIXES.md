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
- **未覆盖场景**：`100,000` / `1,000,000` 规模离线压测（`NOT RUN`）；跨进程共享请求权重预算（当前约束为单一受控调度进程）。
