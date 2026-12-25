# PHASE 2.5 — THIRD INDEPENDENT INCREMENTAL SOURCE REVIEW 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`ec5da2bf5c47dc16784c493b343675aca262a330`（CI Run `51771294552`）
- **状态**：已完成 R3 全部核心 P0/P1 生产链路贯通与真实前置失败回归/真实子进程崩溃恢复验证，待第四次独立增量源码 Review（**未进入 PHASE 2.6**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_r3_regressions.py`）
修复前针对 `ec5da2b` 实际执行结果：**`9 failed in 1.30s`**（真实复现无伪造）：
1. `test_r3_fail_01_same_job_id_different_symbol_must_reject`：未抛异常
2. `test_r3_fail_02_end_time_boundary_half_open`：`rows_written == 2 != 1`（`<=` 越界）
3. `test_r3_fail_03_page_limit_exceeding_adapter_cap_no_early_complete`：`page_calls == 1 < 2`（提前 COMPLETED）
4. `test_r3_fail_04_http_418_triggers_global_ip_cooldown_blocking_other_adapter`：Spot 适配器未被阻断
5. `test_r3_fail_05_rate_limiter_acquire_blocks_on_global_cooldown`：`acquire()` 放行
6. `test_r3_fail_06_missing_position_identity_rejected_in_formal_cashflow`：通配符持仓返回 `COMPUTABLE`
7. `test_r3_fail_07_same_timestamp_order_independent_qualification`：换序产生 `AMBIGUOUS` vs `COMPUTABLE`
8. `test_r3_fail_08_non_utc_aligned_reference_kline_bucket_rejected`：`07:15->08:15` 未拒绝
9. `test_r3_fail_09_legacy_3_field_signature_in_sqlite_must_not_silently_overwrite`：未触发 `MIGRATION_REQUIRED`

修复后上述 9 项全部通过（**`9 passed in 0.57s`**）。

## 二、R3-P0 / R3-P1 修复矩阵

| 编号 | 生产改动 | 核心闭环内容 | 状态标签 |
| :--- | :--- | :--- | :--- |
| **R3-P0-01** | `data/storage/index_store.py`、`data/derivatives/funding.py` | 新增不可变 `funding_schedule_proofs` SQLite 表及 `persist_to_index_store()` / `from_index_store()`；`interval_evidence_id` 哈希绑定 `exchange` + `symbol`（长度升级为 24，BTC/ETH 同区间不冲突）与 `verified_at` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P0-02** | `data/collectors/ingestion.py`、`data/derivatives/cashflow.py` | `MarketIngestionService` 接入 `is_legacy_funding_signature()`，遇到 SQLite `revision_index` 旧版 3 字段签名保守拒绝并抛 `MIGRATION_REQUIRED`；`funding_revision_num` 严格正整数校验（拒绝 `bool`/`float`/`Decimal`/`str`） | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P0-03** | `data/derivatives/cashflow.py`、`data/derivatives/__init__.py` | 正式计费拒绝通配符持仓（`MISSING_POSITION_IDENTITY`）；新增受控 `OpeningFlatProof`（无证明布尔值保持 `MISSING_POSITION_EVIDENCE`）；严格 `position_side` 白名单；同刻冲突快照顺序无关检测；`data_quality` 损坏拦截与价格时效 `STALE_REFERENCE_PRICE` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P0-04** | `data/contracts.py`、`data/collectors/binance.py` | 参考 K 线强校验 UTC 标准时间桶、`event_time == open_time`、`close_time == open_time + timeframe`、`mark_price/index_price == close`；`_fetch_reference_klines()` 复用交易所服务器时钟偏移/RTT 保守下界判定 `is_final`；OHLCV/Mark/Index 同槽隔离存储 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P0-05** | `data/derivatives/backfill.py` | 恢复任务前校验完整持久化身份（含 `COMPLETED`）并提供受控 `resume_job(job_id)`；严格 `[start_time, end_time)` 半开区间与 `endTime = e_dt - 1ms`；按端点上限规范化 `effective_limit`；拒绝区间外/无进展推进游标；新增 OI/Mark/Index 受控回补入口；崩溃恢复重复命中时 `job_committed_rows` 诚实标为 `"UNKNOWN"` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P1-01** | `data/collectors/binance.py`、`data/collectors/rate_limiter.py` | HTTP 418 写入 `ip_global=True`；`acquire()` 同时检查局部与 `__ip_global__` 冷却（取较晚值）；真实 Mock HTTP 验证 Spot/Perp 共享 limiter 零新增请求；验证长 `Retry-After` HTTP 429 非阻塞冷却 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **R3-P1-02** | `tests/test_phase2_5_r3_integration.py` | **真实子进程故障恢复**：子进程 1 提交真实 SQLite/Parquet 后、更新检查点前 `os._exit(9)`（父进程核验退出码 `9` 与未推进游标），子进程 2 全新解释器 `resume_job()` 幂等完成且 `job_committed_rows == "UNKNOWN"`；补充独立子进程 `FormalSchedulerLock` 竞争零 HTTP 请求验证 | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、验证与严格边界声明
- **PASS**：本地全量单元与 SQLite 测试 **`211 passed, 0 failed, 0 skipped`（`25.72s`，`84 warnings`，覆盖率 `TOTAL 5958 622 90%`）**。
- **FAIL / SKIPPED**：`0` / `0`（PG16 与 Docker Compose 由 GitHub Actions CI 执行）。
- **LIVE_PROBE_NOT_RUN**：未对 Binance 实网衍生品端点执行真实请求或触发限频。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 受交易所历史保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 第四次独立增量源码 Review 复核。

---

## 历史记录
- **R2（基线 `83db863` → `ec5da2b`）**：CI Run `51771294552`，`195 passed`（`TOTAL 5787 575 90%`）。
- **R1（基线 `b7e0879` → `83db863`）**：CI Run `51762521373`，`179 passed`（`TOTAL 5499 533 90%`）。
