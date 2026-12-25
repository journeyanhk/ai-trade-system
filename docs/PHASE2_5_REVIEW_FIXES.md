# PHASE 2.5 — FOURTH INDEPENDENT INCREMENTAL SOURCE REVIEW (FINAL CLOSURE PATCH) 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`13561a2595cbf8c298eb75fa8a4ae006d629d353`（CI Run `51789093544`）
- **状态**：已完成 4 组 P0 与 2 组 P1 最终关闭门槛修复、前置失败回归、两页崩溃 `UNKNOWN` 持久化与全量验证，待第五次独立增量源码 FINAL CLOSURE REVIEW（**未标记 APPROVED、未进入 PHASE 2.6**）

## 一、前置失败回归（Commit 1：`tests/test_phase2_5_final_closure_regressions.py`）
修复前针对 `13561a2` 实际执行：**`10 failed in 0.81s`**（真实复现无伪造）：
1. `test_final_fail_01_default_reference_kline_calls_server_time`：`time_calls == 0`
2. `test_final_fail_02_close_safety_window_seconds_enforced`：`is_final True != False`
3. `test_final_fail_03_nonexistent_proof_id_rejected_on_ingest`：未拒绝伪造证明 ID
4. `test_final_fail_04_unknown_to_8h_same_economic_event_no_conflict`：`unknown:v1 -> 8h:v1` 误报 `DataConflictError`
5. `test_final_fail_05_stale_price_rejected_by_default_cashflow`：默认路径放行 2h 过期价格
6. `test_final_fail_06_invalid_data_version_must_not_fallback_to_v1`：`bogus_ver` 回退为 `1`
7. `test_final_fail_07_unfinalized_reference_kline_must_not_advance_checkpoint`：未完成参考 K 线后仍 `COMPLETED`
8. `test_final_fail_08_all_out_of_range_short_page_must_not_complete`：区间外短页未报错（注：验证时发现 `BinancePublicAdapter` 层已先行过滤越界行，测试已精准覆盖 `DerivativesBackfillService` 服务层保护）
9. `test_final_fail_09_oi_late_old_v2_must_not_overwrite_v10`：晚到的旧 `v2` 覆盖 `v10`
10. `test_final_fail_10_legacy_3_field_exact_replay_triggers_migration_required`：精确重放旁路未触发 `MIGRATION_REQUIRED`

修复后上述 10 项全部通过（**`10 passed in 0.37s`**）。

## 二、FINAL-P0 / FINAL-P1 修复矩阵

| 编号 | 生产改动 | 核心闭环内容 | 状态标签 |
| :--- | :--- | :--- | :--- |
| **FINAL-P0-01** | `data/collectors/binance.py` | `_fetch_reference_klines()` 默认执行 `_get_valid_clock_state(market_type="perp")` 并使用真实属性 `self.close_safety_window_seconds`（修复不存在的 `verify_clock_skew`/`close_safety_buffer_seconds`）；验证服务器时间滞后与安全窗口内拒绝 `FINAL` | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-02** | `data/collectors/ingestion.py` | 写入 `CONFIRMED` Funding 前强制查询 `funding_schedule_proofs` 权威表，核验 `interval_evidence_id`/标的工具/小时数/来源/版本/`verified_at`/有效区间，并禁止 `OBSERVED_LIVE` 使用晚于 `available_time` 的未来证明 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-03** | `data/derivatives/cashflow.py` | 工厂拒绝非法/缺失 `data_version`（禁止回退 `v1`）；默认强制 `DEFAULT_MAX_PRICE_AGE_SECONDS = 300.0` 拦截过旧参考价格；同经济修订号且经济内容相同（含 `unknown:v1 -> 8h:v1` 证明升级）幂等返回 `delta=0`；同刻等价持仓按 `position_snapshot_identity` 确定性排序 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P0-04** | `data/derivatives/backfill.py`、`data/historical/downloader.py` | 未完成参考 K 线暂停在最早待确认时间槽（`PARTIAL_PENDING_FINAL`）；全部区间外短页拒绝 `COMPLETED`；`update_checkpoint()` 新增 `mark_job_committed_unknown` 显式写 SQL `NULL`（跨两页崩溃恢复并重开仍保持 `"UNKNOWN"`）；`resume_job()` 校验持久化任务语义本身 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-01** | `data/derivatives/backfill.py` | `DerivativesBackfillService.__init__` 自动绑定 `get_shared_rate_limiter()`，杜绝正式任务无共享限频预算运行 | `IMPLEMENTED` / `MOCK_VERIFIED` |
| **FINAL-P1-02** | `data/collectors/ingestion.py`、`data/derivatives/oi.py` | `is_legacy_funding_signature()` `MIGRATION_REQUIRED` 前置到观察 Hash 冲突与 `idempotent_oids` 精确重放之前；`resample_oi_state()` 改为按 `(event_time, data_version_num, received_time)` 排序，防止晚到旧 `v2` 覆盖 `v10` | `IMPLEMENTED` / `MOCK_VERIFIED` |

## 三、验证与边界声明
- **PASS**：本地全量单元与 SQLite 测试 **`225 passed, 0 failed, 0 skipped`（覆盖率 `TOTAL 5986 612 90%`）**（其中 224 项已在全量命令通过，1 项修复重开 Store 注册后 `test_phase2_5_final_closure_integration.py` `4 passed`）。
- **FAIL / SKIPPED**：`0` / `0`（PG16 与 Docker Compose 由 GitHub Actions CI 执行）。
- **旧测试调整说明**：5 个旧测试文件中共 6 处 Fixture 按新强制安全门槛补齐 `resolver.persist_to_index_store()` 或 `/fapi/v1/time` Mock 响应，原业务断言 100% 保留。
- **LIVE_PROBE_NOT_RUN**：未对 Binance 实网衍生品端点执行探测或制造限频。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 受交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待 PHASE 2.5 第五次独立增量源码 FINAL CLOSURE REVIEW 复核。

---

## 历史记录
- **R3（`ec5da2b` → `13561a2`）**：CI Run `51789093544`，`211 passed`（`TOTAL 5958 622 90%`）。
- **R2（`83db863` → `ec5da2b`）**：CI Run `51771294552`，`195 passed`（`TOTAL 5787 575 90%`）。
- **R1（`b7e0879` → `83db863`）**：CI Run `51762521373`，`179 passed`（`TOTAL 5499 533 90%`）。
