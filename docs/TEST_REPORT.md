# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 3 R5 — 正式幂等身份、原子终态提交、系列计数与严格结算收口

- **分支**：`feature/phase3-market-hunter`（基线 `082f81e76e19e8c2f122f5465fb4a65d3e0954c0`）
- **前置失败回归**：`tests/test_phase3_r5_regressions.py`（`d43f07d`，修复前 `6 failed, 1 warning in 1.25s` → 修复后 `6 passed`，**红绿 Blob 严格一致**）
- **专项验收**：`tests/test_phase3_r5_acceptance.py`（`4 passed`：原子回滚、`BILLING_UNKNOWN` 全生命周期、正式并发同 `run_id`、`V2` Funding `F1 -> F2` PIT 隔离）
- **PG16 新增**：`tests/test_postgres_integration.py` 第 11 节 `MH-R1-22`（由 GitHub Actions CI 执行）
- **单次全量非 PG 测试**：**`410 passed, 0 failed, 0 skipped`**（`43.38s`，`104 warnings`）

---

## PHASE 3 R4 — 最终运行时正确性、原子运行权与覆盖统计收口

- **分支**：`feature/phase3-market-hunter`（基线 `5f611bf582e94785fb5557a6aeed52efe4c9049c`）
- **前置失败回归**：`tests/test_phase3_r4_regressions.py`（修复前 `6 failed in 1.42s` → 修复后 `6 passed`，**红绿 Blob 严格一致**）
- **专项验收**：`tests/test_phase3_r4_acceptance.py`（`3 passed in 1.69s`，含 16 字段全新解释器复现）
- **单次全量非 PG 测试**：**`400 passed, 0 failed, 0 skipped`**（`43.30s`，`104 warnings`）
- **总覆盖率**：**`TOTAL 8717 795 91%`**

---

## PHASE 3 R3 — 可信运行时、研究资格守卫与证据闭环

- **分支**：`feature/phase3-market-hunter`（基线 `9bc7f8d96ee0b0e5b4576af56293ba4ee3f30b54`）
- **前置失败回归**：`tests/test_phase3_r3_regressions.py`（修复前 `3 failed, 1 passed in 0.99s` → 修复后 `4 passed`）
- **专项验收**：`tests/test_phase3_r3_acceptance.py`（`5 passed in 0.87s`）
- **单次全量非 PG 测试**：**`391 passed, 0 failed, 0 skipped`**（`42.64s`，`105 warnings`）
- **总覆盖率**：**`TOTAL 8680 797 91%`**

---

## PHASE 3 R2 — 研究资格、原子幂等派发与验收闭环

- **分支**：`feature/phase3-market-hunter`（基线 `d9d90d89417fd099cca283daa467fba0deef91d1`）
- **前置失败回归**：`tests/test_phase3_r2_regressions.py`（修复前 `6 failed in 1.31s` → 修复后 `6 passed`）
- **专项验收**：`tests/test_phase3_r2_acceptance.py`（`4 passed in 0.78s`）
- **单次全量非 PG 测试**：**`382 passed, 0 failed, 0 skipped`**（`44.41s`，`99 warnings`）
- **总覆盖率**：**`TOTAL 8579 788 91%`**

---

## PHASE 3 R1 — Market Hunter 正确性、证据绑定与 AI 预算事务安全

- **分支**：`feature/phase3-market-hunter`（基线 `4eb0327ad9f31c8bb5f5fbad410ae82e100e64f3`）
- **前置失败回归**：`tests/test_phase3_r1_regressions.py`（修复前 `4 failed in 1.49s` → 修复后 `4 passed`）
- **专项验收**：`tests/test_phase3_r1_acceptance.py`（`5 passed in 1.69s`，含全新解释器复现）
- **单次全量非 PG 测试**：**`372 passed, 0 failed, 0 skipped`**（`42.53s`，`101 warnings`）
- **总覆盖率**：**`TOTAL 8529 797 91%`**

---

## PHASE 2 FINAL ACCEPTANCE — 82 项语义校正与发布准备

- **最终验收基线**：`811eae9b44ee298f99291816d0de3424ea00aa77`（CI Run `52676585600`，3/3 Jobs `success`）
- **82 项最终校验**：`scripts/verify_phase2_7_matrix.py`（`collected_nodeids=56`，`matrix_rows=82/82`，`valid_refs=108`，**`missing_refs=0`**，`doc_only_rows=2`，`PARTIAL=['DSV-26', 'DSV-R2-04']`，`NOT_IMPLEMENTED=['DSV-27']`）
- **最终非 PG 全量测试**：**`358 passed, 0 failed, 0 skipped`**（`37.41s`，`TOTAL 7965 753 91%`）
- **综合验收与技术债总表**：见 `docs/PHASE2_FINAL_ACCEPTANCE.md` 与 `docs/PHASE2_TECHNICAL_DEBT.md`。

---

## PHASE 2.7 R7 — ACCEPTANCE TRACEABILITY & DISCRIMINATING TESTS 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`f4a16c742b791e98b8ea194258b396dee7da8885`（CI Run `52672547384`）
- **82 项映射校验**：`scripts/verify_phase2_7_matrix.py`（`collected_nodeids=56`，`matrix_rows=82/82`，`valid_refs=105`，**`missing_refs=0`**，`doc_only_rows=2`，`PARTIAL=['DSV-26']`，`NOT_IMPLEMENTED=['DSV-27', 'DSV-R1-06']`）
- **前置失败回归（`P1-03`）**：`tests/test_phase2_7_r7_quality_and_audit.py`（修复前 **`1 failed, 1 passed in 0.43s`** → 修复后 **`2 passed in 0.44s`**，红绿 Blob 一致）
- **新增判别性专项测试**：
  - `tests/test_phase2_7_r7_concurrency_and_lineage.py`（`4 passed in 0.90s`：原生中途交叉 `A1` 后暂停、真实双派生并发新血缘、同修订异 `received_time` 物理 Parquet 核验、`DSV-R1-02` 负向断言）
  - `tests/test_phase2_7_r7_repro_and_pit_order.py`（`2 passed in 1.45s`：新解释器全字段扩展复现、Funding/Mark 真实历史 PIT 顺序收敛 `-2.02`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`358 passed, 0 failed, 0 skipped`**（耗时 `37.41s`，`87 warnings`）
- **总覆盖率**：**`TOTAL 7965 753 91%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R6 — FINAL COMPATIBILITY & INTEGRATION EVIDENCE CLOSURE 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`8b9f5a0175a963945d8af3632b68b76c28cacfb2`（CI Run `52669621733`）
- **前置失败回归**：`tests/test_phase2_7_r6_regressions.py`（修复前 **`1 failed, 1 passed in 0.99s`** → 修复后 **`2 passed in 0.35s`**，红绿 Blob 一致）
- **R6 专项集成验收**：`tests/test_phase2_7_r6_acceptance.py`（`4 passed in 1.54s`：确定性双原生并发、真实组件修订 L1→L2 血缘 PIT、重开逐条文件归属、单数据集全模块新解释器复现）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`350 passed, 0 failed, 0 skipped`**（耗时 `36.41s`，`100 warnings`）
- **总覆盖率**：**`TOTAL 7963 762 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R5 — QUALITY EVIDENCE IDENTITY 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`30a5d012e25ad57f8e0a8642496e82ab96e6c12f`（CI Run `52114397546`）
- **前置失败回归**：`tests/test_phase2_7_r5_regressions.py`（修复前 **`2 failed in 1.31s`** → 修复后全部通过，红绿 Blob 一致）
- **R5 专项集成验收**：`tests/test_phase2_7_r5_acceptance.py`（`3 passed`：R3 Manifest 兼容、双原生序列并发、跨模块质量摘要与新解释器复现）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`344 passed, 0 failed, 0 skipped`**（耗时 `37.16s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 7967 765 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R4 — MINIMAL PRODUCTION PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`c428a39fc7f5cbeb6318667d6d858e57dd4ebab7`（CI Run `52111690156`）
- **前置失败回归**：`tests/test_phase2_7_r4_regressions.py`（修复前 **`3 failed in 0.51s`** → 修复后全部通过，红绿 Blob 一致）
- **R4 专项集成验收**：`tests/test_phase2_7_r4_acceptance.py`（`3 passed`：双进程 A 崩溃 B 恢复、`MARKET_AS_OF` 质量与冻结、独立双服务并发冻结）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`339 passed, 0 failed, 0 skipped`**（耗时 `35.02s`，`97 warnings`）
- **总覆盖率**：**`TOTAL 7935 764 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R3 — FINAL BOUNDED CLOSURE 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`5228524ab11d0f3431953b58b1d1738df02e3830`（CI Run `52106540259`）
- **前置失败回归**：`tests/test_phase2_7_r3_regressions.py`（修复前 **`3 failed in 0.72s`** → 修复后全部通过，红绿 Blob 一致）
- **R3 专项验收**：`tests/test_phase2_7_r3_acceptance.py`（`4 passed`：真实子进程 `freeze_dataset()` `os._exit(9)`、原生 `4h` vs 派生 `4h` 隔离、资产池 A/B 与上限裁剪、双派生水位重试）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`333 passed, 0 failed, 0 skipped`**（耗时 `33.93s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 7905 769 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R2 — TARGETED CLOSURE 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`12050dc9aaede185256b1c88893909cdc1fce159`（CI Run `52089045277`）
- **前置失败回归**：`tests/test_phase2_7_r2_regressions.py`（修复前 **`5 failed in 0.63s`** → 修复后全部通过，红绿 Blob 一致）
- **R2 专项验收**：`tests/test_phase2_7_r2_acceptance.py`（`3 passed`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`326 passed, 0 failed, 0 skipped`**（耗时 `33.39s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 7890 758 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 R1 — 独立审查整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`a8905fe0d6187c767c8126a2187b1da1e9a85d07`（CI Run `52085703098`）
- **前置失败回归**：`tests/test_phase2_7_r1_regressions.py`（修复前 **`5 failed in 0.81s`** → 修复后全部通过，红绿 Blob 一致）
- **R1 专项验收**：`tests/test_phase2_7_r1_acceptance.py`（`3 passed`，含真实 SQLite Trigger 审计故障、逐记录文件归属、资产池防替换、新进程全字段复现、Funding/Mark 互操作）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`318 passed, 0 failed, 0 skipped`**（耗时 `32.18s`，`97 warnings`）
- **总覆盖率**：**`TOTAL 7830 752 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.7 — 数据集版本、不可变快照、研究隔离与可复现测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`54e8a18f27018db9a5484d55c0ba8d94f702fd8d`（CI Run `52064071891`）
- **专项验收套件**：`tests/test_phase2_7_dataset_versioning.py`（覆盖 **`DSV-01` 至 `DSV-32`**，含真实子进程 `os._exit(9)` 崩溃恢复、线程并发写入、独立封存审计 Fail-Closed、历史资产池知识时间与只读研究视图）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`310 passed, 0 failed, 0 skipped`**（耗时 `31.24s`，`97 warnings`）
- **总覆盖率**：**`TOTAL 7714 741 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 FINAL MICRO PATCH — 统一价格事件可比较性守卫测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`7003a41a2fc2e9059c20fdbc75ebfbfd2fb72a6d`（CI Run `52060867672`）
- **前置失败回归**：`tests/test_phase2_5_price_event_guard.py`（修复前 **`1 failed in 0.68s`** → 修复后通过）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`302 passed, 0 failed, 0 skipped`**（耗时 `29.39s`，`91 warnings`）
- **总覆盖率**：**`TOTAL 6877 657 90%`**（`data/derivatives/cashflow.py` **93%**）
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 / PHASE 2.6 FINAL TWO-ISSUE CLOSURE PATCH (R6) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`53bd1b3cbde3a13609f8f62b16adad8d72197a4d`（CI Run `52058220854`）
- **前置失败回归**：`tests/test_phase2_5_2_6_r6_regressions.py`（修复前 **`2 failed in 0.48s`** → 修复后全部通过）
- **补充验收测试**：`tests/test_phase2_5_2_6_r6_acceptance.py`（`2 passed`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`301 passed, 0 failed, 0 skipped`**（耗时 `30.13s`，`99 warnings`）
- **总覆盖率**：**`TOTAL 6875 657 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 / PHASE 2.6 R5 — MINIMAL PRODUCTION BOUNDARY PATCH 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`d44d76c569d3a2f965e01f2fc5394a73825bfd9e`（CI Run `52056697104`）
- **前置失败回归**：`tests/test_phase2_5_2_6_r5_regressions.py`（修复前 **`5 failed in 0.54s`** → 修复后全部通过）
- **正式端到端集成测试**：`tests/test_phase2_5_2_6_r5_acceptance.py`（`3 passed`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`297 passed, 0 failed, 0 skipped`**（耗时 `29.86s`，`99 warnings`）
- **总覆盖率**：**`TOTAL 6855 657 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 / PHASE 2.6 FINAL TARGETED PATCH (R4) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`aa95535bb3bf29cf1f7a949779acec8865631dea`（CI Run `52051468675`）
- **前置失败回归**：`tests/test_phase2_5_2_6_r4_regressions.py`（修复前 **`5 failed in 0.77s`** → 修复后全部通过）
- **正式端到端集成测试**：`tests/test_phase2_5_2_6_r4_acceptance.py`（`3 passed`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`289 passed, 0 failed, 0 skipped`**（耗时 `29.35s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 6767 643 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 / PHASE 2.6 FINAL LIMITED CLOSURE PATCH (R3) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **唯一固定基线**：`ccd74c643e5096655487aab693cdd9adb073d856`（CI Run `52049948622`）
- **前置失败回归**：`tests/test_phase2_5_2_6_r3_regressions.py`（修复前 **`5 failed in 0.38s`** → 修复后全部通过）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`281 passed, 0 failed, 0 skipped`**（耗时 `28.90s`，`102 warnings`）
- **总覆盖率**：**`TOTAL 6712 647 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 最终收尾 & PHASE 2.6 第二次独立审查整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **统一基线**：`fc9c9dfa8c12829438d3374c9d52624223aa2e80`（CI Run `52045031251`）
- **前置失败回归**：`tests/test_phase2_5_2_6_r2_regressions.py`（修复前 **`5 failed in 0.62s`** → 修复后全部通过）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`276 passed, 0 failed, 0 skipped`**（耗时 `28.58s`，`102 warnings`）
- **总覆盖率**：**`TOTAL 6677 640 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.5 剩余接线 & PHASE 2.6 首次审查整改测试结果

- **代码分支**：`feature/phase2-data-center`
- **统一基线**：`ee3b723ad9a250166b9ace712b8bcf7b2366f9d0`（CI Run `52043399264`）
- **前置失败回归**：
  - `tests/test_phase2_5_final_wiring_regressions.py`：修复前 **`3 failed in 0.35s`** → 修复后全部通过
  - `tests/test_phase2_6_review_regressions.py`：修复前 **`6 failed in 0.32s`** → 修复后全部通过
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`267 passed, 0 failed, 0 skipped`**（耗时 `28.48s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 6607 639 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`。

---

## PHASE 2.6 — 数据质量与异常监控初始交付测试结果

- **代码分支**：`feature/phase2-data-center`
- **基线（PHASE 2.5 APPROVED）**：`760d4c90eae0415b09a3ce7f21285f63c6f76707`（CI Run `52042813523`）
- **单次完整本地全量测试**：`.venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q`
- **真实结果**：**`255 passed, 0 failed, 0 skipped`**（耗时 `28.42s`，`99 warnings`）
- **总覆盖率**：**`TOTAL 6469 632 90%`**
- **状态保留**：`LIVE_PROBE_NOT_RUN`、`LIMITED_HISTORY`、`NOT_INDEPENDENTLY_VERIFIED`（待 PHASE 2.6 独立 Review）。

---

## PHASE 2.5 — SEVENTH INDEPENDENT SOURCE REVIEW (TWO FINAL BLOCKERS) 测试结果

- **代码分支**：`feature/phase2-data-center`
- **审查基线**：`86634557d97bb859bbee3d42b5a77353a3417aa2`（CI Run `51902115503`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 前置失败回归证据
- `tests/test_phase2_5_seventh_regressions.py`（修复前 against `8663455`）：**`3 failed in 1.25s`**；修复后全部保持原样通过。

### 2. 单次完整本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing -q
  ```
- **真实结果**：**`250 passed, 0 failed, 0 skipped`**（耗时 `29.67s`，`98 warnings`）
- **总覆盖率**：**`TOTAL 6154 607 90%`**（6154 条语句，607 条未覆盖）

### 3. 测试状态分类
- **PASS**：单次全量 250 项（含真实 SQLite 触发器原子回滚与恢复重放、跨物理链权威修订差额 `-0.50`、正式 Mark `SettlementPriceEvidence` 独立价格修订 `-0.01`、防篡改/防回退及跨月固定 `-18.10` 离线 Fixture 预期）。
- **FAIL / SKIPPED**：`0` / `0`。
- **LIVE_PROBE_NOT_RUN**：真实 Binance 衍生品公开端点低频实网探测。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 交易所保留期限制。
- **NOT_INDEPENDENTLY_VERIFIED**：待最终独立复核与项目负责人审批。

### 4. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
