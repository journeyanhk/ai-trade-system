# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.3 历史行情下载与增量补齐测试结果

- **代码分支**：`feature/phase2-data-center`
- **基线 Commit**：`2d7790c4fed222d4db5586fb4656872cc17fd33b`
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**115 passed, 0 failed, 0 skipped**（总覆盖率 **91%**，3325 语句覆盖 3036）。
- **PHASE 2.3 新增覆盖 (`tests/test_phase2_3_historical_backfill.py`)**：
  - `test_td_p2_04_observation_identity_conflict_after_earlier_evidence`：验证 `01:00:30 A -> 01:00:05 A -> 01:00:30 B` 明确抛 `DataConflictError`，不得自动生成 `v2`。
  - `test_td_p2_03_concurrent_partition_writes_and_incremental_index_perf`：4 线程同分区并发写入 12 批次零损坏，增量写入单批 < 0.5s。
  - `test_r3_p1_01_live_clock_guard_and_historical_conservative_cutoff`：`live` 禁用时钟保护抛 `SecurityViolationError`，历史回补近收盘边界保守保持 `is_final=False`。
  - `test_shared_weight_rate_limiter_across_adapters`：多适配器共享权重滑动窗口、`X-MBX-USED-WEIGHT-1M` 对齐与超限非阻塞拒绝。
  - `test_historical_backfill_pagination_resume_checkpoint_and_gaps`：时间区间分页、429 暂停续传、检查点未提交幂等重放、缺失检测与禁止静默填补、SHA-256 归档完整性校验。

### 2. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
