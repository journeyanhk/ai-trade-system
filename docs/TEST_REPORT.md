# TEST_REPORT.md — 阶段测试与覆盖率报告

## PHASE 2.4 — Multi-Timeframe OHLCV Aggregation 测试结果

- **代码分支**：`feature/phase2-data-center`
- **PHASE 2.3 最终验收基线**：`2f695cefa5637f429710ef28f614de61611d5653`（CI Run `51736996837`）
- **执行环境**：macOS Python 3.14.2（本地 `.venv`）；PostgreSQL 16 与 Docker Compose 由 GitHub Actions CI (`AI Trade System CI`) 执行。

### 1. 本地全量单元与 SQLite 测试
- **执行命令**：
  ```bash
  .venv/bin/pytest --ignore=tests/test_postgres_integration.py --cov=core --cov=agents --cov=portfolio --cov=risk --cov=data --cov=strategies --cov=bot --cov=api --cov-report=term-missing
  ```
- **真实结果**：**145 passed, 0 failed, 0 skipped**（耗时 `22.06s`，`102 warnings`）
- **总覆盖率**：**`TOTAL 4389 462 89%`**（4389 条语句，462 条未覆盖）
- **新增回归 (`tests/test_phase2_4_mtf_aggregation.py`)**：完整覆盖 `MTF-01` ~ `MTF-22`（基础多周期聚合、跨日/跨月/跨年/闰日、乱序确定性、重复去重、缺失拒绝、未完成 K 线拒绝、延迟接收 PIT、晚到修订与血缘去重、`1m→1h` vs `1m→5m→1h` 一致性、跨标的/跨市场/跨来源/跨区域拒绝、原生 vs 派生对账、`Decimal` 精度与零成交量/可选字段缺失）。

### 2. 未覆盖场景与技术债务
- 派生聚合序列当前保存在 `AggregationService._derived_history` 内存结构（与 `EXCHANGE_NATIVE` 完全隔离）；跨进程持久化至 `_derived_aggregation` 独立 Parquet 目录及 `dataset_version_id` 冻结快照留待 PHASE 2.7 统一集成。
- `100,000` / `1,000,000` 规模离线压测与多年实盘历史下载：`NOT RUN`。

### 3. PostgreSQL 16 集成与 Docker Compose 验证
- 由 GitHub Actions CI 执行全量零跳过验证（见交付汇报）。
