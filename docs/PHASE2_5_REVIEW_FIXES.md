# PHASE 2.5 — FIRST INDEPENDENT SOURCE REVIEW 整改报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`b7e0879f5370f88a81ec7410e72e6c233010b85f`（CI Run `51759301632`）
- **状态**：已完成核心 P0/P1 整改与 `DERIV-R1` 专项回归，待第二次独立增量源码 Review

## 一、P0 / P1 修复矩阵

| 编号 | 核心整改内容 | 状态标签 | 对应测试 |
| :--- | :--- | :--- | :--- |
| **P0-01** | `IMPLEMENTED_DATA_TYPES` 与 `ARROW_SCHEMAS` 正式接入 `mark_price`、`index_price`、`open_interest`（均继承 `BaseMarketRecord` 完整身份与校验）；`BinancePublicAdapter` 新增 `fetch_funding_info`、`fetch_premium_index_bundle`（单次请求拆解 INDICATIVE/Mark/Index）、`fetch_open_interest`、`fetch_open_interest_hist`、`fetch_mark_price_klines`、`fetch_index_price_klines`；`initialize_trusted_data_store` 注册对应可信数据区 | `IMPLEMENTED` / `MOCK_VERIFIED` / `LIVE_PROBE_NOT_RUN` | `DERIV-R1-03`, `04`, `05`（Mock HTTP → 适配器 → 契约 → SQLite/Parquet → DuckDB PIT） |
| **P0-02** | **彻底移除 `binance.py` 中 `if funding_interval_hours is not None: interval_status = "CONFIRMED"` 与 `round()` 推断**；必须由 `FundingScheduleResolver` 官方证据才能产生 `CONFIRMED`；`FundingRateRecord` 严格拒绝 `1d`/`8h`、`1m`/`1h`、`4h`/`8h` 等矛盾组合 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-01`, `02` |
| **P0-03** | 新增 `compute_funding_economic_event_id(exchange, market_type, symbol, settlement_time, economic_event_kind)`（独立于 `timeframe`、周期证据与来源可信度） | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-07` |
| **P0-04** | `FundingCashflowCalculator.apply_or_adjust()` 基于整型 `funding_revision_num` 保护修订顺序：同版本同内容 `delta=0`、同版本异值抛 `DataConflictError`、更早旧修订不回退权威费用（`v1→v2→v1` 保持 `-2.5`，`v10` 优于 `v2`） | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-09`, `10` |
| **P0-05** | 拒绝 naive `datetime`、持仓 `symbol`/`market_type`/`exchange` 错配、未来持仓（`FUTURE_POSITION`）、缺价格来源/适用时间、非法入账时间序（`INVALID_TIMING`）；`calculate_series()` 无持仓证据默认 `MISSING_POSITION_EVIDENCE`（显式 `opening_position_flat=True` 才允许 0）；支持 `POST_HOC_RECONSTRUCTION` 标记 | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-11`, `12`, `13` |
| **P1-01** | 新增 `MarkPriceRecord`/`IndexPriceRecord`/`OpenInterestMarketRecord` 完整契约与 `snapshot` 周期白名单；`resample_oi_state()` 拒绝跨交易所/市场/标的/单位/周期及 `strict_pit=True` 下的 `UNVERIFIED`/`ESTIMATED` | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-17` |
| **P1-02** | `FundingHistoryPaginator` 达到 `max_pages` 未达 `end_time` 明确返回 `MAX_PAGES_REACHED` 与 `next_cursor`；重复时间戳额外校验 `mark_price`/`settlement_price` | `IMPLEMENTED` / `MOCK_VERIFIED` | `DERIV-R1-14` |
| **P1-03** | 旧测试调整说明：`test_phase2_2_final_review.py` 与 `test_phase2_2_review_fixes.py` 共 4 处旧调用此前依赖已被移除的隐式 `CONFIRMED` 缺陷，已调整为传入显式 `FundingScheduleResolver` 证据，原业务断言 100% 保留 | `PASS` | 全量 `179 passed` |

## 二、明确区分状态与未覆盖/延期事项
- **PASS**：本地全量单元与 SQLite 测试 **`179 passed, 0 failed, 0 skipped`（`24.91s`，`104 warnings`，覆盖率 `TOTAL 5499 533 90%`）**。
- **FAIL / SKIPPED**：`0` / `0`（PG16 由 GitHub Actions CI 执行）。
- **LIVE_PROBE_NOT_RUN**：Binance 衍生品公开端点低频实网探测（CI 全部使用离线 Mock HTTP）。
- **LIMITED_HISTORY**：`/futures/data/openInterestHist` 受交易所保留期限制。
- **NOT_IMPLEMENTED / 后续深化**：`336faa5` 旧版 Funding 签名在线迁移脚本与 `DerivativesBackfillService` 独立子进程中断恢复 Fixture 留待 PHASE 2.5 最终验收或后续归档前补齐。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.5 第二次独立增量源码 Review 复核。
