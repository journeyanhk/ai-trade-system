# PHASE 2.5 — PERPETUAL MARKET DATA AND FUNDING COST FOUNDATIONS

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **PHASE 2.4 验收基线**：`336faa5c79a321e0523d8d37983f039e05bab998`（CI Run `51757251514`）
- **状态**：已完成核心开发与 `DERIV-01`~`36` 离线回归，待独立源码 Review

## 一、模块与生产文件清单
- `data/derivatives/__init__.py`
- `data/derivatives/funding.py`：`FundingIntervalEvidence`、`FundingScheduleRecord`、`FundingScheduleResolver`（历史 `8h→4h→1h` 按生效区间解析，相邻推断最高仅得 `ESTIMATED`，绝不默认 `8h`）
- `data/derivatives/contracts.py`：`MarkPriceSnapshotRecord`、`IndexPriceSnapshotRecord`、`PremiumIndexRecord`、`PriceReferenceBarRecord`、`OpenInterestRecord`、`compute_spread_metrics()`、`compute_mark_index_basis()`
- `data/derivatives/oi.py`：`OIGapStatus`、`resample_oi_state()`（状态快照重采样，严禁求和与未来回填）
- `data/derivatives/cashflow.py`：`FundingCostEligibility`、`FundingSettlementEvent`、`FundingPositionSnapshot`、`FundingCostResult`、`FundingCashflowCalculator`（线性 USDT 永续纯 `Decimal` 计算，去重与修订差额重算）
- `data/derivatives/pagination.py`：`FundingHistoryPaginator`（真实结算事件游标，空页不误报覆盖完整，防无进展与错误 symbol）
- `data/contracts.py`：**关闭 `R3-P1-02`**——移除 `timeframe` 隐式推导 `CONFIRMED` 逻辑，扩展 `compute_business_signature("funding_rate", ...)` 纳入 `next_funding_time`、`funding_interval_hours`、`funding_interval_status`、`timeframe`

## 二、官方公开接口与能力边界
- **Binance USDT-M 公开端点**（仅公开无密钥接口；本阶段 CI 全部使用 Mock/离线 Fixture，实盘小范围网络探测标记 `NOT RUN`）：
  - `GET /fapi/v1/fundingRate`（`SETTLED` 历史，无首次发布时间证据时保持 `UNVERIFIED_FINAL_ONLY`）
  - `GET /fapi/v1/premiumIndex`（`INDICATIVE` 当前指示性费率，缺 `nextFundingTime` 保持 `None`）
  - `GET /fapi/v1/fundingInfo`（官方周期调整记录，未返回标的不得默认推定为 `8h`）
  - `GET /fapi/v1/openInterest` / `GET /futures/data/openInterestHist`（单位严格区分 `BASE`/`CONTRACTS`/`QUOTE`，历史保留期限有限）
  - `GET /fapi/v1/markPriceKlines` / `indexPriceKlines` / `premiumIndexKlines`（参考价序列，不伪造交易成交量）

## 三、确定性资金费用公式与验证
- `notional = abs(signed_quantity) * settlement_reference_price`
- `funding_cashflow = -signed_quantity * settlement_reference_price * settled_funding_rate`（正数=收入，负数=支出；不重复乘杠杆或周期小时数）
- 仅 `SETTLED` 且 `LINEAR_USDT_PERP` 且具备非未来正数参考价才返回 `COMPUTABLE`；`INDICATIVE`/`PREDICTED`、缺价格、未来价格、模糊边界分别返回 `NOT_SETTLED_RATE`/`MISSING_REFERENCE_PRICE`/`FUTURE_REFERENCE_PRICE`/`AMBIGUOUS`。

## 四、测试状态严格分类
- **PASS**：本地全量单元与 SQLite 测试 **`172 passed, 0 failed, 0 skipped`（`24.71s`，`96 warnings`，覆盖率 `TOTAL 5281 513 90%`）**；`DERIV-01`~`36` 核心场景全部通过。
- **FAIL / SKIPPED**：`0` / `0`（PG16 由 GitHub Actions CI 零跳过执行）。
- **NOT RUN**：真实 Binance 衍生品公开端点低频实网探测（仅在合规受控环境按需执行）；`100k`/`1M` 根规模压测；多年历史全量下载。
- **NOT INDEPENDENTLY VERIFIED**：待 PHASE 2.5 R5 独立增量源码 Review 复核。

## 五、R5 正式受控费用入口边界（`FINAL-P0-03-B`）
- **正式受控入口**：`FundingCashflowCalculator.apply_verified_settlement(funding_record=..., mark_price_record=..., position=..., calculation_mode=...)`。
  - 复用 `validate_market_row()` 对 `funding_rate`（`SETTLED`）与 `mark_price`（`is_final=True`）做完整契约与内容哈希/修订身份重算核验；仅允许剥离明确 PIT 查询元数据白名单 `{"query_mode", "dataset_version_id"}`，严禁删改 `revision_id`/`content_hash` 掩盖篡改。
  - 保留 Mark `availability_basis` 资格检查（`OBSERVED_SETTLEMENT` 严格拒绝 `UNVERIFIED_FINAL_ONLY`）。
  - 必须绑定真实 `mark_price_record`（严禁 `mark_price_record=None` 仅凭裸价格参数计算）；`apply_or_adjust()` 同时禁止缺少价格修订证据的结果覆盖已绑定可信价格修订的权威状态。
  - **R6 价格事件可比较性**：`apply_verified_settlement()` 强制要求 Mark `timeframe="snapshot"` 且 `mark.event_time == funding.event_time`；`SettlementPriceEvidence` 与 `FundingCostResult` 携带 `price_event_key`，`apply_or_adjust()` 在进入 `cross_chain` 及全部 Funding 版本顺序比较之前的公共路径统一拦截缺失或不一致的 `price_event_key`（避免 `07:59 v2` 或不同来源 `UNVERIFIED_FINAL_ONLY` 在 Funding 升级时覆盖 `08:00 OBSERVED_LIVE v1`）。
- **离线纯计算 / Fixture 入口**：保留既有 `calculate_single()` 与 `apply_or_adjust()`，与正式受控入口明确区分。
