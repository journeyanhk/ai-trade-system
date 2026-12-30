# PHASE 2.2 — INDEPENDENT REVIEW PATCH 修复报告

- **仓库**：`https://github.com/journeyanhk/ai-trade-system`
- **分支**：`feature/phase2-data-center`
- **审查基线**：`6b52c6c7ec500a5c7ffaac5f93a02ea3a2dabd04`
- **最新修复提交序列**：`34c7a8a` -> `890c98e` -> `8410859` -> `58b644b`

## 一、P0 / P1 修复清单与实现摘要

| 编号 | 修复内容 | 涉及文件 | 对应测试 |
| :--- | :--- | :--- | :--- |
| **P0-01** | 移除 `rx_time - close_time > 2m` 启发式可信判定；绝不伪造 `source_publish_time` 或过去 `received_time`；新增 `ESTIMATED_CONSERVATIVE_MODEL`；`UNVERIFIED_FINAL_ONLY` 排除出严格 PIT 与 `query_latest` | `data/contracts.py`, `data/storage/duckdb_store.py`, `data/collectors/binance.py` | `EX-01`, `EX-02` |
| **P0-02** | 新增 `MarketIngestionService`，隔离未完成 K 线监控缓存与正式已完成版本；相同业务内容跨分钟重复采集幂等跳过并保留首次 `received_time`；真实修订自动分配 `v2`/`v3`；`content_hash` 排除请求观察元数据；保留 `DataConflictError` | `data/collectors/ingestion.py`, `data/contracts.py` | `EX-03`, `EX-04`, `EX-05`, `EX-06` |
| **P0-03** | K 线收盘严格确认：记录 `request_start_time` / `request_end_time`；请求跨越收盘边界（`req_start < close_time`）禁止标为 `is_final=True`；新增 `check_server_time` 时钟偏差检查；校验 Binance 原始 `closeTime` 边界一致性 | `data/collectors/binance.py` | `EX-07`, `EX-08`, `EX-09` |
| **P0-04** | 分离 `fetch_funding_rate_history`（仅 `SETTLED`，严格区间过滤）与 `fetch_current_funding_snapshot`（`INDICATIVE`，基于 `/fapi/v1/premiumIndex` `lastFundingRate`）；取消硬编码 `8h` 结算周期与编造 `next_funding_time`；支持同目标多次 `INDICATIVE` 观察独立版本化 | `data/collectors/binance.py`, `data/contracts.py` | `EX-10`, `EX-11`, `EX-12` |
| **P1-01** | 完成 `TD-P2-01` 正式运行路径接线：`PlatformDataService.initialize_from_runtime` 从数据库 `ACTIVE` 配置加载正式池并注册/冻结资源区，正常重启不读本地 YAML，`RECOVERY_REQUIRED` 等异常状态直接拒绝 | `data/service.py`, `data/collectors/base.py` | `EX-18` |
| **P1-02** | 严格校验 `exchangeInfo` 交易规则：缺失规则标为 `INCOMPLETE` 与 `missing_fields`（`strict=True` 抛 `DataContractError`），禁止静默填充 `0.00000001`/`0`；验证 `PERPETUAL` 与 `quoteAsset=USDT` | `data/collectors/binance.py` | `EX-13` |
| **P1-03** | HTTP 418 设置非阻塞 `cooldown_until`；HTTP 429 安全解析 `Retry-After`；5xx/超时有限重试；非法 JSON 与业务错误对象显式抛 `ExchangeAdapterError`；代理凭据脱敏为 `***:***` | `data/collectors/binance.py` | `EX-14`, `EX-15` |
| **P1-04** | 校验请求起止时间与 UTC 时区、大小写敏感周期（拒绝 `"1M"`）、返回 `symbol` 一致性及 K 线结构非空检查 | `data/collectors/binance.py`, `data/contracts.py` | `EX-16`, `EX-17` |

## 二、真实公开接口探测证据 (`scripts/probe_binance_public.py`)

在本地代理 (`127.0.0.1:7897`) 环境下实际探测 Binance 公开接口（不含任何密钥与下单请求）：
- `/api/v3/klines` (Spot BTCUSDT 1h): `SUCCESS`, `contract_valid=true`, 已收盘 `is_final=true` (`UNVERIFIED_FINAL_ONLY`), 未收盘 `is_final=false` (`OBSERVED_LIVE`)
- `/fapi/v1/klines` (Perp BTCUSDT 1h): `SUCCESS`, `contract_valid=true`
- `/api/v3/ticker/bookTicker` (Spot BTCUSDT): `SUCCESS`, `contract_valid=true`, `OBSERVED_LIVE`
- `/fapi/v1/ticker/bookTicker` (Perp BTCUSDT): `SUCCESS`, `contract_valid=true`, `OBSERVED_LIVE`
- `/fapi/v1/fundingRate` (Perp BTCUSDT 8h): `SUCCESS`, `contract_valid=true`, `SETTLED`, `UNVERIFIED_FINAL_ONLY`
- `/fapi/v1/premiumIndex` (Perp BTCUSDT 8h): `SUCCESS`, `contract_valid=true`, `INDICATIVE`, `OBSERVED_LIVE`
- `/api/v3/exchangeInfo` & `/fapi/v1/exchangeInfo` (BTCUSDT): `SUCCESS`, `contract_valid=true`, `ELIGIBLE`

## 三、明确延期事项
- **多任务共享请求权重控制器**：留待 PHASE 2.3 批量历史下载前实现。
- **`TD-P2-02`**：正式封存数据（`Sealed Holdout`）隔离与冻结数据集快照留待 PHASE 2.7 前完成。
## 四、FINAL REVIEW PATCH (二次独立审查最终整改)

- **二次审查基线**：`d07945cc20ec8349bbddd30dfc1237c8745f7d5a`
- **修复提交序列**：`d49d93f` (`R2-P0-01`) -> `62a1519` (`R2-P0-02`, `R2-P0-03`, `R2-P1-03`) -> `4e9df2c` (`R2-P1-01`, `R2-P1-02`, `R2-EX-01`~`R2-EX-15`)

| 编号 | 整改内容 | Commit | 对应测试 |
| :--- | :--- | :--- | :--- |
| **R2-P0-01** | 基于当前最新有效状态处理 `A → B → A` 真实修订；`quote_volume`/`trade_count` 纳入 OHLCV 签名；保留同版本更早 `received_time` 证据；反序异值导入抛 `DataConflictError`；`UNVERIFIED_FINAL_ONLY` 不阻止后续可信观察进入 `OBSERVED_AS_OF` | `d49d93f` | `R2-EX-01` ~ `R2-EX-06` |
| **R2-P0-02** | `live` 模式默认开启交易所参考时钟缓存 (`clock_ttl_seconds=60s`)；结合 `offset`、`RTT` 与 `close_safety_window_seconds=2.0` 判定边界收盘；同步失败/过期/时钟超限保守保持 `is_final=False` | `62a1519` | `R2-EX-07`, `R2-EX-08` |
| **R2-P0-03** | 删除未经确认的 `"8h"` 默认回退；区分 `CONFIRMED`/`ESTIMATED`/`UNKNOWN`；单条或周期变更/缺口标为 `unknown`；`initialize_trusted_data_store` 注册 `1h`/`4h`/`8h` Funding | `62a1519` | `R2-EX-09`, `R2-EX-10`, `R2-EX-11` |
| **R2-P1-01** | `OBSERVED_AS_OF` 仅限 `OBSERVED_LIVE`、`MARKET_AS_OF` 仅限 `EXCHANGE_HISTORY_RECONSTRUCTED`、`EXPLORATORY_ESTIMATED` 明确抛 `NotImplementedError`、`query_latest` 采用白名单 | `4e9df2c` | `R2-EX-12` |
| **R2-P1-02** | 移除 `initialize_from_runtime` 默认 `SYSTEM_CORE`；新增 `ReadOnlyResearchDataView`；`get_unfinalized_snapshot` 强制角色检查并返回 `deepcopy`；写入前校验目标分区一致 | `4e9df2c`, `d49d93f` | `R2-EX-13` |
| **R2-P1-03** | `exchangeInfo` 校验 `TRADING` 状态、`is_finite()` 有限 Decimal 与缺失 `symbol` (`MISSING`/`strict` 拒绝)；超长 `Retry-After` 非阻塞进冷却；探测脚本分离 `expected_result_valid` 且空响应返回非零码 | `62a1519` | `R2-EX-14`, `R2-EX-15` |

- **`TD-P2-03`**：大规模历史指纹增量读取与同分区并发写入优化留待 PHASE 2.3。

## 五、FINAL PIT REPLAY PATCH (R3-P0-01 最终小范围修复) — 已验收

- **验收结论**：**APPROVED WITH NON-BLOCKING COMMENTS**（GitHub Actions Run `51709571812`，最终基线 `2d7790c4fed222d4db5586fb4656872cc17fd33b`）
- **审查基线**：`c2ca62a9f0eed63de1d3c2e8fac46507b240eed2`
- **复现测试提交**：`1d97874`（修复前运行 `R3-EX-01`~`06`：**5 failed, 1 passed**）
- **修复提交**：`bbb961c`（修复后运行 `R3-EX-01`~`06`：**6 passed**；全量 pytest：**110 passed, 0 failed, 92% coverage**）
- **核心修复 (`data/collectors/ingestion.py`)**：
  1. 按 `(id_key, availability_basis)` 独立追踪各自来源的历史修订时间边界，并共享 `global_max` 递增分配 `data_version_num`，确保 `ESTIMATED`/`UNVERIFIED`/`OBSERVED_LIVE`/`EXCHANGE_HISTORY_RECONSTRUCTED` 之间不因相同 OHLCV 互相吞掉证据。
  2. `A1 → B → A2` 后重放 `A1` 或从 Parquet 重新加载后完整重放批次时，精确匹配历史状态区间 `[rx_i, rx_{i+1})` 并幂等返回原版本 (`v1`/`v2`/`v3`)，绝不将 `v3` 的 `received_time` 提前到 `01:00:05`。
  3. 补入时间落入 `B` 状态区间但业务内容为 `A` 的无法确定归属记录，明确抛出 `DataConflictError`。
  4. 同接收时间出现不同业务内容，在批次预检查与历史比对阶段均确定性抛出 `DataConflictError`（输入顺序无关）。
  5. 保留单一版本更早可信观察证据（`R3-EX-04`）正常追加能力。

