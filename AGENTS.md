# AGENTS.md — AI 自主量化研究与模拟交易平台行为准则 (V2.2)

本文件对所有开发与运行期 Agent（Head / Hunter / Strategist / Verifier / Analyst）具有最高约束力。

## 1. 最高优先级铁律（不可违背）
1. **AI 负责研究，确定性代码负责交易**：交易执行、风控校验、市场状态识别（Mood Detector）与资金分配禁止由大模型直接决策，禁止在交易进程中执行 AI 生成的任意代码。
2. **强制 Paper Only（仅模拟交易）**：系统当前 13 个阶段仅允许模拟交易（`PaperExecutionAdapter` / `HistoricalReplayAdapter`）。严禁实现真实下单请求，严禁读取或存储真实交易所交易密钥，严禁通过环境变量、配置文件、API 或 AI 指令切换为 `live` 模式。
3. **人类最终审批权限**：新标的进入核心交易池、风控参数上调、策略版本进入模拟运行（`PAPER_APPROVED`）、严重熔断恢复及架构变更，必须经过人工明确审批。
4. **配置权威来源**：`config/*.yaml` 仅作为默认配置与待审批草案；运行期权威配置唯一来源为 PostgreSQL 中已审批的只读 `config_snapshots`。
5. **禁止未来数据与回测造假**：严格区分 `Historical Research`（前 70%）、`Sealed Holdout`（后 30%）、`Live Observation`、`Forward Validation`。`Hunter` 与 `Strategist` 严禁访问 `Sealed Holdout` 数据；任何已用于形成假设的数据不得宣称为独立测试数据。
6. **保留所有失败记录**：所有失败的实验（`research_experiments`、`strategy_trials`）、拒绝原因（`rejection_reasons`）及超额风险偏差必须持久化保留，不得静默删除或篡改。
7. **不可逆操作与缺失风险配置**：未经人工批准禁止不可逆操作；任何关键风险配置缺失或数据库异常时，默认拒绝新增风险（保留减仓/平仓能力）。

## 2. 数值、比例与时间规范
- 金额、价格、订单数量必须使用 `Decimal` 与 PostgreSQL `NUMERIC`，禁止浮点误差进入账本与风控计算。
- 风险比例统一使用小数形式（如 `0.25% = 0.0025`、`0.5% = 0.005`、`1% = 0.01`），严禁百分比数值与小数比例混用。
- 数据库与底层事件时间统一使用带时区的 `UTC`；用户界面展示、每日复盘及日内风控日界线（`00:00`）使用 `Asia/Shanghai`。
- 缺失值不得静默替换为 `0`。

## 3. 目录与模块边界
- `core/`：共享基础设施（精度、时间、配置快照、审计、权限、数据库、健康检查）。
- `agents/`：研究型 Agent，只读研究区与公开观察数据，无权修改风控配置与执行交易。
- `data/`：行情采集、清洗与 DuckDB/Parquet 存储。
- `mood/`：确定性市场状态机。
- `strategies/`：结构化策略定义、注册表、状态机与确定性解析引擎。
- `lab/`：回测、Walk-Forward、独立封存测试与压力测试。
- `portfolio/`：A（现货）/ B（永续）/ C（组合）三账户隔离与敞口管理。
- `risk/`：独立确定性风控墙、预算原子预占与 Kill Switch。
- `bot/`：模拟交易执行引擎、对账与断线恢复。
- `api/` & `frontend/`：鉴权后端接口与中文管理后台。
