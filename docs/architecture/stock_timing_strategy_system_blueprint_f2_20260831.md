# AIstock 个股择时策略系统独立架构蓝图 F2 v1.0

> 日期：2026-08-31
> 交付类型：docs-fast-new，按 F2 架构设计校验
> 当前状态：DESIGN_READY_IMPLEMENTATION_NOT_STARTED
> 本轮变更：仅新增本蓝图文档
> 生产影响：API/UI/数据库/模型/任务调度/交易运行时均为 noop
> 设计对象：已有持仓、关注股票和显式股票列表的买入、持有、减仓与退出时机建议

## 1. Background / 背景与当前事实

### 1.1 问题定义

AIstock 当前 QE 主链主要解决横截面选股：在同一决策日对股票打分、排序、构建 TopK 或 score-weighted 目标组合。它能回答“选哪些股票”，但不能独立、完整地回答以下问题：

1. 对用户已持有、已关注或显式指定的股票，现在是否适合买入；
2. 如果适合买入，哪个盘中窗口更合理；
3. 已持仓股票应继续持有、分批减仓还是退出；
4. 在 A 股 T+1、停牌、涨跌停和真实交易成本约束下，建议是否可执行；
5. 建议所依据的数据截止时间、模型、市场状态和风险是否可追溯。

择时是“给定股票后的纵向决策”，与选股的横截面排序是两个不同业务问题。择时系统必须能够在荐股模块尚未成熟时独立运行，并允许未来把 Selection/Advisory 结果作为可选股票池来源。

### 1.2 已有可复用事实

| 领域 | 当前可复用事实 | 本蓝图结论 |
|---|---|---|
| QE 不可变数据 | backend/services/quantevolver/qe_dataset_contract.py 冻结了正式数据集身份与窗口；当前默认合同覆盖 2018-08-01 至 2026-06-30 | 只读消费 release manifest 和冻结文件，不修改 QE ExperimentConfig、数据集或实验结果 |
| 月度数据集 | configs/datasets/qe_backtest_monthly_v1.yaml 包含 daily bin、minute bin、factor H5/static、domestic index context；分钟起点为 2024-01-02 | 两年以上分钟数据足以启动第一阶段研究；更早回补用于扩大市场状态覆盖，不是架构启动前提 |
| 股票行情字段 | backend/services/dataset_release/stock_schema.py 固定日线和 1 分钟线同一组 12 字段，含 OHLCV、amount、factor、prev_close、涨跌停价和涨跌停标志 | 直接复用 schema/hash；预测价格与执行价格必须区分复权和原始价口径 |
| 静态因子 | backend/services/dataset_release/static_schema.py 固定 121 列，覆盖 daily_basic、moneyflow、bak_basic、筹码、行业、两融及派生因子 | 作为日频慢变量上下文，不在盘中反复查询或重算 |
| 指数上下文 | qe_hmm_full_v1 固定 12 个国内核心指数及 000300.SH benchmark | 作为市场级上下文；不能把指数权重误当成个股股票池 |
| 本地数据库 | market schema 已有交易日、日线、分钟线、复权、涨跌停、停牌、ST、基本面、资金流、筹码、行业、两融和指数数据 | 通过只读适配器补充实时/增量/账户相关上下文，不允许核心模型散落直接 SQL |
| 全局交易日 | TradingCalendarStatusService 以 market.trading_calendar 为真相源，缺行时 fail-fast；TradeCalendarProvider 可生成带 hash 的快照 | 训练、标签、T+1、刷新计划和建议有效期统一使用该服务 |
| 涨跌停与停牌 | DailyTradingContextV2、LocalSimDailyLimitAuthorityProvider、MiniQMTDailyLimitAuthorityProvider 已区分 broker authority；QE 文件也含 limit 字段 | 择时建议使用同一权威上下文，不自行复制板块涨跌幅规则，不跨 broker 混用 authority |
| 因果分钟输入 | CausalMinuteBatch、TdxCausalMinuteProvider 和 SimulationMinuteMarketDataProvider 已约束 current-day 只读取 observed_until 前的 bar；MinuteDataSource 还固定 broker/source 强绑定 | 盘中推理只消费已完成分钟 bar；LocalSim/standalone 与 MiniQMT 必须分别使用其允许的市场源 |
| 自选与持仓 | app.watchlist_items、WatchlistRepoPG.list_items、paper_v2.positions、PaperTradingRepository.load_latest_positions 和 MiniQMT PortfolioState 可提供股票与持仓状态 | 只读生成 TimingUniverseSnapshot 和 TimingPositionSnapshot，不回写原模块 |
| HMM | fresh_hmm.py 可输出 causal bull posterior、state、duration、completeness；sector_hmm.py 使用 forward filter | HMM 是可选条件变量，不是单一信号或启动依赖 |
| HMM 当前产品状态 | HMM 总蓝图 2026-08-31 记录 HR1 为 VERIFIED_NOT_AVAILABLE，未生成 final fit、model/bundle/READY | 第一版择时模型不能声明依赖现有 HMM 产品可用；需要独立 no-HMM 基线和显式 required/optional 合同 |
| Advisory ExitGuard | rule_v1 已可用；bucket_calibrated 和 ml_exit_v1 仍明确 NotImplemented | 可作为规则基线对照，不能冒充机器学习择时能力 |
| 分钟执行算法 | V24/V25/V25.1 等解决订单拆分和执行，不解决是否买卖 | 只在未来执行适配阶段复用，不能与择时预测头合并 |

### 1.3 架构决策摘要

本蓝图采用以下稳定决策：

1. 新建独立 bounded context：Timing Lab + Timing Advice Runtime。
2. 现有 QE、Selection、Advisory、Watchlist、Paper Trading、MiniQMT 和 HMM 均通过只读或可选 adapter 接入。
3. 首期输出建议和目标暴露，不生成 OrderIntent，不提交订单。
4. 训练采用全市场 PIT panel 的共享模型，再对显式股票进行推理；不为每只关注股票单独训练小样本模型。
5. Entry 与 Continuation/Exit 使用独立任务头和标签。
6. 第一阶段以可解释规则、LightGBM/CatBoost 和成本约束策略为主；TCN/Transformer 为后续 challenger，RL 最后评估。
7. HMM 先做特征、校准和 mixture-of-experts 三类消融；模型 bundle 明确声明 required 或 disabled，不做静默 fallback。
8. 1 分钟数据作为原始时间粒度，首期默认每 5 分钟产生一次建议，保留 1 分钟事件触发能力。
9. 全部正式训练、回放和建议必须绑定数据、日历、模型、策略、价格口径和代码版本 hash。

## 2. Scope / 范围

### 2.1 本蓝图覆盖

1. 显式股票、自选股、Advisory watchlist、Paper 持仓和 MiniQMT 持仓的统一只读股票池快照。
2. 日频、分钟频、市场/行业状态、账户持仓、交易可行性和成本上下文。
3. 买入窗口、继续持有、分级减仓和退出建议。
4. 规则、监督学习、meta-label、最优停止、regime-conditioned 和后续 RL 研究路线。
5. 训练、校准、因果回放、shadow 建议和离线效果评价。
6. 独立 API、UI、worker、artifact 和可选 timing schema。
7. 与现有模块的依赖方向、复用点、禁止写入点和未来可选执行适配。
8. 分阶段实施、验证、发布、回滚和生产门禁。

### 2.2 目标用户场景

| 场景 | 输入 | 主要输出 |
|---|---|---|
| 关注但未持仓 | 股票、最大可接受风险、计划资金 | WAIT / ENTER_WINDOW_OPEN / ENTER / ENTER_WINDOW_CLOSED |
| 已持仓 | 数量、可用数量、成本、买入日、当前暴露 | HOLD / REDUCE_TO_50 / REDUCE_TO_25 / EXIT |
| Paper portfolio | portfolio_id 和冻结持仓快照 | 对每个持仓及可选候选的 advice，不改 Paper 状态 |
| MiniQMT 实盘观察 | 只读账户和行情快照 | advice-only；不发单、不撤单 |
| 研究回放 | 冻结 universe、dataset binding、model/policy binding | 可复现的 TimingReplayReceiptV1 |

## 3. Non-goals / 非目标与边界

1. 本蓝图不把择时能力加入现有 ExperimentConfig，也不改变 QE 的选股、TopK、score-weighted 或 holding 逻辑。
2. 本轮不实现代码、API、UI、DDL/DML、模型训练、worker、任务调度或运行时激活。
3. 首期不自动交易，不生成 OrderIntent，不调用下单/撤单接口。
4. 不要求荐股模块先成熟；Selection/Advisory 只作为可选 universe adapter。
5. 不把 HMM 状态当作硬买卖指令，不把当前 NOT_AVAILABLE 的 HMM 产品状态描述成 READY。
6. 不用周末推断替代缺失交易日日历，不用默认涨跌停比例替代权威日上下文。
7. 不把缺失分钟、停牌或涨跌停股票从样本中静默删除；必须保留 typed availability/tradability 状态。
8. 不用 current bar close 模拟同一 bar 成交，不用当日收盘后才可得数据生成当日盘中信号。
9. 不把泛用 Data Service 的可选 fallback、forward fill 或 factor=1 行为直接用作正式训练权威。
10. 不在只有 bar 数据时宣称具备 DeepLOB 所需的历史订单簿能力。
11. 不得把未批准的简化、子集、占位、mock-only 或 partial 实现声明为完整业务交付。
12. 研究效果不佳时记录真实结果和适用范围；本蓝图不私增“终止整个择时方向”的业务审批。

## 4. 目标与成功定义

### 4.1 产品目标

择时系统对每个股票和决策时间给出可解释、可追溯、成本后且可执行性约束下的建议。核心结果不是一个二分类概率，而是：

1. 当前状态下建议采取什么动作；
2. 建议的目标暴露是多少；
3. 建议在多长时间内有效；
4. 预期收益、下行风险和不利波动的分布；
5. 哪些数据、模型、规则和市场状态支持该建议；
6. 如果无法建议，明确是哪项权威输入不可用。

### 4.2 设计成功与模型成功分离

本蓝图可合入表示架构、合同、隔离和验证方法闭合，不表示模型已训练或策略已经盈利。后续实现的成功至少分为四层：

1. Contract Valid：schema、时间、hash、价格口径和错误语义正确；
2. Causal Replay Valid：无未来数据、成交和 A 股约束正确；
3. Research Evidence Available：相对规则基线有完整成本后证据和不确定性；
4. Shadow Runtime Available：只读盘中建议连续、可追溯且不影响现有模块。

自动交易能力是独立的第五层，必须通过单独设计和授权，不由前四层推导。

## 5. 可考虑的择时原理

### 5.1 原理组合

| 原理 | 典型信号 | 适合任务 | 局限 | 初始优先级 |
|---|---|---|---|---|
| 趋势/动量 | 多尺度收益、均线斜率、突破、相对强弱 | 入场、持有延续 | 转折期容易回撤 | P0 baseline |
| 均值回归 | VWAP 偏离、短时超买超卖、开盘缺口回补 | 盘中入场窗口、减仓后再入 | 单边行情易失效 | P0 baseline |
| 量价与流动性 | 成交量冲击、量比、amount share、振幅、波动率 | 突破确认、滑点估计 | 仅 bar 级无法观察完整盘口 | P0 baseline |
| 事件与可交易性 | 停牌、ST、涨跌停、上市天数、公司行为 | 建议约束和异常状态 | 主要是约束，不是 alpha | P0 mandatory |
| 多期限监督学习 | 5/15/30/60 分钟及 1/3/5 交易日收益分布 | 统一预测层 | 标签重叠和泄漏风险 | P1 primary |
| Meta-label | 在已有候选/规则触发后预测 act/skip | 已关注股票的入场确认 | 依赖基础事件定义 | P1 primary |
| Barrier/最优停止 | 先触达止盈或止损、退出 hazard、continuation value | 持仓退出 | 需要严格可执行价和删失处理 | P1 primary |
| HMM/regime conditioning | bull posterior、state、duration、market regime | 参数校准、专家路由 | 状态估计不等于 alpha；当前正式产品不可用 | P1 ablation |
| 动态仓位优化 | 预测收益、风险、换手和成本共同决定目标暴露 | 分批进入/减仓 | 依赖成本和约束校准 | P1 policy |
| TCN/Transformer | 原始分钟序列、多尺度时序表示 | challenger | 数据量、非平稳和解释成本高 | P2 challenger |
| Offline/Hierarchical RL | 高层目标暴露、低层动作时机 | 长序列控制 | 极易利用模拟器缺陷，离线评估难 | P3 research |

时间序列动量、成本约束动态交易以及高频深度模型已有公开研究基础，但这些文献主要证明“方法值得研究”，不能替代 A 股本地数据上的因果回放：

- Time Series Momentum 记录多资产过去收益的持续性与长期反转现象。
- Dynamic Trading with Predictable Returns and Transaction Costs 强调在预测、alpha 衰减和成本之间逐步向目标仓位移动。
- DeepLOB 证明订单簿空间结构和时序结构可联合建模，但需要历史 LOB。
- DeepScalper 和 EarnHFT 展示了盘中/层次 RL 的可能性，也说明其依赖高保真环境与长轨迹训练。

### 5.2 首选方案

第一条正式研究主线采用“预测层 + 确定性成本约束 policy”：

1. 规则基线负责可解释趋势、均值回归和可交易性；
2. 监督模型输出未来收益分位数、barrier 概率和 continuation/exit value；
3. policy compiler 将预测、当前持仓、T+1、涨跌停、停牌、成本、冷却期和最小调仓幅度组合为目标暴露；
4. 输出 advice，不直接输出订单。

该分层能分别验证“预测是否有信息”和“动作策略是否有效”，避免把收益归因混在一个端到端黑盒中。

## 6. Architecture / 整体架构

### 6.1 逻辑架构

~~~text
                 immutable / read-only inputs

 QE release manifest -----------> TimingDatasetAdapter -----------+
 local market DB ---------------> TimingDbSnapshotAdapter --------+
 TradingCalendarStatusService --> CalendarContextAdapter ---------+
 DailyTradingContextV2 ---------> TradabilityContextAdapter ------+
 broker-bound completed bars ---> LiveMinuteAdapter --------------+--> Timing Feature Kernel
 Watchlist / Paper / MiniQMT ---> UniversePositionAdapter ---------+          |
 HMM artifacts -----------------> OptionalRegimeAdapter -----------+          v
                                                                     Entry Head
                                                                     Continue/Exit Head
                                                                     Risk/Cost Heads
                                                                          |
                                                                          v
                                                               Timing Policy Compiler
                                                                          |
                                        +---------------------------------+------------------+
                                        |                                                    |
                               Timing Replay/Lab                                  Timing Advice Runtime
                                        |                                                    |
                               immutable artifacts                                append-only advice
                                                                                  Timing Monitor
                                                                                  no order path
~~~

### 6.2 独立 bounded context

计划目录：

~~~text
backend/services/timing/
  contracts.py
  errors.py
  dataset_binding.py
  feature_clock.py
  features/
  labels/
  models/
  policy/
  replay/
  artifacts/
  adapters/
    qe_release.py
    market_db.py
    calendar.py
    daily_trading_context.py
    causal_minute.py
    watchlist.py
    paper_positions.py
    miniqmt_positions.py
    hmm_regime.py
  runtime/
    advice_service.py
    scheduler.py
    repository.py

backend/routers/timing.py
backend/tests/timing/
scripts/timing_*.py
scripts/wsl/timing_*.py
frontend/src/app/timing/
frontend/tests/timing/
~~~

核心 timing 包只依赖自身 contracts 和抽象 provider。跨模块 import 只允许存在于 adapters 层；QE、Advisory、Selection、Paper、Watchlist 和 MiniQMT 现有模块不得反向 import timing。

### 6.3 两个运行面

| 运行面 | 职责 | 允许写入 | 禁止行为 |
|---|---|---|---|
| Timing Lab | 数据绑定、样本构建、训练、校准、回放、报告 | 独立 artifact root；未来可选 timing.replay_run | 不写 QE/Selection/Advisory/Paper/QMT |
| Timing Advice Runtime | 读取冻结模型和当前已完成 bar，生成 shadow advice | 独立 timing.advice_event 或文件 outbox | 不训练、不下单、不改持仓/自选生命周期 |

研究 worker 与 shadow worker 使用不同入口、队列、资源限额和 artifact namespace。任一运行面的故障不得占用或改变 QE、Advisory、Paper Trading 的 worker 状态。

## 7. 与其他模块的关联与隔离

| 模块 | 关系 | 复用入口 | Timing 写入权限 | 故障传播规则 |
|---|---|---|---|---|
| QE / QuantEvolver | 离线数据与可选候选来源 | release manifest、Qlib daily/1min、static/index artifacts、只读 selection artifact adapter | none | QE 不可用时已绑定的 Timing bundle 仍可读；新训练明确失败 |
| Dataset Release | 数据身份、schema、hash 和候选文件 | ComponentArtifactManifest、stock/static schema、PIT identity | none | manifest/hash 不符即 fail-closed |
| Selection Center | 可选股票池 | immutable candidate/snapshot projection | none | 未成熟或无结果不阻塞显式股票、自选和持仓 |
| Advisory | 可选 watchlist 状态、可选 HMM artifact、规则 baseline | read-only lifecycle projection、fresh HMM adapter、ExitGuard rule_v1 | none | 任何缺失都以 typed unavailable 表达；required bundle 不降级 |
| Watchlist | 关注股票来源 | WatchlistRepoPG.list_items 或只读 service projection | none | 分页/读取失败只影响该 universe source |
| Paper Trading v2 | 模拟持仓来源及未来可选执行 adapter | load_latest_positions/list_positions、DailyTradingContextV2 | none in shadow | Timing 不改变 run、position、cash、order、snapshot |
| MiniQMT/QMT | 实盘持仓、MINIQMT_REALTIME 行情和 broker authority | PortfolioState、MiniQMTDailyLimitAuthorityProvider、broker quote adapter | none in shadow | 未连接或 source mismatch 时明确 unavailable，不以 TDX 替代 |
| Trading Calendar | 唯一交易日语义 | TradingCalendarStatusService、TradeCalendarProvider.snapshot | none | 缺行禁止生成可执行建议 |
| Simulation Data | 历史/实时分钟和 causal carrier | HistoricalMinuteBatch、CausalMinuteBatch、TdxCausalMinuteProvider、MinuteDataSource strong binding | none | 不允许 current-day DB historical fallback 或跨 broker source pairing |
| Execution Algos | 未来把目标暴露拆成子单 | 单独适配 V24/V25/V25.1 | none before execution phase | 不得由 advice 自动触发 |
| Frontend | 独立 Timing Monitor | /timing API | none to other modules | 页面故障不影响现有页面 |

### 7.1 隔离机制

1. **代码隔离**：新 package、新 router、新 UI route、新 tests；现有核心模块不反向依赖。
2. **数据隔离**：只读 adapter 接入现有 schema；新写入使用独立 timing schema。
3. **制品隔离**：模型、样本索引、回放和收据使用独立 artifact namespace。
4. **运行隔离**：独立 worker、队列、cursor、health 和 feature flag；默认 disabled/shadow。
5. **语义隔离**：TimingAdviceV1 是建议，不是 SelectionCandidate、TargetPosition 或 OrderIntent。
6. **故障隔离**：输入缺失产生 typed unavailable/abstain，不向其他模块写失败状态。
7. **版本隔离**：所有跨模块载荷通过 adapter 转为 timing-owned DTO，禁止把外部 ORM/内部 mutable object 直接传入核心。
8. **资源隔离**：训练只读不可变文件并分区处理；盘中 runtime 只处理显式小股票集，不扫描全市场 DB。

## 8. 数据架构与基础设施复用

### 8.1 数据平面优先级

正式用途采用固定而不是动态 fallback 的数据平面：

| 用途 | 第一权威 | 可选补充 | 禁止 |
|---|---|---|---|
| 正式训练/回放 | 不可变 QE release 文件 | timing-owned immutable overlay | 运行中静默切换 DB/xtquant/Tushare |
| 历史单日诊断 | market.kline_minute_raw 等只读 DB snapshot | 已绑定 QE 文件交叉核对 | current-day historical DB |
| 当前日盘中 | 与 broker 绑定的 completed bars：standalone/local_sim 使用 TDX_REALTIME，minqmt 使用 MINIQMT_REALTIME | 对应 broker quote 的 mark/可交易性 | 用完整日文件、未来 bar 或跨 broker 行情替代 |
| 交易日 | TradingCalendarStatusService | none | weekday 推断 |
| 历史涨跌停/停牌 | QE 字段及 release sidecar | market.stk_limit/suspend_d snapshot | 默认比例或删除样本 |
| 当日 broker 可交易性 | 对应 broker 的 DailyTradingContextV2 authority | none | LocalSim/MiniQMT authority 混用 |

### 8.2 QE 导出文件复用

TimingDatasetBindingV1 绑定一个明确 release，不扫描 latest，至少包含：

1. release_id、profile、cutoff、manifest digest 和 PIT snapshot digest；
2. daily provider URI 和 minute provider URI；
3. static_factors、sector/index context 和 suspend sidecar 引用；
4. stock schema version/digest 和 static schema version/digest；
5. calendar digest、instrument digest、source contract 和价格口径；
6. 本次训练实际读取的列、日期、股票集合和分区摘要。

直接复用内容：

- daily/1min 的 12 字段；
- 121 列静态因子；
- 12 指数 market context；
- PIT universe、ST/退市、suspend、limit 和 adjustment 语义；
- dataset release 的 CAS、manifest、consumer smoke 和资源边界思想。

不得复用为隐式全局状态的内容：

- QE_DATASET_CONTRACT_ID 的默认值；
- rolling latest 路径；
- QE 实验的 mutable runtime config；
- Selection/Paper 的生产绑定。

Timing 可包装 QEFormalDatasetBinding 或 release manifest，但必须生成 timing-owned binding，避免未来 QE 默认切换无声改变既有 Timing bundle。

### 8.3 本地数据库复用

通过 TimingDbSnapshotAdapter 批量、只读、有水位地访问以下现有来源：

| 类别 | 主要表/服务 | 用途 |
|---|---|---|
| 交易日 | market.trading_calendar | 交易日序列、T+1、标签 horizon、建议 valid_until |
| 股票/上市状态 | market.stock_basic、stock_universe_pit_state、stock_universe_pit_spans | PIT membership、上市天数、退市语义 |
| 行情 | market.kline_daily_raw、market.kline_minute_raw | 历史补充、日/分钟特征和标签 |
| 复权 | market.adj_factor | qfq 特征、跨日总收益 |
| 涨跌停/停牌/ST | market.stk_limit、market.suspend_d、market.stock_st | 可交易性、barrier 和成交约束 |
| 估值/流动性 | market.daily_basic | 市值、换手、估值和容量上下文 |
| 资金流 | market.moneyflow_ts | 主力/大单流向及滚动特征 |
| 财务/筹码/两融 | market.bak_basic、market.cyq_perf、market.margin_detail | 慢变量上下文 |
| 行业 | market.sector_data、market.sw_index_classify、market.sw_index_member | 行业相对强弱和 HMM mapping |
| 指数 | market.index_daily、market.index_daily_tdx | benchmark 和市场状态 |
| 自选 | app.watchlist_items | 显式关注股票、entry/lifecycle 元数据 |
| Paper 持仓 | paper_v2.positions、daily_snapshots | 数量、可用数量、成本和持仓日 |

Formal training 不允许核心模型直接执行这些 SQL。adapter 必须：

1. 使用显式日期范围和股票集合；
2. 在一个可重复读快照或可证明水位内读取；
3. 写出 row count、min/max time、source read_at、query spec version 和 content hash；
4. 对重叠文件/DB 数据做一致性核验；
5. 将输出封装为不可变 timing overlay，再交给 feature builder。

### 8.4 全局交易日服务

训练、runtime 和 replay 统一使用 TradingCalendarStatusService / TradeCalendarProvider：

1. 交易日缺行即 DataUnavailable，不进行本地周末推断；
2. horizon 使用交易日数，不使用自然日；
3. 当日新买股票的 sell_eligible_date 由 next_trading_day 计算；
4. advice.valid_until 不得跨过未冻结的下一交易时段；
5. calendar snapshot_id 进入 request、advice 和 replay receipt。

### 8.5 涨跌停、停牌和 broker authority

1. 训练/历史 replay 优先消费 QE release 中的 up_limit_price、down_limit_price、prev_close、limit_up、limit_down 及 suspend sidecar。
2. DB overlay 使用 market.stk_limit 和 market.suspend_d；缺失或冲突保持 typed failure。
3. LocalSim runtime 使用 LocalSimDailyLimitAuthorityProvider，可在合同允许时结合 market.stk_limit 与 TDX reference derivation。
4. MiniQMT runtime 使用 MiniQMTDailyLimitAuthorityProvider 和 instrument detail；禁止读取 LocalSim authority 替代。
5. LiveMinuteAdapter 必须调用 assert_broker_market_source_match 或等价 timing-owned 校验；CausalMinuteBatch 当前只代表 TDX_REALTIME，MiniQMT completed bars 需由独立 adapter 转为 timing-owned causal DTO，不得伪装成 CausalMinuteBatch。
6. advice 同时携带 prediction action 和 executable action。预测可能看多，但涨停封单、停牌、T+1 或 broker 行情不可用可使 executable action 为 WAIT/HOLD/UNAVAILABLE。
7. 原始交易价格和涨跌停价均为 raw CNY；qfq 特征不得直接与 raw limit 比较。

### 8.6 文件与 DB 的混合水位

混合数据遵守单一明确拼接规则：

~~~text
immutable QE release: start .. release_cutoff
timing immutable overlay: next_trading_day(release_cutoff) .. overlay_cutoff
live causal bars: current_trade_date, completed bars only
~~~

如果 release 与 overlay 有重叠，只用于一致性核验，不重复进入训练。关键字段不一致时本次 binding 失败；不得按来源优先级静默覆盖。

### 8.7 分钟数据是否足够

现有 2024-01-02 起的分钟数据可以支撑：

1. 规则 baseline；
2. 5/15/30/60 分钟预测；
3. 入场/退出 meta-label；
4. LightGBM/CatBoost panel model；
5. 小型 TCN challenger；
6. 盘中 shadow advice。

局限是市场 regime 数量有限，尤其极端牛熊、制度变化和长期横盘覆盖不足。回补更早数据会提高稳定性，但必须沿用同一日历、PIT、复权、涨跌停和停牌合同。建议优先补到 2018-08-01，与 daily/static 起点对齐；若资源有限，先完成 2020 年后的连续高质量分钟数据。

全市场 1 分钟数据可能达到数亿行，训练不得一次性转成单个 DataFrame。采用按 trade month / symbol hash 分区、列式读取、特征缓存、5 分钟决策采样和 event sampling。

## 9. 因果时间与价格口径

### 9.1 时间可用性

| 信息 | 盘中 T 时刻允许使用的最新值 |
|---|---|
| 日线 OHLC/日因子 | T-1 已收盘并完成入库的数据 |
| 日频 HMM | decision_as_of_trade_date 不晚于 T-1；若使用 T 日状态，只能用于 T 收盘后的下一交易日 |
| 分钟 bar | bar_end_time 小于等于 completed_bar_watermark |
| 当日 realtime quote | 仅作为 mark/可交易性，并携带 capture timestamp |
| 财务/公告 | availability_ts 小于等于 decision_at |
| 持仓 | position_snapshot.captured_at 小于等于 decision_at |
| 交易日/涨跌停 | 与 T 绑定的冻结权威快照 |

### 9.2 决策与成交

1. bar t 收盘后产生信号，最早成交价是 t+1 可执行 bar 或带显式 latency 的 quote。
2. 不允许用 bar t close 同时作为特征终点和成交价。
3. 对午休、开盘、收盘和停牌使用交易 session，而非连续 24 小时时间。
4. 1 分钟原始输入首期每 5 分钟决策一次；突发涨跌停/停牌可触发事件重评估。
5. 所有 advice 都包含 decision_at、data_asof、completed_bar_watermark、valid_until。

### 9.3 双价格口径

| 用途 | 价格口径 |
|---|---|
| 收益/趋势/跨日特征 | qfq 或明确 total-return basis |
| 当日微观结构 | raw CNY |
| 涨跌停比较 | raw CNY |
| 模拟成交和成本 | raw CNY |
| 模型输出收益 | dimensionless return |
| 用户展示目标价 | raw CNY，并附 basis |

factor 和 corporate action identity 进入样本与 bundle；禁止 factor 缺失时默认 1.0 后继续正式训练。

## 10. 特征与标签设计

### 10.1 特征组

1. **分钟路径**：多尺度收益、realized volatility、high-low range、VWAP deviation、成交量/amount 冲击、分钟位置、开盘缺口、日内高低点距离。
2. **日频上下文**：1/5/10/20/60 日趋势、ATR、波动率、换手、估值、资金流、筹码、两融、行业相对强弱。
3. **市场上下文**：12 指数收益/波动、宽度、涨停比例、benchmark regime。
4. **可选 HMM**：hmm_bull_posterior、hmm_state、hmm_state_duration、hmm_observation_completeness。
5. **持仓上下文**：flat/holding、数量、available_quantity、成本、持有交易日、未实现收益、high_since_entry、当前暴露。
6. **可交易性**：停牌、ST、上下限价、距上下限、T+1 eligible、board lot、broker authority。
7. **时间上下文**：session、minute-of-day、距收盘时间、周内位置、月末效应。

### 10.2 标签

预测层标签：

- 5/15/30/60 分钟未来收益分位数；
- 1/3/5 交易日 benchmark excess return；
- MFE/MAE；
- 上行 barrier 先于下行 barrier 的概率；
- continuation value；
- deterioration/exit hazard。

Policy 层结果：

- next-executable-bar 成交后的成本后收益；
- fill/unfilled/blocked typed outcome；
- T+1 延迟退出损失；
- 相对固定开盘、VWAP、rule_v1 ExitGuard 的 improvement/regret。

标签窗口重叠时使用 sample weight、purge 和 embargo；同一交易日的所有股票必须进入同一 fold。

## 11. 模型与策略架构

### 11.1 共享模型而非逐股票小模型

主模型在全 A 股 PIT panel 上训练，通过 symbol/industry/liquidity/time context 学习可迁移规律。单股票仅允许在样本量满足合同后做轻量 calibration，不允许独立深网或随意调参。

### 11.2 多头结构

~~~text
daily/market context encoder ----+
minute sequence encoder ---------+--> shared representation
position/tradability encoder ----+          |
                                           +--> entry return/barrier head
                                           +--> continuation/exit head
                                           +--> downside/MAE head
                                           +--> fill/cost head
~~~

Entry Head 只处理 flat 状态；Continuation/Exit Head 只处理 holding 状态。两者可共享 encoder，但标签、calibration 和动作空间分离。

### 11.3 初始模型序列

1. RuleTimingBaselineV1：趋势、均值回归、volume/volatility 和交易约束。
2. TimingGBDTMultiHeadV1：LightGBM 或 CatBoost，使用工程化多尺度特征。
3. TimingTCNMultiHeadV1：小型 causal TCN 读取最近 30/60/120 分钟。
4. TimingTransformerChallengerV1：只有在 TCN/GBDT 基线闭合后作为比较。
5. TimingOfflineRLChallengerV1：仅使用冻结环境、behavior coverage 和 doubly robust/off-policy 证据，不作为首期生产模型。

### 11.4 HMM 输入策略

HMM 可以作为输入，但采用四组严格可比消融：

1. no_hmm：完全不使用 HMM；
2. hmm_features：将 posterior/state/duration/completeness 作为普通特征；
3. hmm_calibration：主模型不变，按 HMM 状态校准阈值与置信度；
4. hmm_moe：HMM posterior 作为 soft gating，不用 hard state 直接买卖。

每个 TimingModelBundleV1 明确 regime_dependency：

- disabled：设计上不使用 HMM；
- required：缺失/过期立即 UNAVAILABLE；
- optional_feature_with_missingness_trained：训练时已显式建模 missingness，runtime 保留 unavailable reason。

禁止 required bundle 缺 HMM 时切换到 no_hmm bundle。不同 bundle 的切换属于显式模型选择和新 advice identity。

### 11.5 Policy Compiler

Policy 输入：

~~~text
forecast distributions
+ calibrated confidence
+ current position and available quantity
+ transaction cost and liquidity
+ T+1 / suspend / limit context
+ cooldown / hysteresis
+ user risk profile
~~~

输出 target_exposure，初始离散档位为 0%、25%、50%、100%。动作由当前暴露和目标暴露确定：

- flat：WAIT、ENTER_WINDOW_OPEN、ENTER、ENTER_WINDOW_CLOSED；
- holding：HOLD、REDUCE_TO_50、REDUCE_TO_25、EXIT；
- 输入不可用：UNAVAILABLE；
- 暂不可交易：WAIT_TRADABILITY / HOLD_TRADABILITY。

hysteresis、minimum_change、cooldown 和 valid_until 用于避免分钟级抖动；这些参数进入 policy hash。REDUCE_TO_50/REDUCE_TO_25 表示目标暴露降至 50%/25%，不是在当前暴露上减去 50%/25%；target_exposure 是动作数值的唯一权威。

## 12. 回放、训练与评价

### 12.1 数据切分

1. anchored/rolling walk-forward；
2. 按交易日整体切分，禁止随机 row split；
3. purge 长度至少覆盖最大标签 horizon；
4. embargo 处理相邻窗口重叠；
5. 最终 untouched period 与开发期分离；
6. 结果按年份、行业、流动性、HMM 状态、波动状态和时间段分层。

### 12.2 Bar 级成交模型

只有分钟 OHLCV 时采用保守 bar replay：

1. 信号后下一可执行 bar；
2. 明确 latency、slippage、佣金、过户费和印花税版本；
3. 买入价触及/锁死涨停或卖出价触及/锁死跌停时按保守 unfilled 规则；
4. 停牌无成交；
5. 买入数量当日 available_quantity=0，下一交易日才可卖；
6. 容量由 bar volume/amount participation cap 限制；
7. 对 bar 内路径不可识别问题执行 conservative/base/optimistic 三种 sensitivity，但正式结论使用预注册主情景；
8. 有历史 L1/L2 订单簿前，不声称盘口级成交精度。

### 12.3 评价指标

预测指标：

- AUC/PR-AUC、Brier、ECE、分位数 coverage/pinball loss；
- benchmark excess IC/RankIC；
- barrier hit calibration；
- 按 horizon 和状态的稳定性。

策略指标：

- 成本后收益、Sharpe、最大回撤、Calmar；
- 胜率、盈亏比、tail loss、turnover；
- fill rate、blocked rate、abstention rate；
- entry price improvement、exit regret、time-to-entry；
- 相对 RuleTimingBaselineV1、固定开盘、VWAP 和 ExitGuard rule_v1 的增量；
- 持仓与关注股票子群的一致性。

性能证据必须同时报告 effect size、区间和样本支持度；不只报告单点收益或分类准确率。

### 12.4 资源策略

1. 按 month/symbol bucket 分区；
2. 读取所需列，不全表 materialize；
3. 先 5 分钟 decision grid，再评估 1 分钟；
4. 训练缓存绑定 dataset/feature hash；
5. CPU baseline 后再启用 GPU sequence model；
6. worker 使用独立资源 budget，超过预算产生 typed resource failure；
7. 不在 backend 请求线程训练。

## 13. Contracts / 核心契约

### 13.1 TimingUniverseSnapshotV1

必填字段：

~~~text
snapshot_id
source_kind: explicit / watchlist / advisory / paper / miniqmt / selection
source_identity
captured_at
decision_trade_date
symbols: sorted unique A-share codes
symbol_metadata
payload_sha256
~~~

同一 request 可组合多个来源，但必须保留 source lineage 和去重结果；不得隐式把 Selection 结果设为必需。

### 13.2 TimingDatasetBindingV1

必填字段：

~~~text
binding_id
release_id
release_cutoff
manifest_sha256
pit_snapshot_sha256
stock_schema_version / digest
static_schema_version / digest
calendar_sha256
daily_provider_ref
minute_provider_ref
static_factor_ref
index_context_ref
suspend_ref
overlay_refs
feature_availability_policy_version
price_basis_contract_version
~~~

### 13.3 TimingPositionSnapshotV1

必填字段：

~~~text
position_snapshot_id
account_source
portfolio_or_account_id
captured_at
symbol
quantity
available_quantity
avg_cost_raw_cny
entry_trade_date
current_exposure
t1_sell_eligible
payload_sha256
~~~

flat 请求也必须显式携带 quantity=0，而不是用缺失持仓表示。

### 13.4 TimingModelBundleV1

必填字段：

~~~text
bundle_id / manifest_sha256
code_commit
dataset_binding_id
feature_schema_sha256
label_contract_sha256
split_contract_sha256
model_family / model_files
calibration_files
regime_dependency
policy_contract_sha256
cost_model_sha256
supported_actions
supported_decision_grid
training_receipt_ref
replay_receipt_ref
runtime_status
~~~

runtime_status 至少区分 RESEARCH_ONLY、SHADOW_READY、NOT_AVAILABLE、RETIRED；状态不能由文件存在性推断。

### 13.5 TimingAdviceV1

示例：

~~~json
{
  "schema_version": "timing_advice_v1",
  "advice_id": "ta_...",
  "request_id": "tr_...",
  "symbol": "600000.SH",
  "position_state": "HOLDING",
  "decision_at": "2026-08-31T10:35:05+08:00",
  "data_asof": "2026-08-31T10:35:00+08:00",
  "completed_bar_watermark": "2026-08-31T10:35:00+08:00",
  "market_data_source": "MINIQMT_REALTIME",
  "valid_until": "2026-08-31T10:40:00+08:00",
  "prediction_action": "REDUCE_TO_50",
  "executable_action": "HOLD_TRADABILITY",
  "target_exposure": 0.50,
  "confidence": 0.68,
  "expected_return_quantiles": {"p10": -0.008, "p50": 0.001, "p90": 0.011},
  "adverse_excursion_p90": 0.013,
  "entry_or_exit_window": {"start": "10:40:00", "end": "11:00:00"},
  "reason_codes": ["EXIT_VALUE_NEGATIVE", "T1_SELL_NOT_ELIGIBLE"],
  "calendar_snapshot_id": "tcs_...",
  "daily_trading_context_id": "dtc_...",
  "universe_snapshot_id": "tu_...",
  "position_snapshot_id": "tp_...",
  "dataset_binding_id": "tdb_...",
  "model_bundle_id": "tmb_...",
  "policy_sha256": "...",
  "advice_only": true,
  "next_refresh_at": "2026-08-31T10:40:05+08:00"
}
~~~

confidence 是校准后的概率/置信区间摘要，不得等同于保证收益。用户界面必须同时展示 data_asof、valid_until、reason 和 advice_only。

### 13.6 TimingReplayReceiptV1

至少记录：

- request、dataset、universe、calendar、model、policy、cost 和 code identities；
- split、purge/embargo、样本数量和 availability 统计；
- 每类 unavailable/unfilled/blocked 原因；
- 基线、challenger、分层指标和统计区间；
- resource 使用；
- 完整 artifact manifest 和 hash readback；
- exact retry 结果。

## 14. API、UI 与运行时设计

### 14.1 API

计划只读/建议接口：

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | /api/timing/v1/advice/preview | 显式股票或来源快照生成一次 advice |
| GET | /api/timing/v1/advice/latest | 查询已有 append-only advice |
| GET | /api/timing/v1/advice/{advice_id} | 查询完整 provenance |
| GET | /api/timing/v1/models | 只读 bundle 状态 |
| GET | /api/timing/v1/runtime/status | watermark、数据源和 worker health |
| GET | /api/timing/v1/replays/{run_id} | 回放收据 |

首期没有 execute、place-order、cancel-order 或 mutate-position API。

### 14.2 Timing Monitor

独立页面至少展示：

1. 显式/自选/持仓股票切换；
2. 当前建议、目标暴露和有效窗口；
3. 当前持仓、T+1 可卖数量、涨跌停/停牌状态；
4. 多期限收益区间和 adverse excursion；
5. HMM/市场状态，仅在 bundle 使用时展示；
6. data_asof、next refresh、bundle/policy identity；
7. reason codes 和输入不可用状态；
8. advice-only 固定标识。

页面不得复用 Selection“推荐”文案把择时 advice 描述为荐股，也不得提供默认下单按钮。

### 14.3 调度

1. 交易日开盘前冻结 universe、position、calendar 和 daily trading context。
2. 交易时段按 5 分钟 completed-bar watermark 调度。
3. universe/position 变化生成新 snapshot，不篡改旧 advice。
4. 午休不产生伪 bar；收盘后停止当日 intraday advice。
5. 每日收盘后异步生成 shadow outcome，不在请求线程评价。

## 15. 持久化与 Artifact

### 15.1 独立 artifact namespace

建议使用配置化根目录下的：

~~~text
timing/
  datasets/
  features/
  models/
  replays/
  shadow/
  receipts/
~~~

路径不是 identity；manifest hash、content hash 和 schema version 才是 identity。不可扫描 latest 作为正式输入。

### 15.2 可选 timing schema

需要多进程/多用户持久化时，新增独立 schema：

| 表 | 语义 |
|---|---|
| timing.model_bundle | bundle manifest、状态、identity |
| timing.universe_snapshot | 股票池来源和不可变 payload |
| timing.position_snapshot | 只读持仓投影 |
| timing.advice_event | append-only advice |
| timing.replay_run | 回放状态与 receipt ref |
| timing.shadow_outcome | advice 的事后结果 |
| timing.runtime_cursor | worker watermark 和 generation |

这些表不对 app、qe、advisory、paper_v2 建写触发器，也不通过外键级联删除。来源仅保存稳定 ID/hash。任何 DDL 都必须在独立实现任务中先通过既有 DEV 数据库验证；生产迁移和 runtime 激活分别授权、执行和 readback。

## 16. 失败语义与安全约束

### 16.1 Typed failure

至少定义：

- TIMING_DATASET_BINDING_INVALID
- TIMING_DATA_SOURCE_UNAVAILABLE
- TIMING_BROKER_MARKET_SOURCE_MISMATCH
- TIMING_CAUSAL_WATERMARK_INVALID
- TIMING_FEATURE_AVAILABILITY_VIOLATION
- TIMING_PRICE_BASIS_MISMATCH
- TIMING_CALENDAR_UNAVAILABLE
- TIMING_TRADABILITY_CONTEXT_UNAVAILABLE
- TIMING_POSITION_CONTEXT_STALE
- TIMING_HMM_REQUIRED_UNAVAILABLE
- TIMING_MODEL_BUNDLE_INVALID
- TIMING_POLICY_INPUT_INVALID
- TIMING_ADVICE_EXPIRED
- TIMING_RESOURCE_LIMIT_EXCEEDED

错误响应包含 request identity、失败阶段、reason_code、输入摘要和可复现线索，不包含秘密。

### 16.2 禁止静默 fallback

以下行为必须失败或显式 abstain：

1. QE 文件缺失后改查 live DB；
2. TDX current-day 失败后改读历史 DB；
3. HMM required 失败后改用 no-HMM 模型；
4. adj_factor 缺失后用 1.0；
5. calendar 缺行后用 weekday；
6. 涨跌停缺失后用默认 10%；
7. position snapshot 过期后假设 flat；
8. 分钟缺口后 forward fill 正式标签；
9. 只有模型分数但 policy/成本/可交易性缺失时生成 ENTER/EXIT。

## 17. Implementation Plan / 分阶段实施方案

### Phase 0：设计与契约冻结

交付：

- 本 F2 蓝图；
- 稳定 Design Acceptance Index；
- 后续实现的 path/scope、contracts、错误码和验证矩阵。

影响：仅文档，所有生产门禁 noop。

### Phase 1：独立 Timing Lab 基础

计划内容：

1. 新建 backend/services/timing、backend/tests/timing 和 ownership catalog 条目；
2. 实现 TimingUniverseSnapshotV1、TimingDatasetBindingV1、TimingPositionSnapshotV1；
3. 实现 QE release、calendar、DB historical 和 watchlist/paper position 的只读 adapters；
4. 实现 feature availability clock、双价格口径和 immutable artifact writer；
5. 实现 RuleTimingBaselineV1 和小范围 deterministic replay。

不包含 API/UI/worker/DDL/运行时。

### Phase 2：分钟监督学习与因果回放

计划内容：

1. 全市场 5 分钟 decision grid 样本；
2. 5/15/30/60 分钟和 1/3/5 日标签；
3. Entry 与 Continuation/Exit 双头 GBDT；
4. calibration、成本模型和 Policy Compiler；
5. A 股 T+1、停牌、涨跌停、bar fill 和容量回放；
6. baseline/challenger 的 walk-forward 收据。

研究结果无论正负都保留为 typed evidence；不得用不完整窗口宣称策略有效。

### Phase 3：HMM 消融与序列 challenger

计划内容：

1. no_hmm / hmm_features / hmm_calibration / hmm_moe 四组；
2. 明确 T-1 日频 HMM 时钟；
3. 小型 causal TCN；
4. 可选 Transformer challenger；
5. 分市场状态、行业和流动性评价。

HMM 当前产品 NOT_AVAILABLE 不阻止 no_hmm 主线；required 模型则在缺失时 abstain。

### Phase 4：Shadow Advice Runtime

计划内容：

1. broker-bound LiveMinuteAdapter：standalone/local_sim 复用 TdxCausalMinuteProvider，MiniQMT 复用 MINIQMT_REALTIME broker quote，并统一转为 timing-owned causal DTO；
2. broker-specific DailyTradingContextV2 adapter；
3. TimingAdviceV1 service、独立 router 和 append-only repository；
4. 5 分钟 scheduler、cursor、health 和 stale detection；
5. Timing Monitor；
6. 连续 shadow outcome 与运行时收据。

该阶段仍 advice-only，不生成订单。

### Phase 5：可选 Paper Execution Adapter

前提是独立实现级 F2 设计明确：

1. Advice 到 TargetPosition/OrderIntent 的映射；
2. 用户风险预算、账户约束和冲突处理；
3. V24/V25/V25.1 执行算法选择；
4. 幂等、撤单、部分成交和状态恢复；
5. Paper-only 激活和回滚。

该阶段不得从 shadow flag 自动升级。MiniQMT 实盘执行另立设计和授权。

### Phase 6：更长历史和高级模型

1. 将分钟历史回补到 2018-08-01 或可获得的最早一致口径；
2. 历史 L1/L2 盘口可用后再研究 DeepLOB 类模型；
3. 在高保真模拟器和 behavior coverage 完整后研究 offline/hierarchical RL；
4. 评估逐股票 calibration，而不是逐股票独立模型。

## 18. Verification Plan / 验证方案

### 18.1 契约验证

1. schema extra=forbid、frozen 和 canonical hash；
2. 文件/DB overlap 不一致 fail-closed；
3. HMM required/disabled/optional 三态；
4. price basis mismatch；
5. universe/position snapshot 去重和时间 freshness；
6. exact retry 与 artifact readback。

### 18.2 因果性验证

1. future bar poisoning：追加未来 bar 不改变过去 advice bytes；
2. daily feature poisoning：修改 T 日收盘数据不改变 T 日收盘前 advice；
3. HMM time poisoning：T 日状态不得进入 T 日盘中；
4. split poisoning：holdout 数据不得改变 train preprocessing/model；
5. next-bar execution：信号 bar 不能成交；
6. 同日买入 available_quantity=0；
7. 交易日/午休/session 边界。

### 18.3 交易约束验证

1. 上涨停买入 blocked、下跌停卖出 blocked；
2. 停牌 no fill；
3. LocalSim/MiniQMT authority 不可互换；
4. raw/qfq limit comparison 拒绝；
5. 佣金、印花税、最小费用、board lot 和 participation cap；
6. partial fill、unfilled 和 next tradable day。

### 18.4 隔离回归

1. 现有 QE config/runtime bytes 不变；
2. Selection/Advisory/Paper/Watchlist 不 import timing；
3. timing shadow 不写 qe/app/advisory/paper_v2；
4. 旧 API/UI route 不变；
5. timing worker 停止或失败不改变其他 worker；
6. feature flag off 时无 Timing runtime 副作用。

### 18.5 模型与业务验证

1. walk-forward、purge、embargo 和 untouched period；
2. 规则 baseline、GBDT、TCN 和 HMM 消融；
3. 概率/分位数 calibration；
4. 全成本 bar replay；
5. 按年份/状态/行业/流动性/时间段分层；
6. shadow 连续性、staleness 和 advice expiry；
7. 负结果和 unavailable 状态可展示、可查询、可复现。

### 18.6 每阶段最小本地 gate

- changed-file lint/compile；
- direct contract/fix-point tests；
- git diff --check；
- ownership/scope guard；
- F2 design validator；
- DDL、dependency、runtime、model activation 状态分别报告。

广泛 UI/API/business-flow 与跨模块回归由 CI/Validation Center/Nightly 承担，不在交互窗口重复长跑。

## 19. Rollout / Rollback

### 19.1 发布顺序

1. artifact-only Timing Lab；
2. shadow backend service，feature flag 默认 off；
3. Timing Monitor 只读页面；
4. 小股票集 shadow；
5. 自选/持仓 universe shadow；
6. 可选 Paper adapter；
7. MiniQMT 执行另行设计。

### 19.2 回滚

1. 关闭 timing feature flag；
2. 停止 timing-owned worker，但不控制其他 backend/worker；
3. 将 active shadow bundle 指针回到上一 immutable bundle；
4. 保留 append-only advice/outcome/receipt 用于审计；
5. 独立 UI route 隐藏；
6. additive timing schema 不做级联删除；
7. Paper/QMT 未接入阶段无需撤销任何订单或持仓。

回滚不能删除历史真实失败或把 NOT_AVAILABLE 改成 READY。

## 20. Risks / Failure Modes

| 风险 | 后果 | 设计控制 |
|---|---|---|
| 分钟/日频未来泄漏 | 回测虚高 | availability clock、poison tests、next-bar execution |
| 随机 row split | 同日/同标签窗口泄漏 | date-grouped walk-forward、purge/embargo |
| qfq/raw 混用 | 错误 limit 和 PnL | 双价格口径合同、basis mismatch fail |
| survivorship/ST/退市偏差 | 历史样本失真 | immutable PIT binding、typed membership |
| 文件/DB 漂移 | 训练不可复现 | explicit watermark、overlap parity、manifest hash |
| HMM 被当成买卖信号 | 状态误判放大 | soft conditioning、消融、required contract |
| HMM 产品不可用 | runtime 断链 | no_hmm 主线；required 模型 abstain |
| 每股单独过拟合 | 泛化差 | 全市场共享模型、受控 calibration |
| bar 级成交过乐观 | 经济效果虚高 | next-bar、保守 fill、容量和 sensitivity |
| 两年历史 regime 不足 | 结果不稳 | 分层报告、向 2018 回补、不过度外推 |
| 建议分钟级抖动 | 高频换手 | hysteresis、cooldown、目标暴露档位 |
| Generic Data Service fallback | 来源漂移或填充泄漏 | 正式数据使用固定 adapter，不使用动态 fallback |
| 资源占用影响现有系统 | QE/Paper 受干扰 | 独立 worker、分区、预算、后台请求不训练 |
| 建议被误作订单 | 非授权交易 | advice_only schema、无 execute API、独立 UI |
| 状态/输入过期 | 使用陈旧建议 | valid_until、stale detection、typed expiry |
| 负结果被隐藏 | 方向判断错误 | immutable receipt、完整分层、NOT_AVAILABLE |

## 21. Production Gates / 生产门禁

### 21.1 本轮文档交付

| 状态 | 结论 |
|---|---|
| source change | 新增一份 architecture 文档 |
| dependency install | noop |
| DEV DDL/DML | noop |
| production DDL/DML | noop |
| backend/frontend restart | noop |
| model training/activation | noop |
| worker/scheduler activation | noop |
| Paper/QMT execution | noop |

### 21.2 后续实现必须分开的状态

1. source implementation；
2. local direct validation；
3. DEV DDL apply/readback；
4. source PR/merge；
5. production DDL authorization/apply/readback；
6. model bundle research/shadow activation；
7. backend/worker runtime activation；
8. Paper adapter activation；
9. MiniQMT execution activation。

任何前一状态都不自动授权后一状态。

## 22. Design Acceptance Index / 设计验收索引

| ID | Requirement |
|---|---|
| F-001 | Timing 作为独立 bounded context，不改变现有 QE/Selection/Advisory/Paper 功能 |
| F-002 | universe 支持 explicit/watchlist/advisory/paper/miniqmt/selection 且 Selection 非必需 |
| F-003 | 正式训练绑定不可变 QE release 和 timing-owned dataset identity |
| F-004 | 本地 DB 通过有水位、可重复、只读 adapter 充分复用 |
| F-005 | 全部交易日和 T+1 语义复用全局 Trading Calendar Service |
| F-006 | 历史和 runtime 复用正确 broker 的涨跌停、停牌、ST 权威 |
| F-007 | 盘中只消费与 broker 强绑定的 completed minute bars，并绑定 causal watermark |
| F-008 | 日频/分钟/公告/持仓可用时间和 next-bar 成交语义闭合 |
| F-009 | 全市场共享模型、分区训练和可选逐股 calibration |
| F-010 | flat 状态使用独立 Entry Head 和入场动作空间 |
| F-011 | holding 状态使用独立 Continue/Exit Head，并处理 T+1/available_quantity |
| F-012 | HMM 只作显式 regime dependency，支持 no-HMM 基线且无静默 fallback |
| F-013 | 规则、GBDT、TCN、Transformer、RL 的研究顺序和适用边界明确 |
| F-014 | TimingAdviceV1 输出目标暴露、有效期、风险、理由和完整 provenance |
| F-015 | bar replay 包含成本、容量、停牌、涨跌停、T+1 和 next-bar fill |
| F-016 | split、purge/embargo、poison、校准和分层评价闭合 |
| F-017 | dataset/model/policy/replay artifacts 全部 immutable、hash-bound、exact retry |
| F-018 | Timing Lab 与 Shadow Runtime 的 worker、queue、artifact 和状态隔离 |
| F-019 | 跨模块仅 adapters 可 import；现有模块不反向依赖、不被写入 |
| F-020 | 全市场训练资源有分区/预算，盘中只处理显式小股票集 |
| F-021 | 独立 API/UI 只展示 advice，不提供首期下单路径 |
| F-022 | Paper/MiniQMT 执行接入是独立阶段和独立授权 |
| F-023 | 缺失、冲突、过期和口径错误使用 typed failure/abstain |
| F-024 | 分阶段实施、验证、生产门禁和回滚不影响现有模块 |

## 23. Design Acceptance Matrix / 设计验收矩阵

本矩阵的 DESIGN_VERIFIED 仅表示设计条款、计划实现位置和验证 oracle 已闭合，不表示对应代码已经实现。

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | 本设计 §6-§7；planned backend/services/timing | planned backend/tests/timing/test_import_boundaries.py | DESIGN_VERIFIED | none |
| F-002 | 本设计 §2、§7、§13.1；planned backend/services/timing/adapters | planned backend/tests/timing/test_universe_snapshot.py | DESIGN_VERIFIED | none |
| F-003 | 本设计 §8.2、§13.2；planned backend/services/timing/dataset_binding.py | planned backend/tests/timing/test_qe_release_binding.py | DESIGN_VERIFIED | none |
| F-004 | 本设计 §8.3、§8.6；planned backend/services/timing/adapters/market_db.py | planned backend/tests/timing/test_db_snapshot_adapter.py | DESIGN_VERIFIED | none |
| F-005 | 本设计 §8.4、§9；planned backend/services/timing/adapters/calendar.py | planned backend/tests/timing/test_calendar_context.py | DESIGN_VERIFIED | none |
| F-006 | 本设计 §8.5、§12.2；planned backend/services/timing/adapters/daily_trading_context.py | planned backend/tests/timing/test_tradability_authority.py | DESIGN_VERIFIED | none |
| F-007 | 本设计 §8.1、§9；planned backend/services/timing/adapters/causal_minute.py | planned backend/tests/timing/test_causal_minute_adapter.py | DESIGN_VERIFIED | none |
| F-008 | 本设计 §9；planned backend/services/timing/feature_clock.py | planned backend/tests/timing/test_feature_clock_poisoning.py | DESIGN_VERIFIED | none |
| F-009 | 本设计 §11.1、§12.4；planned backend/services/timing/models | planned backend/tests/timing/test_panel_training_contract.py | DESIGN_VERIFIED | none |
| F-010 | 本设计 §10-§11；planned backend/services/timing/models/entry.py | planned backend/tests/timing/test_entry_head_contract.py | DESIGN_VERIFIED | none |
| F-011 | 本设计 §10-§11；planned backend/services/timing/models/continuation_exit.py | planned backend/tests/timing/test_exit_head_t1_contract.py | DESIGN_VERIFIED | none |
| F-012 | 本设计 §11.4；planned backend/services/timing/adapters/hmm_regime.py | planned backend/tests/timing/test_hmm_dependency_modes.py | DESIGN_VERIFIED | none |
| F-013 | 本设计 §5、§11.3；planned backend/services/timing/models | planned backend/tests/timing/test_model_family_registry.py | DESIGN_VERIFIED | none |
| F-014 | 本设计 §13.5；planned backend/services/timing/contracts.py | planned backend/tests/timing/test_timing_advice_contract.py | DESIGN_VERIFIED | none |
| F-015 | 本设计 §12.2；planned backend/services/timing/replay | planned backend/tests/timing/test_a_share_minute_replay.py | DESIGN_VERIFIED | none |
| F-016 | 本设计 §12.1、§12.3、§18；planned backend/services/timing/replay | planned backend/tests/timing/test_walk_forward_and_poisoning.py | DESIGN_VERIFIED | none |
| F-017 | 本设计 §13.4、§13.6、§15；planned backend/services/timing/artifacts | planned backend/tests/timing/test_artifact_exact_retry.py | DESIGN_VERIFIED | none |
| F-018 | 本设计 §6.3、§14.3；planned backend/services/timing/runtime | planned backend/tests/timing/test_worker_isolation.py | DESIGN_VERIFIED | none |
| F-019 | 本设计 §7.1；planned tests/aistock_validation/catalog/file_ownership.yaml | planned backend/tests/timing/test_cross_module_write_denial.py | DESIGN_VERIFIED | none |
| F-020 | 本设计 §8.7、§12.4；planned backend/services/timing/runtime | planned backend/tests/timing/test_resource_budget.py | DESIGN_VERIFIED | none |
| F-021 | 本设计 §14；planned backend/routers/timing.py and frontend/src/app/timing | planned frontend/tests/timing/timing_monitor.spec.ts | DESIGN_VERIFIED | none |
| F-022 | 本设计 §17 Phase 5-6、§21.2；planned separate execution F2 design | planned backend/tests/timing/test_advice_only_boundary.py | DESIGN_VERIFIED | none |
| F-023 | 本设计 §16；planned backend/services/timing/errors.py | planned backend/tests/timing/test_no_silent_fallback.py | DESIGN_VERIFIED | none |
| F-024 | 本设计 §17-§21；planned phased feature records | planned tests/aistock_validation/timing/test_timing_scope_guard.py | DESIGN_VERIFIED | none |

## 24. 本蓝图可合入标准

1. F2 validator 对本文件通过，Design Acceptance Index 与矩阵一一对应。
2. DESIGN-COMPLIANCE-001 四项逐项复核通过：
   - 未把简化、子集、占位或 partial 实现描述为完整能力；
   - 错误和 unavailable 状态显式，不设计伪成功；
   - 未改变用户要求的独立架构、复用和隔离语义；
   - 未增加本设计之外的审批、人工确认或研究方向门禁。
3. git diff --check 通过。
4. changed files 仅包含本蓝图。
5. 本轮 dependency、DB、runtime、model、Paper/QMT 均保持 noop。
6. 后续代码实现不得使用本矩阵的 DESIGN_VERIFIED 冒充 implementation verified；实现 PR 必须回填真实代码、测试、artifact/receipt 和状态。

## 25. 研究参考

1. [Time Series Momentum, Journal of Financial Economics](https://doi.org/10.1016/j.jfineco.2011.11.003)
2. [Dynamic Trading with Predictable Returns and Transaction Costs, Journal of Finance](https://onlinelibrary.wiley.com/doi/10.1111/jofi.12080)
3. [Qlib: An AI-oriented Quantitative Investment Platform](https://arxiv.org/abs/2009.11189)
4. [DeepLOB: Deep Convolutional Neural Networks for Limit Order Books](https://arxiv.org/abs/1808.03668)
5. [DeepScalper: A Risk-Aware Reinforcement Learning Framework to Capture Fleeting Intraday Trading Opportunities](https://arxiv.org/abs/2201.09058)
6. [EarnHFT: Efficient Hierarchical Reinforcement Learning for High Frequency Trading](https://arxiv.org/abs/2309.12891)
