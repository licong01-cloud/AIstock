# R2719 策略包与账户决策 F2 设计

## 背景

R2884、R2886 选择已有 R2719 双钟账户作为制包来源。R2719 在主排序后按实际账户状态调整一个买席，并在原自愿换出名单中用同行图与五日行业广度调整一个卖席。两颗 LSTM 与三颗 GAT 都有原权重。双钟账户分别是 `cf0c04e1026d411caf028eb7b8970a87` 和 `e426bed2e5c740849f70ca4478e27deb`。

## 范围

接收已验原始来源，保护权重、处理器、代码及特征顺序，登记独立包和双钟运行版本，提供逐日核对及同一账户决策的正式入口。以原账的决策前输入及原输出为验收证据。

## 非目标

本次预算为零训练、零新增全池评分、零新增资金回测。历史净值和成交只读复用。数据发布、软件服务启停、荐股或模拟盘的生产启用沿用各自现有授权和流程。

## 架构

- QE 提供已验原始账户、同源 PIT/交易日历、五个模型、保留的处理器和各角色的特征契约。源身份由内容和真实作业身份确定。
- StrategyPackage 存储角色明确的原始资产和只读证据。TopK、drop 上限、仓位、成交算法、到账时点保存在独立运行版本。源与包重放可读回同一 ID。
- 账户决策按原时序运行。主排序和原策略得出自愿卖席，先调用卖席规则，再用调整后的原策略持仓及权重计算买席，最后调用末买规则。调用方沿现有平台执行系统消费原席方向、数量、预算和尾盘备选。
- 原生输入供应方负责同一信号日的主分、末买分、图差、五日行业广度和执行日账户状态。荐股和 LocalSIM 可消费同一版本的账户规则。还需在正式启用路径接入当前账户的原生决策前状态，逐日核对读取已验原账。

## 接口契约

1. 来源须绑定两个 native recorder、772 manifest、原代码、模型、处理器、特征定义及原始成交账。对象按 SHA256 和长度读验。正式来源保留 QE 来源身份及实际的冻结结果身份。
2. seed2026 给主排序。seed2024 仅比较最后一个符合原约束的自然新买席 A 与原排名前十内首个符合条件的候补 B。门槛为 `score(B) > score(A)`，预算和权重沿用 A，分数缺失走原分支。账户必须提供持仓、可用现金、前收盘原股报价及最小申报数量。
3. 卖席只考虑可全卖、有报价并非强退的持仓。在原自愿卖席里取主分最高的 A，在其余原卖候选取最低的 B，原规则处理同分。三颗同日图模型的 `全图分－自环分` 均有 A 严格大于 B 时才可替换。五日行业同行金额广度可比且 A 小于 B 时否决。保留原未知处理和完整退出候选集。
4. `POST /api/v1/strategy-packages/from-verified-r2719` 读取已封存的来源，登记包与两份运行版本。`GET /api/v1/strategy-packages/{package_id}/r2719/original-account/{trade_date}?clock=…` 回读 196 个主表日及 10-30 单日的原件，附费用、净值、实际成交、买卖席和决策前状态。`POST /api/v1/strategy-packages/{package_id}/r2719/runtime-variants/{variant_id}/parent-decision-preview` 接收单次卖席、买席或完整 `day_plan` 的决策前输入，保留输入 SHA、账户及规则版本。该接口返回 `PARENT_RULE_PREVIEW`。

## 一键准备模拟盘

策略包选择、账户名称、初始资金和回放区间经单次请求提交。服务从已验资产回执和当前包身份解析默认配置，绑定平台 TWAP，并锁定文件与数据库分界。在同一笔事务中登记账户、独立账本、版本绑定和原始回放任务。用请求内容身份避免重复创建。准备结果含账户、版本、来源计划和任务回执，账户从已暂停状态创建，由用户另行启动。

保留结构、来源身份、账户隔离、交易输入和真实账本检查。独立新账户的准备和恢复可与其他账户的在途经济事务并行。旧系统迁移与实时接续的安全边界保留。分角色策略在其原生账户消费入口完成专属准入，通用选股入口保留原有能力检查。

本轮新增写入范围限于 LocalSIM 准备与清算的后端入口、账户和回放服务、运行配置与持久化、受影响的前端回放页面和接口类型、对应测试与本设计。准备入口使用已有账户暂停语义和原子回放登记。

本轮交付范围为 R2719 模拟盘的原生推理、TWAP、清算和一键准备。清算证据随既有经济事务保存。准备阶段优先绑定同一版本已发布的公司行动组件。当前版本没有组件时，一键准备以冻结证券目录为范围，在一个只读快照中封存文件截止日以内的公司行动条款，按 SHA256 写入现有资产存储，再把清单、目录及条款身份写入回放输入计划。冻结段执行读取已绑定的文件和条款，数据库尾段读取当日记录，已确认权益跨段沿用原记录身份。新任务跟随生效数据集，原任务重试沿用已提交的输入计划。

## Design Acceptance Index

- F-001 只接收精确可验证的 R2719 双钟来源，用同一来源身份幂等登记。
- F-002 五个模型用途、权重、代码、处理器和特征均可从包独立读验。
- F-003 在两个原运行版本中登记到账、仓位和执行参数，原生规划器可以按原时序调用两段账户规则。
- F-004 正式入口可供逐日核对，保留原拟买、拟卖、成交、费用和净值。
- F-005 在既有 DEV 上用正式入口核对幂等性、来源和运行版本，给出生产部署及启用状态。
- F-006 LocalSIM 运行时独立准备两颗 LSTM 的分数、三颗 GAT 的全图和自环分，以及五日行业广度，以当日输入和模型身份封存。
- F-007 LocalSIM 基于自己的账户状态依次生成原始卖席、图调整后的卖席和末买调整后的买席，随后由现有 TWAP 执行与入账。
- F-008 在相同资金与起点下验收 R2719，可从历史回放追至最新完整交易日，随后延续该账户进入日常模拟。
- F-009 策略包按决策方式校验资产。分角色策略复用一次性资产回执，权重合成策略保留原有验收。
- F-010 荐股按 manifest 决策方式消费共享角色模型及账户决策，绑定自身账户的不可变决策前快照；历史与实时名单保留角色分数、实际买卖计划、原因和输入身份。
- F-011 一次请求自动解析已验配置、平台 TWAP 和文件切换，原子创建暂停账户与回放。同请求准确读回，独立账户不受其他账户在途活动阻塞。
- F-012 回放页提供一键准备和明确待启动状态，失败返回缺失的数据或配置，授权后由原调度执行。
- F-013 LocalSIM 使用原生分角色资产准入，从原管理配置生成默认运行档案，并为新账户和回放统一绑定平台 TWAP。历史转实时校验目标账户写入和盘前边界。

## 实施方案

先固定两段账户规则及可从原账验证的输入输出，再接资产、来源和运行入口。保留旧包读取及旧消费者的行为。包和运行版本分开交付，完整性审核覆盖省略字段、同分、非全可卖、图数据缺键、账户状态时序和同源入账。

## 验证方案

从真实账点复核原 192 次买席判断、73 次换入、161 次卖席判断和 31 次替换，每钟核对，首笔买入 688017.SH 为 2026-01-12 实买 5,200 股。验证以原始来源及正式入口读回为准。进行最小的代码测试、资产异动与缺失测试、DEV 幂等登记与读取测试。使用现有 DEV 数据库。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | `r2719_release.prepare_release` 与 `from-verified-r2719` | artifact:tmp/handoff/qe-r2719-package-20261202/dev-api-v3.json | passed | |
| F-002 | `r2719_release._core_records` 和包资产账 | artifact:tmp/handoff/qe-r2719-package-20261202/model-cold-readback-v3.json | passed | |
| F-003 | `r2719_policy`、`r2719_parent_preview` 与原两份运行版本 | backend/tests/strategy_package/test_r2719_policy.py 和 artifact:tmp/handoff/qe-r2719-package-20261202/dev-final-v3.json | passed | |
| F-004 | `read_original_day` 与原账 API | artifact:tmp/handoff/qe-r2719-package-20261202/dev-final-v3.json | passed | |
| F-005 | StrategyPackage 正常登记和 DEV 库读回 | artifact:tmp/handoff/qe-r2719-package-20261202/dev-api-v3.json | passed | |
| F-006 | `account_decision_inference`、`account_decision_worker`、`r2719_graph_inputs`、`freeze_file_source` | artifact:X:/AIstock_temp/LOCALSIM/r2719-formal-candidate-20261205/formal-file-role-worker-acceptance.json、formal-role-boundary-acceptance.json、formal-database-graph-acceptance.json | passed | |
| F-007 | `r2719_account_decision`、`localsim_account_decision`、`corporate_actions`、LocalSIM 经济提交和 TWAP | backend/tests/simulation_runtime/test_localsim_replay_close_valuation.py、artifact:X:/AIstock_temp/LOCALSIM/r2719-formal-candidate-20261205/corporate-actions-four-session-scheduler-verified.json、corporate-actions-shared-source-parity.json | passed | |
| F-008 | 现有 LocalSIM 历史回放、数据来源计划与实时接续 | artifact:X:/AIstock_temp/LOCALSIM/r2719-production-ready-20261206/active-native-four-session-with-exact-retry.json、dev-live-file-r2719-one-click-prepare.json；backend/tests/simulation_runtime/test_localsim_replay_lifecycle_owner.py | passed | |
| F-009 | `account_decision_contract`、`frozen_runtime_self_check`、`r2719_release` 和 `asset_eligibility` | backend/tests/strategy_package/test_account_decision_contract.py 与 artifact:tmp/handoff/r2719-localsim-20261205/dev-automatic-asset-admission-readback.json | passed | |
| F-010 | `advisory_account_decision`、荐股实时和历史正常入口 | `pytest backend/tests/advisory_account_decision`；artifact:tmp/handoff/advisory-r2719-20261206/snapshot-dev-acceptance-1796501566324841900.json；真实角色联调尚待共享提交 | pending | 本窗口仅交付荐股；共享角色模型和 LocalSIM 由原窗口交付，不接管其未提交源码。 |
| F-011 | `LocalSimProductControlPlaneService.prepare_replay`、`LocalSimProductAuthority.resolve_replay_preparation` | backend/tests/simulation_runtime/test_localsim_input_source_plan.py、backend/tests/simulation_runtime/test_localsim_product_authority.py、artifact:X:/AIstock_temp/LOCALSIM/r2719-production-ready-20261206/dev-live-file-r2719-one-click-prepare.json | passed | |
| F-012 | `POST /simulation-runtime/localsim/replays/prepare` 与 LocalSIM 回放页 | frontend/tests/paper-v2/localsim-unified-control-plane.spec.ts | passed | |
| F-013 | StrategyPackage 按消费入口准入、`resolve_replay_preparation`、LocalSIM 开户和实时接续 | artifact:X:/AIstock_temp/LOCALSIM/r2719-formal-candidate-20261205/dev-r2719-automatic-config-twap-20261206.json、backend/tests/simulation_runtime/test_localsim_replay_lifecycle_owner.py、frontend/tests/paper-v2/localsim-unified-control-plane.spec.ts | passed | |

## LocalSIM 回放与启用

使用独立账户，计划初始现金 500 万元、空仓，首个执行日为 2026-01-05。该日信号截点为 2025-12-31 收盘。末买调整沿原策略按信号日期启用。首日参考运行沿用原 R2719 代码和原始数据身份，生成 10 笔母单并完成收盘对账。将这 10 笔母单交给隔离的 LocalSIM TWAP，读取 `qe_hmm_full_v2_20261130` 的分钟线，均已成交。正式验收仍需由 LocalSIM 自行准备信号、生成母单和连续入账。

历史回放沿用 LocalSIM 按生效数据集划分文件与数据库段的来源计划。分数、图输入和广度均绑定同一个信号日、模型与数据版本。QE 冻结分数仅可作为同源验收证据或在身份匹配时作为可重建缓存。生效数据集变更和数据库日期须能独立重建输入。原 QE 双钟账户、模型、研究账本和已有模拟账户保持原身份。

三颗 GAT 的训练字典按权重 SHA256 绑定。2026 年 10 月发布版的已封存行业代码表用于把训练时的数字代码转换为申万二级行业代码。后续月版和数据库提供同一规范代码，由模型字典投影到原嵌入编号。行业确实缺失时使用训练保留编号，明确来源的未知代码返回数据错误。两颗 LSTM 在已验证处理器与窗口身份相同时共用一次 Qlib 序列准备，分别应用各自权重并保留独立分数。

在正式日内决策入口读取当日 LocalSIM 经结算的现金、可卖数量、持仓、交易资格和原股报价。以原策略生成基准卖席，应用已封存的图模型与行业广度规则，再按卖出调整后的账户预算生成买席并应用末买规则。保存输入、基准和最终计划身份，按现行 TWAP 处理成交和可重试的日终入账。缺少必需数据时沿用当前回放失败和重试机制，不能把上游缺失视作模型规则定义的缺分或无备选。

原事件风控通过执行日的 PIT 资格禁止买入或强制退出。LocalSIM 从同一来源计划读取执行日会员范围，将成员摘要写入输入回执；信号用前一交易日的截点，执行资格采用目标交易日。现行冻结文件及数据库均已直接读回，见 `X:/AIstock_temp/LOCALSIM/r2719-formal-candidate-20261205/execution-day-pit-acceptance.json`。

原 `PAY_DATE_BEFORE_ORDERS` 账户记录了 11 次现金分红及 1 次送股。2026-01-08 的 `601208.SH` 到账 3,440 元进入当日可用现金，2026-06-01 的 `300976.SZ` 增加 5,600 股。现行 11 月冻结清单缺少公司行动组件，原全池分配条款仅覆盖至 2026-10-30。11 月只读源清点生成了 187 条可审核的候选条款。进一步核对 2026-01-05 至 2026-11-30 的 4,702 条原始记录，按冻结发行版内已校验 SHA256 的证券目录排除目录外 62 条记录，合并 89 条等价修订，得到 4,551 条候选事件。其中 8 条公司行动的后续日期跨过 11 月 30 日，切换数据库时须保留冻结期已形成的权益身份。候选封存见 `X:/AIstock_temp/LOCALSIM/r2719-formal-candidate-20261205/corporate-action-20260105-20261130-active-catalog-receipt.json`。正式文件输入需经数据发布绑定发行版与覆盖范围。新账户按登记日实持股数确认应收、到账和送股。公司行动与普通成交各有可追溯事实，精确重试复用既有结果。新账户的持仓和资金来自自身的清算事实，原 QE 账本用于验收对照。

验收覆盖空仓首日、带持仓且产生卖席调整的一日、文件与数据库交界及精确重试。对同日同源的输入分别核对信号截点、角色分数、卖买席顺序、预算、可卖数量和成交回执。短样本通过后，在独立正式账户按交易日检查连续入账，追至同一完整交易日再与现役账户横向比较。DEV 使用现有数据库和小样本，不导入大批生产数据。发布使用现有生产版本加载和用户重启流程。

清算随经济代写入散列绑定的权益和投影。在除权日，预算从当日原股除权参考价估值，盘前到账计入现金，尚未到账的部分计入应收。登记日即使没有母单也执行日终确认。隔离四日样本使用同截止日、同证券目录的市场文件和候选清算组件，确认 `601208.SH` 登记 17,500 股及 1 月 8 日到账 1,750 元，逐日复试新增推理、成交和经济提交均为零。股票例和未到账权益跨文件至数据库的转移分别用封存条款与针对性测试核对。

LocalSIM 从输入计划读回固定的清算资产，并按登记日索引。11 月当前 active manifest `d1b5497ea966518f89639bf21196f412142e6c836e581d3d83368ca960e60ad3` 的注册表仅含 HMM 系数组件。一键准备为这个版本封存补充资产，清算的内容身份独立有效，活动数据集继续沿用原发布身份。

使用同一正式数据集及清算资产，DEV 正式入口自动登记了从 2026-01-05 至 2026-12-04 的 223 个交易日、500 万元暂停账户。12 月 1 日执行切换数据库，使用 11 月 30 日冻结截点生成信号，12 月 2 日起预测使用数据库尾段。重复请求原样读回，DEV 操作全部回滚。同一发行版的隔离账户 1 月 5 日至 8 日连续入账，78 笔成交，四次精确重试未增加选股、成交或经济提交。实时接续使用既有盘前安全边界测试。生产账户的登记、启动和实际实时接续分别保留运行态回执。

分角色策略按已登记方法识别，包 ID 和假设一份组合权重不参与分流。一次性资产自检校验五个角色的代码、权重、处理器和特征契约，回执绑定角色配置与实际拟合窗口。荐股历史输入保留角色顺序与各自的窗口。资产资格和正式消费仍分别核对，因为账户无关的选股入口无法产出分角色买卖计划。模拟盘和荐股在接通同一账户决策服务后，分别核对自身账户来源和业务输出。

LocalSIM 准入只检查自己使用的资产契约。已验分角色包的默认档案从源账户的盘前到账时钟、持仓规则和费率生成，校验原审计的内容身份。平台为新建账户和回放绑定同一 TWAP，旧请求的执行策略字段留作审计。历史回放转实时确认同一账户的写入状态，并在注册实时绑定的事务内再次核对目标账户与在途经济记录。

## F-010 荐股接入实施与验收

本轮用户授权为执行 `advisory-r2719-integration-prompt.md`。共享依赖由模拟盘窗口提交，荐股在独立分支开发，最终联调绑定其正式提交；生产策略启用、正式回放、通知、训练和后端启停均不在本轮范围。

1. 账户绑定保存在荐股现有版本化 binding 的 runtime config，明确 account、snapshot stream、包 manifest 和运行 variant。荐股接收自身账户或虚拟组合生产的决策前快照，保存原 ledger/source 身份；不从荐股 rank、参考组合收益或 QE 原账反推持仓。完整应收状态是必填输入，已知为零也必须显式提供。
2. 快照按账户、stream、包 manifest 和决策时钟不可变保存。相同身份相同内容重试复用，不同内容冲突报错。公司行动应收、可用现金、可卖股数、原股报价和交易资格一并绑定，缺项不补零。
3. 复用共享 `account_decision_contract`、`AccountDecisionWorker` 和 `build_account_decision`。两颗 LSTM 不合成，GAT 仅在规则实际选出可比较卖席时调用；五日广度及未知处理由共享规则负责。历史预测分段批量准备，账户计划和名单按日期顺序生成；实时使用荐股自己的决策时钟和数据库/PIT。
4. 荐股输出账户计划及原因，保留数量、预算、原始席、主排序和末买分、图比较来源、快照与 variant 哈希。账户计划不被普通 rank 轮换政策再覆盖，也不伪装为真实成交。荐股和 LocalSIM 的 ledger、名单和发布回执分离。
   账户已有持仓但此前无荐股跟踪记录时，卖出计划作为独立账户建议保留，使用既有 WATCH 容器和明确的 `ACCOUNT_SELL_PLAN_UNTRACKED` 原因及 SELL 订单信息，不伪造 ENTER/EXIT episode 或历史成本与收益；中文说明明确区分未跟踪账户卖出与已跟踪荐股退出。缺少模型评分的账户持仓对外排名和评分保持未知。
5. DEV 验收覆盖空仓、真实卖席、应收缺失/身份错配/过期及数据漂移、文件/数据库边界、实时同日期、精确重试和既有权重包不变。使用现有 DEV 小事务并回滚，不批量导入生产数据。先记录执行前审核和具体样本预算，再运行实际模型验证；所有运行和源码关系写回本条，不以 mock 通过替代真实样本。

允许改动范围为 `backend/services/advisory_account_decision/**`、荐股正常入口及其 composition/仓储、荐股路由、`backend/services/data_integrity/consumers.py` 的角色窗口依赖分流、明确命名的快照 migration、直接相关 tests、`noxfile.py`/`tests/aistock_validation/catalog/file_ownership.yaml` 的直接测试映射和本设计的 F-010；不修改模拟盘窗口的未提交文件。源代码审核覆盖正确性与完整性两轮，最终证据绑定交付提交。源合入与生产迁移、用户重启及启用分别报告。

2026-12-06 独立开发检查点（未完成 F-010）：

- 荐股分支 `feat/advisory-r2719-20261206` 基于 `b068e8317a2bf6302bf6abbe023fd12c5c5dca6b`。共享候选仍为模拟盘窗口 `615d889ef794d39d41a758a6c469cc448de8918f` 上的未提交文件；用户已选择由该窗口提交，荐股不覆盖、移植或提交其工作区。
- 已实现快照发布/精确读回 API、不可变快照仓储、共享角色服务适配、实时选股与发布适配、目标日参考跟踪及历史候选/名单适配。每日依赖检查按已准入角色窗口读取，避免将五角色包误拆成加权组合。非原生 HMM、行业过滤或排序覆盖配置显式报错，不静默忽略。账户计划与荐股参考收益分开披露；缺分数的初始持仓仅保留账户建议，不制造数字排名、历史入场或成本。
- 本轮选定回归收集 104 项：首轮 103 通过，一项因桥接器要求 X 盘而测试临时目录落在 C 盘失败；使用新的 X 盘隔离临时目录单独重跑该项通过。覆盖新适配契约、当前参考跟踪、候选 CAS 读回/重试，以及原有加权发布、候选、名单、输入计划和依赖投影。模型及账户决策输入在这些测试中存在注入边界，这不是实际模型或 F-010 业务验收。
- 当前快照 DDL/仓储已在既有 `aistock_dev@127.0.0.1:5433` 用两条隔离快照验证并整体回滚；同内容重试、异内容拒绝、完整时钟、不可更新/删除、缺失/空值约束和独立回滚读回均通过。回执 `artifact:tmp/handoff/advisory-r2719-20261206/snapshot-dev-acceptance-1796501566324841900.json`。未连接生产库执行变更，未运行角色模型、训练、正式回放或发送通知。
- 两轮当前 Agent 审查已修正派生回执冒充普通策略、候选返回必需字段、CAS 规范化读回、缺价等待、未跟踪卖出和未知排名/成本披露。完整性审查仍未通过：须等待共享正式 SHA，消解候选历史解析器的 `require_snapshot_selection_method` 拒绝分支，再完成真实空仓/卖席、文件与数据库边界、同日期实时、精确重试、DEV 名单持久化及回滚。超出原有名单容量的账户计划目前会明确拒绝，不截断或改变原账户计划；此边界尚待真实样本覆盖及最终设计核对。
- 原窗口共享角色模型、预测及荐股条目的设计变更尚未进入本分支，接入正式源提交时合并双方设计记录，不覆盖原窗口验收状态。新目录测试已映射到既有 `advisory_historical_range_backend`，确保后续 CI 实际收集执行。当前仅为本地开发检查点，不创建或合入待验收 PR，不宣称生产就绪。最终源码、运行版本、数据集、角色分数与名单同源对照回执需在依赖交付后补齐。


## 发布与回滚

来源、包、运行版本和荐股／模拟盘启用分别记录。DEV 已登记 `pkg_r2719_db312fff3648e819243e59b5`，状态 `DRAFT`。包资产和原回执受资产账保护。运行版本可停用或退役，保留来源和既有原账；已有策略包不改绑。新代码先 DEV 验证，源码合入后采用既有运行加载流程。自动荐股与模拟盘启用需要绑定当前账户的原生输入准备与执行入口，部署时以真实启用回执记录。

## 风险

将两个 LSTM 取平均、把图差直接并入主分、从旧账取持仓代替当日运行账户，以及用新增全池评分填补原字段，会改变预定口径。图与广度的数据依赖跟随实际信号日期。输入缺失记录到回执，按已冻结语义处理；必需身份无法核验时不能输出正式决策。

## 生产门禁

生产库 DDL/DML 依项目标准检查现有工作流。`backend/migrations/strategy_pkg_verified_qe_replay_source_20261202.sql` 扩充来源枚举，已有列和已有来源保留。未登记新来源前可还原原枚举，登记后保持兼容类型并使用既有版本退役流程。源提交、DEV、正式登记和运行启用各自读回。服务重启由用户负责。
