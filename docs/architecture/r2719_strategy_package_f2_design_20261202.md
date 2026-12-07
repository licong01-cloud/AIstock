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
| F-010 | `advisory_account_decision`、荐股正常入口与历史原生状态链、历史创建页面；共享角色原生观察域 | backend/tests/strategy_package/test_account_decision_batch_cohort.py；frontend/tests/paper-v2/paper-v2-advisory-historical-range.spec.ts；artifact:X:/AIstock_temp/ADVISORY/BUG-2306/cohort-real-02/real-cohort-acceptance.json；artifact:X:/AIstock_temp/ADVISORY/BUG-2306/native-dev-01/native-readback-and-exact-retry.json | passed | approved_by_user: 2026-12-07 仅执行 R2719 荐股历史回放；自动日频荐股与实时快照生产部署不在本次启用范围。 |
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

2026-12-06 的代码准备范围为执行 `advisory-r2719-integration-prompt.md`。2026-12-07 用户追加授权：完成荐股接入和真实数据验收后，仅启动 R2719 的荐股历史回放，从 2026-01-05 至提交时交易日历确认的最新完整交易日（当前 2026-12-04，共 223 日）。其他策略包已有结果、模拟盘账本和 QE 实验保持独立；不启动训练、不发送正式通知，后端启停仍由用户执行。

本轮复用 PR #7547 已合入的共享代码 `36bfe2c8d4f60c9a6807194e05f4356834517aff`，在 `feat/advisory-r2719-replay-20261207` 整合荐股检查点。角色模型的推理与正式荐股历史回放属于本次明确授权，覆盖原制包阶段“零新增全池评分”的限制；零训练继续有效。

荐股专用历史准入按角色方法及一次性资产验收判定，允许合格角色包保留全局 DRAFT 身份出现在荐股历史选项；普通加权包的准入不放宽。历史输入 projection 保留五个角色的原始特征顺序、20 日窗口及无合成权重的事实。新回放自动创建本次 range 独有的荐股参考状态，使用已验原生 Top10、500 万元空仓和盘前到账档案；用户可显式填写正的参考初始资金。它不启动模拟盘或读取 QE/LocalSIM 的账户状态。

参考状态存于现有历史候选和日回执的不可变哈希链，下一日以已经提交的前一日回执恢复现金、实股参考数量及应收。上一日计划仅按本日已知开盘价形成假设参考记录，完整保存原计划与未满足参考条件的原因；不宣称真实委托、成交或账户收益。公司行动复用共享 `advance_distributions` 和同发行版封存条款；冻结文件覆盖内不回查数据库条款，跨段保留既有权益身份。冻结期原股 OHLC 读取同发行版已签名的日频 H5，避免使用未在普通参考 bin 租约中声明的 open 文件。

历史时钟沿用荐股原生收盘决定的 C=D=T，不套用模拟盘盘前信号日。该计划面向下一交易日开盘参考，因此本日新形成的实股参考数量在下一交易日的可卖投影中可用；原状态仍保存本日 T+1 尚不可卖的 available_quantity，并以 `NEXT_SESSION_T_PLUS_ONE_FROM_PHYSICAL_SHARES` 披露投影。快照在调用共享决策前先按原生 CAS 规则规范化，保证内存输入与归档恢复时的持仓顺序、浮点求和和回执哈希一致；不调整冻结模型评分、原策略预算或名单容量。

模型先按共享文件块及数据库尾段批量准备，再按交易日顺序生成账户计划和名单；有数据源漂移、缺失事实、回执错配或未提交前驱时拒绝发布。同一范围 exact retry 复用原结果，不重新准备模型或重复写入。新历史状态使用既有表和 CAS；不因本次历史回放要求部署新增实时快照表。

1. 账户绑定保存在荐股现有版本化 binding 的 runtime config，明确 account、snapshot stream、包 manifest 和运行 variant。荐股接收自身账户或虚拟组合生产的决策前快照，保存原 ledger/source 身份；不从荐股 rank、参考组合收益或 QE 原账反推持仓。完整应收状态是必填输入，已知为零也必须显式提供。
2. 快照按账户、stream、包 manifest 和决策时钟不可变保存。相同身份相同内容重试复用，不同内容冲突报错。公司行动应收、可用现金、可卖股数、原股报价和交易资格一并绑定，缺项不补零。
3. 复用共享 `account_decision_contract`、`AccountDecisionWorker` 和 `build_account_decision`。两颗 LSTM 不合成，GAT 仅在规则实际选出可比较卖席时调用；五日广度及未知处理由共享规则负责。历史预测分段批量准备，账户计划和名单按日期顺序生成；实时使用荐股自己的决策时钟和数据库/PIT。
4. 荐股输出账户计划及原因，保留数量、预算、原始席、主排序和末买分、图比较来源、快照与 variant 哈希。账户计划不被普通 rank 轮换政策再覆盖，也不伪装为真实成交。荐股和 LocalSIM 的 ledger、名单和发布回执分离。
   账户已有持仓但此前无荐股跟踪记录时，卖出计划作为独立账户建议保留，使用既有 WATCH 容器和明确的 `ACCOUNT_SELL_PLAN_UNTRACKED` 原因及 SELL 订单信息，不伪造 ENTER/EXIT episode 或历史成本与收益；中文说明明确区分未跟踪账户卖出与已跟踪荐股退出。缺少模型评分的账户持仓对外排名和评分保持未知。
5. DEV 验收覆盖空仓、真实卖席、应收缺失/身份错配/过期及数据漂移、文件/数据库边界、实时同日期、精确重试和既有权重包不变。使用现有 DEV 小事务并回滚，不批量导入生产数据。先记录执行前审核和具体样本预算，再运行实际模型验证；所有运行和源码关系写回本条，不以 mock 通过替代真实样本。

允许改动范围为 `backend/services/advisory_account_decision/**`、荐股正常入口及其 composition/仓储/历史模型与窗口、荐股路由、`backend/services/data_integrity/consumers.py`、`backend/services/strategy_package/advisory_input_projection.py` 的角色依赖分流、`backend/services/simulation_runtime/localsim_corporate_actions.py` 与 `backend/services/trading_core/corporate_action_source.py` 的共享条款读取对 ADVISORY 的消费支持、明确命名的快照 migration、历史创建页面/API 类型及直接相关前后端 tests、`noxfile.py`/`tests/aistock_validation/catalog/file_ownership.yaml` 的直接测试映射和本设计的 F-010。共享条款代码不读取或改变 LocalSIM 账本；不修改其他窗口的未提交文件。源代码审核覆盖正确性与完整性两轮，最终证据绑定交付提交。源合入与生产迁移、用户重启及启用分别报告。

2026-12-06 独立开发检查点（未完成 F-010）：

- 荐股分支 `feat/advisory-r2719-20261206` 基于 `b068e8317a2bf6302bf6abbe023fd12c5c5dca6b`。共享候选仍为模拟盘窗口 `615d889ef794d39d41a758a6c469cc448de8918f` 上的未提交文件；用户已选择由该窗口提交，荐股不覆盖、移植或提交其工作区。
- 已实现快照发布/精确读回 API、不可变快照仓储、共享角色服务适配、实时选股与发布适配、目标日参考跟踪及历史候选/名单适配。每日依赖检查按已准入角色窗口读取，避免将五角色包误拆成加权组合。非原生 HMM、行业过滤或排序覆盖配置显式报错，不静默忽略。账户计划与荐股参考收益分开披露；缺分数的初始持仓仅保留账户建议，不制造数字排名、历史入场或成本。
- 本轮选定回归收集 104 项：首轮 103 通过，一项因桥接器要求 X 盘而测试临时目录落在 C 盘失败；使用新的 X 盘隔离临时目录单独重跑该项通过。覆盖新适配契约、当前参考跟踪、候选 CAS 读回/重试，以及原有加权发布、候选、名单、输入计划和依赖投影。模型及账户决策输入在这些测试中存在注入边界，这不是实际模型或 F-010 业务验收。
- 当前快照 DDL/仓储已在既有 `aistock_dev@127.0.0.1:5433` 用两条隔离快照验证并整体回滚；同内容重试、异内容拒绝、完整时钟、不可更新/删除、缺失/空值约束和独立回滚读回均通过。回执 `artifact:tmp/handoff/advisory-r2719-20261206/snapshot-dev-acceptance-1796501566324841900.json`。未连接生产库执行变更，未运行角色模型、训练、正式回放或发送通知。
- 两轮当前 Agent 审查已修正派生回执冒充普通策略、候选返回必需字段、CAS 规范化读回、缺价等待、未跟踪卖出和未知排名/成本披露。完整性审查仍未通过：须等待共享正式 SHA，消解候选历史解析器的 `require_snapshot_selection_method` 拒绝分支，再完成真实空仓/卖席、文件与数据库边界、同日期实时、精确重试、DEV 名单持久化及回滚。超出原有名单容量的账户计划目前会明确拒绝，不截断或改变原账户计划；此边界尚待真实样本覆盖及最终设计核对。
- 原窗口共享角色模型、预测及荐股条目的设计变更尚未进入本分支，接入正式源提交时合并双方设计记录，不覆盖原窗口验收状态。新目录测试已映射到既有 `advisory_historical_range_backend`，确保后续 CI 实际收集执行。当前仅为本地开发检查点，不创建或合入待验收 PR，不宣称生产就绪。最终源码、运行版本、数据集、角色分数与名单同源对照回执需在依赖交付后补齐。

2026-12-07 真实角色和荐股历史入口验收：

- 包 manifest 为 `d0b54e1baab6435afeb0928dccd7d670a8184869e20c545b9bfeafd499e9abff`，生效数据集为 `qe_hmm_full_v2_20261130`、manifest `d1b5497ea966518f89639bf21196f412142e6c836e581d3d83368ca960e60ad3`。共享代码来自已合入 `36bfe2c8d4f60c9a6807194e05f4356834517aff`；未改动共享模型推理实现或冻结资产。执行前审核、真实模型输出与数据路线见 `artifact:X:/AIstock_temp/ADVISORY/r2719-acceptance-20261207/attempt-02/real-role-model-acceptance.json`。两颗 LSTM 覆盖 6 个决策日，三路 GAT 含文件与数据库两段；12 月 1 日图输出与既有共享数据库基准一致，零训练。
- 通过 `HistoricalRangeApplicationService.create_batch` 和既有响应后 dispatcher 完成 1 月 5—8 日连续名单、真实 GAT 卖席、荐股独有参考状态恢复及原生 PostgreSQL 持久化读回。另以 11 月 30 日—12 月 1 日验证冻结文件与数据库自动切段及状态衔接。两个 DEV 小事务均整体回滚，独立连接读回本次 batch 行数为零，未批量导入生产行情。最终回执分别在 `native-dev-05`、`boundary-dev-02` 的 `native-readback-and-exact-retry.json` 及 `independent-rollback-readback.json`，父目录同上。
- 归档分数与本请求的实际共享模型输出按完整哈希精确对照；同一封存分数、快照、图输出及原档案在共享 `build_account_decision` 重建计划的规范化哈希完全相同。跨独立模型调用的 float32 数值比较采用事先记录的绝对误差上限 1e-6，并要求两颗 LSTM 的 Top20 顺序完全相同，实际差异保存在逐日回执，不把近似数值称为逐字节相同。exact retry 没有追加推理、后台调度或 SQL 写入。
- 本地直接回归合计 134 个不同用例通过，包含既有权重包解析、依赖投影、正常历史执行器与输入路由、原有正式发布主入口。首轮有一条测试仍使用旧哈希构造非法小数股数，修正测试输入的哈希契约后单独通过；未放松非法数量或哈希校验。新增状态、缓存恢复/篡改拒绝、独立初始资金与外部账户拒绝用例也通过。前端 Top10 原生选项测试交给同一 PR 的正式 CI；本地没有前端依赖，不伪报浏览器通过。
- 当前 Agent 分别完成正确性和完整性复核，修正了普通加权准入误拒绝、静态因子和公司行动发行版绑定、未声明 open bin、CAS 数值与持仓顺序稳定性、T+1 目标时序和提前生成未来账户名单等问题。角色包只批量准备评分，名单必须经顺序提交的前驱恢复；未知价格、应收、评分和输入漂移仍明确拒绝或披露 UNKNOWN，不以零填补。正式回放只针对本包，提交时再核对日历、发布提交、数据版本和原有批次，保存独立运行回执。生产新实时快照 DDL、后端重启和日频荐股启用未在本轮自动执行。
- PR #7548 首轮 CI 的共享模拟盘、Paper v2、数据调度、建模及前端检查均通过，荐股历史回归发现普通包选项发生重复 manifest 解析。已将额外档案解析限定于角色包，原有 501 包无截断回归单独通过；该修订只影响选项展示，不改变已验的模型推理、账户状态或名单事务。正式交付继续绑定修订后 HEAD 的完整 CI，不复用旧 HEAD 的总绿灯。

BUG-2306 补充真实批量边界验收：

- PR #7548 合入 `63b2a9c6ad4e1ea574be113b7a86e852d913ec81` 后，正常服务创建 223 日 R2719 批次 `ahrb_8931b8631c1174d330af9d2eaecbab19`，首日名单和生产 API 读回成功。补充对比 4 日与 32 日批次发现相同日期的主分差异约 1e-4，虽首日 Top10 一致，仍不满足评分不随未来请求日期变化的合同。经正常取消入口终止本次批次，保留 8 日已提交记录与原始证据；不得把它标作全年回放验收通过。
- 根因为共享角色构建器在计算冻结横截面因子前，以请求日期的 PIT 成员并集裁剪原始观察域。后续日期加入的既有交易证券改变了较早日期的标准化或排名。冻结 QE 的既定语义是先在已发布 H5 原始观察域计算，再由原生 loader 按日期应用 PIT。修复直接复用现有有界 `FrozenDataset.h5` 的全观察域读取，保留最终 PIT 筛选、冻结权重、因子代码、处理器和窗口；数据库单截止日路线不变，不调整 cutoff 或单日输入租约。
- 真实冻结模型分别运行 1、4、32 个交易日，对重叠日期逐股对比两颗 LSTM。1/32 最大绝对误差为零，4/32 最大为 `1.4901161193847656e-08`，两模型逐日 Top20 完全一致；文件与数据库的三路 GAT 及数据库 LSTM 真实回归通过。执行前预算、输入计划、实际模型输出和生产者摘要均在 `artifact:X:/AIstock_temp/ADVISORY/BUG-2306/cohort-real-02/real-cohort-acceptance.json` 同目录封存，零训练、零生产 DML。
- 修复后再用正式荐股服务在现有 DEV 验证 1 月 5—8 日的连续状态、名单事务、原生决策同源哈希和精确重试；新增推理/写入为零，事务整体回滚且独立连接确认零本次批次行。回执 `artifact:X:/AIstock_temp/ADVISORY/BUG-2306/native-dev-01/native-readback-and-exact-retry.json` 与 `independent-rollback-readback.json`。纯源修复另经 5 个直接回归、L0、Ruff 和范围检查；交付使用当前 HEAD 的 CI。
- 后续仅用修复后的发布提交和独立 v2 身份重提 R2719 原范围，原取消批次及其他策略包保持不变。源码、实际回放 worker 与长期后端进程的加载状态分别记录；后端仍由用户重启，修复不自动启用日频荐股或操作 LocalSIM/QE 账本。


## 发布与回滚

### F-010 信号荐股修订（BUG-2308，2026-12-07 用户批准）

用户指令为“按建议的规则执行修复”。本修订适用于新建信号名单，旧原生账户回放及旧名单的证据继续保留。荐股提供人工决策建议，不以参考成交、可用资金或停牌残留仓决定当天在荐名额。

1. 在荐数量仍以包的目标值为上限。已确认停牌的股票暂停推荐并单独跟踪，不占在荐名额；原候选池内按原始分数和排名补位，不改模型分数、不引入新数据。候选不足记录缺额，行情或停牌权威无法确认时保留可见错误或 UNKNOWN。
2. 普通包原有排名进入、排名缓冲、退出确认和主动换仓预算继续使用。停牌、明确风险退出和已有缺额的补位不消耗主动换仓名额；风险退出不能被换仓预算限制。`time_stop_days` 在新信号口径中仅为复核周期，达到周期不自动退出。强信号继续推荐保留原段、价格锚和计数；风险规则仍独立适用。
3. 停牌不等于信号走弱。有有效信号时可先产生退出建议，无可用信号时标待复核，不以缺失排名制造退出。暂停段不承诺成交日期和退出价格；收益及成交确认另行等待。复牌后重新评估，重新入选使用新推荐段；暂停状态及退出待执行状态通过已有 JSON 证据和 WAITING/EXITED 存储合同表达，不扩展生产 DDL。
4. R2719 保留两颗 LSTM、三颗 GAT、原始特征、处理器、排序和原有动态换仓/一买席一卖席角色比较。新荐股口径消费自身上期发布成员，不读取 QE/LocalSIM 账本，不构造现金或股数。签名运行版本只提供模型与角色规则身份；新源回执明确为 `RECOMMENDATION_SIGNAL_ONLY_NO_ACCOUNT_ORDERS`，不声称与原账户收益相同。实时按同一策略绑定读取前序名单，在发布事务内复核前序身份；历史按自身已持久化前序状态恢复。
5. 新历史请求使用 `advisory_historical_range_list_semantics_v3`，含 `advisory_recommendation_signal_v1` 和跟踪规则。旧 v2 的规范 payload/hash 和执行分流保留，既有23日结果和失败回执不覆盖。日常新名单把规则版本和源状态摘要写入原发布回执；旧发布快照未声明新版本时继续按 legacy 恢复。目标日参考结算待完成不能阻断新信号名单的发布，结算本身仍保留原可见状态。
6. 收盘任务仅按决策截止日当时已知的停牌和价格事实判断，不读取未来目标日数据。市场输入批量读取并复用全局停牌判定；工作台滚动不新增行情请求，范围外跟踪按原有懒加载读取。飞书复用现有卡片和电子表格，增补暂停/退出待执行中文状态，不改既有通知的幂等键、频道或已发送原件。

| 规则 | 实现 | 验收证据 | 结论 |
|---|---|---|---|
| S1 停牌释放名额、必要补位不受5席限制 | `advisory_signal_policy`、公共转换引擎 | `test_signal_recommendation_lifecycle.py`；`test_signal_recommendation_native_dev.py` | 直接回归与 DEV 通过 |
| S2 20日仅复核，强信号锚和计数不重置 | 公共转换引擎、名单回执 `time_review` | `test_strong_signal_at_twenty_days_retains_episode_anchor_and_counts` | 直接回归通过 |
| S3 暂停跟踪、无报价不假定成交、复牌新段 | 历史投影、已有 episode/JSON 合同 | `test_historical_adapter_paused_state_roundtrip_and_resume_has_new_episode` | 三日状态与序列化回归通过 |
| S4 R2719 自身成员、五角色和源身份保留 | `advisory_account_decision.signal`、正式与历史入口 | `test_signal_history_real_receipt.py`；artifact:X:/AIstock_temp/ADVISORY/BUG-2308/real-role-signal-acceptance-02.json | 真实封存完整预测块和同对三GAT复用验证通过；零新增模型调用 |
| S5 发布持久化、精确重试与回滚 | 正式名单构建、现有发布事务 | artifact:X:/AIstock_temp/ADVISORY/BUG-2308/dev-roundtrip-06.json | 现有 DEV 两日名单读回与独立回滚确认通过；不等同生产启用 |
| S6 旧合同隔离、原件不改写 | v2/v3 版本分流、原回执只读 | artifact:X:/AIstock_temp/ADVISORY/BUG-2308/legacy-compatibility.json | 与已发布 0eac771f6 的 v2 名单及 episode 哈希一致 |
| S7 页面/通知和实际运行加载 | 工作台原有范围外分组、共享通知展示 | 本 BUG 的直接回归与当前 HEAD CI；重启后按 runtime contract 验证 | 源码门禁与用户重启验收分别报告 |

以上为修复验收范围，不表示新口径全年回放、生产日常荐股或通知自然事件已经验收。后台重启仍由用户执行；源码合入后通过新请求身份接续历史研究，不改写旧批次。

来源、包、运行版本和荐股／模拟盘启用分别记录。DEV 已登记 `pkg_r2719_db312fff3648e819243e59b5`，状态 `DRAFT`。包资产和原回执受资产账保护。运行版本可停用或退役，保留来源和既有原账；已有策略包不改绑。新代码先 DEV 验证，源码合入后采用既有运行加载流程。自动荐股与模拟盘启用需要绑定当前账户的原生输入准备与执行入口，部署时以真实启用回执记录。

## 风险

将两个 LSTM 取平均、把图差直接并入主分、从旧账取持仓代替当日运行账户，以及用新增全池评分填补原字段，会改变预定口径。图与广度的数据依赖跟随实际信号日期。输入缺失记录到回执，按已冻结语义处理；必需身份无法核验时不能输出正式决策。

## 生产门禁

生产库 DDL/DML 依项目标准检查现有工作流。`backend/migrations/strategy_pkg_verified_qe_replay_source_20261202.sql` 扩充来源枚举，已有列和已有来源保留。未登记新来源前可还原原枚举，登记后保持兼容类型并使用既有版本退役流程。源提交、DEV、正式登记和运行启用各自读回。服务重启由用户负责。
