# HMM 演进与风险管理系统总体蓝图（唯一产品目标权威）

> **版本**：v3.34
> **初始日期**：2026-07-16
> **修订日期**：2026-11-25
> **维护范围**：HMM Evolution；不接管QE、Selection、Paper、Advisory或数据生产
> **2026-11-25 当前方向（§7）**　继续按实际占用现金的买单检验行业轮动。两本历史账户只有两个日期能比较每日首个完整子单选择，正式预测期无交集。同模型历史接续分改变其中一天的排序；与原清仓目标联动后该账户扣费多得 231.10 元。该结果保留为机制样例，现有样本不支持修改评分或新开 QE。
> **2026-11-24 方向快照（§7）**　持有旧仓时，核对持仓风险按预计留存本金排序，核对次日新钱投向按行业内正买入需求排序。后一用途在两本 LocalSIM 历史账的 371 个有效账户日覆盖了 331 次真实行业买入。季度 M1 在该用途只提示两个交易日，照提示少买会错过原买单收益。交付两种离线人工复核选择，自动交易沿用原规则，QE 新实验预算为零。
> **2026-11-23 方向快照（§7）**　保留原个股评分、行业趋势持仓及退出对照。正式三态 HMM 转入衰退后提前退出，在 965 个完整行业篮子中，扣费结果低于原趋势持有 48.14 bp。持仓复核优先看次日预计保留的旧仓，季度行业风险概率只作人工参考。当前没有可晋升的评分或退出模型，QE 新实验预算为零。
> **2026-11-20 方向快照（§1.45）**　行业收益研究优先考察申万 L2 上涨状态的持续与退出。近期业务参考优先核实可供人工选包的大盘状态覆盖。异常市场量能列为 L2 风险研究候选。此次修订记录研究取舍及消费者分工，模型训练、QE 验证与实际采用均须按对应版本另行确定。
> **2026-11-18 四规则接收结论（历史快照）**：§1.44已接收共同候选池A/B/C/D完整564日四账户及因子逐股/行业归因，不再等待该研究或QE。保留原ID1262代表选择用途B作为研究比较基准，D暂不替换B：B−A净收益改善18.148个百分点主要来自下跌少亏；D−B只改善2.542个百分点，却增加回撤3.205个百分点和费用90,554.93元，六阶段回撤均更深。四账户全期净收益仍负，上涨盈利目标未达成；这是外部确定性用途证据，不是HMM预测增益、模型失败或经济成果。§1.42原停止取舍及§1.43两批历史结果保持；本轮没有足以新立项的HMM依据，以方向取舍和必要蓝图同步结束，不追加模型、fit、推理、QE、DB/数据集/profile/其他模块/服务/依赖/生产动作。
> **2026-11-17方向取舍（历史快照）**：已完成用户要求的“方向取舍＋必要后继设计”零fit连续包。结论是结束当前10日成员损失路线的机械扩展，暂无新的已立项模型或fit合同；不把E21、M、N、S/W的停止反复改写为下一个字段/算法待办。终极目标仍为申万L2轮动与有合理机会成本的降险；后续优先回答真实行业配置价值，而不是再证明风险模型合法。既有20/60日行业趋势基准由其他研究窗口交付；所读QE交付快照为消费者#7282已合入、两账户未提交，不代报其即时运行态。HMM不复制研究、不代提交、不把外部毛参与当自身收益成果。§1.42/§7为当时投入取舍，E21正式结果及全部历史保持。没有新模型详细设计不是漏交：本轮未找到足以独立立项的新问题，不为保持研发数量制造候选。无fit、推理、QE提交、DB/数据集/profile/服务/依赖/生产动作。
> **2026-11-14 E21正式终态（历史保留）**：盈利增长E21/匹配C20按批准的L2-EARNINGS-INFORMATION-D1～D6完整完成，终态`STOP_NO_INCREMENTAL_VALUE_REFERENCE`。源码#7258合入8ad642719…、完整文件/共同TRAIN预检PASS、12/12 fits及双process模型/142×131预测/事前分组封存完成；132成熟日J=−0.5939238bp/10日固定预算参考，95% HAC区间[−1.4017496,+0.2139020]bp，复权J同负。按原J>0条件结束本组合，不追加fit或新QE，不以正loss IC、局部队列改善或流程PASS冒充收益。§1.41及直接设计§11保留精确结果；旧N/C/S/W/M/VIX及完整历史保留，无DB/数据集/profile/服务/依赖/生产动作。
> **2026-11-13来源资格历史状态**：按用户批准的后继连续任务，L2经营业绩披露新信息P0已完成，状态`P0_COMPLETE_RESEARCH_INPUT_NOT_READY`；当时43项文件/时钟核验通过，但release没有原始财务事件，旧source-only投影仅至2026-02-02生效且缺原始盈利数值/逐版本捕获信息。当时最小后继为通用raw财务事件共享包，HMM自行验证后再形成唯一设计；不fit/推理、不启动QE。此为当时输入未准备，不是新信息已被证伪；§1.40保留历史，不覆盖11/14当前状态。
> **2026-11-13 N正式终态（历史保留）**：唯一N按批准的L2-MEMBER-NONLINEAR-D1～D6完整完成，终态`STOP_NO_INCREMENTAL_VALUE_REFERENCE`。源码#7234合入e3920b5a…、完整文件预检PASS、6/6 fits、双process模型/142×131预测及事前分组封存、原生/复权J评价均完成。132日同预算主J=−22.2849551bp；N对无排序同敞口X也负，未修复原20D/目标变换的价值不足。按原>0规则停止该精确组合，不追加fit/候选、翻转score或交新QE；原C/S/W/M/VIX终态及全部资产保持。结果以§1.39及N设计§11.1为准；canonical backend-main分类保留，不宣称线上运行态验收。
> **2026-11-12融资研究终态（历史保留）**：单一融资余额信息M已按L2-MARGIN-INFORMATION-D1～D6完整完成，终态`STOP_NO_INCREMENTAL_VALUE_REFERENCE`。源码#7228已合入133cf8bbc…，正式clean HEAD=3899adf305be588e56438cfebee7f08b1f12e644；完整文件/共同TRAIN预检PASS、12/12 fits、双process模型及142×131预测/事前分组封存均完成。132成熟日同预算增量避损减错过上涨J=−0.2023829bp/10日参考，HAC 95%区间[−1.2636535,+0.8588877]bp；M−C20损失IC=−0.0003537，复权敏感性J仍负。区间跨零，不等于严格证伪所有融资信息，但本轮J点估计未达>0，按原合同停止，不追加fit/字段/lag/候选或新QE，不以合法性/资产/正loss IC冒充经济增量。原C/S/W/VIX、旧消费者、candidate/active均保持；精确结果见§1.37及融资设计§11，无DB/数据集/profile/服务动作，无需重启。
> **2026-11-11经济口径取舍（历史保留）**：S/W均已按原合同STOP，预算分别10/10、6/6，不追加同路线候选。随后用户批准的零fit经济口径与后继取舍包已完成：同一10月release、固定成员/权重、冻结W/S/负C下，复权收盘及当日开盘锚点均未推翻负排序；132日W IC分别−0.0760894/−0.0761891，S仍负。原生与复权行业收益排序平均相关0.9943163；口径差异真实，但不能据此称已找到修复根因或直接重训。旧新买队列是固定10日收益参考，不是实际成交净收益。该轮未提出无新依据的候选，未发新QE请求或扩生产链；经济目标不变，所有旧模型/资产/消费者和历史保持。原结果见§1.34及W直接设计§11，数据库/数据集/profile/服务动作0，无需重启。
> **2026-11-11 W研究终态（历史保留）**：唯一W已按批准合同完成源码#7201、完整载体预检、6/6 fit、双process完整142×131预测及评价，执行clean HEAD=19af33c96389a2e4047d13948a4b3b32833483b6。132共同日W/S/负C的L2 IC=−0.0746599/−0.0341349/+0.0681971；W−负C=−0.1428570。固定新买114日W IC=+0.0100383，但对负C仍−0.0587751，不能挑局部改善交QE。1,380项零fit算术复核通过，终态STOP_NO_INCREMENTAL_ORDERING，按原规则结束当前20D/Ridge目标变换路线，不追加fit/候选或反转分数。S/C/VIX全部旧结果保持，不默认采用或接荐股/LocalSIM。数据库/数据集/profile/服务动作0，无需重启；原研究以§1.33及W直接设计§11为准，不以源码/资产或区间认证经济成果。
> **2026-11-10归因/设计历史快照**：零fit失败归因已完成：原S的TRAIN内同日排序IC约0.052～0.061，但同日去均值R²约−0.002～+0.005；原始总R²为正且预测方差相当部分来自日期间共同变化。支持一个目标适配假设，不能证明中心化必有效或机制漂移。当时提出唯一[同日目标对齐W设计](hmm_evolution_phase2_l2_within_date_member_return_detailed_design_20261110.md)，精确合同/6-fit待批准，源码/训练未开始，不恢复旧候选、不自动交QE。S的STOP及10/10预算、旧C/VIX全部历史保持；只读已冻结载体、2,340项算术复核，该轮fit/数据库/数据集/profile/服务动作均0。原S正式结果保留于下条及直接设计§11.1，不以诊断冒称修复或经济成果。
> **2026-11-09研究终态（历史保留）**：L2固定成员有符号收益S研究包已完成，终态`STOP_NO_INCREMENTAL_ORDERING`。按批准合同完成三季度file-only预检、10/10新增fit、双fresh-process模型与完整142日×131预测封存及评价；正式HEAD=8f0a44dad48497ef5ce2cdaa0ded54831e56d684。132个成熟共同日S收益IC=−0.0341349，负C=+0.0681971，差−0.1023320；固定新买队列114共同日差−0.0929411。误差及高低组参考也未改善，停止本精确组合，不追加fit、反转分数、挑季度或安排新QE。不将源码/资产交付当经济成果，也不把此结果外推为所有HMM/非线性/信息集不可行。旧C、VIX及全部历史终态保持；该精确研究以§1.32及[直接设计§11.1](hmm_evolution_phase2_l2_signed_member_return_detailed_design_20261109.md)为准。该轮数据库/数据集/profile/服务动作均0，无需为此研究重启。
> **2026-11-09持仓参考终态（历史保留）**：成员损失C六账户及VIX短期队列诊断已结束；后继“L2已有持仓五日风险处理参考”也已完成。批准设计#7163、源码#7165已合入，唯一零fit参考19个共同episode×3seed=57事件可估值，独立算术路径8,468项核对通过。主展示10bp下R相对不减仓B平均−0.0408657个百分点/事件，相对同开盘减仓金额X仅+0.0002019个百分点；零成本R−B也为负。终态`STOP_NO_INCREMENTAL_CASE`：不追加调参/fit/推断，不安排新QE账户，不采用生产。不是账户收益或全部HMM无效的证明；历史publication/分类与执行限制保持。全部历史、142×131资产、原20维/季度/10日模型及8/8＋4/4预算不变。该精确组合以§1.31及直接设计§12为准；下方日期状态均为历史快照。
> **2026-11-07当前执行权威**：研发收敛到“固定版本在明确场景中是否值得采用”，不再以结构合法、资产交付或更多诊断替代经济价值。成员损失C仍为待QE对照的研究候选：原8/8及Q4 4/4 fits已完成，142日×131资产已交，禁止追加fit或改公式等待结果。已完成错误归因显示C高20%组覆盖25.32%成熟样本，却只承载24.46%亏损标签幅度及36.03%上涨幅度，不能据此硬禁买；这些标签统计不是账户收益。最新QE回执（11/7 00:25上海）显示AF桥接合同文档完成、正式准入/完整Composer及B0/C六账户仍待QE，HMM无补交资产任务。官方11/6观察已合法留存，但最早11/9 as-of、11/10 decision；届时才做一次有界C零fit实时验证，不提前回填或以旧风险模型代验。当前任务合并为§7的一包：接续既定经济对照＋合法实时输入验证→提出采用、单一有据修订或结束该精确组合的取舍；缺新结果/未到合法日期就明确pending，不扩模型或重复旧分析。详见§1.28，以下日期状态均为历史记录。
> **2026-11-06当前执行权威**：成员损失原8/8与Q4新4/4 fits均完成、预算耗尽，源码#7037已合入；不重跑或追加候选。10月底新release已交付C的142日×131=18,602行版本化文件；固定真实新买队列重核99日C−B亏损Rank IC=+0.045903，与旧同队列结果一致，不把数据更新称为模型提升。9/30及10/08两个决策点完成真实数据库只读/文件共同核验证，双fresh-process一致，但不是全142日数据库或当前在线验收。BUG-2177完成审计已由HMM复验通过，剩余在线问题是官方分类观察时效，不能仅凭4,918只股票集合相同延长旧authority。零fit机制诊断支持保留C进入既定QE对照，但控制原AF后并非三个seed都改善；经济价值仍未证明，不直接禁买或套1-p。新QE六账户在已取得回执中尚未启动，QE负责AF/准入/账户，HMM不代提交；不把线上分类问题传导为冻结文件交付阻断。历史回溯分类、7个Q4成熟日/10日未成熟及无生产采用边界保持。详见§1.27及[新release/Q4设计](hmm_evolution_phase2_l2_member_release_q4_detailed_design_20261106.md)§11.1。以下较早“当前”均为历史快照，不覆盖本条。
> **2026-11-02当前执行权威**：自然新买六账户及后续真实股票诊断均已完成，弱正增量不支持推广。成员损失C候选与配对组合B控制的设计已随#7008合入；源码已实施、两轮审修及正式文件prepare完成，源码PR #7013待交付。保持申万L2、20D、季度和10D；2目标×2季度×双process总预算8 fits，当前实际0/8，模型和效果尚未产生。旧4-fit及QE结果不重做、不覆盖。正式reader保留日内停牌但有真实收盘的as-of成员，必要端点全天停牌时仅该标签合法NA，不阻断全模型；未知缺失仍明确失败。首轮失效provider文件路径已通过显式同hash绑定解决，不是数据缺口。本轮无QE任务、数据集/profile改动或生产/服务动作。当前状态与停止边界见§1.26/§7和[成员损失设计](hmm_evolution_phase2_l2_member_loss_detailed_design_20261102.md)。以下较早“当前”均为历史快照，不覆盖本条。
> **2026-11-01收尾历史快照**：自然新买消费`QE-L2-LOSS-NATURAL-ENTRY-V1` D1～D10已获批；#6974已合入并实际加载，`qe_20261031_230850_1838`六账户完整125日全部完成。HMM已完成预算、原生成交/持仓/费用及分段分析：R-entry相对同一确定性B0平均净收益+0.069611个百分点、MDD幅度少0.022462个百分点；两臂名单相同，无额外已有持仓买单，但增量弱且7月贡献约77.95%，不支持晋升或立即追加调参/实验。当时收敛为结果交付，不再等待QE批准/回放；无新增fit、推理、数据库或服务动作，荐股/LocalSIM未采用。详见§1.25及[自然新买收尾报告](../analysis/hmm_l2_natural_entry_closeout_20261101.md)；本次§1.26只追加新的可检验问题，不回写旧结果或资产。
> **2026-10-31依赖历史快照（已被§1.25取代）**：QE确定性修复后的8个回放账户及两组跨节点技术核验均已完成；HMM已独立复算API净值/分段。它们是Top20因子对照，不是HMM增量验证。下述唯一自然新买预算提案可交QE确认最小接线，不再等待这8个账户；新公式尚未批准、新HMM六账户未提交，原历史结论保持。见§1.24及归因报告§5.5。
> **2026-10-30执行历史快照（非当前指令）**：季度M0/M1及QE十五账户、唯一损失幅度候选4/4 fits、125日完整预测和历史有界双入口均已完成，不重跑。QE已批准的`QE-L2-LOSS-RELATIVE-ALLOCATION-V1` D1～D10及B*/R六账户也已完成并入仓。R相对B*三seed扣费收益均改善、平均+0.130934个百分点，但B*/R整体仍弱于原B，不晋升。HMM已完成九本现有账本零fit归因及冻结源码/自然新买/费用路径分析：B*多出已有持仓调仓，亦存在并列与路径变化，不能归因于单一因素。分析与唯一“自然新买预算内调权”提案由HMM本窗口负责；QE负责必要的业务接线和新实验，不再被要求重复归因。新公式/源码/六账户仅提案，未获本蓝图自动批准。本窗口不新增fit/推理、调κ、换模型或启动QE；荐股/LocalSIM不启用截止9月30日的季度模型。本次仅分析及文档，清理、生产和服务操作未执行。详见§1.22～§1.24/§7及[账本归因报告](../analysis/hmm_l2_relative_allocation_attribution_20261030.md)。下方较早日期的“当前/P0/待办”属于当时快照，不覆盖本条。
> **2026-10-26历史执行优先级（已由2026-10-29两包取代，保留当时原文）**：P0为同一20维L2风险模型的季度滚动更新与冻结模型对照、版本化双入口；P1由QE执行连续行业风险预算的真实组合验证；P2由HMM及对应owner闭合荐股/模拟盘日常消费。当前H1已完成125日六账户：风险AUC约0.763，禁买平均收益差约−0.68个百分点、MDD幅度改善约0.89个百分点；不能再称QE首次验证未开始。近期风险预算优先，L2轮动长期目标保留，个股重排序后置。新模型、用法和现金敞口效应分别比较。详见[hmm_evolution_phase2_l2_risk_rolling_delivery_detailed_design_20261026.md](hmm_evolution_phase2_l2_risk_rolling_delivery_detailed_design_20261026.md)；用户已批准连续执行，源码/训练/外模块/生产状态分别报告。
> **已记录成果（历史验收保留，当前只读核对见§1.5）**：Phase 0/1已完成历史验收。G2-A v1.6已经完成正式双fresh-process零fit development、生产OOF authority reclosure、`2026-08-31/as-of 2026-08-28`真实31-sector单日写入、repository/API/UI readback及用户重启后的runtime验证；mean Rank IC=`0.039580909571655214`，当前为`AVAILABLE_EXPERIMENTAL / RESEARCH_PREDICTION_AVAILABLE_FORWARD_UNCONFIRMED / INSUFFICIENT / PENDING_INSUFFICIENT_POWER / NOT_AVAILABLE`。G2-B `risk_L1`也已完成源码、正式双fresh-process 12/12 fits、19,220行生产OOF、独立表/API/UI及重启后runtime验证；其research surface为`AVAILABLE_EXPERIMENTAL`，但precision lift=`0.05844358555076558 < 0.10`、recall=`0.34237132352941174 >= 0.25`，因此capability/advisory仍为`NOT_AVAILABLE`。两者tail均未读取，不得冒充forward-confirmed advisory。
> **截至2026-10-18的方向/任务历史快照（非当前待办）**：后续统一申万L2，目标仍是可用且可证明经济价值的轮动与独立风险信号。历史模型/新窗口结果保留于§1.10～§1.19，不重复旧实验。QE历史回测使用共享冻结文件；未来荐股/模拟盘日度预测使用数据库截至T收盘的完整事实，生效于canonical下一交易日T+1。两模式复用已批准核心但不混身份，数据更新不改权重、不自动重训、不要求月度迁移。指定快照日度job/发布/登记、订阅及共享调度已完成实际新job读回；Selection合法no-overlay兼容已重启验证，尚不等于真实荐股/模拟盘运行。§1.18持有期参照包已形成103/103日完整、零fit零新推断的连续预算风险/收益/成本取舍，源码#6289已合入e42d8152；不自动采用、不改训练观察域或旧结果。§1.19指定日期文件推断#6291已合入；当前P0为§1.20同一包扩展既有风险repository/API/UI接受显式新日期run，保留原424日研究及未评价效果状态，不等待九月数据或新平台，不冒称数据库实时模型已接通。L1历史兼容保持，轮动UI前10＋后10、自定义总数≤30，计算/消费保持完整合格L2；不为记录重启或整理旧证据。
> **2026-10-03 formal executor核验历史快照**：最终v17 formal executor已完成双fresh-process **5184/5184 fits**；autocycle L1/L2的train-only D5均选seed47，原D6为29/31、121/131，legacy两个层级无完整D5候选。原全grid仍`d3_d6_accepted=false/ready=false`。另一方面，2026-10-03实时只读L2 API确认既有资金流基线mean Rank IC=`0.02973212294698707`，358个有效评价日、coverage通过，开发期效果合格；HAC区间跨零，当日`research_surface_status=NOT_AVAILABLE/advisory_status=NOT_AVAILABLE`。10 月 7 日的浏览器验收见下表。2026-09-22输入阻断仅是历史；不同模型、输入和窗口的结果不可混写。
> **历史生产动作**：G2-A v1.6、G2-B risk_L1及独立risk_L2的生产DDL/DML、产品receipt绑定和用户重启后runtime验证均已按各自明确授权完成。risk_L2为HMM自有两表55,544行，未修改其他业务表。本次蓝图同步不执行新的DDL/DML、依赖安装、runtime activation或进程控制。

> **2026-10-21任务历史增量**：上述§1.20是10月18日的产品任务快照；本次主线为§1.21同一冻结独立L2风险模型的数据集/数据库双入口及消费者交接。旧快照的日更与新版L2双入口分别验收，不拿旧`preset_A`能力证明新版已可用于QE、荐股或模拟盘。

> **研究读回及源码**：已批准C-008-L2-D6-PERSISTENT-RC-A和C-008-L2-INDEPENDENT-A；全131行业zero-refit读回127/131语义有效，seed47及原模型hash不变，4项1～3日稀有状态仍不足。#5325已合入`f49ebc600ac0cb4d52689443ed2bb304e29b01e4`；效果设计#5326已合入`a9ef958d2d3f19a46b8119d9f499a9fe3c7d418a`，效果源码#5345已合入`369e6c6a6a04ad0ea72a024cc3fb990dc4f31823`。原acceptance不回写，语义通过不推导经济有效；此前起草时的PR状态只作历史。
>
> **2026-10-09记录的模型结果与任务状态（历史快照）**：原HMM/R1不足；独立L2风险lift=0.1174667、recall=0.4121112达到development要求，已有55,544行研究产品历史验收。原风险消费411/423日paired、12日合法NA、7块未证明净增益，双日确认相对即时政策七块MDD均更差。四特征rank与return均研究合格；§1.12正式参考回放16/16路径完整，但20个全期配对HAC区间均跨零，仍无可信经济增量。原rank生产surface=AVAILABLE_EXPERIMENTAL、advisory=NOT_AVAILABLE；return只文件交付。当时P0同步已完成、P1/P2尚未执行；这不是当前待办。新窗口已形成§1.15正式终态，当前消费工程见§1.16；不重跑、不将页面或正IC冒称QE收益。

## 1. 执行摘要

### 1.0 权威、终极目标与边界

本文件是HMM Evolution Phase 0～3的**唯一产品目标蓝图**；唯一开发规范仍为
`docs/standards/aistock_development_standard_v1.5_20260523.md`。详细设计展开蓝图的业务目标、语义与验收，不得以实现方便为由新增产品目标、迁移业务逻辑或改变优先级。冲突先修订蓝图；数值和算法身份由对应已批准F2精确合同确定。

**终极目标是预测申万二级行业的未来相对强弱与风险，交付可用的L2板块轮动排序及风险提示，并将经对应场景验证的结果作为版本化可选项服务QE、荐股与模拟盘。**
研发价值以“某一明确场景中，一个可选版本相对匹配基线的成本后收益增量或损失减少及其代价”衡量。两目标分别验证：收益型候选报告净收益、回撤与成本；风险型候选报告损失减少、敞口、错过上涨及换手成本，不要求每个模型同时改善所有指标。效果不足可以形成真实终态，但结构通过率、fit/PR数量、生产写入行数不计作经济增益。保留因果、身份、数值和真实缺失保护，不以用户希望有成果为由制造通过。

2026-11-18的四规则接收与历史投入取舍见§1.42～§1.44，后续方向见§1.45：当前成员损失及其机械扩展不再追加研究；原两批趋势账户、共同池四规则账户及其因子归因均已完成，不再列为待提交/待结果。共同池B相对A有防守改善，但不证明行业上涨盈利；D的额外上涨参与伴随更深回撤，暂不替换B。剩余业务问题是如何事前区分值得参与的L2上涨与持续/退出状态，本批代表选择不能回答；现有结果也未提供新的事前信息依据，故不据此强造HMM/jump合同或恢复旧S/W/N。HMM保留原ID1262用途作为研究比较基准，不接管因子选择或QE执行。终极轮动及有合理机会成本的降险目标、旧能力与消费者保持；没有新模型、消费公式或训练任务，也不把外部基准盈利设为所有后继研究的前置门。
近期先以历史因果回放验证预测效果，再决定相应场景采用，不要求等待新日行情积累来做历史经济评价；无生产副作用的实时输入/零fit技术验证可以在合法日期具备后有界完成，但不能冒充经济通过。2026-10-04曾将QE场景验证后置；2026-10-26已完成H1，至11/8既定成员损失C自然新买六账户及HMM直接分析也已完成，不支持该组合晋升。11/9已完成外部短期上下文及唯一L2持仓规则的零fit取舍，当前精确组合停止，不扩展模型搜索或自动提交QE；后续独立的新信息/目标必须先形成有据的单一问题，真正的新账户仍由QE owner执行。已有31-sector工作台、v1.6研究能力与risk_L1实验展示面保持原始身份，不计作L2完成度。A已有独立L2资金流基线结果，冻结HMM与匹配基线比较也已完成，HMM当前效果不足；旧L2 HMM历史结果保留，不为新风险模型再验证旧版本。L2风险与轮动各自验收，不恢复“所有层级/所有family必须一起成功”的系统级合取。

数据自动延伸是现有版本的消费能力，不是新的模型研究方向：QE按兼容冻结release延伸合法历史系数，荐股/模拟盘按数据库收盘事实产生下一交易日输出。历史效果验证和日度工程验证各自成立，不互相冒充；本次设计不提前将研究输出接入交易，也不要求恢复QE正式实验才能修复已确认的输入/触发缺口。

2026-11-09后继P0提出的同固定成员/权重有符号收益问题已按§1.32精确合同完成研究并停止；它直接检验旧风险模型未表达的上涨机会，仍未取得可供新QE采用的排序增量。11/10零fit归因形成§1.33一个目标适配假设，11/11唯一同日损失W已按批准完整完成6/6 fit并停止，未带来排序增量，不重开S预算。既有4维官方行业收益、20维成员C及VIX结果保持，不以失败否定所有模型；也不以TRAIN乐观IC或新文档计作经济进展。当前20D/Ridge目标变换扩展结束，不继续机械换标签/seed/中心方法；终极L2轮动/风险及场景价值目标不改。

- 今后所有新增HMM研究的`estimation_unit=L2`、`prediction_unit=L2`、`product_presentation_unit=L2`；个股是PIT聚合输入和消费者对象，在 L2 模型中，L1/市场仅可作为批准版本所需的辅助context，不形成独立新研究目标，均不能代替L2输出。允许共享模型或直接信号，不要求每个L2独立训练三态HMM；禁止将同一L1分数复制给其下L2后冒充L2预测。
- 轮动与风险是两个独立L2能力；market context不是额外必交模型。既有`rotation_L1|risk_L1`保留历史状态；L2源码、模型验收、效果及产品交付分别记录，不凭本轮formal结构结果更新未经复验的产品状态。当前整体完成目标由L2轮动、L2风险及各目标场景实际验收分别核算，不再要求L1再演进成功作为L2或`FULL_READY`前置；任一能力可独立交付，不能冒充其他能力完成。
- 训练安全按模型类检查：GBDT检查数值、树结构、输入和复现；HMM/jump的covariance、posterior或隐状态规则只用于实际采用该结构的component，不能成为所有预测器的共同门。
- A线在当日完整合格L2截面评价样本外排序或风险识别；B线评价固定消费场景相对无辅助/旧版本的增量。不得只用UI前后展示子集计算Rank IC，不得用A的Rank IC门替代B的成本后增量合同，也不得由QE收益改善推导独立预测能力；数值安全、coverage、效果与工程完成分别验证，不要求单窗口逐sector三态普查。
- v1.6是零fit确定性L1资金流排序，不使用HMM/jump；它提供L2首个基线的研究依据，不提供L2效果证明。旧QE L2 HMM只作显式比较对象。HMM、确定性信号与共享模型按适用场景比较，不按名称、新旧或复杂度预选胜者；G2-B v1的precision失败保留，不外推为L2风险无效。
- 当前已部署Phase 2输出保持research/advisory-only，不改变任何现有`can_buy`、订单、持仓或调仓行为。B线获批方向允许设计显式选版本的历史实验消费；实际源码、实验和消费公式仍需对应详细合同及执行授权。生产接入另行处理，不能借研究接入改变运行中的QE、荐股或模拟盘。
- 用户于2026-10-03再次明确：正常停牌、行业持续上涨/下跌、市场行情差、窗口末端状态尚未退出等自然现象不能仅因现象本身成为模型失败理由。必须分别判断数据合同是否合法、证据是否充足及预测是否有效；不降低真实数值安全和效果要求，也不保证所有模型通过。具体执行边界见§4.5。

### 1.1 Background（背景）、当前事实与问题归因

下表保留v2.58已记录的研发结果与当时的状态边界；本次是方向修订，不重新宣称每项历史runtime仍是当前运行版本。新增L2待办以§3/§7/§11为准。

| 层面 | 已完成/已知事实 | 未完成或不能推出的结论 |
|---|---|---|
| Phase 0/1 | 数据隔离、离线评估、批量推荐、演进实验室API/UI与独立worker已有历史真实验收 | 不等于Phase 2已交付；本次不重新检查历史运行健康 |
| 旧QE HMM辅助 | 用户确认旧版本曾有正向观察；三臂设计§2.4记录无HMM/旧HMM年化约0.462117/0.475617、最大回撤约-0.165808/-0.155894，现有QE可显式选版本 | 同记录的22,150条signal股票/日期/rank/目标权重/持仓相同，日收益却441行不同；目前只是有归因疑点的历史观察，不算HMM独立增益。B需匹配raw prediction、执行、成本与窗口，不重建旧实验账本 |
| 旧Phase 2候选 | 旧B3、P2-3、P2-4、HR1、RW1保持各自已记录终态 | 不能合并称为“所有模型都失败”；结构失败、效果不足、低功效与输入错误不是同一原因 |
| direct-v2输入 | 正式reader支持显式v3 root、同release SW L1/CSI300、PIT与typed missing；development bundle已真实回读 | 输入通过不证明特征可预测性；不能把2026-08-31数据当成此后每日新数据 |
| G2-A v1.2 | 17/39 fits；15个battery fits后选10D，首个GBDT因旧20日叶minimum停止；tail未读 | 终态是`STRUCTURAL_ACCEPTANCE_FAILED`，不是GBDT预测效果失败 |
| G2-A v1.3 | 正式39/39 fits、10D、双fresh-process一致；生产19,220行OOF与真实API/UI已验证 | mean Rank IC 0.013514低于MBE 0.02；tail未读，capability/advisory均NOT_AVAILABLE，不允许新增日度预测 |
| G2-A v1.4唯一候选 | 固定merge上正式24/24 fits、双fresh-process一致；10D mean Rank IC `0.019775251189846643`，较v1.3增加`0.006261227443644525`；coverage和叶日期合同通过 | 仍低于MBE 0.02，tail-access=false、tail未读；增量的paired HAC t=`0.9734158036557933`仅作诊断，不构成promotion gate或显著改善声明 |
| G2-A v1.5 rank-target | 正式24/24 fits、双fresh-process一致；mean Rank IC `0.015767451084082496` | 低于MBE且较v1.4下降`0.004007800105764147`，tail未读；rank标签方向按预注册合同终止 |
| G2-A v1.6唯一候选 | 固定源码完成正式双fresh-process零fit development；620日/19,220行，mean Rank IC `0.039580909571655214`、HAC区间 `[0.0013856051597341199,0.07777621398357631]`、coverage和复现通过；生产已完成OOF reclosure及`2026-08-31`单日31-sector写入，重启后API/UI通过 | 达到既有MBE并形成未forward确认research capability；tail仍未读取、forward功效不足、advisory仍NOT_AVAILABLE。当前release只覆盖至2026-08-31，不能冒充此后每日数据已就绪 |
| G2-B risk_L1唯一v1候选 | 固定merge `70c6d37bf74355b51fffaa5c4dcd1cf905c2e65f`完成双fresh-process 12/12 fits；620日/19,220行、31-sector每日完整，复现与结构通过；precision lift=`0.05844358555076558`、recall=`0.34237132352941174`；生产DDL/DML、API/UI和重启后readback通过 | recall达到0.25但precision lift未达到0.10，故仅`AVAILABLE_EXPERIMENTAL`，capability/forward/advisory均未建立；tail未读，不得自动调阈值、换模型或生成新日风险能力 |
| 产品完成语义 | design/source/production/runtime已分别闭合rotation_L1 research capability和risk_L1 experimental surface；页面直接展示各自development、forward与advisory状态 | 单日真实运行不等于自动日更新或forward通过；risk页面真实可见也不等于风险模型有效。旧G2-C仅证明文件release覆盖范围内的逐日消费；当前数据库T→T+1方向见§2.6，不能要求月度QE数据集承担未来每日行情入口 |
| 当前formal executor / 最终v17 | 2026-10-03正式5184 fits完成，双process一致；autocycle L2的selected-only D6为121/131，10个未通过行业均O/U/E=182且availability events=0 | 旧全grid合同仍未通过；不能把10项结构证据失败归因为正常停牌或基础数据缺失，也不能将121项结构通过宣称预测有效。后续L2-only修订不追认旧合同通过 |
| L2资金流基线／本轮API实读 | run=`2657778e7c4c3e376874d7290897dc42d99f3ee05a9fa7bc8c36a2cddf817505`；368个decision/358个有效IC日，mean Rank IC=`0.02973212294698707`、HAC区间`[-0.005748738480015222,0.06521298437398935]`；`DEVELOPMENT_EFFECT_QUALIFIED` | 三块IC为0.06161554/0.01977263/0.00367160，点估计走弱但不单凭此证明机制时变。2026-03-31为131目录/130可用；2026-10-07 既有资金流产品通过历史日期、API 和真实浏览器验收，surface=`AVAILABLE_EXPERIMENTAL`，forward=`NOT_STARTED`，advisory=`NOT_AVAILABLE`。详见 L2 轮动 P0 直接设计 §7.4 |
| L2冻结HMM校准后效果 | #5345及后续HMM消费者修复已合入；2026-10-04双process一致、0 fits，221个decision、201/201有效IC日；IC=`0.009072776767716752`，coverage=`0.9664605713101447`；同复合标签基线IC=`0.022023310723322743` | 证据/coverage通过但HMM未达0.02；paired HMM-minus-baseline均值`-0.0191879494731156`、95%区间`[-0.10198909371761304,0.06361319477138185]`；不证明谁统计上更优，不是QE/风险效果或新产品上线 |

**研发缓慢的主因不能简化为算力或门禁过高**：过去曾把结构完整性误作产品目标；多次技术准备没有收敛到预测纵切；当前研究计算与产品交付状态又存在混同。另一方面，信号可能弱、样本有限、输入曾有真实缺陷也确实存在。改进是让一次冻结实验回答预测问题，并同时交付真实工程链；不是降低效果阈值保证成功。

### 1.2 完成度的三个口径

- 当前Design Acceptance Matrix保留17个验收项（§11.2另有3行历史原文，不重复计数），F-001～F-010A共11行已verified，`11/17=64.71%`。这是既有基础及Phase 1验收计数，**不是板块预测功能完成了64.71%**。
- Phase 2已记录成果：rotation_L1真实历史OOF与v1.6单日预测已经交付，状态为`AVAILABLE_EXPERIMENTAL / RESEARCH_PREDICTION_AVAILABLE_FORWARD_UNCONFIRMED`；risk_L1真实OOF/API/UI也已交付，但状态为`AVAILABLE_EXPERIMENTAL / NOT_AVAILABLE`。两者`advisory_status=NOT_AVAILABLE`、`FULL_READY=0`；前者是未forward确认的研究预测能力，后者只是诚实的实验展示面。
- L2资金流基线、四特征rank及return版本达到各自development研究门槛；原HMM/R1/两特征Ridge不足。rank研究产品已完成30,392行生产真实API/UI验收；return版本完整实验已结束但文件交付、未上线。两个监督版本的经济增量均未证明。独立L2风险有development价值及历史产品验收，旧消费代价及有限正增量保留。当前成员损失C已交付，QE既定经济对照优先，实时技术验证独立；尚无足够证据支持新模型替代默认策略。模型、产品、场景和实时状态分开，不用文档/fit数量计算业务完成度。

### 1.3 A线既有五轴状态与B线完成责任

| 维度 | 合同与责任 |
|---|---|
| `research_surface_status` | `AVAILABLE_EXPERIMENTAL`必须由真实因果OOF→repository→API→UI及writer/readback完整验证后确认；离线训练只能证明计算前提，不能代报页面可用 |
| `rotation_l1_capability_status` | development达到binding MBE才允许`RESEARCH_PREDICTION_AVAILABLE_FORWARD_UNCONFIRMED`；forward通过才允许`ADVISORY_PREDICTION_AVAILABLE` |
| `risk_l1_research_surface_status` / `risk_l1_capability_status` | 因果OOF、identity、coverage、writer/API/UI和runtime闭合可使surface为`AVAILABLE_EXPERIMENTAL`；只有precision lift与recall两个已批准效果门同时通过才形成未forward确认risk capability。当前实际为`AVAILABLE_EXPERIMENTAL / NOT_AVAILABLE` |
| `forward_power_status` | `UNAVAILABLE|INSUFFICIENT|SUFFICIENT`只描述功效；不淘汰唯一GBDT，不禁止真实research surface |
| `forward_confirmation` | `NOT_STARTED|PENDING_INSUFFICIENT_POWER|PENDING_INCONCLUSIVE|PASSED|FAILED`；使用实际tail统计，不能由fit或MDE推导通过 |
| `advisory_status` | 只有forward正式通过才为`AVAILABLE`；不能由experimental surface或跨零区间推导 |

上述表格保留L1既有运行字段，不能直接重命名为L2。历史`CAPABILITY_AVAILABLE`/四component `FULL_READY`的运行schema不由本文改写；新的L2产品必须按能力和版本显式报告完成状态，L1既有可用标记不能使L2显示可用。未来整体完成语义遵循§1.0，不再绑定L1继续研发。真实OOF研究页须有writer/API/UI验证；模型效果、独立确认和业务增益仍分别报告。

上述五轴是既有A线component的正式运行合同，不是所有模型/场景的全局验收。B线按版本与场景报告相对增量、适用范围和接入状态；其新L2消费的精确指标/阈值与运行schema待直接详细设计；已有版本合同原样保留，不在本次虚构新enum或复用`ADVISORY_PREDICTION_AVAILABLE`冒充通过。历史回放结论与实时验证分别陈述；历史比较不得被称为已完成live forward确认，实时未开始也不抹去合格历史回放的价值。

这里的统计forward确认不要求数据必须在实验启动之后才形成：已有但未参与模型选择的历史区间，在满足既有封存/授权/因果合同后也可用于独立确认；这与真实实时运行验收不同。反复使用过的development不能恢复为未消费tail。本次不更改任何tail边界或读取权限。

### 1.4 反过度工程与非目标

- §7旧模型包、风险产品、两份消费、§1.11～§1.18收益目标/匹配价值/新历史/holding-reference均已有明确终态；记录善后不作离线研究前置，也不重复旧P1/P2。§1.18指定旧快照自动日更已闭合，持有期参照研究已完成；当前§1.29～§1.31/§7也已完成经济取舍和唯一持仓参考，以停止该精确组合结束，不调原报警阈值/确认天数/连续预算公式，不自动加训或换生产模型。新参考精确合同和原资产保留；合法实时验证不为无价值组合扩建生产链。A/B是责任边界，不按adapter、测试、API/UI或复审拆微阶段；不以旧“QE后置”延迟已经批准的场景验证。
- §1.32 S的10-fit及§1.33 W的6-fit单一研究包均完整完成并停止，原预算不重开。W日内损失没有带来全L2及对照增量，结束当前目标变换路线；不重复旧参考、恢复退役链或建立平台，不交新QE。后继只有具体新信息/任务变化或独立新证据支持的单一问题才讨论，不要求先证明必有效，也不自动开训。
- 不建设通用feature store、evidence平台、训练平台、新registry或Phase 3 scheduler；不为了缩短失败日志而弱化因果、typed error或状态不可逆保护。
- 只保留运行必要模型/输入身份、紧凑结果和真实预测。旧实验资产不修改、不搬迁、不重新物化；不为历史证据整理另开任务。
- 历史实验不重复导出数据、查询全历史数据库或为每个fresh process重建同一输入；只读同一最小immutable bundle。数据库日度入口只读对应版本所需、截至T的有界事实及PIT上下文，不为日更另建全历史数据副本。
- 不新增统计、资源预测、研究淘汰或人工审批门；模型合同变化与生产动作仍按既有授权边界处理。
- 一次历史验证回答明确效果问题并交付可使用的结果；允许有目的的回放，不把旧结果复制、历史归档或只生成receipt冒充新验证。不要求为了近期验收增加实时行情、调度器或生产写入。
- 本HMM任务不修改其他业务模块、生产HMM snapshot或既有QE/Paper gate；B的历史消费者实现由对应owner按直接合同交付，生产交易接入仍属后置范围。

### 1.5 本轮状态读回与结果定位（2026-10-04）

本节只引用必要结果，不迁移或重物化历史证据。状态随时间变化，后续执行先读compact终态，不能将此快照当永久运行态。

- L1轮动与risk：实时只读`GET /api/v1/hmm-risk/overview`、`GET /api/v1/hmm-risk/risk-l1/overview`分别读回§1.1的v1.6 Rank IC与G2-B precision lift/recall。risk基准事件率0.1132154、precision 0.171659、recall 0.342371；不是绝对损失减少证明。
- L2：`GET /api/v1/hmm-risk/rotation-l2/overview?run_id=2657778e7c4c3e376874d7290897dc42d99f3ee05a9fa7bc8c36a2cddf817505`和对应2026-03-31日明细实际成功；canonical row SHA=`e170f64d72baa3b67a66df8796426603c7ffd724efd4639f5ad0fe3e39d46472`，model hash=`60f19b3c31c2fe8b8c94638d056aefc9f0264fb0e7859a939bfa2431229de38e`。持久化历史可读，不等于已完成当前browser/no-mock验收；surface的NOT_AVAILABLE需核对绑定和验证回执，不篡改状态使其变绿。
- HMM历史准备失败：`F:/Dev/AIstock_runtime/hmm_formal_state/20261003-l2-postcalibration-effect/request.json.failure.json`；receipt SHA=`e98843358ce704468c2a7efcbe6fc2189e0e59fd9b21d96ae3f961c08cd3f4fd`，reason=`hmm_risk_formal_execution_failed`，exception=`ValueError`，message为quote availability超过release cutoff。这是已修复的历史准备失败；原v17训练、127/131研究读回及原失败文件均未改写。
- 当前HMM结果：`F:/Dev/AIstock_runtime/hmm_formal_state/20261004-l2-postcalibration-effect-BUG1717/run/acceptance.json`；canonical SHA=`309b770ccf8ae11477412970e07e222cac3fd275d9de88e020d57e503625d1b7`，文件SHA=`935380bf2fa5d932acda997c77e8f28156bbb39e54382de64aec7fe883a723b9`。执行源码`e205d34e19bccdf1770a5df66187f4692754fb05`，原模型hash=`b03bf297e97e1a88d89d2f867dd510c904c47df3e8a2afdd002b37ccafee055c`未变；双process一致、0 fits、未selection/读tail/写DB或激活新产品。28,951目录行中27,980可用、971不可用；884行为4个mapping不足行业，另外45/42行为已分类C-010观察/价格域不足，不据此要求数据窗口补数。
- 当前结果不支持“门禁太高导致无结果”：coverage和证据均充分；0.02为原批准效果门，HAC仅诊断。两固定块IC为0.0451595/-0.0303971；区间宽且标签重叠，符号变化不证明关系时变。HMM整体95%区间为[-0.0659521,0.0840977]，结论为开发期效果不足，不等于所有HMM不可预测。
- 2026-10-04只读现有compact预测的零fit诊断：6个可用行业仅2档raw_score、121个为3档；合法相邻状态变化7,056/27,849（25.3366%），不是状态整段不动。相邻截面Rank相关均值0.855771、Top10相邻重合75.7273%；行业间均值占合并raw_score方差59.1502%。这些是描述性结果，不能直接推断失败因果；只支持一次行业内utility中心化的待检验提案，不以诊断重选行业或提高门槛。
- 文档状态头和矩阵同步本节事实；旧2026-09-22阻断、#5345合入前“未实施”只解释历史。模型设计#5433已合入，2026-10-05源码/实验完成且#5444已合入，当前补充见§1.6；算法数值仍以L2详细设计§8.2为准，不从批准/CI/实验推导生产完成。

### 1.6 2026-10-05模型终态与当前可交付成果

只引用已有必要结果，不重训或重建历史证据。R1一次标签重建经用户独立批准，canonical严格匹配原`61600e85…`；双process0fit IC=-0.0093413，coverage=0.96646，201/201有效日。paired区间跨零，没有改善证据，不声称所有HMM无价值；该候选已结束。

独立风险完整file-only构造和双process2fit结束，固定20D、v17/full-v3、601/591 train及424/414 development日历。全55,544目录行保留，55,388有概率，合法M=54,012，事件7,299，known warnings=11,908，TP=3,008/FP=8,900/FN=4,291。precision=0.2526033、base=0.1351366、lift=0.1174667、recall=0.4121112；三报告块点值均达原刻度，不增加AND门。HAC及同预算volatility参照只诊断，不宣称交易增益。

acceptance canonical=`88341607f8772bcb97d1832cd1941f92971f35d62c1f0c8ed90261a8c8df7d26`，model=`37259b5e9ca2c6eee2845cf0f1f02932a8cfd6cf21ad29080d6570d274b8038d`；路径`F:/Dev/AIstock_runtime/hmm_l2_risk/20261005/run/acceptance.json`。它是固定train的historical causal development，不是OOF/untouched；无tail/QE/DB/数据集/runtime动作。

known warnings中74.7397%没有目标事件，错误报警未来均值收益+3.3874%，漏报均值回撤-10.7998%。全部报警12,444，每日0/中位25/最多131，159日超过30。显示上限不得截断计算；低概率不是安全承诺，warning不自动禁买/降仓。#5444/#5447/#5449已合入，risk产品已在HMM自有表完成55,544行读回及用户重启后验证；surface=AVAILABLE_EXPERIMENTAL、advisory=NOT_AVAILABLE。后续只做批准消费公式的经济代价回放，不扩模型网格或历史账本。

2026-10-06产品验证：实际backend-main源码身份为`c3e4b3ace5c269e00a6c5747af1a23923679c357`，包含#5449，后续main前进不等于进程已加载新HEAD。正式receipt为`F:/Dev/AIstock_runtime/hmm_l2_risk/20261005/product/product_validation.json`，canonical SHA=`6c55e644c59ab8cfd53f920382d43179aae8c15da05a0aa927f5b8b471c59e2b`；生产结果为同目录`production_database_validation_20261006.json`。全row SHA=`cd31fa9b2dbe2d72f2b4d17438113f35b2db994d5cc3d5698ac8af26636c9f95`；2024-07-01、2024-08-01（0报警）和2026-03-31（标签未成熟）真实API/UI均通过，最多30显示与全部报警计数一致。该证据不等于风险减仓有净收益，也不是OOF或实时forward；用户随后已单独批准L2-RISK-VALUE D1～D6，设计合入后实施，原产品当前没有再次重启需求。

### 1.7 2026-10-06消费价值终态与轮动产品历史验证记录

L2-RISK-VALUE按批准D1～D6完成薄源码、19项直接测试、三轮作者复审及#5547合入（merge=`2182c7021ea9bdcc02aee59f91dedb376def6234`），随后按merge执行两个fresh process，严格bitwise一致，新增fit/filter/predict=0；未读tail、写库、改数据集或激活运行态。正式结果`F:/Dev/AIstock_runtime/hmm_l2_risk/20261006/value-run/acceptance.json`，canonical SHA=`97dacd409b8847c3a3b3d47c45e76b66d5c1f1539f659e2787928d1ae5b54043`。

131固定预算和423日均保留；411日paired可估值，12日原冻结收益facts存在合法非零预算NA，形成7块，终态`INSUFFICIENT_REFERENCE_PATH`。7/7块R比同敞口X回撤小0.1299～1.3299个百分点，gross累计收益增量5正/2负；R已知单边换手34.74865高于X的24.58184，另各18日换手未知，warning行业已知次日收益约半数为正。全期NAV/回撤比较保持null，0/5/10/20bp仅预算成本敏感性，net=UNASSESSED；分块迹象不冒充全期价值、真实交易净收益或独立确认。未追查NA个股成因，不一概断言为停牌或新漏采，不为完整路径再补数/重建。完整结果与解释见价值回放设计§7.1。

既有轮动最新日期的真实无mock页面检查通过，但历史导航曾发现BUG-1741/Issue #5525：overview缺历史日期目录，UI不能可靠选历史并核对身份。#5541修复后最终CI verdict通过并合入（merge=`2ad0e1f903f947c6afe7955e79fdc7e6804e3aea`），直接后端矩阵18 passed、最终增量4 passed、fresh-process import通过；未另跑广域浏览器矩阵，不由CI verdict代报。当时源码等待用户重启，close-sync #5545尚OPEN、rotation surface为NOT_AVAILABLE；这些是当时状态，不是当前待办。现#5545已合入，当前记录修复及运行身份见§1.8，不重导已有行、不改变模型或snapshot、不重复旧验收。cleanup权限不由源码合入产生。

### 1.8 当前记录合同、运行边界与唯一状态口径（2026-10-06）

用户批准修复只为记录而引入的执行/部署负担，合同统一如下；不改变任何模型、特征、窗口、seed、阈值、收益或风险验收：

1. **正式业务结果与性能记录分离**：batch/evaluation、lease/fencing、真实模型输出仍按原持久化状态机fail closed。API业务响应先完成，性能回执在响应后尝试；worker统计回执失败不得阻断评估或把已完成结果变failed。记录失败以独立reason和日志明确呈现，不伪造记录成功、不重做实验、不建新队列/outbox/记录平台。
2. **验证结果与部署上下文分离**：正常实验结果/产品验证记录使用既有文件或数据库，按业务run/model/input/row/schema身份登记。risk_L2按`run_id/row_hash`寻址；验证当时deployment commit仅为上下文，无关提交不自动废除同一业务结果。仍要求真实writer/API/no-mock、日hash及完整业务身份；实际产品合同变化须重新验证相应合同/schema，不能借用旧记录。普通登记下一请求生效，不用环境变量、latest指针、缓存切换或后端重启；不自动搬迁旧记录。
3. **离线与运行源码分离**：`risk_l2_value_*.py`是当前CLI-only价值回放窄文件族，按BUG-1766核验runtime=none；既有产品API/reader和独立worker保持各自真实runtime分类。仅更新离线结果不要求部署后端。实际运行源码变更的首次加载仍是用户动作，不把实验记录完成、source merge或close-sync冒充加载完成。
4. **HMM记录请求显式化**：共享ResearchPipeline仅HMM记录路径按既有loop业务配置明确opt-in；历史preview/dry_run/执行确认保持，不使用三个进程环境开关。记录异常不得回传阻断QE；不自动回填历史、改其他domain或新增生产写入。PIT/as-of、数据/模型hash、有限值、tail隔离和原双fresh-process合同不是可删的记录负担。

本轮分属BUG-1759（API性能记录）、BUG-1761（独立worker性能记录）、BUG-1762（risk记录身份）、BUG-1765（共享HMM记录接口）、BUG-1766（精确离线分类）；不同运行目标/归属分别交付，不改变业务阶段划分。源码/CI/加载状态仅在对应BUG报告维护，不在蓝图各章复制部署SHA和待重启状态。

本次核验口径：BUG-1741的close-sync #5545已合入，旧历史日期验收不再列为待重做；本轮新源码尚未完成实际运行态加载，具体commit、CI及close-sync状态只在对应BUG报告维护。此前模型及真实产品验收保留为历史事实；source、登记、表面验证、模型能力、经济增益和forward仍分别判断。记录/运行pending不得反过来阻断合法离线研发，也不能靠忽略损坏记录制造产品PASS。

### 1.9 双日确认风险消费：已完成结果与适用边界（2026-10-08）

原风险识别有development价值，不等于报警后整行业现金动作已证明净收益。只读原封存行发现2142段首尾可观察报警中835段为单日（39.0%）；其中789段有成熟标签，事件比例13.9417%，接近总体13.5137%。它支持评估去抖，不证明去抖有效；孤立单日定义使用事后下一日，不能直接用于当日行动。

已完成批准版本`hmm_risk_l2_warning_persistence_value_v1`：原0.20阈值/模型/20D/窗口/seed/标签不变；双日确认进入/解除现金、冷启动无overlay、合法NA断计数而留政策记忆；完整131行业/424decision/423收益日。新C及同敞口X_C匹配旧B/R/X_R，零fit/filter/predict，不重跑旧消费，不补12个估值NA。

正式acceptance：`F:/Dev/AIstock_runtime/hmm_l2_risk/20261007/persistence-run/acceptance.json`。双process一致、COMPLETED；411/423日paired、7连续块，仍INSUFFICIENT_REFERENCE_PATH/net UNASSESSED。405共同已知换手日C−R=-15.645469440072413，敞口调整差=-6.017584292268828。C−R gross收益3正/4负、七块MDD均更差；C−X_C gross收益4正/3负、七块MDD均更好。相同参考块并非七个独立试验或实际交易净收益。

事件覆盖即时0.4121112481、确认0.4025208933；延迟进入事件316行业日、延迟解除非事件1131行业日，后者10D平均收益+2.798%。重叠行业日不等于独立事故或避免损失。只支持“已知日期换手更低”，不支持默认替代原报警/即时政策。原warning、产品和默认不改，不自动试三日确认、其他阈值或仓位比例；结果回填直接设计，记录善后不阻断研究。

### 1.10 当前连续任务：L2互补信息与风险实用价值（2026-10-08）

两特征资金流监督候选已完成：`F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_supervised_20261008_1dc3ad9d/run/acceptance.json`。2/2 fits、双process参数/预测一致，232日/30,392目录行、222成熟评价日，coverage通过；IC=0.018100248031013167低于0.02，同窗口delta基线IC=0.01804921719709577。配对增量0.00005103083391739742，HAC95%区间[-0.005580388888226639,0.005682450556061434]，终态BELOW_BINDING_MBE，没有可信增量。801011.SI的232行官方不可报价保持合法unavailable，效果不足不能归因为正常停牌/停发；旧358日IC不横比本222日结果。

原已批准候选设计为`hmm_evolution_phase2_rotation_l2_complementary_information_detailed_design_20261008.md` §3～§10；当前v1.3另在§15列明已批准的目标对齐合同，不回写原D1～D6。原候选为资金流＋官方L2相对动量/下行半偏差共享SVD Ridge，10D目标/训练/隔离/评价窗口/alpha/效果量级不变。源码#5730及冷进程数值身份初始化修复BUG-1807 #5752已合入；merge 1988e7909f8ba58a7651f44c25cb62fae81376dc的独立validation worktree完成正式preflight和2/2 fits，parent零fit、两child参数/预测hash相同，232日/30,392目录行、222成熟日，每日130合格行业，完整131分母和10日未成熟预测保留。

正式终态：`F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_price_20261008_1988e7909/run/acceptance.json`，canonical=4512525706fbead2f43460751affd6e34071336047b158660699fb4b3f5c45ab。IC=0.028956504333745588、coverage/evidence通过，DEVELOPMENT_EFFECT_QUALIFIED；相对delta增量0.010907287136649818，HAC95%区间[-0.016445121053973173,0.03825969532727281]；相对两特征Ridge增量0.010856256302732422，区间[-0.014822354218200795,0.03653486682366564]。新真实spread=-0.0013727600332055906，delta/旧Ridge分别+0.001929789977978202/+0.0013824402023636126；排序资格不等于经济增益，不能只报正IC。

封闭预测归因未发现score tie、state边界错误或空组；spread正113日/负109日，中位日spread为正但均值为负，说明排序与收益幅度分布不同。低分组少数较大正收益对均值的影响、事后行业/月度贡献详见直接设计§13.4；不挑行业、改state/阈值、winsorize重评分或将分块变化认定为已证明机制漂移。诊断不是新promotion gate，不自动第二候选。

30,392行DEV正式writer/readback及独立fresh-process全payload核验通过；真实HMM API、Next.js和无mock Chromium在runner-owned隔离8012/3012完成，DEV隔离store登记后同一API进程直接读回AVAILABLE_EXPERIMENTAL，无需重启。compact结果为`F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_price_20261008_1988e7909/dev_delivery_20261008.json`。capability=RESEARCH_PREDICTION_AVAILABLE_FORWARD_UNCONFIRMED、forward=NOT_STARTED、advisory=NOT_AVAILABLE；DEV通过不等于经济价值成立。用户授权后同一30,392行生产迁移/writer及独立fresh-process全payload回读已通过；用户完成源码重启后，2026-10-08生产8001/3000真实API/无mock Chromium验收也通过，232日期、131目录/每日130可用、四项解释、历史导航、最多30及未知run拒绝均已验证。正式结果登记到服务账户的既有文件store，同一后端进程即时读回AVAILABLE_EXPERIMENTAL，不改环境变量、不再重启。compact结果为`F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_price_20261008_1988e7909/production_post_restart_20261008.json`。BUG-1807独立post-restart-verify通过，close-sync #5754合入、Issue #5749关闭；#5781源树和#5754 close-sync树/本地远端分支已精确清理，正式资产及detached validation树保留。旧run/默认未改变。

### 1.11 已完成业务包：研究产品交付＋收益目标对齐（2026-10-08）

用户要求在一个任务中完成P0/P1。P0只部署§1.10已结束模型的同一30,392行，保留旧run/默认版本；生产目标`aistock:5432`与已合入`extend_hmm_risk_rotation_l2_moneyflow_price_20261008.sql`按明确授权完成迁移/写入、独立回读及用户重启后的真实API/UI验收，DEV不重做。研究记录不绑定环境变量，不为记录重启。

P1按已批准`L2-RETURN-TARGET-D1～D6`完成源码#5781合入（1009f3303fe2268a4a8372362b68cb998c9b7609）及独立validation worktree正式双process2/2 fits；同四项rank特征、正式输入/人口、126/10/232/222账本、10D horizon及Ridge alpha=0.01，唯一变化为训练y从当日收益rank改为原10D相对收益幅度。正式acceptance为`F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_price_return_20261008_1009f3303/run/acceptance.json`，canonical=767f81ea422fcb8da5021d2f45d12060498804fd2f6579c282295b4a7fdef86c。IC=0.024773722909707287、HAC95%=[-0.020504975220618463,0.07005242104003304]，研究资格合格；10D spread=+0.00038244845688180227。

完整同人口配对222日：return−rank的IC=-0.004182781424038301（95% [-0.021264333712542372,0.01289877086446577]），spread=+0.0017552084900873928（95% [-0.0008041442176084782,0.0043145611977832635]）；return−delta的IC=+0.006724505712611518（95% [-0.0127661460400697,0.026215157465292734]），spread=-0.0015473415210963998（95% [-0.004512755770963933,0.001418072728771133]）。两个原固定块的return spread为+0.0021644186805722526/-0.0015676321652700112；不能单凭符号反转证明关系时变。收益目标对齐使全期spread点估计转正，但没有证明优于两对照；净价值仍UNASSESSED。原研究规则不改，不私增paired显著性AND或spread promotion gate。包已结束，新结果只交付文件、不默认生产；不自动第三模型。

### 1.12 已完成业务包：冻结预测的匹配经济价值回放（2026-10-09）

先回答“同一申万L2长仓参考消费中，预测是否比不使用排序更有价值”，而不是立刻增加模型复杂度。建议复用现有delta、rank和return封闭预测/同源历史价格，固定一套无做空的消费规则及匹配无排序参照，零fit报告毛收益、回撤、敞口、换手、成本敏感性及paired不确定性。自然NA、停发、末端未成熟与路径不可估值必须显式保留；不补值、拼接净值或挑日期。仅行业指数参考并不证明个股可执行净收益，不能冒称QE/荐股验证。

用户于2026-10-09明确批准直接设计§16的`L2-ROTATION-VALUE-D1～D6`：原222成熟decision、10日错开长仓cohort、原trending组及无排序等权参照、同源官方日收益、0/5/10/20bp单边预算成本和合法NA/末端边界。源码PR #5791已合入`84278758c1cea0cd00d6fa2796c00ce689fd8828`，在该固定源码的独立validation树完成一次双fresh-process零fit回放，两个业务payload bitwise一致。正式结果：`F:/Dev/AIstock_runtime/hmm_rotation_l2/reference_value_20261009_84278758c/run/acceptance.json`；canonical SHA=`9610eccec6fa76c61446dc4ec4baa491b00f5bc4f6ab83acb9be6ce51b67c523`。本轮只重算结果身份并同步状态，没有重跑。

131目录/130共同可用行业、222个成熟decision、232个估值日；16/16参考路径完整、缺估值日0。gross累计收益：无排序25.48185%、rank24.98376%、return26.77487%、delta25.37512%；对应MDD幅度9.87378%/7.21120%/7.50067%/9.24674%。return相对无排序收益+1.293014个百分点、MDD较小2.373108个百分点；20个全窗口配对HAC lag9区间均跨零，且两个固定块的return相对无排序收益差一负一正。它是已消费development中的参考迹象，不是独立确认或个股可执行净收益；`qe_net_value_status=UNASSESSED`，生产run和风险政策不替换。四成本全部结果见直接设计§16.3。旧结果及历史不回写，不自动搜索消费规则或第三模型。

### 1.13 2026-10-09连续任务快照：结果收尾→冻结轮动新历史验证→原风险价值验证

唯一新直接设计为`hmm_evolution_phase2_l2_frozen_history_validation_detailed_design_20261009.md`。P0先同步§1.12结果，仅按精确授权清理已交付源树/分支，正式结果与validation树保留；不重建旧证据。P1保持rank/return参数、delta及四臂10cohort/四成本，提出`2026-04-01..2026-08-31`新历史窗口；P2保持原20D logistic模型、p≥0.20即时warning及B/R/X消费，独立检验损失减少和机会成本，不能用四维轮动输入或官方指数替代其股票聚合收益事实。

用户于2026-10-09批准文档合入及两份新P1/P2全部D1～D6；文档#5799已合入6119f8990b7b5e9a132181b45d682f4a8c422efc。本节保留起草时`SOURCE_IMPLEMENTED_PENDING_PR_DELIVERY/正式新历史未执行`的历史快照，当前结果以§1.15为准。三候选原封闭/选择记录的检查限定为`HELD_OUT_FROM_CURRENT_CANDIDATE_SELECTION`，不宣称全项目untouched。P1沿原v15文件输入，P2沿原冻结v17 C-010/A5输入，不混用或横比绝对收益。六个L2于2026-04-29后停发是自然报价边界，不能提前按未来停发删行业或伪造持仓估值；必要时给路径不足，不判模型失败。两包不互相阻断，离线fresh-process验证不依赖后端重启或实验记录激活；生产采用另按具体授权。

### 1.14 2026-10-13自动延伸核验与本次修订边界

冻结文件自动延伸源码#5899已合入；指定config/snapshot的extension policy通过只读API核验为`enabled=true`，起点2026-05-20，但`jobs=[]`。这只证明策略已登记，不证明首个任务执行、系数发布或QE已解锁。现有调度初始化仍依赖APScheduler，并同时挂载每分钟训练tick与系数tick；环境依赖缺口及旧训练tick未解释cron到期的风险不能用测试直接调用reconcile代报已解决。不得仅安装依赖后顺带启动旧训练tick。

另一个现有缺口是每日preview按数据库最大日期规划，执行仍强制绑定`qe_frozen_input_bundle`；数据库有新日不代表冻结文件有该日。§2.6及两份直接设计统一修订该输入/触发合同，源码和运行验收仍pending。本次只更新三份文档，不生成系数、不读取tail、不启用新的日度策略；既有历史模型、PIT、特征、seed、阈值、窗口和输出效果状态不变。

以上§1.14为2026-10-13修订时的历史核验，不是当前源码状态；已交付的数据库输入/日度单次运行与未完成的公共触发分别见§1.16。

### 1.15 冻结L2新历史：已完成终态及版本取舍（2026-10-15复核，不重跑）

源码#5804已合入`20e75e4f6b6e16a5cf4fbafca0396e4a2d2c9881`。P1正式结果为`F:/Dev/AIstock_runtime/hmm_l2_frozen_history/20261009_20e75e4f6/P1/run/acceptance.json`，canonical SHA=`f2b33ded57413a356175bedc9a61a377f78e2290fa462574b0c494986fa6a2fa`；原参数未改、零fit、两个fresh-process业务payload一致。104个decision/94个成熟评价日；rank/return/delta平均IC分别为−0.0216654/−0.0179350/−0.00964752，95% HAC区间分别为[−0.137480,0.094149]/[−0.146888,0.111018]/[−0.122007,0.102712]，均跨零。rank/return spread均为负，未证明新历史排序收益增量。

四臂四成本均为`INSUFFICIENT_REFERENCE_PATH`，19/104日可估值；4月29日起已有持仓引用遇到正式指数停发，不能估值完整路径。它不是训练/程序失败，不是提高阈值导致的拒绝；不补价、不按未来停发提前筛行业、不拼净值，也不为了制造完整NAV修改原消费。研究产品及原development资格保留，不把新历史不足改成原资产无效；该冻结rank/return比较结束，不晋升默认版本，不自动第三候选。

P2采用BUG-1827/#5831修复真实前置行情预热后的正式merge=`373a904237383b7e699e089a57e71ad4400dadac`，结果为`F:/Dev/AIstock_runtime/hmm_l2_frozen_history/20261009_373a90423/P2/run/acceptance.json`，canonical SHA=`b0271ff977d5eee671c5c87ea02fabd8fac48e87c0d6bb313e508ef8955635bf`。不再使用此前0c7b12636/13afc8550仍有预热边界缺口的结果。原20D模型/参数/p≥0.20不变，零fit、双process一致，103/103收益日完整、无NA，终态`REFERENCE_RISK_REDUCTION_OBSERVED`。gross累计收益B/R/X=−4.891984%/−2.770300%/−2.571433%，MDD幅度=18.099651%/10.975459%/12.702562%。R较同日同敞口X的MDD较小1.727103个百分点，但累计收益少0.198868个百分点，累计单边预算换手9.829859对7.056821；风险价值与收益/换手代价均须呈现。0/5/10/20bp为示意成本，不是个股执行净收益；20bp时R/X累计参考收益为−4.664846%/−3.938457%。事件precision lift=0.218016、recall=0.613942，是该新窗口事件识别结果，不代替消费结果。

本次官方receipt重算通过、两份executor commit均已包含于main，未重建特征、预测或标签。该新窗口已经按原批准合同读取outcome，今后不可再称tail未消费或全项目untouched。版本交接结论：冻结rank/return保留研究/对照、不默认替换；独立风险具备进一步场景匹配验证价值，但`net_value_status=UNASSESSED`，不自动接交易、不声称所有场景有效；旧QE HMM保留显式可选项，QE正式实验继续由QE窗口后置。此取舍只针对本包冻结版本，不对其他未复验候选作全局优胜裁决。

### 1.16 单次日度生成、HMM订阅源码与真实自动消费分开验收（2026-10-15）

以下保留2026-10-15当时状态；共享接线及新job的最新闭环见§1.18，不再将本节当时的pending当作当前阻断。

BUG-1895源码#6049合入`442d6ac61efd9d9682b079f1a6a44a17dfb17b39`，用户重启后runtime=`5c5fc5684458582115a28ae5f4f5c8b1b08a0829`及业务probe通过，close-sync #6052已合入、Issue #6045关闭。指定config fc0683a9-6ca0-4d55-b053-17c2360c3c40 / snapshot ecee7c40-6764-49ad-bc0f-1c6c6b390504 / preset_A的job=`9c97a277-9ab3-4373-9b9d-ff4b034dcf01`已COMPLETED/REGISTERED_READBACK，DB完成T=2026-10-14、生效T+1=2026-10-15。真实DEV事务写入/回读回滚和指定授权生产API任务均已完成，fits=0；正常过程/结果不改环境变量、不需重启。

实际资产SHA=`66602de8dc6c9aa0db6d9522df0da67db4b7e027e292c9c965c7ce2a957f6b06`，693092 bytes；131目录/完整membership、124有限系数、7合法无报价行业显式`explicit_no_l2_overlay_v1`，旧QE资产/窗口未改。源输入与输出完整路径见`hmm_daily_coefficient_generation_design_20260428.md` v2.5 §1.1；单次完成不代表自动派发或全模型日更。

最初实际资产+snapshot只读消费smoke被Selection准确拒绝，原因是7个合法无报价行业尚未接入显式no-overlay语义；HMM未填1.0、删membership或越界修改。该缺陷BUG-1910/#6100已合入`c16db8b8bd2d42928a34d25e38be3d072ce797b8`，owner实际资产诊断为5918个membership候选、124个系数行业、7个no-overlay行业/29只股票保留原score、零排除；这不是实际荐股/模拟盘运行验收。起草时曾等待用户重启；后续重启验证与close-sync #6114已完成，不能继续把历史pending当作当前阻断。普通消费者只读完成且身份/日期匹配资产，不在读路径触发长推断，仍拒绝未知缺系数。

HMM已可直接只读查询`market.dataset_date_refresh_audit`并复用`require_success`，无需新通知模块。本轮实现与文件policy隔离的`hmm_database_daily_subscription_v1`、完成水位/生成器/模型身份去重、原持久job与锁复用，以及不初始化scheduler/训练的异步`coefficient_readiness_tick`；实现与离线验证见日度设计§5.2。本地数据`TDXScheduler`尚无通用consumer公共接点，真正最小挂接仍交调度owner；不写其私有job、不调用旧一分钟训练tick、不新增依赖或调度平台。HMM自己的实现不再等待该接点，但在实际挂接/启用和新job读回前不报自动日更完成；P1/P2不因等待重跑。

### 1.17 P0→P1→P2连续任务与单交互研究（2026-10-16）

当时P0只读核验（历史）：既定config/snapshot/preset_A的`hmm_database_daily_subscription_v1`已启用、原job仍为COMPLETED；不重复订阅POST或生产生成。当时`coefficient_readiness_tick`无生产调度调用，记录为`PARTIAL_OWNER_PENDING`；最新共享调度及真实新job验收已在§1.18闭合。HMM不新增通知平台、不写调度私有job，也不调用旧一分钟训练tick。

P1形成明确场景判断而不重跑：既有103日风险结果相对同敞口X的MDD改善1.727103个百分点，gross收益少0.198868个百分点，累计双边换手多2.773038（初始净值倍数），20bp示意成本下收益差−0.726389个百分点。它值得作为风险优先研究候选保留，但不是收益增强、净增益认证或默认采用建议。当前没有新的独立历史窗口和真实执行成本事实，不再为了记录重做实验。

P2只检验一个最小假设：在同一最新active v18文件面板、原训练账本与raw-return Ridge上，将四特征匹配对照与追加`moneyflow_delta_rank * max(relative_momentum_rank,0)`的候选比较。两臂×两fresh-process=4 fits，不搜索参数或第三模型；t−1特征、131目录分母、PIT/停牌/停发语义保持。数据generation=`20261015-v18-unified-quote1`、manifest=`f82670728cd6cde06bbc834481187794d081070689648c06b88786a7782e435b`，cutoff仍为2026-08-31；不回退旧v15/v17，不动active profile或数据集。

精确合同与实施状态见`hmm_evolution_phase2_l2_single_interaction_detailed_design_20261016.md` D1～D6。研究范围为截至2026-03-31的已消费开发历史，定位`RETROSPECTIVE_DEVELOPMENT_RESEARCH`。正式研究已按干净源码`e77f5fcde0f0c1f2109d2364720fe1ff58a3a67a`完成4/4 fits，两进程逐臂bitwise一致、父进程零-fit回读；131目录/每臂30,392行保留，130个合格行业共同评价222个成熟日，801011.SI保持正式quote-unavailable，未补值或全模型阻断。

control/interaction平均IC=0.0247737229/0.0249539548；配对增量仅0.00018023185，95% HAC=[−0.00032956432,0.00069002802]；10D spread增量0.00002025433，区间亦跨零。四臂×四成本16条参考路径均232/232日完整，但interaction较control在0bp时收益少0.080500个百分点、MDD幅度更大0.113636个百分点，5/10/20bp结论方向相同；配对收益区间均跨零。统计终态`POSITIVE_INCREMENT_UNCONFIRMED`，业务判断为没有证据支持采用该交互项，不追加拟合或第三候选、不默认替换。结果为`F:/Dev/AIstock_runtime/hmm_l2_interaction/20261016_e77f5fcde/run/acceptance.json`，canonical SHA=`28e095a60b81870305cf3bfe0442338ab2336655053ee891b47b12252ea0ad9d`。模型hash/完整成本/文件字节SHA见直接设计§12。forward/advisory/default未提升；源码/测试、正式研究、运行采用分别验收。

### 1.18 当前连续预算结果、日度恢复与单一收益参照任务（2026-10-18）

批准的`L2-RISK-CONTINUOUS-D1～D6`已在v18同一131目录、原风险模型/20维/0.20阈值完成一次双fresh-process零fit研究。104预测日完整，103收益日仅70日五臂共同可估值；40个行业日NA影响33日，40/40均对应PIT入池边界，39/40有窗口内下一预测日domain读回，末日不伪造证据。终态`INSUFFICIENT_REFERENCE_PATH`：不采用、不否定连续规则，不把自然入池、停牌或停发行情误判模型失败，也不要求数据owner补造此前不存在的事实。源码#6254已合入，正式结果仍保留其执行身份`03c89377d64c72363c5214a89239d6bdbe1b5e87`；紧凑结果与全部原pins见连续预算直接设计§11，不重跑或复制历史证据。

数据库日度独立闭环：共享挂接已合入并加载；BUG-1955源修复#6245后，用户2026-10-18重启并完成只读preview/identity/新job/registry/文件SHA验收，close-sync #6259已合入、Issue #6240关闭。新job=`fcf9793b-c9f9-4ece-852d-dba7cd5cbbed`为COMPLETED/GENERATED/REGISTERED_READBACK，as-of=`2026-10-16`、effective=`2026-10-19`；131目录、124有限系数、7合法无报价行业显式`explicit_no_l2_overlay_v1`。系数SHA=`1d22a97578213497d325186f10b4063f68c66c4cba30ff7d461ba2187f8b793f`；runtime=`cfccaab5b904f45d29bb54c57a33fcbf3793c153`包含源修复。此为指定旧快照的正常日更，不代表Phase 2研究模型已自动上线，亦不证明实际荐股/模拟盘增益。

单一收益参照合同已按用户2026-10-18批准的D1～D6完成：按消费信号当时已知的PIT成分/行业和真实因果市值冻结持有期篮子，避免收益日新入池股票被当作昨日持仓。原模型、20维输入、五臂公式和完整日期不变；停牌/退出仍使用真实来源，缺估值保留NA而非填值。两轮源码审修、55项小矩阵、F2/L0/fresh-process import通过，正式双fresh-process零fit零新推断重评分为`REFERENCE_PATH_COMPLETE`，103/103日完整、两child bytes一致、parent算术读回通过。5,017只证券的504,584个成员日没有估值NA，616个停牌成员日和200个收益日已退出PIT成员日用真实报价正常计量；185个后入池出现次数未倒灌。未补数、前填或修改数据集/训练域。

本次gross参考中B/R/C累计收益分别为−4.890415%/−3.105721%/−3.277568%，MDD分别为−17.953211%/−10.913908%/−13.702091%。C相对自身同敞口X_C收益高0.316237个百分点、MDD幅度少0.955124个百分点；20bp行业overlay示意成本下收益差仍+0.162388个百分点。但C相对R的gross收益少0.171848个百分点、MDD幅度更大2.788183个百分点，同时行业换手从10.081788降至4.418997；它是风险力度与换手/机会成本的取舍，不是全面胜过R或真实净增益。原70/103终态保留；新旧参照同时改变成分与市值时点，不做单一原因伪归因。

执行源码=`fd3af7760429924413269c40e515834f3cbb0e0b`；正式acceptance=`F:/Dev/AIstock_runtime/hmm_l2_risk_holding_reference/20261018/run/acceptance.json`，canonical SHA=`f5960e739ce79fb0432f2fb013dbfef3a6a9f8dc0379f30d4c841d5b38f65969`；原双sealed和模型hash不变。全部五臂/四成本、原pins与取舍见`hmm_evolution_phase2_l2_risk_holding_reference_detailed_design_20261018.md` §13。源码#6289已获授权并合入`e42d8152e58083a973a6d6f1eb5b14bd80f93a20`，未主动清理旧树；普通backend分类仍backend-main且运行装载未在本包重新核验，不以离线结果代报生产生效，也不为记录要求重启。`forward_confirmed=false/net_value_status=UNASSESSED/product_activation=false`；本次参照研究到此停止，不自动采用C或追加候选。

九月唯一冻结release由数据owner交付后，HMM只负责消费者业务预检；当前八月v18足以完成本参照研究，不等待或替数据窗口封装/激活。不恢复旧训练、阈值搜索、第三候选或为研究记录重启。QE正式实验继续后置且仅由QE窗口执行。

### 1.19 当前连续任务：冻结独立L2风险的无标签指定日期消费（2026-10-18）

用户已启动P0→P1→P2单一业务包：复用既有20维C-010/A5与冻结logistic/scaler参数，给出HMM侧显式日期service/CLI/独立研究文件和完整131目录，不重训、不改0.20阈值、不读未来收益。模型训练身份和本次输入release/calendar/PIT身份分开；兼容未来release通过显式请求延伸，不每月改源码或环境变量。自然NA保留、未知缺数失败；风险展示上限30不裁剪全目录消费。

直接设计为`hmm_evolution_phase2_l2_risk_date_inference_detailed_design_20261018.md`。源码`999ec7e1f239891c39cb352dbcd63cdb5c852c36`上的实际双fresh-process已完成，固定v18输入、原模型hash不变、fit=0、labels/outcomes未读；2026-08-28/31各131目录、129可推断、2 typed NA，两个child bytes一致及parent readback通过。正式acceptance=`F:/Dev/AIstock_runtime/hmm_l2_risk_date_inference/20261018/run/acceptance.json`，canonical SHA=`e200669ea2f434041eaa8ac13926ee8e2b9590d5f762493485da97dfa637b16d`。同实际bundle的单日/批量消费逐行相等；与旧同v18批量因source窗口不同仅有浮点末位差，不能称不同上下文bitwise相等，详见直接设计§12。PR/最终HEAD CI尚待交付；该离线接口不是旧QE preset_A系数、新数据库日更/API/UI部署或默认交易政策，runtime装载未由此次离线结果证明。

P1已复用§1.18既有103日结果闭合R/C的风险/换手取舍与净价值UNASSESSED，不重跑、加公式或启动第三轮动候选；直接设计§13给出显式可选而非默认采用的结论。P2新月度release只有数据owner交付唯一冻结身份后才做HMM业务预检；当前active只读核验仍为v18，等待新数据不阻断本包。

本包提交/推送/建PR可随用户批准计划执行，新的PR合入/cleanup、生产写入、激活、服务进程控制不由长任务启动推导；源码、runtime装载、研究输出和经济价值独立报告。

### 1.20 当时P0：指定日期风险的可选产品消费（2026-10-18历史快照）

§1.19日期推断源码已经PR #6291、CI全绿后合入`d13ef6a99aecf38755708ac15e030783bc862e07`，前节“尚待交付”保留为起草时历史状态，不作为当前阻断。指定日期文件输出已有真实验证，但旧repository/SQL/UI只接受424日development研究。当前同一业务包按用户“开始执行下一步”要求，扩展原两表、两个read API和原风险页面，允许显式run_id选择日期推断，不创建新平台/调度器，不替换旧QE preset_A。

直接设计为`hmm_evolution_phase2_l2_risk_date_product_detailed_design_20261018.md`。保留旧研究全部约束；新basis=`CAUSAL_DATE_INFERENCE_NO_OUTCOMES`、每日期131目录，effect=`NOT_EVALUATED_FOR_INFERENCE_DATES`、outcome=`OUTCOME_NOT_EVALUATED`，全部事后收益/事件为null。原模型、20D、0.20阈值不变，模型训练身份与本次release/PIT输入分别可见。页面仍研究用途/未前瞻确认，不借历史precision/HAC冒充新日期效果；数量总数≤30仅控制展示，不裁剪完整计算或下载。

实际两日期封存资产的新增reader只读验证已通过：262行、model hash不变、零fit/新推断/labels/outcomes/DB写入。源码/测试/审修与部署验收分开；只准备HMM自有表的附加migration，DEV/生产migration/write/readback及真实无mock浏览器尚未执行，需要相应授权后验证。本节不把fixture/CI通过或源码合入计作生产可用/经济增益，不控制任何用户服务。

### 1.21 新版L2风险的双入口与场景接入责任（2026-10-21）

用户要求新版L2同时支持QE文件回测和荐股/模拟盘数据库预测，且消费业务源码由对应窗口负责。当前一个完整实施包见[hmm_evolution_phase2_l2_dual_input_detailed_design_20261021.md](hmm_evolution_phase2_l2_dual_input_detailed_design_20261021.md)：只闭合同一已冻结独立L2风险模型的原C-010/A5 20维输入、scaler/参数及warning=0.20，保留131个官方行业、合法NA和最多30项展示索引。无新模型、消费公式、训练、额外平台或默认版本替换；不把旧系数日更称为新L2。

文件源仍显式绑定共享immutable release；数据库源独立绑定只读repeatable-read事务、全局PIT、C-013/security/provider、数据完成记录与T收盘事实，生效日为canonical T+1。两源复用特征/推断内核，但训练身份、文件release身份和数据库事务身份不混写；文件失败不回退数据库，数据库不依赖月度manifest或旧系数。历史当前修订对照必须标注`historical_as_known_verified=false`，不能包装为过去当时可得或当前forward验证。

本轮已完成直接源码、最终61项相关小矩阵、两轮作者审修和fresh-process导入。数据库历史当前修订的两日期131行业可推断，原冻结文件各129可推断/2项NA；两源PIT修订和浮点重构差异如实保留，不将其宣称为同身份bitwise一致。1日收益使用来源pre_close，不以除权前成交价替代；无fit、无模型/阈值变更。真实有界只读结果与源提交/正式CLI验收边界见直接设计§11。最新元数据表明全局PIT ready/clean至2026-10-20，原始日线成功完成记录只至2026-10-15，不能仅凭表最大日期宣称10月20日可消费。源码就绪、真实输入就绪、后端加载、各业务接线及经济效果分别验收。QE只由QE窗口做新旧可选模型实验，荐股/模拟盘/统一选股信号只由其owner修改和验证；本次不执行这些模块代码修改或生产写入，不声称收益增强已被证明。

### 1.22 十五账户完成后的经济目标对齐（2026-10-29研究交付快照）

原季度更新及双入口研究已交付M0/M1；QE任务`qe_20261028_133301_9d39`有效Loop10～24完成B/M0/M1/X0/X1×3seed、2026-04-01..09-30完整125日。原失败Loop1～9不混入统计，不新增账户。原M0预测SHA=`a8b58217469682ae1a6ad0aac141a516b81724eb71b5aa8f548e405204debbd8`、M1=`16a92d69367d2f418b2bce1e7c0bf96218a09a0d0f6c2b4bf357c5a1fafe349c`、manifest=`590b3b204085373ff4bd101efc50a45c6dd3844200200f987f9bc783e0c6b394`保持。完整结果位于`F:/Dev/AIstock/tmp/handoff/qe-adaptive-24h-20261028/HMM_final_analysis_v1`。

三seed净收益均值：B=+3.583%、M0=−1.750%、M1=−1.001%；M1较B少4.584个百分点，最大回撤幅度改善1.530个百分点，收益牺牲不能自动视为有价值。M1较M0改善0.749个百分点，而同目标敞口参照X1−X0改善0.804个百分点；行业加权/执行综合残差的变化为−0.055个百分点。M1−X1仅+0.0658个百分点、1/3seed正值，不支持自动采用滚动版本。三seed同一市场路径不是独立市场重复，净收益已扣费，历史回溯分类和已消费窗口继续披露。

本轮零fit归因（具体原文件pins与复算见新详细设计§12）：M1同日事件AUC=0.778877，但与十日末损失的同日Spearman仅0.090006，峰谷损失为0.424339。现有风险信号不是全无行业信息；“主要只是大盘模型”不符合本轮证据。3095个真峰谷事件中2144个也发生至少8%固定锚点损失，只有278个十日末正收益；不能以“上涨回撤”解释全部失败。M1报警中45.09%十日末仍正收益，误报机会成本与概率直接折仓的决策错配值得研究，不等于新模型必然有效。

**本轮唯一模型假设（已执行）**：原20D与季度结构不变，拟合十日末下行损失幅度，而非把事件概率直接当收益/仓位信号。精确`L2-LOSS-SEVERITY-D1～D6`于2026-10-29获用户明确批准。新loss不是概率，不复用旧warning或`1-p`消费字段。保留L2轮动终极目标，个股Alpha评分/选股重排序后置；市场共同风险先作诊断/context，不开第二市场模型。后续已从原账本补充连续收盘持仓段中位5日的诊断，但它不是FIFO成交批次持有期，不能据此擅改已批准10日horizon。

两包终态：#6860（merge b2c699f1e206cca5fd1dd11ff3cfe390abe8871f）源码与设计合入，唯一候选双fresh-process4/4 fits一致；16375行/125日/131行业全可用，115成熟日15065标签、1310未成熟标签保留。全期MSE_skill=0.0163898691，Q2=-0.0002751032，Q3=0.0326001083；同日loss rank相关0.0796637223，旧M0/M1为0.0952102670/0.0900055420，不能说新模型全面更优。

有界双入口复用真实文件和数据库事实快照做新模型推断，4月1日/7月1日各131行，availability/reason不变，最大loss差3.5441e-10/3.1941e-10；不是本轮重新查实时库或在线生产接入。结果/交接位于`F:/Dev/AIstock_runtime/hmm_l2_loss_severity/20261029`，预测SHA=75250a22ea24aef564fc40c265744855122c9f95d244d9a03416e8025e9dd267。终态ELIGIBLE_FOR_QE_CONSUMER_DESIGN仅指已批准主MSE取舍通过；2026-10-29交付时尚无已批准的新QE消费公式，后续批准见§1.23，净收益和成本后优势仍未证实。

**研究完成后的消费交接（不是新模型或新实验）**：复用原B/M1六账户真实持仓、成交、AF及冻结预测作零fit归因；在相同AF层内新loss的高风险组相对低风险组全期日损益率较低，但Q2不稳定且HAC区间跨零，不能外推为可交易净alpha。Q3高风险行业仍贡献正损益，不支持直接按高风险撤资。单一提案保持原AF名单、目标总预算和AF分组预算，只讨论有界组内相对调权；目标预算相同不保证实际成交敞口相同。临时交接位于`F:/Dev/AIstock/tmp/handoff/hmm-l2-relative-risk-consumer-20261029/qe_proposal.md`，状态`REVIEWED_PROPOSAL_PENDING_QE_CONTRACT`；其中公式与幅度均为建议，不构成本蓝图或旧模型合同的自动批准。新loss的QE准入、部署、Composer及新账户对照在本交接节点尚未完成；HMM资产已交付不等于QE_READY。历史回溯分类与已消费窗口边界保持，不新增fit、不重建历史证据。

本轮到此结束，不自动换参数、再加模型或重跑旧十五账户。HMM模型与有界双入口已交付，QE负责是否值得继续及消费公式/正式组合实验，荐股与LocalSIM负责各自源码；两个新季度模型截止9月30日，不得直接用于10月在线场景。旧source/运行验收历史保留，新生产采用=未批准/未执行，研究记录不绑定环境变量或重启。

### 1.23 同目标预算的QE消费验证（2026-10-30已完成）

终极目标不变：以完整申万L2信号为基础，在实际消费场景证明扣费后的收益改善和/或有合理机会成本的风险改善；模型合法、资产可读和接线完成均不能代替价值验证。本次不新增模型方向，不将因子窗口的G/F收益改善记为HMM成果，也不把180日因子实验与125日HMM账户收益直接相减。

QE已批准`QE-L2-LOSS-RELATIVE-ALLOCATION-V1` D1～D10及六账户，正式接线设计为[qe_l2_loss_relative_allocation_f1_20261030.md](qe_l2_loss_relative_allocation_f1_20261030.md)，批准记录与精确消费定义见`tmp/handoff/qe-hmm-relative-holding-longtask-20261029/consumption_contract_v1.md`。仅使用§1.22冻结loss，不当事件概率、不套`1-p`：在B*下单前目标的原AF前/后半组内，以完整131行业loss平均秩作固定κ=0.10的有界相对调权，组/总目标预算与目标现金不变，单股5%上限越界失败而非clip。原B没有相同的已有持仓再平衡，故新B*是明确的新控制；R只读其因果目标日程，两臂共用绝对目标订单逻辑。不得把B*等同旧B，也不得把相同目标预算描述为实际成交敞口必然相同。

#6901已合入`1f3592d14f2dee3abdd7e5c5117c07532ebcedb0`；QE重启后回执已读回该身份，任务`qe_20261030_012725_7459`的B*/R三seed共六账户已全部完成并入仓。原handoff中“未批准/未接线/等待重启/B*运行、R待接续”仅是较早快照。HMM只读核对三份正式运行包：预测原字节SHA一致，125日×131行业=16,375个唯一键、全部available，Q2/Q3参数hash、release、C-013及映射pins一致；`trade_date=t/as_of=prev_open(t)`不重复滞后。两轮作者核对（非独立第三方）分别覆盖身份/时序和公式/边界：四例精确有理数算术、四例B*恒等、一次上限fail-closed通过；这不是新回测或收益证据。旧`delivery.json`中的`qe_formula_approved=false`保留2026-10-29交付时事实，不覆盖资产或回写旧回执以伪造当前批准。

六账户完整125日及9月30日真实终值已核对。原B/B*/R三seed净收益均值分别+3.583%/−1.119%/−0.988%，平均MDD分别−18.185%/−20.115%/−20.013%。R−B*收益+0.130934个百分点、MDD幅度少0.101562个百分点；Q2略负、8月三seed均略退步。B*−旧B为−4.702247个百分点，R−旧B为−4.571313个百分点，整体不支持替代原策略。R/B*实际平均仓位95.894%/95.915%，不能称逐日成交敞口完全相同。完整报告见canonical `tmp/handoff/qe-top20-sw2-longtask-20261030/historical_hmm_r/analysis_v1/hmm_window_return.md`；状态为实验/分析完成、`economic_value_confirmed=false/production_adopted=false`，不是继续等待账户或`ECONOMIC_NOT_EVALUATED`。已消费窗口、历史回溯分类和三seed共享市场路径限制保持；正负结果并存，不因小幅增益自动晋升。

### 1.24 零fit归因与唯一后续消费假设（2026-10-31接续）

本节保留提案及获批前依赖核验原文；后来批准、接线和六账户终态以§1.25为准，不再执行本节中的待批准/待接线动作。

HMM用六本现成账本、三个旧B的sha-pinned原生report/positions/orders完成九账户125日复算；逐股净损益与NAV、费用及MDD闭合，无新训练、推理、回测或数据库访问。详见[账本归因报告](../analysis/hmm_l2_relative_allocation_attribution_20261030.md)。原B目标内已有持仓交易为0，B*每账户平均新增5,389.33笔此类股票—日实际交易；全账户费用净增约0.359702个百分点，远小于总体4.702247个百分点损失。损失同时涉及实际持仓权重、交易时点及名单路径，不能归为单一费用问题。

B*与旧B目标名单不同日数120/120/125；seed2026首日已有3只互换，六只冻结AF分数完全相同。首日并列边界及后续账户路径差异使B*−B不是纯再平衡的单变量实验。R与B*目标名单/预算一致；R净增量的7月期初资金损益贡献约92.20%，前三seed同一市场路径不是三次独立证明。19/28/22个非当日目标的退出/残留持仓股票—日缺同日mapping行，行业归因保留明确未归属桶；不把它误报为正式目标风险输入缺失，不前填、不要求数据窗口补数。

本窗口已继续核对冻结源码与买入机会，不再把分析转交QE。实际legacy `custom_strategy.py`未固定并列次键，不能因同包有新canonical排序文件就称其被采用；B/B*的选股算法AST在去除rank钩子后相同，具体历史排序分歧原因仍不完全可还原。原B每日自然新买中位数5只、目标预算约9.7%，无需为消费风险额外重置全仓。B*持仓补仓买入69.37%的股票—日成交额低于单笔最低佣金临界值；实际费用高于单笔聚合下界，但下界不是可实现节省，不能解释全部4.702个百分点退步。

唯一提案为自然新买集合J内的组预算相对调权，保留原正常退出/已有持仓维护/交易节奏，完整定义见归因报告§5.3。两臂需同时明确确定性并列语义，记为新baseline；关闭overlay须与同一自然交易基线恒等，而不是与B*恒等。新公式（包括建议保持0.10量级）未批准，不能直接移植旧全持仓合同或Top20。HMM负责分析/方案及后续结果解读，QE负责精确接线合同确认、源码与获批实验；模型/资产不变，不要求数据窗口补数。若必须同时改AF/股票池/执行算法或扫描参数则停止；后续获批对照仍无合理增量，结束此消费分支。这是单包研究建议与停止条件，不是新增生产门禁。

2026-10-31接续核验：QE排序修复后的8个回放账户已全部完成，原任务`qe_20261030_150231_2098`23/23完成；两组跨节点技术复现通过。本窗口独立复算正式API净值和分段收益，并核对版本化确定性源码。该批为1000万元/Top20/181日的AF与ID1355对照，不是HMM实验，不能替代本包1亿元/Top50/125日的B0。新基线可优先复用已验证的`score_weighted_topk_v2_deterministic_v1`，但排序修复不包含自然新买预算钩子；QE仍需按新获批合同实现，HMM不越界改QE。原“等待确定性回放”条件已解除，无需等因子线完成全部归因或为此增加HMM训练；新消费合同仍是未批准提案、六账户未提交。精确范围与指标局限见归因报告§5.5。

### 1.25 自然新买六账户终态与研发收敛（2026-11-01）

正式消费合同为[qe_l2_natural_entry_f1_20261031.md](qe_l2_natural_entry_f1_20261031.md)，用户于2026-10-31独立批准D1～D10；#6974合入`75802cbed159ce643ca17311c849096089b3576d`并由QE重启后实际验证。`qe_20261031_230850_1838`的B0/R-entry×seed42/2024/2026六账户已完成2026-04-01..09-30完整125日，不再请求重复批准、不重跑旧十五或B*/R六账户。HMM原loss、20D、季度窗口和参数不变，零新增fit/推理。

HMM直接只读六本原生账本、750条预算记录及实际执行资产，逐日损益/费用/NAV闭合；每个R-entry的16,375行风险输入等于原冻结loss，独立平均秩及预算公式核验通过。自然新买与原持仓不相交，已有持仓额外买单为0；两臂每个seed125日目标名单/实际持仓名单均相同，但数量、现金和成本路径不同。组预算守恒不等于实际同敞口；不能把B0替换成旧B或整仓B*来计算HMM增量。

平均净收益B0=4.053477%、R-entry=4.123089%，差+0.069611个百分点（6.9611bp）；平均MDD=-17.818667%/-17.796205%，幅度少0.022462个百分点。三个seed全期收益差均微正，Q2/Q3平均差分别+0.023629/+0.047488个百分点；6月三seed均负，7月现金增量约占全期77.95%。费用平均只减少461.68元/亿元账户，不能解释大部分增量；平均实际仓位94.239061%/94.251894%。保留“有限正向作用”，不宣称稳定净收益、风险显著降低或全场景可用。

详细来源、逐seed/月度/损益分解与局限见[自然新买收尾报告](../analysis/hmm_l2_natural_entry_closeout_20261101.md)。本批未配置正式benchmark，指数超额未认证；退出/残留持仓的行业归因保留未映射桶，不是新买输入缺失。历史回溯分类、已消费窗口和三seed共享市场路径不变。**本批结束、不晋升、不调大κ、不立即重训或新增QE账户**；这是研发判断，不新增MBE/显著性门。下一方向须先说明新的信息或明确业务问题，不在同一窗口继续公式试探；荐股/LocalSIM不直接采用截至9月30日的研究模型。旧实验、模型、产品和全部历史记录继续保留。

### 1.26 成员股损失目标可行性与配对候选设计历史（2026-11-02；当前终态见§1.27）

#6994已合入`0471ae0c4a533449e39916d09787334e692dc40b`的[真实新买诊断](../analysis/hmm_l2_signal_value_diagnosis_20261101.md)确认：原行业loss在实际买入股票上的全期亏损IC约0.0382，组内成对排序不足以支持推广；高风险股仍可能贡献上涨收益。用户随后要求执行目标可行性对照及详细设计，不据持有期中位数直接改5D、不调κ或重跑QE。

本轮只读复用原冻结release/训练期，在as-of PIT成员和严格前置流通市值固定的条件下比较A原行业路径、B固定组合损失、C成员个股负收益加权均值。774个成熟训练日期×131目录共101,394键，96,972可比、4,122固定成员端点合法NA、300原A不可用；未知价格缺口为0。合法NA由停牌解释，未补价或移除股票后重归一化，未请求数据窗口改数据。原生价格沿现有reader唯一整数厘与前缀解码，不把复权价格和原C-010混为同口径。

B/C平均损失2.147011%/2.951133%，平均抵消量0.804122个百分点；39,655个组合未亏损键仍有成员亏损。共同45个可定义的真实新买日期上，实现个股亏损与A/B/C的相关约0.105235/0.121965/0.179750。这是标签关联而非预测效果；同日相关、上行机会、合法NA偏差和回溯分类限制完整保留。见[目标对照报告](../analysis/hmm_l2_member_loss_target_feasibility_20261102.md)。

当时设计为[成员损失D1～D6](hmm_evolution_phase2_l2_member_loss_detailed_design_20261102.md)：C为唯一新候选，B在同mask/特征/scaler/算法/窗口下作控制；旧A原样只读。设计#7008已合入，源码/CLI/测试已实施并创建#7013，当时正式fit为0/8。prepare固定`cb889ddc…`身份，共同mask为88,929行/714日及89,569行/715日。各比scratch少1行，原因是正式reader保留603056.SH在2026-01-09日内停牌但有收盘的成员，随后必要端点全天停牌使2026-01-12/801178.SI标签合法NA；不补价、不删成员重归一化、不判全模型失败。该待运行状态现已由§1.27完成终态取代。

主研发问题转为能否改善实际候选股票亏损识别，MSE只作诊断，不再仅因拟合均值误差略降就建议新QE实验。没有改善则结束，不开第二候选；合法停牌/单成员/无官方指数不会导致全行业合取拒收。生产采用、QE账户实验和荐股/LocalSIM接线仍各按其业务owner执行，当前无新生产动作。旧成果、实验和精确合同全部保留。

### 1.27 成员损失8-fit完成与新release/Q4连续包（2026-11-06）

#7013合入`2866c1bd02dd0aac0627245a854605fd02f83377`后完成正式8/8 fits，无重试、两process字节一致；B/C共同mask和scaler相同。125日×131=16,375行/臂完整可用，评价15,063可用标签、2个合法端点NA、1,310未成熟。真实新买99个共同可定义日期，A/B/C日均亏损Rank IC=0.038217/0.032329/0.078232，C−B=+0.045903；Q2/Q3差分别+0.042852/+0.050044。C目标MSE skill约4.4198%，不是收益指标。

C高风险组约50.17%股票仍上涨，不能据更好亏损排序自动禁买、降仓、套1-p或替代默认版本。该模型是HMM模块下的成员损失Ridge，不是新HMM状态模型。有界历史双入口已核验，不代表当前实时DB采用。正式结果仅引用既有`F:/Dev/AIstock_runtime/hmm_l2_member_loss/20261102/result_summary_v1.md`，acceptance=`ac7da595ce37ec827255c784d462069899c05337233c46ee82133a4bcefc6cf6`；不复制账本/重建历史证据。QE_READY=NOT_EVALUATED，经济增益未证明。

用户批准[新release/Q4连续包](hmm_evolution_phase2_l2_member_release_q4_detailed_design_20261106.md)：显式绑定10月30日统一release，旧Q2/Q3以原模型在原生效期内零fit重新读取并推断；Q4训练事实2023-10-01..2026-09-30、标签须在9/30前成熟，预测请求至10/30完整17日×131=2,227行/臂，模型有效期仍为10/1..12/31。原20D、10D、Ridge/seed不变。现已在固定研究HEAD `25e5a8ffcf273271793fa4baf68a2bdaff2257fd`完成新Q4两目标×双process共4/4 fits，字节一致，旧8-fit和新4-fit预算均耗尽；后续文档/补充边界修复不改写该研究执行身份。

本次冻结manifest=`772112c58f959748787b939e33ec874fb0766ca921d88eddbd49c131c3b3c43d`。初查原full C-013仅至9/30、首个未覆盖as-of为10/08。HMM后续已构造显式release L2消费绑定：旧范围原resolver不变，仅在旧截止后读取同release正式membership及共享code map，再经原正式L2文本投影计算，不伪造L3、改旧bundle/hash或声称严格历史已知。真实17日83,565股票日全部resolved，缺失0；新binding与旧C-013分别记录身份。独立价格reader修复解析继承的float32编码链，不加epsilon或读取旧行情补数。完整正式预检已PASS（716共同训练日、89,871共同有效行），不再把它记为待执行或基础数据缺口。

原全行业结果引用`F:/Dev/AIstock_runtime/hmm_l2_member_loss/20261106/result_summary_v1.md`和同根`postseal_v1/analysis.json`，保持不变。全行业共同125日上B/C对成员亏损的平均Rank IC为0.186587/0.255571，差+0.068984；这是新release全行业诊断，不能冒充真实新买99日增量或账户收益。C高/低风险组平均成员亏损5.8694%/2.4902%，同时上行5.1206%/2.0595%，不据此自动禁买。Q4只有7成熟日，B/C为0.664752/0.661386，差−0.003366；10日继续未成熟。

同日接续已完成固定真实新买队列核验及有界数据库实读：复用原1,269个唯一股票日，主口径1,181成熟/88未成熟、99共同可定义日期，B/C为0.032329/0.078232，差+0.045903；与旧release同队列结果一致。C高20%实际新买299条的参考收益按股票日合并为+1.9441%、按102日期等权为−0.0678%，两者均保留，不能选择有利权重冒充账户收益。9/30和10/08两决策点各131行业、265日上下文的真实DB只读比较通过；双process相同，跨来源预测最大差3.43583e-10、特征最大差1.81114e-8，未伪称跨来源bitwise相同。该证据是historical_current_revision，不是当前forward或全142日数据库验收。结果在同根`value_dual_v1/`。

C文件transport覆盖4/1..10/30完整142日×131行，SHA=`5d41be51fee66df0f58d47cda24f2eb07004427e163222288b8d18c749020ea7`，绑定为`value_dual_v1/consumer_binding.json`；它组合原三季度预测，不重推、不覆盖旧资产，也不是旧QE已准入schema。QE须按其合同完成AF、映射、CAS、显式准入、Composer及B0/C六账户。已取得的QE 11/6 03:10回执仍为AF/source桥接阻断、零新账户；其中“待HMM新C”的旧描述已由本交付取代，不能以旧回执断言新文件不存在。

零fit机制诊断`continuation_v1/mechanism_diagnosis.json`：主口径C对亏损/正收益/绝对收益的日均Rank相关分别0.078232/−0.011984/0.090678（99/107/114个可定义日期），与原volatility_Nd相关0.348102。控制该波动代理后的98个共同日B/C为0.017754/0.080326，不能将C简单等同波动率。逐一剔除109个样本行业后的C−B仍为+0.037795..+0.051740（98–99日），六个月点估计均正；这是描述性敏感性，不是独立显著性或新增门禁。按原QE shift=1对齐旧封存AF后，三个seed的共同日偏Rank相关增量分别+0.073611/−0.015672/+0.054018（90/90/96日）。因此只支持保留一次既定QE场景验证，不支持“稳定增益”、再调参、禁买或提前晋升；旧AF与新release结果的跨版本比较明确披露，不冒称新release AF回测。

10/29完成审计已由数据窗口BUG-2177正式验证发布，HMM当前源码复验原completion条件通过：row_count=5,223、需求5,216/5,216、physical=5,654，revision=validated_revision=1、VALID。没有放宽行数门或要求补行情。剩余在线分类authority止10/22；官方10/12观察来源与10/29 PIT均覆盖4,918只股票，但无法证明后续无修订，不得回填知识时间或只延长hash/日期。按原双入口设计§4.1处理合法来源、观察时点及新绑定；本轮不把它自动登记为源码BUG，不宣称当前在线就绪。精确复验在`continuation_v1/online_probe.json`。生产/数据集/profile写入、服务控制、新fit及新QE任务均为0。

终止于完整新资产/有界验证/价值诊断和单一QE交接，或真实输入/权限阻断。QE执行账户实验，HMM不改QE或代为提交；10月标签仅7日可在10/30前成熟，另外10日保持未成熟，不缩预测窗口、不读截止后的outcome。无生产、数据集/profile或服务动作。

### 1.28 阶段复盘与价值优先的收束（2026-11-07历史快照，当前见§1.29）

当前不是“所有成果为零”，也不是“已有可推广的盈利模型”：共享文件/数据库输入、131行业身份、合法NA、冻结模型推断与历史研究产品均有可复用成果；C在真实新买队列的亏损排序较配对B改善，但账户价值尚未评价。旧十五账户中M1相对B平均净收益少4.584个百分点、MDD幅度少1.530个百分点；旧自然新买R-entry相对B0仅多0.069611个百分点、MDD幅度少0.022462个百分点，约77.95%增量来自7月。数字分别属于§1.22及§1.25的不同模型/消费，不拼接成C的成绩，也不因小幅为正便宣布稳定有效。

本轮已完成的错误归因复用`F:/Dev/AIstock_runtime/hmm_l2_member_loss/20261106/value_dual_v1/cohort_facts.json`，只用截至9/30成熟的1,181股票日，88未成熟保持；结果为`F:/Dev/AIstock_runtime/hmm_l2_member_loss/20261106/continuation_v1/error_attribution.json`，文件SHA=`fef3997c689bd92c442953c5a562d115dd39e3856bdb97d942b3bc93b73f704e`。按原全131行业排序的C高20%组有299股票日，占成熟样本25.32%、亏损标签幅度24.46%、上涨标签幅度36.03%；两种方向都要报告。它们是重叠10日单位名义标签的分布，不是账户资金、可节省亏损或真实机会成本。亏损差加权排序一致率按日期等权B/C=51.34%/54.14%，合并股票对为49.74%/48.53%，不可择优汇报。147个多股票行业日中53组同时有涨有跌，不能由此断言L2无效、计算不可约误差或另开个股模型。既有分析已足够定位“识别有风险”与“值得少买”不等价，本轮不再扩展相同诊断。

**方向调整是收敛决策，不是再换一批模型。**过去的主要失配包括：把三态结构合格误当价值目标；用风险概率/损失排序推断买入和仓位效用；消费方式改变原策略后混淆模型与执行效应；围绕准备、记录和微阶段反复投入。真实数据/程序修复有必要，但不是继续无限准备的理由。当前负取舍和弱增量不能主要归因于门禁过严；也不要求取消PIT、身份、数值、真实NA保护来制造成果。

当前只做一个连续业务包：既定QE B0/C对照的经济分析与首次合法实时零fit验证分别推进，再给出§7的有界取舍。成员C仍为20维、季度、10日损失Ridge，不是新隐状态HMM，不是概率；两批fit预算8/8及4/4均耗尽。若有依据继续沿当前损失目标提出一个模型修订，须说明它如何帮助区分“有下行但上行补偿足够”和“下行损失不值得承担”，给出可检验假设与单一变更/预算；这是当前分支的方向要求，不是新信息集、公式、训练授权或所有L2模型的额外硬门禁，不强求先证明某个唯一根因。

接续状态：QE `tmp/handoff/qe-member-loss-consumer-20261105/run_v3/state.json`的11/7 00:25上海回执已记AF版本桥接合同完成，但正式准入、同release映射、完整Composer仍未完成；`HMM_redelivery_required=false`，新六账户尚无结果，不再向数据窗口重复请求已解释的旧缺口。在线官方11/6 19:08观察见双入口设计§4.2及#7089；最早11/9 source/as-of、11/10 decision，完整264日业务预检及当前C双process零fit仍待合法日期和事实。原logistic模型的authority准备request不等于C推断；不得只换输出字段或借旧概率验收C。文件经济交付不被在线日期等待阻断，实时技术通过也不自动启用荐股/LocalSIM。

### 1.29 成员C经济终态与短期上下文取舍（2026-11-09）

QE任务`qe_20261107_123555_6217`恢复Loop7～12于11/8全部完成；原Loop1～6失败原样保留，不用task总体failed否定六个有效账户。新实验使用同初始资金1亿元、相同seed和执行合同，B0/C各三账户完整覆盖2026-04-01..10-29的141经济日，信号覆盖至10-30共142日。C仅按已批准κ=0.10调整自然新买预算，既有持仓不因本公式额外调仓。

HMM已直接读取两节点原生report、positions、消费日志及资产pin，逐对核对日期、费用记账路径和预算守恒。C相对B0收益差按seed42/2024/2026分别为+0.060916／−0.043088／−0.019788个百分点，平均−0.000653个百分点（−653.11元）；平均最大回撤幅度多0.069837个百分点。4–9月平均收益差+0.021307个百分点，10月分段平均差−0.019455个百分点。初始资金口径与API首日收盘归一化口径不混用，三个seed共享同一市场路径，不是三段独立市场证据。该结果不支持C＋当前自然新买公式晋升或追加相同研究，不外推为全部L2/HMM方向无效。原结果`F:/Dev/AIstock/tmp/handoff/hmm-member-value-dual-entry-20261106/qe_member_result_20261108.json`字节SHA=`007ee44a7aa2622533881fddb47250efbbb593781c56a5fc882b51c83701ba42`；既有模型、预测、fit及历史回执不回写。

VIX只作为L2风险消费的外部辅助context开展已批准的零fit诊断。共享Cboe核定包manifest SHA=`5cf59b8af771588baf9f81115a532991ef18b339ae20842fd97adf968d299bf2`，历史publication仍为UNKNOWN/NON_VINTAGE。纽约16:15日终经DST换算至A股decision日09:15只是一项理论可得时点代理，不能把11月捕获当成此前真实发布时间。前一A股收盘cutoff作为时序对照保留；不把未知发布时间写成严格historical as-known。

此前完整1～5日诊断已报告全部horizon：115共同评价日中，开盘至第5日收盘的VIX变化／L2平均收益相关约−0.121，10日约+0.036；前收盘至当日开盘跳空相关约−0.332。开发期1日开盘后关系约+0.011、评价期约−0.194，稳定性不足。4日结果较强也不据此选4日。本轮固定5日主诊断、1日开盘冲击及10日原参照，进一步对齐已完成QE真实新买、成交和持仓；这是研究分析范围，不修改原模型horizon，不允许新增fit、阈值搜索或消费公式。已在开盘发生的持仓跳空不能算作开盘后可避免损失；A股新买1日收盘标记也不是T+1允许的当日卖出。

**已完成的可执行队列核验**：读取上述QE三个B0账户的141日原生订单指标／持仓／预算，2,352条自然新买计划、2,293条有成交、59条未成交，未混入额外新买名单。订单成交量与持仓变化、订单总额与日级指标核对通过；使用同一冻结release及实际QE计价基础，不用默认价、行业或未来数据补缺。21,191个持仓收盘标记中3个与文件价格有float32舍入差，最大相对差1.04e-7，如实记录而非宣称逐字一致。原生逐股票订单指标可读成交手续费，这比先前只读report得到的“精确费用未记录”更细；不改原六账户净值或重新扣费。部分旧持仓缺当日QE映射，价格参考保留、需要L2控制项的日期明确不可用，不默认继承行业。新买映射完整。

以日期为统计单位、三seed配对均值而非三段独立市场，5日主结果为：计划新买开盘参考138日相关−0.060835；实际成交均价起算的固定持有参考136共同日相关−0.032322，控制原L2成员损失及国内收益／波动后−0.038594，20日块重采样95%区间[−0.164145, +0.110588]。实际成交1日／10日参照分别139／131日、相关−0.058537／+0.064469，区间均跨零。不同horizon成熟日期和队列分母分别报告，不能把它们与前述115日全行业结果当成严格配对的执行衰减证明。141日原账户没有缩短：5日末3个decision、10日末8个decision在冻结cutoff前不成熟，少数无成交日期不捏造持仓；没有真实行情缺口需要数据窗口补造。

按VIX变化大于0的自然分组（描述性切片，**不是批准的禁买阈值**），实际新买5日参考涉及约40.70%成交预算，平均下行幅度2.4055%、上行幅度2.1227%、净价格收益−0.2828%；不能只报告可少受的亏损而隐瞒上涨。分段参考收益Q2为−1.2823%、Q3为+1.0224%、10月为−2.2654%，10月仅13共同日。即使假设不买可节省0/5/10/20bp来回成本，Q3错过上涨的代价仍约1.0224/0.9724/0.9224/0.8224个百分点；没有稳定的新买禁买依据。这不是实际现金留存／再投资／后续持仓反馈的账户反事实，也不是策略净收益。

旧持仓与VIX变化最明显的关系仍是隔夜跳空：140日相关−0.367436，区间[−0.572237, −0.131540]，开盘后已无法避免。旧持仓开盘后5日固定持有参考137日相关−0.119911，区间[−0.222113, −0.022341]；需要L2映射的条件分析只有125完整日，偏相关−0.137566。该分组毛参考差约+0.4288个百分点，但假设卖出并恢复持仓会**增加**成本，0/5/10/20bp后参考差为+0.4288/+0.3788/+0.3288/+0.2288个百分点；不能套用“不新买可节省手续费”的正号。这些区间未作多重比较校正，现有持仓／成交是原策略结果，未实现卖出、恢复、同敞口参照及可成交约束，不是可采用的仓位公式。

**一次取舍**：本轮结论为“新买消费证据不足；已有持仓5日风险context仅保留弱线索”。不启动VIX新模型、阈值搜索或新QE实验，不将VIX用于个股重排序／直接禁买，不自动替代C或接生产。若继续，唯一值得先设计的问题是：在完整L2持仓及原股票选择不变下，一个明确的短期风险处理规则能否在同敞口对照、实际执行成本和恢复规则下减少损失；VIX只作辅助context，不另开大盘模型。该消费合同尚未批准，本轮不制定或执行具体仓位比例。若没有可执行且可比较的单一规则，则不扩大本线投入。历史发布时间UNKNOWN继续限制因果强度，不能靠多跑seed解决。

本轮只保留紧凑最终结果`F:/Dev/AIstock_worktrees/hmm-vix-actionable-value-20261109/tmp/handoff/hmm-vix-actionable-value-20261109/verified_result.json`，字节SHA=`979a2e652f4b8a450a9fcf1bd1fc7206a164258ab7c031cc6665b05cb65045ba`，执行源码HEAD=`db71dd636299e8fdb56ab437fccf9136e35645d3`；后续文档提交不冒充研究执行HEAD。两轮作者审修（非独立第三方）包含原生来源／时序／分母检查、224项另一算术路径和36项QR条件相关复核，修正了持仓退出成本方向；未重跑账户或训练。全部原资产未覆盖，fit／推理／数据库写入／数据集修改／服务操作均为0。

### 1.30 后继单一持仓参考设计（2026-11-09批准/源码历史快照，终态见§1.31）

用户在§1.29和#7162完成后要求继续，并于2026-11-09明确答复“批准完整推荐合同”。当前唯一新直接设计为[L2已有持仓VIX辅助参考](hmm_evolution_phase2_l2_holding_vix_reference_detailed_design_20261109.md)，`L2-HELD-VIX-D1～D6`已精确批准。VIX仅决定研究episode的市场context，冻结C的全L2相对损失秩决定有界处理比例；不变成个股重排序、独立大盘模型或新买禁买。单一0.10最大持有数量减少、VIX变化>0共同触发、五个交易session后现金恢复及成本由本次批准固定，不冒用旧κ授权。

本参考明确B_hold/R_hold/X_hold，而非原B0账户：同一起点持仓，R按L2处理、X按相同开盘减仓金额均匀处理，现金/恢复/0/5/10/20bp名义成本完整计量。X使用开盘参考价匹配暴露，不能称09:15可下单策略或全程同暴露；不重现原策略之后的交易反馈，不把不重叠事件收益复合为NAV。若没有可解释的行业增量/机会成本优势即结束，不继续找阈值。HMM按本次批准完成这一低成本零fit参考；有真实研究价值才建议QE由其owner设计/执行账户，不直接提交新实验。

当时设计#7163已合入；源码、输入pin核对和两轮作者审修完成，定向28项通过，正式参考结果尚待完成（后续由§1.31闭合）。没有新fit、模型推断、QE账户或生产动作。历史publication UNKNOWN/NON_VINTAGE和回溯分类边界不变，原8/8＋4/4及全部资产保持。源码目录分类backend-main不降级；本参考是独立CLI，不依赖后端加载或为记录重启。实时技术核验仍按§7合法日期与必要性后置，不拿旧logistic代验C，不为等待凑时长。

### 1.31 已有持仓参考正式结果与停止（2026-11-09已完成）

源码#7165最终HEAD `21ac1a6884cddbd314f1bcfa3b109d4fa6598a02` CI通过，merge=`09cd55b0d75983453283ad694d4941d13b9b6ba2`；在该干净合入HEAD执行唯一参考。141日审计包含19启动/76等待/19恢复/27非正VIX；19个共同episode×3seed=57事件全部可估值，原142日×131输入保持。独立Fraction库存＋现金算术路径8,468项通过（同一作者，非第三方审核）。结果文件`F:/Dev/AIstock_runtime/hmm_l2_held_vix_reference/20261109/run_v1/result.json`，SHA=`6d7c8d45ddb69e1c5d6bb559fbe27be2759d8a88b63a07d2be281c86970ba015`；完整pin、分段、费用、NA和复核见[直接设计§12](hmm_evolution_phase2_l2_holding_vix_reference_detailed_design_20261109.md#12-唯一参考结果与停止取舍2026-11-09)。

以每个事件原持仓预算为分母、三seed先配对后平均：10bp主展示R−B=−0.0408657个百分点，R−X=+0.0002019个百分点；0/5/20bp下R−B也均为负。平均减持5.68614%；避免负贡献+0.1231402个百分点，小于错过正贡献0.1583198个百分点。Q2/Q3/10月与最大事件敏感性完整报告，不因某段好看改变规则。没有拼接账户NAV、MDD或年化收益；X只匹配开盘金额，不是09:15可下单政策。

2,866条持仓-事件中3条合法分类NA保留原持仓不overlay，30条含合法停牌事实；参考估值不是实际可成交，限价/成交/费用仍`NOT_SIMULATED`。不存在需数据窗口伪造的补数；UNKNOWN/NON_VINTAGE和回溯分类边界保持。终态为`STOP_NO_INCREMENTAL_CASE`：精确组合没有值得推进的增量且机会成本抵消避损，不再试阈值、期限、幅度、seed或新fit，不安排QE新账户/生产采用。不是证明所有L2/HMM/VIX无效。源代码/CI、独立CLI研究完成与backend加载/生产采用分别记录；本次数据库访问/写入、数据集/profile修改、服务操作均为0，不为研究记录申请重启。

### 1.32 已完成：有符号成员收益研究与精确停止（2026-11-09）

用户要求执行下一步后，HMM完成历史去重和旧TRAIN载体零fit核验，提出[唯一详细设计](hmm_evolution_phase2_l2_signed_member_return_detailed_design_20261109.md)。历史上已有4维、官方行业相对CSI300、alpha=0.01的有符号收益模型，不能把“收益含正负”当作创新；本次拟保持20维/季度/alpha=1，目标改为同PIT固定成员和市值权重的 `S=U-C=sum(w_i*R_i)`，直接包含上涨机会。监督模型不因模块名称被称为隐状态HMM。

Q4已冻结TRAIN载体核对89,871行/716日，原共同mask不变；45,877负、43,994正，U−C与原B代数关系最大浮点差5.55e-17。3,609合法端点NA、1,310未成熟及原mask外316键均保留，不补值或重新归一。此结果只证明标签载体可行，不证明可学习性、Q2/Q3完整预检或收益价值；未读取新的评价outcome、未fit或推断。

公平比较不能直接使用旧Q2/Q3 C作为同输入控制：其训练manifest仍是9月版本，10月只是重推。推荐新S三季度×双process=6 fits，加同10月release Q2/Q3 C控制×双process=4，共10；Q4 C模型/训练mask/scaler身份精确匹配则零fit复用，失配停止而非自动加到12。旧8/8＋4/4、模型和QE资产原字节保持，匹配控制不算第二个可择优目标候选。

**状态**：`RESEARCH_COMPLETE_STOP_NO_INCREMENTAL_ORDERING`，`L2-SIGNED-MEMBER-D1～D6=APPROVED_BY_USER`。源码#7170、同hash provider定位修复BUG-2206/#7181及关闭同步#7182已合入，完整三季度预检PASS；研究固定clean HEAD=8f0a44dad48497ef5ce2cdaa0ded54831e56d684。新增10/10 fit完成，Q4 C原模型精确复用；双process模型及两臂各142日×131=18,602行预测canonical/字节一致，全部预测可用。目标有17,290条可定义、2条合法固定成员端点NA和1,310条未成熟，均保留，不因正常停牌或末端成熟期阻断全业务。完整结果与文件身份见直接设计§11.1。

L2全期132共同日S收益Rank IC=−0.0341349，负C=+0.0681971，paired差=−0.1023320；差的HAC95%区间[−0.4017086,+0.1970445]跨零。Q2改善不覆盖全期/Q3/Q4结果，不择期宣传。S的MSE/MAE比季度TRAIN均值基线高11.64%/5.81%；高−低20%组平均10日收益参考−0.82650个百分点，负C为+0.69023个百分点。固定新买rows保留2,053条，去重1,269键，114个共同可定义日期S/负C/差=−0.0241277/+0.0688134/−0.0929411。274项独立算术核对通过。按预先D5终态停止本精确组合，未交新QE；不是因0.02/显著性门禁、输入缺口或结构普查失败，也不是成本后收益认证。历史已消费、回溯分类、原生价格非total-return、Q4仅7成熟日及旧队列选择性保持。

### 1.33 零fit失败归因及唯一W完成/停止（2026-11-10～11）

用户要求执行下一步后，只读§1.32的已冻结TRAIN/模型/预测/评价，完成日期等权的方差、协方差和误差分解、共同尺度系数比较及2,340项另一算术路径核对；未新增fit、原始outcome或QE任务。完整紧凑结果及局限见[原S设计§11.2](hmm_evolution_phase2_l2_signed_member_return_detailed_design_20261109.md#112-零fit失败归因与后继取舍2026-11-10)。Q2/Q3/Q4 TRAIN日均IC=0.05327/0.06148/0.05170，但同日R²仅−0.000897/+0.005141/−0.001970；日期间部分占目标方差44.18%～46.17%、预测方差47.88%～65.74%。旧S原始总损失的改善可以主要来自日期间，而消费是同日排序；部分特征两部分协方差异号，但不是全面结论。

共同Q2尺度coef cosine约0.963/0.914/0.824，不足以证明机制漂移。原生未复权价格与新买复权参考不一致仍是已知局限，本轮未证明其为主要失败原因。旧载体标签/预测重叠仅Q2 60日、Q3 55日，不能替换正式132日评价，未用Q4标签回调早期模型。

唯一[W详细设计](hmm_evolution_phase2_l2_within_date_member_return_detailed_design_20261110.md)11/10为待批准提案，11/11用户明确“批准执行下一步”，现已完整完成并为`RESEARCH_COMPLETE_STOP_NO_INCREMENTAL_ORDERING`：保持S原标签/20D/季度/scaler/alpha，只在TRAIN拟合日期内的特征/目标残差，推断用当时feature-available完整L2截面中心化，不读取未来标签。新输出是relative score，不冒充绝对收益、概率或系数。批准并完成W三季度×双process仅6-fit；旧S/负C冻结预测直接作为消融/匹配对照，不重训控制。历史P2-3B/3C及L1 centered target与四特征L2相对收益均已做过，本方案不称为“首次相对收益”，不恢复其退役链。

这是一次有界假设检验，不是保证有效或新增数据。HMM原member_return模块追加独立W能力、专属CLI/测试，原S源码/schema不变；两轮作者审修、相关小矩阵52项/最终W13项、registry/L0/F2及CI通过，源码#7201已合入19af33c96389a2e4047d13948a4b3b32833483b6，并在该clean HEAD正式执行。三份原TRAIN/控制/特征完整预检PASS，6个独占attempt和6/6实际fit；双process模型及142×131预测canonical/字节一致，全部18,602条available，未因2个合法标签NA/1,310未成熟键删预测。

完整132日W/S/负C的L2 IC=−0.0746599/−0.0341349/+0.0681971，W−负C=−0.1428570（HAC95% [−0.4549568,+0.1692428]）；W−S=−0.0405250（名义区间[−0.0796888,−0.0013611]，不是多轮选择后的独立确认）。W同日误差略好于S，却仍弱于0相对score基线；高−低20%组10日收益参考−1.70554个百分点，不能代报NAV或净收益。固定新买114共同日W=+0.0100383、对负C差−0.0587751；相对S改善和Q2局部好看不覆盖主对象不足。Q4仅7个成熟重叠日；历史回溯分类和未复权标签局限不变。

1,380项零fit复核通过；梯度一阶条件仅代入已封存W系数，未求解或增加fit。新评价source identity与原S精确一致，115日旧TRAIN重叠只用于部分独立核算，不替代完整132日评价。结果F:/Dev/AIstock_runtime/hmm_l2_within_member_return/20261111/evaluation_v1.json，canonical=4666c1379078d95936f55b0e389a193be78c0ef1812b3c8c7a64ac318f57d723；完整pin/模型/分段/机会成本见直接设计§11。

按事前D5为STOP_NO_INCREMENTAL_ORDERING，结束本20D/Ridge目标变换路线；不是过严门禁、合法停牌/未成熟、输入覆盖或实现未闭合导致。不能再以“去掉日期间分量即可改善”为既定研发理由；不改中心方法、seed/alpha/窗口或翻转分数重试，不交新QE或默认晋升旧C。终极L2目标、全部历史与原始资产保持，未来具体新信息或不同任务可另讨论单一问题，不证明所有HMM/非线性不可能。无数据库/数据集/profile/服务动作，不为研究记录重启。

### 1.34 零fit经济口径配对及后继取舍（2026-11-11）

用户在W终态后要求连续完成“经济口径/执行时点分析→后继取舍→仅有依据时提出唯一设计”。本轮分析基线b545878037e7bd40bb648b906db67dfe71dff95d；HMM业务源码相对W正式HEAD无变化。仅使用原S/W绑定的10月release、正式行业/PIT/security/provider authority、同一前置市值固定成员与原冻结W/S/负C分数；不重构训练标签、不拟合/调参、不选季度/股票/收益更好口径，不把这些分析量替换原验收指标。

对全部132个成熟日×131目录行业逐键计算原生收盘、冻结Qlib复权收盘及同日复权开盘锚点，三种参考均固定t+10收盘终点；17,290个行业标签可比、2个合法停牌端点NA保持，末10个未成熟日仍保留原预测，不据此阻断业务。包含645,869个固定成员观察、5,024只不同股票；合法缺失与真实报价分别处理，无填补或重新归一。原生收盘的每日W/S/负C IC精确复现原正式评价。

| 完整L2参考（共同132日） | W IC | S IC | 负C IC | W−负C | W高−低20%收益参考 |
|---|---:|---:|---:|---:|---:|
| 原生收盘→t+10原生收盘 | −0.0746599 | −0.0341349 | +0.0681971 | −0.1428570 | −1.70554个百分点 |
| 复权收盘→t+10复权收盘 | −0.0760894 | −0.0316326 | +0.0667673 | −0.1428568 | −1.76071个百分点 |
| 同日复权开盘→t+10复权收盘 | −0.0761891 | −0.0266904 | +0.0611976 | −0.1373867 | −1.93675个百分点 |

行业原生/复权收益的绝对差平均0.20405个百分点，p99为2.40600个百分点，个别键可达7.40830个百分点；不是“价格口径完全无影响”。但逐日行业收益排序的平均相关0.9943163，冻结分数在两种复权参考下仍未改善。开盘/收盘锚点的绝对收益差平均1.38250个百分点，说明执行时点在收益量级上不可忽略，却未使本冻结模型排序转正。该开盘参考无成交、涨跌停可交易性、费用、持仓或现金路径，不是可执行策略/账户NAV；Qlib复权参考也未在本轮独立认证为完整total return。

原固定新买rows仍为2,053条、去重1,269键、1,181个有限股票参考、88个未成熟键。原复权参考逐键复现，114个共同可定义日W/S/负C IC=+0.0100383/−0.0241277/+0.0688134；当日开盘参考为+0.0178924/−0.0126397/+0.0656003，W−负C仍−0.0477080。原cohort的episode_loss全部未提供，不能把其固定10日回报称为真实持仓/成交收益，亦不重建旧QE账本来增加证据。没有因次要队列点估计较好而改变主对象或提交QE。

紧凑结果：F:/Dev/AIstock_runtime/hmm_l2_economic_alignment/20261111/alignment_v1.json，canonical=009a264f88f9c2579eb1c42b9ee4ade0a293053564c953948188f8a1835a3d9e；文件SHA=fccc913144cf5dc22d81c5b427da4c28febd36030186bd4aba3edfb0ec0dfde1，194,477字节。分析脚本仅在本任务ignored scratch，未新增业务reader/CLI或证据平台。第一轮核对原正式分数/队列、同成员权重、合法NA和average-tie rank，54,977项算术断言通过；第二轮用独立双重求和的session-lag HAC/均值/覆盖/原文件哈希路径复核633项通过。数据库/网络连接及Ridge/Logistic拟合调用设为拒绝路径，未触发；只保存本次必要结果，非独立第三方审核。

**取舍**：零fit包完整结束；未获得足以撤销STOP或启动下一fit的具体新依据，不另建无依据设计，不提交新QE、接荐股/LocalSIM或生产。该结果只说明价格/锚点的评价敏感性不能直接救回现有冻结分数；没有构造复权TRAIN或做配对重训，不能声称已排除训练价格污染、证明复权训练无效或所有20D/非线性不可能。维持当前20D/固定成员/季度/10D/Ridge目标变换路线停止，不借本分析变相重开。未来若有具体新信息、明确不同的可消费任务或独立新证据，才讨论一个有边界的问题，不新增“先证明可学习性”门，也不为保持研发运行强行训练。无新增数据准备请求、依赖/DB/DDL/DML/profile/服务动作或重启需求；既有消费者不撤销、不默认替换。

### 1.35 新增信息P0及唯一融资余额提案（2026-11-12）

用户在§1.34合入后批准执行后续P0：限半天、零fit，先核查现有文件中的新信息、语义/时点及历史去重，有具体依据才形成一个设计。分析基线486f7d24234435587dd32fd8c52f883308b27c4f；原S/W及C、VIX/QE结果不重跑。只读原10月底manifest772112c5…，原生margin/daily_basic/cyq文件hash逐个验证，按≤100,000行chunk覆盖2023-03-20..2026-10-30共876个交易日；不读新标签或按收益挑字段。

融资明细3,292,495行，所查md_rzye全部有限非负，每日3,356..4,109条包含基金的发布证券记录；不是全股票分母。估值PE/PB存在自然经济NA，财务快照缺可核验披露时点，本轮不并行建立估值/财务模型。筹码成本属于供应商价格/换手分布估计而非真实持有成本，不先验当作独立新事实。只优选一个问题：公开信用融资余额是否在原20D后，改善L2风险排序的漏损与错过上涨取舍？机制只来自账户杠杆/抛售研究的启发，公开余额不能观察账户杠杆上限，尚无效果证据。

唯一[融资信息详细设计](hmm_evolution_phase2_l2_margin_information_detailed_design_20261112.md)在P0/source交付时为SOURCE_CONSUMER_PREFLIGHT_PASS_MODEL_CONTRACT_NOT_APPROVED（本阶段快照；最新批准见§1.36）：原C成员损失目标、三季度/10日/参数不变，仅拟议新增“已观测融资股票子集余额/对应市值”一维、双session保守发布时间滞后；原20维及旧schema不改。主筛选用同mask控制、同预算排序参考的增量避损减错过上涨J，不把loss IC改善直接等同经济价值，不建设新QE/仓位公式或通用平台。拟议上限12 fits含必要匹配控制及双process；尚未获合同批准或执行。当前不是仅改Ridge/标签恢复已停路线，而是单独新信息问题。

共享PIT/C-013成员覆盖诊断2023-04-03..2026-10-30共866日均130/131行业有融资观察，801117.SI无观察应typed不可用，不能要求补造。尚未构造正式as-of停牌剔除、精确市值和旧TRAIN mask，不能声称完整21维输入preflight通过。P0当时融资300114.SZ资格窗口内461行、现302132.SZ415行真实存在，本lag/PIT内453个观察因moneyflow-only alias及HMM新source未支持而阻断；这一历史状态不改写为当时已通过。

**后续闭合/责任**：基础数据owner已交通用共享包X:/AIstock_shared_inputs/security_source_identity/20261112-margin-detail-v2，包manifest文件SHA=c6582501…、authority文件SHA=e6b984cc…；无需successor，原数据和active均未改。本窗按用户本轮指令只实现HMM source consumer、显式双身份/文件pins及来源反向映射，旧20维reader仍使用旧pins。Windows完整来源/PIT预检与WSL rdagent-gpu fresh-process来源绑定PASS：4,973键/39,784字段错配0，目标股票实际融资事实2022-10-24起旧代码560行+新415行，453个原未解析观察已消除；保留未知历史发布时间及非vintage边界。30项来源/security定向测试、L0及两轮作者审修通过；用户已要求接续本批源码/文档交付，实际PR/CI/合入以GitHub记录为准，无训练授权。来源/PIT最终回执F:/Dev/AIstock_runtime/hmm_l2_new_information/20261112/margin_source_preflight_v2.json（SHA2fd2ec56…）；原P0资格/覆盖历史保留，完整pins/源码/局限见直接设计§4.1。本轮DB/数据集/profile/fit/QE/服务动作0，不要求为了离线研究重启后端；剩余完整特征/共同TRAIN预检由HMM在新模型合同批准后完成，不再要求基础数据窗口补造或改数据。

### 1.36 融资信息D1～D6正式批准与接续（2026-11-12批准时快照；终态见§1.37）

来源consumer #7227及预检交付后，用户对本窗明确提出的“单一融资余额特征、固定双session滞后、匹配控制、最多12 fits及连续实现/完整预检/价值评价”答复“批准执行”。[融资详细设计](hmm_evolution_phase2_l2_margin_information_detailed_design_20261112.md)D1～D6转APPROVED，基础release772112c5…与共享包c6582501…继续冻结。此前§1.35的“未批准”为source阶段历史，不覆盖本次批准。

范围为独立risk_l2_margin_information模块、同名run CLI、直接测试及两份既有HMM设计；只读复用原20维、C目标与季度/文件/数值内核，不修改旧模型、全局特征、其他模块或数据。源码已实现并完成两轮作者审修、38项直接回归；完整业务预检/fits/经济结果尚未产生，当前fit=0。两臂共享样本/前20维scaler/日期权重，融资空观察typed保留，不补零、不要求所有行业通过。

在同一连续任务内完成精确HEAD CI/source交付、完整融资/资本/停牌/共同mask预检、固定attempt、双process模型和142×131预测/事前分组封存，最后才读取已消费评价事实。以J≤0停止本余额信息问题；正值也仅研究线索，披露机会成本、覆盖/区间/季度、固定队列及价格敏感性后才决定是否值得交QE owner。无新QE、生产、依赖、cleanup或服务授权；来源已闭合，不再把HMM业务预检交数据窗口。

### 1.37 单一融资余额信息M研究完成与停止（2026-11-12）

严格执行批准的单一21维候选和同mask C20控制：完整866日文件预检、三季度训练样本88,212/88,851/89,152行及各自前20维scaler/日期权重闭合；旧控制不能精确复用，正式预算12/12已耗尽。源码#7228合入133cf8bbcad987f1f616b8d1234d3e65788567db；实际研究HEAD=3899adf305be588e56438cfebee7f08b1f12e644。双fresh-process模型、完整2026-04-01..10-30的18,602行预测及事前分组逐字节一致，封存后才读评价事实。每日目录131，M有130行业可估，801117.SI无融资观察保留typed NA，不伪造余额；C20完整131，配对比较使用事前共同130且价值分母仍固定131。

132成熟日J=−0.2023829bp，分解为增量避损−0.1755141bp、增量错过上涨+0.0268688bp；HAC lag9区间[−1.2636535,+0.8588877]bp。Q2/Q3/Q4分别+0.0717045/−0.2780119/−1.8494342bp，Q4仅7成熟日，另10日未成熟保留NA。M/C20损失Rank IC=0.2752633/0.2756170；复权敏感性J=−0.1920306bp，未改变取舍。原固定新买队列去重99个可估日IC差+0.0023808，区间跨零且seed非独立，不据此推翻主量。以上为重叠10日gross固定预算参考，不是可交易账户净值、成本后收益或严格历史as-known。

正式终态`STOP_NO_INCREMENTAL_VALUE_REFERENCE`，非数据阻断或高显著性门拒绝：原合同只要求主量均值>0，本轮点估计为负；跨零区间同时禁止宣称融资信息普遍无效。结束本精确信息/目标/模型组合，不追加融资净流/借券/阈值/lag/seed/窗口/算法，不自动安排QE、荐股或LocalSIM。原C正损失IC不等于原消费有价值，旧经济终态保持。完成281项grid/预算/算术读回及7项独立矩阵形式HAC复算；这里“独立”仅指另一路数值计算，不是第三方审核。精确pins/模型及评价回执见[融资设计§11](hmm_evolution_phase2_l2_margin_information_detailed_design_20261112.md)。数据owner无待补任务，DB/数据集/profile/服务/依赖/cleanup动作均0，无需重启。

### 1.38 后继方向裁决及唯一N批准实施（2026-11-13，正式零fit）

用户要求按“方向取舍→有据的唯一设计→有价值才交QE”连续推进。以main=678f869a619004f68ba2684bf7d08dd9c6c72338核对直接证据，已确认C的波动/AF/真实新买诊断、S/W标签及日期内对齐、原生/复权/开盘、融资M及VIX均有结论，不再重新归因或整理历史账本；数据owner没有本轮待补任务。原131目录、L2研究目标、所有旧消费者和停止边界保持。

还确认2026-10-11已有20维浅树（官方L2相对收益、月度126日），负结果原样保留，不能把“采用树”作为全新方向。唯一值得有限提出的问题是：**在最新固定成员和日期内收益W的相同训练/预测载体上，条件交互是否带来对冻结负C的机会成本后增量？** 它不是新增信息源，也未证明线性限制是主要根因；论文仅提供趋势/流动性/波动条件关系的动机，旧负结果降低乐观程度，不证明本精确组合已执行过。

[唯一N详细设计](hmm_evolution_phase2_l2_member_nonlinear_detailed_design_20261113.md)拟逐项保持W的20维、固定成员S、日期内u/y、scaler、季度、10D、mask和日期权重，仅改变函数类；复用既有GradientBoostingRegressor完整64树/depth2/seed42参数和JSON内核，不另试HistGBRT/LightGBM、调参或选择更好目标。正式提案N三季度×双process共6 fits，W/S/C封存模型预测零fit复用；主量沿同预算减少最弱行业的J=增量避损−增量错过上涨，负C为主控制，W仅消融，不以胜过弱W冒称价值。

零fit直接载体读回已通过：Q2/Q3/Q4原TRAIN 88,929/89,569/89,871行、714/715/716日，全20维有限；原W/S scaler、C控制身份及行数闭合，Q4 C按旧member-release schema通过正式validator，不改旧对象。没有旧模型重推、评价标签重建或新outcome；本机固定sklearn1.8.0 API已验证，无新依赖。精确pins、6-attempt与封存/NA/预算/停止规则在N设计D1～D6。

P0设计合入#7232时为`DESIGN_COMPLETE_CONTRACT_PROPOSED_NOT_APPROVED`历史快照；用户随后“批准执行”，先进入`APPROVED_IMPLEMENTATION_IN_PROGRESS`。该批准完整覆盖实现—最小验证/CI—6-fit—一次价值评价，J≤0即结束本组合；实际已完整结束，最新结果见§1.39，不再保留源码/fit待批准或未完成的当前状态。无DB/数据集/profile/服务/cleanup动作，不把源码/研究批准扩大为生产采用；规划在一份必要设计中闭合，不增加微阶段或历史证据平台。

### 1.39 唯一N正式终态：浅树未产生价值增量（2026-11-13）

[N直接设计§11.1](hmm_evolution_phase2_l2_member_nonlinear_detailed_design_20261113.md)记录完整批准、实施与真实结果。源码#7234精确HEAD eff891447…的CI run43352234835全绿，merge/正式clean source=e3920b5a0d6e551f746f9aed120ab94de10bad59；Q2/Q3/Q4原TRAIN 88,929/89,569/89,871行及u/y/w/scaler/mask完全不变。唯一64树/depth2/seed42 N严格6/6 fits；两fresh-process模型及18,602条预测字节相同，完整131行业/142日全部预测可用，事前N/C/X预算先封存。没有控制refit、旧HMM重过滤、新QE或新标签选择。

主量N−C在132日J=−22.2849551bp/重叠10日gross参考，HAC95%区间[−81.2961102,+36.7262001]bp；增量避损−47.9257538bp，少错过上涨25.6407987bp仍不能补偿。N−X为130日−22.2844067bp，C−X为130日+0.5485645bp；两个合法端点NA在N−C零差权重下可代数相消，但对X不能，故**不同人口均值不可相加**。末10日1,310未成熟标签及2条合法端点NA保留，不因停牌/差行情/全行业合取判模型非法。复权同组主J仍−21.6972354bp。

全L2 N/W/S/负C RankIC=−0.0797919/−0.0746599/−0.0341349/+0.0681971，N−W=−0.0051321；N日期内MSE对0-score的skill为−2.4690%。固定新买原2,053行/去重1,269股票日及88未成熟保留，114日N IC+0.0571431虽胜过S，但对负C仍−0.0116703，不挑局部提升交QE。Q2主J+27.2846280bp亦不代表有效，同季对X为−30.1857138bp；Q3主J−60.4406586bp，Q4仅7成熟日−92.8641346bp，不能将Q4窄区间称独立强证据。

正式根`F:/Dev/AIstock_runtime/hmm_l2_member_nonlinear/20261113/`；preflight canonical=d1789377d0ee505ccf04aeeebee707da7519aa7f6f71f99ea262f305b6a17ae4，fit acceptance=94d0e3e759c85a0bba5edf8cbb14a79794b3a1e52cbc23ef2a763fc37133977c，prediction file SHA=f970ea04ccf5805fd8820213b11a1b09a302f1b21736673eb2198518123b71f7，evaluation canonical=3197354ab3a2411c4a975e2c7a2cf028158c0bfae7bc860cdbe71516836d479e。两轮结果作者审修及19,599项零fit identity/预算/J/HAC/旧W/队列断言PASS，非独立第三方审核。

**停止与后继边界**：本精确20D/固定成员/日期内目标/季度/浅树组合停止；失败来自主效应点估计，不是显著性门过高或数据尚未准备。区间跨零不证明所有非线性/L2不可行，但当前无证据支持继续增加函数容量、扫描参数或恢复旧预算。未触发有价值才做AF/QE的条件，不再为本包安排其他窗口任务。后继需要另有未覆盖的信息机制与场景价值问题，先以零fit证据说明，不自动开第二候选；终极目标仍是L2场景净价值，而非训练/资产数量。无生产或服务动作，canonical runtime分类backend-main保留，离线源码/研究完成不等于线上验收。

### 1.40 后继新信息P0：经营业绩披露源资格与最小交接（2026-11-13）

用户批准按建议执行连续任务：先零fit核验一个不同于现有价格/资金流/波动20维的信息块，条件成立才进入唯一设计和后续实施/研究；输入不足即以具体缺口交接结束P0，不强行训练。当前选择核验**公司经营业绩披露变化**，不是把公司预告当作卖方一致预期、把同比增长叫预期差，或将其他模块的分类阈值/策略借为HMM合同。现有N/C/S/W/M/VIX已足够支持原停止，不重做旧归因或重开预算。

基线main=`76b050e28941d7dda27d9bc31db3c12ca042a5a4`。纯文件/DB-network-fit poison回执为`F:/Dev/AIstock_runtime/hmm_l2_earnings_information/20261113/readiness_v1.json`，canonical=`57ec38a27468f8fe4b49eb79d6612c2941b7b98792b503f151d2efded2bbdfff`（去除自身receipt_sha256字段后，UTF-8、sort_keys、ensure_ascii=false及紧凑JSON），43项核验PASS；研究输入仍NOT_READY，经济效果未评价，新增fit/推理/收益标签读取/QE均0。没有新增生产源码或模型详细设计，只有本节/§7状态同步；数据缺口不是源码BUG或旧release损坏。

| 已核验载体 | 实际可用事实与限制 |
|---|---|
| 原10月release manifest772112c5…，文件SHA2242c442… | 280,176文件inventory中无forecast/express/fina_indicator/income/report_rc原始事件文件；static的bb_eps/bb_rev_yoy/bb_profit_yoy等快照没有ann_date/report_period/逐版本时间字段，不把交易日行日期当历史公告时间；未为资格核验重扫3.2GB static或850MB bak_basic全文 |
| 既有N3 source bundle `F:/Dev/AIstock_model_artifacts/advisory_n3_financial_event_source_readiness_formal_v1_20260905/financial_event_source_bundles/211b8db192c83b79f7731649e84a2f929c1d56579e337c438d84e90aa3fb7ead/` | 全部8个manifest成员hash/size及前后身份匹配；manifest文件SHA=fefa78a01f0cd5a26d9acfe9c5579b65656ce13ee3bb672d962d1338c9729da1；projection SHA=d9bda2d23335354bb99f04c5a11643ee56347ae2e8ac871f7bae77e39030bded，84,272行、7,061,459bytes |
| 该旧projection | 公告2023-06-16..2026-01-31、生效2023-06-19..2026-02-02；forecast15,564/express3,340/fina_indicator65,368。重复业务键/空身份/坏hash/按冻结A股日历的next-open错配均0；39,319条neutral保留。15列仅分类/日期/来源hash等，不含raw_payload、原始盈利区间及first_seen_at，不能由hash反推原文或沿用到后来日期后称持续无新披露 |
| 来源人口/版本 | 6,980个来源证券含BJ1,069个，不等于HMM当前PIT人口，不把非目标证券当缺失或直接借当前股票池。报告期尚未结束的640条forecast是合法事前预告，不施加report_period<=ann_date的错误门。原版本诊断记录fina_indicator 219个event-type漂移key，只保留事实，不借用Advisory漂移阈值或按未来是否修订删行 |

源码`backend/services/event_signal/tushare_event_raw_sync.py`及`backend/migrations/tushare_event_raw_schema_20260506.sql`已经定义三类source-only版本存储与唯一(source_record_key,source_row_hash)，但**本轮没有查询数据库，不能据schema声称当前DB覆盖已足够**。[forecast官方定义](https://tushare.pro/document/2?doc_id=45)为公司业绩预告，[report_rc](https://tushare.pro/document/2?doc_id=292)为卖方研报预测，二者不可冒充；后者也不是现成的一致预期时间序列。本轮只核对字段参考，不调用Tushare API。预告净利润区间的万元与快报金额的元必须在将来的明确输入合同中区分；未知单位不猜测。

**唯一数据owner需求，不要求重建dataset successor**：从既有`market.tushare_forecast_raw`、`market.tushare_express_raw`、`market.tushare_fina_indicator_raw`只读导出通用不可变共享包。参考当前可比TRAIN首日2023-04-03及最多252个session的源准备余量，冻结日历算得源边界2022-03-21..2026-10-30；这只是一次性准备范围，不是新模型窗口/252日特征/持有期批准。保留窗口内所有原始观察版本，至少含source_type/source_api、source_ts_code、source_record_key/raw_observation_id、ann_date/report_period、raw_payload/source_row_hash及真实first_seen_at/observed_at；原文中的first_ann_date/update_flag及数值字段按实际保留，缺失标UNKNOWN/null，不选择latest覆盖历史，不伪造首次发布时间。manifest记录分表/月份/版本数、单位、真实覆盖、查询范围及文件SHA；若实际来源缺口则逐段报告，不补零、前填、补采或扩为所有股票每日必须有公告。即使所有DB行导出完整，也不自动证明供应商披露全集。

**HMM回收职责**：数据窗口只交原始事实，不实现HMM特征/行业聚合或模型评价。HMM自行核验manifest、逐版本选择、date-only公告与T−1事实/决策cutoff的差别、共享security别名/C-013/PIT投影及完整131人口，区分真实无观察和源覆盖不足。旧Advisory next-open规则不能不经合同直接变成HMM时钟；NON_VINTAGE可作为明示限制下的回溯研究资格讨论，不能升级strict historical-as-known，也不要求数据窗口伪造古代捕获时间。只在上述事实闭合后形成唯一精确模型/目标/窗口/对照/预算设计，不把本P0算模型批准。实际不足就停在定向交接，不追加另一信息块或新QE，不为记录部署API/调度器/环境变量。

两轮作者审修（非独立第三方）：第一轮核对manifest/字段/全量旧projection时钟与原文缺口，纠正“公司预告=一致预期”“全部来源证券=HMM人口”“报告期在公告前才合法”的错误假设；第二轮检查来源与HMM的职责、date-only与决策cutoff、修订/原文hash不可逆、参考准备边界不是模型批准及旧N终态不变。父蓝图F2/diff通过；没有把资格核验或原字段存在写成模型可训练/有效。

本连续任务当前完成的是P0与剩余职责划分，P1/P2未执行，不声称整个研发长任务完成。没有修改QE/荐股/Advisory/本地数据管理代码、原N3 bundle、candidate或active profile；DB读写、依赖安装、服务控制、正式训练/实验均0，不需要后端重启。

### 1.41 财务来源闭合、唯一E21执行与停止（2026-11-14）

用户交付通用包后，HMM已完成逐行原文/版本/日期核验和目标PIT的C-013/L2投影复核；221,498条来自forecast32,604/express6,509/fina_indicator182,385，manifest文件SHA=`bbdaa3542d89fbbf8558a446da574914860babaa1e7e59dd62589257965d6f1c`，全部11个成员size/hash匹配。当前source资格为`VERIFIED_WITH_DECLARED_SOURCE_LIMITATIONS`，不再把数据owner原始导出列为待办。旧§1.40及其NOT_READY原回执保留，不篡改当时事实或重建candidate。

已新增[盈利披露信息详细设计](hmm_evolution_phase2_l2_earnings_information_detailed_design_20261114.md)。唯一E21在原20D外加入`netprofit_yoy`相对rank的L2加权均值，与同一事前共同TRAIN上的C20比较；不将forecast/express/多字段/多horizon并行搜索。新信息块不同于旧价格/资金流，但本次未达到正J资源条件。原季度/10D成员C目标/Ridge固定，只改信息以隔离归因；最大12-fit预算、252-session报告状态、ann<a回溯时钟及版本/证券消费规则于设计#7253合入后由用户2026-11-14“批准执行”整包批准，实际已同包完成；不是从文档合入推导模型或生产授权。

HMM源语义复核发现：netprofit_yoy的747个原key有内容变化，192个最早first_seen平手key字段冲突；300114/302132存在同一公司公告重叠；603400.SH/2026-04-22一条fina报告期为2026-06-30。这些不靠取latest/完整值、hash排序或改日期解决；设计分别定义并列歧义NA、正式身份事件去重和该类非法报表时序隔离。数字只用于来源审计，不冒称完整特征/TRAIN mask已闭合，不将全部字段的2,488个冲突误写成本次单字段冲突。forecast事前预告报告期在未来可合法，不套用fina规则。原文/单位/非有限/未知仍明示，不制造每日公告、行情或默认安全值。

11/14纯文件回读为`F:/Dev/AIstock_runtime/hmm_l2_earnings_information/20261114/source_qualification_v2.json`，文件SHA=`43ee5e93514c9f60f6581e2d923a528dfb22dc9bcb298fecde4cd61b7da72d9d`；16项纯算术例证只核对设计定义，不查询数据库、不读收益选择字段。数据owner仅在将来需要纠正精确异常源键时定向核验，不重导整包；HMM自己完成财务source投影、时钟/版本/行业状态、21维特征及共同TRAIN预检，不能再交回数据窗口。发布时间未知/NON_VINTAGE仍使研究限于backcast exploratory，lag/最早本地观察不能证明严格历史可得。

设计初版`DESIGN_COMPLETE_CONTRACT_PROPOSED_NOT_APPROVED`及源码阶段`CONTRACT_APPROVED_IMPLEMENTATION_IN_REVIEW`作为历史保留；当前为`STOP_NO_INCREMENTAL_VALUE_REFERENCE`。新增两个HMM service、一个离线CLI、直接测试，源码#7258 merge=`8ad642719332f490ac3d9bb46ddfa6b430545c03`，正式clean源=`5e03af2c558bd0baa32913a3224eaf5a2e227dcb`，31项直接测试/两轮作者审修/精确HEAD CI均通过。流水线#7261仅补三个测试映射，未改HMM或降低coverage；旧业务源码/数据零修改。真实财务reader182,385行核验通过；沪深域107,349事件、117个并列歧义局部NA，不混同全源192个key。

完整预检`prepare_v2`回执`e7f03157…`验证866日特征，Q2/Q3/Q4配对TRAIN为88,929/89,569/89,871行及714/715/716成熟日，新增特征没有减少原C有效TRAIN。12/12 fits完成，两process模型与完整18,602行预测/事前分组字节一致，三季度C20参数与原C完全一致；先封存再评价，无额外fit/搜索。所有预测可用，正常停牌/成员端点NA仍保留，没有全行业全通过门；主配对可估132日，X参照130日，末10日未成熟预测不删。完整回执与SHA见直接设计§11及`F:/Dev/AIstock_runtime/hmm_l2_earnings_information/20261114/evaluation_v1.json`（canonical `618b80c4…`）。

主J=−0.5939238bp，分解为新增避损−0.6060276bp减新增错过上涨−0.0121038bp：不是因为更保守而少赚很多，主要是新增信息使避损变差。95% HAC区间跨零，不宣称已严格证伪所有盈利信息，但原J>0条件未达到；Q2/Q3/Q4点J=−0.0081693/−1.1105304/−0.8176149bp（Q4仅7成熟日），复权J=−0.5816599bp。loss IC从0.2770878降至0.2748026；固定新买队列局部IC+0.0018473不覆盖主量。不是功效/显著性/覆盖门禁造成失败；没有改阈值求通过。按原合同结束本字段/rank/252-session/季度/C目标/10D/Ridge组合，不追加候选、fit、QE或自动AF后继。NON_VINTAGE/回溯分类、重叠gross参考非账户净收益的边界保持，终极L2增收/降险目标不变；本次工程完成不是经济成果。

### 1.42 E21后的研发投入取舍与唯一接续边界（2026-11-17）

本轮按用户“开始按建议执行长任务”完成方向取舍，不启动新fit、推断或QE，不重建旧账本。只将最新E21结果与已完成的场景证据合并解释：

| 证据及人口 | 实际结果 | 本轮可以据此决定什么 |
|---|---|---|
| C的自然新买B0/C三seed六账户，142信号日/141经济日 | 平均扣费收益差−0.0006531个百分点，最大回撤幅度多0.0698367个百分点；§1.29 | 当前C＋该消费没有实际采用依据；不能以全L2 loss IC较好宣称账户增益 |
| 已完成持仓C/VIX参考，19共同episode×三seed | 10bp主展示R−B为−0.0408657个百分点/事件，R−X约+0.0002019个百分点；§1.31 | 该规则的避损不足补偿上涨机会和成本；不是完整账户或所有风险管理无效的结论 |
| M、N、E21各自冻结匹配参考 | 主J分别−0.2023829、−22.2849551、−0.5939238bp/10日重叠gross参考；§1.37/§1.39/§1.41 | 各精确组合均停止；不混合不同mask/共同人口，不汇总成一条NAV、合并显著性或全部模型的失败率 |
| E21相对C20的最新分解，132成熟日 | 增量避损−0.6060276bp，增量错过上涨−0.0121038bp，J=两者之差 | E21主要是避损排序变差，不是“更保守而大幅牺牲上涨”；不能用一种失败解释涵盖全部候选 |
| C20及E21完整预测与X参照 | C20全L2 loss IC约0.2771；X参照130日C20 J约+0.5486bp、E21约−0.0275bp，区间均跨零 | 风险识别、资源筛选和可交易净增益是不同问题；130日X不能与132日主J直接相减或包装为收益证明 |

原C账户结果直接载体为`F:/Dev/AIstock/tmp/handoff/hmm-member-value-dual-entry-20261106/qe_member_result_20261108.json`（SHA=`007ee44a7aa2622533881fddb47250efbbb593781c56a5fc882b51c83701ba42`）；E21直接载体和SHA见§1.41/其设计§11。本轮只读消费原结果，不重算账本、评价标签、历史HAC或复制长期证据。部分旧`state.json`仍记录当时失败，不覆盖最终六账户完成事实；不因此向QE重新派任务。

**投入决定。** 暂停当前“原20维／季度／10日成员损失及其机械扩展”后继投入，不再因代码reader可用就轮询财务字段、扩融资特征、换树/seed/horizon，或把旧负分数翻转另报候选。S/W已经检验过有符号收益和日期内对齐，N已检验过有限交互；不能以“收益风险联合”“条件非线性”重新命名后恢复原预算。此为有限研究的资源取舍，不是数学上证伪全部L2/HMM、禁止维护现有业务，或新增结果后门禁。原模型、已交预测、原preset_A、运行消费者及全部旧终态均保持，不执行删除、回滚或默认替换。

**下一问题回到L2轮动的配置用途，而不是继续做风险overlay的局部改版。** 其他研究窗口已有一个固定20/60日行业趋势基准：T按可判定上涨行业分配、B同总目标股票仓位均匀分配，行业内成员等权。它不是HMM模型，也不是本轮新增候选。报告`X:/AIstock_factor_research/sector-trend-tracker-20261116/result.md`，SHA=`c1adfd8e811063ab6eef1ca0e3d022018ef9fd0f3c9d500950617a8420ee1dc2`；原目标SHA=`696a7e4b3230d7ecb4e62cfc525aab86b64c2c5415d8c9bcc302dcdb892bfce8`，绑定772 manifest及2026-10-30 cutoff，不与HMM已交资产换绑。全期毛上涨贡献捕获T/B为44.04%/41.87%，下跌贡献参与43.37%/40.78%；上行参与增加同时下行参与也增加，尚不能据此证明收益、降险或HMM有效。完整价格支持共同日期只有218日，不用可观察子样本拼完整NAV；其566信号日人口不与本线132成熟日直接横比。

本轮所读共享协作记录`F:/Dev/AIstock/tmp/handoff/qe-factor-trend-horizon-collaboration/coordination.md`的revision323及QE `tmp/handoff/qe-trend-parent-longtask-20261116/completion_v1.md`/`task.json`记载：绝对目标consumer已随#7282合入，双节点Composer/原生读取和DEV回滚验证已完成；该交付快照为8001加载待验收、两个正式账户未提交。早期报告“consumer待确认”已由上述后续源码事实接续，不能要求QE重新开发。本轮没有查询服务/任务仓库复验其即时状态，也不把快照写成实时运行证明。重启、正式提交与账户归QE/用户，不由HMM控制；本窗口不为该任务请求或执行重启，也不代跑账户。

**后继是一个条件式价值包，不新拆微阶段或提前开模。**

1. 有既定T/B实际结果时，HMM直接读取其原件与消费回执，区分行业选择、实际总敞口、整手/现金、换手费用和未成交。沿原完整564账户日/末日边界，解释全期及原定分期；不再让QE重复归因，也不将gross参与换算为净收益。若结果尚无，则明确外部既定执行未完成，本轮方向裁决和文档仍可独立完成，不反复轮询或为等待凑时长。
2. 若出现一个具体、尚未回答的L2配置问题，再同包提出唯一增量设计：明确是行业选择、状态持续/退出还是执行约束，保持比较中不变的业务条件，使用相同可交易基线评价净收益/回撤及机会成本。具体模型、公式、参数、目标、窗口和fit预算尚未选定，不能把本段当D1～D6精确批准或自动续训。不会同时开趋势、市场择时和股票重排三条线；L1/市场只能是L2的辅助context。
3. 若没有可解释的新信息或场景问题，则结束该方向的追加投入，不用“外部基准也未盈利”直接证明全部HMM无效，也不制造新模型详细设计。此不是所有新研究必须先证明盈利或必须等待T/B的全局门；用户可基于另一个独立依据另立一项研究。本轮没有这样的新候选，不为交付数量补造合同。

论文[Do Industries Explain Momentum?](https://onlinelibrary.wiley.com/doi/10.1111/0022-1082.00146)提供行业层面动量研究的动机，不证明本项目的20/60日、A股L2、成本后结果或隐状态增量；不能靠文献为已负的精确组合翻案。历史PIT/公告及分类NON_VINTAGE、已消费区间、合法NA与完整131文本行业身份边界保持。未来确有新消费时仍分别绑定其正式C-013/PIT及共享映射，不借外部基准的整数行业键新建HMM私有编号；UI最多30项只影响展示，不裁剪业务分母。

本轮设计交付只更新本蓝图，不新增无依据的模型详细设计、研究脚本、通用平台或实验记录服务。来源/工程通过不计作经济进展；本次方向裁决完成不提高历史11/17或L2产品完成度。当前HMM新增fit/推断/QE/数据库访问/数据集或profile改写/生产与服务动作均为0。

### 1.43 两批外部趋势账户结果与L2后继取舍（2026-11-18）

本轮只分析§1.42之后已经完成的原T/B及固定流动性代表股T_rep/B_rep，不重做旧HMM归因、原始账本、标签或账户。两批均不是HMM/jump模型，不能记为两个HMM候选失败，也不能将其研究工程交付计入HMM经济成果。2026-11-18通过正式任务GET读回：`qe_20261117_002630_51ba`已completed，有效T=Loop3、B=Loop6，原失败Loop1/2/4/5保留；`qe_20261118_105511_5a1b`也已completed，T_rep=Loop1、B_rep=Loop2。四个有效run均已入仓且research_valid=true；早期报告中的“原聚合task failed”“代表股尚未提交”是当时快照，不是当前待修任务。结果完整性与经济有效性分开。

**共同边界与比较单位。** 两批均为2024-07-02..2026-10-29完整564账户日、初始现金1,000万元；已消费signal为2024-07-01..2026-10-28，不把全部566个研究signal都报为已执行账户。正式结果身份一致：release=`qe_hmm_full_v2_20261030`、manifest=`772112c58f959748787b939e33ec874fb0766ca921d88eddbd49c131c3b3c43d`、profile SHA=`ca3fc50e75d64010d2cc91e5da5ef012cc3d6bfe8061f514ffe9d798ce2317e8`。原T/B目标SHA=`696a7e4b3230d7ecb4e62cfc525aab86b64c2c5415d8c9bcc302dcdb892bfce8`，代表股目标SHA=`f743ce621f6727b9e4754bec999c0718b9f901ec5839cc75dc68492dbe3df154`；未重写或换绑。两批都沿原20/60趋势及各自冻结预算，后者每月按过去log_amount20选一只行业代表，失效预算留现金、不替补或再归一化；改变了行业内选股及执行粒度，不能称为纯降费消融。

| 全期实际账户口径 | 原T | 原B | T_rep | B_rep |
|---|---:|---:|---:|---:|
| 扣费净收益 | −4.5515% | +6.8309% | −18.7001% | −16.0015% |
| 最大回撤幅度 | 15.7953% | 11.8138% | 30.6634% | 28.7878% |
| 实付费用（元，已扣入现金/NAV） | 1,359,224.87 | 687,580.53 | 680,706.85 | 813,676.78 |
| 平均目标股票敞口 | 41.6905% | 41.6905% | 41.6361% | 41.6263% |
| 平均实际收盘股票敞口 | 29.1021% | 40.0251% | 40.9158% | 41.5057% |

**费用解释与其限度。** 原T−B净收益−11.3824个百分点，其中T多付671,644.34元费用（初始资金6.7164个百分点），但实际成交损益加回实付费用后，差仍为−4.6659个百分点。代表股T_rep−B_rep为−2.6986个百分点，T_rep反而少付132,969.93元（初始资金1.3297个百分点），加回费用后的实际成交损益差仍为−4.0283个百分点。这里只做已发生路径的会计恒等分解，不是新的零费账户反事实；嵌套执行的外层report cost=0不代表免费，不能再从NAV扣一遍费用。降费没有挽救这两个精确用法，但也不能凭此将全部差额都归因于行业信号。

**敞口、时期与竞争解释。** 原两臂目标总仓位相等，实际T却平均少10.9230个百分点；代表股原目标有105日不等、最大差额0.565817个百分点，实际T_rep平均少0.5899个百分点。缺失留现金、整手/未成交与代表选择共同作用，不能称严格同实际敞口增量、用平均敞口除收益制造alpha，或把两个批次的横比当代表选择的单因果实验。完整分期和131行业/UNKNOWN均保留在源结果，不挑盈利片段：原T在2026H1仍少赚/多亏0.3505个百分点，较小回撤伴随22.2783%/43.0289%实际敞口；代表股2026H1的T_rep比B_rep少亏1.8326个百分点、回撤少0.5681个百分点，但实际敞口35.8450%/37.2612%不等。十月两批T均比各自B少亏，也不能覆盖全期反证。原T/B行业净PnL差正32、负93、零6，UNKNOWN单列；这是持仓成交归属，不是131次独立检验。原末日无当日报价持仓按原账面估值保留，不补零或宣称可立即平仓。历史分类known_at=UNVERIFIED、全区间research_feedback，不宣称严格历史as-known或未消费holdout。

**直接证据（复用，不重建）。** 原账户、39个时期及行业归因见`X:/AIstock_factor_research/sector-trend-tracker-20261116/qe_analysis.json`，文件SHA=`4d3831dabcb093a9fcd20b64ca28150ce17060e6891aa6e604e93658acc0f18a`；正式配置、输入及原件SHA见同目录`qe_sources.json`。代表股逐日/八个时期见`F:/Dev/AIstock/tmp/handoff/qe-parent-representative-longtask-20261117/representative_analysis_v1.json`，文件SHA=`10304efd9833d6d06a07dca43f11f8fcb7501df3b24058856a71728a28e341e4`；同目录`representative_account_sources_v1.json`、`representative_warehouse_v1.json`保存来源与有效入仓。共享协作记录revision339～340与本轮任务GET一致；不得用更早报告的汇总状态要求重跑。源文件由各owner保留，不另造长期副本或新账本。

**取舍与仅有的条件式后继。**

1. 本轮分析与蓝图同步闭合，原全成员趋势及单一流动性代表规格均无采用依据；不自动补账户、换代表数/刷新日/阈值/窗口，不恢复当前10日成员损失路线。全部旧模型、交付资产、preset_A和运行消费者保持；“结束追加投入”不是删除能力、宣称所有L2/HMM无效或暗改已批准合同。
2. 尚可区分的问题是“同一高流动性候选池中，代表能否兼顾行业跟随和上涨幅度”，不是再证明结构合法。因子窗口revision338已有存量ID1262条件用途证据；原式是负的60日个股减行业收益残差标准差（min40），没有拟合beta，不是HMM模型。其月初日期等权20日端点增量约1.463个百分点只是研究反馈，存在反例与重叠，非扣费账户。新LOO没有稳定替代依据，不自动注册新因子。来源`X:/AIstock_factor_research/industry-representativeness-20261118/result.md` SHA=`1c49582ee32ea7d389fb6cf276aa95bb67bcf4ab53626d761c81e3d2343ade8d`。
3. 最新revision341是因子owner的单一有界用途研究规划，将ID1262原式与已有相对强弱信息置于共同池作竞争解释，计算/正式新QE当时尚未开始；HMM不复制、增加因子或代批准其账户。其最终名单/共同人口及受控合同由因子/QE交付，旧T_rep不能冒充同候选域对照。HMM只在有新结果或明确交回的问题时一次性读回；无结果可结束本轮，不持续轮询凑时长。该外部研究不是本窗新增任务、HMM功能验收或生产采用前置门。
4. 当前仍没有一个足以据此新立项的HMM增量模型，不制造占位详细设计或先恢复训练。将来若有具体未回答的L2状态持续/退出或代表配置问题，先说明已有简单规则尚未回答什么，再形成一个完整可检验设计；不预设HMM必须获胜，不同时开行业风险、市场择时、股票重排多条线，也不设“先证明盈利才准研究”的新门。暂无可供荐股/LocalSIM直接采用的新经济模型；已交QE研究资产与已完成工程不是零成果，但不能替代收益/风险采用证据。

本次只读上述既有结果、正式任务状态与输入身份并核对算术，不fit/推断、不提交QE、不查写数据库、不改数据集/profile、其他业务源码或模型资产，不操作依赖和服务；不为研究记录要求重启。§1.1～§1.42及历史验收原样保留，当前执行以本节和§7为准。

### 1.44 共同池四规则结果接收与HMM方向取舍（2026-11-18）

本节接收QE revision347、因子revision348及QE ACK349已经完成的结果，取代§1.43当时“等待共同池研究交回”的条件式后继；§1.1～§1.43保留当时完整记录。2026-11-18本轮正式任务GET确认`qe_20261118_151311_d93b=completed`，updated_at=`2026-11-18T16:58:04.135866+08:00`，四个Loop均completed；冻结warehouse为4/4有效入仓、research_valid=true。A=Loop1/node1、B=Loop2/WSL、C=Loop3/node1、D=Loop4/WSL，不因wire T/B列名改变规则。后续revision351的OLD5/UPDATED3父包及323日账户属于QE其他任务，不混入本四规则结论。

**共同用途与精确边界。** 四规则共用高流动性行业候选池、原20/60行业状态及按日g/N预算；每月首个信号日收盘选择、下一交易日执行，不用月初state固定整月预算。A选成交额最高；B选原ID1262最高，即60个观测行“个股日收益−行业日收益”标准差取负、min40，不拟合beta；C选原ID1247最高，即20个观测行个股与行业涨幅差；D先要求1247≥0再选1262最高，无符合者显式用B（43次），不是隐式兜底。不可用预算留现金，不再归一化。共同账户为2024-07-02..2026-10-29完整564日、初始现金1,000万元，原TWAP/TAIL_BOOST及费用不变；release、manifest772112及profile身份沿§1.43，不换active、不补数。

| 全期实际账户口径 | A：流动性 | B：1262 | C：1247 | D：条件1262 |
|---|---:|---:|---:|---:|
| 扣费净收益 | −23.817% | −5.669% | −31.937% | −3.126% |
| 最大回撤幅度 | 29.242% | 11.652% | 36.202% | 14.857% |
| 实付费用（元，已扣入现金/NAV） | 589,710.11 | 648,340.43 | 684,453.32 | 738,895.36 |
| 平均目标股票敞口 | 38.423% | 38.455% | 38.425% | 38.443% |
| 平均实际收盘股票敞口 | 37.756% | 38.060% | 37.913% | 38.137% |

**已回答的配置问题与适用范围。** B−A净收益改善18.148个百分点、最大回撤减少17.590个百分点，六个不重叠阶段均收益较高且回撤较小；131行业净PnL差77正/40负/14零。因子归因中，上涨行业日少获136.421万元、下跌行业日少亏314.631万元，标签UNKNOWN差额+3.273万元仍在总额内。因此，原1262在本冻结共同池、预算和执行下有代表选择的相对防守价值，保留B作研究比较基准；不能称普遍上涨捕获、更高行业预测能力或可盈利策略。原T_rep/B_rep候选域不同，不替代本批A/B对照。

D−C净收益改善28.811个百分点、最大回撤减少21.345个百分点，支持本批联合用途优于纯1247代表；它不能回答D是否值得替换B。D−B全期仅多2.542个百分点，回撤多3.205个百分点、费用多90,554.93元；六阶段收益三正三负、回撤全部更深。2026H1多1.335个百分点，Q3反而少0.492个百分点，十月少0.021个百分点。行业净差58正/60负/13零；上涨行业日多获302.893万元，却在下跌行业日多亏275.947万元，标签UNKNOWN差额−1.522万元保留。故D暂不替换B，不事后切换有利月份。因子已有20日日期块描述性区间中D−B为[−1.194,+2.341]bp/日，仅补充不确定性，不新增显著性或准入门槛。

**复用与解释纪律。** 直接接收因子已闭合的2,256账户日、297,792行业账户日及41窗口，不再计算逐股/行业账本、标签或归因。41窗口包含重叠时期，各期收益以期前NAV起算，不能相加或串成新NAV；原行业上涨分类是信号收盘至下一交易日收盘的事后标签，不是可交易市场开关。74,448个日期×行业评价行中UP36,559、DOWN32,841、UNKNOWN5,048全部保留，其中4,484行是已知行业缺完整标签，另564行为UNKNOWN归属。目标A/B不等45日、C/D不等53日，最大均1.612903个百分点；B/D不等20日、最大0.806452个百分点。实际平均B−A敞口差0.303个百分点、D−B差0.078个百分点，逐日最大绝对差分别3.936/1.864个百分点，不称严格同实际敞口因果增量、不按平均仓位除收益。外层report.cost=0不代表无费用，NAV不重复扣费。历史known_at仍UNVERIFIED、全部research_feedback；原件远端SHA未公开处仍为UNAVAILABLE_SAME_RECORDER，不伪造独立holdout、三端签名或独立外审。

**HMM侧增量取舍与本轮终点。** 代表选择能否在同池改善原趋势账户、1262的改善偏防守还是上涨参与、条件相对强势D的额外收益是否值得承担风险，均已由现有完整结果回答，无需重复研究或新QE。四账户全期仍负，终极L2轮动/上涨盈利及合理机会成本目标未完成；本批也未验证HMM对未来行业方向、状态持续或退出的预测增量。这是尚未回答的业务问题，却没有随本批交回可独立立项的新事前可观察依据，故本轮不形成占位设计、不恢复10日成员损失路线或追加模型/fit/推理/消费调参。若将来另有不同的事前信息及可评价区间，再明确已有规则未回答什么；本历史不能重新切分冒充未触碰验证集。本轮以接收、取舍和本蓝图同步结束，不排新实验、不持续监控；没有待补模型资产或基础数据请求。外部确定性因子用途不计HMM模型失败或新增经济成果，其他模块和全部旧资产/消费者保持。

**直接证据（本轮核验文件身份，复用已有完整分析）。**

- QE唯一目录`F:/Dev/AIstock/tmp/handoff/qe-parent-representative-longtask-20261117/factor_four_20261118/`：`analysis_v1.json` SHA=`ebe4f1250833f90155687ecba872e3c1c08500b0e95bffa67232a73073c9c9bd`；`warehouse_v1.json` SHA=`4c01fc78779c27a921cc0e7a3a5726916619ae2c5c1e870ea67c3cc4c786ad9e`；`account_sources_v1.json` SHA=`7ab24e545618e47c007310dbccc666ca5cff2928d9da99ff2259d678de88a58e`。完整映射及冻结输入见原`accepted_v1.json`/`composer_v1.json`/`request_v1.json`，不因没有completion.json重跑。
- 因子唯一结果目录`X:/AIstock_factor_research/representative-qe-economics-20261118/`，DEV任务`60f7cba3-4122-4035-8fff-a987af4501da`：`result.md` SHA=`7c6c9470da74b504b800d5ab7eaca7c8f5a23c79708ceb9b3917d724aa8bc66c`；`evaluation.json` SHA=`306da5daa7075d9acaa6179d990c4989d5079f25214eb0229c4e34f43929ad25`。两轮因子作者审核、20份原件及112个QE可比指标格匹配、全部行业×41窗口及现金/费用/UNKNOWN直接沿用，不在HMM侧重复归因或下载原件。
- 原输入合同`X:/AIstock_factor_research/representative-strength-use-20261118/qe_contracts.json` SHA=`b50102b0e0e9ed98d3fddf7e56f86bc1d1de307ebe8fcfc8e812690a35458f4d`，AB目标SHA=`eafa770ed8e1d915cb05c0ccf67a24bdcc29314f16727974c2bc75317772051a`、CD目标SHA=`274bea30bf5ce4a54b256186300e34765a3339fca59ab5a8d9f2c0c20be25518`；沿已完成HMM P0核对，不重做全目标审计。

### 1.45 L2 上涨持续性、人工选包的大盘状态与异常量能（2026-11-20）

**代表股与调拨诊断已结案。** 复用 §1.44 的 B 原账户，固定当日已获正预算的 UP 行业、原 ID1262 代表股及一笔等额预算。564 个信号日中，471 日可在同一对行业和代表股上比较 T+1 至 T+21 的价格变化，74 日不足两个有资金的行业，19 日终点未成熟。按未来行业收益选择调出和调入对象，行业价差平均折合账户 24.99 bp，原代表股为 24.79 bp。仅 162 日覆盖当日全部有资金行业的完整标签。原账有 18 日可见双边同向成交，双边均达整笔金额的见证为 0 日，假设调拨的实际成交与净收益仍为 `UNKNOWN`。因此保留 B 作为研究对照，结束本轮代表股替换和事后调拨研究。冻结逐日表位于工作区 `tmp/handoff/hmm-l2-return-transmission-20261120/daily.csv`，SHA256 为 `b0502b2cea785a099331a11954a47634d14239e2742a8eed5c69a07b865a9eeb`。

**收益研发首选问题（待验证）。** 在同日、当前趋势强度相近的 L2 行业中，截至 T 日的连续上涨时长能否改善未来 20 个交易日的相对收益排序？这里的时长指原 20/60 趋势规则连续给出 UP 的交易日数。已有研究记录 2,876 个连续参与段，完整结束段的时长中位数为 3 日、90 分位为 30 日；这些是已结束段的描述统计。候选输入只能使用截至 T 日可见的时长。拟以原趋势强度为基线，在全体当日合资格 L2 上记录覆盖，并在预定 UP 子集内同日配对，保留未知、左右删失和未成熟样本。评价排序增量，以及提前退出避免的损失和错过的上涨。已用于选题的历史标为研发反馈。取得新增预测证据后，首选由 QE 在匹配账户中检验扣费收益、回撤和换手；荐股与模拟盘按各自的名单、持仓及实际执行验证。趋势段统计见研究原件 `X:/AIstock_factor_research/sector-trend-tracker-20261116/result.md`。

**近期业务用途已明确，大盘状态覆盖待核实。** 因子与 QE 已约定各策略包独立运行，人工可结合当时的大盘状态比较各包。HMM 提供方首先盘点已有大盘级状态资产的覆盖，核实状态的含义、模型版本、训练及观测截止、发布时间和生效日；引用概率时只取决策前可得的过滤概率。按日期区分当日留存、按历史时序重建、仅供事后解释及 `UNKNOWN`。前两类注明来源与覆盖后才可进入历史选包比较。L2 状态继续用于行业解释。该项业务参考只核对已有状态；新建大盘模型须另立研究问题。QE 提供独立包的可比账户，荐股提供该时点实际名单，模拟盘提供相应运行版本的连续分账。共同日期的比较应披露成本、敞口与行情片段数，区分旧仓收益与当日可参与的新机会。各包可在状态缺失时独立运行；自动切包与动态配资另需经济验证。[因子蓝图 §25.7](factor_research_evolution_blueprint_20260908.md#objective-packs) · [方法论 §2.11](../analysis/factor_research_methodology.md#objective-pack-research) · [QE 蓝图 §9.11.9](../analysis/sector_rotation_factors_develop_spec_20260710.md#9119-按投资目标验证并交付独立策略包)

**风险研究候选。** 冻结版本 `qe_hmm_full_v2_20261030` 的 `components/index_context/index_daily.h5` 含中证全指（000985.CSI）2018-08-01 至 2026-10-30 共 1,999 日的成交量与成交额。拟考察大盘成交活跃度相对于自身历史的异常变化，并区分放量上涨与放量下跌。相同市场背景下，检验它在已有价格、波动和行业趋势之外能否进一步识别哪些 L2 的后续下行风险升高，衡量避损和漏涨。旧特征的行业成交量占比衡量的是当日市场内部的相对份额。该候选当前只有历史数据依据，预测价值、个股评分修正和仓位用途均待验证。

## 2. 总体架构

### 2.1 两条研发线与最小共享边界

```text
QE冻结历史文件 / 数据库收盘事实（显式分入口，不互相fallback）
       → 各自PIT / source identity / 明确版本与可用时间
                 ┌───────────────┴───────────────┐
                 ▼                               ▼
 A L2独立板块预测                          B L2场景辅助
 L2资金流基线 / 旧L2 HMM对照                显式选择L2版本与消费公式
 L2特征 → 完整排序 / 独立风险               基础Alpha + PIT股票→L2
 完整合格L2历史样本外评价                   同策略历史增量对照
 复用产品链；前10+后10，总数≤30             QE窗口执行正式回放
                 └───────────┬───────────────────┘
                      各自结论、版本可选
                经对应批准后再做实时/生产验证
```

图中L2业务目标按各自真实验收逐项核算，不由本轮结构训练推导完成；已有L1/L2产品实现与Phase 0/1读取/评估能力可以复用，其当前运行态需对应验证。raw/adjusted TopK诊断不能替代含持仓、费用和执行约束的QE正式回放。T+1后置，历史数据满足合同即可推进；A/B不强制共享不同语义的feature、窗口或模型，也不把L1状态下传当作新L2信号。

### 2.2 API/DB/UI Contracts（契约）与UI信息架构

- 保留已批准的研究工作台方向：演进实验室、板块风险、研究训练三个最终页签；按实际完成注册，未实现页签不做死页或假开关。
- 现有`/hmm-evolution`保持Phase 1行为；`/hmm-risk`已有L1页面及数据作为历史版本保留。新增主展示为`rotation_L2`，L2风险按独立效果状态接入同一产品链；版本与层级明确区分，不以改页面标题、替换旧表中的sector_level或重命名旧模型完成迁移。
- L2轮动在完整合格截面计算后，默认展示前10名和后10名；支持仅前N、仅后N或前N+后M，配置总数最多30。前后集合不得重复；合格行业不足时展示全部真实可用项并说明不足，禁止补位、补neutral或前填。排序、tie与稳定次序在直接设计冻结；UI数量不改变状态投影、训练人口、评价分母或QE/荐股消费全集。
- 页面同时给出目录数、当日member-backed数、可报价/可预测数、实际展示数及不可用原因摘要，详情可查询目录行业状态；不可用项不冒充末位预测。rotation呈现连续score、state、as-of、模型、coverage和OOF/确认状态；risk独立呈现风险分数、warning与效果。展示限制适用于新增L2主视图，旧L1历史视图保留原31行合同。score不是概率，fading不是风险告警，贡献不是经济因果。
- 历史结果必须按实际生成方式标注日期、模型和validation basis：walk-forward OOF保留fold身份与`HISTORICAL_CAUSAL_WALK_FORWARD`，既有L2零fit历史回放与新HMM校准后回放分别使用其已批准类型，不将三者统称OOF或untouched。未达MBE显著展示`BELOW_BINDING_MBE`；research、forward未确认和advisory不能仅藏在JSON字段里。
- 保留浅色研究工作台、语义tokens、trending绿/neutral灰/fading琥珀、固定详情区；不复用Paper v2 CSS/组件或抽屉式raw JSON主视图。
- loading、API/renderer失败、empty、unavailable、stale均有可见终态和具体原因；不存在日期不返回空200，不允许永久loading。
- L2轮动与风险保留独立产品目标，风险预算及滚动更新的既有场景结果见§1.22～§1.42，近期研究优先级见§7；完整7日历史、训练页和自动导航切换均后置。`/hmm`最终默认`/hmm-risk`的目标保留，实际导航与runtime切换按对应产品验证实施，不由研究结果自动切换。

### 2.3 训练、回放与单日推理解耦

- 2026-10-26直接设计约束已完成的M0/M1季度概率研究；当前成员B/C按20261102成员设计及20261106新release/Q4设计执行，原8-fit和Q4 4-fit均已完成，不重做。所有标签在拟合截止前成熟，标准化仅在该训练窗口拟合；各vintage只服务批准生效期。既有模型的数据自动延伸仍为零fit；新训练形成独立版本，不随每次数据更新重训，也不默认替换生产。已消费2026-04..09只作历史比较，不恢复untouched身份。
- **训练/评价**：冻结历史features、成熟outcomes和既定fold；开发期选择与tail访问隔离，双fresh-process复用同一bundle。
- **历史OOF展示**：只读真实walk-forward输出；不再次fit、不用in-sample拟合值补预测，不重建旧失败实验。
- **A新交易日推理**：显式`trade_date=t`、`as_of_date=t-1`（canonical前一交易日）、已冻结model/input/mapping identity；只要求相应component的过去输入，不要求`t+h`标签存在，不搜索窗口、不refit。v1.6无market estimator，不额外引入market递推依赖。
- 单日推理与对应版本训练/评价共用已批准feature公式、预处理和state projection，不能新建近似路径。只有实际使用market状态的版本才验证冻结状态连续递推，不能只取最近窗口重置；不把该要求扩大到v1.6。
- 既有L1版本按原批准合同执行：development未达MBE只允许历史OOF研究回读；forward failed停止新增日度预测；development达标且forward未确认/通过按原合同允许同一冻结模型推理。这不是新L2效果门；L2推理资格以已批准P0及具体版本合同为准，不机械继承L1数值，也不授权本次读取tail或启动运行。

### 2.4 B线版本、场景与消费契约（逐版本批准，保留旧实现）

- 保留QE现有`hmm_model_version_id`、模型解析、系数和preset行为；旧L2版本与v1.6 L1历史成果不自动删除或替换。后续新增辅助选项必须直接来自L2输出，显式绑定版本、PIT股票→L2和consumer policy；不自动跟随latest，不受UI前后排名展示数量限制，不覆盖旧运行配置。
- 已有v1.6 L1三臂设计及adapter/consumer-effect结果保留为历史研究记录，本次方向不再以完成新的L1辅助回放为L2前置；后续B任务沿用比较方法而重新闭合L2模型、可执行股票面板、日期和消费公式。旧L1三臂合同不授权在新方向下直接启动同名实验。
- 区分旧模型快照与旧方法重训：前者只能用于其训练截止和输入可用时间允许的回放；后者是新的研究版本，不能冒充原快照。历史证据可引用，但不要求重建全部旧实验。
- 共享模型/数据身份、available-at、输出类型、coverage及typed失败边界；不强制共享模型、训练窗和验收阈值。旧系数、连续rotation score与risk score不能互换；score不得直接填入coefficient或HMM posterior字段。适配公式、正负score行为、ties与缺失语义必须在执行前确定。
- 既有兼容/fallback只保留在对应旧合同内；新版本缺失或不可用必须显式报告，不能静默切旧版、补neutral或制造成功。显式选择旧版本不是错误fallback。
- 第一消费场景为QE历史研究；荐股可能消费独立HMM特征，模拟盘已有策略运行时，须分别核对版本和作用位置，避免重复加权。不得把QE辅助收益自动外推为荐股或模拟盘增益。
- HMM owner负责输出与适配合同及HMM-owned实现；QE、荐股、模拟盘owner负责各自消费者。直接跨模块测试属于同一业务包，不由HMM窗口修改其他模块。
- 新版改善某场景而非全部场景时允许版本并存；只有同一场景下的效果与代价可比，才讨论升级。组合仅在独立比较提示互补后作为候选，不能默认叠加多个模型或建设自动选模器。
- B的接口、资产可执行性和对照方案不必等待P1新HMM效果通过或UI收尾；正式消费必须有符合对应合同的真实资产。无辅助、L2资金流基线、HMM辅助的匹配比较优先复用现有能力；旧模型臂是否具备因果与数据可比条件先核对，不擅自删除已批准必需对照或用跨窗口收益顶替。
- 增量归因必须核对score到排序、目标持仓、成交、费用和收益的完整作用链。若持仓/成交及成本相同而收益不同，先定位可比性或计算差异，不归因为HMM增益。风险收益取舍、换手及机会成本同时报告；不要求所有指标、所有场景同时改善。
- 新L2风险应先明确预测相对弱势还是绝对不利路径、以及消费用途；旧L1相对CSI300的10日风险标签和阈值不是新L2批准值。降低仓位产生的低回撤须与匹配风险暴露/机会成本的基准比较，不能单凭少持仓宣称有风险预测能力。

### 2.5 结果记录的最小责任边界

模型/预测/验收结果保留其必要身份与可消费内容；性能统计和实验台账只记录紧凑结果，不参与模型效果晋升。产品验证记录证明实际读写与表面检查，不负责训练、重放或经济价值。沿用现有DB与HMM文件存储，不建设通用registry、历史证据迁移、冗余归档或自动记录激活系统。数据库凭证、稳定存储根和已批准数值线程设置属于基础设施配置，不与每次实验结果混为环境变量切换。

### 2.6 固定模型的双入口与自动延伸（当前架构合同）

| 使用场景 | 主输入与日期合同 | 触发与输出 |
|---|---|---|
| QE历史回测 | 共享active profile解析并冻结同一release的文件、manifest、PIT/行业映射及quote authority；只生成模型训练/校准截止之后的合法系数窗口 | 兼容release身份/请求窗口变更后复用既有任务执行零fit推断及精确窗口登记；QE compose只读完成资产，不自动训练或查询market数据库补数 |
| 荐股/模拟盘未来日度预测 | 数据库中截至交易日T收盘、已完成入库的该版本必需事实；只读一致性视图中的calendar、股票身份/PIT、行业、价格/资金流及所需context；`as_of=T`、`effective=next_open_day(T)` | 收盘数据就绪后一次幂等零fit推断，登记真实as-of及下一交易日输出；只使用当时已知事实，无未来标签，不依赖月度QE文件release更新 |

两入口共用**同一已批准模型版本**的特征公式、冻结预处理、参数、semantic/coef映射与因果推理核心，不强制不同模型版本共用数学合同。训练数据身份保持不变；QE新增release identity或日度DB输入水位/摘要分别记录为本次推理身份，不能只改旧manifest/hash。明确选择数据库入口不是QE数据库fallback；数据库入口也不得回退旧H5/Bin或跨日陈旧系数。

“数据就绪”要求该版本必需键/日期/字段完整、有限值和PIT/正常停牌/正式停发语义闭合，不能仅取各表`MAX(date)`。T由已完成交易日事实决定，不取墙钟自然日；晚入库显式等待，缺数或身份损坏明确失败。不能悄悄改用T−1的输出并标为T+1成功；末端无下一交易日日历则明确阻断。若使用有记忆的滤波模型，沿原固定起点连续推断或验证同身份状态检查点，不以仅最近窗口重置状态；不实际使用状态的版本不额外增加状态合同。

无需HMM专用新scheduler、APScheduler安装或每分钟重训。优先直接查询已有权威完成记录，周期检查补偿遗漏并发现新身份；复用既有频率，不另设一分钟业务周期，不每次检查扫描全历史。HMM实现自己的轻量reconcile/幂等job和可调用入口，旧rolling训练tick不进入系数更新链。指定旧快照的共享挂接及真实日度job已按§1.18完成，不能再将“尚无挂接”列为当前通用阻断，也不能把旧快照验收外推为新成员损失C已启用。新版本只复用已批准公共入口，所需跨模块修改交owner；禁止写调度器私有列表或新建通知/调度平台。

仅一次性显式启用的版本/模式可自动派发；复用现有policy与持久job/锁/失败结果，不创建平行队列、状态平台或环境变量指针。发布/登记失败不形成可消费成功，重复触发不重算已完成同身份；改模型/重训/新场景消费各自按直接合同与授权执行。Consumer只读已完成且日期匹配输出；找不到时typed unavailable，不在读路径推断、补默认值或偷偷换模型。源码首次实际加载仍归用户，之后日度数据更新、资产登记或记录动作不要求重启。

## 3. 阶段范围与交付边界

### Phase 0/1：已验收基础，保持稳定

F-001～F-010A历史验收仍有效：Prediction Store优先、可信白名单、损坏fail-loud、canonical DB只读、cache/lease/幂等、真实演进API/UI、batch-relative top-3和独立worker。Phase 1推荐只是研究建议，最终QE有效性不由其代报。原允许的workspace缺失fallback、legacy兼容与degraded语义仅属于Phase 0/1，**不扩展到G2-A**。

实现级细节与历史性能/中断/浏览器验收以Phase 1详细设计及§11现存引用为准。本次不重跑历史测试、不检查旧PID、不改变已运行流程；此前“Week 1/2/3”计划不再作为当前待办或交付时长承诺。

### Phase 2：已有研究成果及场景验证，轮动与风险独立验收（近期投入见§7）

Phase 2已经形成两个真实L1产品component，但它们处于不同能力等级：

- `rotation_L1`：v1.6以因果可得`moneyflow_intensity_delta_5d`形成确定性横截面排序，正式development达到Rank IC MBE；生产OOF、无标签单日预测、API/UI和runtime均已闭合，当前是未forward确认的research capability。
- `risk_L1`：v1使用九项既定feature和唯一浅层LightGBM binary classifier预测未来10日相对不利路径；正式12/12 fits、生产OOF、独立repository/API/UI和runtime均已闭合，但precision lift未达门槛，当前只有experimental surface。

以上L1历史版本仍按原31-sector分母、t-1/PIT、同release identity、typed missing、tail隔离及research/advisory分级解读；不回写原模型或生产记录。后续所有新增板块模型按§4的L2目录及逐日资格计算，轮动与风险各自验收；风险warning不能由fading颜色推导。L2转向不自动改变既有生产交易行为。

**Phase 2当前完成清单**（不是独立微阶段）：

- [x] G2-A v1.3～v1.6各自按冻结合同形成真实终态；v1.6正式零fit development达到MBE。
- [x] 完成rotation v1.6生产OOF reclosure、31-sector真实单日预测、唯一writer/API/UI及用户重启后runtime验证。
- [x] G2-C完成22日连续dry-run、两个相邻日期DEV write/readback和同请求幂等重放；没有把月度release冒充T+1。
- [x] G2-B D1～D6、源码和正式双fresh-process 12/12 fits完成；acceptance SHA-256为`31c5e64a1b624d71cd28982009bb38d7dfa4f2ae818d270aadcc5c38649e9302`。
- [x] G2-B生产表、19,220行OOF、31-sector risk页面和用户重启后runtime验证完成；post-restart receipt SHA-256为`87bda173f68023ee8bc0445d5581b422a5b0c1147d0b5ac7925305d92b75557f`。
- [x] G2-B已形成效果不足的真实结果：precision lift=`0.05844358555076558 < 0.10`、recall=`0.34237132352941174 >= 0.25`。勾选仅代表实验已有结论，不代表risk capability通过；不再将把risk_L1修到通过作为后续待办，不据此读取tail。
- [x] L2资金流基线历史结果已经持久化且API可读：mean Rank IC 0.0297321、HAC区间跨零，development效果合格但未forward确认；2026-10-07 产品验收覆盖 368 个预测日、48,208 条目录行，在 2024-09-19、2025-06-27、2026-03-31 三个日期实测浏览器。回执与能力状态见 L2 轮动 P0 直接设计 §7.4。
- [x] 新HMM校准后效果D1～D6及源码已合入，2026-10-04完成双process零fit与同口径基线评价，HMM终态BELOW_BINDING_MBE。当前错误已修复，原formal失败不追认成功；完成一次评价不等于模型有效或产品生效。
- [x] 唯一零fit行业内neutral中心化R1按批准合同完成，IC=-0.0093413效果不足且已停止，原人口/mask/hash不变；不是新可用能力。
- [ ] B保留版本化L2输出与消费边界，QE正式验证后置；未来由QE窗口执行同场景回放，荐股/模拟盘须各自验证，不自动继承QE增益。本项不阻塞近期两个HMM模型包。
- [x] 独立L2绝对10D/-8%风险两process2fit历史评价完成，lift=0.11747、recall=0.41211达到development要求；源码已合入，不计作产品/收益增益。
- [x] risk封存成果已闭合完整持久化/API/UI：#5449合入、DEV/生产55,544行、产品receipt、用户重启后真实验证及源任务清理；只表示研究产品完成，不计经济增益。
- [x] 批准的零fit风险消费价值回放已完成，终态INSUFFICIENT_REFERENCE_PATH；不替代全期/净增益，不再列待启动。
- [x] 双日确认已完成：换手更低但有响应/回撤代价、路径仍不足；不默认替代政策、不重做结果。
- [x] 两特征资金流Ridge双process2fit已完成：BELOW_BINDING_MBE，同窗口增量接近零，不覆盖旧产品或调参。
- [x] 唯一互补信息候选D1～D6、源码/CI合入、正式preflight及2/2 fits完成；IC=0.0289565研究资格合格，增量及经济价值未证明，不借旧成果或研究资格代报产品完成。
- [x] 四特征rank研究产品：30,392行DEV/生产writer/独立全payload回读、用户重启后的真实API/无mock UI与同进程结果登记已通过；surface AVAILABLE_EXPERIMENTAL、advisory NOT_AVAILABLE。旧run/默认未替换。
- [x] 唯一return-target正式2/2 fits及完整同人口比较已结束；spread点估计转正但配对增量区间跨零，不证明净收益，不自动上线。
- [x] 冻结预测的匹配经济价值回放：§1.12与#5791正式双process零fit结果已完成，16路径完整、20全期paired区间跨零；不自动第三模型。
- [x] 既有资金流轮动历史日期缺陷#5541及close-sync #5545已闭合，不重复旧验收。§1.8记录修复的源码加载单独报告，复用存储/API，不新增模型/导入或QE实验。
- [ ] 新L2研究能力、独立确认和业务采用分别验收；历史L1状态及tail权限不因L2转向升级，experimental页面不得代替capability。

结构/执行、效果和产品工程继续分开报告。G2-B结果只表明这一冻结候选未达到既定双效果门。A/B均允许有数据或方法依据的有限假设实验，不要求先证明根因或先通过信息集可学习性门；低于原合同的结果保持真实终态，不能用新方向追认旧候选成功。实时输入不是近期历史验证前置。

### Phase 3: 研究训练与自动化（后置，非G2-A前置）

**目标**: 对研究候选执行可审计的滚动训练和时效性监控，产物只登记到 `hmm_evolution.*`，不自动进入生产注册表。

**已有基础**:
```python
# backend/services/hmm_training_service.py（仅允许复用纯计划函数）
def build_rolling_training_plan(
    trading_days: list[date],
    latest_completed_trade_date: date,
    train_window_years: float = 3.0,
    validation_window_months: int = 3,
) -> dict:
    """
    构建滚动训练计划：
    - 训练窗口: 3 年
    - 验证窗口: 3 个月
    - 自动调整到交易日
    """
```

**历史规划保留（未实施、非近期任务，不是新增精确合同）**:
```python
# backend/services/hmm_rolling_train/scheduler.py

class HMMRollingTrainScheduler:
    async def plan_monthly_retrain(
        self,
        candidate_template_id: str,
        schedule_id: str,
    ) -> RollingTrainPlan:
        """
        生成月度重训计划：
        1. 检查独立候选的最新训练水位与输入数据完成水位
        2. 按版本化 schedule policy 建立幂等训练任务
        3. 使用 latest - 3 months 作为验证集
        4. 训练完成后登记 hmm_evolution.candidate，不写生产 snapshot
        """
    
    async def check_model_staleness(
        self,
        candidate_id: str,
        latest_common_completed_trade_date: date,
        staleness_policy_id: str,
    ) -> StalenessReport:
        """
        按版本化策略检查模型时效性：
        - candidate 训练数据截止交易日 vs latest common completed trade date
        - 计算完成交易日年龄，不使用 worker 当前自然日
        - 返回 freshness evidence；不自动触发生产替换或研究淘汰
        """
```

**调度边界**:

- 本文不得直接复用 `backend.routers.hmm_training.rolling_training_tick`；该路径会触发既有 `model_train_configs/model_train_snapshots` 写入。
- 既有 Paper v2 设计规定 rolling retraining 为用户触发。若要启用无人值守月度调度，必须在 Phase 3 实施前提交并批准单独的调度语义修订，明确 scheduler ownership、leader election、misfire、重入、重试、取消和停用开关。
- schedule、candidate template、训练窗口和资源池必须来自独立 DB 配置；禁止在脚本中硬编码生产 config id 或 cron。
- 调度器失败只能影响独立研究任务；不得阻塞或改变 QE、Selection、Paper、MiniQMT。
- staleness 使用 candidate 的训练数据 watermark 与本次固化的 latest-common completed trade date；
  阈值属于版本化展示/调度策略，不得用 `date.today()`、自然日差或硬编码 90 天作为研究淘汰门禁。

**UI 契约**:

- `/hmm-research-training` 展示模型时效性、滚动窗口预览、研究训练任务、失败原因和隔离边界；
  不复用 `/paper-v2/model-hmm` 页面、`hmmTrainingApi` 的生产写入 contract 或 legacy 组件。
- 页面必须明确区分“只读窗口预览”“人工触发研究训练”“未来自动调度”和“生产模型状态”；
  研究训练完成只产生 `research_only` candidate，不出现“替换生产模型”或“应用到 Paper”动作。
- 训练任务失败显示 durable status、reason code、最近 heartbeat、失败阶段和可重试条件；
  不将日志异常、worker 退出或 artifact 缺失显示为完成或空结果。
- 自动调度未批准或未启用时显示明确的运行态状态，不提供假开关、不可用按钮或静态任务列表。

**验收标准**:
- [ ] 纯计划函数按真实交易日生成可重放窗口。
- [ ] 训练任务具备幂等键、heartbeat、超时、取消、失败上下文和并发上限。
- [ ] 新产物只进入独立 candidate registry，默认状态为 `research_only`。
- [ ] 研究训练 UI 使用真实 planner/task/candidate API，窗口、时效性和任务状态与持久化证据一致；
  禁止复制 Paper v2 写入路径或用静态计划冒充可执行训练。
- [ ] 未获得调度语义修订批准前，只交付预览与人工触发，不启用自动 cron。

---


### Phase 4+：实时与生产交易接入后置

B线QE历史研究消费已纳入Phase 2方向；它不等于运行中的QE自动切换或Paper/实盘交易接入。历史效果成立后，再按场景设计与既有授权执行实时影子、模拟盘和生产验证；不等待新日行情才能开始历史研究，也不把历史回放称为live验证。旧90%/75%/3个月等研究假设不是自动生产准入门。

## 4. 数据框架

### 4.1 统一消费与L2资格

本节release绑定要求适用于QE/文件历史实验，不是数据库日度预测的前置。逐日L2身份、资格与缺失语义为两入口共同原则；数据库入口以§4.6的有界只读事实及PIT身份闭合，不能把它重新绑定月度manifest。

新实验默认使用执行时已验证active profile解析出的统一QE/HMM release；已获得明确冻结输入授权的实验使用其指定的共享immutable successor，不自动切换profile。两者均将明确root、generation、manifest与组件身份冻结到request，正式reader验证schema、profile、cutoff、状态、receipt/path及同release identity。不得硬编码历史R7/R8路径、搜索目录中的latest、回落数据库或混用release。当前数据时间基准为2026-08-31；未来更新通过正式共享release处理，不能私建HMM数据集。旧实验输入只用于其历史结果解释，不因保留旧模型而让新的QE对照回退旧数据；尚未绑定同manifest的消费者不能直接采用successor产物。

既有G2-A L1版本使用SW2021 L1 index close与CSI300，保持历史解释。L2官方指数版基线按其批准合同读取正式L2行情；当前HMM效果版按C-010/A5股票事实及PIT构造L2观察和已批准复合outcome，不把它冒充官方指数。Qlib/PIT成分提供对应版本的breadth/moneyflow，必须保留两种来源及标签身份。匹配比较使用同日期、同合格人口、同outcome重新计算对照指标，不能将旧10D指数Rank IC直接与新5/10/20日股票事实复合Rank IC比较。不得用L1指数、复制L1 score或静默替换来源；真正缺少共享字段才向数据owner提出具体需求，不建立HMM私有导出工程。正常停牌按已有合同处理，未知缺失不伪装成停牌。

- 保留131个canonical目录行业及完整PIT membership，以申万文本代码为身份。共享整数`l2_code_id`仅作release连接键，必须经正式code map解析，不假设连续编号、数组下标或重编0..130。
- 目录、当日member-backed、quote-available、输入合格与实际可预测集合分别报告。既有131目录/119 active/113可报价/6停发是已核验窗口的统计口径，不硬编码为所有历史日期或后续release的固定集合；逐日资格以同release PIT和quote-availability authority为准。
- 资格只依赖决策时已可得的数据与预注册输入规则，不按未来收益、预测分数或是否通过效果验收挑行业。每个目录行业都有明确可用状态；真正无成员或正式停发的行业可显式不可用，不能伪造指数、系数、neutral或默认1.0。其股票membership仍然存在，新消费者不静默回落L1。
- 停发只约束报价字段，真实股票聚合moneyflow可以继续存在；不能把保留的资金流误报为非法报价，也不能因有moneyflow就宣称缺失的正式L2报价可用。
- 预期应有行情的漏采、重复、非有限必需字段、未知行业或authority/hash漂移仍fail closed，不能临时缩小合格集合绕过。已知停发不应自动阻断其余合法L2输出；完整性是所有目录项均有真实状态、所有合格项均完成，不是强迫131个行业每天都有数值。
- 排名和主效果指标使用完整合格L2截面，报告逐日覆盖变化、有效评价分母及结果局限；标签不成熟只限制事后评价，不阻断无标签推理。展示Top/Bottom子集和下游股票面板不能反过来定义训练/评价人口。

### 4.2 最小物化

development与sealed tail是两个隔离role，不是两个开发阶段；每role保留一个成功canonical对象，fresh processes只读复用。仅保存批准features、必要outcomes/成熟标志、calendar/benchmark、availability与最小identity。

不复制无关原始表，不重新导出H5/Bin，不增加全历史source-freeze。source更新只针对显式请求；重复请求复用身份一致输入，漂移则报告，不覆写旧成功对象。

后续候选优先复用共享源和兼容features；L2聚合与标签变化形成新模型/request identity，不改旧manifest，不重导未变化原始数据。B三臂新回放的共同输入必须一致；旧模型输入若无法兼容，明确该臂不可执行及所需合同，不能用跨release结果宣称模型增益。历史不同数据结果仍可列为非匹配参考。

### 4.3 历史实验的因果与比较边界

训练、预处理、状态语义和版本选择只能使用回放时允许的信息；股票池、行业归属、停牌/可交易性遵循相应PIT合同，评价outcome只用于事后评价。旧快照训练截止晚于回放日时不得包装成当时可用；必要的旧方法重训另列版本。A/B开发比较尽量采用共同可比窗口与输入，变化项明确列出。

已参与选择的development可用于诊断和版本比较，但不是新的untouched证明。比较规则、主指标与交易成本在运行前冻结；正式确认数据继续按既有tail隔离与授权处理，不将已消费窗口重新密封。本次不读取tail，不承诺必须等到某个未来日期才允许产生历史验证结论，也不以回放保证未来效果。

### 4.4 推理输入不是训练输入

单日推理不调用“必须有未来标签”的训练bundle入口。它使用对应场景的显式正式adapter，复用该模型版本feature构造，读取所需历史lookback；仅实际使用market递推的版本读取其连续区间，不创建第三种通用dataset平台。输入不足只产生具体unavailable/失败，不改特征公式、前填、静默缩窗或默认regime。

文件入口已核验release cutoff为2026-08-31，只能支持该cutoff以内数据可支持的as-of。数据库日度入口读取数据库最新完整收盘事实，不受该文件cutoff限制；其就绪/身份/可用时间未闭合时仍不能输出新日。二者都不能把旧日期更名为今天。tail禁读边界、模型选择和因果约束不因“推理”标签被绕过。

### 4.5 L2自然事件、证据充分性与验收边界（A/B及新预测评价D1～D6已批准）

- **正常停牌不是漏采**：仅以同release正式停牌/PIT/合法空sentinel authority解释对应stock-date。按既有合同形成NA、贡献资格和coverage，保留完整交易日历及D6 transition-only carrier；不得补零、前填、删除日历日、把所有未知缺数推定为停牌。若当日无足够合法输入，只显式说明该行业该日不可用，不因停牌事实把其他合法行业或模型判坏。
- **行情差不是预测错误**：负收益、低资金流、长期risk_off或持续fading都可能是需要识别的真实信号。验收比较预注册目标下的样本外排序/风险识别或场景增量，不要求行业必须上涨、收益必须为正、每个窗口必须轮流访问全部隐状态。预测错误、实际有害效果及证据不足仍分别如实报告。
- **持续状态与窗口截尾分开**：一个真实长期状态或验证末日仍未退出的run，不因缺少窗口外退出事件自动判定数据损坏或模型不可信；也不能伪造退出、补未来数据或把持续状态直接认定为有效。已批准C-008-L2-D6-PERSISTENT-RC-A在直接设计明确互斥路径/边界公式，已按新版本全131回读；原D6/原acceptance保持，不追认旧验收或推导预测效果。
- **稀有状态证据不伪造**：1～3日状态不是股票缺数，也不能证明稳定经济语义。区分数值/assignment合法、semantic evidence不足与预测效果未确认；不足项不得强制映射neutral、改seed或用soft posterior补硬样本。无需为每个行业强求同一窗口的三态结构合格证，新的语义校准/确认路径必须明确因果与样本边界。
- **小行业与无官方指数按来源处理**：单成员L2不自动淘汰，不能私增最小股票数门；集中度及个股风险如实披露。正式指数版没有有效官方报价时显式不可用，禁止造指数；现有C-010股票事实聚合版按其独立批准合同构造，不冒充官方指数、不能静默替代另一版本缺失的源。
- **局部状态不构成全局伪成功**：按131目录逐行业报告结果与原因，合格集合和数据资格在读取验证结果前冻结；禁止事后只选择D6通过行业作为新的评价人口、隐瞒coverage或宣称完整截面预测有效。数值/身份/真实漏采故障仍fail closed；局部合法自然NA或单行业证据不足不自动否定其他行业。新的独立L2交付合同不沿用旧“L1×L2×两family必须全过”的合取，但旧全grid实验仍保持原失败终态。
- **变更与成本边界**：只读复用2026-10-03结果，聚焦autocycle L2，legacy保留独立版本/研究结论，不静默替换现有QE版本。A/B精确修订已批准并完成研究读回；下一预测效果/消费者D1～D6已获本次明确批准，后续合同变更仍须批准，不新增数据准备工程、证据归档、阈值搜索或未经批准的训练。

### 4.6 数据库收盘入口与PIT一致性

数据库是日度模式明确选择的主源，不是文件模式错误后的fallback。只读同一一致性视图内的该版本必需输入，并钉住读取截至时刻、T、canonical calendar、正式申万L2/PIT身份及输入内容摘要；使用既有数据库接入，不复制凭证、不建立新库或导出全历史。股票历史alias沿共享证券身份解析；整数行业ID只作连接键，不自有重编号。

就绪检查按模型已有字段与合法空规则验证完整预期键，不新增最小行业股票数、上涨、三态访问或资源门。自然停牌/已停止发布有其正式authority与as-of边界，membership不因此消失，真实moneyflow不清空；当日不可用项有原因，其余合法行业继续计算。真正漏采、未知身份、重复/非有限必需数据、模型不兼容及未完成入库仍明确阻断。数据库无法提供必要PIT/available-at事实时不得用当前全表值追溯冒充当时值，也不得请求HMM私有数据集兜底。

同一T的晚修订形成新的推理输入身份，保留旧成功结果，按原登记规则受控生成/追加，不把旧文件元数据改成新事实。首次未执行日度推理与已执行同身份重放区分；有状态模型缺少合法前置连续事实/状态时失败，不临时缩窗。DB模式输出不能当作已冻结QE窗口资产；两种资产各自通过直接登记与consumer合同后才能使用。

## 5. Implementation范围与文件归属

本次仅同步本蓝图、`hmm_frozen_model_auto_extension_design_20261012.md`、`hmm_daily_coefficient_generation_design_20260428.md`及`hmm_evolution_phase2_l2_frozen_history_validation_detailed_design_20261009.md`四份现有文档；runtime=none，生产/依赖/服务均noop。已交付adapter/job/登记不再重做；剩余§2.6共享触发与目标消费涉及非HMM文件，交对应owner，不预授权本窗口越界。不因文档合入启动任务或改变现有消费行为。

以下为现有产品复用边界；§1.8记录耦合修复和#5541/#5547保留其历史状态，不由新文档宣称重新完成。A产品链已经存在，后续优先复用当前
`backend/services/hmm_risk/rotation_l2.py`及`formal_state_model.py`/`formal_state_input.py`中的对应能力；
`rotation_l1_gbdt.py`、`rotation_l1_input_bundle.py`和`scripts/hmm_risk/run_rotation_l1_g2a.py`只在需要复用的纯输入/工程能力或历史版本范围内使用，不因此启动新L1研究；
最小prediction writer/repository、read API和页面复用可兼容部分；L2需要明确的新版本/层级合同，不覆盖L1数据或直接把31改成131。具体表/路由迁移与向后兼容在直接设计决定，不要求另建通用平台。B复用Phase 1 evaluator及QE版本入口；HMM侧只做模型、资产、适配和HMM实验，QE正式实验由QE窗口执行，荐股/模拟盘消费者归各owner，本次不预授权跨模块修改。

源码变更执行changed files→`file_ownership.yaml`→`module_registry.yaml`→`test_plans.yaml`。
不按旧目录树预创建空文件，不注册未实施L2死路由，不修改数据准备或其他业务模块。
临时输出仅入忽略路径，正式模型/输入位于批准repo-external根；持久化采用既定最小schema，不新增通用写队列。

## 6. 风险、技术路线与真实效果

| 风险/判断 | 本轮处理 |
|---|---|
| 模型可能没有稳定预测信号 | rotation v1.6已达到development MBE但尚未forward确认；risk v1 recall通过而precision lift不足。两者只支持各自冻结合同，不外推为全部信息集/模型有效或无效，也不因结果差距调门 |
| 历史L1多特征不等于独立信息源 | 旧版本四个动量高度相关，market同日公共特征主要通过交互影响排序；列为解释局限，不据此私改feature |
| 短尾部功效低 | MBE/MDE/实际effect分开；区间跨零是未确认，不自动模型失败，也不能标为advisory |
| 低功效下fold符号变化被过度解释 | 不仅凭符号反转断言机制时变；后续方向需说明真实证据与未排除假设 |
| 结构规则盖过产品目标 | 历史已批准v1.3叶分布合同不再使用旧单叶20日全局minimum；当时保留10日硬底线与1%预算，不再结果后调门；这些数值不自动成为L2合同 |
| 训练完成被误报页面可用 | L2风险历史真实API/UI及匹配receipt已验收；当前表面须按稳定产品/模型/输入身份读取，不由历史surface或新源码合入代报。不能跨run借用receipt，也不能由页面可用推导经济收益 |
| 推理依赖标签/每次重做准备 | feature-only显式as-of读取，无未来outcome、无fit、共享公式与冻结market状态 |
| 结果弱却通过页面制造假进度 | 研究面板、component capability、forward、advisory分别展示；risk效果未过仍可诚实保留experimental surface，但不能生成风险能力或新增单日warning |
| “预测”被理解成交易指令 | 当前产品无交易副作用；B只有显式历史消费，测试旧版本/默认配置不变。生产采用不由回放结果自动触发 |
| 无限候选/无限文档循环 | §7一个完整任务复用已有结果；新候选说明依据、可检验假设与预算，但不新增“先证明根因”的门。没有增量或互补价值时结束该批，不为提高结构通过率扩大grid，不默认新增平台或多模型方向 |
| 旧版曾有效即回退v1.6 | 保留旧方法和资金流基线；旧QE正向数值存在归因疑点，当前优劣需同场景比较，不以模型年龄、新旧名称或复杂度替代结果 |
| 不同指标硬比较 | A Rank IC和B策略收益不是同一目标；B报告成本后增量、回撤、换手等取舍，精确主指标在设计中批准，不要求通用全场景冠军 |
| 把目标对齐假设写成已证实BUG | raw-return回归不是实现错误；rank标签改变学习中的收益幅度信息，不等同直接优化Rank IC，不保证改善；精确合同须说明损失/标签尺度与冻结参数的兼容性 |
| 反复使用development形成选择偏差 | 现有development已参与多轮方向选择；新候选通过只形成开发期资格，不是独立泛化证明；paired改善与HAC区间如实报告但不新增AND promotion gate，tail保持隔离 |
| 把降费、防守代表或目标等敞口误认作行业alpha | §1.43两批旧账户不支持采用；§1.44共同池B有相对防守改善但四臂仍负，D上涨多获大部分被下跌多亏抵消。费用不重复扣除，目标/实际敞口及UNKNOWN单列，不用局部参与或历史切换制造预测增益 |

L2资金流基线/HMM/R1/两特征及四特征Ridge均已有终态，不重跑；独立risk有development价值及历史产品验收，两份消费代价已分析。四特征IC达到研究门槛，但增量区间跨零、头尾真实spread为负，互补及经济价值未证明。不能仅凭分块IC断言机制漂移，不能因降换手忽略七块回撤代价。HMM不必胜出；保留旧基线，不为合法性重跑grid或默认换模型。

旧L1 risk的precision不足用于界定风险选题，不要求恢复旧训练链；L2风险须独立评价绝对风险与相对弱势，预警结果和消费后风险下降分开。后续有限改进必须服务可消费效果，而不是模型复杂度、fit数量或更多receipt；不同时扩展多个研究方向。

L2是当前业务目标而非可选的样本扩容手段：它可能减轻L1内部细分行业相互抵消，同时可能增加小行业集中度、噪声和覆盖变化。不能断言L1绝无价值或L2必然更准；L2行业数更多也不意味着独立日期更多、HAC功效按行业数等比提高。L2主指标、horizon、成熟日期和效果量在新合同中明确，不机械继承L1 Rank IC=0.02、risk阈值或窗口；无需新增“先证明信息集可学习”门。

## 7. 当前方向与接续：持仓复核、行业收益与退出

截至 2026-11-24，研究目标仍是提高行业上涨参与，并以可接受的机会成本控制已有持仓的风险。下表给出各用途的历史结果与业务取舍。收益差均按同一机会的原有资金比较，1 bp 为 0.01 个百分点。

| 用途 | 已完成的历史验证 | 当前取舍 |
|---|---|---|
| 行业轮动与个股评分 | 同日趋势强度相近时，按 UP 时长改选行业，全期 20 日毛收益差 −8.64 bp，2026 年 −22.42 bp，全期缺价仍可改变方向。正式三态 HMM 在 F0、B0 的 505、511 个可比原买入机会中改排个股，扣费后分别落后原分 41.80、61.10 bp。 | UP 时长固定规则结题为 `UNKNOWN`。保留原个股分及 §1.45 的 ID1262 代表股 B 对照。 |
| 已有行业持仓的退出 | 564 日原趋势账户的 965 个完整行业篮子，转入衰退后提前退出的净结果比继续持有低 48.14 bp，期间单篮最大回撤平均少 121.29 bp，均按初始持仓金额加权。另一本 649 日广度账户只有两个可比代表股周期，HMM 相对广度一胜一负。 | 继续用原趋势或广度规则作为各自的退出基准。本轮结束将首次衰退统一转成卖单的研究。 |
| 行业风险与持仓复核 | 两本 LocalSIM 原账去重后有 124 个旧仓行业日、6 轮十日回撤，季度 M1 预警捕获 1 轮。五套荐股归档名单去重后有 25 个行业日、8 轮回撤，M1 捕获 6 轮，原对照 M0 捕获 8 轮。 | 两本模拟盘优先复核预计留下的旧股金额最大的行业。其他配方参照各自的金额验证，只有席位的荐股包沿用席位规则。M1、M0 并列展示。 |
| 大盘状态与量能 | 既有 386 日荐股包中，加入大盘 HMM 仅改变 1,930 个五席决定中的 16 个。放量下跌的 43 对历史日期，后续市场十日峰谷回撤平均多 37.28 bp，限制窗口完全不重叠后剩 17 对。 | 保留人工选包的市场背景用途。涉及交易时，单独检验当时可见的状态、实际风险暴露及现金机会成本。 |

**行业退出为什么结题。** 使用原账户 `qe_20261117_002630_51ba` 的 T 臂逐日实际持仓、成交及冻结目标。正式过滤模型的 221 个历史生效日中，原趋势仍持有且行业第一次从已知非衰退态转入 `fading` 的成熟事件有 1,215 个。固定原成员及资金，按下一交易日尾盘可成交量模拟提前卖出。原趋势先退出时两边共同结算，HMM 先恢复时用原股卖款尽量买回，余股按同一收盘价估值。完整的 965 个篮子覆盖 205 个决策日、111 个行业，资金加权净差的 20 交易日分块区间为 [−78.23, −19.45] bp。纳入其余事件中的可计价成员后为 −56.46 bp。把同日其他已持有且未衰退的行业也移为现金，在两边均完整的 813 对中，HMM 选中的行业额外净差为 −13.52 bp，区间 [−38.80, +8.94] bp。单篮回撤改善多发生在减少股票敞口时。这些事件共享日期和资金，金额与回撤指标仅用于逐机会比较。

**消费者能使用的成果。** 每本账每天先按决策日已知信息选一个旧仓行业，再附原概率，十日行业峰谷回撤达到 8% 记为命中。两本模拟盘合计 15 个事件行业日，M1 提示 5 次、命中 1 次；跟踪原持股实际卖款与余股时，两账分别只捕获 0/11、1/16 个损失窗口。荐股的 25 个成熟行业日集中在 19 天，五套名单存在重合；M1 提示 19 次，M0 提示 21 次，各有 3 次未达到目标。荐股原件只支持席位复核；两种季度预警属于冻结历史回构，真实发布及使用效果仍未知。

**按预计留存本金复核旧仓。** 在两本 LocalSIM 原账的 351 个成熟账户日，每天只复核一个行业。按原旧仓总额选择，每个名额随后发现的十日持股峰谷损失平均为净值的 12.22 bp。改按预计继续持有的股份市值选择后为 12.51 bp，平均多发现 0.29 bp（约 297 元），同步按十个交易日分块的 95% 区间为 [0.09, 0.54] bp。两种规则在 15 个不同交易日改变了选择，两账共享市场日期。晚期及早期无预警覆盖日也可生成清单；真实避免的损失和采用收益仍未知。可执行入口、字段及缺失处理见[旧仓复核工具](../design/hmm_retained_holdings_review_20261124.md)。

**原策略已经要求减仓时的研发结果。** 同一已完成的 564 日 B、T 账户中，正式预测期有 49、16 个账户日满足原目标下降且实际仓位高于新目标，后续冻结分数期分别有 47、13 个。原策略逐股指定卖量，多股可在同一分钟执行。扣除此前原成交、保护强制退出单后，把部分原卖量提前至 14:30，HMM 弱行业优先与按金额等比例两种做法均在 B 账户前移同样的 4 笔，T 账户均为 0 笔。跟踪唯一隔夜股数差至下一日原卖单结清，按原买单和现金路径计，B 相对原执行合计 +4.23 元，两种优先级之间为 0 元。原行业评分没有产生额外的账户收益或回撤改善。QE、荐股与模拟盘沿用原交易规则。

**已有旧仓行业的新增买入复核。** 使用两本 LocalSIM 在 2026 年 1–10 月的原始逐股目标、当日持仓及费用。每天各选一个有预计留存旧仓的行业复核。在同样的 371 个有效账户日，按次日正买入需求排序，选中行业实际有买入的天数由 154 增至 331，每个名额平均覆盖原成交本金由 12.98 万元增至 33.72 万元。同步按十个交易日分块，覆盖率改善 47.71 个百分点，95% 区间为 [38.08, 57.18]。这项价值属于人工核对资金去向。两账共享市场日期，覆盖资金的 44.3% 集中于一个行业。

**买入前是否采用季度预警。** 371 个名额中 249 个有冻结预警、122 个缺预测。M1 共触发 3 个账户日，来自同一行业、两个不同交易日。其中两本账在同一天实际买入同一股票，另一次未成交。若整笔少买该股，五日扣费后相对原操作合计 −9,415.27 元，相对同日其他行业最接近原计划金额的少买方案为 −7,735.07 元。用决策日共同预算和原整手约束计算，差额相同。M0 相对原操作 +28.63 元，相对同日对照 −17,283.46 元。持仓本金优先的 M1 名额相对同日对照 +1,924.82 元，同样只覆盖两个交易日。两个版本均保留为参考，当前结果不支持自动拦买、修改个股评分或提交 QE。字段与使用方式见[行业复核工具](../design/hmm_retained_holdings_review_20261124.md)。

**跨行业买单争用同一笔现金。** 2026 年 1–10 月两本 LocalSIM 的 7,120 张原买入母单中，8 张出现真实现金缩量，集中于三个市场日。保留同分钟其他原成交，核验原股数、价格、整手、累计最低费用和现金。最小独立交易单位得到 5 个可换配对，每日先取一个后仅余 1 个账户日，冻结接续分保留原选择。完整子单得到 51 个可换配对，集中于 4 个分钟、2 个日期；每日只选首个，5 月 7 日换序，5 月 12 日保持。两个日期均超过 3 月 31 日的正式过滤预测原档。接续分沿用同一模型的历史回构，真实发布状态未知。

5 月 7 日的原账户先买 3,500 股 000869.SZ、再买 689 股 688696.SH。以同一笔现金改为 3,200 股和 746 股，独立持有五日的扣费差为 +393.51 元。固定原买卖及第五日恢复持仓时，5 月 12 日现金缺口为 5,088.58 元。发现约束后单独检验了另一种处理：这两只股票的原目标随后都明确归零，按各自清仓日开盘持股量重算原三段卖量。其他原股票和买卖不变，账户全期现金逐笔非负，期末持股与原账相同，扣费净值差 +231.10 元，最大回撤幅度少 0.0021 个百分点。结果只来自一次换序，不据此晋升模型。后续优先检验具有独立资金冲突、决策时可见预测及原退出指令的其他历史账户。接口见[跨行业买单与清仓复核](../design/hmm_retained_holdings_review_20261124.md)。

11/14 E21来源/设计批准、#7258源码、866日共同TRAIN预检、12/12 fits和132成熟日一次J评价均已完整结束，精确状态仍为`STOP_NO_INCREMENTAL_VALUE_REFERENCE`，见§1.41/直接设计§11；不因本轮方向更新恢复任何预算或要求补交资产。

以下为历史包及其原停止边界，不是新增待办或额外小阶段：

| 历史业务包 | 已完成内容 | 终态/边界 |
|---|---|---|
| 原N P0：方向取舍及唯一设计已完成并批准 | 去重旧C/S/W/M/VIX与20维浅树；零fit验证原W/S/C三季度载体、参数API；#7232设计交付后用户批准完整D1～D6 | 不把设计/批准当效果成果；旧终态不改 |
| 原N P1：单包源码及正式研究已完成，N停止 | #7234源码/CI/合入、完整预检、6/6 fit和双process 142×131封存、一次J价值评价与算术复核全部完成 | STOP_NO_INCREMENTAL_VALUE_REFERENCE；J=−22.2849551bp；不以队列局部改善或技术验收替代价值，不扩参数/算法/目标搜索 |
| 原N P2：场景交接不启动 | N主量为负，未触发AF冗余核对/新QE账户的后继条件，荐股/LocalSIM不采用 | 本窗不改QE或启动账户、不生产/晋升；不把已消费历史区间当净收益或独立holdout |
| 融资P0：源码与完整预检已完成 | #7227来源适配、#7228单一M研究源码；38项定向回归及精确HEAD CI通过，完整866日融资/资本/停牌/共同mask预检PASS | 不以来源资格冒充TRAIN预检，也不以源码合入冒充经济通过；原数据/active未改 |
| 融资P1：正式研究与价值取舍已完成 | 三季度M/C20双process共12/12 fits、18,602行预测和事前分组封存，132成熟日J=−0.2023829bp；完整复权/季度/固定队列诊断 | STOP_NO_INCREMENTAL_VALUE_REFERENCE；不追加字段/lag/窗口/算法/fit，不为记录继续投入历史证据工作 |
| 融资P2：不启动场景验证 | M对匹配C20没有达到原J>0资源筛选，不交新QE账户；原C/S/W/VIX和旧消费者保持 | 不以局部队列改善、正loss IC或资产可读宣称经济价值；不扩生产/荐股/LocalSIM |
| 后继方向限制保持 | N已回答本次函数类问题；后继只形成§1.41这一财务信息精确提案，尚未批准模型或自动第二候选 | 不恢复已耗尽候选，不为凑进度扫描字段、horizon或调参，不反复完成旧合法性；新模型先有明确合同，不要求先证明必有效 |
| 原口径包P0/P1：分析与取舍完成 | §1.34原生/复权/开盘参考，原正式IC/队列复现；当时未提出新候选 | 新增融资信息问题另见§1.35，不回写旧STOP或宣称原价格根因已排除 |
| 原W包P0：零fit归因及唯一提案已完成 | 同一冻结载体分解日期间/日内损失、参数与输入关联，2,340项算术复核；同步原S和父蓝图，完成W详细设计审修 | 未证明根因唯一或中心化有效；无新增数据准备任务，fit=0，不为记录重启 |
| 原W包P1：完整完成，W停止 | L2-WITHIN-MEMBER-D1～D6源码#7201、真实预检、6/6 fit、双process 142×131封存、132日L2及114日固定新买分析、1,380项算术复核 | STOP_NO_INCREMENTAL_ORDERING；不追加fit、不翻转W/S、不调seed/alpha/中心方法/窗口，不因局部队列改善安排QE |
| 原W包P2：本目标变换路线结束，非自动待办 | 当前20D/固定成员/季度/10D/Ridge目标变换没有可供新QE承接的增量；原S/C/VIX及旧消费者保持 | 后继只在具体新信息、任务变化或独立新证据支持时另讨论一个问题，不要求先证明必有效，不以更多合法性/资产/回放替代经济目标。不自动开训、接荐股/LocalSIM或生产 |

以下旧包保留真实终态，不是当前待办：

| 优先级 | 完整业务包 | 结束条件/当前结论 |
|---|---|---|
| 原成员损失包（已完成） | A/B/C目标诊断、设计/源码#7008/#7013、8-fit、完整131预测和有界双入口、实际新买识别比较 | C−B亏损IC+0.045903；机会成本仍重要，无新QE/经济晋升；不重跑 |
| 已完成的HMM连续包 | 新release/Q4源码与研究、142日C交付、固定真实新买价值/机制诊断、两个决策点真实DB/文件核验 | §1.27及直接设计§11.1；无新增fit或消费公式，完整131及Q4的7成熟/10未成熟保留；不把有限核验或相关增量冒充经济采用 |
| 既定场景对照（已完成） | B0/C六账户、原生净值／持仓／预算／费用路径和分段核验 | §1.29：142信号日／141经济日，平均收益差接近零且回撤未改善；不晋升、不重跑、不追加seed／fit，不再等待QE接线或补交资产 |
| P0：短期上下文的可执行价值（已完成） | HMM只读三seed既有B0新买计划、实际成交和持仓，固定5日主诊断、1日冲击和10日参照；分离隔夜跳空与开盘后损失，检查原L2／国内context后的增量、错过上涨和成本 | §1.29：新买5日相关−0.032322，增量弱且分段代价不稳；旧持仓5日仅弱线索。证据不足以采用／提交QE，不选最佳horizon或直接定仓位，无新fit |
| 原P1：同包闭合旧C与蓝图（已合入） | #7162同步三份文档，保留全部历史与原D1～D6 | 旧C不晋升或追加fit；VIX新买禁买不推进；原P0/P1整体结束 |
| 唯一后继：已有持仓五日参考（已完成，STOP） | §1.30～§1.31及直接设计§12；完整L2＋冻结C／VIXcontext、单一有界处理、现金恢复、同减仓金额X及成本 | #7163/#7165已合入；28项源码测试、19×3真实事件及8,468项算术核验完成。R−B零成本亦负、R−X近零；不提交QE新账户、不调参/加fit，不以技术通过冒称经济采用 |
| 旧条件式有界实时技术核验（原日期限制保留） | 已批准双入口§4.2的11/6观察最早可用于11/9 as-of、11/10 decision；仅在合法日期、完整收盘事实和明确复用价值同时具备时做原Q4 C零fit读回，保持完整131和reason | 11/9快照当时未到合法决策日；当前已到日期也不自动触发无价值验证或重复pending探测。不以旧logistic代验、不部署或接荐股／LocalSIM。技术结果不扭转旧C经济结论，不为其扩建生产链；真实缺口才交owner |

**结束条件及判定边界**：旧P0/P1与持仓设计/源码/唯一参考均以§1.31完整结果和STOP结束，§1.32 S和§1.33 W均按各自原D5停止，不为了日期或新QE任务无限等待。W完整执行后无全L2及对照增量，当前路线结束，不追加同路线候选。采用／修订／停止是研发投入和场景建议，不增加结果后数值门槛，不以“所有seed／月份／指标必须同时赢”替代原合同，也不将区间跨零单独解释为无效。结束当前20D/Ridge目标变换投入不是证明全部L2/HMM无效。本6-fit授权不自动扩展其他模型／消费合同或业务接线。权限与真实来源限制分别报告，不重建历史证据或为记录重启。

以下保留2026-10-30～31当时的完整包与下一步快照，其中未批准/待接线状态已由§1.25取代：

| 优先级 | 完整业务包 | 结束条件 |
|---|---|---|
| P0（已完成） | 现有十五账户/封闭预测零fit归因；蓝图、原rolling状态与唯一损失候选详细设计；两轮审修与F2，用户精确批准 | 行业信息/损失错配、成本及持有期证据边界已明确 |
| P1（已完成） | 同20D/季度/10D的单一损失幅度模型源码、4-fit、真实历史输入快照有界双入口、结果分析与分owner交接 | 研究主MSE取舍通过但增量弱、排名未超过旧模型；没有经济价值或自动晋升结论 |
| 已完成的HMM消费分析交接（不新增阶段） | 复用原成交/持仓与AF完成零fit归因，交出单一相对调权建议及冻结资产；§1.23完成已批准QE合同的身份/语义核对 | 原提案已由QE独立批准的D1～D10及六账户接续；不把诊断损益率当新策略回测收益 |
| 当前整体包（分析完成） | 两批QE已完成；HMM直接完成九本账本归因、冻结源码/并列/自然买入/费用路径分析及唯一提案 | R−B*小幅正增量但整体弱于旧B；证据与机制推断分开，无待执行账户，不晋升，不让QE重复归因 |
| 下一可选包（提案待批准） | 同一自然交易B0/R-entry路径，仅新买预算调权；两臂确定性并列、overlay关闭恒等；完整提案见归因报告§5.3 | 新合同/运行获批后由QE接线与六账户配对；HMM负责结果分析，零新增fit/推理，不改原资产；荐股/LocalSIM采用后置 |

上述历史待办现已由§1.25完成并评价，不再执行。仍保持完整L2信号，不以个股Alpha重排序或独立大盘模型替代已回答的问题，不为等待QE追加fit。净收益/损失改善、目标与实际敞口、成本、机会成本分别报告；当前状态见§1.27，旧精确合同继续约束旧资产。

以下表保留v2.94之前的任务/成果快照；其中“当前/本轮/后置”仅指当时，不构成2026-10-29的新待办：

| 优先级 | 业务任务与顺序 | 结束条件 |
|---|---|---|
| 原P1已完成，不重复 | L2-RISK-VALUE #5547及两process零fit回放结束；411/423日paired、7块、12日原合法NA；完整路径不足，分块迹象和成本代价见§1.7 | INSUFFICIENT_REFERENCE_PATH；未证明完整路径/净增益，不改变模型/产品，不补数重建或自动开新候选 |
| 已完成：风险消费与监督资金流 | §1.9/§1.10及直接设计回填终态；确认政策有换手改善和回撤/延迟代价，Ridge无可信增量 | 不因单项改善默认替换政策，不补NA、拼净值、降阈值或调参 |
| 已完成：P0＋P1连续业务包 | §1.10 rank生产真实API/UI、BUG-1807关闭及精确源树清理；§1.11 return-target唯一2/2 fits及完整历史比较已结束 | 研究产品可用但净增益未证明；return只交付文件，旧run/默认不替换，生产写入/验收及原fit不重复 |
| 已完成：匹配经济价值回放 | §1.12源码#5791与一次正式双process零fit回放结束，16/16路径完整；return毛收益点估计较好，20个全期paired区间均跨零 | DEVELOPMENT_REFERENCE_VALUE_INCONCLUSIVE；不宣称稳定增益、不自动换生产版本或第三模型 |
| 已完成：指定快照自动日更闭环 | §1.18：共享挂接、用户重启、真实新job及124系数/7 no-overlay、registry/hash读回；BUG-1955已关闭 | 指定旧快照真实日更已验证，不重复生成；不是Phase 2模型上线或真实荐股/模拟盘增益 |
| 已完成：连续风险预算收益价值闭合 | §1.18及holding-reference设计§13：103/103完整、双process一致、零fit/新推断；C对X_C点估计改善，但不全面胜R，换手较少；源码#6289已合入 | 不改模型/20D/五臂公式，不自动采用/补数/重跑/追加公式；真实净价值仍UNASSESSED |
| 已完成：冻结独立L2风险无标签日期文件消费 | §1.19及指定日期直接设计；#6291已合入d13ef6a；原20D/完整131目录/真实双fresh-process通过；129/131可推断、2项合法NA | 不重复推断/训练；无labels/DB/生产。不等于已替代旧QE或接通实时API/UI |
| 当前P0：新版L2双入口与风险可选版本消费 | §1.20保留原产品任务快照；§1.21同包完成原20D冻结风险的文件/数据库service与CLI、直接回归、真实只读对照及消费者交接，旧研究与默认版本不替换 | 不以旧preset_A或fixture代报新版双入口实际就绪；生产部署/写入/无mockUI和业务接线按权限及对应owner分别验收，不增加模型/平台或默认应用交易 |
| 已完成P1：冻结轮动新历史验证 | §1.15复核104预测/94成熟日、四臂四成本；rank/return/delta平均IC均为负、区间跨零，19/104可估值，完整路径不足 | 已形成终态，不重跑、不补价、不改窗口/消费或自动第三候选；不提升默认版本或宣称QE净增益 |
| 已完成P2：原风险独立价值验证 | §1.15修复后103/103日完整、风险减少参考点估计可观察；R比同敞口X的MDD较小，但收益少/换手多，示意成本全部保留 | REFERENCE_RISK_REDUCTION_OBSERVED不是净收益认证；原模型/20D/阈值不改，不借轮动输入，也不重复旧错误版本 |
| 本轮P1已完成：L2风险适用性与代价闭合 | §1.18及指定日期设计§13：R削减风险更强、C换手较低但不全面胜R；同敞口gross增量不等于真实净收益 | 不重跑103日结果，不把net_value_status=UNASSESSED写成收益增强；没有新独立数据和消费合同不重开回放。QE实验仍由QE窗口后置 |
| 已完成本轮P2：L2单交互匹配对照 | §1.17及直接设计§12：最新v18、4/4fits、130共同合格行业/222成熟日、16/16完整参考路径 | IC增量微正未确认，收益略低/回撤略大；没有证据支持采用。不自动第三候选，不消费新tail或默认替换，源码PR仍待独立合入 |
| 当前P2：同包交付收敛与条件式新数据预检 | 冻结rank/return保留研究/对照，独立风险保留风险导向候选，旧QE版本不动；输出真实日期/模型/输入/asset与使用边界，数据owner交付唯一新release后HMM自做业务预检 | 源码/研究/运行态分开；QE实验只由QE窗口、荐股/模拟盘消费由各owner，未实测不报采用。不为等数据/记录/历史证据另建阶段或重跑 |
| 独立善后，不作主线前置 | §1.8记录解耦源码已合入，运行态及close-sync按原BUG核验；流水线probe归属流水线owner，不为记录制造新实验或写库 | 未获真实加载/读回仍pending；不用环境变量绑定记录，不启动停用worker或重复旧验收 |
| 后置：目标场景增益与有限演进 | QE仍由QE窗口在用户恢复后执行；荐股/模拟盘各自匹配验证。新候选只有明确问题与精确批准后才能启动，保留旧版可选项 | 场景成本后收益/风险与代价；不自动继承A线效果，不将smoke/fit次数当增益 |

P0/原效果/R1/risk及risk产品均有真实终态，不重复；#5433/#5444/#5447/#5449已合入。`hmm_evolution_phase2_risk_l2_product_detailed_design_20261005.md`记录原产品D1～D6及实际验收，新的价值消费设计为`hmm_evolution_phase2_risk_l2_value_replay_detailed_design_20261006.md`，已由用户2026-10-06单独精确批准，不是旧产品授权的自动延伸。不要求QE、全部行业三态或实时行情才研究展示。模型效果、产品、runtime及增益分别汇报，不能以一个百分比隐藏未完成项。

首个L2基线P0及当时D1～D6授权保留；formal旧完整合同未通过。后续A/B批准与127/131读回不改写该事实；当前效果合同已执行到真实终态，不再列为待启动。P1新score及P2独立风险均已获独立精确批准，不把长任务启动等同于模型批准。未来消费公式另按对应合同闭合；正式QE实验后置且只由QE窗口执行。

保留现有单日推理能力，但不以最新行情或自动调度衡量近期历史任务是否完成。所有已有研发历史和成果继续保留，本次不删除、重算或搬迁旧证据；新任务只交付必要结果和身份。有明确比较问题的回放属于主线。

文档、源码、测试、实验、提交合入、部署授权和验证是上述任务内的动作，不增设“adapter/API/UI/预检”阶段。源码和文档合并可按用户明确打包授权执行；cleanup、生产DDL/DML、依赖、runtime activation及进程控制仍分别核对权限，不因任务连续执行自动获得。

本页“匹配比较”沿已批准效果设计D5执行：两臂先分别报告全可用人口及绝对效果，再在合法共同交集上计算paired差异，同时报告交集coverage。不是要求两臂原生可预测集合完全相同，也不得只保留有利交集；基线增量为诊断，不私增“必须击败基线”晋升门。是否投入后续研发依据综合价值分析，不改写既有MBE验收。

### 7.1 原48小时模型批次历史安排（已提前结束，不再执行）

原48小时及后续模型安排保留历史：2026-10-05两个已批准模型包均已有真实终态，达到停止条件而提前结束。以下预算不是当前待执行列表，不重启计时、不重复候选、不为凑时长处理旧证据。

| 预算时段 | 工作包与动作 | 可核验产出与依赖 |
|---|---|---|
| 已完成，不重复 | 原执行修复、双process零fitHMM/基线同口径评价、当前compact零fit分数诊断 | §1.5真实终态；没有新增fit、selection、tail或数据写入 |
| 约4～8小时，精确合同批准后 | P1：实现唯一中心化score版本、直接反例测试、最多三轮审修；复用封闭预测与标签做两process重评分 | 0 fits、原参数/语义/观测不变；只评估预注册的一个版本，当前研究结果不伪装untouched；失败停止 |
| 约12～24小时，精确合同批准后 | P2：同一L2风险源码/测试/一次file-only输入和双process2-fit历史评价 | 完整风险概率与warning、误报/漏报/标签成熟度/coverage、一个结果终态；不调用QE、不新增数据库或训练基础设施 |
| 约2～4小时 | 两包收敛：完成必要代码/文档门禁、提交/PR及结论；无需生产发布才能形成模型结论 | 最多三轮审修，零阻断可提前结束；模型效果、产品与业务采用分开，未运行项不填通过 |

上述历史顺序已执行：#5433合入、源码审修/PR及0/2-fit终态完成。48小时是原上限而非杀进程时刻；不因此再开作业或控制服务/其他窗口实验。

**明确停止条件**：两个模型包形成明确的正/负/不足终态即提前结束；或原批次达到48小时；或必须改变模型/数据合同、跨owner执行或取得未授权生产动作；或同一源码修复三轮后仍有阻断且无安全独立工作。当前原HMM候选已经结束，新提案只能在精确批准后执行；失败后不自动开启第三个方向。QE当前被明确后置，不列成本轮结束阻断，也不能据此声明其业务增益已验收。

**执行授权边界**：用户已独立批准L2-R1/L2-RISK D1～D6，允许在设计合入后按这两份精确合同实施与验证：前者0 fits，后者共2 fits，不扩大预算或改变数值。既有精确模型合同继续有效；PR合入、cleanup、tail、DEV/生产写入、依赖、runtime activation、进程控制及跨模块代码仍逐项遵守原授权。后端重启由用户执行，QE继续后置。

## 8. Design Acceptance Index

§1.45 补充研究方向与跨模块分工，本次没有新增已验收的模型能力。§1.42～§1.44已闭合研发方向、两批旧账户及共同池四规则结果接收，不新开模型/fit或提高任何功能完成度。B的指定用途相对改善及D不替换B只属外部研究取舍，不是HMM预测增益或经济采用。最新E21在§1.41/直接设计§11已完整完成并触发STOP；原§1.32的S包也已按其10-fit合同结束。下述稳定F-011/F-012/F-013及历史计数保持，不把外部账户或其QE源码记为HMM新增完成项，也不将其负结果计为HMM模型失败。

本索引的稳定ID及历史验收继续保留。既有季度风险/QE十五账户、loss四fit和消费研究均已结束。§1.27～§1.29同步F-011成员目标8/8及Q4 4/4、真实新买归因与经济取舍完成；F-012新release完整预检/重推、142×131交付及两个历史决策点数据库验证完成，但当前实时验证未完成；F-013新C的QE准入、六账户及经济评价已完成，结论不支持晋升，生产采用未执行。§1.30～§1.31后继持仓参考批准、源码/CI、唯一参考及算术复核均完成，以STOP结束；研究完成不计作经济通过或产品采用。原历史双入口不自动覆盖当前forward，VIX诊断不计作新模型完成；下段较早结果保留其版本与日期，不要求重做。

§7旧完整包、双日确认及两特征资金流Ridge均已有真实终态。§1.8加载/善后独立，正常记录不绑环境变量或为记录重启。§1.10属于原候选历史，当前§1.22损失模型D1～D6已有批准、源码和研究终态；批准与实际交付仍分开记录。不设运行时长，不自行重启、写生产或开第二候选。

- **F-001 / Phase 0**：QE artifact与Prediction Store可信读取。
- **F-002 / Phase 0**：canonical DB、交易日与PIT合同。
- **F-003 / Phase 0**：candidate/source identity隔离。
- **F-004 / Phase 0**：cache路径、原子性与可信校验。
- **F-005 / Phase 0**：数据源直接测试、CI与真实smoke。
- **F-006 / Phase 1**：独立candidate与只读QE asset reader。
- **F-007 / Phase 1**：内容校验重放与source manifest。
- **F-008 / Phase 1**：batch/evaluation durable状态机。
- **F-009 / Phase 1**：top-3研究推荐语义与隔离。
- **F-010 / Phase 1**：真实演进API/UI与可见错误态。
- **F-010A / Phase 1**：独立自动评估worker service，不创建实验或触发训练。
- **F-011 / Phase 2**：L1历史保留；127/131语义不是预测有效。§1.15新历史rank/return/delta IC均负/区间跨零，完整经济路径不足；风险原模型新历史103/103日完整、同敞口MDD改善且有收益/换手代价。§1.22季度风险/QE十五账户及损失模型4-fit研究完成，新loss的MSE弱改善不等于排序更优或净收益/场景增益，不从文档PASS推导生产采用。
- **F-012 / Phase 2**：原v17效果输入已完成构造/身份与两process评价；quote cutoff等历史消费者阻断已修复，不再当活跃数据缺口。§1.22新loss保持原冻结输入身份，历史文件/数据库快照各两日期完成一致性验证，不代表当前在线数据库接入。显式版本、PIT、quote authority及跨owner边界不变，合法NA仍单列。
- **F-013 / Phase 2**：risk_L2历史55,544行DEV/生产/API/UI/runtime保持原AVAILABLE_EXPERIMENTAL验收记录；原423日消费路径不足，新103日完整风险回放有§1.15参考改善/代价，均不证明净收益。四特征rank30,392行历史研究产品保持，return仅文件交付；旧指定快照的日度job、共享触发及Selection no-overlay已在§1.18记录完成，不等于新版损失模型采用。新loss的125日完整预测/交接、QE新消费接线与六账户评价均已完成，R较B*小幅改善但整体弱于旧B，荐股/LocalSIM未采用。记录、加载、产品表面和经济价值分开，前10+后10/≤30只影响展示，不由研究产品代报场景增益。

§1.25补充上述F-011/F-013当前状态：自然新买B0/R-entry第二种消费也已完成六账户及预算/账本分析，+0.069611个百分点为有限正向结果，不是仍待批准或待回放；第一种B*/R结论和原产品验收不回写。指数超额未认证、退出持仓归因保留未映射桶；本轮不采用、不新建模型或平台。

- **F-014 / Phase 3**：research-only训练候选、窗口/时效性/任务UI；生产隔离。
- **F-015 / Phase 3**：研究重训仍manual-first，自动训练语义未批准；§2.6固定模型数据延伸已批准方向，但不属于自动训练，不能复用旧生产训练tick。
- **F-016 / 全阶段**：隔离、发布与回滚边界；每阶段独立提供真实证据。

全部17个索引保留，F-011/F-012/F-013分别记录真实模型终态、输入和产品/消费者状态，不笼统把所有L2实现标为pending；未复验运行态不填当前通过。历史verified不回退，也不能给L2计完成。旧四component规划见§11.2，其L1继续演进要求已被取代；不通过删历史或沿用旧计数提高进度。

## 9. Implementation Plan

§7 当前优先级见 §1.45。上一轮已完成的工作如下。§1.44接收共同池四账户及因子完整归因，保留B研究基准、D不替换B；原§1.42停止方向及§1.43历史结果保持。不再等待因子/QE交付，不重复原账本、归因、账户或训练；没有严格同实际敞口的因果结论，也没有足以新立项的HMM依据。本轮以取舍及本蓝图同步结束；全部旧STOP、模型和消费者保持，不强造设计、不请求新实验、不把已消费历史切成新holdout或新增盈利/审批前置门。下段为旧包终态与历史原则，不重新执行。

§7历史HMM P0/P1、M0/M1十五账户、B*/R六账户、B0/R-entry六账户，以及最新B0/C六账户和HMM账本分析均已完成，不再执行其源码、fit或原账户。成员损失提案已由§1.27正式交付、§1.28归因及§1.29经济终态取代，不能再列“仅设计／等待六账户”。VIX真实队列零fit诊断及一致性文档已经#7162结束；§1.30～§1.31参考设计/两轮审修/D1～D6批准、#7165源码/CI及唯一参考也已完成，按STOP停止该精确组合。旧模型／消费合同与fit预算不变，未到合法日期不构造实时通过。实施、测试、审修、PR、参考计算和交接仍是包内动作，不拆微阶段。下列v2.94条目仅保留为历史执行原则，其中“当前双入口尚待交付”不是新的待办。

1. 保留v1.6、risk v1、旧QE模型、全部历史结果与运行配置；本次不重跑、不替换、不读取tail。
2. 保留已完成P0、formal原终态和本次效果精确批准；当前零fit回放已完成，不重复。只用当前compact结果分析新提案，不重建旧证据或扩展数据平台。
3. 当前新版独立L2风险按§1.21直接设计完成双入口HMM交付/正式源验收，再交各业务owner接线；§2.6及原两份自动延伸设计的旧preset_A日更合同单独保留。§1.16已通过的数据库输入/真实job/登记不重复，也不据此宣称新版L2已接入。公共共享触发和目标no-overlay消费交对应owner，不提前编写无人消费的平行平台。§1.15新历史两包已形成终态，不再执行相同fit/标签/回放。未授权生产动作停在前一步；不绑环境变量或为记录重启，不操作其他窗口、生产激活或QE实验。
4. 每批结果用于决定保留、升级、场景化并存或停止该批；不自动替换旧运行版本或组合模型。L1历史结果持续可查，新增研发与候选统一围绕L2；研究资格严格按对应已批准效果合同，经济增益未证明不得声称场景能力或净收益通过，不反向私增研究门禁。
5. 历史验证成立后再安排相应业务推广和实时验证。数据更新、生产写入、依赖、runtime及用户进程控制各自处理，不因文档合入或包内连续执行自动授权。

这些是§7完整包内动作，不是新增微阶段；审修最多三轮、零阻断可提前结束，仍阻断则如实暂停，不以轮数代替通过。

## 10. Verification Plan

- 本文执行F2 validator、`git diff --check`及DESIGN-COMPLIANCE-001逐项审核；文档通过只代表方向与结构一致，不代表L2代码、模型或产品已通过。
- §1.42～§1.43保留当时完整记录；§1.44当时只核对正式任务GET、5份结果/source SHA及4/4有效账户，直接消费因子两轮作者审核、20原件/112指标格匹配及全部41窗口/行业归因，不重建标签、账本或重复归因。至少两轮当前作者审修：第一轮核对单位/人口/来源与B、D取舍，第二轮核对全文当前权威、历史保持、跨owner及四项DESIGN-COMPLIANCE-001。研究点估计、区间和真实成本后收益不互换；未形成新预测设计，不用旧F2冒充批准的新D1～D6；F2与diff通过仅证明文档结构/格式。
- 原S研究历史已完成三季度预检、10/10 fit、完整131/142日预测及D5评价，其直接设计§11.1记录精确结果和STOP；最新N独立6/6 fit与价值终态见本文§1.39及N设计§11.1，不能混写预算。原S正/负/大于1标签、旧loss范围、同X/mask/scaler、公平C控制、Q4复用、无重试和因果成熟合同保持；24项原实现测试、15项旧loss回归及BUG-2206新增同hash定位测试完成，正式CI通过。不同训练release不被宣传为只有目标变化。
- 原六账户、VIX真实队列诊断及§1.31唯一持仓参考均已完成，不重跑。信号时点、封闭episode、现金恢复、同减仓金额与真实账户区别、费用方向及未成熟/合法NA已由源码测试和同输入算术复核验证；结果不支持继续该公式。实时技术只在known_from和收盘事实完成且有明确复用必要时使用Q4 C核；未到合法日期明确pending。旧C经济评价已完成，不以追加实验、再造receipt或延迟所有任务换取表面完成，不新增数值／人工门禁。
- 双入口直接验收按模型版本区分：新版独立L2风险以§1.21及其直接设计为准，验证共用20D/冻结参数、两源不fallback、readonly/PIT/T→T+1、前收盘价、完整目录及合法NA；原两份详细设计继续约束旧preset_A的状态连续性、共享回调不训练、job幂等及资产读回。文档/F2、源码直接测试、受控DB读回、正式clean-source CLI与后端运行加载分开报告，不能互相替代；本轮无生产写入或服务控制。
- 历史保持：v2.58历史版本行、F-001～F-010A历史验收行、§1.1所有实验数值及§3已完成证据保持；F-011～F-013旧状态另保留在§11.2。不改历史模型、数据、source/tail身份。
- L2数据：共享code map与官方文本身份、PIT membership、按日quote availability、停止发布但真实moneyflow有限、正常停牌与真实漏采分别验证；资格不能受结果或UI数量影响，未知ID/hash漂移及应有字段缺失仍fail closed。
- 自然事件矩阵：停牌NA与漏采、持续状态与右截尾、真实行情差与预测错误、小行业与证据不足分别核对；无自然事件强制成功豁免，也不因其存在而机械全局失败。旧数值合同和旧终态不回写，新精确规则未获批不进入代码。
- L2模型：直接L2输入/输出及完整合格截面评价，L1背景不替代L2结果；明确训练与无fit确定性信号区别，验证train-only、因果日期、复现和单日无outcome推理。新增指标与阈值由直接合同定义，不借L1结果推导L2有效。
- L2产品：完整目录状态与合格预测writer/readback；默认前10+后10、自定义总数≤30、前后无重复、不足不补位、ties稳定、不可用项不进入末位排名。内部存储及QE消费全集不受展示数量限制；旧L1版本可回读，新版不写入旧身份。
- B：无辅助/旧L2/新L2同预测、PIT股票面板、数据、执行、成本和窗口比较；HMM提供资产与直接消费smoke，QE窗口执行正式实验。缺数/未知版本失败、正负score、ties和显式不适用都按直接合同验证；不得用TopK变化替代收益结论。
- 效果与状态：A预测、L2风险、B增量各自验收；不以一个QE案例推广全部场景，不以experimental页面冒充capability，development复用不冒充untouched。历史回放与实时验证分别报告，风险warning不得由fading自动推导。
- 可比性：不同人口、官方指数/股票事实标签、5/10/20日目标与日期窗口不能横比Rank IC；当前HMM必须按批准目标计算匹配基线。消费者增量追踪到持仓/成交/成本，风险降低与少持仓效应分开。不新增额外显著性、全行业三态或全部指标同过门。
- 只运行changed-file所属模块及直接合同，广域回归用已有CI；不为本次文档重复历史实验、训练、DB/API/UI或生产验证。后续按实际改变补必要测试，不降低PIT/identity/schema/fail-closed保护。

## 11. Design Acceptance Matrix

§1.45 已同步后续研究优先级。§1.44 记录四账户结果与当时的投入取舍，§1.42～§1.43历史保持；共同池四账户及完整因子归因已接收，B指定用途保留、D不替换B，未证明可盈利趋势策略或HMM预测增量，不新增模型合同或经济能力。E21及S等精确STOP保持，源码/fit/预测验证通过不等于经济采用。不修改下表历史17项及verified计数，各研究状态和资产引用仍由对应直接设计矩阵记录。

下表保留v2.87及后续补充时的验收快照；11行历史verified和§11.2原行不变。旧损失模型以§1.22～§1.25及其详细设计§14为准：源码与4-fit研究、125日预测及历史有界双入口已完成；QE两种旧loss消费各六账户评价和账本归因均完成，结论不支持晋升，在线采用未执行。**当前成员损失C以§1.27～§1.29、§7～§8及20261106直接设计为准：8/8＋4/4、142×131资产及其自己的B0/C六账户均完成，经济结论不支持晋升；VIX仅零fit诊断，不借其或旧产品填报实时通过。**`F:/Dev/AIstock_runtime/hmm_l2_loss_severity/20261029/delivery.json`保留交付时`qe_formula_approved=false`及经济/生产false的原回执；后续消费批准由QE正式设计、#6901/#6974及各自运行回执证明，不回写旧资产。下表旧“QE后置/待重启”不是当前阻断；经济评价完成不等于经济效果通过，指数超额未认证不隐瞒。

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | `backtest_source.py`; `prediction_store_resolver.py`; BUG-688/#2260; #2285 | `python -m pytest backend/tests/hmm_data_source/test_backtest_source.py -q`；`qe_20260706_013235_bbd4/Loop8` prediction-store-only receipt，2,260,161 rows，zero-copy/no HMM cache；h20 label 不作为 10 日 label 证据 | verified | 无 |
| F-002 | `db_repository.py`; `realtime_source.py`; BUG-689/#2266；BUG-773 | `python -m pytest backend/tests/hmm_data_source/test_realtime_source.py backend/tests/hmm_evolution/test_market_repository.py -q`；read-only transaction、trading-day horizon、显式 DOUBLE PRECISION division；BUG-773后Loop1～Loop10与pre-ST-PIT真实receipt；旧整数除法污染receipt只保留known-invalid且不用于验收 | verified | 无 |
| F-003 | `realtime_source.py`; `models.py`; BUG-689/#2266 | `python -m pytest backend/tests/hmm_data_source/test_realtime_source.py backend/tests/hmm_evolution/test_service.py -q`；candidate identity、隐式 latest 拒绝、filter contract | verified | 无 |
| F-004 | `cache_manager.py`; `artifact_manifest.py`; `prediction_store_resolver.py`; BUG-690/#2270 | `python -m pytest backend/tests/hmm_data_source/test_cache_manager.py backend/tests/hmm_data_source/test_backtest_source.py -q`；路径/原子/跨进程锁/容量/reparse/corruption fail-loud | verified | 无 |
| F-005 | `noxfile.py`; `ci_change_classifier.py`; BUG-691/#2273 | `python -m nox -s hmm_data_source_backend`；`backend/tests/hmm_data_source/test_realtime_source.py` 与 integration receipt | verified | 无 |
| F-006 | Phase 1 详细设计 §5.3/§6/§10/§11；AIstock QE asset reader + candidate bootstrap/repository；RD-Agent PR #4 | `python -m pytest backend/tests/hmm_evolution/test_qe_asset_reader.py backend/tests/hmm_evolution/test_candidate_artifact.py backend/tests/hmm_evolution/test_repository_integration.py -q`；真实 Loop8 complete catalog/zero-copy receipt；2026-07-20 DEV/production `hmm_evolution_v2` exact verify；2026-07-21 pre-ST-PIT 兼容 batch 9/9 succeeded | verified | 无 |
| F-007 | Phase 1 详细设计 §7/§8；`evaluator.py`、`input_adapter.py`、`market_repository.py`、`source_manifest.py`、`universe.py`；BUG-772～BUG-774、BUG-788、BUG-798、BUG-800、BUG-804 | `python -m pytest backend/tests/hmm_evolution/test_market_repository.py backend/tests/hmm_evolution/test_input_adapter.py backend/tests/hmm_evolution/test_universe.py -q`；Loop1～Loop10 market hash/read-only/zero-copy receipt；pre-ST-PIT batch `hmmb_66db955297e6440283097e6fdfb927ac` 9/9 succeeded，path-free donor receipt 与 artifact/source/market hash 回读通过；设计边界仍是不承诺永久离线重建、行情内容漂移 fail loud | verified | 无 |
| F-008 | Phase 1 详细设计 §10～§13；durable batch/evaluation/item repository、worker/input adapter/executor；BUG-742/BUG-743/BUG-801 | `python -m pytest backend/tests/hmm_evolution/test_worker.py backend/tests/hmm_evolution/test_input_adapter.py backend/tests/hmm_evolution/test_repository_integration.py -q`；10 候选 `hmmb_e2ac69e2e21a474e9044afa34a8f580b` 10/10 succeeded；中断 batch `hmmb_39fe2314e09041a9a056467a87d4fb46` fail-closed 为 2 timed_out + 1 succeeded；retry batch `hmmb_9e1d0eaf43d1432bb1cbbbba53cca5b6` 2/2 succeeded；详细设计 §17.4.6 benchmark purpose 隔离下 zerocopy 1c/10c 与 fallback cold/warm 全 matrix 分阶段 receipt | verified | 无 |
| F-009 | Phase 1 详细设计 §9；`scorer.py`、`repository.py::_apply_recommendations_with_cursor()`；BUG-776 | `python -m pytest backend/tests/hmm_evolution/test_scorer.py backend/tests/hmm_evolution/test_repository_integration.py -q`；`metric_availability_ratio` 明确替代误导性的 confidence 展示；历史受 BUG-773 影响的推荐只读不复用 | verified | 无 |
| F-010 | Phase 1 详细设计 §14/§15；真实 QE asset/candidate/evaluation/batch API、共享 HMM 导航、演进 UI；BUG-744～BUG-748、BUG-770～BUG-772、BUG-788/BUG-789 | `python -m pytest backend/tests/hmm_evolution/test_api.py backend/tests/hmm_evolution/test_qe_workspace_client_catalog.py backend/tests/hmm_evolution/test_frontend_contract.py -q`；2026-07-21 Loop1～Loop10 同口径 evaluation 全部 succeeded，单例 69.3～99.3 秒，degraded evidence 显式；详细设计 §17.4.6 真实 UI/Playwright 18 场景（8011/3011，无 mock，生产端口守卫）全过 + 18 张截图 | verified | 无 |
| F-010A | Phase 1 详细设计 §5.1/§13.5/§18～§21；`worker_service.py` + `hmm_evolution_worker.py --serve` + UI worker 文案 | `python -m pytest backend/tests/hmm_evolution/test_worker_service.py backend/tests/hmm_evolution/test_worker_cli.py -q`：22 passed；2026-07-21 受控中断旧 PID 73948，新 PID 37024 保持服务，过期 lease 明确 timed_out，显式 retry 2/2 succeeded，活动队列归零；详细设计 §17.4.6 31.6 分钟 bounded soak 六类事件 durable 监督记录 | verified | 无 |
| F-011 | 原formal/effect及§1.10～§1.15结果，L1历史保留 | artifact: F:/Dev/AIstock_runtime/hmm_l2_frozen_history/20261009_20e75e4f6/P1/run/acceptance.json；artifact: F:/Dev/AIstock_runtime/hmm_l2_frozen_history/20261009_373a90423/P2/run/acceptance.json；官方receipt重算通过，source commit为main祖先 | APPROVED_BY_USER_CONTRACT_NEW_HISTORY_RESULTS_VERIFIED_VALUE_UNPROVEN | 原批准合同允许真实不足/负终态：轮动新历史效果不利/完整NAV不足；风险103日同敞口MDD改善但收益少/换手多，净增益未证明；不提升默认版本，QE后置 |
| F-012 | 正式reader、共享身份与20D risk输入 | backend/tests/hmm_risk/test_formal_state_input.py；artifact: F:/Dev/AIstock_runtime/hmm_l2_risk/20261005/preflight.json；131/20D及601/591/424/414闭合 | APPROVED_BY_USER_MODEL_INPUTS_VERIFIED | 不改旧失败/源/hash；156合法观测NA保留，P/S不冒充目录全无缺失 |
| F-013 | 既有rotation/risk研究产品、rank四特征分支；§1.18指定旧快照日度job/共享挂接/资产 | artifact: F:/Dev/AIstock_runtime/hmm_rotation_l2/20261006/rotation_l2_product_validation_2657778e_v1.json（P1 资金流基线，2026-10-07 历史验收）；artifact: F:/Dev/AIstock_runtime/hmm_rotation_l2/moneyflow_price_20261008_1988e7909/production_post_restart_20261008.json；artifact: tests/aistock_validation/bugs/20261017_BUG-1955-hmm-database-daily-consumer-omits-shared-quote-publication-authority-inp.json；§1.18新job/SHA；backend/tests/hmm_data_source/test_daily_coefficient_subscription.py | APPROVED_BY_USER_CONTRACT_DAILY_DISPATCH_AND_RUNTIME_VERIFIED | 指定快照自动日更及Selection no-overlay均已重启验证；rank历史验收/return未上线保持；不报Phase 2模型采用、真实荐股/模拟盘增益或净收益 |
| F-014 | 本文Phase 3 UI与独立候选方向 | 目标`backend/tests/hmm_training/test_rolling_research_training.py`、`frontend/tests/hmm-training/hmm-training.spec.ts` | APPROVED_BY_USER_DIRECTION_ONLY_PENDING_IMPLEMENTATION_LEVEL_DESIGN | 独立实现级设计待后置任务；不是G2-A前置 |
| F-015 | Phase 3研究训练manual-first；§2.6/§1.18及两份日度/文件直接设计 | 目标`backend/tests/hmm_training/test_scheduler_contract.py`；artifact: tests/aistock_validation/bugs/20261017_BUG-1955-hmm-database-daily-consumer-omits-shared-quote-publication-authority-inp.json；§1.18真实新job | APPROVED_BY_USER_MANUAL_RETRAIN_AND_DATABASE_DAILY_TRIGGER_VERIFIED | 自动重训未批准；指定固定模型数据库日更共享调度已实际验证，不外推为所有模型自动延伸；不依赖独立APScheduler，手工推理不需要scheduler |
| F-016 | 全阶段隔离与发布边界 | 目标`tests/aistock_validation/test_hmm_evolution_isolation.py`及各阶段直接无副作用测试 | APPROVED_BY_USER_DESIGN_READY_PENDING_PHASE_IMPLEMENTATION | 对应阶段真实证据待完成；本次文档无运行动作 |

### 11.1 历史决策与证据

既有`hmm_evolution_phase2_decision_log_20260812_20260904.md`记录旧实验和方向变更；Phase 1详细设计记录其完整历史验收。更早蓝图细节由Git历史保留。本次保留上述历史记录并修订当前方向，不复制、迁移或删除任何历史实验、数据或artifact；历史日志不能成为新模型active合同。

### 11.2 v2.58验收状态原文保留（历史，不是当前执行指令）

以下三行逐字保存本次调整前的F-011～F-013状态，原有“L2后置/四component”等排序由v2.59取代；它们只说明当时的规划和成果。其他历史验收行及版本记录原位保留，不删除任何模型/实验产物。

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-011 | A：G2-A v1.6/G2-B v1；B：§2.4/§7历史辅助方向 | A既有`backend/tests/hmm_risk/test_rotation_l1_gbdt.py`、`backend/tests/hmm_risk/test_risk_l1_g2b.py`及零fit/12-fit acceptance与生产回读；B待直接合同与同策略新旧对照 | VERIFIED_A_ROTATION_RESEARCH_RISK_EXPERIMENTAL_B_PENDING | user approved direction：A状态原样，risk效果不足；B不得沿用A或旧QE历史结论冒充新验收。下一步A/B完整包，四component完整范围仍未完成 |
| F-012 | A既有isolation；B：§2.4显式版本/owner/生产隔离 | A既有`backend/tests/hmm_risk/test_isolation.py`及无交易副作用readback；B兼容与历史消费测试待实施 | VERIFIED_A_ISOLATION_B_CONSUMER_CONTRACT_PENDING | user approved direction：B历史研究不等于生产接入；旧运行配置不变，新版精确适配及各owner验证尚缺 |
| F-013 | A既有rotation/risk repository/API/UI；B：§7可选版本及结果 | A既有`backend/tests/hmm_risk/test_rotation_l1_prediction.py`、`backend/tests/hmm_risk/test_rotation_l1_api.py`、`backend/tests/hmm_risk/test_risk_l1_prediction.py`、`backend/tests/hmm_risk/test_risk_l1_product.py`与实际回读；B未实现 | VERIFIED_A_RESEARCH_PRODUCTS_B_OPTIONAL_VERSION_PENDING | user approved direction：A已交付子项保留，B不得用开关/静态结果冒充可选功能。实时、L2、完整历史导航后置，按包交付不标整行完成 |

## 12. Rollout / Rollback

- 模型计算成功、source merge、产品工程完成、运行生效是独立事实。
- 模型合同有效即可开发并验证真实OOF链，不要求先达到advisory；DB/API/UI未真正完成不得报告surface AVAILABLE。
- 新schema先DEV验证、生产执行取得明确目标授权；runtime activation和后端重启归用户授权范围，本次不执行。
- 故障按实际层级fail closed：写入不完整整体回滚；不存在日期typed404；新版本不能用旧模型/前值顶替。已批准旧版本显式选择及其原兼容合同不被改写。A的forward failed规则保持，不篡改历史OOF或旧QE结果。
- 回滚使用明确代码/产品identity，不删除历史数据或修改QE/Paper/生产snapshot。不新增调度平台或隐式业务审批；§2.6只复用已有触发能力，不能顺带启用旧训练tick。

## 13. Production Gates

本次 v3.30 为研究方向与分工的文档同步。`production_ddl_gate=noop`、`production_dml_gate=noop`、
`production_frontend_dependency_gate=noop`、`production_backend_dependency_gate=noop`、
`runtime_impact=none / target_ids=[] / backend_restart_required=false`；新增fit、模型推理、QE实验、冻结数据集及正式模型/预测资产改写和服务操作均为0；本次tracked变更只有本蓝图。原订阅/reconcile及其他后端源码交付的`backend-main`分类和各自加载要求保持，不因本次文档分类而降级。其他窗口趋势消费者的用户重启/加载不由本任务执行或代报通过；本任务不启用实际订阅或运行job，普通数据/结果记录不需要重启。

此前已获单独授权并完成的G2-C DEV两日期DML、G2-A/G2-B及risk_L2生产动作见§1.1/§1.6/§3；risk_L2 DEV先验、生产55,544行和重启后验证均已完成，不是本次文档写入，不改变上述gate。

G2-A rotation与G2-B risk的最小schema、生产OOF写入、产品receipt和当时runtime验证均已记录为按各自独立授权完成；本次文档不重复执行。任何新DML、tail、产品切换及runtime动作均未授权。既有依赖未重装；此前流程ready仅为当时记录，本次不将文档验收代报客户端或运行态复验，不安装客户端、不控制用户服务。

## 14. 参考与变更

2026-11-02 v3.00：接续#6994真实新买诊断，完成同PIT成员/权重/10D的96,972键零fit目标对照及一个成员损失候选设计；保持20D/季度/Ridge，拟以配对B控制隔离聚合效应，明确建议8-fit尚未执行。保留合法停牌标签NA、原生/复权价格差异、真实候选损失与上行机会及开发历史限制；更新当前方向、优先级和验收状态，旧研究/合同/成果完整保留。

2026-11-01 v2.99：同步自然新买合同已批准、#6974合入/实际加载、B0/R-entry六账户完整125日终态。HMM零fit复核预算、原生订单/持仓/费用及净值，独立原loss/平均秩/分段复合读回；平均净收益差+0.069611个百分点、回撤幅度少0.022462个百分点，弱且集中，不晋升或追加实验。两轮作者审修区分旧提案/当前事实、B0/旧B/B*、金额贡献/百分比复合、未认证指数超额/退出归因与正式新买输入完整性；保留全部旧历史、资产及原精确合同，无生产/服务动作。

2026-10-31 v2.98依赖收尾：QE新增8个确定性回放完成；HMM独立复核现有API净值/分段和源码变化，只解除排序基础路径的等待，不将Top20因子结果冒充HMM增量。当前新消费仍未批准、未实施、未提交；单包交QE确认/获批实施后返回HMM分析，不新增训练、资产或生产动作。较早分析与历史记录保留。

2026-10-30 v2.98续分析：按用户明确分工，HMM直接只读QE数据和冻结源码，补齐实际legacy入口、并列风险、自然买入机会及最低费用机制边界；输出唯一自然新买预算调权提案，QE仅承接必要接线和获批新实验。保留下方初次收尾记录及全部旧结果；分析职责不再外推给QE。新方案须新baseline/关闭overlay恒等，旧B不是新基准，不自动公式批准/回测/晋升。两轮作者审修和文档校验不代表新实验已执行。

2026-10-30 v2.98：接收完整两批QE终态，更新§1.23并新增§1.24与账本分析；九本125日账本复算、费用与交易路径分解、并列名单及集中度核对，不新增fit/推理/账户。R−B*三seed均正但整体弱于旧B，不晋升；下一步只交QE审阅保留原交易节奏的唯一可选消费假设。保留所有历史和原交付身份，不把退出持仓归因缺mapping误报为目标预测缺数，不启动数据修补、生产或服务动作。本次两轮作者审修（非独立第三方）覆盖算术、可比性、前后状态及DESIGN-COMPLIANCE-001；文档检查不能代替未执行的新消费实验。

以下v2.97为本次结果齐备前的文档审核快照，保留“当时仍待完成”的原文，不代表当前待办：

2026-10-30 v2.97：收尾当前状态一致性，纠正Index/Implementation Plan/Matrix中的旧“仅设计、未实施、仍执行两包”及本轮生产门禁误指订阅源码。保留所有历史验收行、版本与不可变交付回执；新增§1.23说明QE已批准D1～D10/六账户、#6901已加载、B*运行而R及经济评价待完成。只读核对三seed正式包的原loss/模型/映射身份及125×131时序，复核组预算公式与上限；目标预算相同不代报实际敞口或经济价值。本窗口模型、20D/窗口/参数与已交资产不变，无新增训练、推理、QE提交、生产或服务动作。

本次两轮作者文档审修（非独立第三方）：第一轮以真实资产、QE合同及live状态对齐摘要/任务/Index/Matrix；第二轮区分原交付回执与后续批准、B*与旧B、目标与实际敞口、研究接线与经济验证，并保留全部历史验收及架构/模型公式。DESIGN-COMPLIANCE-001：不以单臂/预检冒充完整六账户；不补缺值或伪报经济结果；不改模型/输入/消费公式和其他模块；不增加模型门禁、重复审批或记录型重启。F2文档校验和历史保留检查不代替尚未完成的配对实验。

2026-10-29 v2.96：#6860源码合入后正式4/4 fits与双fresh-process一致；125×131预测、115成熟日评价和两个真实历史输入快照的文件/数据库推断完成。MSE_skill仅+1.64%、Q2无改善、排序未超旧概率；明确研究资格与收益/生产未证实分离。两包结束，下一步交QE判断损失消费价值，不自动模型搜索，不改M0/M1/旧1-p，不以历史双入口冒充在线数据库接入；清理/生产/服务未执行。

2026-10-29 v2.95：同步季度研究及QE十五账户真实终态；原资产和历史保持。新增零fit同日行业/目标损失归因，否定“只有市场信息”及“大多数真事件无害”的过度结论；主线收敛为风险经济目标对齐的P0/P1两包。唯一十日末损失幅度模型D1～D6经两轮设计审核后获用户明确批准，另获审修/CI通过后的提交合入授权；不自动调warning、复用概率消费、改horizon、开市场模型或个股重排序。两轮审核结果在直接设计及本轮进度记录，不由文档验收代报新模型或生产成果。

当前HMM直接设计：`hmm_evolution_phase2_l2_risk_loss_severity_detailed_design_20261029.md`；QE消费合同/接线见`qe_l2_loss_relative_allocation_f1_20261030.md`，由QE owner维护。季度模型原合同与训练历史仍见`hmm_evolution_phase2_l2_risk_rolling_delivery_detailed_design_20261026.md`。

### 14.1 参考文档

- `hmm_evolution_phase2_l2_risk_continuous_budget_detailed_design_20261017.md`：已批准单一连续风险公式及v18正式终态；70/103共同路径、自然PIT入池NA不代表模型失败；旧结果保持原始身份。
- `hmm_evolution_phase2_l2_risk_holding_reference_detailed_design_20261018.md`：已批准事前持有期参照D1～D6；§13记录完整103日零fit零新推断正式结果与五臂取舍，源码合入、运行生效和采用分别报告。
- `hmm_frozen_model_auto_extension_design_20261012.md`：QE冻结文件自动延伸；#5899历史源码/DEV证据、实际policy登记与真实派发缺口分离，v1.1取消独立一分钟APScheduler合同。
- `hmm_daily_coefficient_generation_design_20260428.md`：v2.0明确数据库收盘T→T+1、同版本核心/PIT/完整性、共享触发/幂等任务及真实消费验收；不是QE文件fallback或已完成运行声明。
- `hmm_evolution_phase1_offline_evaluation_detailed_design_20260717.md`：Phase 1实现及历史验收。
- `hmm_formal_state_executor_20260930.md`：当前正式executor的原L1/L2合同、最终v17输入、5184-fit真实终态及后续L2-only自然事件修订边界；原失败不因新方向追认成功。
- `hmm_l2_postcalibration_prediction_effect_20261003.md`：原效果D1～D6及源码已合入，BUG-1717修复后双process零fit效果不足见§1.5；准备失败仅历史，不再列活跃阻断，不读tail/重训。
- `hmm_evolution_phase2_rotation_l2_p0_detailed_design_20260922.md`：原P1历史及§8.2已批准R1/risk精确模型合同；两模型真实终态见PR #5444的§8.4，不从其源码完成推导产品完成。
- `hmm_evolution_phase2_risk_l2_product_detailed_design_20261005.md`：已交付风险研究产品DB/API/UI、显式封存身份与零refit合同；#5449及实际DEV/生产/用户重启后验收见v1.3状态，不重复执行。
- `hmm_evolution_phase2_risk_l2_value_replay_detailed_design_20261006.md`：已批准并完成源码/两process零fit的消费价值合同；v1.1同步INSUFFICIENT_REFERENCE_PATH真实结果，区别识别效果、分块参考价值与可执行场景利润，不改变现有模型或产品状态。
- `hmm_evolution_phase2_risk_l2_persistence_value_detailed_design_20261007.md`：唯一双日确认消费，D1～D6已批准、源码与正式零fit比较完成；v1.2/§13同步降换手与七块对即时政策回撤代价，保留NA/net UNASSESSED，不自动替换默认政策。
- `hmm_evolution_phase2_rotation_l2_moneyflow_supervised_increment_detailed_design_20261007.md`：两特征共享Ridge合同与已完成2-fit终态；v1.1/§14同步同窗口微小增量、BELOW_BINDING_MBE和合法quote-unavailable，不重复旧实验。
- `hmm_evolution_phase2_rotation_l2_complementary_information_detailed_design_20261008.md`：当前唯一四特征共享Ridge连续包、D1～D6已批准；有界官方L2价格视图、旧对照零fit、完整population及真实价值比较。文档通过不等于源码、模型或产品交付。
- `hmm_phase2_qe_assistance_three_arm_f2_detailed_design_20260916.md`：保留旧L2/新版L1三臂方向、adapter、consumer-effect及阻断记录。后续执行方向由本蓝图L2要求取代，不能沿其L1精确合同启动新主线实验；L2消费需新的匹配模型和窗口合同。
- `hmm_evolution_phase2_rotation_l1_g2a_detailed_design_20260903.md`：保留L1各版本精确合同与真实终态，不再作为新增L2参数、人口、31-sector验收或前后展示合同；P0显式列出复用与改变项。

- `hmm_evolution_phase2_risk_monitoring_detailed_design_20260722.md`：旧B3历史及后续G2-B/G2-C相邻合同；不能覆盖当前G2-A或自动授权后续代码。
- `hmm_evolution_phase2_risk_l1_g2b_detailed_design_20260914.md`：`risk_L1` v1的F2精确合同来源；D1～D6、源码、正式12-fit development、生产OOF与独立产品链均已完成，其效果终态由本文§1.1/§3/§11记录。该历史批准不授权新候选、tail或新增生产动作。
- `hmm_evolution_phase2_decision_log_20260812_20260904.md`：历史决策参考，不作为active参数或待办。

### 14.2 历次方向审核记录（保留当时口径）

本轮落实用户2026-09-22要求：未来板块模型以L2为基准，默认前10+后10、自定义总数≤30，保留全部历史结果和进度。只更新本蓝图，既有L1详细合同、源码和运行数据保持原版本效力；L2新精确合同待P0，不私设阈值、训练窗、seed或额外审批。审核覆盖目标→架构→数据→任务→Index/Matrix→历史边界一致性。

| DESIGN-COMPLIANCE-001 | 本文设计审查依据 | 结论边界 |
|---|---|---|
| 禁止简化交付 | §1/§2/§4完整合格L2计算和全量消费，前后子集仅为展示；§7完整包 | 新L2效果/产品均pending，旧L1成果不能冒充L2 |
| 禁止静默错误 | §4.1 PIT、共享行业码、quote与moneyflow分离、资格/故障区分；§10 | 不默认neutral/1.0、不前填、不复制L1、不临时剔除漏采行业 |
| 禁止业务逻辑迁移 | 用户明确批准L2方向；§1.1/§3/§11.2历史保持，§2.4旧运行兼容 | 本次不实施新模型、不写生产或改变QE/荐股/模拟盘行为 |
| 禁止私增门禁审批 | §1.4/§6/§7精确合同沿现有流程，不新增研究/资源/统计门 | 历史验证优先、risk不阻断rotation，无L1/L2/family全成功合取 |

本次完成三轮文档自审与修订（不是独立第三方审核）：第一轮统一目标、架构、展示和任务队列，消除active章节的“L1固定/L2后置”冲突；第二轮核对历史保持与F2索引，修正未登记的pending状态和不具体的证据引用，明确这些引用仅属历史、不构成L2验收；第三轮复核数据资格、旧合同效力、跨owner边界与完整交付，修正旧任务数量、L1规则适用范围及历史运行态表述，未发现剩余阻断项。与基线逐项比对确认§1.1全部表行、F-001～F-013原验收行（后3行在§11.2）、15条旧版本记录和2个64位证据hash均保留。F2与diff检查通过仅证明文档结构/格式；L2精确合同、源码、实验及产品仍pending。

以上为v2.59原审核记录。v2.60链接完整P0设计；v2.61只同步P1实施与真实preflight状态，保留历史验收和本页已有审核结论。本次源码审核见直接设计§13，不将代码通过或数据阻断改写成模型效果验收。

v2.62两轮文档自审：第一轮修复旧P1阻断/未训练描述与本轮实际5184-fit结果的混同，区分历史产品记录与未复验当前运行态，并补齐矩阵具体结果引用；第二轮核对目标→数据资格→自然事件→L2任务包→完整性/效果→授权边界，确认旧实验数值和验收记录保留、原精确模型合同未改、无静默自然事件豁免或全模型成功承诺。两份文档F2与diff检查通过；仅文档审核无阻断，新增精确D6在该次文档修改时未获批准、源码/训练/产品未因该次修改而完成。随后用户批准和研究读回按v2.63及直接设计记录，不回写当时审核事实。

v2.63三轮文档自审：同步已批准研究读回与当前PR状态，修正active章节旧“规则未批准/仍做P0”描述；核对新评价source identity、mapping水位、状态/排行榜隔离与131人口；冻结calendar核算221/201日，19条旧版本历史及11条verified矩阵行保持。两份文档F2及diff通过；当前源码PR backend CI失败、评价D1～D6待批准、预测/生产未执行，不以文档通过代报这些状态。

#### v2.65本轮审核与修订

完成三轮文档自审（非独立第三方审核）：第一轮将目标、架构、任务和Index/Matrix统一到L2价值交付，修正“效果源码尚未实施”和旧输入阻断；第二轮修复官方指数基线与C-010股票事实版标签混同、未来授权混同及F-013证据引用不具体，明确交集paired诊断不新增晋升门；第三轮对照已批准效果D1～D6核对人口、模型/seed/阈值/窗口不变，核对现有结果与失败receipt、48小时停止条件和跨owner责任，未发现剩余文档阻断。

逐字比较保留21条旧版本记录、11条历史verified矩阵行及§11.2的3条历史状态行；旧实验数值与成果保留，未迁移历史资产。F2与diff通过仅是文档验收，不替代回放/产品/业务增益验证。

| DESIGN-COMPLIANCE-001 | v2.65审核结论 |
|---|---|
| 禁止简化交付 | 完整目录状态/合格截面不缩为展示子集；两个完整业务包及明确长任务结束条件，未运行效果不报通过 |
| 禁止静默错误 | 自然NA、真实缺数、消费者边界错误、效果不足分开；当前准备失败如实保留，不改hash/缩窗/补值 |
| 禁止业务逻辑迁移 | 用户批准价值导向修订；已有模型/运行配置和精确合同未改，QE等owner边界保留 |
| 禁止私增门禁审批 | 不增加全行业三态/显著性/击败基线等门；仅保留原合同及生产权限，48小时为本次规划预算非业务准入门 |

#### v2.66本轮审核与修订

本轮三轮作者自审（非独立第三方审核）：第一轮以真实终态替换active章节中的旧准备阻断，区分同复合标签基线与原10D基线；第二轮将近期执行收敛为唯一0-fit轮动改进和独立2-fit风险，删除QE近期前置，明确模型/数值均待批准；第三轮核对目标→完整L2人口→模型/效果→产品→权限，修复历史P1授权和风险参照边界，保留33条旧版本/verified验收行及全部历史成果。原效果详细设计D1～D6逐字未改，评分结构诊断不被宣称为根因证明。

DESIGN-COMPLIANCE-001逐项结论：不缩小计算人口或用设计冒充交付；合法NA/错误/效果不足明确分离且不补值；原模型、QE及跨owner业务不变；新效果/证据精确数值仅为待批准提案，没有自动生效的新增门禁。三份F2和范围/diff检查只验文档，不代报新模型或生产通过；本轮新增fits=0，未读tail、未写库、未控制服务。

#### v2.67批准状态复核

用户明确批准L2-R1/L2-RISK全部D1～D6，只同步active状态、索引/矩阵和执行顺序；v2.66的待批准记录保留当时事实。复核精确公式/参数/阈值、原effect批准合同与所有历史数值均未改变；两份新模型尚未实施。DESIGN-COMPLIANCE-001四项复核无新简化版、fallback、业务逻辑迁移或未经批准门禁；设计PR #5433仍待合入，源码、实验、生产状态分别汇报，不从“批准”推导PR合入或服务授权。

#### v2.68本轮设计审核

三轮作者自审与修订（非独立第三方）：核对两模型真实终态、修复活跃章节的旧未实施/准备失败/待比较表述；核对下一风险产品的完整人口、sealed/参数/输入与summary读回、不增模型/效果门及显示限额；最后确认24条旧版本记录、14条历史verified行（含§11.2的3行）和原实验表逐字保留，修正一处preflight引用路径。F2与diff只验证文档，不代报源码/生产完成。DESIGN-COMPLIANCE-001四项：完整风险产品不作简化交付；NA/未知错误不静默；原模型/QE/交易行为不迁移；产品精确合同标为待批准、不借文档PASS新增生效门禁。

#### v2.69批准状态复核

2026-10-05用户确认批准L2-RISK-PRODUCT-D1～D6及#5444/#5447合入，先核验最终HEAD CI再实施完整产品源码。只同步active批准状态；原模型/特征/窗口/阈值、封存结果与全部历史记录不变。F2只验证文档，不代报数据库或运行时；新源码PR合入、DEV/生产、activation、cleanup和服务控制仍分别授权。

#### v2.70源码实施状态复核

#5444/#5447均经最终CI核验后按独立授权合入。一次完整风险产品包实现reader/repository/CLI/两份HMM migration/read API/UI与直接测试，三轮作者审修，正式资产零fit/file-only验证55,544行/424日/131行业；原模型和标签不重建。源码、DEV/生产、runtime与真实API/browser状态分离，未获后续授权不执行写库或激活。DESIGN-COMPLIANCE-001四项：131全量不减为30；NA/错误不静默或默认低风险；旧L1/QE/模型算法不迁移；不增加效果/统计门禁或人工审批。现有历史记录逐字保留；未运行产品验收不报通过。

#### v2.71本轮审核与修订

两轮作者文档自审（非独立第三方）：第一轮以#5449 merge、DEV/生产结果及实际runtime receipt纠正active摘要、任务、F-013和直接设计仍写“待实施/未授权”的旧状态，保留当时历史记录；第二轮核对研究产品≠消费净增益、原风险fixed-train≠OOF、未读tail、新消费精确授权和两个完整任务包的一致性，补齐现有423日日收益事实/一日延迟/同敞口及成本局限，消除待发布与已交付表述冲突。原模型/窗口/seed/阈值、11条历史verified矩阵行、§11.2历史状态及旧版本行保持。随后用户明确批准完整消费D1～D6，只同步批准状态，不以文档F2制造批准，未运行项保持未运行。

#### v2.75低换手消费实现审核

设计PR #5646已合入（ef5593e6f），2026-10-07用户明确批准精确D1～D6及源码交付/合入/同步。实现只新增离线双日确认消费与既有CLI显式dispatch，抽取原漂移/成本纯函数并保持旧默认行为；三轮作者审修及新旧直接51项测试通过。真实五源file-only预检131/424/423/55,544闭合；原模型、产品、旧结果、12个合法估值NA及全部历史保持。源码最终CI/合入独立核对，正式新消费比较尚未运行，经济结论未评估。实际runtime分类none，无DB、数据集、tail、fit、QE或进程操作，不为研究记录新增环境变量/重启。

#### v2.74低换手消费提案审核

本次仅更新主线设计与优先级：保留原模型/消费终态和全部旧版本行，将记录源码合入与运行善后分开；新增唯一双日确认提案及待批准状态。作者审核逐项核对§1.0目标、§1.9提案、§7完整包及直接设计，原模型/131人口/自然NA/展示≤30/后置QE不变；没有把新消费写成已批准/已运行或净收益通过。F2只验设计定义与引用，源码与经济结论尚未执行。

#### v2.73记录耦合修订与审核

本次统一§1.8记录责任，修正各活跃章节把旧待重启/receipt激活写成主线前置的叙述；旧版本变更行及原实验指标保持原文。源码对应五个独立BUG（四类问题按运行目标拆分）。审查重点：记录故障不改变正式结果，业务故障不被吞掉；风险记录保留业务hash/真实检查而不绑定无关SHA；窄离线分类不降级产品/worker；HMM显式opt-in与原写入确认保留。DESIGN-COMPLIANCE-001逐项及最终文档F2结果在本轮PR报告，未运行项不宣称通过。

#### v2.72结果同步审核（当时状态，已被§1.8更新）

两轮作者文档复审（非独立第三方）：第一轮统一摘要/任务/Index/Matrix与真实结果，修正价值回放仍未运行的旧描述，逐字保留42条旧版本/verified/原状态行、§1.1历史结果及价值D1～D5全部公式；第二轮读取正式acceptance及GitHub源码merge/close-sync状态，核对423/411/131、12日NA/7块、零fit/数据动作及不足终态，明确新历史日期交互未运行态验收。DESIGN-COMPLIANCE-001四项：完整分母和三臂不简化；合法NA不补值或拼NAV；模型/QE/真实持仓不迁移；不增统计门/审批，不由合入推导激活/重启。未发现剩余文档阻断；F2与diff只验文档，不把参考迹象计作净增益或轮动表面完成。

#### v2.76本轮结果同步与设计审核

三轮作者文档自审（非独立第三方）：以真实acceptance修正当前状态，明确双日确认换手/回撤/延迟取舍和两特征Ridge无可信增量；补全新四特征候选的价格预热视图、旧对照pins、合法资格/共同交集与正常方程；核对一个连续任务、待批准精确合同和模型/产品/场景价值分离。所有旧验收、版本行及§11.2保留；当前只读结果分析和文档编辑，未实施/训练/写库/激活。DESIGN-COMPLIANCE-001四项：全L2人口不缩为UI子集；NA/失败/效果不足不静默；旧模型/政策/QE行为不迁移；新合同明确pending，不增加显著性、全行业或资源门。文档审核无阻断不等于模型合同已获批。

#### v2.83当前结果与新历史设计审核

两轮作者审修（非独立第三方）：第一轮读回#5791正式结果及封闭模型/源metadata，纠正active“未批准/未回放”状态，并区分官方指数与20D股票聚合风险源；第二轮逐字保留原精确合同/旧结果与全部历史，核对新窗口日历、正常停发不可预先筛除及合法路径不足，补齐数值批准/独立性/实现尚未执行的边界。直接设计纠正风险lift为原0.05、保留原predict_proba数值路径，不制造新模型。三文档F2、旧合同/历史/scope检查通过；新P1/P2合同仍待批准，未读新窗口数值、未fit/predict、未操作数据库或服务。DESIGN-COMPLIANCE-001四项保持：完整人口/消费不简化，NA与区间不隐瞒，旧业务/模型不迁移，不新增未授权门禁或审批。

### 14.3 变更历史

2026-11-20 v3.30　新增 §1.45 并同步 §7。记录代表股收益传导结论、L2 上涨持续性研究候选、人工选包的大盘状态覆盖责任及异常量能风险假设。模型与场景的验收状态沿各自原始证据记录。

2026-11-18 v3.29：新增§1.44，接收qe_20261118_151311_d93b四账户及因子348完整归因，正式GET与5份SHA核验一致；保留原ID1262代表用途B，D暂不替换B。区分相对防守改善、上涨参与及回撤/费用代价，四臂仍负，不计HMM预测增益、模型失败或经济成果。同步当前摘要、目标、§6～§11/§13，结束等待共同池研究的旧后继；本批未提供足以新立项的事前依据，本轮收口。§1.1～§1.43、全部旧验收/版本/资产/消费者保持，不重复归因/账户、不训练/推理、新QE或操作其他模块、DB、数据集/profile、生产、依赖和服务。

2026-11-18 v3.28：原T/B及流动性代表股T_rep/B_rep两批完整564日账户已完成，正式任务GET与有效入仓一致；新增§1.43，区分实付费用、实际敞口、代表选择与局部反例，均无全期采用依据。同步当前摘要、目标、§6～§11/§13，移除当前待提交/待结果叙事，保留§1.1～§1.42及全部模型、资产、消费者、旧验收。因子共同池ID1262/相对强弱用途由其owner有界研究，HMM不复制、不代交QE、不强造新模型合同。外部规则不计HMM失败或经济成果，无fit/推断/新账户/DB/数据集/profile/依赖/服务动作。

2026-11-17 v3.27：完成用户授权的零fit方向取舍与必要设计连续包，复用E21及C六账户等既有终态，确认E21主要为避损变差、风险排序不等于账户价值；结束当前10日成员损失机械扩展，未强造新候选或模型详细合同。新增§1.42、全文同步§1.0/§7～§11/§13，将后续优先级回到L2轮动场景配置价值，明确复用其他窗口已交趋势基准、#7282消费者和既定两账户，不复制研究或越权提交；无结果可如实结束本轮，不新增盈利前置门。全部历史/模型/消费者/完成计数保持，无fit/推断/DB/数据集/profile/服务动作。

2026-11-14 v3.26：E21/C20已按用户完整批准交付#7258、预检PASS、12/12 fits/双process封存及一次零fit价值分析，主J=−0.5939238bp、复权同负，按原条件STOP；同步§1.41/§7及直接设计§11。来源、工程/历史成果保留，但不包装为可用经济模型，不追加fit/字段/QE/生产，NON_VINTAGE及重叠gross边界不变。v3.25批准与源码实施阶段由本版真实终态接续，不回写旧历史或制造新训练待办。

2026-11-14 v3.24：财务raw包已交付，HMM完成221,498条源核验及单字段/版本/证券语义复核；更新§1.41/§7，新增唯一E21/C20完整D1～D6提案，不再等待数据owner重导。只改盈利增长信息、原季度/10D/Ridge及12-fit上限待批准；NON_VINTAGE、歧义和局部NA明确保留，不冒称严格历史PIT/完整TRAIN或价值通过。旧§1.40/N/C/S/W/M/VIX及全部历史资产保留；无源码/fit/推理/收益读取/QE/DB/数据集/profile/服务动作，不需要重启。

2026-11-13 v3.23：用户批准后继连续任务，新信息P0以43项纯文件/时钟核验完成；现有release无财务公告事件，旧source-only投影截至2026-02-02且无原始盈利/捕获信息，研究输入NOT_READY。只在本蓝图§1.40/§7记录最小通用raw共享包需求和HMM回收职责，不新建重复分析/设计报告，不恢复旧N或伪造新模型合同；新fit/推理/标签读取/QE/DB/数据集/profile/服务动作0。

2026-11-13 v3.22：N按批准合同完整完成#7234源码交付、正式预检、6/6 fits、142×131双process模型预测及事前预算封存、原生/复权J与全诊断；主J−22.2849551bp停止。同步当时权威/§1.39/§7与直接设计§11.1，保留全部历史/旧资产。当时没有旧数据待修或新QE任务，不追加fit/容量/候选，不为记录重启。

2026-11-13 v3.21：#7232完整设计合入后，用户批准N D1～D6及连续实施研究；同步当时权威/§1.38/§7与精确五文件范围。当时源码实施中、正式fit=0，固定6-fit预算及原合同不变，不外推为生产/QE/cleanup授权。

2026-11-13 v3.20：完成零fit方向取舍和原W/S/C载体复用资格核对，明确旧20维浅树已做过；形成唯一N非线性配对设计，仅拟改变W函数类、复用固定树核与原目标/季度，最多6-fit提案当时尚未批准。同步当前权威/§1.38/§7，不重建标签、重推旧模型、追加fit或新QE，保留全部历史/成果/旧STOP；无数据/DB/profile/服务动作。

2026-11-12 v3.19：融资M研究按批准合同完整闭合，源码#7228合入；file-only预检、12/12 fits、双process 142×131模型预测封存及价值评价完成。132日J=−0.2023829bp，区间跨零、复权仍负；终态STOP_NO_INCREMENTAL_VALUE_REFERENCE，不追加同线候选或新QE。同步§1.37及§7，保留全部历史、旧消费者与原数据；无DB/profile/服务或cleanup动作。

2026-11-12 v3.18：用户批准融资信息D1～D6及连续实施/预检/上限12-fit研究。新增单一融资模块、CLI和直接测试，复用原20维/C目标/季度，不改旧模型或数据；两轮作者审修和38项直接回归通过，formal预检/fit/经济评价待执行。来源#7227已闭合；按机会成本后J筛选，不以合法性/资产/loss IC冒称价值，不自动交QE/生产。

2026-11-12 v3.17：完成新增信息P0及单一融资余额提案；随后数据owner通过BUG-2218/#7225交独立通用authority，无需successor。本窗依后续授权完成HMM显式source consumer及零fit来源/PIT预检，4,973键×8字段一致、453个历史观察解析；876日及130/131融资观察自然分布保留，不补造801117.SI。原candidate/内置authority/manifest/active不变。新模型D1～D6、完整21维/共同TRAIN构造及拟议12-fit仍未批准/执行，不恢复S/W目标变换、不运行QE/DB/数据集/profile/服务动作。用户后续要求按现有授权接续源码和两份文档交付；实际PR/CI/合入以GitHub记录为准，不扩大模型、训练、生产或清理范围。

2026-11-11 v3.16：完成W停止后的零fit经济口径及后继取舍，完整132日同成员/权重下原生/复权/同日开盘参考均未推翻W/S负排序，未复权/复权行业排序平均相关0.9943163。明确旧新买队列固定10日参考不等于真实成交净收益；不能用评价敏感性冒称已排除训练污染或证明复权重训无效。54,977项分析断言和633项第二算术路径核对通过。无足够新依据提出下一候选，不追加fit/QE或扩生产链；全部旧合同、预算、结果和历史保留，无数据准备请求或重启需求。

2026-11-11 v3.15：W按批准完整完成源码/正式预检/6-fit、双process模型及18,602条预测、完整132日效果和固定队列分析，1,380项零fit复核通过。全L2 W IC−0.0746599、对负C差−0.1428570，按原D5停止；固定队列对S改善不覆盖对负C不足。结束当前20D/Ridge目标变换路线，全部历史/旧资产保留，不追加fit/候选或QE，不以目标错位当已证实修复，不证明所有HMM无效。执行HEAD19af33c9；无DB/数据集/profile/生产或服务动作。

2026-11-11 v3.14：用户批准唯一W精确D1～D6及6-fit；仅HMM追加独立日内残差拟合/推断/评价与专属CLI/测试，旧S/schema原样保留。两轮作者审修及最小相关验证完成，当前正式0/6，待clean源码交付后继续原TRAIN预检和固定研究。保留11/10归因/提案及全部历史，不追加控制fit、新QE、生产/数据集/profile或服务操作。

2026-11-10 v3.13：完成原S冻结载体零fit失败归因、2,340项算术复核；明确TRAIN拟合内IC和日内解释度、日期间损失贡献及未证明机制漂移/价格口径根因。提出唯一日内损失W精确设计，6-fit/实施待批准；原S STOP及10/10、C/VIX全部历史保持。当前任务收敛P0已完成→有条件的W完整包→按效果交接或结束当前20D/Ridge目标变换，不恢复旧中心化路线、不新增QE/数据库/数据集/profile/服务动作。

2026-11-09 v3.12：完成已批准S固定成员收益研究，三季度file-only预检、10/10 fit、双process模型/142×131预测和评价全部闭合。L2主差−0.1023320、固定新买队列差−0.0929411，误差/高低组未改善，按原D5停止精确候选。同步完整结果、预算、当前优先级、Index/Matrix状态，保留所有历史及原模型/数据身份；不追加fit、第二候选或QE，不宣称经济采用。源码#7170、BUG-2206/#7181及关闭同步#7182已交付，无研究重启或生产动作。

2026-11-09 v3.10：按用户要求完成后继P0历史去重、Q4 TRAIN载体89,871行/716日代数/共同mask和C训练身份分析；新增唯一20维季度有符号成员收益S=U−C详细设计。明确已有4维官方行业有符号模型，不宣传首次探索；Q2/Q3同release C控制需单独训练、Q4精确复用，推荐新10-fit预算待批准。更新当前摘要/三包优先级/Index/实施与验证状态，旧VIX STOP、成员C结果和全部历史/原预算保持。此次仅文档，fit/推断/QE/数据库/数据集/服务动作均0；设计通过不宣称经济价值。

2026-11-09 v3.09：#7163批准设计、#7165源码/CI及唯一零fit持仓参考完成；19共同episode/57事件、8,468项独立算术路径核验，10bp R−B为−0.0408657个百分点/事件、R−X仅+0.0002019，零成本亦无正R−B。以STOP_NO_INCREMENTAL_CASE结束精确组合，不追加fit/推断/调参/QE任务，不宣称账户净收益、严格as-known或生产采用。更新当前摘要/计划/Index/验证状态，全部旧历史及批准数值合同保留；两轮结果与一致性审修、F2及文档CI后交付，不为记录重启。

2026-11-09 v3.08：用户要求继续后，收敛一份L2已有持仓/VIX辅助五日参考设计，经两轮作者审修及精确问题确认，用户批准D1～D6完整推荐合同。明确减仓、恢复、同金额X、成本及价差参考不等于真实账户；源码及正式参考尚待完成。原P0/P1与#7162标为完成、P2条件式后置；全部旧历史、原模型/消费合同/资产不改，不新增训练/推断、大盘模型、QE接线、生产或服务动作。

2026-11-09 v3.07：同步成员C六账户及原生分析终态，不晋升或追加当前组合fit；完成VIX真实新买／成交／旧持仓零fit诊断，区分跳空、机会成本、成本方向、理论发布时间和实际可执行性。当前仅保留L2持仓短期context的待设计问题，不自动开启新模型、QE实验或仓位规则；首个合法实时验证仍有条件后置。两轮作者审修、原合同／全部历史保留核对及F2／diff验收；本次三份HMM文档，无业务源码、生产、数据集或服务动作。

2026-11-07 v3.06：按阶段复盘收敛为既定成员C经济对照、首个合法实时验证和一次采用/修订/停止取舍，目标仍为L2轮动与风险的真实场景价值。同步已完成零fit错误归因及QE桥接/在线知识时间的精确边界，纠正Index/Implementation Plan遗留“诊断待完成/仅设计”和旧“QE后置”的当前化表述。保留全部历史实验、旧验收行、模型/消费精确合同及原资产，不增加fit、候选、效果阈值或审批；本次只有蓝图文档变更，无源码、生产、数据集/profile或服务动作。

2026-11-06 v3.04：同一连续包补齐142日C交付、真实固定新买队列、两决策点只读DB/文件核验及零fit机制诊断。完成审计BUG-2177由HMM按原条件复验PASS，官方观察时效仍未闭合；不把股票集合一致改称当前来源新鲜度。旧AF条件增量三seed并非全部正，研究证据与QE净价值分开；优先既定六账户结果、在线输入及有证据后的单一取舍，不追加fit。更新旧调度挂接陈述，保留全部历史/精确合同/原产物，本轮无源码、数据库、数据集/profile或服务修改。

2026-10-18 v2.89：回填连续风险预算v18正式INSUFFICIENT_REFERENCE_PATH与指定旧快照日度新job/用户重启/BUG-1955闭环；历史pending注明日期不删除。当前任务收敛为一个持有期收益参照合同，原模型/20D/五臂公式和旧结果不变；不等待九月数据、不新增训练或记录平台。新D1～D6仅提案，未执行或宣称经济增益。三轮作者设计审修（非独立第三方）补齐起止因果时点、自然NA/算术错分离、历史版本声明和当前/历史状态；三文档F2、scope、ownership及保留历史检查通过，不推导源码或研究验收。

2026-10-18 v2.92：日期文件推断#6291已合入d13ef6a；当前P0按§1.20扩展已有风险产品链支持显式新日期run，原424日研究保留；未评价outcome/effect与训练身份分离。源码/fixture/CI与DEV/生产migration、写入、runtime和无mockUI分别记录，不默认交易、不新增模型/调度器/环境变量、历史不重跑。

2026-10-18 v2.91：同步#6289合入e42d8152，用户启动下一连续业务包；当前只实施冻结独立L2风险的无标签指定日期可选文件消费，模型/20D/阈值不变，训练身份与新release输入分离，兼容月份不迁移源码；P1沿既有结果解释风险/换手，P2同包收尾及条件式新数据预检。未将文件入口冒充实时DB/API/UI、默认采用或净价值；全部历史保留。

2026-10-18 v2.90：用户批准holding-reference D1～D6后，同包完成HMM源码/直接测试/两轮作者审修/55项小矩阵及一次双fresh-process零fit零新推断重评分，103/103日完整。C对X_C有gross参考点估计改善，但较R回撤更大、换手更低；不推导独立稳健、净收益或默认采用。§1.18/任务表/直接设计统一为已执行结果，旧70/103及全部历史不改写；源码PR #6289、合入、运行生效、采用仍分离，不执行数据/DB/profile/服务动作。

本次v2.86两轮作者审核（非独立第三方）：第一轮核对两份正式acceptance/官方receipt和真实日度job/runtime/文件SHA，纠正active“未运行/未合入”及来源模式混写，补足可定位证据引用；第二轮核对四文档状态、owner边界与终态，明确原423日风险不足和新103日参考改善不同，不将单次job记为自动触发/场景通过。12行P1/P2 D1～D6、11行历史verified、32行旧版本表、§11.2及日度PIT/quote核心逐字保持；四文档F2与diff通过。DESIGN-COMPLIANCE-001：全分母/成本不简化，NA/负效果/阻断不静默，模型与其他业务不迁移，不新增门禁或把合同批准当完成豁免。未重新训练/推断/读原始outcome/写库/控制服务。

2026-10-15 v2.86：只读复核#5804/P1与BUG-1827后的#5831/P2正式结果，纠正active仍写“未运行”的旧状态；轮动新历史IC均负/区间跨零、完整路径不足，风险103/103日同敞口MDD改善但收益少/换手多。同步BUG-1895已合入/重启生效/close-sync及真实日度T→T+1/job/登记；共享callback与目标no-overlay兼容明确交对应owner。保留历史/原精确合同，不重复fit、特征、标签、回放或DB写入，不修改模型、其他模块、数据集或用户进程。

2026-10-15 v2.87：同一连续任务实施HMM独立日度订阅及直接查询既有完成记录的reconcile，修正新通知平台前置和Selection源码旧状态；真实挂接/用户重启后消费未完成。接续风险工作收敛为收益/回撤/换手代价和适用场景的完整设计，不重跑已完成结果、不扩模型方向。保留历史和原精确合同，本次无实际DB/数据/训练/服务动作，源码runtime按backend-main报告。

v2.87作者源码三轮审修及文档交叉核对见日度设计v2.5末节；最终定向25项、既有相关小矩阵143项通过/1项未执行，两个环境fresh-process导入无DB/网络连接。原12行P1/P2合同、11行历史verified、32行历史版本均保留。测试、文档和源码可交付不替代实际订阅启用、调度owner挂接、用户重启后真实目标消费，亦不改变P1/P2经济结论。

2026-10-16 v2.88：同步P0订阅/原job与Selection no-overlay真实完成，公共调度接线仍归owner；P1保留风险优先研究取舍、不重跑旧结果；P2一个交互项已完成同v18面板4/4fits，微小IC增量未确认且参考收益/回撤略差，不支持采用。两轮结果文档自审核对§1.17、任务表与直接设计§12，补齐模型身份并保留全部旧历史；无新tail、QE实验、数据库/数据集写入或进程控制，不默认新方向或生产替换。

2026-10-13 v2.85：明确QE冻结文件与数据库收盘日度双入口；模型训练身份保持，推理输入更新不需月度人工迁移或重启。取消一分钟APScheduler作为业务要求，复用已有数据就绪/调度能力，禁止附带旧训练tick；修正MAX(date)+旧文件混用及F-006单元测试外推自动派发的口径。只读policy已enabled、jobs为空，首个资产/数据库日度链待验；旧模型结果、历史验收和所有旧版本记录保留，本次零fit/零DB写入/零服务控制。

2026-10-09 v2.84：#5799文档合入，用户批准新P1/P2全部D1～D6；紧凑核对三当前候选原封闭/选择边界，限定新窗口未用于当前候选选择，不宣称全项目untouched。修复完成清单遗留的#5791待启动表述。源码与新数值结果尚未完成；不重训、切生产、写库或清理其他工作树。

2026-10-09 v2.83：只读重算#5791正式零fit参考价值结果身份，同步16/16路径、return相对无排序gross +1.293014pp/MDD较小2.373108pp及20个全期paired区间跨零，纠正active“未批准/未回放”描述，保留当时v2.82及全部旧历史。当前连续任务改为P0真实结果同步→P1冻结轮动新历史验证→P2原风险价值验证；新精确D1～D6待批准、独立性未核实、tail数值未读，未新增模型或生产采用。P1官方行业指数与P2股票聚合源分开，明确自然停发不冒充模型失败；不为结果记录重启或整理历史证据。

2026-10-09 v2.82：用户批准L2-ROTATION-VALUE-D1～D6，收敛同一业务包的四臂/10cohort/四成本零fit参考回放；离线CLI及34项直接测试完成，原正式有界评价reader只读预检PASS。纠正训练输入只带训练标签的视图误解，不改原模型/源pins/窗口/效果门。源码PR、正式双process回放和经济结论分别报告，当前未合入、未回放；runtime=none、不重启、不新增环境变量/数据库/平台，所有旧历史保留。

2026-10-09 v2.81：同步rank30,392行生产真实API/无mock UI、同进程文件登记、BUG-1807 close-sync #5754及源树清理；同步#5781唯一return正式2/2 fits与原两对照完整222日价值比较，IC=0.0247737、spread=+0.00038245但经济增量未证明。P0/P1包已结束，下一步收敛一个零fit匹配价值回放方向，精确消费合同待用户批准；不自动第三模型、不替换生产。所有原精确合同/终态/历史行不回写，本次零新增fit/DB/tail/进程动作，不新增平台或历史归档。

2026-10-08 v2.80：同步四特征DEV真实API/UI、获具体授权的aistock:5432迁移/原30,392行写入及独立fresh-process全payload回读；旧run/默认未改，生产API/UI仍待用户加载源码。P0交付与P1唯一收益幅度目标对齐合为一个业务包，L2-RETURN-TARGET-D1～D6已获用户确认、源码实施中，正式新fits=0。原合同、结果和全部历史保留，无tail/QE/进程控制，不以记录触发重启。

2026-10-08 v2.79：同步#5730/#5752源码合入、正式preflight和四特征2/2 fits终态；IC=0.0289565达到原研究门槛，但两对照增量区间跨零、真实spread为负。零新增fit封闭归因和30,392行正式导入转换通过；仍无DEV/production写入、真实API/UI或forward确认。保留全部旧版本/验收与原D1～D6，不把诊断设为新门禁、不自动第二候选、不为记录重启；BUG-1807 source cleanup已完成、runtime close-sync独立pending。

2026-10-08 v2.78：已批准唯一四特征L2候选完成HMM-owned源码/CLI、精确产品分支和直接测试；三轮作者审修、本地slice 80 passed/1 skipped、旧对照只读identity核验及frontend静态检查通过。正式fit=0、DEV/production及真实API/UI未执行；PR/CI与runtime加载分别待完成，不改变模型、阈值或旧历史。不新增证据平台、不为记录重启。

2026-10-08 v2.77：用户明确批准唯一L2互补信息候选D1～D6，同步目标摘要、任务顺序、Index/Matrix及直接设计批准状态。v2.76待批准记录保留当时事实；特征/目标/窗口/权重/alpha/人口/对照/效果量级与预算未变，源码/fit未执行，不从设计批准推导提交合入、生产或服务动作。

2026-10-08 v2.76：只读正式acceptance同步双日确认及两特征资金流Ridge终态，收敛为一个L2互补信息连续任务；新精确合同待批准，未训练/写库/激活。旧版本行、§11.2及11行历史verified保留，不另建历史证据档案。

本表逐字保留各旧版本当时的判断，不是当前待办；v2.59取代旧行中“L1主线/L2后置/四component共同目标”等未来执行排序。已完成实验的数值、历史验收与对应合同不被新方向回写；更早记录仍在原decision log/详细设计和Git历史，不另做证据归档。

| 版本 | 日期 | 变更内容 |
|---|---|---|
| v2.75 | 2026-10-07 | 双日确认精确合同已批准，设计#5646合入；实现分支薄源码、三轮审修、51项直接测试及真实五源预检完成。最终CI/合入独立核对，正式新比较未运行，原模型/旧终态/历史不变 |
| v2.74 | 2026-10-07 | 记录解耦源码合入、运行善后独立；主线收敛为唯一低换手风险消费设计，双日确认精确合同待批准，原模型/产品/全部历史终态不变。不重跑旧回放，不补NA，不预定净收益成功 |
| v2.73 | 2026-10-06 | 用户批准四类记录耦合修复；统一结果/记录/部署责任及当前状态，保留历史成果，禁止仅为记录绑定环境变量、重启、阻断研究或建立历史证据工程；精确离线分类与真实运行源码加载分离 |
| v2.72 | 2026-10-06 | #5547合入并完成双process零fit风险价值回放：411/423日paired、12日原合法NA、7块；完整路径不足且净增益未评估，原模型/产品不升级。#5541历史日期源码合入，BUG-1741/#5545仍待用户重启/真实历史日验证；无新生产、tail或cleanup动作 |
| v2.71 | 2026-10-06 | #5449及risk_L2 DEV/生产55,544行、用户重启后的真实API/UI与receipt已验证，源任务清理完成；后续两包为单独批准的零fit风险价值回放及既有轮动研究产品，不重复风险源码/写入/训练，不推导净增益或新生产权限 |
| v2.70 | 2026-10-05 | #5444/#5447最终CI通过并合入；完整风险产品源码及直接测试已实施/三轮作者审修，55,544行零fit/file-only验证；源PR与真实DB/API/browser/runtime独立待验收，不改模型/标签或历史，不增训练/平台 |
| v2.69 | 2026-10-05 | 用户确认批准风险产品D1～D6、#5444/#5447合入及后续完整源码；原模型/结果不变，零新增fit，数据库/激活/cleanup/服务控制未授权 |
| v2.68 | 2026-10-05 | R1零fit不足、独立risk2fit development合格真实终态，#5444待合入；下一包为冻结风险研究产品，精确设计待批准；QE后置，原批次保留历史，不重训/新候选/生产动作 |
| v2.67 | 2026-10-04 | 用户独立批准L2-R1/L2-RISK D1～D6；仅同步批准状态与设计先合入后实施的执行边界，保持精确数值/旧模型/结果不变；新源码和0/2-fit实验未执行，QE后置 |
| v2.66 | 2026-10-04 | 同步已完成L2零fit效果终态及同标签基线；QE验证按用户指令后置；近期两个完整模型包为唯一neutral-center零fit提案与独立L2绝对回撤风险2-fit提案，全部精确数值待批准；不修改原模型/结果/数据或生产，不重算历史 |
| v2.65 | 2026-10-03 | 主线收敛为L2可消费信号及收益/风险价值，而非反复结构合格；保留全部历史，补充L2基线IC/区间/API、旧QE归因局限和新HMM准备失败，修复“尚未实施”旧状态；后续两个完整业务包及48小时有界规划，长任务未启动；不改精确模型合同、不读tail、不执行生产动作 |
| v2.64 | 2026-10-03 | 用户明确批准PR #5326效果评估D1～D6；仅同步合同批准状态，不实施、不回放、不合入本PR、不清理；修复#5325测试隔离并保留最终HEAD CI/合入的独立状态 |
| v2.63 | 2026-10-03 | 同步A/B精确批准与L2全131零fit研究读回127/131，原5184-fit/121-of-131终态保留；P1收敛为校准后2025-05-06..2026-03-31预测效果及现有产品消费的一个完整任务；新增评价/score合同仍待批准，不训练、不读tail、不替换既有产品或QE资产 |
| v2.62 | 2026-10-03 | 再次固定未来全部HMM研究以L2为目标；同步最终v17 formal 5184-fit/121-of-131 D6及未接受终态；明确正常停牌、持续行情、右截尾、小行业与真实故障/证据不足/预测效果分别处理；优先复用结果闭合L2精确合同，不回写历史、不保证模型通过、不启动新L1或数据准备工程 |
| v2.61 | 2026-09-22 | D1～D6进入P1实施授权；回填L2零fit计算、正式reader、双process CLI、独立持久化/API/UI源码及测试状态；真实统一release preflight在`688005.SH/2026-01-16`冻结权威缺口fail closed，正式回放/产品/生产仍pending |
| v2.60 | 2026-09-22 | 链接完整L2 P0详细设计并同步设计进度；零fit候选、数据/评价/产品/consumer范围形成明确提案，新增D1～D6仍待批准；P1/P2未实施，全部旧成果与版本历史保留 |
| v2.59 | 2026-09-22 | 用户批准未来板块模型统一L2；保留全部历史版本/数值/验收及运行兼容；完整合格L2计算和全量消费，默认前10+后10/自定义总数≤30；共享行业码/PIT/逐日quote资格，L1仅历史参考/context；任务收敛P0合同、P1 L2轮动、P2场景验证与L2风险，QE实验由QE窗口执行；L2精确合同和实施保持pending |
| v2.58 | 2026-09-15 | 全文更新为历史回放优先的A独立预测/B场景辅助有限并行；保留v1.6和旧QE不同基线、显式可选不自动替换；任务收敛为共同设计加两个完整包，实时/L2/通用平台后置；新增B验收范围保持pending，精确合同未提前批准 |
| v2.57 | 2026-09-15 | 回填G2-B正式双fresh-process 12/12 fits、19,220行生产OOF、独立API/UI及重启后runtime终态；明确precision lift不足使risk capability保持NOT_AVAILABLE；下一主线收敛为现有OOF瓶颈分析与真正T+1数据release，不自动调阈值、重训或开启L2 |
| v2.56 | 2026-09-14 | 记录 G2B-RL1-D1～D6 已获用户批准并达到 implementation-ready；批准不自动扩展到12 fits、tail或生产/runtime动作 |
| v2.55 | 2026-09-14 | 回填G2-C在`aistock_dev`双日期31-row write/readback和同请求幂等重放；明确真正T+1由数据release决定；下一完整能力固定为单一`risk_L1` F2合同，L2与通用平台后置 |
| v2.54 | 2026-09-14 | 记录G2-C D1～D6获用户批准；现有单日期CLI已满足原子执行合同，不新增runner；下一步只在独立授权后执行DEV write/readback并处理真正T+1数据release边界 |
| v2.53 | 2026-09-14 | 回填22个连续canonical交易日与同日复跑结论；确认现有CLI已经是单日期原子动作，无真实缺口时不新增runner；显式区分“月度candidate已覆盖日期可逐日补齐”与“真正T+1日更” |
| v2.52 | 2026-09-14 | 回填v1.6生产OOF reclosure、真实单日写入、API/UI与重启后runtime终态；当前主线转为连续日工程验证和G2-C受控日更新精确设计，不读取tail、不重训、不建设通用scheduler |
| v2.51 | 2026-09-11 | 回填v1.6固定源码双fresh-process零fit development正式终态：mean Rank IC 0.0395809达到MBE、复现与coverage通过、tail未读；当前唯一主线转为复用既有repository/API/UI的OOF与单日产品闭环，不改变生产identity或runtime |
| v2.50 | 2026-09-10 | 回填v1.5正式24/24终态并冻结唯一v1.6：同v1.4数据/日期/outcome/MBE，以`moneyflow_intensity_delta_5d`确定性横截面排序替代训练模型；记录同日期零fit诊断但不冒充正式验收，不新增模型搜索、平台、tail或生产动作 |
| v2.49 | 2026-09-09 | 同意单一rank-target研究方向，收敛为候选验证→真实单日预测→使用验证后单项扩展；保留v1.4终态/MBE/tail/五轴语义，纠正“必须先证实根因”与模型类淘汰暗示；精确合同待批准，不新增平台或历史物化任务 |
| v2.48 | 2026-09-09 | 回填G2-A v1.4固定merge双fresh-process 24/24终态：复现与结构/coverage通过，10D development mean Rank IC 0.019775低于MBE 0.02，tail-access关闭且零DB/model/runtime动作；当前主线返回用户裁决，不自动开v1.5或切换生产模型 |
| v2.47 | 2026-09-09 | 同步G2-A v1.4 D1～D6已批准、PR #4452源码已合入、正式0/24 fits；当前唯一任务收敛为固定merge上的双fresh-process实验，删除当前态中“待批准/未实施”和39-fit/battery漂移，不改变任何模型合同 |
| v2.46 | 2026-09-08 | 回填v1.3 39/39 fits、development效果低于MBE、tail未读及生产19,220行真实OOF/API/UI运行状态；提出唯一v1.4 moneyflow变化率候选，固定24-fit上限与失败停止边界，全部精确合同保持待用户批准 |
| v2.45 | 2026-09-07 | 全文对齐真实L1预测优先；当前架构替换历史评估图；训练与无标签单日推理解耦并纳入同一G2-A；明确surface由真实产品验证、源码缺口未修；压缩历史细节但保留17项及11项历史验收；模型v1.3、39fits、阈值与授权边界不变 |
| v2.44 | 2026-09-07 | 记录PR #4375源码合入，v1.3正式0/39fits、tail与产品均未执行；此前版本详见Git历史 |

**文件路径**：`docs/architecture/hmm_evolution_and_risk_management_system_design_20260716.md`
