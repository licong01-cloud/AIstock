# Phase 2 选择控制与历史 PIT 工程验收索引（F2）

## 背景

本索引引用已批准设计 `X:/AIstock_temp/LOCALSIM/feasibility-ui-blacklist-hmm-rescore-20261217.md` §5 Phase 2 与 A02–A06，任务书 `TASK__LOCALSIM__PHASE2_UI_BLACKLIST_ST_AND_HMM_PIT.md`，Hub 节点 `ENG_UI_BLACKLIST_AND_HMM_PHASE2`。Phase 1 基准 PR #7656，开发基线对齐 `5a8b134ca`。2026-12-23 23:44 的任务书补充授权及节点 rev7 已登记 forward、名单转换、执行运行时、共享 kernel 与三份前端测试精确文件。

## 范围

- 荐股与 LocalSIM 冻结个股禁买配置、已有持仓 ST 强退及双端 UI。
- LocalSIM 历史 FILE/DB 的 HMM 多版本资产精确引用及逐日 PIT 准入，共享 Selection 与 TWAP。
- 旧版本读取、证据回执、失败状态、历史前态和精确重试。

## 非目标

生产 DDL、服务重启、GPU 重训、运行时动态生成 HMM 或扫描 latest 均不在本次授权。历史数据是否能通过逐日准入取决于原始登记资产和观测证据。正式经济验收与实际服务加载依赖对应运行回执。

## 架构

版本化配置 JSON 进入 Selection 原始评分与候选证据。对于单包，禁买生效时通过同一风险、交易资格链保留有限替补池，按原始排名顺序使用可买候选；多包聚合沿用已授权的成员和融合域。LocalSIM 从冻结 release 和账户前态生成目标、买单 guard 与 TWAP 计划，实际成交与余量由原生账本和经济回执确认。荐股从绑定配置冻结每日名单控制，发布与结算用同一证据，呈现参考退出建议。历史 HMM 适配以精确版本取得 FILE 或 DB 模型和系数，验证 C/D/T，经共享 kernel 消费。

## 接口与数据契约

- `manual_buy_blacklist` 的证券 ID 为规范化的带交易所代码，起日包含、止日排除、原因必填。精确目录校验、同一记录去重、冲突区间拒绝。已有持仓自然减少不受禁买约束，原候选排名保持。候选替补遵循已有组合预算和准入，无法补足时保留空缺。既有日订单在交易日终止，跨生效日的未终态 BUY 拦截记录实际拦截日期与原因，历史原成交和原订单保持实证。
- `st_force_exit` 独立于附加 ST 禁买，缺字段保持旧行为。目标 0 仅由明确的 PIT ST 事件及资格交叉验证触发。T+1、停复牌、交易限制与实际成交余量沿用原执行链。经济提交后根据已提交订单哈希和代际读回强退状态；读端可从原经济回执重建辅助显示。荐股的强退建议及参考结算明示为参考。
- `frozen_versions` 冻结 source、snapshot、asset、模型与系数 SHA256、适用区间。FILE 注册表与文件字节钉在文件绑定，DB 注册窗口与快照时间钉在源计划。C 为观察截止，D 为决策日，T 为目标交易日。训练与观察均须 <= C，模型/参数须在 D 决策前可用，有效日及系数键 <= T。仅当成员适用日与可见日期均被证明时允许成员适用日超过 C。缺日、缺字段、晚训练或哈希不符必须报告 UNAVAILABLE。即使无候选，仍须核验冻结版本的逐日证据。
- 规则后继沿用已有 CAS 和 JSON 储位。遗漏 Phase 2 字段按所请求的精确前任版本继承，显式空名单/false 清除，旧版字节和哈希保持兼容。角色锁继续由账户合同控制。

## Design Acceptance Index

- F-002 对应 A02，独立 ST 强退、明确 PIT 证据、未成交及实际成交。
- F-003 对应 A03，HMM 开关、冻结多版本、原始分数保持及精确输入。
- F-004 对应 A04，逐日 C/D/T、早期训练窗、缺日及 FILE/DB 路由。
- F-005 对应 A05，旧版读取、版本与哈希、重试及运行身份。
- F-006 对应 A06，证券代码、日期与原因、新建/加仓禁买、自然卖出、在途买单及双端名单。

## 实施方案

复用 `SelectionRuntimeProfile` 与版本化配置的 authority。Selection 保留完整原始排序及禁买原因，目标引擎在同一策略预算中替补禁买新开仓，后续数量与订单 guard 再校验。跨日回收仅终态化未完成旧代际，记录后继冻结规则身份与实际阻断日期。ST 确认事件通过 `forced_exit_targets()` 进入原生 rebalance，独立保存未发意图量与累计成交。荐股保存冻结控制及摘要 SHA，结算拒绝与原发布日/持仓范围不一致的记录。HMM 精确资产读入、共享准备 receipt 和 kernel 使用同一 PIT 实证验证，FILE 与 DB 各自引用冻结版本。

## 验证方案

先红后绿新增回归包含真实 kernel 时钟、日期和非法证券、独立 ST、目标与在途状态、实际经济回执校验、真实小型冻结文件/DB 登记 fixture 路由、原始评分与旧版本。已有 `simulation_core_l2` 覆盖整个 `backend/tests/simulation_runtime` 和 `backend/tests/simulation_execution`，advisory_modeling_backend 覆盖 forward 测试。双端新增断言接入已有的正式 Playwright spec 与 CI 路由。相关后端矩阵实测 340 passed, 1 skipped（既有 DEV 专用用例），另有 131 passed 补充矩阵及 9 passed 原生跨日/旧版本回归，矩阵之间存在重叠。源计划现有 30 项非 DEV 回归通过；其中旧测试注入 authority 增加计划模式参数及实际路由断言，保留其余原回执。此前主线的两条 watchlist 断言针对旧策略行为，已显式使用冻结旧策略进行兼容验收，保持新信号策略的现行定义。双端 Playwright 2 passed，前端 tsc 与 build 退出码 0（既有 lint/CSS 警告）。ruff 和 nox l0 均为本地门禁。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-002 | selection_center/risk_policy.py, simulation_runtime/localsim_position_controls.py, lifecycle.py, scheduler.py, localsim_economic_query.py, advisory_program.py, advisory_signal_policy.py | backend/tests/simulation_runtime/test_selection_controls_phase2.py; backend/tests/advisory_model_first/test_forward_publication.py; backend/tests/simulation_execution/test_localsim_runtime.py | PASS | 无 |
| F-003 | selection_center/hmm_runtime.py, hmm_overlay_contract.py, strategy_package/selection_signal_preparation.py, simulation_runtime/localsim_selection_signal.py, simulation_data/frozen_file_adapters.py | backend/tests/simulation_runtime/test_selection_controls_phase2.py; backend/tests/selection_center/test_hmm_runtime.py | PASS | 无 |
| F-004 | simulation_runtime/localsim_input_source_plan.py, localsim_replay_runtime.py, advisory_historical_range/selection_signal_kernel.py, selection_center/hmm_overlay_contract.py | backend/tests/simulation_runtime/test_selection_controls_phase2.py; backend/tests/advisory_historical_range/test_selection_signal_kernel.py; backend/tests/simulation_data/test_frozen_file_adapters.py | PASS | 无 |
| F-005 | selection_center/runtime_profile.py, simulation_runtime/localsim_runtime_profile.py, localsim_runtime_profile_service.py, localsim_native_context.py, advisory_program.py | backend/tests/simulation_runtime/test_localsim_runtime_profile.py; backend/tests/simulation_runtime/test_localsim_native_context.py; backend/tests/simulation_runtime/test_localsim_shared_selection_signal.py; backend/tests/watchlist/test_advisory_program.py | PASS | 无 |
| F-006 | selection_center/runtime_profile.py, strategy_package/selection_computation.py, runtime.py, advisory_program.py, advisory_forward/service.py, advisory_list_transition.py, simulation_runtime/localsim_position_controls.py, simulation_execution/localsim/runtime.py, 双端配置 UI | backend/tests/simulation_runtime/test_selection_controls_phase2.py; backend/tests/advisory_model_first/test_forward_publication.py; backend/tests/simulation_execution/test_localsim_runtime.py; frontend/tests/paper-v2/paper-v2-advisory-ui.spec.ts; frontend/tests/paper-v2/localsim-unified-control-plane.spec.ts | PASS | 无 |

## 发布与回滚

源码交付需精确 HEAD L0、GitHub CI、独立 Gemini Pro 终审 PASS 后合入。用户管理运行加载。旧绑定继续使用原冻结身份，后继切换与回滚按现有版本规则。配置版本与原有历史账本均保留。

CI 51380734043 的前端与其余后端会话通过，simulation_core_l2 唯一失败为旧 HMM 时钟委托测试 `test_hmm_preserves_native_decision_label_and_cannot_generate`。修复委托入口的参数兼容后，完整 `test_localsim_selection_inference.py` 与 Phase 2 回归共 84 passed。以修复 HEAD 的新 CI 为最终证据。

## 风险与失败模式

- 当前冻结会员区间只有资格信息，缺少可证明持仓 ST 事件原因及可见日期的 FILE 路径会明确返回 `FROZEN_DATASET_ST_FORCE_EXIT_UNAVAILABLE`。DB 明确 ST 事件按实际 PIT 租约消费。
- HMM 新路径的旧训练快照、无逐日可用性时钟的已登记资产、缺日、错误 SHA 均不能通过日级准入。配置页面展示冻结引用和逐日准入待验证状态。实际生产数据的可准入日期由指定历史任务的逐日回执判定。
- 真实经济状态由已提交订单、成交、费用和持仓账本决定。荐股退出建议及参考结算没有 broker 成交证据。

## 生产门禁

DESIGN-COMPLIANCE-001 的源码验收逐项具备正常入口及真实契约回归。禁买、强退、日级准入与原版兼容均有明确失败状态和证据。采用现有账户身份、版本 CAS 和资金/交易权规则。无需生产 DDL。PR、CI、独立审核、合入和运行加载由各自精确回执确认。
