# 荐股与 LocalSIM 选择配置 · Phase 1 · F2

## 背景

双端已有版本化配置和共享选股核。任务书将运行期 SW2、附加 ST 禁买与 HMM 准入状态纳入计划配置。

## 范围

新增配置和后继版本，实际绑定与规则读回，按来源说明 HMM 阻断，角色策略只读。

## 非目标

手工个股名单、持仓强退、HMM 启用和历史文件适配、模型训练或运行进程变更属于其他任务。

## 架构

服务端以 SelectionRuntimeProfile 解释选股值。新增字段保存于现有绑定或规则 JSON。共用控件获取现行值与来源准入。

## API/DB/UI/MCP 契约

已有目录和切流读端声明配置能力版本。新前端连接旧后端时保留原创建和绑定操作，能力版本已声明时必须通过新读端取得真实配置与准入状态。选择配置读端返回真实版本、准入状态与原因代码。新版本继续使用原有绑定与 release API，行业列表显式收敛为 SW2。ST 附加层使用 st_pit 与 block_buy，账户权重单独保存。HMM 新增启用需要后续逐日权威。旧版读回保持冻结身份。

## Design Acceptance Index

- F-001（A01）行业模式、规范 SW2、双列表清空与旧别名。
- F-002（A02）附加 ST 禁买与 canonical PIT、账户权重独立。
- F-003（A03）HMM 真值与来源准入、手动 review、角色锁。
- F-005（A05）后继版本生效、并发校验及旧配置与回执身份。

## 实施方案

荐股创建原子保存初始绑定，应用时比较已读版本，手动 review 继承绑定。LocalSIM 在规则保存与账户后继 release 分别显示回执。新规则使用买入费率、卖出费率和最低费用的引擎契约，保留已存在的原生费用值。旧费用字段显式提示并由操作方选择新版本配置。两个页面共用目录与筛选控件。

## 验证方案

后端新增契约回归由 GitHub CI 的 simulation_core_l2 收集，覆盖两个 API 控制面和旧绑定兼容。两个新增浏览器场景分别由现有 Advisory mocked UI 和 LocalSIM control-plane UI 计划执行，API 请求由测试拦截。前端 tsc 与隔离 Next.js build 校验类型和构建。PR CI 和独立 Gemini Pro 复审绑定同一提交。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | runtime_profile.py, PaperIndustryBlacklistSelector.tsx | pytest backend/tests/simulation_runtime/test_selection_controls_phase1.py, playwright test tests/paper-v2/paper-v2-advisory-ui.spec.ts | PASS | 无 |
| F-002 | localsim_native_context.py, advisory_program.py | pytest backend/tests/simulation_runtime/test_selection_controls_phase1.py, playwright test tests/paper-v2/localsim-unified-control-plane.spec.ts | PASS | 无 |
| F-003 | localsim_product_authority.py, AdvisoryManagement.tsx | pytest backend/tests/simulation_runtime/test_selection_controls_phase1.py, playwright 的双端 Phase 1 保存回归 | PASS | 无 |
| F-005 | advisory_program.py, localsim_runtime_profile.py | pytest backend/tests/simulation_runtime/test_selection_controls_phase1.py backend/tests/simulation_runtime/test_localsim_runtime_profile.py | PASS | 无 |

## 发布与回滚

发布后继绑定和账户 release 时固定未来交易日。回滚通过新后继恢复旧配置。历史读取使用原版本、日期及凭证。荐股旧绑定的运行配置原样保留，原记录按现有绑定协议关闭生效区间。读回与新绑定准入只解析受管字段，按共享选股服务的包级浅合并规则解析实际值。

## 风险

区别显式空名单和原字段缺失。模型登记、历史证据与客户端发布分别验证。失败原因显式返回。

## 生产门禁

零 DDL。CI 与独立审核通过后合入。生产加载与运行验收由用户另行触发。
