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

直接 pytest 校验共享选择契约、两个控制面和旧配置兼容。Phase 1 专项验收文件归档于 X:/AIstock_temp/LOCALSIM/ 下的 test_selection_controls_phase1.py，SHA-256 为 c86c163d92dd94a5b13e0ee30bb3af775cdcbe1febde1ea0893dbdf01d13717a。前端 tsc、Next.js build 和隔离浏览器覆盖双端界面。下表记录本地验收结果。独立 Gemini Pro R1 要求将新增回归纳入 PR CI。当前 Hub 路径登记仅包括根目录 tests/，实际后端及前端测试目录的写范围申请记录于 CJ_78356D2F30。该项与独立复审均为合入门禁。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | runtime_profile.py, PaperIndustryBlacklistSelector.tsx | pytest X:/AIstock_temp/LOCALSIM/test_selection_controls_phase1.py, npm run build | PASS | 无 |
| F-002 | localsim_native_context.py, advisory_program.py | artifact: X:/AIstock_temp/LOCALSIM/test_selection_controls_phase1.py | PASS | 无 |
| F-003 | localsim_product_authority.py, AdvisoryManagement.tsx | artifact: X:/AIstock_temp/LOCALSIM/test_selection_controls_phase1.py, npx tsc --noEmit | PASS | 无 |
| F-005 | advisory_program.py, localsim_runtime_profile.py | pytest backend/tests/simulation_runtime/test_localsim_runtime_profile.py | PASS | 无 |

## 发布与回滚

发布后继绑定和账户 release 时固定未来交易日。回滚通过新后继恢复旧配置。历史读取使用原版本、日期及凭证。荐股旧绑定的运行配置原样保留，原记录按现有绑定协议关闭生效区间。读回与新绑定准入只解析受管字段，按共享选股服务的包级浅合并规则解析实际值。

## 风险

区别显式空名单和原字段缺失。模型登记、历史证据与客户端发布分别验证。失败原因显式返回。

## 生产门禁

零 DDL。CI 与独立审核通过后合入。生产加载与运行验收由用户另行触发。
