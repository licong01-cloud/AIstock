# M1 买入价格区间数据库快照（F1）

## 背景

用户已批准“后台计算并入库、页面只查结果”，并处理重复初始化、重复请求。
原源码 065378126f411f5387a7a3b53572720d74c654ee：同名单只读测量总计 10.14s，
配置装载 7.68s（权威读回 3.57s、解析器构建 3.95s），特征 1.58s、价格集合 0.67s。
此前线上 HTTP 23.47s，额外耗时未经分段确认，不能承诺整页的加速比例。

## 范围

单一 Advisory 模块 F1；迁移、M1 采集/查询、既有荐股调度钩子、M1 卡片及直接测试。
允许修改：本文件；backend/db/migrations/add_advisory_sector_price_snapshot_20261202.sql；
backend/services/advisory_model_first/economic_sector_{daily_service_v1,configuration_cache_v1,snapshot_repository_v1,snapshot_service_v1}.py；
backend/services/advisory_forward/service.py；backend/routers/advisory.py；
frontend/src/lib/api/advisory.ts；frontend/src/components/advisory/SectorEntryPriceCard.tsx；
backend/tests/advisory_model_first/test_economic_sector_configuration_cache_v1.py；
backend/tests/advisory_model_first/test_economic_sector_snapshot_repository_v1.py；
backend/tests/advisory_model_first/test_economic_sector_snapshot_service_v1.py；
backend/tests/advisory_model_first/test_economic_sector_daily_routes_v1.py；
frontend/tests/paper-v2/paper-v2-advisory-ui.spec.ts。
归属登记只在既有 advisory_model_first_training 规则追加本迁移和本设计的精确路径，允许修改
tests/aistock_validation/catalog/file_ownership.yaml；不新增测试门禁或 required plan。
测试运行产物位于本 worktree 的 tmp/、frontend/.next-dev-3317、frontend/test-results
及 X:/AIstock_temp/ADVISORY/m1-snapshot-delivery-20261202；不更改用户运行目录或依赖。

## 非目标

不训练、不执行股票历史回放、不更改名单/排名/策略包绑定或激活、通知完成条件及服务进程。
生产 migration、运行采集/历史补算在 DEV 验证及明确生产目标授权后另行执行；本轮源码交付不冒充运行验收。
M1 保持 NAVIGATION_ONLY、deployable=false、经济有效性 NOT_CONFIRMED 和 UNKNOWN。

## Design Acceptance Index

- F-001：GET 仅查 PostgreSQL，绝不加载模型/权威文件、推理、排队或写库；缺失/失败显式展示。
- F-002：保存完整原名单绑定、完整多段区间、未知原因、模型/配置/输入证据、真实生成时间与重建标识。
- F-003：按名单及输入版本幂等；租约互斥、超时恢复、原子完成，已完成结果不可覆盖。
- F-004：复用既有调度，每次最多采集一份；优先最新名单，随后轮询一个历史名单，补齐缺失及修订版本；不阻断荐股/通知。
- F-005：按全部实际文件哈希复用已验证配置/行业解析器；文件变化重新验证，不能仅看 mtime 或只缓存服务实例。
- F-006：输入修订、新模型和新名单生成新快照；旧结果保留；历史生成时间不能伪装为当时捕获。
- F-007：前端保持现有风格，展示状态/生成时间；取消旧请求、同键合并；排序滚动不重算，不新增手动计算门禁。
- F-008：真实既有 DEV 验证 DDL/DML/并发/回滚；直接服务、API、UI 检查，记录性能与实际覆盖。

## 实施方案

后台：既有 after-baseline 钩子调用 M1 collector。配置未启用则无操作。
历史游标独立存于配置状态，轮询而非仅处理缺失，保证旧名单的数据修订也能追加新版本；
同一配置下保留游标，新配置重置。原模型范围不兼容属于该输入版本的终止失败，不能无限重算或饿死其他名单。
配置读取器持有有界、加锁快照缓存，每次后台复用前检查模型元数据及完整权威文件内容哈希；
变化则完整读回、重建解析器。页面不走该读取器。

数据库：独立 M1 配置状态及不可覆盖的版本化快照表，不混用正式名单或已确认模型观察。
快照包含 GENERATING/READY/FAILED、租约 token/期限、重试时间、输入版本、完整结果 JSONB 及 SHA。
READY 仅在完整计算/身份复核后一次事务写入；陈旧租约不能提交。同一输入重复请求返回原记录。
输入版本包含原名单及绑定、配置/全部权威源、D/T 窗口内共享分区修订、全局 PIT 权威代次及状态；
计算前后再次读回版本，变化则失败而非提交混合版本。源数据修订不能覆盖旧版本。
SQL 全部参数化、有限读取；DDL/DML 先 DEV，表/字段注释说明单位、来源及质量语义。

查询：依据 program/list/date 精确读取，返回已存 M1 原业务投影及独立 snapshot 元数据。
已存计算对象中的 database_written=false 指原计算及本次 GET；持久化由 snapshot.storage 披露，不能删除原证据字段。
后台失败返回失败，不用旧结果伪装新版本；缺失返回 NOT_CAPTURED，不伪装无候选。

前端：原卡片直接展示快照，不要求额外点击。请求取消和同键合并只影响网络等待，不宣称中止后端计算。
完整区间/UNKNOWN/原名单验证保留。M1 的目标为已存结果 API P95<=1s，整页耗时另测。

## 验证方案

单元：禁止 GET 访问资产/计算/写库；多区间/UNKNOWN 原样读回；缓存并发/文件修订；
版本改变拒绝提交；同键幂等、失败可见、租约过期恢复；调度不改变 baseline/通知。
DEV：现有 aistock_dev@127.0.0.1:5433，事务内应用迁移并执行真实 repo 测试后回滚；
并发连接只使用既有 DEV，测试行有 test_int 前缀，保留紧凑回执。
UI：现有 Playwright M1 场景加快照状态/过期请求/多段区间覆盖；不启停用户后端。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | economic_sector_snapshot_service_v1.py/read_day; advisory.py/get_advisory_sector_daily_service | backend/tests/advisory_model_first/test_economic_sector_snapshot_service_v1.py | passed | 无 |
| F-002 | economic_sector_snapshot_repository_v1.py/complete; add_advisory_sector_price_snapshot_20261202.sql | backend/tests/advisory_model_first/test_economic_sector_snapshot_repository_v1.py | passed | 无 |
| F-003 | economic_sector_snapshot_repository_v1.py/claim/complete/fail | backend/tests/advisory_model_first/test_economic_sector_snapshot_repository_v1.py | passed | 无 |
| F-004 | advisory_forward/service.py/_sector_price_after_baseline; snapshot repository/lists/scanned | backend/tests/advisory_model_first/test_economic_sector_snapshot_service_v1.py; backend/tests/advisory_model_first/test_economic_sector_snapshot_repository_v1.py | passed | 无 |
| F-005 | economic_sector_configuration_cache_v1.py; daily service/authority_pins | backend/tests/advisory_model_first/test_economic_sector_configuration_cache_v1.py; artifact: X:/AIstock_temp/ADVISORY/m1-snapshot-delivery-20261202/cache-performance.json | passed | 无 |
| F-006 | snapshot service/run_once; repository/sources/read | backend/tests/advisory_model_first/test_economic_sector_snapshot_repository_v1.py; backend/tests/advisory_model_first/test_economic_sector_snapshot_service_v1.py | passed | 无 |
| F-007 | SectorEntryPriceCard.tsx; advisory.ts/sectorEntryPrice | frontend/tests/paper-v2/paper-v2-advisory-ui.spec.ts | passed | 无 |
| F-008 | snapshot migration; repository; source/UI contracts | artifact: X:/AIstock_temp/ADVISORY/m1-snapshot-delivery-20261202/backend-affected-tests.xml; frontend/tests/paper-v2/paper-v2-advisory-ui.spec.ts | passed | 无 |

## 审核与直接验证

当前 Agent 自审，不冒充独立审核。第一轮核对计算/查询边界、真实调用和完整区间，32 项初始服务/API 用例通过。
第二轮真实 DEV 发现并修复双唯一索引并发冲突，验证租约恢复、旧 owner 拒绝提交、READY 幂等和失败可见。
第三轮补齐“最新名单不能回退旧快照”、历史游标及实际共享分区修订、原生连接只读模式，受影响 19 项最终通过（含 9 项 DEV）。
相关完整矩阵先前 38 项通过；后续仅重跑受影响部分，未重复无关模块。定向 Playwright 11 项通过；三个前端入口类型检查零错误；Ruff、diff-check、归属扫描通过。
RTK 一次 stdout flush 故障后使用同一 Python 直跑并保存 XML，不把包装器故障记为测试通过。
首轮 PR CI 的 L0 将随机测试 ID 变量名识别为可能的凭证；改为 case_id，未放宽规则。
补跑原生 nox L0 全部通过（4 条 MEDIUM：原有高级详情/序列化及测试数据，0 阻断），改名后的 9 项 DEV 再次通过。
新增测试文件按现有 same-stem 约定命名，保留所有用例，避免不必要的旧模块全量回归；不改变 CI 选择规则。
独立前端 3317 使用既有依赖，未安装依赖或启停用户服务；Next 产生的 tsconfig 类型路径已恢复。

性能仅为受控测量：DEV 20 次已有连接的服务快照读取 P95 约 0.003s，不含 HTTP/网络/浏览器；
真实冻结配置冷装载 10.394s，五次内容哈希复核热读 0.044–0.051s。生产 API 与整页 P95 尚待迁移和用户重启后实测。
DESIGN-COMPLIANCE-001：完整交付上述范围；无现场回退计算、无空成功、无 UNKNOWN 填零；
不改正式名单、经济确认、模型启用或通知完成判定；未增加手动审批/操作门禁。

## 风险

后台工作与页面解耦不消除首次生成成本。按文件内容及共享分区版本检测修订；未产生可靠数据版本不能宣称原始捕获。
历史补齐属于重建而非盘前原生捕获。生产尚未迁移时返回可见不可用，禁止现场回退重算。

## 生产门禁

DEV validation=passed（现有 aistock_dev@127.0.0.1:5433，迁移落地；测试 DML 回滚/精确清理）；source_delivery=authorized by AUTO-REVIEW-DELIVERY-001；
production target=aistock@127.0.0.1:5432；migration=backend/db/migrations/add_advisory_sector_price_snapshot_20261202.sql；production authorization=pending concrete migration review；
backend_restart_owner=user；runtime_verification=pending user restart；training_fit_count=0。
