# LocalSIM 总览和历史曲线读模型

## 背景与范围

BUG-2309 将总览合并为一次 SQL。生产账本只读对照显示后端仍需约 12 秒，295,691 行明细读回后用于核算摘要和生成历史曲线。模拟盘总览首屏只使用账户摘要。

## 非目标

账本过账、执行策略、荐股、研究和历史回放结果按原接口运行。明细工作台保留现有的账本快照、筛选、导出及凭证核验。

## 架构和契约

源表事务记录账户与最早受影响日期。后台发布器使用同一个可重复读事务取数并原子更新已核对摘要、曲线和待处理记录。并发事务导致更新冲突时重试，页面此时保留最后发布的结果和时间。已有账户按原账本一次初始化。曲线按日期增量重建，持仓、费用、现金和估值缺口沿用现有核算规则。

摘要接口按发布版本返回账户卡片。已知版本返回状态和时间，浏览器复用现有行。新账户准备期间，已有卡片仍可显示。曲线接口按需读取已发布的日期点。账本历史明细继续由原业务接口提供。旧版后端尚在运行期间，账户页沿用按快照固定的账本曲线。

## Design Acceptance Index

- F-001 经济事实或账户绑定的新增、更正、删除触发相关账户刷新，原账本可独立运行。
- F-002 摘要与曲线使用同一版本发布，提交冲突可重试，历史更正保留未受影响曲线前缀。
- F-003 首屏单批次读取账户摘要，同一版本刷新时复用。进入账户时独立读取已发布曲线。
- F-004 账本对照覆盖累计盈亏、日盈亏、费用、缺口和旧账户。运行中的前端服务以浏览器首次显示账户卡片计时，常态 P95 不超过 1 秒，冷打开不超过 2 秒。

## 实施方案

限于 `backend/db/migrations/add_localsim_workbench_read_model_20261208.sql` 及同名回退脚本、`backend/services/simulation_runtime/localsim_workbench.py`、`backend/services/simulation_runtime/localsim_workbench_read_model.py`、`backend/routers/simulation_runtime.py`、`backend/main.py`、`frontend/src/lib/simulation/localsim/workbench.ts`、`frontend/src/app/simulation/localsim/components/trading-workbench.tsx`、`frontend/tests/paper-v2/localsim-trading-workbench.spec.ts`、`backend/tests/simulation_runtime/test_localsim_workbench_read_model.py` 和本设计。

## 验证方案

在现有 DEV 使用小型样本验证真实 PostgreSQL 迁移和回滚场景。使用冻结的只读生产对照核对旧接口的经济读数，尤其是首次构建和增量更正。浏览器分别验证首屏数据、刷新及进入账户。生产首屏随实际部署验证。

## 设计验收矩阵

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | 迁移触发器、事务回滚与重新部署补建 | backend/tests/simulation_runtime/test_localsim_workbench_read_model.py | pass | |
| F-002 | 原子发布、日期前缀复用和版本检查 | backend/tests/simulation_runtime/test_localsim_workbench_read_model.py | pass | |
| F-003 | 摘要和曲线接口及页面 | frontend/tests/paper-v2/localsim-trading-workbench.spec.ts | pass | |
| F-004 | 同源账本逐字段对照和 DEV 端到端首屏 | frontend/tests/paper-v2/localsim-trading-workbench.spec.ts | pass | |

9 个账户的只读生产账本对照覆盖了 1,101 个曲线点，摘要与曲线逐字段一致。模拟历史更正后的增量结果与全量重建相同，保留 107 个未受影响的点。

现有 DEV 以 9 个小型测试账户、候选接口及真实浏览器完成 20 次打开。首屏冷打开 713 毫秒，P95 685 毫秒，后端 HTTP 处理 P95 4.1 毫秒。计时前已编译前端路由，浏览器逐次使用新的上下文。生产性能按上线后的实测验收。

## 发布与回滚

DDL 在现有 DEV 验证后按单独授权部署。首次预热完成并完成后端、前端版本读回后启用验收。回退至前一源码版本使用原账本读取接口，通过同名 `.rollback.sql` 移除变更触发器并保留派生数据。再次部署自动重建账户读模型。

## 风险与失败模式

提交回滚同时撤销待处理标记。发布失败保留待处理记录，上次成功结果显示其账本时点。准备中的账户显式标记，空值按原口径。后台发布在实际账本事务之外执行全量初始化，随后按受影响账户更新。

## 生产门禁

DEV 迁移验证、生产 DDL 授权与读回、后端用户重启、实际性能验收单独记录。生产依赖无变更。
