# ADVISORY 历史区间参考组合横向对比 F1

## 背景

Research Hub `ENG_ADVISORY_WORKBENCH_PORTFOLIO_COMPARE_METRICS`，已批准的任务书 `TASK__ADVISORY__WORKBENCH_PORTFOLIO_COMPARE_METRICS.md`（SHA256 `47578597a73c22abd3d994c893e076668c8a2180a486e1f8dd005a3da994d025`）。沿用冻结名单与现有行情读取器，补齐账户形态的参考净值和多策略风险收益比较。既有重叠 5TD 切片统计继续供用户查看。

## 范围与非目标

单模块 F1，涉及现有 workbench 历史区间 GET 接口及其页面、双口径参考估值和测试。以既有同组数据、全局 PIT 和完整名单链为权威。无模型重跑、历史归档修改、实际交易订单、生产迁移或服务控制。TWAP 仍为唯一执行算法，开盘/收盘价格仅用于这一标准化参考组合。

## Design Acceptance Index

- F-001 同组同日历的 ALL / 120 / 60 共同连续执行交易日窗口与基准。
- F-002 名单驱动有限资金连续持仓，完整 ENTER/HOLD/EXIT、执行受限与现金守恒。
- F-003 复用五分仓固定 5TD，既有 API 5TD 字段保持兼容。
- F-004 四类风险收益指标与 Pearson 相关矩阵，未知值和零方差边界。
- F-005 中文页面窗口和双口径切换、净值/回撤图、总表、相关矩阵及口径声明。

## 实施方案

在既有 `range_comparison` 验证冻结 PIT 分组、日历哈希、名单头和项数后，选取所选运行共同具有冻结名单的 t+1 执行日。最近 60/120 从共同日历末尾切片，短于目标时返回真实长度。窗口内部缺日时明确不可用，保持交易时间连续。基准从同一窗口第一交易日开盘到逐日收盘，初始资金均为 1。读取共用快照内的历史行情，补充潜在持仓到窗口末的价格观察点，覆盖无法卖出的锁仓。各窗口均独立从现金起步，首日 HOLD 建立一次标准化参考仓位。

主口径卖出使用决策后首个交易日可执行开盘价，受限的退出延迟并继续估值。显式停牌用上一已知复权收盘标记延续，普通缺价时净值与后续未知。退出先处理，用余现金为 ENTER 等额分配，未买入席位保留现金，后续 HOLD 持有既有单位，受限退出期间重入不额外加仓。费用随实际参考买卖扣除。辅助口径复用 `reference_portfolio` 的每日最多前日 NAV 20% 投入、第 5 个交易日收盘计划退出、卖出资金次日可用，参考专用模式追踪受限退出、换手及持仓天数，保持原调用行为。两者复用调整后价格及原 0.95/5.95 bps 成本，额外滑点 0；冻结选股不重新求值。

新字段 `reference_portfolio` 记录基准、共同窗口、两口径每个 run 的净值序列与指标及各自相关矩阵，旧 `items/own/common/common_days/cost/cutoff/benchmark` 默认 ALL 原值保持。窗口切换时旧切片统计按所选目标日切片。净值日收益包括首日相对初始资金变化；年化收益几何折算 242 日，样本标准差年化波动，Sharpe 零无风险利率，IR 日超额均值 / 样本标准差年化。累计相对超额和超额回撤分别取策略净值 / 基准净值的期末变化及水下回撤。MDD 从初始净值 1 纳入峰值，最长水下天数为连续低于峰值的交易日数。交易换手每日双边成交额 / 前日净值；费用除以初始资金，日均现金比例及买入受限次数 / 尝试次数，平均持仓天数含末日开放仓位的已观察天数。按窗口内日净值跨周/月边界统计收益，部分周月保留；月胜率为跑赢同区间基准月数 / 月数。相关系数使用完整共同日收益序列，常数或缺值返回 null。

## 验证方案

先红后绿，后端真实记账测试、API 兼容性、共同窗口与指标数值测试。读取冻结七包已有 223 日名单和真实行情的只读快照，核对 223/120/60 日期、双口径净值闭合，与 base 版本默认 ALL 的原 5TD 字段逐项相等。Ruff、workbench pytest、TypeScript 和本地 build，GitHub CI、独立 Gemini 4 Neon High 审核。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | range_comparison.py, range_portfolio_comparison.py, advisory_workbench.py | pytest backend/tests/advisory_workbench/test_range_portfolio_comparison.py | PASS | - |
| F-002 | range_portfolio_comparison.py, comparison_portfolio.py | pytest backend/tests/advisory_workbench/test_range_portfolio_comparison.py | PASS | - |
| F-003 | range_comparison.py, comparison_portfolio.py | pytest backend/tests/advisory_workbench/test_range_comparison.py | PASS | - |
| F-004 | range_portfolio_comparison.py | pytest backend/tests/advisory_workbench/test_range_portfolio_comparison.py | PASS | - |
| F-005 | RangeComparison.tsx, RangePortfolioComparison.tsx, advisoryWorkbench.ts | npm run build, artifact: X:/AIstock-CI/advisory-mocked-YVQieK/results.json | PASS | - |

实际验收已使用同一生产 REPEATABLE READ READ ONLY 快照读取 7/7 个原冻结 223 日名单，统一 group_id 4ffb129709bcc2bed859aa19246e1eb0947e524c1660675aafa43c720eacf5fd，ALL/120/60 日双口径 42/42 READY，沪深300日期逐日相等。原 ALL 5TD 统计所有旧字段与 base d7e0ecb8a 精确相等，原共同可评价 153 日。真实计算墙钟 4.90/3.25/2.58 秒，验收收据 X:/AIstock_temp/ADVISORY/portfolio-compare-live-readonly-r2-20261223.json（SHA256 89128c2ee4d644decaeccad64b8faa3622635ccd9dc46dbabdee4f37878905e2）。后端 218 passed（含既有 DEV DB 只读 CTE），Ruff 0，TypeScript 0 错误，Next build exit 0（90/90 静态页面，已有无关 lint/CSS warnings）。

X 盘既有隔离 Playwright 工作流以实际七包只读响应验证三个窗口、两口径、曲线、表格、矩阵（1 passed，收据 SHA256 48d6d1c036ecbff6fca5e8868fc1c7461fb831b8e1d6386c2f508077e7848299）；既有两个独立回放页面测试复跑 2 passed（收据 SHA256 b868017c0926fd11b81fcd84eca61f4509c4ae6cd88770d57c58c8581491b537）。截图 X:/AIstock_temp/ADVISORY/portfolio-compare-60-5td-ui-r2-20261223.png。首轮因临时目录大小写解析导致 Next Missing ActionQueueContext，改用 X:/AIstock-CI 后通过。

自查新增现金舍入回归。在三个等额席位全部成交时，逐次减法产生 1.11e-16 正现金尾差，下一日退出锁仓可能导致不存在的微量补仓。现按原资金预算的成交分数一次结算，A/B 参考专用路径均避免虚假尾差；RED/green 通过。再次实测七包 223/120/60 仍 42/42 READY，ALL 旧字段仍精确相等，全窗口最大 NAV 数值差 4.22e-15、极小正现金尾差 0 日，平均持仓天数逐包保持。

R1 冻结审查 REV_ENG_ADVISORY_WORKBENCH_PORTFOLIO_COMPARE_METRICS_2A56A7 两项返修：受限退出后重新 ENTER 时在卖出之前取消 pending exit，已持仓成员从新买入资金预算排除。真实归档读取 reason_codes_json，对 RESUMED_NOT_SELECTED / RESUMED_EXIT_SIGNAL 重复 EXIT 采用上游复牌状态机契约，非复牌 EXIT 精确等于前一 active 与当前 active 差集，复牌 EXIT 与前一及当前 active 互斥。新增五项冻结反例先红后绿，并补充窗口路由默认及非法参数、部分名单共同窗口测试。定向 71 passed，全量 218 passed，Ruff 0；最终三窗口完整真实响应与修正前版本逐项相等、42/42 READY、浏览器六种切换 1 passed。

## 风险与失败模式

缺失名单日期、股价、复权或交易限制信息时返回明确未知原因，账户参考序列中断，相关性保留空格；已明确停牌沿用之前观察的估值，不产生交易。相同初始资金、相同交易日及成本；浮点残余检查禁止实际超额支出。小于等于 120 日提示统计方差，收益统计不混用重叠切片和连续日净值。

## 生产门禁

源码经精确 HEAD L0、CI 与独立审核后合入，Hub 标记 `MERGED_PENDING_RESTART`。数据库结构与运行历史数据无修改，未增加运行依赖。部署及服务重启由主人负责。
