# Advisory 历史终态接续日频 — F2

## Background

用户已授权 R2719 补齐历史后启用每日 Top10，并接续历史推荐状态。现有历史回放和正式日频名单分别存储；直接创建空任务会丢失推荐起点、连续天数、暂停和待退出状态。

## Scope

新增受控操作 CLI，读取正常历史仓储完整验签的终日，复用原生 Program/Binding/List 仓储，在同一事务中创建启用任务及历史状态基线。随后仅对该 Program 调用原生日频 Forward 发布服务追赶缺失交易日。历史数据只读；不回算已交付历史。

明确写入文件：本设计、`backend/services/advisory_historical_range/live_handoff.py`、`backend/tests/advisory_historical_range/test_live_handoff.py`，以及本轮新增飞书要求涉及的 `backend/services/advisory_forward/notifications.py`、`notification_repository.py`、`notification_scope.py` 和 `backend/tests/advisory_model_first/test_advisory_notification_scope.py`。

上线前复核扩展：`backend/services/advisory_workbench/recommendations.py`、`backend/services/advisory_workbench/repository.py`、`backend/services/advisory_workbench/history.py`、`backend/tests/advisory_historical_range/test_handoff_reference.py`。这一补充只处理接续基线的展示及参考价口径，保留其他策略原路径。基线仍标注历史来源；仅有经过哈希校验的历史前缀，才允许衔接其下一份正式名单的入退变更。

## Non-goals

不训练、不调用付费模型、不变更或激活模型、不修改 LocalSIM/QE、不恢复流水线、不启停服务、不新建数据库、不迁移数据库结构、不测试发送飞书。历史基线不记为真实成交或前瞻模型业绩。

## Architecture

操作入口 → 历史仓储 `full_readback_successful_day` → 既有 `_core_episode` / `signal_state` → 原生 Program/Binding/Review/List 仓储。同一目标事务包含创建、启用和基线发布，调度不会看到无状态的启用任务。基线没有新的选股推理、Forward 运行或前瞻收益记录。下一次正常日频从该基线恢复 `previous_signal_episodes`，执行既有正式发布事务。

接续操作使用一次性 CLI 和新 Python 进程；通知偏好由既有荐股通知服务执行，不增加调度器或独立数据源配置。通知代码需用户重启后端加载。后续日频仍自动消费全局数据与 PIT。

## Contracts

源必须为已完成批次的最后成功日、相同包/manifest/签名 variant/Top10 和信号语义。完整历史读回校验名单、候选、标记、回执和前后链；保留历史 namespace，不改旧回执。接续时重新绑定荐股自己的正式信号流。

历史终日是已知决策状态；正式基线按既有交易日历在其下一个交易日生效，不能把决策日和目标日写成同一天。例如源 12月4日终态对应正式 12月7日基线，随后 12月7日收盘数据正常生成 12月8日名单。历史计数及原锚点无损保留，基线的实际发布时间照实记录，原生晚发布规则排除倒填真实成交。

确定性 Program/Binding/List 标识绑定源运行及终日回执。目标事务使用 advisory lock；重复请求复用同一已发布基线，源或目标不同则显式拒绝。基线保留所有在荐、暂停、待退出状态及来源哈希，不填造缺失价格、收益或计数。基线记录实际发布时间、历史来源和 NOT_ENTERED/UNAVAILABLE，不创建不存在的 SelectionCenter/Forward 推理记录或历史真实成交。

正式追赶以交易日历的目标日、前一决策日和实际数据截止日为准。仅调用指定 Program 的原生 `_publish`，不运行全模块调度或补发其他包。真实输入变化和并发绑定变化沿用正式事务拦截。

## Design Acceptance Index

- F-001：完整历史证据和冻结身份验证，只接受终日。
- F-002：完整信号状态无损转换，排名、分数、起点、天数、暂停/待退出均保留。
- F-003：创建启用与基线发布原子完成；失败回滚；并发及重试无重复。
- F-004：不伪造历史真实成交、收益或前瞻业绩，UNKNOWN 保留。
- F-005：正常日频读取基线并追赶最新完整决策日，独立于 QE/LocalSIM。
- F-006：DEV 小样本真实事务回滚、源码/CI/生产读回分别留存。
- F-007：飞书事件和表格仅包含配置的 R2719 包；其他策略仍在 AIstock 运行，其他通知通道不变。旧范围的未发送事件终止，不生成表格。
- F-008：首次发送不得早于北京时间 2026-12-08 08:30；之后沿用既有日常节奏。范围和首次发送时间属于通知偏好，不是独立数据集配置。
- F-009：接续后的页面／飞书连续天数包含已验证历史前缀；历史累计涨跌使用同一复权基准，缺失因子保持 UNKNOWN。复权锚点转换为原始价基准后，两种口径的收益比必须相等，不改变原始排序或选择信号。

## Implementation Plan

1. 实现纯转换和单事务接续，复用原生版本、策略绑定和发布检查。
2. 直接回归状态完整性、拒绝与重试；现有 DEV 用一个终日小样本验证真实落库并回滚。
3. 多轮审核、F2 校验、L0/CI 后合入；使用合入源码执行生产接续和指定包原生日频追赶。

## Verification Plan

重点验证在荐和暂停股票并存、持有超过20日、高排名保留、原始分数顺序不变、缺失证据拒绝；事务失败回滚、相同请求重试返回同一名单、不同源拒绝。DEV 仅一个终日，不批量导入历史。跨模块深度回归交由 CI/Nightly。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | backend/services/advisory_historical_range/live_handoff.py CLI/full_readback | backend/tests/advisory_historical_range/test_live_handoff.py ; real terminal 2026-12-04 and 7 direct handoff tests | PASS source | none |
| F-002 | publication / native _core_episode / signal_state | backend/tests/advisory_historical_range/test_live_handoff.py ; DEV real 10-state native reader parity; pause/long-tenure unit cases | PASS source | none |
| F-003 | commit_handoff / existing Program PG repository | artifact: X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208/dev-validation-03.json | PASS source | none |
| F-004 | historical provenance and publication_timing | backend/tests/advisory_historical_range/test_live_handoff.py ; 7 direct handoff tests; DEV has zero Forward rows and no fills | PASS source | none |
| F-005 | existing live_predecessor / previous_signal_episodes / Forward _publish | backend/tests/advisory_historical_range/test_live_handoff.py ; DEV native previous_signal_episodes restores all 10 states; existing daily publication code reused | PASS source | none |
| F-006 | existing DEV @5433; native repositories | artifact: X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208/dev-validation-03.json | PASS source | none |
| F-007 | notification_scope / queue and delivery guard | backend/tests/advisory_model_first/test_advisory_notification_scope.py ; artifact: X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208/notification-dev-validation-02.json | PASS source | none |
| F-008 | ready / existing notification scheduler | backend/tests/advisory_model_first/test_advisory_notification_scope.py ; artifact: X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208/notification-dev-validation-02.json | PASS source | none |
| F-009 | live_handoff historical prefix / workbench segments, value_segment, history linkage | backend/tests/advisory_historical_range/test_handoff_reference.py ; artifact: X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208/dev-validation-05.json | PASS source | none |

## Rollout / Rollback

仅操作用户授权的 R2719 包。DEV 通过后使用明确生产目标执行；不改 schema。失败不留下启用的空任务。已成功发布的基线和正式名单不删除或覆盖；停用使用现有 Program 暂停入口。操作过程不控制后端。

## Risks

源终态未完成、证明文件变化、原生 variant 与历史不一致、目标已有其他绑定或名单时均拒绝。调度和手工追赶并发由现有唯一键与版本检查保护；操作自身使用事务锁。历史和真实时间轴以 provenance 和原生晚发布语义区分。

## Production Gates

训练=0、付费=0、生产 DDL=noop、依赖=noop。生产小事务仅由本轮明确授权覆盖的 R2719 任务/基线与后续正式名单组成；DEV、源码合入、实际执行和读回分开记录。

上述矩阵为源码及 DEV 准入；生产任务创建、最新日频名单、通知配置生效及 08:30 送达均须另记实际回执，合入不代表这些运行结果已经完成。证据根：`X:/AIstock_temp/ADVISORY/LIVE-HANDOFF-20261208`。

????????????????????????????????????????????????????????????????????????????????????????????????????????????????????? UNKNOWN??????????????????????TDX ?????????????
