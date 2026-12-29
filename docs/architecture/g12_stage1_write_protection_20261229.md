# G12 第一阶段 · 8001 写保护（F2）

## 背景与范围

依据 2026-12-29 12:59 CST 隔离授权和评估回执 25f08e7c2478e288800c6e4b17918606a92a548925afb44255914af22939244c 第 4、7–10 节。失联不证明作业退出。仅覆盖 AIstock 的 wsl2-5080 与本地 9000，其他远端保留现有语义。

## 边界与生产门禁

仅源码、隔离验证和 OPEN PR。无业务表结构变更、激活、生产写入、系统配置、进程控制、重投、核销、调水位或解封入口。Hub 消费、WSL 通知、9000 启动前隔离和服务端拒绝迟到请求分仓另审。不得调整数据绑定和选路。

## 架构、契约与实施方案

- 直接 GET /health 和可选 /recovery/status。旧端只在未见故障时兼容 ok。观测到身份后固定完整代次，断连、身份消失、异常或换代持久封闭。健康、可接单和任务终态分开。旧请求、未确认 POST 和空证据无自动补偿权限。
- 在现有 dispatch 事务按全 ID、节点、远端号、状态、行版本复核并条件清指针。因子只镜像匹配的有效观测。QE 在预约、提交、检查和恢复消费者逐项隔离受影响节点。
- 8001 通过本机 /api/v1/dispatch/recovery/events 接收白名单事件，GET 按接收游标增量读取。事件去重与事故顺序分离。运维状态独立文件原子替换，跨进程互斥，满额或不可读时封闭。无后台重放。对账仅接受不可变证据，不调用 scheduler 或业务写者。
- 实施文件限定为 backend/infra/{compute_node_client,g12_recovery}.py、backend/schedulers/node_health_scheduler.py、backend/routers/{dispatch,quantevolver}.py、backend/services/dispatch_service.py 和 backend/services/quantevolver 下 factor_metrics_scheduler、correlation_scheduler（只保护提交和镜像）、node_execution、qe_workspace_client、qe_active_execution_capacity、qe_reconciliation_coordinator、qe_experiment_status_scanner、qe_evolution_service、qe_resource_phase_service、long_trend_evaluation_phase2、long_trend_evaluation_control_repository（R1 P0-04、P1-05 的版本与分页）的 Python 源码、本设计、tests/test_g12_stage1_write_protection.py 以及既有 CI 登记 noxfile.py 和 tests/aistock_validation/catalog/file_ownership.yaml。

R2 按 R1 审计 514690da21939002649be4e5d0fcd9e9adde231f64aa7deaa2735d5f44db11fa 复核以下边界。

- F-001 记录首次观测到的扩展接口和保护标志。已见能力消失时封闭。原子替换前持久化未完成标志，中断后其他进程也拒绝准入。旧端从未提供扩展接口时仍允许健康探测。
- F-002 观察、启动采集及提交按节点和 URL 检查未决派单。独立的进程间锁串行化本地提交，竞争者返回冲突，不等待或重试。进度、外层结果和结果项检查时间、身份、绑定及保护字段。显式控制在同一事务核对行版本、指针并写事件。已受理但指针冲突时保留远端号并报告部分绑定。
- F-003 自动消费者在认领或恢复前主动验证目标节点。QELT 在刷新、认领、转换及每次发布前复核原始意图或代次。实验回写使用首次读到的任务、循环、状态与 PostgreSQL 行版本。受保护行单独报告，不占健康处理额度。
- F-004 事件按 event_id 去重，分别记录各事故最高序号，原始接收顺序保留。对账同时检查正反两向映射，历史记录保留活跃冲突标志。

隔离回归使用 Python 3.12.12、独立 basetemp 和模拟网络，阻断业务网络与真实 PostgreSQL 连接。R2 G12 159 项通过，包含 16 项冻结问题的故障和健康对照。18 个需显式 DEV SELECT 的测试按既有条件跳过。扩展全仓静态检查发现固定路径和缺失 MultiAlphaGroupEditor.tsx 两个问题，同 SHA 干净基线复现，未调整断言。

### 本机事件约定

- 同机直接请求，拒绝浏览器 Origin、代理转发头及非回环对端。POST 只接受 Event 的固定字段。event_id 是有序数组 [node_id, unit, boot_id, invocation_id, source_cursor, event_type] 的紧凑 JSON SHA-256，原 invocation 未知可填 null。相同摘要不同内容返回冲突。
- GET 使用 after 和 limit。cursor 是已读条数，has_more 表示还有事件。latest 是最近有效观测。新事故不得由其他事故的恢复事件清除。admission 只有 NO_INCIDENT 与 RECOVERY_HELD，二者均不构成发单授权。
- 独立运行账户下 ~/.aistock/g12/incidents.json 保存初始实例身份与故障，AISTOCK_G12_DIR 可以指定隔离目录。上限 4096 条，不淘汰未处理证据。每次读取都检查本机文件。未知写入保持原行，需在另案处置原任务与后续准入。
- 对账函数接收两组已配对的只读证据，要求完整映射、互异采样号及相同证据摘要。孤儿候选还要原 PID 与 start_ticks 和两次明确的否定证据。五态均不执行处置。调用方负责原始取证完整性与间隔。

## Design Acceptance Index

F-001 健康与跨进程代次。F-002 派单、未确认提交及镜像。F-003 QE 协调和容量。F-004 事件和全 ID 五态对账。

## 验证方案

使用独立临时目录、合成历史和受控 HTTP transport。验证阈值、迟到、代次、受理后失联、乱序、同前缀、分页及未决容量，复查既有健康节点行为。审查不完整实现、错误可见性、语义漂移与额外审批四项。

## 风险、发布与回滚

旧端没有实例标识，无法识别两次观测间无断连证据的重启。8001 无权撤销已发出的请求。持久封闭可能延迟原自动化，禁止自动清除故障。发布前单独验证端到端和运行账户持久目录。回滚需独立授权，保留事故证据并确认旧版本不会重放。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | backend/infra/compute_node_client.py, backend/schedulers/node_health_scheduler.py | tests/test_g12_stage1_write_protection.py | verified | 无 |
| F-002 | backend/services/dispatch_service.py, backend/services/quantevolver/factor_metrics_scheduler.py, backend/services/quantevolver/correlation_scheduler.py | tests/test_g12_stage1_write_protection.py | verified | 无 |
| F-003 | backend/services/quantevolver/qe_active_execution_capacity.py, backend/services/quantevolver/qe_evolution_service.py, backend/services/quantevolver/long_trend_evaluation_control_repository.py, backend/services/quantevolver/long_trend_evaluation_phase2.py, backend/services/quantevolver/qe_workspace_client.py | tests/test_g12_stage1_write_protection.py | verified | 无 |
| F-004 | backend/infra/g12_recovery.py, backend/routers/dispatch.py | tests/test_g12_stage1_write_protection.py | verified | 无 |
