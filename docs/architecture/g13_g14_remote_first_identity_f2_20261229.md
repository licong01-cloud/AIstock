# G13 / G14 远端优先调度与计算身份（F2）

## 背景与范围
MSG_3A87014EA79341B8。相同月度输入在不同路径下生成不同目录摘要。新任务按硬件和可核验证据规划，指标与相关性共享可移植的因子值身份。

## 边界
保持原有 PIT、TWAP、计算公式、隔离、显式节点与在途代次。无目录迁移、重投、生产写入或运行态变更。

## 架构与契约
调度层按任务与资源下限排序，节点侧只读核查工作器、代码、快照、实时资源和结果路径。候选分别返回 route_eligible、executable_verified、publish_readback_ready 和 blockers。显式或已冻结的请求只能使用原节点，缺少证明时禁止自动派发。

原 binding_digest 继续寻址。逻辑摘要使用规范 JSON，绑定 release、manifest、日期、日历、PIT、TWAP、指标口径与按 ID 排序的因子代码。运行路径和 profile 留在 host_runtime_binding。跨机传入目标 node_id、source_binding_digest、logical_binding_digest、cache_generation。只读取已同步且可验证的精确代次。失败续算另需原失败任务和对应工作器索引，只提交已证实的失败子集。发布仍使用新 UUID、原指针比较交换与文件回读。

## Design Acceptance Index
- F-001 远端优先、重 GPU 本地优先及原绑定保护。
- F-002 三层准入与可定位的拒绝原因。
- F-003 逻辑摘要及旧目录兼容。
- F-004 缓存、续缺、跨机防重及发布校验。

### 调度和证据

- 通过 POST /dispatch/tasks/preflight 传入 task_type、可选 node_id 和资源需求。required_cpu 默认 1，required_memory_mb 默认 4096，自定义任务遵循现有隔离配额与预留。CUDA 未给出显存估计时按 4096 MiB 评估，训练默认 8192 MiB。超过 6144 MiB 优先 WSL，显式 CPU 及轻量任务优先 node1。模型已冻结的 GPU 亲和性继续生效。QE 新建 balanced 批次允许按设备分配界面预填的偏好，explicit 模式和已冻结任务保留原节点。
- 复用 AISTOCK_MONTHLY_* 两节点配置。控制器读取 scheduler health、QE dataset-identity 和 execution-environment。固定探测模块 task_runtime_probe 在候选端只读检查入口、代码摘要、WSL 隔离条件、可用内存及 GPU。结果侧校验缓存挂载和代次文件或已有任务的可消费结果。节点缺少证明时返回分层原因，不安装依赖或修改 systemd。
- 两个因子接口的 plan 中返回 task_admission、node_id、binding_digest、logical_binding_digest、host_runtime_binding、cache_generation。确认提交继续携带目标 release_id 和 binding_digest。跨机读取另带源目录 source_binding_digest 和源代次，原始缓存需预先共享或同步，且消费方能读回。续缺的 resumed_from_task_id 是原调度 ID，source_attempt_id 是工作器 ID，cache_generation 指失败工作区的 UUID。核对源节点终态、索引及完整文件后，新的工作器仅在新 UUID 内补齐失败项。没有可验证索引的历史批次不能据此跨机重跑。
- 数据库按任务和快照范围加事务锁并检查因子重叠、原失败行、重试后继与已发布代次。分批提交的尝试回执保留原请求摘要，成功发布时按完整可用目录计算缓存摘要。矩阵按目录、代次和 catalog 验证。丢失指针更新时只允许内容一致的发布回执重试。

## 实施方案
通过 scripts/ci_change_classifier.py 与 noxfile.py 将指定的根目录独立测试映射到已有 qlib_data_backend 计划，不新增门禁。复用节点配置和数据集身份探测。两个 validate-inputs 与调度载荷共享计算身份，控制器、入库事务和工作器分别复核。保留旧版已冻结请求的读取和原机恢复语义。

## 验证方案
隔离测试模拟双节点 606 因子，使用临时目录和真实文件校验，覆盖失败重试、竞争和代次变化。要求直接回归、Python 3.10 和最新提交的 CI 通过。

## Design Acceptance Matrix
| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | dispatch_service.py, qe_batch_execution_policy.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py | PASS | 无 |
| F-002 | node_execution.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py | PASS | 无 |
| F-003 | factor_identity.py, factor_metrics.py, factor_correlation.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py | PASS | 无 |
| F-004 | factor_compute_preflight.py, correlation_compute_service.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py | PASS | 无 |

本次验收为隔离源码验收。新增 38 项测试，直接回归共 472 项通过、7 项环境跳过，CI 选路回归另有 12 项通过。原生 Python 3.10.19 编译及双根目录 606 输入一致性通过。全仓另有两项基线异常，涉及其他模块的硬编码路径和已移除的 MultiAlphaGroupEditor.tsx。本次不改动这些模块。

## 风险与失败模式
节点未部署、信息缺失、证据不一致、缓存不可读、代次变化或并发提交均需显式报告。不能从路由优先级推定远端已经具备执行能力。

## 发布与回滚
仅提交源码 PR。运行环境由用户另行启用。回滚源码时保留全部历史目录、已冻结载荷和结果。

## 生产门禁
无 DDL/DML、服务启停、systemd 修改或真实计算。运行态验收另计。
