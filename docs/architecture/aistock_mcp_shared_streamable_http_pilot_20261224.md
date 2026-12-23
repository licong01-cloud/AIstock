# AIstock MCP 本机共享 Streamable HTTP 试点设计（F2）

## 背景
任务 ENG_MCP_SHARED_STREAMABLE_HTTP_AND_MONITOR_PILOT / MSG_089E3ABB3FE94B1E，已获主人批准。现行 stdio 每客户端独立启动网关。试点比较真实进程开销与工具时延，评估可共享的权限边界。

## 范围
复用现有网关、工具 manifest 与 API client。单独启动一个绑定 IPv4 loopback 的 Streamable HTTP 服务，保持一个实例一个精确权限集。试点只启用 simulation_runtime_monitor，写工具的安全边界在独立 factor_library 隔离 mock 后端单独验收。审计发现 validation 模块的历史适配器会直接操作 BUG 文件与 GitHub，无法由 backend base_url 约束；包含该模块的选集显式保留 stdio，池键诊断标记 hosted_eligible=false。其他写 profile 的 HTTP 推广仍需后续主人授权，当前不迁移。

## 非目标与边界
不迁移在线 Codex/Claude 配置，不修改角色 profile，不启动或重启生产服务，不触碰真实 MiniQMT/LocalSIM 数据，不改变任何工具业务逻辑或审批。科研恢复不依赖本试点。

## 架构
单实例固定 profile（或显式 modules）、backend base_url、运行环境。复用键包含完整选中 manifest、代码与解释器/依赖、影响网关行为的环境设置的摘要。不同权限或后端的客户端需独立实例。服务不接受请求动态选 profile；注册工具集与 manifest 硬校验。只读池仅允许安全读取方法，禁止在底层 API client 发送写请求。FastMCP 无状态 HTTP JSON 响应，每次请求独立上下文，无共享可变会话存储；同步业务工具在线程执行，避免阻塞 HTTP event loop。现有 stdio 路径保持默认。

## 契约
入口 scripts/aistock_mcp_gateway.py --transport streamable-http --port <专用端口> --profile <原角色允许 profile> --base-url <loopback>。令牌由进程环境 AISTOCK_MCP_SHARED_TOKEN 注入，不进入日志/命令行；--pool-key 输出可核对的非秘密身份。/mcp 和 /health 均验证实际 loopback peer、Host、Origin、令牌、池键、client/role/window/session 四个声明身份；拒绝跨池及伪造的 MCP 会话恢复头。每请求生成 request id 并在后端调用中透传身份，审计记录不包含参数、结果或令牌。服务固定只读状态，客户端通过标准 MCP HTTP 连接直接复用服务。可选受控客户端提供健康确认与仅纯只读池的限次连接恢复/stdio 回退；任何权限拒绝、协议/业务错误明示，混合权限工具断线或超时报告未知结果，禁止自动重发。回退使用相同解释器、profile/modules、base_url，角色白名单继续有效。

### 隔离使用方式
以下为获准隔离环境示例，使用同一个 worktree 的 Python 环境及独立 mock 后端。启动进程与授权客户端应由操作者分别注入该实例独享的随机令牌；不要复用其他权限池令牌，不在命令行或配置示例中写入令牌值。

```powershell
python scripts/aistock_mcp_gateway.py --profile simulation_runtime_monitor --base-url http://127.0.0.1:8011/api/v1 --pool-key
python scripts/aistock_mcp_gateway.py --profile simulation_runtime_monitor --base-url http://127.0.0.1:8011/api/v1 --transport streamable-http --port 18111
python scripts/aistock_mcp_gateway.py --profile simulation_runtime_monitor --base-url http://127.0.0.1:8011/api/v1 --shared-health --port 18111 --client codex --role PIPELINE --window pilot --session pilot-session
```

原生 MCP HTTP 客户端连接 `http://127.0.0.1:18111/mcp`，携带 `Authorization: Bearer <进程注入的实例令牌>`、`X-AIstock-MCP-Pool`（池键）与 `X-AIstock-MCP-Client/Role/Window/Session`。调用方身份字段是具备池访问令牌的客户端声明；每个窗口设置独立 session。客户端选择必须来自原角色允许的 profile，服务拒绝池键不匹配的调用；不同 profile 的服务各自占用独立端口及令牌。默认不自动切换在线客户端。Python 自动化可显式使用 `SharedGatewayClient(identity, port=..., token=..., caller=..., fallback_stdio=True)`，仅纯只读池允许最后一个选项，`last_transport` 与 `last_recovery` 给出实际路径。已有标准 SDK 直接 HTTP 客户端保持原生协议方式。

协议安全边界按 [MCP Streamable HTTP 规范 2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) 实现。专用宿主使用无状态 JSON 响应，标准 SDK 客户端可连接；项目受控客户端只接受该明确宿主契约，不作为任意第三方 SSE 客户端。

## Design Acceptance Index
- F-001 权限与重叠审计、精确池键、实际工具集断言。
- F-002 真实 loopback 来源/Host/Origin/令牌/池键及会话头校验。
- F-003 并发会话隔离、审计归属与后端透传、慢调用并行。
- F-004 单窗异常退出隔离及无残留会话、只读重连/回退、写工具禁止盲重试。
- F-005 默认与显式 stdio 保持原行为，既有 profile 完整。
- F-006 同负载真实 Windows 进程数、Private Bytes/Working Set、P50/P95/Max、功能压测及报告。

## 实施方案
在 backend/mcp 增加专用共享托管入口、上下文/客户端，复用 gateway.create_gateway 和现有模块。不修改工具 profile 或 manifest。脚本增加非默认传输、池键及健康诊断选项。

## 验证方案
先红后绿新增 backend/tests/mcp/test_shared_http.py；真实 HTTP、SDK 客户端、stdio 子进程与 mock 回环后端。运行既有 MCP 测试、doctor（隔离 client 配置），验证 pinned MCP 1.25.0 与本机 1.27.1 兼容。N=6 并发，重复同一只读调用，分别采集稳态及负载内存和调用延迟，明确测试条件。

## Design Acceptance Matrix
| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | backend/mcp/shared_http.py | backend/tests/mcp/test_shared_http.py | PASS | 无 |
| F-002 | backend/mcp/shared_http.py | backend/tests/mcp/test_shared_http.py | PASS | 无 |
| F-003 | backend/mcp/shared_http.py, backend/mcp/common.py | backend/tests/mcp/test_shared_http.py | PASS | 无 |
| F-004 | backend/mcp/shared_client.py | backend/tests/mcp/test_shared_http.py | PASS | 无 |
| F-005 | scripts/aistock_mcp_gateway.py | backend/tests/mcp/test_profiles_registry_gateway.py | PASS | 无 |
| F-006 | backend/tests/mcp/benchmark_shared_http.py | artifact: F:/Dev/AIstock_research_hub/runtime/context_packs/REPORT__PIPELINE__MCP_SHARED_HTTP_PILOT_BENCH.md | PASS | 无 |

## 发布与回滚
源码合入与客户端切换分别验收。本单仅隔离试点，原 stdio 为默认路径，推广由主人另行授权。托管服务停止后，已批准只读客户端可选择明确回退；写操作失败保持未知结果，人工核对后再决定。

## 风险与失败模式
来源、令牌及池键校验失败拒绝访问；客户端断连不解释为工具取消，保留后台工具的实际结果语义。无状态 HTTP 不保留会话流、审批或用户私有状态，慢调用占用独立线程且响应时间仍受 API 客户端超时控制。身份为持池令牌客户端声明，不充当外围真实用户认证。任何错误均显式返回。

## 生产门禁
生产 DDL/DML、依赖升级、角色配置切换和运行时控制均不在本次授权内。现有服务、配置、数据与白名单保持原样。
