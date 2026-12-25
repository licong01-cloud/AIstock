# AIstock 项目开发规范 v1.5

> 版本：1.5
> 更新日期：2026-12-25
> 状态：唯一人类可读开发规范
> 权威文件：`docs/standards/aistock_development_standard_v1.5_20260523.md`
> 机器派生目录：`docs/standards/aistock_development_standard_v1.5_20260523.yaml`
> 历史材料：`docs/standards/archive/`

## 1. 权威边界

本文统一定义 AIstock 的开发、测试、交付和生产 aftercare 规则，适用于 backend、frontend、数据管线、QE/RD-Agent、Paper Trading、交易接入、脚本、文档和 Agent 工作流。

- 本文是唯一规范源；同主题文档、quickstart、Codex skill 和 Claude command 只提供场景入口或操作说明，并引用本文。
- YAML 是本文的机器派生目录，用于扫描和流水线；规则含义以本文为准，稳定 rule ID 供工具引用。
- 规范路径保持稳定。修订直接更新本文和同版本 YAML，历史由 Git 和 `docs/standards/archive/` 保存。
- `docs/standards/README.md` 只维护权威入口和场景路由。
- 规则变更与对应测试在同一 PR 中提交；仅当 `.codex/**` 或 `.claude/**` 客户端入口发生变化时，合入后才由单一 owner 执行一次 `install-client` 同步。

**机器目录摘要一致性：** 人类可读 Markdown 是唯一规范权威，YAML 的 `source_sha256` 只证明机器目录对应当前 Markdown。任一规范文件进入 changed-files 范围时，既有 changed-files guardrail 必须按 UTF-8/LF 规范化计算摘要并在本地 fail-closed；失败输出一次 expected digest 和修复提示。该检查前移远端既有一致性测试，不新增 rule/control、runner job、测试矩阵、人工审批或第二份规范。

## 2. 统一执行流程

### 2.1 任务分流

1. 从 `aistock-task-router` 进入，选择且只选择一个任务 lane：BUG、feature、docs、merge aftercare、read-only triage 或 validation delegation。
2. BUG 使用 `scripts/aistock_issue_workflow.py`；非平凡 feature 使用 `scripts/aistock_feature_workflow.py`；其他任务使用对应 skill/command。
3. 先读取项目记忆、任务卡和 Context Pack 中与当前任务直接相关的内容，再按精确符号或 CodeGraph/UA 引用定位代码。
4. 上下文压缩或重启后使用 `resume` 和 task-card digest 恢复，只有摘要变化或证据缺失时才重新读取规则文件。

### 2.2 工作空间和范围

1. 非平凡 feature、BUG 和流程规范变更从最新 `origin/main` 创建 task branch 与独立 worktree。
2. `F:\Dev\AIstock` 作为同步和运行基线；实现发生在 `F:\Dev\AIstock_worktrees\<task>`。
3. BUG JSON 与 GitHub Issue 在同一工作流同步，`allowed_write_scope` 在编辑前确定；范围变化先更新登记信息，再继续实现。
4. 每个提交只包含当前任务文件；发现并发写入或远端分支意外移动时保留现场并交由用户决定。

### 2.3 实现和证据

1. 先明确期望行为、直接受影响模块、风险级别、验收条款和最小验证矩阵。
2. 实现沿用现有服务边界、配置来源、数据语义和 UI 设计系统；受保护资产通过其正式版本、迁移或服务入口变更。
3. 失败返回结构化错误或 `partial/failed`，日志包含输入摘要、失败阶段和复现线索。
4. PR 证据记录 changed files、直接测试、scope check、生产依赖门禁和剩余风险。

#### 2.3.1 控制效果、阶段与计数

1. 每个稳定控制 ID 在机器目录中只出现一次。`rules` 保存可自动扫描或已有机器入口的控制；`manual_review_controls` 保存纯人工控制或组合人工验收，组合人工验收可以引用已有 machine evidence，但禁止宣称其人工语义已被自动化，也禁止为同一 ID 建立第二份记录。
2. 每个控制明确记录 `effect` 和 `enforcement_phase`：
   - `block` 只阻断该控制适用的任务类型、文件范围和阶段，不升级为全任务或全仓门禁；
   - `warn` 产生可见警告和修复建议，但不阻断当前阶段；
   - `advisory` 只提供效率或执行建议，不进入完成、PR、合入或运行时判定。
3. `enforcement_phase` 使用 `changed_file_scan`、`task_planning`、`interactive_execution`、`pr_readiness`、`issue_lifecycle`、`design_delivery`、`standard_change`、`production_activation` 或 `release_deployment`。条件控制在不适用时记为 `noop`，禁止伪装成 pending gate。
4. CI job、页面 check、测试计划和门禁分别计数。skipped job、warning、advisory、delegated plan、诊断 evidence publisher 和 telemetry collector 都不是合并硬门禁。
5. 失败证据发布器保持 best-effort、可见和可审计，但禁止成为 `CI verdict` 的依赖或用自身故障覆盖真实测试结论。分支保护与自动合入器只消费绑定当前 PR HEAD 的稳定 `CI verdict`；PR Quality、Semgrep、密钥泄露与危险 workflow 检查作为该 verdict 内部的 fail-closed steps 执行，不再发布或等待重复合入上下文。CodeQL 属于 Nightly 安全扫描而不是 PR 合入门禁，其排队、失败或 runner 状态不得阻断白天 PR 合入。
   Nightly 的 actionable 故障登记延期（例如 `deferred_registry_pr_capability`）必须在每个对应 Issue 持久化本地流水线 intake 角色、受影响模块、绑定 run/commit/fingerprint 的证据、未认领状态及精确接手命令，并在原汇总 step 显示 warning/摘要。成功发布 Issue 或步骤退出 0 不等于 BUG 已登记、已认领或已修复；本地 intake owner 复用正式 promotion 流程，在该 Issue 同步认领和登记结果，再交回模块 owner。认领记录仅作追溯，不是新增授权、前置验证或人工审批。已有 BUG 链接标为 `registered_not_fixed`，不得误报修复完成。重复发生时沿用同一 Issue，不扩大 Actions 权限、不新增 PR 门禁、审批或全仓扫描，也不因登记延期重跑无关测试。
6. 共享 runner 的 PR/push workflow 必须按 workflow 与 PR/ref 配置 `concurrency`，并对同一目标启用 `cancel-in-progress: true`；新 commit 发布后，旧 commit 的 queued/in-progress run 属于 superseded 诊断状态，不得继续占用 runner 或要求人工重新授权。
7. PR 失败诊断优先使用原失败 job 日志和 `GITHUB_STEP_SUMMARY`。禁止为报告、评论或重复上传证据单独排队一个 runner job，也不得让这类诊断额外下载 `upload-artifact`、`download-artifact` 或 `github-script` action；default-branch 的正式故障登记仍由独立 fail-closed workflow 负责。

### 2.4 PR、合入和 aftercare

1. PR 前运行本任务的最小本地 gate，并执行 BUG `finish --plan-only` 或 feature design validation。
2. CI 只执行变更模块的必要计划和全仓通用轻量检查；深度回归由 Validation Center/CI/nightly 去重执行。
3. 合入后同步 BUG/GitHub 状态、根目录 `main` 和已授权的 task worktree/branch；客户端入口未变化时明确记为 `noop`，只有 `.codex/**` 或 `.claude/**` 变化才进入单一 owner 的客户端同步流程。
4. 生产 DDL、依赖安装、运行时激活分别报告为 `noop`、`applied_and_verified` 或 `pending`；代码合入与运行时激活是两个独立结果。
5. 授权按动作和目标独立判断，但不按消息次数拆分。同一条用户指令可以明确打包源码合入、精确命名的 source worktree/local branch/remote branch cleanup，以及已通过 DEV 验证的具体生产目标与 migration；授权包完整时，合入后直接继续这些已授权动作，禁止再次索要同一授权。
6. 裸 `merge` 授权仍只覆盖源码合入和必要 BUG/metadata 同步，不推导 cleanup、DDL/DML、依赖、激活、进程控制或删除。打包动作逐项执行和报告；某一项前置条件失败只阻断该项，不伪造成功，也不扩大其他授权。
7. 仅修改 `tests/aistock_validation/bugs/**` 的 close-sync metadata push 不重复运行源码 CI、Semgrep 或 CodeQL analyze；只发布分支保护所需的稳定轻量 no-op verdict。source PR 已完成的质量判定和 commit-bound receipt 仍是权威证据。
8. 合入时 GitHub 尚未发布 required checks 或检查处于 queued/pending，workflow 使用短时、有上限的轮询；检查失败或轮询超时仍 fail-closed，但禁止把瞬时未发布状态转化为人工重复授权或无限 watch。
9. merge finalizer 在 runtime/client 推断前先幂等同步 canonical `main` 到已验证 merge commit；相同输入可安全重试，旧 root snapshot 不得触发业务窗口重新执行或抢占客户端 owner。
10. source PR 创建和 close-sync PR 创建遇到 GitHub GraphQL/TLS/EOF 等传输错误时，只允许对已推送且 SHA 已验证的 head 使用一次 REST 创建或读回；先查询同 head 的现有 open PR，创建后再次校验 head/base。权限、参数、冲突或策略错误不得降级，也不得重复创建 PR 或要求用户重新授权。
11. **退场独立 `close-sync` 仪式方向**：离线、CI、UI 与脚本类 BUG 直接在源 PR 中通过 `Closes #<id>` 关单；需要生产重启生效的运行态 BUG 在用户完成 `8001` 重启后批量关单，不再为单个 BUG 派生独立 `close-sync` worktree 与 PR（上述精益化不弱化 `OWNER-FINAL-04` 全局 PIT、`OWNER-FINAL-05` 唯一 `TWAP`、账本/资金守恒与生产隔离四条核心红线）。

<a id="rule-auto-review-delivery-001"></a>
### 2.4.1 [AUTO-REVIEW-DELIVERY-001] 自动审核、修复和源码交付

1. 所有 BUG 修复和代码修改完成后，由当前执行 Agent 自动进行正确性审核和完整性/回归审核。检查真实调用、边界、异常、兼容性、业务语义、需求覆盖、测试有效性及验收合同；在原授权范围内发现问题直接修复并复核受影响部分。最终结论绑定实际交付版本；后续修改使受影响结论失效，不能复用旧 HEAD 的绿灯。自审不冒充独立审核，不自动启动子代理，也不替代分支保护要求的真实审核。
2. 用户已批准本仓库在授权实施任务中默认自动提交、push、创建或更新同一 PR、满足现有条件后合入源码、同步必要 BUG/metadata 和主目录；派生 YAML 的 `agent_execution_defaults.source_delivery` 保存开关、授权引用和动作范围。后续任务的只分析、暂不提交、不创建 PR、不合入等明确限制优先，Agent 在已有任务记录的 `execution_restrictions` 中记录 `analysis_only`、`no_commit`、`no_pr`、`no_merge`；未启用或无授权引用时不推导源码交付授权。CLI 展示策略和执行现有命令，审核与修复由当前 Agent 执行，不能由 CLI 自动声明审核通过。
3. 自动交付继续满足最小本地验证、scope、设计符合性、精确当前 HEAD 的 required CI、分支保护和合入条件，不使用 bypass/admin、不弱化测试或 runtime 合同，不新增独立审批、检查上下文、服务或后台调度器。已有完整授权不重复询问；PR 更新复用同一任务分支和 PR。
4. 失败先恢复失败测试或受影响检查；同一根因连续三次修复尝试无进展时停止空转并报告实际阻断。网络和 runner 故障采用现有有限重试，保留可恢复状态，不盲目重提 PR、无限 watch 或请求重复授权。需要改变需求/设计/业务语义或执行未授权动作时，只澄清缺失决策。
5. 源码交付不授权服务启停、生产 DDL/DML、依赖安装、运行激活、训练、部署或删除；这些动作与结果继续独立处理。运行态 BUG 保留 `fixed_source_pending_user_restart` 等真实状态，源码合入不等于业务验收。
6. 各轮问题、处理结果、最终版本和验证引用只写已有任务记录或 PR；不生成逐轮审核、修复、通过或交付报告。

<a id="rule-independent-code-audit-001"></a>
### 2.4.2 [INDEPENDENT-CODE-AUDIT-001] 无状态异构独立代码审核与两轮收敛

1. **三分级工程 PR 审核分流与无状态实例（不弱化 `OWNER-FINAL-04` PIT、`OWNER-FINAL-05` TWAP、账本/资金守恒与生产隔离四条核心红线）**：
   - **Tier-S（高风险核心路径）**：涉及 PIT、TWAP、交易账本/公司行为、Hub 核心状态机/租约或生产 DB 迁移的 PR（含高风险 T2/T3），在 R0 自审与本地快测通过并推送分支后，**与 GitHub CI 并行**触发 1 轮高严格度无状态只读跨模型审核 `CODE_AUDITOR`（Codex 侧固定拉起全新 `--ephemeral --sandbox read-only` 会话，默认 `gpt-6.3-astra` `high` + `aistock-validation` 最小只读 MCP，或由跨模型 Antigravity 执行独立只读审查；严禁跨任务复用长历史审核窗口）。
   - **Tier-A（轻量工程路径）**：纯前端 UI 微调、CI/扫描/研发脚本、清理 `validation_retired` 死测试、文档/规范同步、运维清理，**免跨模型审核**（本地定向快测 + `l0` + GitHub CI 全绿即就绪合入）。
   - **Tier-Deprecated（计划退场模块）**：如 `rdagent_llm_config`、`v24`、`v25`、`miniqmt_execution_runtime` 等计划退场模块，**冻结非 P0 维护**。
2. **四必审（专抓 CI/CD 盲区）**：① 量化金融与跨时点可变状态语义（未来函数、事后删失分母、涨跌停/停牌/复权/席位/时区与单位边界）；② 状态机、并发竞态、幂等与错误可见性（先调外部副作用后落库、TOCTOU、异常静默吞错或假默认值）；③ 跨模块真实契约（核对 Mock 之外的真实上下游字段、`None/NaN/0/空集` 及共享消费方兼容性）；④ 测试真伪与 `DESIGN-COMPLIANCE-001` 四红线（删掉修复代码测试仍绿判为无效测试）。
3. **四不审（明确禁区）**：① CI/Linter 已覆盖的格式/import/静态报错；② 主观代码审美、命名偏好与等价重构；③ 本次 Diff 未触及且未恶化的存量历史债（仅可单列为 `FOLLOW_UP_IDEA`）；④ 无具体触发路径反例的纯臆测担忧。
4. **反例举证、`0 P0` 单轮收口与两轮硬收敛**：所有阻断项必须附带精确 `file:line`、具体触发输入或并发时序反例及明确验收标准；缺具体反例仅记 `NON_BLOCKING_NOTE`，不阻断合入。**Tier-S 首轮审核若为 `0 P0`，有效 P1/P2 原地修复即可具备合入资格（非回归备注记入 backlog），无需强开 R2/R3；任何轮次的 P0 违例一律阻断。** 存在 P0 时 R1 一次性穷尽全部阻断项并冻结清单；R2 仅核验 R1 冻结清单闭合与 R1→R2 增量改动本身是否引入新 `P0`，严禁移动球门翻旧账。若 R2 仍未通过，立即触发 `AUDIT_ESCALATED` 转交总控/用户仲裁——既严禁自动进入 R3+ 多轮拉扯，也严禁放行带病代码合入 `main`。

<a id="rule-worktree-cleanup-evidence-001"></a>
### 2.5 [WORKTREE-CLEANUP-EVIDENCE-001] worktree 临时证据终结与清理

1. worktree 内的完整测试日志、coverage/XML、Context Pack、PR 草稿、`tmp/**`、任务本地 `var/research_assistant/**`、Python/前端缓存和与 canonical root 内容一致的本地配置只属于临时执行产物；PR、BUG 或 Validation History 已保存与当前 commit 绑定的紧凑结构化 receipt 后，不长期保留这些副本。
2. 正式 receipt 至少保存 schema、receipt ID、commit/merge identity、验证种类或 plan、命令摘要、结果、时间和必要 digest；禁止用完整日志或 ignored 文件目录替代 receipt。Validation Center archive 成功后，worktree 内的源 artifact 立即转为可清理；archive 失败保持可见并阻断该 artifact 的清理，但不覆盖真实测试结论。规则生效前已经 `fixed`/`verified` 的历史 BUG，可用同时包含 PR、fix commit 和非空验证摘要的关闭记录作为一次性兼容终结依据；新记录禁止继续生成这种非结构化 receipt。
3. runtime `post-restart-verify` receipt 在 close-sync 消费前属于受保护证据。close-sync 通过后必须把 expected/observed identity、runtime proof、contract/catalog/probe digest、receipt SHA-256 和 gate 保存为不含响应正文的 durable summary；只有 durable summary 完整时，worktree-local receipt 才可清理。等待用户重启不要求保留 source worktree；后续 receipt 写入 canonical/registry workflow root 并由 close-sync 固化。源码 PR 合入后，source merge finalizer 必须先在 close-sync BUG JSON/PR 中固化 `source_merge_receipt_v1`，绑定 source PR、merge commit 和验证摘要；即使 runtime verification 为 `pending_user_restart`，也可据此独立清理干净且无活动进程引用的 source worktree，close-sync PR 保持打开并等待重启收据。
4. 已明确授权的精确 cleanup 在合入/close-sync 后连续执行，无需再次授权：先重新验证 PR/HEAD、干净状态、活动进程引用和路径边界，再生成 ignored artifact manifest；`transient` 可在同一次 cleanup 内删除，`protected` 或 `unknown` 必须 fail closed。裸 merge 仍不推导 cleanup。
5. cleanup 只能删除 manifest 中已分类且位于目标 worktree 内的精确 transient roots；禁止 `git clean`、通配符删除、越界路径、跟随 symlink/junction 到目标外或在 manifest 漂移后继续。与 canonical root 不同的本地配置、未固化 receipt、未知文件和活动进程引用均阻断删除。
6. 位于整体 ignored 资产树内的运行产物，只有精确分类器验证固定目录、有限且完整的文件名集合、非权威 schema、文件大小上限、无额外文件、无 tracked file、无 symlink/junction/reparse point，并继续通过活动进程引用与 manifest 漂移门禁后，才可标为 `transient`。任一条件不满足仍归为 `unknown`；禁止为兼容单类运行产物而放宽其父资产树。
7. 执行顺序固定为：evidence finalization → ignored/process manifest → transient purge → 普通 `git worktree remove` → local branch delete → remote branch SHA 校验与 delete → 路径/注册/local/remote 四态读回。任一步失败只报告已完成状态并停止后续破坏性动作，禁止伪造 `cleanup_done`。
8. 成功只保存紧凑 cleanup receipt，包括目标 identity、artifact manifest SHA-256、删除类别/数量、四态读回和耗时；完整文件清单仅用于失败诊断，不进入 PR 正文、标准或长期 handoff。
9. cleanup 对同一目标 worktree 只生成一次完整 ignored-artifact manifest；后续分类和删除复用该 manifest，并仅对实际删除的精确 roots 做漂移读回。除 manifest 漂移、路径身份变化或删除失败外，禁止重复遍历整个 ignored tree。
10. 同一次 merge finalizer 内，source 与 close-sync cleanup 可复用已成功完成且没有中间 main 变更的 `fetch origin --prune` receipt，以及各自前序步骤已验证的精确 PR/HEAD receipt；branch remote SHA、目标 worktree、ignored-artifact、活动进程和删除后四态仍逐目标重新验证。root-sync 因 canonical root 脏而 deferred 时，直接复用首次完整阻断 payload 生成提示并执行一次 `sync_root=false` 安全重试，禁止为生成相同提示插入第二次完整 dry-run 预检。
11. 未合入但已被权威替代或用户明确批准废弃的旧分支只能通过独立 `cleanup-superseded` 合同清理，禁止用普通 `cleanup-after-merge`、手工 `git branch -D` 或放宽 merged 判定绕过。命令必须绑定精确 worktree、完整 expected HEAD、授权引用和处置原因，确认没有开放 PR，并且只接受四种权威之一：canonical BUG 的 `fixed`/`verified` 记录与另一已合入 PR/fix commit 完全一致；仓库 `OWNER`/`MEMBER`/`COLLABORATOR` 在绑定同一 branch/HEAD 的关闭未合入 PR 上明确标注 superseded/obsolete/do-not-merge；所有非 merge commit 均与 `origin/main` patch 等价且未合入 merge commit 引入的路径也与主线一致；或按下项合同验证通过的 `reviewed_disposal`。删除前先在 worktree 外持久化 `aistock_superseded_cleanup_receipt_v1`，随后仍执行 clean、ignored/protected/unknown artifact、活动进程、remote SHA lease、manifest 漂移和四态读回；dirty、unknown/protected artifact、HEAD 漂移、开放 PR 或权威读取失败继续 fail closed。独有提交仅能在显式 `reviewed_disposal` 全部验证通过时废弃，绝不伪称已合入。
12. `reviewed_disposal` 用于已有明确后继实现、经用户批准停止交付的旧源码，必须传 `--disposal-manifest` 及 `--disposal-manifest-sha256`。外置 `aistock_reviewed_disposal_v1` 清单绑定 repository、branch、完整 HEAD、实际注册工作树，以及带 SHA256 的授权、引用评审、恢复 bundle 和恢复回执。`aistock_cleanup_authorization_v1` 必须记录真实用户指令、`discard_reviewed_unmerged_branch` 动作和精确目标；`review` 必须为 `DISCARD_AFTER_ARCHIVE`、说明理由并列出已包含于 `origin/main` 的后继 commit。`aistock_disposal_reference_review_v1` 必须记录检查范围、受保护文件哈希及空的剩余依赖，冻结模型动态读取或未知引用仍阻断；仅作来源记录的历史训练路径须保留原件并记录恢复方法。归档必须为无外部 prerequisite 的 v2 Git bundle，包含精确 branch/HEAD；`aistock_bundle_restore_receipt_v1` 绑定该 bundle 哈希、独立对象库恢复后的 HEAD/tree 和完整 fsck PASS。清单、授权及恢复材料须位于目标和 canonical 源码根之外，路径及祖先不得为 reparse/symlink。删除前再次验证 HEAD、开放 PR、清单和全部证据哈希；保留前置回执与恢复材料，继续原有脏文件、资产、进程、远端 lease 和四态保护，不以归档授权修改模型、冻结合同或研究结果。
13. ignored-artifact 预检必须先折叠语义上整根可删除的固有 transient 目录（例如 `node_modules`、Python/测试缓存和 `.next*`），禁止为生成 manifest 逐个列举这些根内的全部文件；只有不能按根安全分类或需要内容约束验证的目录才做定向展开。折叠 inventory 仍须记录根级 manifest digest，并在 purge 前后使用相同范围重新读取；tracked file、protected/unknown artifact、symlink/junction/reparse point、内容上限与 schema 校验不得因折叠而放宽。

## 3. 风险与工作量分级

### 3.1 质量严重度

| 等级 | 适用风险 | 处理方式 |
|---|---|---|
| P0 | 交易、资金、回测结论、资产完整性、生产隔离 | 修复当前风险并提供直接安全证据后进入合入流程 |
| P1 | 数据完整、可复现、长期稳定、流程一致性 | 在当前模块完成修复和回归证据 |
| P2 | 性能、可维护性、UI 可读性、覆盖率趋势 | 以 warning、模块计划或同模块重构处理 |
| P3 | 命名、注释、局部风格 | 在相关改动中顺手改进 |

### 3.2 任务执行级别

| 等级 | 典型任务 | 本地验证 |
|---|---|---|
| T0 | 文档、配置说明、registry 或客户端入口小改 | 解析/格式、直接 contract、`git diff --check` |
| T1 | 单模块低风险 BUG | changed-file 检查、直接 fix-point 测试、模块 L0 |
| T2 | 多文件或高风险单模块变更 | T1 加关键不变量、接口或 fail-closed 测试 |
| T3 | 跨模块、架构、生产关键路径 | 设计验收、依赖模块计划、委托深度验证 |

严重度描述业务后果，任务级别描述执行成本。工作流根据 changed files、所有权、层数和生产影响选择最轻且足够的级别。

## 4. 测试和验证路由

### 4.1 changed-file 路由

1. changed files 先映射到 `file_ownership.yaml` 和 `module_registry.yaml`，再从 `test_plans.yaml` 选择该模块的 required plan。
2. 功能或 BUG 的直接测试覆盖实际修改点、关键分支和失败语义；测试在修复前应能暴露问题，在修复后证明预期结果。
3. 通用 gate 仅包含真正跨模块且成本低的检查，例如编译/静态检查、scope、catalog integrity 和 `git diff --check`。
4. 其他模块的测试只在存在明确依赖边、共享契约变化或跨模块验收条款时加入，并在证据中说明原因。
5. 同模块、同风险、同验证链的 issue 可批处理，保留每个 issue 的提交映射与关闭证据。
6. 所有权只决定责任模块，不等于该模块全部测试均适用。一个模块登记两个及以上非 `l0` required plan 时，必须通过 plan 的 changed-file/layer/ownership-rule 适用条件区分；后端、前端、阶段、MCP 与 DEV 数据库计划只消费各自直接契约，混合修改取适用计划并集。
7. DEV 数据库计划只由 repository、SQL、migration、事务、数据库调用契约或其直接 DEV 测试触发；普通服务计算、只读编排、文档和 Skill/command 不得继承 DEV 写库要求。

### 4.2 本地验证预算

1. 本地循环先运行失败 nodeid、`pytest --lf` 或最小 contract smoke；行为稳定后运行一次最终小矩阵。
2. 超过任务卡命令预算、约 30 分钟，或需要 UI/API/business-flow/跨模块深度覆盖时，使用 Validation Center/CI/nightly。
3. nightly 对当天合入变更按模块和计划去重，返回紧凑 receipt；PR 只记录直接相关的通过证据和委托计划。
4. 过期、重复、只验证实现细节或与模块无依赖关系的测试从 active plan 移除或归档。
5. workflow receipt 分别记录 active repair、local validation、runner queue、PR CI、merge/aftercare 的已知耗时；无法直接观测的阶段保持 `not_recorded`，禁止把相邻事件间隔伪装成代码开发时间。RTK telemetry 只消费调用方已提供的使用/回退信息，不额外探测或形成门禁。
   pytest 执行统计复用 `scripts.ci_plan_coverage`，记录实际墙钟/测试阶段耗时、执行数及用例集合摘要；只有源码 HEAD、预构建环境指纹、计划、调用参数和用例集合均相同时才报告重复成功运行候选。PR CI 自动记录；本地/nightly 可通过该插件与 `AISTOCK_CI_TEST_COLLECTION_RECEIPT` 或 `AISTOCK_TEST_METRICS_RECEIPT` 接入，缺失数据保持未知，不宣称覆盖所有窗口。统计失败只告警，不替代真实测试结果，不自动复用或跳过测试，也不新增门禁、独立 job 或全量历史扫描。
6. 同一计划在一个交付周期只进入一个权威执行阶段：本地仅保留 `l0`、changed-file/scope 和直接 fix-point；可在预构建 runner 执行的模块计划由 PR CI 一次完成；DEV/人工计划作为外部 pre-merge receipt；完整覆盖率、UI/business-flow 与跨模块深度回归由 nightly 去重执行。禁止为了取得 PR 前本地 receipt 重跑 CI 将要执行的完整模块套件。
7. 阶段计划不得嵌套全模块回归或全局 catalog gate；全模块回归和 catalog integrity 在各自权威计划中各执行一次。全局 warning 只影响其自身 catalog 结果，不得把已通过的无关业务 session 改判为失败。
8. 测试债务的真实比例检查按 changed files 的 primary owner 触发，包含该 owner 的生产/测试删除；不因仅有 impact_modules 关联、普通文档或无关 catalog 修改而要求验证另一模块比例。预算引擎本身变更运行其直接合同，Nightly 在所属权威计划保留完整预算回归；catalog integrity 不嵌套真实模块比例断言。保留诚实的生产分母及既定 30% 上限，不通过重命名归属、虚增分母或跳过相关检查规避。
9. **并行验证与进程内测试默认**：本地定向快测通过并推送分支后，Tier-S 跨模型审核与 GitHub CI 并行触发，不串行等待 CI 结束后再启动审核。集成验证默认采用快速进程内 `TestClient` / temp-SQLite；仅在测试进程生命周期或端口绑定时派生隔离 HTTP 子进程端口（`8766/8767/8011`），废止生产库 SHA 快照仪式。

### 4.3 测试价值标准

有效测试至少满足一项：

- 证明用户可观察行为或批准的验收条款。
- 证明业务不变量、数据口径、失败语义或安全边界。
- 保护稳定 API、schema、artifact 或模块间契约。
- 复现真实 BUG，并能区分修复前后的行为。

测试名称、fixture 和断言应表达业务原因；仅重复实现、恒真断言、无依赖跨模块运行和已废弃流程不进入 active gate。

## 5. Feature 和设计验收

<a id="rule-feature-workflow-001"></a>
### 5.1 [FEATURE-WORKFLOW-001] 分级设计流程

- F0 使用轻量 Feature Card；F1 使用单模块设计；F2 使用跨模块或生产关键架构设计。
- F0/F1/F2 保持稳定的 `Design Acceptance Index`，实现条目引用代码、测试和运行证据。
- PR 前运行 `python scripts/aistock_feature_workflow.py validate --design <path> --tier F0|F1|F2`。
- 用户批准的范围变化先更新设计与验收索引，再进入实现。

<a id="rule-design-compliance-001"></a>
### 5.2 [DESIGN-COMPLIANCE-001] 四项设计符合性检查

完成、请求合入或报告验收通过前逐项确认：

1. **禁止简化交付**：禁止把未批准的简化版、子集版、POC、占位、mock-only 或 partial 实现声明为完整交付。
2. **禁止静默错误**：禁止吞掉错误、伪造成功、用默认值掩盖失败或以空结果冒充完整结果。
3. **禁止改变业务逻辑**：禁止改变经批准设计、验收标准和用户需求定义的业务语义；批准后的范围调整同步回设计。
4. **禁止私增门禁审批**：禁止私自增加设计之外的门禁、审批、人工确认或发布阻断；必要的新控制先说明成本、风险和替代方案并取得批准。

验收矩阵格式：`设计/需求条款 -> 实现位置 -> 测试/API/UI/DB 证据 -> 结论`。未完成条目明确记录 gap、影响和下一步。

<a id="rule-design-main-001"></a>
### 5.3 [DESIGN-MAIN-001] 设计交付

详细设计包含测试方案、结果验证方法和可合入标准。验证通过后通过独立分支和 PR 进入 `main`，并在需要时由后续 feature/BUG 实现引用。

## 6. 工程和业务执行规则

<a id="rule-arch-wsl-001"></a>
### 6.1 [ARCH-WSL-001] Worker artifact 边界

Windows backend 通过 worker API、AIstock-owned artifact store、入库 payload 或带 manifest 的 artifact URI 获取 WSL/远端产物。worker 内部脚本、文档示例和测试 fixture 由各自运行环境管理。

<a id="rule-prod-port-001"></a>
### 6.2 [PROD-PORT-001] 生产端口隔离

开发与验证使用 backend `8011/8012`、frontend `3011/3012`。生产 `8001/3000/19080` 的启动、停止和重启在用户明确授权后单独执行并记录结果。

<a id="rule-prod-ddl-001"></a>
### 6.3 [PROD-DDL-001] Production DDL gate

数据库 DDL 和 DML 先在现有 DEV 数据库完成验证。验证环境沿用该 DEV 数据库；生产库备份、导出或快照属于独立运维事项，不是 migration 前置门禁。生产 DDL/DML 在用户明确授权具体生产目标和 migration 后执行；该授权可以与 merge/cleanup 写在同一条指令中，完整授权包不需要合入后二次确认。执行顺序必须是 DEV receipt 已通过、不可变 merge commit 已确认进入目标分支、生产 target preflight、DDL/DML apply、前后 schema/comment 回读及 API/scheduler smoke。DEV 验证、生产授权、merge commit、迁移执行和回读校验分别记录；任一前置条件失败时仅将生产项记为 `blocked`/`pending`，不回滚或隐瞒已完成的源码合入。无 schema 变化时 `production_ddl_gate=noop`。

<a id="rule-err-fallback-001"></a>
### 6.4 [ERR-FALLBACK-001] 错误可见性

异常路径返回结构化错误、业务异常或 `partial/failed`；Parser 汇总缺失字段，UI 展示错误码、原因和修复建议。该规则执行 5.2 的“静默错误”检查。

<a id="rule-trading-fallback-001"></a>
### 6.5 [TRADING-FALLBACK-001] 交易和回测语义

Paper Trading、QE、HMM 和执行算法在分钟线、pre_close、limit、suspend、模型上下文或 coefficient 缺失时进入明确失败状态。显式降级模式需配置可见、日志可审计、测试覆盖且保持批准的业务语义。

<a id="rule-config-hardcode-001"></a>
### 6.6 [CONFIG-HARDCODE-001] 配置来源

路径、端口、worker 地址、artifact root、数据库连接和密钥来自显式请求、配置、环境变量、DB catalog 或 manifest。effective config 在 QE/Paper/回测前展开并持久化，密钥通过受控 secret 来源提供。

<a id="rule-qe-artifact-001"></a>
### 6.7 [QE-ARTIFACT-001] Artifact manifest

QE/RD-Agent/Qlib 产物记录 `artifact_id/type/uri/storage_tier`、hash、size/row_count/schema、时间、来源任务/loop、producer、quality status 和 missing sections。数仓保存独立于 runtime DB 与 worker workspace 的可追溯副本。

<a id="rule-ui-rawjson-001"></a>
### 6.8 [UI-RAWJSON-001] 操作员业务视图

操作员 UI 使用中文业务标签、表格、卡片、图表、错误态和缺失原因；raw JSON 作为可选高级调试视图。

<a id="rule-ui-design-system-001"></a>
### 6.9 [UI-DESIGN-SYSTEM-001] UI 设计基准

新增 UI 沿用已批准的 shadcn-style operator shell；Research Assistant 使用 assistant-ui conversation primitives。旧 Paper v2 样式只服务其现有范围，跨模块复用通过公共组件和设计 token 实现。

<a id="rule-resource-timeout-001"></a>
### 6.10 [RESOURCE-TIMEOUT-001] 资源生命周期

HTTP、subprocess、DB 长查询和批处理设置 timeout、取消、日志、退出码和资源释放；长任务提供 heartbeat、状态持久化与幂等恢复。

PR check watch、已完成 Actions run/job/log 诊断和 last-green 定位在 GraphQL/`gh run` 遇到 TLS、EOF、schannel、连接重置或超时时，先执行固定次数重试，再改用等价 GitHub REST endpoint；PR check 绑定 REST 回读的精确 HEAD SHA，Actions jobs 超过单页上限时 fail-closed。权限、策略、输入、404 或其他非传输错误不得改写成网络恢复。REST 与 GraphQL 都失败时返回结构化 unavailable/deferred 结果，不要求重新授权、不启动第二个 workflow、不循环重试。

对同一任务已登记的 OPEN source PR，`run --mode pr` 先完成实际任务 HEAD 的 finish/收据校验，再通过 REST 核对本仓库、精确 branch/base 和旧 HEAD 为新 HEAD 的祖先；push 前同步生成的 PR body，避免 synchronize 事件固化旧收据。相同 HEAD/body 不重复写入；远端已是精确 task HEAD 时不重复 push，不重建已知 PR，也不因此重跑已完成的同 HEAD CI。更新传输结果不明时只作有限只读回查，不盲目重试 PATCH；身份漂移、外仓库或非祖先拒绝覆盖，保留已有状态。新 HEAD 始终需要自己的必需 CI，不得复用旧 HEAD 的绿灯。新任务没有已登记 PR 时仍走既有创建路径，不增加额外发现扫描、锁、安装或人工授权。

<a id="rule-db-comment-001"></a>
### 6.11 [DB-COMMENT-001] 数据库语义

新表和字段随 migration 提供 `COMMENT ON TABLE/COLUMN`，说明业务语义、单位、来源、可空与质量语义；JSONB comment 包含 schema/version/source/quality 约束。

<a id="rule-root-pollution-001"></a>
### 6.12 [ROOT-POLLUTION-001] 根目录归属

根目录保存稳定入口和顶层配置。一次性文件进入 `debug_tools/<module>/<date_or_issue>/`，临时输出进入 `tmp/`，可复用业务工具进入 `scripts/`。

<a id="rule-script-location-001"></a>
### 6.13 [SCRIPT-LOCATION-001] 脚本归属

诊断脚本提供输入摘要、复现命令、非零失败退出码和写入型 dry-run；重复使用的脚本升级为 `scripts/` 或 service 并补直接测试。

<a id="rule-doc-location-001"></a>
### 6.14 [DOC-LOCATION-001] 文档归属

规范位于 `docs/standards/`，设计位于 `docs/architecture/`，分析位于 `docs/analysis/`，运维位于 `docs/operations/`，用户说明位于 `docs/user_guides/`，验证历史位于 `tests/aistock_validation/history/`。同主题保留一个主文档，其他文件引用主文档。

<a id="rule-doc-minimum-001"></a>
### 6.14.1 [DOC-MINIMUM-001] 最小文档默认

1. 除用户明确要求外，不新增非必要说明文件：若不生成该文字/文件仍可完整执行、验收、复现、恢复和交接，就不生成。分析、问答、只读排查和状态检查直接在对话回答；普通 BUG/维护复用 BUG/Issue、PR 和必要回执，额外计划、过程、审核、总结和完成报告默认零份。不因复杂、阶段切换、换窗口或成功而自动叠加文档，也不为少写文档增加审批或审计报告。
2. 一个事实保留一个权威载体；优先更新已有相关段落，其他位置用引用。功能设计复用已有权威设计，必要新设计只保留一份，验收矩阵可放同一文件；保持 F0/F1/F2、Design Acceptance Index、逐项验收和证据完整，不以最小文档绕过设计，也不另建重复 Feature Card/验收文件。
3. 机器必需的 BUG、state/events、数据身份、manifest、冻结研究约束、验证/运行态回执与负面或 UNKNOWN 证据不属于可删除的说明副本；最小化重复字段和响应正文，但不能损害恢复、审计、科学复现或业务合同。完整日志按既有证据生命周期保留，默认不重复读入上下文。
4. 任务卡是默认日常视图；Context Pack Markdown 按需生成，PR 正文只在实际消费时生成并更新同一文件，复盘 Markdown 默认不落盘。跨窗口先使用已有任务状态和恢复摘要，无法承载必要下一步时才保留一份持续更新的短交接，不创建 plan/findings/progress/review/summary/handoff 成套文件或叙述性版本快照。
5. 最小范围按用途和语义确定，不用固定行数/token 上限截断必要内容。已有规范按摘要变化和任务相关性读取，成功命令使用紧凑输出；历史文件不因本规则生效自动删除。用户明确要求的文档按指定范围交付。
6. **废止冗余索引与 `<= 25` 行回执上限**：废止独立 `DELIVERY__*.md` 索引文件以及针对小设计补丁的全文拷贝重写（`v1.1/v1.2/v1.3`），小补丁统一采用原地 diff 或 `<= 80` 行补丁附录；所有执行/完成回执（`REPORT__*.md` 与 `AGENTS.md` Completion Report）硬上限 `<= 25` 行（仅保留 branch/PR、HEAD/Merge SHA、CI 状态、Tier-S 审核结论（如适用）与生产门禁标记）。

<a id="rule-memory-dataframe-001"></a>
### 6.15 [MEMORY-DATAFRAME-001] 数据规模边界

大 CSV/parquet/pickle/H5/Qlib 读取使用 columns、date/symbol range、chunk/batch 或明确容量评估；cache 提供 max size、TTL、clear 或生命周期；长任务记录规模和阶段耗时。

<a id="rule-algo-complexity-001"></a>
### 6.16 [ALGO-COMPLEXITY-001] 算法复杂度

多维量化循环和大表 join 记录 key 唯一性、输入规模、行数上界与 row-explosion 风险，并选择向量化、预聚合、分块或数据库过滤方案。

<a id="rule-debug-failfast-001"></a>
### 6.17 [DEBUG-FAILFAST-001] 诊断失败语义

诊断工具沿用结构化错误、上下文日志和非零退出码，并对写入或清理动作提供明确目标、dry-run 与确认文本。该规则执行 5.2 的“静默错误”检查。

<a id="rule-issue-github-sync-001"></a>
### 6.18 [ISSUE-GITHUB-SYNC-001] Issue 双向登记

正式 BUG 由工作流分配 `BUG-NNN`，同步创建或关联 GitHub Issue，并在 BUG JSON 保存 `github_issue_number/url`、scope、验证计划和生产 gate。未确认候选保留在 candidate/tmp 区。

合入与 close-sync 的关键 GitHub 读取优先使用有界 GraphQL 查询；仅当错误被识别为 TLS、EOF、timeout、connection reset 等传输故障时，必须自动切换到同一仓库、同一 PR 编号的 REST readback，并逐项校验 `merged`、完整 source head SHA、完整 merge commit SHA、`merged_at` 和 canonical PR URL。HTTP 权限错误、PR 未合入、身份缺失或不一致继续 fail closed。兼容参数 `--skip-github-check` 仅表示跳过 GraphQL 并直接执行上述精确 REST 校验，不得生成 `checked=false/merged=true` 的无证据结论，也不得跳过 Issue 的 reopen/close/comment/label 同步。

<a id="rule-rdagent-release-identity-001"></a>
### 6.19 [RDAGENT-RELEASE-IDENTITY-001] RD-Agent 不可变发布身份

RD-Agent 源码合入与运行部署是两个独立结果。部署只接受已合入目标分支的 merge commit，并从 clean checkout 构建以 merge SHA 命名的不可变 release；部署前验证 repository、merge SHA、Git tree 和 manifest，验证通过后原子切换 `current` 指针。禁止向 dirty root、生产 root 或 `main` checkout 执行逐文件 `Copy-Item`、文件级 checkout、archive 解包或其他源码 overlay；发现 dirty source、未合入 HEAD、commit/tree/manifest 不一致或 release builder 未实现时显式失败，不回退文件级 overlay。

RD-Agent 运行状态统一写入 repo 外的 `RDAGENT_STATE_ROOT`，覆盖 QE workspace、日志、scheduler JSONL、MLflow、registry、cache、history、artifact CAS 和 QELT outbox；源码/release 目录只保留 Git 管理的代码、模板和 manifest。生产运行缺少显式 `RDAGENT_STATE_ROOT` 或状态路径落入源码/release 目录时阻断启动，不使用 repo-relative 或 `Path.cwd()` 静默回退。

每次部署生成独立 receipt，至少记录 repository、merge SHA、tree hash、manifest hash、release path、node、时间、执行者、部署前后运行路径和 rollback target。源码合入、release 构建、部署、重启、运行验证和回滚分别报告；回滚通过不可变 release 指针切换，不修改 release 内容，也不新增数据库导出、备份、研究审批或业务门禁。

<a id="rule-tool-rtk-001"></a>
### 6.20 [TOOL-RTK-001] RTK 输出压缩

交互开发窗口对 RTK 已支持且预计产生高输出的命令必须使用 `rtk git`、`rtk gh`、`rtk rg`、`rtk pytest`、`rtk ruff`、`rtk tsc`、`rtk npm`、`rtk playwright` 等实际存在的包装。`nox` 当前没有专用 wrapper，使用原始 `python -m nox` 或一次可见的通用回退；禁止在规范、skill 或提示词中虚构 `rtk nox`。只有目标调用不受支持、RTK 不可用、诊断需要精确原始输出，或包装器首次执行失败/改变语义时才直接回退，并用一句话记录原因；禁止为同一能力重复探测。未受信任的项目自定义 filter 只是不加载该 filter，不影响继续使用 RTK 内置包装；禁止任何窗口自行执行 `rtk trust`。RTK 缺失或回退产生可见警告但不阻断任务、PR、合入或 CI；CI 使用原始确定性命令且不安装 RTK。workflow 仅消费调用方已有的 `rtk_used/version/fallback` telemetry，缺失时记录 `not_recorded`，不新增探测命令或门禁。

<a id="rule-backend-restart-ownership-001"></a>
### 6.21 [BACKEND-RESTART-OWNERSHIP-001] 后端重启所有权

用户后端的启动、停止和重启默认且持续归用户所有。BUG 修复、feature 实现、验证委派、CI、合入、close-sync、aftercare 或 cleanup 均不构成进程控制授权；Codex、Claude、Cursor、CLI、子代理、Validation Center 和其他窗口的后端进程控制权限保持为 `false`。只有用户针对本次任务和明确 target 单独授权时才可执行。issue workflow 的统一 subprocess 入口必须拒绝用户后端进程控制命令，changed-file guardrail 同时扫描直接命令和 restart helper 调用；workflow 只输出 catalog runbook，不消费重启授权。runner-owned 临时后端仅能在隔离端口、显式生命周期标记和本次验证范围内由 runner 管理。frontend 激活、客户端 reload、数据库迁移与后端重启分别建模和报告。

<a id="rule-bug-restart-effective-001"></a>
### 6.22 [BUG-RESTART-EFFECTIVE-001] BUG 重启后立即生效

所有影响 backend、worker 或 scheduler 运行时的 BUG 修复必须写入 Git 管理的持久来源或受控 migration/config；只依赖当前进程 monkey patch、热加载、手工缓存或未追踪文件的实现记为失败。task card 通过实际 changed files 和 runtime target catalog 的 `source_globs` 生成 lazy `runtime_contract`；显式字段只能补充或加强推断，不能降级实际影响，schema、target 集、持久化类型和位于 `docs/operations/` 的真实 runbook 不一致时 fail closed。catalog 通过 `source_role_rules` 声明结构化非运行时源码边界，不得持续为同类离线工具堆积逐文件例外：`scripts/` 下 Python/PowerShell 默认属于离线 operator/tooling，但更具体的 runtime target 仍优先；`backend/services/` 只允许精确文件或限定在单一 service 目录且具有明确文件名前缀的窄文件族，未命中的 backend Python 继续按运行时 fail closed。runtime target 与 source role 同时匹配时按精确路径、有效字面范围及通配符数量比较具体度；同等具体度冲突记为 `unknown`，禁止静默降级为非运行时。当前单 receipt 模型遇到多 runtime target 或 runtime BUG batch 时要求拆分为单 BUG 流程。PR 前 fresh-process 证据写入 BUG JSON 和 PR body；runtime 源码 PR 只使用 `Refs` 并保持 Issue 打开。合入后由 workflow 输出 catalog target、operator runbook、预期 identity 和只读 smoke 引用，并先在 close-sync BUG JSON/PR 中固化与 source PR/merge commit 绑定的 `source_merge_receipt_v1`；该 receipt 只证明源码验证和 runtime pending，不能替代重启验证。用户完成重启后运行 `post-restart-verify`；probe 必须限定在 catalog origin，receipt 不保存响应正文，并绑定 runtime contract、catalog、完整 health/identity/业务 smoke 以及需要时的 DB readback digest，close-sync 逐项验证后才能标记 verified。等待用户重启期间状态为 `fixed_source_pending_user_restart`、`runtime_identity_match=pending`，GitHub Issue 保持打开；源码合入和已授权的 source cleanup 可独立完成，并分别保留其真实状态，close-sync PR 在重启验证前保持打开。runtime target catalog 缺失、冲突、probe/receipt 不完整或 close-sync worktree 未同步最新 `origin/main` 时显式阻断验证。

## 7. 上下文、批处理和生产依赖

<a id="rule-ci-environment-parity-001"></a>
### 6.23 [CI-ENVIRONMENT-PARITY-001] CI/Nightly 高效、预构建且 fail-closed

backend、frontend、Go、workflow validation、PR quality 和安全扫描等 CI 验证必须在预构建的 Windows self-hosted runner 上执行；运行前只允许执行环境身份、版本指纹和工具可用性检查。CI 禁止 `actions/setup-*`、`pip/conda/mamba install`、`npm ci/install`、`go mod download` 以及任何隐式依赖安装。环境缺失、指纹漂移或工具缺失时必须 fail-closed 并报告 `environment_mismatch`，不回退到 GitHub-hosted Linux、生产 `AIstock` 环境或临时安装环境。该规则是执行环境约束，不增加业务测试或人工审批。

Windows runner 容量使用两个隔离 identity、工作目录与安全权限角色：普通 PR/模块验证使用 `aistock-ci`，CodeQL 与 Code Intelligence 额外要求 `aistock-ci-security`。普通 runner 只注册 `aistock-ci`，不得注册安全标签；安全 runner 同时注册 `aistock-ci` 与 `aistock-ci-security`，在没有安全作业时可领取普通 CI，避免空闲容量与普通 PR 长队并存。安全作业仍只能由安全 runner 领取，普通 CI 不获得安全权限；该共享标签不得重新引入逐 PR CodeQL/安全扫描。两个 identity 必须使用独立安装目录与独立 `_work`；只允许共享经 fingerprint/hash 校验的只读 Conda 环境、Git object mirror 和安全工具缓存，禁止复制 runner credential、工作目录或运行态日志。单机默认总并行度为 2，增加更多实例前必须重新给出 CPU、内存、磁盘与现有业务负载证据；若安全定时任务到点时安全 runner 正在完成普通作业，允许安全任务有限排队，不得取消已领取的普通作业。角色拓扑只由一次快速 policy/health receipt 验证，不得拆成逐 evidence job、人工审批或新的业务门禁。

两个 Windows runner identity 必须在注册时使用 `--disableupdate`，并由独立版本号与 SHA-256 固定的本地安装包进行受控维护；禁止在 PR、Nightly、CodeQL 或 Code Intelligence 作业领取期间自动下载或应用 runner 更新。升级必须逐角色执行：确认目标角色无在途 job，停止该角色，校验安装包 hash，完成更新并取得 `online + canary accepted` 收据后，才能维护另一角色。禁用自动更新不等于永久冻结版本，维护 owner 必须在 GitHub 支持窗口内主动升级。每个角色必须通过 Windows service 或具有单实例 mutex、精确 stop sentinel、有限重启窗口和结构化状态/事件收据的受监督隐藏入口运行；一次性 `Start-Process`、仅靠 API `online` 状态或无限重启循环都不满足生命周期合同。健康检查发现匹配 runner 显示 online/idle、但对应 workflow 的 queued job 超过 10 分钟仍未分配时，必须分类为 `online_but_not_accepting_work` 基础设施故障并提示检查自更新/Listener，不得归因于业务测试、重复提交 PR、切换到 GitHub-hosted Linux、跨角色执行或增加人工合入门禁。

CodeQL CLI 属于预构建工具链而不是运行期依赖。CodeQL job 必须把本地 toolcache 路径、固定版本和 identity manifest SHA-256 纳入环境校验，并直接调用已校验的本地 `codeql.exe` 执行 `database create`、`database analyze` 和 `github upload-results`；`.github/workflows/codeql.yml` 禁止使用 `github/codeql-action`、`actions/checkout` 或其他远端 `uses:`。目录不完整、版本或 hash 漂移直接失败，禁止临时下载或每次重新解压 bundle 替代。CodeQL 只允许由每日定时 Nightly 或显式 `workflow_dispatch` 触发；禁止 `pull_request`、`push`、高风险路径分类或逐 PR 补扫。每日任务只扫描触发时最新 `main`，固定全量分析 Python 与 JavaScript/TypeScript，并以一个 security runner job 顺序完成 database create、analyze、SARIF upload 和最终 fail-closed 结论；禁止用 matrix 或独立 verdict job 反复释放并重新争抢 runner。Nightly 失败或安全 finding 必须在 Actions/Security 中可见并进入故障处理，但不得追溯阻塞已完成 PR、阻塞无关新 PR或增加人工审批。

其他确需 JavaScript Action 的 workflow 仅允许使用经 runner 实跑验证的原生 Node 24 主版本：`actions/checkout@v7`、`actions/upload-artifact@v7`、`actions/download-artifact@v8`、`actions/github-script@v9`；不得为了消除告警依赖 runner 的强制 Node 版本兼容层。版本升级必须同步 machine-policy evidence 与合同测试，但不得把这些远端 Action 重新引入 CodeQL 或 Code Intelligence 快速路径。

main 必须启用“通过 PR 合入”的分支保护，并与自动合入器统一只消费 `CI verdict`。PR Quality 与 Semgrep 的实际强制检查必须作为每个 PR 唯一的 `CI verdict` job 内的 fail-closed steps 执行，该 job 可由任一具备 `aistock-ci` 标签的合规 Windows runner 领取；其独立 workflow 只保留手工诊断入口，不得在每个 PR 重复 checkout、分类或获取普通 runner。自动合入器禁止追加 GitHub 分支保护之外的 CodeQL、Security、报告或诊断上下文。PR 与 Issue 的关闭关系直接使用 GitHub closing keywords，并由 issue workflow/finalizer 在合入前后校验，不得再为每次 PR 启动只做重复评论的 auto-link workflow；PR CI 失败保留在该 PR 的 `CI verdict`，Nightly 失败由 `full-summary` 的去重候选链处理，不得为每个已完成 CI 创建必然跳过的 `workflow_run` listener。仅修改 BUG registry JSON 的官方 close-sync PR 只运行 GitHub-hosted stdlib metadata `CI verdict`；其他 PR 继续执行 changed-file 分类和精确相关 CI，但都不触发 CodeQL。每日 Nightly CodeQL 与代码智能使用各自唯一的定时 owner；需要安全 runner 的 workflow 必须先在 GitHub-hosted 轻量 preflight 验证精确角色，离线时快速失败并留下证据，不得无限排队。每日 Nightly CodeQL 与手工全量安全扫描独立于 PR 生命周期，安全 runner 离线、自更新或排队不得转换为 PR 阻断、重复提交、重复授权或跨角色 fallback。

Nox、测试 helper 和脚本内部同样受零安装约束：GitHub Actions 或 `AISTOCK_CI_INSTALL_FORBIDDEN=1` 下发现依赖缺失必须直接失败，禁止在 helper 内自动执行安装。CI policy scanner 同时检查 workflow YAML、Windows `AIstock-CI` runner/环境/DEV-DB 路由标记和 Nox 隐式安装边界；仅做关键词扫描不得宣称完整合同通过。

PR CI 的评论、完整 artifact 上传和其他报告发布器属于非阻断诊断，不得要求 runner 在 job 初始化阶段下载额外 action archive。分类、静态检查、测试、UI 验收和 workflow policy 的真实质量结果直接写入原 job summary/stdout 和 commit-bound PR receipt；临时文件留在 job workspace，不以 `upload-artifact`/`download-artifact` 作为 PR 合入前置依赖。default-branch 正式故障登记、已批准的发布资产和独立运维备份不受此限制，但其发布失败不得覆盖测试结论，也不得延迟 required `CI verdict`。

Windows runner 的 workflow shell 必须显式解析到 Git Bash（禁止落到 WSL `System32\\bash.exe`）。每个使用远端 `actions/checkout` 的 self-hosted job 必须先清空 wrapper 遗留的 alternate 环境值，再在 checkout 前验证只读本地 Git object mirror 的 manifest、仓库 identity、bare 状态与 main commit；workspace 是否尚未初始化必须通过 `.git/HEAD` 文件存在性判断，禁止在 GitHub Actions 的 fail-fast PowerShell 中用预期失败的 `git rev-parse` 作为空目录探针。发现 workspace 为空仓库时，先从该 mirror 本地播种 main，再通过 job 级 `GIT_ALTERNATE_OBJECT_DIRECTORIES` 让 checkout 及其后的 base/changed-file Git 命令共享同一已验证对象视图。mirror 缺失或校验失败时必须把该变量明确置空、保留可见 warning、以成功的 preflight 状态降级为有界远程 checkout，不新增 PR 门禁；mirror 由单一维护 helper 从干净且 `main == origin/main` 的 canonical root 在互斥锁内离线更新，只写 runner prebuilt 根下的精确 bare repo 与 manifest，不访问网络、不控制 runner 或业务进程。checkout 仍使用浅深度和当前 PR base SHA；仅在 mirror 缺少对象时远程补取。所有 self-hosted workflow 必须设置 `GIT_HTTP_LOW_SPEED_LIMIT=1024`、`GIT_HTTP_LOW_SPEED_TIME=60`，并通过 `GIT_CONFIG_COUNT=1`、`GIT_CONFIG_KEY_0=http.version`、`GIT_CONFIG_VALUE_0=HTTP/1.1` 向 Git 子进程注入 HTTP/1.1：仅当传输连续 60 秒低于 1 KiB/s、已接近停滞时才终止当前 Git HTTP 请求，并只交由 checkout 的既有有限重试处理；该低速阈值是停滞探针，不得作为公网带宽 SLA。每个 `actions/checkout` step 必须设置 `timeout-minutes: 5`，由该 step 总时限兜底终止持续可用但异常缓慢的传输；随后以 `always()` 运行受 workspace 根目录约束的轻量清理，只枚举 `.git/objects/pack` 下的 `tmp_pack_*`，逐个通过 `Remove-Item -LiteralPath` 回收中断传输片段并报告数量/字节。该清理必须设置 `continue-on-error: true`：删除失败由 step 日志明确暴露并在下次 runner 分配时重试，不得覆盖业务测试结论或新增合入门禁。GitHub-hosted close-sync 不执行本机 pack 清理。禁止让冷克隆、TLS/EOF、握手停滞或残缺 pack 占用整个 job 超时或持续积累；该设置不是新的 PR 门禁，基础设施失败不得归因于业务测试。正常但暂时较慢的传输应继续完成，真正停滞连续失败时快速释放 runner并保留原始基础设施证据，禁止通过无限重试、完整历史 checkout 或重复依赖安装恢复。mirror、shell、Schannel 和代理异常属于 runner 基础设施诊断。

canonical main 合入善后或清理完成主线同步并证明干净、`main == origin/main` 后，workflow 自动调用现有离线 mirror helper；维护总预算 60 秒，锁等待最多 5 秒，同 SHA 且有效 manifest 直接复用，不反复扫描 Git 历史。增量 fetch 禁用自动 GC/maintenance，不 force 回退、不 prune/repack 活动 CI 引用的对象；源 SHA 漂移不得发布 readiness manifest。helper 缺失、锁忙、维护失败或超时只留下可见 warning 并继续既有有界远程路径，不新增审批、PR 门禁、后台进程或逐 job 镜像更新。

定时 Nightly、CodeQL 与 Code Intelligence 的 self-hosted job 排队不受 job `timeout-minutes` 约束，因此 GitHub-hosted 轻量 watchdog 与各自 preflight 必须对同一 workflow、`main`、原 `schedule` 或下述精确自动 `repository_dispatch` 事件中超过 30 分钟且仍为 queued、精确回读确认没有 `in_progress` job 的旧 run 执行有界终结，并留下结构化收据。自动 dispatch 必须匹配已登记 workflow、固定 run-name 和合法 cycle date，其他 repository dispatch 不得取消。watchdog 不 checkout 依赖、不领取 self-hosted runner、不运行测试；禁止取消普通 PR、手工 dispatch、其他分支、其他 workflow 或已经领取 runner 的 job。取消 API 失败时保持旧 run 并 fail closed。该队列终结属于基础设施维护，不增加 PR 门禁、业务测试、依赖安装或进程控制。

定时后台重任务只在中国时间 00:00–07:00 的窗口内领取执行预算，保护白天两个共享 runner 的研发容量。Nightly、CodeQL、Code Intelligence 使用同一个 stdlib admission helper：GitHub-hosted preflight 检查完整重任务链的最坏预算，self-hosted job 领取 runner 后再次检查剩余窗口，预算不足即跳过后续重步骤并记录 `deferred / not_executed`、来源 SHA、run/job、预算、原因与下一窗口。延期不等于验证通过，不产生成功测试回执、不前移验证水位、不丢弃上一轮失败回执；汇总须区分延期与真实失败，并继续处理其他分支的真实失败。窗口检查不查询全量 Issue/worktree、不等待或终止活动作业、不新增 PR 门禁或人工审批；显式 `workflow_dispatch` 保留已有操作授权，不受定时窗口限制。该保护只保证新领取任务的最坏预算适配窗口，不能追溯中断已经运行的任务。

Nightly、CodeQL、Code Intelligence 的自动触发统一由 Windows 单一计划任务 `AIstock Nightly Scheduled Dispatch` 负责，不再依赖 GitHub 不保证准点的 cron。中国时间分别为 03:07、04:27、02:30；02:30 起五分钟轻量恢复 tick 至 06:15，各 workflow 在自己的最坏预算截止点后禁止补发。安装入口为 canonical main 的 `scripts/configure_aistock_github_runner.ps1 -ScheduledDispatch -Apply`，只使用既有 AIstock-CI 的 pythonw、当前登录用户 gh 凭据；主机须保持开机且该用户已登录，不安装依赖、不启动业务进程。该任务仅向既有 workflow 发布三个固定类型的 `repository_dispatch`，与人工 `workflow_dispatch` 分离；自动事件的 cycle date 必须为执行当日，并始终经过原夜间 admission。关闭三个原 cron 避免双调度；任务和流水线迁移须在同一交付完成。

调度收据保存在仓库外 `F:/Dev/aistock-nightly-scheduler`，以 workflow/cycle 绑定、OS 锁及原子写入保证单 owner。每个 workflow 每周期最多一次 POST，先持久化 intent；传输结果不明时仅回读精确 run-name/main 的有界 run 列表，不盲目重发、不取消活动 job。延迟、预算不足、请求歧义和运行失败记录到周期收据及 `last-tick.json`，任务以非零退出保持可见；计划任务安装须回读 action、触发器、权限、状态和下次时间，漂移不覆盖。Nightly 的 prior durable receipt 查询兼容旧 schedule、新自动 dispatch 与正式手工运行，只接受存在实际 session-results/execution-plan 的结果，保留原水位校验。已提交、run 可见、GitHub 绿色均不能替代实质验证收据；不得为此新增 PR 门禁、人工审批、全量 JSON/worktree 扫描或本地重型验证。

PR base commit 与真实 source HEAD 必须证明 merge-base，source HEAD 必须属于当前 checkout；合成 merge HEAD 不能代替真实 source 归因。仅有对象但浅克隆 ancestry 不完整不视为可用。先复用已校验的本地 mirror 对象：对当前 checkout 的浅边界逐项忽略标记进行完整父提交遍历，只有无缺失父提交、路径属于本 checkout、独占 shallow.lock 且文件未漂移时才解除已证明完整的边界；不能修改共享 worktree Git 目录或镜像本身。确需补取时，仅对 pinned base SHA（手工 dispatch 尚未钉住时使用 base ref）和当前 PR checkout/head ref 使用最多 3 次、短退避、有限 `--deepen` 的 bounded retry；单次 fetch 最多 45 秒，按剩余 150 秒历史准备预算限制补取，自动 PR step 总上限 3 分钟，每次补取后重新验证 source ancestry。超时仅终结该 CI 自己创建的 Git/SSH 子进程树，不能停止 runner、后端或其他任务。已能证明不属于 checkout 的 source 立即失败，不为无效身份重复取数。连续失败仍以基础设施错误 fail-closed，禁止无界远程完整历史 checkout。单次 TLS/EOF 不得转化为重新授权、完整 CI 重跑或第二个 workflow；新 commit 仍由 concurrency 自动取代旧 run。

Nightly 的验证/测试 job 与 PR CI 使用同一预构建 `AIstock-CI` Conda 环境，不得调用生产 `AIstock` 环境代替测试环境；独立 DR 运维 job 仍按其授权目标使用运维环境，不受此替换。一次性 Nightly checkout 需要前端依赖时，只能在 `package-lock.json` SHA-256 一致且锁定的直接 Playwright CLI 存在后，把 canonical 预构建 `frontend/node_modules` 以目录链接挂入 workspace；禁止每轮安装、复制大型依赖树、静默跳过 UI 计划或在锁文件漂移时继续运行。清理一次性 workspace 时只删除链接本身，不得递归删除依赖源。

Scheduled Nightly 必须以显式仓库参数查询最近一次具备完整 `execution-plan.json` 与 `session-results.json` 的已完成定时运行，并分别检查命令退出码、JSON 解析、receipt 与 source HEAD 绑定以及本地 commit 可用性。下一轮 change window 从该 receipt HEAD 前进，只重跑 receipt 中失败或尚未写入结果的已选 session 与新 changed files 映射出的计划；change-scoped `l0` 必须继续使用失败 receipt 的原始文件范围并合并新增范围，通过短路径 scope 文件传递，禁止在干净 checkout 上重新猜测 changed files或把大批路径展开到 Windows 命令行。任一步失败或不存在有效 receipt 时以基础设施错误 fail-closed，不得静默转换为全量执行；`--full-run` 只允许由 `workflow_dispatch` 的 `full_nightly_run=true` 明确触发。自动故障恢复不得因单个长期失败而反复运行已经通过的数十个无关 session。

source/mixed PR merge tree 的 changed-file 分类、静态 L0/catalog、被选中的 backend/frontend/Go/prompt/workflow 验证、workflow policy 与最终 `CI verdict` 必须复用一个 job、一次 checkout、一次 base-ref 准备和一次 AIstock-CI runner allocation；在现有双 runner、单机总并行度不超过 2 的配置下，各选中 lane 在该 job 内顺序执行并以 step outcome fail-closed 汇总，禁止拆成会释放后重新争抢同一 runner 的 classifier、matrix/module 或 verdict job。分类、静态 L0/catalog、依赖表面、PR Quality 与 Semgrep 是重验证的前置条件：任一必需前置失败时必须保留最终 fail-closed 汇总并跳过 backend/frontend/Go/prompt/workflow 等重 lane，禁止为已确定不能合入的 commit 继续消耗 runner。测试计划 catalog 可用 `subsumes` 显式声明完整计划覆盖的较小计划；两者同时被 changed-file 规则选中时 classifier 只执行完整计划一次，并在 receipt 中记录被抑制计划，禁止通过隐式名称或模块猜测去重。新增或修改且仍存在于 merge tree 的 Python `test_*.py` 必须由其自身选中的至少一个可执行 backend nox plan 通过精确文件、nodeid 或父目录测试目标实际覆盖；classifier 先做静态可达性检查，所选 pytest session 再通过 collection receipt 记录实际收集文件，backend step 在 verdict 前精确比对 changed tests。仅命中 ownership/module、位于休眠分支或未由 runner 展开的 wildcard 而未进入实际 collection 的测试必须以 `unexecuted_test_blocked` 或 `changed_test_plan_coverage` fail-closed，禁止通过改名借用无关测试族制造假绿灯。DEV-DB-only 计划继续作为外部验证单独报告，不伪装为 PR CI 已执行。收据只包含仓库相对测试路径，不上传 artifact、不增加 job/runner allocation。docs-lite 记录同样在该 job 内生成。官方 close-sync 分支在同一动态 job 中切换到 `ubuntu-latest`，只使用系统 Python 标准库、一次 checkout/base-ref 准备和 `bug_registry_metadata_check.py --close-sync-only`，不得获取普通或安全 self-hosted runner，也不得执行环境/依赖安装。任一越界文件或任一选中 lane 失败都必须使稳定 `CI verdict` 失败；DEV DB 计划继续仅报告外部 DEV 验证要求，不在 CI 执行 DDL/DML。

<a id="rule-ci-database-safety-001"></a>
### 6.24 [CI-DATABASE-SAFETY-001] CI 禁止独立数据库，DEV 数据库单独验证

CI workflow 不声明 `services`、启动 PostgreSQL/TimescaleDB 容器、创建临时数据库或执行 DDL/DML。需要数据库的计划必须由 changed-file classifier 标记为 `dev_db_required`，转交现有 DEV 数据库验证 lane；DEV 验证、源码 CI 和生产迁移分别记录。DEV 不可用时状态为 `blocked/pending`，禁止改用独立数据库、SQLite 替代真实契约或静默跳过。只读单元测试可使用进程内 SQLite fixture，但不冒充 DEV/生产数据库验证。

Nightly 的 DR snapshot/restore-readback 属于独立运维 lane，只能连接已存在且已授权的目标并执行既定只读/备份 runbook；不得创建或启动数据库容器，也不得冒充 PR CI 或 DEV 验证。该 lane 必须使用独立名称、权限和 receipt，使 `AIstock` 运维环境与 `AIstock-CI` PR 环境不会被混淆。

Nightly 研发验证不消费 DR 备份产物时，nightly-l3 只依赖 runner/receipt preflight，不等待 dr-snapshot 或 dr-validate。DR 仍按 snapshot → validate 独立执行，full-summary 必须等待两条分支并逐项保留结果；研发测试通过不代表备份成功，DR 失败仍使整体运行失败并进入既有故障处理。只复用现有两个 runner 的有界容量，不新增数据库、runner、验证门禁或人工授权。

<a id="rule-context-budget-001"></a>
### 7.1 [CONTEXT-BUDGET-001] 上下文预算

模块测试/生产代码比例检查按真实 primary ownership 选择范围：单模块验证只读取该模块的完整生产源码、测试及 fixture/helper，不读取其他模块内容；全仓债务审计保留显式入口。不得通过只统计 changed files、转移测试归属、排除 helper 或虚增分母降低比例，30% 上限保持不变。模块范围及跳过的非目标文件数量写入既有审计结果，不增加独立 job 或人工审批。

- T0/T1 默认使用 task card、Context Pack、所有权映射、图摘要和目标代码片段。
- T2/T3 按明确依赖加载设计和跨模块契约。
- 命令输出采用 compact receipt；完整 JSON 只用于失败诊断、状态恢复或持久证据。
- 精确搜索无结果时记录 scoped miss reason，再扩大搜索范围。
- 分支 changed-file 范围以 merge base（如 `origin/main...HEAD`）为准，再合并当前 worktree、index 与未跟踪文件；禁止用会把主线新增文件反向计入任务范围的 two-dot stale-branch diff。
- 模型域策略与窗口换新：`RESEARCH` 研究专家窗口固定使用 `gpt-6.3-astra`（`persistent`）；`ENGINEERING` 工程开发窗口固定使用 `gpt-6.2-sol`（`high`）；`CODE_AUDITOR` 独立审核固定无状态只读 `gpt-6.3-astra`（`high`）或跨模型 Gemini 4；各窗口仅启用职责所需最小 MCP 白名单；当单窗上下文占用 `>= 85%` 或压缩 `>= 3` 次时，通过 Research Hub 胶囊演进并轮换新窗无损续跑。

<a id="rule-issue-batch-context-001"></a>
### 7.2 [ISSUE-BATCH-CONTEXT-001] 同模块批处理

同模块、相同风险、相容 scope 和相同验证链的 issue 在安全时可优先使用一个 source batch worktree；不批处理时记录简短 split reason。Batch Context Pack 记录 issue 列表、共享文件、逐 issue 验收、提交映射、共享测试和拆分条件。

多个窗口交接同一流水线根因时，沿用已有 owner、BUG/Issue、PR、source HEAD 和最小复现，不因窗口不同重复登记。登记遭遇传输失败时，恢复调用保留原始 intake 参数与指纹，先复验既有 reservation/Issue 状态；不得改写描述后把同一次登记当成新问题。不同根因、运行角色或不相容验收仍分开处理。此约定是交接与恢复规则，不新增全量 worktree/BUG JSON 扫描、全局等待队列或审批门禁。

已有 source merge 与精确 cleanup 授权时，可从 canonical root 的安全工作目录执行 `run --mode merge --merge --merge-close-sync-pr --cleanup --sync-root`，同时传入准确的 `--pr-url`、`--branch`、`--worktree` 和真实验证证据，复用既有 finalizer 完成源码合入、close-sync 合入与自身工作树/分支清理，不必重新进入完整开发验证。未显式传入 cleanup 时默认不删除；源 PR 与 close-sync PR 仍各自满足当前 HEAD 的必需 CI，metadata-only 善后不重跑无关业务测试。尚未通过检查、产物未知、进程引用或调用方仍占用 source 工作目录时，保留既有阻断/延后与精确下一步，不为省一次调用绕过保护。runtime-pending BUG 不重启后端、不关闭 Issue，源工作树只按既有独立清理条件处理；删除完成后的状态记录写入 canonical root，不重新创建已清理的 source 目录。后续 resume 只补未完成阶段，不重复已证明完成的 source CI 或要求第二次相同授权。

source batch 与 close-sync batch 是同一批次的两个阶段：source batch 允许多个 BUG 共用一个源 PR，但必须保持同模块、同风险、同验证链和共享 scope；`close-sync-batch` 只能把这些兼容 BUG 的独立记录同步到同一个已合入 PR/merge identity，并固化每个 BUG 的逐项证据与 compatibility key。不同模块、不同风险、不同 required verification、不同 runtime impact/activation policy、不同 production/dependency gate 或已有不同源 PR 的 BUG 不得通过 `close-sync-batch` 共享一个源身份。`backend_restart_required=true` 或需要 post-restart identity/business-smoke receipt 的 BUG 始终单独走 `finish`/`close-sync`；`none`/`client` 等无后端重启的 BUG 只有在 compatibility signature 完全一致时才可批处理。该规则是效率优化，不减少逐 BUG 的 Issue、状态、证据和门禁。

<a id="rule-issue-close-sync-aggregate-001"></a>
### 7.2.1 [ISSUE-CLOSE-SYNC-AGGREGATE-001] 独立源 PR 的元数据聚合善后

当 merge-aftercare owner 已经同时持有至少两个独立合入、且无需 backend restart 或 post-restart receipt 的 BUG 时，应使用 `close-sync-aggregate` 在一个 registry-only PR 中持久化善后元数据；不得为了凑批次延迟单个已就绪 BUG。这不是 source batch，也不得把一个 BUG 的源身份或验证收据投射到其他 BUG。`--apply` 必须在创建聚合工作树、修改 BUG JSON 或同步外部 Issue 状态前，逐 BUG 验证 GitHub Issue linkage、独立且已合入的 source PR、该 PR 的 merge commit 和有效 runtime contract；若当前 BUG JSON 尚未持久化 `pr_url` 或 validation evidence，调用方必须提供精确的 `--source-pr BUG-ID=PR-URL`，且证据只能由该 source PR 中与其 head commit 绑定的 durable validation receipt 补足。任一项失败则整组 fail-closed。聚合写入必须逐 BUG 保留各自的 `pr_url`、`fix_commit`、验证证据、生产门禁和 Issue 同步结果，禁止使用一个全局 `--pr-url`、全局 merge commit 或全局 validation receipt 覆盖整组。共享 source PR 的兼容 BUG 继续使用 `close-sync-batch`；runtime/restart-pending BUG 继续单独完成运行态验证与 close-sync，不得进入 aggregate。已有 merge 与 cleanup 授权时，owner 可在同一调用中使用 `--create-registry-worktree --apply --create-pr --merge-close-sync-pr --cleanup --sync-root` 完成 aggregate PR 的合入、root fast-forward 及其自身工作树/分支清理；source 工作树仍按各自授权与安全清单独立清理。聚合只减少重复的 metadata PR、worktree、CI 和 cleanup 周期，不改变 source PR 边界、模块所有权、验证要求或生产授权。

Nightly `full-summary` 在所属 Actions run 结束前，只消费 `needs.*.result` 与本 run 已落盘的 session receipt，禁止再次读取自身仍在运行的 GitHub run/job log；跨 run 的事后诊断才可读取已完成的 Actions 日志。失败 session 先按 test-plan module 形成结构化 failure groups：单一模块组可自动创建或更新一个 Issue；两个及以上模块组必须按模块生成独立、稳定指纹的 Issue payload，并分别去重或更新，不得因异构而整体丢弃。普通组的去重身份只绑定 module，overflow 组另绑定固定 overflow 类型；失败 session 集合变化只更新同一 Issue 的标题与正文，不得改变去重身份并累积新 Issue。每个 run 最多自动处理 5 个 Issue group；超过上限时，前 4 个组保持独立，其余组连同原模块身份合并为一个 `validation.runner` overflow Issue，禁止无限建单。单一 Issue 继续按既有流程 promotion；同一 run 生成多个 Issue 时必须写入 `deferred_multi_issue_promotion` 收据，由各模块 owner 分别确认并登记 BUG，禁止在一个 Actions step 中争抢 allocator 或把首个 session 的模块投射到其他组。

普通 `create-fix-worktree` 登记以 host-wide 原子 counter、精确 permanent reservation、GitHub Issue 和 source PR 内的 BUG JSON 作为编号权威；不得再把仓库单值 `.bug_id_allocator.json` 写入每条并发 fix PR。该 legacy allocator 只由 registry-intake/显式恢复路径维护为兼容观察值，不参与普通 source PR 的 changed files、allowed scope 或合入冲突。编号唯一性、失败恢复和终态 reservation 清理由全局账本继续 fail-closed。

<a id="rule-prod-dependency-001"></a>
### 7.3 [PROD-DEPENDENCY-001] Production dependency gate

依赖文件变化在合入后、运行时激活前同步到生产 checkout：frontend 执行锁文件一致的安装与 build/import smoke；backend 执行环境对应的依赖安装与关键 import/version smoke。无依赖变化时记为 `noop`。

## 8. 一致性与客户端执行

<a id="rule-std-sync-001"></a>
### 8.1 [STD-SYNC-001] 单一规范一致性

1. Markdown 中每个机器规则保留稳定 anchor；YAML 的 `standard_ref` 指向该 anchor。
2. YAML 解析、rule ID/reference 一致性和 changed-file guardrail 在规范 PR 中运行。
3. `scripts/issue_flow.py` 的 Context Pack 只注入本文的任务相关 anchor。
4. Codex、Claude Code 与 Antigravity（Gemini）的仓库入口共用本文和同一 workflow CLI，不复制规范正文；AIstock Research Hub 仅承担双树编排、角色胶囊与无状态独立审核调度，主仓源码、Issue、PR 与 CI 仍以本规范为唯一权威。

### 8.2 客户端同步

- 普通任务直接执行选定 lane 的 `run`、`resume`、`submit-bug` 或对应入口，不把 `doctor` 作为通用前置门禁。仅在客户端/bootstrap 状态未知、workflow/client 代码刚变更、恢复状态 stale/conflict，或用户明确要求诊断时运行一次 `doctor`；失败后按具体检查修复，禁止反复全量 doctor。
- `.codex/**` 或 `.claude/**` 合入后，由一个明确 owner 在 canonical root fast-forward 完成后、close-sync 或 cleanup 开始前，从与 `origin/main` 对齐且客户端权威路径无未提交改动的 canonical `main`，对本次实际变化的 lane 以及同一明确目标 profile 中已检测到的存量 stale lane 一次性执行 `install-client --apply`，随后使用 `verify-clients --workflow-only` 校验 router 与全部目标 lane；`merge-finalizer --sync-root --apply` 自动执行该步骤，全部 hash 无漂移时为 `noop`，不再把存量漂移留给业务窗口逐 lane 阻断，也不要求转交命令或二次授权。canonical root 的无关路径状态不构成客户端门禁，禁止把 task worktree、未合入 commit 或旧 checkout 作为全局客户端安装源，禁止多个窗口无差别重复安装。
- 官方隔离 Codex 或单一客户端目标必须显式传入 `--codex-home <path>`/`--claude-home <path>` 和对应的 `--skip-*`。客户端 profile 只在本次任务明确列入目标时更新。
- 在途任务仅在 `doctor` 报告客户端 stale、窗口恢复或当前 lane 需要新入口时，使用 canonical root 内的 CLI 执行 `verify-clients --workflow-only --selected-lane <lane>` 校验 router 与当前 lane，禁止从旧 task worktree 调用旧版 workflow CLI。校验以已合入的 canonical `main` 为入口权威并分别报告 checkout relation 与 profile status：task checkout 落后、领先或包含未合入入口变更只产生 advisory，禁止把已符合合入权威的客户端判为 stale；router/当前 lane 的 profile drift 才阻断，无关 lane drift 只告警并记录待同步。
- profile drift 阻断时，CLI 必须返回 `request_single_owner_sync`、明确目标 profile 和 canonical-owner command；活动任务窗口禁止自行从 worktree 安装。唯一 owner 完成一次同步后，其他窗口只复验；`continue_without_install` 明确禁止重复安装或重启。
- `install-client --selected-lane <lane>` 只从已合入的 canonical `main` 同步 router 与该 lane；canonical `main` 未与 `origin/main` 对齐，或 `.codex/skills`、`.claude/commands`、workflow CLI 存在未提交改动时 fail closed，无关路径 dirty 不阻断。hash 相同时跳过，并通过跨进程锁、authority identity 复验与 staged replacement 避免并发窗口观察到部分安装。一次目标限定同步失败后停止并报告，禁止循环重装或从不同版本 worktree 相互覆盖。
- 同步完成且 `restart_recommended=false` 时，旧窗口重新读取 router 与当前 lane 后继续；只有 CLI 明确建议重启或客户端 UI 仍加载旧入口时才重启客户端。客户端同步不授权任何后端进程控制。
- 授权以动作和目标为边界，而不是以消息次数为边界。同一条用户指令可明确打包 merge、精确 cleanup targets 和具体 production target/migration；完整授权包在合入后连续执行，无需二次询问，并分别报告结果。裸 PR/branch merge 授权仍只覆盖源码合入和必要 BUG/metadata 同步；禁止据此推导 source cleanup、生产 DDL/DML、依赖安装、runtime/frontend/client 激活、程序控制或任何删除。

## 9. 完成报告（`<= 25` 行精简回执卡）

完成报告硬上限 `<= 25` 行，仅包含紧凑结构化字段：branch/PR、HEAD/Merge SHA、CI 状态、审核结论（仅 Tier-S）、changed files 与生产门禁标记（明确区分源码合入、运行时激活与 DB/DDL 状态）。

“代码已合入”“客户端已同步”“生产依赖已应用”“运行时已激活”仍分开标识，离线/CI/UI/脚本 BUG 通过源 PR `Closes #<id>` 直接关单，运行态重启 BUG 在用户重启 `8001` 后批量关单。
