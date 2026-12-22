# Advisory REFRESH_OUTCOMES Bundle CAS v2 (F2)

## Background

任务来源为 Research Hub 节点 ENG_ADVISORY_OUTCOME_BUNDLE_V2_ROOT_PERF_OVERHAUL 和任务书 TASK__ADVISORY__OUTCOME_BUNDLE_V2_ROOT_PERF_OVERHAUL.md（SHA-256 fee8ffb860d22bb303efd196a716bcf8341bae3298844f3032330ff638fd345d）。基线为 39dcbd3e6e82b6cc81dd3c1c524feb119cf4c9d5。旧 R4 归档使用逐条 CAS，实际单包耗时及峰值内存超限。设计验收以任务书四项真实全量门禁为准。

## Scope

限定 ADVISORY 历史收益归档、共享历史存储底座、原有查询和回执契约兼容、隔离 DEV 验证。第七节 B1 授权共享 `outcome_engine.py` 紧凑结果构造和冻结 schema registry 迁移 110。执行算法及原始候选名单、冻结 PIT 和经济计算语义沿用签章准入。

## Non-goals

策略与因子研究、生产 DDL/DML、在线服务启停、simulation_runtime 运行逻辑。

## Architecture

- 新 OUTCOME 产物由有序 NDJSON 记录组成，使用独立 Zstandard 压缩帧。文件尾部的 Zstandard skippable frame 存放完整索引，单次 fsync 后原子发布完整 Bundle。索引记录每个压缩帧及记录的精确 SHA、位置、逻辑身份、产物 payload SHA。整文件 SHA 与记录语义身份构成 artifact ref 的文件定位契约。
- 新事实入库使用现有列，outcome_json 保留数据库 guard 与索引要求的身份、subject、predecessor 字段及 outcome_bundle_ref。回读以准确索引和全量不可变记录恢复原 typed fact，再验证旧字段和事实摘要。HTTP /outcomes 在 service 边界恢复原 outcome_json 结构，v1 保持原返回内容。
- Receipt v2 与 summary v3 在哈希闭包中直接引用完整 Bundle 索引，旧版或子集使用独立精确引用索引。覆盖集合使用增量 SHA。汇总保留原指标、不可用原因和成熟度证据。
- 冻结成功 R3 日由 DB 的 included roster 与完整文件、payload、envelope 摘要闭合。仅保留 included facts、stage 摘要及 owner 所需的元数据。对原有 native capture owner 逐项做等价检查。
- 规划阶段与聚合边界遵守前置子项提交顺序。共享缓存以完整不可变字段为键，行情切片基于已固定日历与日期索引。
- 初始候选由四个有界 CPU worker 计算并封存完整记录，控制进程校验精确计划、制品和上游身份。单写线程按工作集顺序 COPY，下一批只读校验与当前事务重叠；每批身份快照避免并发预取造成共享 LRU 淘汰，提交后才推进游标和记录覆盖集合。旧归档及非初始修订沿用原类型校验和精确重试逻辑。
- Summary 复用操作内已提交的紧凑计算元组，Postgres 在一致性读事务内对精确版本、引用和候选范围做有序摘要校验。历史或混合归档继续走原生最新版本读取路径。Summary v4 无损压缩日级重复 Recall 不可用记录，回读恢复原指标结构。

## Contracts

- v1 不可变 CAS 继续支持原有 exact ref 与原型解析。v2 ref 的 relative_path 指向包含 manifest 的准确 .jsonl.zst 文件，file_sha256 是包括索引在内的整文件 SHA。每个新 outcome 的完整 payload 保持 v2 outcome artifact schema。现有 outcome_content_hash 包含物理 ref，因此 manifest 中的记录 content hash 为 artifact payload SHA，DB fact hash 在定位确定后计算。
- 新 receipt 的 processed_count 必须等于索引记录数，bundle_refs 按 manifest SHA 去重，outcome_set_merkle_sha256 为逻辑 ID 和产物 payload SHA 的有序流摘要。完整引用集合可恢复并验证。
- 新 summary 的 covered_outcome_set_hash 保留原有精确 ref 序列 SHA 算法，摘要与指标、recall 证据闭合。v1/v2 历史数据无迁移。
- 数据区与嵌入索引位于同一不可变 Bundle，生成时仅执行一次 fsync。索引内 bundle_file_sha256 为压缩数据区 SHA，物理 ref 使用整文件 SHA。单文件单 fsync 单测通过。
- 部署前需要对旧 frozen 请求的 producer_code_hash 续跑契约做明确验证。已有 archive 只读兼容与新 producer 计算身份分别验收。

## Design Acceptance Index

- F-001 Bundle CAS 及精确读取和防篡改。
- F-002 批量事实持久化、完整回读、上游闭包和写后读验证消除。
- F-003 Receipt v2 父子恢复、v1 兼容和尺寸。
- F-004 Summary v3/v4 精确覆盖集合与全量指标。
- F-005 规划切片和聚合依赖边界。
- F-006 共享规范 JSON、缓存键和日期索引。
- F-007 候选预加载、stage owner 投影、Recall/regime 缓存及内存有界。
- F-008 共享基础设施独立与禁止跨模块运行逻辑修改。
- F-009 DEV 隔离 223 日真实端到端四项门禁与旧归档查询。
- F-010 PR 准入证据及 CI、单模型独立终审和合入待重启流程。

## Implementation Plan

先持久化与双版读，再收口全链引用集、汇总与批量计算。通过真实 DEV fixture 定位剩余耗时与内存，继续迭代直至任务书的门禁。现有独立 worktree 保留所有开发证据。

## Verification Plan

真实 TCN 冻结 223 日输入从生产只读导出至现有 aistock_dev 的 ahr_opt2b_20261222_tcn 和 ahr_opt2b_market_20261222_tcn，原始 862 个不可变依赖文件独立复制。第六、七节指定完整 223 日 R2719 为最终严格黄金基准，每轮使用独立 DEV schema 和 717 个精确不可变依赖文件，恢复真实外键、CHECK 及触发器。压测从空 outcome 与 summary 关系启动完整父子 REFRESH_OUTCOMES，计时包括预加载、规划、评估、Bundle 持久化、DB 归档、回执和汇总。逐条对账黄金归档并查询 v1 四个 API。先完成本地回归再按 Hub 合入流程。

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | backend/services/historical_storage_core/bundle_cas.py, backend/services/advisory_historical_range/artifact_store.py | backend/tests/advisory_historical_range/test_outcome_bundle_v2.py | verified | - |
| F-002 | backend/services/advisory_historical_range/repository.py, backend/db/migrations/add_advisory_historical_range_outcome_bundle_v2_20261222.sql, backend/services/advisory_phase1/release_schema_registry/advisory_phase1_dataset_foundation_v4.json | artifact: X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/migration-validation.json, artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json | verified | - |
| F-003 | backend/services/advisory_historical_range/outcome_ref_set.py, backend/services/advisory_historical_range/outcome_service.py | backend/tests/advisory_historical_range/test_outcome_bundle_v2.py, artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json | verified | - |
| F-004 | backend/services/advisory_historical_range/summary_service.py, backend/services/advisory_historical_range/models.py, backend/services/advisory_historical_range/outcome_perf.py | artifact: X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/full-golden-parity.json, artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json | verified | - |
| F-005 | backend/services/advisory_historical_range/outcome_planner.py, backend/services/advisory_historical_range/outcome_service.py | artifact: X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/full-golden-parity.json | verified | - |
| F-006 | backend/services/historical_storage_core/fast_canonical.py, backend/services/historical_storage_core/batch_market_index.py | backend/tests/advisory_historical_range/test_advisory_outcome_refresh_perf.py, artifact: X:/AIstock_temp/ADVISORY/opt2b-tcn-full223d-20261222/all-raw-outcomes-golden-parity.json | verified | - |
| F-007 | backend/services/advisory_historical_range/outcome_file_inputs.py, backend/services/advisory_historical_range/retrospective_projection.py, backend/services/advisory_phase1/outcome_engine.py | artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json, backend/tests/advisory_phase1/test_outcome_engine.py | verified | - |
| F-008 | backend/services/historical_storage_core/ | backend/tests/advisory_historical_range/test_outcome_bundle_v2.py, artifact: X:/AIstock_temp/ADVISORY/option2b-worktree-evidence-20261222.json | verified | - |
| F-009 | backend/services/advisory_historical_range/composition.py | artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json, artifact: X:/AIstock_temp/ADVISORY/option2b-b1sprint11-v1-read-compatibility-20261222.json, artifact: X:/AIstock_temp/ADVISORY/option2b-r2719-b1sprint11-full-regression.xml | verified | - |
| F-010 | Hub ENG_ADVISORY_OUTCOME_BUNDLE_V2_ROOT_PERF_OVERHAUL | artifact: X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json | ready | - |

## Rollout and Rollback

四项硬门禁通过并全套测试通过后开 PR。CI 通过并由 Gemini 4 Neon High 独立终审 PASS 后合入，标记 MERGED_PENDING_RESTART。重启授权与运行核销由主人安排。v2 数据产物及 DB 事实向前保留，发布前需验证可用回读路径。

## Risks

- 首轮 DEV 目标表 CHECK 拒绝 v2 locator。第六、七节批准迁移 110，保留历史 locator，幂等更新函数并由 release schema registry 管理；隔离校验涵盖两个版本、错误 SHA、越界路径、错误制品类型和重复执行。早期阻断证据为 option2b-full223d-attempt4-db-guard-blocked-20261222.json。

- 旧 producer 冻结身份与新实现的 code hash 不同，必须保留既有只读归档并明确续跑身份。
- TCN 已归档范围存在历史聚合子集问题，黄金结果和完整子项闭包可能产生差异。逐条对账须保留来源及真实差异。
- 准入前的真实隔离压测若超过硬门禁，应保持 IMPLEMENTING 并保留证据。

## Actual isolated full-run evidence

TCN 223 个交易日、58,454 个全量新建 Outcome 与 Summary 在独立 DEV schema 成功完成，父子操作 COMPLETED。端到端 2,151.536 秒，峰值 RSS 2.553703 GiB，19 个新增文件，父子回执各 5,635 字节。对比 4.5 小时基线提速 7.53 倍。

| 阶段 | 实测秒数 |
| --- | ---: |
| 候选预加载 | 26.682 |
| 行情预加载 | 1.411 |
| 规划 | 306.685 |
| 评估 | 719.767 |
| Bundle 持久化 | 45.773 |
| DB 批量入库与验证 | 176.804 |
| Summary（其中读取 477.434 秒） | 506.765 |
| 子回执 | 1.300 |
| 其他应用层构造、校验和编排耗时 | 366.350 |

56,214 条候选及 Episode 逐条计算结果集 SHA、成熟度一致。2,230 条 List Version 数值和覆盖一致。TCN 老版 10 条 Range 仅纳入 193 日，完整依赖顺序下纳入 223 日，10 条均存在覆盖差异，563 项 Summary 指标中 19 项 Range 指标出现差异。Summary 成熟度 coverage 及不可用指标完全一致。该首轮测试因旧 TCN 归档仅 193 日而判定对账门禁 FAIL。任务书第六节已裁决以 R2719 完备 223 日归档为严格黄金基准，详见开关 2 记录。旧版 R2719、TCN、LGB 的 Outcome 和 Summary 通过新工作树路由及只读真实库检查，Comparison 读取与现有在线 Leaderboard 通过。

数据库原始 guard 仅接受旧版 OUTCOME 单文件路径。真实压测配置仅在本次专用 DEV schema 设置双格式约束；共享 DEV app 函数和生产数据库保持原有校验。首轮时迁移文件及 schema registry 尚未获批。任务书第六节已批准新增兼容迁移及 registry 更新，开关 2 已完成隔离验证。

## Production Gates

任务书规定的 223 日新建端到端 <=120 秒、峰值 RSS <=2.0 GiB、<=50 新文件且单 receipt <100 KB、逐条零数值漂移及 v1 全 API 正常、全套自动化测试绿灯。所有门禁达标才允许开 PR。严禁生产写库及任何服务重启。

## 开关 2 冲刺记录（2026-12-22）

第六节授权的幂等迁移保持全部 v1 locator 规则，新增 v2 OUTCOME Bundle 路径。registry 顺序 110 依赖顺序 100。DEV schema 内连续执行两次验证成功，22 个 CHECK 重映射，旧版与新版合法路径接受，错误 SHA、路径穿越及错误类型拒绝，共享 DEV app 函数保持原状。

新链路在普通候选固定期限中使用轻量 source、work item、calculation、artifact、envelope 与 fact，保留共享估值公式、经济字段、规范序列化及哈希语义；使用原生路径处理未纳入轻量契约的生命周期或特殊情况。直接 COPY 在同一事务内通过原目标表约束及触发器，冲突回滚至 SAVEPOINT 后恢复现有精确冲突核验。按操作缓存已提交不可变 Bundle 证据，后继聚合与汇总基于精确绑定复用。

Summary v4 保留 v3 的精确覆盖 Bundle 集合，将重复的日级 Recall 不可用证据无损编码为条件集合、日期/投影/期限/K 维度、条数及描述 SHA。查询恢复完整原有 unavailable_metrics；同时保留原始 compact summary 供不可变身份核验。旧 summary v2/v3 和单文件 outcome reader 继续可读。第三轮完整归档 Summary 文件 1,053,484 字节，对比第二轮约 115.75 MB。完整展开与黄金归档逐项严格一致。

三轮均使用 R2719 完备 223 个交易日的冻结原始输入，复制到既有 aistock_dev 独立 schema，复制输入及制品 SHA、源码快照和迁移证明按轮封存。每轮从零 outcome、零 summary 开始。

| R2719 完整新建轮次 | E2E 秒 | 峰值 RSS GiB | 新文件 | 回执最大字节 | 黄金覆盖 |
| --- | ---: | ---: | ---: | ---: | --- |
| Sprint 1 | 1349.35 | 3.717 | 32 | 8301 | 115526/115526 |
| Sprint 2 | 393.983 | 3.390 | 47 | 11630 | 115526/115526 |
| Sprint 3 | 322.465 | 1.910 | 47 | 11630 | 115526/115526 |

| Sprint 3 阶段 | 秒 | 第六节目标 |
| --- | ---: | --- |
| 候选预加载 | 7.601 | - |
| 行情预加载 | 2.809 | - |
| planning | 27.929 | <15，FAIL |
| evaluation | 119.501 | <25，FAIL |
| Bundle 发布 | 19.619 | - |
| db_append | 58.170 | <25，FAIL |
| summary_load | 13.789 | <10，FAIL |
| summary_calculate | 5.863 | - |
| summary 总计（含 load/calculate） | 23.875 | <15，FAIL |
| Receipt | 1.837 | - |
| 其他应用层构造、校验及编排 | 61.125 | <10，FAIL |

R2719 第三轮黄金对账覆盖 112140 条 CANDIDATE、1146 条 EPISODE、2230 条 LIST_VERSION 与 10 条 RANGE。缺失、额外、数值及成熟度差异均为 0，归档 Summary metrics、maturity_coverage、unavailable_metrics 的 SHA 与黄金分别相同。首轮 TCN 实证 56214 条原始 outcome、2230 条日榜均逐条相同，新 RANGE 全部覆盖 223 日，历史 TCN RANGE 覆盖 193 日。

- 第三轮报告 X:/AIstock_temp/ADVISORY/option2b-r2719-sprint3-benchmark-20261222.json
- 逐项严格对账 X:/AIstock_temp/ADVISORY/opt2b-r2719-sprint3-full223d-20261222/full-golden-parity.json
- 迁移证明 X:/AIstock_temp/ADVISORY/opt2b-r2719-sprint3-full223d-20261222/migration-validation.json
- 预执行源码指纹 X:/AIstock_temp/ADVISORY/opt2b-r2719-sprint3-full223d-20261222/sprint-preflight.json

第三轮当时的源 v1 对 R2719、TCN、LGB 的 outcome、summary 和 comparison 读取验证通过；在线 Leaderboard GET 200 且返回 7 行。专项回归测试 823 passed、9 skipped，耗时 47.42 秒。第三轮 F2 校验因未达成 E2E 门禁失败，交付状态保留 IMPLEMENTING。旧 attempt ATT_A1F6E67580DB 的 Hub progress 写入返回 HTTP 409 HANDOFF_SUPERSEDED；冻结迁移顺序 110 和共享估值引擎的写域由主人在 B1 批准。
## 剩余阶段定位

对第三轮当前实现读取隔离 DEV 真实冻结数据进行 1,000 条评价及制品构造 cProfile；其中 25 条与原生 typed valuation 的 calculation_result_set_hash 再核对一致。该定位样本仅用于分解热点，完整验收仍采用上述 223 日实测。

- CompactPositionResult 的规范字段归一化和 SHA 生产、价格路径及候选 owner 构造仍占用 CPU。
- 共享 PositionPathValuationCore 仍在两条分支构造 Pydantic CashflowResult 并使用 Phase 0A canonical serializer，无法宣称全部估值热循环零 Pydantic。
- 原目标表 COPY 保留真实 CHECK、FK、索引、版本链和制品列验证触发器；第三轮 58.170 秒包含 9.864 秒制品上游校验及 0.866 秒列准备。既有版本链及不可变性保护须保留。
- 共享 outcome_engine.py 与冻结 schema registry 单测文件尚未纳入已确认的写域；已向主人请求扩展。Hub 当前 attempt 仍未重新绑定。

诊断证据 X:/AIstock_temp/ADVISORY/option2b-r2719-sprint3-hotspot-profile-20261222.json。历史 v1 读取证据 X:/AIstock_temp/ADVISORY/option2b-sprint3-v1-read-compatibility-20261222.json。第三轮报告保留 FAIL，未替换首轮原始性能报告。

## B1 最终攻坚（任务书第七节）

任务书 SHA-256 a6940ab8398bff0cffc153469a52cf78fa06ea103d071a0d873f056aec782376。主人批准共享估值引擎、schema registry 及 Phase 1 测试的写域。保留原生估值公式及公开 typed result 契约；共享计算内核允许专用紧凑结果构造，从而让历史范围路径复用相同 Decimal 运算与业务校验。进一步压缩序列化、布局和事务开销，完整候选、名单、episode 和 RANGE 的因果提交边界保持严格。更新冻结迁移 110 的测试，运行共享估值与 release schema 测试。最终验收采用新的隔离 R2719 223 日墙钟、RSS 和严格零漂移证据。所有门禁 PASS 后才进入 CI、独立审查与合入。

### 第十一轮正式验收

2026-12-22 在既有 `aistock_dev:5433` 的独立 `ahr_opt2b_20261222_r2719_b1sprint11` schema 上完成 R2719 223 日完整新建回放，行情使用独立 market schema。起始 Outcome 与 Summary 均为 0，父子操作 COMPLETED。已归档 115,526 条事实和一个完整 Summary。

| 硬门禁 | 实测 | 结论 |
| --- | ---: | --- |
| E2E <= 120 秒 | 112.344 秒 | PASS |
| 控制进程与全部 worker 合计 RSS <= 2.0 GiB | 1.9225 GiB | PASS |
| 新增文件 <= 50 | 27 | PASS |
| Receipt < 100 KB | 7,192 字节（父子各） | PASS |
| R2719 严格零漂移 | 115,526/115,526，差异 0 | PASS |
| v1 回读兼容 | R2719、TCN、LGB outcome/summary/comparison 和 Leaderboard | PASS |

| 阶段 | 实测秒数 |
| --- | ---: |
| 冻结候选、行情预加载 | 9.335 / 2.916 |
| 规划 | 5.981 |
| 候选并行准备 / 等待 | 2.934 / 25.737 |
| worker 估值、Bundle、Fact、COPY 数据准备（各进程计时累计） | 108.990 / 15.222 / 31.985 / 2.329 |
| 原生 episode/list/range 估值 | 5.807 |
| 追加验证 / 目标表 COPY | 10.237 / 23.982 |
| 目标表写入事务（含 COPY） / 候选提交（含制品证明） | 33.320 / 33.399 |
| Summary Load / Calculate / 总计 | 9.584 / 5.932 / 17.453 |
| Receipt | 0.460 |

以上阶段存在实际重叠，分段累计不能直接相加为 E2E。四个 CPU worker 与有序单写线程并行，纯 CPU 累计与端到端墙钟分别留证。实际 COPY、Planning 和 Summary Load 已达到专项目标，完整 Summary 总计与候选等待仍高于各自专项目标；任务第七节规定的六项 PR 硬门禁已全部通过。

第十轮发现并发预取可能淘汰共享身份缓存，批次校验 117.455 秒导致 E2E 206.258 秒。第十一轮将精确主体身份保留在批次快照中，批次校验恢复至 10.237 秒，逐条身份查询计数为 0。第十轮和第十一轮逐条经济结果均与 R2719 黄金完全相同。

最终回归 894 passed、9 skipped、0 failures。完整 R2719 黄金对账包含 112,140 CANDIDATE、1,146 EPISODE、2,230 LIST_VERSION 和 10 RANGE，三个 Summary 摘要 SHA 分别一致。TCN 原始 56,214 outcome 与 2,230 日榜的既有全量证据无差异，新增 RANGE 覆盖 223 日，既有 TCN RANGE 黄金仅 193 日，依第六节使用 R2719 严格基准。在线 Leaderboard 于 12:34 CST GET 200、7 行。

- 正式门禁报告 X:/AIstock_temp/ADVISORY/option2b-full223d-benchmark-20261222.json（SHA-256 946b1ca025328039899ad4dd965478b9d174b6429e45ab6973c294f7e36c7d55）。
- 精确黄金对账 X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/full-golden-parity.json。
- 迁移 110 隔离验证 X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/migration-validation.json。
- v1 回读 X:/AIstock_temp/ADVISORY/option2b-b1sprint11-v1-read-compatibility-20261222.json，回归 X:/AIstock_temp/ADVISORY/option2b-r2719-b1sprint11-full-regression.xml。
- 执行源预检及逐文件 SHA 快照 X:/AIstock_temp/ADVISORY/opt2b-r2719-b1sprint11-full223d-20261222/sprint-preflight.json 和同目录 source-snapshot，35 个变更文件均按压测前 SHA 校验。

### DESIGN-COMPLIANCE-001

1. 完整交付。最终实测覆盖全部 223 日、四类事实与 Summary，未以样本外推或 Mock 代替真实 DEV 验收。
2. 错误可见。Bundle CAS 哈希、引用集覆盖、精确主体快照、版本冲突读回和 COPY 行数由测试及真实 DB 约束验证；不完整、不同版本或未验证的证明回退原生读取，校验失败显式报错。
3. 经济语义。共享引擎保留原计算公式及公开契约，R2719 全量零漂移，v1 三包兼容与 Phase1 引擎测试通过，签章冻结 PIT 与 TWAP 口径沿用。
4. 流程约束。仅采用主人授权的六项硬门禁、原有 CI 与单模型 Gemini 4 Neon High 终审。生产数据库写入、8001 服务重启及 simulation_runtime 变更均为 0；当前状态为 PR 准入，CI、终审与合入状态由后续真实回执确认。
