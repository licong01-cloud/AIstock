# Global PIT monthly binding (F2)
## Background and scope
BUGS_QE_FACTOR / CJ_FCB747AC3A. Metrics, cache and correlation currently duplicate cutoff defaults and count physical rows. Activation affects future submissions only.
## Non-goals
No activation, data migration or research execution.
## Architecture and contracts
Reuse dataset_release.active_task_binding and FactorUniverseMaskService.from_formal_release. Resolve factor_research once per submission. Hash canonical release, manifest, calendar bounds, real backtest_end, start, PIT version, universe, rules and TWAP. Preview returns source and all fields. Submit compares preview hash and rejects conflicting aliases and static pools. Persist immutable envelope with batch id before dispatch. Retry and linked stages verify stored snapshot. Historical reproduction uses separate output namespace.

|Entry|Resolution|Consumer|
|---|---|---|
|MCP and UI/API metrics and correlation|fresh preview and submit|shared plan|
|Scheduler and full compute|fresh submit|dispatch envelope|
|Worker and resume|stored binding|daily stock_universe, st_pit, industry exclusions and tradability|
|Result and cache readers|exact digest|complete generation pointer|

## Implementation plan and Design Acceptance Index
F-001 Bind requests. F-002 Verify frozen worker inputs. F-003 Compare enabled IDs by binding, moneyflow and definition hash. Separate disabled, constant, immature, missing and failed. Allow metrics repair, block incomplete correlation. Return delta and current job on quota conflict. Publish by atomic pointer swap after complete validation, retaining previous generations.
## Verification plan
Isolated fixtures exercise active A with noncalendar cutoff, staged B, activated B, A resume, PIT revision, mixed and complete cache, stale inputs and entrypoint parity.
## Design Acceptance Matrix
|design_item|implementation_refs|test_or_evidence|status|gap_or_exception|
|---|---|---|---|---|
|F-001|factor_metrics_scheduler and correlation_scheduler|activation and stale preview|OPEN|entrypoint parity pending|
|F-002|official_factor_batch_compute_service|resume and PIT revision|OPEN|worker verification pending|
|F-003|factor_compute_preflight and correlation_compute_service|mixed cache and failed cells|OPEN|publication pending|
## Rollout and rollback
Verify preview and job readback before enabling compute. Roll back reader to previous complete generation with explicit identity.
## Risks and production gates
Reject unavailable snapshots and incomplete matrices. Require independent R1 review, CI success and post-deployment read-only acceptance before official work.
