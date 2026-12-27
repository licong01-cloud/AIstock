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
|F-001|monthly_factor_plan.py, factor_metrics_scheduler.py, correlation_scheduler.py, API and MCP|backend/tests/test_monthly_factor_plan.py|DONE|None|
|F-002|active_task_binding.py, official_factor_batch_compute_service.py, factor_universe_mask_service.py|backend/tests/test_monthly_factor_plan.py|DONE|None|
|F-003|factor_compute_preflight.py, correlation_compute_service.py|backend/tests/test_correlation_compute_independence.py and backend/tests/test_monthly_factor_plan.py|DONE|None|

### Isolated acceptance evidence

Run `python -m pytest -q backend/tests/test_monthly_factor_plan.py backend/tests/test_correlation_compute_independence.py`.
A is pinned through activation of B. A candidate has no authority until activation. Changing only canonical PIT spans, rule or generation selects a distinct cache namespace. The worker replays compressed spans through the formal release validator and the holiday-aware trading calendar. New jobs refresh stale previews. Disabled, immature and constant IDs are excluded from the matrix denominator. A missing or failed ID blocks standalone correlation and stays eligible for a metrics repair. Same-version reuse, mixed identities, duplicate suppression, failed publication and incomplete-pair rejection use local fixtures.

Each accepted generation owns immutable single-factor files and a catalog-ID index. A sibling JSON pointer advances under an exclusive writer lock. Readers resolve the digest before accessing the pointer. The correlation database transaction publishes a unique HDF5 path with its release digest. A dispatch retry carries the failed task identity and frozen inputs. Database and filesystem stores have separate commit boundaries. Readbacks reconcile their batch IDs and matrix paths.

## Rollout and rollback
Verify preview and job readback before enabling compute. Roll back reader to previous complete generation with explicit identity.
## Risks and production gates
Reject unavailable snapshots and incomplete matrices. Require independent R1 review, CI success and post-deployment read-only acceptance before official work.
