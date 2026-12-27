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

Each monthly attempt has a private generation UUID. Its single-factor parquet, index, per-factor five-window metrics and monthly IC share the same workspace. A resumed task copies its exact attempt with the original published parent. It reuses successful siblings and writes a fresh batch only for the failed subset. Historical profiles use their own profile hash and attempt namespace. Shared legacy metric upserts and catalog flags are outside the monthly publication path.

F-003 publication requires a complete eligible catalog, cache checksums and readback of the metric contract by binding, factor ID, window, date and batch. The binding-local current reference is the commit point. A writer checks the previous version under an exclusive lock and atomically replaces that reference. The previous-version chain identifies published historical generations. Failed attempts retain their retry workspace. A failed refresh cannot hide a valid published factor.

Each correlation job writes an immutable HDF5, SQLite pair table and metadata under its cache generation. A catalog digest binds IDs, names, definitions, enabled states, and input batches. The job publishes the catalog reference after pair and matrix readback. Readers pin that reference once per response. Unmeasured pairs are unknown. Only measured pairs from the pinned job participate in replacements. A target refresh recomputes the full frozen catalog.

F-001 manual confirmation requires the preview digest and release ID. Scheduled triggers resolve fresh inputs. Submit and job summary use the dispatch identity. F-002 covers PIT-only changes, pinned retry and an isolated historical cache. F-003 tests use temporary directories and injected post-write, pointer, pair and HDF5 failures. Runtime acceptance on shared worker storage is separate from isolated verification.

## Rollout and rollback
Verify preview and job readback before enabling compute. Roll back reader to previous complete generation with explicit identity.
## Risks and production gates
Reject unavailable snapshots and incomplete matrices. Require independent R1 review, CI success and post-deployment read-only acceptance before official work.
