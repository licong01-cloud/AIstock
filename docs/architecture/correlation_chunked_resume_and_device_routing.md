# Monthly correlation recovery and numerical device routing (F2)

## Background
CJ_07FADFB64C, BUGS_QE_FACTOR. The full and incremental APIs both aggregate
daily Spearman matrices. A lost worker used to discard the entire window.

## Scope
F-001 restores validated daily pair blocks. F-002 publishes one verified generation.
F-003 enforces numerical device budgets. F-004 recovers monthly metric publication.

## Non-goals
No change to rank, missing-value or EWMA semantics, 01 eligibility, active release
selection, PIT membership, economic decisions, model workloads or official execution.

## Architecture
The WSL worker verifies the monthly envelope, published factor generation and
catalog before opening staging. Under factor_values/.correlation-staging a frozen
digest selects daily NPZ files. Each index covers the entire strict upper triangle
for one trading day. The symmetric array retains NaNs. Empty blocks mark days with
insufficient usable columns. Each file includes the ordered factors, dates, device,
method, engine parameters, monthly preview (release_id, manifest_sha256, pit_version,
universe_key, binding_digest and dates), universe fingerprint, catalog_digest,
cache_generation, pair range, stock count and SHA-256. Flush, fsync and local
rename precede progress notification. Job UUID is excluded from the chunk key.
Retry still loads and validates the panel. Verified blocks bypass ranks and GEMM.
The existing time-ordered reduction and complete finite pair gate run before sealing.

## Contracts
REST, MCP, scheduler, dispatch and WSL carry compute_device, gpu/GPU and allow_gpu.
Monthly jobs default to cpu. An explicit cuda or gpu request needs a compatible
budget and a working CUDA backend. CPU skips even probing torch. The unconfigured
standalone engine retains its historical lazy selection for library callers.
The accelerator only evaluates numerical rank statistics on the selected worker.

## Implementation plan
Write HDF5, SQLite pairs and complete.json in private staging. Verify both stores,
rename the directory to the immutable UUID and atomically replace one catalog JSON
pointer under an OS lock. Replaying the same job checks metadata, HDF5, all pairs
and predecessor. Lost acknowledgements need only readback. A stale attempt cannot
reactivate over a newer pointer. A new job with the same inputs can reuse all days.

01 preflight selects missing and failed names. Dispatch validates the failed row,
worker key, frozen definitions, subset and dataset. Staging copies valid siblings.
After promotion, record publication intent against the worker attempt. On retry
validate the complete manifest, current base, catalog, metrics and value checksums,
then finish the pointer or return the published generation with zero inserted rows.

## Verification plan
Use temporary generations and synthetic panels. Interrupt after day two of four,
compare exact pair records, corrupt one block, rotate identities, interrupt pointer
replacement and simulate lost acknowledgement. Deny CUDA discovery on CPU.

## Design Acceptance Index
F-001 daily recovery, F-002 atomic activation, F-003 device policy, F-004 metric retry.

## Design Acceptance Matrix
| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | correlation_engine.py, correlation_chunks.py | backend/tests/test_correlation_chunks.py | PASS | |
| F-002 | correlation_compute_service.py | backend/tests/test_correlation_chunks.py | PASS | |
| F-003 | correlation_scheduler.py, factor_correlation.py, dispatch_service.py, run_correlation_compute_wsl.py | backend/tests/test_correlation_chunks.py | PASS | |
| F-004 | official_factor_batch_compute_service.py | backend/tests/test_monthly_factor_plan.py | PASS | |

## Rollout and rollback
Deploy matched worker and API revisions after independent audit. Roll back code
with the immutable generation layout intact. Existing catalog pointers stay readable.

## Risks
Private storage scales as days times factor count squared. A full filesystem stops
the job before activation. Interrupted private workspaces can remain on disk.

## Production gates
Source and isolated tests only. Runtime rollout, production writes and official
jobs require their own authorization and readback.
