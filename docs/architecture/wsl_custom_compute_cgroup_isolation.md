# WSL custom compute isolation ? P0 ? F2

## Background and scope

ATT_1CD60CAC0C9F, native 286. The deployed worker starts a new session which inherits the
4 GiB RAM / 4 GiB swap API group. Kernel OOM during universe preparation removed the waiter.
The two official scripts and correlation must prove placement before importing compute.

## Non-goals

Keep control limits, Windows reserves, monthly release, PIT, roster, dates and publication rules.
The controller carries forward the frozen envelope without reselecting the active release.

## Architecture and contracts

The payload includes compute_isolation=qe-custom-scope-v1. Legacy envelopes enter by default.
Apply qe_wsl_resource_isolation's CPU guard policy, lease lock, pressure checks and user bus.
Exec systemd-run --user --scope --slice=qe-training.slice in the original session. Verify PID,
session, lease, kernel path, memory.high/max, swap and group OOM before importing compute.
Each CPU scope reserves 20/16 GiB within shared 56/32. Explicit CUDA contracts use
the existing GPU lease of 32/16 GiB. The paired #7690 chunk route and metric-only
publication retry stay within kernel verification. An empty attempt has no publication
record and takes its own exclusive path before ordinary checkpoint lookup. The initial JSON progress proof carries
kernel current/max RAM and swap, estimated base and worker peak, headroom and worker count.
Take the minimum of job free RAM, parent free RAM and host availability after the guard reserve.
Deduct outstanding base allocation and 1 GiB margin. Swap contributes zero to worker capacity.
Recheck before factor, metric and matrix work. Zero capacity aborts. Correlation executes serially.

## Design Acceptance Index

- F-001. Entry isolation, group OOM, leases and terminal failure.
- F-002. Kernel-aware concurrency.
- F-003. Native reconciliation and exclusive same-generation recovery.

## Implementation plan

Exec preserves log descriptors, PID, group signal delivery and return code. Deployed worker_stub
waits, records returncode and sets fail. queue_stub recovers PID records. server exposes native
status and progress. Dispatch observes fail on the next health cycle. The metrics observer consumes
the terminal dispatch update. Recommend RD-Agent persist PID incarnation, scope and exit together
and reconcile running custom records after an API crash. The deployed allow-list resolves AIstock scripts.

## Verification plan

Run python -m pytest backend/tests/quantevolver/test_wsl_custom_compute.py plus monthly,
official compute, correlation, guard and MCP tests. An isolated Ubuntu scope probe with private
lease storage preserved session leader PID and exit 17. Kernel readback showed a 20 GiB
job under 56 GiB, swap 16/32 GiB and a three-worker bootstrap ceiling on a 57 GiB host. The owner must check launch from 9000.

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | backend/services/quantevolver/wsl_custom_compute.py, backend/services/dispatch_service.py | backend/tests/quantevolver/test_wsl_custom_compute.py | Passed | - |
| F-002 | backend/services/quantevolver/official_factor_batch_compute_service.py, backend/services/quantevolver/correlation_compute_service.py | backend/tests/quantevolver/test_wsl_custom_compute.py | Passed | - |
| F-003 | backend/services/quantevolver/factor_zero_base.py, backend/services/quantevolver/factor_compute_preflight.py, backend/routers/quantevolver.py | backend/tests/quantevolver/test_wsl_custom_compute.py | Passed | - |

## Rollout and rollback

1. Owner deploys reviewed SHA to the AIstock path resolved by worker_stub. Restore
   rdagent-qe-api.service (9000) after OOM. Restart 8001 after merge and controller sync.
   Verify service health, control 4/4, user bus, training 56/32 and shared staging path.
   Check job and dispatch against native 286 with submissions quiescent.
2. If 286 remains running after restore, the authorized owner can run
   `python -m backend.services.quantevolver.factor_zero_base --mark-orphan-failed 4bf1e142-ceab-4d9b-9c21-b791c942cd38 --scheduler-state <absolute-worker-scheduler-root>`
   from the deployed controller root. Use the scheduler root recorded in incident artifact 14.
   The worker-side inspection script returns a fresh manifest over stdout. Only the scheduler
   API accepts the status update. The controller never opens worker ledgers. This incident-specific operation checks the new API
   incarnation, process list, task/log hashes, PID absence, zero results and staging before
   posting fail and reading it back. Keep native submissions quiescent during the status
   update because the deployed scheduler rewrites the task ledger. Require controller and business failure readback.
3. On separate owner authorization use retry-failed for the original dispatch once. Retain
   worker lineage with a distinct native attempt. Recheck frozen release, binding, definitions,
   ordered names, zero progress and empty staging. Exclusively claim the original generation
   and calc_batch_id with recovery.json. Preserve old progress bytes. Check the new receipt
   and control health. Stop on ambiguous claim or changed evidence.
4. Roll back by suspending submissions and reverting source after scopes drain.
   Retain staging and failed receipts.

## Risks and failure modes

A missing PID or timeout alone cannot prove death. Unknown limits, live work, missing evidence,
publication and partial outputs block the zero-base path. Scheduler wait observes a nonzero
exit after group OOM. API loss still requires reconciliation.

## Production gates

286 is conditionally recoverable in place. Current native running blocks submission.
Owner authorizes service recovery, status repair and execution separately. An exclusive
claim and transaction lock protect the generation from competing retries.
