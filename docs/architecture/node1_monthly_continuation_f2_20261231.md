# Node1 monthly continuation / F2

## Background
CJ_3BDEEFA722 requests CPU placement on node1. A monthly digest includes absolute paths.
The earlier grant pinned its producer. The owner reports the sole D01 retry consumed and active.
This review uses disposable CPU fixtures only.

## Scope
Placement, ordinary result discovery, native custom compute, generation transfer, historical continuation,
segmented monthly decoding and pressure-aware parking. Acceptance covers source behavior in an isolated
worker and controller. Runtime activation has its own evidence requirements below.

## Non-goals
No production rollout, training, job submission, authority mutation or economic acceptance.

## Architecture
Controller resolves the source by dispatch ID, validates both worker envelopes, re-hashes the
catalog and reconstructs the recovery chain. Both hosts share a logical database advisory lock.
The immutable worker owns a local staging generation. Only the controller may advance its
local publication pointer after complete independent file verification and a base check.

## Contracts
Keep explicit host pins. Transport through the configured SSH host with strict existing
host key verification. Pin code, release, attempt, generation, producer and file checksums.
Read the published generation through the same metric and correlation validators.
Separate Windows physical and commit capacity from Linux memory and swap limits.

## Design Acceptance Index
- F-001 Routing and result consumer evidence
- F-002 Native limits and isolated compute
- F-003 Generation transfer, readback and continuation
- F-004 Bounded decoding and exact factor output
- F-005 Admission, runtime telemetry, parking and exact retry

## Implementation plan
Use the pinned worker result API. Bind physical attempts to the stored logical roster.
Require native failure and idle evidence on both hosts and transaction-scoped contention checks.

## Verification plan
Test device constraints, missing or corrupt readback, broken ancestry, altered catalog,
low host memory, transfer interruption and pointer contention. Run temporary CPU fixtures only.

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | task_admission.py, node_execution.py | tests/test_node1_monthly_controller.py and live CPU and GPU preflight | verified | |
| F-002 | task_runtime_probe.py, native_custom_host.py, wsl_custom_compute.py, backend/scripts/run_official_evaluation_wsl.py, backend/scripts/run_official_factor_full_compute_wsl.py, backend/scripts/run_correlation_compute_wsl.py | tests/test_node1_monthly_controller.py, backend/tests/quantevolver/test_monthly_pressure_readback.py CPU entrypoints and quota tests | verified | |
| F-003 | compute_generation_transfer.py, factor_host_continuation.py, factor_compute_preflight.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py bidirectional transfer, failed-delta retry and matrix consumption, tests/test_node1_monthly_controller.py interrupted transfer | verified | |
| F-004 | backtest_base_data_memory_cache.py, official_factor_batch_compute_service.py | backend/tests/quantevolver/test_monthly_pressure_readback.py eager/segmented equality, projection, HDF schema, PIT and parquet digest tests | verified | |
| F-005 | qe_wsl_workload_guard.py, wsl_custom_compute.py, official_factor_batch_compute_service.py | backend/tests/quantevolver/test_wsl_custom_compute.py, backend/tests/quantevolver/test_monthly_pressure_readback.py, tests/test_g13_g14_remote_first_and_cross_host_identity.py pressure continuation | verified | |

## Review record

F-001 preserves explicit binding, code, storage and roster checks. Historical fin_factor consumer
readiness measures parsing and per-attempt name matching. Its archived success flag remains separate
from terminal acceptance of a new worker. F-002 requires a complete pinned inventory, the approved
memory profile, controller telemetry and native evidence. The disposable validation scope proves
component behavior only. F-003 serializes competing inserts and preserves each predecessor. The
projection is read-only. No target claim or physical switch may be inferred from its audit record.

Engineering verification covers handler output, frozen generation resolution and local controller
readback. The temporary harness uses the actual CPU engines and entry points. It supplies synthetic
host counters, an isolated catalog and market calendar, and substitutes a local metric ledger and
temporary matrix sink for external writes. Runtime identity and filesystem ownership checks are
tested separately. Live release installation and job authority remain operator responsibilities.

## Segmented load and calculation contract

Keep the static AST projection, including conservative full width on ambiguous reads. Read the
table in 65,536-row blocks and projected Parquet in four-column groups with bounded row batches.
Preserve the original decoder for small inputs and non-table or unsupported HDF schemas.
Reassemble the ordered, typed, date-filtered window before execution. Preserve rolling warmup,
next-session margin availability, eligibility, NaN, ranking, TWAP and cache format. Segment the
monthly roster by configured batch width and requested workers. Drain each successful frame
before accepting another large parent metric wave in the official scope.

The cgroup current sample already includes the resident shared base. Credit only live child
anonymous growth beyond the inherited anonymous footprint, capped by job growth and job anon.
Missing evidence earns zero credit. Require complete PSS coverage, otherwise use complete USS
or raw RSS. Never add process estimates to the cgroup charge. Keep swap-in liability and shared
dataset bytes separate. Continue to require verified Windows 20 GiB start and 16 GiB post-allocation
physical memory, Linux reserve and the unchanged factor and metric worker envelopes.

## Pressure and recovery contract

| Boundary | RAM GiB | Swap GiB | Decision |
| --- | --- | --- | --- |
| Training slice | 56 | 32 | Account for all live leases and check parent headroom. |
| Official factor scope | 40 | 24 | Require the exact job profile. Stop at 8192 MiB net job swap growth or a stricter configured stop. |
| Ordinary CPU | 20 | 16 | Keep the separate ordinary lease. CPU evaluation uses its existing official profile. |

Report host paging counter deltas divided by monotonic elapsed seconds, job and slice occupancy,
host swap free, worst host/slice/job full memory and I/O PSI and free space. Reuse the existing
10%/20% full PSI avg10 limits. Stop additional work when gross paging would move the growth
budget within ten seconds, or free disk or host swap falls below the 4 GiB reserve. Host paging
counters cover all tasks. A receipt cannot attribute that traffic to one worker.

Keep the existing hard stops. A refusal stops new factor or metric launches. Drain validated
outputs, classify deferred names, seal values and metrics, and atomically replace the attempt
index and checkpoint. A parked attempt reports failed with a retry list and leaves publication
untouched. Reuse the exact recorded source generation. An authorized successor verifies all
successful file and metric digests, stages the missing set under its own attempt and publishes
only after whole-roster verification. A fresh directory protects the sealed predecessor.
The existing zero-output path retains its original physical generation and batch ID. An output
without a verified marker is ineligible for reuse. Every retry still requires the existing claim.

## Operator Activation Checklist

- [ ] Operator pins the reviewed release on the hosts and reads back the complete worker inventory,
  handler digests, dataset binding, temporary directory, disk reserve, transport and controller capacity.
- [ ] Operator verifies the approved native slice and per-kind limits, applicable host and job
  telemetry, strict SSH identity and the release-bound production consumer path before activation.
- [ ] Owner reconciles the current native attempt, ledger and lease. The old grant is consumed.
  Any future physical rebinding requires a separate exact authority decision. Preserve predecessors.
- [ ] After activation, read back producer attempt, execution node, publication digest, controller
  pointer and D02 generation. Full 606-factor economic and operational validation stays
  `UNVERIFIED_IN_PROD_D01_ACTIVE` during this source review.

## Design compliance review

F-001 through F-005 have executable checks for success and rejection. No catalog substitution,
silent metric completion, implicit full retry or unverified transfer can advance the pointer.
Pressure gates preserve the business stops, frozen source and eligible population. Bounded reads
do not introduce new factor evaluation windows. No new role, manual release control or approval
path is introduced. Rerun admission against the exact approved runtime before placement.

## Rollout and rollback
Independent review precedes merge. Roll back source through a revert. Keep original claims and receipts.

## Independent evidence checks
The remote scheduler and controller both supply status and native identity. Check both native
process tables and isolation groups as well. Missing ledger data, controller capacity or temporary
workspaces reject the candidate. Crash recovery uses the exact sealed marker and previous pointer.
Never equate historical result consumption with a newly completed experiment.

## Risks
A disconnect leaves an unresolved native attempt. Reject concurrent retries and pointer races.
Controller admission must fail when host telemetry or worker isolation is unavailable.

## Production gates
CODEX_CHIEF owns the single retry. Host rebinding needs an explicit authority decision.
No production service or data changes in engineering validation.
