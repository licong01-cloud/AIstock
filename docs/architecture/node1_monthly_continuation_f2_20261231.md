# Node1 monthly continuation / F2

## Background
CJ_3BDEEFA722 requests CPU placement on node1. A monthly digest includes absolute paths.
The remaining execution grant pins the legacy producer, so diagnostics must be side-effect free.

## Scope
Placement, ordinary result discovery, native custom compute, generation transfer, historical continuation.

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
| F-002 | task_runtime_probe.py, native_custom_host.py, wsl_custom_compute.py | tests/test_node1_monthly_controller.py and scripts/validate_node1_monthly_transport.py | blocked | Native component receipts exist. The configured node has no pinned release or approved production slice. |
| F-003 | compute_generation_transfer.py, factor_host_continuation.py, factor_compute_preflight.py | tests/test_g13_g14_remote_first_and_cross_host_identity.py and tests/test_node1_monthly_controller.py | blocked | Synthetic D02 consume and frozen controller projection verified. The two-ended retry, including partial staging, is not admitted. |

## Review record

F-001 preserves explicit binding, code, storage and roster checks. Historical fin_factor consumer
readiness measures parsing and per-attempt name matching. Its archived success flag remains separate
from terminal acceptance of a new worker. F-002 requires a complete pinned inventory, the approved
memory profile, controller telemetry and native evidence. The disposable validation scope proves
component behavior only. F-003 serializes competing inserts and preserves each predecessor. The
projection is read-only. No target claim or physical switch may be inferred from its audit record.

The feature remains blocked for runtime review. A draft branch carries these findings without
requesting production acceptance. A source commit cannot provision worker state or modify the single grant.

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
