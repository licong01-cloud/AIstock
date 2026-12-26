# Architecture retirement map (F1)

## Background
CodeGraph excludes sources larger than 1 MiB. A missing graph obscures callers of legacy code.

## Scope
Pipeline inventory, registry, CLI extraction and nightly publication. CodeGraph is the sole nightly source of truth. UA is manual legacy only.

## Non-goals
No automatic deletion, trading runtime changes, model requests or deployment.

## Design Acceptance Index
- F-001 Preserve CLI hooks and keep both files below 950000 bytes.
- F-002 Enumerate all tracked files and validate lifecycle and ownership.
- F-003 Report dependencies, entry bindings and blockers with snapshot provenance.
- F-004 Publish after successful graph export without paid calls.

## Implementation plan
First matching glob wins. Double star crosses directories. LOC counts nonblank text lines.
Git history counts commits touching any current member once per module, without following renames.
Read node file paths and aggregate directed edges. When unavailable, resolve static Python imports
and JS/TS module specifiers. Traverse from CORE and bound modules. A KEEP caller also blocks removal.
Run python scripts/build_architecture_retirement_map.py with --output pointing to the state JSON.
The default history window is 90 days. --days changes that window under the fixed commits_90d field.

## Verification plan
Run pytest on the workflow, adapter and map tests. Compare the JSON totals with git ls-files
and inspect graph freshness and HEAD before consuming the initial snapshot.

## Design Acceptance Matrix
| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | scripts/aistock_issue_workflow_closure.py | backend/tests/scripts/test_aistock_issue_workflow_fast.py | PASS | none |
| F-002 | docs/architecture/module_registry.yaml | tests/scripts/test_build_architecture_retirement_map.py | PASS | none |
| F-003 | scripts/build_architecture_retirement_map.py | tests/scripts/test_build_architecture_retirement_map.py | PASS | none |
| F-004 | .github/workflows/code-intelligence-refresh.yml | backend/tests/scripts/test_code_intelligence_adapter.py | PASS | none |

## Risks
Static imports miss dynamic dispatch and external callers. Stale graphs can miss recent references.
SAFE_TO_RETIRE is an inventory filter. Review the notes and caller samples before a separate removal decision.

## Production gates
No production migrations or service actions. The nightly job replaces only the map after serialization.
