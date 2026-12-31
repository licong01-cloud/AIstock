# F0 Feature Card — Wave-0B architecture ratchet and offline Advisory tests

## Scope

Run `python scripts/arch_ratchet_check.py` against the audited tree at 2f748ce0248a5c2d0552bc3029ec0f811a0db01b plus working changes.
The manifest freezes 194 physical line ceilings above 1,200 (141 above 1,500), the existing router paths and legacy datetime UTC import counts.
New services and routers default to 1,200 lines. New routers keep PostgreSQL access outside the API layer.
Production Python excludes test paths. The checker reports violations without updating the manifest.

## Design Acceptance Index

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
| --- | --- | --- | --- | --- |
| F-001 | backend/tests/watchlist/test_advisory_api.py and test_advisory_program.py | python -m pytest backend/tests/watchlist/test_advisory_api.py backend/tests/watchlist/test_advisory_program.py (45 tests) with psycopg2.connect intercepted, zero calls | verified | none |
| F-002 | scripts/arch_ratchet_check.py and tests/aistock_validation/catalog/arch_ratchet_baseline.json | tests/test_arch_ratchet_check.py covers limits, SQL, UTC and Git state | verified | none |
| F-003 | noxfile.py and file_ownership.yaml | tests/test_arch_ratchet_check.py via classifier sessions validation_center_backend and watchlist_backend | verified | none |

## Verification

Run the three pytest files, the standalone checker and `python -m nox -s l0`.
The existing validation center session executes the regression tests. The repository-wide command remains standalone.

## Production gates

Test and tooling scope only. No runtime rollout, database migration or new approval step.
