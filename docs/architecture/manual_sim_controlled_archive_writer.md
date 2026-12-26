# Manual simulation controlled archive writer (F2)

## Background and scope

The ten-slot manual account study has no model or factors. Its seal and experiment identity bind the compiled scenario, input snapshot and economics. This implementation addresses P0 defects 1?3 in REPORT__P0_TEN_ACCT_AND_P1_41_ITEMS__20261226.md.

## Non-goals

Economic starts, terminal-event ingestion, historical debt, Hub mutations, model publication and production activation require separate authority. This adapter admits completed VALID results only.

## Architecture and contracts

Hub issues MSC_ plus 16 uppercase hexadecimal characters. Pass that exact value as hub_claim_id to claim_slot with the approved group, slot and all 64 economic digest characters. The local SQLite mirror uses this primary key. A local msim_claim_ fixture cannot pass controlled admission. Hub owns sequencing and dispatch.

Use archive_run_id(claim, slot) before dispatch. The existing extractor computes qear_run_ plus the first 24 hex digits of canonical SHA256 JSON over source_system=manual_offline_sim, source_id=MSC claim, source_sub_id=01 through 10, run_type=single_experiment. The stored source_type is manual_account_study. Bind that archive key as external_run_id on dispatch and verification. Hub matches the archive receipt record_id. external_job_id carries the claim. execution_attempt_id is the separate msim_run_ execution trace bound to the claim and economic digest. The Hub job and attempt remain in result.source.

The repository uses logical_experiment_id=manual_sim: plus 24 digest characters. Advisory locks cover the full digest, logical key, claim and group/slot in sorted order. Read all matching owners. A different full identity, source, sealed payload or readback fingerprint aborts the transaction. An exact retry verifies existing rows. The transaction inserts only run, run_source, run_config, run_reproducibility_manifest, run_data_context, run_account_summary, run_metric, raw_payload and ingest_history in qe_archive. INGEST history carries the verified fingerprint in the same commit. Reopen a read-only connection and compare the independent digest before returning the Hub export.

## Design Acceptance Index

F-001 covers lifecycle and projection. F-002 covers append and independent verification. F-003 covers Hub mirroring. F-004 covers sealed CLI recovery.

## Implementation plan

The bridge seals evidence after both duplicate lookups. The classifier rechecks the plan and experiment SHA, dates, slot and seal. The service selects the controlled repository on eligible manual writes. The regular QE classifier retains its existing factor/model rules.

## Verification plan

Run tests/manual_offline_sim and QE lifecycle, schema and repository suites. The SQLite harness derives column names from backend/db/init_qe_archive_schema.py and adapts transaction locks and JSON projections. It exercises the real archive service, repository, verifier and Hub export. DEV credentials enable the isolated PostgreSQL LIKE-schema round trip. PostgreSQL locks, defaults, type adaptation and constraints require that separate result.

## Design Acceptance Matrix

| design_item | implementation_refs | test_or_evidence | status | gap_or_exception |
|---|---|---|---|---|
| F-001 | admission.py and asset_lifecycle.py | tests/manual_offline_sim/test_controlled_writer.py::test_projection_and_tampering | PASS | none |
| F-002 | controlled_writer.py | tests/manual_offline_sim/test_controlled_writer.py::test_disconnect_retry | PASS | none |
| F-003 | checkpoint_store.py and archive_bridge.py | tests/manual_offline_sim/test_controlled_writer.py::test_claim_conflicts_and_dispatch | PASS | none |
| F-004 | manual_offline_sim_cli.py | tests/manual_offline_sim/test_controlled_writer.py::test_cli_defaults_to_preview | PASS | none |

## Rollout and rollback

Run `python scripts/manual_offline_sim_cli.py archive-only --bundle <sealed.json>` to preview. The DEV operator pins the exact approved scope JSON file bytes through MANUAL_SIM_DEV_AUTH_SHA256. The scope binds DEV, revision, node, job, attempt, envelope and run. Supply --allow-db-write and --authorization with that file for DEV only. TDX_DB_DEV_USER and TDX_DB_DEV_PASSWORD are process settings. Revoke the pin to disable CLI append. Revert the code for rollback. Preserve committed rows for reconciliation.

## Risks and production gates

On connection loss reuse the same sealed file and scope. On conflict stop and reconcile the original owner. The receipt certifies warehouse readback only. Production remains closed pending isolated DEV PostgreSQL evidence, owner approval for the exact operation and independent Hub acceptance.
