"""Compare a committed QE archive against the source records sent to the writer."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from .models import RunSourceRecord, canonical_json_dumps, sha256_json, sha256_text, to_record_dict
from .payload_extractor import ExtractedArchivePayload, QEArchivePayloadExtractor
from .semantic_identity import IDENTITY_PARAM, MANUAL_SIM_IDENTITY_SCHEMA, parse_identity

if TYPE_CHECKING:
    from .repository import QEArchiveRepository


METRIC_FIELDS = (
    "metric_key",
    "metric_scope",
    "period_start",
    "period_end",
    "horizon",
    "freq",
    "value_num",
    "value_text",
    "value_json",
)


def _metric_signatures(records: Sequence[Any]) -> Counter[str]:
    signatures: Counter[str] = Counter()
    for row in map(to_record_dict, records):
        metric = {field: row[field] for field in METRIC_FIELDS}
        if metric["value_num"] is not None:
            metric["value_num"] = float(metric["value_num"]) or 0.0
        signatures[canonical_json_dumps(metric)] += 1
    return signatures


def _payload_hash(record: Mapping[str, Any]) -> str | None:
    if record["payload_json"] is not None:
        return sha256_json(record["payload_json"])
    if record["payload_text"] is not None:
        return sha256_text(record["payload_text"])
    return None


def _source_payload_hash(record: Mapping[str, Any]) -> str | None:
    if record["payload_type"] != "qe_completion_payload":
        return _payload_hash(record)
    raw = record["payload_json"]
    if not isinstance(raw, Mapping) or not isinstance(raw.get("_qe_asset_lifecycle"), Mapping):
        return _payload_hash(record)
    lifecycle = {
        key: value for key, value in raw["_qe_asset_lifecycle"].items()
        if key not in {"classified_at", "warehouse_status", "asset_status", "protected_owner_count", "asset_reason_code"}
    }
    return sha256_json({**raw, "_qe_asset_lifecycle": lifecycle})


def manual_records(expected: ExtractedArchivePayload) -> dict[str, dict[str, Any]]:
    """All business columns, including nullable fields, shared by INSERT and readback."""
    if len(expected.data_contexts) != 1 or expected.account_summary is None:
        raise ValueError("Incomplete manual archive")
    return {
        "run_account_summary": to_record_dict(expected.account_summary),
        "run_data_context": to_record_dict(expected.data_contexts[0]),
        "run_reproducibility_manifest": to_record_dict(expected.reproducibility_manifest),
    }


def verify_committed_archive(
    expected: ExtractedArchivePayload, observed: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Return a verification result from a separate warehouse query."""

    failures: list[str] = []
    if observed is None:
        failures.append("ARCHIVE_SOURCE_MAPPING_MISSING")
    else:
        if (
            observed["logical_experiment_id"] != expected.run.logical_experiment_id
            or observed["status"] != expected.run.status
            or observed["research_valid"] != expected.run.research_valid
        ):
            failures.append("ARCHIVE_RUN_IDENTITY_MISMATCH")
        if not observed["archived_at"]:
            failures.append("ARCHIVE_COMMIT_TIMESTAMP_MISSING")
        if not expected.config.config_capture_complete or observed["config_capture_complete"] is not True:
            failures.append("ARCHIVE_CONFIGURATION_INCOMPLETE")
        if (
            observed["config_sha256"] != expected.config.config_sha256
            or sha256_json(observed["canonical_config"]) != expected.config.config_sha256
            or observed["factor_list"] != expected.config.factor_list
            or observed["factor_count"] != expected.run.factor_count
        ):
            failures.append("ARCHIVE_CONFIG_IDENTITY_MISMATCH")
        if not expected.metrics or _metric_signatures(observed["metrics"]) != _metric_signatures(expected.metrics):
            failures.append("ARCHIVE_METRICS_MISMATCH")

        if expected.source.source_system == "manual_offline_sim":
            stored = observed.get("manual_records") or {}
            for table, record in manual_records(expected).items():
                if sha256_json(stored.get(table)) != sha256_json([record]):
                    failures.append(f"ARCHIVE_{table.upper()}_MISMATCH")

        source_payloads = {
            row.payload_type: _source_payload_hash(to_record_dict(row)) for row in expected.raw_payloads
        }
        stored_payloads = observed["raw_payloads"]
        if (
            not source_payloads.get("qe_completion_payload")
            or not source_payloads.get("qe_metrics_payload")
            or len(stored_payloads) != len(source_payloads)
            or {row["payload_type"]: _source_payload_hash(row) for row in stored_payloads} != source_payloads
            or any(row["payload_sha256"] != _payload_hash(row) for row in stored_payloads)
        ):
            failures.append("ARCHIVE_ORIGINAL_PAYLOAD_MISMATCH")

    return {
        "passed": not failures,
        "archive_state": "ARCHIVE_PENDING" if failures else "ARCHIVED_VERIFIED",
        "failures": failures,
        "readback_sha256": committed_readback_sha256(observed) if not failures else None,
    }


def committed_readback_sha256(observed: Mapping[str, Any]) -> str:
    """Bind reuse to the committed source, config and result, independent of SQL row order."""

    return sha256_json({
        **({"manual_records": observed["manual_records"]} if observed.get("manual_records") is not None else {}),
        "logical_experiment_id": observed["logical_experiment_id"],
        "status": observed["status"],
        "research_valid": observed["research_valid"],
        "config_sha256": observed["config_sha256"],
        "canonical_config": observed["canonical_config"],
        "factor_list": observed["factor_list"],
        "factor_count": observed["factor_count"],
        "config_capture_complete": observed["config_capture_complete"],
        "metrics": _metric_signatures(observed["metrics"]),
        "payloads": sorted(
            (row["payload_type"], row["payload_sha256"], _payload_hash(row))
            for row in observed["raw_payloads"]
        ),
    })

HUB_ARCHIVE_SCHEMA = "aistock_experiment_archive_v1"
PROOF_STATES = ("INCOMPLETE_IDENTITY", "EXACT_REUSE", "NEAR_MATCH", "DISTINCT", "NOT_APPLICABLE")


class HubArchiveExportError(ValueError):
    """The persisted result cannot be presented as Hub delivery evidence."""


def assemble_hub_delivery(
    exports: Sequence[Mapping[str, Any]], *, expected_jobs: Sequence[str], attempt_id: str,
    stage: str, node_revision: int, node_id: str, environment: str,
    legacy_blocked_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """Validate a complete declaration against the job inventory frozen before export."""
    if len(set(legacy_blocked_ids)) > 1:
        raise HubArchiveExportError("ARCHIVE_AMBIGUOUS_BLOCKED_RECEIPTS")
    jobs = set(expected_jobs)
    if not jobs or len(jobs) != len(expected_jobs) or len(exports) != len(jobs):
        raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
    scope = {"attempt_id": attempt_id, "stage": stage, "node_revision": node_revision}
    expected = {"node_id": node_id, "stage": stage, "node_revision": node_revision,
                "schema_version": HUB_ARCHIVE_SCHEMA}
    objects = {}
    runs = []
    receipts = []
    for bundle in exports:
        if any(bundle.get(key) != value for key, value in scope.items()):
            raise HubArchiveExportError("ARCHIVE_SCOPE_MISMATCH")
        if len(bundle.get("experiment_runs", [])) != 1 or len(bundle.get("archive_readback", [])) != 1:
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        run = bundle["experiment_runs"][0]
        receipt = bundle["archive_readback"][0]
        job = receipt.get("job_id")
        if job not in jobs or run["source"].get("job_id") != job or run["source"].get("attempt_id") != attempt_id:
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        jobs.remove(job)
        archive_state = {"SUCCEEDED": "ARCHIVED_VERIFIED", "FAILED": "FAILED_ARCHIVED",
                         "SKIPPED": "SKIPPED_ARCHIVED"}.get(run.get("state"))
        if not archive_state or receipt.get("archive_state") != archive_state:
            raise HubArchiveExportError("ARCHIVE_RESULT_STATE_MISMATCH")
        evidence = bundle["objects"]
        references = {
            run["result_sha256"]: "EXPERIMENT_RESULT",
            receipt["readback_sha256"]: "EXPERIMENT_ARCHIVE_READBACK",
            receipt["duplicate_check"]["warehouse_ref"]: "EXPERIMENT_DUPLICATE_CHECK",
            receipt["duplicate_check"]["in_flight_ref"]: "EXPERIMENT_DUPLICATE_CHECK",
        }
        for ref, kind in references.items():
            body = evidence.get(ref)
            if not body or sha256_json(body) != ref or body.get("type") != kind:
                raise HubArchiveExportError("ARCHIVE_DIGEST_MISMATCH")
            objects[ref] = body
        original = evidence[run["result_sha256"]]
        proof = evidence[receipt["readback_sha256"]]
        if (
            proof.get("environment") != environment
            or any(obj.get(k) != v for obj in (original, proof) for k, v in expected.items())
            or any(original.get(k) != run[k] for k in ("source", "state", "metrics"))
            or any(proof.get(k) != v for k, v in run.items())
            or any(proof.get(k) != v for k, v in receipt.items() if k not in {"readback_sha256", "job_id"})
        ):
            raise HubArchiveExportError("ARCHIVE_SCOPE_MISMATCH")
        runs.append(run)
        receipts.append(receipt)
    return {**scope, "experiment_runs": runs, "archive_readback": receipts, "objects": objects}


def export_job_manifest(
    repository: QEArchiveRepository, *, jobs: Sequence[Mapping[str, Any]],
    reports: Sequence[Mapping[str, Any]], receipt: Mapping[str, Any], **scope: Any,
) -> dict[str, Any]:
    """Join frozen jobs to one original report, then independently read each native record."""
    if not receipt.get("path") or not receipt.get("report_id") or not receipt.get("sha256"):
        raise HubArchiveExportError("ARCHIVE_RECEIPT_BINDING_REQUIRED")
    matches = [row for row in reports if row.get("report_id") == receipt["report_id"]]
    if len(matches) != 1 or matches[0].get("path") != receipt["path"] or sha256_json(matches[0]) != receipt["sha256"]:
        raise HubArchiveExportError("ARCHIVE_RECEIPT_ORIGINAL_MISMATCH")
    report = matches[0]
    if any(report.get(key) != value for key, value in scope.items()):
        raise HubArchiveExportError("ARCHIVE_RECEIPT_SCOPE_MISMATCH")
    if report.get("kind") not in {"BLOCKED", "PROGRESS", "CHECKPOINT", "COMPLETED"}:
        raise HubArchiveExportError("ARCHIVE_RECEIPT_KIND_MISMATCH")
    if report.get("job_ids") is not None and report["job_ids"] != [job.get("job_id") for job in jobs]:
        raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
    if not jobs or list(jobs) != report.get("jobs"):
        raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")

    bundles = []
    external = set()
    job_ids = []
    required = ("record_id", "job_id", "attempt_id", "task_id", "source_system", "source_type", "source_id")
    for job in jobs:
        if any(not isinstance(job.get(k), str) or not job[k].strip() for k in required):
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        native_id = job.get("external_job_id")
        if native_id is not None and (not isinstance(native_id, str) or not native_id.strip()):
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        if job.get("source_sub_id") is not None and not isinstance(job["source_sub_id"], str):
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        native_key = (job["source_system"], native_id or job["source_id"], job.get("source_sub_id"))
        if native_key in external or job["attempt_id"] != scope["attempt_id"]:
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        external.add(native_key)
        job_ids.append(job["job_id"])
        source = RunSourceRecord(job["record_id"], job["source_system"], job["source_type"],
                                 job["source_id"], job.get("source_sub_id"))
        bundle = export_hub_readback(repository, source, job_id=job["job_id"], **scope)
        actual = bundle["experiment_runs"][0]["source"]
        if (set(job) - {"record_id"} != set(actual)
                or any(job.get(key) != value for key, value in actual.items())):
            raise HubArchiveExportError("ARCHIVE_JOB_MAPPING_CONFLICT")
        bundles.append(bundle)
    delivery = assemble_hub_delivery(bundles, expected_jobs=job_ids, **scope)
    manifest = {"schema_version": HUB_ARCHIVE_SCHEMA, **scope, "jobs": list(jobs), "receipt": dict(receipt)}
    return {"manifest": manifest, "manifest_sha256": sha256_json(manifest), "delivery": delivery}


def verify_reuse_owner(
    repository: QEArchiveRepository, raw: Mapping[str, Any], source: RunSourceRecord, environment: str | None = None,
) -> dict[str, Any]:
    """A reference owns only its binding. Metrics, semantic identity and digests belong to the original."""
    sealed = raw["hub_archive_evidence"]
    ref = sealed.get("reuse_ref")
    if not isinstance(ref, Mapping) or not all(
        ref.get(key) for key in ("record_id", "source_system", "source_type", "source_id", "result_sha256")
    ):
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_READBACK_REQUIRED")
    owner = RunSourceRecord(ref["record_id"], ref["source_system"], ref["source_type"],
                            ref["source_id"], ref.get("source_sub_id"))
    if owner.run_id == source.run_id or owner.run_id == repository.terminal_history_id(owner):
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_READBACK_REQUIRED")
    committed = repository.get_committed_run_readback(owner)
    if not committed or not committed["research_valid"] or not committed["config_capture_complete"]:
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_UNVERIFIED")
    owner_env = {"aistock": "PRODUCTION", "aistock_dev": "DEV"}.get(committed["database_name"])
    if not owner_env or (environment and owner_env != environment):
        raise HubArchiveExportError("ARCHIVE_ENVIRONMENT_MISMATCH")
    original = next((row["payload_json"] for row in committed["raw_payloads"]
                     if row["payload_type"] == "qe_completion_payload"), {})
    original_result = original.get("hub_archive_evidence", {}).get("result", {})
    if (
        original_result.get("state") != "SUCCEEDED" or original_result.get("metrics") != raw["metrics"]
        or ref["result_sha256"] != sha256_json(original_result)
        or raw["task_id"] == committed["task_id"]
        or (source.source_system, source.source_id, source.source_sub_id)
        == (owner.source_system, owner.source_id, owner.source_sub_id)
    ):
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_MISMATCH")
    owner_export = export_hub_readback(
        repository, owner, node_id=original_result["node_id"], stage=original_result["stage"],
        node_revision=original_result["node_revision"], attempt_id=original_result["source"]["attempt_id"],
        job_id=original_result["source"]["job_id"], environment=owner_env,
    )
    checked = owner_export["archive_readback"][0]["duplicate_check"]
    target = QEArchivePayloadExtractor().extract(raw)
    signature = parse_identity((target.config.runtime_flags or {}).get(IDENTITY_PARAM) or {})
    if (
        signature.missing or signature.experiment_sha256 != checked["identity_sha256"]
        or signature.experiment_sha256 != sealed["duplicate_check"]["identity_sha256"]
        or checked["factor_list"] != target.config.factor_list
        or sha256_json(original_result) != owner_export["experiment_runs"][0]["result_sha256"]
    ):
        raise HubArchiveExportError("ARCHIVE_REUSE_IDENTITY_MISMATCH")
    return {"record_id": owner.run_id, "source": original_result["source"],
            "result_sha256": ref["result_sha256"], "identity_sha256": signature.experiment_sha256}


def export_hub_readback(
    repository: QEArchiveRepository,
    source: RunSourceRecord,
    *,
    node_id: str,
    stage: str,
    node_revision: int,
    attempt_id: str,
    job_id: str,
    environment: str,
) -> dict[str, Any]:
    """Export content-addressed objects from an independent read of the persisted run."""

    observed = repository.get_committed_run_readback(source)
    if observed is None and source.run_id == repository.terminal_history_id(source):
        observed = repository.get_terminal_event(source)
    if observed is None:
        raise HubArchiveExportError("ARCHIVE_SOURCE_MAPPING_MISSING")
    terminal = "record_id" in observed
    state = {"completed": "SUCCEEDED", "succeeded": "SUCCEEDED", "success": "SUCCEEDED",
             "failed": "FAILED", "skipped": "SKIPPED", "cancelled": "FAILED", "canceled": "FAILED",
             "timeout": "FAILED", "interrupted": "FAILED"}.get(observed["status"])
    is_reference = terminal and state == "SUCCEEDED"
    if state is None or (not terminal and state != "SUCCEEDED"):
        raise HubArchiveExportError("ARCHIVE_RESULT_STATE_MISMATCH")
    database_environment = {"aistock": "PRODUCTION", "aistock_dev": "DEV"}.get(observed["database_name"])
    if database_environment is None or database_environment != environment:
        raise HubArchiveExportError("ARCHIVE_ENVIRONMENT_MISMATCH")

    raw = next(
        (row["payload_json"] for row in observed["raw_payloads"]
         if row["payload_type"] == "qe_completion_payload"),
        None,
    )
    if not isinstance(raw, Mapping) or not isinstance(raw.get("hub_archive_evidence"), Mapping):
        raise HubArchiveExportError("ARCHIVE_ORIGINAL_RESULT_MISSING")
    sealed = raw["hub_archive_evidence"]
    result = sealed.get("result")
    if not isinstance(result, Mapping):
        raise HubArchiveExportError("ARCHIVE_ORIGINAL_RESULT_MISSING")
    if terminal and not is_reference and not str(result.get("reason") or "").strip():
        raise HubArchiveExportError("ARCHIVE_NON_SUCCESS_REASON_REQUIRED")
    expected_source = {
        "task_id": observed["task_id"],
        "attempt_id": attempt_id,
        "job_id": job_id,
        "external_job_id": raw.get("external_job_id"),
        "source_system": source.source_system,
        "source_type": source.source_type,
        "source_id": source.source_id,
        "source_sub_id": source.source_sub_id,
    }
    expected_result = {
        "type": "EXPERIMENT_RESULT",
        "schema_version": HUB_ARCHIVE_SCHEMA,
        "node_id": node_id,
        "stage": stage,
        "node_revision": node_revision,
        "source": expected_source,
        "state": state,
    }
    if any(result.get(key) != value for key, value in expected_result.items()):
        raise HubArchiveExportError("ARCHIVE_ORIGINAL_RESULT_MISMATCH")

    original_metrics = next(
        (row["payload_json"] for row in observed["raw_payloads"]
         if row["payload_type"] == "qe_metrics_payload"),
        None,
    )
    if not isinstance(original_metrics, Mapping) or original_metrics != result.get("metrics"):
        raise HubArchiveExportError("ARCHIVE_METRICS_MISMATCH")

    extracted = QEArchivePayloadExtractor().extract(
        raw,
        event_type=observed.get("source_metadata", {}).get("event_type"),
        source_system=source.source_system,
        source_id=source.source_id,
        source_sub_id=source.source_sub_id,
    )
    if terminal and repository.terminal_history_id(extracted.source) != source.run_id:
        raise HubArchiveExportError("ARCHIVE_SOURCE_MAPPING_MISSING")
    if not terminal and (
        extracted.run.run_id != source.run_id
        or not verify_committed_archive(extracted, observed)["passed"]
        or repository.get_verified_readback_sha256(source.run_id) != committed_readback_sha256(observed)
    ):
        raise HubArchiveExportError("ARCHIVE_READBACK_UNVERIFIED")

    duplicate_check = sealed.get("duplicate_check")
    if not isinstance(duplicate_check, Mapping):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISSING")
    fields = ("state", "identity_sha256", "factor_list", "missing_identity", "differences")
    if any(field not in duplicate_check for field in fields):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISSING")

    objects: dict[str, dict[str, Any]] = {}
    check = {field: duplicate_check[field] for field in fields}
    if check["factor_list"] != (extracted.config.factor_list if terminal else observed["factor_list"]):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")
    raw_identity = (extracted.config.runtime_flags or {}).get(IDENTITY_PARAM)
    identity = parse_identity(raw_identity if isinstance(raw_identity, Mapping) else {})
    is_manual_sim = (
        source.source_system == "manual_offline_sim"
        and isinstance(raw_identity, Mapping)
        and raw_identity.get("schema_version") == MANUAL_SIM_IDENTITY_SCHEMA
    )
    if source.source_system == "manual_offline_sim" and not is_manual_sim:
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_IDENTITY_UNVERIFIED")
    if is_manual_sim:
        if check["factor_list"] != []:
            raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")
        if (
            duplicate_check.get("source_system") != "manual_offline_sim"
            or duplicate_check.get("identity_protocol") != MANUAL_SIM_IDENTITY_SCHEMA
        ):
            raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")
        check["source_system"] = "manual_offline_sim"
        check["identity_protocol"] = MANUAL_SIM_IDENTITY_SCHEMA
    if check["identity_sha256"] != identity.experiment_sha256:
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_IDENTITY_UNVERIFIED")
    reuse_ref = None
    if is_reference != (check["state"] == "EXACT_REUSE"):
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_READBACK_REQUIRED")
    if is_reference:
        reuse_ref = verify_reuse_owner(repository, raw, source, database_environment)
    if check["state"] == "NOT_APPLICABLE" and not (
        not is_manual_sim
        and raw.get("experiment_kind") in {"evidence", "preflight", "grouping", "analysis"}
        and not check["factor_list"]
    ):
        raise HubArchiveExportError("ARCHIVE_FALSE_EXEMPTION")
    if check["state"] in {"DISTINCT", "NEAR_MATCH"} and identity.missing:
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_IDENTITY_UNVERIFIED")

    proof_states = set()
    for channel, key in (("WAREHOUSE", "warehouse"), ("IN_FLIGHT", "in_flight")):
        proof = sealed.get(key)
        if (
            not isinstance(proof, Mapping)
            or proof.get("type") != "EXPERIMENT_DUPLICATE_CHECK"
            or proof.get("schema_version") != HUB_ARCHIVE_SCHEMA
            or proof.get("channel") != channel
            or proof.get("state") not in PROOF_STATES
            or proof.get("identity_sha256") != check["identity_sha256"]
            or proof.get("factor_list") != check["factor_list"]
            or (
                is_manual_sim
                and (
                    proof.get("source_system") != "manual_offline_sim"
                    or proof.get("identity_protocol") != MANUAL_SIM_IDENTITY_SCHEMA
                )
            )
        ):
            raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")
        proof_states.add(proof["state"])
        ref = sha256_json(proof)
        objects[ref] = dict(proof)
        check[f"{key}_ref"] = ref
    if check["state"] != next(state for state in PROOF_STATES if state in proof_states):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")

    original_sha = sha256_json(result)
    objects[original_sha] = dict(result)
    declaration = {
        "source": expected_source,
        "state": result["state"],
        "metrics": original_metrics,
        "result_sha256": original_sha,
    }
    receipt = {
        "job_id": job_id,
        "warehouse": "qe_archive",
        "record_type": "reuse_reference" if is_reference else "ingest_history" if terminal else "run",
        "record_id": observed["record_id"] if terminal else source.run_id,
        "archive_state": "ARCHIVED_VERIFIED" if state == "SUCCEEDED" else f"{state}_ARCHIVED",
        "duplicate_check": check,
    }
    readback = {
        "type": "EXPERIMENT_ARCHIVE_READBACK",
        "schema_version": HUB_ARCHIVE_SCHEMA,
        "node_id": node_id,
        "stage": stage,
        "node_revision": node_revision,
        "environment": database_environment,
        "observed_at": observed["observed_at"].isoformat(),
        "reuse_ref": reuse_ref,
        **{key: value for key, value in receipt.items() if key != "job_id"},
        **declaration,
    }
    readback_sha = sha256_json(readback)
    objects[readback_sha] = readback
    return {
        "attempt_id": attempt_id,
        "stage": stage,
        "node_revision": node_revision,
        "experiment_runs": [declaration],
        "archive_readback": [{**receipt, "readback_sha256": readback_sha}],
        "objects": objects,
    }
