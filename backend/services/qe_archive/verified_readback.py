"""Compare a committed QE archive against the source records sent to the writer."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from .models import RunSourceRecord, canonical_json_dumps, sha256_json, sha256_text, to_record_dict
from .payload_extractor import ExtractedArchivePayload, QEArchivePayloadExtractor
from .semantic_identity import IDENTITY_PARAM, parse_identity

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
    if observed is None:
        raise HubArchiveExportError("ARCHIVE_SOURCE_MAPPING_MISSING")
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
        "state": "SUCCEEDED",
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
        event_type=observed["source_metadata"].get("event_type"),
        source_system=source.source_system,
        source_id=source.source_id,
        source_sub_id=source.source_sub_id,
    )
    if extracted.run.run_id != source.run_id or not verify_committed_archive(extracted, observed)["passed"]:
        raise HubArchiveExportError("ARCHIVE_READBACK_UNVERIFIED")

    duplicate_check = sealed.get("duplicate_check")
    if not isinstance(duplicate_check, Mapping):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISSING")
    fields = ("state", "identity_sha256", "factor_list", "missing_identity", "differences")
    if any(field not in duplicate_check for field in fields):
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISSING")

    objects: dict[str, dict[str, Any]] = {}
    check = {field: duplicate_check[field] for field in fields}
    if check["factor_list"] != observed["factor_list"]:
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_EVIDENCE_MISMATCH")
    raw_identity = (extracted.config.runtime_flags or {}).get(IDENTITY_PARAM)
    identity = parse_identity(raw_identity if isinstance(raw_identity, Mapping) else {})
    if check["identity_sha256"] != identity.experiment_sha256:
        raise HubArchiveExportError("ARCHIVE_DUPLICATE_IDENTITY_UNVERIFIED")
    if check["state"] == "EXACT_REUSE":
        raise HubArchiveExportError("ARCHIVE_REUSE_OWNER_READBACK_REQUIRED")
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
        "record_type": "run",
        "record_id": source.run_id,
        "archive_state": "ARCHIVED_VERIFIED",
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
        "reuse_ref": None,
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
