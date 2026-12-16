"""公共运行验收的纯语义合同；不执行 HTTP、进程控制或数据库操作。"""
from __future__ import annotations

import hashlib
import json
import math
import re
import sys
import urllib.parse
from collections import Counter
from datetime import datetime, timedelta, timezone
from statistics import mean, median
from typing import Any

BUSINESS_SMOKE_SEMANTIC_SCHEMA = "aistock_business_smoke_semantic_verdict_v1"
SCHEDULER_VERIFICATION_STATUS_SCHEMA = "simulation_scheduler_verification_status_v1"
SCHEDULER_VERIFICATION_SCOPE_SCHEMA = "simulation_scheduler_verification_scope_v1"
_SCHEDULER_VERIFICATION_RUN_ID_RE = re.compile(r"^simrun_[0-9a-f]{16}$")
EXPECTED_TERMINAL_OUTCOME_SCHEMA = "aistock_expected_terminal_outcome_v1"
SIMULATION_RUN_TERMINAL_EVIDENCE_PAYLOAD_SCHEMA = "simulation_run_terminal_evidence_v1"
_EXPECTATION_CAPABLE_CONTRACT_IDS = frozenset({"run_terminal_evidence"})
_EXPECTED_TERMINAL_OUTCOME_FIELDS = (
    "schema_version",
    "contract_id",
    "expected_status",
    "expected_previous_status",
    "expected_reason_code",
    "expected_evidence_schema",
    "expected_run_id",
)
_EXPECTED_REASON_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{2,127}$")
_EXPECTED_EVIDENCE_SCHEMA_RE = re.compile(r"^[a-z][a-z0-9_]{2,127}$")
_EXPECTED_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_\-]{2,127}$")

_RUN_STATUS_SUCCESS = frozenset({
    "APPLIED",
    "CLOSED",
    "COMPLETED",
    "DONE",
    "FILLED",
    "PASSED",
    "READY",
    "SUCCESS",
    "SUCCEEDED",
})
_RUN_STATUS_FAILURE = frozenset({
    "ABORTED",
    "BLOCKED",
    "CANCELED",
    "CANCELLED",
    "DEAD",
    "ERROR",
    "FAILED",
    "FAILED_RETRYABLE",
    "FAILED_TERMINAL",
    "REJECTED",
    "TIMED_OUT",
    "TIMEOUT",
})
_HEALTH_FAILURE_STATUSES = _RUN_STATUS_FAILURE | {"DEGRADED", "DOWN", "STALLED", "UNHEALTHY"}
_HEALTH_SUCCESS_STATUSES = frozenset({"healthy", "ok", "passed", "ready", "success", "succeeded", "up"})
_CONTAINER_KEYS = ("run", "result", "batch", "task", "plan", "operation", "data", "scheduler", "summary")
_STATUS_FIELD_NAMES = ("status", "state", "verdict")

_COLLECTION_LIST_KEYS = (
    "items",
    "runs",
    "tasks",
    "nodes",
    "schedules",
    "entries",
    "results",
    "rows",
    "records",
    "batches",
    "experiments",
    "strategies",
    "programs",
    "data",
)
_SCHEDULER_BLOCKING_LIST_KEYS = frozenset({
    "blockers",
    "blocking_reasons",
    "errors",
    "failure_reasons",
    "last_result_errors",
})
_SCHEDULER_CURRENT_TRADE_DATE_BLOCKERS_KEY = "current_trade_date_blockers"
_SCHEDULER_BLOCKING_VALUE_KEYS = frozenset({"blocking_result", "last_blocking_result"})
_SCHEDULER_REASON_KEYS = frozenset({
    "blocked_reason",
    "blocking_reason",
    "failure_reason",
    "recovery_failure_reason",
})


def _collect_status_fields(payload: Any) -> dict[str, str]:
    """Collect status/state/verdict fields from a payload and known containers."""
    found: dict[str, str] = {}
    queue: list[tuple[str, Any]] = [("", payload)]
    depth = 0
    while queue and depth <= 4:
        depth += 1
        label, container = queue.pop(0)
        if not isinstance(container, dict):
            continue
        for field in _STATUS_FIELD_NAMES:
            value = container.get(field)
            if isinstance(value, str) and value.strip():
                name = f"{label}.{field}" if label else field
                found.setdefault(name, value.strip())
        for key in _CONTAINER_KEYS:
            nested = container.get(key)
            if isinstance(nested, dict):
                nested_label = f"{label}.{key}" if label else key
                queue.append((nested_label, nested))
    return found


def _normalize_expected_terminal_outcome(raw: Any) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate and normalize a declared expected terminal outcome.

    The declaration is the only channel through which a failure-class terminal
    status may satisfy a run-class business-smoke semantic contract. It is
    fail-closed: any schema violation yields blocking errors and no
    expectation. Normalization emits the fixed field set in canonical order so
    digests are stable.
    """
    if raw is None:
        return None, []
    if not isinstance(raw, dict):
        return None, ["expected_terminal_outcome must be an object"]
    errors: list[str] = []
    unknown_fields = sorted(set(raw) - set(_EXPECTED_TERMINAL_OUTCOME_FIELDS))
    if unknown_fields:
        errors.append(f"expected_terminal_outcome has unknown fields: {unknown_fields}")
    if raw.get("schema_version") != EXPECTED_TERMINAL_OUTCOME_SCHEMA:
        errors.append(f"expected_terminal_outcome schema_version must be {EXPECTED_TERMINAL_OUTCOME_SCHEMA}")
    contract_id = str(raw.get("contract_id") or "").strip()
    if contract_id not in _EXPECTATION_CAPABLE_CONTRACT_IDS:
        errors.append(
            "expected_terminal_outcome contract_id is not expectation-capable: "
            f"{contract_id or 'missing'}"
        )
    expected_status = str(raw.get("expected_status") or "").strip().upper()
    if expected_status not in _RUN_STATUS_FAILURE:
        errors.append(
            "expected_terminal_outcome expected_status must be a declared failure-class "
            f"terminal status: {expected_status or 'missing'}"
        )
    expected_previous_status = str(raw.get("expected_previous_status") or "").strip().upper()
    if expected_previous_status not in (_RUN_STATUS_FAILURE | _RUN_STATUS_SUCCESS):
        errors.append(
            "expected_terminal_outcome expected_previous_status must be a known terminal "
            f"status: {expected_previous_status or 'missing'}"
        )
    expected_reason_code = str(raw.get("expected_reason_code") or "").strip()
    if not _EXPECTED_REASON_CODE_RE.fullmatch(expected_reason_code):
        errors.append(
            "expected_terminal_outcome expected_reason_code must be an upper snake-case "
            f"reason code: {expected_reason_code or 'missing'}"
        )
    expected_evidence_schema = str(raw.get("expected_evidence_schema") or "").strip()
    if not _EXPECTED_EVIDENCE_SCHEMA_RE.fullmatch(expected_evidence_schema):
        errors.append(
            "expected_terminal_outcome expected_evidence_schema must be a lower snake-case "
            f"schema id: {expected_evidence_schema or 'missing'}"
        )
    expected_run_id = str(raw.get("expected_run_id") or "").strip()
    if not _EXPECTED_RUN_ID_RE.fullmatch(expected_run_id):
        errors.append(
            "expected_terminal_outcome expected_run_id must be a non-empty run id "
            f"(alphanumeric, underscore or dash): {expected_run_id or 'missing'}"
        )
    if errors:
        return None, errors
    normalized = {
        "schema_version": EXPECTED_TERMINAL_OUTCOME_SCHEMA,
        "contract_id": contract_id,
        "expected_status": expected_status,
        "expected_previous_status": expected_previous_status,
        "expected_reason_code": expected_reason_code,
        "expected_evidence_schema": expected_evidence_schema,
        "expected_run_id": expected_run_id,
    }
    return normalized, []


def _expectation_outcome_digest(expectation: dict[str, Any] | None) -> str | None:
    if expectation is None:
        return None
    encoded = json.dumps(expectation, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _validate_run_terminal_success(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Run-class payloads must prove terminal target closure."""
    if not isinstance(payload, dict):
        return "failed", "run payload must be a JSON object", {}
    if payload.get("ok") is False:
        return "failed", "run payload reports ok=false", {}
    statuses = _collect_status_fields(payload)
    if not statuses:
        return "failed", "run payload is missing a status/state field to prove target closure", {}
    normalized = {name: value.upper() for name, value in statuses.items()}
    failures = {name: value for name, value in normalized.items() if value in _RUN_STATUS_FAILURE}
    if failures:
        detail = ", ".join(f"{name}={value}" for name, value in sorted(failures.items()))
        return "failed", f"run payload reports failure status: {detail}", {"statuses": normalized}
    open_states = {name: value for name, value in normalized.items() if value not in _RUN_STATUS_SUCCESS}
    if open_states:
        detail = ", ".join(f"{name}={value}" for name, value in sorted(open_states.items()))
        return (
            "failed",
            f"run payload has not reached terminal target closure: {detail}",
            {"statuses": normalized},
        )
    return "passed", None, {"statuses": normalized}


def _validate_advisory_run_terminal(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """显式绑定的 PARTIAL 只证明失败已终结；默认仍要求执行成功。"""
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    fields = ("expected_terminal_status", "expected_batch_id", "expected_receipt_sha256")
    if not any(name in query for name in fields):
        return _validate_run_terminal_success(payload)
    facts: dict[str, Any] = {"execution_completed": False, "economic_evaluated": False,
        "artifact_content_verified": False, "verification_scope": "pinned_partial_terminal_receipt_reference"}
    def failed(reason):
        return "failed", reason, facts
    if any(len(query.get(name, [])) != 1 or not query[name][0].strip() for name in fields):
        return failed("partial closure requires one exact status, batch and receipt declaration")
    status, batch_id, digest = (query[name][0] for name in fields)
    if status != "PARTIAL" or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        return failed("partial closure declaration has invalid status or receipt hash")
    match = re.fullmatch(r"/api/v1/advisory/historical-range-runs/([^/]+)", urllib.parse.urlsplit(url).path)
    if not match or not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("errors"):
        return failed("partial closure requires an exact run path and ok=true")
    data = payload.get("data")
    run = data.get("run") if isinstance(data, dict) else None
    if not isinstance(run, dict) or run.get("range_run_id") != urllib.parse.unquote(match[1]) or run.get("batch_id") != batch_id:
        return failed("partial closure run or batch identity differs")
    if run.get("status") != status or run.get("error_json") is not None or "error_json" not in run:
        return failed("partial closure status or error evidence contradicts its declaration")
    statuses = _collect_status_fields(payload)
    if any(value.upper() not in _RUN_STATUS_SUCCESS | {"PARTIAL"} for value in statuses.values()):
        return failed("partial closure envelope carries contradictory status")
    ref = run.get("final_receipt_ref")
    if (not isinstance(ref, dict) or run.get("final_receipt_hash") != digest
            or ref.get("semantic_content_hash") != digest
            or ref.get("schema_version") != "advisory_historical_range_artifact_ref_v1"
            or ref.get("artifact_kind") != "RANGE_RECEIPT"
            or ref.get("payload_schema_version") != "advisory_historical_range_run_execution_receipt_v1"
            or not isinstance(ref.get("producer_contract_version"), str) or not ref["producer_contract_version"].strip()):
        return failed("partial closure final receipt identity or schema differs")
    if any(not isinstance(ref.get(name), str) or re.fullmatch(r"[0-9a-f]{64}", ref[name]) is None
           for name in ("payload_sha256", "file_sha256")):
        return failed("partial closure receipt lacks content hashes")
    path = ref.get("relative_path")
    if (not isinstance(path, str) or not path.startswith("range-receipts/") or ":" in path
            or "\\" in path or any(part in ("", ".", "..") for part in path.split("/"))):
        return failed("partial closure receipt path is not contained")
    counts = ("completed_day_count", "failed_day_count", "waiting_day_count", "retryable_day_count",
              "materialized_day_count", "total_day_count")
    if any(type(run.get(name)) is not int or run[name] < 0 for name in counts):
        return failed("partial closure counts are missing or invalid")
    success, failure, waiting, retryable, materialized, total = (run[name] for name in counts)
    if (success < 1 or failure != 1 or waiting != 0 or retryable != 0
            or materialized != total or success + failure > total or type(run.get("row_version")) is not int
            or run["row_version"] < 1 or run.get("resume_trade_date") is not None):
        return failed("partial closure counts or progress contradict a failed terminal prefix")
    try:
        stamps = [datetime.fromisoformat(run[name]) for name in ("created_at", "started_at", "finished_at", "updated_at")]
        if any(stamp.utcoffset() is None for stamp in stamps) or stamps != sorted(stamps):
            return failed("partial closure lifecycle timestamps contradict")
    except (KeyError, TypeError, ValueError, OverflowError):
        return failed("partial closure requires complete aware lifecycle timestamps")
    facts.update(range_run_id=run["range_run_id"], batch_id=batch_id, terminal_status=status,
        final_receipt_hash=digest, successful_day_count=success, failed_day_count=failure,
        unexecuted_day_count=total-success-failure, failure_preserved=True)
    return "passed", None, facts


def _validate_run_terminal_evidence(
    payload: Any,
    *,
    expectation: dict[str, Any] | None = None,
) -> tuple[str, str | None, dict[str, Any]]:
    """Bounded terminal-evidence payloads prove an exact expected terminal outcome.

    Without a declared expectation this contract is exactly as strict as
    ``run_terminal_success``: every status/state/verdict field in the payload
    and its known containers is scanned, and failure-class or non-terminal
    values fail closed. With a declared expectation the verdict passes only
    when the subject run id, the run status, the evidence carrier schema, the
    terminal reason code and the previous status all match the declaration
    exactly; every mismatch fails closed with the specific drift.
    """
    if not isinstance(payload, dict):
        return "failed", "run terminal-evidence payload must be a JSON object", {}
    if payload.get("ok") is False:
        return "failed", "run terminal-evidence payload reports ok=false", {}
    if payload.get("schema_version") != SIMULATION_RUN_TERMINAL_EVIDENCE_PAYLOAD_SCHEMA:
        return (
            "failed",
            "run terminal-evidence payload schema mismatch: "
            f"expected {SIMULATION_RUN_TERMINAL_EVIDENCE_PAYLOAD_SCHEMA}, "
            f"observed {payload.get('schema_version')!r}",
            {},
        )
    run = payload.get("run")
    if not isinstance(run, dict):
        return "failed", "run terminal-evidence payload is missing the run object", {}
    raw_status = run.get("status")
    if not isinstance(raw_status, str) or not raw_status.strip():
        return "failed", "run terminal-evidence payload is missing run.status", {}
    status = raw_status.strip().upper()
    facts: dict[str, Any] = {"statuses": {"run.status": status}}
    if expectation is None:
        statuses = _collect_status_fields(payload)
        statuses.setdefault("run.status", status)
        normalized = {name: value.upper() for name, value in statuses.items()}
        facts = {"statuses": normalized}
        failures = {name: value for name, value in normalized.items() if value in _RUN_STATUS_FAILURE}
        if failures:
            detail = ", ".join(f"{name}={value}" for name, value in sorted(failures.items()))
            return "failed", f"run payload reports failure status: {detail}", facts
        open_states = {name: value for name, value in normalized.items() if value not in _RUN_STATUS_SUCCESS}
        if open_states:
            detail = ", ".join(f"{name}={value}" for name, value in sorted(open_states.items()))
            return (
                "failed",
                f"run payload has not reached terminal target closure: {detail}",
                facts,
            )
        return "passed", None, facts
    expected_status = str(expectation.get("expected_status") or "").strip().upper()
    if expected_status not in _RUN_STATUS_FAILURE:
        return (
            "failed",
            "declared expected terminal status is not failure-class: "
            f"{expected_status or 'missing'}",
            facts,
        )
    expected_run_id = str(expectation.get("expected_run_id") or "").strip()
    observed_run_id = str(run.get("run_id") or "").strip()
    facts["run_id"] = observed_run_id
    if not expected_run_id or observed_run_id != expected_run_id:
        return (
            "failed",
            "run id does not match the declared expected terminal outcome subject: "
            f"observed={observed_run_id or 'missing'} expected={expected_run_id or 'missing'}",
            facts,
        )
    if status != expected_status:
        return (
            "failed",
            f"run status does not match the declared expected terminal status: "
            f"run.status={status} expected={expected_status}",
            facts,
        )
    carriers = run.get("terminal_evidence")
    if not isinstance(carriers, list):
        return (
            "failed",
            "run terminal-evidence payload is missing the terminal_evidence carrier list",
            facts,
        )
    expected_schema = str(expectation.get("expected_evidence_schema") or "").strip()
    carrier = next(
        (
            item
            for item in carriers
            if isinstance(item, dict) and str(item.get("schema_version") or "").strip() == expected_schema
        ),
        None,
    )
    if carrier is None:
        return (
            "failed",
            f"expected terminal evidence carrier is absent: schema={expected_schema}",
            facts,
        )
    facts["matched_evidence"] = {
        "schema_version": expected_schema,
        "reason_code": carrier.get("reason_code"),
        "previous_status": carrier.get("previous_status"),
        "terminal_status": carrier.get("terminal_status"),
    }
    expected_reason = str(expectation.get("expected_reason_code") or "").strip()
    if str(carrier.get("reason_code") or "").strip() != expected_reason:
        return (
            "failed",
            f"terminal evidence reason code does not match the declaration: "
            f"observed={carrier.get('reason_code')!r} expected={expected_reason}",
            facts,
        )
    expected_previous = str(expectation.get("expected_previous_status") or "").strip().upper()
    observed_previous = str(carrier.get("previous_status") or "").strip().upper()
    if observed_previous != expected_previous:
        return (
            "failed",
            f"terminal evidence previous status does not match the declaration: "
            f"observed={observed_previous or 'missing'} expected={expected_previous}",
            facts,
        )
    observed_terminal = str(carrier.get("terminal_status") or "").strip().upper()
    if observed_terminal != expected_status:
        return (
            "failed",
            f"terminal evidence terminal status does not match the declaration: "
            f"observed={observed_terminal or 'missing'} expected={expected_status}",
            facts,
        )
    return "passed", None, facts


def _structured_current_trade_date_blockers_are_clear(value: Any) -> bool:
    """Accept only the scheduler's explicit, internally consistent CLEAR shape."""
    if not isinstance(value, dict):
        return False
    return bool(
        str(value.get("status") or "").strip().upper() == "CLEAR"
        and type(value.get("blocker_count")) is int
        and value["blocker_count"] == 0
        and type(value.get("observed_blocker_count")) is int
        and value["observed_blocker_count"] == 0
        and value.get("blockers") == []
        and value.get("execution_gate") is False
        and value.get("truncated") is False
    )


def _scheduler_failure_markers(payload: Any) -> list[str]:
    """Scan a scheduler/health-class payload for blocking or failure markers."""
    markers: list[str] = []
    queue: list[tuple[str, Any]] = [("", payload)]
    visited = 0
    while queue and visited < 400:
        prefix, node = queue.pop(0)
        if isinstance(node, dict):
            visited += 1
            for key, value in node.items():
                name = f"{prefix}.{key}" if prefix else str(key)
                lowered = str(key).lower()
                if lowered == _SCHEDULER_CURRENT_TRADE_DATE_BLOCKERS_KEY:
                    if isinstance(value, list):
                        if value:
                            markers.append(name)
                    elif not _structured_current_trade_date_blockers_are_clear(value):
                        markers.append(name)
                elif lowered in _SCHEDULER_BLOCKING_LIST_KEYS and value:
                    markers.append(name)
                elif lowered in _SCHEDULER_BLOCKING_VALUE_KEYS and isinstance(value, dict) and value:
                    markers.append(name)
                elif lowered in _SCHEDULER_REASON_KEYS and isinstance(value, str) and value.strip():
                    markers.append(name)
                elif lowered in _STATUS_FIELD_NAMES and isinstance(value, str) and value.strip().upper() in _HEALTH_FAILURE_STATUSES:
                    markers.append(f"{name}={value.strip()}")
                if isinstance(value, (dict, list)) and len(str(prefix).split(".")) < 8:
                    queue.append((name, value))
        elif isinstance(node, list):
            visited += 1
            for index, value in enumerate(node):
                if isinstance(value, (dict, list)):
                    queue.append((f"{prefix}[{index}]", value))
    return sorted(set(markers))


def _validate_scheduler_status(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Scheduler/health-class payloads must prove ok=true without blockers."""
    if not isinstance(payload, dict):
        return "failed", "scheduler payload must be a JSON object", {}
    if payload.get("ok") is not True:
        if "ok" not in payload:
            return "failed", "scheduler payload is missing the required ok=true envelope", {}
        return "failed", "scheduler payload reports ok=false", {}
    markers = _scheduler_failure_markers(payload)
    if markers:
        return (
            "failed",
            "scheduler payload exposes blocking/failure markers: " + ", ".join(markers[:8]),
            {"markers": markers},
        )
    return "passed", None, {}


def _validate_scheduler_verification_status(
    payload: Any,
    *,
    url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Bind a scoped scheduler verdict to the exact broker/run subject in the probe URL."""

    verdict, reason, facts = _validate_scheduler_status(payload)
    if verdict != "passed":
        return verdict, reason, facts
    scheduler = payload.get("scheduler") if isinstance(payload, dict) else None
    if not isinstance(scheduler, dict):
        return "failed", "scheduler verification payload is missing scheduler object", {}
    if scheduler.get("schema_version") != SCHEDULER_VERIFICATION_STATUS_SCHEMA:
        return "failed", "scheduler verification payload schema_version is invalid", {}
    if scheduler.get("read_only") is not True:
        return "failed", "scheduler verification payload is not read-only", {}
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    unknown_query = sorted(set(query) - {"broker_backend", "run_id"})
    if unknown_query:
        return "failed", f"scheduler verification probe has unknown subject query fields: {unknown_query}", {}
    if not query or any(len(values) != 1 for values in query.values()):
        return "failed", "scheduler verification probe must declare one value per broker/run subject field", {}
    broker_backend = query.get("broker_backend", [None])[0]
    run_id = query.get("run_id", [None])[0]
    if broker_backend not in {None, "local_sim", "minqmt_sim"}:
        return "failed", "scheduler verification probe broker_backend is invalid", {}
    if run_id is not None and _SCHEDULER_VERIFICATION_RUN_ID_RE.fullmatch(run_id) is None:
        return "failed", "scheduler verification probe run_id is invalid", {}
    if broker_backend is None and run_id is None:
        return "failed", "scheduler verification probe subject is missing", {}
    scope = scheduler.get("verification_scope")
    blockers = scheduler.get("current_trade_date_blockers")
    blocker_scope = blockers.get("verification_scope") if isinstance(blockers, dict) else None
    if not isinstance(scope, dict) or scope.get("schema_version") != SCHEDULER_VERIFICATION_SCOPE_SCHEMA:
        return "failed", "scheduler verification response scope schema is invalid", {}
    if scope.get("active") is not True:
        return "failed", "scheduler verification response scope is not active", {}
    observed_scope = {
        "broker_backend": scope.get("broker_backend"),
        "run_id": scope.get("run_id"),
    }
    if broker_backend is None and observed_scope["broker_backend"] not in {"local_sim", "minqmt_sim"}:
        return "failed", "scheduler verification response resolved broker_backend is invalid", {}
    expected_scope = {
        "broker_backend": broker_backend or observed_scope["broker_backend"],
        "run_id": run_id,
    }
    if observed_scope != expected_scope:
        return (
            "failed",
            "scheduler verification response scope does not match probe subject: "
            f"observed={observed_scope} expected={expected_scope}",
            {"verification_scope": observed_scope},
        )
    if blocker_scope != scope:
        return "failed", "scheduler verification blocker scope does not match response scope", {}
    return "passed", None, {"verification_scope": observed_scope}


def _validate_qe_multi_alpha_archive_status(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Require the named successful account and its completed delivery, not HTTP alone."""
    if not isinstance(payload, dict) or payload.get("status") != "success":
        return "failed", "multi-alpha archive response is not successful", {}
    data = payload.get("data")
    if not isinstance(data, dict):
        return "failed", "multi-alpha archive data is missing", {}
    run = data.get("archive_run")
    outbox = data.get("archive_outbox")
    if not isinstance(run, dict) or not isinstance(outbox, dict):
        return "failed", "multi-alpha account or delivery receipt is missing", {}
    facts = {"run_id": data.get("run_id"), "archive_status": data.get("archive_status"),
             "run_status": run.get("status"), "research_valid": run.get("research_valid"),
             "event_id": outbox.get("event_id"), "delivery_status": outbox.get("status")}
    if (not facts["run_id"] or run.get("run_id") != facts["run_id"]
            or facts["archive_status"] != "archived" or facts["run_status"] != "succeeded"
            or facts["research_valid"] is not True or not facts["event_id"]
            or facts["delivery_status"] != "completed" or outbox.get("error_message")):
        return "failed", "multi-alpha account and delivery are not fully accepted", facts
    return "passed", None, facts


def _validate_deepseek_flash_policy(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    expected = {
        "schema_version": "deepseek_flash_policy_v1",
        "default_model": "deepseek-v4-flash",
        "pro_override_model": "deepseek-v4-flash",
        "prefixed_pro_override_model": "deepseek/deepseek-v4-flash",
        "remaining_pro_configurations": 0,
        "status": "ready",
        "live_model_called": False,
    }
    valid = isinstance(payload, dict) and all(
        type(payload.get(key)) is type(value) and payload.get(key) == value
        for key, value in expected.items()
    )
    return ("passed", None, expected) if valid else (
        "failed", "DeepSeek Flash policy or current model bindings are not effective", {}
    )


def _validate_health_ok(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Health endpoints must report ok=true or an explicitly healthy status."""
    if not isinstance(payload, dict):
        return "failed", "health payload must be a JSON object", {}
    if payload.get("ok") is False:
        return "failed", "health payload reports ok=false", {}
    status = payload.get("status") or payload.get("state")
    if isinstance(status, str) and status.strip().upper() in _HEALTH_FAILURE_STATUSES:
        return "failed", f"health payload reports unhealthy status: {status.strip()}", {}
    errors = payload.get("errors")
    if errors:
        return "failed", "health payload reports errors", {}
    if payload.get("ok") is True:
        return "passed", None, {}
    if isinstance(status, str) and status.strip().lower() in _HEALTH_SUCCESS_STATUSES:
        return "passed", None, {"status": status.strip()}
    return "failed", "health payload is missing ok=true or an explicitly healthy status", {}


def _validate_collection_payload(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Collection endpoints must return a list or a non-error list envelope."""
    if isinstance(payload, list):
        return "passed", None, {"kind": "array", "size": len(payload)}
    if not isinstance(payload, dict):
        return "failed", "collection payload must be a JSON array or object", {}
    if payload.get("ok") is False:
        return "failed", "collection payload reports ok=false", {}
    errors = payload.get("errors")
    if errors:
        return "failed", "collection payload reports errors", {}
    for field in _STATUS_FIELD_NAMES:
        value = payload.get(field)
        if isinstance(value, str) and value.strip().upper() in _RUN_STATUS_FAILURE:
            return "failed", f"collection payload reports failure {field}={value.strip()}", {}
    # Local-data returns the standard {status, data: {items, ...}} envelope.
    # Validate both levels; an outer success marker must not hide an inner
    # error/malformed collection. Row statuses themselves are collection facts.
    if isinstance(payload.get("data"), dict):
        state, reason, facts = _validate_collection_payload(payload["data"])
        return state, reason, {**facts, "envelope": "data"}
    for key in _COLLECTION_LIST_KEYS:
        value = payload.get(key)
        if isinstance(value, list):
            return "passed", None, {"items_key": key, "size": len(value)}
        if key == "items" and key in payload:
            return "failed", "collection items must be an array", {}
    if payload.get("ok") is True:
        return "passed", None, {"ok": True}
    for field in _STATUS_FIELD_NAMES:
        value = payload.get(field)
        if isinstance(value, str) and value.strip().lower() in _HEALTH_SUCCESS_STATUSES:
            return "passed", None, {field: value.strip()}
    return "failed", "collection payload is missing an items array or an explicit ok/success marker", {}


def _validate_tdx_raw_kline(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """TDX facts, not HTTP success or an empty source, prove the read smoke."""
    if not isinstance(payload, dict) or type(payload.get('code')) is not int or payload['code'] != 0:
        return 'failed', 'TDX response reports failure or lacks wrapper', {}
    data = payload.get('data')
    if not isinstance(data, dict) or not isinstance(data.get('list'), list) or not data['list']:
        return 'failed', 'TDX source fact list is empty or malformed', {}
    rows = data['list']
    if type(data.get('count')) is not int or data['count'] != len(rows):
        return 'failed', 'TDX count differs from fact list', {}
    prior = None
    for row in rows:
        if not isinstance(row, dict):
            return 'failed', 'TDX fact is not an object', {}
        try:
            stamp = datetime.fromisoformat(row['Time'])
        except (KeyError, ValueError, TypeError):
            return 'failed', 'TDX fact timestamp is invalid', {}
        if stamp.tzinfo is None or (prior is not None and stamp <= prior):
            return 'failed', 'TDX timestamps lack offset or are duplicate/unordered', {}
        prior = stamp
        fields = ('Open', 'High', 'Low', 'Close', 'Volume', 'Amount')
        if any(type(row.get(k)) not in (int, float) or abs(row[k]) > 2**63 - 1 or not math.isfinite(row[k]) for k in fields):
            return 'failed', 'TDX fact lacks finite OHLCV/amount', {}
        if (row['Low'] <= 0 or row['High'] < row['Low'] or not row['Low'] <= row['Open'] <= row['High']
                or not row['Low'] <= row['Close'] <= row['High'] or row['Volume'] < 0 or row['Amount'] < 0):
            return 'failed', 'TDX fact OHLCV/amount violates units or bounds', {}
        if 'VolumeShares' in row and (type(row['VolumeShares']) is not int or row['VolumeShares'] < 0
                                     or row['VolumeShares'] // 100 != row['Volume']):
            return 'failed', 'TDX share precision differs from whole hands', {}
    return 'passed', None, {'row_count': len(rows), 'first_time': rows[0]['Time'], 'last_time': rows[-1]['Time']}


def _validate_pipeline_overview(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Verify truthful partial observations, not the health of unrelated businesses."""
    if not isinstance(payload, dict) or payload.get('status') != 'success':
        return 'failed', 'overview success envelope missing', {}
    data = payload.get('data')
    if not isinstance(data, dict) or data.get('schema_version') != 'aistock_pipeline_overview_v1':
        return 'failed', 'overview schema missing', {}
    sections = data.get('sections')
    keys = {'ci', 'runners', 'nightly', 'bugs', 'prs', 'worktrees'}
    if not isinstance(sections, dict) or set(sections) != keys or data.get('read_only') is not True:
        return 'failed', 'overview source set or read-only boundary invalid', {}
    available = 0
    for key, source in sections.items():
        if not isinstance(source, dict) or source.get('state') not in {'loading', 'available', 'unavailable', 'timeout'}:
            return 'failed', f'{key} source state invalid', {}
        if not isinstance(source.get('stale'), bool) or not isinstance(source.get('refreshing'), bool):
            return 'failed', f'{key} freshness metadata missing', {}
        if source['state'] == 'available':
            if not isinstance(source.get('data'), dict) or not source.get('source') or not source.get('collected_at'):
                return 'failed', f'{key} observation identity missing', {}
            age = source.get('age_seconds')
            if isinstance(age, bool) or not isinstance(age, (int, float)) or not math.isfinite(age) or age < 0:
                return 'failed', f'{key} observation age invalid', {}
            if not source['stale']:
                available += 1
            observed = source['data']
            def count(value):
                return isinstance(value, int) and not isinstance(value, bool) and value >= 0
            valid = False
            if key == 'bugs':
                valid = count(observed.get('pending')) and count(observed.get('total')) and observed['pending'] <= observed['total']
            elif key == 'worktrees':
                valid = count(observed.get('total')) and count(observed.get('task_worktrees')) and observed['total'] > observed['task_worktrees']
            elif key == 'ci':
                valid = all(isinstance(observed.get(state), dict) and count(observed[state].get('total'))
                            and isinstance(observed[state].get('items'), list) for state in ['queued', 'in_progress'])
            elif key == 'prs':
                valid = count(observed.get('observed_open')) and isinstance(observed.get('items'), list) and isinstance(observed.get('truncated'), bool)
            elif key == 'runners':
                valid = isinstance(observed.get('items'), list) and observed.get('expected_roles') == ['ci', 'security'] and isinstance(observed.get('missing_roles'), list)
            elif key == 'nightly':
                run = observed.get('latest_run')
                valid = isinstance(run, dict) and bool(run.get('id')) and run.get('status') in {'queued', 'in_progress', 'completed', 'waiting', 'requested', 'pending'}
                if valid:
                    valid = bool(run.get('conclusion')) == (run['status'] == 'completed')
            if not valid:
                return 'failed', f'{key} observed payload invalid', {}
        elif source['state'] in {'unavailable', 'timeout'} and not source.get('error'):
            return 'failed', f'{key} failure is not explicit', {}
        elif source['state'] == 'loading' and source.get('data') is not None:
            return 'failed', f'{key} loading source fabricates data', {}
    if not available:
        return 'pending', 'no fresh independent source has completed yet', {'available_sources': 0}
    return 'passed', None, {'available_sources': available, 'scope': 'read-only pipeline observations, not business readiness'}


def _validate_object_liveness(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Object endpoints must return a non-error object or array payload."""
    if isinstance(payload, list):
        return "passed", None, {"kind": "array", "size": len(payload)}
    if not isinstance(payload, dict):
        return "failed", "object payload must be a JSON object or array", {}
    if payload.get("ok") is False:
        return "failed", "object payload reports ok=false", {}
    errors = payload.get("errors")
    if errors:
        return "failed", "object payload reports errors", {}
    for field in _STATUS_FIELD_NAMES:
        value = payload.get(field)
        if isinstance(value, str) and value.strip().upper() in _RUN_STATUS_FAILURE:
            return "failed", f"object payload reports failure {field}={value.strip()}", {}
    return "passed", None, {"kind": "object"}


def _validate_advisory_historical_operations(
    payload: Any, *, url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Validate the public operation projection, never infer replay completion.

    The query deliberately redacts worker_id and lease_token. Only its public
    expiry/fencing identity is checked; no secrets, DB reads or artifact IO.
    A consistent QUEUED/failed row is evidence of status readback, not success
    of that operation, recovery of a stranded operation, or batch completion.
    """
    parsed = urllib.parse.urlsplit(url)
    match = re.fullmatch(r"/api/v1/advisory/historical-range-batches/([^/]+)/operations", parsed.path)
    if match is None:
        return "failed", "operation probe requires an exact batch path", {}
    batch_id = urllib.parse.unquote(match[1])
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    pinned = query.get("expected_operation_id")
    if pinned is not None and (len(pinned) != 1 or not pinned[0].strip()):
        return "failed", "expected_operation_id must be one non-empty identity", {}
    if not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("errors"):
        return "failed", "operations require ok=true without envelope errors", {}
    data, page = payload.get("data"), payload.get("page")
    rows = data.get("operations") if isinstance(data, dict) else None
    if not isinstance(rows, list) or not rows or not isinstance(page, dict):
        return "failed", "operations require a non-empty list and pagination", {}
    limit, more, cursor = page.get("limit"), page.get("has_more"), page.get("next_cursor")
    if type(limit) is not int or not 1 <= limit <= 500 or len(rows) > limit or type(more) is not bool:
        return "failed", "operations pagination limit/count is invalid", {}
    if (more and (len(rows) != limit or not isinstance(cursor, str) or not cursor.strip())) or (
        not more and cursor is not None
    ):
        return "failed", "operations pagination cursor contradicts has_more", {}
    if "limit" in query and query["limit"] != [str(limit)]:
        return "failed", "operations page limit differs from probe", {}

    receipt_kinds = {
        "CREATE": "SOURCE_REQUIREMENT_PLAN", "BUILD_SOURCE_CATALOG": "SOURCE_CATALOG_CHECKPOINT",
        "RESUME": "RANGE_RECEIPT", "CANCEL": "RANGE_RECEIPT",
        "REFRESH_OUTCOMES": "OUTCOME_REFRESH_RECEIPT", "REFRESH_OUTCOMES_RUN": "OUTCOME_REFRESH_RECEIPT",
        "BUILD_DATASET_BRIDGE": "DATASET_BRIDGE_RECEIPT", "BUILD_DATASET_BRIDGE_RUN": "DATASET_BRIDGE_RECEIPT",
    }
    statuses = {"QUEUED", "RUNNING", "WAITING_INPUT", "COMPLETED", "RETRYABLE_FAILED", "FAILED"}
    ids, keys, running_types = set(), set(), set()
    observed: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            return "failed", "operation must be an object", {}
        operation_id, key = row.get("operation_id"), row.get("operation_idempotency_key")
        kind, status = row.get("operation_type"), row.get("status")
        if any(not isinstance(value, str) or not value.strip() or len(value) > 200
               for value in (operation_id, key, kind, status)):
            return "failed", "operation identity/type/status is missing or invalid", {}
        if row.get("batch_id") != batch_id or operation_id in ids or (kind, key) in keys:
            return "failed", "operation batch identity mismatch or duplicate operation/idempotency identity", {}
        if kind not in receipt_kinds or status not in statuses:
            return "failed", "operation type/status is unknown", {}
        planning = kind in {"CREATE", "BUILD_SOURCE_CATALOG"}
        identity_hash = row.get("planning_identity_hash" if planning else "request_payload_sha256")
        if not isinstance(identity_hash, str) or re.fullmatch(r"[0-9a-f]{64}", identity_hash) is None:
            return "failed", "operation request/planning identity hash is invalid", {}
        if planning and row.get("request_payload_sha256") is not None:
            return "failed", "planning operation cannot claim a sealed request hash", {}
        if not planning and (type(row.get("expected_row_version")) is not int or row["expected_row_version"] < 1):
            return "failed", "sealed operation requires expected batch row version", {}
        if any(name in query and row[field] not in query[name]
               for name, field in (("status", "status"), ("operation_type", "operation_type"))):
            return "failed", "operation does not match requested filters", {}
        ids.add(operation_id)
        keys.add((kind, key))
        attempt, version, fencing = row.get("attempt_no"), row.get("row_version"), row.get("fencing_token")
        if type(attempt) is not int or attempt < 0 or type(version) is not int or version < 1:
            return "failed", "operation attempt/row version is invalid", {}
        if fencing is not None and (type(fencing) is not int or fencing < 1):
            return "failed", "operation fencing identity is invalid", {}
        times = {}
        for field in ("created_at", "started_at", "finished_at", "lease_expires_at"):
            if field not in row:
                return "failed", f"operation is missing {field}", {}
            value = row[field]
            if value is None and field != "created_at":
                times[field] = None
                continue
            try:
                stamp = datetime.fromisoformat(value) if isinstance(value, str) else None
                if stamp is None or stamp.utcoffset() is None:
                    raise ValueError("timestamp must be timezone-aware")
            except (ValueError, OverflowError):
                return "failed", f"operation {field} must be an aware timestamp", {}
            times[field] = stamp
        created, started, finished, expiry = (times[name] for name in (
            "created_at", "started_at", "finished_at", "lease_expires_at",
        ))
        # The atomic planning CREATE uses one application-clock instant for
        # start/finish, while INSERT assigns created_at on the database clock.
        # Those distinct clock sources need not have sub-millisecond ordering.
        # Its exact producer contract and result artifact are still required.
        atomic_planning_create = (
            kind == "CREATE" and status == "COMPLETED" and attempt == 1 and fencing == 1
            and row.get("result_status") == "PLANNING_CREATED"
            and started is not None and finished == started
        )
        if (started is not None and started < created and not atomic_planning_create) or (
            finished is not None and (started is None or finished < started)
        ):
            return "failed", "operation timestamps contradict lifecycle ordering", {}
        expired = row.get("lease_expired")
        if type(expired) is not bool:
            return "failed", "operation lease_expired must be boolean", {}
        if status == "RUNNING":
            if expiry is None or started is None or attempt < 1 or fencing is None or kind in running_types:
                return "failed", "RUNNING operation requires a unique type and public lease identity", {}
            if expiry <= started:
                return "failed", "operation lease expiry must follow its start", {}
            running_types.add(kind)
        # CREATE's atomic planning insert retains historical lease columns;
        # the public query reports lease_expired=false outside RUNNING.
        elif expired or (expiry is not None and not (
            kind == "CREATE" and status == "COMPLETED" and fencing is not None and attempt >= 1
            and started is not None and expiry > started
        )):
            return "failed", "non-running operation retains a lease", {}
        if (status in {"COMPLETED", "FAILED"}) != (finished is not None):
            return "failed", "operation status and terminal timestamp contradict", {}
        if status == "QUEUED" and (attempt != 0 or started is not None or fencing is not None):
            return "failed", "QUEUED operation cannot claim an execution attempt", {}
        error = row.get("error_json")
        dispatch_schema = "advisory_historical_range_background_dispatch_failure_v1"
        if isinstance(error, dict) and error.get("schema_version") == dispatch_schema:
            command = {"RESUME": "EXECUTION_RESUME", "BUILD_SOURCE_CATALOG": "CATALOG_EXECUTE"}.get(kind, kind)
            if (error.get("operation_id") != operation_id or error.get("batch_id") != batch_id
                    or error.get("retryable") is not True or error.get("command") != command
                    or not isinstance(error.get("stage"), str)
                    or error.get("stage") not in {"RUNTIME_RECONSTRUCTION", "REQUEST_RECONSTRUCTION", "CLAIM_AND_EXECUTION"}
                    or any(not isinstance(error.get(name), str) or not error[name].strip()
                           for name in ("reason_code", "error_type"))):
                return "failed", "background dispatch error contradicts operation identity", {}
            try:
                recorded = error.get("recorded_at")
                if not isinstance(recorded, str) or datetime.fromisoformat(recorded).utcoffset() is None:
                    raise ValueError("dispatch failure requires an aware recorded_at")
            except (ValueError, OverflowError):
                return "failed", "background dispatch error recorded_at is invalid", {}
        # The failure recorder may fail before a worker ever claims the row.
        dispatch_failure = (
            status == "RETRYABLE_FAILED" and attempt == 0 and started is None and fencing is None
            and isinstance(error, dict)
            and error.get("schema_version") == dispatch_schema
            and error.get("operation_id") == operation_id and error.get("batch_id") == batch_id
            and error.get("retryable") is True
        )
        if status != "QUEUED" and not dispatch_failure and (attempt < 1 or started is None):
            return "failed", "executed operation requires attempt/start evidence", {}
        if "error_json" not in row:
            return "failed", "operation error field is missing", {}
        if status in {"FAILED", "RETRYABLE_FAILED"}:
            if not isinstance(error, dict) or not error:
                return "failed", "failed operation requires structured error evidence", {}
        elif error is not None:
            return "failed", "non-failed operation carries contradictory error evidence", {}
        if "result_ref" not in row or "result_hash" not in row:
            return "failed", "operation result fields are missing", {}
        ref, digest = row["result_ref"], row["result_hash"]
        publishes = status in {"WAITING_INPUT", "COMPLETED", "FAILED"}
        if publishes != isinstance(ref, dict) or (not publishes and (ref is not None or digest is not None)):
            return "failed", "operation status contradicts published result", {}
        if publishes:
            if ref.get("schema_version") != "advisory_historical_range_artifact_ref_v1":
                return "failed", "operation result reference schema is invalid", {}
            if ref.get("artifact_kind") != receipt_kinds[kind] or digest != ref.get("semantic_content_hash"):
                return "failed", "operation result kind/hash differs from its operation", {}
            if any(not isinstance(ref.get(name), str) or re.fullmatch(r"[0-9a-f]{64}", ref[name]) is None
                   for name in ("semantic_content_hash", "payload_sha256", "file_sha256")):
                return "failed", "operation result hashes are invalid", {}
            path = ref.get("relative_path")
            if (not isinstance(path, str) or not path.strip() or path.startswith(("/", "\\"))
                    or ":" in path or ".." in path.replace("\\", "/").split("/")):
                return "failed", "operation result path must be contained", {}
            if any(not isinstance(ref.get(name), str) or not ref[name].strip()
                   for name in ("producer_contract_version", "payload_schema_version")):
                return "failed", "operation result contract identity is missing", {}
        result_version, result_status = row.get("result_row_version"), row.get("result_status")
        if result_version is not None and (type(result_version) is not int or result_version < 1):
            return "failed", "operation result row version is invalid", {}
        if result_status is not None and (not isinstance(result_status, str) or not result_status.strip()):
            return "failed", "operation result status is invalid", {}
        if not publishes and (result_version is not None or result_status is not None):
            return "failed", "non-publishing operation claims result status/version", {}
        if status == "COMPLETED" and kind in {"RESUME", "CANCEL"} and (
            result_version is None or result_status not in {
                "PLANNING", "QUEUED", "RUNNING", "PARTIAL", "WAITING_INPUT", "COMPLETED",
                "FAILED", "CANCELLING", "CANCELLED",
            }
        ):
            return "failed", "completed execution operation requires batch result status/version", {}
        observed.append({"operation_id": operation_id, "status": status, "lease_expired": expired,
                         "operation_completed": status == "COMPLETED", "result_status": result_status,
                         "lease_reported_active": status == "RUNNING" and not expired})
    if pinned is not None and pinned[0] not in ids:
        return "failed", "requested operation identity is absent from this page", {}
    return "passed", None, {
        "batch_id": batch_id, "operations": observed, "has_more": more,
        "verification_scope": "operation_status_readback_only", "execution_completed": False,
    }


def _validate_advisory_lstm_shadow_capture(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Require an actual prospective capture; a configured model alone is not runtime proof."""
    facts: dict[str, Any] = {}
    if not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("errors"):
        return "failed", "shadow status requires ok=true without errors", facts
    match = re.fullmatch(r"/api/v1/advisory/programs/([^/]+)/reranking-shadow", urllib.parse.urlsplit(url).path)
    if not match or payload.get("program_id") != urllib.parse.unquote(match.group(1)):
        return "failed", "shadow program identity differs", facts
    if (payload.get("status") != "SHADOW_ONLY" or payload.get("production_ranking_replaced") is not False
            or payload.get("independent_economic_confirmation") is not False):
        return "failed", "shadow must remain active observation without production or economic promotion", facts
    release, days = payload.get("release"), payload.get("days")
    if (not isinstance(release, dict) or release.get("schema") != "lstm_spo_shadow_v1"
            or release.get("program_id") != payload["program_id"] or release.get("mode") != "SHADOW_ONLY"
            or type(release.get("physical_fit_count")) is not int or release["physical_fit_count"] != 0
            or not all(re.fullmatch(r"[0-9a-f]{64}", str(release.get(k, ""))) for k in ("sha256", "model_sha256"))):
        return "failed", "shadow frozen release identity is invalid", facts
    captured, complete = payload.get("captured_days"), payload.get("complete_days")
    if (not isinstance(days, list) or type(captured) is not int or type(complete) is not int
            or captured != len(days) or not 0 <= complete <= captured):
        return "failed", "shadow capture counts are inconsistent", facts
    facts.update(program_id=payload["program_id"], captured_days=captured, complete_days=complete,
                 release_sha256=release["sha256"], economic_confirmation=False)
    if not days:
        return "failed", "no prospective capture yet; configured status is insufficient", facts
    try:
        instants = []
        decision_dates = set()
        for day in days:
            decision = datetime.fromisoformat(day["decision_date"]).date()
            target = datetime.fromisoformat(day["target_date"]).date()
            observed = datetime.fromisoformat(day["observed_at"])
            local = observed.astimezone(timezone(timedelta(hours=8)))
            opened = datetime.combine(target, datetime.min.time(), tzinfo=local.tzinfo) + timedelta(hours=9, minutes=30)
            closed = datetime.combine(decision, datetime.min.time(), tzinfo=local.tzinfo) + timedelta(hours=15)
            if (observed.utcoffset() is None or decision >= target or not closed <= local < opened
                    or day["decision_date"] in decision_dates
                    or not re.fullmatch(r"[0-9a-f]{64}", day["prediction_sha256"])):
                return "failed", "shadow capture identity or prospective clock is invalid", facts
            decision_dates.add(day["decision_date"])
            instants.append(observed)
        if sum(day.get("evaluation", {}).get("status") == "COMPLETE" for day in days) != complete:
            return "failed", "shadow complete count differs from persisted days", facts
        failure = payload.get("last_failure")
        if failure is not None:
            failed_at = datetime.fromisoformat(failure["observed_at"])
            if failed_at.utcoffset() is None or failed_at >= max(instants):
                return "failed", "shadow has no successful capture after its last failure", facts
    except (KeyError, TypeError, ValueError, AttributeError):
        return "failed", "shadow capture evidence is malformed", facts
    facts["latest_capture_at"] = max(instants).isoformat()
    return "passed", None, facts


def _validate_advisory_entry_price_status(
    payload: Any,
    *,
    url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Bind the Entry Price status readback to the requested Advisory program."""

    if not isinstance(payload, dict):
        return "failed", "Entry Price status payload must be a JSON object", {}
    if payload.get("ok") is not True or payload.get("errors"):
        return "failed", "Entry Price status payload must report ok=true without errors", {}
    if payload.get("schema_version") != "advisory_entry_price_status_v1":
        return "failed", "Entry Price status schema_version is invalid", {}

    path = urllib.parse.urlsplit(url).path
    match = re.fullmatch(r"/api/v1/advisory/programs/([^/]+)/entry-price/status", path)
    if match is None:
        return "failed", "Entry Price status probe path is invalid", {}
    requested_program_id = urllib.parse.unquote(match.group(1))
    observed_program_id = payload.get("program_id")
    if not isinstance(observed_program_id, str) or observed_program_id != requested_program_id:
        return "failed", "Entry Price status program_id does not match the requested program", {}

    configured = payload.get("configured")
    database_written = payload.get("database_written")
    status = payload.get("status")
    if type(configured) is not bool:
        return "failed", "Entry Price status configured must be boolean", {}
    if database_written is not False:
        return "failed", "Entry Price status must prove database_written=false", {}
    if not isinstance(status, str):
        return "failed", "Entry Price status must be a string", {}
    if configured:
        if status not in {"CONFIGURED", "QUALITY_REVIEW_REQUIRED"}:
            return "failed", "configured Entry Price status is invalid", {}
        if payload.get("binding_activated") is not False:
            return "failed", "configured Entry Price status must prove binding_activated=false", {}
    elif status != "NOT_CONFIGURED":
        return "failed", "unconfigured Entry Price status must be NOT_CONFIGURED", {}

    return (
        "passed",
        None,
        {
            "program_id": observed_program_id,
            "configured": configured,
            "status": status,
            "database_written": database_written,
        },
    )


def _validate_advisory_trading_day_defaults(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Attest calendar choices only, never market/minute data readiness."""
    def failed(reason):
        return "failed", reason, {}

    def day(value):
        parsed = datetime.strptime(value, "%Y-%m-%d").date()
        if parsed.isoformat() != value:
            raise ValueError("non-canonical calendar date")
        return parsed

    if not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("calendar_only") is not True or payload.get("errors"):
        return failed("calendar defaults require ok=true and calendar_only=true without errors")
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    try:
        raw = query.get("lookback_trading_days", ["10"])
        if len(raw) != 1 or not re.fullmatch(r"[0-9]+", raw[0]):
            raise ValueError("invalid requested lookback")
        lookback = int(raw[0])
        if not 1 <= lookback <= 250 or type(payload.get("lookback_trading_days")) is not int or payload["lookback_trading_days"] != lookback:
            raise ValueError("lookback identity mismatch")
        as_of = day(payload.get("as_of_date"))
        if "as_of_date" in query and query["as_of_date"] != [as_of.isoformat()]:
            raise ValueError("as-of identity mismatch")
        values = payload.get("trading_days")
        if not isinstance(values, list) or not 1 <= len(values) <= lookback:
            raise ValueError("calendar choices must be nonempty and bounded by lookback")
        days = [day(value) for value in values]
        if days != sorted(set(days)) or days[-1] > as_of or day(payload.get("latest_trading_day")) != days[-1]:
            raise ValueError("calendar choices must be unique, ascending and latest <= as-of")
        next_value = payload.get("next_trading_day")
        if next_value is not None and day(next_value) <= as_of:
            raise ValueError("next trading day must follow as-of")
        status = payload.get("trading_day_status")
        if (not isinstance(status, dict) or status.get("ok") is not True
                or status.get("as_of_date") != as_of.isoformat()
                or status.get("latest_completed_trading_day") != days[-1].isoformat()
                or "next_trading_day" not in payload or "next_trading_day" not in status
                or status.get("next_trading_day") != next_value):
            raise ValueError("calendar status disagrees with defaults")
        if (type(payload.get("available_trading_day_count")) is not int or payload["available_trading_day_count"] != len(days)
                or payload.get("replay_start_date") != values[0] or payload.get("replay_end_date") != values[-1]):
            raise ValueError("calendar count or replay bounds disagree")
    except (TypeError, ValueError, OverflowError) as exc:
        return failed(str(exc))
    return "passed", None, {"calendar_only": True, "market_data_readiness": "not_evaluated",
                             "as_of_date": as_of.isoformat(), "latest_trading_day": values[-1],
                             "next_trading_day": next_value, "trading_day_count": len(days)}


def _validate_advisory_workbench_daily(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Validate a saved-list page; source identity and the two-request smoke remain separate."""
    try:
        parsed = urllib.parse.urlsplit(url)
        match = re.fullmatch(r"/api/v1/advisory/workbench/programs/([^/]+)/daily", parsed.path)
        query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        if not isinstance(payload, dict) or payload.get("schema_version") != "advisory_workbench_v1":
            raise ValueError("daily page schema is missing")
        if not match or payload.get("program_id") != match[1]:
            raise ValueError("daily page program differs")
        target = payload.get("target_date")
        if not isinstance(target, str) or datetime.strptime(target, "%Y-%m-%d").date().isoformat() != target:
            raise ValueError("daily page target date is invalid")
        snapshot = payload.get("snapshot_id")
        if not isinstance(snapshot, str) or not re.fullmatch(r"[0-9a-f]{64}", snapshot):
            raise ValueError("daily page snapshot is missing")
        for name, actual in (("target_date", target), ("snapshot_id", snapshot)):
            if name in query and query[name] != [actual]:
                raise ValueError(f"daily page {name} differs from request")
        limit, offset, total = (payload.get(k) for k in ("limit", "offset", "total_count"))
        if any(type(v) is not int for v in (limit, offset, total)) or limit not in {20, 50, 100} or offset < 0 or total < 0:
            raise ValueError("daily page bounds are invalid")
        for name, actual, default in (("limit", limit, 20), ("offset", offset, 0)):
            if query.get(name, [str(default)]) != [str(actual)]:
                raise ValueError(f"daily page {name} differs from request")
        items = payload.get("items")
        if not isinstance(items, list) or len(items) != min(limit, max(0, total - offset)):
            raise ValueError("daily page count differs")
        status, version = payload.get("status"), payload.get("list_version_id")
        if status == "NO_CURRENT_LIST":
            if version is not None or total != 0 or items or payload.get("summary") is not None:
                raise ValueError("absent daily list contains recommendation data")
        elif status == "PUBLISHED":
            binding = payload.get("binding_version_id")
            if (not isinstance(version, str) or not version or not isinstance(binding, str) or not binding
                    or not isinstance(payload.get("summary"), dict)):
                raise ValueError("published daily list identity is missing")
            symbols = []
            for row in items:
                if (not isinstance(row, dict) or row.get("program_id") != match[1]
                        or row.get("list_version_id") != version
                        or row.get("binding_version_id") != payload.get("binding_version_id")
                        or not isinstance(row.get("symbol"), str) or not re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", row["symbol"])):
                    raise ValueError("daily row identity differs")
                symbols.append(row["symbol"])
            if len(symbols) != len(set(symbols)):
                raise ValueError("daily page contains duplicate symbols")
        else:
            raise ValueError("daily page is not a saved publication or explicit absence")
    except (TypeError, ValueError, OverflowError) as exc:
        return "failed", str(exc), {}
    return "passed", None, {"program_id": match[1], "target_date": target, "snapshot_id": snapshot,
        "status": status, "page_rows": len(items), "total_count": total, "economic_acceptance": "not_evaluated",
        "default_explicit_roundtrip": "requires_separate_readback"}


def _validate_advisory_returns(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Check the v2 reference-return snapshot, not economic quality or broker fills."""
    def failed(reason):
        return "failed", reason, {}

    def finite(value):
        try:
            return type(value) in {int, float} and math.isfinite(value)
        except OverflowError:
            return False

    def same(actual, expected):
        return actual is None if expected is None else finite(actual) and math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9)

    def iso_day(value):
        day = datetime.strptime(value, "%Y-%m-%d").date()
        if day.isoformat() != value:
            raise ValueError("non-canonical date")
        return day

    if not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("errors"):
        return failed("returns must report ok=true without errors")
    match = re.fullmatch(r"/api/v1/advisory/programs/([^/]+)/returns", urllib.parse.urlsplit(url).path)
    metrics, rows = payload.get("metrics"), payload.get("returns")
    if match is None or not isinstance(metrics, dict) or not isinstance(rows, list):
        return failed("returns requires its exact program endpoint, metrics and episode list")
    program_id = urllib.parse.unquote(match.group(1))
    if (metrics.get("schema_version") != "advisory_program_metrics_v2"
            or metrics.get("metric_basis") != "SETTLED_GROSS_REFERENCE_EPISODES"
            or metrics.get("execution_evidence_level") != "REFERENCE_HYPOTHETICAL"):
        return failed("returns requires metrics v2 and settled gross reference basis")
    try:
        reported = datetime.fromisoformat(metrics.get("reported_at"))
        if reported.utcoffset() is None:
            raise ValueError("naive reporting clock")
        local = reported.astimezone(timezone(timedelta(hours=8)))
        cutoff = iso_day(metrics.get("metric_as_of_trade_date"))
        expected = local.date() - timedelta(days=int(local.hour < 15))
        if cutoff != expected:
            raise ValueError("cutoff does not match Shanghai closing clock")
    except (TypeError, ValueError, OverflowError):
        return failed("returns needs an aware reporting clock and its exact closing cutoff")
    settled, marked, mark_dates, states, reasons, ids = [], [], [], Counter(), Counter(), set()
    due = immature = active = missing_marks = take_profit = stop_loss = 0
    cost = metrics.get("cost_contract")
    if cost is not None and (not isinstance(cost, dict) or cost.get("basis") != "EXPLICIT_HYPOTHETICAL_COST"
                            or any(not finite(cost.get(k)) or not 0 <= cost[k] < 10000
                                   for k in ("buy_cost_bps", "sell_cost_bps"))):
        return failed("returns cost contract must be explicit and finite, or unknown")
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    if any(k in query for k in ("buy_cost_bps", "sell_cost_bps")):
        try:
            if cost is None or any(len(query.get(k, [])) != 1 or not same(cost[k], float(query[k][0]))
                                   for k in ("buy_cost_bps", "sell_cost_bps")):
                return failed("returns cost identity must match the explicit probe parameters")
        except (TypeError, ValueError, OverflowError):
            return failed("returns probe costs must be finite and paired")
    net_values = []
    for row in rows:
        if not isinstance(row, dict) or row.get("program_id") != program_id:
            return failed("returns episode program identity does not match the probe")
        if row.get("status") not in ("ACTIVE", "EXITED") or not {
            "realized_gross_return_bps", "unrealized_gross_return_bps", "realized_net_return_bps", "cost_drag_bps"
        }.issubset(row):
            return failed("returns episodes require a ledger status and explicit nullable metric fields")
        identity, state = row.get("episode_id"), row.get("performance_state")
        if not isinstance(identity, str) or not identity or identity in ids or not isinstance(state, str) or state not in {
            "PLANNED", "EXECUTED", "SETTLED", "DEFERRED", "UNKNOWN"
        }:
            return failed("returns episodes must have unique identities and explicit performance states")
        ids.add(identity)
        states[state] += 1
        if state in {"PLANNED", "UNKNOWN", "DEFERRED"} and (
            not isinstance(row.get("performance_reason_code"), str) or not row["performance_reason_code"].strip()
        ):
            return failed("returns immature/unknown states need an explicit reason, not silent success")
        if row.get("performance_reason_code"):
            if not isinstance(row["performance_reason_code"], str):
                return failed("returns performance reason must be an explicit string")
            reasons[row["performance_reason_code"]] += 1
        if row.get("metric_as_of_trade_date") != cutoff.isoformat():
            return failed("returns row and metrics reporting cutoffs must agree")
        try:
            entry = iso_day(row["effective_entry_date"]) if row.get("effective_entry_date") is not None else None
            exit_day = iso_day(row["effective_exit_date"]) if row.get("effective_exit_date") is not None else None
        except (TypeError, ValueError):
            return failed("returns episode dates must be canonical dates or explicitly unknown")
        realized, unrealized = row.get("realized_gross_return_bps"), row.get("unrealized_gross_return_bps")
        if any(value is not None and not finite(value) for value in (realized, unrealized)):
            return failed("returns cannot turn invalid or non-finite prices into returns")
        is_settled = state == "SETTLED"
        if row.get("realized_inclusion_status") != ("INCLUDED" if is_settled else "EXCLUDED"):
            return failed("returns realized inclusion must follow settlement, not planned exits or marks")
        if is_settled:
            if (row.get("status") != "EXITED" or entry is None or exit_day is None or not entry <= exit_day <= cutoff
                    or not finite(realized) or unrealized is not None or row.get("win_rate_inclusion_status") != "INCLUDED"
                    or any(not finite(row.get(k)) or row[k] <= 0 for k in ("entry_price", "exit_price"))):
                return failed("settled returns require a finalized eligible exit, never ACTIVE or a future plan")
            settled.append(realized)
            take_profit += row.get("exit_reason") in ("TAKE_PROFIT", "TRAILING_TAKE_PROFIT")
            stop_loss += row.get("exit_reason") == "STOP_LOSS"
        elif realized is not None:
            return failed("unsettled/unknown episodes cannot contribute realized returns")
        elif row.get("status") == "EXITED" and row.get("win_rate_inclusion_status") != "EXCLUDED":
            return failed("unsettled exit plans must be explicitly excluded from win-rate inclusion")
        if unrealized is not None:
            evidence = row.get("evidence_json")
            mark = evidence.get("open_mark_to_market") if isinstance(evidence, dict) else None
            try:
                mark_day = iso_day(mark.get("trade_date")) if isinstance(mark, dict) else None
            except (TypeError, ValueError):
                mark_day = None
            if (entry is None or mark_day is None or not entry <= mark_day <= cutoff
                    or not finite(mark.get("mark_price")) or mark["mark_price"] <= 0
                    or not finite(row.get("entry_price")) or row["entry_price"] <= 0
                    or not same(unrealized, (mark["mark_price"] / row["entry_price"] - 1) * 10000)):
                return failed("unrealized marks require known prices and a date within the reporting cutoff")
            marked.append(unrealized)
            mark_dates.append(mark_day.isoformat())
        net = realized if cost is None or realized is None else (
            (1 + realized / 10000) * (1 - cost["sell_cost_bps"] / 10000) / (1 + cost["buy_cost_bps"] / 10000) - 1
        ) * 10000
        expected_net = net if cost is not None else None
        if not same(row.get("realized_net_return_bps"), expected_net) or not same(
            row.get("cost_drag_bps"), realized - net if expected_net is not None else None
        ):
            return failed("returns net values must not invent zero costs or realized values")
        if expected_net is not None:
            net_values.append(expected_net)
        active += row.get("status") == "ACTIVE"
        missing_marks += row.get("status") == "ACTIVE" and unrealized is None
        due += row.get("status") == "EXITED" and exit_day is not None and exit_day <= cutoff
        immature += row.get("status") == "EXITED" and row.get("performance_reason_code") == "EXIT_NOT_FINALIZED"
    coverage = metrics.get("coverage")
    expected_counts = dict(entered_episode_count=len(rows), metric_evaluable_count=len(settled), active_count=active,
                           take_profit_count=take_profit, stop_loss_count=stop_loss,
                           open_mark_count=len(marked), missing_open_mark_count=missing_marks)
    if any(type(metrics.get(k)) is not int or metrics[k] != v for k, v in expected_counts.items()):
        return failed("returns metrics denominators and completed exits must match settled/marked episodes")
    if metrics.get("metric_mark_trade_date") != (max(mark_dates) if mark_dates else None):
        return failed("returns aggregate mark date must match the bounded episode marks")
    if not isinstance(coverage, dict) or any(type(coverage.get(k)) is not int or coverage[k] != v for k, v in dict(
        total_count=len(rows), due_count=due, settled_count=len(settled), immature_exit_count=immature
    ).items()) or coverage.get("state_counts") != dict(states) or any(
        type(v) is not int for v in (coverage.get("state_counts") or {}).values()
    ) or not same(
        coverage.get("settled_coverage"), len(settled) / due if due else None
    ):
        return failed("returns coverage must preserve immature and unknown states outside settlement")
    if coverage.get("reason_counts") != dict(reasons) or any(type(v) is not int for v in coverage["reason_counts"].values()):
        return failed("returns coverage must retain honest reasons for unknown/immature data")

    def distribution_matches(distribution, values):
        if not isinstance(distribution, dict):
            return False
        counts = dict(sample_count=len(values), win_count=sum(v > 0 for v in values),
                      loss_count=sum(v < 0 for v in values), flat_count=sum(v == 0 for v in values))
        expected = dict(win_rate=counts["win_count"] / len(values) if values else None,
                        avg_return_bps=mean(values) if values else None, median_return_bps=median(values) if values else None)
        return (all(type(distribution.get(k)) is int and distribution[k] == v for k, v in counts.items())
                and all(same(distribution.get(k), v) for k, v in expected.items()))

    realized_group, mark_group = metrics.get("settled"), metrics.get("unrealized")
    if (not isinstance(realized_group, dict) or not isinstance(mark_group, dict)
            or mark_group.get("basis") != "CLOSE_MARK_NOT_REALIZED"
            or not distribution_matches(realized_group.get("gross"), settled)
            or not distribution_matches(mark_group.get("gross"), marked)
            or not distribution_matches(realized_group.get("net"), net_values)
            or not distribution_matches(mark_group.get("liquidation_net"), [] if cost is None else [
                ((1 + v / 10000) * (1 - cost["sell_cost_bps"] / 10000) / (1 + cost["buy_cost_bps"] / 10000) - 1) * 10000
                for v in marked])):
        return failed("returns settled and unrealized distributions must remain separate and internally honest")
    if cost is None and any(group[key].get("reason_code") != "COST_UNSPECIFIED"
                            for group, key in ((realized_group, "net"), (mark_group, "liquidation_net"))):
        return failed("returns unknown fees must remain COST_UNSPECIFIED")
    if any(not same(metrics.get(k), realized_group["gross"].get(k)) for k in ("win_rate", "avg_return_bps", "median_return_bps")):
        return failed("returns compatibility metrics must use only the settled distribution")
    expected_status = "READY" if settled else "UNREALIZED_ONLY" if marked else "WAITING_MARKET_DATA" if rows else "NO_EPISODES"
    if metrics.get("metric_status") != expected_status:
        return failed("returns metric status must distinguish unknown/immature data from settled evidence")
    return "passed", None, dict(program_id=program_id, schema_version=metrics["schema_version"],
                                 metric_as_of_trade_date=cutoff.isoformat(), metric_status=expected_status,
                                 settled_count=len(settled), unrealized_count=len(marked), state_counts=dict(states))


def _validate_advisory_sector_entry_original_list(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Validate a bound M1 readback, including proven zero candidates, not profitability."""
    def failed(reason):
        return "failed", reason, {}
    if not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("errors"):
        return failed("sector entry must report ok=true without errors")
    if (payload.get("schema_version") != "economic_sector_daily_service_v1"
            or payload.get("model_family") != "M1_SECTOR_PRICE_VALUE_V1"
            or payload.get("status") not in {"NO_CANDIDATES", "COMPUTED"}):
        return failed("sector entry needs a configured M1 computation, not an empty/unconfigured response")
    parsed = urllib.parse.urlsplit(url)
    match = re.fullmatch(r"/api/v1/advisory/programs/([^/]+)/sector-entry-price", parsed.path)
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    if match is None or set(query) != {"target_trade_date", "list_version_id"} or any(
        len(values) != 1 or not values[0].strip() for values in query.values()
    ):
        return failed("sector entry probe requires one explicit target_trade_date and list_version_id")
    program = urllib.parse.unquote(match.group(1))
    day, list_id = query["target_trade_date"][0], query["list_version_id"][0]
    receipt = payload.get("candidate_receipt")
    if not isinstance(receipt, dict):
        return failed("sector entry is missing the original published candidate receipt")
    if (payload.get("program_id") != program or receipt.get("program_id") != program
            or payload.get("requested_target_date") != day or payload.get("target_date") != day
            or receipt.get("target_date") != day or payload.get("requested_list_version_id") != list_id
            or receipt.get("list_version_id") != list_id):
        return failed("sector entry program/date/list identity does not match the probe")
    if receipt.get("source_evidence") != "CURRENT_DB_ORIGINAL_PUBLISHED_LIST_NOT_ORIGINAL_DATA_CAPTURE":
        return failed("sector entry must use the original published-list readback, not synthetic/reselected evidence")
    try:
        decision = datetime.strptime(payload.get("decision_date"), "%Y-%m-%d").date()
        target = datetime.strptime(day, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return failed("sector entry dates must be ISO dates")
    if (decision.isoformat() != payload["decision_date"] or target.isoformat() != day
            or decision >= target or receipt.get("decision_date") != decision.isoformat()):
        return failed("sector entry decision must precede its bound target date")
    for key in ("database_written", "outcomes_read", "package_qualification_rechecked"):
        if payload.get(key) is not False or receipt.get(key) is not False:
            return failed(f"sector entry must prove {key}=false")
    if (type(payload.get("fit_count")) is not int or payload["fit_count"] != 0
            or type(receipt.get("new_selection_runs")) is not int or receipt["new_selection_runs"] != 0
            or receipt.get("native_receipt_created") is not False or payload.get("deployable") is not False
            or payload.get("decision_use") != "NAVIGATION_ONLY"
            or payload.get("economic_effectiveness") != "NOT_CONFIRMED"):
        return failed("sector entry must remain zero-fit, zero-selection, non-activating navigation")
    for key in ("binding_version_id", "review_run_id", "selection_run_id"):
        if not isinstance(receipt.get(key), str) or not receipt[key].strip():
            return failed(f"sector entry original receipt is missing {key}")
    for key in ("model_sha256", "bundle_sha256", "config_sha256", "projection_sha256",
                "model_parent_policy_identity", "model_value_policy_identity"):
        if not isinstance(payload.get(key), str) or re.fullmatch(r"[0-9a-f]{64}", payload[key]) is None:
            return failed(f"sector entry is missing a valid {key}")
    policy = receipt.get("source_review_policy_sha256")
    if payload.get("source_review_policy_sha256") != policy or (
        policy is not None and (not isinstance(policy, str) or re.fullmatch(r"[0-9a-f]{64}", policy) is None)
    ):
        return failed("sector entry original review policy identity differs")
    candidates, unmodeled = payload.get("candidates"), payload.get("unmodeled_items")
    count, original_count = receipt.get("candidate_count"), receipt.get("original_list_item_count")
    if (not isinstance(candidates, list) or not isinstance(unmodeled, list)
            or type(count) is not int or not 0 <= count <= 20 or count != len(candidates)
            or type(original_count) is not int or original_count != count + len(unmodeled)
            or receipt.get("unmodeled_items") != unmodeled or receipt.get("candidate_scope") != "ORIGINAL_PUBLISHED_TOP20"
            or (payload["status"] == "NO_CANDIDATES") != (count == 0)):
        return failed("sector entry status/count/original-list partition is inconsistent")
    roster_hash = receipt.get("candidate_roster_sha256")
    if not isinstance(roster_hash, str) or re.fullmatch(r"[0-9a-f]{64}", roster_hash) is None:
        return failed("sector entry original candidate roster hash is missing")
    if count == 0 and roster_hash != hashlib.sha256(b"[]").hexdigest():
        return failed("sector entry empty roster must have the canonical empty-list hash")
    symbols = [row.get("instrument") if isinstance(row, dict) else None for row in candidates]
    if any(not isinstance(symbol, str) or not symbol.strip() for symbol in symbols) or len(set(symbols)) != count:
        return failed("sector entry candidates need unique non-empty instruments")
    try:
        projection = {key: value for key, value in payload.items() if key not in {"ok", "projection_sha256"}}
        encoded = json.dumps(projection, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        projection_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    except (ValueError, TypeError):
        return failed("sector entry projection is not canonical JSON")
    if projection_hash != payload["projection_sha256"]:
        return failed("sector entry projection hash does not match its readback")
    return "passed", None, dict(program_id=program, target_date=day, list_version_id=list_id,
                                status=payload["status"], candidate_count=count, original_list_item_count=original_count,
                                model_sha256=payload["model_sha256"], projection_sha256=projection_hash,
                                database_written=False, fit_count=0)


def _validate_hmm_rotation_l2_overview(
    payload: Any,
    *,
    url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Bind Rotation L2 overview readback to one complete persisted run."""

    if (
        not isinstance(payload, dict)
        or payload.get("status") != "ok"
        or payload.get("ok") is False
        or payload.get("errors")
    ):
        return "failed", "Rotation L2 overview must report status=ok", {}
    data = payload.get("data")
    if not isinstance(data, dict):
        return "failed", "Rotation L2 overview is missing data", {}

    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    requested_values = query.get("run_id") or []
    if len(requested_values) != 1 or not str(requested_values[0]).strip():
        return "failed", "Rotation L2 overview probe requires exactly one non-empty run_id query value", {}
    requested_run_id = str(requested_values[0]).strip()
    if re.fullmatch(r"[0-9a-f]{64}", requested_run_id) is None:
        return "failed", "Rotation L2 overview probe run_id must be a lowercase SHA-256", {}
    if data.get("run_id") != requested_run_id:
        return "failed", "Rotation L2 overview run_id does not match the requested run", {}

    facts: dict[str, Any] = {"run_id": requested_run_id}
    for field in ("model_hash", "canonical_row_sha256"):
        value = data.get(field)
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            return "failed", f"Rotation L2 overview data.{field} must be a lowercase SHA-256", facts
        facts[field] = value

    parsed_dates: dict[str, str] = {}
    for field in ("trade_date", "as_of_date"):
        value = data.get(field)
        if not isinstance(value, str):
            return "failed", f"Rotation L2 overview data.{field} must be an ISO date", facts
        try:
            parsed_dates[field] = datetime.strptime(value, "%Y-%m-%d").date().isoformat()
        except ValueError:
            return "failed", f"Rotation L2 overview data.{field} must be an ISO date", facts
        if parsed_dates[field] != value:
            return "failed", f"Rotation L2 overview data.{field} must be an ISO date", facts
    if parsed_dates["as_of_date"] >= parsed_dates["trade_date"]:
        return "failed", "Rotation L2 overview as_of_date must precede trade_date", facts

    sector_count = data.get("sector_count")
    available_count = data.get("available_count")
    if type(sector_count) is not int or sector_count != 131:
        return "failed", "Rotation L2 overview must contain the complete 131-sector catalog", facts
    if type(available_count) is not int or not 0 <= available_count <= sector_count:
        return "failed", "Rotation L2 overview available_count is outside the sector catalog", facts

    facts.update(
        {
            **parsed_dates,
            "sector_count": sector_count,
            "available_count": available_count,
        }
    )
    return "passed", None, facts


def _validate_hmm_daily_coefficient_jobs(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Accept one pinned, completed, registered database-daily job; no IO.

    Query identities are probe expectations, not API filters. Pre-PR only
    checks contract registration; runtime acceptance requires the real job.
    """
    parsed = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    fields = ("job_id", "config_id", "signal_preset", "as_of_trade_date", "effective_trade_date",
              "daily_key", "model_sha256", "input_sha256", "artifact_sha256")
    expected = {}
    for field in fields:
        values = query.get(field, [])
        if len(values) != 1 or not values[0].strip():
            return "failed", f"daily job probe requires exactly one non-empty {field}", {}
        expected[field] = values[0]
    for field in ("daily_key", "model_sha256", "input_sha256", "artifact_sha256"):
        if re.fullmatch(r"[0-9a-f]{64}", expected[field]) is None:
            return "failed", f"daily job probe {field} must be a lowercase SHA-256", {}
    match = re.fullmatch(r"/api/v1/hmm-training/snapshots/([^/]+)/daily-coefficients/jobs", parsed.path)
    if match is None:
        return "failed", "daily job probe path must identify a snapshot", {}
    expected["snapshot_id"] = urllib.parse.unquote(match[1])
    if not isinstance(payload, list) or not payload or any(not isinstance(row, dict) for row in payload):
        return "failed", "daily job readback must be a non-empty job list", {}
    jobs = [row for row in payload if row.get("job_id") == expected["job_id"]]
    if len(jobs) != 1:
        return "failed", "daily job readback must contain exactly one requested job", {}
    job = jobs[0]
    facts = {"job_id": expected["job_id"], "snapshot_id": expected["snapshot_id"]}
    if job.get("status") != "COMPLETED" or job.get("error_message") or job.get("error_context"):
        return "failed", "daily job must be COMPLETED without errors", facts
    plan, result = job.get("plan_json"), job.get("result_json")
    if not isinstance(plan, dict) or not isinstance(result, dict):
        return "failed", "daily job requires durable plan and result objects", facts
    if plan.get("generation_available") is not True or result.get("registration_status") != "REGISTERED_READBACK":
        return "failed", "daily job requires verified input and completed registration readback", facts
    if result.get("status") not in ("GENERATED", "EXISTS") or job.get("result_status") != result["status"]:
        return "failed", "daily job result status must agree with GENERATED or EXISTS", facts
    for field in ("snapshot_id", "config_id", "signal_preset", "as_of_trade_date", "effective_trade_date"):
        if any(obj.get(field) != expected[field] for obj in (job, plan, result)):
            return "failed", f"daily job {field} does not match pinned identity", facts
    if any(obj.get("generation_mode") != "daily_asof_prediction_v1" for obj in (job, plan, result)):
        return "failed", "daily job requires daily_asof_prediction_v1 generation mode", facts
    if any(obj.get("source_mode") != "database_daily" for obj in (plan, result)):
        return "failed", "daily job requires database_daily without cross-source fallback", facts
    for field in ("daily_key", "model_sha256"):
        if plan.get(field) != expected[field]:
            return "failed", f"daily job plan {field} does not match pinned identity", facts
    same_assets = [row for row in payload if isinstance(row.get("plan_json"), dict)
                   and row["plan_json"].get("daily_key") == expected["daily_key"]]
    if len(same_assets) != 1 or any(row.get("snapshot_id") != expected["snapshot_id"] for row in payload):
        return "failed", "daily job list has duplicate assets or mismatched snapshot ownership", facts
    for field in ("parameter_sha256", "generator_sha256"):
        if not isinstance(plan.get(field), str) or re.fullmatch(r"[0-9a-f]{64}", plan[field]) is None:
            return "failed", f"daily job plan {field} must be a lowercase SHA-256", facts
    identity = plan.get("input_identity")
    if not isinstance(identity, dict) or identity != result.get("input_identity"):
        return "failed", "daily job plan and result input identities must agree", facts
    if identity.get("schema_version") != "hmm_database_daily_input_v1" or identity.get("source_mode") != "database_daily":
        return "failed", "daily job requires database daily input identity schema", facts
    if identity.get("input_sha256") != expected["input_sha256"]:
        return "failed", "daily job input hash does not match pinned identity", facts
    if identity.get("completion_authority") != "market.dataset_date_refresh_audit" or (
        identity.get("knowledge_mode") != "forward_current_read_snapshot"
        or identity.get("historical_as_known_verified") is not False
    ):
        return "failed", "daily job requires completion authority and honest forward-only knowledge mode", facts
    statuses = identity.get("completion_statuses")
    datasets = ("sector_data", "sw_daily", "index_daily")
    if not isinstance(statuses, dict) or set(statuses) != set(datasets):
        return "failed", "daily job input completion must cover every required dataset", facts
    try:
        dates = {}
        for field in ("as_of_trade_date", "effective_trade_date"):
            value = expected[field]
            dates[field] = datetime.strptime(value, "%Y-%m-%d").date()
            if dates[field].isoformat() != value or identity.get(field) != value:
                raise ValueError("non-canonical or mismatched date")
        cutoff = datetime.fromisoformat(identity.get("read_cutoff_at", ""))
        completed = datetime.fromisoformat(job.get("completed_at", ""))
        if cutoff.utcoffset() is None or completed.utcoffset() is None:
            raise ValueError("timezone required")
        read_date = cutoff.astimezone(timezone(timedelta(hours=8))).date()
        if not dates["as_of_trade_date"] < dates["effective_trade_date"] or not (
            dates["as_of_trade_date"] <= read_date <= dates["effective_trade_date"] and cutoff <= completed
        ):
            raise ValueError("invalid date/knowledge boundary")
        if completed > datetime.now(timezone.utc):
            raise ValueError("future completion")
        for dataset in datasets:
            status = statuses[dataset]
            if not isinstance(status, dict) or (
                status.get("dataset") != dataset or status.get("trade_date") != expected["as_of_trade_date"]
                or status.get("status") != "success" or type(status.get("row_count")) is not int
                or status["row_count"] <= 0
            ):
                raise ValueError("missing or unsuccessful dataset completion")
            refreshed = datetime.fromisoformat(status.get("refreshed_at", ""))
            if refreshed.utcoffset() is None or refreshed > cutoff:
                raise ValueError("dataset completion after frozen read cutoff")
    except (ValueError, TypeError):
        return "failed", "daily job dates/read cutoff/completion must satisfy canonical as-of/effective boundaries", facts
    key = {field: plan[field] for field in ("source_mode", "snapshot_id", "config_id", "model_sha256",
                                          "parameter_sha256", "generator_sha256", "signal_preset")}
    key.update(as_of=expected["as_of_trade_date"], effective=expected["effective_trade_date"],
               input_identity={k: v for k, v in identity.items() if k != "read_cutoff_at"})
    try:
        encoded = (json.dumps(key, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
    except (ValueError, TypeError):
        return "failed", "daily job input identity must be finite canonical JSON", facts
    if hashlib.sha256(encoded).hexdigest() != expected["daily_key"]:
        return "failed", "daily job key does not bind model/parameters/generator/input/dates", facts
    if any(obj.get("artifact_sha256") != expected["artifact_sha256"] for obj in (job, result)):
        return "failed", "daily job artifact identity does not match pinned hash", facts
    output = plan.get("output_path")
    name = f"coefficients_{expected['signal_preset']}_{expected['effective_trade_date']}_{expected['effective_trade_date']}__daily_{expected['daily_key']}.json"
    if not isinstance(output, str) or output.replace("\\", "/").rsplit("/", 1)[-1] != name or any(
        obj.get("output_path") != output for obj in (job, result)
    ):
        return "failed", "daily job artifact path must agree with its immutable daily key", facts
    for field in ("coefficient_bytes", "sector_count", "date_count"):
        if type(result.get(field)) is not int or result[field] <= 0 or (field == "date_count" and result[field] != 1):
            return "failed", f"daily job result {field} must be a valid positive count", facts
    for obj in (job, plan, result):
        maxima = obj.get("input_data_max_dates")
        if not isinstance(maxima, dict) or any(
            maxima.get(key) != expected["as_of_trade_date"] for key in ("sector_data", "sw_daily", "index_daily_000300")
        ) or any(value != expected["as_of_trade_date"] for value in maxima.values()):
            return "failed", "daily job input maxima must agree with its as-of boundary", facts
    if result.get("requires_wsl") is not False:
        return "failed", "database daily job must not require a frozen-file WSL worker", facts
    facts.update(expected, registration_status=result["registration_status"], source_mode="database_daily")
    return "passed", None, facts


def _validate_hmm_coefficient_extension(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Read one completed frozen-file extension, not mere enrollment or HTTP liveness.

    An optional job_id pins a job when multiple current-policy jobs are returned.
    Database-daily/old-policy history is not proof for this extension. This pure
    contract checks durable readback; it never opens model/artifact files or DBs.
    Pre-PR only requires registration, not a new job or runtime success.
    """
    facts: dict[str, Any] = {}

    def require(condition: bool, reason: str) -> None:
        if not condition:
            raise ValueError(reason)

    def sha(value: Any) -> bool:
        return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None

    def day(value: Any):
        require(isinstance(value, str), "extension date must be an ISO date")
        parsed = datetime.strptime(value, "%Y-%m-%d").date()
        require(parsed.isoformat() == value, "extension date must be canonical")
        return parsed

    try:
        parsed = urllib.parse.urlsplit(url)
        match = re.fullmatch(r"/api/v1/hmm-training/configs/([^/]+)/coefficient-extension", parsed.path)
        require(match is not None and isinstance(payload, dict), "extension requires a config-owned object")
        config_id = urllib.parse.unquote(match[1])
        require(bool(config_id.strip()) and payload.get("config_id") == config_id, "extension config identity mismatch")
        policy, jobs = payload.get("policy"), payload.get("jobs")
        require(isinstance(policy, dict) and policy.get("schema_version") == "hmm_coefficient_extension_policy_v1",
                "extension requires the registered policy schema")
        require(policy.get("enabled") is True and isinstance(policy.get("snapshot_id"), str) and bool(policy["snapshot_id"].strip()),
                "extension requires an enabled fixed-snapshot policy")
        require(all(sha(policy.get(k)) for k in ("model_sha256", "config_sha256")), "extension policy hashes are invalid")
        presets = policy.get("signal_presets")
        require(isinstance(presets, list) and bool(presets) and all(isinstance(p, str) and re.fullmatch(r"[A-Za-z0-9_-]+", p) for p in presets),
                "extension presets are invalid")
        require(presets == sorted(set(presets)), "extension presets must be unique and canonical")
        start = day(policy.get("coefficient_start"))
        require(isinstance(jobs, list) and bool(jobs) and all(isinstance(j, dict) for j in jobs), "extension requires non-empty job readback")
        ids = [j.get("job_id") for j in jobs]
        require(all(isinstance(v, str) and v.strip() for v in ids) and len(set(ids)) == len(ids), "extension job identities are missing or duplicated")
        require(all(j.get("config_id") == config_id for j in jobs), "extension job config ownership mismatch")
        query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        pinned = query.get("job_id")
        require(pinned is None or (len(pinned) == 1 and bool(pinned[0].strip())), "extension job_id must be unique and non-empty")
        candidates = [j for j in jobs if j.get("job_id") == pinned[0]] if pinned else [
            j for j in jobs if j.get("generation_mode") == "frozen_window_extension_v1"
            and isinstance(j.get("plan_json"), dict) and j["plan_json"].get("policy") == policy]
        require(len(candidates) == 1, "extension requires one current-policy job; pin job_id if ambiguous")
        job = candidates[0]
        facts.update(config_id=config_id, job_id=job["job_id"], acceptance_scope="one_registered_frozen_extension")
        require(job.get("status") == "COMPLETED" and not job.get("error_message") and not job.get("error_context"),
                "extension job must be COMPLETED without errors")
        plan, result = job.get("plan_json"), job.get("result_json")
        require(isinstance(plan, dict) and isinstance(result, dict), "extension requires durable plan and result")
        require(plan.get("policy") == policy and plan.get("source_mode") == "qe_frozen_file", "extension frozen policy/source mismatch")
        require(job.get("generation_mode") == plan.get("generation_mode") == "frozen_window_extension_v1", "extension generation mode mismatch")
        require(job.get("result_status") == result.get("status") == "REGISTERED" and result.get("training_performed") is False,
                "extension result must be REGISTERED with no training")
        preset = job.get("signal_preset")
        require(preset in presets and plan.get("signal_preset") == preset, "extension preset mismatch")
        require(job.get("snapshot_id") == plan.get("snapshot_id") == policy["snapshot_id"] and plan.get("config_id") == config_id,
                "extension frozen snapshot/config mismatch")
        require(plan.get("model_sha256") == result.get("model_sha256") == policy["model_sha256"], "extension model identity mismatch")
        require(sha(plan.get("generator_sha256")) and plan["generator_sha256"] == result.get("generator_sha256"), "extension generator identity mismatch")
        end = day(plan.get("backtest_end"))
        require(plan.get("test_start") == policy["coefficient_start"] and start <= end, "extension window does not match policy")
        require(all(obj.get(k) == plan["backtest_end"] for obj in (job, plan) for k in ("as_of_trade_date", "effective_trade_date"))
                and all(obj.get("input_data_max_dates") == {"frozen_release": plan["backtest_end"]} for obj in (job, plan)),
                "extension row dates must match the frozen release window")
        origin = plan.get("model_inference_origin")
        require(isinstance(origin, dict) and origin.get("origin_authority") == "snapshot_metrics_original_precompute_origin_v1",
                "extension requires frozen snapshot temporal authority")
        ts, te, vs, ve = (day(origin.get(k)) for k in ("train_start", "train_end", "validation_start", "validation_end"))
        # Existing precompute history origin: validation_start - (3*365 + 30).
        require(ts <= te < vs <= ve < start and origin.get("history_start") == (vs - timedelta(days=1125)).isoformat(),
                "extension window must follow frozen training/semantic calibration")
        completed = datetime.fromisoformat(job.get("completed_at", ""))
        require(completed.utcoffset() is not None and completed <= datetime.now(timezone.utc)
                and end <= completed.astimezone(timezone(timedelta(hours=8))).date(), "extension completion time is invalid")
        identity = plan.get("dataset_identity")
        require(isinstance(identity, dict) and identity == result.get("dataset_identity"), "extension dataset identity mismatch")
        require(all(isinstance(identity.get(k), str) and identity[k].strip() for k in ("generation", "release_id"))
                and all(sha(identity.get(k)) for k in ("dataset_manifest_sha256", "dataset_manifest_file_sha256", "active_profile_sha256")),
                "extension dataset pins are incomplete")
        reader_sha = plan.get("extension_reader_sha256")
        require(sha(reader_sha), "extension reader identity must be a lowercase SHA-256")
        key = dict(policy=policy, preset=preset, preset_coeffs=plan.get("preset_coeffs"), model_inference_origin=origin,
                   input_identity=identity, start=plan["test_start"], end=plan["backtest_end"], generator_sha256=plan["generator_sha256"],
                   extension_reader_sha256=reader_sha)
        require(isinstance(key["preset_coeffs"], dict) and bool(key["preset_coeffs"]), "extension preset coefficients are missing")
        encoded = (json.dumps(key, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        require(sha(plan.get("extension_key")) and hashlib.sha256(encoded).hexdigest() == plan["extension_key"] == result.get("extension_key"),
                "extension key does not bind frozen model/config/input/window identity")
        windows = result.get("windows")
        require(isinstance(windows, list) and bool(windows) and all(isinstance(w, dict) for w in windows), "extension registered windows are missing")
        seen, primary = set(), []
        for window in windows:
            lo, hi = day(window.get("test_start")), day(window.get("backtest_end"))
            require(start <= lo <= hi <= end and (lo, hi) not in seen, "extension window is duplicated or outside frozen plan")
            seen.add((lo, hi))
            require(window.get("strict_no_leakage") is True and window.get("role") == "automatic_frozen_model_extension",
                    "extension window lacks strict frozen-model provenance")
            expected = dict(config_id=config_id, snapshot_id=policy["snapshot_id"], preset=preset, model_sha256=policy["model_sha256"],
                            extension_key=plan["extension_key"], generator_sha256=plan["generator_sha256"], extension_reader_sha256=reader_sha,
                            dataset_generation=identity["generation"],
                            release_id=identity["release_id"], dataset_manifest_identity=identity["dataset_manifest_sha256"],
                            dataset_manifest_file_sha256=identity["dataset_manifest_file_sha256"], active_profile_sha256=identity["active_profile_sha256"])
            require(all(window.get(k) == v for k, v in expected.items()), "extension window identity mismatch")
            require(sha(window.get("coefficient_sha256")) and type(window.get("coefficient_bytes")) is int and window["coefficient_bytes"] > 0,
                    "extension window artifact evidence is incomplete")
            filename = f"coefficients_{preset}_{lo.isoformat()}_{hi.isoformat()}__auto_{plan['extension_key'][:16]}__{window['coefficient_sha256'][:16]}.json"
            require(window.get("coefficient_filename") == filename, "extension artifact filename identity mismatch")
            if lo == start and hi == end:
                primary.append(window)
        require(isinstance(plan.get("windows"), list) and plan["windows"] == [list(w) for w in sorted(
            (lo.isoformat(), hi.isoformat()) for lo, hi in seen)], "extension registered windows differ from frozen plan")
        require(len(primary) == 1 and job.get("artifact_sha256") == result.get("artifact_sha256") == primary[0]["coefficient_sha256"],
                "extension primary artifact hash mismatch")
        output = result.get("output_path")
        require(isinstance(output, str) and job.get("output_path") == output
                and output.replace("\\", "/").rsplit("/", 1)[-1] == primary[0]["coefficient_filename"], "extension primary artifact path mismatch")
        facts.update(snapshot_id=policy["snapshot_id"], extension_key=plan["extension_key"], artifact_sha256=job["artifact_sha256"],
                     frozen_plan_boundary_validated=True, training_performed=False, artifact_bytes_verified=False)
        return "passed", None, facts
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        return "failed", str(exc), facts


def _validate_hmm_workers(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Read one explicitly identified worker; never infer a reload from controller health."""
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    owners = query.get("owner_id") or []
    if len(owners) != 1 or not owners[0].strip():
        return "failed", "worker probe requires exactly one non-empty owner_id", {}
    if not isinstance(payload, dict) or payload.get("status") != "ok" or payload.get("errors") or payload.get("ok") is False:
        return "failed", "HMM worker readback must report status=ok", {}
    data = payload.get("data")
    rows = data.get("workers") if isinstance(data, dict) else None
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        return "failed", "HMM worker readback is missing worker records", {}
    matches = [row for row in rows if row.get("owner_id") == owners[0]]
    if len(matches) != 1:
        return "failed", "worker owner_id must match exactly one durable record", {}
    row = matches[0]
    facts = {"owner_id": owners[0], "pid": row.get("pid"), "started_at": row.get("started_at")}
    if (row.get("runtime_status") != "running" or row.get("health") != "healthy"
            or type(row.get("pid")) is not int or row["pid"] < 1
            or not isinstance(row.get("host"), str) or not row["host"].strip()
            or row.get("shutdown_at") is not None or row.get("exit_code") is not None):
        return "failed", "requested worker is not an active healthy process", facts
    try:
        started = datetime.fromisoformat(str(row.get("started_at", "")).replace("Z", "+00:00"))
        poll = datetime.fromisoformat(str(row.get("last_poll_at", "")).replace("Z", "+00:00"))
        if started.tzinfo is None or poll.tzinfo is None:
            raise ValueError("timezone missing")
        age = (datetime.now(timezone.utc) - poll).total_seconds()
        if poll < started or not 0 <= age <= 120 or row.get("healthy_max_poll_age_seconds") != 120:
            raise ValueError("stale/inconsistent heartbeat")
    except (ValueError, TypeError):
        return "failed", "requested worker heartbeat is stale or inconsistent", facts
    return "passed", None, {**facts, "last_poll_at": row["last_poll_at"], "scope": "worker liveness, not code reload or evaluation completion"}


def _validate_hmm_risk_l2_overview(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Read a complete identity-bound Risk L2 run with its formal surface receipt."""
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    runs = query.get("run_id") or []
    if len(runs) != 1 or re.fullmatch(r"[0-9a-f]{64}", runs[0]) is None:
        return "failed", "Risk L2 probe requires exactly one lowercase SHA-256 run_id", {}
    if not isinstance(payload, dict) or payload.get("status") != "ok" or payload.get("errors") or payload.get("ok") is False:
        return "failed", "Risk L2 overview must report status=ok", {}
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("run_id") != runs[0]:
        return "failed", "Risk L2 overview does not match requested run_id", {}
    facts = {"run_id": runs[0]}
    for field in ("model_hash", "input_hash", "acceptance_hash"):
        value = data.get(field)
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            return "failed", f"Risk L2 overview is missing {field} identity", facts
        facts[field] = value
    compact, summary = data.get("compact_summary"), data.get("day_summary")
    if not isinstance(compact, dict) or not isinstance(summary, dict):
        return "failed", "Risk L2 overview is missing persisted row/day evidence", facts
    row_hash = compact.get("row_hash")
    if not isinstance(row_hash, str) or re.fullmatch(r"[0-9a-f]{64}", row_hash) is None:
        return "failed", "Risk L2 overview has invalid canonical row identity", facts
    fields = ("sector_count", "available_count", "unavailable_count", "warning_count", "unknown_warning_count")
    if (any(type(summary.get(key)) is not int or not 0 <= summary[key] <= 131 for key in fields)
            or summary["sector_count"] != 131 or summary["available_count"] + summary["unavailable_count"] != 131
            or summary["warning_count"] + summary["unknown_warning_count"] > 131):
        return "failed", "Risk L2 overview must contain balanced 131-sector counts", facts
    try:
        trade = datetime.strptime(data["trade_date"], "%Y-%m-%d").date()
        as_of = datetime.strptime(data["as_of_date"], "%Y-%m-%d").date()
        dates = data["dates"]
        if (trade.isoformat() != data["trade_date"] or as_of.isoformat() != data["as_of_date"]
                or as_of >= trade or not isinstance(dates, list) or not dates or dates[-1] != trade.isoformat()):
            raise ValueError("date mismatch")
    except (KeyError, ValueError, TypeError):
        return "failed", "Risk L2 overview latest-date/PIT evidence is inconsistent", facts
    if data.get("tail_accessed") is not False or data.get("research_surface_status") != "AVAILABLE_EXPERIMENTAL":
        return "failed", "Risk L2 requires formal surface validation and no tail access", facts
    return "passed", None, {**facts, "row_hash": row_hash, "trade_date": trade.isoformat(),
                            "research_surface_status": data["research_surface_status"], **summary}


def _validate_research_pipeline_health(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """A static readiness route cannot prove HMM recording behavior."""
    ready = (isinstance(payload, dict) and payload.get("status") == "success"
             and payload.get("data") == {"service": "research-pipeline", "status": "ok"})
    return "failed", "research health is readiness only; use identity-bound experiments/{id}/backtest-records", {"route_ready": ready}


def _validate_hmm_research_records(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    parsed = urllib.parse.urlsplit(url)
    experiment = parsed.path.split("/")[-2]
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    tasks = query.get("source_task_id") or []
    if len(tasks) != 1 or not tasks[0].strip() or query.get("research_domain") != ["hmm"]:
        return "failed", "HMM research probe requires explicit source_task_id and research_domain=hmm", {}
    if not isinstance(payload, dict) or payload.get("status") != "success" or payload.get("errors") or payload.get("ok") is False:
        return "failed", "HMM research records must report status=success", {}
    rows = payload.get("data")
    if not isinstance(rows, list) or not rows:
        return "failed", "HMM research readback must contain persisted records, not an empty list", {}
    keys = []
    for row in rows:
        if (not isinstance(row, dict) or row.get("experiment_id") != experiment or row.get("source_task_id") != tasks[0]
                or row.get("research_domain") != "hmm" or row.get("pipeline_type") != "hmm_research"
                or row.get("record_version") != "hmm_backtest_record_v1"):
            return "failed", "HMM research record does not match requested experiment/source identity", {}
        for field, pattern in (("record_key_sha256", r"[0-9a-f]{64}"),
                               ("hmm_config_sig", r"[0-9a-f]{12}"),
                               ("non_hmm_config_sig", r"[0-9a-f]{12}")):
            if not isinstance(row.get(field), str) or re.fullmatch(pattern, row[field]) is None:
                return "failed", f"HMM research record is missing {field}", {}
        keys.append(row["record_key_sha256"])
    if len(set(keys)) != len(keys):
        return "failed", "HMM research readback contains duplicate canonical records", {}
    return "passed", None, {"experiment_id": experiment, "source_task_id": tasks[0], "record_count": len(rows),
                            "scope": "existing record readback, not authorization or proof of a new write"}


def _validate_selection_artifacts(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Read one declared native artifact; not proof of scoring or suspension behavior.

    expected_* parameters bind local verification, not server-side list filters.
    The route deliberately omits full scores; only its header/preview is verified.
    """
    parsed = urllib.parse.urlsplit(url)
    match = re.fullmatch(r"/api/v1/strategy-packages/([^/]+)/selection-artifacts", parsed.path)
    if match is None:
        return "failed", "selection artifact probe path is invalid", {}
    package_id = urllib.parse.unquote(match[1])
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    expected: dict[str, str] = {}
    for field in ("artifact_id", "manifest_sha256", "runtime_config_hash", "trade_date", "data_source"):
        values = query.get("expected_" + field, [])
        if len(values) != 1 or not values[0].strip():
            return "failed", f"selection artifact probe requires one non-empty expected_{field}", {}
        expected[field] = values[0]
    for field in ("manifest_sha256", "runtime_config_hash"):
        if re.fullmatch(r"[0-9a-f]{64}", expected[field]) is None:
            return "failed", f"selection artifact expected_{field} must be SHA-256", {}
    try:
        if datetime.strptime(expected["trade_date"], "%Y-%m-%d").date().isoformat() != expected["trade_date"]:
            raise ValueError("non-canonical date")
    except ValueError:
        return "failed", "selection artifact expected_trade_date must be an ISO date", {}
    if (not isinstance(payload, dict) or payload.get("ok") is not True or payload.get("success") is False
            or payload.get("package_id") != package_id or payload.get("error") or payload.get("errors")):
        return "failed", "selection artifact envelope must report ok=true and the requested package", {}
    rows = payload.get("artifacts")
    if not isinstance(rows, list) or not rows:
        return "failed", "selection artifact readback must not be empty", {}
    ids: set[str] = set()
    for item in rows:
        if (not isinstance(item, dict) or not isinstance(item.get("artifact_id"), str)
                or not item["artifact_id"].strip() or item["artifact_id"] in ids
                or item.get("package_id") != package_id or item.get("manifest_sha256") != expected["manifest_sha256"]):
            return "failed", "selection artifact rows have duplicate or conflicting identities", {}
        ids.add(item["artifact_id"])
    matches = [row for row in rows if row["artifact_id"] == expected["artifact_id"]]
    if len(matches) != 1 or any(matches[0].get(key) != value for key, value in expected.items()):
        return "failed", "declared selection artifact identity is absent or mismatched", {}
    row = matches[0]
    facts = {"package_id": package_id, **expected, "status": row.get("status"),
             "acceptance_scope": "native_artifact_header_preview_readback_only; BUG-specific behavior requires separate evidence"}
    if row.get("status") != "SUCCEEDED" or "error_json" not in row or row["error_json"] is not None:
        # A correctly read FAILED record is still failure, never business success.
        error = row.get("error_json")
        facts["error_code"] = error.get("error_code") if isinstance(error, dict) else None
        return "failed", "selection artifact status/error_json does not prove successful native generation", facts
    metadata = row.get("metadata")
    if (not isinstance(metadata, dict) or metadata.get("authority_scope") != "authoritative_selection"
            or metadata.get("source_type") not in ("live_qe_model_inference_v1", "live_multi_alpha_inference_v1")):
        return "failed", "selection artifact must have native authoritative inference provenance, not diagnostic data", facts
    count, universe, preview = row.get("score_count"), row.get("universe_count"), row.get("score_preview")
    if (type(count) is not int or type(universe) is not int or not 0 <= count <= universe
            or not isinstance(preview, list) or len(preview) != min(count, 10)):
        return "failed", "selection artifact counts and score_preview are inconsistent", facts
    symbols: set[str] = set()
    for score in preview:
        if (not isinstance(score, dict) or not isinstance(score.get("symbol"), str) or not score["symbol"].strip()
                or score["symbol"] in symbols or type(score.get("score")) not in {int, float}
                or abs(score["score"]) > sys.float_info.max or not math.isfinite(score["score"])):
            return "failed", "selection artifact preview contains malformed/duplicate scores", facts
        symbols.add(score["symbol"])
    if row.get("top_score_symbol") != (preview[0]["symbol"] if preview else None):
        return "failed", "selection artifact top symbol contradicts its preview", facts
    version = row.get("artifact_contract_version")
    hash_fields = ["artifact_sha256"]
    if version == "selection_score_artifact_v2":
        hash_fields += ["artifact_payload_sha256", "artifact_input_context_hash", "source_revision_set_hash", "asset_closure_hash"]
        expected_provider = {
            "live_qe_model_inference_v1": "strategy_package_live_inference_v2",
            "live_multi_alpha_inference_v1": "multi_alpha_live_inference_v2",
        }[metadata["source_type"]]
        if (metadata.get("provider_semantics_id") != expected_provider
                or not isinstance(metadata.get("provider_semantics_hash"), str)
                or re.fullmatch(r"[0-9a-f]{64}", metadata["provider_semantics_hash"]) is None):
            return "failed", "selection artifact v2 provider identity is incomplete", facts
        outcome = metadata.get("candidate_outcome")
        if (outcome != ("CANDIDATES_PRESENT" if count else "VALID_NO_CANDIDATE")
                or (not count and (universe <= 0 or metadata.get("empty_stage") != "alpha_raw"))):
            return "failed", "selection artifact v2 candidate outcome contradicts native counts", facts
    elif version is not None or count == 0:
        return "failed", "unsupported artifact version or unproven empty legacy artifact", facts
    if any(not isinstance(row.get(field), str) or re.fullmatch(r"[0-9a-f]{64}", row[field]) is None for field in hash_fields):
        return "failed", "selection artifact persisted digest identity is incomplete", facts
    # When GET returns every score, verify the score digest too. For >10 scores,
    # never pretend that the truncated preview verifies the full ranking payload.
    if count <= 10:
        try:
            encoded = json.dumps(preview, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        except (TypeError, ValueError):
            return "failed", "selection artifact preview is not canonical JSON", facts
        if hashlib.sha256(encoded).hexdigest() != row["artifact_sha256"]:
            return "failed", "selection artifact score digest mismatch", facts
    if version is not None:
        parity_hash = metadata.get("multi_alpha_parent_parity_hash")
        if parity_hash is not None and (not isinstance(parity_hash, str) or re.fullmatch(r"[0-9a-f]{64}", parity_hash) is None):
            return "failed", "selection artifact parent parity identity is malformed", facts
        # Exact writer canonical_v2_header; full scores are intentionally not returned by GET.
        header = {key: row.get(key) for key in (
            "package_id", "manifest_sha256", "trade_date", "data_source", "runtime_config_hash", "artifact_sha256",
            "score_count", "universe_count", "top_score_symbol", "status", "artifact_input_context_hash",
            "source_revision_set_hash", "asset_closure_hash")}
        header.update(schema_version=version)
        header.update({key: metadata.get(key) for key in ("authority_scope", "candidate_outcome", "provider_semantics_id",
                                                       "provider_semantics_hash", "multi_alpha_parent_parity_hash")})
        digest = hashlib.sha256(json.dumps(header, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        if row["artifact_payload_sha256"] != digest:
            return "failed", "selection artifact v2 header digest mismatch", facts
    return "passed", None, {**facts, "artifact_sha256": row["artifact_sha256"], "score_count": count, "universe_count": universe}


def _validate_qe_dataset_profile(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """QE dataset-profile must identify one usable active profile."""
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return "failed", "QE dataset profile must report ok=true", {}
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("mode") != "active_profile":
        return "failed", "QE dataset profile must contain data.mode=active_profile", {}
    required = {}
    for field in ("generation", "release_id", "cutoff"):
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            return "failed", f"QE dataset profile is missing non-empty data.{field}", {}
        required[field] = value.strip()
    universes = data.get("universes")
    if not isinstance(universes, list) or not universes:
        return "failed", "QE dataset profile must contain a non-empty universes list", required
    pool_ids: list[str] = []
    for universe in universes:
        if not isinstance(universe, dict):
            return "failed", "QE dataset profile contains a malformed universe", required
        pool_id = universe.get("pool_id")
        gap_count = universe.get("gap_count")
        if not isinstance(pool_id, str) or not pool_id.strip():
            return "failed", "QE dataset profile contains a universe without pool_id", required
        if type(gap_count) is not int or gap_count != 0:
            return "failed", f"QE dataset profile universe {pool_id.strip()} has non-zero or invalid gap_count", required
        pool_ids.append(pool_id.strip())
    if len(pool_ids) != len(set(pool_ids)):
        return "failed", "QE dataset profile contains duplicate pool_id values", required
    return "passed", None, {**required, "universe_count": len(pool_ids)}


def _validate_qe_batch_execution_policy(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Prove the loaded QE default placement and workload limits, not just HTTP."""
    expected = {
        "version": "qe_model_workload_v2",
        "default_node_allocation": "balanced",
        "per_node_workload_limits": {"cpu_full_fit_loop": 4, "gpu_full_fit_loop": 2, "pure_backtest_loop": 4},
        "model_node_affinity": {"gpu": "wsl2-5080"},
        "cpu_training_nodes": ["rdagent-node1", "wsl2-5080"],
        "prediction_replay_nodes": ["rdagent-node1", "wsl2-5080"],
        "slot_lifetime": "whole_loop",
        "stricter_model_and_global_capacity_guards": "preserved",
        "existing_task_bindings": "submitted_immutable_pending_explicit_cas",
    }
    if not isinstance(payload, dict):
        return "failed", "QE execution policy must be a JSON object", {}
    limits = payload.get("per_node_workload_limits")
    if not isinstance(limits, dict) or any(type(limits.get(key)) is not int for key in ("cpu_full_fit_loop", "gpu_full_fit_loop", "pure_backtest_loop")):
        return "failed", "QE execution policy limits must be integers", {}
    for field, value in expected.items():
        if payload.get(field) != value:
            return "failed", f"QE execution policy mismatch: {field}", {}
    return "passed", None, expected


def _validate_qe_workspace_preflight(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Require the actual loaded metadata-read contract, not HTTP-only success."""
    expected = {
        "status": "ready",
        "workspace_config_read_policy": "qe_workspace_config_get_retry_v1",
        "max_read_attempts": 3,
        "submission_performed": False,
    }
    if not isinstance(payload, dict) or set(payload) != set(expected) | {"node_id"}:
        return "failed", "QE workspace preflight payload fields are incomplete or unknown", {}
    node_id = payload.get("node_id")
    if not isinstance(node_id, str) or not node_id.strip() or node_id != node_id.strip():
        return "failed", "QE workspace preflight node_id is invalid", {}
    if type(payload["max_read_attempts"]) is not int or payload["submission_performed"] is not False:
        return "failed", "QE workspace preflight read/submission contract is invalid", {}
    if any(payload.get(field) != value for field, value in expected.items()):
        return "failed", "QE workspace preflight loaded contract does not match", {}
    return "passed", None, {**expected, "node_id": node_id}


def _validate_openapi_document(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """The OpenAPI document smoke must prove the app serves its route schema."""
    if not isinstance(payload, dict):
        return "failed", "openapi payload must be a JSON object", {}
    version = payload.get("openapi")
    if not isinstance(version, str) or not version.strip():
        return "failed", "openapi payload is missing the openapi version field", {}
    paths = payload.get("paths")
    if not isinstance(paths, dict) or not paths:
        return "failed", "openapi payload is missing a non-empty paths mapping", {}
    return "passed", None, {"openapi": version.strip(), "paths": len(paths)}


def _validate_correlation_status(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Correlation status reports idle/computing plus explicit refresh errors."""
    if not isinstance(payload, dict):
        return "failed", "correlation status payload must be a JSON object", {}
    status = payload.get("status")
    if not isinstance(status, str) or not status.strip():
        return "failed", "correlation status payload is missing the status field", {}
    normalized = status.strip()
    if normalized.upper() in _HEALTH_FAILURE_STATUSES:
        return "failed", f"correlation status payload reports failure status: {normalized}", {}
    refresh_errors = payload.get("refresh_errors")
    if refresh_errors:
        count = len(refresh_errors) if isinstance(refresh_errors, list) else 1
        return "failed", "correlation status payload reports refresh errors", {"refresh_errors": count}
    if normalized.lower() in {"idle", "computing"}:
        return "passed", None, {"status": normalized}
    return "failed", f"correlation status payload reports unknown status: {normalized}", {}


def _validate_factor_metrics_results(
    payload: Any, *, url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Verify a bound metrics readback, not offline algorithm acceptance."""
    if (not isinstance(payload, dict) or payload.get("ok") is not True
            or payload.get("domain") != "factor_metrics.result" or payload.get("errors")
            or payload.get("error") or payload.get("success") is False
            or ("status" in payload and payload["status"] not in ("ok", "success", "completed"))
            or payload.get("summary_first") is not True):
        return "failed", "factor metrics results require a successful summary envelope", {}
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query, keep_blank_values=True)
    bindings = {
        "factor_name": "factor_name", "calc_batch_id": "calc_batch_id", "eval_window": "eval_window",
        "snapshot_date": "expected_snapshot_date", "universe": "expected_universe",
        "return_horizon": "expected_return_horizon",
    }
    expected: dict[str, str] = {}
    for field, key in bindings.items():
        values = query.get(key) or []
        if len(values) != 1 or not values[0].strip():
            return "failed", f"factor metrics probe requires exactly one non-empty {key}", {}
        expected[field] = values[0]
    try:
        snapshot = datetime.strptime(expected["snapshot_date"], "%Y-%m-%d").date()
    except ValueError:
        return "failed", "factor metrics expected_snapshot_date must be an ISO date", {}
    if snapshot.isoformat() != expected["snapshot_date"]:
        return "failed", "factor metrics expected_snapshot_date must be an ISO date", {}
    limits = query.get("limit") or []
    offsets = query.get("offset", ["0"])
    if (len(limits) != 1 or not re.fullmatch(r"[1-9][0-9]{0,2}", limits[0])
            or not 1 <= int(limits[0]) <= 100 or offsets != ["0"]):
        return "failed", "factor metrics probe requires limit=1..100 and offset=0", {}
    limit = int(limits[0])
    items, total, page = payload.get("items"), payload.get("total"), payload.get("pagination")
    if not isinstance(items, list) or not items or type(total) is not int or total <= 0:
        return "failed", "factor metrics readback must contain non-empty persisted results", {}
    if not isinstance(page, dict):
        return "failed", "factor metrics readback is missing pagination", {}
    for field, value in {"limit": limit, "offset": 0, "next_offset": limit, "total": total}.items():
        if type(page.get(field)) is not int or page[field] != value:
            return "failed", f"factor metrics pagination.{field} contradicts the probe/results", {}
    if page.get("has_more") is not (total > limit) or len(items) != min(limit, total):
        return "failed", "factor metrics pagination contradicts item count", {}
    row_ids: set[int] = set()
    for row in items:
        if not isinstance(row, dict):
            return "failed", "factor metrics result must be an object", {}
        for field, value in expected.items():
            if row.get(field) != value:
                return "failed", f"factor metrics {field} does not match the declared probe", {}
        row_id, days = row.get("id"), row.get("n_trading_days")
        if type(row_id) is not int or row_id <= 0 or row_id in row_ids:
            return "failed", "factor metrics ids must be unique positive integers", {}
        row_ids.add(row_id)
        if type(days) is not int or days <= 0:
            return "failed", "factor metrics n_trading_days must be positive", {}
        for field, value in row.items():
            if type(value) in {int, float} and (abs(value) > sys.float_info.max or not math.isfinite(value)):
                return "failed", f"factor metrics {field} must be finite", {}
        for field, bounds in {
            "ic_mean": (-1, 1), "rank_ic_mean": (-1, 1),
            "ic_positive_ratio": (0, 1), "coverage": (0, 1),
            "icir": None, "rank_icir": None,
        }.items():
            value = row.get(field)
            if (type(value) not in {int, float} or abs(value) > sys.float_info.max
                    or not math.isfinite(value) or (bounds and not bounds[0] <= value <= bounds[1])):
                return "failed", f"factor metrics {field} is missing, non-finite or out of range", {}
        calculated_at = row.get("calculated_at")
        try:
            calculated = datetime.fromisoformat(calculated_at.replace("Z", "+00:00"))
        except (AttributeError, TypeError, ValueError):
            return "failed", "factor metrics calculated_at must be a timezone-aware timestamp", {}
        if calculated.tzinfo is None or calculated.utcoffset() is None or calculated.date() < snapshot:
            return "failed", "factor metrics calculated_at precedes the snapshot or lacks timezone", {}
    return "passed", None, {
        **expected, "row_ids": sorted(row_ids), "row_count": len(items), "total": total,
        "acceptance_scope": "bound_metrics_readback_only",
        "offline_algorithm_acceptance": "requires_separate_bug_specific_evidence",
    }


def _validate_factor_lifecycle_detail(
    payload: Any,
    *,
    url: str,
) -> tuple[str, str | None, dict[str, Any]]:
    """Bind factor-library detail readback to an explicit lifecycle expectation."""

    if not isinstance(payload, dict):
        return "failed", "factor detail payload must be a JSON object", {}
    if payload.get("ok") is not True or payload.get("domain") != "factor_library":
        return "failed", "factor detail payload must report ok=true and domain=factor_library", {}
    factor = payload.get("factor")
    if not isinstance(factor, dict):
        return "failed", "factor detail payload is missing factor", {}

    parsed = urllib.parse.urlsplit(url)
    path_match = re.fullmatch(r"/api/v1/factor-library/factors/([^/]+)", parsed.path)
    if path_match is None:
        return "failed", "factor detail probe path is invalid", {}
    requested_name = urllib.parse.unquote(path_match.group(1)).strip()
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)

    def required_query_value(name: str) -> tuple[str | None, str | None]:
        values = query.get(name) or []
        if len(values) != 1 or not str(values[0]).strip():
            return None, f"factor detail probe requires exactly one non-empty {name} query value"
        return str(values[0]).strip(), None

    requested_source, query_error = required_query_value("source")
    if query_error:
        return "failed", query_error, {}
    expected_available_text, query_error = required_query_value("expected_is_available")
    if query_error:
        return "failed", query_error, {}
    expected_available_normalized = str(expected_available_text).lower()
    if expected_available_normalized not in {"true", "false"}:
        return "failed", "factor detail expected_is_available must be true or false", {}
    expected_available = expected_available_normalized == "true"

    factor_id = factor.get("id")
    factor_name = factor.get("factor_name")
    source = factor.get("source")
    available = factor.get("is_available")
    if type(factor_id) is not int or factor_id <= 0:
        return "failed", "factor detail id must be a positive integer", {}
    if not isinstance(factor_name, str) or factor_name.strip() != requested_name:
        return "failed", "factor detail factor_name does not match the requested factor", {}
    if not isinstance(source, str) or source.strip() != requested_source:
        return "failed", "factor detail source does not match the requested source", {}
    if type(available) is not bool:
        return "failed", "factor detail is_available must be boolean", {}
    if available is not expected_available:
        return (
            "failed",
            f"factor detail availability mismatch: expected={expected_available} observed={available}",
            {},
        )

    facts: dict[str, Any] = {
        "factor_id": factor_id,
        "factor_name": factor_name.strip(),
        "source": source.strip(),
        "is_available": available,
    }
    expected_reason_code_values = query.get("expected_disable_reason_code") or []
    expected_batch_id_values = query.get("expected_disable_batch_id") or []
    if expected_available:
        if expected_reason_code_values or expected_batch_id_values:
            return "failed", "available factor detail must not declare disable expectations", facts
        return "passed", None, facts

    expected_reason_code, query_error = required_query_value("expected_disable_reason_code")
    if query_error:
        return "failed", query_error, facts
    expected_batch_id, query_error = required_query_value("expected_disable_batch_id")
    if query_error:
        return "failed", query_error, facts
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{2,127}", str(expected_reason_code)):
        return "failed", "factor detail expected_disable_reason_code is invalid", facts
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.\-]{2,127}", str(expected_batch_id)):
        return "failed", "factor detail expected_disable_batch_id is invalid", facts

    disable_reason = factor.get("disable_reason")
    disable_batch_id = factor.get("disable_batch_id")
    disable_at = factor.get("disable_at")
    rehab_candidate = factor.get("rehab_candidate")
    if not isinstance(disable_reason, str) or not disable_reason.strip():
        return "failed", "disabled factor detail is missing disable_reason", facts
    reason_prefix = f"{expected_reason_code}:"
    if not disable_reason.strip().startswith(reason_prefix):
        return "failed", "factor detail disable reason code does not match the declared expectation", facts
    observed_reason_code = expected_reason_code
    if not isinstance(disable_batch_id, str) or disable_batch_id.strip() != expected_batch_id:
        return "failed", "factor detail disable_batch_id does not match the declared expectation", facts
    if not isinstance(disable_at, str) or not disable_at.strip():
        return "failed", "disabled factor detail is missing disable_at", facts
    try:
        parsed_disable_at = datetime.fromisoformat(disable_at.strip().replace("Z", "+00:00"))
    except ValueError:
        return "failed", "factor detail disable_at must be a timezone-aware timestamp", facts
    if parsed_disable_at.tzinfo is None or parsed_disable_at.utcoffset() is None:
        return "failed", "factor detail disable_at must be a timezone-aware timestamp", facts
    if rehab_candidate is not False:
        return "failed", "quarantined factor detail must report rehab_candidate=false", facts

    facts.update(
        {
            "disable_reason_code": observed_reason_code,
            "disable_batch_id": disable_batch_id.strip(),
            "disable_at": parsed_disable_at.isoformat(),
            "rehab_candidate": rehab_candidate,
        }
    )
    return "passed", None, facts


_LOCALSIM_CUTOVER_REQUIRED_RELATIONS = frozenset({
    "paper_v2.simulation_account_v1",
    "paper_v2.legacy_localsim_account_lineage_v1",
    "paper_v2.localsim_replay_job_v1",
    "paper_v2.localsim_runtime_profile_v1",
    "paper_v2.localsim_runtime_profile_version_v1",
    "paper_v2.simulation_ledger_scope_v1",
    "strategy_pkg.strategy_runtime_release",
    "paper_v2.simulation_release_binding",
    "paper_v2.simulation_daily_run",
    "paper_v2.run",
    "paper_v2.intraday_snapshots",
})


def _validate_localsim_replay_recovery(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    from backend.services.simulation_runtime.localsim_replay_recovery import validate_replay_recovery_check

    return validate_replay_recovery_check(payload)


def _validate_localsim_workbench(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    from backend.services.simulation_runtime.localsim_workbench_metrics import validate_workbench_overview

    return validate_workbench_overview(payload)


def _validate_localsim_cutover_readiness(payload: Any) -> tuple[str, str | None, dict[str, Any]]:
    """Require the complete LocalSIM cutover authority to report a safe boundary."""
    if not isinstance(payload, dict):
        return "failed", "LocalSIM cutover-readiness payload must be a JSON object", {}
    if payload.get("ok") is not True:
        return "failed", "LocalSIM cutover-readiness payload must report ok=true", {}
    readiness = payload.get("readiness")
    if not isinstance(readiness, dict):
        return "failed", "LocalSIM cutover-readiness payload is missing readiness", {}
    if readiness.get("schema_version") != "localsim_cutover_readiness_v1":
        return "failed", "LocalSIM cutover-readiness schema_version is invalid", {}
    checked_at = readiness.get("checked_at")
    if not isinstance(checked_at, str) or not checked_at.strip():
        return "failed", "LocalSIM cutover-readiness checked_at must be a timezone-aware timestamp", {}
    try:
        parsed_checked_at = datetime.fromisoformat(checked_at.strip().replace("Z", "+00:00"))
    except ValueError:
        return "failed", "LocalSIM cutover-readiness checked_at must be a timezone-aware timestamp", {}
    if parsed_checked_at.tzinfo is None:
        return "failed", "LocalSIM cutover-readiness checked_at must be a timezone-aware timestamp", {}

    ready = readiness.get("ready")
    blockers = readiness.get("blockers")
    if type(ready) is not bool:
        return "failed", "LocalSIM cutover-readiness ready must be boolean", {}
    if not isinstance(blockers, list) or any(not isinstance(item, str) or not item.strip() for item in blockers):
        return "failed", "LocalSIM cutover-readiness blockers must be a list of non-empty strings", {}
    if ready != (not blockers):
        return "failed", "LocalSIM cutover-readiness ready and blockers are inconsistent", {}

    relation_presence = readiness.get("relation_presence")
    if (
        not isinstance(relation_presence, dict)
        or not relation_presence
        or any(not isinstance(name, str) or type(present) is not bool for name, present in relation_presence.items())
    ):
        return "failed", "LocalSIM cutover-readiness relation_presence is invalid", {}
    relation_names = set(relation_presence)
    if relation_names != _LOCALSIM_CUTOVER_REQUIRED_RELATIONS:
        missing = sorted(_LOCALSIM_CUTOVER_REQUIRED_RELATIONS - relation_names)
        unexpected = sorted(relation_names - _LOCALSIM_CUTOVER_REQUIRED_RELATIONS)
        return (
            "failed",
            f"LocalSIM cutover-readiness relation_presence keys are invalid: missing={missing}, unexpected={unexpected}",
            {},
        )
    missing_relations = sorted(name for name, present in relation_presence.items() if not present)

    count_fields = (
        "runtime_fk_count",
        "orphan_ledger_scope_count",
        "invalid_ledger_scope_count",
        "legacy_active_session_count",
        "legacy_auto_run_count",
        "legacy_sentinel_count",
        "in_flight_economic_run_count",
    )
    counts: dict[str, int] = {}
    for field in count_fields:
        value = readiness.get(field)
        if type(value) is not int or value < 0:
            return "failed", f"LocalSIM cutover-readiness {field} must be a non-negative integer", {}
        counts[field] = value

    retained_accounts = readiness.get("retained_legacy_account_ids")
    missing_lineages = readiness.get("missing_lineage_account_ids")
    for field, value in (
        ("retained_legacy_account_ids", retained_accounts),
        ("missing_lineage_account_ids", missing_lineages),
    ):
        if not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value):
            return "failed", f"LocalSIM cutover-readiness {field} must be a list of non-empty strings", {}

    facts = {
        "ready": ready,
        "checked_at": parsed_checked_at.isoformat(),
        "blockers": list(blockers),
        "relation_count": len(relation_presence),
        "missing_relations": missing_relations,
        **counts,
        "retained_legacy_account_count": len(retained_accounts),
        "missing_lineage_account_count": len(missing_lineages),
    }
    invariant_failures: list[str] = []
    if missing_relations:
        invariant_failures.append(f"missing_relations={missing_relations}")
    if counts["runtime_fk_count"] != 2:
        invariant_failures.append(f"runtime_fk_count={counts['runtime_fk_count']}")
    for field in count_fields[1:]:
        if counts[field]:
            invariant_failures.append(f"{field}={counts[field]}")
    if missing_lineages:
        invariant_failures.append(f"missing_lineage_account_count={len(missing_lineages)}")
    if blockers:
        invariant_failures.append(f"blockers={blockers}")
    if invariant_failures:
        return "failed", "LocalSIM cutover is not ready: " + "; ".join(invariant_failures), facts
    return "passed", None, facts


def _validate_local_data_freshness(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """Verify freshness evidence, not overall health or a cached physical MAX.

    Overview collections are capped by the producer; counters cover all rows.
    Unknown audit evidence and unrelated red alerts are legitimate readback,
    not proof of missing prices and not grounds to fabricate a green result.
    """
    path = urllib.parse.urlsplit(url).path
    overview = path.endswith('/overview')
    operation = 'local_data_health_overview' if overview else 'local_data_list_data_stats'
    if not isinstance(payload, dict) or payload.get('success') is not True:
        return 'failed', 'local-data requires success=true', {}
    if payload.get('operation') != operation or payload.get('risk_level') != 'read_only':
        return 'failed', 'local-data operation/read-only identity differs', {}
    data = payload.get('data')
    if not isinstance(data, dict):
        return 'failed', 'local-data data object missing', {}
    rows = data.get('datasets' if overview else 'items')
    if not isinstance(rows, list) or not rows:
        return 'failed', 'local-data dataset evidence missing', {}
    seen: set[str] = set()
    counts = {'stale': 0, 'unknown': 0, 'quality_blocked': 0}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get('data_kind'), str) or not row['data_kind']:
            return 'failed', 'local-data dataset identity missing', {}
        if row['data_kind'] in seen:
            return 'failed', 'local-data duplicate dataset identity', {}
        seen.add(row['data_kind'])
        required = ('stats_max_date', 'audit_ready_date', 'ready_date', 'physical_max_date',
                    'physical_max_date_source', 'stats_date_source', 'readiness_source',
                    'cache_state', 'readiness_status', 'operator_action_required')
        if any(key not in row for key in required):
            return 'failed', 'local-data freshness fields missing', {}
        if (row['stats_date_source'] != 'data_stats_cache'
                or row['readiness_source'] != 'dataset_date_refresh_audit'
                or row['physical_max_date_source'] != 'not_probed'
                or row['physical_max_date'] is not None):
            return 'failed', 'local-data cache/audit was misrepresented as physical evidence', {}
        for key in ('stats_max_date', 'audit_ready_date'):
            value = row[key]
            if value is not None:
                try:
                    if not isinstance(value, str) or datetime.strptime(value, '%Y-%m-%d').strftime('%Y-%m-%d') != value:
                        raise ValueError('non-canonical date')
                except ValueError:
                    return 'failed', 'local-data date evidence invalid', {}
        ready, cached = row['audit_ready_date'], row['stats_max_date']
        quality = row.get('audit_quality_status')
        if quality is not None and not isinstance(quality, str):
            return 'failed', 'local-data audit quality evidence invalid', {}
        expected_readiness = ('unknown' if not ready else 'quality_blocked'
                              if quality in {'error', 'empty_invalid', 'low_coverage', 'unproven'} else 'audit_success')
        expected_cache = ('fresh' if cached >= ready else 'stale') if ready and cached else (
            'stale' if ready else 'audit_missing' if cached else 'unknown')
        comparison_basis = row.get('cache_comparison_basis', 'fact_date')
        if comparison_basis == 'audit_observation_time' and ready:
            try:
                generated = row.get('stat_generated_at')
                observed = row.get('audit_refreshed_at')
                expected_cache = 'fresh' if generated and observed and (
                    datetime.fromisoformat(generated) >= datetime.fromisoformat(observed)) else 'stale'
            except (ValueError, TypeError):
                return 'failed', 'local-data cache observation timestamps invalid', {}
        elif comparison_basis not in {'fact_date', 'audit_observation_time'}:
            return 'failed', 'local-data cache comparison basis invalid', {}
        if (row['ready_date'] != ready or row['cache_state'] != expected_cache
                or row['readiness_status'] != expected_readiness
                or type(row['operator_action_required']) is not bool):
            return 'failed', 'local-data cache/readiness semantics differ', {}
        counts['stale'] += expected_cache == 'stale'
        counts['unknown'] += expected_readiness == 'unknown'
        counts['quality_blocked'] += expected_readiness == 'quality_blocked'
    facts: dict[str, Any] = {'dataset_evidence_count': len(rows), **counts}
    if overview:
        fields = ('dataset_count', 'stale_dataset_count', 'stale_stats_cache_count',
                  'readiness_unknown_count', 'quality_blocked_dataset_count',
                  'running_job_count', 'active_alert_count', 'blocked_target_count', 'retry_target_count')
        if any(type(data.get(k)) is not int or data[k] < 0 for k in fields):
            return 'failed', 'local-data overview counters invalid', {}
        if (data['dataset_count'] < len(rows)
                or data['stale_dataset_count'] != data['stale_stats_cache_count']):
            return 'failed', 'local-data overview cache counters differ', {}
        for name, key in [('stale', 'stale_stats_cache_count'), ('unknown', 'readiness_unknown_count'),
                          ('quality_blocked', 'quality_blocked_dataset_count')]:
            if not counts[name] <= data[key] <= data['dataset_count'] or (
                    len(rows) == data['dataset_count'] and counts[name] != data[key]):
                return 'failed', 'local-data overview counters contradict dataset evidence', {}
        status = data.get('status')
        if not isinstance(status, str) or status not in {'green', 'yellow', 'red'}:
            return 'failed', 'local-data overview health status contradicts blockers', {}
        daily = data.get('daily_sync_health')
        if daily is None:
            if ((data['blocked_target_count'] or data['quality_blocked_dataset_count']) and status != 'red'
                    or status == 'green' and any(data[k] for k in fields if k not in {'dataset_count', 'running_job_count'})):
                return 'failed', 'local-data overview health status contradicts blockers', {}
        else:
            split_fields = ('historical_audit_blocked_count', 'recent_operational_blocked_count',
                            'recent_operational_retry_count', 'active_alert_count')
            if (not isinstance(daily, dict) or daily.get('status') != status
                    or type(daily.get('publication_ready')) is not bool
                    or type(daily.get('quality_blocked_count')) is not int or daily['quality_blocked_count'] < 0
                    or any(type(data.get(k)) is not int or data[k] < 0 or daily.get(k) != data[k] for k in split_fields)):
                return 'failed', 'local-data overview daily health evidence invalid', {}
            if (data['historical_audit_blocked_count'] + data['recent_operational_blocked_count'] > data['blocked_target_count']
                    or data['recent_operational_retry_count'] > data['retry_target_count']):
                return 'failed', 'local-data overview target counters contradict totals', {}
            alerts = data.get('active_alerts')
            blocking_alerts = daily.get('blocking_alert_count')
            if (not isinstance(alerts, list) or len(alerts) > data['active_alert_count']
                    or type(blocking_alerts) is not int or not 0 <= blocking_alerts <= data['active_alert_count']
                    or sum(a.get('severity') in {'error', 'critical'} for a in alerts if isinstance(a, dict)) > blocking_alerts):
                return 'failed', 'local-data overview active alert evidence invalid', {}
            operational_block = daily['recent_operational_blocked_count'] or daily['quality_blocked_count'] or blocking_alerts
            expected_health = ('red' if operational_block else 'yellow' if (
                daily['recent_operational_retry_count'] or daily['active_alert_count']
                or not daily['publication_ready']) else 'green')
            if status != expected_health:
                return 'failed', 'local-data overview health status contradicts daily evidence', {}
        facts.update({key: data[key] for key in fields})
        facts['health_status'] = status
    return 'passed', None, facts


def _validate_monthly_release_ready(payload: Any, *, url: str) -> tuple[str, str | None, dict[str, Any]]:
    """A readable operation is not a successfully prepared monthly release."""
    from backend.services.dataset_release.monthly_unified import STATE_SCHEMA, STAGES

    if not isinstance(payload, dict) or payload.get("schema_version") != "aistock_monthly_release_status_v1":
        return "failed", "monthly release status schema differs", {}
    data = payload.get("data")
    if not isinstance(data, dict) or data.get("schema_version") != STATE_SCHEMA:
        return "failed", "monthly release state schema differs", {}
    operation_id = urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
    if data.get("operation_id") != operation_id:
        return "failed", "monthly release operation identity differs", {}
    facts = {"operation_id": operation_id, "status": data.get("status")}
    if not isinstance(data.get("status"), str) or data["status"] not in {"READY_TO_ACTIVATE", "ACTIVATED_VERIFIED"}:
        return "failed", "monthly release has not completed prepare/verification", facts
    if (
        data.get("cancel_requested") is not False
        or "last_error" not in data or data["last_error"] not in (None, {})
        or "current_stage" not in data or data["current_stage"] is not None
        or type(data.get("attempt")) is not int or data["attempt"] < 0
    ):
        return "failed", "monthly release ready state contradicts cancellation/error/progress", facts
    for key in ("plan_sha256", "ready_receipt_sha256"):
        value = data.get(key)
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
            return "failed", "monthly release ready content identity missing", facts
        facts[key] = value
    checkpoints = data.get("checkpoints")
    if (
        not isinstance(checkpoints, dict) or set(checkpoints) != set(STAGES)
        or any(value is not True for value in checkpoints.values())
    ):
        return "failed", "monthly release does not have all six successful checkpoints", facts
    facts.update(attempt=data["attempt"], completed_stage_count=len(STAGES))
    return "passed", None, facts
