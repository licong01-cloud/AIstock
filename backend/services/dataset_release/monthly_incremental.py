"""Immutable execution restrictions for native monthly candidates."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from .canonical import canonical_json_bytes
from .monthly_repair_inputs import SCHEMA, deferred_margin_authority

REQUEST_SCHEMA = "aistock_monthly_release_request_v1"


def _digest(value):
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


@dataclass(frozen=True, slots=True)
class MonthlyReleaseRequest:
    target_cutoff: date
    product_profile: str
    idempotency_key: str
    activation_mode: str = "prepare_only"
    activation_authorization_ref: str | None = None
    repair_authorization_refs: tuple[str, ...] = ()

    candidate_only: bool = False
    incremental_only: bool = False
    deferred_margin_cutoff: date | None = None

    def restrictions(self):
        # Preserve the original digest for replay of existing operations.
        return {
            **({"candidate_only": True} if self.candidate_only else {}),
            **({"incremental_only": True} if self.incremental_only else {}),
            **(
                {"deferred_margin_cutoff": self.deferred_margin_cutoff.isoformat()}
                if self.deferred_margin_cutoff
                else {}
            ),
        }

    def __post_init__(self) -> None:
        if type(self.candidate_only) is not bool or type(self.incremental_only) is not bool:
            raise ValueError("monthly restrictions must be boolean")
        if self.candidate_only and self.activation_mode != "prepare_only":
            raise ValueError("candidate_only excludes activation")
        if self.deferred_margin_cutoff is not None and not (
            self.candidate_only
            and type(self.deferred_margin_cutoff) is date
            and self.deferred_margin_cutoff < self.target_cutoff
        ):
            raise ValueError("deferred_margin_cutoff requires candidate_only and a prior session")
        if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{1,63}", self.product_profile):
            raise ValueError("product_profile is invalid")
        if not self.idempotency_key.strip() or len(self.idempotency_key) > 256:
            raise ValueError("idempotency_key must contain 1..256 characters")
        if self.activation_mode not in {"prepare_only", "activate_when_ready"}:
            raise ValueError("activation_mode is invalid")
        if self.activation_mode == "prepare_only" and self.activation_authorization_ref is not None:
            raise ValueError("prepare_only cannot carry activation authorization")
        if self.activation_mode == "activate_when_ready" and not self.activation_authorization_ref:
            raise ValueError("activate_when_ready requires authorization")
        if len(set(self.repair_authorization_refs)) != len(self.repair_authorization_refs):
            raise ValueError("repair authorization refs must be unique")

    def payload(self) -> dict[str, Any]:
        return {
            **self.restrictions(),
            "schema_version": REQUEST_SCHEMA,
            "target_cutoff": self.target_cutoff.isoformat(),
            "product_profile": self.product_profile,
            "idempotency_key": self.idempotency_key,
            "activation_mode": self.activation_mode,
            "activation_authorization_ref": self.activation_authorization_ref,
            "repair_authorization_refs": list(self.repair_authorization_refs),
        }

    @property
    def semantic_digest(self) -> str:
        payload = self.payload()
        payload.pop("idempotency_key")
        return _digest(payload)


def validate_previous_session(request):
    from backend.services.trading_calendar_status import TradingCalendarStatusService

    prior = TradingCalendarStatusService().latest_trading_day_on_or_before(request.target_cutoff - date.resolution)
    if prior != request.deferred_margin_cutoff or prior.replace(day=1) != request.target_cutoff.replace(day=1):
        raise ValueError("deferred_margin_cutoff must equal the previous official trading day")


def write_repair_binding(root, operation_id, principal, inputs, write):
    from .monthly_unified import MonthlyReleaseConflict, _read_json

    digest = _digest(inputs)
    relative = f"inputs/repair-{digest}.json"
    path = root / relative
    receipt = {
        "schema_version": "aistock_monthly_repair_input_binding_v1",
        "operation_id": operation_id,
        "input_sha256": digest,
        "inputs": inputs,
        "bound_by": principal,
        "bound_at": datetime.now(timezone.utc).isoformat(),
        "database_write": False,
        "active_profile_write": False,
        "runtime_action": False,
        "publication_allowed": False,
    }
    if path.exists():
        receipt = _read_json(path, label="existing repair input binding")
        if receipt.get("inputs") != inputs or receipt.get("operation_id") != operation_id:
            raise MonthlyReleaseConflict("existing repair input binding differs")
    else:
        write(path, receipt)
    raw = path.read_bytes()
    return receipt, {"id": relative, "sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw)}


def repair_payload(plan):
    return {
        "schema_version": SCHEMA,
        "target_cutoff": plan["target_cutoff"],
        "predecessor_manifest_sha256": plan["predecessor"]["dataset_manifest_sha256"],
        "factor_prefixes": {},
        "daily_basic_null_repairs": None,
        "deferred_source_dates": [
            {"dataset": "margin_detail", "trade_date": plan["target_cutoff"], "reason_code": "USER_DEFERRED_COLLECTION"}
        ],
    }


def bind_initial_policy(plan, request, root, principal, operation_id, write):
    plan.update(request.restrictions())
    if request.deferred_margin_cutoff is not None:
        inputs = repair_payload(plan)
        _, ref = write_repair_binding(root, operation_id, principal, inputs, write)
        plan.update(monthly_repair_inputs=inputs, monthly_repair_inputs_ref=ref)


def predecessor_fields(predecessor, predecessor_profile, *, published_profile=None):
    return {
        "predecessor": {
            "profile_path": str(published_profile or predecessor_profile),
            "profile_sha256": predecessor.file_sha256,
            "generation": predecessor.generation,
            "release_id": predecessor.release_id,
            "cutoff": predecessor.cutoff.isoformat(),
            "dataset_manifest_sha256": predecessor.dataset_manifest_sha256,
            "candidate_root": predecessor.candidate_root,
        },
        "predecessor_profile_ref": {
            "id": predecessor_profile.name,
            "sha256": predecessor.file_sha256,
            "size": predecessor_profile.stat().st_size,
        },
        "predecessor_manifest_ref": {
            "id": "qe_dataset_manifest.json",
            "sha256": predecessor.dataset_manifest_file_sha256,
            "size": predecessor.dataset_manifest_path.stat().st_size,
            "dataset_manifest_sha256": predecessor.dataset_manifest_sha256,
        },
    }


def bound_digest(request, identity):
    if not request.restrictions():
        return request.semantic_digest
    payload = request.payload()
    payload.pop("idempotency_key")
    return _digest({**payload, "frozen_predecessor": identity})


def restricted_request(request):
    return bool(request.get("candidate_only") or request.get("incremental_only"))


def releases_cutoff(request, state):
    return (state["status"] == "LOCAL_VALIDATED" and request.get("candidate_only") is True) or (
        state["status"] == "CANCELLED" and bool(state.get("superseded_by")) and restricted_request(request)
    )


def can_replace_blocked(request, existing, state, predecessor):
    if not restricted_request(existing) or state["status"] not in {"SOURCE_BLOCKED", "CANCELLED"}:
        return False
    if request.deferred_margin_cutoff is None:
        return True

    # Retry only the unprovable incremental prefix against the same active
    # profile. A full SOURCE still checks the calendar and publication anew.
    failure = state.get("last_error") or {}
    frozen = existing.get("frozen_predecessor", {}).get("predecessor", {})
    return (
        request.candidate_only and not request.incremental_only
        and existing.get("candidate_only") is True and existing.get("incremental_only") is True
        and existing.get("deferred_margin_cutoff") == request.deferred_margin_cutoff.isoformat()
        and frozen.get("profile_sha256") == predecessor.file_sha256
        and state["status"] == "SOURCE_BLOCKED" and state.get("current_stage") == "SOURCE"
        and failure.get("context", {}).get("adj_history_revision_status") == "UNKNOWN"
    )


def blocked_evidence(root):
    return {
        "operation_id": root.name,
        "state_sha256": hashlib.sha256((root / "state.json").read_bytes()).hexdigest(),
        "request_sha256": hashlib.sha256((root / "request.json").read_bytes()).hexdigest(),
    }


def independently_superseded(store, state):
    """Published successor intents are the retirement index for immutable SOURCE evidence."""
    if state["status"] != "SOURCE_BLOCKED":
        return False
    from .monthly_unified import MonthlyReleaseConflict, _read_json

    for path in store.operations.glob("*/replacement.json"):
        intent = _read_json(path, label="monthly replacement")
        if state["operation_id"] not in intent.get("immutable_predecessors", ()):
            continue
        if intent["operation_id"] != path.parent.name:
            raise MonthlyReleaseConflict("replacement identity differs")
        verify_retirement(store, path.parent, state["operation_id"], intent)
        return True
    return False


def verify_retirement(store, root, prior, intent):
    from .monthly_unified import MonthlyReleaseConflict, _read_json

    plan = _read_json(root / "plan.json", label="replacement plan")
    state = _read_json(root / "state.json", label="replacement state")
    evidence = store.operation_root(prior)
    if (intent["predecessors"] != [prior] or intent["immutable_predecessors"] != [prior]
            or store.read_request(prior)["product_profile"] != plan["product_profile"]
            or state["operation_id"] != plan["operation_id"] or plan["operation_id"] != intent["operation_id"]
            or state["plan_sha256"] != _digest(plan) or not full_deferred_history(plan)
            or plan["supersedes_blocked_source"] != blocked_evidence(evidence)):
        raise MonthlyReleaseConflict("blocked SOURCE replacement evidence differs")


def finish_replacement(store, product):
    """Replay the single committed intent under the product lock, before exposing its state."""
    from .monthly_unified import MonthlyReleaseConflict, _exclusive_lock, _read_json

    committed = store.root / ".pending" / product / "committed"
    try:
        committed.stat()
    except FileNotFoundError:
        return
    intent = _read_json(committed / "replacement.json", label="monthly replacement")
    successor = intent["operation_id"]
    destination = store.operation_root(successor)
    for prior in intent["predecessors"]:
        with _exclusive_lock(store.operation_root(prior) / ".writer.lock"):
            previous = store.read_state(prior)
            if previous.get("superseded_by") == successor:
                continue
            if previous.get("superseded_by") or previous["status"] not in {"SOURCE_BLOCKED", "CANCELLED"}:
                raise MonthlyReleaseConflict("replacement predecessor is no longer eligible")
            if prior in intent.get("immutable_predecessors", ()):
                if previous["status"] != "SOURCE_BLOCKED" or independently_superseded(store, previous):
                    raise MonthlyReleaseConflict("immutable predecessor is no longer eligible")
                # Publication of the intent itself retires this operation.
                with _exclusive_lock(store.operation_root(prior) / ".operation.lock"):
                    verify_retirement(store, committed, prior, intent)
                    committed.rename(destination)
                return
            store.update_state(prior, status="CANCELLED", current_stage=None,
                               superseded_by=successor, superseded_status=previous["status"])
    committed.rename(destination)


def replacement_pending(store, state):
    """Check under the writer lock without reversing the product -> writer lock order."""
    from .monthly_unified import _read_json

    pending = store.root / ".pending"
    product = state.get("product_profile")
    # Older states lack the product. Never depend on a predecessor request to find its intent.
    for directory in [pending / product] if product else pending.glob("*"):
        committed = directory / "committed"
        try:
            committed.stat()
        except FileNotFoundError:
            continue
        if product:
            return True  # Only one operation per product may be active during retirement.
        intent = _read_json(committed / "replacement.json", label="monthly replacement")
        if state["operation_id"] in intent["predecessors"]:
            return True
    return False


def recover_replacements(store):
    from .monthly_unified import MonthlyReleaseConflict, _exclusive_lock, _read_json

    conflicted = set()
    for directory in (store.root / ".pending").glob("*"):
        if (directory / "committed").is_dir():
            with _exclusive_lock(store.locks / f"{directory.name}.lock"):
                try:
                    finish_replacement(store, directory.name)
                except MonthlyReleaseConflict:
                    # Leave the intent intact. Direct retries still surface the conflict.
                    logging.getLogger(__name__).exception("Monthly replacement conflict for %s", directory.name)
                    intent = _read_json(directory / "committed" / "replacement.json", label="monthly replacement")
                    conflicted.update(intent["predecessors"])
    return conflicted


def resume_operation(store, operation_id):
    from .monthly_unified import _exclusive_lock

    root = store.operation_root(operation_id)
    product = store.read_plan(operation_id)["product_profile"]
    with _exclusive_lock(store.locks / f"{product}.lock"):
        finish_replacement(store, product)
        return _resume_locked(store, operation_id, root)


def _resume_locked(store, operation_id, root):
    from .monthly_unified import MonthlyReleaseConflict, _exclusive_lock

    with _exclusive_lock(root / ".writer.lock"):
        state = store.read_state(operation_id)
        if (independently_superseded(store, state) or state.get("superseded_by")
                or (root / "receipts" / "superseded.json").exists()):
            raise MonthlyReleaseConflict("superseded immutable candidate cannot be resumed")
        if state["status"] not in {"SOURCE_BLOCKED", "FAILED", "CANCELLED"}:
            raise MonthlyReleaseConflict("operation is not resumable")
        if state.get("policy_failure"):
            raise MonthlyReleaseConflict("invalid monthly binding cannot be resumed")
        try:
            check_policy(store.read_request(operation_id), store.read_plan(operation_id), root, state)
        except Exception as exc:
            return policy_failure(store, operation_id, "SOURCE", exc)
        return store.update_state(operation_id, status="PLANNED", current_stage=None,
                                  cancel_requested=False, last_error=None, policy_read_error=False)


def legacy_source_digests(pipeline, current_digest):
    """Keep ordinary sealed month checkpoints only under exact historical producer identities."""
    from .monthly_postgres_source import PostgresMonthlySourceAdapter
    from .monthly_source_producer import AuditedMonthlySourceProducer

    producer = getattr(pipeline, "producers", {}).get("SOURCE")
    if type(producer) is not AuditedMonthlySourceProducer or type(producer.adapter) is not PostgresMonthlySourceAdapter:
        return ()
    identity = dict(producer.contract_identity())
    if _digest(identity) != current_digest:
        return ()
    versions = {"23": ("22", "21"), "22": ("21",)}
    return tuple(
        _digest(replace(producer, adapter=replace(producer.adapter, adapter_version=version)).contract_identity())
        for version in versions.get(identity["adapter_version"], ())
    )


def policy_failure(store, operation_id, stage, exc):
    from .monthly_error_diagnostics import monthly_error_diagnostics, monthly_error_message

    # _read_json wraps filesystem failures, while snapshot reads expose them directly.
    cause = exc if isinstance(exc, OSError) else exc.__cause__
    retryable = isinstance(cause, OSError) and not isinstance(cause, (FileNotFoundError, NotADirectoryError))
    error = {"code": "MONTHLY_POLICY_READ_ERROR" if retryable else "MONTHLY_POLICY_INVALID",
             "message": monthly_error_message(exc), "type": type(exc).__name__,
             "exception_chain": monthly_error_diagnostics(exc)}
    evidence = {"last_policy_read_error": error} if retryable else {}
    return store.update_state(operation_id, status="FAILED", current_stage=stage, policy_failure=not retryable,
                              policy_read_error=retryable, last_error=error, **evidence)


def check_policy(request, plan, root, state):
    from .monthly_unified import MonthlyReleaseConflict

    if state.get("request_digest") and state["request_digest"] != request["semantic_digest"]:
        raise MonthlyReleaseConflict("monthly request digest differs from initial state")
    restricted = restricted_request(request) or "frozen_predecessor" in request
    if state.get("request_digest") or restricted:
        metadata = {"idempotency_key", "operation_id", "semantic_digest", "requested_by", "created_at"}
        semantic = {k: v for k, v in request.items() if k not in metadata}
        if _digest(semantic) != request["semantic_digest"]:
            raise MonthlyReleaseConflict("monthly request digest differs")
    if restricted:
        from .monthly_unified import ActiveProfileSnapshot

        if request["operation_id"] != root.name or plan["operation_id"] != root.name or _digest(plan) != state["plan_sha256"]:
            raise MonthlyReleaseConflict("monthly operation or plan digest differs")
        profile = root / "predecessor-profile.json"
        predecessor = ActiveProfileSnapshot.read(profile)
        identity = predecessor_fields(predecessor, profile)
        if request.get("frozen_predecessor") != identity or any(plan.get(k) != v for k, v in identity.items()):
            raise MonthlyReleaseConflict("frozen predecessor identity differs")
        if request.get("incremental_only"):
            verify_prefix_date(date.fromisoformat(request["target_cutoff"]), predecessor)
    for key in ("candidate_only", "incremental_only", "deferred_margin_cutoff", "target_cutoff", "product_profile"):
        if request.get(key) != plan.get(key):
            raise MonthlyReleaseConflict("monthly request restrictions differ from plan")
    if restricted_request(request):
        expected = repair_payload(plan) if request.get("deferred_margin_cutoff") else None
        if plan.get("monthly_repair_inputs") != expected:
            raise MonthlyReleaseConflict("restricted monthly repair authority differs")
        if expected is not None:
            verify_binding(root, plan, expected)


def verify_binding(root, plan, expected):
    from .monthly_unified import MonthlyReleaseConflict, _require_plain_existing_chain

    reference = plan["monthly_repair_inputs_ref"]
    relative = f"inputs/repair-{_digest(expected)}.json"
    path = root / relative
    _require_plain_existing_chain(path, label="initial deferral binding")
    raw = path.read_bytes()
    if reference != {"id": relative, "sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw)}:
        raise MonthlyReleaseConflict("deferred financing binding bytes differ")
    receipt = json.loads(raw)
    if (
        receipt.get("inputs") != expected
        or receipt.get("input_sha256") != _digest(expected)
        or receipt.get("operation_id") != plan["operation_id"]
    ):
        raise MonthlyReleaseConflict("deferred financing binding identity differs")


def full_deferred_history(plan):
    return bool(plan.get("candidate_only") and plan.get("deferred_margin_cutoff") and not plan.get("incremental_only"))


def policy_fields(plan):
    if not plan.get("candidate_only"):
        return {}
    result = {"candidate_only": True, "deployable": False, "activatable": False, "stop_after": "LOCAL_VALIDATE"}
    if plan.get("incremental_only"):
        result.update(
            incremental_only=True,
            full_history_price_export=False,
            predecessor_manifest_sha256=plan["predecessor"]["dataset_manifest_sha256"],
            business_validation_scope="month_delta",
            delta_start=plan["target_cutoff"][:8] + "01",
            delta_end=plan["target_cutoff"],
        )
    if full_deferred_history(plan):
        result.update(full_history_price_export=True, business_validation_scope="full")
    if plan.get("deferred_margin_cutoff"):
        inputs = repair_payload(plan)
        if plan.get("monthly_repair_inputs") != inputs:
            raise ValueError("deferred financing binding differs")
        authority = deferred_margin_authority(inputs, target_cutoff=date.fromisoformat(plan["target_cutoff"]))
        result.update(
            deferred_margin_cutoff=plan["deferred_margin_cutoff"],
            margin_detail_effective_cutoff=plan["deferred_margin_cutoff"],
            deferred_trade_date=plan["target_cutoff"],
            deferred_source_dates=inputs["deferred_source_dates"],
            deferred_margin_authority_sha256=authority,
        )
    return result


def reject_arrived_margin(plan, effective):
    if plan.get("deferred_margin_cutoff") and effective["deferred_trade_date"] is None:
        from .monthly_unified import MonthlyReleaseSourceBlocked

        raise MonthlyReleaseSourceBlocked(
            "margin_detail has arrived or is partial. Submit a strict request without deferral."
        )


def verify_revisions(days, previous, current):
    """Compare immutable historical numerator revisions, never the new tail denominator."""
    from .monthly_unified import MonthlyReleaseSourceBlocked

    def blocked(status):
        raise MonthlyReleaseSourceBlocked(
            f"adj_factor history revision status {status}. Require complete pins or a targeted restatement plan",
            context={"adj_history_revision_status": status},
        )

    def index(rows, field):
        revisions = {}
        for pin in rows or ():
            if pin["dataset"] != "adj_factor":
                continue
            day = pin[field]
            revision = pin.get("data_revision")
            if day in revisions or type(revision) is not int or revision < 0:
                blocked("UNKNOWN")
            revisions[day] = revision
        return revisions

    inherited = index(previous, "fact_date")
    observed = index(current, "trade_date")
    if not days or len(days) != len(set(days)) or set(days) != set(inherited) or set(days) != set(observed):
        blocked("UNKNOWN")
    if inherited != observed:
        changed = sorted(day for day in inherited if observed[day] != inherited[day])
        raise MonthlyReleaseSourceBlocked(
            "ADJ_HISTORY_RESTATEMENT requires a targeted plan for daily, minute, factors and derived assets",
            context={
                "adj_history_revision_status": "ADJ_HISTORY_RESTATEMENT",
                "affected_sessions": changed,
                "automatic_full_export": False,
            },
        )
    return {"status": "UNCHANGED", "session_count": len(days), "revision_sha256": _digest(inherited)}


def capture_history(connection, prefix, start):
    from backend.services.data_integrity.inputs import partition_pins
    from backend.services.data_integrity.release import PIN_PATH, pin_payload
    from .monthly_legacy_prefix import _plain_chain
    from .monthly_unified import MonthlyReleaseSourceBlocked

    def pinned(relative, expected):
        path = prefix.root / relative
        _plain_chain(path)
        raw = path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != expected:
            raise ValueError("predecessor pin differs")
        return raw

    try:
        calendar = pinned("daily_bin/qlib/calendars/day.txt", prefix.manifest["qlib_calendar_sha256"])
        days = calendar.decode("utf-8").splitlines()
        if (
            not days
            or days != sorted(set(days))
            or days[0] != start.isoformat()
            or days[-1] != prefix.cutoff.isoformat()
        ):
            raise ValueError("incomplete inherited calendar")
        pins = [item for item in prefix.manifest["components"].values() if item.get("path") == PIN_PATH]
        if len(pins) != 1:
            raise ValueError("missing or ambiguous revision authority")
        payload = json.loads(pinned(PIN_PATH, pins[0]["sha256"]))
        previous = payload["partition_refs"]
        if pin_payload(previous, source_bundle_sha256=payload["source_bundle_sha256"]) != payload:
            raise ValueError("invalid revision receipt")
        from backend.services.trading_calendar_status import TradingCalendarStatusService

        sessions = TradingCalendarStatusService.list_trading_days_from_conn(connection, start, prefix.cutoff)
        if days != [day.isoformat() for day in sessions]:
            raise ValueError("official history differs from predecessor calendar")
        current = partition_pins(connection, start, prefix.cutoff, datasets=["adj_factor"])
        proof = verify_revisions(days, previous, current)
        return {
            **proof,
            "predecessor_manifest_sha256": prefix.manifest_sha256,
            "predecessor_cutoff": prefix.cutoff.isoformat(),
            "start": start.isoformat(),
        }
    except MonthlyReleaseSourceBlocked:
        raise
    except (ValueError, TypeError, KeyError, OSError, AttributeError, RuntimeError) as exc:
        raise MonthlyReleaseSourceBlocked(
            "adj_factor history revision status UNKNOWN. Require complete predecessor evidence",
            context={"adj_history_revision_status": "UNKNOWN"},
        ) from exc


def require_delta(plan, inputs, proof, prefix):
    target = date.fromisoformat(plan["target_cutoff"])
    month = target.replace(day=1)
    if not isinstance(inputs, Mapping):
        raise ValueError("incremental_only requires native month_delta inputs")
    if (
        not isinstance(proof, dict)
        or proof.get("status") != "UNCHANGED"
        or proof.get("predecessor_manifest_sha256") != prefix.manifest_sha256
        or proof.get("predecessor_cutoff") != prefix.cutoff.isoformat()
        or not re.fullmatch("[0-9a-f]{64}", str(proof.get("revision_sha256")))
        or type(proof.get("session_count")) is not int
        or proof["session_count"] <= 0
    ):
        raise ValueError("adj_factor history revision status UNKNOWN")
    if (
        inputs.get("baseline") is not None
        or inputs.get("business_validation_scope")
        != {"start": month.isoformat(), "end": target.isoformat(), "mode": "month_delta"}
        or not isinstance(inputs.get("monthly_legacy_predecessor"), dict)
        or inputs.get("monthly_legacy_predecessor", {}).get("predecessor") != plan["predecessor"]
        or inputs.get("monthly_legacy_predecessor", {}).get("predecessor_manifest_ref")
        != plan["predecessor_manifest_ref"]
        or plan["predecessor"]["dataset_manifest_sha256"] != prefix.manifest_sha256
        or plan["predecessor"]["cutoff"] != prefix.cutoff.isoformat()
        or not (month - date.resolution).replace(day=1) <= prefix.cutoff < month
    ):
        raise ValueError("incremental_only requires immutable month_delta, full history export forbidden")


def require_native_operations(operations):
    """Reject even one fallback before opening a writer or reusing its output."""
    if (
        len(operations) != 2
        or {item.get("dataset") for item in operations} != {"daily_bin", "minute_bin"}
        or any(item.get("mode") != "inherited_month" for item in operations)
    ):
        raise ValueError("incremental_only forbids full history price export")


def delta_actions(actions, changes):
    """Only revisions of the denominator can use the inherited QFQ scaling writer."""
    result = dict(actions)
    if not isinstance(changes, (list, tuple)) or any(not isinstance(row, Mapping) or "kind" not in row for row in changes):
        raise ValueError("incremental_only change classification is incomplete")
    if any(item["kind"] == "ADJ_HISTORY_RESTATEMENT" for item in changes):
        raise ValueError("ADJ_HISTORY_RESTATEMENT requires a targeted restatement plan")
    if any(item["kind"] == "ADJ_DENOMINATOR_CHANGE" for item in changes):
        if any(item["kind"] == "ADJ_DENOMINATOR_CHANGE" and item.get("dataset") != "adj_factor" for item in changes):
            raise ValueError("unexpected adjustment denominator dataset")
        if any(item["kind"] not in {"TAIL_APPEND", "ADJ_DENOMINATOR_CHANGE"} for item in changes):
            raise ValueError("mixed historical corrections need a separate plan")
        for key in ("day", "minute", "factor"):
            if result.get(key) == "SELECTIVE_REBUILD":
                result[key] = "INCREMENTAL"
    return result


AUDITED_NOVEMBER_MANIFEST = "f003224d7c3c69d9f054f04788968740c498ee001d92313ddb1b177b83e7e295"


def ensure_prefix(request, predecessor):
    """Bind the audited December cutover before creating any operation files."""
    if request.incremental_only:
        verify_prefix_date(request.target_cutoff, predecessor)


def verify_prefix_date(cutoff, predecessor):
    from .monthly_unified import MonthlyReleaseConflict

    month = cutoff.replace(day=1)
    if not (month - date.resolution).replace(day=1) <= predecessor.cutoff < month:
        raise MonthlyReleaseConflict("incremental_only requires the immediately preceding month")
    if cutoff == date(2026, 12, 31) and (
        predecessor.cutoff != date(2026, 11, 30) or predecessor.dataset_manifest_sha256 != AUDITED_NOVEMBER_MANIFEST
    ):
        raise MonthlyReleaseConflict("December incremental requires the audited 20261130 predecessor")


def ensure_snapshot_session(connection, plan, target):
    """A cached submission calendar cannot override the authoritative SOURCE snapshot."""
    from backend.services.trading_calendar_status import TradingCalendarStatusService
    from .monthly_unified import MonthlyReleaseSourceBlocked

    sessions = TradingCalendarStatusService.list_trading_days_from_conn(connection, target.replace(day=1), target)
    if len(sessions) < 2 or sessions[-1] != target or sessions[-2].isoformat() != plan["deferred_margin_cutoff"]:
        raise MonthlyReleaseSourceBlocked("deferred margin deadline differs from the SOURCE calendar")


def close_local(plan, receipts):
    """Close the candidate against its sealed BUILD identity, including on checkpoint replay."""
    from .monthly_unified import MonthlyReleaseConflict, _require_plain_existing_chain

    path = Path(plan["candidate_root"]) / "qe_dataset_manifest.json"
    _require_plain_existing_chain(path, label="candidate manifest")
    manifest = json.loads(path.read_bytes())
    identity = manifest.pop("dataset_manifest_sha256")
    policy = policy_fields(plan)
    local = receipts["LOCAL_VALIDATE"]
    if (
        identity != _digest(manifest)
        or manifest["cutoff_trade_date"] != plan["target_cutoff"]
        or manifest["release_id"] != plan["release_id"]
        or receipts["BUILD"]["scope"]["dataset_manifest_sha256"] != identity
        or receipts["DERIVE"]["scope"]["source_dataset_manifest_sha256"] != identity
        or local["scope"]["dataset_manifest_sha256"] != identity
        or any(manifest.get(k) != v or local["scope"].get(k) != v for k, v in policy.items())
    ):
        raise MonthlyReleaseConflict("local candidate identity or publication restrictions differ")
    return {
        **policy,
        "dataset_manifest_sha256": identity,
        "local_receipt_sha256": local["canonical_sha256"],
        "deployment_count": 0,
        "activation_count": 0,
        "candidate_deployed": False,
        "active_profile_write": False,
    }
