"""Manual-sim archive bridge, authoritative claim enforcement, and scenario-bound offline runner (C08 / D-05)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

from backend.services.qe_archive.models import RunSourceRecord, sha256_json
from backend.services.qe_archive.semantic_identity import (
    IDENTITY_PARAM,
    MANUAL_SIM_IDENTITY_SCHEMA,
    parse_identity,
)
from backend.services.qe_archive.verified_readback import HUB_ARCHIVE_SCHEMA, export_hub_readback
from backend.services.trading_core.corporate_actions import DistributionTerms
from backend.services.trading_core.models import OrderSide

from .checkpoint_store import CheckpointStore, ClaimAuthorityError, ManualSimClaimAuthority
from .contracts import (
    CompiledManualPlan,
    MANUAL_SIM_SOURCE_SYSTEM,
    MANUAL_SIM_SOURCE_TYPE,
    canonical_json,
    sha256_canonical,
)
from .data_pit_adapter import ObservedMinuteBar, QuoteCustodyCatalog
from .early_board_fsm import EarlyBoardIntentTracker, EarlyBoardState, LateFillReport
from .ledger_accounting import ManualAccountLedger, SameDayCorpActionEvidence
from .operator_scheduler import (
    OperatorActionRecord,
    OperatorActionType,
    OperatorEvent,
    SingleOperatorScheduler,
)
from .shared_capacity_matcher import (
    AccountMinuteCapacityPool,
    MatcherOrder,
    SharedMinuteCapacityMatcher,
    generate_twap_pure_slices,
    stamp_order_exemption_proof,
)


WarehouseArchiveState = Literal[
    "ARCHIVED_VERIFIED",
    "COMPUTED_PENDING_ARCHIVE",
    "FAILED_ARCHIVED",
    "SKIPPED_ARCHIVED",
]
HubAcceptanceState = Literal["ACCEPTED", "REJECTED", "PENDING"]
EconomicValidityState = Literal["VALID", "PARTIAL_UNKNOWN", "INVALID"]


class ManualSimClaimRequiredError(ValueError):
    """Raised when AIstock simulation is launched without a valid authoritative Hub manual_sim_claim_id."""

    def __init__(self, message: str = "valid manual_sim_claim_id from Hub is required", *, reason_code: str = "MANUAL_SIM_CLAIM_ID_REQUIRED") -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


class ManualSimInFlightConflictError(RuntimeError):
    """Raised when a second worker attempts to start an already-accepted in-flight claim."""

    def __init__(self, message: str, *, reason_code: str = "CLAIM_ALREADY_ACCEPTED_IN_FLIGHT") -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


def execution_attempt_id(claim_id: str, identity_sha: str) -> str:
    return "msim_run_" + sha256_json({"claim": claim_id, "id": identity_sha})[:20]


def archive_run_id(claim: str, slot: str) -> str:
    key = {
        "source_system": MANUAL_SIM_SOURCE_SYSTEM,
        "source_id": claim,
        "source_sub_id": slot,
        "run_type": "single_experiment",
    }
    return "qear_run_" + sha256_json(key)[:24]


def validate_manual_sim_claim_id(claim_id: Any) -> str:
    if not isinstance(claim_id, str) or not claim_id.strip():
        raise ManualSimClaimRequiredError("missing or blank manual_sim_claim_id")
    cleaned = claim_id.strip()
    if len(cleaned) < 6 or len(cleaned) > 128:
        raise ManualSimClaimRequiredError("manual_sim_claim_id length must be between 6 and 128 chars")
    return cleaned


@dataclass(frozen=True)
class ThreeDimensionalRunStatus:
    warehouse_archive_state: WarehouseArchiveState
    hub_acceptance_state: HubAcceptanceState
    economic_validity_state: EconomicValidityState


@dataclass(frozen=True)
class SimulationAccountBundle:
    manual_sim_claim_id: str
    account_slot: str
    scenario_id: str
    manual_semantic_identity_sha256: str
    config_sha256: str
    external_run_id: str
    status: Literal["completed", "failed", "skipped"]
    metrics: dict[str, Any]
    daily_navs: list[dict[str, Any]]
    three_state: ThreeDimensionalRunStatus
    bundle_sha256: str
    non_success_reason: str | None = None
    auth_group_id: str = ""


def _compute_bundle_sha256(
    *,
    claim_id: str,
    account_slot: str,
    auth_group_id: str,
    identity_sha256: str,
    config_sha256: str,
    status: str,
    economic_validity_state: str,
    metrics: Mapping[str, Any],
    daily_navs: Sequence[Mapping[str, Any]],
    non_success_reason: str | None = None,
) -> str:
    return sha256_canonical(
        {
            "claim_id": claim_id,
            "account_slot": account_slot,
            "auth_group_id": auth_group_id,
            "identity": identity_sha256,
            "config_sha256": config_sha256,
            "status": status,
            "economic_validity_state": economic_validity_state,
            "metrics": dict(metrics),
            "daily_navs": list(daily_navs),
            "non_success_reason": non_success_reason,
        }
    )


def _bundle_to_dict(bundle: SimulationAccountBundle) -> dict[str, Any]:
    return {
        "manual_sim_claim_id": bundle.manual_sim_claim_id,
        "account_slot": bundle.account_slot,
        "auth_group_id": bundle.auth_group_id,
        "scenario_id": bundle.scenario_id,
        "manual_semantic_identity_sha256": bundle.manual_semantic_identity_sha256,
        "config_sha256": bundle.config_sha256,
        "external_run_id": bundle.external_run_id,
        "execution_attempt_id": execution_attempt_id(bundle.manual_sim_claim_id, bundle.manual_semantic_identity_sha256),
        "status": bundle.status,
        "metrics": dict(bundle.metrics),
        "daily_navs": list(bundle.daily_navs),
        "three_state": {
            "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
            "hub_acceptance_state": bundle.three_state.hub_acceptance_state,
            "economic_validity_state": bundle.three_state.economic_validity_state,
        },
        "bundle_sha256": bundle.bundle_sha256,
        "non_success_reason": bundle.non_success_reason,
    }


def _bundle_from_dict(data: Mapping[str, Any]) -> SimulationAccountBundle:
    ts = data["three_state"]
    return SimulationAccountBundle(
        manual_sim_claim_id=str(data["manual_sim_claim_id"]),
        account_slot=str(data["account_slot"]),
        auth_group_id=str(data.get("auth_group_id") or ""),
        scenario_id=str(data["scenario_id"]),
        manual_semantic_identity_sha256=str(data["manual_semantic_identity_sha256"]),
        config_sha256=str(data["config_sha256"]),
        external_run_id=str(data["external_run_id"]),
        status=data["status"],
        metrics=dict(data["metrics"]),
        daily_navs=list(data["daily_navs"]),
        three_state=ThreeDimensionalRunStatus(
            warehouse_archive_state=ts["warehouse_archive_state"],
            hub_acceptance_state=ts["hub_acceptance_state"],
            economic_validity_state=ts["economic_validity_state"],
        ),
        bundle_sha256=str(data["bundle_sha256"]),
        non_success_reason=data.get("non_success_reason"),
    )


def _lookup_to_proof_state(
    lookup: Mapping[str, Any],
    *,
    expected_identity_sha256: str,
    channel: str,
) -> Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"]:
    if not isinstance(lookup, Mapping):
        raise ValueError(f"LOOKUP_DERIVED_PROOFS_REQUIRED: missing {channel} lookup response")
    if lookup.get("identity_sha256") != expected_identity_sha256:
        raise ValueError(f"LOOKUP_PROOF_IDENTITY_MISMATCH: {channel} lookup identity mismatch")
    raw_state = str(lookup.get("state") or "")
    mapping: dict[str, Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"]] = {
        "NO_MATCH": "DISTINCT",
        "NEAR_MATCH": "NEAR_MATCH",
        "EXACT_REUSE": "EXACT_REUSE",
    }
    if raw_state not in mapping:
        raise ValueError(f"LOOKUP_PROOF_STATE_NOT_ARCHIVABLE: {channel} state={raw_state!r}")
    return mapping[raw_state]


def _verify_bundle_payload_binding(
    bundle_data: Mapping[str, Any],
    archive_payload: Mapping[str, Any],
) -> None:
    """Strictly verify full owner, plan, config, daily history, validity, and channel proof binding."""
    claim_id = validate_manual_sim_claim_id(bundle_data.get("manual_sim_claim_id"))
    account_slot = str(bundle_data.get("account_slot") or "").strip()
    auth_group_id = str(bundle_data.get("auth_group_id") or "").strip()
    identity_sha = str(bundle_data.get("manual_semantic_identity_sha256") or "")
    config_sha = str(bundle_data.get("config_sha256") or "")
    status = str(bundle_data.get("status") or "")
    ts = bundle_data.get("three_state") or {}
    econ_validity = str(ts.get("economic_validity_state") or "")

    if not account_slot:
        raise ValueError("ARCHIVE_PAYLOAD_SLOT_MISMATCH: blank bundle account_slot")
    if not auth_group_id:
        raise ValueError("ARCHIVE_PAYLOAD_AUTH_GROUP_MISMATCH: blank bundle auth_group_id")
    if status not in {"completed", "failed", "skipped"}:
        raise ValueError(f"ARCHIVE_PAYLOAD_STATUS_INVALID: {status!r}")
    if econ_validity not in {"VALID", "PARTIAL_UNKNOWN", "INVALID"}:
        raise ValueError(f"ARCHIVE_PAYLOAD_VALIDITY_INVALID: {econ_validity!r}")

    expected_bundle_sha = _compute_bundle_sha256(
        claim_id=claim_id,
        account_slot=account_slot,
        auth_group_id=auth_group_id,
        identity_sha256=identity_sha,
        config_sha256=config_sha,
        status=status,
        economic_validity_state=econ_validity,
        metrics=bundle_data["metrics"],
        daily_navs=bundle_data["daily_navs"],
        non_success_reason=bundle_data.get("non_success_reason"),
    )
    if bundle_data.get("bundle_sha256") != expected_bundle_sha:
        raise ValueError("SEALED_BUNDLE_TAMPERED: bundle_sha256 mismatch")

    if archive_payload.get("manual_sim_claim_id") != claim_id:
        raise ValueError("ARCHIVE_PAYLOAD_CLAIM_MISMATCH: manual_sim_claim_id mismatch")
    if archive_payload.get("source_sub_id") != account_slot:
        raise ValueError("ARCHIVE_PAYLOAD_SLOT_MISMATCH: source_sub_id mismatch")
    if archive_payload.get("auth_group_id") != auth_group_id:
        raise ValueError("ARCHIVE_PAYLOAD_AUTH_GROUP_MISMATCH: top-level auth_group_id mismatch")
    if archive_payload.get("status") != status:
        raise ValueError("ARCHIVE_PAYLOAD_STATUS_MISMATCH: status mismatch")
    if archive_payload.get("economic_validity_state") != econ_validity:
        raise ValueError("ARCHIVE_PAYLOAD_VALIDITY_MISMATCH: top-level economic_validity_state mismatch")
    if archive_payload.get("metrics") != bundle_data["metrics"]:
        raise ValueError("ARCHIVE_PAYLOAD_METRICS_MISMATCH: metrics mismatch")
    enhanced = archive_payload.get("enhanced_metrics") or {}
    if enhanced.get("daily_navs") != bundle_data["daily_navs"]:
        raise ValueError("ARCHIVE_PAYLOAD_DAILY_HISTORY_MISMATCH: daily_navs mismatch")

    runtime_flags = archive_payload.get("runtime_flags")
    if not isinstance(runtime_flags, Mapping):
        raise ValueError("ARCHIVE_PAYLOAD_IDENTITY_MISMATCH: missing runtime_flags")
    if runtime_flags.get("manual_sim_claim_id") != claim_id:
        raise ValueError("ARCHIVE_PAYLOAD_CLAIM_MISMATCH: runtime_flags claim_id mismatch")
    if runtime_flags.get("auth_group_id") != auth_group_id:
        raise ValueError("ARCHIVE_PAYLOAD_AUTH_GROUP_MISMATCH: runtime_flags auth_group_id mismatch")
    if runtime_flags.get("config_sha256") != config_sha:
        raise ValueError("ARCHIVE_PAYLOAD_CONFIG_MISMATCH: runtime_flags config_sha256 mismatch")
    if runtime_flags.get("economic_validity_state") != econ_validity:
        raise ValueError("ARCHIVE_PAYLOAD_VALIDITY_MISMATCH: runtime_flags economic_validity_state mismatch")

    raw_identity = runtime_flags.get(IDENTITY_PARAM)
    if not isinstance(raw_identity, Mapping):
        raise ValueError("ARCHIVE_PAYLOAD_IDENTITY_MISMATCH: missing semantic identity")
    parsed_id = parse_identity(raw_identity)
    if (
        parsed_id.missing
        or parsed_id.experiment_sha256 != identity_sha
        or sha256_canonical(raw_identity) != identity_sha
    ):
        raise ValueError("ARCHIVE_PAYLOAD_IDENTITY_MISMATCH: semantic identity digest mismatch")

    canonical_cfg = archive_payload.get("canonical_config")
    if not isinstance(canonical_cfg, Mapping):
        raise ValueError("ARCHIVE_PAYLOAD_CONFIG_MISMATCH: missing canonical_config")
    if (
        canonical_cfg.get("base_rule_contract_sha256") != raw_identity.get("base_rule_contract_sha256")
        or canonical_cfg.get("compiled_scenario_canonical_json")
        != raw_identity.get("compiled_scenario_canonical_json")
        or canonical_cfg.get("manual_sim_claim_id") != claim_id
    ):
        raise ValueError("ARCHIVE_PAYLOAD_CONFIG_MISMATCH: canonical_config does not match identity/claim")
    expected_cfg_sha = sha256_canonical(
        {
            "base_rule_contract_sha256": raw_identity.get("base_rule_contract_sha256"),
            "compiled_scenario_canonical_json": raw_identity.get("compiled_scenario_canonical_json"),
        }
    )
    if expected_cfg_sha != config_sha:
        raise ValueError("ARCHIVE_PAYLOAD_CONFIG_MISMATCH: config_sha256 does not match plan identity")

    hub_evidence = archive_payload.get("hub_archive_evidence")
    if not isinstance(hub_evidence, Mapping):
        raise ValueError("ARCHIVE_PAYLOAD_EVIDENCE_MISSING")
    result_obj = hub_evidence.get("result")
    dup_obj = hub_evidence.get("duplicate_check")
    w_obj = hub_evidence.get("warehouse")
    i_obj = hub_evidence.get("in_flight")
    if not all(isinstance(x, Mapping) for x in (result_obj, dup_obj, w_obj, i_obj)):
        raise ValueError("ARCHIVE_PAYLOAD_EVIDENCE_MISSING")

    expected_result_state = {"completed": "SUCCEEDED", "failed": "FAILED", "skipped": "SKIPPED"}[status]
    if result_obj.get("state") != expected_result_state:
        raise ValueError("ARCHIVE_PAYLOAD_RESULT_STATE_MISMATCH")
    if result_obj.get("metrics") != bundle_data["metrics"]:
        raise ValueError("SEALED_BUNDLE_TAMPERED: hub_archive_evidence metrics mismatch")
    if result_obj.get("economic_validity_state") != econ_validity:
        raise ValueError("ARCHIVE_PAYLOAD_VALIDITY_MISMATCH: result economic_validity_state mismatch")
    res_src = result_obj.get("source") or {}
    if res_src.get("source_sub_id") != account_slot:
        raise ValueError("ARCHIVE_PAYLOAD_SLOT_MISMATCH: result source_sub_id mismatch")

    if (
        dup_obj.get("identity_sha256") != identity_sha
        or w_obj.get("identity_sha256") != identity_sha
        or i_obj.get("identity_sha256") != identity_sha
    ):
        raise ValueError("ARCHIVE_PAYLOAD_IDENTITY_MISMATCH: duplicate proof identity mismatch")

    dup_state = dup_obj.get("state")
    w_state = w_obj.get("state")
    i_state = i_obj.get("state")
    if dup_state == "DISTINCT" and not (w_state == "DISTINCT" and i_state == "DISTINCT"):
        raise ValueError("DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED")
    if dup_state == "EXACT_REUSE" and (w_state != "EXACT_REUSE" or hub_evidence.get("reuse_ref") is None):
        raise ValueError("EXACT_REUSE_REQUIRES_REUSE_REF")
    if dup_state == "NEAR_MATCH" and "NEAR_MATCH" not in {w_state, i_state}:
        raise ValueError("LOOKUP_PROOF_STATE_MISMATCH: NEAR_MATCH requires at least one NEAR_MATCH channel")
    if dup_state != "EXACT_REUSE":
        if archive_payload.get("source_id") != claim_id or res_src.get("source_id") != claim_id:
            raise ValueError("ARCHIVE_PAYLOAD_CLAIM_MISMATCH: source_id mismatch")


class ManualSimArchiveBridge:
    """Bridges sealed manual_offline_sim bundles with PR #7667 qe_archive & Hub readback."""

    @staticmethod
    def map_dedup_to_hub_state(
        *,
        warehouse_response: Mapping[str, Any],
        in_flight_response: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Explicit AIstock dedup/check -> Hub ExperimentDuplicateCheck state transition (v1.3 Section 4.9)."""
        w_state = str(warehouse_response.get("state") or "")
        i_state = str(in_flight_response.get("state") or "")
        if "IDENTITY_INCOMPLETE" in {w_state, i_state}:
            missing = sorted(
                set(warehouse_response.get("missing_identity") or [])
                | set(in_flight_response.get("missing_identity") or [])
            )
            return {"hub_state": "INCOMPLETE_IDENTITY", "allow_launch": False, "missing_identity": missing}
        if i_state == "IN_FLIGHT_FOLLOW":
            return {
                "hub_state": "IN_FLIGHT_FOLLOW",
                "allow_launch": False,
                "reference": in_flight_response.get("reference"),
            }
        if w_state == "EXACT_REUSE":
            return {
                "hub_state": "EXACT_REUSE",
                "allow_launch": False,
                "reference": warehouse_response.get("reference"),
            }
        if "NEAR_MATCH" in {w_state, i_state}:
            diffs = list(warehouse_response.get("differences") or in_flight_response.get("differences") or [])
            return {"hub_state": "NEAR_MATCH", "allow_launch": True, "differences": diffs}
        if w_state == "NO_MATCH" and i_state == "NO_MATCH":
            return {"hub_state": "DISTINCT", "allow_launch": True}
        return {
            "hub_state": "INCOMPLETE_IDENTITY",
            "allow_launch": False,
            "missing_identity": ["dual_channel_proof_incomplete"],
        }

    @staticmethod
    def build_qe_archive_payload(
        *,
        plan: CompiledManualPlan,
        bundle: SimulationAccountBundle,
        node_id: str,
        stage: str,
        node_revision: int,
        attempt_id: str,
        job_id: str,
        task_id: str,
        warehouse_lookup: Mapping[str, Any] | None = None,
        in_flight_lookup: Mapping[str, Any] | None = None,
        auth_group_id: str | None = None,
        duplicate_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] | None = None,
        warehouse_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] | None = None,
        in_flight_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] | None = None,
        differences: Sequence[str] = (),
        reuse_ref: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build a factorless manual_offline_sim archive payload strictly bound to plan, bundle & lookups."""
        claim_id = validate_manual_sim_claim_id(bundle.manual_sim_claim_id)
        plan_slot = (plan.scenario.account_slot or "").strip()
        if not plan_slot or plan_slot != bundle.account_slot:
            raise ValueError("ARCHIVE_PAYLOAD_SLOT_MISMATCH: plan slot does not match bundle")
        if plan.scenario.scenario_id != bundle.scenario_id:
            raise ValueError("ARCHIVE_PAYLOAD_SCENARIO_MISMATCH: plan scenario_id does not match bundle")
        if plan.manual_semantic_identity_sha256 != bundle.manual_semantic_identity_sha256:
            raise ValueError("ARCHIVE_PAYLOAD_IDENTITY_MISMATCH: plan economic identity does not match bundle")
        if plan.config_sha256 != bundle.config_sha256:
            raise ValueError("ARCHIVE_PAYLOAD_CONFIG_MISMATCH: plan config_sha256 does not match bundle")
        if not bundle.auth_group_id.strip():
            raise ValueError("ARCHIVE_PAYLOAD_AUTH_GROUP_MISMATCH: bundle missing auth_group_id")
        if auth_group_id is not None and auth_group_id.strip() != bundle.auth_group_id:
            raise ValueError("ARCHIVE_PAYLOAD_AUTH_GROUP_MISMATCH: auth_group_id mismatch")

        expected_bundle_sha = _compute_bundle_sha256(
            claim_id=claim_id,
            account_slot=bundle.account_slot,
            auth_group_id=bundle.auth_group_id,
            identity_sha256=bundle.manual_semantic_identity_sha256,
            config_sha256=bundle.config_sha256,
            status=bundle.status,
            economic_validity_state=bundle.three_state.economic_validity_state,
            metrics=bundle.metrics,
            daily_navs=bundle.daily_navs,
            non_success_reason=bundle.non_success_reason,
        )
        if bundle.bundle_sha256 != expected_bundle_sha:
            raise ValueError("SEALED_BUNDLE_TAMPERED: bundle_sha256 mismatch")

        identity_dict = plan.semantic_identity.model_dump(mode="python")
        identity_sha = plan.manual_semantic_identity_sha256

        if warehouse_lookup is None or in_flight_lookup is None:
            raise ValueError("LOOKUP_DERIVED_PROOFS_REQUIRED: warehouse_lookup and in_flight_lookup are required")
        derived_w_state = _lookup_to_proof_state(
            warehouse_lookup, expected_identity_sha256=identity_sha, channel="WAREHOUSE"
        )
        derived_i_state = _lookup_to_proof_state(
            in_flight_lookup, expected_identity_sha256=identity_sha, channel="IN_FLIGHT"
        )
        mapped = ManualSimArchiveBridge.map_dedup_to_hub_state(
            warehouse_response=warehouse_lookup,
            in_flight_response=in_flight_lookup,
        )
        derived_dup_state = mapped["hub_state"]
        if derived_dup_state not in {"DISTINCT", "EXACT_REUSE", "NEAR_MATCH"}:
            raise ValueError(f"LOOKUP_PROOF_STATE_NOT_ARCHIVABLE: hub_state={derived_dup_state!r}")

        if warehouse_proof_state is not None and warehouse_proof_state != derived_w_state:
            raise ValueError("LOOKUP_PROOF_STATE_MISMATCH: warehouse_proof_state conflicts with warehouse_lookup")
        if in_flight_proof_state is not None and in_flight_proof_state != derived_i_state:
            raise ValueError("LOOKUP_PROOF_STATE_MISMATCH: in_flight_proof_state conflicts with in_flight_lookup")
        if duplicate_state is not None and duplicate_state != derived_dup_state:
            if duplicate_state == "DISTINCT" and not (
                derived_w_state == "DISTINCT" and derived_i_state == "DISTINCT"
            ):
                raise ValueError("DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED")
            raise ValueError("LOOKUP_PROOF_STATE_MISMATCH: duplicate_state conflicts with lookup responses")

        resolved_dup_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] = derived_dup_state
        resolved_w_state = derived_w_state
        resolved_i_state = derived_i_state
        if resolved_dup_state == "DISTINCT" and not (
            resolved_w_state == "DISTINCT" and resolved_i_state == "DISTINCT"
        ):
            raise ValueError("DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED")
        if resolved_dup_state == "EXACT_REUSE" and reuse_ref is None:
            raise ValueError("EXACT_REUSE_REQUIRES_REUSE_REF")

        derived_diffs = list(differences) if differences else list(mapped.get("differences") or [])

        result_state = {"completed": "SUCCEEDED", "failed": "FAILED", "skipped": "SKIPPED"}[bundle.status]
        source_dict = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "job_id": job_id,
            "external_job_id": claim_id,
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "source_type": MANUAL_SIM_SOURCE_TYPE,
            "source_id": claim_id,
            "source_sub_id": bundle.account_slot,
        }
        result_obj: dict[str, Any] = {
            "type": "EXPERIMENT_RESULT",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "node_id": node_id,
            "stage": stage,
            "node_revision": node_revision,
            "source": source_dict,
            "state": result_state,
            "metrics": dict(bundle.metrics),
            "economic_validity_state": bundle.three_state.economic_validity_state,
        }
        if result_state != "SUCCEEDED":
            result_obj["reason"] = bundle.non_success_reason or "MANUAL_SIM_NON_SUCCESS"

        warehouse_proof = {
            "type": "EXPERIMENT_DUPLICATE_CHECK",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "channel": "WAREHOUSE",
            "state": resolved_w_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        in_flight_proof = {
            "type": "EXPERIMENT_DUPLICATE_CHECK",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "channel": "IN_FLIGHT",
            "state": resolved_i_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        dup_check = {
            "state": resolved_dup_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "missing_identity": [],
            "differences": derived_diffs,
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        hub_evidence: dict[str, Any] = {
            "result": result_obj,
            "duplicate_check": dup_check,
            "warehouse": warehouse_proof,
            "in_flight": in_flight_proof,
        }
        if reuse_ref is not None:
            hub_evidence["reuse_ref"] = dict(reuse_ref)

        payload = {
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "source_id": claim_id,
            "source_sub_id": bundle.account_slot,
            "external_job_id": claim_id,
            "manual_sim_claim_id": claim_id,
            "auth_group_id": bundle.auth_group_id,
            "economic_validity_state": bundle.three_state.economic_validity_state,
            "logical_experiment_id": f"manual_sim:{identity_sha[:24]}",
            "task_id": task_id,
            "node_id": node_id,
            "status": bundle.status,
            "factor_list": [],
            "canonical_config": {
                "base_rule_contract_sha256": plan.base_contract.base_rule_contract_sha256,
                "compiled_scenario_canonical_json": plan.compiled_scenario_canonical_json,
                "manual_sim_claim_id": claim_id,
                "backtest_start": plan.base_contract.date_start.isoformat(),
                "backtest_end": plan.base_contract.date_end.isoformat(),
            },
            "data_split": {
                "backtest_start": plan.base_contract.date_start.isoformat(),
                "backtest_end": plan.base_contract.date_end.isoformat(),
            },
            "runtime_flags": {
                IDENTITY_PARAM: identity_dict,
                "manual_sim_claim_id": claim_id,
                "auth_group_id": bundle.auth_group_id,
                "config_sha256": plan.config_sha256,
                "economic_validity_state": bundle.three_state.economic_validity_state,
            },
            "metrics": dict(bundle.metrics),
            "enhanced_metrics": {"daily_navs": list(bundle.daily_navs)},
            "hub_archive_evidence": hub_evidence,
        }
        payload.update(
            source_type=MANUAL_SIM_SOURCE_TYPE,
            non_success_reason=bundle.non_success_reason,
            factor_count=0,
            bundle_sha256=bundle.bundle_sha256,
            experiment_sha256=identity_sha,
            execution_attempt_id=execution_attempt_id(claim_id, identity_sha),
        )
        _verify_bundle_payload_binding(_bundle_to_dict(bundle), payload)
        return payload

    @staticmethod
    def save_bundle(bundle_path: Path, bundle: SimulationAccountBundle, archive_payload: Mapping[str, Any]) -> Path:
        """Persist cryptographically sealed bundle + bound archive payload atomically (zero writes on mismatch)."""
        bundle_dict = _bundle_to_dict(bundle)
        payload_dict = dict(archive_payload)
        _verify_bundle_payload_binding(bundle_dict, payload_dict)

        bundle_path = Path(bundle_path)
        bundle_path.parent.mkdir(parents=True, exist_ok=True)
        payload_sha = sha256_canonical(payload_dict)
        envelope_body = {
            "bundle": bundle_dict,
            "archive_payload": payload_dict,
            "archive_payload_sha256": payload_sha,
        }
        record = {
            **envelope_body,
            "envelope_sha256": sha256_canonical(envelope_body),
        }
        tmp = bundle_path.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(record), encoding="utf-8")
        os.replace(tmp, bundle_path)
        return bundle_path

    @staticmethod
    def verify_sealed_bundle_file(bundle_path: Path) -> dict[str, Any]:
        """Verify cryptographic envelope, bundle digest, and full archive payload binding BEFORE any write."""
        saved = json.loads(Path(bundle_path).read_text(encoding="utf-8"))
        ManualSimArchiveBridge.verify_sealed_bundle(saved)
        return saved

    @staticmethod
    def verify_sealed_bundle(saved: dict[str, Any]) -> None:
        """Apply the same integrity checks to in-memory writer inputs."""
        stored_env_sha = saved.get("envelope_sha256")
        body = {
            "bundle": saved.get("bundle"),
            "archive_payload": saved.get("archive_payload"),
            "archive_payload_sha256": saved.get("archive_payload_sha256"),
        }
        if not stored_env_sha or sha256_canonical(body) != stored_env_sha:
            raise ValueError("SEALED_BUNDLE_TAMPERED: envelope_sha256 mismatch")

        bundle_data = saved["bundle"]
        archive_payload = saved["archive_payload"]
        if sha256_canonical(archive_payload) != saved["archive_payload_sha256"]:
            raise ValueError("SEALED_BUNDLE_TAMPERED: archive_payload_sha256 mismatch")

        _verify_bundle_payload_binding(bundle_data, archive_payload)

    @staticmethod
    def retry_archive_from_bundle(
        *,
        bundle_path: Path,
        archive_writer: Any,
        repository: Any,
        node_id: str,
        stage: str,
        node_revision: int,
        attempt_id: str,
        job_id: str,
        environment: str,
    ) -> dict[str, Any]:
        """Backfill-only archive write after strict pre-write integrity verification (ZERO recomputation)."""
        # P0-2: Verify sealed bundle & payload digests + owner/plan binding BEFORE invoking archive_writer!
        saved = ManualSimArchiveBridge.verify_sealed_bundle_file(bundle_path)
        bundle_data = saved["bundle"]
        archive_payload = saved["archive_payload"]
        claim_id = validate_manual_sim_claim_id(bundle_data["manual_sim_claim_id"])
        expected_validity = bundle_data["three_state"]["economic_validity_state"]
        expected_archive_state = {
            "completed": "ARCHIVED_VERIFIED",
            "failed": "FAILED_ARCHIVED",
            "skipped": "SKIPPED_ARCHIVED",
        }[bundle_data["status"]]

        written = archive_writer(archive_payload)
        if isinstance(written, RunSourceRecord):
            run_id = written.run_id
            source = written
        else:
            run_id = written["run_id"]
            source = RunSourceRecord(
                run_id=run_id,
                source_system=MANUAL_SIM_SOURCE_SYSTEM,
                source_type=MANUAL_SIM_SOURCE_TYPE,
                source_id=str(archive_payload.get("source_id") or claim_id),
                source_sub_id=bundle_data["account_slot"],
            )
        readback = export_hub_readback(
            repository,
            source,
            node_id=node_id,
            stage=stage,
            node_revision=node_revision,
            attempt_id=attempt_id,
            job_id=job_id,
            environment=environment,
        )
        archive_state = readback["archive_readback"][0]["archive_state"]
        if archive_state != expected_archive_state:
            raise ValueError(
                f"ARCHIVE_READBACK_STATE_MISMATCH: expected {expected_archive_state}, got {archive_state}"
            )
        result_sha = readback["experiment_runs"][0]["result_sha256"]
        readback_result = readback["objects"].get(result_sha) or {}
        if readback_result.get("economic_validity_state") != expected_validity:
            raise ValueError(
                f"ARCHIVE_READBACK_VALIDITY_MISMATCH: expected {expected_validity!r}, "
                f"got {readback_result.get('economic_validity_state')!r}"
            )
        return {
            "recomputed": False,
            "backfill_only": True,
            "manual_sim_claim_id": claim_id,
            "run_id": run_id,
            "warehouse_archive_state": archive_state,
            "economic_validity_state": expected_validity,
            "readback": readback,
        }


class ManualOfflineSimulator:
    """Authoritative-claim-bound, shared-store-locked, scenario-enforced offline simulator runner."""

    def __init__(
        self,
        *,
        work_dir: Path,
        claim_authority: ManualSimClaimAuthority | None = None,
    ) -> None:
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self._claim_authority = claim_authority
        self._executed_claims: dict[str, SimulationAccountBundle] = {}

    @property
    def economic_start_count(self) -> int:
        return self.durable_economic_start_count()

    def durable_economic_start_count(
        self,
        *,
        claim_authority: ManualSimClaimAuthority | None = None,
        claim_id: str | None = None,
    ) -> int:
        """Shared durable start count persisted in the claim authority SQLite store across all work_dirs."""
        auth = claim_authority or self._claim_authority
        if auth is None:
            return 0
        return auth.economic_start_count(claim_id=claim_id)

    def _computed_bundle_path(self, claim_id: str) -> Path:
        return self.work_dir / f"computed_bundle_{claim_id}.json"

    def _save_computed_bundle(self, bundle: SimulationAccountBundle) -> Path:
        target = self._computed_bundle_path(bundle.manual_sim_claim_id)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(_bundle_to_dict(bundle)), encoding="utf-8")
        os.replace(tmp, target)
        return target

    @staticmethod
    def _verify_loaded_bundle(bundle: SimulationAccountBundle) -> SimulationAccountBundle:
        expected_sha = _compute_bundle_sha256(
            claim_id=bundle.manual_sim_claim_id,
            account_slot=bundle.account_slot,
            auth_group_id=bundle.auth_group_id,
            identity_sha256=bundle.manual_semantic_identity_sha256,
            config_sha256=bundle.config_sha256,
            status=bundle.status,
            economic_validity_state=bundle.three_state.economic_validity_state,
            metrics=bundle.metrics,
            daily_navs=bundle.daily_navs,
            non_success_reason=bundle.non_success_reason,
        )
        if bundle.bundle_sha256 != expected_sha:
            raise ValueError("COMPUTED_BUNDLE_DIGEST_MISMATCH")
        return bundle

    def reconcile_claim(
        self,
        *,
        claim_id: str,
        claim_authority: ManualSimClaimAuthority,
        plan: CompiledManualPlan,
        auth_group_id: str,
    ) -> dict[str, Any]:
        """Reconcile a dispatched, unknown, or verified claim against the shared durable store."""
        valid_claim_id = validate_manual_sim_claim_id(claim_id)
        if not isinstance(auth_group_id, str) or not auth_group_id.strip():
            raise ManualSimClaimRequiredError("non-empty auth_group_id is required", reason_code="CLAIM_AUTH_GROUP_REQUIRED")
        plan_slot = (plan.scenario.account_slot or "").strip()
        if not plan_slot:
            raise ManualSimClaimRequiredError("plan account_slot is required", reason_code="CLAIM_SLOT_MISMATCH")

        rec = claim_authority.reconcile_claim(valid_claim_id)
        if not rec["found"]:
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} was not issued by authoritative claim ledger",
                reason_code="UNISSUED_CLAIM_ID",
            )
        if rec["canonical_economic_identity_sha256"] != plan.manual_semantic_identity_sha256:
            raise ManualSimClaimRequiredError("claim identity mismatch", reason_code="CLAIM_IDENTITY_CONFLICT")
        if rec["auth_group_id"] != auth_group_id.strip():
            raise ManualSimClaimRequiredError("claim auth_group_id mismatch", reason_code="CLAIM_AUTH_GROUP_MISMATCH")
        if rec["account_slot"] != plan_slot:
            raise ManualSimClaimRequiredError("claim account_slot mismatch", reason_code="CLAIM_SLOT_MISMATCH")

        bundle_obj: SimulationAccountBundle | None = None
        if rec["sealed_bundle"] is not None:
            bundle_obj = self._verify_loaded_bundle(_bundle_from_dict(rec["sealed_bundle"]))
            if bundle_obj.manual_semantic_identity_sha256 != plan.manual_semantic_identity_sha256:
                raise ManualSimClaimRequiredError("sealed bundle identity conflict", reason_code="CLAIM_IDENTITY_CONFLICT")
            self._executed_claims[valid_claim_id] = bundle_obj

        return {
            **rec,
            "bundle": bundle_obj,
        }

    def query_claim_state(
        self,
        claim_id: str,
        *,
        claim_authority: ManualSimClaimAuthority | None = None,
    ) -> dict[str, Any]:
        """Read-only reconciliation probe by Hub upon disconnect / lost receipt."""
        auth = claim_authority or self._claim_authority
        if auth is not None:
            rec = auth.reconcile_claim(claim_id)
            if rec["found"]:
                sealed = rec["sealed_bundle"]
                w_state = (
                    sealed["three_state"]["warehouse_archive_state"]
                    if sealed is not None
                    else ("ARCHIVED_VERIFIED" if rec["claim_state"] == "ARCHIVED_VERIFIED" else "COMPUTED_PENDING_ARCHIVE")
                )
                return {
                    "found": True,
                    "manual_sim_claim_id": claim_id,
                    "claim_state": rec["claim_state"],
                    "execution_state": rec["execution_state"],
                    "in_flight": rec["in_flight"],
                    "external_run_id": rec["external_run_id"],
                    "economic_start_count": rec["economic_start_count"],
                    "warehouse_archive_state": w_state,
                    "bundle_sha256": rec["bundle_sha256"],
                }
        bundle = self._executed_claims.get(claim_id)
        if bundle is not None:
            return {
                "found": True,
                "manual_sim_claim_id": claim_id,
                "external_run_id": bundle.external_run_id,
                "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
                "bundle_sha256": bundle.bundle_sha256,
            }
        return {"found": False, "manual_sim_claim_id": claim_id}

    def run_account(
        self,
        *,
        plan: CompiledManualPlan,
        claim_id: str | None,
        claim_authority: ManualSimClaimAuthority,
        matcher: SharedMinuteCapacityMatcher,
        custody_catalog: QuoteCustodyCatalog,
        orders_by_date: Mapping[date, Sequence[MatcherOrder]],
        bars_by_date_symbol: Mapping[date, Mapping[str, Sequence[ObservedMinuteBar]]],
        raw_marks_by_date: Mapping[date, Mapping[str, Decimal]],
        auth_group_id: str | None = None,
        required_trade_dates: Sequence[date] | None = None,
        twap_intents_by_date: Mapping[date, Sequence[Mapping[str, Any]]] | None = None,
        operator_events_by_date: Mapping[date, Sequence[OperatorEvent]] | None = None,
        early_board_reconciliations_by_date: Mapping[date, Sequence[tuple[EarlyBoardIntentTracker, datetime | None, list[LateFillReport], datetime]]] | None = None,
        corporate_actions_by_date: Mapping[date, tuple[Sequence[DistributionTerms], str, Mapping[str, SameDayCorpActionEvidence] | None]] | None = None,
        delistings_by_date: Mapping[date, Sequence[tuple[str, Decimal | None, date | None]]] | None = None,
        resume_from: Path | None = None,
        recovery_owner_token: str | None = None,
        checkpoint_dir: Path | None = None,
    ) -> SimulationAccountBundle:
        """Execute a compiled plan strictly bound to an authoritative Hub claim & shared durable lock.

        Always returns ``warehouse_archive_state='COMPUTED_PENDING_ARCHIVE'`` until an actual
        warehouse write and independent ``export_hub_readback`` verify the archived run.
        """
        self._claim_authority = claim_authority
        valid_claim_id = validate_manual_sim_claim_id(claim_id)
        account_slot = (plan.scenario.account_slot or "").strip()
        if not account_slot:
            raise ManualSimClaimRequiredError(
                "compiled plan must declare a non-empty account_slot",
                reason_code="CLAIM_SLOT_MISMATCH",
            )
        if not isinstance(auth_group_id, str) or not auth_group_id.strip():
            raise ManualSimClaimRequiredError(
                "non-empty auth_group_id is required to execute an authoritative claim",
                reason_code="CLAIM_AUTH_GROUP_REQUIRED",
            )
        clean_auth_group = auth_group_id.strip()

        # P0-2: Require explicit non-empty frozen plan coverage dates (never default to [])!
        if required_trade_dates is None or len(required_trade_dates) == 0:
            raise ValueError("REQUIRED_TRADE_DATES_MISSING: explicit frozen plan coverage dates are required")
        frozen_required_dates = sorted(set(required_trade_dates))
        for req_d in frozen_required_dates:
            if req_d < plan.base_contract.date_start or req_d > plan.base_contract.date_end:
                raise ValueError(
                    f"REQUIRED_TRADE_DATE_OUT_OF_PLAN_RANGE: {req_d.isoformat()} outside "
                    f"[{plan.base_contract.date_start.isoformat()}, {plan.base_contract.date_end.isoformat()}]"
                )

        external_run_id = (
            archive_run_id(valid_claim_id, account_slot)
            if valid_claim_id.startswith("MSC_")
            else execution_attempt_id(valid_claim_id, plan.manual_semantic_identity_sha256)
        )

        # P0-1: Bind acceptance, start-counting, and recovery ownership atomically in shared SQLite!
        try:
            lease = claim_authority.begin_claim_execution(
                claim_id=valid_claim_id,
                canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
                auth_group_id=clean_auth_group,
                account_slot=account_slot,
                external_run_id=external_run_id,
                work_dir=str(self.work_dir),
                is_resume=resume_from is not None,
                recovery_owner_token=recovery_owner_token,
            )
        except ClaimAuthorityError as exc:
            if exc.reason_code in {
                "UNISSUED_CLAIM_ID",
                "CLAIM_RELEASED_FAILED",
                "CLAIM_IDENTITY_CONFLICT",
                "CLAIM_SLOT_MISMATCH",
                "CLAIM_AUTH_GROUP_REQUIRED",
                "CLAIM_AUTH_GROUP_MISMATCH",
            }:
                raise ManualSimClaimRequiredError(str(exc), reason_code=exc.reason_code) from exc
            raise ManualSimInFlightConflictError(str(exc), reason_code=exc.reason_code) from exc

        owner_token = str(lease["owner_token"])
        external_run_id = str(lease["external_run_id"])

        ledger = ManualAccountLedger(
            portfolio_id=f"manual_{account_slot}_{valid_claim_id}",
            initial_cash=plan.base_contract.initial_cash_cny,
            seat_count=plan.base_contract.seat_count,
            fee_schedule=plan.base_contract.fee_schedule,
        )

        # P1-4: Restore full cumulative state + unknown evidence flags; enforce identical day-end expiration policy
        resumed_date: date | None = None
        daily_navs: list[dict[str, Any]] = []
        total_fills = 0
        total_fees = Decimal("0.00")
        total_commission = Decimal("0.00")
        total_stamp_tax = Decimal("0.00")
        total_transfer_fee = Decimal("0.00")
        max_conservation_residual = Decimal("0.00")
        operator_click_count = 0
        operator_active_seconds = 0
        operator_missed_busy_count = 0
        operator_missed_cutoff_count = 0
        daily_operator_workload: list[dict[str, Any]] = []
        last_marked_nav: Decimal | None = None
        operator_busy_until: datetime | None = None
        has_partial_unknown = False
        unknown_evidence_reasons: list[str] = []

        if resume_from is not None:
            cp_store = CheckpointStore(resume_from.parent)
            restored = cp_store.load_and_restore(
                checkpoint_path=resume_from,
                expected_claim_id=valid_claim_id,
                expected_identity_sha256=plan.manual_semantic_identity_sha256,
                ledger=ledger,
                custody_catalog=custody_catalog,
            )
            resumed_date = restored["trade_date"]
            daily_navs = list(restored["daily_navs"])
            total_fills = int(restored["total_fills"])
            total_fees = Decimal(restored["total_fees_cny"])
            total_commission = Decimal(restored.get("total_commission_cny", "0.00"))
            total_stamp_tax = Decimal(restored.get("total_stamp_tax_cny", "0.00"))
            total_transfer_fee = Decimal(restored.get("total_transfer_fee_cny", "0.00"))
            max_conservation_residual = Decimal(restored.get("max_conservation_residual_cny", "0.00"))
            operator_click_count = int(restored.get("operator_click_count", 0))
            operator_active_seconds = int(restored.get("operator_active_seconds", 0))
            operator_missed_busy_count = int(restored.get("operator_missed_busy_count", 0))
            operator_missed_cutoff_count = int(restored.get("operator_missed_cutoff_count", 0))
            daily_operator_workload = list(restored.get("daily_operator_workload", []))
            last_marked_nav = restored["last_marked_nav_cny"]
            operator_busy_until = restored["operator_busy_until"]
            has_partial_unknown = bool(restored["has_partial_unknown"])
            unknown_evidence_reasons = list(restored["unknown_evidence_reasons"])

        cp_writer = CheckpointStore(checkpoint_dir) if checkpoint_dir is not None else None
        all_dates = sorted(bars_by_date_symbol.keys())
        missing_required_dates = [
            d
            for d in frozen_required_dates
            if d not in bars_by_date_symbol
            or not bars_by_date_symbol[d]
            or not any(len(sym_bars) > 0 for sym_bars in bars_by_date_symbol[d].values())
        ]

        for trade_date in all_dates:
            if resumed_date is not None and trade_date <= resumed_date:
                continue
            ledger.settle_trade_date(trade_date)
            day_bars_map = bars_by_date_symbol[trade_date]

            # Symmetric corporate actions OPEN phase
            ca_entry = (corporate_actions_by_date or {}).get(trade_date)
            if ca_entry is not None:
                _, rec_sha, _ = ca_entry
                ledger.advance_corporate_actions(
                    trade_date=trade_date,
                    phase="OPEN",
                    record_terms=(),
                    record_source_sha256=rec_sha,
                )

            # Delisting transitions
            for delist_sym, last_close, last_close_date in (delistings_by_date or {}).get(trade_date, ()):
                if delist_sym in ledger.positions:
                    ledger.freeze_delisted_position(
                        symbol=delist_sym,
                        delist_date=trade_date,
                        last_verified_close=last_close,
                        last_verified_close_date=last_close_date,
                    )

            # Single-operator serial scheduling for manual events (P1-1: capture completion times & workload!)
            scheduled_op_records: list[OperatorActionRecord] = []
            day_op_events = (operator_events_by_date or {}).get(trade_date, ())
            if day_op_events:
                sched = SingleOperatorScheduler(busy_until=operator_busy_until)
                for ev in day_op_events:
                    sched.enqueue_event(ev)
                scheduled_op_records = sched.drain_all()
                operator_busy_until = sched.busy_until
                day_clicks = sum(1 for r in scheduled_op_records if r.status == "EXECUTED")
                day_active_sec = sum(
                    int((r.operator_click_at - r.operator_review_start_at).total_seconds())
                    for r in scheduled_op_records
                    if r.status == "EXECUTED"
                    and r.operator_click_at is not None
                    and r.operator_review_start_at is not None
                )
                day_missed_busy = sum(1 for r in scheduled_op_records if r.status == "MISSED_OPERATOR_BUSY")
                day_missed_cutoff = sum(1 for r in scheduled_op_records if r.status == "MISSED_CUTOFF")
                operator_click_count += day_clicks
                operator_active_seconds += day_active_sec
                operator_missed_busy_count += day_missed_busy
                operator_missed_cutoff_count += day_missed_cutoff
                daily_operator_workload.append(
                    {
                        "trade_date": trade_date.isoformat(),
                        "clicks": day_clicks,
                        "active_seconds": day_active_sec,
                        "missed_busy": day_missed_busy,
                        "missed_cutoff": day_missed_cutoff,
                    }
                )

            # Early-board late report reconciliation (P1-1: collect reconciled trackers!)
            reconciled_trackers: list[EarlyBoardIntentTracker] = []
            for tracker, cancel_at, late_reports, norm_base in (early_board_reconciliations_by_date or {}).get(trade_date, ()):
                tracker.reconcile_cancel_and_late_reports(
                    cancel_confirmed_at=cancel_at,
                    late_reports=late_reports,
                    normal_window_base_at=norm_base,
                )
                reconciled_trackers.append(tracker)
                if tracker.state == EarlyBoardState.UNRECONCILED:
                    has_partial_unknown = True
                    unknown_evidence_reasons.append(
                        f"early_board_unreconciled:{trade_date.isoformat()}:{tracker.intent_id}"
                    )

            # Build / validate scenario-governed orders for this trade date (P1-1)
            # A-share day orders expire at day close in BOTH continuous execution AND checkpoint resume!
            raw_caller_orders = list(orders_by_date.get(trade_date, ()))
            verified_twap_slice_ids: set[int] = set()

            if plan.scenario.mode == "twap_matched":
                # P1-1: Account 01 MUST generate slices strictly via runner TWAPAlgo generator;
                # reject ANY caller-supplied orders (including caller-forged is_twap_slice=True)!
                for caller_order in raw_caller_orders:
                    if not caller_order.is_twap_slice:
                        raise ValueError("TWAP_MATCHED_REQUIRES_PURE_TWAP_SLICES")
                    raise ValueError(
                        "TWAP_MATCHED_FORGED_SLICE_PROVENANCE: Account 01 slices must come strictly "
                        "from runner TWAPAlgo generator via twap_intents_by_date"
                    )
                day_orders: list[MatcherOrder] = []
                if twap_intents_by_date and trade_date in twap_intents_by_date:
                    for intent in twap_intents_by_date[trade_date]:
                        sym = str(intent["symbol"])
                        sym_bars = sorted(day_bars_map.get(sym, ()), key=lambda b: b.bar_start)
                        generated = generate_twap_pure_slices(
                            account_id=str(intent.get("account_id") or f"ACC_{account_slot}"),
                            parent_order_id=str(intent["parent_order_id"]),
                            symbol=sym,
                            side=OrderSide(intent["side"]),
                            total_qty=int(intent["total_qty"]),
                            limit_price=Decimal(str(intent["limit_price"])),
                            slice_schedule_bars=sym_bars,
                            split_count=plan.scenario.twap_split_count,
                            frozen_plan_order=int(intent.get("frozen_plan_order", 0)),
                            terminal_cutoff_time=plan.scenario.normal_window.terminal_cutoff_time,
                        )
                        for slc in generated:
                            verified_twap_slice_ids.add(id(slc))
                            day_orders.append(slc)
            else:
                day_orders = list(raw_caller_orders)
                # P1-1: Apply operator scheduler completion timestamps BEFORE reservation & matching
                if scheduled_op_records:
                    self._apply_operator_schedule_to_orders(day_orders, scheduled_op_records)
                # P1-1: Apply early-board reconciled re_orderable_qty BEFORE reservation & matching
                if reconciled_trackers:
                    self._apply_early_board_reconciliations_to_orders(day_orders, reconciled_trackers)

            # P1-1, P1-2 & R1-P1-3: Enforce compiled scenario rules (incl. strict cancel-replace counts & authoritative original price) and board-lot admission!
            orders_by_id = {o.order_id: o for o in day_orders}
            replacement_counts_by_root: dict[str, int] = {}
            for order in day_orders:
                if order.replacement_attempt > 0 or order.replaces_order_id is not None:
                    root_oid = self._resolve_replacement_root(order, orders_by_id)
                    replacement_counts_by_root[root_oid] = replacement_counts_by_root.get(root_oid, 0) + 1
                    self._validate_order_against_scenario(
                        plan=plan,
                        order=order,
                        verified_twap_slice_ids=verified_twap_slice_ids,
                        orders_by_id=orders_by_id,
                        root_replacement_count=replacement_counts_by_root[root_oid],
                    )
                else:
                    self._validate_order_against_scenario(
                        plan=plan,
                        order=order,
                        verified_twap_slice_ids=verified_twap_slice_ids,
                        orders_by_id=orders_by_id,
                    )
                held_qty = ledger.positions[order.symbol].quantity if order.symbol in ledger.positions else 0
                matcher.admit_new_order(order, held_qty=held_qty)

            orders_by_sym: dict[str, list[MatcherOrder]] = {}
            for order in day_orders:
                if order.remaining_qty > 0:
                    orders_by_sym.setdefault(order.symbol, []).append(order)

            # Global cross-symbol chronological event loop (R1 P1-1, P1-2, P2-1):
            # 1) Activate/cancel-replace/reserve orders in strict global `order_effective_at` order across ALL symbols
            #    so an earlier BUY on symbol B can NEVER consume sell proceeds flushed by a later BUY on symbol A.
            # 2) Cancel replaced original order at `repl.order_effective_at` and cap `repl` strictly to `orig.remaining_qty`
            #    so a single intent can NEVER double-fill across original + replacement.
            # 3) Match minute bars chronologically across all symbols; hold SELL proceeds/seat releases until `receipt_confirmed_at`.
            sym_bars_by_sym: dict[str, list[ObservedMinuteBar]] = {}
            pools: dict[tuple[str, int], AccountMinuteCapacityPool] = {}
            # Event tuple: (event_ts, event_kind, sort_order, tie_id, payload)
            # event_kind: 0 = ORDER_ACTIVATE (cancel-replace + BUY reserve), 1 = MINUTE_BAR_MATCH
            events: list[tuple[datetime, int, int, str, Any]] = []
            all_day_bars: list[ObservedMinuteBar] = []

            for symbol, sym_orders in sorted(orders_by_sym.items()):
                sym_bars = sorted(day_bars_map.get(symbol, ()), key=lambda b: b.bar_start)
                if not sym_bars:
                    has_partial_unknown = True
                    unknown_evidence_reasons.append(f"missing_symbol_bars:{trade_date.isoformat()}:{symbol}")
                    continue
                sym_bars_by_sym[symbol] = sym_bars
                acct_id = sym_orders[0].account_id
                for b in sym_bars:
                    pools[(symbol, b.minute_end_sec)] = AccountMinuteCapacityPool.from_bar(
                        account_id=acct_id,
                        bar=b,
                        vol_cap_ratio=plan.base_contract.vol_cap_ratio,
                        amount_cap_ratio=plan.base_contract.amount_cap_ratio,
                    )
                    events.append((b.bar_start, 1, 0, symbol, (symbol, b)))
                    all_day_bars.append(b)
                for o in sym_orders:
                    has_future_bar = any(
                        b.bar_start > o.order_effective_at and b.bar_start.time() < o.terminal_cutoff_time
                        for b in sym_bars
                    )
                    if o.replaces_order_id is not None or (has_future_bar and o.side == OrderSide.BUY):
                        events.append((o.order_effective_at, 0, o.frozen_plan_order, o.order_id, (o, has_future_bar)))

            events.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
            reserved_order_ids: set[str] = set()
            reserved_parents: dict[str, tuple[str, datetime]] = {}
            pending_sell_fills: list[tuple[datetime, datetime, str, str, int, Decimal]] = []
            pending_sold_by_sym: dict[str, int] = {}
            last_confirm_at: datetime | None = None

            def _flush_pending_sells(cutoff_ts: datetime | None) -> None:
                nonlocal total_fills, total_fees, total_commission, total_stamp_tax, total_transfer_fee, last_confirm_at
                if not pending_sell_fills:
                    return
                pending_sell_fills.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
                remaining_pending: list[tuple[datetime, datetime, str, str, int, Decimal]] = []
                for item in pending_sell_fills:
                    confirm_ts, bar_end, parent_id, sym_k, fill_q, exec_px = item
                    if cutoff_ts is None or confirm_ts <= cutoff_ts:
                        breakdown = ledger.apply_fill(
                            parent_order_id=parent_id,
                            symbol=sym_k,
                            side=OrderSide.SELL,
                            qty=fill_q,
                            price=exec_px,
                            trade_time=bar_end,
                            receipt_confirmed_at=confirm_ts,
                        )
                        pending_sold_by_sym[sym_k] = max(0, pending_sold_by_sym.get(sym_k, 0) - fill_q)
                        total_fills += 1
                        total_fees += breakdown.total_fee
                        total_commission += breakdown.delta_commission
                        total_stamp_tax += breakdown.stamp_tax
                        total_transfer_fee += breakdown.transfer_fee
                        last_confirm_at = confirm_ts if last_confirm_at is None else max(last_confirm_at, confirm_ts)
                    else:
                        remaining_pending.append(item)
                pending_sell_fills[:] = remaining_pending

            for ev_ts, ev_kind, _, _, ev_payload in events:
                if ev_kind == 0:
                    ord_obj, ord_has_future_bar = ev_payload
                    if ord_obj.remaining_qty <= 0 or ord_obj.order_id in reserved_order_ids:
                        continue
                    # R1/R2 P1-2: Always cancel replaced original order & release its unused buy reservation
                    # at replacement effective time (even if replacement has no future eligible bar!).
                    if ord_obj.replaces_order_id is not None:
                        orig_ord = orders_by_id[ord_obj.replaces_order_id]
                        orig_rem = orig_ord.remaining_qty
                        orig_ord.remaining_qty = 0
                        if orig_ord.side == OrderSide.BUY and orig_ord.parent_order_id in reserved_parents:
                            orig_sym, orig_lock_ts = reserved_parents.pop(orig_ord.parent_order_id)
                            ledger.release_buy_reservation(
                                parent_order_id=orig_ord.parent_order_id,
                                symbol=orig_sym,
                                timestamp=max(ev_ts, orig_lock_ts),
                                reason="CANCELLED_FOR_NORMAL_REPLACEMENT",
                            )
                        if orig_rem <= 0 or not ord_has_future_bar:
                            ord_obj.remaining_qty = 0
                            continue
                        if ord_obj.remaining_qty > orig_rem:
                            deducted = ord_obj.remaining_qty - orig_rem
                            ord_obj.competing_reconciled_deduction_qty += deducted
                            ord_obj.remaining_qty = orig_rem
                            stamp_order_exemption_proof(ord_obj, source="early_board_reconciled")

                    if ord_has_future_bar and ord_obj.side == OrderSide.BUY and ord_obj.remaining_qty > 0:
                        _flush_pending_sells(ord_obj.order_effective_at)
                        ledger.reserve_buy(
                            parent_order_id=ord_obj.parent_order_id,
                            symbol=ord_obj.symbol,
                            qty=ord_obj.remaining_qty,
                            limit_price=ord_obj.limit_price,
                            timestamp=ord_obj.order_effective_at,
                        )
                        reserved_order_ids.add(ord_obj.order_id)
                        reserved_parents.setdefault(ord_obj.parent_order_id, (ord_obj.symbol, ord_obj.order_effective_at))
                    continue

                # ev_kind == 1: MINUTE_BAR_MATCH
                symbol, b = ev_payload
                sym_orders = orders_by_sym[symbol]
                held_map = {
                    sym_k: max(0, lot.quantity - pending_sold_by_sym.get(sym_k, 0))
                    for sym_k, lot in ledger.positions.items()
                }
                outcomes = matcher.match_minute(
                    minute_bar=b,
                    active_orders=sym_orders,
                    capacity_pool=pools[(symbol, b.minute_end_sec)],
                    entry_point="full_pool",
                    provided_day_bars=sym_bars_by_sym[symbol],
                    min_feedback_delay_sec=plan.base_contract.account_feedback_delay_sec,
                    held_qty_by_symbol=held_map,
                )
                for outcome in outcomes:
                    if outcome.evidence_level == "UNKNOWN":
                        has_partial_unknown = True
                        unknown_evidence_reasons.append(
                            f"match_unknown:{trade_date.isoformat()}:{outcome.order_id}:{outcome.reason_code}"
                        )
                    if outcome.filled_qty > 0 and outcome.exec_price is not None and outcome.bar_end is not None:
                        # P1-2: Enforce max(matcher_delay, plan.account_feedback_delay_sec) floor on EVERY fill!
                        plan_floor_ts = plan.base_contract.min_receipt_confirmed_at(
                            bar_start=b.bar_start,
                            visible_at=b.visible_at,
                        )
                        confirm_ts = (
                            max(outcome.receipt_confirmed_at, plan_floor_ts)
                            if outcome.receipt_confirmed_at is not None
                            else plan_floor_ts
                        )
                        if outcome.side == OrderSide.SELL:
                            pending_sell_fills.append(
                                (
                                    confirm_ts,
                                    outcome.bar_end,
                                    outcome.parent_order_id,
                                    outcome.symbol,
                                    outcome.filled_qty,
                                    outcome.exec_price,
                                )
                            )
                            pending_sold_by_sym[outcome.symbol] = (
                                pending_sold_by_sym.get(outcome.symbol, 0) + outcome.filled_qty
                            )
                        else:
                            last_confirm_at = (
                                confirm_ts if last_confirm_at is None else max(last_confirm_at, confirm_ts)
                            )
                            breakdown = ledger.apply_fill(
                                parent_order_id=outcome.parent_order_id,
                                symbol=outcome.symbol,
                                side=outcome.side,
                                qty=outcome.filled_qty,
                                price=outcome.exec_price,
                                trade_time=outcome.bar_end,
                                receipt_confirmed_at=confirm_ts,
                            )
                            total_fills += 1
                            total_fees += breakdown.total_fee
                            total_commission += breakdown.delta_commission
                            total_stamp_tax += breakdown.stamp_tax
                            total_transfer_fee += breakdown.transfer_fee

            # Flush all end-of-day confirmed sell fills before releasing unused buy reservations (R1 P2-1: release >= lock_ts!)
            _flush_pending_sells(None)
            if reserved_parents:
                latest_visible_bar = max(all_day_bars, key=lambda bar: bar.visible_at)
                eod_bar_confirm = latest_visible_bar.visible_at + timedelta(
                    seconds=plan.base_contract.account_feedback_delay_sec
                )
                base_release_ts = max(last_confirm_at, eod_bar_confirm) if last_confirm_at is not None else eod_bar_confirm
                for pid, (sym, lock_ts) in sorted(reserved_parents.items()):
                    ledger.release_buy_reservation(
                        parent_order_id=pid,
                        symbol=sym,
                        timestamp=max(base_release_ts, lock_ts),
                        reason="END_OF_DAY_UNUSED_RESERVATION_RELEASE",
                    )

            # Symmetric corporate actions CLOSE phase
            if ca_entry is not None:
                rec_terms, rec_sha, same_day_ev = ca_entry
                ledger.advance_corporate_actions(
                    trade_date=trade_date,
                    phase="CLOSE",
                    record_terms=rec_terms,
                    record_source_sha256=rec_sha,
                    same_day_evidence=same_day_ev,
                )

            cons = ledger.verify_daily_conservation(
                trade_date=trade_date,
                raw_marks=raw_marks_by_date.get(trade_date, {}),
            )
            if cons.residual_cny > max_conservation_residual:
                max_conservation_residual = cons.residual_cny
            if cons.has_unknown_recovery or ledger.unverified_corp_action_evidence:
                has_partial_unknown = True
                unknown_evidence_reasons.append(f"ledger_unknown:{trade_date.isoformat()}")
            last_marked_nav = cons.nav_verified
            daily_navs.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "cash_avail": str(cons.cash_avail),
                    "nav_verified": str(cons.nav_verified),
                }
            )
            if cp_writer is not None:
                # P1-4: A-share day orders expire at day close identically across continuous & checkpoint paths;
                # persist cumulative has_partial_unknown, itemized fees, residual, & operator workload!
                cp_writer.save(
                    trade_date=trade_date,
                    manual_sim_claim_id=valid_claim_id,
                    manual_semantic_identity_sha256=plan.manual_semantic_identity_sha256,
                    event_seq=len(ledger.events),
                    ledger=ledger,
                    custody_catalog=custody_catalog,
                    active_orders=[],
                    operator_busy_until=operator_busy_until,
                    daily_navs=daily_navs,
                    total_fills=total_fills,
                    total_fees_cny=total_fees,
                    total_commission_cny=total_commission,
                    total_stamp_tax_cny=total_stamp_tax,
                    total_transfer_fee_cny=total_transfer_fee,
                    max_conservation_residual_cny=max_conservation_residual,
                    operator_click_count=operator_click_count,
                    operator_active_seconds=operator_active_seconds,
                    operator_missed_busy_count=operator_missed_busy_count,
                    operator_missed_cutoff_count=operator_missed_cutoff_count,
                    daily_operator_workload=daily_operator_workload,
                    last_marked_nav_cny=last_marked_nav,
                    has_partial_unknown=has_partial_unknown,
                    unknown_evidence_reasons=unknown_evidence_reasons,
                    day_end_unfilled_order_policy="EXPIRE_AT_CLOSE",
                )

        # P1-4: Use restored/computed last_marked_nav (never raw cash_avail when holdings exist!)
        if daily_navs:
            final_nav = Decimal(daily_navs[-1]["nav_verified"])
        elif last_marked_nav is not None:
            final_nav = last_marked_nav
        else:
            final_nav = ledger.cash_avail

        total_return = (final_nav - plan.base_contract.initial_cash_cny) / plan.base_contract.initial_cash_cny
        max_drawdown, mdd_peak_date, mdd_trough_date = self._compute_max_drawdown(
            plan.base_contract.initial_cash_cny,
            daily_navs,
        )
        metrics = {
            "initial_cash_cny": str(plan.base_contract.initial_cash_cny),
            "final_nav_cny": str(final_nav),
            "total_return": float(total_return),
            "max_drawdown": max_drawdown,
            "mdd_peak_date": mdd_peak_date,
            "mdd_trough_date": mdd_trough_date,
            "total_fills": total_fills,
            "total_fees_cny": str(total_fees),
            "total_commission_cny": str(total_commission),
            "total_stamp_tax_cny": str(total_stamp_tax),
            "total_transfer_fee_cny": str(total_transfer_fee),
            "max_conservation_residual_cny": str(max_conservation_residual),
            "operator_click_count": operator_click_count,
            "operator_active_seconds": operator_active_seconds,
            "operator_missed_busy_count": operator_missed_busy_count,
            "operator_missed_cutoff_count": operator_missed_cutoff_count,
            "trading_days": len(daily_navs),
        }

        # P0-2 & P1-4: Derive economic validity from real frozen coverage & cumulative unknown evidence
        if len(daily_navs) == 0 or missing_required_dates:
            econ_validity: EconomicValidityState = "INVALID"
        elif has_partial_unknown or ledger.unverified_corp_action_evidence or any(
            rec.recovery_status == "UNKNOWN_RECOVERY" for rec in ledger.delisted_positions.values()
        ):
            econ_validity = "PARTIAL_UNKNOWN"
        else:
            econ_validity = "VALID"

        three_state = ThreeDimensionalRunStatus(
            warehouse_archive_state="COMPUTED_PENDING_ARCHIVE",
            hub_acceptance_state="PENDING",
            economic_validity_state=econ_validity,
        )
        bundle_digest = _compute_bundle_sha256(
            claim_id=valid_claim_id,
            account_slot=account_slot,
            auth_group_id=clean_auth_group,
            identity_sha256=plan.manual_semantic_identity_sha256,
            config_sha256=plan.config_sha256,
            status="completed",
            economic_validity_state=econ_validity,
            metrics=metrics,
            daily_navs=daily_navs,
            non_success_reason=None,
        )
        bundle = SimulationAccountBundle(
            manual_sim_claim_id=valid_claim_id,
            account_slot=account_slot,
            auth_group_id=clean_auth_group,
            scenario_id=plan.scenario.scenario_id,
            manual_semantic_identity_sha256=plan.manual_semantic_identity_sha256,
            config_sha256=plan.config_sha256,
            external_run_id=external_run_id,
            status="completed",
            metrics=metrics,
            daily_navs=daily_navs,
            three_state=three_state,
            bundle_sha256=bundle_digest,
        )
        # P0-1 & P0-2: Seal atomically in shared durable store AND work_dir BEFORE returning!
        claim_authority.complete_claim_execution(
            claim_id=valid_claim_id,
            canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
            owner_token=owner_token,
            bundle_dict=_bundle_to_dict(bundle),
            bundle_sha256=bundle_digest,
        )
        self._save_computed_bundle(bundle)
        self._executed_claims[valid_claim_id] = bundle
        return bundle

    @staticmethod
    def _apply_operator_schedule_to_orders(
        day_orders: Sequence[MatcherOrder],
        scheduled_records: Sequence[OperatorActionRecord],
    ) -> None:
        """Apply single-operator serial click completion times (or missed-cutoff cancellations) BEFORE matching."""
        for rec in scheduled_records:
            target_order_id = rec.payload.get("order_id")
            target_parent_id = rec.payload.get("parent_order_id")
            matched: list[MatcherOrder] = []
            if target_order_id is not None or target_parent_id is not None:
                matched = [
                    o
                    for o in day_orders
                    if (target_order_id is not None and o.order_id == target_order_id)
                    or (target_parent_id is not None and o.parent_order_id == target_parent_id)
                ]
            else:
                for o in day_orders:
                    if o.symbol != rec.symbol:
                        continue
                    if rec.action_type == OperatorActionType.NORMAL_SELL and o.side == OrderSide.SELL and not o.is_early_board_order:
                        matched.append(o)
                    elif rec.action_type == OperatorActionType.NORMAL_BUY and o.side == OrderSide.BUY and not o.is_early_board_order:
                        matched.append(o)
                    elif rec.action_type == OperatorActionType.EARLY_RECHECK and o.is_early_board_order:
                        matched.append(o)

            for order in matched:
                if rec.status == "EXECUTED" and rec.order_effective_at is not None:
                    order.order_effective_at = max(order.order_effective_at, rec.order_effective_at)
                elif rec.status in {"MISSED_OPERATOR_BUSY", "MISSED_CUTOFF", "SKIPPED_CONDITION_FAILED"}:
                    order.remaining_qty = 0

    @staticmethod
    def _apply_early_board_reconciliations_to_orders(
        day_orders: Sequence[MatcherOrder],
        trackers: Sequence[EarlyBoardIntentTracker],
    ) -> None:
        """Apply early-board reconciled re_orderable_qty & earliest normal window BEFORE reservation & matching."""
        for tracker in trackers:
            # Cancel any lingering early-board order once reconciled/cancelled
            for o in day_orders:
                if o.is_early_board_order and tracker.early_order_id and o.order_id == tracker.early_order_id:
                    o.remaining_qty = 0

            # Match replacement / normal-window orders for this tracker
            explicit_matches = [
                o
                for o in day_orders
                if not o.is_early_board_order
                and o.symbol == tracker.symbol
                and o.side == tracker.side
                and (
                    o.parent_order_id == tracker.intent_id
                    or (tracker.early_order_id is not None and o.parent_order_id == tracker.early_order_id)
                )
            ]
            target_orders = explicit_matches or [
                o
                for o in day_orders
                if not o.is_early_board_order and o.symbol == tracker.symbol and o.side == tracker.side
            ]

            remaining_budget = tracker.re_orderable_qty
            for order in target_orders:
                if tracker.state == EarlyBoardState.UNRECONCILED:
                    order.unreconciled_competing_blocks_order = True
                    order.remaining_qty = 0
                    continue
                if order.remaining_qty > 0:
                    capped_by_tracker, _ = tracker.cap_replacement_qty(order.remaining_qty)
                    allowed = min(capped_by_tracker, remaining_budget)
                    deducted = order.remaining_qty - allowed
                    if deducted > 0:
                        order.competing_reconciled_deduction_qty += deducted
                        order.remaining_qty = allowed
                        if order.remaining_qty > 0:
                            stamp_order_exemption_proof(order, source="early_board_reconciled")
                    remaining_budget = max(0, remaining_budget - allowed)
                if tracker.normal_window_earliest_at is not None:
                    order.order_effective_at = max(order.order_effective_at, tracker.normal_window_earliest_at)

    @staticmethod
    def _compute_max_drawdown(
        initial_cash: Decimal,
        daily_navs: Sequence[Mapping[str, Any]],
    ) -> tuple[float, str | None, str | None]:
        peak = initial_cash
        peak_date: str | None = "INITIAL"
        max_dd = Decimal("0")
        mdd_peak_date: str | None = None
        mdd_trough_date: str | None = None
        for row in daily_navs:
            nav = Decimal(str(row["nav_verified"]))
            d_str = str(row["trade_date"])
            if nav > peak:
                peak = nav
                peak_date = d_str
            if peak > 0:
                dd = (nav - peak) / peak
                if dd < max_dd:
                    max_dd = dd
                    mdd_peak_date = peak_date
                    mdd_trough_date = d_str
        return float(max_dd), mdd_peak_date, mdd_trough_date

    @staticmethod
    def _resolve_replacement_root(
        order: MatcherOrder,
        orders_by_id: Mapping[str, MatcherOrder],
    ) -> str:
        """Walk replacement pointers to root original order_id; fail closed on missing/cyclic references."""
        if not order.replaces_order_id:
            raise ValueError("CANCEL_REPLACE_ORIGINAL_ORDER_NOT_FOUND")
        seen = {order.order_id}
        cur_id: str | None = order.replaces_order_id
        while cur_id is not None:
            if cur_id in seen:
                raise ValueError("CANCEL_REPLACE_CYCLE_FORBIDDEN")
            seen.add(cur_id)
            parent = orders_by_id.get(cur_id)
            if parent is None:
                raise ValueError("CANCEL_REPLACE_ORIGINAL_ORDER_NOT_FOUND")
            if parent.replaces_order_id is None:
                return parent.order_id
            cur_id = parent.replaces_order_id
        raise ValueError("CANCEL_REPLACE_ORIGINAL_ORDER_NOT_FOUND")

    @staticmethod
    def _validate_order_against_scenario(
        *,
        plan: CompiledManualPlan,
        order: MatcherOrder,
        verified_twap_slice_ids: set[int] | None = None,
        orders_by_id: Mapping[str, MatcherOrder] | None = None,
        root_replacement_count: int = 0,
    ) -> None:
        if plan.scenario.mode == "twap_matched":
            if not order.is_twap_slice:
                raise ValueError("TWAP_MATCHED_REQUIRES_PURE_TWAP_SLICES")
            if verified_twap_slice_ids is None or id(order) not in verified_twap_slice_ids:
                raise ValueError("TWAP_MATCHED_FORGED_SLICE_PROVENANCE")
            if order.is_early_board_order:
                raise ValueError("TWAP_MATCHED_FORBIDS_EARLY_BOARD_ORDERS")
            if order.replacement_attempt > 0 or order.replaces_order_id is not None:
                raise ValueError("TWAP_MATCHED_FORBIDS_CANCEL_REPLACE")
            return

        # manual_offline mode
        if order.is_twap_slice:
            raise ValueError("MANUAL_MODE_FORBIDS_TWAP_SLICE")
        if order.is_early_board_order:
            eb = plan.scenario.early_board_window
            if not eb.enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_BOARD_ORDER")
            if order.side == OrderSide.SELL and not eb.sell_at_up_limit_enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_SELL_BOARD_ORDER")
            if order.side == OrderSide.BUY and not eb.buy_at_down_limit_enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_BUY_BOARD_ORDER")
            if order.order_effective_at.time() >= eb.must_be_effective_before:
                raise ValueError("EARLY_BOARD_ORDER_EFFECTIVE_AT_OR_AFTER_CUTOFF")
            if order.replacement_attempt > 0 or order.replaces_order_id is not None:
                raise ValueError("EARLY_BOARD_CANCEL_REPLACE_FORBIDDEN")

        if order.replacement_attempt > 0 or order.replaces_order_id is not None:
            repl_cfg = plan.scenario.normal_window_replacement
            effective_attempt = max(1, order.replacement_attempt, root_replacement_count)
            if effective_attempt > repl_cfg.max_cancel_replace_per_normal_order:
                raise ValueError("SCENARIO_FORBIDS_NORMAL_CANCEL_REPLACE")
            if not orders_by_id or not order.replaces_order_id or order.replaces_order_id not in orders_by_id:
                raise ValueError("CANCEL_REPLACE_ORIGINAL_ORDER_NOT_FOUND")
            replaced = orders_by_id[order.replaces_order_id]
            if replaced.is_early_board_order:
                raise ValueError("EARLY_BOARD_CANCEL_REPLACE_FORBIDDEN")
            if replaced.symbol != order.symbol or replaced.side != order.side:
                raise ValueError("CANCEL_REPLACE_SCOPE_MISMATCH")
            if order.order_effective_at <= replaced.order_effective_at:
                raise ValueError("CANCEL_REPLACE_CHRONOLOGY_VIOLATION")
            if order.parent_order_id == replaced.parent_order_id:
                raise ValueError("CANCEL_REPLACE_REQUIRES_FRESH_PARENT_ORDER_ID")
            # Authoritative original price comes strictly from `replaced.limit_price` (never caller-forged!)
            authoritative_orig_price = replaced.limit_price
            if order.original_limit_price is not None and order.original_limit_price != authoritative_orig_price:
                raise ValueError("CANCEL_REPLACE_ORIGINAL_PRICE_MISMATCH")
            if repl_cfg.forbid_chase_price:
                if order.side == OrderSide.BUY and order.limit_price > authoritative_orig_price:
                    raise ValueError("CANCEL_REPLACE_CHASE_PRICE_FORBIDDEN")
                if order.side == OrderSide.SELL and order.limit_price < authoritative_orig_price:
                    raise ValueError("CANCEL_REPLACE_CHASE_PRICE_FORBIDDEN")
