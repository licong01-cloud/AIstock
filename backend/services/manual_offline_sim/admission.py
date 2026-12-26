"""Closed manual-account protocol shared by classification and sealed backfill."""

import json
import re
from typing import Any, Mapping

from .contracts import ManualScenarioConfigV1, ManualSemanticIdentityV1, canonical_json
from .archive_bridge import (
    IDENTITY_PARAM,
    MANUAL_SIM_SOURCE_SYSTEM,
    MANUAL_SIM_SOURCE_TYPE,
    _verify_bundle_payload_binding,
    archive_run_id,
    execution_attempt_id,
)


def manual_identity(data: Mapping[str, Any]) -> dict[str, Any]:
    try:
        return validate_manual(data)
    except (ValueError, TypeError, KeyError, AttributeError):
        return {}


def validate_manual(data: Mapping[str, Any]) -> dict[str, Any]:
    flags = data["runtime_flags"]
    identity = flags[IDENTITY_PARAM]
    digest = data["experiment_sha256"]
    claim = data["source_id"]
    slot = data["source_sub_id"]
    group = data["auth_group_id"]
    evidence = data["hub_archive_evidence"]
    result = evidence["result"]
    source = result["source"]
    dates = identity["date_range"]
    split = {"backtest_start": dates["start"], "backtest_end": dates["end"]}
    ManualSemanticIdentityV1.model_validate(identity)
    if set(identity) != set(ManualSemanticIdentityV1.model_fields):
        raise ValueError("Unexpected manual identity fields")
    if set(data["canonical_config"]) != {
        "base_rule_contract_sha256",
        "compiled_scenario_canonical_json",
        "manual_sim_claim_id",
        *split,
    } or set(flags) != {
        IDENTITY_PARAM,
        "manual_sim_claim_id",
        "auth_group_id",
        "config_sha256",
        "economic_validity_state",
    }:
        raise ValueError("Unexpected manual configuration")

    if (
        not all(
            isinstance(k, str) and k.strip()
            for k in (source["attempt_id"], source["job_id"], source["task_id"], result["stage"], result["node_id"])
        )
        or type(result["node_revision"]) is not int
        or result["node_revision"] < 1
    ):
        raise ValueError("Incomplete Hub ownership")
    scenario = json.loads(identity["compiled_scenario_canonical_json"])
    compiled = ManualScenarioConfigV1.model_validate(
        {
            **scenario,
            "scenario_id": "sealed",
            "display_name_zh": "sealed",
            "account_slot": slot,
        }
    )
    if canonical_json(compiled.economic_scenario_dict()) != identity["compiled_scenario_canonical_json"]:
        raise ValueError("Scenario is not canonical")
    if (
        data["source_system"] != MANUAL_SIM_SOURCE_SYSTEM
        or data["source_type"] != MANUAL_SIM_SOURCE_TYPE
        or source["source_type"] != MANUAL_SIM_SOURCE_TYPE
        or source["source_system"] != MANUAL_SIM_SOURCE_SYSTEM
        or not re.fullmatch(r"MSC_[0-9A-F]{16}", claim)
        or not re.fullmatch(r"0[1-9]|10", slot)
        or not isinstance(group, str)
        or not group.strip()
        or any(
            key in data
            for key in (
                "run_id",
                "run_type",
                "model_config",
                "model_params",
                "prediction_store_manifest",
                "loop_id",
                "loop_index",
                "factor_names",
                "factor_set_hash",
                "missing_config_items",
            )
        )
        or data["execution_attempt_id"] != execution_attempt_id(claim, digest)
        or data["external_job_id"] != claim
        or source["external_job_id"] != claim
        or source["source_id"] != claim
        or source["task_id"] != data["task_id"]
        or result["node_id"] != data["node_id"]
        or data.get("archive_policy") is not None
        or data.get("source_status", "completed") != "completed"
        or data.get("identity_protocol", identity["schema_version"]) != identity["schema_version"]
        or data.get("model_config")
        or data.get("model_params")
        or data.get("source_sub_id") != source["source_sub_id"]
        or data["logical_experiment_id"] != "manual_sim:" + digest[:24]
        or data["status"] != "completed"
        or data["economic_validity_state"] != "VALID"
        or data["non_success_reason"] is not None
        or not data["metrics"]
        or not data["enhanced_metrics"]["daily_navs"]
        or data["factor_list"] != []
        or type(data["factor_count"]) is not int
        or data["factor_count"] != 0
        or data.get("research_valid", True) is not True
        or data.get("config_capture_complete", True) is not True
        or any(data.get(key) for key in ("config", "raw_config", "model_type", "factor_items", "factors"))
        or not isinstance(scenario, dict)
        or scenario.get("schema_version") != "manual_scenario_v1"
        or data["data_split"] != split
        or any(data["canonical_config"].get(k) != v for k, v in split.items())
        or any(
            proof["factor_list"] != []
            or proof["source_system"] != MANUAL_SIM_SOURCE_SYSTEM
            or proof["identity_protocol"] != identity["schema_version"]
            for proof in (evidence["warehouse"], evidence["in_flight"], evidence["duplicate_check"])
        )
        or evidence["duplicate_check"]["missing_identity"] != []
        or any(evidence[k]["state"] != "DISTINCT" for k in ("warehouse", "in_flight", "duplicate_check"))
    ):
        raise ValueError("manual archive admission rejected")
    # Reuse the seal verifier, including parse_identity, both proofs and the plan digest.
    _verify_bundle_payload_binding(
        {
            "manual_sim_claim_id": claim,
            "account_slot": slot,
            "auth_group_id": group,
            "manual_semantic_identity_sha256": digest,
            "config_sha256": flags["config_sha256"],
            "status": data["status"],
            "three_state": {"economic_validity_state": data["economic_validity_state"]},
            "metrics": data["metrics"],
            "daily_navs": data["enhanced_metrics"]["daily_navs"],
            "non_success_reason": data["non_success_reason"],
            "bundle_sha256": data["bundle_sha256"],
        },
        data,
    )
    return {
        "protocol": identity["schema_version"],
        "experiment_sha256": digest,
        "semantic_identity": identity,
        "bundle_sha256": data["bundle_sha256"],
        "manual_sim_claim_id": claim,
        "auth_group_id": group,
        "account_slot": slot,
        "external_run_id": archive_run_id(claim, slot),
    }
