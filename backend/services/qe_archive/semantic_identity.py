"""Versioned recipe and experiment identities for archive admission."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
import re
from typing import Any

from .models import normalize_json, sha256_json


IDENTITY_PARAM = "_qe_archive_semantic_identity"
IDENTITY_SCHEMA = "qe_archive_semantic_identity_v1"
MANUAL_SIM_IDENTITY_SCHEMA = "manual_sim_semantic_identity_v1"
_SHA256_HEX_RE = re.compile(r"^[a-f0-9]{64}$")


@dataclass(frozen=True)
class SemanticIdentity:
    recipe: dict[str, Any]
    experiment: dict[str, Any]
    missing: tuple[str, ...]

    @property
    def recipe_sha256(self) -> str | None:
        return sha256_json(self.recipe) if self.recipe else None

    @property
    def experiment_sha256(self) -> str | None:
        return sha256_json(self.experiment) if not self.missing else None


def _is_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _valid_date_range(value: Mapping[str, Any]) -> bool:
    try:
        start, end = date.fromisoformat(value["start"]), date.fromisoformat(value["end"])
    except (KeyError, TypeError, ValueError):
        return False
    return start <= end


def capture_identity(
    params: Mapping[str, Any], factor_names: Sequence[str], model_id: str | None, data_split: Mapping[str, Any],
) -> dict[str, Any]:
    """Freeze resolved runtime fields. A release name or an empty recipe never supplies missing evidence."""
    flags = _mapping(params.get("runtime_flags") or params.get("custom_params"))
    evidence = {**flags, **params}
    declared = _mapping(evidence.get(IDENTITY_PARAM))
    spec = dict(declared) if declared else {
        "schema_version": IDENTITY_SCHEMA, "factor_list": list(factor_names),
        **{key: evidence.get(key) for key in
           ("factor_versions", "recipe_config", "config", "pit", "dates", "model", "account", "execution")},
    }
    if not declared:
        spec["config_capture_complete"] = evidence.get("config_capture_complete", True) is True
    if evidence.get("config_capture_complete") is False:
        spec["config_capture_complete"] = False

    def bind(section: str, key: str, actual: Any) -> None:
        if actual is None:
            return
        block = dict(_mapping(spec.get(section)))
        if key in block and block[key] != actual:
            raise ValueError(f"{section}.{key}")
        block[key] = actual
        spec[section] = block

    if declared and declared.get("factor_list") is None and not factor_names:
        spec["factor_list"] = []
    if spec.get("factor_list") != list(factor_names):
        raise ValueError("factor_list")
    bind("model", "id", model_id)
    bind("model", "seed", evidence.get("random_seed", evidence.get("seed")))
    bind("model", "version", evidence.get("model_version"))
    bind("dates", "start", data_split.get("backtest_start") or data_split.get("test_start"))
    bind("dates", "end", data_split.get("backtest_end") or data_split.get("test_end"))
    bind("execution", "algorithm", evidence.get("execution_algo"))
    bind("account", "initial_cash", evidence.get("initial_cash"))
    bind("pit", "snapshot_id", evidence.get("snapshot_id"))
    bind("pit", "policy_version", evidence.get("pit_policy_version"))
    for key in ("topk", "n_drop", "freq", "label_horizon", "execution_algo_params"):
        bind("config", key, evidence.get(key))
    for key in ("pit", "account", "execution", "model", "config", "factor_versions", "recipe_config", "dates"):
        for name, value in _mapping(evidence.get(key)).items():
            bind(key, name, value)
    if declared and not all(name in declared for name in ("schema_version", "factor_list", "config_capture_complete")):
        spec["config_capture_complete"] = False
    if parse_identity(spec).missing:
        spec["config_capture_complete"] = False
    return spec


def _is_sha256_hex(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA256_HEX_RE.fullmatch(value))


def _is_positive_decimal(value: Any) -> bool:
    if isinstance(value, bool) or value is None:
        return False
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return False
    return dec.is_finite() and dec > 0


def _parse_manual_sim_identity(value: Mapping[str, Any]) -> SemanticIdentity:
    """Parse factorless manual_sim_semantic_identity_v1 strictly (v1.3 Section 4.9)."""
    missing: list[str] = []
    if value.get("schema_version") != MANUAL_SIM_IDENTITY_SCHEMA:
        missing.append("schema_version")
    if value.get("config_capture_complete") is not True:
        missing.append("config_capture_complete")

    factors = value.get("factor_list")
    if not isinstance(factors, list) or len(factors) != 0:
        missing.append("factor_list")

    for sha_field in (
        "dataset_manifest_sha256",
        "upstream_selection_sha256",
        "base_rule_contract_sha256",
        "matcher_version_sha256",
        "corporate_action_asset_sha256",
    ):
        if not _is_sha256_hex(value.get(sha_field)):
            missing.append(sha_field)

    date_range = _mapping(value.get("date_range"))
    if not _valid_date_range(date_range):
        missing.append("date_range")

    if not _is_positive_decimal(value.get("initial_cash")):
        missing.append("initial_cash")

    scenario_canonical = value.get("compiled_scenario_canonical_json")
    if not (
        (_is_text(scenario_canonical))
        or (isinstance(scenario_canonical, Mapping) and bool(scenario_canonical))
    ):
        missing.append("compiled_scenario_canonical_json")

    if not _is_text(value.get("fee_schedule_version")):
        missing.append("fee_schedule_version")
    if not _is_text(value.get("evidence_policy_version")):
        missing.append("evidence_policy_version")
    if type(value.get("random_seed")) is not int:
        missing.append("random_seed")

    recipe: dict[str, Any] = {}
    if _is_sha256_hex(value.get("base_rule_contract_sha256")) and not missing:
        recipe = normalize_json(
            {
                "schema_version": MANUAL_SIM_IDENTITY_SCHEMA,
                "base_rule_contract_sha256": value["base_rule_contract_sha256"],
            }
        )

    experiment = normalize_json(
        {
            "schema_version": MANUAL_SIM_IDENTITY_SCHEMA,
            "config_capture_complete": value.get("config_capture_complete"),
            "factor_list": factors if isinstance(factors, list) else [],
            "dataset_manifest_sha256": value.get("dataset_manifest_sha256"),
            "upstream_selection_sha256": value.get("upstream_selection_sha256"),
            "date_range": date_range,
            "initial_cash": value.get("initial_cash"),
            "base_rule_contract_sha256": value.get("base_rule_contract_sha256"),
            "compiled_scenario_canonical_json": scenario_canonical,
            "matcher_version_sha256": value.get("matcher_version_sha256"),
            "fee_schedule_version": value.get("fee_schedule_version"),
            "corporate_action_asset_sha256": value.get("corporate_action_asset_sha256"),
            "evidence_policy_version": value.get("evidence_policy_version"),
            "random_seed": value.get("random_seed"),
        }
    )
    return SemanticIdentity(recipe, experiment, tuple(dict.fromkeys(missing)))


def parse_identity(value: Mapping[str, Any]) -> SemanticIdentity:
    """Require independently captured version information before exact comparison."""

    if value.get("schema_version") == MANUAL_SIM_IDENTITY_SCHEMA:
        return _parse_manual_sim_identity(value)

    missing = []
    if value.get("schema_version") != IDENTITY_SCHEMA:
        missing.append("schema_version")
    if value.get("config_capture_complete") is not True:
        missing.append("config_capture_complete")

    factors = value.get("factor_list")
    versions = _mapping(value.get("factor_versions"))
    factor_definitions = []
    if not isinstance(factors, list) or not factors or not all(_is_text(name) for name in factors):
        missing.append("factor_list")
    else:
        for name in factors:
            definition = _mapping(versions.get(name))
            if not _is_text(definition.get("mechanism")) or not _is_text(definition.get("version")):
                missing.append(f"factor_versions.{name}")
            else:
                factor_definitions.append({
                    "name": name, "mechanism": definition["mechanism"], "version": definition["version"],
                })

    recipe = {}
    recipe_config = _mapping(value.get("recipe_config"))
    if not recipe_config:
        missing.append("recipe_config")
    if recipe_config and not missing:
        recipe = normalize_json({
            "schema_version": IDENTITY_SCHEMA,
            "ordered_factors": factor_definitions,
            "recipe_config": recipe_config,
        })

    config = _mapping(value.get("config"))
    if not config:
        missing.append("config")
    pit = _mapping(value.get("pit"))
    if not _is_text(pit.get("snapshot_id")) or not _is_text(pit.get("policy_version")):
        missing.append("pit")
    dates = _mapping(value.get("dates"))
    if not _valid_date_range(dates):
        missing.append("dates")
    model = _mapping(value.get("model"))
    if not _is_text(model.get("id")) or not _is_text(model.get("version")) or type(model.get("seed")) is not int:
        missing.append("model")
    account = _mapping(value.get("account"))
    if not _is_text(account.get("rule_version")):
        missing.append("account")
    execution = _mapping(value.get("execution"))
    if not _is_text(execution.get("algorithm")) or not _is_text(execution.get("version")):
        missing.append("execution")

    experiment = normalize_json({
        "schema_version": IDENTITY_SCHEMA,
        "recipe": recipe,
        "config": config,
        "pit": pit,
        "dates": dates,
        "model": model,
        "account": account,
        "execution": execution,
    })
    return SemanticIdentity(recipe, experiment, tuple(dict.fromkeys(missing)))


def _diff_fields(left: Mapping[str, Any], right: Mapping[str, Any]) -> list[str]:
    def compare(prefix: str, a: Any, b: Any) -> list[str]:
        if isinstance(a, Mapping) and isinstance(b, Mapping):
            return [
                diff for field in sorted(a.keys() | b.keys())
                for diff in compare(f"{prefix}.{field}" if prefix else field, a.get(field), b.get(field))
            ]
        return [prefix] if a != b else []

    return compare("", left, right)


def decide_duplicate(
    identity: SemanticIdentity, candidates: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """Return actionable duplicate states with exact owner pointers."""

    result = {
        "identity_sha256": identity.experiment_sha256,
        "recipe_sha256": identity.recipe_sha256,
        "missing_identity": list(identity.missing),
    }
    if identity.missing:
        return {**result, "state": "IDENTITY_INCOMPLETE"}

    exact = []
    near = []
    needs_evidence = []
    identity_schema = identity.experiment.get("schema_version")
    is_manual_sim = identity_schema == MANUAL_SIM_IDENTITY_SCHEMA
    factor_names = (
        []
        if is_manual_sim
        else [item["name"] for item in identity.recipe["ordered_factors"]]
    )
    for row in candidates:
        raw_cand = _mapping(row.get("identity"))
        cand_schema = raw_cand.get("schema_version")
        if is_manual_sim and cand_schema != MANUAL_SIM_IDENTITY_SCHEMA:
            continue
        if not is_manual_sim and cand_schema == MANUAL_SIM_IDENTITY_SCHEMA:
            continue
        candidate = parse_identity(raw_cand)
        if candidate.missing:
            if not is_manual_sim and row.get("legacy_factors") == factor_names:
                needs_evidence.append(row)
            elif is_manual_sim:
                needs_evidence.append(row)
            continue
        if candidate.experiment_sha256 == identity.experiment_sha256:
            if row["channel"] == "IN_FLIGHT":
                exact.append((1, "IN_FLIGHT_FOLLOW", row))
            elif row.get("readback_verified") is True:
                exact.append((0, "EXACT_REUSE", row))
            else:
                needs_evidence.append(row)
            continue
        differences = _diff_fields(identity.experiment, candidate.experiment)
        near.append((len(differences), str(row["record_id"]), differences, row))

    if exact:
        _, state, match = min(exact, key=lambda item: (item[0], str(item[2]["record_id"])))
        return {**result, "state": state, "reference": match["record_id"], "channel": match["channel"]}
    if needs_evidence:
        row = min(needs_evidence, key=lambda item: str(item["record_id"]))
        return {**result, "state": "IDENTITY_INCOMPLETE", "reference": row["record_id"],
                "channel": row["channel"], "missing_identity": ["candidate_identity_or_readback"]}
    if near:
        _, record, differences, row = min(near, key=lambda item: (item[0], item[1]))
        return {**result, "state": "NEAR_MATCH", "reference": record, "channel": row["channel"],
                "differences": differences}
    return {**result, "state": "NO_MATCH"}
