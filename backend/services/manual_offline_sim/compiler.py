"""Declarative configuration compiler and zero-cost diff preview (C01)."""

from __future__ import annotations

from copy import deepcopy
from typing import Any, Mapping

from pydantic import ValidationError

from .contracts import (
    BaseRuleContractV1,
    CompiledManualPlan,
    ManualScenarioConfigV1,
    ManualSemanticIdentityV1,
    PlanDiffPreview,
    canonical_json,
    sha256_canonical,
)


FORBIDDEN_CONFIG_KEYS = frozenset(
    {
        "script",
        "code",
        "eval",
        "exec",
        "sql",
        "query_sql",
        "python_expr",
        "lambda",
        "fee_schedule",
        "commission_rate",
        "min_commission_cny",
        "stamp_tax_sell_rate",
        "transfer_fee_sh_rate",
        "transfer_fee_sz_rate",
        "vol_cap_ratio",
        "amount_cap_ratio",
        "closure_delay_sec",
        "account_feedback_delay_sec",
        "dataset_manifest_sha256",
        "upstream_selection_sha256",
        "initial_cash_cny",
        "qmt_account",
        "auto_conditional_order",
        "live_broker",
    }
)


class ManualConfigValidationError(ValueError):
    """Raised when a declarative scenario violates frozen rules or schema."""

    def __init__(self, message: str, *, reason_code: str = "MANUAL_CONFIG_INVALID") -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


def _deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    merged = deepcopy(dict(base))
    for key, value in override.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = deepcopy(value)
    return merged


def _scan_forbidden_keys(payload: Mapping[str, Any], prefix: str = "") -> None:
    for key, value in payload.items():
        lowered = str(key).strip().lower()
        path = f"{prefix}.{key}" if prefix else str(key)
        if lowered in FORBIDDEN_CONFIG_KEYS:
            raise ManualConfigValidationError(
                f"forbidden or base-contract-protected key '{path}' is not allowed in scenario config",
                reason_code="FORBIDDEN_SCENARIO_OVERRIDE",
            )
        if isinstance(value, Mapping):
            _scan_forbidden_keys(value, prefix=path)
        elif isinstance(value, list):
            for idx, item in enumerate(value):
                if isinstance(item, Mapping):
                    _scan_forbidden_keys(item, prefix=f"{path}[{idx}]")


def _diff_dicts(left: Mapping[str, Any], right: Mapping[str, Any], prefix: str = "") -> dict[str, dict[str, Any]]:
    diffs: dict[str, dict[str, Any]] = {}
    for key in sorted(set(left.keys()) | set(right.keys())):
        path = f"{prefix}.{key}" if prefix else str(key)
        lval = left.get(key)
        rval = right.get(key)
        if isinstance(lval, Mapping) and isinstance(rval, Mapping):
            diffs.update(_diff_dicts(lval, rval, prefix=path))
        elif lval != rval:
            diffs[path] = {"ref": lval, "candidate": rval}
    return diffs


class ManualPlanCompiler:
    """Compile declarative scenario configs against a frozen base contract."""

    def __init__(self, templates: Mapping[str, Mapping[str, Any]] | None = None) -> None:
        self._templates: dict[str, dict[str, Any]] = {
            str(k): deepcopy(dict(v)) for k, v in (templates or {}).items()
        }

    def register_template(self, template_id: str, raw_config: Mapping[str, Any]) -> None:
        _scan_forbidden_keys(raw_config)
        self._templates[template_id] = deepcopy(dict(raw_config))

    def resolve_raw_scenario(self, raw_scenario: Mapping[str, Any]) -> dict[str, Any]:
        _scan_forbidden_keys(raw_scenario)
        visited: list[str] = []

        def _resolve(node: Mapping[str, Any]) -> dict[str, Any]:
            _scan_forbidden_keys(node)
            parent_id = node.get("extends_template")
            if not parent_id:
                return deepcopy(dict(node))
            if parent_id in visited:
                raise ManualConfigValidationError(
                    f"cyclic template inheritance detected: {' -> '.join([*visited, str(parent_id)])}",
                    reason_code="TEMPLATE_INHERITANCE_CYCLE",
                )
            if parent_id not in self._templates:
                raise ManualConfigValidationError(
                    f"unknown template '{parent_id}'",
                    reason_code="UNKNOWN_SCENARIO_TEMPLATE",
                )
            visited.append(str(parent_id))
            parent_resolved = _resolve(self._templates[parent_id])
            visited.pop()
            merged = _deep_merge(parent_resolved, node)
            return merged

        return _resolve(raw_scenario)

    def compile(
        self,
        base_contract: BaseRuleContractV1,
        scenario: ManualScenarioConfigV1 | Mapping[str, Any],
    ) -> CompiledManualPlan:
        if isinstance(scenario, ManualScenarioConfigV1):
            scenario_model = scenario
        else:
            resolved = self.resolve_raw_scenario(scenario)
            try:
                scenario_model = ManualScenarioConfigV1.model_validate(resolved)
            except ValidationError as exc:
                raise ManualConfigValidationError(str(exc), reason_code="SCHEMA_VALIDATION_FAILED") from exc

        if scenario_model.base_contract_ref != base_contract.contract_id:
            raise ManualConfigValidationError(
                f"scenario base_contract_ref={scenario_model.base_contract_ref!r} does not match "
                f"frozen base_contract.contract_id={base_contract.contract_id!r}",
                reason_code="BASE_CONTRACT_REF_MISMATCH",
            )

        economic_scenario = scenario_model.economic_scenario_dict()
        compiled_scenario_canonical = canonical_json(economic_scenario)

        semantic_identity = ManualSemanticIdentityV1(
            dataset_manifest_sha256=base_contract.dataset_manifest_sha256,
            upstream_selection_sha256=base_contract.upstream_selection_sha256,
            date_range={
                "start": base_contract.date_start.isoformat(),
                "end": base_contract.date_end.isoformat(),
            },
            initial_cash=f"{base_contract.initial_cash_cny:.2f}",
            base_rule_contract_sha256=base_contract.base_rule_contract_sha256,
            compiled_scenario_canonical_json=compiled_scenario_canonical,
            matcher_version_sha256=base_contract.matcher_version_sha256,
            fee_schedule_version=base_contract.fee_schedule.fee_schedule_version,
            corporate_action_asset_sha256=base_contract.corporate_action_asset_sha256,
            evidence_policy_version=base_contract.evidence_policy_version,
            random_seed=base_contract.random_seed,
        )
        config_sha256 = sha256_canonical(
            {
                "base_rule_contract_sha256": base_contract.base_rule_contract_sha256,
                "compiled_scenario_canonical_json": compiled_scenario_canonical,
            }
        )
        return CompiledManualPlan(
            base_contract=base_contract,
            scenario=scenario_model,
            compiled_scenario_canonical_json=compiled_scenario_canonical,
            semantic_identity=semantic_identity,
            manual_semantic_identity_sha256=semantic_identity.manual_semantic_identity_sha256,
            config_sha256=config_sha256,
        )

    def preview_diff(
        self,
        ref_plan: CompiledManualPlan,
        candidate_plan: CompiledManualPlan,
    ) -> PlanDiffPreview:
        """Pure declarative diff preview with zero economic account consumption."""
        ref_econ = ref_plan.scenario.economic_scenario_dict()
        cand_econ = candidate_plan.scenario.economic_scenario_dict()
        changed_fields = _diff_dicts(ref_econ, cand_econ)
        return PlanDiffPreview(
            zero_economic_accounts=True,
            ref_scenario_id=ref_plan.scenario.scenario_id,
            candidate_scenario_id=candidate_plan.scenario.scenario_id,
            ref_identity_sha256=ref_plan.manual_semantic_identity_sha256,
            candidate_identity_sha256=candidate_plan.manual_semantic_identity_sha256,
            economically_identical=(
                ref_plan.manual_semantic_identity_sha256 == candidate_plan.manual_semantic_identity_sha256
            ),
            changed_fields=changed_fields,
            synthetic_preview_summary={
                "economic_accounts_consumed": 0,
                "mode_ref": ref_plan.scenario.mode,
                "mode_candidate": candidate_plan.scenario.mode,
                "changed_field_count": len(changed_fields),
                "sell_start_candidate": candidate_plan.scenario.normal_window.sell_start_time.isoformat(),
                "terminal_cutoff_candidate": candidate_plan.scenario.normal_window.terminal_cutoff_time.isoformat(),
                "early_board_enabled": candidate_plan.scenario.early_board_window.enabled,
            },
        )
