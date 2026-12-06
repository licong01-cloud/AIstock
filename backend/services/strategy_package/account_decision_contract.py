"""Shared manifest contract for account-dependent, role-separated decisions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from backend.services.trading_core.errors import StrategyPackageValidationError, UnsupportedFeatureError

from .models import AlphaComponent, AlphaMode, ModelAsset, StrategyPackageManifest
from .r2719_policy import R2719_COMBINATION, R2719_ROLES


ACCOUNT_DECISION_RUNTIME_REQUIRED = "R2719_NATIVE_ACCOUNT_CONTEXT_REQUIRED"


@dataclass(frozen=True)
class AccountDecisionRole:
    component_id: str
    model: ModelAsset
    model_shape: dict[str, Any]
    factor_order: tuple[str, ...]
    factor_ids: tuple[str, ...]
    alpha158_aliases: tuple[str, ...]


def uses_account_decision(manifest: StrategyPackageManifest) -> bool:
    return manifest.alpha_combination_policy.method == R2719_COMBINATION


def require_snapshot_selection_method(manifest: StrategyPackageManifest) -> None:
    """Guard callers of the existing account-independent snapshot engine."""
    if uses_account_decision(manifest):
        raise UnsupportedFeatureError(
            "Role-separated selection requires a native account decision context",
            context={"reason_code": ACCOUNT_DECISION_RUNTIME_REQUIRED, "package_id": manifest.package_id},
        )


def account_decision_roles(manifest: StrategyPackageManifest) -> tuple[AccountDecisionRole, ...]:
    """Resolve persisted feature inputs in model order without score fusion."""
    policy = manifest.alpha_combination_policy
    native = (manifest.source_evidence or {}).get("r2719")
    roles = native.get("roles") if isinstance(native, dict) else None
    ids = [component.alpha_id for component in manifest.alpha_components]
    if (
        not uses_account_decision(manifest)
        or manifest.alpha_mode != AlphaMode.MULTI_ALPHA
        or policy.conflict_resolution != "account_order"
        or policy.weights
        or not isinstance(roles, dict)
        or set(roles) != set(R2719_ROLES)
        or sorted(ids) != sorted(R2719_ROLES)
    ):
        _invalid(manifest, "account decision policy requires the five declared roles without fusion weights")

    assets = manifest.model_asset
    if not isinstance(assets, list) or sorted(model.model_id for model in assets) != sorted(ids):
        _invalid(manifest, "account decision roles must match the package model assets")
    models = {model.model_id: model for model in assets}
    factors = {factor.factor_id: factor.factor_name for factor in manifest.factor_set}
    runtime = manifest.runtime_assets
    allowed_aliases = set(runtime.alpha158.aliases) if runtime is not None and runtime.alpha158.enabled else set()
    return tuple(
        _resolve_role(manifest, component, models[component.alpha_id], roles[component.alpha_id],
                      factors, allowed_aliases)
        for component in manifest.alpha_components
    )


def _resolve_role(
    manifest: StrategyPackageManifest,
    component: AlphaComponent,
    model: ModelAsset,
    raw: Any,
    factors: dict[str, str],
    allowed_aliases: set[str],
) -> AccountDecisionRole:
    role = component.alpha_id
    order = raw.get("feature_order") if isinstance(raw, dict) else None
    factor_ids = raw.get("factor_ids") if isinstance(raw, dict) else None
    shape = raw.get("model_shape") if isinstance(raw, dict) else None
    kind = "LSTM" if role in R2719_ROLES[:2] else "GAT"
    if (
        component.model_id != role
        or model.model_type != kind
        or not isinstance(shape, dict)
        or not isinstance(factor_ids, list)
        or factor_ids != component.factor_ids
        or any(not isinstance(item, str) or item not in factors for item in factor_ids)
        or not isinstance(order, list)
        or any(not isinstance(item, list) or len(item) != 2 or item[0] != "feature"
               or not isinstance(item[1], str) or not item[1] for item in order)
    ):
        _invalid(manifest, "account decision role lacks its bound model and factor order", component_id=role)
    names = tuple(item[1] for item in order)
    dynamic = {factors[factor_id] for factor_id in factor_ids}
    aliases = tuple(name for name in names if name not in dynamic)
    width = shape.get("num_features" if kind == "LSTM" else "d_feat")
    if (type(width) is not int or width < 1 or len(set(names)) != width or len(names) != width
            or len(dynamic) != len(factor_ids)
            or not dynamic <= set(names) or not set(aliases) <= allowed_aliases):
        _invalid(manifest, "account decision role factor order does not cover its exact inputs", component_id=role)
    return AccountDecisionRole(role, model, dict(shape), names, tuple(factor_ids), aliases)


def _invalid(manifest, message: str, **context: str) -> None:
    raise StrategyPackageValidationError(
        message, context={"package_id": manifest.package_id, "reason_code": "account_decision_role_invalid", **context},
    )
