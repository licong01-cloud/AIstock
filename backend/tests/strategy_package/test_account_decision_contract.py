from types import SimpleNamespace

import pytest

from backend.services.strategy_package.account_decision_contract import (
    account_decision_roles,
    require_snapshot_selection_method,
)
from backend.services.strategy_package.asset_eligibility import StrategyPackageAssetEligibilityService
from backend.services.strategy_package.frozen_runtime_self_check import (
    FrozenRuntimeSelfCheckResult,
    attach_runtime_asset_admission,
    runtime_asset_admission_status,
)
from backend.services.strategy_package.manifest import freeze_manifest
from backend.services.strategy_package.models import StrategyPackageManifest
from backend.services.strategy_package.r2719_policy import R2719_COMBINATION, R2719_ROLES
from backend.services.strategy_package.repository import InMemoryStrategyPackageRepository
from backend.services.strategy_package.service import StrategyPackageService
from backend.services.trading_core.errors import StrategyPackageValidationError, UnsupportedFeatureError


@pytest.fixture
def manifest():
    components, models, roles = [], [], {}
    for index, role in enumerate(R2719_ROLES):
        kind = "LSTM" if index < 2 else "GAT"
        components.append({
            "alpha_id": role, "alpha_name": role, "model_id": role, "component_weight": 1.0,
            "factor_ids": ["factor-a", "factor-b"], "holding_period": "H10",
            "rebalance_frequency": "1day", "score_direction": "higher_better",
        })
        models.append({"model_id": role, "model_type": kind})
        roles[role] = {
            "factor_ids": ["factor-a", "factor-b"], "model_shape": {"num_features" if kind == "LSTM" else "d_feat": 3},
            "feature_order": [["feature", "factor_b"], ["feature", "CORD10"], ["feature", "factor_a"]],
        }
    return freeze_manifest(StrategyPackageManifest.model_validate({
        "package_id": "pkg-another-account-decision", "package_name": "Account decision package",
        "source": {"source_type": "verified_qe_replay", "source_id": "native-source"},
        "alpha_mode": "multi_alpha", "alpha_components": components,
        "alpha_combination_policy": {"method": R2719_COMBINATION, "conflict_resolution": "account_order"},
        "factor_set": [{"factor_id": "factor-a", "factor_name": "factor_a"},
                       {"factor_id": "factor-b", "factor_name": "factor_b"}],
        "model_asset": models,
        "runtime_assets": {"alpha158": {"enabled": True, "aliases": ["CORD10"], "alias_count": 1}},
        "backtest_summary": {"ic": 0.05},
        "source_evidence": {"r2719": {"roles": roles}},
    }))


def test_role_selection_projection_uses_original_order_without_fusion_weights(manifest):
    expected = ("factor_b", "CORD10", "factor_a")
    assert all(role.factor_order == expected for role in account_decision_roles(manifest))
    assert manifest.alpha_combination_policy.weights == {}
    with pytest.raises(UnsupportedFeatureError, match="native account"):
        require_snapshot_selection_method(manifest)


def test_role_shape_is_checked_without_calling_weighted_signal_admission(manifest):
    record = SimpleNamespace(
        package_id=manifest.package_id,
        manifest_sha256=manifest.manifest_sha256,
        package_status=manifest.package_status,
        current_manifest=lambda: manifest,
    )
    eligibility = StrategyPackageAssetEligibilityService().summarize(record)
    assert "multi_alpha_signal_admission_not_validated" not in eligibility.blockers
    assert "runtime_asset_admission" in eligibility.blockers
    invalid = manifest.model_copy(deep=True)
    invalid.source_evidence["r2719"]["roles"][R2719_ROLES[0]]["feature_order"][1][1] = "UNDECLARED"
    with pytest.raises(StrategyPackageValidationError, match="exact inputs"):
        account_decision_roles(invalid)


def test_role_receipt_is_invalid_after_role_order_changes(manifest):
    result = FrozenRuntimeSelfCheckResult(
        package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256,
        origin="package_asset", model_kind="account_decision", model_expected_features=15,
        dynamic_factor_count=10, alpha158_alias_count=5, factor_order_count=15,
        feature_count_delta=0, model_params_path="", model_probe_backend="test",
        leg_results={role: {"step_len": 20} for role in R2719_ROLES},
    )
    admitted = attach_runtime_asset_admission(manifest, result)
    assert runtime_asset_admission_status(admitted)[0]
    repository = InMemoryStrategyPackageRepository()
    repository.save_manifest(admitted)
    service = StrategyPackageService(repository=repository)
    local = service.paper_simulation_admission(admitted.package_id, governance_limit=0, consumer="localsim")
    legacy = service.paper_simulation_admission(admitted.package_id, governance_limit=0)
    assert local["paper_simulation_allowed"] is True
    assert legacy["blockers"] == ["R2719_NATIVE_ACCOUNT_CONTEXT_REQUIRED"]
    altered = admitted.model_copy(deep=True)
    order = altered.source_evidence["r2719"]["roles"][R2719_ROLES[0]]["feature_order"]
    order[0], order[1] = order[1], order[0]
    assert not runtime_asset_admission_status(freeze_manifest(altered))[0]
