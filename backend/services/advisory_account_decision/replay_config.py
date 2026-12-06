"""Freeze a new Advisory reference book, never borrow a simulation/QE account."""

from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_core.errors import RuntimeConfigInvalidError
from .contracts import AccountDecisionBinding

REPLAY_KEY = "advisory_historical_account"


def freeze_replay_account_config(*, manifest, config, repository, identity, target_count):
    raw = config.get(REPLAY_KEY)
    if raw is not None and not isinstance(raw, dict):
        raise RuntimeConfigInvalidError("Historical Advisory reference policy must be an object")
    requested = dict(raw or {})
    if requested.keys() - {"initial_cash_cny", "dividend_settlement"}:
        raise RuntimeConfigInvalidError("Historical Advisory reference policy has unsupported fields")
    clock = requested.get("dividend_settlement", "PAY_DATE_BEFORE_ORDERS")
    profile = manifest.source_evidence["r2719"]["accounts"].get(clock, {}).get("original_profile")
    if profile is None or target_count != profile["portfolio_policy"]["topk"]:
        raise RuntimeConfigInvalidError("Historical Advisory target/clock differs from the admitted account profile")
    variants = [
        v
        for v in repository.list_runtime_variants(manifest.package_id)
        if v.manifest_sha256 == manifest.manifest_sha256 and v.variant_config == profile
    ]
    if len(variants) != 1:
        raise RuntimeConfigInvalidError("Historical Advisory needs one exact current-manifest native runtime variant")
    variant = variants[0]
    cash = requested.get("initial_cash_cny", 5000000)
    if isinstance(cash, bool) or not isinstance(cash, (int, float)) or not 0 < cash < float("inf"):
        raise RuntimeConfigInvalidError("Historical Advisory requires finite positive initial reference cash")
    book_id = "advhrbook_" + canonical_json_sha256(identity)[:32]
    binding = AccountDecisionBinding(
        account_id=book_id,
        snapshot_stream_id=book_id,
        package_id=manifest.package_id,
        manifest_sha256=manifest.manifest_sha256,
        runtime_variant_id=variant.variant_id,
        runtime_variant_hash=variant.variant_hash,
    )
    if config.get("advisory_account_decision") not in (None, binding.model_dump(mode="json")):
        raise RuntimeConfigInvalidError("A new historical reference book cannot reuse a live account binding")
    return {
        **config,
        "advisory_account_decision": binding.model_dump(mode="json"),
        REPLAY_KEY: {
            "schema_version": "advisory_reference_account_policy_v1",
            "initial_cash_cny": cash,
            "dividend_settlement": clock,
            "price_basis": "NEXT_OPEN_REFERENCE_NOT_EXECUTED",
            "owner_scope": "ADVISORY",
            "account_id": book_id,
        },
    }
