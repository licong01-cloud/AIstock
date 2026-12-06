from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.replay_config import REPLAY_KEY, freeze_replay_account_config
from backend.services.trading_core.errors import RuntimeConfigInvalidError


def freeze(*, config=None, identity="request-one"):
    profile = {"portfolio_policy": {"topk": 10}}
    manifest = SimpleNamespace(
        package_id="role-package", manifest_sha256="1" * 64,
        source_evidence={"r2719": {"accounts": {"PAY_DATE_BEFORE_ORDERS": {"original_profile": profile}}}},
    )
    variant = SimpleNamespace(manifest_sha256=manifest.manifest_sha256, variant_config=profile,
                              variant_id="original-variant", variant_hash="2" * 64)
    return freeze_replay_account_config(
        manifest=manifest, config=config or {}, repository=SimpleNamespace(list_runtime_variants=lambda _: [variant]),
        identity={"request": identity, "program": "own-program"}, target_count=10,
    )


def test_independent_requests_never_share_an_advisory_reference_book():
    first = freeze()
    assert first == freeze()
    assert first[REPLAY_KEY]["account_id"] != freeze(identity="request-two")[REPLAY_KEY]["account_id"]
    assert first[REPLAY_KEY]["initial_cash_cny"] == 5000000
    assert first[REPLAY_KEY]["owner_scope"] == "ADVISORY"


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), float("inf"), "5000000"])
def test_invalid_capital_is_not_silently_replaced_by_default_cash(value):
    with pytest.raises(RuntimeConfigInvalidError):
        freeze(config={REPLAY_KEY: {"initial_cash_cny": value}})


@pytest.mark.parametrize("config", [
    {REPLAY_KEY: "other-account"}, {REPLAY_KEY: {"holdings": {"600000.SH": 100}}},
    {"advisory_account_decision": {"account_id": "localsim-account"}},
])
def test_manual_holdings_or_foreign_account_cannot_override_a_new_reference_book(config):
    with pytest.raises(RuntimeConfigInvalidError):
        freeze(config=config)
