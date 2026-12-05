from datetime import date

import pytest
from pydantic import ValidationError

from backend.services.advisory_account_decision.contracts import (
    AccountDecisionBinding,
    AdvisoryAccountSnapshot,
    require_account_binding,
)
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError


def snapshot_data():
    return {
        "owner_scope": "ADVISORY",
        "source_kind": "VIRTUAL_PORTFOLIO",
        "source_snapshot_id": "dev-owned-ledger-1",
        "source_ledger_sha256": "1" * 64,
        "account_id": "dev-advisory-account",
        "snapshot_stream_id": "test-stream",
        "package_id": "pkg_role",
        "manifest_sha256": "2" * 64,
        "decision_date": "2026-12-01",
        "data_cutoff": "2026-12-01",
        "target_trade_date": "2026-12-02",
        "state_as_of": "2026-12-01T15:00:00+08:00",
        "spendable_cash_cny": 5000000,
        "corporate_actions": {
            "status": "RECONCILED",
            "receivable_value_cny": 0,
            "source_receipt_sha256": "3" * 64,
            "as_of_trade_date": "2026-12-01",
        },
        "holdings": {},
        "buy_quotes": {},
        "buy_blocked": {},
        "sell_blocked": {},
        "forced_exits": {},
    }


def account_binding():
    return AccountDecisionBinding(
        account_id="dev-advisory-account",
        snapshot_stream_id="test-stream",
        package_id="pkg_role",
        manifest_sha256="2" * 64,
        runtime_variant_id="variant_1",
        runtime_variant_hash="4" * 64,
    )


def test_same_account_facts_have_stable_content_identity():
    first = AdvisoryAccountSnapshot.model_validate(snapshot_data())
    assert AdvisoryAccountSnapshot.model_validate(first.model_dump(mode="json")) == first
    assert first.snapshot_sha256 is not None
    first.require_binding(
        account_binding(), SelectionSignalDayV1(date(2026, 12, 1), date(2026, 12, 1), date(2026, 12, 2))
    )


@pytest.mark.parametrize("field", ["spendable_cash_cny", "corporate_actions", "holdings", "source_ledger_sha256"])
def test_account_state_must_never_be_fabricated_from_missing_fields(field):
    data = snapshot_data()
    del data[field]
    with pytest.raises(ValidationError):
        AdvisoryAccountSnapshot.model_validate(data)


def test_missing_receivables_are_not_treated_as_zero():
    data = snapshot_data()
    del data["corporate_actions"]["receivable_value_cny"]
    with pytest.raises(ValidationError):
        AdvisoryAccountSnapshot.model_validate(data)


@pytest.mark.parametrize(
    "change",
    [
        {"spendable_cash_cny": -1},
        {"spendable_cash_cny": float("nan")},
        {"owner_scope": "LOCALSIM"},
        {"state_as_of": "2026-12-02T10:00:00+08:00"},
        {"state_as_of": "2026-12-01T15:00:00"},
        {"state_as_of": "2026-11-30T15:00:00+08:00"},
    ],
)
def test_wrong_scope_future_stale_or_invalid_account_facts_are_rejected(change):
    with pytest.raises(ValidationError):
        AdvisoryAccountSnapshot.model_validate({**snapshot_data(), **change})


def test_changed_cash_cannot_keep_an_old_receipt_hash():
    value = AdvisoryAccountSnapshot.model_validate(snapshot_data()).model_dump(mode="json")
    value["spendable_cash_cny"] -= 10
    with pytest.raises(ValidationError, match="content hash"):
        AdvisoryAccountSnapshot.model_validate(value)


def test_corporate_action_clock_must_match_signal_clock():
    data = snapshot_data()
    data["corporate_actions"]["as_of_trade_date"] = "2026-11-30"
    with pytest.raises(ValidationError):
        AdvisoryAccountSnapshot.model_validate(data)


def test_t_plus_one_sellable_and_identity_are_checked():
    data = snapshot_data()
    data["holdings"] = {
        "600000.SH": {"physical_shares": 100, "sellable_shares": 200, "prior_mark_cny": 10, "quoted": True}
    }
    with pytest.raises(ValidationError):
        AdvisoryAccountSnapshot.model_validate(data)
    snapshot = AdvisoryAccountSnapshot.model_validate(snapshot_data())
    with pytest.raises(DataUnavailableError):
        snapshot.require_binding(
            account_binding().model_copy(update={"account_id": "other"}),
            SelectionSignalDayV1(date(2026, 12, 1), date(2026, 12, 1), date(2026, 12, 2)),
        )


def test_role_consumers_require_an_explicit_account_binding():
    with pytest.raises(DataUnavailableError) as error:
        require_account_binding({})
    assert error.value.context["reason_code"] == "ADVISORY_ACCOUNT_BINDING_REQUIRED"


def test_invalid_or_blank_account_binding_has_a_typed_domain_failure():
    for value in [{}, {**account_binding().model_dump(mode="json"), "account_id": " "}]:
        with pytest.raises(RuntimeConfigInvalidError) as error:
            require_account_binding({"advisory_account_decision": value})
        assert error.value.context["reason_code"] == "ADVISORY_ACCOUNT_BINDING_INVALID"
