from copy import deepcopy
from datetime import date

import pytest

from backend.services.strategy_package.account_decision_input_identity import (
    KEY, build_database_input_identity, verify_role_input_identity,
)
from backend.services.trading_core.errors import DataUnavailableError


def capture():
    return {"start": "2026-12-01", "end": "2026-12-02", "partition_refs": [
        {"dataset": "kline_daily_raw", "trade_date": day, "data_revision": revision,
         "validation_status": "VALID", "scope_version": "full", "rule_version": "v1",
         "validation_id": "audit-before", "metadata": {"validation": {"report": "before"}}}
        for day, revision in [("2026-12-01", 100), ("2026-12-02", 101)]
    ]}


def receipt(*, pins=None, members=None, revision="a" * 64, **hashes):
    fields = {"source_routes_sha256": "1" * 64, "market_sha256": "2" * 64, "static_sha256": "3" * 64, **hashes}
    proof = build_database_input_identity(capture=capture() if pins is None else pins,
        routes_sha256=fields["source_routes_sha256"], market_sha256=fields["market_sha256"],
        static_sha256=fields["static_sha256"],
        members=members or {date(2026, 11, 30): ["600000.SH"], date(2026, 12, 2): ["600001.SH"]})
    return {"source": "DATABASE", "database_revision": revision, **fields, KEY: proof}


def test_recertification_is_not_a_data_revision_but_validation_state_is_retained():
    updated = capture()
    for row in updated["partition_refs"]:
        row.update(validation_id="audit-after", metadata={"validation": {"report": "after"}})
    before, after = receipt(), receipt(pins=updated, revision="b" * 64)
    assert before["database_revision"] != after["database_revision"]
    assert before[KEY] == after[KEY]
    verify_role_input_identity(before, after)


@pytest.mark.parametrize("field,value", [("data_revision", 102), ("validation_status", "UNKNOWN"),
                                        ("scope_version", "changed"), ("rule_version", "v2")])
def test_same_frames_cannot_hide_partition_or_authority_changes(field, value):
    changed = capture()
    changed["partition_refs"][1][field] = value
    with pytest.raises(DataUnavailableError):
        verify_role_input_identity(receipt(), receipt(pins=changed))


def test_prior_window_pit_change_is_detected_even_when_signal_day_members_match():
    changed = {date(2026, 11, 30): ["600002.SH"], date(2026, 12, 2): ["600001.SH"]}
    with pytest.raises(DataUnavailableError):
        verify_role_input_identity(receipt(), receipt(members=changed))


@pytest.mark.parametrize("field", ["source_routes_sha256", "market_sha256", "static_sha256"])
def test_changed_consumed_data_is_rejected(field):
    with pytest.raises(DataUnavailableError):
        verify_role_input_identity(receipt(), receipt(**{field: "4" * 64}))


@pytest.mark.parametrize("change", ["unknown_revision", "duplicate", "outside_window", "no_ledger"])
def test_insufficient_partition_evidence_fails_closed(change):
    pins = capture()
    if change == "unknown_revision":
        pins["partition_refs"][0]["data_revision"] = None
    elif change == "duplicate":
        pins["partition_refs"].append(deepcopy(pins["partition_refs"][0]))
    elif change == "outside_window":
        pins["partition_refs"][0]["trade_date"] = "2026-11-30"
    else:
        pins["partition_refs"] = None
    with pytest.raises(DataUnavailableError):
        receipt(pins=pins)


def test_missing_tampered_or_mixed_new_proofs_are_not_treated_as_legacy():
    base = receipt()
    for changed in ({**base, KEY: None}, {k: v for k, v in base.items() if k != KEY},
                    {**base, "market_sha256": "4" * 64}):
        with pytest.raises(DataUnavailableError):
            verify_role_input_identity(base, changed)


def test_legacy_receipts_keep_exact_revision_rule_and_do_not_guess_from_frames():
    base = {k: v for k, v in receipt().items() if k != KEY}
    verify_role_input_identity(base, dict(base))
    with pytest.raises(DataUnavailableError):
        verify_role_input_identity(base, {**base, "database_revision": "b" * 64})


def test_file_source_keeps_its_existing_separate_binding_checks():
    verify_role_input_identity({"source": "DATASET_FILES"}, {"source": "DATASET_FILES"})
    with pytest.raises(DataUnavailableError):
        verify_role_input_identity(receipt(), {"source": "DATASET_FILES"})
