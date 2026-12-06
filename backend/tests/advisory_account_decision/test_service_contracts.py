"""Adapter guards independent of the not-yet-delivered shared model implementation."""

from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError


CLOCK = SelectionSignalDayV1(date(2026, 12, 1), date(2026, 12, 1), date(2026, 12, 2))


def test_role_prepare_closes_actual_routes_and_clock_before_reusing_output(monkeypatch):
    route = {"source": "DATABASE", "file_binding_hash": None, "data_cutoff": "2026-12-01"}
    monkeypatch.setattr(sources, "resolve_prediction_source", lambda *_: route)
    result = {
        "days": {"2026-12-01": {}},
        "receipt": {
            "source": "DATABASE",
            "file_binding_hash": None,
            "source_routes_sha256": sources.digest([route]),
            "phase": "lstm",
            "database_revision": "1" * 64,
        },
    }
    worker = SimpleNamespace(run_roles=lambda **_: result)
    service = AdvisoryAccountDecisionService(package_repository=object(), snapshots=object(), worker=worker)
    prepared = service.prepare(
        manifest=SimpleNamespace(manifest_sha256="2" * 64), source_plan={"plan_hash": "3" * 64}, clocks=(CLOCK,)
    )
    assert prepared["advisory_prediction_binding"]["clocks"] == [CLOCK.to_dict()]
    result["receipt"]["source_routes_sha256"] = "4" * 64
    with pytest.raises(DataUnavailableError, match="sealed source routes"):
        service.prepare(
            manifest=SimpleNamespace(manifest_sha256="2" * 64), source_plan={"plan_hash": "3" * 64}, clocks=(CLOCK,)
        )


@pytest.mark.parametrize(
    "change",
    [
        {"source": "DATASET_FILES"},
        {"database_revision": None},
        {"phase": "graph"},
        {"file_binding_hash": "1" * 64},
    ],
)
def test_wrong_role_source_cannot_be_claimed_as_the_sealed_database_plan(monkeypatch, change):
    route = {"source": "DATABASE", "file_binding_hash": None}
    monkeypatch.setattr(sources, "resolve_prediction_source", lambda *_: route)
    receipt = {
        "source": "DATABASE",
        "file_binding_hash": None,
        "source_routes_sha256": sources.digest([route]),
        "phase": "lstm",
        "database_revision": "2" * 64,
        **change,
    }
    with pytest.raises(DataUnavailableError):
        AdvisoryAccountDecisionService._verify_input_receipt({"receipt": receipt}, {}, (CLOCK,), phase="lstm")


@pytest.mark.parametrize(
    "config",
    [
        {
            "runtime_profile": {
                "hmm": {"enabled": True, "model_snapshot_id": "configured-model", "signal_preset": "base"}
            }
        },
        {"runtime_profile": {"risk_policy": {"enabled": True}}},
        {"runtime_profile": {"selection": {"top_k": 10}}},
        {"universe_selection": {"mode": "stock_universe", "pool_ids": ["extra-pool"]}},
    ],
)
def test_account_policy_never_silently_ignores_a_different_configured_overlay(config):
    with pytest.raises(RuntimeConfigInvalidError):
        AdvisoryAccountDecisionService._require_native_profile(config, 20)


def test_native_profile_uses_original_target_and_does_not_require_an_extra_opt_in():
    AdvisoryAccountDecisionService._require_native_profile({}, 20)


def test_historical_snapshot_and_receipt_remain_verifiable_after_real_cas_normalization():
    from backend.services.advisory_historical_range.canonical import canonicalize, canonical_json_sha256
    from backend.tests.advisory_account_decision.test_contracts import account_binding, snapshot_data
    from backend.services.advisory_account_decision.contracts import AdvisoryAccountSnapshot

    state = {
        "account_id": "dev-advisory-account",
        "range_run_id": "own-range",
        "day_run_id": "own-day",
        "source_plan_sha256": "5" * 64,
        "decision_date": "2026-12-01",
        "cash_cny": "1000.0000000000006",
        "positions": {},
        "last_marks": {"600000.SH": 10.0},
    }
    raw = {
        **snapshot_data(),
        "source_snapshot_id": "own-day",
        "spendable_cash_cny": 1000.0000000000006,
        "source_ledger_sha256": canonical_json_sha256(state),
    }
    snapshot = AdvisoryAccountSnapshot.model_validate(raw)
    receipt = {
        "binding": account_binding().model_dump(mode="json"),
        "clocks": CLOCK.to_dict(),
        "snapshot": snapshot.model_dump(mode="json"),
        "source_plan_sha256": "5" * 64,
        "historical_account": state,
        "plan": {"sizing_equity_cny": 1000.0000000000006},
    }
    receipt["receipt_sha256"] = canonical_json_sha256(receipt)
    stored = canonicalize(receipt)
    assert stored["plan"]["sizing_equity_cny"] != receipt["plan"]["sizing_equity_cny"]
    service = AdvisoryAccountDecisionService(package_repository=object(), snapshots=object())
    loaded = service.verify_receipt(stored)
    assert loaded.snapshot_sha256 == snapshot.snapshot_sha256
