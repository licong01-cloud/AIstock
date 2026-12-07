from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.historical_book import build_historical_snapshot
from backend.services.advisory_account_decision.replay_config import REPLAY_KEY
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.tests.advisory_account_decision.test_contracts import account_binding


class Market:
    def __init__(self, **_):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def rows(self, symbols):
        return {
            s: {"open": 10, "close": 10, "pre_close": 9.9, "up_limit": 11, "down_limit": 9, "suspended": False}
            for s in symbols
        }

    def distributions(self, symbols):
        assert not symbols
        return (), canonical_json_sha256({"verified_empty_owned_positions": True})


def first_snapshot(market=Market, *, day=date(2026, 1, 5), predecessor=None, store=None):
    program = SimpleNamespace(
        runtime_config={REPLAY_KEY: {"initial_cash_cny": 5000000, "dividend_settlement": "PAY_DATE_BEFORE_ORDERS"}},
        program_config={"target_count": 1},
        selection_input_source_plan={"days": [{"decision_date": str(day)}], "plan_hash": "7" * 64},
    )
    profile = {
        "execution_policy": {
            "exchange": {"trade_unit": 100, "open_cost": 0.000095, "close_cost": 0.000595, "min_cost": 5}
        }
    }
    manifest = SimpleNamespace(
        source_evidence={"r2719": {"accounts": {"PAY_DATE_BEFORE_ORDERS": {"original_profile": profile}}}}
    )
    prepared = {
        "days": {str(day): {"main_lstm_2026": {"600000.SH": 0.9}}},
        "receipt": {"source_members": {str(day): ["600000.SH"]}},
    }
    return build_historical_snapshot(
        program=program,
        manifest=manifest,
        binding=account_binding(),
        clocks=SelectionSignalDayV1(day, day, day),
        prepared=prepared,
        predecessor=predecessor or SimpleNamespace(day_receipt_ref=None),
        artifact_store=store,
        range_run_id="own-range",
        day_run_id="own-day",
        market_factory=market,
    )


def test_first_advisory_book_is_empty_with_explicit_cash_and_clearing_without_other_ledgers():
    snapshot, state = first_snapshot()
    assert snapshot.spendable_cash_cny == 5000000 and not snapshot.holdings
    assert snapshot.corporate_actions.receivable_value_cny == 0
    assert snapshot.source_kind == "VIRTUAL_PORTFOLIO" and snapshot.owner_scope == "ADVISORY"
    assert snapshot.buy_quotes["600000.SH"].raw_price == 10
    assert snapshot.source_ledger_sha256 == canonical_json_sha256(state)
    assert state["previous_day_receipt_sha256"] is None and not state["reference_orders"]


@pytest.mark.parametrize("tampered", [False, True])
def test_legacy_snapshot_uses_native_pinned_distribution_reader(tmp_path, tampered):
    import hashlib
    import json

    from backend.services.advisory_account_decision.historical_book import HistoricalReferenceMarket
    from backend.services.trading_core.corporate_action_source import ASSET_ID, build_distribution_asset

    manifest = "7" * 64
    asset = build_distribution_asset(manifest_sha256=manifest, start=date(2026, 1, 5),
                                     end=date(2026, 1, 6), rows=[])
    content = json.dumps(asset).encode()
    path = tmp_path / "distributions.json"
    path.write_bytes(content.replace(manifest.encode(), b"8" * 64) if tampered else content)
    dataset = SimpleNamespace(root=tmp_path, consumer_scope="ADVISORY", binding={
        "files": {ASSET_ID: {"path": path.name, "size": len(content),
                              "sha256": hashlib.sha256(content).hexdigest()}},
        "profile": {"components": {"dataset_manifest_sha256": manifest}},
    })

    class NativeDistributionMarket(HistoricalReferenceMarket):
        # Only prices/session construction are supplied locally. The legacy
        # snapshot must call the real inherited method and pinned file reader.
        rows = Market.rows

        def __enter__(self):
            self.dataset = dataset
            return self

        def __exit__(self, *_):
            pass

    if tampered:
        with pytest.raises(ValueError, match="distribution component bytes differ"):
            first_snapshot(NativeDistributionMarket)
    else:
        snapshot, state = first_snapshot(NativeDistributionMarket)
        assert snapshot.spendable_cash_cny == 5000000
        assert not snapshot.holdings and not state["reference_orders"]


def test_missing_raw_mark_is_not_backfilled_with_an_unknown_price():
    class Missing(Market):
        def rows(self, symbols):
            return {s: {**r, "close": None} for s, r in super().rows(symbols).items()}

    from backend.services.trading_core.errors import DataUnavailableError

    with pytest.raises(DataUnavailableError, match="dated raw-share mark"):
        first_snapshot(Missing)


def test_next_open_book_keeps_current_t_plus_one_fact_and_projects_next_session_sellability():
    from backend.services.advisory_historical_range.canonical import canonicalize
    from backend.services.advisory_historical_range.models import HistoricalRangeArtifactRefV1

    snapshot, state = first_snapshot()
    receipt = {
        "binding": account_binding().model_dump(mode="json"),
        "snapshot": snapshot.model_dump(mode="json"),
        "clocks": SelectionSignalDayV1(date(2026, 1, 5), date(2026, 1, 5), date(2026, 1, 5)).to_dict(),
        "source_plan_sha256": "7" * 64,
        "historical_account": state,
        "plan": {"orders": [{"symbol": "600000.SH", "side": "BUY", "shares": 100}]},
    }
    receipt["receipt_sha256"] = canonical_json_sha256(receipt)
    ref = HistoricalRangeArtifactRefV1(
        artifact_kind="CANDIDATE_ARTIFACT", relative_path="candidate-artifacts/previous.json",
        producer_contract_version="v1", payload_schema_version="v1", semantic_content_hash="1" * 64,
        payload_sha256="2" * 64, file_sha256="3" * 64,
    )

    class Store:
        def load(self, value):
            if value == ref:
                return SimpleNamespace(payload={"raw_inference_receipt": {"advisory_account_decision_receipt": canonicalize(receipt)}})
            return SimpleNamespace(payload={"candidate_artifact_ref": ref.model_dump(mode="json")})

    class HeldMarket(Market):
        def distributions(self, symbols):
            assert set(symbols) == {"600000.SH"}
            return (), canonical_json_sha256({"verified_no_record_terms": True})

    current, book = first_snapshot(
        HeldMarket, day=date(2026, 1, 6),
        predecessor=SimpleNamespace(day_receipt_ref=SimpleNamespace(semantic_content_hash="4" * 64)), store=Store(),
    )
    assert book["positions"]["600000.SH"]["available_quantity"] == 0
    assert current.holdings["600000.SH"].sellable_shares == 100
    assert book["previous_day_receipt_sha256"] == "4" * 64
    assert book["reference_orders"][0]["reference_status"] == "HYPOTHETICAL_REFERENCE_ONLY"
    assert current.spendable_cash_cny == 4998995
