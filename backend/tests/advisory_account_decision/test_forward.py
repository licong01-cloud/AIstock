from datetime import date
from types import SimpleNamespace

from backend.services.advisory_account_decision.forward import build_forward_account_list
from backend.services.advisory_program import AdvisoryCandidate
from backend.tests.advisory_account_decision.test_contracts import snapshot_data
from backend.services.advisory_account_decision.contracts import AdvisoryAccountSnapshot


def test_existing_account_sell_has_no_fabricated_reference_entry_or_return():
    data = snapshot_data()
    data["holdings"] = {
        "600000.SH": {"physical_shares": 100, "sellable_shares": 100, "prior_mark_cny": 10, "quoted": True}
    }
    snapshot = AdvisoryAccountSnapshot.model_validate(data)
    receipt = {
        "snapshot": snapshot.model_dump(mode="json"),
        "decision_method": "r2719_role_separated",
        "package_id": "pkg_role",
        "clocks": {"data_cutoff": "2026-12-01", "target_trade_date": "2026-12-02"},
        "plan": {"orders": [{"symbol": "600000.SH", "side": "SELL", "shares": 100}]},
    }
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256

    receipt["receipt_sha256"] = canonical_json_sha256(receipt)
    program = SimpleNamespace(
        package_ids=["pkg_role"], program_id="p", target_count=1, entry_price_basis="next_open_executable"
    )
    version, items = build_forward_account_list(
        receipt=receipt,
        program=program,
        binding_version_id="b",
        review_run_id="r",
        target_trade_date=date(2026, 12, 2),
        decision_as_of_trade_date=date(2026, 12, 1),
        selection_run_id="s",
        candidates=[AdvisoryCandidate("000001.SZ", 1, score=0.9)],
        active_episodes=[],
        previous_list=None,
        previous_items=[],
    )
    sold = next(item for item in items if item.symbol == "600000.SH")
    assert sold.episode_id is None and sold.entry_price is None and sold.exit_price is None
    assert sold.action == "WATCH" and sold.reason_code == "ACCOUNT_SELL_PLAN_UNTRACKED"
    assert sold.operation_advice_json["account_orders"] == receipt["plan"]["orders"]
    assert "历史收益未知" in sold.operation_advice_json["human_label"]
    assert sold.score is None and sold.rank is None
    assert version.summary_json["planned_sell_count"] == 1 and version.exited_count == 0
