from dataclasses import replace
from datetime import date

import pytest

from backend.services.advisory_account_decision.transition import account_plan_transition
from backend.services.advisory_list_transition import (
    AdvisoryListTransitionError,
    AdvisoryTransitionCandidateV1,
    AdvisoryTransitionEpisodeV1,
    AdvisoryTransitionPolicyV1,
)
from backend.services.advisory_historical_range.canonical import canonical_json_sha256


def policy():
    return AdvisoryTransitionPolicyV1(2, 2, 4, 2, 1, 100, 100, 100, 5)


def candidate(symbol, rank, price=10):
    return AdvisoryTransitionCandidateV1(symbol, rank, 0.5, price, price)


def episode(symbol, rank=1):
    return AdvisoryTransitionEpisodeV1(
        "episode_" + symbol,
        symbol,
        date(2026, 11, 30),
        date(2026, 12, 1),
        10,
        rank,
        current_rank=rank,
        still_active_mark_price=10,
    )


def receipt(holdings, orders):
    result = {
        "snapshot": {"holdings": {s: {"physical_shares": shares} for s, shares in holdings.items()}},
        "plan": {"orders": orders},
    }
    return {**result, "receipt_sha256": canonical_json_sha256(result)}


def project(value, candidates, episodes=()):
    return account_plan_transition(
        receipt=value,
        policy=policy(),
        decision_trade_date=date(2026, 12, 1),
        candidates=candidates,
        active_episodes=episodes,
        episode_identity_allocator=lambda c: "new_" + c.symbol,
        effective_entry_date=lambda c: date(2026, 12, 2),
    )


def test_graph_chosen_sell_is_not_overridden_by_a_high_main_rank():
    value = receipt(
        {"A": 100, "B": 100},
        [{"symbol": "A", "side": "SELL", "shares": 100}, {"symbol": "C", "side": "BUY", "shares": 100}],
    )
    result = project(value, [candidate("A", 1), candidate("B", 30), candidate("C", 2)], (episode("A"), episode("B")))
    assert {(d.symbol, d.action) for d in result.decisions} == {("A", "EXIT"), ("B", "HOLD"), ("C", "ENTER")}
    assert next(d for d in result.decisions if d.symbol == "A").reason_code == "ACCOUNT_SELL_PLAN"


def test_account_hold_does_not_run_ordinary_rank_or_stop_rules_again():
    result = project(receipt({"A": 100}, []), [candidate("A", 50, price=5)], (episode("A"),))
    assert result.decisions[0].action == "HOLD"
    assert result.active_episodes[0].return_bps == -5000


def test_partial_sell_keeps_the_remaining_holding_in_the_list():
    result = project(
        receipt({"A": 200}, [{"symbol": "A", "side": "SELL", "shares": 100}]), [candidate("A", 1)], (episode("A"),)
    )
    assert result.decisions[0].action == "HOLD"
    assert not result.exited_episodes


def test_no_cash_and_no_buy_plan_do_not_create_an_entry_from_high_rank():
    result = project(receipt({}, []), [candidate("A", 1), candidate("B", 2)])
    assert {d.action for d in result.decisions} == {"WATCH"}
    assert not result.active_episodes


def test_initial_existing_account_holding_starts_a_disclosed_reference_episode():
    result = project(receipt({"A": 100}, []), [candidate("A", 1)])
    assert result.decisions[0].reason_code == "ACCOUNT_OBSERVED_HOLDING"
    assert result.active_episodes[0].evidence["price_basis"] == "RECOMMENDATION_REFERENCE_NOT_ACCOUNT_COST"


def test_a_position_missing_from_the_real_account_is_explicitly_reconciled():
    result = project(receipt({}, []), [candidate("A", 1)], (episode("A"),))
    assert result.decisions[0].action == "EXIT"
    assert result.decisions[0].reason_code == "ACCOUNT_HOLDING_ABSENT"


def test_untracked_account_sell_keeps_intent_without_fabricating_a_reference_trade():
    result = project(receipt({"A": 100}, [{"symbol": "A", "side": "SELL", "shares": 100}]), [candidate("A", 1)])
    assert len(result.decisions) == 1
    assert result.decisions[0].action == "WATCH"
    assert result.decisions[0].reason_code == "ACCOUNT_SELL_PLAN_UNTRACKED"
    assert result.decisions[0].episode is None and not result.exited_episodes


def test_missing_marks_block_reference_projection_instead_of_faking_a_fill():
    result = project(
        receipt({}, [{"symbol": "A", "side": "BUY", "shares": 100}]),
        [replace(candidate("A", 1), entry_mark=None, entry_mark_available=False)],
    )
    assert result.blocking_diagnostics == ("ADVISORY_ACCOUNT_ENTRY_MARK_UNAVAILABLE:A",)
    assert not result.active_episodes


def test_corrupt_receipt_or_oversold_quantity_is_not_published():
    value = receipt({"A": 100}, [])
    value["plan"]["orders"] = [{"symbol": "A", "side": "SELL", "shares": 200}]
    with pytest.raises(AdvisoryListTransitionError, match="hash mismatch"):
        project(value, [candidate("A", 1)])
    invalid = receipt({"A": 100}, [{"symbol": "A", "side": "SELL", "shares": 200}])
    with pytest.raises(AdvisoryListTransitionError, match="more shares"):
        project(invalid, [candidate("A", 1)])


def test_initial_unscored_holding_keeps_unknown_rank_cost_and_reference_return():
    unscored = replace(candidate("A", 3), score=None, evidence={"rank_status": "UNKNOWN_UNSCORED_ACCOUNT_HOLDING"})
    result = project(receipt({"A": 100}, []), [unscored])
    assert result.decisions[0].reason_code == "ACCOUNT_HOLD_PLAN_UNTRACKED"
    assert result.decisions[0].episode is None and not result.active_episodes


def test_existing_unscored_holding_does_not_store_a_synthetic_numeric_rank():
    unscored = replace(candidate("A", 3), score=None, evidence={"rank_status": "UNKNOWN_UNSCORED_ACCOUNT_HOLDING"})
    result = project(receipt({"A": 100}, []), [unscored], (episode("A"),))
    assert result.active_episodes[0].current_rank is None
    assert result.active_episodes[0].current_score is None


@pytest.mark.parametrize("side,shares", [("INVALID", 100), ("BUY", 0), ("BUY", 0.5), ("SELL", True)])
def test_invalid_orders_never_become_signed_quantities(side, shares):
    with pytest.raises(AdvisoryListTransitionError, match="invalid side or share"):
        project(receipt({"A": 100}, [{"symbol": "A", "side": side, "shares": shares}]), [candidate("A", 1)])
