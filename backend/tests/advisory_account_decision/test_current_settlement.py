"""Project native plans through the actual current Advisory review wrapper."""

from types import SimpleNamespace

from backend.services.advisory_program import AdvisoryCandidate, AdvisoryProgramService
from backend.tests.test_advisory_program_transition_parity import _DAY, _episode, _program
from backend.tests.advisory_account_decision.test_transition import receipt


def native_receipt(holdings, orders):
    from backend.services.strategy_package.runtime_variant import canonical_json_sha256

    value = receipt(holdings, orders)
    value["snapshot"].update(account_id="unit-advisory-account", snapshot_sha256="1" * 64)
    value["receipt_sha256"] = canonical_json_sha256({k: v for k, v in value.items() if k != "receipt_sha256"})
    return value


def evaluate(value, candidates, episodes=()):
    service = AdvisoryProgramService(
        repository=SimpleNamespace(),
        selection_service=SimpleNamespace(),
        calendar_provider=SimpleNamespace(),
        symbol_name_resolver=SimpleNamespace(),
    )
    return service._evaluate_review(
        program=_program(),
        trade_date=_DAY,
        candidates=candidates,
        market_by_symbol={},
        active_episodes=list(episodes),
        preview=False,
        account_decision_receipt=value,
    )


def test_current_native_entry_keeps_order_reason_and_reference_disclosure():
    symbol = "000001.SZ"
    result = evaluate(
        native_receipt({}, [{"symbol": symbol, "side": "BUY", "shares": 100}]),
        [AdvisoryCandidate(symbol=symbol, rank=1, score=0.9, signal_close=10)],
    )
    assert result.review_status == "SUCCEEDED"
    decision = result.decisions[0]
    assert decision.action == "ENTER" and decision.reason_code == "ACCOUNT_BUY_PLAN"
    assert decision.operation_advice_json["account_orders"][0]["shares"] == 100
    assert (
        result.active_pool[0].evidence_json["account_decision"]["price_basis"]
        == "RECOMMENDATION_REFERENCE_NOT_ACCOUNT_COST"
    )


def test_current_native_missing_target_mark_waits_instead_of_fabricating_entry():
    symbol = "000001.SZ"
    result = evaluate(
        native_receipt({}, [{"symbol": symbol, "side": "BUY", "shares": 100}]),
        [AdvisoryCandidate(symbol=symbol, rank=1, score=0.9)],
    )
    assert result.review_status == "WAITING_DATA"
    assert result.decisions[0].action == "WAITING" and not result.active_pool


def test_current_native_hold_keeps_unknown_model_rank_in_public_decision_and_episode():
    old = _episode()
    result = evaluate(
        native_receipt({old.symbol: 100}, []),
        [
            AdvisoryCandidate(
                symbol=old.symbol,
                rank=2,
                signal_close=10.5,
                component_scores={"rank_status": "UNKNOWN_UNSCORED_ACCOUNT_HOLDING"},
            )
        ],
        (old,),
    )
    assert result.decisions[0].action == "HOLD" and result.decisions[0].rank is None
    assert result.active_pool[0].current_rank is None


def test_missing_mark_on_existing_native_hold_remains_waiting_with_existing_reference():
    old = _episode()
    result = evaluate(
        native_receipt({old.symbol: 100}, []), [AdvisoryCandidate(symbol=old.symbol, rank=1, score=0.9)], (old,)
    )
    assert result.review_status == "WAITING_DATA" and result.decisions[0].action == "WAITING"
    assert result.active_pool[0].entry_price == old.entry_price
