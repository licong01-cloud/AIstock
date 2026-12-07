from datetime import date

from backend.services.advisory_account_decision.signal import select_signals
from backend.services.strategy_package.r2719_policy import GraphPair


def parameters():
    return {"topk": 10, "max_n_drop": 5, "min_n_drop": 0, "enable_dynamic_ndrop": True,
            "threshold_method": "fixed", "min_improvement": 0.01}


def test_role_membership_uses_no_cash_or_share_inputs_and_never_inherits_paused_residual():
    scores = {f"{i:06d}.SZ": 1 - i / 100 for i in range(1, 31)}
    previous = {f"{i:06d}.SZ" for i in range(6, 16)}
    plan = select_signals(scores=scores, last_buy_scores=scores, previous_symbols=previous,
        blocked_symbols={"000006.SZ"}, signal_date=date(2026, 2, 5), params=parameters(), graph_pair=lambda pair: None)
    assert len(plan.selected_symbols) == 10
    assert "000006.SZ" not in plan.selected_symbols
    assert len(plan.voluntary_sells) <= 5
    assert plan.orders == ()


def test_last_buy_model_and_graph_sell_votes_are_preserved():
    scores = {f"{i:06d}.SZ": 1 - i / 100 for i in range(1, 31)}
    previous = {f"{i:06d}.SZ" for i in range(6, 16)}
    params = {**parameters(), "max_n_drop": 2, "enable_dynamic_ndrop": False}
    # Ten ranked names, five unheld names, two buy seats: the second model
    # compares the last natural seat against the next eligible top candidate.
    last = {**scores, "000002.SZ": -1, "000003.SZ": 2}
    plain = select_signals(scores=scores, last_buy_scores=last, previous_symbols=previous,
        blocked_symbols=set(), signal_date=date(2026, 2, 5), params=params, graph_pair=lambda pair: None)
    graph = select_signals(scores=scores, last_buy_scores=last, previous_symbols=previous,
        blocked_symbols=set(), signal_date=date(2026, 2, 5), params=params,
        graph_pair=lambda pair: GraphPair(((1, 0), (1, 0), (1, 0)), None))
    assert "000003.SZ" in plain.buy_candidates and "000002.SZ" not in plain.buy_candidates
    assert plain.sell_pair is not None
    assert plain.sell_pair[0] in plain.voluntary_sells
    assert plain.sell_pair[1] in graph.voluntary_sells
    assert len(graph.selected_symbols) == len(plain.selected_symbols) == 10


def test_empty_logical_book_can_fill_ten_and_exact_retry_is_deterministic():
    scores = {f"{i:06d}.SZ": 1 / i for i in range(1, 21)}
    args = dict(scores=scores, last_buy_scores=scores, previous_symbols=set(), blocked_symbols=set(),
                signal_date=date(2026, 2, 5), params=parameters(), graph_pair=lambda pair: None)
    first, retry = select_signals(**args), select_signals(**args)
    assert first == retry
    assert len(first.selected_symbols) == 10
