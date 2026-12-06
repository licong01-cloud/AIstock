from datetime import date

import pytest

from backend.services.strategy_package.r2719_account_decision import AccountDecisionHolding, build_account_decision
from backend.services.strategy_package.r2719_graph_inputs import (
    FiveDayIndustryBreadth, GraphIndustryVocabulary, IndustryPeer, graph_pair,
)
from backend.services.strategy_package.r2719_policy import EntryQuote, GraphPair
from backend.services.trading_core.errors import DataUnavailableError


def test_role_decision_recalculates_buy_budget_after_voluntary_sell_swap():
    params = {
        "topk": 2, "max_n_drop": 1, "min_n_drop": 0, "enable_dynamic_ndrop": True,
        "threshold_method": "adaptive", "adaptive_multiplier": 0.5, "threshold_floor": 0.005,
        "weight_method": "softmax", "temperature": 1.0, "min_weight": 0.005, "max_weight": 0.6,
        "max_position_ratio": 0.95, "score_clip_quantile": 0.0, "max_single_order_value": 5_000_000,
    }
    quotes = {symbol: EntryQuote(4.0, 100) for symbol in ("C", "D")}
    holdings = {"A": AccountDecisionHolding(100, 100, 10.0, True),
                "B": AccountDecisionHolding(100, 100, 10.0, True)}
    supplied_pairs = []

    def read_graph(pair):
        supplied_pairs.append(pair)
        return GraphPair(((2.0, 1.0), (2.0, 1.0), (2.0, 1.0)), (0.1, 0.0))

    plan = build_account_decision(
        signal_date=date(2026, 1, 7), scores={"C": 0.8, "D": 0.7, "A": 0.6, "B": 0.4},
        ranking=("C", "D", "A", "B"), last_buy_scores={"C": 0.1, "D": 0.2}, holdings=holdings,
        spendable_cash_cny=450.0, receivable_value_cny=100.0, buy_quotes=quotes, forced_exits=set(),
        sell_blocked=set(), graph_pair=read_graph, params=params,
    )
    assert supplied_pairs == [("B", "A")]
    assert plan.voluntary_sells == ("A",)
    assert plan.sizing_equity_cny == 2550.0
    sell, buy = plan.orders
    assert (sell.symbol, sell.side, sell.shares) == ("A", "SELL", 100)
    assert (buy.original_symbol, buy.symbol, buy.side, buy.shares) == ("C", "D", "BUY", 100)
    assert buy.budget_cny > 450.0


def test_cold_start_does_not_evaluate_graph_inputs():
    plan = build_account_decision(
        signal_date=date(2025, 12, 31), scores={"A": 1.0}, ranking=("A",), last_buy_scores={}, holdings={},
        spendable_cash_cny=10_000, receivable_value_cny=0, buy_quotes={"A": EntryQuote(10.0, 100)},
        forced_exits=set(), sell_blocked=set(), graph_pair=lambda pair: pytest.fail(f"Unexpected graph pair {pair}"),
        params={"topk": 1, "max_n_drop": 1, "weight_method": "equal", "min_weight": 0.0, "max_weight": 1.0,
                "max_position_ratio": 0.9, "score_clip_quantile": 0, "max_single_order_value": 10_000},
    )
    assert plan.sell_pair is None
    assert [(order.symbol, order.side, order.shares) for order in plan.orders] == [("A", "BUY", 900)]


def test_industry_breadth_excludes_both_candidates_on_each_day():
    peers = {f"L{i}": IndustryPeer("left", True, 100.0, 25.0) for i in range(10)}
    peers.update({f"R{i}": IndustryPeer("right", True, 100.0, 50.0) for i in range(10)})
    peers.update(A=IndustryPeer("left", True, 5000.0, 5000.0), B=IndustryPeer("right", True, 4000.0, -4000.0))
    history = [dict(peers) for _ in range(5)]
    breadth = FiveDayIndustryBreadth(history)
    pair = graph_pair(pair=("A", "B"), residuals={"A": (1.0, 2.0, 3.0), "B": (0.0, 0.0, 0.0)}, breadth=breadth)
    assert pair is not None and pair.breadth == (0.25, 0.5)
    assert graph_pair(pair=("A", "missing"), residuals={"A": (1.0, 2.0, 3.0)}, breadth=breadth) is None
    history[1]["L0"] = IndustryPeer("left", True, None, None)
    assert FiveDayIndustryBreadth(history).compare(("A", "B")) is None


def test_industry_embeddings_preserve_the_fitted_id_and_missing_class():
    weights = "a" * 64
    codes = {"801011.SI": 68, "801012.SI": 11}
    vocabulary = GraphIndustryVocabulary(weights, 200, codes)
    codes["801012.SI"] = 1
    assert vocabulary.project(["801012.SI", None, "801011.SI"], model_sha256=weights).tolist() == [11, 200, 68]
    with pytest.raises(DataUnavailableError, match="different model state"):
        vocabulary.project(["801011.SI"], model_sha256="b" * 64)
    with pytest.raises(DataUnavailableError, match="outside the fitted model vocabulary"):
        vocabulary.project(["809999.SI"], model_sha256=weights)
