from datetime import date

import pytest

from backend.services.strategy_package.r2719_policy import (
    BuySeat,
    EntryQuote,
    GraphPair,
    SaleHolding,
    choose_voluntary_sell_pair,
    replace_last_natural_buy,
    replace_voluntary_sell,
    take_graph_sell,
)


def test_native_buy_does_not_change_seat_budget_or_replace_existing_holding():
    buys = [BuySeat("first", "first", 0.09, 900_000), BuySeat("600362.SH", "600362.SH", 0.05, 500_000)]
    ranking = ["already_held", "too_expensive", "first", "600362.SH", "688017.SH", "better_but_later"]
    quotes = {symbol: EntryQuote(raw_price=100, minimum_shares=100) for symbol in ranking}
    quotes["too_expensive"] = EntryQuote(raw_price=10_001, minimum_shares=100)
    result = replace_last_natural_buy(
        buys, ranked_top=ranking, current_holdings={"already_held"}, spendable_cash=500_000,
        quotes=quotes, min_price=1, max_price=1000,
        seed2024_scores={"600362.SH": 0.2, "688017.SH": 0.3, "better_but_later": 0.9},
    )
    assert result == [buys[0], BuySeat("600362.SH", "688017.SH", 0.05, 500_000)]


@pytest.mark.parametrize("score", [0.2, 0.1, float("nan"), float("inf")])
def test_native_buy_keeps_original_if_first_candidate_is_not_strictly_better(score):
    buy = BuySeat("a", "a", 0.05, 50_000)
    result = replace_last_natural_buy(
        [buy], ranked_top=["a", "b", "c"], current_holdings=set(), spendable_cash=50_000,
        quotes={symbol: EntryQuote(50, 100) for symbol in "abc"}, min_price=1, max_price=1000,
        seed2024_scores={"a": 0.2, "b": score, "c": 0.9},
    )
    assert result == [buy]


def test_native_sell_requires_full_sellability_and_preserves_forced_exits():
    sells = ["forced", "lower_sell", "002842.SZ" ]
    candidate_symbols = sells + ["601208.SH", "locked", "no_quote"]
    positions = {symbol: SaleHolding(100, 100, True) for symbol in candidate_symbols}
    positions["locked"] = SaleHolding(100, 0, True)
    positions["no_quote"] = SaleHolding(100, 100, False)
    scores = dict(zip(candidate_symbols, [9.0, 1.0, 2.0, 0.5, 0.0, -1.0], strict=True))
    pair = choose_voluntary_sell_pair(
        sells, candidate_symbols, main_scores=scores, holdings=positions, forced_exits={"forced"},
    )
    assert pair == ("002842.SZ", "601208.SH")
    graph = GraphPair(((0.31668, 0.24221), (0.76716, 0.56482), (1.20939, 0.88724)), (0.56382, 0.09654))
    assert replace_voluntary_sell(sells, pair, signal_date=date(2026, 1, 7), pair_features=graph) == [
        "forced", "lower_sell", "601208.SH",
    ]


def test_original_graph_vote_handles_breadth_missing_ties_and_old_threshold():
    day = date(2026, 1, 7)
    agree = ((1.0, 0.0), (1.0, 0.0), (1.0, 0.0))
    two = ((1.0, 0.0), (1.0, 0.0), (1.0, 1.0))
    assert take_graph_sell(day, GraphPair(agree, None))
    assert take_graph_sell(day, GraphPair(agree, (0.5, 0.5)))
    assert not take_graph_sell(day, GraphPair(agree, (0.1, 0.2)))
    assert not take_graph_sell(day, GraphPair(two, None))
    assert not take_graph_sell(day, None)
    assert take_graph_sell(date(2024, 7, 26), GraphPair(two, None))
