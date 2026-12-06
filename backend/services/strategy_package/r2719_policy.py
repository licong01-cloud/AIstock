"""Account-dependent buy and sell decisions of the frozen R2719 policy."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
import math


R2719_COMBINATION = "r2719_role_separated"
R2719_ROLES = ("main_lstm_2026", "last_buy_lstm_2024", "sell_gat_123", "sell_gat_314", "sell_gat_2718")
R2719_BUY_START = date(2026, 1, 5)


@dataclass(frozen=True)
class EntryQuote:
    raw_price: float
    minimum_shares: int


@dataclass(frozen=True)
class BuySeat:
    original_symbol: str
    symbol: str
    weight: float
    budget_cny: float


@dataclass(frozen=True)
class SaleHolding:
    held_shares: int
    sellable_shares: int
    quoted: bool


@dataclass(frozen=True)
class GraphPair:
    residuals: tuple[tuple[float, float], tuple[float, float], tuple[float, float]]
    breadth: tuple[float, float] | None


def choose_last_buy(
    original: str,
    alternate: str | None,
    seed2024_scores: Mapping[str, float],
) -> str:
    if alternate is None or original not in seed2024_scores or alternate not in seed2024_scores:
        return original
    left, right = seed2024_scores[original], seed2024_scores[alternate]
    return alternate if math.isfinite(left) and math.isfinite(right) and right > left else original


def replace_last_natural_buy(
    seats: Sequence[BuySeat],
    *,
    ranked_top: Sequence[str],
    current_holdings: set[str],
    spendable_cash: float,
    quotes: Mapping[str, EntryQuote],
    min_price: float,
    max_price: float,
    seed2024_scores: Mapping[str, float],
) -> list[BuySeat]:
    """Preserve native buy seats and the original slot budgets after the sell stage."""

    def eligible(symbol: str, budget: float) -> bool:
        quote = quotes.get(symbol)
        return bool(
            symbol not in current_holdings
            and quote is not None
            and math.isfinite(quote.raw_price)
            and min_price <= quote.raw_price <= max_price
            and quote.minimum_shares * quote.raw_price <= min(budget, spendable_cash)
        )

    output = list(seats)
    considered = [i for i, slot in enumerate(seats)
                  if slot.budget_cny > 0 and slot.symbol in ranked_top and eligible(slot.symbol, slot.budget_cny)]
    if not considered:
        return output
    index = considered[-1]
    original = seats[index]
    initial_buys = {slot.symbol for slot in seats}
    alternate = next((symbol for symbol in ranked_top
                      if symbol not in initial_buys and eligible(symbol, original.budget_cny)), None)
    selected = choose_last_buy(original.symbol, alternate, seed2024_scores)
    output[index] = BuySeat(original.original_symbol, selected, original.weight, original.budget_cny)
    return output


def choose_voluntary_sell_pair(
    original_sells: Sequence[str],
    native_sell_candidates: Sequence[str],
    *,
    main_scores: Mapping[str, float],
    holdings: Mapping[str, SaleHolding],
    forced_exits: set[str],
) -> tuple[str, str] | None:
    """Choose the pair from native voluntary exits before sizing new buys."""

    eligible = set()
    for symbol in native_sell_candidates:
        position = holdings.get(symbol)
        if (symbol not in forced_exits and position is not None and position.quoted
                and position.held_shares > 0 and position.sellable_shares == position.held_shares):
            eligible.add(symbol)
    chosen = eligible.intersection(original_sells)
    other = eligible.difference(original_sells)
    if not chosen or not other:
        return None
    return (min(chosen, key=lambda symbol: (-main_scores[symbol], symbol)),
            min(other, key=lambda symbol: (main_scores[symbol], symbol)))


def take_graph_sell(
    signal_date: date,
    pair_features: GraphPair | None,
) -> bool:
    """Evaluate the three residual votes and the original comparable-breadth veto."""

    if pair_features is None:
        return False
    votes = sum(left > right for left, right in pair_features.residuals)
    if votes < (3 if signal_date >= date(2024, 7, 29) else 2):
        return False
    return pair_features.breadth is None or pair_features.breadth[0] >= pair_features.breadth[1]


def replace_voluntary_sell(
    original_sells: Sequence[str],
    symbol_pair: tuple[str, str] | None,
    *,
    signal_date: date,
    pair_features: GraphPair | None,
) -> list[str]:
    if symbol_pair is None or not take_graph_sell(signal_date, pair_features):
        return list(original_sells)
    original, alternate = symbol_pair
    return [alternate if symbol == original else symbol for symbol in original_sells]
