"""Account-dependent parent orders for the role-separated R2719 strategy."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from math import floor
from typing import Literal

import numpy as np

from backend.services.trading_core.errors import RuntimeConfigInvalidError

from .r2719_policy import (
    R2719_BUY_START, BuySeat, EntryQuote, GraphPair, SaleHolding, choose_voluntary_sell_pair,
    replace_last_natural_buy, replace_voluntary_sell,
)


@dataclass(frozen=True)
class AccountDecisionHolding:
    physical_shares: int
    sellable_shares: int
    prior_mark_cny: float | None
    quoted: bool


@dataclass(frozen=True)
class AccountDecisionOrder:
    symbol: str
    side: Literal["BUY", "SELL"]
    shares: int
    reference_price_cny: float | None
    original_symbol: str
    weight: float | None = None
    budget_cny: float | None = None


@dataclass(frozen=True)
class AccountDecisionPlan:
    orders: tuple[AccountDecisionOrder, ...]
    ranked_top: tuple[str, ...]
    sell_pair: tuple[str, str] | None
    voluntary_sells: tuple[str, ...]
    buy_seats: tuple[BuySeat, ...]
    tail_buy_candidates: tuple[str, ...]
    sizing_equity_cny: float


def _dropout(
    *, ranked_top: tuple[str, ...], scores: Mapping[str, float], holdings: Mapping[str, AccountDecisionHolding],
    topk: int, params: Mapping[str, object],
) -> tuple[list[str], list[str], list[str]]:
    top = set(ranked_top)
    scored_holdings = [symbol for symbol in holdings if symbol in scores]
    sell_candidates = sorted((symbol for symbol in scored_holdings if symbol not in top), key=scores.__getitem__)
    buy_candidates = [symbol for symbol in ranked_top if symbol not in holdings]
    max_drop = int(params["max_n_drop"])
    if len(scored_holdings) < topk:
        sells = sell_candidates[:max_drop]
        slots = topk - (len(scored_holdings) - len(sells))
        return sell_candidates, sells, buy_candidates[:slots]

    limit = min(max_drop, len(sell_candidates), len(buy_candidates))
    if not params["enable_dynamic_ndrop"]:
        return sell_candidates, sell_candidates[:limit], buy_candidates[:limit]
    values = np.asarray([scores[symbol] for symbol in scored_holdings], dtype=float)
    threshold = _threshold(values, params)
    accepted = 0
    for seller, buyer in zip(sell_candidates[:limit], buy_candidates[:limit], strict=True):
        if scores[buyer] - scores[seller] <= threshold:
            break
        accepted += 1
    count = min(limit, max(accepted, int(params["min_n_drop"])))
    return sell_candidates, sell_candidates[:count], buy_candidates[:count]


def _threshold(values: np.ndarray, params: Mapping[str, object]) -> float:
    method = params["threshold_method"]
    if method == "fixed":
        return float(params["min_improvement"])
    floor_value = float(params["threshold_floor"])
    if method == "adaptive":
        return max(float(values.std()) * float(params["adaptive_multiplier"]), floor_value)
    if method == "percentile":
        low, high = np.percentile(values, (25, 75))
        return max(float(high - low) * 0.5, floor_value)
    raise RuntimeConfigInvalidError("Unsupported account decision threshold method", context={"method": str(method)})


def _weights(scores: np.ndarray, params: Mapping[str, object]) -> np.ndarray:
    if not len(scores):
        return scores
    method = params["weight_method"]
    min_weight = float(params["min_weight"])
    max_weight = float(params["max_weight"])
    ratio = float(params["max_position_ratio"])
    clip = float(params["score_clip_quantile"])
    if not (0 <= min_weight <= max_weight <= 1 and 0 < ratio <= 1 and 0 <= clip < 0.5):
        raise RuntimeConfigInvalidError("Invalid role-separated account allocation bounds")
    if clip:
        scores = np.clip(scores, *np.percentile(scores, (100 * clip, 100 * (1 - clip))))
    if method == "equal":
        values = np.ones(len(scores))
    elif method == "rank":
        values = scores.argsort().argsort() + 1.0
    elif method == "linear":
        values = scores - scores.min() + 1e-8
    elif method == "softmax":
        temperature = float(params["temperature"])
        if temperature <= 0:
            raise RuntimeConfigInvalidError("Account decision softmax temperature must be positive")
        scaled = scores / temperature
        values = np.exp(scaled - scaled.max())
    else:
        raise RuntimeConfigInvalidError("Unsupported account decision weighting", context={"method": str(method)})
    weights = values / values.sum()
    for _ in range(10):
        over = weights > max_weight
        under = (weights < min_weight) & (weights > 0)
        if not (over.any() or under.any()):
            break
        if over.any():
            excess = (weights[over] - max_weight).sum()
            weights[over] = max_weight
            free = ~over
            weights[free] += excess * weights[free] / (weights[free].sum() + 1e-12)
        if under.any():
            deficit = (min_weight - weights[under]).sum()
            weights[under] = min_weight
            free = ~over & ~under
            reduction = deficit * weights[free] / (weights[free].sum() + 1e-12)
            weights[free] = np.maximum(weights[free] - reduction, min_weight)
    weights = weights / weights.sum() * ratio
    if (weights <= max_weight).all():
        return weights

    bounded = np.zeros(len(weights))
    free = weights > 0
    remaining = min(ratio, int(free.sum()) * max_weight)
    while free.any() and remaining > 0:
        indices = np.flatnonzero(free)
        proposed = weights[free] / weights[free].sum() * remaining
        over = proposed > max_weight
        if not over.any():
            bounded[indices] = proposed
            break
        capped = indices[over]
        bounded[capped] = max_weight
        free[capped] = False
        remaining = max(0.0, remaining - len(capped) * max_weight)
    if bounded.sum() > ratio:
        bounded *= ratio / bounded.sum()
    return bounded


def build_account_decision(
    *,
    signal_date: date,
    scores: Mapping[str, float],
    ranking: tuple[str, ...],
    last_buy_scores: Mapping[str, float],
    holdings: Mapping[str, AccountDecisionHolding],
    spendable_cash_cny: float,
    receivable_value_cny: float,
    buy_quotes: Mapping[str, EntryQuote],
    forced_exits: set[str],
    sell_blocked: set[str],
    graph_pair: Callable[[tuple[str, str]], GraphPair | None],
    params: Mapping[str, object],
) -> AccountDecisionPlan:
    """Size orders from pre-decision cash and marks, with no assumed sale proceeds."""
    topk = int(params["topk"])
    if (topk < 1 or not ranking or set(ranking) != set(scores) or len(set(ranking)) != len(ranking)
            or not np.isfinite(list(scores.values())).all()
            or any(scores[left] < scores[right] for left, right in zip(ranking, ranking[1:]))):
        raise RuntimeConfigInvalidError("Account decision must have a complete ordered main signal")
    if (
        not np.isfinite((spendable_cash_cny, receivable_value_cny)).all()
        or min(spendable_cash_cny, receivable_value_cny) < 0
        or any(position.physical_shares <= 0 or not 0 <= position.sellable_shares <= position.physical_shares
               for position in holdings.values())
        or any(position.prior_mark_cny is not None
               and (not np.isfinite(position.prior_mark_cny) or position.prior_mark_cny <= 0)
               for position in holdings.values())
        or not forced_exits <= holdings.keys()
        or not sell_blocked <= holdings.keys()
    ):
        raise RuntimeConfigInvalidError("Account decision positions, cash or price facts are invalid")

    top = ranking[:topk]
    candidates, base_sells, base_buys = _dropout(
        ranked_top=top, scores=scores, holdings=holdings, topk=topk, params=params,
    )
    sellable = {
        symbol: SaleHolding(position.physical_shares, position.sellable_shares, position.quoted)
        for symbol, position in holdings.items()
    }
    pair = choose_voluntary_sell_pair(
        base_sells, candidates, main_scores=scores, holdings=sellable, forced_exits=forced_exits,
    )
    voluntary = replace_voluntary_sell(
        base_sells, pair, signal_date=signal_date, pair_features=graph_pair(pair) if pair else None,
    )
    ghost = [symbol for symbol in holdings if symbol not in scores]
    intended_sells = set(voluntary) | set(ghost)
    final_holdings = [symbol for symbol in holdings if symbol not in intended_sells] + base_buys
    weights = dict(zip(
        final_holdings, _weights(np.asarray([scores[symbol] for symbol in final_holdings]), params), strict=True,
    ))
    equity = spendable_cash_cny + receivable_value_cny + sum(
        position.physical_shares * position.prior_mark_cny
        for position in holdings.values() if position.prior_mark_cny is not None
    )
    cap = float(params["max_single_order_value"])
    buy_seats = [
        BuySeat(symbol, symbol, float(weights[symbol]), min(equity * float(weights[symbol]), cap))
        for symbol in base_buys
    ]
    min_price = float(params.get("min_trade_price", 0.5))
    max_price = float(params.get("max_trade_price", 5000.0))
    if signal_date >= R2719_BUY_START:
        buy_seats = replace_last_natural_buy(
            buy_seats, ranked_top=top, current_holdings=set(holdings), spendable_cash=spendable_cash_cny,
            quotes=buy_quotes, min_price=min_price, max_price=max_price, seed2024_scores=last_buy_scores,
        )
    sells = list(voluntary) + ghost
    extra_forced = [symbol for symbol in holdings if symbol in forced_exits and symbol not in intended_sells]
    orders = [
        AccountDecisionOrder(symbol, "SELL", holdings[symbol].sellable_shares,
                             holdings[symbol].prior_mark_cny, symbol)
        for symbol in extra_forced + sells
        if holdings[symbol].sellable_shares and symbol not in sell_blocked
    ]
    for seat in buy_seats:
        quote = buy_quotes.get(seat.symbol)
        if quote is None or not min_price <= quote.raw_price <= max_price:
            continue
        lots = floor(min(seat.budget_cny, spendable_cash_cny) / quote.raw_price / quote.minimum_shares)
        if lots > 0:
            orders.append(AccountDecisionOrder(
                seat.symbol, "BUY", lots * quote.minimum_shares, quote.raw_price,
                seat.original_symbol, seat.weight, seat.budget_cny,
            ))
    return AccountDecisionPlan(
        tuple(orders), top, pair, tuple(voluntary), tuple(buy_seats),
        tuple(symbol for symbol in ranking[topk:topk + 15] if symbol not in holdings), equity,
    )
