"""Read the two verified R2719 native account tapes as historical evidence."""

from collections import Counter
from collections.abc import Iterator, Mapping
from datetime import date
import json
from typing import Any

from backend.services.trading_core.errors import DataUnavailableError, PackageAssetInvalidError

from .r2719_policy import GraphPair, choose_last_buy, take_graph_sell


RECORDERS = {
    "PAY_DATE_BEFORE_ORDERS": "cf0c04e1026d411caf028eb7b8970a87",
    "PAY_DATE_AFTER_CLOSE": "e426bed2e5c740849f70ca4478e27deb",
}
DATASET_MANIFEST = "772112c58f959748787b939e33ec874fb0766ca921d88eddbd49c131c3b3c43d"
MAIN_END = date(2026, 10, 29)
LAST_TRADE_DAY = date(2026, 10, 30)
FIRST_TRADE_DAY = date(2026, 1, 6)

NAV = "raw_clearing_daily.jsonl"
EVENTS = "raw_clearing_events.jsonl"
PARENTS = "r1460_parent_decisions.jsonl"
SIZING = "clearing_parent_sizing.jsonl"
BUY = "research_parent_choices.jsonl"
SELL = "r2195_recursive_exit_votes.jsonl"
AUDIT = "independent_audit.json"
TAPE_NAMES = (NAV, EVENTS, PARENTS, SIZING, BUY, SELL, AUDIT)


def _rows(data: bytes) -> Iterator[dict[str, Any]]:
    for line in data.splitlines():
        yield json.loads(line)


def _daily(data: bytes, date_key: str) -> dict[date, dict[str, Any]]:
    days = {}
    for row in _rows(data):
        day = date.fromisoformat(row[date_key])
        if day in days:
            raise PackageAssetInvalidError("R2719 tape repeats a trading date", context={"date": str(day), "field": date_key})
        days[day] = row
    return days


def _verify_buy(row: dict[str, Any]) -> bool:
    a, b = row["original_marginal"], row["first_available_alternate"]
    scores = {name: value for name, value in (
        (a, row["seed2024_score_a"]), (b, row["seed2024_score_b"]),
    ) if name is not None and value is not None}
    selected = choose_last_buy(a, b, scores)
    changed = [(seat["source"], seat["name"]) for seat in row["slots"] if seat["source"] != seat["name"]]
    swapped = selected != a
    if (row["slots"][-1]["source"] != a or changed != ([(a, selected)] if swapped else [])
            or (row["status"] == "SWAPPED") != swapped):
        raise PackageAssetInvalidError("R2719 original last buy conflicts with the frozen rule", context={"date": row["trade_date"]})
    return swapped


def _verify_sell(row: dict[str, Any]) -> bool:
    residuals = row.get("graph_minus_self")
    breadth = row.get("industry", {})
    a, b = breadth.get("a"), breadth.get("b")
    graph = None
    if residuals is not None:
        if len(residuals) != 3 or sum(left > right for left, right in residuals) != row["count"]:
            raise PackageAssetInvalidError("R2719 graph vote evidence conflicts with the raw scores", context={"date": row["trade_date"]})
        graph = GraphPair(tuple(tuple(values) for values in residuals), (a, b) if a is not None and b is not None else None)
    elif row["count"] != 0:
        raise PackageAssetInvalidError("R2719 graph votes require frozen residuals", context={"date": row["trade_date"]})
    sold = take_graph_sell(date.fromisoformat(row["signal_date"]), graph)
    if row["rule_arm"] != "V" or row["swap"] != sold:
        raise PackageAssetInvalidError("R2719 original voluntary sell conflicts with the frozen rule", context={"date": row["trade_date"]})
    return sold


def validate_account_tapes(data: Mapping[str, bytes], *, clock: str, recorder: str) -> dict[str, int]:
    if recorder != RECORDERS.get(clock) or set(data) != set(TAPE_NAMES):
        raise PackageAssetInvalidError("R2719 account tape identity is incomplete")
    audit = json.loads(data[AUDIT])
    if audit.get("status") != "PASS_NATIVE_SCENARIO_ACCOUNT":
        raise PackageAssetInvalidError("R2719 account is missing a successful native audit", context={"clock": clock})

    daily = _daily(data[NAV], "date")
    parent = _daily(data[PARENTS], "trade_date")
    sizing = _daily(data[SIZING], "date")
    buys = _daily(data[BUY], "trade_date")
    sells = _daily(data[SELL], "trade_date")
    if (len(daily) != 197 or min(daily) != FIRST_TRADE_DAY or max(daily) != LAST_TRADE_DAY
            or daily.keys() != parent.keys() or daily.keys() != sizing.keys()
            or not buys.keys() <= daily.keys() or not sells.keys() <= daily.keys()):
        raise PackageAssetInvalidError("R2719 original trade dates, sizing and decisions do not line up", context={"clock": clock})

    bought = {day: row["first_available_alternate"] for day, row in buys.items() if _verify_buy(row) and day <= MAIN_END}
    count_sells = sum(_verify_sell(row) and day <= MAIN_END for day, row in sells.items())
    buy_fills = Counter()
    events = _rows(data[EVENTS])
    header = next(events, {})
    if header.get("type") != "header" or header.get("clock") != clock:
        raise PackageAssetInvalidError("R2719 original trade ledger clock does not match", context={"clock": clock})
    for row in events:
        if row["type"] == "buy":
            day = date.fromisoformat(row["at"][:10])
            if bought.get(day) == row["symbol"]:
                buy_fills[day] += int(row["shares"])
    first_swap = min(bought, default=None)
    counts = {"buy_checks": sum(day <= MAIN_END for day in buys), "buy_swaps": len(bought),
              "buy_swaps_filled": len(buy_fills), "sell_checks": sum(day <= MAIN_END for day in sells),
              "sell_swaps": count_sells}
    if (tuple(counts.values()) != (192, 73, 72, 161, 31)
            or first_swap != date(2026, 1, 12) or bought[first_swap] != "688017.SH"
            or buys[first_swap]["original_marginal"] != "600362.SH" or buys[first_swap]["signal_date"] != "2026-01-09"
            or buy_fills[first_swap] != 5200):
        raise PackageAssetInvalidError("R2719 original decisions or fills do not match the acceptance evidence", context=counts)
    return counts


def read_account_day(data: Mapping[str, bytes], *, clock: str, recorder: str, day: date) -> dict[str, Any]:
    if recorder != RECORDERS.get(clock):
        raise PackageAssetInvalidError("R2719 original recorder does not match the requested clock")
    daily = _daily(data[NAV], "date").get(day)
    if daily is None:
        raise DataUnavailableError("R2719 source has no verified original account for this date", context={"date": str(day), "clock": clock})
    return {
        "status": "ORIGINAL_ACCOUNT_READBACK",
        "clock": clock,
        "recorder": recorder,
        "date": day.isoformat(),
        "account": daily,
        "sizing_at_decision": _daily(data[SIZING], "date")[day],
        "parent_decision": _daily(data[PARENTS], "trade_date")[day],
        "last_natural_buy": _daily(data[BUY], "trade_date").get(day),
        "voluntary_sell": _daily(data[SELL], "trade_date").get(day),
        "events": [row for row in _rows(data[EVENTS]) if str(row.get("at") or "")[:10] == day.isoformat()],
    }


def original_signal_day(parent_tape: bytes, *, trade_date: date) -> date:
    row = _daily(parent_tape, "trade_date").get(trade_date)
    if row is None:
        raise DataUnavailableError("R2719 has no verified signal clock for this trade date", context={"trade_date": str(trade_date)})
    return date.fromisoformat(row["signal_date"])
