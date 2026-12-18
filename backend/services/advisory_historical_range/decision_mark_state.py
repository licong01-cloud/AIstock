"""Effective-dated listing state for sealed historical recommendation marks."""

from datetime import date
from typing import Any

LEGACY_MARK_STATE_QUERY = "historical_decision_mark_market_state"
EFFECTIVE_MARK_STATE_QUERY = "historical_decision_mark_market_state_effective_dates"
MARK_STATE_QUERIES = frozenset({LEGACY_MARK_STATE_QUERY, EFFECTIVE_MARK_STATE_QUERY})


def effective_mark_state(row: dict[str, Any], day: date) -> dict[str, Any]:
    listed = date.fromisoformat(str(row["list_date"])) if row.get("list_date") is not None else None
    delisted = date.fromisoformat(str(row["delist_date"])) if row.get("delist_date") is not None else None
    effective_delist = delisted if delisted is not None and delisted <= day else None
    if effective_delist is not None:
        status = "D"
    elif listed is not None and listed <= day:
        status = "L"
    else:
        status = None
    return {**row, "delist_date": effective_delist.isoformat() if effective_delist else None,
            "list_status": status}
