"""Read-only symbol/date indexing without financial rounding or fill rules."""
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date
from typing import Any, Iterable


@dataclass(frozen=True)
class MarketPath:
    dates: tuple[date, ...]
    rows: tuple[tuple[Any, ...], ...]

    @classmethod
    def from_rows(cls, rows: Iterable[tuple[Any, ...]]) -> "MarketPath":
        materialized = tuple(rows)
        dates = tuple(row[0] for row in materialized)
        if any(left > right for left, right in zip(dates, dates[1:])):
            raise ValueError("market rows must be ordered by trading date")
        return cls(dates=dates, rows=materialized)

    def window(self, start: date, end: date, *, expected_dates: tuple[date, ...]) -> tuple[tuple[Any, ...], ...]:
        first = bisect_left(self.dates, start)
        last = bisect_right(self.dates, end)
        if self.dates[first:last] != expected_dates:
            raise ValueError("market path calendar is missing or duplicated")
        return self.rows[first:last]
