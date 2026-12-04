"""Completed-day historical minute reader with a strict date boundary."""

from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime
import logging
import math
from threading import RLock
from typing import Any, Callable, Iterator, Mapping

from backend.db.pg_pool import capture_read_snapshot, get_conn
from backend.services.simulation_data.contracts import (
    HistoricalMinuteBatch,
    MINUTE_VOLUME_HAND_SIZE,
    MinuteDataSource,
    PRICE_UNIT_DIVISOR,
    _canonical_json_sha256,
)
from backend.services.simulation_data.daily_context import DailyTradingSymbolFactV1, DailyTradingSymbolFactV2
from backend.services.simulation_data.frozen_daily_fact import parse_frozen_daily_symbol_fact
from backend.services.trading_core.errors import DataUnavailableError
from backend.services.trading_core.models import MinuteBar


ConnFactory = Callable[[], Iterator[Any]]
_DATABASE_BLOCK: ContextVar = ContextVar("historical_database_minute_block", default=None)


def current_database_minute_block():
    return _DATABASE_BLOCK.get()


@contextmanager
def use_database_minute_block(block):
    token = _DATABASE_BLOCK.set(block)
    try:
        yield
    finally:
        _DATABASE_BLOCK.reset(token)


_MINUTE_FIELDS = "trade_time, open_li, high_li, low_li, close_li, volume_hand, amount_li"
_MINUTE_SYMBOL_RANGE = """
    FROM market.kline_minute_raw
    WHERE ts_code = %s
      AND trade_time >= %s::date
      AND trade_time < %s::date + interval '1 day'
    ORDER BY trade_time ASC
"""
_MINUTE_QUERY_SYMBOLS = 4


def _select_minute_rows(conn, symbol, first, last):
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_MINUTE_FIELDS} {_MINUTE_SYMBOL_RANGE}", (symbol, first, last))
        return list(cur.fetchall())


def _select_minute_rows_for_symbols(conn, symbols, first, last):
    # Preserve the known scalar, symbol-keyed Timescale access path in each
    # arm. A broad array predicate has different chunk-planning behavior.
    part = f"(SELECT %s::text AS selected_symbol, {_MINUTE_FIELDS} {_MINUTE_SYMBOL_RANGE})"
    params = tuple(value for symbol in symbols for value in (symbol, symbol, first, last))
    with conn.cursor() as cur:
        cur.execute(" UNION ALL ".join([part] * len(symbols)), params)
        return cur.fetchall()


class DatabaseMinuteBlock:
    """Lazy minute reads for completed database days, conditional on revision evidence."""

    def __init__(self, days: tuple[date, ...], *, max_rows: int = 100_000):
        if not days or tuple(sorted(set(days))) != days or days[-1] >= date.today():
            raise ValueError("database minute block requires ordered completed days")
        self.days, self.max_rows = days, max_rows
        self._entries = OrderedDict()
        self._lock = RLock()
        self.reads = self.hits = self.rows = 0

    @staticmethod
    def _revisions(conn, first, last):
        from backend.services.data_integrity.inputs import partition_pins

        pins = partition_pins(conn, first, last, ("kline_minute_raw",))
        return {date.fromisoformat(pin["trade_date"]): pin["data_revision"]
                for pin in (pins or []) if pin.get("data_revision") is not None}

    def _tracked_window(self, day, revisions):
        window = []
        for candidate in self.days[self.days.index(day):]:
            if candidate not in revisions:
                break
            window.append(candidate)
        return window

    def _retain(self, symbol, rows_by_day, revisions):
        count = max(1, sum(len(rows) for rows in rows_by_day.values()))
        old = self._entries.pop(symbol, None)
        if old is not None:
            self.rows -= old[2]
        if count > self.max_rows:
            return
        while self._entries and self.rows + count > self.max_rows:
            _, (_, _, evicted) = self._entries.popitem(last=False)
            self.rows -= evicted
        self._entries[symbol] = {day: revisions[day] for day in rows_by_day}, rows_by_day, count
        self.rows += count

    def capture_day(self, symbols: tuple[str, ...], day: date) -> dict[str, tuple]:
        """Resolve one plan's known names against one read-only revision snapshot."""
        if day not in self.days:
            raise ValueError("historical minute capture is outside the owned block")
        if not symbols:
            return {}
        with self._lock, capture_read_snapshot() as conn:
            revisions = self._revisions(conn, day, self.days[-1])
            window = self._tracked_window(day, revisions)
            captured = {}
            missing = []
            for symbol in symbols:
                entry = self._entries.get(symbol)
                if entry is not None and day in entry[0] and revisions.get(day) == entry[0][day]:
                    self._entries.move_to_end(symbol)
                    self.hits += 1
                    captured[symbol] = tuple(entry[1][day])
                else:
                    missing.append(symbol)
            query_days = window or [day]
            for offset in range(0, len(missing), _MINUTE_QUERY_SYMBOLS):
                group = missing[offset:offset + _MINUTE_QUERY_SYMBOLS]
                by_symbol = {symbol: {d: [] for d in query_days} for symbol in group}
                self.reads += 1
                for symbol, *row in _select_minute_rows_for_symbols(conn, group, day, query_days[-1]):
                    if not isinstance(row[0], datetime):
                        raise DataUnavailableError("historical minute block returned an unexpected timestamp",
                                                   context={"symbol": symbol, "trade_date": str(day)})
                    if row[0].date() in by_symbol[symbol]:
                        by_symbol[symbol][row[0].date()].append(tuple(row))
                for symbol, rows_by_day in by_symbol.items():
                    for rows in rows_by_day.values():
                        rows.sort(key=lambda row: row[0])
                    captured[symbol] = tuple(rows_by_day[day])
                    if window:
                        self._retain(symbol, rows_by_day, revisions)
            return captured

    def read(self, symbol, day):
        with self._lock, capture_read_snapshot() as conn:
            entry = self._entries.get(symbol)
            if entry is not None and day in entry[0]:
                revisions, by_day, _ = entry
                if self._revisions(conn, day, day).get(day) == revisions[day]:
                    self._entries.move_to_end(symbol)
                    self.hits += 1
                    return list(by_day[day])
            revisions = self._revisions(conn, day, self.days[-1])
            window = self._tracked_window(day, revisions)
            self.reads += 1
            if not window:
                return _select_minute_rows(conn, symbol, day, day)
            rows = _select_minute_rows(conn, symbol, day, window[-1])
            outputs = {value: [] for value in window}
            for row in rows:
                if not isinstance(row[0], datetime):
                    raise DataUnavailableError("historical minute block returned an unexpected timestamp",
                                               context={"symbol": symbol, "trade_date": str(day)})
                if row[0].date() in outputs:
                    outputs[row[0].date()].append(row)
            self._retain(symbol, outputs, revisions)
            return list(outputs[day])


@contextmanager
def database_minute_block(days):
    block = DatabaseMinuteBlock(days)
    try:
        with use_database_minute_block(block):
            yield block
    finally:
        logging.getLogger(__name__).info(
            "LocalSIM database minute block dates=%s..%s table_queries=%s cache_hits=%s",
            days[0], days[-1], block.reads, block.hits,
        )


def read_database_minute_rows(conn_factory, symbol, day):
    block = current_database_minute_block()
    if block is not None and day in block.days and conn_factory is get_conn:
        return block.read(symbol, day)
    with conn_factory() as conn:
        return _select_minute_rows(conn, symbol, day, day)


class HistoricalMinuteProvider:
    """Read DB history only when the requested day is already complete."""

    def __init__(self, *, conn_factory: ConnFactory | None = None) -> None:
        self._conn_factory = conn_factory or get_conn

    def load_completed_day(
        self,
        *,
        symbol: str,
        trade_date: date,
        current_trading_date: date,
        frozen_daily_fact: Mapping[str, Any],
    ) -> HistoricalMinuteBatch:
        normalized = str(symbol or "").strip()
        if not normalized or trade_date >= current_trading_date:
            raise DataUnavailableError(
                "historical minute source is forbidden for the current or future trading day",
                context={
                    "symbol": normalized,
                    "trade_date": trade_date.isoformat(),
                    "current_trading_date": current_trading_date.isoformat(),
                },
            )
        fact = parse_frozen_daily_symbol_fact(normalized, trade_date, frozen_daily_fact)
        rows = self._read_rows(normalized, trade_date)
        bars = tuple(self._bar(normalized, trade_date, row, fact) for row in rows)
        payload = {
            "symbol": normalized,
            "trade_date": trade_date.isoformat(),
            "current_trading_date": current_trading_date.isoformat(),
            "source": MinuteDataSource.DB_HISTORICAL.value,
            "bars": [bar.model_dump(mode="json") for bar in bars],
        }
        return HistoricalMinuteBatch(
            symbol=normalized,
            trade_date=trade_date,
            current_trading_date=current_trading_date,
            bars=bars,
            batch_hash=_canonical_json_sha256(payload),
        )

    def _read_rows(self, symbol: str, trade_date: date) -> list[tuple[Any, ...]]:
        rows = read_database_minute_rows(self._conn_factory, symbol, trade_date)
        if not rows:
            raise DataUnavailableError(
                "historical DB returned no minute bars",
                context={"symbol": symbol, "trade_date": trade_date.isoformat()},
            )
        return rows

    @staticmethod
    def _bar(
        symbol: str,
        trade_date: date,
        row: tuple[Any, ...],
        fact: DailyTradingSymbolFactV1 | DailyTradingSymbolFactV2,
    ) -> MinuteBar:
        bar_time = row[0]
        if not isinstance(bar_time, datetime) or bar_time.date() != trade_date:
            raise DataUnavailableError("historical minute timestamp is invalid", context={"symbol": symbol})
        prices = [_raw_price(value, symbol=symbol) for value in row[1:5]]
        volume = _nonnegative(row[5], symbol=symbol, field="volume_hand")
        amount = None if row[6] is None else _nonnegative(row[6], symbol=symbol, field="amount_li") / PRICE_UNIT_DIVISOR
        return MinuteBar(
            symbol=symbol,
            bar_time=bar_time,
            open=prices[0],
            high=prices[1],
            low=prices[2],
            close=prices[3],
            volume=int(round(volume * MINUTE_VOLUME_HAND_SIZE)),
            amount=amount,
            is_suspended=fact.is_suspended,
            limit_up=fact.up_limit,
            limit_down=fact.down_limit,
        )


def _raw_price(value: Any, *, symbol: str) -> float:
    number = _nonnegative(value, symbol=symbol, field="price_li") / PRICE_UNIT_DIVISOR
    if number <= 0:
        raise DataUnavailableError("historical minute price must be positive", context={"symbol": symbol})
    return number


def _nonnegative(value: Any, *, symbol: str, field: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise DataUnavailableError(
            "historical minute numeric field is invalid", context={"symbol": symbol, "field": field}
        ) from exc
    if not math.isfinite(number) or number < 0:
        raise DataUnavailableError(
            "historical minute numeric field must be non-negative", context={"symbol": symbol, "field": field}
        )
    return number
