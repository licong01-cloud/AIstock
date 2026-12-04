from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from backend.services.simulation_data.contracts import SelectionInputSnapshot, TradingCalendarSnapshot
from backend.services.simulation_data.trading_calendar import TradeCalendarProvider


TRADE_DATE = date(2026, 8, 28)


class _CalendarService:
    def status(self, *, as_of_date: date) -> dict[str, object]:
        assert as_of_date == TRADE_DATE
        return {
            "is_trading_day": True,
            "previous_trading_day": "2026-08-27",
            "next_trading_day": "2026-08-31",
            "source": "market.trading_calendar:file_cache",
        }


def test_calendar_adapter_builds_content_addressed_snapshot() -> None:
    snapshot = TradeCalendarProvider(calendar_service=_CalendarService()).snapshot(TRADE_DATE)

    assert snapshot.is_trading_day is True
    assert snapshot.previous_trading_date == date(2026, 8, 27)
    assert snapshot.next_trading_date == date(2026, 8, 31)
    assert snapshot.snapshot_id.startswith("tcs_")

    payload = snapshot.model_dump(mode="python")
    payload["next_trading_date"] = date(2026, 9, 1)
    with pytest.raises(ValueError, match="does not match content"):
        TradingCalendarSnapshot.model_validate(payload)


def test_selection_input_hash_binds_cutoff_source_and_symbol_set() -> None:
    snapshot = SelectionInputSnapshot.build(
        trade_date=TRADE_DATE,
        cutoff_at=datetime(2026, 8, 28, 9, 10, tzinfo=UTC),
        source="selection.daily_input",
        source_version="v1",
        symbol_set=("600000.SH", "000001.SZ", "600000.SH"),
    )

    assert snapshot.symbol_set == ("000001.SZ", "600000.SH")
    payload = snapshot.model_dump(mode="python")
    payload["source_version"] = "v2"
    with pytest.raises(ValueError, match="does not match content"):
        SelectionInputSnapshot.model_validate(payload)
def test_database_minute_block_reuses_tracked_rows_and_refreshes_a_corrected_day(monkeypatch):
    from contextlib import nullcontext
    from datetime import date, datetime, time
    from backend.services.simulation_data import historical_minute as minute

    days = (date(2025, 11, 3), date(2025, 11, 4), date(2025, 11, 5))
    revisions = {days[0]: 1, days[1]: 4}
    values = {day: pos for pos, day in enumerate(days, 10)}
    rows = []
    monkeypatch.setattr(minute, "capture_read_snapshot", lambda: nullcontext(object()))
    monkeypatch.setattr(minute.DatabaseMinuteBlock, "_revisions",
                        staticmethod(lambda _, first, last: {day: rev for day, rev in revisions.items() if first <= day <= last}))

    def select(conn, symbol, first, last):
        rows.append((first, last))
        return [(datetime.combine(day, time(9, 31)), values[day]) for day in days if first <= day <= last]

    monkeypatch.setattr(minute, "_select_minute_rows", select)
    with minute.database_minute_block(days) as block:
        def read(day):
            return minute.read_database_minute_rows(minute.get_conn, "000001.SZ", day)

        assert read(days[0])[0][1] == 10
        assert read(days[1])[0][1] == 11
        assert block.hits == 1 and rows == [(days[0], days[1])]
        revisions[days[1]] = 5
        values[days[1]] = 99
        assert read(days[1])[0][1] == 99
        assert read(days[2])[0][1] == 12
        assert rows == [(days[0], days[1]), (days[1], days[1]), (days[2], days[2])]


def test_minute_capture_batches_symbols_and_refreshes_only_with_current_revisions(monkeypatch):
    from contextlib import nullcontext
    from datetime import time

    from backend.services.simulation_data import historical_minute as minute

    days = (date(2025, 11, 3), date(2025, 11, 4), date(2025, 11, 5))
    symbols = ("000001.SZ", "600000.SH")
    revisions = {days[0]: 1, days[1]: 4}
    calls, revision_reads = [], []

    def read_versions(_conn, first, last):
        revision_reads.append((first, last))
        return {day: ver for day, ver in revisions.items() if first <= day <= last}

    def read_many(_conn, requested, first, last):
        calls.append((tuple(requested), first, last))
        return [(symbol, datetime.combine(day, time(9, 31)), revisions.get(day, 0))
                for symbol in requested for day in days if first <= day <= last]

    monkeypatch.setattr(minute, "capture_read_snapshot", lambda: nullcontext(object()))
    monkeypatch.setattr(minute.DatabaseMinuteBlock, "_revisions", staticmethod(read_versions))
    monkeypatch.setattr(minute, "_select_minute_rows_for_symbols", read_many)
    block = minute.DatabaseMinuteBlock(days)
    assert all(rows[0][1] == 1 for rows in block.capture_day(symbols, days[0]).values())
    assert all(rows[0][1] == 4 for rows in block.capture_day(symbols, days[1]).values())
    assert calls == [(symbols, days[0], days[1])]
    revisions[days[1]] = 99
    assert all(rows[0][1] == 99 for rows in block.capture_day(symbols, days[1]).values())
    assert all(rows[0][1] == 0 for rows in block.capture_day(symbols, days[2]).values())
    assert calls[-2:] == [(symbols, days[1], days[1]), (symbols, days[2], days[2])]
    assert len(revision_reads) == 4
