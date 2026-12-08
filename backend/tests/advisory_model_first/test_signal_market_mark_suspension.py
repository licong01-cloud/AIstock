from contextlib import contextmanager
from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_program import AdvisoryProgramService
from backend.services.trading_core.errors import DataUnavailableError


def marks(events, monkeypatch=None, projection=None):
    queries = []
    rows = [dict(symbol="000608.SZ", open_li=100000, close_li=105000, suspended=False),
            dict(symbol="600000.SH", open_li=100000, close_li=105000, suspended=bool(events))]

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, sql, params): queries.append(sql)
        def fetchall(self): return events if "suspend_timing FROM" in queries[-1] else rows

    @contextmanager
    def connect():
        yield SimpleNamespace(cursor=lambda **_: Cursor())
    if projection is not None:
        from backend.services.selection_center import suspension_provider
        monkeypatch.setattr(suspension_provider, "project_selection_suspension_days", lambda *a, **kw: (projection, {}))
    service = object.__new__(AdvisoryProgramService)
    service.repository = SimpleNamespace(_conn_factory=connect)
    result = service.load_forward_market_marks(symbols=["000608.SZ", "600000.SH"],
        target_trade_date=date(2026, 12, 7), signal_policy=True)
    assert all(sql.lstrip().startswith("SELECT") for sql in queries)
    return result


def event(timing):
    return dict(ts_code="600000.SH", trade_date=date(2026, 12, 7), suspend_type="S", suspend_timing=timing)


def test_no_event_symbols_use_native_queried_absence():
    result = marks([])
    assert not result["000608.SZ"].suspended and not result["600000.SH"].suspended
    assert result["000608.SZ"].signal_close is not None


@pytest.mark.parametrize("timing,suspended", [(None, True), ("09:30-10:00", False)])
def test_real_events_use_shared_full_day_or_intraday_projection(timing, suspended):
    result = marks([event(timing)])
    assert result["600000.SH"].suspended == suspended
    assert not result["000608.SZ"].suspended


@pytest.mark.parametrize("projection", [[], [dict(ts_code="600000.SH", state="UNRESOLVED")]])
def test_unresolved_or_omitted_actual_events_still_block(monkeypatch, projection):
    with pytest.raises(DataUnavailableError, match="suspension"):
        marks([event(None)], monkeypatch, projection)
