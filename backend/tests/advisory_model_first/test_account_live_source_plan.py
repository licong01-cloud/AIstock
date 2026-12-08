from contextlib import contextmanager
from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision import source_plan
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError


def plan(monkeypatch, *, following, target=date(2026, 12, 8), cutoff=date(2026, 12, 7), history=None):
    from dataclasses import replace
    from backend.services.canonical_equity_pit import CanonicalPitAuthorityResolver
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding
    from backend.services.strategy_package import account_decision_contract, advisory_input_projection, frozen_runtime_self_check
    statements = []
    results = iter([history if history is not None else [date(2026, 11, 27), date(2026, 11, 30),
        date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3), date(2026, 12, 4), cutoff], following])

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, sql, params): statements.append((sql, params))
        def fetchall(self): return [(day,) for day in next(results)]

    @contextmanager
    def capture():
        yield SimpleNamespace(cursor=lambda: Cursor())

    monkeypatch.setattr(source_plan, "capture_read_snapshot", capture)
    monkeypatch.setattr(CanonicalPitAuthorityResolver, "resolve_live_binding", lambda _: replace(
        _binding(generation=1, active=True), coverage_end=cutoff))
    monkeypatch.setattr(frozen_runtime_self_check, "require_runtime_asset_admission", lambda _: None)
    monkeypatch.setattr(account_decision_contract, "account_decision_roles", lambda _: [
        SimpleNamespace(component_id="role", factor_order=("factor",))])
    monkeypatch.setattr(advisory_input_projection, "get_strategy_package_inference_required_window", lambda _: 1)
    manifest = SimpleNamespace(package_id="pkg", manifest_sha256="a"*64, source_evidence={
        "runtime_asset_admission": {"self_check_summary": {"account_decision_windows": {"role": 1}}}})
    clocks = SelectionSignalDayV1(date(2026, 12, 7), cutoff, target)
    result = source_plan.live_source_plan(manifest=manifest, clocks=clocks, config={})
    return result, statements


def test_current_day_plan_includes_target_calendar_but_keeps_input_cutoff(monkeypatch):
    result, statements = plan(monkeypatch, following=[date(2026, 12, 8)])
    assert result["trading_calendar"][-1] == "2026-12-08"
    assert result["days"][0]["data_cutoff"] == "2026-12-07"
    assert result["days"][0]["target_trade_date"] == "2026-12-08"
    assert statements[0][1][0] == date(2026, 12, 7)
    assert all("market.trading_calendar" in sql and sql.lstrip().startswith("SELECT") for sql, _ in statements)
    source_plan.sources.validate_source_plan(result, consumer_scope="ADVISORY", run_id=result["run_id"])


@pytest.mark.parametrize("following,target", [
    ([], date(2026, 12, 8)), ([date(2026, 12, 8)], date(2026, 12, 9)),
    ([date(2026, 12, 8), date(2026, 12, 9)], date(2026, 12, 9)),
])
def test_missing_or_non_next_target_session_fails_closed(monkeypatch, following, target):
    with pytest.raises(DataUnavailableError, match="next authoritative"):
        plan(monkeypatch, following=following, target=target)


def test_incomplete_historical_window_still_fails_closed(monkeypatch):
    with pytest.raises(DataUnavailableError, match="exceeds"):
        plan(monkeypatch, following=[date(2026, 12, 8)], history=[date(2026, 12, 7)])
