from datetime import date
from types import SimpleNamespace

import pandas as pd

from backend.data_service import qe_data_service
from backend.services.advisory_historical_range.quarterly_factor_history import (
    HISTORY_START, calculate_quarterly_changes, generated_factor_name, read_quarterly_history, supported_factors,
)


def _observations():
    days = pd.date_range("2026-01-01", periods=8)
    index = pd.MultiIndex.from_product([days, ["000001.SZ", "600000.SH"]], names=["datetime", "instrument"])
    return pd.DataFrame({
        "bb_rev_yoy": [1, 2, 1, 3, 4, 3, 4, None, 4, 9, 4, 9, 8, 10, 8, 10],
        "bb_profit_yoy": [None, 0, 1, 0, 1, 6, 2, 6, 2, 6, 2, 7, 2, None, 4, None],
    }, index=index, dtype="float32")


def test_quarterly_window_keeps_prior_report_changes_and_does_not_use_future_rows():
    history = _observations()
    day = date(2026, 1, 5)
    result = calculate_quarterly_changes(history, first=day, last=day)
    trimmed = calculate_quarterly_changes(history.loc["2026-01-05":], first=day, last=day)
    assert result.loc[(pd.Timestamp(day), "000001.SZ"), "bb_rev_yoy"] == 3
    assert result.loc[(pd.Timestamp(day), "600000.SH"), "bb_rev_yoy"] == 1
    assert trimmed["bb_rev_yoy"].isna().all()
    assert result.loc[(pd.Timestamp(day), "000001.SZ"), "bb_profit_yoy"] == 1


def test_database_prefix_run_compression_keeps_the_full_report_history_semantics():
    history = _observations()
    first, last = date(2026, 1, 6), date(2026, 1, 7)
    previous = history.groupby(level="instrument").shift()
    # SQL IS DISTINCT FROM retains real changes including transitions into or
    # out of NULL, and all rows on or after the first requested model day.
    distinct = history.ne(previous) & ~(history.isna() & previous.isna())
    keep = distinct.any(axis=1) | (history.index.get_level_values("datetime") >= pd.Timestamp(first))
    pd.testing.assert_frame_equal(
        calculate_quarterly_changes(history[keep], first=first, last=last),
        calculate_quarterly_changes(history, first=first, last=last),
    )


def test_mixed_quarterly_history_preserves_frozen_seed_and_queries_only_database_suffix(monkeypatch):
    history = _observations()
    cutoff, suffix, last = date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)
    dataset = object()
    members = ["000001.SZ", "600000.SH"]

    def read_frozen(bound_dataset, codes, end, *, columns, history_start):
        assert (bound_dataset, codes, end, history_start) == (dataset, members, cutoff, HISTORY_START)
        return history.loc[:pd.Timestamp(end), columns]

    def read_database(codes, start, end, *, keep_from):
        assert (codes, start, end, keep_from) == (members, suffix, last, suffix)
        return history.loc[pd.Timestamp(start):pd.Timestamp(end)]

    monkeypatch.setattr(qe_data_service, "load_bak_basic_growth_history", read_database)
    session = SimpleNamespace(
        frozen_prediction_prefix=SimpleNamespace(dataset=dataset, cutoff=cutoff, suffix_start=suffix),
        quarterly_frozen_history=read_frozen,
    )
    observed, source = read_quarterly_history(session, members, last, last)
    assert source == "FILE_THEN_DATABASE"
    pd.testing.assert_frame_equal(observed, history.loc[:pd.Timestamp(last)])


def test_same_factor_name_with_different_source_is_never_replaced(tmp_path):
    source = tmp_path / "factor.py"
    source.write_text("VALUE = 15")
    (tmp_path / "entry.py").write_text(f"_FACTOR_FILES = {{'RevenueYOY_Momentum': {str(source)!r}}}")
    manifest = {"observation_panel": {"panel_id": "ID1544-MAE54-REFERENCE-PDH-v1"},
                "primary_assets": {"factor_entry_relpath": "entry.py"}}
    assert supported_factors(tmp_path, manifest, ["RevenueYOY_Momentum"]) == {}



def test_generated_numbered_factor_functions_keep_the_packaged_names():
    assert generated_factor_name("calculate_001_RevenueYOY_Momentum") == "RevenueYOY_Momentum"
    assert generated_factor_name("calculate_003_m_profit_yoy_change") == "m_profit_yoy_change"
    assert generated_factor_name("calculate_m_profit_yoy_change") == "m_profit_yoy_change"
