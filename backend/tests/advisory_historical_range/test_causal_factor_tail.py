from datetime import date

import numpy as np
import pandas as pd
import pytest
from scipy.stats import percentileofscore

from backend.services.advisory_historical_range.causal_factor_tail import (
    CausalFactorBlock,
    CausalFactorTailCache,
    FactorTailInput,
    date_slice,
    rolling_percentile_frame,
)


def test_percentile_vectorization_retains_frozen_scipy_ties_partial_windows_and_nan():
    values = pd.Series(np.tile([1.0, 3.0, 3.0, 2.0], 150))
    values.iloc[300:302] = np.nan
    expected = values.rolling(250, min_periods=120).apply(
        lambda x: percentileofscore(x[:-1], x[-1], kind="rank") / 100.0, raw=True,
    )
    pd.testing.assert_series_equal(rolling_percentile_frame(values.to_frame("first"))["first"], expected, check_exact=False,
                                   atol=1e-13, rtol=1e-13, check_names=False)


def test_causal_factor_tail_reuses_only_byte_proven_overlap_and_preserves_sparse_history():
    days = pd.date_range(date(2026, 1, 1), periods=16)
    index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    price = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    price = price.drop((days[6], "A"))
    cache = CausalFactorTailCache(1024 * 1024)
    cutoffs = []

    def factor(frames):
        frame = frames["daily_pv.h5"]
        cutoffs.append(frame.index.get_level_values("datetime").max())
        return frame.groupby(level="instrument", sort=False).rolling(4).mean().droplevel(0).sort_index()

    def get_frame(start, end, current):
        frames = {"daily_pv.h5": date_slice(current, days[0], end)}
        expected = date_slice(factor(frames), start)
        result = cache.calculate(key="reviewed", source=FactorTailInput(frames), start=start,
                                 contract=(4, "observations", False), run=factor)
        pd.testing.assert_frame_equal(result, expected, check_exact=False, atol=1e-12)
        assert cutoffs[-1] == end

    get_frame(days[8], days[12], price)
    get_frame(days[9], days[13], price)
    assert cache.reused_rows > 0 and cache.edge_calculations == 1
    prior_reused = cache.reused_rows
    changed = price.copy()
    changed.loc[(days[10], "B"), "close"] = 100.0
    get_frame(days[10], days[14], changed)
    assert cache.reused_rows == prior_reused
    assert cache.edge_calculations == 1


def test_unknown_formula_uses_full_causal_input_and_does_not_cache_tail():
    dates = pd.date_range("2026-01-01", periods=6)
    index = pd.MultiIndex.from_product([dates, ["A"]], names=["datetime", "instrument"])
    frame = pd.DataFrame({"value": [1.0, 2.0, 4.0, 1.0, 6.0, 9.0]}, index=index)
    calls = []

    def expanding(frames):
        actual = frames["daily_pv.h5"]
        calls.append(len(actual))
        return actual.expanding().mean()

    cache = CausalFactorTailCache(1024 * 1024)
    result = cache.calculate(key="unknown", source=FactorTailInput({"daily_pv.h5": frame}),
                             start=dates[3], contract=None, run=expanding)
    pd.testing.assert_frame_equal(result, frame.expanding().mean().iloc[3:])
    assert calls == [6]
    assert not cache.entries


def test_member_proofs_reuse_unchanged_rows_across_pit_changes():
    days = pd.date_range("2026-01-01", periods=12)
    def population(names, end):
        index = pd.MultiIndex.from_product([days[:end], names], names=["datetime", "instrument"])
        values = [float(day.day) + ord(symbol) for day, symbol in index]
        return pd.DataFrame({"close": values}, index=index)

    cache = CausalFactorTailCache(2 * 1024 * 1024)
    projection = {"daily_pv.h5": ["close"]}

    def factor(frames):
        f = frames["daily_pv.h5"]
        return f.groupby(level="instrument", sort=False).rolling(3).sum().droplevel(0).sort_index()

    for names, end, first in [(["A", "B"], 10, days[5]), (["A", "C"], 11, days[6])]:
        frame = population(names, end)
        actual = cache.calculate(key="reviewed-member", source=FactorTailInput({"daily_pv.h5": frame}),
                                 start=first, contract=(3, "observations", False), run=factor, projection=projection)
        pd.testing.assert_frame_equal(actual, date_slice(factor({"daily_pv.h5": frame}), first))
    assert cache.reused_rows > 0
    assert cache.edge_calculations == 1


def test_tail_cache_accounts_for_replacements_lru_eviction_and_oversized_entries():
    days = pd.date_range("2026-01-01", periods=12)
    index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    frame = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    cache = CausalFactorTailCache(1024**2)

    def insert(key, cutoff, start):
        result = cache.calculate(key=key, source=FactorTailInput({"daily_pv.h5": date_slice(frame, days[0], cutoff)}),
                                 start=start, contract=(0, "dates", False), run=lambda inputs: inputs["daily_pv.h5"],
                                 projection={"daily_pv.h5": ["close"]})
        pd.testing.assert_frame_equal(result, date_slice(frame, start, cutoff))
        assert cache.bytes == sum(entry.size for entry in cache.entries.values())
        assert 0 <= cache.bytes <= cache.max_bytes

    insert("first", days[6], days[4])
    insert("second", days[6], days[4])
    insert("first", days[7], days[5])
    assert list(cache.entries) == ["second", "first"]
    # Measure the same-sized replacement and permit exactly two entries.
    cache.max_bytes = cache.bytes + cache.entries["first"].size
    insert("third", days[7], days[5])
    assert list(cache.entries) == ["second", "first", "third"]
    cache.max_bytes = cache.entries["first"].size + cache.entries["third"].size
    insert("fourth", days[7], days[5])
    assert list(cache.entries) == ["third", "fourth"]
    # An oversized replacement removes its old allocation without retaining new bytes.
    cache.max_bytes = cache.entries["third"].size
    insert("fourth", days[-1], days[0])
    assert list(cache.entries) == ["third"]
    cache.clear()
    assert cache.bytes == 0 and not cache.entries


def test_tail_cache_retains_members_from_all_projected_input_domains():
    days = pd.date_range("2026-01-01", periods=10)
    price_index = pd.MultiIndex.from_product([days, ["A"]], names=["datetime", "instrument"])
    static_index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    price = pd.DataFrame({"close": np.arange(len(price_index), dtype=float)}, index=price_index)
    static = pd.DataFrame({"metric": np.arange(len(static_index), dtype=float)}, index=static_index)
    projection = {"daily_pv.h5": ["close"], "static_factors.parquet": ["metric"]}
    cache = CausalFactorTailCache(1024**2)

    def factor(inputs):
        return inputs["daily_pv.h5"].join(inputs["static_factors.parquet"], how="outer")

    for cutoff, start in [(days[7], days[4]), (days[8], days[5])]:
        frames = {"daily_pv.h5": date_slice(price, days[0], cutoff),
                  "static_factors.parquet": date_slice(static, days[0], cutoff)}
        actual = cache.calculate(key="multi", source=FactorTailInput(frames), start=start,
                                 contract=(0, "dates", False), run=factor, projection=projection)
        pd.testing.assert_frame_equal(actual, date_slice(factor(frames), start))
    assert cache.edge_calculations == 1 and cache.reused_rows > 0


def test_causal_block_projects_only_proven_members_and_cutoff_and_rejects_changed_support():
    days = pd.date_range("2026-01-01", periods=14)
    index = pd.MultiIndex.from_product([days, ["A", "B", "C"]], names=["datetime", "instrument"])
    source = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    # Future extreme observations and a future-only population must not affect earlier C.
    source.loc[(days[-1], "A"), "close"] = 1e20
    projection = {"daily_pv.h5": ["close"]}
    block = CausalFactorBlock({"daily_pv.h5": source}, max_bytes=1024**2)
    calls = []

    def rolling(frames):
        frame = frames["daily_pv.h5"]
        calls.append(len(frame))
        return frame.groupby(level="instrument", sort=False).rolling(3).sum().droplevel(0).sort_index()

    def evaluate(daily, first):
        return block.calculate(key="reviewed", source=FactorTailInput({"daily_pv.h5": daily}),
                               start=first, contract=(3, "observations", False), run=rolling,
                               projection=projection)

    for members, cutoff, first in [(["A", "B"], days[8], days[5]), (["A", "C"], days[10], days[6])]:
        daily = date_slice(source, days[1], cutoff)
        daily = daily.loc[daily.index.get_level_values("instrument").isin(members)]
        actual = evaluate(daily, first)
        pd.testing.assert_frame_equal(actual, date_slice(rolling({"daily_pv.h5": daily}), first))
        assert actual.index.get_level_values("datetime").max() == cutoff
    assert block.prepared_factors == 1 and block.projected_rows > 0
    changed = date_slice(source, days[1], days[11]).copy()
    changed.loc[(days[7], "A"), "close"] = -100
    assert evaluate(changed, days[8]) is None
    # A cutoff whose required input starts before the prepared block must fall back.
    assert evaluate(date_slice(source, days[0], days[8]), days[3]) is None


def test_causal_block_rejects_union_only_calendar_date_inside_output():
    days = pd.date_range(date(2026, 1, 1), periods=10)
    index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    complete = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    complete = complete.drop((days[5], "A"))
    daily = complete.loc[(slice(days[0], days[8]), "A"), :]
    frames = {"daily_pv.h5": daily}
    projection = {"daily_pv.h5": ["close"]}

    def factor(inputs):
        wide = inputs["daily_pv.h5"]["close"].unstack()
        return wide.rolling(3).sum().stack(future_stack=True).to_frame("factor")

    block = CausalFactorBlock({"daily_pv.h5": complete}, 1024**2)
    kwargs = dict(key="wide", source=FactorTailInput(frames), start=days[4],
                  contract=(3, "dates", False), run=factor, projection=projection)
    assert block.calculate(**kwargs) is None
    unshared = CausalFactorTailCache(1024**2).calculate(**kwargs, reuse=False)
    pd.testing.assert_frame_equal(unshared, date_slice(factor(frames), days[4]))


@pytest.mark.parametrize("missing_tail", [False, True])
def test_causal_block_rejects_unproven_support_across_input_domains(missing_tail):
    days = pd.date_range(date(2026, 1, 1), periods=10)
    index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    price = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    static = pd.DataFrame({"metric": np.arange(len(index), dtype=float) + 1}, index=index)
    complete = {"daily_pv.h5": price, "static_factors.parquet": static}
    if missing_tail:
        daily = {"daily_pv.h5": date_slice(price, days[0], days[8]),
                 "static_factors.parquet": date_slice(static, days[0], days[7])}
    else:
        daily = {"daily_pv.h5": price.loc[(slice(days[0], days[8]), "A"), :],
                 "static_factors.parquet": static.loc[(slice(days[0], days[8]), "B"), :]}
    projection = {"daily_pv.h5": ["close"], "static_factors.parquet": ["metric"]}

    def factor(inputs):
        return (inputs["daily_pv.h5"]["close"] * inputs["static_factors.parquet"]["metric"]).to_frame("factor")

    block = CausalFactorBlock(complete, 1024**2)
    kwargs = dict(key="multi-input", source=FactorTailInput(daily), start=days[5],
                  contract=(0, "dates", False), run=factor, projection=projection)
    assert block.calculate(**kwargs) is None
    unshared = CausalFactorTailCache(1024**2).calculate(**kwargs, reuse=False)
    pd.testing.assert_frame_equal(unshared, date_slice(factor(daily), days[5]))


def test_causal_block_result_contains_only_members_of_factor_inputs():
    days = pd.date_range(date(2026, 1, 1), periods=10)
    index = pd.MultiIndex.from_product([days, ["A", "B"]], names=["datetime", "instrument"])
    complete = pd.DataFrame({"close": np.arange(len(index), dtype=float)}, index=index)
    price = complete.loc[(slice(days[0], days[8]), "A"), :]
    static = complete.loc[(slice(days[0], days[8]), "B"), :]
    daily = {"daily_pv.h5": price, "static_factors.parquet": static}
    block = CausalFactorBlock({"daily_pv.h5": complete, "static_factors.parquet": complete}, 1024**2)

    def factor(inputs):
        return inputs["daily_pv.h5"].copy()

    actual = block.calculate(key="single-input", source=FactorTailInput(daily), start=days[5],
                             contract=(0, "dates", False), run=factor, projection={"daily_pv.h5": ["close"]})
    pd.testing.assert_frame_equal(actual, date_slice(factor(daily), days[5]))
