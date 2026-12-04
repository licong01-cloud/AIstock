from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from backend.inference_engine import InferenceEngine
from backend.services.advisory_historical_range.inference_features import InferenceFeatureSession
from backend.services.advisory_historical_range.inference_inputs import InferenceInputSession, bind_readers


def _test_public_reader():
    return "public"


def _frame():
    index = pd.MultiIndex.from_product([pd.bdate_range("2026-01-01", periods=90), ["A", "B"]], names=["datetime", "instrument"])
    close = 10 + np.arange(len(index)) / 100
    return pd.DataFrame({"open": close - .01, "high": close + .1, "low": close - .1,
                         "close": close, "volume": 100 + close}, index=index)


def test_source_stock_projection_preserves_date_order_and_owns_its_slice():
    frame = _frame()
    start, end = date(2026, 1, 5), date(2026, 1, 8)
    window = frame.loc[pd.Timestamp(start):pd.Timestamp(end)]
    original = window.loc[window.index.get_level_values("instrument").isin(["B"])]
    selected = InferenceInputSession._slice(frame, ["B"], start, end)
    pd.testing.assert_frame_equal(selected, original, check_exact=True)
    selected.iloc[0, 0] = -1
    pd.testing.assert_frame_equal(frame, _frame(), check_exact=True)


def test_frozen_partitions_cross_workers_without_expanding_the_model_cutoff(tmp_path):
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore
    from backend.services.advisory_historical_range.inference_inputs import FrozenRangePartitions

    frame = _frame()
    dates = tuple(value.date() for value in frame.index.get_level_values("datetime").unique())
    source = SimpleNamespace(consumer_scope="LOCALSIM", run_id="private", identity="frozen", calendar=dates,
                             factor_meta={"start": str(dates[0]), "end": str(dates[-1])},
                             file=lambda name: None, assert_unchanged=lambda: None)
    routes = [{"history_start": str(dates[0]), "data_cutoff": str(dates[44])}]
    calls = []

    def read(first, last):
        calls.append((first, last))
        return frame.loc[pd.Timestamp(first):pd.Timestamp(last)]

    first = FrozenRangePartitions(source, routes, FeaturePanelStore(root=tmp_path, max_bytes=20_000_000))
    left = first.read("daily_pv", list(frame.columns), dates[3], dates[23], read)
    pd.testing.assert_frame_equal(left, frame.loc[pd.Timestamp(dates[3]):pd.Timestamp(dates[23])], check_exact=True)
    assert first.scans == len(calls) == 1 and first.commits == 2
    other = SimpleNamespace(**{**vars(source), "consumer_scope": "ADVISORY", "run_id": "different-task"})
    second = FrozenRangePartitions(other, routes, FeaturePanelStore(root=tmp_path, max_bytes=20_000_000))
    right = second.read("daily_pv", list(frame.columns), dates[20], dates[41], read)
    pd.testing.assert_frame_equal(right, frame.loc[pd.Timestamp(dates[20]):pd.Timestamp(dates[41])], check_exact=True)
    assert second.hits == second.scans == 1 and len(calls) == 2

    trimmed = [{"history_start": str(dates[7]), "data_cutoff": str(dates[13])}]
    third = FrozenRangePartitions(other, trimmed, first.store, publish_misses=False)
    result = third.read("daily_pv", list(frame.columns), dates[7], dates[13], read)
    pd.testing.assert_frame_equal(result, frame.loc[pd.Timestamp(dates[7]):pd.Timestamp(dates[13])], check_exact=True)
    assert third.hits == 1 and third.scans == 0
    with pytest.raises(ValueError, match="planned input interval"):
        third.read("daily_pv", list(frame.columns), dates[6], dates[13], read)

    # Reuse a covering edge published by the older task-clipped cache.
    legacy = first._key("sector_data", list(frame.columns), 4, 17)
    assert first.store.publish(legacy, frame.loc[pd.Timestamp(dates[4]):pd.Timestamp(dates[16])])
    result = third.read("sector_data", list(frame.columns), dates[7], dates[13], read)
    pd.testing.assert_frame_equal(result, frame.loc[pd.Timestamp(dates[7]):pd.Timestamp(dates[13])], check_exact=True)
    assert third.hits == 2 and third.scans == 0

    # A database batch consumes previously frozen blocks, or reads its exact
    # source window without building additional persistent cache entries.
    consumer = FrozenRangePartitions(other, routes, first.store, publish_misses=False)
    tail = consumer.read("daily_basic", list(frame.columns), dates[40], dates[43], read,
                         cold_load=lambda start, end: read(start, end))
    pd.testing.assert_frame_equal(tail, frame.loc[pd.Timestamp(dates[40]):pd.Timestamp(dates[43])], check_exact=True)
    assert consumer.scans == 1 and consumer.commits == 0 and calls[-1] == (dates[40], dates[43])
    repeated = consumer.read("daily_pv", list(frame.columns), dates[3], dates[23], read)
    pd.testing.assert_frame_equal(repeated, left, check_exact=True)
    assert consumer.hits == 2 and consumer.commits == 0




def test_bulk_frozen_publication_counts_budget_once(tmp_path, monkeypatch):
    from pathlib import Path
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore

    primary = FeaturePanelStore(root=tmp_path, max_bytes=4 * 1024**2)
    keys = ("1" * 64, "2" * 64, "3" * 64)
    frame = _frame()
    assert primary.publish(keys[0], frame)
    panel = next(tmp_path.rglob("panel.parquet"))
    bounded = FeaturePanelStore(root=tmp_path, max_bytes=panel.stat().st_size * 2)
    original_glob = Path.glob
    scans = []

    def counted_glob(path, pattern):
        if path == tmp_path and pattern == "*/*/panel.parquet":
            scans.append(pattern)
        return original_glob(path, pattern)

    monkeypatch.setattr(Path, "glob", counted_glob)
    assert bounded.publish_many((key, frame) for key in keys[1:]) == 1
    assert len(scans) == 1 and bounded.read(keys[2]) is None
    for key in keys[:2]:
        pd.testing.assert_frame_equal(bounded.read(key), frame, check_exact=True)


def test_interval_rolling_minimum_recomputes_native_edges_and_detects_corrected_overlap():
    from backend.services.advisory_historical_range.inference_features import ExactFactorRangeCache

    cache = ExactFactorRangeCache(2_000_000)
    raw = _frame()[["close"]]
    dates = raw.index.get_level_values("datetime").unique()
    raw.loc[(dates[45], "A"), "close"] = np.nan

    def native(frames):
        turnover = frames["daily_basic.h5"]["close"].unstack("instrument")
        ratio = turnover / (turnover.rolling(20, min_periods=15).min() + 1e-12)
        return ratio.stack().reorder_levels(["datetime", "instrument"]).sort_index().to_frame("ratio")

    for left, right in ((0, -2), (1, -1)):
        frames = {"daily_basic.h5": raw.loc[dates[left]:dates[right]]}
        actual = cache.calculate("code", (19, {"daily_basic.h5": ["close"]}), frames, native)
        pd.testing.assert_frame_equal(actual, native(frames), check_exact=True)
    assert cache.whole_calculations == 1 and cache.edge_calculations == 2 and cache.reused_rows
    raw.loc[(dates[46], "A"), "close"] = 0.5
    changed = {"daily_basic.h5": raw.loc[dates[2]:]}
    pd.testing.assert_frame_equal(cache.calculate("code", (19, {"daily_basic.h5": ["close"]}), changed, native),
                                  native(changed), check_exact=True)
    assert cache.whole_calculations == 2


def test_database_retains_tracked_prefix_and_discards_removed_revision():
    from contextlib import contextmanager

    raw = _frame()[["close"]]
    days = tuple(value.date() for value in raw.index.get_level_values("datetime").unique())
    first, second, third = days[:3]
    present = set(days)
    calls = []

    @contextmanager
    def capture(start, end):
        yield {"partition_refs": [{"dataset": "daily_basic", "trade_date": str(day), "data_revision": 1}
                                  for day in days if start <= day <= end and day in present]}

    def read(codes, start, end):
        calls.append((start, end))
        return raw.loc[pd.Timestamp(start):pd.Timestamp(end)]

    session = InferenceInputSession(consumer_scope="LOCALSIM", run_id="task", source_identity="db-plan")
    session.database_calendar = days
    session.capture_factory = capture
    for end in (second, third):
        with session.capture(first, end):
            session.read(dataset="load_daily_basic", members=["A", "B"], start=first, end=end, loader=read)
    assert calls == [(first, second), (second + timedelta(days=1), third)]
    present.remove(second)
    raw.loc[(pd.Timestamp(second), "A"), "close"] = 123.0
    with session.capture(first, third):
        result = session.read(dataset="load_daily_basic", members=["A", "B"], start=first, end=third, loader=read)
    assert calls[-1] == (second, third)
    assert result.loc[(pd.Timestamp(second), "A"), "close"] == 123.0


@pytest.mark.parametrize("change", [None, "new_revision", "missing_revision", "initially_missing"])
@pytest.mark.parametrize("dataset,reader", [("daily_basic", "load_daily_basic"),
                                             ("bak_basic", "bak_basic_pointwise"),
                                             ("sector_data", "sector_data_pointwise")])
def test_database_lookahead_is_private_and_requires_the_same_revision(change, dataset, reader):
    from contextlib import contextmanager

    raw = _frame()[["close"]]
    days = tuple(value.date() for value in raw.index.get_level_values("datetime").unique())
    first, second, third = days[:3]
    calls = []
    revision_by_day = {day: 1 for day in days[:3]}
    if change == "initially_missing":
        revision_by_day.pop(second)

    def pins(start, end):
        return [{"dataset": dataset, "trade_date": str(day), "data_revision": rev}
                for day, rev in revision_by_day.items() if start <= day <= end]

    @contextmanager
    def capture(start, end):
        yield {"partition_refs": pins(start, end)}

    def read(members, start, end):
        assert members == ["A", "B"]
        calls.append((start, end))
        return raw.loc[pd.Timestamp(start):pd.Timestamp(end)]

    session = InferenceInputSession(consumer_scope="LOCALSIM", run_id="planned", source_identity="db")
    session.database_calendar = days
    session.capture_factory = capture
    session.database_prefetch_pins = pins
    session.plan_database_reads((first, second, third))
    with session.capture(first, first) as receipt:
        frame = session.read(dataset=reader, members=["A", "B"], start=first, end=first, loader=read)
        pd.testing.assert_frame_equal(frame, raw.loc[[pd.Timestamp(first)]], check_exact=True)
        assert receipt["partition_refs"] == pins(first, first)
    if change == "new_revision":
        revision_by_day[second] = 2
    elif change == "missing_revision":
        revision_by_day.pop(second)
    if change in {"new_revision", "missing_revision"}:
        raw.loc[(pd.Timestamp(second), "A"), "close"] += 100
    with session.capture(first, second):
        frame = session.read(dataset=reader, members=["A", "B"], start=first, end=second, loader=read)
        pd.testing.assert_frame_equal(frame, raw.loc[pd.Timestamp(first):pd.Timestamp(second)], check_exact=True)
    with session.capture(first, third):
        frame = session.read(dataset=reader, members=["A", "B"], start=first, end=third, loader=read)
        pd.testing.assert_frame_equal(frame, raw.loc[pd.Timestamp(first):pd.Timestamp(third)], check_exact=True)
    if change is None:
        assert calls == [(first, third)]
        assert session.database_prefetch_reads == 1 and session.database_prefetch_rows == 4
    elif change == "initially_missing":
        assert calls[0] == (first, first)
        assert session.database_prefetch_reads == 0
    else:
        assert calls[0] == (first, third) and calls[1][0] == second



@pytest.mark.parametrize("shuffle", [False, True])
def test_static_asof_on_interleaved_stocks_matches_instrument_major_oracle(shuffle):
    from backend.data_service.qe_data_service import _asof_fill_static_prefixes_to_target_index

    frame = _frame().iloc[:24].rename(columns={"close": "bb_close", "volume": "cp_volume"})
    frame = frame.iloc[[0, 3, 6, 13, 14, 15, 19, 23]].copy()
    frame["bb_close"] = frame["bb_close"].astype("float32")
    frame.iloc[2, frame.columns.get_loc("bb_close")] = np.nan
    target = _frame().index[:28].delete([1, 3, 8, 12, 20])
    target = target.append(target[[0, -1]])
    if shuffle:
        target = target[::-1]
        frame = frame.iloc[::-1]
    target = target.drop_duplicates()
    original = frame.copy(deep=True)
    union = original.index.union(target).drop_duplicates()
    fill_cols = ["bb_close", "cp_volume"]
    filled = (original[fill_cols].reindex(union).reorder_levels(["instrument", "datetime"]).sort_index()
              .groupby(level="instrument", group_keys=False).ffill()
              .reorder_levels(["datetime", "instrument"]).sort_index().reindex(target))
    expected = original.reindex(target)
    expected.loc[:, fill_cols] = filled
    result = _asof_fill_static_prefixes_to_target_index(frame, target)
    pd.testing.assert_frame_equal(result, expected.sort_index(), check_exact=True)
    pd.testing.assert_frame_equal(frame, original, check_exact=True)


def test_static_asof_on_identical_domain_preserves_missing_instrument_and_input():
    from backend.data_service.qe_data_service import _asof_fill_static_prefixes_to_target_index

    index = pd.MultiIndex.from_arrays(
        [pd.to_datetime(["2026-01-05"] * 2 + ["2026-01-06"] * 2), ["a", None, "a", None]],
        names=["datetime", "instrument"],
    )
    frame = pd.DataFrame({"cp_cost": [1.0, 7.0, np.nan, 9.0], "db_pb": [2, 3, 4, 5]}, index=index)
    expected = frame.copy()
    expected.loc[:, ["cp_cost"]] = frame[["cp_cost"]].groupby(level="instrument", sort=False).ffill()
    result = _asof_fill_static_prefixes_to_target_index(frame, index)
    pd.testing.assert_frame_equal(result, expected, check_exact=True)
    result.iloc[0, 1] = 100
    assert frame.iloc[0, 1] == 2 and frame.iloc[1, 0] == 7


def test_static_asof_retains_reindex_only_for_unrecognized_source_index_name():
    from backend.data_service.qe_data_service import _asof_fill_static_prefixes_to_target_index

    target = pd.MultiIndex.from_product(
        [pd.to_datetime(["2026-01-05", "2026-01-06"]), ["a"]],
        names=["datetime", "instrument"],
    )
    frame = pd.DataFrame({"cp_cost": [1.0, np.nan]}, index=target.set_names(["stamp", "instrument"]))
    expected = frame.reindex(target)
    pd.testing.assert_frame_equal(_asof_fill_static_prefixes_to_target_index(frame, target), expected,
                                  check_exact=True)


def test_dynamic_panel_cache_separates_strict_tabular_cutoffs_from_sequence():
    from backend.services.advisory_historical_range.inference_features import InferenceFeatureSession

    frame = _frame()
    first, last = frame.index.levels[0][[0, -1]]
    cache = InferenceFeatureSession()
    kwargs = {"ordered_identities": (("factor", "input-and-code"),), "calculate": lambda: frame}
    pd.testing.assert_frame_equal(cache.evaluate_dynamic_panel(**kwargs, output_date=first),
                                  frame.loc[[first]], check_exact=True)
    pd.testing.assert_frame_equal(cache.evaluate_dynamic_panel(**kwargs, output_date=last),
                                  frame.loc[[last]], check_exact=True)
    pd.testing.assert_frame_equal(cache.evaluate_dynamic_panel(**kwargs), frame, check_exact=True)
    missing = last + pd.Timedelta(days=1)
    pd.testing.assert_frame_equal(cache.evaluate_dynamic_panel(**kwargs, output_date=missing),
                                  frame, check_exact=True)


def test_static_asof_column_writeback_matches_legacy_mixed_dtypes():
    from backend.data_service.qe_data_service import _asof_fill_static_prefixes_to_target_index

    grid = _frame().index
    source = grid.delete([1, 3, 7, 11])
    target = grid.delete([0, 6, 14])
    frame = pd.DataFrame({
        "cp_price": np.arange(len(source), dtype=np.float32),
        "bb_code": pd.array(range(len(source)), dtype="Int32"),
        "md_balance": np.arange(len(source), dtype=np.int32),
        "sw2_flag": np.arange(len(source)) % 2 == 0,
        "db_pb": np.arange(len(source), dtype=np.float64),
    }, index=source)
    fill = ["cp_price", "bb_code", "md_balance", "sw2_flag"]
    frame.loc[frame.index[3], "cp_price"] = np.nan
    frame.loc[frame.index[3], "bb_code"] = pd.NA
    original = frame.copy(deep=True)
    donor = frame[fill].reindex(frame.index.union(target))
    expected = frame.reindex(target)
    expected.loc[:, fill] = donor.groupby(level="instrument", sort=False).ffill().reindex(target)
    observed = _asof_fill_static_prefixes_to_target_index(frame, target)
    pd.testing.assert_frame_equal(observed, expected, check_exact=True)
    pd.testing.assert_frame_equal(frame, original, check_exact=True)


def test_dynamic_panel_shares_verified_mixed_scope_across_consumers(tmp_path):
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore
    from backend.services.advisory_historical_range.inference_features import InferenceFeatureSession

    class Counter:
        calls = 0

        def calculate(self):
            self.calls += 1
            return _frame()

    counter = Counter()
    store = FeaturePanelStore(root=tmp_path, max_bytes=2 * 1024**2)
    initial = InferenceFeatureSession(panel_store=store, max_bytes=0)
    initial.bind_source(("LOCALSIM", "local-a", "local-plan"))
    identities = (("factor_a", "code-and-frame-hash-a"), ("factor_b", "code-and-frame-hash-b"))
    expected = initial.evaluate_dynamic_panel(ordered_identities=identities, calculate=counter.calculate,
                                              database_panel_scope="same-source-scope")
    assert initial.persisted_panel_writes == 1

    advisory = InferenceFeatureSession(panel_store=store, max_bytes=0)
    advisory.bind_source(("ADVISORY", "advisory-b", "advisory-plan"))
    cached = advisory.evaluate_dynamic_panel(ordered_identities=identities, calculate=counter.calculate,
                                             database_panel_scope="same-source-scope")
    pd.testing.assert_frame_equal(cached, expected, check_exact=True)
    assert advisory.persisted_panel_hits == 1 and counter.calls == 1
    advisory.evaluate_dynamic_panel(ordered_identities=identities, calculate=counter.calculate,
                                    database_panel_scope="different-source-revision")
    advisory.evaluate_dynamic_panel(ordered_identities=tuple(reversed(identities)), calculate=counter.calculate,
                                    database_panel_scope="same-source-scope")
    assert counter.calls == 3



def test_mixed_static_window_views_preserve_owned_result_and_window_edges(monkeypatch):
    from functools import partial
    from backend.data_service import qe_data_service as static
    from backend.data_service.moneyflow_contract import MONEYFLOW_FACTOR_COLUMNS
    from backend.services.advisory_historical_range.frozen_prediction_prefix import FrozenPredictionPrefix
    from backend.services.advisory_historical_range.inference_inputs import database_input_session

    history = _frame()
    codes = ["000001.SZ", "000002.SZ"]
    history.index = history.index.set_levels(codes, level="instrument")
    history["amount"] = history["volume"] * history["close"]
    history["factor"] = 1.0
    days = history.index.get_level_values("datetime").unique()
    cutoff, suffix = days[70].date(), days[71].date()
    x = np.arange(len(history), dtype="float32") + 1
    points = {
        "daily_basic": pd.DataFrame({"db_pe_ttm": x}, index=history.index),
        "moneyflow": pd.DataFrame({k: x for k in MONEYFLOW_FACTOR_COLUMNS}, index=history.index),
        "bak_basic": pd.DataFrame({"bb_assets": x}, index=history.index).iloc[1:],
        "cyq_perf": pd.DataFrame({"cp_winner_rate": x / 100}, index=history.index).iloc[2:],
        "sector_data": pd.DataFrame({"l2_code_id": x.astype("int16")}, index=history.index).iloc[2:],
        "margin_detail": pd.DataFrame({"md_amount": x}, index=history.index),
    }
    points["cyq_perf"].iloc[138:142] = np.nan
    points["moneyflow"] = points["moneyflow"].drop(index=history.index[[18, 27]])
    def select(frame, members, first, last):
        return InferenceInputSession._slice(frame, members, first, last)

    for name, frame in points.items():
        monkeypatch.setattr(static, "load_" + name, lambda roster, first, last, _frame=frame: select(_frame, roster, first, last))
    monkeypatch.setattr(static, "load_bak_basic",
                        lambda roster, first, last, **kw: select(points["bak_basic"], roster, first, last))
    monkeypatch.setattr(static, "load_sector_data",
                        lambda roster, first, last, **kw: select(points["sector_data"], roster, first, last))
    monkeypatch.setattr(static, "project_bak_basic_listings", lambda frame, *a: frame)
    monkeypatch.setattr(static, "project_sector_membership", lambda frame, *a: frame)
    prefix = SimpleNamespace(cutoff=cutoff, suffix_start=suffix, dataset=SimpleNamespace(assert_unchanged=lambda: None))
    prefix.fields = lambda name, roster, first, last: select(points[name], roster, first, last)
    prefix.split = partial(FrozenPredictionPrefix.split, prefix)
    optimized = database_input_session(consumer_scope="LOCALSIM", run_id="shared", source_identity="test",
                                       max_bytes=128 * 1024**2, prefix=prefix)
    reference = database_input_session(consumer_scope="LOCALSIM", run_id="original", source_identity="test",
                                       max_bytes=0, prefix=prefix)
    for session in (optimized, reference):
        session.model_price_reader = partial(select, history)
    for first, last in ((days[0].date(), suffix), (days[2].date(), days[72].date()),
                        (days[41].date(), days[72].date())):
        before = reference.database_model_frames(codes, first, last)
        after = optimized.database_model_frames(codes, first, last)
        for original, current in zip(before, after, strict=True):
            pd.testing.assert_frame_equal(original, current, check_exact=True)
        after[1].iloc[0, 0] = -100.0
    assert optimized.frozen_static_window_views == 18 and optimized.retained_bytes <= optimized.max_bytes
    pd.testing.assert_frame_equal(reference.database_model_frames(codes, days[0].date(), suffix)[1],
                                  optimized.database_model_frames(codes, days[0].date(), suffix)[1],
                                  check_exact=True)


def test_moneyflow_bulk_rolling_matches_single_series_on_sparse_history():
    from backend.data_service.moneyflow_contract import MONEYFLOW_FACTOR_COLUMNS, derive_moneyflow_factors

    history = _frame().drop(index=[(pd.Timestamp("2026-01-02"), "A")])
    history["amount"] = history["close"] * history["volume"]
    history["factor"] = 1.0
    history.iloc[8, history.columns.get_loc("amount")] = 0.0
    x = np.linspace(-21, 10, len(history), dtype="float32")
    moneyflow = pd.DataFrame({key: x * (i + 0.5) for i, key in enumerate(MONEYFLOW_FACTOR_COLUMNS)},
                             index=history.index)
    moneyflow.iloc[9:12] = np.nan
    actual = derive_moneyflow_factors(moneyflow.iloc[::-1], history)
    for window in (5, 20):
        amounts = history.amount.mask(history.amount == 0).groupby(level="instrument").rolling(window).sum().droplevel(0)
        for prefix in ("mf_total_net_amt", "mf_main_net_amt", "mf_elg_net_amt"):
            summed = actual[prefix].groupby(level="instrument").rolling(window).sum().droplevel(0).reindex(actual.index)
            pd.testing.assert_series_equal(actual[f"{prefix}_{window}d"], summed, check_names=False, check_exact=True)
            pd.testing.assert_series_equal(actual[f"{prefix}_ratio_{window}d"], summed.div(amounts).reindex(actual.index),
                                           check_names=False, check_exact=True)


def test_database_frame_builder_reuses_the_exact_model_price_view():
    from backend.data_service import qe_data_service
    from backend.services.advisory_historical_range.inference_inputs import database_input_session

    price = _frame()
    members = ["000001.SZ", "000002.SZ"]
    price.index = price.index.set_levels(members, level="instrument")
    start = price.index.get_level_values("datetime")[0].date()
    end = price.index.get_level_values("datetime")[-1].date()
    daily = price[["close"]].rename(columns={"close": "db_pe_ttm"})
    calls = []

    def read_price(codes, window_start, window_end):
        assert (codes, window_start, window_end) == (members, start, end)
        calls.append("price")
        return price

    builders = {name: (lambda *_: pd.DataFrame()) for name in (
        "load_moneyflow", "load_bak_basic", "load_cyq_perf", "load_sector_data", "load_margin_detail",
    )}
    builders.update(load_daily_basic=lambda *_: daily, load_daily_pv=read_price)
    session = database_input_session(consumer_scope="LOCALSIM", run_id="same-view", source_identity="db",
                                     max_bytes=1024**2)
    session.model_price_reader = read_price
    session.static_builder = bind_readers(qe_data_service.build_static_factors, builders)
    expected = session.static_builder(members, start, end, asof_fill_slow_static=True)
    engine = object.__new__(InferenceEngine)
    engine.input_session = session
    history, fundamental = engine._historical_db_frames(members, start, end)
    assert history is price and calls == ["price", "price"]
    pd.testing.assert_frame_equal(fundamental, expected, check_exact=True)


def test_database_retry_reconstructs_native_source_proof_and_rejects_changed_rows(monkeypatch):
    from contextlib import nullcontext
    from datetime import datetime

    import backend.inference_engine as native
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1

    start = datetime(2026, 1, 2)
    end = datetime(2026, 1, 5)
    clocks = SelectionSignalDayV1(end.date(), end.date(), end.date())
    frames = [_frame().loc[start:end], _frame().loc[start:end]]
    snapshot = {"input_revision_sha256": "unchanged-revision"}
    pit = SimpleNamespace(binding=object(), as_dict=lambda: {"generation": 1})
    engine = object.__new__(InferenceEngine)
    engine.input_session = SimpleNamespace(
        source_plan_route={"source": "DATABASE"}, capture=lambda *_: nullcontext(snapshot),
        model_price_reader=lambda *_: frames[0], model_static_builder=lambda *_: frames[1],
    )
    engine._load_experiment_manifest = lambda _: {}
    engine._get_latest_available_trade_date = lambda target: target
    engine._resolve_inference_start_date = lambda *args, **kwargs: (start, "test")
    engine._get_default_universe_excluding_st = lambda *args, **kwargs: ["A", "B"]
    monkeypatch.setattr(native, "_resolve_inference_pit_identity_for_run", lambda **_: pit)
    monkeypatch.setattr(sources, "session_pit_identity", lambda *a, **kw: pit.as_dict())
    monkeypatch.setattr(sources, "validate_native_window", lambda *a, **kw: None)
    proof = engine._historical_db_frame_proof(*frames, snapshot, universe=["A", "B"], pit=pit,
                                             start=start.date(), end=end.date(), resolution="test")
    previous = {"input_context": {"required_window": 2}, "metadata": {"database_source_frames_sha256": proof}}
    request = dict(workspace="fixture", pit_identity=None, clocks=clocks, previous=previous)
    engine.verify_historical_db_frames(**request)
    frames[1] = frames[1] * 2.0
    with pytest.raises(sources.SourcePlanError, match="SOURCE_INPUT_DRIFT"):
        engine.verify_historical_db_frames(**request)


@pytest.mark.parametrize("ledger_available", [True, False])
def test_database_seed_feature_reuse_verifies_the_original_snapshot(ledger_available):
    from contextlib import contextmanager

    from backend.services.advisory_historical_range.input_source_plan import SourcePlanError

    features = InferenceFeatureSession(max_bytes=2_000_000)
    features.bind_source(("LOCALSIM", "own-batch", "source-plan"))
    first, last = date(2026, 1, 2), date(2026, 1, 5)
    source_frame = _frame()[["close"]].loc["2026-01-02":"2026-01-05"]
    latest = "revision-1"
    physical_reads = []
    version_checks = []

    def captured():
        return {"partition_refs": [{"data_revision": latest}] if ledger_available else None,
                "input_revision_sha256": latest}

    @contextmanager
    def capture_factory(start, end):
        version_checks.append((start, end))
        yield captured()

    def prepare():
        physical_reads.append(latest)
        view = source_frame.copy(deep=True)
        view.attrs["_native_feature_evidence"] = {
            "input_capture": captured(), "database_source_frames_sha256": "captured-frame",
        }
        return view

    engine = object.__new__(InferenceEngine)
    engine.input_session = SimpleNamespace(capture_factory=capture_factory)

    def read():
        return features.evaluate(
            identity="same-date-window-layout",
            calculate=prepare,
            verify_reuse=lambda panel: engine._verify_historical_db_feature_reuse(panel, first, last),
        )

    left = read()
    left.iloc[0, 0] = -1
    actual = read()
    assert actual.iloc[0, 0] == source_frame.iloc[0, 0]
    assert physical_reads == ["revision-1"] * (1 if ledger_available else 2)
    assert version_checks == ([(first, last)] if ledger_available else [])
    latest = "revision-2"
    if ledger_available:
        with pytest.raises(SourcePlanError, match="SOURCE_INPUT_DRIFT"):
            read()
        assert physical_reads == ["revision-1"]
    else:
        assert read().attrs["_native_feature_evidence"]["input_capture"]["input_revision_sha256"] == latest
    features.bind_source(("ADVISORY", "different-batch", "source-plan"))
    assert read().attrs["_native_feature_evidence"]["input_capture"]["input_revision_sha256"] == latest


def test_source_append_revision_population_and_consumer_isolation():
    source, reads = _frame(), []
    def loader(members, start, end):
        reads.append((tuple(members), start, end))
        return InferenceInputSession._slice(source, members, start, end)
    first = InferenceInputSession(consumer_scope="ADVISORY", run_id="own", source_identity="v1")
    days = source.index.get_level_values("datetime").unique()
    for end in days[70:73]:
        result = first.read(dataset="raw", members=["A"], start=days[5].date(), end=end.date(), loader=loader)
        pd.testing.assert_frame_equal(result, loader(["A"], days[5].date(), end.date()))
    assert first.append_reads == 2
    assert reads[2][1] == (days[70] + pd.Timedelta(days=1)).date()
    source.iloc[20, source.columns.get_loc("close")] = 200
    first.invalidate(source_identity="v2")
    revised = first.read(dataset="raw", members=["A", "B"], start=days[5].date(), end=days[72].date(), loader=loader)
    assert 200 in revised.close.values
    other = InferenceInputSession(consumer_scope="LOCALSIM", run_id="own", source_identity="v2")
    other.read(dataset="raw", members=["A", "B"], start=days[5].date(), end=days[72].date(), loader=loader)
    assert other.reads == 1 and other.hits == 0
    revised.iloc[0, 0] = -99
    reread = first.read(dataset="raw", members=["A", "B"], start=days[5].date(), end=days[72].date(), loader=loader)
    assert reread.iloc[0, 0] != -99


def test_unknown_recursive_factor_keeps_moving_origin_and_no_future_rows():
    source = _frame()
    session = InferenceInputSession(consumer_scope="ADVISORY", run_id="r", source_identity="revision")
    def reader(members, start, end):
        return session._slice(source, members, start, end)
    dates = source.index.get_level_values("datetime").unique()
    for position in (72, 73):
        start, end = dates[position - 70].date(), dates[position].date()
        legal = session.read(dataset="pv", members=["A", "B"], start=start, end=end, loader=reader)
        expected = reader(["A", "B"], start, end)
        def recursive(frame):
            return frame.close.groupby(level="instrument").transform(lambda x: x.ewm(span=14, min_periods=10).mean())
        pd.testing.assert_series_equal(recursive(legal), recursive(expected))
        assert legal.index.get_level_values("datetime").max().date() == end


def test_pool_change_reads_new_member_history_and_only_common_member_delta():
    source, reads = _frame(), []
    session = InferenceInputSession(consumer_scope="ADVISORY", run_id="r", source_identity="revision")
    def loader(members, start, end):
        reads.append((tuple(members), start, end))
        return session._slice(source, members, start, end)
    dates = source.index.get_level_values("datetime").unique()
    session.read(dataset="raw", members=["A"], start=dates[2].date(), end=dates[75].date(), loader=loader)
    actual = session.read(dataset="raw", members=["A", "B"], start=dates[3].date(), end=dates[76].date(), loader=loader)
    pd.testing.assert_frame_equal(actual, session._slice(source, ["A", "B"], dates[3].date(), dates[76].date()))
    assert reads[1:] == [(("A",), (dates[75] + pd.Timedelta(days=1)).date(), dates[76].date()),
                         (("B",), dates[3].date(), dates[76].date())]
    # A new package with a longer warm-up gets the missing PREFIX, not an
    # incorrectly reused shorter history, and never another consumer's result.
    actual = session.read(dataset="raw", members=["A", "B"], start=dates[0].date(), end=dates[76].date(), loader=loader)
    pd.testing.assert_frame_equal(actual, session._slice(source, ["A", "B"], dates[0].date(), dates[76].date()))
    assert reads[-1][1:] == (dates[0].date(), (dates[3] - pd.Timedelta(days=1)).date())


def test_source_disjoint_reverse_and_evicted_views_never_claim_unread_gap():
    source, reads = _frame(), []
    days = source.index.get_level_values("datetime").unique()
    session = InferenceInputSession(consumer_scope="ADVISORY", run_id="r", source_identity="v1")
    def loader(members, start, end):
        reads.append((tuple(members), start, end))
        return session._slice(source, members, start, end)
    for first, last in ((10, 20), (40, 50), (15, 45), (2, 5), (3, 4)):
        actual = session.read(dataset="pv", members=["A"], start=days[first].date(), end=days[last].date(), loader=loader)
        pd.testing.assert_frame_equal(actual, session._slice(source, ["A"], days[first].date(), days[last].date()))
        assert reads[-1][2] <= days[last].date() or (first, last) == (3, 4)
    assert len(reads) == 4 and session.hits == 2
    session.max_bytes = 0
    session.read(dataset="other", members=["B"], start=days[0].date(), end=days[70].date(), loader=loader)
    session.invalidate(source_identity="v2")
    for _ in range(2):
        session.read(dataset="pv", members=["A"], start=days[0].date(), end=days[70].date(), loader=loader)
    assert session.retained_bytes == 0
    before = len(reads)
    assert session.read(dataset="pv", members=[], start=days[0].date(), end=days[70].date(), loader=loader).empty
    assert len(reads) == before


def test_known_alpha_overlap_equals_full_recompute_and_invalidates_correction():
    source = _frame()
    cached = InferenceEngine(feature_session=InferenceFeatureSession())
    reference = InferenceEngine()
    dates = source.index.get_level_values("datetime").unique()
    columns = ["KLEN", "WVMA60", "CORR10", "CORD60", "RSQR20", "ROC60"]
    for end in (dates[75], dates[76]):
        legal = source.loc[(source.index.get_level_values("datetime") >= dates[2])
                           & (source.index.get_level_values("datetime") <= end)]
        pd.testing.assert_frame_equal(cached._compute_alpha158_sequence(legal, columns, 5),
                                      reference._compute_alpha158_sequence(legal, columns, 5))
    assert cached.feature_session.hits == 4
    source.loc[(dates[74], "A"), "close"] += 1
    pd.testing.assert_frame_equal(cached._compute_alpha158_sequence(source, columns, 5),
                                  reference._compute_alpha158_sequence(source, columns, 5))



@pytest.mark.parametrize("correct_remaining_stock", [False, True])
def test_alpha158_subset_projection_checks_actual_causal_inputs(correct_remaining_stock):
    source = _frame()
    dates = source.index.get_level_values("datetime").unique()
    source = source.drop([(dates[9], "A"), (dates[25], "B")])
    columns = ["KLEN", "KLOW", "WVMA5", "CORR10", "CORD60", "RSQR20", "RESI5", "STD5", "ROC60"]
    features = InferenceFeatureSession(keep_rolling_rows=True)
    candidate = InferenceEngine(feature_session=features)
    candidate.input_session = SimpleNamespace(frozen_prediction_prefix=object())
    reference = InferenceEngine()
    candidate._compute_alpha158_sequence(source.loc[:dates[75]], columns, 5)
    child = source.loc[dates[1]:dates[76]]
    child = child.loc[child.index.get_level_values("instrument") == "A"].copy()
    if correct_remaining_stock:
        child.loc[(dates[75], "A"), "close"] += 1.0
    actual = candidate._compute_alpha158_sequence(child, columns, 5)
    expected = reference._compute_alpha158_sequence(child, columns, 5)
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert features.rolling_projection_hits == (3 if correct_remaining_stock else 4)
    assert features.rolling_calculations == (7 if correct_remaining_stock else 6)


def test_equal_alpha_tails_do_not_erase_native_population_order_at_warmup_origin():
    source = _frame()
    dates = source.index.get_level_values("datetime").unique()
    source = source.drop([(day, "A") for day in dates[3:6]])
    cached = InferenceEngine(feature_session=InferenceFeatureSession())
    reference = InferenceEngine(performance_reference=True)
    columns = ["WVMA5", "STD5", "ROC60"]
    for origin in (dates[0], dates[3], dates[0]):
        view = source.loc[source.index.get_level_values("datetime") >= origin]
        pd.testing.assert_frame_equal(cached._compute_alpha158_sequence(view, columns, 1),
                                      reference._compute_alpha158_sequence(view, columns, 1), check_exact=True)
    assert (cached.feature_session.panel_hits, cached.feature_session.panel_computations) == (1, 2)


def test_database_views_use_cutoff_only_adjustments_without_public_global_patch(monkeypatch):
    from backend.data_service import api, qe_data_service
    from backend.data_service.adj_factor_provider import AdjFactorProvider
    from backend.services.advisory_historical_range.inference_inputs import database_input_session
    days = pd.date_range("2026-01-01", periods=3)
    index = pd.MultiIndex.from_product([days, ["A"]], names=["datetime", "instrument"])
    source = pd.DataFrame({"open": 10., "high": 10., "low": 10., "close": 10., "volume": 100., "amount": 1000.}, index=index)
    queries = []
    def raw(codes, start, end, **kwargs):
        assert kwargs["adj"] == "none" and not kwargs["allow_xtquant_fallback"] and not kwargs["allow_tushare_adj_fallback"]
        queries.append(end.date())
        return InferenceInputSession._slice(source, codes, start.date(), end.date())
    def adjustment(self, codes, first, last):
        assert self.use_tushare_fallback is False
        queries.append(last)
        frame = pd.DataFrame({"trade_date": days, "ts_code": "A", "adj_factor": [1., 2., 200.]})
        return frame.loc[(frame.trade_date >= pd.Timestamp(first)) & (frame.trade_date <= pd.Timestamp(last))]
    original_static_pv = qe_data_service.load_daily_pv
    monkeypatch.setattr(api, "get_history_window", raw)
    monkeypatch.setattr(AdjFactorProvider, "get_adj_factor", adjustment)
    session = database_input_session(consumer_scope="ADVISORY", run_id="r", source_identity="revision", max_bytes=1024**2)
    end = days[1].date()
    engine_view = session.price_reader(["A"], days[0].date(), end)
    static_view = session.static_builder.__globals__["load_daily_pv"](["A"], days[0].date(), end)
    assert engine_view.close.tolist() == [10., 10.] and engine_view.factor.tolist() == [.5, 1.]
    assert static_view.close.tolist() == [5., 10.] and static_view.volume.tolist() == [200., 100.]
    assert queries == [end, end] and qe_data_service.load_daily_pv is original_static_pv


def test_builder_binding_never_modifies_public_or_other_consumers():
    # FunctionType uses copied globals, not module mutation.
    def builder():
        return _test_public_reader()
    first = bind_readers(builder, {"_test_public_reader": lambda: "advisory"})
    second = bind_readers(builder, {"_test_public_reader": lambda: "localsim"})
    assert (first(), second(), builder()) == ("advisory", "localsim", "public")


def test_uncacheable_unknown_factor_and_budget_never_become_package_gate():
    cache = InferenceFeatureSession(max_bytes=0)
    result = _frame()
    for _ in range(2):
        pd.testing.assert_frame_equal(cache.evaluate(identity="source-code-input", calculate=lambda: result), result)
    assert cache.retained_bytes == cache.hits == 0
    assert cache.dynamic_identity(module=SimpleNamespace(), function=lambda: result, input_identity="x") is None
    session = InferenceInputSession(consumer_scope="ADVISORY", run_id="r", source_identity="v1", max_bytes=0)
    with pytest.raises(ValueError, match="outside"):
        session.read(dataset="bad", members=["A", "B"], start=date(2026, 1, 1), end=date(2026, 1, 2), loader=lambda *args: result)


def test_feature_provenance_revision_and_consumer_change_invalidate_even_equal_values():
    cache = InferenceFeatureSession()
    calls = []
    for scope in (("ADVISORY", "r", "v1"), ("ADVISORY", "r", "v1"),
                  ("ADVISORY", "r", "v2"), ("LOCALSIM", "r", "v2")):
        cache.bind_source(scope)
        def calculate():
            calls.append(scope)
            return _frame()
        cache.evaluate(identity="identical-code-and-values", calculate=calculate)
    assert len(calls) == 3 and cache.hits == 1


def test_unbound_factor_initialization_or_dependency_is_not_an_eligibility_gate():
    from backend.services.advisory_historical_range.inference_features import _self_contained_factor
    inputs = ("daily_pv.h5", "static_factors.parquet")
    assert _self_contained_factor(b'import pandas as pd\nx = pd.read_hdf("daily_pv.h5")\ny = x.close.pct_change()', inputs)
    for source in (b'import numpy as np\nx = np.random.normal()', b'from own_mutable_helper import function',
                   b'import pandas as pd\nx = pd.Timestamp.now()', b'import pandas as pd\nx = pd.read_hdf("/external/data.h5")',
                   b'from numpy.random import normal\nx = normal(size=3)',
                   b'from numpy import random as rng\nx = rng.normal(size=3)',
                   b'import numpy as np\nx = np.load("external.npy")',
                   b'import pandas as pd\nx = pd.HDFStore("external.h5")',
                   b'import os\nx = os.path.exists("../static_factors.parquet")',
                   b'import os\nx = os.listdir(".")',
                   b'from pathlib import Path\nx = Path(__file__).parent.name',
                   b'from numpy import *\nx = load("external.npy")'):
        assert not _self_contained_factor(source, inputs)
    wrapper_factor = (
        b'from pathlib import Path\nimport pandas as pd\n'
        b'DATA_DIR = Path(__file__).resolve().parent.parent\n'
        b'x = pd.read_hdf(DATA_DIR / "daily_pv.h5")\n'
        b'x.to_hdf(Path(__file__).resolve().parent / "result.h5", key="data")'
    )
    assert _self_contained_factor(wrapper_factor, inputs)
    assert not _self_contained_factor(wrapper_factor.replace(b'daily_pv.h5', b'../daily_pv.h5'), inputs)
    assert not _self_contained_factor(wrapper_factor + b'\npath = DATA_DIR.parent', inputs)
    # A cache miss never prohibits calculation of that supported factor.
    cache = InferenceFeatureSession(max_bytes=0)
    pd.testing.assert_frame_equal(cache.evaluate(identity="uncached-original", calculate=_frame), _frame())


def test_generated_factors_share_input_without_opening_hdf(tmp_path, monkeypatch):
    from importlib.util import module_from_spec, spec_from_file_location

    from backend.services.advisory_historical_range.inference_features import SharedFactorFrames
    from backend.services.strategy_package.live_inference import QEExperimentRuntimeAssetResolver

    first = tmp_path / "first.py"
    second = tmp_path / "second.py"
    unsupported = tmp_path / "other.py"
    indirect = tmp_path / "indirect.py"
    first.write_text(
        'import pandas as pd\n'
        'data = pd.read_hdf("daily_pv.h5", key="data")\n'
        'data["close"] *= 2\n'
        'data[["close"]].to_hdf("result.h5", key="data", mode="w")\n',
        encoding="utf-8",
    )
    second.write_text(
        'import os\nimport pandas as pd\nfrom pathlib import Path\n'
        'DATA_DIR = Path(__file__).resolve().parent.parent\n'
        'pv = pd.read_hdf(DATA_DIR / "daily_pv.h5")\n'
        'columns = ["value"]\n'
        'assert os.path.exists("./static_factors.parquet")\n'
        'basic = pd.read_parquet(DATA_DIR / "static_factors.parquet", columns=columns)\n'
        '(pv["close"] + basic["value"]).to_hdf(Path(__file__).resolve().parent / "result.h5", key="data")\n',
        encoding="utf-8",
    )
    unsupported.write_text(first.read_text().replace('key="data")', 'key="data", columns=["close"])'), encoding="utf-8")
    indirect.write_text(first.read_text().replace('data = pd.read_hdf(', 'load = pd.read_hdf\ndata = load('), encoding="utf-8")
    generated = tmp_path / "generated.py"
    generated.write_text(QEExperimentRuntimeAssetResolver._build_factor_entry_source(
        None, factor_files={"first": first, "second": second, "other": unsupported, "indirect": indirect}, path_converter=None,
    ), encoding="utf-8")
    spec = spec_from_file_location("shared_factor_fixture", generated)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)

    price = _frame().assign(**{"$close": 0.0})
    fundamental = pd.DataFrame({"value": 1.0}, index=price.index)
    # Compare against the same generated native adapter with real HDF input/output.
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    price.to_hdf(tmp_path / "daily_pv.h5", key="data")
    fundamental.to_parquet(tmp_path / "static_factors.parquet")
    native_first, native_second = module.calculate_001_first(), module.calculate_002_second()
    isolated_cwd = tmp_path / "no_inputs"
    isolated_cwd.mkdir()
    monkeypatch.chdir(isolated_cwd)
    shared = SharedFactorFrames(module, price, fundamental)
    monkeypatch.setattr(pd, "read_hdf", lambda *a, **k: pytest.fail("shared factor read an HDF"))
    monkeypatch.setattr(pd, "read_parquet", lambda *a, **k: pytest.fail("shared factor read a Parquet"))
    monkeypatch.setattr(pd.DataFrame, "to_hdf", lambda *a, **k: pytest.fail("shared factor wrote an HDF"))
    pd.testing.assert_frame_equal(shared.prepare(module.calculate_001_first)(), native_first, check_exact=True)
    pd.testing.assert_frame_equal(shared.prepare(module.calculate_002_second)(), native_second, check_exact=True)
    assert shared.prepare(module.calculate_003_other) is None
    assert shared.prepare(module.calculate_004_indirect) is None
    assert (shared.reads, shared.factors) == (3, 2)


def test_assembled_dynamic_panel_isolates_returned_values_and_requires_exact_order_and_revision():
    cache = InferenceFeatureSession()
    cache.bind_source(("ADVISORY", "batch", "frozen-revision"))
    frame = _frame()
    identities = (("first", "first-code-and-input"), ("second", "second-code-and-input"))

    def calculate():
        return frame.copy()

    built = cache.evaluate_dynamic_panel(ordered_identities=identities, calculate=calculate)
    built.iloc[0, 0] = -100
    hit = cache.evaluate_dynamic_panel(
        ordered_identities=identities,
        calculate=lambda: pytest.fail("assembled matrix must be reused"),
    )
    pd.testing.assert_frame_equal(hit, frame)
    hit.iloc[0, 0] = -200
    pd.testing.assert_frame_equal(
        cache.evaluate_dynamic_panel(ordered_identities=identities, calculate=calculate), frame,
    )
    cache.evaluate_dynamic_panel(ordered_identities=identities[::-1], calculate=calculate)
    cache.bind_source(("ADVISORY", "batch", "revised-input"))
    cache.evaluate_dynamic_panel(ordered_identities=identities, calculate=calculate)
    assert (cache.panel_hits, cache.panel_computations, cache.computations) == (2, 3, 0)


def test_frozen_panel_crosses_process_scopes_only_at_exact_file_and_layout_identity(tmp_path):
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore

    store = FeaturePanelStore(root=tmp_path, max_bytes=4 * 1024**2)
    first = InferenceFeatureSession(panel_store=store)
    first.bind_source(("LOCALSIM", "run_a", "local-plan"), frozen_feature_scope="frozen:2026-04-07:pit-a")
    inputs = (("a", "formula-and-actual-input-1"),)
    frame = _frame().astype("float32").iloc[::-1]
    nonfinite = np.array([0xFFC10025, 0x7FC00000, 0x80000000], dtype=np.uint32).view(np.float32)
    frame.iloc[:3, 0] = nonfinite
    first.evaluate_dynamic_panel(ordered_identities=inputs, calculate=lambda: frame)
    assert first.persisted_panel_writes == 1

    other = InferenceFeatureSession(panel_store=FeaturePanelStore(root=tmp_path, max_bytes=4 * 1024**2))
    other.bind_source(("ADVISORY", "run_b", "other-plan"), frozen_feature_scope="frozen:2026-04-07:pit-a")
    actual = other.evaluate_dynamic_panel(
        ordered_identities=inputs, calculate=lambda: pytest.fail("exact panel must be read from disk"),
    )
    pd.testing.assert_frame_equal(actual, frame, check_exact=True)
    np.testing.assert_array_equal(actual.iloc[:3, 0].to_numpy().view(np.uint32), nonfinite.view(np.uint32))
    assert other.persisted_panel_hits == 1

    for frozen_scope, requested in [
        (None, inputs), ("frozen:2026-04-07:pit-b", inputs),
        ("frozen:2026-04-07:pit-a", (("a", "formula-and-actual-input-2"),)),
    ]:
        current = InferenceFeatureSession(panel_store=store)
        current.bind_source(("ADVISORY", "run_c", "source"), frozen_feature_scope=frozen_scope)
        current.evaluate_dynamic_panel(ordered_identities=requested, calculate=lambda: frame)
        assert current.persisted_panel_hits == 0 and current.panel_computations == 1


def test_corrupt_panel_is_retained_and_never_supplies_a_result(tmp_path, caplog):
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore

    store = FeaturePanelStore(root=tmp_path, max_bytes=1024**2)
    key = "a" * 64
    assert store.publish(key, _frame())
    panel = tmp_path / "aa" / key / "panel.parquet"
    damaged = b"short corrupted file"
    panel.write_bytes(damaged)
    assert store.read(key) is None
    assert "rejected" in caplog.text
    assert not store.publish(key, _frame())
    assert panel.read_bytes() == damaged


def test_feature_panel_store_preserves_previous_entries_at_capacity(tmp_path):
    from backend.services.advisory_historical_range.feature_panel_store import FeaturePanelStore

    normal = FeaturePanelStore(root=tmp_path, max_bytes=1024**2)
    first = "a" * 64
    assert normal.publish(first, _frame())
    panel = tmp_path / "aa" / first / "panel.parquet"
    bounded = FeaturePanelStore(root=tmp_path, max_bytes=panel.stat().st_size)
    assert not bounded.publish("b" * 64, _frame())
    pd.testing.assert_frame_equal(bounded.read(first), _frame(), check_exact=True)
