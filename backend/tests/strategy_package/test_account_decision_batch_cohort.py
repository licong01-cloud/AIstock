from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.services.strategy_package import account_decision_inference as inference
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError


def frame_fixture(monkeypatch, *, missing_domain=False):
    days = [date(2026, 1, day) for day in (1, 2, 5, 6)]
    index = pd.MultiIndex.from_product([pd.to_datetime(days), ["A", "B"]], names=["datetime", "instrument"])
    prices = pd.DataFrame({"close": [1.0, 100.0] * len(days)}, index=index)
    observed_calls = []

    class File:
        def members(self, day):
            return ["A", "B"] if day >= days[-1] else ["A"]

        def h5(self, name, members, first, last, columns):
            observed_calls.append(members)
            frame = prices.loc[pd.Timestamp(first):pd.Timestamp(last)]
            if missing_domain:
                return frame.iloc[:0]
            return frame if members is None else frame.loc[lambda x: x.index.get_level_values("instrument").isin(members)]

        def static_factors(self, members, first, last):
            return prices.loc[pd.Timestamp(first):pd.Timestamp(last)].loc[lambda x: x.index.get_level_values("instrument").isin(members)].rename(columns={"close": "dummy"})

    class Session:
        file_dataset = File()

        def close(self):
            pass

    class Alpha:
        def __init__(self, *_, **kwargs):
            self.start, self.end = kwargs["start"], kwargs["end"]

        def _alpha(self, _):
            frame = prices.loc[pd.Timestamp(self.start):pd.Timestamp(self.end)].copy()
            frame.columns = pd.MultiIndex.from_tuples([("feature", "BASE")])
            return frame

    def dynamic(**kwargs):
        frame = kwargs["price"]
        values = frame["close"].groupby(level="datetime").rank(pct=True)
        return values.loc[kwargs["first"]:kwargs["last"]].to_frame("cross_rank")

    role = SimpleNamespace(component_id="main", model=SimpleNamespace(model_type="LSTM"),
                           factor_ids=("cross_rank",), factor_order=("BASE", "cross_rank"))
    manifest = SimpleNamespace(
        source_evidence={"runtime_asset_admission": {"self_check_summary": {"account_decision_windows": {"main": 1}}}},
        runtime_assets=SimpleNamespace(alpha158=SimpleNamespace(model_dump=lambda **_: {})), factor_set=[],
    )
    monkeypatch.setattr(inference, "require_runtime_asset_admission", lambda _: None)
    monkeypatch.setattr(inference, "account_decision_roles", lambda _: (role,))
    monkeypatch.setattr(inference, "load_signed", lambda *_: b"{}")
    monkeypatch.setattr(inference, "find_alpha158_node", lambda _: {"kwargs": {"config": {"feature": [["BASE"], ["$close"]]}}})
    monkeypatch.setattr(inference, "FrozenQlibBatch", Alpha)
    monkeypatch.setattr(inference, "build_account_dynamic_panel", dynamic)
    monkeypatch.setattr(inference.sources, "create_input_session", lambda *_, **__: Session())
    monkeypatch.setattr(inference.sources, "resolve_prediction_source", lambda *_: {"source": "DATASET_FILES", "history_start": str(days[0]), "file_binding_hash": "1" * 64})
    plan = {"trading_calendar": [str(day) for day in days], "consumer_scope": "ADVISORY", "run_id": "own-run"}

    def prepare(last):
        requested = [day for day in days if days[2] <= day <= last]
        return inference.prepare_role_frames(manifest=manifest, store=None, plan=plan,
            clocks=tuple(SelectionSignalDayV1(day, day, day) for day in requested), workspace=None)

    return prepare, observed_calls, days


def test_later_pit_admission_does_not_change_earlier_cross_sectional_features(monkeypatch):
    prepare, calls, days = frame_fixture(monkeypatch)
    short, longer = prepare(days[2]), prepare(days[3])
    first = pd.Timestamp(days[2])
    pd.testing.assert_frame_equal(short.roles["main"].loc[:first], longer.roles["main"].loc[:first])
    assert short.roles["main"].loc[(first, "A"), "cross_rank"] == 0.5
    assert (first, "B") not in short.roles["main"].index
    assert short.context["source_members"][str(days[2])] == ["A"]
    assert calls == [None, None]


def test_empty_native_observation_domain_does_not_fall_back_to_the_pit_union(monkeypatch):
    prepare, _, days = frame_fixture(monkeypatch, missing_domain=True)
    with pytest.raises(DataUnavailableError, match="empty frozen observation domain"):
        prepare(days[2])
