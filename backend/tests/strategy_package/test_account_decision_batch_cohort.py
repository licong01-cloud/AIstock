from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.services.strategy_package import account_decision_inference as inference
from backend.services.strategy_package.account_decision_inference import ROLE_INPUT_UNIT_RECEIPTS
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


@pytest.fixture
def frozen_money_flow_panel():
    columns = ("LargeOrder_Cost_Interaction", "ChipWinnerRateEliteBuyIntensity", "dynamic_flow_volatility_sentiment")
    other = tuple(f"feature_{index}" for index in range(40))
    order = columns[:1] + other + columns[1:]
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2026-01-05"), "A"), (pd.Timestamp("2026-11-27"), "B")],
        names=["datetime", "instrument"],
    )
    raw = pd.DataFrame(7.0, index=index, columns=order)
    raw.loc[:, list(columns)] = ((10000.0, -10000.0, 0.0), (float("nan"), float("inf"), 1000.0))
    processor = SimpleNamespace(sha256="5c00df17dbb5bee001e687fd6517358756162fde3e064cc0f5cd91aadcf010a9")
    roles = tuple(SimpleNamespace(component_id=name, factor_order=order, model=SimpleNamespace(
        sha256=weight, preprocessor_asset=processor,
    )) for name, weight in (
        ("main_lstm_2026", "6aa7da5a9fdd034ea73c130544393650f13708b7de0f134752126a2c13720799"),
        ("last_buy_lstm_2024", "964d9791eaaccad1d10517f64023a6821c2e4ad08bf5b2fed7d96c97e8280365"),
    ))
    return columns, order, raw, roles


def test_r2719_lstm_input_units_apply_once_and_preserve_other_roles(frozen_money_flow_panel):
    columns, order, raw, roles = frozen_money_flow_panel
    unrelated = SimpleNamespace(component_id="sell_gat_123", factor_order=order)
    panels, receipts = inference._apply_role_input_units((*roles, unrelated), {order: raw})

    expected = raw.copy()
    expected.loc[:, list(columns)] = ((1.0, -1.0, 0.0), (float("nan"), float("inf"), 0.1))
    for role in roles:
        pd.testing.assert_frame_equal(panels[role.component_id], expected)
        assert receipts[role.component_id]["contract"]["weight_sha256"] == role.model.sha256
    assert panels[unrelated.component_id] is raw
    assert unrelated.component_id not in receipts
    assert raw.iloc[0][columns[0]] == 10000.0
    inference._verify_processor_input_units(inference.AccountRoleFrames(
        panels, {ROLE_INPUT_UNIT_RECEIPTS: receipts}, None,
    ), roles)


@pytest.mark.parametrize("fault", ["omitted", "repeated", "missing_receipt"])
def test_r2719_rejects_wrong_processor_inputs_before_opening_model(
    frozen_money_flow_panel, fault, monkeypatch,
):
    columns, order, raw, roles = frozen_money_flow_panel
    panels, receipts = inference._apply_role_input_units(roles, {order: raw})
    first = roles[0].component_id
    context = {ROLE_INPUT_UNIT_RECEIPTS: receipts}
    if fault == "omitted":
        panels[first] = raw
    elif fault == "repeated":
        panels[first] = panels[first].assign(**panels[first].loc[:, list(columns)].div(10000))
    else:
        context = {}
    monkeypatch.setattr(inference, "account_decision_roles", lambda _: roles)
    with pytest.raises(DataUnavailableError) as exc:
        inference.score_account_role_frames(
            manifest=None, store=None, workspace=None, frames=inference.AccountRoleFrames(panels, context, None),
            first=date(2026, 1, 5), last=date(2026, 11, 27),
        )
    expected = "R2719_INPUT_UNIT_RECEIPT" if fault == "missing_receipt" else "R2719_INPUT_UNIT_VALUES"
    assert exc.value.context["reason_code"] == expected
