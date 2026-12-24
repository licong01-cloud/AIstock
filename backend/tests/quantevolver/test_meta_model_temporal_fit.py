"""Temporal causality and sign-preservation regression tests for MetaModelCombiner."""
import numpy as np
import pandas as pd
import pytest

from backend.services.quantevolver.meta_model import MetaModelCombiner


def panels():
    rng = np.random.default_rng(42)
    names = [f"stock{i:02}" for i in range(12)]
    fit_index = pd.MultiIndex.from_product(
        [pd.bdate_range("2024-01-01", periods=20), names],
        names=["datetime", "instrument"],
    )
    apply_index = pd.MultiIndex.from_product(
        [pd.bdate_range("2024-03-01", periods=3), names],
        names=fit_index.names,
    )
    fit = {
        g: pd.DataFrame({"score": rng.normal(size=len(fit_index))}, index=fit_index)
        for g in ("a", "b")
    }
    application = {
        g: pd.DataFrame({"score": rng.normal(size=len(apply_index))}, index=apply_index)
        for g in fit
    }
    labels = -fit["a"]["score"] + 0.7 * fit["b"]["score"]
    ends = pd.Series(
        fit_index.get_level_values("datetime") + pd.Timedelta(days=20),
        index=fit_index,
    )
    return application, fit, labels, ends


@pytest.mark.parametrize("method", ["ols", "stacking"])
def test_explicit_past_fit_ignores_application_labels(method):
    if method == "stacking":
        pytest.importorskip("lightgbm")
    application, fit, labels, ends = panels()
    combiner = MetaModelCombiner(method=method)
    kwargs = dict(fit_group_predictions=fit, fit_actual_returns=labels, fit_label_end=ends)
    p1, w1 = combiner.fit_and_combine(
        application, pd.Series(1.0, index=application["a"].index), **kwargs
    )
    p2, w2 = combiner.fit_and_combine(
        application, pd.Series(-100.0, index=application["a"].index), **kwargs
    )
    pd.testing.assert_frame_equal(p1, p2)
    assert w1 == w2
    assert p1.index.equals(application["a"].index)
    assert combiner.last_fit_metadata["fit_end"] < combiner.last_fit_metadata["apply_start"]
    assert combiner.last_fit_metadata["fit_label_end_max"] < combiner.last_fit_metadata["apply_start"]
    assert combiner.last_fit_metadata["application_labels_used"] is False
    if method == "ols":
        assert w1["a"] < 0 and w1["b"] > 0
        assert sum(abs(v) for v in w1.values()) == pytest.approx(1.0)
        expected = application["a"]["score"] * w1["a"] + application["b"]["score"] * w1["b"]
        pd.testing.assert_series_equal(p1["score"], expected.rename("score"))
        assert combiner.last_fit_metadata["diagnostic_kind"] == "signed_signal_coefficients"
    else:
        assert combiner.last_fit_metadata["diagnostic_kind"] == "feature_importance_not_allocation_weights"


@pytest.mark.parametrize("method", ["ols", "stacking"])
@pytest.mark.parametrize(
    "invalid",
    [
        "missing",
        "overlap",
        "immature",
        "wrong_groups",
        "missing_maturity",
        "nonfinite",
        "duplicate",
        "nat",
        "early_maturity",
        "apply_nan",
        "numeric_index",
        "non_series_labels",
    ],
)
def test_invalid_training_contract_fails_before_fitting(method, invalid, monkeypatch):
    import builtins

    original_import = builtins.__import__

    def reject_learner_import(name, *args, **kwargs):
        if name in {"sklearn.linear_model", "lightgbm"}:
            raise AssertionError("learner imported before invalid contract rejected")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", reject_learner_import)
    application, fit, labels, ends = panels()
    args = dict(fit_group_predictions=fit, fit_actual_returns=labels, fit_label_end=ends)
    reason = "qe_meta_fit_inputs_required"
    if invalid == "missing":
        args = {}
    elif invalid == "overlap":
        args.update(
            fit_group_predictions=application,
            fit_actual_returns=pd.Series(1.0, index=application["a"].index),
            fit_label_end=pd.Series(pd.Timestamp("2024-03-10"), index=application["a"].index),
        )
        reason = "qe_meta_fit_apply_overlap"
    elif invalid == "immature":
        args["fit_label_end"] = ends.copy()
        args["fit_label_end"].iloc[-1] = pd.Timestamp("2024-03-01")
        reason = "qe_meta_fit_labels_not_mature"
    elif invalid == "wrong_groups":
        args["fit_group_predictions"] = {"a": fit["a"], "different": fit["b"]}
        reason = "qe_meta_fit_group_mismatch"
    elif invalid == "missing_maturity":
        args["fit_label_end"] = ends.iloc[:-1]
        reason = "qe_meta_fit_maturity_incomplete"
    elif invalid == "nonfinite":
        args["fit_actual_returns"] = labels.copy()
        args["fit_actual_returns"].iloc[0] = float("inf")
        reason = "qe_meta_fit_nonfinite"
    elif invalid == "duplicate":
        args["fit_actual_returns"] = pd.concat([labels, labels.iloc[:1]])
        reason = "qe_meta_fit_index_invalid"
    elif invalid == "nat":
        args["fit_label_end"] = ends.copy()
        args["fit_label_end"].iloc[0] = pd.NaT
        reason = "qe_meta_fit_maturity_incomplete"
    elif invalid == "early_maturity":
        args["fit_label_end"] = ends - pd.Timedelta(days=21)
        reason = "qe_meta_fit_maturity_invalid"
    elif invalid == "apply_nan":
        application["a"].iloc[0, 0] = float("nan")
        reason = "qe_meta_fit_nonfinite"
    elif invalid == "numeric_index":
        bad_idx = pd.Index(range(len(labels)))
        args["fit_group_predictions"] = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=bad_idx)
            for g, df in fit.items()
        }
        args["fit_actual_returns"] = pd.Series(labels.to_numpy(), index=bad_idx)
        args["fit_label_end"] = pd.Series(ends.to_numpy(), index=bad_idx)
        reason = "qe_meta_fit_index_invalid"
    elif invalid == "non_series_labels":
        args["fit_actual_returns"] = labels.to_frame("ret")
        reason = "qe_meta_fit_inputs_invalid"
    with pytest.raises(ValueError, match=reason):
        MetaModelCombiner(method=method).fit_and_combine(application, **args)


def test_ols_degenerate_fit_does_not_silently_turn_into_equal_weights():
    application, fit, labels, ends = panels()
    with pytest.raises(ValueError, match="qe_meta_fit_degenerate_coefficients"):
        MetaModelCombiner(method="ols").fit_and_combine(
            application,
            fit_group_predictions=fit,
            fit_actual_returns=labels * 0,
            fit_label_end=ends,
        )


def test_ols_invalid_ridge_alpha_rejected():
    application, fit, labels, ends = panels()
    with pytest.raises(ValueError, match="qe_meta_fit_hyperparam_invalid"):
        MetaModelCombiner(method="ols", cv_params={"ridge_alpha": -1.0}).fit_and_combine(
            application,
            fit_group_predictions=fit,
            fit_actual_returns=labels,
            fit_label_end=ends,
        )


def test_ols_lookback_slices_mature_past_window_only():
    application, fit, labels, ends = panels()
    combiner = MetaModelCombiner(method="ols", lookback_days=5)
    combined, weights = combiner.fit_and_combine(
        application,
        fit_group_predictions=fit,
        fit_actual_returns=labels,
        fit_label_end=ends,
    )
    assert combiner.last_fit_metadata["fit_rows"] == 5 * 12
    assert combiner.last_fit_metadata["fit_end"] < combiner.last_fit_metadata["apply_start"]
    assert weights["a"] < 0 and weights["b"] > 0
    assert len(combined) == len(application["a"])


def test_stacking_zero_importance_does_not_fabricate_equal_weights():
    pytest.importorskip("lightgbm")
    application, fit, labels, ends = panels()
    combiner = MetaModelCombiner(method="stacking")
    _, weights = combiner.fit_and_combine(
        application,
        fit_group_predictions=fit,
        fit_actual_returns=labels * 0,
        fit_label_end=ends,
    )
    assert weights == {"a": 0.0, "b": 0.0}
    assert combiner.last_fit_metadata["diagnostic_kind"] == "feature_importance_not_allocation_weights"


def test_existing_equal_and_ic_calls_keep_their_semantics():
    application, _, _, _ = panels()
    equal, weights = MetaModelCombiner(method="equal").fit_and_combine(application)
    pd.testing.assert_series_equal(
        equal["score"],
        ((application["a"]["score"] + application["b"]["score"]) / 2).rename("score"),
    )
    assert weights == {"a": 0.5, "b": 0.5}
    labels = application["a"]["score"] + application["b"]["score"]
    ic, ic_weights = MetaModelCombiner(method="ic_weighted").fit_and_combine(application, labels)
    assert sum(ic_weights.values()) == pytest.approx(1)
    assert all(w > 0 for w in ic_weights.values()) and len(ic) == len(equal)
