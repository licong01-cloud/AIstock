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
        "object_numeric_fit_index",
        "category_numeric_fit_index",
        "object_numeric_apply_index",
        "object_numeric_maturity",
        "object_bool_maturity",
        "canonical_dup_fit_multiindex",
        "canonical_dup_apply_multiindex",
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
    elif invalid == "object_numeric_fit_index":
        bad_idx = pd.Index([20250101 + i for i in range(len(labels))], dtype=object)
        args["fit_group_predictions"] = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=bad_idx)
            for g, df in fit.items()
        }
        args["fit_actual_returns"] = pd.Series(labels.to_numpy(), index=bad_idx)
        args["fit_label_end"] = pd.Series([20250202] * len(labels), index=bad_idx, dtype=object)
        reason = "qe_meta_fit_index_invalid"
    elif invalid == "category_numeric_fit_index":
        bad_idx = pd.CategoricalIndex([20250101 + i for i in range(len(labels))])
        args["fit_group_predictions"] = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=bad_idx)
            for g, df in fit.items()
        }
        args["fit_actual_returns"] = pd.Series(labels.to_numpy(), index=bad_idx)
        args["fit_label_end"] = pd.Series(ends.to_numpy(), index=bad_idx)
        reason = "qe_meta_fit_index_invalid"
    elif invalid == "object_numeric_apply_index":
        bad_apply = pd.Index([20250301 + i for i in range(len(application["a"]))], dtype=object)
        application = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=bad_apply)
            for g, df in application.items()
        }
        reason = "qe_meta_fit_index_invalid"
    elif invalid == "object_numeric_maturity":
        args["fit_label_end"] = pd.Series([20250202] * len(labels), index=labels.index, dtype=object)
        reason = "qe_meta_fit_maturity_invalid"
    elif invalid == "object_bool_maturity":
        bad_ends = ends.astype(object)
        bad_ends.iloc[0] = True
        args["fit_label_end"] = bad_ends
        reason = "qe_meta_fit_maturity_invalid"
    elif invalid == "canonical_dup_fit_multiindex":
        dup_tuples = [
            ("2024-01-01T00:00:00+00:00", "stock00"),
            ("2024-01-01T08:00:00+08:00", "stock00"),
            *[
                (f"{dt.isoformat()}+00:00", inst)
                for dt, inst in list(fit["a"].index)[2:]
            ],
        ]
        dup_idx = pd.MultiIndex.from_tuples(dup_tuples, names=["datetime", "instrument"])
        args["fit_group_predictions"] = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=dup_idx)
            for g, df in fit.items()
        }
        args["fit_actual_returns"] = pd.Series(labels.to_numpy(), index=dup_idx)
        args["fit_label_end"] = pd.Series(ends.to_numpy(), index=dup_idx)
        reason = "qe_meta_fit_index_invalid: duplicate observation after timestamp canonicalization"
    elif invalid == "canonical_dup_apply_multiindex":
        dup_tuples = [
            ("2024-03-01T00:00:00+00:00", "stock00"),
            ("2024-03-01T08:00:00+08:00", "stock00"),
            *[
                (f"{dt.isoformat()}+00:00", inst)
                for dt, inst in list(application["a"].index)[2:]
            ],
        ]
        dup_idx = pd.MultiIndex.from_tuples(dup_tuples, names=["datetime", "instrument"])
        application = {
            g: pd.DataFrame({"score": df["score"].to_numpy()}, index=dup_idx)
            for g, df in application.items()
        }
        reason = "qe_meta_fit_index_invalid: duplicate observation after timestamp canonicalization"
    elif invalid == "non_series_labels":
        args["fit_actual_returns"] = labels.to_frame("ret")
        reason = "qe_meta_fit_inputs_invalid"
    with pytest.raises(ValueError, match=reason):
        MetaModelCombiner(method=method).fit_and_combine(application, **args)


@pytest.mark.parametrize("case", ["zero_labels", "constant_nonzero", "constant_features", "orthogonal_residual"])
def test_ols_degenerate_fit_does_not_silently_turn_into_equal_weights(case):
    application, fit, labels, ends = panels()
    if case == "zero_labels":
        fit_y = labels * 0
        fit_x = fit
    elif case == "constant_nonzero":
        idx = pd.bdate_range("2024-01-01", periods=30)
        apply_idx = pd.bdate_range("2024-03-01", periods=5)
        fit_x = {"a": pd.DataFrame({"score": [0.1] * len(idx)}, index=idx)}
        application = {"a": pd.DataFrame({"score": [0.2] * len(apply_idx)}, index=apply_idx)}
        fit_y = pd.Series([0.1] * len(idx), index=idx)
        ends = pd.Series(idx + pd.Timedelta(days=1), index=idx)
    elif case == "constant_features":
        fit_x = {g: pd.DataFrame({"score": np.full(len(labels), 0.1)}, index=labels.index) for g in fit}
        fit_y = labels
    elif case == "orthogonal_residual":
        idx = pd.bdate_range("2024-01-01", periods=32)
        apply_idx = pd.bdate_range("2024-03-01", periods=4)
        # Exact zero dot product with constant offset (floating-point rounding residual only)
        x_vals = np.array(([0.1, 0.3, 0.1, 0.3] * 8), dtype=float)
        y_vals = np.array(([0.2, 0.2, 0.4, 0.4] * 8), dtype=float)
        fit_x = {"a": pd.DataFrame({"score": x_vals}, index=idx)}
        application = {"a": pd.DataFrame({"score": np.linspace(1.0, 4.0, len(apply_idx))}, index=apply_idx)}
        fit_y = pd.Series(y_vals, index=idx)
        ends = pd.Series(idx + pd.Timedelta(days=1), index=idx)
    with pytest.raises(ValueError, match="qe_meta_fit_degenerate_coefficients"):
        MetaModelCombiner(method="ols").fit_and_combine(
            application,
            fit_group_predictions=fit_x,
            fit_actual_returns=fit_y,
            fit_label_end=ends,
        )


def test_ols_rejects_large_offset_orthogonal_zero_signal():
    """Orthogonal x/y shifted by +1e10 must not pass via float64 centering cancellation."""
    idx = pd.bdate_range("2024-01-01", periods=32)
    apply_idx = pd.bdate_range("2024-03-01", periods=4)
    ends = pd.Series(idx + pd.Timedelta(days=1), index=idx)
    application = {"a": pd.DataFrame({"score": np.linspace(1.0, 4.0, len(apply_idx))}, index=apply_idx)}

    # Case 1: exact orthogonal discrete pattern + 1e10 bias (R2 catastrophic-cancellation repro)
    x_exact = np.array(([0.1, 0.3, 0.1, 0.3] * 8), dtype=float) + 1e10
    y_exact = np.array(([0.2, 0.2, 0.4, 0.4] * 8), dtype=float) + 1e10
    with pytest.raises(ValueError, match="qe_meta_fit_degenerate_coefficients"):
        MetaModelCombiner(method="ols").fit_and_combine(
            application,
            fit_group_predictions={"a": pd.DataFrame({"score": x_exact}, index=idx)},
            fit_actual_returns=pd.Series(y_exact, index=idx),
            fit_label_end=ends,
        )

    # Case 2: continuous Gram-Schmidt orthogonal vectors + 1e10 bias (float64 quantization residual)
    rng = np.random.default_rng(7)
    rx = rng.normal(size=len(idx))
    rx -= rx.mean()
    ry = rng.normal(size=len(idx))
    ry -= ry.mean()
    ry -= (np.dot(rx, ry) / np.dot(rx, rx)) * rx
    with pytest.raises(ValueError, match="qe_meta_fit_degenerate_coefficients"):
        MetaModelCombiner(method="ols").fit_and_combine(
            application,
            fit_group_predictions={"a": pd.DataFrame({"score": rx + 1e10}, index=idx)},
            fit_actual_returns=pd.Series(ry + 1e10, index=idx),
            fit_label_end=ends,
        )


def test_ols_constant_nonzero_target_with_varying_features_rejected():
    """Nonzero constant target paired with genuinely varying features must trigger target guard."""
    application, fit, labels, ends = panels()
    assert fit["a"]["score"].nunique() > 1
    assert fit["b"]["score"].nunique() > 1
    const_target = pd.Series(0.1, index=labels.index)

    with pytest.raises(ValueError, match="qe_meta_fit_degenerate_coefficients"):
        MetaModelCombiner(method="ols").fit_and_combine(
            application,
            fit_group_predictions=fit,
            fit_actual_returns=const_target,
            fit_label_end=ends,
        )


@pytest.mark.parametrize("scale", [1e-6, 1e-4, 1.0, 1e6])
def test_ols_valid_signals_across_magnitudes_preserve_signs(scale):
    application, fit, labels, ends = panels()
    scaled_fit = {g: df * scale for g, df in fit.items()}
    scaled_apply = {g: df * scale for g, df in application.items()}
    scaled_labels = labels * scale
    combined, weights = MetaModelCombiner(method="ols").fit_and_combine(
        scaled_apply,
        fit_group_predictions=scaled_fit,
        fit_actual_returns=scaled_labels,
        fit_label_end=ends,
    )
    assert weights["a"] < 0 and weights["b"] > 0
    assert sum(abs(v) for v in weights.values()) == pytest.approx(1.0)
    assert len(combined) == len(scaled_apply["a"])


def test_ols_small_daily_returns_with_nonzero_drift_preserve_sensitivity():
    application, fit, labels, ends = panels()
    drift = 5e-4
    scale = 1e-4
    drifted_fit = {g: df * scale + drift for g, df in fit.items()}
    drifted_apply = {g: df * scale + drift for g, df in application.items()}
    drifted_labels = labels * scale + drift
    combined, weights = MetaModelCombiner(method="ols").fit_and_combine(
        drifted_apply,
        fit_group_predictions=drifted_fit,
        fit_actual_returns=drifted_labels,
        fit_label_end=ends,
    )
    assert weights["a"] < 0 and weights["b"] > 0
    assert sum(abs(v) for v in weights.values()) == pytest.approx(1.0)
    assert len(combined) == len(drifted_apply["a"])


def test_ols_mixed_scale_orthogonal_noise_column_gets_zero_weight():
    """Orthogonal +1e10-offset column must not steal weight from 1e-10-scaled signal."""
    idx = pd.bdate_range("2024-01-01", periods=60)
    apply_idx = pd.bdate_range("2024-05-01", periods=4)
    ends = pd.Series(idx + pd.Timedelta(days=1), index=idx)

    rng = np.random.default_rng(11)
    u = rng.normal(size=len(idx))
    u -= u.mean()
    v = rng.normal(size=len(idx))
    v -= v.mean()
    v -= (np.dot(u, v) / np.dot(u, u)) * u

    fit_x = {
        "a": pd.DataFrame({"score": u + 1e10}, index=idx),
        "b": pd.DataFrame({"score": v * 1e-10}, index=idx),
        "const": pd.DataFrame({"score": np.full(len(idx), 42.0)}, index=idx),
    }
    application = {
        "a": pd.DataFrame({"score": np.linspace(1.0, 4.0, len(apply_idx))}, index=apply_idx),
        "b": pd.DataFrame({"score": np.linspace(2.0, 5.0, len(apply_idx))}, index=apply_idx),
        "const": pd.DataFrame({"score": np.full(len(apply_idx), 1.0)}, index=apply_idx),
    }
    fit_y = pd.Series(v + 1e10, index=idx)

    combined, weights = MetaModelCombiner(method="ols").fit_and_combine(
        application,
        fit_group_predictions=fit_x,
        fit_actual_returns=fit_y,
        fit_label_end=ends,
    )
    assert weights["a"] == 0.0
    assert weights["const"] == 0.0
    assert weights["b"] == pytest.approx(1.0)
    pd.testing.assert_series_equal(
        combined["score"], application["b"]["score"].rename("score")
    )


@pytest.mark.parametrize("scale", [1e155, 1e-170])
@pytest.mark.parametrize("ridge_alpha", [1.0, 0.0])
def test_ols_extreme_exponent_scales_preserve_exact_normalized_weights(scale, ridge_alpha):
    """Extreme scales (1e155 / 1e-170) must neither overflow/NaN nor underflow-reject."""
    idx = pd.bdate_range("2024-01-01", periods=240)
    apply_idx = pd.bdate_range("2025-01-02", periods=4)
    ends = pd.Series(idx + pd.Timedelta(days=1), index=idx)

    x = np.tile([-1.0, 1.0, -1.0, 1.0], 60)
    z = np.tile([-1.0, -1.0, 1.0, 1.0], 60)
    fit_x = {
        "a": pd.DataFrame({"score": scale * x}, index=idx),
        "b": pd.DataFrame({"score": scale * z}, index=idx),
    }
    application = {
        "a": pd.DataFrame({"score": scale * np.array([1.0, -1.0, 2.0, -2.0])}, index=apply_idx),
        "b": pd.DataFrame({"score": scale * np.array([0.5, 1.0, -0.5, -1.0])}, index=apply_idx),
    }
    fit_y = pd.Series(scale * (-x + 0.7 * z), index=idx)

    combined, weights = MetaModelCombiner(
        method="ols", cv_params={"ridge_alpha": ridge_alpha}
    ).fit_and_combine(
        application,
        fit_group_predictions=fit_x,
        fit_actual_returns=fit_y,
        fit_label_end=ends,
    )
    assert weights["a"] == pytest.approx(-10.0 / 17.0, rel=1e-12, abs=1e-12)
    assert weights["b"] == pytest.approx(7.0 / 17.0, rel=1e-12, abs=1e-12)
    assert sum(abs(v) for v in weights.values()) == pytest.approx(1.0)
    assert np.all(np.isfinite(combined["score"].to_numpy()))


def test_canonical_timestamp_allows_distinct_instruments_at_same_instant():
    application, fit, labels, ends = panels()
    # Replace first two observations (same timestamp, different instruments) with equivalent TZ strings
    tuples = list(fit["a"].index)
    str_tuples = [
        ("2024-01-01T00:00:00+00:00", tuples[0][1]),
        ("2024-01-01T08:00:00+08:00", tuples[1][1]),
        *[(dt.isoformat(), inst) for dt, inst in tuples[2:]],
    ]
    tz_idx = pd.MultiIndex.from_tuples(str_tuples, names=["datetime", "instrument"])
    tz_fit = {g: pd.DataFrame({"score": df["score"].to_numpy()}, index=tz_idx) for g, df in fit.items()}
    tz_labels = pd.Series(labels.to_numpy(), index=tz_idx)
    tz_ends = pd.Series(ends.to_numpy(), index=tz_idx)
    combined, weights = MetaModelCombiner(method="ols").fit_and_combine(
        application,
        fit_group_predictions=tz_fit,
        fit_actual_returns=tz_labels,
        fit_label_end=tz_ends,
    )
    assert weights["a"] < 0 and weights["b"] > 0
    assert len(combined) == len(application["a"])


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
