"""
Multi-Alpha Meta-Model: combine N alpha group predictions into one signal.

Supports:
  - IC-Weighted (default): rolling Rank IC → weights
  - OLS Ridge: sklearn Ridge regression on separate past validation predictions
  - Stacking: LightGBM 2nd-level model fitted on separate past predictions

Learned methods require caller-provided validation/OOF predictions and label
maturity dates. This helper does not perform Purged K-Fold CV itself and never
uses application-period labels to fit OLS or Stacking.

Reference:
  - AlphaForge (AAAI 2025): dynamic combination via rolling IC
  - López de Prado: Combinatorial Purged CV for financial meta-models
"""
from __future__ import annotations

import logging
from typing import Any

import numpy as np
import pandas as pd

logger = logging.getLogger("aistock.quantevolver.meta_model")


class MetaModelCombiner:
    """Combine multiple alpha group predictions into a single signal."""

    def __init__(self, method: str = "ic_weighted", lookback_days: int = 60,
                 cv_params: dict[str, Any] | None = None):
        self.method = method
        self.lookback_days = lookback_days
        self.cv_params = cv_params or {}
        self.last_fit_metadata: dict[str, Any] = {}

    def fit_and_combine(
        self,
        group_predictions: dict[str, pd.DataFrame],
        actual_returns: pd.Series | None = None,
        *,
        fit_group_predictions: dict[str, pd.DataFrame] | None = None,
        fit_actual_returns: pd.Series | None = None,
        fit_label_end: pd.Series | None = None,
    ) -> tuple[pd.DataFrame, dict[str, float]]:
        """Fit meta-model and produce combined predictions.

        Args:
            group_predictions: {group_name: DataFrame with columns [score]}
                               indexed by (datetime, instrument)
            actual_returns: Series of realized returns (legacy IC-weighted only)
                          indexed by (datetime, instrument)
            fit_group_predictions: Separate past validation/OOF prediction panel.
            fit_actual_returns: Mature labels for that past panel.
            fit_label_end: Per-label observation end dates, strictly before application.

        Returns:
            (combined_prediction_df, diagnostics_dict). OLS diagnostics are
            L1-normalized signed signal coefficients; Stacking diagnostics are
            feature importances, not portfolio allocation weights.
        """
        self.last_fit_metadata = {}
        if self.method == "equal":
            return self._equal_weighted(group_predictions)
        elif self.method == "ic_weighted":
            return self._ic_weighted(group_predictions, actual_returns)
        elif self.method == "ols":
            return self._ols_ridge(
                group_predictions, fit_group_predictions, fit_actual_returns, fit_label_end
            )
        elif self.method == "stacking":
            return self._stacking(
                group_predictions, fit_group_predictions, fit_actual_returns, fit_label_end
            )
        else:
            raise ValueError(f"Unknown meta-model method: {self.method}")

    def _equal_weighted(
        self,
        group_predictions: dict[str, pd.DataFrame],
    ) -> tuple[pd.DataFrame, dict[str, float]]:
        """Equal-weight combination without label dependency."""
        aligned = self._align_predictions(group_predictions)
        group_names = list(aligned.keys())
        if not group_names:
            raise ValueError("equal requires at least one prediction group")

        weights = {g: 1.0 / len(group_names) for g in group_names}
        combined = self._weighted_sum(aligned, weights)
        logger.info(f"Equal-weight meta-model: {weights}")
        return combined, weights

    def _ic_weighted(
        self,
        group_predictions: dict[str, pd.DataFrame],
        actual_returns: pd.Series | None,
    ) -> tuple[pd.DataFrame, dict[str, float]]:
        """IC-Weighted combination: weight each group by its recent Rank IC."""
        # Align all predictions to common index
        aligned = self._align_predictions(group_predictions)

        if actual_returns is None:
            raise ValueError("IC-weighted combination requires actual_returns")

        weights = {}
        for g_name, g_pred in aligned.items():
            common_idx = g_pred.index.intersection(actual_returns.index)
            if len(common_idx) == 0:
                raise ValueError(f"Group {g_name} has no overlap with actual_returns")

            g_vals = g_pred.loc[common_idx]
            ret_vals = actual_returns.loc[common_idx]

            dates = sorted(set(idx[0] if isinstance(idx, tuple) else idx
                               for idx in common_idx))
            if len(dates) > self.lookback_days:
                cutoff_date = dates[-self.lookback_days]
                mask = [
                    (idx[0] if isinstance(idx, tuple) else idx) >= cutoff_date
                    for idx in common_idx
                ]
                g_vals = g_vals[mask]
                ret_vals = ret_vals[g_vals.index]

            daily_ics = []
            for dt in sorted(set(idx[0] if isinstance(idx, tuple) else idx
                                 for idx in g_vals.index)):
                g_day = g_vals.xs(dt, level=0) if isinstance(g_vals.index, pd.MultiIndex) else g_vals
                r_day = ret_vals.xs(dt, level=0) if isinstance(ret_vals.index, pd.MultiIndex) else ret_vals
                if len(g_day) < 10:
                    raise ValueError(f"Group {g_name} has insufficient daily samples on {dt}: {len(g_day)}")
                ic = g_day.corr(r_day, method='spearman')
                if np.isnan(ic):
                    raise ValueError(f"Group {g_name} produced NaN IC on {dt}")
                daily_ics.append(ic)

            if not daily_ics:
                raise ValueError(f"Group {g_name} produced no daily IC values")
            avg_ic = float(np.mean(daily_ics))
            if avg_ic <= 0:
                raise ValueError(f"Group {g_name} produced non-positive IC mean: {avg_ic}")
            weights[g_name] = avg_ic

        total = sum(weights.values())
        if total <= 0:
            raise ValueError(f"Invalid IC-weighted total: {total}")
        weights = {k: v / total for k, v in weights.items()}

        # Weighted sum
        combined = self._weighted_sum(aligned, weights)
        logger.info(f"IC-Weighted meta-model: {weights}")
        return combined, weights

    def _ols_ridge(
        self,
        group_predictions: dict[str, pd.DataFrame],
        fit_group_predictions: dict[str, pd.DataFrame] | None,
        fit_actual_returns: pd.Series | None,
        fit_label_end: pd.Series | None,
    ) -> tuple[pd.DataFrame, dict[str, float]]:
        """Fit signed signal coefficients on a separate mature past panel."""
        _, X, y, full_X = self._learned_fit_inputs(
            group_predictions, fit_group_predictions, fit_actual_returns, fit_label_end
        )
        ridge_alpha = self.cv_params.get("ridge_alpha", 1.0)
        if (
            isinstance(ridge_alpha, bool)
            or not isinstance(ridge_alpha, (int, float))
            or not np.isfinite(ridge_alpha)
            or ridge_alpha < 0
        ):
            raise ValueError("qe_meta_fit_hyperparam_invalid: ridge_alpha must be finite and >= 0")

        from sklearn.linear_model import Ridge

        model = Ridge(alpha=float(ridge_alpha))
        model.fit(X.values, y.values)

        coefs = dict(zip(X.columns, model.coef_))
        total = sum(abs(float(v)) for v in coefs.values())
        if not np.isfinite(total) or total <= 0:
            raise ValueError("qe_meta_fit_degenerate_coefficients: no finite nonzero signal")
        weights = {k: float(v) / total for k, v in coefs.items()}
        self.last_fit_metadata["diagnostic_kind"] = "signed_signal_coefficients"

        combined = self._weighted_sum({g: full_X[g] for g in full_X.columns}, weights)
        logger.info(f"OLS Ridge meta-model: {weights}")
        return combined, weights

    def _stacking(
        self,
        group_predictions: dict[str, pd.DataFrame],
        fit_group_predictions: dict[str, pd.DataFrame] | None,
        fit_actual_returns: pd.Series | None,
        fit_label_end: pd.Series | None,
    ) -> tuple[pd.DataFrame, dict[str, float]]:
        """Fit on past predictions; apply without reading application labels."""
        _, X, y, full_X = self._learned_fit_inputs(
            group_predictions, fit_group_predictions, fit_actual_returns, fit_label_end
        )
        try:
            import lightgbm as lgb
        except ImportError as e:
            raise RuntimeError("lightgbm not available for stacking meta-model") from e

        model = lgb.LGBMRegressor(
            num_leaves=8,
            n_estimators=100,
            learning_rate=0.1,
            min_child_samples=30,
            random_state=self.cv_params.get("random_state", 42),
            verbose=-1,
        )
        model.fit(X, y)

        importances = dict(zip(X.columns, model.feature_importances_))
        total = float(sum(importances.values()))
        weights = {
            k: float(v) / total if total > 0 else 0.0
            for k, v in importances.items()
        }
        self.last_fit_metadata["diagnostic_kind"] = "feature_importance_not_allocation_weights"

        predictions = model.predict(full_X)
        combined = pd.Series(predictions, index=full_X.index, name="score")

        logger.info(f"Stacking meta-model: {weights}")
        return combined.to_frame("score"), weights

    def _learned_fit_inputs(
        self,
        group_predictions: dict[str, pd.DataFrame],
        fit_group_predictions: dict[str, pd.DataFrame] | None,
        fit_actual_returns: pd.Series | None,
        fit_label_end: pd.Series | None,
    ) -> tuple[dict[str, pd.Series], pd.DataFrame, pd.Series, pd.DataFrame]:
        """Validate strict temporal fit/apply separation before importing a learner."""
        if fit_group_predictions is None or fit_actual_returns is None or fit_label_end is None:
            raise ValueError(
                "qe_meta_fit_inputs_required: separate past predictions, labels and maturity dates"
            )
        if not isinstance(fit_actual_returns, pd.Series) or not isinstance(fit_label_end, pd.Series):
            raise ValueError(
                "qe_meta_fit_inputs_invalid: fit_actual_returns and fit_label_end must be pandas Series"
            )
        if not group_predictions or set(group_predictions) != set(fit_group_predictions):
            raise ValueError("qe_meta_fit_group_mismatch: fit and application groups must match")
        aligned = self._align_predictions(group_predictions)
        fit_aligned = self._align_predictions(fit_group_predictions)
        for series in [*aligned.values(), *fit_aligned.values(), fit_actual_returns, fit_label_end]:
            if series.empty or not series.index.is_unique:
                raise ValueError(
                    "qe_meta_fit_index_invalid: nonempty unique observation index required"
                )
        common_idx = fit_actual_returns.index
        for series in fit_aligned.values():
            common_idx = common_idx.intersection(series.index)
        if common_idx.empty:
            raise ValueError("qe_meta_fit_samples_insufficient: no common fit observations")
        X = pd.DataFrame({g: fit_aligned[g].loc[common_idx] for g in aligned})
        y = fit_actual_returns.loc[common_idx]
        full_X = pd.DataFrame(aligned)

        def observation_dates(index: pd.Index) -> pd.DatetimeIndex:
            values = index.get_level_values(0) if isinstance(index, pd.MultiIndex) else index
            if pd.api.types.is_numeric_dtype(values) or pd.api.types.is_bool_dtype(values):
                raise ValueError(
                    "qe_meta_fit_index_invalid: observation dates must be datetime-like"
                )
            try:
                dates = pd.DatetimeIndex(pd.to_datetime(values, errors="raise", utc=True))
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "qe_meta_fit_index_invalid: observation dates must be datetime-convertible"
                ) from exc
            if dates.hasnans:
                raise ValueError("qe_meta_fit_index_invalid: missing observation dates")
            return dates

        fit_dates = observation_dates(X.index)
        apply_dates = observation_dates(full_X.index)
        apply_start = apply_dates.min()
        if fit_dates.max() >= apply_start:
            raise ValueError("qe_meta_fit_apply_overlap: fit observations must precede application")
        if not common_idx.isin(fit_label_end.index).all():
            raise ValueError("qe_meta_fit_maturity_incomplete: each fit label needs an end date")
        raw_maturity = fit_label_end.loc[common_idx]
        if pd.api.types.is_numeric_dtype(raw_maturity) or pd.api.types.is_bool_dtype(raw_maturity):
            raise ValueError("qe_meta_fit_maturity_invalid: label end dates must be datetime-like")
        try:
            maturity = pd.to_datetime(raw_maturity, errors="raise", utc=True)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "qe_meta_fit_maturity_invalid: label end dates must be datetime-convertible"
            ) from exc
        if maturity.isna().any():
            raise ValueError("qe_meta_fit_maturity_incomplete: missing label end date")
        if (maturity.to_numpy() < fit_dates.to_numpy()).any():
            raise ValueError("qe_meta_fit_maturity_invalid: label cannot mature before observation")
        if maturity.max() >= apply_start:
            raise ValueError("qe_meta_fit_labels_not_mature: label end must precede application")
        for values in (X, y, full_X):
            if not np.isfinite(values.to_numpy(dtype=float)).all():
                raise ValueError("qe_meta_fit_nonfinite: incomplete or nonfinite prediction/label panel")
        if self.method == "ols":
            if self.lookback_days <= 0:
                raise ValueError("qe_meta_fit_lookback_invalid: positive lookback required")
            dates = fit_dates.unique().sort_values()
            if len(dates) > self.lookback_days:
                mask = fit_dates >= dates[-self.lookback_days]
                X, y, maturity = X.loc[mask], y.loc[mask], maturity.loc[mask]
                fit_dates = fit_dates[mask]
        minimum = 30 if self.method == "ols" else 100
        if len(X) < minimum:
            raise ValueError(f"qe_meta_fit_samples_insufficient: {len(X)} < {minimum}")
        self.last_fit_metadata = {
            "fit_start": fit_dates.min().isoformat(),
            "fit_end": fit_dates.max().isoformat(),
            "fit_label_end_max": maturity.max().isoformat(),
            "apply_start": apply_start.isoformat(),
            "apply_end": apply_dates.max().isoformat(),
            "fit_rows": int(len(X)),
            "apply_rows": int(len(full_X)),
            "application_labels_used": False,
        }
        return aligned, X, y, full_X

    # ── Helpers ───────────────────────────────────────────────────────

    def _align_predictions(
        self,
        group_predictions: dict[str, pd.DataFrame],
    ) -> dict[str, pd.Series]:
        """Align group predictions to Series with common name 'score'."""
        aligned = {}
        for g_name, g_pred in group_predictions.items():
            if isinstance(g_pred, pd.DataFrame):
                if "score" in g_pred.columns:
                    aligned[g_name] = g_pred["score"]
                else:
                    aligned[g_name] = g_pred.iloc[:, 0]
            else:
                aligned[g_name] = g_pred
        return aligned

    def _weighted_sum(
        self,
        aligned: dict[str, pd.Series],
        weights: dict[str, float],
    ) -> pd.DataFrame:
        """Compute weighted sum of aligned predictions."""
        combined = None
        for g_name, g_pred in aligned.items():
            w = weights.get(g_name, 0.0)
            if w == 0.0:
                continue
            weighted = g_pred * w
            if combined is None:
                combined = weighted
            else:
                combined = combined.add(weighted, fill_value=0.0)

        if combined is None:
            raise ValueError("All meta-model weights are zero; cannot build combined prediction")

        return combined.to_frame("score")
