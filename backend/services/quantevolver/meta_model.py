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
import math
import numbers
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

        X_vals = X.to_numpy(dtype=float)
        y_vals = y.to_numpy(dtype=float)
        X_centered = np.column_stack(
            [self._center_two_pass(X_vals[:, idx]) for idx in range(X_vals.shape[1])]
        )
        y_centered = self._center_two_pass(y_vals)

        active_mask = self._informative_ols_feature_mask(
            X_vals,
            y_vals,
            X_centered=X_centered,
            y_centered=y_centered,
        )
        if active_mask is None or not bool(np.any(active_mask)):
            raise ValueError("qe_meta_fit_degenerate_coefficients: no finite nonzero signal")

        X_active = X_centered[:, active_mask]
        s_x = float(np.max(np.abs(X_active)))
        s_y = float(np.max(np.abs(y_centered)))
        if (
            not np.isfinite(s_x)
            or s_x <= 0.0
            or not np.isfinite(s_y)
            or s_y <= 0.0
        ):
            raise ValueError("qe_meta_fit_degenerate_coefficients: no finite nonzero signal")

        X_scaled = X_active / s_x
        y_scaled = y_centered / s_y

        ridge_alpha_f = float(ridge_alpha)
        if ridge_alpha_f == 0.0:
            alpha_eff = 0.0
        else:
            with np.errstate(over="ignore", under="ignore", divide="ignore"):
                alpha_eff = (ridge_alpha_f / s_x) / s_x

        if alpha_eff == 0.0 or alpha_eff < 1e-24:
            # Unregularized / huge-scale limit (alpha / s_x^2 -> 0+): scaled SVD minimum-norm LS
            active_coefs, *_ = np.linalg.lstsq(X_scaled, y_scaled, rcond=None)
            active_coefs = np.asarray(active_coefs, dtype=np.float64)
        elif not np.isfinite(alpha_eff) or alpha_eff > 1e150:
            # Tiny-scale / huge-regularization limit: lim_{a->inf} a*(X^T X + aI)^-1 X^T y = X^T y
            active_coefs = np.array(
                [
                    math.fsum((X_scaled[:, idx] * y_scaled).tolist())
                    for idx in range(X_scaled.shape[1])
                ],
                dtype=np.float64,
            )
        else:
            from sklearn.linear_model import Ridge

            model = Ridge(alpha=float(alpha_eff), fit_intercept=False, solver="svd")
            model.fit(X_scaled, y_scaled)
            active_coefs = np.asarray(model.coef_, dtype=np.float64)

        full_coefs = np.zeros(X_vals.shape[1], dtype=np.float64)
        full_coefs[active_mask] = active_coefs

        if self._is_degenerate_ols_fit(
            X_vals,
            y_vals,
            full_coefs,
            X_centered=X_centered,
            y_centered=y_centered,
        ):
            raise ValueError("qe_meta_fit_degenerate_coefficients: no finite nonzero signal")

        coefs = dict(zip(X.columns, full_coefs))
        total = math.fsum(abs(float(v)) for v in coefs.values())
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
            self._canonical_observation_dates(series.index)
        common_idx = fit_actual_returns.index
        for series in fit_aligned.values():
            common_idx = common_idx.intersection(series.index)
        if common_idx.empty:
            raise ValueError("qe_meta_fit_samples_insufficient: no common fit observations")
        X = pd.DataFrame({g: fit_aligned[g].loc[common_idx] for g in aligned})
        y = fit_actual_returns.loc[common_idx]
        full_X = pd.DataFrame(aligned)

        fit_dates = self._canonical_observation_dates(X.index)
        apply_dates = self._canonical_observation_dates(full_X.index)
        apply_start = apply_dates.min()
        if fit_dates.max() >= apply_start:
            raise ValueError("qe_meta_fit_apply_overlap: fit observations must precede application")
        if not common_idx.isin(fit_label_end.index).all():
            raise ValueError("qe_meta_fit_maturity_incomplete: each fit label needs an end date")
        raw_maturity = fit_label_end.loc[common_idx]
        maturity = self._parse_utc_datetimes(
            raw_maturity,
            invalid_prefix="qe_meta_fit_maturity_invalid",
            missing_prefix="qe_meta_fit_maturity_incomplete",
            kind="label end dates",
        )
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
                X, y, maturity = X.loc[mask], y.loc[mask], maturity[mask]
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

    @staticmethod
    def _reject_numeric_or_bool_elements(values: pd.Index | pd.Series, error_prefix: str, kind: str) -> None:
        """Reject numeric or boolean values, including inside object/category/mixed containers."""
        if isinstance(values, pd.DatetimeIndex) or pd.api.types.is_datetime64_any_dtype(values):
            return
        if pd.api.types.is_numeric_dtype(values) or pd.api.types.is_bool_dtype(values):
            raise ValueError(f"{error_prefix}: {kind} must be datetime-like")
        if isinstance(values.dtype, pd.CategoricalDtype):
            categories = values.cat.categories if isinstance(values, pd.Series) else values.categories
            MetaModelCombiner._reject_numeric_or_bool_elements(categories, error_prefix, kind)
            return
        for item in values.unique():
            if pd.isna(item):
                continue
            if isinstance(item, (bool, np.bool_, numbers.Number)):
                raise ValueError(f"{error_prefix}: {kind} cannot contain numeric or boolean values")

    @classmethod
    def _parse_utc_datetimes(
        cls,
        values: pd.Index | pd.Series,
        *,
        invalid_prefix: str,
        missing_prefix: str,
        kind: str,
    ) -> pd.DatetimeIndex:
        cls._reject_numeric_or_bool_elements(values, invalid_prefix, kind)
        try:
            dates = pd.DatetimeIndex(pd.to_datetime(values, errors="raise", utc=True))
        except ValueError:
            try:
                dates = pd.DatetimeIndex(
                    pd.to_datetime(values, errors="raise", utc=True, format="mixed")
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{invalid_prefix}: {kind} must be datetime-convertible") from exc
        except TypeError as exc:
            raise ValueError(f"{invalid_prefix}: {kind} must be datetime-convertible") from exc
        if dates.hasnans:
            raise ValueError(f"{missing_prefix}: missing {kind}")
        return dates

    @classmethod
    def _canonical_observation_dates(cls, index: pd.Index) -> pd.DatetimeIndex:
        values = index.get_level_values(0) if isinstance(index, pd.MultiIndex) else index
        dates = cls._parse_utc_datetimes(
            values,
            invalid_prefix="qe_meta_fit_index_invalid",
            missing_prefix="qe_meta_fit_index_invalid",
            kind="observation dates",
        )
        if isinstance(index, pd.MultiIndex):
            canonical = pd.MultiIndex.from_arrays(
                [dates, *[index.get_level_values(i) for i in range(1, index.nlevels)]]
            )
            if not canonical.is_unique:
                raise ValueError(
                    "qe_meta_fit_index_invalid: duplicate observation after timestamp canonicalization"
                )
        elif not dates.is_unique:
            raise ValueError(
                "qe_meta_fit_index_invalid: duplicate observation after timestamp canonicalization"
            )
        return dates

    @staticmethod
    def _center_two_pass(vals: np.ndarray) -> np.ndarray:
        """Two-pass exact-summation centering resilient to large constant offsets."""
        arr = np.asarray(vals, dtype=np.float64)
        n = len(arr)
        if n == 0:
            return arr.copy()
        scale = float(np.max(np.abs(arr)))
        if scale == 0.0:
            return np.zeros_like(arr)
        if not np.isfinite(scale):
            return arr.copy()
        if scale < 1e300 / max(n, 1):
            mean1 = math.fsum(arr.tolist()) / n
        else:
            mean1 = scale * (math.fsum((arr / scale).tolist()) / n)
        centered = arr - mean1
        if not np.all(np.isfinite(centered)):
            return centered
        c_scale = float(np.max(np.abs(centered)))
        if c_scale == 0.0:
            return centered
        if c_scale < 1e300 / max(n, 1):
            mean2 = math.fsum(centered.tolist()) / n
        else:
            mean2 = c_scale * (math.fsum((centered / c_scale).tolist()) / n)
        return centered - mean2

    @staticmethod
    def _scaled_l2_norm(vals: np.ndarray) -> float:
        """Overflow/underflow-safe L2 norm using exact summation."""
        arr = np.asarray(vals, dtype=np.float64)
        if arr.size == 0:
            return 0.0
        scale = float(np.max(np.abs(arr)))
        if scale == 0.0 or not np.isfinite(scale):
            return scale
        unit = arr / scale
        return scale * math.sqrt(math.fsum((unit * unit).tolist()))

    @classmethod
    def _informative_ols_feature_mask(
        cls,
        X_vals: np.ndarray,
        y_vals: np.ndarray,
        *,
        tol: float = 1e-12,
        X_centered: np.ndarray | None = None,
        y_centered: np.ndarray | None = None,
    ) -> np.ndarray | None:
        """Return per-column informative mask, or None when target/shape is degenerate."""
        if X_vals.ndim != 2 or X_vals.shape[0] == 0 or X_vals.shape[1] == 0:
            return None

        y_raw_norm = cls._scaled_l2_norm(y_vals)
        y_scale = float(np.max(np.abs(y_vals)))
        if (
            not np.isfinite(y_raw_norm)
            or y_scale == 0.0
            or not np.isfinite(y_scale)
            or float(np.ptp(y_vals / y_scale)) <= tol
        ):
            return None

        y_c = (
            cls._center_two_pass(y_vals)
            if y_centered is None
            else np.asarray(y_centered, dtype=np.float64)
        )
        if not np.all(np.isfinite(y_c)):
            return None
        y_norm = cls._scaled_l2_norm(y_c)
        if not np.isfinite(y_norm) or y_norm == 0.0 or (y_norm / y_raw_norm) <= tol:
            return None

        y_c_scale = float(np.max(np.abs(y_c)))
        if y_c_scale == 0.0 or not np.isfinite(y_c_scale):
            return None
        y_unit = y_c / y_c_scale
        y_unit_norm = math.sqrt(math.fsum((y_unit * y_unit).tolist()))
        if not np.isfinite(y_unit_norm) or y_unit_norm == 0.0:
            return None
        y_kappa = y_raw_norm / y_norm
        eps = float(np.finfo(np.float64).eps)

        mask = np.zeros(X_vals.shape[1], dtype=bool)
        for col_idx in range(X_vals.shape[1]):
            col = X_vals[:, col_idx]
            col_raw_norm = cls._scaled_l2_norm(col)
            col_scale = float(np.max(np.abs(col)))
            if (
                not np.isfinite(col_raw_norm)
                or col_scale == 0.0
                or not np.isfinite(col_scale)
                or float(np.ptp(col / col_scale)) <= tol
            ):
                continue
            col_c = (
                cls._center_two_pass(col)
                if X_centered is None
                else np.asarray(X_centered[:, col_idx], dtype=np.float64)
            )
            if not np.all(np.isfinite(col_c)):
                continue
            col_norm = cls._scaled_l2_norm(col_c)
            if not np.isfinite(col_norm) or col_norm == 0.0 or (col_norm / col_raw_norm) <= tol:
                continue
            col_c_scale = float(np.max(np.abs(col_c)))
            if col_c_scale == 0.0 or not np.isfinite(col_c_scale):
                continue
            col_unit = col_c / col_c_scale
            col_unit_norm = math.sqrt(math.fsum((col_unit * col_unit).tolist()))
            if not np.isfinite(col_unit_norm) or col_unit_norm == 0.0:
                continue

            corr = abs(math.fsum((col_unit * y_unit).tolist())) / (col_unit_norm * y_unit_norm)
            col_kappa = col_raw_norm / col_norm
            corr_floor = max(tol, 8.0 * eps * (col_kappa + y_kappa))
            if np.isfinite(corr) and corr > corr_floor:
                mask[col_idx] = True

        return mask

    @classmethod
    def _is_degenerate_ols_fit(
        cls,
        X_vals: np.ndarray,
        y_vals: np.ndarray,
        coefs: np.ndarray,
        *,
        tol: float = 1e-12,
        X_centered: np.ndarray | None = None,
        y_centered: np.ndarray | None = None,
    ) -> bool:
        """Detect constant target, all-constant features, or rounding-residual-only OLS fits."""
        if not np.all(np.isfinite(coefs)):
            return True
        mask = cls._informative_ols_feature_mask(
            X_vals,
            y_vals,
            tol=tol,
            X_centered=X_centered,
            y_centered=y_centered,
        )
        return mask is None or not bool(np.any(mask))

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
