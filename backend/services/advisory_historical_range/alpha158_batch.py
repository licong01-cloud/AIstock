"""Bounded Alpha158 evaluation using the original Qlib feature semantics.

Instrument labels, sample standard deviation, partial windows and unavailable
values follow the training loader. No factor receives this private buffer.
"""

from __future__ import annotations

from collections.abc import Sequence
from hashlib import sha256
import json

import numpy as np
import pandas as pd

from .inference_inputs import frame_identity


FEATURE_ORDER = (
    "KLEN", "KLOW", "WVMA5", "WVMA60", "CORR5", "CORR10", "CORR20", "CORR60",
    "CORD5", "CORD10", "CORD60", "RSQR5", "RESI5", "RSQR10", "RESI10",
    "RSQR20", "RSQR60", "VSTD5", "STD5", "ROC60",
)
_ZERO_STD_THRESHOLD = np.float64(2e-5)


def supports_batch(history: pd.DataFrame, columns: Sequence[str]) -> bool:
    """Select an equivalent optimization, never an alternative business policy."""
    return not history.empty and bool(columns) and set(columns).issubset(FEATURE_ORDER) and (
        isinstance(history.index, pd.MultiIndex)
        and history.index.names == ["datetime", "instrument"]
        and isinstance(history.index.get_level_values("datetime"), pd.DatetimeIndex)
        and history.index.get_level_values("datetime").tz is None
        and history.index.get_level_values("datetime").is_monotonic_increasing
        and history.index.is_unique
        and history.columns.is_unique
        and not isinstance(history.index.get_level_values("instrument"), pd.CategoricalIndex)
        and {"open", "high", "low", "close"}.issubset(history.columns)
        and ("volume" in history.columns or "vol" in history.columns)
        and all(isinstance(history[column].dtype, np.dtype) and history[column].dtype.kind in "biuf"
                for column in ("open", "high", "low", "close", "volume" if "volume" in history.columns else "vol"))
    )


def _sparse_alpha_identity(day, columns, dtypes, values, groups, group_dates, members=None):
    day_value = day.to_datetime64()
    tails = []
    for instrument, positions in groups.items():
        if members is not None and instrument not in members:
            continue
        end = np.searchsorted(group_dates[instrument], day_value, side="right")
        if end:
            tails.append(positions[max(0, end - 61):end])
    if not tails:
        return None
    rows = np.concatenate(tails)
    identity = sha256(json.dumps([str(day), list(columns), dtypes]).encode())
    for value in values:
        identity.update(value[rows].tobytes())
    return "alpha_sparse:" + identity.hexdigest()


class SparseAlphaInput:
    """Compact input bytes for proving a prior causal snapshot on a smaller stock pool."""

    def __init__(self, first, last, dtypes, values, groups, group_dates, max_bytes):
        self.dtypes = dtypes
        pieces = {}
        for symbol, positions in groups.items():
            dates = group_dates[symbol]
            start = max(0, int(dates.searchsorted(first.to_datetime64(), side="right")) - 61)
            stop = int(dates.searchsorted(last.to_datetime64(), side="right"))
            pieces[symbol] = positions[start:stop]
        rows = sum(map(len, pieces.values()))
        self.retained_bytes = rows * (16 + sum(value.dtype.itemsize for value in values)) + len(pieces) * 512
        self.groups = {}
        self.group_dates = {}
        self.values = ()
        self.members = frozenset(pieces)
        if self.retained_bytes > max_bytes:
            return
        offset = 0
        for symbol, positions in pieces.items():
            stop = offset + len(positions)
            self.groups[symbol] = np.arange(offset, stop, dtype=np.intp)
            # The group's original dates can extend beyond the final score.
            # Select the exact slice of original positions used above.
            end = int(group_dates[symbol].searchsorted(last.to_datetime64(), side="right"))
            self.group_dates[symbol] = group_dates[symbol][end - len(positions):end].copy()
            offset = stop
        selected = np.concatenate(tuple(pieces.values()))
        self.values = tuple(value[selected] for value in values)

    def identity(self, day, columns, members):
        return _sparse_alpha_identity(day, columns, self.dtypes, self.values,
                                      self.groups, self.group_dates, members)


class Alpha158BatchEvaluator:
    """Index each instrument once; evaluate only its exact causal tail per day.

    Memory is O(input rows + instrument count), not dates times warm-up rows.
    Window work is O(dates * instruments * feature window), without repeated
    full-frame ``xs`` or prefix copies.  Only the known causal formulas above
    are evaluated against a batch; arbitrary factor code uses its original view.
    """

    def __init__(self, history: pd.DataFrame, *, calendar: Sequence | None = None) -> None:
        self._calendar: pd.DatetimeIndex | None = None
        self._daily_input_hashes: dict[int, str] = {}
        if calendar is not None:
            # Qlib shifts and rolling windows count trading-calendar positions,
            # including missing bars. Keep those positions NA in this private
            # Alpha158 view; dynamic factor code still receives its original H5.
            dates = pd.DatetimeIndex(calendar)
            observed = history.index.get_level_values("datetime")
            dates = dates[(dates >= observed.min()) & (dates <= observed.max())]
            instruments = history.index.get_level_values("instrument").unique()
            history = history.reindex(pd.MultiIndex.from_product(
                [dates, instruments], names=["datetime", "instrument"]))
            self._calendar = dates
        self._history = history
        self._dates = history.index.get_level_values("datetime")
        self._date_values = self._dates.to_numpy()
        self._groups = history.groupby(level="instrument", sort=True).indices
        self._instruments = history.index.get_level_values("instrument").unique()
        self._instrument_order = np.argsort(self._instruments.to_numpy(), kind="stable") if calendar is not None else None
        self._group_dates = {
            instrument: self._date_values[positions]
            for instrument, positions in self._groups.items()
        } if calendar is None else {}
        volume_column = "volume" if "volume" in history.columns else "vol"
        close, volume = history["close"], history[volume_column]
        close_groups = close.groupby(level="instrument")
        volume_groups = volume.groupby(level="instrument")
        self._close = close.to_numpy()
        self._volume = volume.to_numpy()
        self._volume_log = np.log(volume + 1.0).to_numpy()
        self._volume_log_return = np.log(volume / volume_groups.shift(1) + 1.0).to_numpy()
        close_return = close / close_groups.shift(1)
        self._close_return = close_return.to_numpy()
        self._weighted_move = ((close_return - 1).abs() * volume).to_numpy()

    def daily_identity(self, day: pd.Timestamp, columns: Sequence[str]) -> str | None:
        """Identify the exact causal inputs consumed by one Alpha158 row."""
        if self._calendar is None:
            return self._sparse_daily_identity(day, columns)
        last = int(self._calendar.get_loc(day))
        members = len(self._instruments)
        hashes = []
        # The longest lookback is sixty positions plus the preceding close/volume.
        for position in range(max(0, last - 60), last + 1):
            digest = self._daily_input_hashes.get(position)
            if digest is None:
                # Results are sorted by instrument and each formula consumes
                # only that instrument's window. The first observed order can
                # change when a new cutoff moves the warm-up origin.
                rows = position * members + self._instrument_order
                stamp = sha256(frame_identity(self._history.iloc[rows]).encode())
                # Include exact intermediate values in case floating-point
                # kernels differ between array lengths or alignments.
                for values in (self._volume_log, self._volume_log_return,
                               self._close_return, self._weighted_move):
                    stamp.update(values[rows].tobytes())
                digest = stamp.hexdigest()
                self._daily_input_hashes[position] = digest
            hashes.append(digest)
        return "alpha_calendar:" + json.dumps([list(columns), hashes], separators=(",", ":"))

    def _sparse_values(self):
        if not hasattr(self, "_sparse_row_hashes"):
            self._sparse_row_hashes = pd.util.hash_pandas_object(self._history, index=True).to_numpy()
        return (self._sparse_row_hashes, self._volume_log, self._volume_log_return,
                self._close_return, self._weighted_move)

    def _sparse_daily_identity(self, day: pd.Timestamp, columns: Sequence[str]) -> str | None:
        return _sparse_alpha_identity(day, columns, list(map(str, self._history.dtypes)),
                                      self._sparse_values(), self._groups, self._group_dates)

    def sparse_members(self):
        return frozenset(self._groups) if self._calendar is None else None

    def sparse_basis(self, dates, *, max_bytes):
        if self._calendar is not None or max_bytes <= 0:
            return None
        basis = SparseAlphaInput(dates[0], dates[-1], list(map(str, self._history.dtypes)),
                                 self._sparse_values(), self._groups, self._group_dates, max_bytes)
        return basis if basis.values else None

    def for_dates(self, dates: Sequence[pd.Timestamp], columns: Sequence[str]) -> pd.DataFrame:
        return pd.concat([self._for_date(pd.Timestamp(day), columns) for day in dates])

    def _for_date(self, day: pd.Timestamp, columns: Sequence[str]) -> pd.DataFrame:
        requested = set(columns)
        if self._calendar is not None:
            common_end = int(self._calendar.get_loc(day)) + 1
            ends = {}
            instruments = list(self._groups)
        else:
            day_value = day.to_datetime64()
            common_end = 0
            ends = {instrument: int(np.searchsorted(group_dates, day_value, side="right"))
                    for instrument, group_dates in self._group_dates.items()}
            instruments = [instrument for instrument in self._groups if ends[instrument]]
        index = pd.MultiIndex.from_product([[day], instruments], names=["datetime", "instrument"])
        out: dict[str, pd.Series] = {}

        def tail(values: np.ndarray, instrument: str, window: int) -> np.ndarray | None:
            end = ends.get(instrument, common_end)
            if end == 0:
                return None
            return values[self._groups[instrument][max(0, end - window):end]]

        last_day = self._history.loc[day]
        last_index = pd.MultiIndex.from_product([[day], last_day.index], names=index.names)
        if "KLEN" in requested:
            values = (last_day["high"] - last_day["low"]) / last_day["open"].replace(0.0, np.nan)
            out["KLEN"] = pd.Series(values.to_numpy(), index=last_index)
        if "KLOW" in requested:
            lower_body = last_day[["open", "close"]].min(axis=1)
            values = (lower_body - last_day["low"]) / last_day["open"].replace(0.0, np.nan)
            out["KLOW"] = pd.Series(values.to_numpy(), index=last_index)

        for name in ("WVMA5", "WVMA60"):
            if name in requested:
                window = int(name[4:])
                values = []
                for instrument in instruments:
                    sample = tail(self._weighted_move, instrument, window)
                    finite = sample[np.isfinite(sample)] if sample is not None else np.array([])
                    values.append(np.nan if len(finite) < 2 else np.std(finite, ddof=1) / (np.mean(finite) + 1e-12))
                out[name] = pd.Series(values, index=index)

        for prefix, left, right in (
            ("CORR", self._close, self._volume_log),
            ("CORD", self._close_return, self._volume_log_return),
        ):
            for window in ((5, 10, 20, 60) if prefix == "CORR" else (5, 10, 60)):
                name = f"{prefix}{window}"
                if name not in requested:
                    continue
                values = []
                for instrument in instruments:
                    a, b = tail(left, instrument, window), tail(right, instrument, window)
                    if a is None or b is None:
                        values.append(np.nan)
                        continue
                    valid = np.isfinite(a) & np.isfinite(b)
                    a_valid, b_valid = a[valid], b[valid]
                    # Qlib Corr masks near-constant inputs using each complete
                    # rolling input's sample deviation, before pairwise corr.
                    a_finite, b_finite = a[np.isfinite(a)], b[np.isfinite(b)]
                    constant = (len(a_finite) < 2 or len(b_finite) < 2
                                # The reference is zero and std is non-negative.
                                or np.std(a_finite, ddof=1) <= _ZERO_STD_THRESHOLD
                                or np.std(b_finite, ddof=1) <= _ZERO_STD_THRESHOLD)
                    values.append(np.nan if constant or len(a_valid) < 2 else np.corrcoef(a_valid, b_valid)[0, 1])
                out[name] = pd.Series(values, index=index)

        for window in (5, 10, 20, 60):
            r2_name, residual_name = f"RSQR{window}", f"RESI{window}"
            if r2_name not in requested and residual_name not in requested:
                continue
            r2_values, residual_values = [], []
            for instrument in instruments:
                sample = tail(self._close, instrument, window)
                r2, residual = np.nan, np.nan
                if sample is not None:
                    valid = np.isfinite(sample)
                    x = np.arange(len(sample), dtype=float)
                    if valid.sum() >= 2:
                        xv, yv = x[valid], sample[valid]
                        centered_x = xv - xv.mean()
                        centered_y = yv - yv.mean()
                        slope = np.dot(centered_x, centered_y) / np.dot(centered_x, centered_x)
                        fitted = yv.mean() + slope * (x - xv.mean())
                        residual = sample[-1] - fitted[-1]
                        if not (np.std(yv, ddof=1) <= _ZERO_STD_THRESHOLD):
                            r2 = 1 - np.sum((yv - fitted[valid]) ** 2) / np.dot(centered_y, centered_y)
                r2_values.append(r2)
                residual_values.append(residual)
            if r2_name in requested:
                out[r2_name] = pd.Series(r2_values, index=index)
            if residual_name in requested:
                residual = pd.Series(residual_values, index=index)
                denominator = pd.Series(last_day["close"].to_numpy(), index=last_index).replace(0.0, np.nan)
                out[residual_name] = residual / denominator

        for name, raw in (("VSTD5", self._volume), ("STD5", self._close), ("ROC60", self._close)):
            if name not in requested:
                continue
            window = 61 if name == "ROC60" else 5
            values = []
            for instrument in instruments:
                sample = tail(raw, instrument, window)
                finite = sample[np.isfinite(sample)] if sample is not None else np.array([])
                if name == "ROC60":
                    values.append(np.nan if sample is None or len(sample) < 61 else sample[0] / sample[-1])
                else:
                    values.append(np.nan if len(finite) < 2 else np.std(finite, ddof=1))
            result = pd.Series(values, index=index)
            if name != "ROC60":
                column = "close" if name == "STD5" else ("volume" if "volume" in last_day else "vol")
                denominator = pd.Series(last_day[column].to_numpy(), index=last_index)
                denominator = denominator.replace(0.0, np.nan) if name == "STD5" else denominator.abs() + 1e-12
                result = result / denominator
            out[name] = result
        return pd.DataFrame({name: out[name] for name in FEATURE_ORDER if name in requested}).sort_index()
