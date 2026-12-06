"""Batched fitted sequence inference for account-decision roles."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from backend.services.trading_core.errors import DataUnavailableError


def prepare_account_sequences(
    raw: pd.DataFrame,
    *,
    feature_order: Sequence[str],
    fitted_dataset: Any,
    first: date,
    last: date,
):
    """Apply the frozen shared and inference processors once before Qlib windowing."""
    from qlib.data.dataset import TSDataSampler, TSDatasetH
    from qlib.data.dataset.handler import DataHandlerLP

    handler = getattr(fitted_dataset, "handler", None)
    step_len = getattr(fitted_dataset, "step_len", None)
    if (type(fitted_dataset) is not TSDatasetH or type(handler) is not DataHandlerLP
            or type(step_len) is not int or step_len < 1):
        raise DataUnavailableError("Account decision role requires its fitted Qlib sequence handler")
    if (not isinstance(raw.index, pd.MultiIndex) or list(raw.index.names) != ["datetime", "instrument"]
            or not raw.index.is_unique or not raw.index.is_monotonic_increasing or not raw.columns.is_unique
            or not feature_order or len(set(feature_order)) != len(feature_order)
            or set(raw.columns) != set(feature_order)):
        raise DataUnavailableError("Account decision role feature index or columns do not match the frozen schema")
    first, last = pd.Timestamp(first), pd.Timestamp(last)
    dates = raw.index.get_level_values("datetime").unique()
    if first > last or first not in dates or last not in dates or (dates < first).sum() < step_len - 1:
        raise DataUnavailableError("Account decision role feature panel does not cover the requested sequence interval")
    frame = raw.loc[:last, list(feature_order)].copy()
    columns = pd.MultiIndex.from_product([["feature"], feature_order])
    frame.columns = columns
    expected_index = frame.index
    processors = [*handler.shared_processors, *handler.infer_processors]
    if not processors:
        raise DataUnavailableError("Account decision role has no admitted inference processors")
    for processor in processors:
        fitted_columns = getattr(processor, "cols", None)
        if fitted_columns is not None and not columns.equals(pd.Index(fitted_columns)):
            raise DataUnavailableError("Account decision role fitted feature order differs from the frozen schema")
        frame = processor(frame)
    if not frame.index.equals(expected_index) or not frame.columns.equals(columns):
        raise DataUnavailableError("Account decision role processors changed its feature index or columns")
    sampler = TSDataSampler(frame, start=first, end=last, step_len=step_len, dtype=np.float32)
    sampler.config(fillna_type="ffill+bfill")
    ix = sampler.get_index()
    if not ix.sort_values().equals(expected_index[(expected_index.get_level_values("datetime") >= first)]):
        raise DataUnavailableError("Account decision sequence index differs from its input panel")
    return sampler


def predict_account_lstm_roles(sampler, models: Mapping[str, Any], *, batch_size: int = 2048) -> pd.DataFrame:
    """Score roles separately over one fitted panel and one sequence stream."""
    import torch

    index = sampler.get_index()
    if not len(index) or not models or any(model.training for model in models.values()) or batch_size <= 0:
        raise DataUnavailableError("Account decision LSTMs require a nonempty sequence range and evaluation mode")
    devices = {role: next(model.parameters()).device for role, model in models.items()}
    predictions = {role: np.empty(len(index), dtype=np.float32) for role in models}
    with torch.inference_mode():
        for start in range(0, len(index), batch_size):
            stop = min(len(index), start + batch_size)
            batch = sampler[np.arange(start, stop)]
            if not np.isfinite(batch).all():
                raise DataUnavailableError("Account decision sequence contains unavailable historical features")
            device_values = {device: torch.as_tensor(batch, device=device) for device in set(devices.values())}
            for role, model in models.items():
                values = model(device_values[devices[role]]).reshape(-1).cpu().numpy()
                if values.shape != (stop - start,) or not np.isfinite(values).all():
                    raise DataUnavailableError("Account decision LSTM returned invalid scores", context={"role": role})
                predictions[role][start:stop] = values
    return pd.DataFrame(predictions, index=index).sort_index()
