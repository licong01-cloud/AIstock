"""Causal quarterly change factors whose original scripts carry forward reports."""
from datetime import date
from pathlib import Path

import pandas as pd

from backend.data_service.frozen_dataset import file_sha256
from .inference_session import generated_factor_sources


HISTORY_START = date(2018, 8, 1)
_FACTOR_SOURCE = {
    "RevenueYOY_Momentum": ("bb_rev_yoy", "97a5a9227c753aeb2e46641739e4591f9c9649ac475ec4ff06e458c8771c7210"),
    "m_profit_yoy_change": ("bb_profit_yoy", "2d451498e0a1bcea496532263d4f16c39fa81ac0a2cc30322422dfdba290dc00"),
}
_COLUMNS = [entry[0] for entry in _FACTOR_SOURCE.values()]
_INDEX_NAMES = ("datetime", "instrument")


def supported_factors(workspace: Path, manifest: dict, dynamic_names) -> dict[str, str]:
    """Only substitute the formulas whose frozen source we have reproduced."""
    if (manifest.get("observation_panel") or {}).get("panel_id") != "ID1544-MAE54-REFERENCE-PDH-v1":
        return {}
    entry = manifest["primary_assets"].get("factor_entry_relpath")
    selected = _FACTOR_SOURCE.keys() & set(dynamic_names)
    if not entry or not selected:
        return {}
    paths = generated_factor_sources(workspace, workspace / entry)
    return {name: _FACTOR_SOURCE[name][0] for name in sorted(selected)
            if name in paths and file_sha256(paths[name]) == _FACTOR_SOURCE[name][1]}


def generated_factor_name(function_name: str) -> str:
    """The shared package adapter prefixes generated callables with their sequence number."""
    name = function_name.removeprefix("calculate_")
    sequence, separator, factor_name = name.partition("_")
    return factor_name if separator and sequence.isdecimal() else name


def calculate_quarterly_changes(history: pd.DataFrame, *, first: date, last: date) -> pd.DataFrame:
    """Use the original shift, difference on change, and forward carry semantics."""
    if tuple(history.index.names) != _INDEX_NAMES or not history.index.is_unique:
        raise ValueError("Quarterly growth source must have unique stock-date observations")
    if not set(_COLUMNS).issubset(history):
        raise ValueError("Quarterly growth source is missing required financial columns")
    history = history.loc[:, _COLUMNS].sort_index().loc[:pd.Timestamp(last)].astype("float32")
    previous = history.groupby(level="instrument").shift(1)
    changes = (history - previous).where(history.ne(previous))
    return changes.groupby(level="instrument").ffill().loc[pd.Timestamp(first):]


def read_quarterly_history(session, members, first: date, last: date) -> tuple[pd.DataFrame, str]:
    """Read under the caller's snapshot, splitting mixed inputs at the frozen boundary."""
    from backend.data_service.qe_data_service import load_bak_basic_growth_history

    prefix = getattr(session, "frozen_prediction_prefix", None)
    file_dataset = getattr(session, "file_dataset", None)
    if prefix is not None:
        historical = _frozen_quarterly_history(session, prefix.dataset, members, prefix.cutoff)
        suffix = load_bak_basic_growth_history(
            members, max(HISTORY_START, prefix.suffix_start), last, keep_from=prefix.suffix_start,
        )
        return pd.concat([historical, suffix], copy=False), "FILE_THEN_DATABASE"
    if file_dataset is not None:
        return _frozen_quarterly_history(session, file_dataset, members, last), "DATASET_FILES"
    return load_bak_basic_growth_history(members, HISTORY_START, last, keep_from=max(first, HISTORY_START)), "DATABASE"


def _frozen_quarterly_history(session, dataset, members, end: date) -> pd.DataFrame:
    return session.quarterly_frozen_history(
        dataset, members, end, columns=_COLUMNS, history_start=HISTORY_START,
    )
