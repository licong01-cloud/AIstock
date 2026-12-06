"""Prepare the package-owned factor panels for role-separated account decisions."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import numpy as np
import pandas as pd

from backend.services.advisory_historical_range.factor_input_materialization import materialize_factor_aliases
from backend.services.advisory_historical_range.inference_features import SharedFactorFrames
from backend.services.trading_core.errors import DataUnavailableError, PackageAssetInvalidError

from .live_inference import QEExperimentRuntimeAssetResolver
from .models import FactorAsset
from .package_asset_store import PackageAssetStore
from .r2719_release import load_signed


def build_account_dynamic_panel(
    *, assets: list[FactorAsset], store: PackageAssetStore, price: pd.DataFrame, static: pd.DataFrame,
    first: pd.Timestamp, last: pd.Timestamp, workspace: Path,
) -> pd.DataFrame:
    """Run every exact dynamic definition once over a bounded, causal raw window."""
    if not price.index.is_unique or not static.index.is_unique or price.empty or static.empty:
        raise DataUnavailableError("Account decision requires nonempty, uniquely keyed market and static input")
    sources = {}
    for asset in assets:
        name = asset.factor_name
        if not name.isidentifier() or name in sources:
            raise PackageAssetInvalidError("Account decision factor names must be unique runtime identifiers")
        path = workspace / (name + ".py")
        path.write_bytes(load_signed(store, asset.model_dump(mode="json")))
        sources[name] = path
    entry = workspace / "account_factor_entry.py"
    entry.write_text(QEExperimentRuntimeAssetResolver._build_factor_entry_source(
        None, factor_files=sources, path_converter=None), encoding="utf-8")
    spec = importlib.util.spec_from_file_location("account_factor_entry", entry)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    frames = SharedFactorFrames(module, price, static)
    ordered_functions = [getattr(module, key) for key in sorted(vars(module)) if key.startswith("calculate_")]
    result = {}
    lease = None
    cwd = Path.cwd()
    try:
        for name, function in zip(sources, ordered_functions, strict=True):
            call = frames.prepare(function)
            if call is None:
                if lease is None:
                    price.to_hdf(workspace / "daily_pv.h5", key="data")
                    static.to_parquet(workspace / "static_factors.parquet")
                    lease = materialize_factor_aliases(root=workspace, price=price, fundamental=static)
                    os.chdir(workspace)
                call = function
            values = call()
            if (name not in values or not values.index.is_unique
                    or set(values.index.names) != {"datetime", "instrument"}):
                raise DataUnavailableError("Account decision factor returned an invalid panel", context={"factor": name})
            result[name] = values[name].reorder_levels(["datetime", "instrument"]).sort_index().loc[first:last]
        if lease is not None:
            lease.verify()
    finally:
        os.chdir(cwd)
        if lease is not None:
            lease.release()
    return pd.DataFrame(result).sort_index()


def assemble_account_role_panel(
    *, dynamic: pd.DataFrame, alpha: pd.DataFrame | None, factor_order: tuple[str, ...],
    native_loader: str, pit_index: pd.MultiIndex,
) -> pd.DataFrame:
    """Keep the observation cohort of each fitted loader and exact column order."""
    if native_loader == "NestedDataLoader" and alpha is not None:
        # The admitted LSTM loader is a left join from the Qlib Alpha158 universe.
        overlap = set(dynamic.columns).intersection(alpha.columns)
        if overlap:
            raise DataUnavailableError("Account decision factor and Alpha158 names overlap")
        joined = alpha.join(dynamic, how="left").loc[:, list(factor_order)]
    elif native_loader == "DynamicFactorsOnlyLoader" and alpha is None:
        # The GAT training cohort applied an intersection of its observed factors.
        joined = dynamic.loc[:, list(factor_order)].replace([np.inf, -np.inf], np.nan).dropna()
    else:
        raise DataUnavailableError("Account decision fitted loader does not match its feature contract",
                                   context={"loader": native_loader})
    return joined.loc[joined.index.isin(pit_index)].sort_index()
