"""Exact, consumer-session feature reuse; arbitrary code sees only legal input."""

from __future__ import annotations

import ast
from collections import OrderedDict
from collections.abc import Callable
from functools import lru_cache
from pathlib import Path
import hashlib
import inspect
import json
import platform
from importlib.metadata import PackageNotFoundError, version
from threading import RLock
from time import perf_counter
from typing import Any

import numpy as np
import pandas as pd

from .causal_factor_tail import (
    CausalFactorTailCache, FactorTailInput, factor_contract, factor_input_projection, rolling_percentile_frame,
)
from .feature_panel_store import FeaturePanelStore
from .inference_inputs import frame_identity


_WRAPPER_INPUT_ROOT = ast.dump(ast.parse("Path(__file__).resolve().parent.parent", mode="eval").body)
_WRAPPER_RESULT_FILE = ast.dump(ast.parse("Path(__file__).resolve().parent / 'result.h5'", mode="eval").body)
_LOCAL_FILE_EXISTS = ast.dump(ast.parse("os.path.exists", mode="eval").body)


def _bound_file_exists(node: ast.AST, files: set[str]) -> str | None:
    if (not isinstance(node, ast.Call) or len(node.args) != 1 or node.keywords
            or not isinstance(node.args[0], ast.Constant) or not isinstance(node.args[0].value, str)
            or ast.dump(node.func) != _LOCAL_FILE_EXISTS):
        return None
    name = node.args[0].value.removeprefix("./")
    return name if name in files else None


def _bound_wrapper_paths(tree: ast.Module, files: set[str]) -> set[ast.AST]:
    """Recognize the paths that the native wrapper populates in its private directory."""
    approved = set()
    roots = [
        node for node in tree.body
        if isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "DATA_DIR"
        and ast.dump(node.value) == _WRAPPER_INPUT_ROOT
    ]
    if len(roots) == 1:
        approved.update(ast.walk(roots[0]))
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute) or not node.args:
            continue
        path = node.args[0]
        if node.func.attr == "to_hdf" and ast.dump(path) == _WRAPPER_RESULT_FILE:
            approved.update(ast.walk(path))
        if (len(roots) == 1 and node.func.attr in {"read_hdf", "read_parquet"}
                and isinstance(path, ast.BinOp) and isinstance(path.op, ast.Div)
                and isinstance(path.left, ast.Name) and path.left.id == "DATA_DIR"
                and isinstance(path.right, ast.Constant) and isinstance(path.right.value, str)
                and path.right.value in files):
            approved.update(ast.walk(path))
    return approved


def _self_contained_factor(source: bytes, data_files: Any) -> bool:
    """Optional reuse only; unbound imports/IO/time/RNG run the original code."""
    tree = ast.parse(source)
    files = set(data_files) if isinstance(data_files, (tuple, list)) else set()
    approved = _bound_wrapper_paths(tree, files)
    for node in ast.walk(tree):
        if _bound_file_exists(node, files) is not None:
            approved.update(ast.walk(node.func))
    allowed = {"numpy", "pandas", "math", "pathlib", "scipy", "__future__"}
    volatile = {"random", "seed", "RandomState", "default_rng", "rvs", "now", "today", "utcnow",
                "environ", "getenv", "cwd", "getcwd", "home", "resolve",
                "load", "loadtxt", "genfromtxt", "fromfile", "HDFStore"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import) and any(
                not (alias.name == "os" and alias.asname is None)
                and (alias.name.split(".")[0] not in allowed or alias.asname == "os"
                     or any(part in volatile for part in alias.name.split("."))) for alias in node.names):
            return False
        if isinstance(node, ast.ImportFrom) and (node.level or (node.module or "").split(".")[0] not in allowed
                                                or any(part in volatile for part in (node.module or "").split("."))
                                                or any(alias.name in {"*", "os"} or alias.name in volatile
                                                       or alias.asname == "os" for alias in node.names)):
            return False
        if node in approved:
            continue
        if isinstance(node, ast.Name) and node.id in {"__file__", "__package__", "__path__", "__loader__", "__spec__", "__builtins__",
                                                        "DATA_DIR", "os"}:
            return False
        if isinstance(node, ast.arg) and node.arg in {"DATA_DIR", "Path", "os"}:
            return False
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.ExceptHandler,
                             ast.MatchAs, ast.MatchStar)) and node.name == "os":
            return False
        if isinstance(node, ast.MatchMapping) and node.rest == "os":
            return False
        if isinstance(node, ast.Attribute) and (node.attr in volatile or node.attr.startswith("__")):
            return False
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in {
            "open", "eval", "exec", "getattr", "setattr", "globals", "locals", "__import__"}:
            return False
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr.startswith("read"):
            if node.func.attr not in {"read_hdf", "read_parquet"} or not node.args:
                return False
            path = node.args[0]
            if path in approved:
                continue
            if not isinstance(path, ast.Constant) or not isinstance(path.value, str):
                return False
            if path.value not in files and not any(path.value == "./" + name for name in files):
                return False
    return True


def _generated_factor(module: Any, function: Callable) -> tuple[str, Path] | None:
    files = getattr(module, "_FACTOR_FILES", None)
    if not isinstance(files, dict):
        return None
    statements = ast.parse(inspect.getsource(function)).body[0].body
    if len(statements) != 1 or not isinstance(statements[0], ast.Return):
        return None
    call = statements[0].value
    if (not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name) or call.func.id != "_run_factor"
            or call.keywords or len(call.args) != 1 or not isinstance(call.args[0], ast.Constant)):
        return None
    name = call.args[0].value
    return name, Path(files[name])


@lru_cache(maxsize=1)
def _generated_adapter_contract() -> tuple[dict[str, str], tuple[str, ...]]:
    from backend.services.strategy_package.live_inference import QEExperimentRuntimeAssetResolver

    source = QEExperimentRuntimeAssetResolver._build_factor_entry_source(None, factor_files={}, path_converter=None)
    tree = ast.parse(source)
    helpers = {node.name: ast.dump(node) for node in tree.body if isinstance(node, ast.FunctionDef)}
    data_files = next(ast.literal_eval(node.value) for node in tree.body if isinstance(node, ast.Assign)
                      and isinstance(node.targets[0], ast.Name) and node.targets[0].id == "_DATA_FILES")
    return helpers, data_files


def _literal_options(call: ast.Call) -> dict | None:
    try:
        options = {kw.arg: ast.literal_eval(kw.value) for kw in call.keywords}
    except (TypeError, ValueError):
        return None
    return options if None not in options else None


class SharedFactorFrames:
    """Run supported frozen factor scripts against private copies of the legal in-memory inputs."""

    def __init__(self, module: Any, price: pd.DataFrame, fundamental: pd.DataFrame) -> None:
        from .factor_input_materialization import STATIC_ALIASES

        helpers, data_files = _generated_adapter_contract()
        self.enabled = getattr(module, "_DATA_FILES", None) == data_files
        if self.enabled:
            try:
                self.enabled = all(ast.dump(ast.parse(inspect.getsource(getattr(module, name))).body[0]) == expected
                                   for name, expected in helpers.items())
            except (AttributeError, OSError, TypeError, SyntaxError):
                self.enabled = False
        self.module = module
        self.frames = {"daily_pv.h5": price.loc[:, [column for column in price if not str(column).startswith("$")]]}
        if not fundamental.empty:
            self.frames.update({name: fundamental for name in (*STATIC_ALIASES, "static_factors.parquet")})
        self.reads = self.factors = self.projected_reads = 0
        self.tail_input = None

    @staticmethod
    @lru_cache(maxsize=128)
    def _compile(source: Path, data: bytes, available: tuple[str, ...]) -> Any | None:
        if not _self_contained_factor(data, available):
            return None
        tree = ast.parse(data)
        # Only rewrite direct pandas reads and the generated adapter's one
        # result stream. Custom I/O or alternate HDF contracts stay native.
        nodes = tuple(ast.walk(tree))
        if any(isinstance(node, ast.Name) and (node.id.startswith("__shared_factor_")
                                               or (node.id == "pd" and isinstance(node.ctx, ast.Store))) for node in nodes):
            return None
        io_methods = {"read_hdf", "read_parquet", "to_hdf"}
        direct = {node.func for node in nodes if isinstance(node, ast.Call)}
        if any(isinstance(node, ast.Attribute) and node.attr in io_methods and node not in direct for node in nodes):
            return None
        if any(isinstance(node, ast.ImportFrom) and any(alias.name in io_methods for alias in node.names) for node in nodes):
            return None
        outputs = 0
        available_files = set(available)
        for node in nodes:
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            input_file = _bound_file_exists(node, available_files)
            if input_file is not None:
                # The native wrapper links exactly these inputs into the factor directory.
                node.func = ast.copy_location(ast.Name(id="__shared_factor_input_exists", ctx=ast.Load()), node.func)
                node.args = [ast.copy_location(ast.Constant(input_file), node.args[0])]
                continue
            method = node.func.attr
            if not (method.startswith("read_") or method.startswith("to_")):
                continue
            if method in {"read_hdf", "read_parquet"}:
                if not isinstance(node.func.value, ast.Name) or node.func.value.id != "pd" or len(node.args) != 1:
                    return None
                path = node.args[0]
                name = path.right if isinstance(path, ast.BinOp) and isinstance(path.op, ast.Div) else path
                if not isinstance(name, ast.Constant) or not isinstance(name.value, str):
                    return None
                name = name.value.removeprefix("./")
                if name not in available or not name.endswith(".h5" if method == "read_hdf" else ".parquet"):
                    return None
                if method == "read_hdf":
                    if _literal_options(node) not in ({}, {"key": "data"}, {"key": "data", "mode": "r"}):
                        return None
                    node.keywords = []
                elif len(node.keywords) > 1 or any(kw.arg != "columns" for kw in node.keywords):
                    return None
                node.func = ast.copy_location(ast.Name(id="__shared_factor_read", ctx=ast.Load()), node.func)
                node.args = [ast.copy_location(ast.Constant(name), path)]
            elif method == "to_hdf":
                if not node.args or len(node.args) > 2:
                    return None
                path = node.args[0]
                if ast.dump(path) != _WRAPPER_RESULT_FILE and not (
                        isinstance(path, ast.Constant) and path.value in {"result.h5", "./result.h5"}):
                    return None
                options = _literal_options(node)
                if options is None:
                    return None
                if len(node.args) == 2:
                    if "key" in options or not isinstance(node.args[1], ast.Constant):
                        return None
                    options["key"] = node.args[1].value
                if options not in ({"key": "data"}, {"key": "data", "mode": "w"}, {"key": "data", "mode": "a"}):
                    return None
                obj = node.func.value
                node.func = ast.copy_location(ast.Name(id="__shared_factor_result", ctx=ast.Load()), node.func)
                node.args, node.keywords = [obj], []
                outputs += 1
            elif method in {"to_csv", "to_pickle", "to_parquet", "to_sql", "to_feather", "to_excel", "to_json"}:
                return None
        # This exact sealed ATR factor uses scipy.percentileofscore inside
        # a Python callback. The vectorized rolling-rank identity preserves
        # the formula, including ties and NaN propagation.
        if hashlib.sha256(data).hexdigest() == "9c444414cec4d420a05055d60ba85ab5b5376cfb37d8ab6a9b0ea9dca5309a39":
            functions = [node for node in ast.walk(tree)
                         if isinstance(node, ast.FunctionDef) and node.name == "rolling_pctrank"]
            if len(functions) != 1:
                return None
            assignments = [node for node in ast.walk(tree) if isinstance(node, ast.Assign)
                           and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                           and node.targets[0].id == "pctile"]
            if len(assignments) != 1:
                return None
            assignments[0].value = ast.parse("__shared_factor_rolling_percentile(atr_14)", mode="eval").body
        return compile(ast.fix_missing_locations(tree), str(source), "exec") if outputs == 1 else None

    def prepare(
        self, function: Callable, *, range_cache=None, window: int | None = None,
        tail_start=None, tail_cache=None, factor_block=None,
    ) -> Callable[[], pd.DataFrame] | None:
        if not self.enabled:
            return None
        try:
            bound = _generated_factor(self.module, function)
            if bound is None:
                return None
            name, source = bound
            source_bytes = source.read_bytes()
            program = self._compile(source, source_bytes, tuple(self.frames))
        except (OSError, TypeError, ValueError, AttributeError, KeyError, SyntaxError):
            return None
        if program is None:
            return None

        def run(frames, projections=None) -> pd.DataFrame:
            result = None

            def read(file: str, *, columns: list[str] | None = None) -> pd.DataFrame:
                self.reads += 1
                # Factor scripts may mutate their copy, including the index.
                source_frame = frames[file]
                if columns is None and projections is not None:
                    columns = projections.get(file)
                selected = list(columns) if columns is not None else None
                if (selected is not None and len(set(selected)) == len(selected)
                        and source_frame.columns.is_unique and not isinstance(source_frame.columns, pd.MultiIndex)):
                    frame = pd.DataFrame({col: source_frame[col].array.copy() for col in selected},
                                         index=source_frame.index, copy=False)
                    frame.columns = source_frame.columns.take(source_frame.columns.get_indexer(selected))
                    self.projected_reads += 1
                else:
                    frame = (source_frame if selected is None else source_frame.loc[:, selected]).copy(deep=True)
                frame.index = frame.index.copy(deep=True)
                return frame

            def write(frame):
                nonlocal result
                result = frame.copy(deep=True)

            exec(program, {"__name__": "__main__", "__file__": str(source),
                           "__shared_factor_read": read, "__shared_factor_result": write,
                           "__shared_factor_input_exists": frames.__contains__,
                           "__shared_factor_rolling_percentile": lambda frame: rolling_percentile_frame(frame, tail_start)})
            if isinstance(result, pd.Series):
                result = result.to_frame(name=name)
            if not isinstance(result, pd.DataFrame):
                raise ValueError(f"factor {name} returned no usable result")
            if len(result.columns) == 1 and name not in result.columns:
                result = result.rename(columns={result.columns[0]: name})
            self.factors += 1
            return result

        contract_key = hashlib.sha256(source_bytes).hexdigest()
        contract = _RANGE_FACTORS.get(contract_key)
        projection = _EXACT_FACTOR_INPUT_COLUMNS.get(contract_key) or factor_input_projection(contract_key)

        can_project = projection is not None and all(
            name in self.frames and self.frames[name].columns.is_unique
            and set(columns).issubset(self.frames[name]) for name, columns in projection.items()
        ) and ("static_factors.parquet" not in projection
               or not self.frames["daily_pv.h5"].columns.intersection(projection["static_factors.parquet"]).size)

        def calculate():
            if tail_start is not None and tail_cache is not None:
                if self.tail_input is None:
                    self.tail_input = FactorTailInput(self.frames)
                tail_contract = factor_contract(contract_key)
                projected = projection if can_project else None
                def calculate(frames):
                    return run(frames, projected)

                result = (factor_block.calculate(
                    key=contract_key, source=self.tail_input, start=tail_start, contract=tail_contract,
                    projection=projected, run=calculate,
                ) if factor_block is not None else None)
                if result is None:
                    result = tail_cache.calculate(
                        key=contract_key, source=self.tail_input, start=tail_start,
                        contract=tail_contract, projection=projected, run=calculate,
                        reuse=factor_block is None,
                    )
            elif can_project:
                result = run(self.frames, projection)
            elif contract is not None and range_cache is not None:
                result = range_cache.calculate((contract_key, window), contract, self.frames, run)
            else:
                result = run(self.frames)
            if result.empty and tail_start is None:
                raise ValueError(f"factor {name} returned no usable result")
            return result

        return calculate


# Verified frozen scripts with explicit column use. Projection never changes
# the original formula or its observation rows. Different bytes use native inputs.
_EXACT_FACTOR_INPUT_COLUMNS = {
    # LargeOrder_Cost_Interaction: price supplies the left row domain only.
    "048817bac0e9fa5d8af68a23c027f16ae7db319a4b5d03666b4828ffb674a2d8":
        {"daily_pv.h5": ["close"], "static_factors.parquet": ["mf_lg_buy_amt", "cp_weight_avg"]},
    # ChipWinnerRateEliteBuyIntensity
    "b8db506d52e2ffd7493daa14b02cf6b8e0e7b67043b1cec34c3ed78c29347253":
        {"daily_pv.h5": ["amount"], "static_factors.parquet": ["cp_winner_rate", "mf_elg_buy_amt"]},
    # m_free_turnover_ind_neutral
    "6cf69748f751741fac1f433230187e5766f31ccabcedf4e56c7f1be7e9c72a9f":
        {"daily_basic.h5": ["db_turnover_rate_f"], "sector_data.h5": ["sw2_amount", "sw2_total_mv"]},
    # m_ind_neutral_rev_5d
    "e4c7b951415bf1b6726d49cf2a9f824a41125a4aad44f7f273b413b0243d0f92":
        {"daily_pv.h5": ["close"], "sector_data.h5": ["sw2_pct_change"]},
    # m_ind_pb_rel_mom
    "338dd1201afb3e0be0f8689ba7f5bfc38693f7a51aacccdfc5bc87c3054e7173":
        {"daily_basic.h5": ["db_pb"], "sector_data.h5": ["sw2_pb"]},
    # m_ind_rel_turnover
    "009f4641ee826af6fbfbbd23f764569b505e8d767a7e28c71f6e893119ec7d95":
        {"daily_basic.h5": ["db_turnover_rate"], "sector_data.h5": ["sw2_amount", "sw2_total_mv"]},
    # m_turnover_abnormal_20d, m_turnover_accel, m_turnover_percentile_250d
    "2b926e0a4767df48ba85b7b74f884b0d1539c7e736df01afdcabd55539dcfb2c":
        {"daily_basic.h5": ["db_turnover_rate"]},
    "3980592c374315c8835753afce9dab907b4a923547db8bcbf071fe7c9760b5d2":
        {"daily_basic.h5": ["db_turnover_rate"]},
    "70e7a3e3275ef1f425ba8ab3701117faa23361ba27c87f0750465247cc0be09d":
        {"daily_basic.h5": ["db_turnover_rate"]},
    # m_turnover_zscore_60d
    "f76f64f9d7d9e0981ad2e8b57ab2060d3ef237d861a67245c78800f5b54d562c":
        {"daily_basic.h5": ["db_turnover_rate_f"]},
}


# The frozen scripts below use pointwise arithmetic or a rolling minimum on
# the complete observed date grid. A code change simply uses native execution.
_RANGE_FACTORS = {
    # Price_Deviation_Historical_High
    "0ab177ad4eabb4d4ce01a9b457a498daeb0476a238f924e028072f09a6ef562d":
        (0, {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_his_high"]}),
    # m_free_turnover_rate
    "bfaff755633007803a64f3b9d2c986a2b7d33f8f6ea12bcbf999c91956df592c":
        (0, {"daily_basic.h5": ["db_turnover_rate_f"]}),
    # m_turnover_breakout_ratio
    "628dbc2b35eb448e494ed6119cde48e241cd6d6f9de5e6ec36124bfe12eb6bf7":
        (19, {"daily_basic.h5": ["db_turnover_rate"]}),
}


class ExactFactorRangeCache:
    """Carry equal historical factor rows forward and compute only the edges."""

    def __init__(self, max_bytes: int):
        self.max_bytes = max_bytes
        self.entries = OrderedDict()
        self.bytes = self.reused_rows = self.edge_calculations = self.whole_calculations = 0

    @staticmethod
    def _slice(frame, start, end):
        if frame.index.names == ["datetime", "instrument"] and frame.index.is_monotonic_increasing:
            left, right = frame.index.slice_locs((start,), (end,))
            return frame.iloc[left:right]
        index = frame.index.get_level_values("datetime")
        return frame.loc[(index >= start) & (index <= end)]

    @staticmethod
    def _daily_frames(frame):
        dates = frame.index.get_level_values("datetime")
        date_values = dates.to_numpy()
        boundaries = np.r_[0, np.flatnonzero(date_values[1:] != date_values[:-1]) + 1, len(dates)]
        hashes = pd.util.hash_pandas_object(frame, index=True).values
        schema = repr(tuple(zip(frame.columns, map(str, frame.dtypes)))).encode()
        return {dates[left]: hashlib.sha256(schema + hashes[left:right].tobytes()).hexdigest()
                for left, right in zip(boundaries[:-1], boundaries[1:])}

    def _extend(self, previous, current, fingerprints, warmup, calculate):
        old_fingerprints, previous_result, _ = previous
        primary = next(iter(current))
        old_dates = pd.DatetimeIndex(tuple(old_fingerprints[primary]))
        dates = pd.DatetimeIndex(tuple(fingerprints[primary]))
        common_start, common_end = max(dates[0], old_dates[0]), min(dates[-1], old_dates[-1])
        if dates[0] < old_dates[0] or common_start > common_end:
            return None
        if any({day: value for day, value in pins.items() if common_start <= day <= common_end}
               != {day: value for day, value in old_fingerprints[name].items() if common_start <= day <= common_end}
               for name, pins in fingerprints.items()):
            return None
        # When the origin moves, the original formula's partial window must
        # still be evaluated with that new origin, even for repeat dates.
        head = warmup if dates[0] != old_dates[0] else 0
        last = int(dates.searchsorted(common_end, side="right"))
        if head >= last or head + (len(dates) - last + warmup if last < len(dates) else 0) >= len(dates):
            return None
        reused = self._slice(previous_result, dates[head], common_end)
        self.reused_rows += len(reused)
        pieces = [reused]
        if head:
            pieces.insert(0, calculate({name: self._slice(frame, dates[0], dates[head - 1])
                                       for name, frame in current.items()}))
            self.edge_calculations += 1
        if last < len(dates):
            tail = calculate({name: self._slice(frame, dates[max(0, last - warmup)], dates[-1])
                              for name, frame in current.items()})
            pieces.append(self._slice(tail, dates[last], dates[-1]))
            self.edge_calculations += 1
        return pd.concat(pieces) if len(pieces) > 1 else reused.copy(deep=True)

    def calculate(self, key, contract, frames, calculate):
        warmup, columns = contract
        if not self.max_bytes or any(name not in frames or frames[name].empty
                                    or not set(fields).issubset(frames[name]) for name, fields in columns.items()):
            return calculate(frames)
        current = {name: frames[name][fields] for name, fields in columns.items()}
        if any(not frame.index.is_monotonic_increasing or not frame.index.is_unique
               for frame in current.values()):
            return calculate(frames)
        fingerprints = {name: self._daily_frames(frame) for name, frame in current.items()}
        old = self.entries.pop(key, None)
        result = None
        if old is not None:
            self.bytes -= old[2]
            result = self._extend(old, current, fingerprints, warmup, calculate)
        if result is None:
            result = calculate(current)
            self.whole_calculations += 1
        size = int(result.memory_usage(index=True, deep=True).sum()) + sum(len(rows) * 192 for rows in fingerprints.values())
        if size <= self.max_bytes:
            while self.entries and self.bytes + size > self.max_bytes:
                _, (_, _, removed) = self.entries.popitem(last=False)
                self.bytes -= removed
            self.entries[key] = fingerprints, result.copy(deep=True), size
            self.bytes += size
        return result

    def clear(self):
        self.entries.clear()
        self.bytes = 0


class InferenceFeatureSession:
    def __init__(
        self, *, max_bytes: int = 512 * 1024**2, max_entries: int = 64,
        panel_store: FeaturePanelStore | None = None,
        keep_rolling_rows: bool = False,
    ) -> None:
        if max_bytes < 0 or max_entries < 1:
            raise ValueError("invalid feature retention budget")
        self.max_bytes, self.max_entries = max_bytes, max_entries
        self._entries: OrderedDict[str, tuple[pd.DataFrame, int]] = OrderedDict()
        self._rolling_entries: OrderedDict[str, tuple[pd.DataFrame, int]] = OrderedDict()
        self._rolling_budget = max_bytes // 8 if keep_rolling_rows else 0
        self.factor_ranges = ExactFactorRangeCache(max_bytes // 4 if keep_rolling_rows else 0)
        self.sequence_tails = CausalFactorTailCache(max_bytes // 2)
        self.causal_block = None
        self.causal_block_attempted = False
        self.rolling_bytes = self.rolling_hits = self.rolling_calculations = 0
        self.rolling_projection_hits = self.rolling_projection_bytes = 0
        self._alpha_projection = None
        self._lock = RLock()
        self.retained_bytes = self.hits = self.computations = 0
        self.panel_hits = self.panel_computations = 0
        self.source_scope: tuple[str, str, str] | None = None
        self.panel_store = panel_store
        self.frozen_feature_scope: str | None = None
        self.persisted_panel_hits = self.persisted_panel_writes = 0
        self.persisted_panel_read_seconds = self.persisted_panel_write_seconds = 0.0
        environment = {"python": platform.python_version(), "machine": platform.machine(),
                       "pandas": pd.__version__, "numpy": np.__version__}
        for package in ("scipy", "tables", "pyarrow"):
            try:
                environment[package] = version(package)
            except PackageNotFoundError:
                environment[package] = None
        module = Path(__file__).resolve()
        code = [module.with_name(name) for name in (
            "inference_features.py", "causal_factor_tail.py", "alpha158_batch.py", "inference_inputs.py",
            "factor_input_materialization.py", "feature_panel_store.py",
        )]
        backend = module.parents[2]
        code.append(backend / "inference_engine.py")
        code.append(backend / "services/strategy_package/live_inference.py")
        code.extend(backend / "data_service" / name for name in (
            "frozen_dataset.py", "qe_data_service.py", "moneyflow_contract.py", "preprocessor.py",
        ))
        environment["code"] = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in code}
        self.environment = json.dumps(environment, sort_keys=True)

    def evaluate(
        self, *, identity: str, calculate: Callable[[], pd.DataFrame],
        verify_reuse: Callable[[pd.DataFrame], bool] | None = None,
    ) -> pd.DataFrame:
        return self._evaluate(identity=identity, calculate=calculate, panel=False, verify_reuse=verify_reuse)

    def evaluate_rolling_row(self, *, identity: str, calculate: Callable[[], pd.DataFrame],
                             project: Callable[[], pd.DataFrame | None] | None = None) -> pd.DataFrame:
        if not self._rolling_budget:
            return self.evaluate(identity=identity, calculate=calculate)
        with self._lock:
            entry = self._rolling_entries.get(identity)
            if entry is not None:
                self._rolling_entries.move_to_end(identity)
                self.rolling_hits += 1
                return entry[0].copy(deep=True)
            result = project() if project is not None else None
            if result is None:
                result = calculate()
                self.rolling_calculations += 1
            else:
                self.rolling_projection_hits += 1
            size = int(result.memory_usage(index=True, deep=True).sum())
            budget = self._rolling_budget - self.rolling_projection_bytes
            if size <= budget:
                while self._rolling_entries and (self.rolling_bytes + size > budget
                                                 or len(self._rolling_entries) >= self.max_entries):
                    _, (_, removed) = self._rolling_entries.popitem(last=False)
                    self.rolling_bytes -= removed
                self._rolling_entries[identity] = result.copy(deep=True), size
                self.rolling_bytes += size
            return result

    def evaluate_alpha158_rows(self, evaluator, dates, columns, *, history_identity_for, project_population=False):
        members = evaluator.sparse_members() if project_population and self._rolling_budget else None
        with self._lock:
            previous = self._alpha_projection if members is not None else None
            can_project = previous is not None and previous[0] == tuple(columns) and members < previous[1].members
            identities = {}
            parts = []
            for day in dates:
                identity = evaluator.daily_identity(day, columns)
                if identity is None:
                    # Sparse windows use the content hash of the verified price history.
                    identity = history_identity_for(day)
                identities[day] = identity

                def projection():
                    old_day_identity = previous[2].get(day)
                    entry = self._rolling_entries.get(old_day_identity)
                    if entry is None or previous[1].identity(day, columns, members) != identity:
                        return None
                    frame = entry[0]
                    return frame.loc[frame.index.get_level_values("instrument").isin(members)].copy(deep=True)

                parts.append(self.evaluate_rolling_row(
                    identity=identity, calculate=lambda day=day: evaluator.for_dates([day], columns),
                    project=projection if can_project else None,
                ))
            if members is not None:
                self._alpha_projection = None
                self.rolling_projection_bytes = 0
                basis = evaluator.sparse_basis(dates, max_bytes=self._rolling_budget - self.rolling_bytes)
                if basis is not None:
                    self._alpha_projection = tuple(columns), basis, identities
                    self.rolling_projection_bytes = basis.retained_bytes
            return pd.concat(parts)

    def evaluate_dynamic_panel(
        self,
        *,
        ordered_identities: tuple[tuple[str, str], ...],
        calculate: Callable[[], pd.DataFrame],
        database_panel_scope: str | None = None,
        output_date: pd.Timestamp | None = None,
        sequence_tail_start: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        """Reuse an assembled matrix for identical, ordered legal raw factor inputs."""
        identity = "dynamic_panel:" + json.dumps(ordered_identities, ensure_ascii=True, separators=(",", ":"))
        if output_date is not None:
            identity += ":tabular_cutoff:" + output_date.isoformat()
        if sequence_tail_start is not None:
            identity += ":sequence_tail:" + sequence_tail_start.isoformat()

        def compute():
            frame = calculate()
            if (output_date is not None and not frame.empty and frame.index.is_unique
                    and frame.index.names == ["datetime", "instrument"]):
                selected = ExactFactorRangeCache._slice(frame, output_date, output_date)
                if not selected.empty:
                    return selected.copy(deep=True)
            return frame

        return self._evaluate(identity=identity, calculate=compute, panel=True,
                              database_panel_scope=database_panel_scope,
                              persist=sequence_tail_start is None)

    def evaluate_alpha158_panel(
        self,
        *,
        history: pd.DataFrame,
        dates: list[pd.Timestamp],
        columns: list[str],
        calculate: Callable[[], pd.DataFrame],
        history_identity: str | None = None,
    ) -> pd.DataFrame:
        selected = [str(day) for day in dates]
        identity = "alpha158_panel:" + json.dumps([selected, columns], separators=(",", ":"))
        return self._evaluate(
            identity=identity + ":" + (history_identity or frame_identity(history)),
            calculate=calculate,
            panel=True,
        )

    def _evaluate(
        self,
        *,
        identity: str,
        calculate: Callable[[], pd.DataFrame],
        panel: bool,
        verify_reuse: Callable[[pd.DataFrame], bool] | None = None,
        database_panel_scope: str | None = None,
        persist: bool = True,
    ) -> pd.DataFrame:
        with self._lock:
            key = hashlib.sha256((self.environment + json.dumps(self.source_scope) + identity).encode()).hexdigest()
            entry = self._entries.get(key)
            if entry is not None:
                frame, size = entry
                if verify_reuse is None or verify_reuse(frame):
                    self._entries.move_to_end(key)
                    if panel:
                        self.panel_hits += 1
                    else:
                        self.hits += 1
                    return frame.copy(deep=True)
                del self._entries[key]
                self.retained_bytes -= size
            persisted_key = None
            result = None
            persistent_scope = database_panel_scope if database_panel_scope is not None else self.frozen_feature_scope
            if persist and panel and self.panel_store is not None and persistent_scope is not None:
                persisted_key = hashlib.sha256(
                    json.dumps([self.environment, persistent_scope, identity], separators=(",", ":")).encode()
                ).hexdigest()
                started = perf_counter()
                result = self.panel_store.read(persisted_key)
                self.persisted_panel_read_seconds += perf_counter() - started
            if result is None:
                result = calculate()
                if panel:
                    self.panel_computations += 1
                else:
                    self.computations += 1
                if not isinstance(result, pd.DataFrame):
                    raise TypeError("factor output must be a DataFrame")
                if persisted_key is not None:
                    started = perf_counter()
                    if self.panel_store.publish(persisted_key, result):
                        self.persisted_panel_writes += 1
                    self.persisted_panel_write_seconds += perf_counter() - started
            else:
                self.panel_hits += 1
                self.persisted_panel_hits += 1
            if self.max_bytes == 0:
                return result
            size = int(result.memory_usage(index=True, deep=True).sum())
            budget = self.max_bytes - self._rolling_budget - self.factor_ranges.max_bytes - self.sequence_tails.max_bytes
            if size <= budget:
                while self._entries and (self.retained_bytes + size > budget
                                         or len(self._entries) >= self.max_entries):
                    _, (_, removed) = self._entries.popitem(last=False)
                    self.retained_bytes -= removed
                self._entries[key] = (result.copy(deep=True), size)
                self.retained_bytes += size
            return result

    def bind_source(self, scope: tuple[str, str, str] | None, *, frozen_feature_scope: str | None = None) -> None:
        """Set the native run scope and, where files are pinned, a neutral panel scope."""
        with self._lock:
            if scope != self.source_scope:
                self._entries.clear()
                self._rolling_entries.clear()
                self._alpha_projection = None
                self.rolling_projection_bytes = 0
                self.factor_ranges.clear()
                self.sequence_tails.clear()
                self.causal_block = None
                self.causal_block_attempted = False
                self.retained_bytes = self.rolling_bytes = 0
                self.source_scope = scope
            self.frozen_feature_scope = frozen_feature_scope

    def dynamic_identity(self, *, module: Any, function: Callable, input_identity: str) -> str | None:
        """Reuse only an existing generated, explicit source-backed wrapper.

        Unknown/custom wrappers execute normally. Their eligibility does not
        depend on cache support. Full input identity includes origin/population.
        """
        try:
            bound = _generated_factor(module, function)
            if bound is None:
                return None
            name, source = bound
            source_bytes = source.read_bytes()
            if not _self_contained_factor(source_bytes, getattr(module, "_DATA_FILES", ())):
                return None
            helpers = "\n".join(inspect.getsource(getattr(module, name))
                                for name in ("_run_factor", "_ensure_h5_aliases", "_link_data_file"))
            constants = {name: value for name, value in vars(module).items()
                         if name.startswith("_") and name.isupper() and name != "_FACTOR_FILES"}
            # Alias/config constants affect what a generated wrapper executes.
            # Non-JSON/custom state simply doesn't support this optional reuse.
            parameters = json.dumps(constants, sort_keys=True, allow_nan=False).encode()
            return hashlib.sha256(source_bytes + helpers.encode() + parameters).hexdigest() + ":" + name + ":" + input_identity
        except (OSError, TypeError, ValueError, KeyError, IndentationError, SyntaxError, AttributeError):
            return None

    def alpha_identity(self, history: pd.DataFrame, day: pd.Timestamp, columns: list[str]) -> str:
        prefix = history.loc[history.index.get_level_values("datetime") <= day]
        # Known formulas need at most 60 observations plus a predecessor. Long
        # missing runs have unbounded pct_change fill state: use full prefix in
        # that case, rather than pretending a finite tail is equivalent.
        tail = prefix.groupby(level="instrument", group_keys=False).tail(61)
        basis = prefix if tail[["close", "volume" if "volume" in tail else "vol"]].isna().any().any() else tail
        # A few original formulas have a positional unique-member convention.
        # Even identical finite tails may come from different first-observed
        # orders after a suspension or moving warm-up origin. Preserve that
        # native ordering too; don't reuse a differently attributed result.
        population_order = prefix.index.get_level_values("instrument").unique().tolist()
        return "alpha:" + str(day) + ":" + json.dumps([columns, population_order]) + ":" + frame_identity(basis)

    def close(self) -> None:
        with self._lock:
            self._entries.clear()
            self._rolling_entries.clear()
            self._alpha_projection = None
            self.rolling_projection_bytes = 0
            self.factor_ranges.clear()
            self.sequence_tails.clear()
            self.causal_block = None
            self.causal_block_attempted = False
            self.retained_bytes = self.rolling_bytes = 0
