"""Read-once base-data cache for official offline factor computation."""
from __future__ import annotations

import ast
import hashlib
import json
import os
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

import numpy as np
import pandas as pd

ALLOWED_BASE_DATA_FILES: tuple[str, ...] = (
    "daily_pv.h5",
    "daily_basic.h5",
    "moneyflow.h5",
    "bak_basic.h5",
    "cyq_perf.h5",
    "sector_data.h5",
    "margin_detail.h5",
    "static_factors.parquet",
)
SUPPLEMENTAL_DATA_FILES = ("index_factor_context.h5",)
_MARGIN_DATA_FILE = "margin_detail.h5"
_STATIC_DATA_FILE = "static_factors.parquet"
_MARGIN_COLUMN_PREFIX = "md_"
STATIC_GROUP_SIZE = 4
DECODE_ROWS = 65536
PROJECTED_POLICY = "shared_hdf_worker_projected_parquet_v2"


def _static_layout(reader):
    """Only the flat, numeric monthly contract can be read without a full pandas conversion."""
    import pyarrow as pa

    schema = reader.schema_arrow
    meta = json.loads(schema.metadata[b"pandas"])
    index = meta["index_columns"]
    names = [item["field_name"] for item in meta["columns"] if item["field_name"] not in index]
    if (index != ["datetime", "instrument"] or not names or len(set(names)) != len(names)
            or any(item["name"] != item["field_name"] for item in meta["columns"])
            or any(not (pa.types.is_integer(schema.field(n).type) or pa.types.is_floating(schema.field(n).type))
                   for n in names)
            or any(item["numpy_type"] != item["numpy_type"].lower() for item in meta["columns"])):
        raise ValueError("unsupported monthly static factor layout")
    return names


def _file_identity(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@contextmanager
def _static_reader(path, expected=None):
    """Bind the snapshot and every Arrow operation to one process-local descriptor."""
    import pyarrow.parquet as pq

    changed = "monthly static factors changed after load"
    # Windows path stat may expose creation time as ctime while fstat uses change time.
    before = _file_identity(path.stat())[:4]
    with path.open("rb") as stream:
        opened = _file_identity(os.fstat(stream.fileno()))
        if opened[:4] != before or (expected is not None and opened != expected[:5]):
            raise RuntimeError(changed)
        with pq.ParquetFile(stream, pre_buffer=False) as reader:
            schema = hashlib.sha256(reader.schema_arrow.serialize()).hexdigest()
            identity = (*opened, reader.metadata.num_rows, schema)
            if expected is not None and identity != expected:
                raise RuntimeError(changed)
            yield reader, identity
        if _file_identity(os.fstat(stream.fileno())) != opened or _file_identity(path.stat())[:4] != before:
            raise RuntimeError(changed)


def _literal_columns(node, tree):
    """Resolve only single-assignment string lists. Never evaluate catalog code."""
    if isinstance(node, ast.Name):
        if any((isinstance(n, ast.arg) and n.arg == node.id)
               or (isinstance(n, ast.ExceptHandler) and n.name == node.id) for n in ast.walk(tree)):
            return None
        bindings = [n for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id == node.id
                    and isinstance(n.ctx, ast.Store)]
        if len(bindings) != 1:
            return None
        assignment = next((n for n in ast.walk(tree) if isinstance(n, ast.Assign)
                           and n.targets == bindings and n.lineno < node.lineno), None)
        if assignment is None:
            return None
        parents = {c: n for n in ast.walk(tree) for c in ast.iter_child_nodes(n)}
        for ref in ast.walk(tree):
            if not isinstance(ref, ast.Name) or ref.id != node.id or ref is bindings[0]:
                continue
            use = parents[ref]
            if isinstance(use, ast.BinOp) and isinstance(use.op, ast.Add):
                continue  # List concatenation creates a new list.
            if isinstance(use, ast.For) and use.iter is ref:
                continue
            if isinstance(use, ast.Assign) and len(use.targets) == 1 and isinstance(use.targets[0], ast.Name):
                # Some factors alias the list solely to iterate over missing columns.
                alias = use.targets[0]
                if all(isinstance(parents[n], ast.comprehension) and parents[n].iter is n
                       for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id == alias.id and n is not alias):
                    continue
                return None
            if isinstance(use, ast.Subscript):
                if use.slice is ref or (use.value is ref and isinstance(use.ctx, ast.Load)):
                    continue
                return None
            if not isinstance(use, (ast.FormattedValue, ast.comprehension, ast.keyword)):
                return None
        node = assignment.value
    if isinstance(node, ast.List) and all(isinstance(n, ast.Constant) and isinstance(n.value, str)
                                          for n in node.elts):
        return [n.value for n in node.elts]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add) and isinstance(node.right, ast.ListComp):
        prefix = _literal_columns(node.left, tree) if isinstance(node.left, ast.List) else None
        comp = node.right
        if not prefix or len(comp.generators) != 1 or not isinstance(comp.elt, ast.JoinedStr):
            return None
        gen = comp.generators[0]
        if gen.ifs or not isinstance(gen.iter, ast.List) or not isinstance(gen.target, ast.Name):
            return None
        for item in gen.iter.elts:
            if not isinstance(item, ast.Constant) or type(item.value) is not int:
                return None
            label = ""
            for part in comp.elt.values:
                if isinstance(part, ast.Constant):
                    label += part.value
                elif (isinstance(part, ast.FormattedValue) and isinstance(part.value, ast.Name)
                      and part.value.id == gen.target.id and part.conversion == -1 and part.format_spec is None):
                    label += str(item.value)
                else:
                    return None
            prefix.append(label)
        return prefix
    return None


def _reassigns(statement, name):
    return (isinstance(statement, ast.Assign) and len(statement.targets) == 1
            and isinstance(statement.targets[0], ast.Name) and statement.targets[0].id == name)


def _membership_columns(use, parent, tree):
    comparison = parent[use]
    if (not isinstance(comparison, ast.Compare) or len(comparison.ops) != 1
            or not isinstance(comparison.ops[0], (ast.In, ast.NotIn)) or comparison.comparators != [use]):
        return None
    left = comparison.left
    if isinstance(left, ast.Constant) and isinstance(left.value, str):
        return [left.value]
    comp = parent[comparison]
    if (isinstance(comp, ast.comprehension) and isinstance(left, ast.Name)
            and isinstance(comp.target, ast.Name) and left.id == comp.target.id):
        return _literal_columns(comp.iter, tree)
    return None


def _joined_columns(tree, read):
    """Accept only a sorted static frame consumed by a single left index join."""
    parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    frame = read
    static = parent[read]
    if isinstance(static, ast.Attribute) and static.attr == "sort_index":
        call = parent[static]
        if not isinstance(call, ast.Call) or call.args or call.keywords:
            return None
        frame = call
        static = parent[call]
    if isinstance(static, ast.Subscript) and static.value is frame:
        if isinstance(static.slice, ast.Constant) and isinstance(static.slice.value, str):
            return [static.slice.value]
        return _literal_columns(static.slice, tree)
    if not isinstance(static, ast.Assign) or len(static.targets) != 1 or not isinstance(static.targets[0], ast.Name):
        return None
    name = static.targets[0].id
    columns = set()
    joined = None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Name) or node.id != name or node is static.targets[0]:
            continue
        use = parent[node]
        if _reassigns(use, name) and ast.unparse(use.value) == f"{name}[~{name}.index.duplicated(keep='last')]":
            continue
        if isinstance(use, ast.Attribute) and use.attr == "index" and ast.unparse(parent[use]) == f"{name}.index.duplicated":
            continue
        if isinstance(use, ast.Subscript) and use.value is node:
            if ast.unparse(use) == f"{name}[~{name}.index.duplicated(keep='last')]":
                if not _reassigns(parent[use], name):
                    return None
                continue
            labels = _literal_columns(use.slice, tree)
            if isinstance(use.slice, ast.Constant) and isinstance(use.slice.value, str):
                labels = [use.slice.value]
            if labels is None:
                return None
            columns.update(labels)
            continue
        if isinstance(use, ast.Attribute) and use.attr == "columns":
            labels = _membership_columns(use, parent, tree)
            if not labels:
                return None
            columns.update(labels)
            continue
        if (isinstance(use, ast.Call) and isinstance(use.func, ast.Attribute) and use.func.attr == "join"
                and use.args == [node] and ast.unparse(use) in (
                    f"df.join({name}, how='left')", f"df.sort_index().join({name}, how='left')")):
            if joined or not _reassigns(parent[use], "df"):
                return None
            joined = use
            continue
        return None
    if joined:
        # Require the left side to come from the known daily frame. Reject
        # aliases and schema-sensitive operations after the join.
        sources = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                   and n.func.attr == "read_hdf"]
        if len(sources) != 1 or not sources[0].args or ast.unparse(sources[0].args[0]) != "'daily_pv.h5'":
            return None
        enclosing = set()
        ancestor = joined
        while ancestor in parent:
            ancestor = parent[ancestor]
            enclosing.add(ancestor)
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)) and node not in enclosing:
                if any(isinstance(ref, ast.Name) and ref.id == "df" for ref in ast.walk(node)):
                    return None
            if not isinstance(node, ast.Name) or node.id != "df":
                continue
            if (node.lineno, node.col_offset) <= (joined.end_lineno, joined.end_col_offset):
                continue
            use = parent[node]
            if isinstance(node.ctx, ast.Store):
                if not isinstance(use, ast.Assign) or ast.unparse(use.value) != "df.sort_index()":
                    return None
            elif isinstance(use, ast.Subscript) and use.value is node:
                if isinstance(use.slice, ast.Constant) and isinstance(use.slice.value, str):
                    columns.add(use.slice.value)
                else:
                    labels = _literal_columns(use.slice, tree)
                    if labels is None:
                        return None
                    columns.update(labels)
            elif isinstance(use, ast.Attribute) and use.attr == "groupby":
                apply = parent.get(parent.get(parent[use]))
                if not isinstance(apply, ast.Call) or not apply.args or not isinstance(apply.args[0], ast.Name):
                    return None
                if (not isinstance(apply.func, ast.Attribute) or apply.func.attr != "apply"
                        or ast.unparse(apply.func.value) != "df.groupby(level='instrument', group_keys=False)"):
                    return None
                functions = [f for f in ast.walk(tree) if isinstance(f, ast.FunctionDef)
                             and f.name == apply.args[0].id]
                if len(functions) != 1 or len(functions[0].body) != 1 or not functions[0].args.args:
                    return None
                parameter = functions[0].args.args[0].arg
                for arg in ast.walk(functions[0]):
                    if isinstance(arg, ast.Name) and arg.id == parameter:
                        item = parent[arg]
                        if not isinstance(item, ast.Subscript) or not isinstance(item.slice, ast.Constant):
                            return None
                        columns.add(item.slice.value)
            elif isinstance(use, ast.Attribute) and use.attr == "index":
                continue
            elif isinstance(use, ast.Attribute) and use.attr == "columns":
                labels = _membership_columns(use, parent, tree)
                if not labels:
                    return None
                columns.update(labels)
            elif isinstance(use, ast.Attribute) and use.attr == "sort_index" and ast.unparse(parent[use]) == "df.sort_index()":
                if not _reassigns(parent[parent[use]], "df"):
                    return None
            else:
                return None
    return sorted(columns) if columns and all(isinstance(c, str) for c in columns) else None


def static_columns(code):
    """None means unbounded. An empty list means no static reads."""
    try:
        tree = ast.parse(code)
    except (SyntaxError, TypeError, ValueError):
        return None
    if any(isinstance(n, ast.Name) and n.id in {"exec", "eval", "getattr", "globals", "locals"}
           for n in ast.walk(tree)):
        return None
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Attribute) and n.attr == "read_parquet"]
    if not calls:
        return None if "read_parquet" in code or _STATIC_DATA_FILE in code else []
    if len(calls) != 1 or code.count("read_parquet") != 1 or any(
            isinstance(n, (ast.For, ast.While, ast.AsyncFor)) and calls[0] in ast.walk(n) for n in ast.walk(tree)):
        return None
    read = next((n for n in ast.walk(tree) if isinstance(n, ast.Call) and n.func is calls[0]), None)
    if read is None or len(read.args) != 1 or any(k.arg != "columns" for k in read.keywords):
        return None
    if read.keywords:
        labels = _literal_columns(read.keywords[0].value, tree)
        return labels if labels and len(labels) == len(set(labels)) else None
    if not isinstance(read.args[0], ast.Constant) or read.args[0].value != _STATIC_DATA_FILE:
        return None
    return _joined_columns(tree, read)


def _read_shared_hdf(path):
    """Use the same pandas decoder, without retaining all cold HDF pages in WSL.

    PyTables resolves /proc/self/fd symlinks, so use a private tmpfs name only
    until the read-only HDFStore is open. Nothing is staged beside the inputs.
    """
    import mmap
    import tempfile
    from contextlib import ExitStack

    with ExitStack() as stack:
        with open(path, "rb", opener=lambda p, flags: os.open(p, flags | os.O_DIRECT)) as source:
            before = os.fstat(source.fileno())
            length = (before.st_size + mmap.PAGESIZE - 1) // mmap.PAGESIZE * mmap.PAGESIZE
            with tempfile.NamedTemporaryFile(dir="/dev/shm", suffix=".h5") as stage:
                stage.truncate(length)
                with mmap.mmap(stage.fileno(), length) as buffer, memoryview(buffer) as view:
                    offset = 0
                    while offset < before.st_size:
                        with view[offset:offset + 8 * 1024**2] as block:
                            count = os.preadv(source.fileno(), [block], offset)
                        if count <= 0 or (count % mmap.PAGESIZE and offset + count != before.st_size):
                            raise RuntimeError("incomplete monthly HDF read")
                        offset += count
                stage.truncate(before.st_size)
                if _file_identity(path.stat()) != _file_identity(before):
                    raise RuntimeError("monthly HDF changed during read")
                store = stack.enter_context(pd.HDFStore(stage.name, mode="r"))
        return _decode_table(store)


def _decode_table(store):
    """Fill final numeric columns once, retaining only compact index codes between reads."""
    key, = store.keys()
    storer = store.get_storer(key)
    if not storer.is_table or storer.nrows <= DECODE_ROWS:
        return pd.read_hdf(store)
    total = int(storer.nrows)
    offset = 0
    for start in range(0, total, DECODE_ROWS):
        part = store.select(key, start=start, stop=min(total, start + DECODE_ROWS))
        index = part.index
        if not offset:
            if (not isinstance(index, pd.MultiIndex) or not part.columns.is_unique
                    or any(getattr(dtype, "kind", "") not in "biufc"
                           or isinstance(dtype, pd.api.extensions.ExtensionDtype) for dtype in part.dtypes)):
                del part, index
                return pd.read_hdf(store)
            columns = part.columns
            dtypes = part.dtypes
            buffers = {k: np.empty(total, dtype=dtypes[k]) for k in columns}
            levels = [level[:0] for level in index.levels]
            codes = [np.empty(total, dtype=np.int32) for _ in levels]
            names = index.names
        if not part.dtypes.equals(dtypes) or index.names != names:
            raise ValueError("monthly HDF schema changed between blocks")
        end = offset + len(part)
        for name in columns:
            buffers[name][offset:end] = part[name].to_numpy(copy=False)
        for i, level in enumerate(index.levels):
            levels[i] = levels[i].union(level, sort=False)
            mapping = levels[i].get_indexer(level)
            mapping = np.append(mapping, -1)
            codes[i][offset:end] = mapping[index.codes[i]]
        offset = end
        del part, index
    if offset != total:
        raise ValueError("incomplete monthly HDF table")
    # pandas factorizes the complete table with sorted levels. Keep the same
    # level order as well as the same row order for groupby and unstack.
    for i, level in enumerate(levels):
        if not level.is_monotonic_increasing:
            levels[i] = level.sort_values()
            mapping = np.append(levels[i].get_indexer(level), -1)
            for start in range(0, total, DECODE_ROWS):
                block = codes[i][start:start + DECODE_ROWS]
                block[:] = mapping[block]
    index = pd.MultiIndex(levels=levels, codes=codes, names=names)
    return pd.DataFrame(buffers, columns=columns, index=index, copy=False)


def _release_decode_buffers():
    """Return unused glibc arenas before sampling the Windows physical gate."""
    import ctypes
    import gc

    gc.collect()
    trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
    if trim is not None:
        trim(0)


def projected_load_plan(factor_data_dir, *, supplemental_data_dir=None, column_sets=None):
    """Project the largest single read. Missing roster or ambiguous access costs full width."""
    import pyarrow as pa

    root = Path(factor_data_dir).expanduser().resolve(strict=True)
    hdf_bytes = hdf_files = largest_file = full_bytes = 0
    files = [(root, name) for name in ALLOWED_BASE_DATA_FILES]
    if supplemental_data_dir:
        extra = Path(supplemental_data_dir).expanduser().resolve(strict=True)
        files.extend((extra, name) for name in SUPPLEMENTAL_DATA_FILES)
    for parent, name in files:
        path = (parent / name).resolve()
        if not path.is_file():
            if name in SUPPLEMENTAL_DATA_FILES or name == "daily_pv.h5":
                raise FileNotFoundError(name)
            continue
        if parent not in path.parents:
            raise ValueError("base data path escapes factor_data_dir")
        if name == _STATIC_DATA_FILE:
            with _static_reader(path) as (reader, static_identity):
                names = _static_layout(reader)
                if any(n.startswith(_MARGIN_COLUMN_PREFIX) for n in names) and not (root / _MARGIN_DATA_FILE).is_file():
                    raise FileNotFoundError(_MARGIN_DATA_FILE)
                schema = reader.schema_arrow
                # Nullable integers can widen to float64 when pandas reads a whole column.
                widths = [8 if pa.types.is_integer(schema.field(n).type)
                          else schema.field(n).type.bit_width // 8 for n in names]
                rows = reader.metadata.num_rows
                # Ambiguous reads may immediately copy or sort the whole result.
                full_bytes = rows * (2 * sum(widths) + 3 * STATIC_GROUP_SIZE * max(widths))
                full_width = not column_sets or any(cols is None for cols in column_sets)
                static_files = static_identity[2]
                selected = set(names)
                static_bytes = full_bytes
                if not full_width:
                    sizes = dict(zip(names, widths))
                    reads = [set(cols).intersection(names) for cols in column_sets]
                    selected = set.union(*reads)
                    # Include group temporaries and a sorted copy of the widest read.
                    static_bytes = max(rows * (2 * sum(sizes[c] for c in cols)
                                               + 3 * min(len(cols), STATIC_GROUP_SIZE) * max(widths))
                                       for cols in reads)
                    if len(selected) < len(names):
                        indices = [schema.get_field_index(n) for n in selected]
                        static_files = min(static_files, 2**20 + sum(
                            reader.metadata.row_group(group).column(i).total_compressed_size + 8192
                            for group in range(reader.metadata.num_row_groups) for i in indices)) if indices else 0
        else:
            with pd.HDFStore(path, mode="r") as store:
                key, = store.keys()
                table = store.get_storer(key).table
                # Includes raw datetime/instrument and row-id fields, larger than MultiIndex codes.
                hdf_bytes += int(table.nrows) * int(table.rowsize)
                size = path.stat().st_size
                largest_file = max(largest_file, size)
                hdf_files += size
    if not hdf_bytes or not full_bytes:
        raise ValueError("monthly factor base unavailable")
    # Raw HDF row widths overstate the resident MultiIndex. Decode is complete
    # before Qlib or a child starts. Re-sample actual cgroup charges after loading.
    gib = 1024 ** 3
    shared = hdf_bytes + 2 * gib
    return dict(policy=PROJECTED_POLICY, hdf_file_bytes=hdf_files, hdf_table_bytes=hdf_bytes,
                static_file_bytes=static_files, static_worker_bytes=static_bytes, static_identity=static_identity,
                full_width=full_width, static_columns=len(selected), full_worker_bytes=full_bytes,
                shared_base_bytes=shared, projected_current_bytes=shared + largest_file + 4 * gib)


@dataclass
class _StaticProjection:
    path: Path
    names: list[str]
    index: pd.MultiIndex
    mask: Any
    margin: pd.DataFrame | None
    identity: tuple[int, int, int, int, int, int, str]

    def read(self, columns):
        """Decode only requested columns in the fork. No Arrow pool or open file crosses fork."""
        if isinstance(columns, str) and columns in self.names and not set(columns).issubset(self.names):
            # The eager get() falls back to df[columns] for a scalar label.
            return self.read([columns])[columns]
        requested = self.names if columns is None else list(columns)
        unknown = set(requested).difference(self.names)
        if unknown:
            raise KeyError(sorted(unknown))
        series = {}
        physical = []
        for name in dict.fromkeys(requested):
            if name.startswith(_MARGIN_COLUMN_PREFIX):
                series[name] = self.margin[name].to_numpy(copy=False)
            else:
                physical.append(name)
        with _static_reader(self.path, self.identity) as (reader, _):
            for i in range(0, len(physical), STATIC_GROUP_SIZE):
                group = physical[i:i + STATIC_GROUP_SIZE]
                if len(self.mask) <= DECODE_ROWS:
                    frame = reader.read(columns=group, use_threads=False).to_pandas(
                        use_threads=False, ignore_metadata=True)
                    for name in group:
                        series[name] = frame[name].to_numpy(copy=False)[self.mask]
                    del frame
                    continue
                # Only decode is segmented. Factors see one ordered window, even for
                # non-causal access patterns or an unbounded rolling lookback.
                start = written = 0
                for batch in reader.iter_batches(batch_size=DECODE_ROWS, columns=group, use_threads=False):
                    stop = start + batch.num_rows
                    keep = self.mask[start:stop]
                    end = written + int(keep.sum())
                    for name in group:
                        values = batch.column(name).to_pandas().to_numpy(copy=False)
                        if name not in series:
                            series[name] = np.empty(len(self.index), dtype=values.dtype)
                        elif series[name].dtype != values.dtype:
                            # A single null widens the entire integer column in pandas.
                            if values.dtype.kind == "f":
                                series[name] = series[name].astype(values.dtype)
                        series[name][written:end] = values[keep]
                        del values
                    start, written = stop, end
                    del batch
                if start != len(self.mask) or written != len(self.index):
                    raise ValueError("incomplete monthly static read")
        output = pd.DataFrame({k: series[k] for k in requested}, index=self.index, copy=False)
        output.columns = pd.Index(output.columns, dtype=object)
        if len(requested) != len(output.columns):
            output = output.loc[:, requested]
        return output


@dataclass
class BaseDataEntry:
    name: str
    path: Path
    dataframe: pd.DataFrame
    elapsed_sec: float
    size_mb: float
    rows: int
    columns: int


@dataclass
class BacktestBaseDataMemoryCache:
    """Immutable-ish in-process cache for h5/parquet factor base data."""

    factor_data_dir: Path
    start_date: str
    end_date: str
    entries: dict[str, BaseDataEntry] = field(default_factory=dict)
    read_counts: dict[str, int] = field(default_factory=dict)
    _static: _StaticProjection | None = None

    @classmethod
    def load_once(
        cls,
        factor_data_dir: str | os.PathLike[str],
        start_date: str,
        end_date: str,
        allowed_files: Iterable[str] = ALLOWED_BASE_DATA_FILES,
        *,
        hdf_reader: Callable[..., pd.DataFrame] | None = None,
        parquet_reader: Callable[..., pd.DataFrame] | None = None,
        supplemental_data_dir: str | os.PathLike[str] | None = None,
        project_static: bool = False,
        direct_hdf: bool = False,
        static_identity: tuple | None = None,
    ) -> "BacktestBaseDataMemoryCache":
        root = Path(factor_data_dir).expanduser().resolve()
        if not root.is_dir():
            raise FileNotFoundError(f"factor_data_dir not found: {root}")
        cache = cls(root, start_date, end_date)
        if direct_hdf and hdf_reader is None:
            hdf_reader = _read_shared_hdf
        hdf_reader = hdf_reader or pd.read_hdf
        parquet_reader = parquet_reader or pd.read_parquet
        inputs = [(root, name) for name in allowed_files]
        if supplemental_data_dir is not None:
            extra_root = Path(supplemental_data_dir).expanduser().resolve(strict=True)
            inputs.extend((extra_root, name) for name in SUPPLEMENTAL_DATA_FILES)
        priority = {"daily_pv.h5": 0, _MARGIN_DATA_FILE: 1, _STATIC_DATA_FILE: 2}
        inputs.sort(key=lambda item: priority.get(item[1], 3))
        trading_calendar: pd.DatetimeIndex | None = None
        for input_root, name in inputs:
            path = (input_root / name).resolve()
            if not path.is_file():
                if name in SUPPLEMENTAL_DATA_FILES:
                    raise FileNotFoundError(f"explicit supplemental input missing: {path}")
                continue
            if input_root not in path.parents:
                raise RuntimeError(f"base data path escapes factor_data_dir: {path}")
            t0 = time.time()
            if project_static and name == _STATIC_DATA_FILE:
                cache._prepare_static(path, t0, static_identity)
                continue
            if name.endswith(".h5"):
                if direct_hdf:
                    _release_decode_buffers()
                df = hdf_reader(path)
            elif name.endswith(".parquet"):
                df = parquet_reader(path)
            else:
                raise RuntimeError(f"unsupported base data file: {name}")
            original_rows = int(len(df))
            original_columns = int(len(df.columns)) if hasattr(df, "columns") else 0
            if name == "daily_pv.h5":
                trading_calendar = _trading_calendar(df)
            elif name == _MARGIN_DATA_FILE:
                if trading_calendar is None:
                    raise RuntimeError(
                        "official margin_detail availability projection requires daily_pv.h5 trading calendar"
                    )
                df = _project_margin_to_next_trading_day(df, trading_calendar)
                # The index now denotes availability, not the source session.
                # Factors with their own T-1 delay must not shift it again.
                df.attrs["aistock_margin_availability"] = "next_trade_decision_date_v1"
            sliced_df = cache._slice_by_date(df)
            if name == _STATIC_DATA_FILE:
                margin_columns = [
                    column
                    for column in sliced_df.columns
                    if str(column).startswith(_MARGIN_COLUMN_PREFIX)
                ]
                if margin_columns:
                    margin_entry = cache.entries.get(_MARGIN_DATA_FILE)
                    if margin_entry is None:
                        raise RuntimeError(
                            "static md_* columns require margin_detail.h5 availability projection"
                        )
                    sliced_df = _replace_static_margin_columns(
                        sliced_df, margin_entry.dataframe, margin_columns
                    )
            del df
            cache.read_counts[name] = cache.read_counts.get(name, 0) + 1
            cache.entries[name] = BaseDataEntry(
                name=name,
                path=path,
                dataframe=sliced_df,
                elapsed_sec=round(time.time() - t0, 3),
                size_mb=round(path.stat().st_size / 1024 / 1024, 3),
                rows=original_rows,
                columns=original_columns,
            )
        if direct_hdf:
            _release_decode_buffers()
        if project_static and cache._static is None:
            raise RuntimeError("monthly static factors changed after load")
        if not cache.entries:
            raise RuntimeError(f"no allowed base data files found under {root}")
        return cache

    def _prepare_static(self, path, started, expected):
        with _static_reader(path, expected) as (reader, identity):
            names = _static_layout(reader)
            index = reader.read(columns=[], use_threads=False, use_pandas_metadata=True).to_pandas(
                use_threads=False).index
        dates = pd.to_datetime(index.get_level_values("datetime"), errors="coerce")
        mask = (dates >= pd.Timestamp(self.start_date)) & (dates <= pd.Timestamp(self.end_date))
        sliced = index[mask]
        margin_columns = [name for name in names if name.startswith(_MARGIN_COLUMN_PREFIX)]
        margin = None
        if margin_columns:
            if _MARGIN_DATA_FILE not in self.entries:
                raise RuntimeError("static md_* columns require margin_detail.h5 availability projection")
            margin = self.entries[_MARGIN_DATA_FILE].dataframe.reindex(index=sliced, columns=margin_columns)
        self._static = _StaticProjection(path, names, sliced, mask, margin, identity)
        self.read_counts[_STATIC_DATA_FILE] = 1
        self.entries[_STATIC_DATA_FILE] = BaseDataEntry(
            _STATIC_DATA_FILE, path, pd.DataFrame(index=sliced), round(time.time() - started, 3),
            round(identity[2] / 1024**2, 3), len(index), len(names))

    def projected_columns(self, code):
        if self._static is None:
            return None
        columns = static_columns(code)
        if not columns:
            return None
        return [name for name in self._static.names if name in columns]

    def get(self, name_or_path: str | os.PathLike[str], *, columns: Any = None) -> pd.DataFrame:
        name = Path(str(name_or_path)).name
        if name not in ALLOWED_BASE_DATA_FILES + SUPPLEMENTAL_DATA_FILES:
            raise FileNotFoundError(f"official offline factor code cannot read unknown base data file: {name}")
        entry = self.entries.get(name)
        if entry is None:
            raise FileNotFoundError(f"base data file was not loaded: {name}")
        if name == _STATIC_DATA_FILE and self._static is not None:
            return self._static.read(columns)
        df = entry.dataframe
        if columns is not None and hasattr(df, "loc"):
            try:
                return df.loc[:, list(columns)].copy(deep=False)
            except Exception:
                return df[columns].copy(deep=False)
        return df.copy(deep=False)

    def manifest(self) -> dict[str, Any]:
        return {
            "factor_data_dir": str(self.factor_data_dir),
            "data_start": self.start_date,
            "data_end": self.end_date,
            "base_data_cache_policy": PROJECTED_POLICY if self._static else "load_once_readonly",
            "files": {
                name: {
                    "path": str(entry.path),
                    "size_mb": entry.size_mb,
                    "rows": entry.rows,
                    "columns": entry.columns,
                    "elapsed_sec": entry.elapsed_sec,
                    "read_count": self.read_counts.get(name, 0),
                }
                for name, entry in self.entries.items()
            },
        }

    def _slice_by_date(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df.copy(deep=False)
        try:
            if isinstance(df.index, pd.MultiIndex):
                level = "datetime" if "datetime" in df.index.names else 0
                dates = pd.to_datetime(df.index.get_level_values(level), errors="coerce")
                mask = (dates >= pd.Timestamp(self.start_date)) & (dates <= pd.Timestamp(self.end_date))
                return _copy_slice_releasing_parent(df, mask)
            for col in ("datetime", "trade_date", "date"):
                if col in df.columns:
                    dates = pd.to_datetime(df[col], errors="coerce")
                    mask = (dates >= pd.Timestamp(self.start_date)) & (dates <= pd.Timestamp(self.end_date))
                    return _copy_slice_releasing_parent(df, mask)
        except Exception:
            return df.copy(deep=False)
        return df.copy(deep=False)


def _copy_slice_releasing_parent(df: pd.DataFrame, mask: Any) -> pd.DataFrame:
    if mask.all():
        return df.copy(deep=False)
    # Integer take owns the selected blocks, including contiguous subsets.
    return df.take(np.flatnonzero(mask))


def _trading_calendar(df: pd.DataFrame) -> pd.DatetimeIndex:
    if not isinstance(df.index, pd.MultiIndex) or "datetime" not in df.index.names:
        raise RuntimeError("daily_pv.h5 must use a MultiIndex with datetime for availability projection")
    raw_dates = df.index.get_level_values("datetime")
    dates = (
        raw_dates
        if isinstance(raw_dates, pd.DatetimeIndex)
        else pd.DatetimeIndex(pd.to_datetime(raw_dates, errors="coerce"))
    )
    if dates.isna().any():
        raise RuntimeError("daily_pv.h5 contains invalid trading dates")
    calendar = pd.DatetimeIndex(dates.unique()).sort_values()
    if calendar.empty or calendar.has_duplicates or not calendar.is_monotonic_increasing:
        raise RuntimeError("daily_pv.h5 trading calendar must be ordered and unique")
    return calendar


def _project_margin_to_next_trading_day(
    df: pd.DataFrame, trading_calendar: pd.DatetimeIndex
) -> pd.DataFrame:
    if df.empty:
        return df.copy(deep=False)
    if not isinstance(df.index, pd.MultiIndex) or {
        "datetime",
        "instrument",
    } - set(df.index.names):
        raise RuntimeError("margin_detail.h5 must use a MultiIndex with datetime and instrument")
    if df.index.has_duplicates:
        raise RuntimeError("margin_detail.h5 contains duplicate source keys")

    raw_source_dates = df.index.get_level_values("datetime")
    source_dates = (
        raw_source_dates
        if isinstance(raw_source_dates, pd.DatetimeIndex)
        else pd.DatetimeIndex(pd.to_datetime(raw_source_dates, errors="coerce"))
    )
    if source_dates.isna().any():
        raise RuntimeError("margin_detail.h5 contains invalid source dates")
    source_positions = trading_calendar.get_indexer(source_dates)
    if (source_positions < 0).any():
        raise RuntimeError("margin_detail.h5 contains dates outside the daily trading calendar")

    has_next_trading_day = source_positions + 1 < len(trading_calendar)
    projected = df.loc[has_next_trading_day].copy(deep=False)
    if projected.empty:
        return projected

    index_arrays: list[Any] = []
    for name in df.index.names:
        if name == "datetime":
            index_arrays.append(trading_calendar[source_positions[has_next_trading_day] + 1])
        else:
            index_arrays.append(df.index.get_level_values(name)[has_next_trading_day])
    projected.index = pd.MultiIndex.from_arrays(index_arrays, names=df.index.names)
    if not projected.index.is_monotonic_increasing:
        projected = projected.sort_index()
    if projected.index.has_duplicates:
        raise RuntimeError("margin_detail availability projection produced duplicate keys")
    return projected


def _replace_static_margin_columns(
    static: pd.DataFrame,
    projected_margin: pd.DataFrame,
    margin_columns: list[Any],
) -> pd.DataFrame:
    output = static.copy(deep=False)
    replacement = projected_margin.reindex(
        index=output.index,
        columns=margin_columns,
    )
    output[margin_columns] = replacement
    return output
