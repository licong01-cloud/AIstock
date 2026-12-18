"""Consumer-owned read-only source partitions and cutoff-specific views.

This module does not change data-service globals. Its adapters invoke the
existing static builder with invocation-local readers, not a second factor
builder. Processed/qfq views are never sliced from a later decision date.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import OrderedDict
from collections.abc import Callable, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import partial, update_wrapper
import hashlib
from itertools import groupby
from pathlib import Path
import json
import os
from threading import RLock
from time import perf_counter
from types import FunctionType
from typing import Any

import pandas as pd
import numpy as np


def frame_identity(frame: pd.DataFrame) -> str:
    digest = hashlib.sha256()
    digest.update(json.dumps([list(frame.index.names), list(map(str, frame.columns)),
                              list(map(str, frame.dtypes))], ensure_ascii=False).encode())
    digest.update(pd.util.hash_pandas_object(frame, index=True).values.tobytes())
    return digest.hexdigest()


def bind_readers(function: Callable, readers: Mapping[str, Any]) -> Callable:
    """Execute the SAME builder code with private dependencies; no monkey patch.

    Intended only for the existing pure static orchestration and raw readers.
    A public signature change is visible rather than silently substituted.
    """
    bound = FunctionType(function.__code__, {**function.__globals__, **readers},
                         function.__name__, function.__defaults__, function.__closure__)
    bound.__kwdefaults__ = function.__kwdefaults__
    return update_wrapper(bound, function)


class _NoSharedCache:
    def get(self, *args: Any, **kwargs: Any) -> None:
        return None

    def set(self, *args: Any, **kwargs: Any) -> None:
        return None


@dataclass
class _Partition:
    frame: pd.DataFrame
    size: int
    bounds: dict[str, tuple[date, date]]


@dataclass
class ModelInputView:
    members: list[str]
    history: pd.DataFrame
    fundamental: pd.DataFrame
    identities: dict[str, str] = field(default_factory=dict)

    def identity(self, name: str, calculate: Callable[[], str]) -> str:
        if name not in self.identities:
            self.identities[name] = calculate()
        return self.identities[name]


_DATABASE_INPUT_ALIASES = {
    "load_daily_basic": "daily_basic",
    "load_moneyflow": "moneyflow_ts",
    "load_bak_basic": "bak_basic",
    "load_cyq_perf": "cyq_perf",
    "load_sector_data": "sector_data",
    "load_margin_detail": "margin_detail",
    "bak_basic_pointwise": "bak_basic",
    "sector_data_pointwise": "sector_data",
}
_DATABASE_PREFETCH_DATASETS = (
    "kline_daily_raw", "adj_factor", "daily_basic", "moneyflow_ts", "cyq_perf", "margin_detail",
    "bak_basic", "sector_data",
)
_DATABASE_PREFETCH_DAYS = 5


class FrozenRangePartitions:
    """Share pointwise source partitions of the same immutable QE release."""

    def __init__(self, dataset, routes, store, *, publish_misses: bool = True) -> None:
        from backend.data_service.frozen_dataset import file_sha256
        from pathlib import Path

        first = min(date.fromisoformat(row["history_start"]) for row in routes)
        last = max(date.fromisoformat(row["data_cutoff"]) for row in routes)
        calendar = dataset.calendar
        self.days = calendar
        self.first, self.last = bisect_left(calendar, first), bisect_right(calendar, last)
        self.dataset, self.store = dataset, store
        self.publish_misses = publish_misses
        coverage = dataset.factor_meta
        self.coverage_start = bisect_left(calendar, date.fromisoformat(coverage["start"]))
        self.coverage_end = bisect_right(calendar, date.fromisoformat(coverage["end"]))
        source = Path(__file__).resolve()
        storage = source.parents[2] / "data_service" / "frozen_dataset.py"
        # Release-aligned blocks have the same v3 key as existing complete
        # blocks. The task controls visibility but does not define raw identity.
        self.namespace = ["qe_release_pointwise_source_v3", dataset.identity, pd.__version__, np.__version__,
                          file_sha256(storage)]
        self.scans = self.hits = self.commits = 0
        self.prefix_hits = self.prefix_commits = 0
        self.prefix_publication_seconds = 0.0
        self.prefix_keys: set[str] = set()
        self._prefix_windows: dict[str, pd.DataFrame] = {}

    def read_prefix_window(self, component, columns, members, start, end, load, *, cold_load):
        # Admit an exact raw window independently of any DB snapshot, active
        # account, model or post-release date. Keep the H5 authority pinned.
        self.dataset.file(component)
        identity = ["qe_mixed_prefix_window_v1", self.namespace, component, columns, sorted(members), str(start), str(end)]
        key = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
        self.prefix_keys.add(key)
        frame = self.store.read(key)
        if frame is not None:
            self.prefix_hits += 1
            self.dataset.assert_unchanged()
            return frame
        frame = self.read(component, columns, start, end, load, cold_load=cold_load)
        frame = InferenceInputSession._slice(frame, members, start, end, borrow=True)
        self._prefix_windows[key] = frame
        return frame

    def finish_prefix_windows(self, *, publish: bool) -> None:
        windows, self._prefix_windows = self._prefix_windows, {}
        if publish and windows:
            self.dataset.assert_unchanged()
            started = perf_counter()
            self.prefix_commits += self.store.publish_many(windows.items(), allow_empty=True)
            self.prefix_publication_seconds += perf_counter() - started

    def _key(self, component, columns, first, last):
        return hashlib.sha256(json.dumps([self.namespace, component, columns, str(self.days[first]),
                                         str(self.days[last - 1])], separators=(",", ":")).encode()).hexdigest()

    @staticmethod
    def _dates(frame, first, last):
        if frame.index.is_monotonic_increasing:
            left, right = frame.index.slice_locs((pd.Timestamp(first),), (pd.Timestamp(last),))
            return frame.iloc[left:right]
        dates = frame.index.get_level_values("datetime")
        return frame.loc[(dates >= pd.Timestamp(first)) & (dates <= pd.Timestamp(last))]

    def _read_cached(self, component, columns, left, right, need_left, need_right):
        key = self._key(component, columns, left, right)
        frame = self.store.read(key)
        if frame is not None or (left == need_left and right == need_right):
            return frame
        # Older v3 entries at either edge used the creating task's boundary.
        # A committed interval that covers this request has the same raw bytes
        # after projection. Interior uncached blocks need no alternate lookup.
        for previous_left in range(need_left, left - 1, -1):
            for previous_right in range(need_right, right + 1):
                if previous_left == left and previous_right == right:
                    continue
                frame = self.store.read(self._key(component, columns, previous_left, previous_right))
                if frame is not None:
                    return frame
        return None

    def read(self, component: str, columns: list[str] | None, start: date, end: date, load, *, cold_load=None):
        first, last = bisect_left(self.days, start), bisect_right(self.days, end)
        if first < self.first or last > self.last:
            raise ValueError("frozen source partition request exceeds the planned input interval")
        if first == last:
            return load(start, end)
        if first < self.coverage_start or last > self.coverage_end:
            return load(start, end)  # Keep the frozen reader's coverage failure and typed layout.
        self.dataset.file(component)
        blocks = []
        pieces = []
        width = 20
        for index in range(first - first % width, last, width):
            left = max(index, self.coverage_start)
            right = min(index + width, self.coverage_end)
            frame = self._read_cached(component, columns, left, right, max(first, left), min(last, right))
            blocks.append((left, right, frame))
        if cold_load is not None and all(frame is None for _, _, frame in blocks):
            self.scans += 1
            result = cold_load(start, end)
            self.dataset.assert_unchanged()
            return result
        for missing, group in groupby(blocks, key=lambda block: block[2] is None):
            group = list(group)
            source = None
            if missing:
                left, right = group[0][0], group[-1][1]
                if not self.publish_misses:
                    left, right = max(first, left), min(last, right)
                source = load(self.days[left], self.days[right - 1])
                self.scans += 1
            writes = []
            for left, right, frame in group:
                if source is not None:
                    frame = self._dates(source, self.days[left], self.days[right - 1])
                    if self.publish_misses:
                        key = self._key(component, columns, left, right)
                        writes.append((key, frame))
                else:
                    self.hits += 1
                pieces.append(self._dates(frame, self.days[max(first, left)], self.days[min(last, right) - 1]))
            if writes:
                self.commits += self.store.publish_many(writes, allow_empty=True)
        self.dataset.assert_unchanged()
        return pd.concat(pieces) if len(pieces) > 1 else pieces[0].copy(deep=True)


class InferenceInputSession:
    """Bounded source cache, never shared between consumers or runs.

    The caller supplies a source/revision identity, not an approval token. A
    changed identity naturally reloads sources. Revisions without a trustworthy
    frozen identity use a fresh session/full read, not stale persistent cache.
    """

    def __init__(self, *, consumer_scope: str, run_id: str, source_identity: str,
                 max_bytes: int = 2 * 1024**3, max_entries: int = 16) -> None:
        if consumer_scope not in {"ADVISORY", "LOCALSIM"} or not run_id or not source_identity:
            raise ValueError("input session requires explicit consumer/run/source identity")
        if max_bytes < 0 or max_entries < 1:
            raise ValueError("invalid input retention budget")
        self.consumer_scope, self.run_id = consumer_scope, run_id
        self.source_identity = source_identity
        self.max_bytes, self.max_entries = max_bytes, max_entries
        self._entries: OrderedDict[tuple, _Partition] = OrderedDict()
        self._model_views: dict[tuple, ModelInputView] = {}
        self._model_view_cutoff: date | None = None
        self._model_view_bytes = self.model_view_hits = self.model_view_reads = 0
        self.model_interval_bytes = self.model_interval_hits = 0
        self._frozen_model_interval: tuple[date, date, pd.DataFrame, pd.DataFrame] | None = None
        self._model_domain: tuple[date, date, pd.MultiIndex] | None = None
        self._model_domain_budget = self.model_domain_rows_read = 0
        self._quarterly_history = None
        self._quarterly_history_bytes = 0
        self._lock = RLock()
        self.retained_bytes = self.reads = self.hits = self.append_reads = self.rows_read = 0
        self.frozen_static_window_views = 0
        self.frozen_factor_fill_scans = 0
        self.database_frame_stage_seconds = {"prices": 0.0, "static_inputs": 0.0, "static_assembly": 0.0}
        self.database_static_stage_seconds = dict.fromkeys(("derived", "left_alignment", "asof_fill", "asof_writeback"), 0.0)
        self.database_reference_projections = 0
        self.database_reference_projection_seconds = 0.0
        self.price_reader: Callable | None = None
        self.model_price_reader: Callable | None = None
        self.model_alpha_reader: Callable | None = None
        self.model_history_filter: Callable | None = None
        self.static_builder: Callable | None = None
        self.model_static_builder: Callable | None = None
        self.database_model_frames: Callable | None = None
        self.model_universe_reader: Callable | None = None
        self.prime_model_range: Callable | None = None
        self.factor_block_input: Callable | None = None
        self.install_frozen_partitions: Callable | None = None
        self.frozen_partitions: FrozenRangePartitions | None = None
        self.file_dataset = None
        self.frozen_prediction_prefix = None
        self.universe_reader: Callable | None = None
        self.capture_factory = None
        self.input_capture = None
        self._revision_refs = {}
        self.database_calendar = None
        self.database_prefetch_pins: Callable | None = None
        self._database_prefetch_blocks: dict[date, tuple[date, ...]] = {}
        self._active_prefetch_days: tuple[date, ...] = ()
        self._active_prefetch_revisions: dict[tuple[str, str], int] = {}
        self.database_prefetch_reads = self.database_prefetch_rows = 0

    def plan_database_reads(self, cutoffs: tuple[date, ...]) -> None:
        """Own at most five calendar sessions per physical suffix read."""
        if self.database_prefetch_pins is None or not self.database_calendar or not self.max_bytes:
            return
        cutoffs = tuple(dict.fromkeys(cutoffs))
        if any(a >= b for a, b in zip(cutoffs, cutoffs[1:])):
            raise ValueError("database prefetch cutoffs must be increasing")
        offset = 0
        while offset < len(cutoffs):
            day = cutoffs[offset]
            first = bisect_left(self.database_calendar, day)
            if first == len(self.database_calendar) or self.database_calendar[first] != day:
                raise ValueError("database prefetch cutoff is not in the planned trading calendar")
            calendar_block = self.database_calendar[first:first + _DATABASE_PREFETCH_DAYS]
            following = bisect_right(cutoffs, calendar_block[-1], lo=offset)
            last = cutoffs[following - 1]
            if last > day:
                self._database_prefetch_blocks[day] = calendar_block[:bisect_right(calendar_block, last)]
            offset = following

    def _prefetch_end(self, dataset: str, end: date) -> date:
        through = end
        for day in self._active_prefetch_days:
            if self._active_prefetch_revisions.get((dataset, str(day))) is None:
                break
            through = day
        return through

    @contextmanager
    def capture(self, start: date, end: date):
        """Retain unchanged raw prefixes; truncate only a revised suffix.

        File sessions already have immutable identity. DB sessions bind all
        legacy nested readers to one transaction and end it before inference.
        """
        factory = self.capture_factory or (lambda *_: nullcontext(None))
        if self.frozen_prediction_prefix is not None:
            start = max(start, self.frozen_prediction_prefix.suffix_start)
        with factory(start, end) as receipt:
            if receipt is not None:
                self._reconcile_revisions(receipt.get("partition_refs"), start, end)
            try:
                days = self._database_prefetch_blocks.get(end)
                revision_rows = receipt.get("partition_refs") if receipt is not None else None
                if days and revision_rows and self.database_prefetch_pins is not None:
                    ahead = self.database_prefetch_pins(days[1], days[-1]) or []
                    self._active_prefetch_revisions = {
                        (row["dataset"], row["trade_date"]): row["data_revision"]
                        for row in (*revision_rows, *ahead) if row.get("data_revision") is not None
                    }
                    self._active_prefetch_days = days
                yield receipt
            except BaseException:
                # A partially captured partition is never reused as a full view.
                self.invalidate(source_identity=self.source_identity)
                raise
            finally:
                self._active_prefetch_days = ()
                self._active_prefetch_revisions.clear()
            self.input_capture = receipt
        if self.frozen_partitions is not None:
            self.frozen_partitions.finish_prefix_windows(publish=True)

    def _reconcile_revisions(self, pins, start, end):
        if pins is None:
            # Untracked legacy DB has no safe revision-aware shared cache.
            self.invalidate(source_identity=self.source_identity)
            return
        current = {(p["dataset"], p["trade_date"]): p["data_revision"] for p in pins}
        with self._lock:
            for key, entry in list(self._entries.items()):
                dataset = _DATABASE_INPUT_ALIASES.get(key[1], key[1].removeprefix("market."))
                if dataset.startswith("files."):
                    continue
                if self.database_calendar is not None and (key[1] == "load_sector_data" or not any(
                        name == dataset for name, _ in current)):
                    # Sector loading also depends on the live industry
                    # membership and code map. Other unversioned readers are
                    # reusable only inside the current database snapshot.
                    self.retained_bytes -= self._entries.pop(key).size
                    continue
                bounds_by_window = set(entry.bounds.values())
                revised_days = [date.fromisoformat(day) for (name, day), rev in current.items()
                                if name == dataset and self._revision_refs.get((name, day)) != rev]
                changed = [day for day in revised_days if any(left <= day <= right for left, right in bounds_by_window)]
                if self.database_calendar is not None:
                    changed.extend(day for day in self.database_calendar
                                   if start <= day <= end and (dataset, str(day)) not in current
                                   and any(left <= day <= right for left, right in bounds_by_window))
                if not changed:
                    continue
                first = min(changed)
                frame = entry.frame.loc[entry.frame.index.get_level_values("datetime") < pd.Timestamp(first)].copy()
                bounds = {member: (start, min(end, first-timedelta(days=1)))
                          for member, (start, end) in entry.bounds.items() if start < first}
                self.retained_bytes -= entry.size
                if bounds:
                    size = int(frame.memory_usage(index=True, deep=True).sum())
                    self._entries[key] = _Partition(frame, size, bounds)
                    self.retained_bytes += size
                else:
                    del self._entries[key]
            self._revision_refs.update(current)

    def _check_window(self, dataset: str, start: date, end: date) -> None:
        route = getattr(self, "source_plan_route", None)
        if route is not None and (end > date.fromisoformat(route["data_cutoff"])
                                  or start < date.fromisoformat(route["history_start"])):
            from .input_source_plan import SourcePlanError
            raise SourcePlanError("SOURCE_MODEL_READ_OUTSIDE_C_WINDOW", component=dataset,
                                  start=str(start), end=str(end))

    def model_view(self, *, members: list[str], start: date, end: date, observation_domain: bool) -> ModelInputView:
        """Reuse the native prepared view under the exact cutoff, population and frozen source."""
        self._check_window("model_view", start, end)
        dataset = self.file_dataset
        if dataset is not None:
            dataset.assert_unchanged()
        domain_reader = self.model_universe_reader if observation_domain else None
        key = (self.source_identity, start, domain_reader is not None, tuple(members))
        with self._lock:
            if end != self._model_view_cutoff:
                self._clear_model_views()
                self._model_view_cutoff = end
            existing = self._model_views.get(key)
            if existing is not None:
                self.model_view_hits += 1
                return existing
            domain = domain_reader(start, end) if domain_reader is not None else members
            price_reader = self.model_price_reader or self.price_reader
            history = price_reader(domain, start, end)
            fundamental = (self.model_static_builder(domain, start, end) if self.model_static_builder else
                           self.static_builder(members, start, end, asof_fill_slow_static=True))
            result = ModelInputView(domain, history, fundamental)
            self.model_view_reads += 1
            if dataset is not None and self.max_bytes:
                dataset.assert_unchanged()
                size = sum(int(frame.memory_usage(index=True, deep=True).sum()) for frame in (history, fundamental))
                if (len(self._model_views) < self.max_entries and
                        size + self.retained_bytes + self._model_view_bytes + self._model_domain_budget
                        + self.model_interval_bytes + self._quarterly_history_bytes <= self.max_bytes):
                    self._model_views[key] = result
                    self._model_view_bytes += size
            return result

    def quarterly_frozen_history(self, dataset, members, end: date, *, columns, history_start) -> pd.DataFrame:
        """Only this declared, narrow warmup reads before the model window."""
        dataset.file("bak_basic")
        if not self.max_bytes:
            return dataset.h5("bak_basic", members, history_start, end, columns)
        with self._lock:
            cached = self._quarterly_history
            if cached is None or cached[:3] != (dataset.identity, history_start, end):
                frame = dataset.h5("bak_basic", None, history_start, end, columns)
                size = int(frame.memory_usage(index=True, deep=True).sum())
                budget = (self.max_bytes - self.retained_bytes - self._model_view_bytes
                          - self._model_domain_budget - self.model_interval_bytes)
                if size <= min(self.max_bytes // 8, budget):
                    self._quarterly_history = (dataset.identity, history_start, end, frame)
                    self._quarterly_history_bytes = size
                else:
                    self._quarterly_history = None
                    self._quarterly_history_bytes = 0
            else:
                frame = cached[3]
            dataset.assert_unchanged()
            return self._slice(frame, members, history_start, end, borrow=True)

    def _clear_model_views(self) -> None:
        self._model_views.clear()
        self._model_view_bytes = 0
        self._model_view_cutoff = None

    def frozen_model_domain(self, *, start: date, end: date,
                            load_index: Callable[[date, date], pd.MultiIndex]) -> pd.MultiIndex:
        self._check_window("daily_pv.computation_domain", start, end)

        def read_index(first, last):
            index = load_index(first, last)
            self.model_domain_rows_read += len(index)
            return index

        with self._lock:
            cached = self._model_domain
            if cached is None or start > cached[1] or end < cached[0]:
                first, last, index = start, end, read_index(start, end)
            else:
                first, last, index = cached
                pieces = [index]
                if start < first:
                    pieces.insert(0, read_index(start, first - timedelta(days=1)))
                if end > last:
                    pieces.append(read_index(last + timedelta(days=1), end))
                if len(pieces) > 1:
                    index = pieces[0].append(pieces[1:])
                first, last = min(start, first), max(end, last)
            bounds = index.slice_locs((pd.Timestamp(start),), (pd.Timestamp(end),))
            requested = index[slice(*bounds)]
            if index.memory_usage(deep=True) <= self._model_domain_budget:
                self._model_domain = first, last, index
            else:
                requested = requested.remove_unused_levels()
                self._model_domain = ((start, end, requested) if
                                      requested.memory_usage(deep=True) <= self._model_domain_budget else None)
            return requested

    def read(self, *, dataset: str, members: list[str], start: date, end: date,
             loader: Callable[[list[str], date, date], pd.DataFrame], borrow: bool = False,
             loader_owns_frame: bool = False) -> pd.DataFrame:
        """Return an owned slice unless an internal read-only assembler borrows it."""
        self._check_window(dataset, start, end)
        if self.file_dataset is not None:
            self.file_dataset.assert_unchanged()
        if start > end or len(members) != len(set(members)):
            raise ValueError("invalid source interval or duplicate members")
        if not members:
            return pd.DataFrame(index=pd.MultiIndex.from_arrays([pd.DatetimeIndex([]), []], names=["datetime", "instrument"]))
        key = (self.source_identity, dataset)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and all(member in entry.bounds and start >= entry.bounds[member][0]
                                         and end <= entry.bounds[member][1] for member in members):
                self.hits += 1
                self._entries.move_to_end(key)
                return self._slice(entry.frame, members, start, end, borrow=borrow,
                                   exact_roster=len(entry.bounds) == len(members))
            # One pointwise RAW partition per dataset, with per-member interval
            # coverage. Different pools don't store duplicate full histories;
            # no processed/qfq/cross-sectional view is cached this way.
            bounds = dict(entry.bounds) if entry is not None else {}
            intervals: dict[tuple[date, date], list[str]] = {}
            tail_intervals: set[tuple[date, date]] = set()
            reset_members: set[str] = set()
            reused = False
            for member in members:
                previous = bounds.get(member)
                if previous is None:
                    intervals.setdefault((start, end), []).append(member)
                    bounds[member] = (start, end)
                    continue
                first, last = previous
                if end < first or start > last:
                    # A disjoint/reversed request must not claim the unread
                    # gap as covered, nor read beyond this request's cutoff.
                    intervals.setdefault((start, end), []).append(member)
                    bounds[member] = (start, end)
                    reset_members.add(member)
                    continue
                if start <= last and end >= first:
                    reused = True
                if start < first:
                    intervals.setdefault((start, min(end, first - timedelta(days=1))), []).append(member)
                if end > last:
                    tail = (last + timedelta(days=1), end)
                    intervals.setdefault(tail, []).append(member)
                    tail_intervals.add(tail)
                bounds[member] = (min(start, first), max(end, last))
            if reused:
                self.hits += 1
            pieces = []
            if entry is not None:
                previous_frame = entry.frame
                if reset_members:
                    previous_frame = previous_frame.loc[
                        ~previous_frame.index.get_level_values("instrument").isin(reset_members)
                    ]
                pieces.append(previous_frame)
            db_name = _DATABASE_INPUT_ALIASES.get(dataset, dataset.removeprefix("market."))
            prefetch_end = self._prefetch_end(db_name, end) if (
                db_name in _DATABASE_PREFETCH_DATASETS
                and self._active_prefetch_days and self._active_prefetch_days[0] == end
            ) else end
            for (first, last), codes in intervals.items():
                if first > last:
                    continue
                physical_end = prefetch_end if last == end else last
                raw = loader(codes, first, physical_end)
                if isinstance(raw, pd.DataFrame) and raw.empty and not isinstance(raw.index, pd.MultiIndex):
                    raw = raw.copy()
                    raw.index = pd.MultiIndex.from_arrays([pd.DatetimeIndex([]), []], names=["datetime", "instrument"])
                self._validate(raw, codes, first, physical_end)
                if physical_end > last:
                    for code in codes:
                        bounds[code] = (bounds[code][0], physical_end)
                    self._revision_refs.update({
                        (db_name, str(day)): self._active_prefetch_revisions[(db_name, str(day))]
                        for day in self._active_prefetch_days if last < day <= physical_end
                    })
                    self.database_prefetch_reads += 1
                    self.database_prefetch_rows += int((raw.index.get_level_values("datetime")
                                                        > pd.Timestamp(last)).sum())
                self.reads += 1
                self.rows_read += len(raw)
                pieces.append(raw)
                if (first, last) in tail_intervals:
                    self.append_reads += 1
            if not pieces:
                return pd.DataFrame(index=pd.MultiIndex.from_arrays([pd.DatetimeIndex([]), []], names=["datetime", "instrument"]))
            if len(pieces) == 1:
                raw = pieces[0]
                if not raw.index.is_monotonic_increasing:
                    fresh = raw.sort_index()
                else:
                    fresh = raw if loader_owns_frame else raw.copy(deep=True)
            else:
                fresh = pd.concat(pieces)
                if not fresh.index.is_monotonic_increasing:
                    fresh = fresh.sort_index()
            if not fresh.index.is_unique:
                raise ValueError("source partitions returned duplicate keys")
            size = int(fresh.memory_usage(index=True, deep=True).sum())
            old = self._entries.pop(key, None)
            if old is not None:
                self.retained_bytes -= old.size
            partition_budget = (self.max_bytes - self._model_view_bytes - self._model_domain_budget
                                - self.model_interval_bytes - self._quarterly_history_bytes)
            if size <= partition_budget:
                while self._entries and (self.retained_bytes + size > partition_budget
                                         or len(self._entries) >= self.max_entries):
                    _, removed = self._entries.popitem(last=False)
                    self.retained_bytes -= removed.size
                # Internal frame and returned caller frame have different owners.
                self._entries[key] = _Partition(fresh, size, bounds)
                self.retained_bytes += size
            return self._slice(fresh, members, start, end, borrow=borrow,
                               exact_roster=len(bounds) == len(members))

    @staticmethod
    def _validate(frame: pd.DataFrame, members: list[str], start: date, end: date) -> None:
        if not isinstance(frame, pd.DataFrame):
            raise TypeError("source reader must return a DataFrame")
        if frame.empty:
            return  # An empty raw dataset is not silently fabricated.
        if not isinstance(frame.index, pd.MultiIndex) or frame.index.names != ["datetime", "instrument"]:
            raise ValueError("raw source must retain datetime/instrument keys")
        dates = frame.index.get_level_values("datetime")
        if not isinstance(dates, pd.DatetimeIndex) or dates.tz is not None or not frame.index.is_unique:
            raise ValueError("invalid raw source date/index identity")
        if dates.min().date() < start or dates.max().date() > end:
            raise ValueError("raw reader returned rows outside the requested PIT interval")
        if not set(frame.index.get_level_values("instrument")).issubset(members):
            raise ValueError("raw reader returned an unrequested member")

    @staticmethod
    def _slice(frame: pd.DataFrame, members: list[str], start: date, end: date, *,
               borrow: bool = False, exact_roster: bool = False) -> pd.DataFrame:
        if frame.empty:
            return frame if borrow else frame.copy(deep=True)
        if frame.index.is_monotonic_increasing:
            before, after = frame.index.slice_locs((pd.Timestamp(start),), (pd.Timestamp(end),))
            window = frame.iloc[before:after]
            if exact_roster:
                return window if borrow else window.copy(deep=True)
            instruments = window.index.levels[1]
            accepted = np.append(instruments.isin(members), False)
            positions = np.flatnonzero(accepted[window.index.codes[1]])
        else:
            window = frame
            days = frame.index.get_level_values("datetime")
            symbols = frame.index.get_level_values("instrument")
            positions = np.flatnonzero((days >= pd.Timestamp(start)) & (days <= pd.Timestamp(end))
                                       & symbols.isin(members))
        if len(positions) == len(window):
            return window if borrow else window.copy(deep=True)
        # An integer take materializes the selected rows. A second deep copy
        # doubles large wide slices without making them more independent.
        return window.take(positions)

    def invalidate(self, *, source_identity: str) -> None:
        if not source_identity:
            raise ValueError("revision identity cannot be empty")
        with self._lock:
            if self.frozen_partitions is not None:
                self.frozen_partitions.finish_prefix_windows(publish=False)
            self._entries.clear()
            self._clear_model_views()
            self._model_domain = None
            self._frozen_model_interval = None
            self.factor_block_input = None
            self._quarterly_history = None
            self._quarterly_history_bytes = 0
            self.model_interval_bytes = 0
            self._revision_refs.clear()
            self.retained_bytes = 0
            self.source_identity = source_identity

    def close(self) -> None:
        with self._lock:
            if self.frozen_partitions is not None:
                self.frozen_partitions.finish_prefix_windows(publish=False)
            self._entries.clear()
            self._clear_model_views()
            self._model_domain = None
            self._frozen_model_interval = None
            self.factor_block_input = None
            self._quarterly_history = None
            self._quarterly_history_bytes = 0
            self.model_interval_bytes = 0
            self.retained_bytes = 0
        if self.file_dataset is not None:
            self.file_dataset.close()
        if self.frozen_prediction_prefix is not None:
            self.frozen_prediction_prefix.dataset.close()

    def stats(self) -> dict[str, Any]:
        partitions = self.frozen_partitions
        return {"input_partition_reads": self.reads, "input_partition_hits": self.hits,
                "input_append_reads": self.append_reads, "input_rows_read": self.rows_read,
                "database_prefetch_reads": self.database_prefetch_reads, "database_prefetch_rows": self.database_prefetch_rows,
                "database_reference_projections": self.database_reference_projections,
                "database_reference_projection_seconds": self.database_reference_projection_seconds,
                "input_retained_bytes": self.retained_bytes + self._quarterly_history_bytes,
                "frozen_static_window_views": self.frozen_static_window_views,
                "frozen_factor_fill_scans": self.frozen_factor_fill_scans,
                "database_frame_stage_seconds": dict(self.database_frame_stage_seconds),
                "database_static_stage_seconds": dict(self.database_static_stage_seconds),
                "model_input_view_hits": self.model_view_hits, "model_input_view_reads": self.model_view_reads,
                "model_input_view_bytes": self._model_view_bytes,
                "model_interval_hits": self.model_interval_hits, "model_interval_bytes": self.model_interval_bytes,
                **({"daily_model_bin_cache_hits": self.file_dataset.day_model_cache_hits}
                   if self.file_dataset is not None and hasattr(self.file_dataset, "day_model_cache_hits") else {}),
                "model_computation_domain_rows_read": self.model_domain_rows_read,
                **({"frozen_source_partition_scans": partitions.scans, "frozen_source_partition_hits": partitions.hits,
                    "frozen_source_partition_commits": partitions.commits,
                    "frozen_prefix_window_hits": partitions.prefix_hits,
                    "frozen_prefix_window_commits": partitions.prefix_commits,
                    "frozen_prefix_window_publication_seconds": partitions.prefix_publication_seconds,
                    "frozen_prefix_window_keys": sorted(partitions.prefix_keys)} if partitions is not None else {})}


def _no_shared_legacy_cache(reader: Callable) -> Callable:
    return bind_readers(reader, {"_CACHE": _NoSharedCache()})


def database_input_session(*, consumer_scope: str, run_id: str, source_identity: str,
                           max_bytes: int, prefix=None) -> InferenceInputSession:
    """Shared historical adapter to existing read-only daily DB contracts.

    Imports are lazy so pure contracts remain usable on the Python 3.10 node.
    Raw sources use private caches, even when their public legacy loader has a
    process-global cache. No source/DB/profile writes or network fallback.
    """
    from backend.data_service import api, qe_data_service as static
    from backend.data_service.adj_factor_provider import AdjFactorProvider

    session = InferenceInputSession(consumer_scope=consumer_scope, run_id=run_id,
                                    source_identity=source_identity, max_bytes=max_bytes)
    from backend.services.data_integrity.inputs import capture_inputs
    session.frozen_prediction_prefix = prefix
    if prefix is None:
        session.capture_factory = capture_inputs
    else:
        def capture_suffix(start, end):
            return capture_inputs(max(start, prefix.suffix_start), end)
        session.capture_factory = capture_suffix

        def install_prefix_partitions(plan, store):
            routes = [{**row, **row.get("prediction_input", {})} for row in plan["routes"]]
            spans = [{"history_start": route["history_start"], "data_cutoff": str(prefix.cutoff)}
                     for route in routes if date.fromisoformat(route["history_start"]) <= prefix.cutoff]
            if spans:
                session.frozen_partitions = FrozenRangePartitions(prefix.dataset, spans, store, publish_misses=False)

        session.install_frozen_partitions = install_prefix_partitions

        def read_ahead_pins(first, last):
            from backend.db.pg_pool import get_conn
            from backend.services.data_integrity.inputs import partition_pins

            with get_conn() as conn:
                return partition_pins(conn, first, last, _DATABASE_PREFETCH_DATASETS)

        session.database_prefetch_pins = read_ahead_pins
    adjustment = AdjFactorProvider(use_tushare_fallback=False)

    def frozen_prefix(component, columns, reader, codes, start, end):
        partitions = session.frozen_partitions
        if partitions is None:
            return reader(codes, start, end)
        def load(first, last):
            return reader(None, first, last)

        def cold_load(first, last):
            return reader(codes, first, last)

        if session.max_bytes:
            return partitions.read_prefix_window(component, columns, codes, start, end, load, cold_load=cold_load)
        frame = partitions.read(component, columns, start, end, load, cold_load=cold_load)
        # The partition reader has already allocated a private frame.
        return session._slice(frame, codes, start, end, borrow=True)

    def raw_price(members: list[str], start: date, end: date) -> pd.DataFrame:
        return session.read(dataset="market.kline_daily_raw", members=members, start=start, end=end,
                            loader=lambda codes, first, last: api.get_history_window(
                                codes, start=datetime.combine(first, datetime.min.time()),
                                end=datetime.combine(last, datetime.min.time()),
                                fields=["open", "high", "low", "close", "volume", "amount"],
                                adj="none", nan_policy="none", allow_xtquant_fallback=False,
                                allow_tushare_adj_fallback=False))

    def raw_factors(members: list[str], start: date, end: date) -> pd.DataFrame:
        def load(codes: list[str], first: date, last: date) -> pd.DataFrame:
            frame = adjustment.get_adj_factor(codes, first, last)
            if frame.empty:
                return pd.DataFrame(index=pd.MultiIndex.from_arrays([pd.DatetimeIndex([]), []],
                                                                   names=["datetime", "instrument"]))
            frame = frame.assign(datetime=pd.to_datetime(frame.trade_date), instrument=frame.ts_code)
            return frame.set_index(["datetime", "instrument"])[["adj_factor"]].sort_index()
        return session.read(dataset="market.adj_factor", members=members, start=start, end=end, loader=load,
                            borrow=True, loader_owns_frame=True)

    def factor_view(members: list[str], start: date, end: date) -> pd.Series:
        factors = raw_factors(members, start, end)
        if factors.empty:
            raise ValueError("database adjustment factors are empty; no default factor or remote fallback")
        factors = factors.reset_index().rename(columns={"datetime": "trade_date", "instrument": "ts_code"})
        factors = adjustment.calculate_qfq_factor(factors)
        factors["datetime"] = pd.to_datetime(factors.trade_date)
        return factors.set_index(["datetime", "ts_code"])["qfq_factor"].rename_axis(["datetime", "instrument"])

    def price_view(members: list[str], start: date, end: date, *, qlib_adjusted: bool = False) -> pd.DataFrame:
        price = raw_price(members, start, end)
        factors = factor_view(members, start, end)
        price["factor"] = factors.reindex(price.index)
        if qlib_adjusted:
            # The legacy static PV reader normalizes through TODAY even for a
            # historical call. This adapter uses the same declared qfq formula,
            # but only legal <= C factors; no future buffer reaches the builder.
            price = price.sort_index()
            carried = price["factor"].groupby(level="instrument").ffill()
            price["factor"] = carried.groupby(level="instrument").bfill()
            if price["factor"].isna().any():
                raise ValueError("an instrument has no legal adjustment history")
            for column in ("open", "high", "low", "close"):
                price[column] = price[column].astype("float64") * price["factor"]
            price["volume"] = price["volume"].astype("float64") / price["factor"]
        else:
            # Preserve get_history_window's existing factor fill semantics;
            # this is not a claim of individual missing-factor completeness.
            price["factor"] = price["factor"].fillna(1.0)
            price = api._apply_nan_policy(price, "dataservice_default")
        return price

    def mixed_price_view(members, start, end, *, qlib_adjusted=False):
        def suffix_prices(codes, first, last):
            # Reuse raw suffix partitions. All split loaders are strictly after the frozen cutoff.
            price = raw_price(codes, first, last)
            factors = raw_factors(codes, first, last)
            if factors.empty:
                raise ValueError("post-release adjustment factors are empty")
            absolute = factors["adj_factor"].astype("float64")
            if (absolute.notna() & (~np.isfinite(absolute) | (absolute <= 0))).any():
                raise ValueError("post-release adjustment factor is invalid")
            by_code = absolute.groupby(level="instrument").max()
            denominator = prefix.denominators.reindex(by_code.index).fillna(by_code)
            factor = absolute.div(denominator, level="instrument")
            price["factor"] = factor.reindex(price.index)
            return price

        def load_prefix_price(codes, first, last):
            from .frozen_prediction_prefix import PRICE_FIELDS
            if session.frozen_partitions is None:
                return prefix.prices(codes, first, last)
            columns = list(PRICE_FIELDS)
            def raw_prices(roster, left, right):
                return prefix.dataset.h5("daily_pv", roster, left, right, columns)
            return prefix.validate_prices(frozen_prefix("daily_pv", columns, raw_prices, codes, first, last))

        historical = session.read(dataset="files.prefix_daily_pv", members=members, start=start,
                                  end=min(end, prefix.cutoff), loader=load_prefix_price,
                                  borrow=True, loader_owns_frame=session.frozen_partitions is not None) if start <= prefix.cutoff else None
        current = suffix_prices(members, max(start, prefix.suffix_start), end)
        carried = current["factor"]
        if carried.isna().any():
            if historical is not None and not historical.empty:
                carried = carried.groupby(level="instrument").ffill()
                if carried.isna().any():
                    # Consult frozen observations only for leading gaps.
                    session.frozen_factor_fill_scans += 1
                    previous = historical["factor"].groupby(level="instrument").last()
                    carried = carried.fillna(pd.Series(current.index.get_level_values("instrument").map(previous),
                                                        index=current.index))
            if carried.isna().any():
                carried = carried.groupby(level="instrument").bfill()
            if carried.isna().any():
                raise ValueError("an instrument has no legal post-release adjustment history")
            current["factor"] = carried
        for column in ("open", "high", "low", "close"):
            current[column] = current[column].astype("float64") * current["factor"]
        current["volume"] = current["volume"].astype("float64") / current["factor"]
        price = pd.concat([historical, current], copy=False) if historical is not None and not historical.empty else current
        if not qlib_adjusted:
            for column in ("open", "high", "low", "close"):
                price[column] = price[column].astype("float64") / price["factor"]
            price["volume"] = price["volume"].astype("float64") * price["factor"]
            return api._apply_nan_policy(price, "dataservice_default")
        return price

    readers: dict[str, Callable] = {}
    pointwise = {
        "load_bak_basic": ("bak_basic_pointwise", static.project_bak_basic_listings),
        "load_sector_data": ("sector_data_pointwise", static.project_sector_membership),
    } if prefix is not None else {}
    for name in ("load_daily_basic", "load_moneyflow", "load_bak_basic", "load_cyq_perf",
                 "load_sector_data", "load_margin_detail"):
        reader = _no_shared_legacy_cache(getattr(static, name))
        dataset_name, project = pointwise.get(name, (name, None))
        if project is not None:
            reader = partial(reader, pointwise_only=True)

        def read(members: list[str], start: date, end: date, *, _name=name, _dataset=dataset_name,
                 _reader=reader, _project=project) -> pd.DataFrame:
            def suffix(codes, first, last):
                frame = session.read(dataset=_dataset, members=codes, start=first, end=last, loader=_reader,
                                     borrow=prefix is not None)
                if _project is None or frame.empty:
                    return frame
                started = perf_counter()
                result = _project(frame, codes, first, last)
                session.database_reference_projections += 1
                session.database_reference_projection_seconds += perf_counter() - started
                return result
            if prefix is None:
                return suffix(members, start, end)
            component = _name.removeprefix("load_")

            def frozen(codes, first, last):
                read_component = partial(prefix.fields, component)
                session.frozen_static_window_views += 1
                return session.read(dataset="files.prefix_" + component, members=codes, start=first, end=last,
                                    loader=lambda roster, left, right: frozen_prefix(
                                        component, prefix.columns(component) if session.frozen_partitions is not None else None,
                                        read_component, roster, left, right), borrow=True,
                                    loader_owns_frame=session.frozen_partitions is not None)

            started = perf_counter()
            result = prefix.split(frozen, suffix, members, start, end)
            session.database_frame_stage_seconds["static_inputs"] += perf_counter() - started
            return result
        readers[name] = read
    if prefix is not None:
        price_view = mixed_price_view
    readers["load_daily_pv"] = lambda members, start, end: price_view(members, start, end, qlib_adjusted=True)
    session.price_reader = price_view
    # Native inference previously calls get_history_window(adj="front"). Keep
    # the raw view for static orchestration, and give the model that same qfq
    # view explicitly; it must not see corporate actions as price movements.
    session.model_price_reader = partial(price_view, qlib_adjusted=True)
    session.static_builder = bind_readers(static.build_static_factors, readers)

    def database_model_frames(members, start, end):
        started = perf_counter()
        history = session.model_price_reader(members, start, end)
        session.database_frame_stage_seconds["prices"] += perf_counter() - started
        started = perf_counter()
        input_seconds = session.database_frame_stage_seconds["static_inputs"]
        fundamental = session.static_builder(
            members, start, end, asof_fill_slow_static=True, price_history=history,
            assembly_timings=session.database_static_stage_seconds,
        )
        session.database_frame_stage_seconds["static_assembly"] += (
            perf_counter() - started - (session.database_frame_stage_seconds["static_inputs"] - input_seconds)
        )
        return history, fundamental

    session.database_model_frames = database_model_frames
    return session


def file_input_session(*, consumer_scope: str, run_id: str, binding: dict[str, Any],
                       max_bytes: int, root_override=None) -> InferenceInputSession:
    """Same feature builder and independent cache, backed by immutable files."""
    from backend.data_service import api, qe_data_service as static
    from backend.data_service.adj_factor_provider import AdjFactorProvider
    from backend.data_service.frozen_dataset import FrozenDataset, read_h5_window

    dataset = FrozenDataset(binding, consumer_scope=consumer_scope, run_id=run_id, root_override=root_override)
    session = InferenceInputSession(consumer_scope=consumer_scope, run_id=run_id,
                                    source_identity=dataset.identity, max_bytes=max_bytes)
    session.file_dataset = dataset
    session._model_domain_budget = max_bytes // 64
    session.universe_reader = lambda members_day, key: dataset.members(members_day, universe_key=key)
    price_columns = ["open", "high", "low", "close", "volume", "amount", "factor"]
    recent_price = None
    field_schemas = {}

    def install_partitions(plan, store):
        if os.name != "nt" and dataset.root.is_relative_to(Path("/mnt/wsl")):
            return
        routes = [{**row, **row.get("prediction_input", {})} for row in plan["routes"]
                  if row.get("prediction_input", row)["source"] == "DATASET_FILES"]
        session.frozen_partitions = FrozenRangePartitions(dataset, routes, store)

    def load_h5(name, codes, start, end, columns):
        partitions = session.frozen_partitions
        if partitions is None:
            return dataset.h5(name, codes, start, end, columns)
        frame = partitions.read(name, columns, start, end,
                                lambda left, right: dataset.h5(name, None, left, right, columns))
        return frame if codes is None else session._slice(frame, codes, start, end)

    def prepared_interval(start, end):
        interval = session._frozen_model_interval
        if interval is not None and interval[0] <= start <= end <= interval[1]:
            return interval
        return None

    def load_computation_index(first, last):
        nonlocal recent_price
        interval = prepared_interval(first, last)
        if interval is not None:
            index = interval[2].index
            left, right = index.slice_locs((pd.Timestamp(first),), (pd.Timestamp(last),))
            return index[left:right]
        if session.frozen_partitions is not None:
            price = load_h5("daily_pv", None, first, last, price_columns)
            recent_price = first, last, price
            return price.index
        return read_h5_window(dataset.file("daily_pv"), start=first, end=last, columns=["close"]).index

    def computation_members(start: date, end: date) -> list[str]:
        # Original QE factor preparation computes on the frozen H5 domain,
        # before the PIT selection pool is applied by the model loader.
        dataset.require_day(start)
        dataset.require_day(end)
        dataset.assert_unchanged()
        index = session.frozen_model_domain(
            start=start, end=end, load_index=load_computation_index,
        )
        dataset.assert_unchanged()
        dataset.read_receipts.append({"component": "daily_pv", "start": str(start), "end": str(end),
                                      "row_count": len(index), "file_sha256": dataset.binding["files"]["daily_pv"]["sha256"],
                                      "read_purpose": "factor_computation_domain_only"})
        return sorted(set(index.get_level_values("instrument")))

    session.model_universe_reader = computation_members
    session.install_frozen_partitions = install_partitions

    def load_price(codes, first, last):
        nonlocal recent_price
        if recent_price is not None and recent_price[0] <= first <= last <= recent_price[1]:
            frame = session._slice(recent_price[2], codes, first, last)
            recent_price = None
            return frame
        return load_h5("daily_pv", codes, first, last, price_columns)

    def pv(members, start, end):
        session._check_window("files.daily_pv", start, end)
        interval = prepared_interval(start, end)
        if interval is not None:
            dataset.file("daily_pv")
            session.model_interval_hits += 1
            frame = session._slice(interval[2], members, start, end)
        else:
            frame = session.read(dataset="files.daily_pv", members=members, start=start, end=end, loader=load_price)
        if frame.empty:
            raise ValueError("frozen daily price input is empty")
        return frame

    def price_view(members, start, end, *, qlib_adjusted=False):
        # daily_pv is qfq, while the common engine's price_reader consumes raw
        # prices and shares. Rebase factors only inside this C-bounded view.
        frame = pv(members, start, end)
        exported = frame["factor"].astype("float64")
        if ((exported <= 0) & exported.notna()).any():
            raise ValueError("non-positive frozen file factor")
        price = frame.copy(deep=True)
        for column in ("open", "high", "low", "close"):
            price[column] = price[column].astype("float64") / exported
        price["volume"] = price["volume"].astype("float64") * exported
        factors = exported.rename("adj_factor").reset_index().rename(columns={"datetime": "trade_date", "instrument": "ts_code"})
        normalized = AdjFactorProvider(use_tushare_fallback=False).calculate_qfq_factor(factors)
        normalized["datetime"] = pd.to_datetime(normalized.trade_date)
        legal_factor = normalized.set_index(["datetime", "ts_code"])["qfq_factor"].rename_axis(["datetime", "instrument"])
        price["factor"] = legal_factor.reindex(price.index)
        if qlib_adjusted:
            carried = price["factor"].groupby(level="instrument").ffill()
            price["factor"] = carried.groupby(level="instrument").bfill()
            if price["factor"].isna().any():
                raise ValueError("an instrument has no legal file adjustment history")
            for column in ("open", "high", "low", "close"):
                price[column] *= price["factor"]
            price["volume"] /= price["factor"]
        else:
            price = api._apply_nan_policy(price, "dataservice_default")
        return price

    readers = {}
    for name in ("daily_basic", "moneyflow", "bak_basic", "cyq_perf", "sector_data", "margin_detail"):
        def read(members, start, end, *, _name=name):
            def load(codes, first, last):
                if _name not in field_schemas:
                    with pd.HDFStore(dataset.file(_name), mode="r") as store:
                        field_schemas[_name] = list(store.get_storer("data").non_index_axes[0][1])
                return load_h5(_name, codes, first, last, field_schemas[_name])
            return session.read(dataset="files." + _name, members=members, start=start, end=end, loader=load)
        readers["load_" + name] = read
    readers["load_daily_pv"] = lambda members, start, end: price_view(members, start, end, qlib_adjusted=True)
    session.price_reader = price_view
    # The trained frozen-file model uses the release's stored Qlib price basis.
    # Reconstructing raw prices and rebasing them again changes both rounding
    # and the model inputs. The separate execution/raw view remains causal.
    session.model_price_reader = pv
    session.static_builder = bind_readers(static.build_static_factors, readers)
    # These are already frozen model inputs. Live as-of filling would revive
    # unavailable chip/fundamental values and change the original reference mask.
    if "static_factors" in dataset.binding["files"]:
        # Original QE preparation reads this producer-frozen projection. Do not
        # rebuild its derived values or row domain from the individual tables.
        def read_static_partition(first, last):
            if session.frozen_partitions is None:
                return dataset.static_factors(None, first, last)
            return session.frozen_partitions.read("static_factors", None, first, last,
                lambda left, right: dataset.static_factors(None, left, right))

        def projected_static(members, start, end):
            session._check_window("files.static_factors", start, end)
            interval = prepared_interval(start, end)
            if interval is not None:
                dataset.file("static_factors")
                session.model_interval_hits += 1
                return session._slice(interval[3], members, start, end)

            def load(codes, first, last):
                if session.frozen_partitions is None:
                    return dataset.static_factors(codes, first, last)
                return session._slice(read_static_partition(first, last), codes, first, last)

            return session.read(dataset="files.static_factors", members=members, start=start, end=end,
                                loader=load)

        session.model_static_builder = projected_static
        session.model_alpha_reader = dataset.daily_model_history
        session.model_history_filter = dataset.filter_model_history
    else:
        # Explicit legacy H5-only bindings remain supported, with no new pin
        # inferred or claimed. A declared projection never falls back here.
        session.model_static_builder = partial(session.static_builder, asof_fill_slow_static=False)

    def prime_model_range(routes):
        if not routes or any(r["source"] != "DATASET_FILES" or r["file_binding_hash"] != dataset.identity for r in routes):
            raise ValueError("feature interval requires one exact frozen release")
        start = min(date.fromisoformat(r["history_start"]) for r in routes)
        end = max(date.fromisoformat(r["data_cutoff"]) for r in routes)
        previous = getattr(session, "source_plan_route", None)

        def factor_block_input():
            # The block belongs to one immutable file release. The model
            # still obtains each day's exact separate PIT population and raw
            # window; only certified causal factor outputs can be projected
            # from the union frame.
            members = sorted(set().union(*(dataset.members(date.fromisoformat(r["data_cutoff"])) for r in routes)))
            restore = session.source_plan_route
            session.source_plan_route = {"history_start": str(start), "data_cutoff": str(end)}
            try:
                history = session.model_price_reader(members, start, end)
                fundamental = session.model_static_builder(members, start, end)
                size = sum(int(frame.memory_usage(index=True, deep=True).sum()) for frame in (history, fundamental))
                if size > session.max_bytes:
                    return None
                dataset.assert_unchanged()
                return history, fundamental
            finally:
                session.source_plan_route = restore

        session.factor_block_input = factor_block_input
        session.source_plan_route = {"history_start": str(start), "data_cutoff": str(end)}
        try:
            if "static_factors" in dataset.binding["files"]:
                # The two QE projections are pointwise frozen values. Prepare
                # one shared interval and take causal date/member slices later.
                history = load_h5("daily_pv", None, start, end, price_columns)
                static_frame = read_static_partition(start, end)
                size = sum(int(frame.memory_usage(index=True, deep=True).sum()) for frame in (history, static_frame))
                bin_budget = min(session.max_bytes // 32, 64 * 1024**2)
                dataset.prepare_daily_model_window(start, end, max_bytes=bin_budget)
                session.model_interval_bytes = bin_budget
                if size + bin_budget <= (session.max_bytes - session._model_domain_budget
                                         - session.retained_bytes - session._quarterly_history_bytes):
                    session._frozen_model_interval = start, end, history, static_frame
                    session.model_interval_bytes = size + bin_budget
            else:
                members = computation_members(start, end)
                pv(members, start, end)
                for name, reader in readers.items():
                    if name != "load_daily_pv":
                        reader(members, start, end)
        finally:
            session.source_plan_route = previous

    if max_bytes:
        session.prime_model_range = prime_model_range
    return session
