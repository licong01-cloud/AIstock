"""Build file-backed feature panels from admitted package code for the two replay consumers."""

from __future__ import annotations

from contextlib import ExitStack
from datetime import date
from functools import cached_property
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

import pandas as pd

from backend.data_service.frozen_dataset import H5_FILES, content_pin, digest, file_sha256, inside, stamp

from .feature_panel_store import published_panel_bytes
from .inference_session import inference_output_lease


class ReplayFactorPanels:
    def __init__(self, *, root: Path, scratch: Path, max_bytes: int, stack: ExitStack):
        self.root = root.resolve()
        self.scratch = scratch
        self.max_bytes = max_bytes
        self.stack = stack
        self.stats = {"built": 0, "hits": 0, "published": 0, "build_seconds": 0.0}
        self._panels = {}
        self._inputs = {}

    @cached_property
    def producer_sha256(self):
        return digest({
            "code": file_sha256(Path(__file__)), "python": sys.version,
            "versions": {lib: version(lib) for lib in ("numpy", "pandas", "pyarrow", "tables", "scipy")},
            "threads": {name: os.getenv(name) for name in (
                "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS",
            )},
        })

    def open(self, dataset, *, factor_sources, observation, columns):
        first = dataset.factor_meta["start"]
        last = min(dataset.factor_meta["end"], dataset.binding["profile"]["cutoff"])
        sources = {name: file_sha256(path) for name, path in factor_sources.items()}
        key = digest([dataset.identity, first, last, sources, observation, list(columns), self.producer_sha256])
        if key in self._panels:
            dataset.assert_unchanged()
            return self._panels[key]
        entry = self.root / "replay-inputs-v1" / key
        if entry.resolve() != entry:
            raise ValueError("replay factor panel is redirected outside its identity")
        if self.max_bytes <= 0:
            result = self._prepare(dataset, factor_sources, sources, observation, columns, first, last)
        else:
            with inference_output_lease(entry / "manifest.json", wait=True):
                result = self._read(entry, key, first, last)
                if result is None:
                    result = self._prepare(dataset, factor_sources, sources, observation, columns, first, last)
                    result = self._publish(entry, key, result)
                else:
                    self.stats["hits"] += 1
        self._panels[key] = result
        return result

    def _read(self, entry, key, first, last):
        path, manifest = entry / "replay-panel.parquet", entry / "manifest.json"
        if not path.exists() or not manifest.exists():
            return None
        if path.resolve() != path or manifest.resolve() != manifest:
            raise ValueError("replay factor panel contains redirected files")
        value = json.loads(manifest.read_bytes())
        if (value["key"] != key or value["start"] != first or value["end"] != last
                or value["producer_sha256"] != self.producer_sha256 or value["bytes"] != path.stat().st_size):
            raise ValueError("replay factor panel manifest differs from the requested source")
        return path, {k: value[k] for k in ("sha256", "producer_sha256", "start", "end")}

    def _publish(self, entry, key, result):
        path, ref = result
        size = path.stat().st_size
        panel = entry / "replay-panel.parquet"
        with inference_output_lease(self.root / "publication", wait=True):
            # A cache entry can have a panel without its final commit after a
            # worker interruption. Reclaim only the bytes we are replacing.
            used = published_panel_bytes(self.root)
            if panel.exists():
                used -= panel.stat().st_size
            if size > self.max_bytes - used:
                return result
            manifest = entry / "manifest.json"
            receipt = path.with_name("manifest.json")
            receipt.write_text(json.dumps({"key": key, "bytes": size, **ref}), encoding="utf-8")
            for artifact in (path, receipt):
                with artifact.open("rb+") as stream:
                    os.fsync(stream.fileno())
            os.replace(path, panel)
            os.replace(receipt, manifest)
            self.stats["published"] += 1
            return panel, ref

    def _prepare(self, dataset, factor_sources, sources, observation, columns, first, last):
        started = perf_counter()
        work = Path(self.stack.enter_context(TemporaryDirectory(prefix="replay-panel-", dir=self.scratch)))
        input_paths, auxiliary_stamps = self._factor_inputs(dataset)
        # Packaged factors use both current-directory and parent-directory
        # relative input paths. They see the same frozen files either way.
        for path in input_paths:
            (work / path.name).symlink_to(path)
        features = []
        for name in sorted(factor_sources):
            source = factor_sources[name].read_bytes()
            if sha256(source).hexdigest() != sources[name]:
                raise ValueError(f"admitted replay factor source changed: {name}")
            features.append(_run_factor(work, name, source, input_paths, first, last))
        frame = pd.concat(features, axis=1).sort_index()
        frame = frame.loc[frame[list(observation["reference_factor_names"])].notna().all(axis=1), list(columns)]
        if frame.empty or not frame.index.is_unique or not frame.index.is_monotonic_increasing:
            raise ValueError("replay factor panel has an empty or invalid observation domain")
        frame.columns = pd.MultiIndex.from_product([["feature"], frame.columns])
        output = work / "combined_factors_df.parquet"
        frame.to_parquet(output, engine="pyarrow")
        dataset.assert_unchanged()
        if any(stamp(path) != before for path, before in auxiliary_stamps.items()):
            raise ValueError("frozen static factor input changed during replay panel build")
        ref = {"sha256": file_sha256(output), "producer_sha256": self.producer_sha256, "start": first, "end": last}
        self.stats["built"] += 1
        self.stats["build_seconds"] += perf_counter() - started
        return output, ref

    def _factor_inputs(self, dataset):
        saved = self._inputs.get(dataset.identity)
        if saved is not None:
            return saved
        paths = [dataset.file(name) for name in H5_FILES]
        manifest = json.loads(dataset.file("manifest").read_bytes())
        relative = dataset.file("factor_meta").parent.relative_to(dataset.root) / "static_factors.parquet"
        pins = {item["sha256"] for item in manifest["components"].values()
                if isinstance(item, dict) and item.get("path") == relative.as_posix()}
        auxiliary_stamps = {}
        if pins:
            if len(pins) != 1:
                raise ValueError("frozen static factor input has conflicting pins")
            path = inside(dataset.root, relative.as_posix())
            before = stamp(path)
            content_pin(dataset.root, relative.as_posix(), expected=next(iter(pins)))
            auxiliary_stamps[path] = before
            paths.append(path)
        saved = (tuple(paths), auxiliary_stamps)
        self._inputs[dataset.identity] = saved
        return saved


def _run_factor(work: Path, name: str, source: bytes, inputs, first: str, last: str) -> pd.Series:
    # Evaluate the same full frozen input prefix for all dates in this release.
    # Each factor gets its own writable directory and only the admitted inputs.
    with TemporaryDirectory(prefix="factor-", dir=work) as scratch:
        child = Path(scratch)
        for path in inputs:
            (child / path.name).symlink_to(path)
        (child / "factor.py").write_bytes(source)
        env = {k: os.environ[k] for k in (
            "PATH", "CONDA_PREFIX", "LD_LIBRARY_PATH", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS",
            "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS",
        ) if k in os.environ}
        env.update(FACTOR_CACHE_DIR="", RDAGENT_FACTOR_DATA_DIR=str(child), PYTHONHASHSEED="0")
        completed = subprocess.run([sys.executable, "-B", "factor.py"], cwd=child, env=env,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1800, check=False)
        if completed.returncode != 0 or not (child / "result.h5").is_file():
            raise ValueError(f"admitted replay factor could not be computed: {name} (exit {completed.returncode})")
        result = pd.read_hdf(child / "result.h5")
    if isinstance(result, pd.DataFrame):
        result = result[name]
    else:
        result = result.rename(name)
    if (not isinstance(result, pd.Series) or not result.index.is_unique
            or set(result.index.names) != {"datetime", "instrument"}):
        raise ValueError(f"invalid replay factor row domain: {name}")
    if result.index.names != ["datetime", "instrument"]:
        result = result.reorder_levels(["datetime", "instrument"])
    dates = result.index.get_level_values("datetime")
    return result.loc[(dates >= pd.Timestamp(date.fromisoformat(first)))
                      & (dates <= pd.Timestamp(date.fromisoformat(last)))]
