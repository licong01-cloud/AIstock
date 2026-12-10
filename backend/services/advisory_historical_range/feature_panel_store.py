"""Bounded immutable numerical panels shared by frozen historical workers."""

from __future__ import annotations

from collections.abc import Iterable
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import re
import tempfile

import numpy as np
import pandas as pd

from .inference_inputs import frame_identity
from .inference_session import inference_output_lease
from .feature_panel_lifecycle import generation_lease, generation_root, sweep_retired_profiles


logger = logging.getLogger(__name__)


def _panel_from_columns(frame: pd.DataFrame, arrays: dict[str, np.ndarray]) -> pd.DataFrame:
    # The cache only accepts native numerical columns. Build the view over
    # those arrays once; column-by-column assignment copies each array.
    result = pd.DataFrame(arrays, index=frame.index, copy=False)
    result.columns = frame.columns
    return result


def _checked_panel(path: Path, dtype_by_column: dict[str, str], *, expected_size: int,
                   expected_sha256: str | None = None) -> tuple[pd.DataFrame, str]:
    # Hash and decode the same mapped bytes. The private staging file or
    # immutable published entry stays open for both operations.
    import pyarrow as pa

    seen = path.stat()
    with pa.memory_map(str(path), "r") as data:
        if not expected_size or data.size() != expected_size or seen.st_size != expected_size:
            raise ValueError("feature panel size differs from its commit")
        digest = sha256(data.read_buffer(expected_size)).hexdigest()
        if expected_sha256 is not None and digest != expected_sha256:
            raise ValueError("feature panel bytes differ from committed manifest")
        data.seek(0)
        frame = pd.read_parquet(data, engine="pyarrow")
    after = path.stat()
    if (after.st_ino, after.st_size, after.st_mtime_ns) != (seen.st_ino, seen.st_size, seen.st_mtime_ns):
        raise ValueError("feature panel changed during read")
    arrays = {column: series.to_numpy(copy=False) for column, series in frame.items()}
    for column, dtype_text in dtype_by_column.items():
        dtype = np.dtype(dtype_text)
        values = arrays[column]
        if dtype.kind != "f" or values.dtype != np.dtype(f"uint{dtype.itemsize * 8}"):
            raise ValueError("feature panel float layout does not match its stored bits")
        arrays[column] = values.view(dtype)
    return _panel_from_columns(frame, arrays), digest


def published_panel_bytes(root: Path) -> int:
    frames = sum(path.stat().st_size for path in root.glob("*/*/panel.parquet"))
    raw_panels = sum(path.stat().st_size for path in root.glob("replay-inputs-v1/*/replay-panel.parquet"))
    return frames + raw_panels


class FeaturePanelStore:
    def __init__(self, *, root: Path, max_bytes: int, generation: str | None = None, read_only: bool = False) -> None:
        self.root = root.resolve()
        self.max_bytes = max_bytes
        self.generation = generation
        self.entries = generation_root(self.root, generation) if generation else self.root
        self.read_only = read_only
        self.stats = {"bytes_free_before_publish": None, "quota_rejections": 0, "publication_errors": 0}

    def _entry(self, key: str, *, legacy: bool = False) -> Path:
        if re.fullmatch(r"[0-9a-f]{64}", key) is None:
            raise ValueError("feature panel identity must be a SHA-256")
        path = self.entries / key if self.generation and not legacy else self.root / key[:2] / key
        if path.resolve() != path:
            raise ValueError("feature panel path differs from its content identity")
        return path

    def read(self, key: str) -> pd.DataFrame | None:
        if self.generation is not None:
            frame = self._read(self._entry(key), key, self.generation)
            if frame is not None:
                return frame
        return self._read(self._entry(key, legacy=True), key, None)

    def _read(self, entry: Path, key: str, generation: str | None) -> pd.DataFrame | None:
        if not entry.exists():
            return None
        try:
            manifest, panel = entry / "manifest.json", entry / "panel.parquet"
            if any(path.resolve() != path for path in (manifest, panel)):
                raise ValueError("feature panel contains redirected files")
            metadata = json.loads(manifest.read_text(encoding="utf-8"))
            if (metadata["schema"] != 2 or metadata["key"] != key
                    or metadata.get("cache_profile_sha256") != generation
                    or not 0 < metadata["bytes"] <= self.max_bytes):
                raise ValueError("feature panel manifest is incompatible")
            frame, _ = _checked_panel(panel, metadata["float_dtypes"], expected_size=metadata["bytes"],
                                      expected_sha256=metadata["sha256"])
            if frame_identity(frame) != metadata["frame_identity"]:
                raise ValueError("feature panel index, layout or values differ from committed manifest")
            return frame
        except (OSError, ValueError, KeyError, TypeError, ImportError, NotImplementedError) as exc:
            logger.warning("Shared frozen feature panel rejected key=%s error_type=%s", key, type(exc).__name__)
            return None

    def publish(self, key: str, frame: pd.DataFrame, *, allow_empty: bool = False) -> bool:
        return bool(self.publish_many(((key, frame),), allow_empty=allow_empty))

    def publish_many(self, frames: Iterable[tuple[str, pd.DataFrame]], *, allow_empty: bool = False) -> int:
        if self.read_only:
            return 0
        entries = []
        for key, frame in frames:
            if ((frame.empty and not allow_empty) or frame.attrs or not frame.columns.is_unique
                    or not all(isinstance(column, str) for column in frame.columns)
                    or not all(isinstance(dtype, np.dtype) and dtype.isnative and dtype.kind in "biuf"
                               for dtype in frame.dtypes)
                    or list(frame.index.names) != ["datetime", "instrument"]):
                continue
            entry = self._entry(key)
            if not entry.exists():
                entries.append((key, frame, entry))
        if not entries:
            return 0
        committed = 0
        try:
            # All writers use this lease. Charge each successful rename against
            # one census so neighboring partitions cannot exceed the budget.
            with inference_output_lease(self.root / "publication"):
                remaining = self.max_bytes - published_panel_bytes(self.root)
                self.stats["bytes_free_before_publish"] = max(0, remaining)
                for key, frame, entry in entries:
                    if entry.exists():
                        continue
                    if remaining <= 0:
                        self.stats["quota_rejections"] += 1
                        continue
                    try:
                        size = self._publish_entry(key, frame, entry, remaining, allow_empty)
                    except (OSError, ValueError, ImportError, NotImplementedError, RuntimeError) as exc:
                        self.stats["publication_errors"] += 1
                        logger.warning("Shared frozen feature panel publish unavailable key=%s error_type=%s", key, type(exc).__name__)
                        continue
                    if size:
                        committed += 1
                        remaining -= size
                    else:
                        self.stats["quota_rejections"] += 1
        except (OSError, ValueError, RuntimeError) as exc:
            self.stats["publication_errors"] += 1
            logger.warning("Shared frozen feature panel publication unavailable error_type=%s", type(exc).__name__)
        return committed

    def _publish_entry(self, key, frame, entry, remaining, allow_empty):
        entry.parent.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=".panel-", dir=self.root))
        panel, manifest = staging / "panel.parquet", staging / "manifest.json"
        try:
            # Preserve IEEE bits across Arrow null conversion.
            float_dtypes = {column: dtype.str for column, dtype in frame.dtypes.items() if dtype.kind == "f"}
            arrays = {column: series.to_numpy(copy=False) for column, series in frame.items()}
            for column in float_dtypes:
                values = arrays[column]
                arrays[column] = values.view(f"uint{values.dtype.itemsize * 8}")
            encoded = _panel_from_columns(frame, arrays)
            encoded.to_parquet(panel, index=True, engine="pyarrow", compression="lz4" if allow_empty else "zstd")
            del encoded
            size = panel.stat().st_size
            if size > remaining:
                return 0
            with panel.open("rb+") as stream:
                os.fsync(stream.fileno())
            fingerprint = frame_identity(frame)
            restored, digest = _checked_panel(panel, float_dtypes, expected_size=size)
            if frame_identity(restored) != fingerprint:
                raise ValueError("feature panel format changed index, layout or values")
            metadata = {"schema": 2, "key": key, "bytes": size, "sha256": digest,
                        "frame_identity": fingerprint, "float_dtypes": float_dtypes}
            if self.generation is not None:
                metadata["cache_profile_sha256"] = self.generation
            with manifest.open("x", encoding="utf-8") as stream:
                json.dump(metadata, stream, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
            staging.rename(entry)
            return size
        finally:
            panel.unlink(missing_ok=True)
            manifest.unlink(missing_ok=True)
            if staging.exists():
                staging.rmdir()


def open_profile_feature_store(*, root: Path, max_bytes: int, profile: Path, generation: str, stack):
    """Hold the generation reference until the worker has finished its cache reads and writes."""
    fallback = FeaturePanelStore(root=root, max_bytes=max_bytes, read_only=True)
    if os.name != "posix":
        return fallback, {"state": "managed_cache_requires_wsl"}
    try:
        root = root.resolve()
        if not stack.enter_context(generation_lease(root, generation)):
            return fallback, {"state": "generation_busy"}
        store = FeaturePanelStore(root=root, max_bytes=max_bytes, generation=generation)
    except (OSError, ValueError) as exc:
        return fallback, {"state": "generation_lease_unavailable", "error_type": type(exc).__name__}
    return store, sweep_retired_profiles(root, profile, generation)
