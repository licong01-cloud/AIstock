"""Own-run feature materialization and model-group scoring for historical ranges."""

from __future__ import annotations

from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from typing import Iterator

import numpy as np
import pandas as pd

from backend.inference_engine import (
    PreparedModelInput,
    _build_score_frame_for_scored_features,
    load_model_from_pkl,
    predict_scores,
)

from .inference_inputs import frame_identity
from .inference_session import InferenceResourceSession, frozen_model_code_environment, inference_temporary_environment


@dataclass(frozen=True)
class MaterializedFeatures:
    key: str
    frame_sha256: str
    sequence_sha256: str | None
    columns: tuple[str, ...]
    dtypes: tuple[str, ...]
    rows: int
    bytes: int


@dataclass(frozen=True)
class HistoricalModelRequest:
    workspace: Path
    model_path: Path
    namespace: str
    model_kind: str
    features: MaterializedFeatures


def _sequence_sha256(sequence: np.ndarray) -> str:
    digest = sha256(repr((sequence.dtype.str, sequence.shape)).encode())
    digest.update(memoryview(np.ascontiguousarray(sequence)).cast("B"))
    return digest.hexdigest()


class HistoricalFeatureBatch:
    """Materialize complete input slices before scoring, with bounded scoring memory."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.views: dict[str, MaterializedFeatures] = {}
        self.bytes = 0

    def add(self, prepared: PreparedModelInput) -> HistoricalModelRequest:
        frame, sequence = prepared.features, prepared.sequences
        frame_sha = frame_identity(frame)
        sequence_sha = _sequence_sha256(sequence) if sequence is not None else None
        key = sha256((frame_sha + (sequence_sha or "")).encode()).hexdigest()
        if key not in self.views:
            frame_path = self.root / (key + ".parquet")
            frame.to_parquet(frame_path)
            size = frame_path.stat().st_size
            if sequence is not None:
                sequence_path = self.root / (key + ".npy")
                np.save(sequence_path, sequence, allow_pickle=False)
                size += sequence_path.stat().st_size
            self.views[key] = MaterializedFeatures(
                key, frame_sha, sequence_sha, tuple(frame.columns), tuple(map(str, frame.dtypes)), len(frame), size,
            )
            self.bytes += size
        return HistoricalModelRequest(
            prepared.workspace, prepared.model_path, prepared.model_namespace, prepared.model_kind, self.views[key],
        )

    def _load(self, view: MaterializedFeatures) -> tuple[pd.DataFrame, np.ndarray | None]:
        frame = pd.read_parquet(self.root / (view.key + ".parquet"))
        if frame_identity(frame) != view.frame_sha256 or len(frame) != view.rows:
            raise ValueError("historical feature artifact does not match its materialized content")
        sequence = None
        if view.sequence_sha256 is not None:
            sequence = np.load(self.root / (view.key + ".npy"), allow_pickle=False)
            if _sequence_sha256(sequence) != view.sequence_sha256:
                raise ValueError("historical sequence artifact does not match its materialized content")
        return frame, sequence

    def score(
        self, requests: dict[int, HistoricalModelRequest], *, resources: InferenceResourceSession, temp_root: Path,
    ) -> Iterator[tuple[int, pd.DataFrame, float]]:
        groups = defaultdict(list)
        for ordinal, request in requests.items():
            view = request.features
            key = (request.workspace, request.model_path, request.namespace, request.model_kind, view.columns, view.dtypes)
            groups[key].append((ordinal, view))
        remaining = Counter(request.features.key for request in requests.values())
        decoded = OrderedDict()
        retained = 0
        budget = 64 * 1024**2

        def load(view):
            nonlocal retained
            remaining[view.key] -= 1
            cached = decoded.pop(view.key, None)
            if cached is not None:
                if remaining[view.key]:
                    decoded[view.key] = cached
                else:
                    retained -= cached[2]
                frame, sequence, _ = cached
                return frame.copy(deep=True), None if sequence is None else sequence.copy()
            frame, sequence = self._load(view)
            if remaining[view.key]:
                size = int(frame.memory_usage(index=True, deep=True).sum()) + (0 if sequence is None else sequence.nbytes)
                if size <= budget:
                    while retained + size > budget:
                        _, (_, _, dropped) = decoded.popitem(last=False)
                        retained -= dropped
                    decoded[view.key] = (frame, sequence, size)
                    retained += size
                    return frame.copy(deep=True), None if sequence is None else sequence.copy()
            return frame, sequence

        for (workspace, model_path, namespace, kind, _, _), entries in groups.items():
            with inference_temporary_environment(temp_root), frozen_model_code_environment(workspace):
                model, model_kind, inner, _ = resources.model(
                    path=model_path, namespace=namespace, loader=load_model_from_pkl,
                )
                if kind != model_kind:
                    raise ValueError("prepared feature model kind differs from the frozen scorer")
                if kind == "lgb" and len(entries) > 1:
                    # The same booster scores independent rows. Keep request
                    # partitions for recurrent and custom models, whose batch
                    # boundaries can be part of their numerical contract.
                    for first in range(0, len(entries), 16):
                        started = perf_counter()
                        chunk = entries[first:first + 16]
                        frames = [load(view)[0] for _, view in chunk]
                        panel = pd.concat(frames, axis=0)
                        scored = _build_score_frame_for_scored_features(panel, predict_scores(model, inner, kind, panel))
                        seconds = (perf_counter() - started) / len(chunk)
                        offset = 0
                        for (ordinal, _), frame in zip(chunk, frames):
                            yield ordinal, scored.iloc[offset:offset + len(frame)], seconds
                            offset += len(frame)
                    continue
                for ordinal, view in entries:
                    started = perf_counter()
                    frame, sequence = load(view)
                    scores = (predict_scores(model, inner, kind, frame, sequence_data=sequence)
                              if sequence is not None else predict_scores(model, inner, kind, frame))
                    yield ordinal, _build_score_frame_for_scored_features(frame, scores), perf_counter() - started
