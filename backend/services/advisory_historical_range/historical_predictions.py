"""Content-bound daily forecasts for historical consumers and the native QE runner."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import tempfile
from typing import Any

from .inference_session import inference_output_lease
from .selection_signal_kernel import SelectionSignalDayV1

DAY_SCHEMA = "historical_prediction_day_v1"
RANGE_SCHEMA = "historical_prediction_range_v1"


@dataclass(frozen=True)
class HistoricalScores:
    rows: tuple[tuple[str, float], ...]
    dtype: str


_capture: ContextVar[dict[tuple, HistoricalScores] | None] = ContextVar(
    "historical_prediction_score_capture", default=None,
)


@contextmanager
def capture_historical_scores(*, enabled: bool):
    """Keep full scores private to the historical owner that requested them."""
    token = _capture.set({} if enabled else None)
    try:
        yield
    finally:
        _capture.reset(token)


def historical_score_capture_enabled() -> bool:
    return _capture.get() is not None


def _artifact_key(artifact) -> tuple:
    return (artifact.package_id, artifact.manifest_sha256, artifact.trade_date,
            artifact.runtime_config_hash, artifact.artifact_input_context_hash)


def stage_historical_scores(artifact, scores: Iterable[tuple[str, float]], *, dtype: str = "float64") -> None:
    staged = _capture.get()
    if staged is not None:
        staged[_artifact_key(artifact)] = HistoricalScores(tuple(scores), dtype)


def historical_scores(artifact) -> HistoricalScores | None:
    staged = _capture.get()
    return staged.get(_artifact_key(artifact)) if staged is not None else None


def publish_prediction_day(
    *,
    root: Path,
    scope: str,
    run_id: str,
    plan_hash: str,
    clocks: SelectionSignalDayV1,
    artifact: Any,
    scores: HistoricalScores,
) -> dict[str, str]:
    """Publish an already verified native score set without touching economic state."""
    if artifact.trade_date != clocks.decision_date:
        raise ValueError("historical score artifact differs from its decision clock")
    context = artifact.metadata.get("artifact_input_context") or {}
    if context.get("score_trade_date", context.get("effective_trade_date")) != str(clocks.data_cutoff):
        raise ValueError("historical prediction has a different score cutoff")
    if scores.dtype not in {"float32", "float64"}:
        raise ValueError("historical prediction has unsupported score precision")
    instruments: dict[str, float] = {}
    for symbol, score in scores.rows:
        instrument = _qlib_instrument(symbol)
        if (instrument in instruments or isinstance(score, bool) or not isinstance(score, (int, float))
                or not math.isfinite(score)):
            raise ValueError("historical prediction contains a duplicate instrument or invalid score")
        instruments[instrument] = float(score)
    if len(instruments) < artifact.score_count or any(
        instruments.get(_qlib_instrument(row["symbol"])) != row["score"] for row in artifact.scores_json
    ):
        raise ValueError("historical prediction differs from the scores in its selection artifact")
    payload = {
        "schema_version": DAY_SCHEMA,
        "consumer_scope": scope,
        "run_id": run_id,
        "plan_hash": plan_hash,
        "clocks": clocks.to_dict(),
        "package_id": artifact.package_id,
        "manifest_sha256": artifact.manifest_sha256,
        "runtime_config_hash": artifact.runtime_config_hash,
        "source_revision_set_hash": artifact.source_revision_set_hash,
        "artifact_input_context_hash": artifact.artifact_input_context_hash,
        "scores": instruments,
        "score_dtype": scores.dtype,
    }
    content = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = sha256(content).hexdigest()
    relative = Path("historical-predictions") / digest[:2] / (digest + ".json")
    root = root.resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root / "historical-predictions"):
        raise ValueError("historical prediction artifact escaped its owner root")
    _publish_immutable(path, content)
    return {"path": relative.as_posix(), "sha256": digest, "decision_date": str(clocks.decision_date)}


def publish_prediction_range(
    *, root: Path, scope: str, run_id: str, plan_hash: str, package_id: str,
    manifest_sha256: str, decision_dates: tuple[date, ...], references: list[dict],
) -> dict[str, str]:
    """Seal the requested day's references without discovering another owner's outputs."""
    dates = [day.isoformat() for day in decision_dates]
    if not dates or dates != sorted(set(dates)) or [ref["decision_date"] for ref in references] != dates:
        raise ValueError("historical prediction range must include every requested day in order")
    payload = {
        "schema_version": RANGE_SCHEMA,
        "consumer_scope": scope,
        "run_id": run_id,
        "plan_hash": plan_hash,
        "package_id": package_id,
        "manifest_sha256": manifest_sha256,
        "decision_dates": dates,
        "days": references,
    }
    content = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = sha256(content).hexdigest()
    relative = Path("historical-predictions") / "ranges" / (digest + ".json")
    root = root.resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root / "historical-predictions"):
        raise ValueError("historical prediction range escaped its owner root")
    _publish_immutable(path, content)
    return {"path": relative.as_posix(), "sha256": digest}


def load_qe_prediction_range(*, root: Path, manifest_path: Path, expected_sha256: str):
    root = root.resolve()
    manifest_path = manifest_path.resolve()
    if not manifest_path.is_relative_to(root / "historical-predictions" / "ranges"):
        raise ValueError("historical prediction range manifest escaped its owner root")
    data = manifest_path.read_bytes()
    if sha256(data).hexdigest() != expected_sha256:
        raise ValueError("historical prediction range manifest hash mismatch")
    return build_qe_prediction_frame(root=root, manifest=json.loads(data))


def _publish_immutable(path: Path, content: bytes) -> None:
    with inference_output_lease(path):
        if path.exists():
            if path.read_bytes() != content:
                raise ValueError("content-addressed historical prediction is inconsistent")
            return
        staged = None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".prediction-", delete=False) as stream:
                staged = Path(stream.name)
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(staged, path)
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)


def build_qe_prediction_frame(*, root: Path, manifest: Mapping[str, Any]):
    """Verify a complete owner-pinned score range before exposing it to Qlib."""
    import pandas as pd

    if manifest.get("schema_version") != RANGE_SCHEMA:
        raise ValueError("unsupported historical prediction range")
    references = manifest.get("days")
    expected = manifest.get("decision_dates")
    if (not isinstance(expected, list) or not expected or any(not isinstance(day, str) for day in expected)
            or expected != sorted(set(expected))):
        raise ValueError("historical prediction requires an ordered unique date plan")
    if (not isinstance(references, list) or any(not isinstance(ref, Mapping) for ref in references)
            or [ref.get("decision_date") for ref in references] != expected):
        raise ValueError("historical prediction range is incomplete or out of order")
    bound = ("consumer_scope", "run_id", "plan_hash", "package_id", "manifest_sha256")
    if any(not isinstance(manifest.get(key), str) or not manifest[key] for key in bound):
        raise ValueError("historical prediction range lacks owner/package identity")
    rows = []
    root = root.resolve()
    score_dates = []
    score_dtype = None
    for ref in references:
        digest = ref.get("sha256")
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ValueError("historical prediction ref lacks a SHA-256")
        relative = Path("historical-predictions") / digest[:2] / (digest + ".json")
        path = (root / relative).resolve()
        if ref.get("path") != relative.as_posix() or not path.is_relative_to(root / "historical-predictions"):
            raise ValueError("historical prediction ref escaped its owner root or content path")
        data = path.read_bytes()
        if sha256(data).hexdigest() != digest:
            raise ValueError("historical prediction content hash mismatch")
        payload = json.loads(data)
        if (payload.get("schema_version") != DAY_SCHEMA or any(payload.get(key) != manifest.get(key) for key in bound)
                or payload["clocks"]["decision_date"] != ref["decision_date"]):
            raise ValueError("historical prediction day has a different owner/source/clock")
        clocks = SelectionSignalDayV1(**{key: date.fromisoformat(value) for key, value in payload["clocks"].items()})
        if score_dates and score_dates[-1] >= clocks.data_cutoff:
            raise ValueError("historical prediction range has overlapping or unordered score clocks")
        score_dates.append(clocks.data_cutoff)
        dtype = payload.get("score_dtype")
        if dtype not in {"float32", "float64"} or (score_dtype is not None and score_dtype != dtype):
            raise ValueError("historical prediction precision differs across dates")
        score_dtype = dtype
        for instrument, score in payload["scores"].items():
            if (re.fullmatch(r"(SH|SZ|BJ)[0-9]{6}", instrument) is None or isinstance(score, bool)
                    or not isinstance(score, (int, float)) or not math.isfinite(score)):
                raise ValueError("historical prediction contains an invalid score row")
            rows.append((pd.Timestamp(clocks.data_cutoff), instrument, float(score)))
    if not rows:
        raise ValueError("historical prediction range has no usable scoring rows")
    score = pd.DataFrame(rows, columns=["datetime", "instrument", "score"]).set_index(["datetime", "instrument"])
    if not score.index.is_unique:
        raise ValueError("historical prediction range has overlapping score clocks")
    return score.astype({"score": score_dtype}).sort_index()


def align_qe_prediction_instruments(prediction, label):
    """Translate known exchange-code spellings into the label's exact per-day keys."""
    import pandas as pd

    if not isinstance(label.index, pd.MultiIndex) or label.index.nlevels != 2:
        raise ValueError("historical QE replay requires a datetime/instrument label index")
    requested = set(prediction.index)
    native = {}
    for day, code in label.index:
        if not isinstance(code, str):
            continue
        suffix = re.fullmatch(r"([0-9]{6})[.](SH|SZ|BJ)", code)
        canonical = suffix[2] + suffix[1] if suffix is not None else code
        key = (day, canonical)
        if key not in requested:
            continue
        previous = native.setdefault(key, code)
        if previous != code:
            raise ValueError("QE dataset has ambiguous instrument aliases for the same trading day")
    aligned = prediction.copy(deep=False)
    aligned.index = pd.MultiIndex.from_tuples(
        [(day, native.get((day, code), code)) for day, code in prediction.index],
        names=prediction.index.names,
    )
    return aligned.sort_index()


def _qlib_instrument(symbol: str) -> str:
    matched = re.fullmatch(r"([0-9]{6})[.](SH|SZ|BJ)", symbol)
    if matched is None:
        raise ValueError("historical score uses an unsupported instrument identity")
    return matched[2] + matched[1]
