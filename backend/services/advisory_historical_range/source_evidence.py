"""Immutable, batch-owned input capture evidence for historical scores."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path
import tempfile

from .input_source_plan import SourcePlanError, _sha

_DIRECTORY = "input-captures"
_SCHEMA = "historical_input_capture_ref_v1"


def _evidence_path(node_root: Path, digest: str) -> Path:
    if not isinstance(digest, str) or not _sha(digest):
        raise SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID")
    root = node_root.resolve()
    path = (root / _DIRECTORY / (digest + ".json.gz")).resolve()
    if not path.is_relative_to(root) or path.parent != root / _DIRECTORY:
        raise SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID")
    return path


def _verify_bytes(path: Path, digest: str) -> bytes:
    try:
        data = gzip.decompress(path.read_bytes())
    except (OSError, EOFError) as exc:
        raise SourcePlanError("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", owner="Data") from exc
    if hashlib.sha256(data).hexdigest() != digest:
        raise SourcePlanError("SOURCE_CAPTURE_ARTIFACT_CHANGED", owner="Data")
    return data


def compact_input_capture(node_root: Path, input_context: dict) -> None:
    capture = input_context.get("input_capture")
    if not isinstance(capture, dict) or not capture.get("partition_refs"):
        return
    data = json.dumps(capture, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256(data).hexdigest()
    path = _evidence_path(node_root, digest)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix=".capture-", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(gzip.compress(data, compresslevel=3, mtime=0))
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, path)  # immutable create-if-absent on the shared X filesystem
            except FileExistsError:
                pass
        finally:
            temporary.unlink(missing_ok=True)
    _verify_bytes(path, digest)
    input_context["input_capture"] = {
        **{key: value for key, value in capture.items() if key != "partition_refs"},
        "partition_refs_artifact": {"schema_version": _SCHEMA, "capture_sha256": digest},
    }


def read_input_capture(node_root: Path, input_context: dict) -> dict | None:
    """Validate and reconstruct the full native capture, including legacy captures."""
    capture = input_context.get("input_capture")
    reference = capture.get("partition_refs_artifact") if isinstance(capture, dict) else None
    if reference is None:
        return capture
    if (not isinstance(reference, dict) or reference.get("schema_version") != _SCHEMA
            or set(reference) != {"schema_version", "capture_sha256"} or "partition_refs" in capture):
        raise SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID")
    digest = reference["capture_sha256"]
    full = json.loads(_verify_bytes(_evidence_path(node_root, digest), digest))
    if (not isinstance(full, dict) or not isinstance(full.get("partition_refs"), list)
            or {key: value for key, value in full.items() if key != "partition_refs"} !=
               {key: value for key, value in capture.items() if key != "partition_refs_artifact"}):
        raise SourcePlanError("SOURCE_CAPTURE_ARTIFACT_CHANGED", owner="Data")
    return full
