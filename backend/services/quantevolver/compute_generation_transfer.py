"""Streaming receipt-bound transfer. No tar extraction or shared-filesystem assumption."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import tempfile
import uuid

from .native_custom_host import require_controller

CHUNK = 1024**2
MAX_HEADER = 8 * CHUNK


def file_sha256(source):
    checksum = hashlib.sha256()
    while block := source.read(CHUNK):
        checksum.update(block)
    return checksum.hexdigest()


def path_key(name):
    if not isinstance(name, str) or len(name) > 512:
        raise ValueError("invalid_artifact_name")
    path = PurePosixPath(name)
    if (not path.parts or path.is_absolute() or path.as_posix() != name
            or any(p in (".", "..") or p.endswith((" ", ".")) or ":" in p or "\\" in p
                   or any(ord(c) < 32 or c in '<>"|?*' for c in p) for p in path.parts)):
        raise ValueError("invalid_artifact_name")
    return path


def send_generation(root, identity, stream):
    """Run on the producer. This sends exactly one immutable generation, never current.json."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError("generation_unavailable")
    inventory = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError("nonregular_artifact")
        if path.is_file():
            key = path_key(path.relative_to(root).as_posix())
            with path.open("rb") as source:
                inventory.append([str(key), path.stat().st_size, file_sha256(source)])
    if not inventory:
        raise ValueError("generation_empty")
    header = json.dumps(dict(schema=1, identity=identity, files=inventory), sort_keys=True,
                        allow_nan=False, separators=(",", ":")).encode() + b"\n"
    if len(header) > MAX_HEADER:
        raise ValueError("generation_inventory_too_large")
    stream.write(header)
    for key, _, _ in inventory:
        path = root / key
        with path.open("rb") as source:
            shutil.copyfileobj(source, stream, CHUNK)
    return hashlib.sha256(header).hexdigest()


def receive_generation(stream, expected_sha256, expected, base, *, max_bytes, verify, publish):
    """Caller owns the batch lock. Commit only a verified immutable directory on the destination volume."""
    header = stream.readline(MAX_HEADER + 1)
    if len(header) > MAX_HEADER or hashlib.sha256(header).hexdigest() != expected_sha256:
        raise ValueError("generation_receipt_mismatch")
    manifest = json.loads(header)
    if manifest["schema"] != 1 or manifest["identity"] != expected or not manifest["files"]:
        raise ValueError("generation_identity_changed")
    version = expected["version"]
    if not isinstance(version, str) or uuid.UUID(version).hex != version:
        raise ValueError("generation_invalid")
    total = 0
    seen = set()
    for key, size, checksum in manifest["files"]:
        folded = str(path_key(key)).casefold()
        if folded in seen or type(size) is not int or size < 0 or not re.fullmatch("[a-f0-9]{64}", checksum):
            raise ValueError("invalid_artifact_inventory")
        seen.add(folded)
        total += size
    if total > max_bytes or shutil.disk_usage(base).free < total:
        raise ValueError("generation_capacity_insufficient")
    require_controller()
    with tempfile.TemporaryDirectory(dir=base, prefix=".transfer-") as stage:
        incoming = Path(stage) / version
        incoming.mkdir()
        for key, size, checksum in manifest["files"]:
            path = incoming / key
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as out:
                remaining = size
                while remaining:
                    block = stream.read(min(remaining, CHUNK))
                    if not block:
                        raise EOFError("generation_stream_interrupted")
                    out.write(block)
                    remaining -= len(block)
                out.flush()
                os.fsync(out.fileno())
            with path.open("rb") as reread:
                if file_sha256(reread) != checksum:
                    raise ValueError("generation_content_mismatch")
        if stream.read(1):
            raise ValueError("unexpected_generation_bytes")
        verify(incoming)
        require_controller()
        target = base / version
        if target.exists():
            raise FileExistsError("generation_already_staged")
        incoming.rename(target)
        publish(target)
    return dict(version=version, bytes=total, files=len(seen), sha256=expected_sha256)


def import_publication(stream, checksum, payload, *, max_bytes):
    """Install the producer generation only after normal D02 file and metric readback."""
    from .factor_compute_preflight import generation_root, published_root, publish_generation, verify_publication
    from .monthly_factor_plan import digest
    from .task_runtime_probe import verify_replica

    plan = payload["monthly_binding"]
    base = generation_root(plan)
    version = payload["version"]
    if uuid.UUID(version).hex != version or not re.fullmatch("[a-f0-9]{64}", plan["binding_digest"]):
        raise ValueError("invalid_publication_address")
    identity = dict(binding_digest=plan["binding_digest"], version=version,
                    task_id=payload["task_id"], logical_binding_digest=payload["logical_binding_digest"])
    previous = published_root(plan)
    if (previous.parent.name if previous else None) != payload["cache_generation"]:
        raise ValueError("stale_generation_base")

    def verify(folder):
        values = folder / "factor_values"
        meta = json.loads((values / "_meta.json").read_bytes())
        receipt = json.loads((folder / "published.json").read_bytes())
        if (receipt["previous"] != payload["cache_generation"] or receipt["version"] != version
                or receipt["meta_sha256"] != digest(meta) or meta["producer_attempt"] != payload["task_id"]
                or meta["producer_generation"] != version or meta["logical_roster"] != payload["logical_roster"]
                or meta["logical_binding_digest"] != identity["logical_binding_digest"]
                or set(meta["factors"]) != {v[0] for v in payload["logical_roster"].values()}):
            raise ValueError("publication_attempt_mismatch")
        from .factor_identity import verify_metric_contract
        from .factor_compute_preflight import valid_metrics
        if any(not isinstance(v, list) or len(v) != 2 or not isinstance(v[0], str)
               or len(path_key(v[0]).parts) != 1 for v in payload["logical_roster"].values()):
            raise ValueError("unsafe_factor_name")
        verify_metric_contract(plan, meta, marker=receipt, requested=payload["logical_roster"])
        for name, entry in meta["factors"].items():
            if Path(name).name != name or not valid_metrics(values, name, entry, verify_file=True):
                raise ValueError("metric_readback_failed")

    def promote(folder):
        values = folder / "factor_values"
        verify_publication(plan, values, requested=payload["logical_roster"], verify_files=True)
        publish_generation(plan, values, previous)
        if published_root(plan) != values:
            raise ValueError("generation_pointer_changed")
        verify_replica(base.parent.parent, folder.relative_to(base.parent.parent) / "published.json")

    return receive_generation(stream, checksum, identity, base, max_bytes=max_bytes, verify=verify, publish=promote)
