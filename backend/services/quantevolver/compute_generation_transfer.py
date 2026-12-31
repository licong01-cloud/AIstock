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
    if not isinstance(name, str) or len(name) > 512 or name.startswith(("/", "\\")):
        raise ValueError("invalid_artifact_name")
    path = PurePosixPath(name)
    if (not path.parts or path.is_absolute() or path.as_posix() != name
            or any(re.fullmatch(r"(?i)(con|aux|prn|nul|com[0-9]|lpt[0-9])", p.split(".")[0]) for p in path.parts)
            or any(p in (".", "..") or p.endswith((" ", ".")) or ":" in p or "\\" in p
                   or any(ord(c) < 32 or c in '<>"|?*' for c in p) for p in path.parts)):
        raise ValueError("invalid_artifact_name")
    return path


def send_generation(root, identity, stream, *, attempt=None):
    """Run on the producer. This sends exactly one immutable generation, never current.json."""
    if root.is_symlink() or not root.is_dir() or root.resolve() != root.absolute():
        raise ValueError("generation_unavailable")
    inventory = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError("nonregular_artifact")
        if path.is_file():
            key = path_key(path.relative_to(root).as_posix())
            with path.open("rb") as source:
                inventory.append([str(key), path.stat().st_size, file_sha256(source)])
    if attempt is not None:
        if not attempt.is_file() or attempt.is_symlink() or attempt.resolve() != attempt.absolute():
            raise ValueError("attempt_file_missing")
        with attempt.open("rb") as source:
            inventory.append(["controller_attempt.json", attempt.stat().st_size, file_sha256(source)])
    if not inventory:
        raise ValueError("generation_empty")
    header = json.dumps(dict(schema=1, identity=identity, files=inventory), sort_keys=True,
                        allow_nan=False, separators=(",", ":")).encode() + b"\n"
    if len(header) > MAX_HEADER:
        raise ValueError("generation_inventory_too_large")
    stream.write(header)
    for key, _, _ in inventory:
        path = attempt if attempt is not None and key == "controller_attempt.json" else root / key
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
    if (type(max_bytes) is not int or max_bytes < 0 or total > max_bytes
            or base.is_symlink() or base.resolve() != base.absolute()
            or shutil.disk_usage(base).free < total):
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
            # Reconnection after a crash between immutable rename and pointer CAS
            # is idempotent only if every sealed file is identical.
            if not expected.get("logical_binding_digest") or target.is_symlink():
                raise FileExistsError("generation_already_staged")
            for key, size, checksum in manifest["files"]:
                item = target / key
                if item.resolve() != item.absolute() or item.stat().st_size != size:
                    raise ValueError("existing_generation_changed")
                with item.open("rb") as saved:
                    if file_sha256(saved) != checksum:
                        raise ValueError("existing_generation_changed")
            verify(target)
        else:
            incoming.rename(target)
        publish(target)
    return dict(version=version, bytes=total, files=len(seen), sha256=expected_sha256)


def import_publication(stream, checksum, payload, result, *, max_bytes):
    """Install a cold producer generation after the same D02 checks, before pointer promotion."""
    from .factor_compute_preflight import (
        attempt_path, generation_root, published_root, publish_generation, valid_metrics, verify_publication,
    )
    from .factor_identity import verify_metric_contract, version_hex
    from .monthly_factor_plan import digest
    from .task_runtime_probe import verify_replica

    plan = payload["monthly_binding"]
    version = version_hex(result["published_generation"])
    if (not re.fullmatch("[a-f0-9]{64}", plan["binding_digest"])
            or not payload.get("logical_roster") or result.get("success") is not True
            or payload["task_id"] != result["worker_task_id"] or version_hex(result["calc_batch_id"]) != version
            or payload["logical_binding_digest"] != result["logical_binding_digest"]):
        raise ValueError("invalid_publication_address")
    identity = dict(binding_digest=plan["binding_digest"], version=version,
                    task_id=payload["task_id"], logical_binding_digest=payload["logical_binding_digest"])
    if (not isinstance(payload["task_id"], str) or not payload["task_id"]
            or result.get("execution_binding_digest", plan["binding_digest"]) != plan["binding_digest"]
            or result["binding_digest"] != plan["binding_digest"] or result["cache_generation"] != version):
        raise ValueError("invalid_worker_publication")
    require_controller()
    base = generation_root(plan)
    base.mkdir(parents=True, exist_ok=True)
    previous = published_root(plan)
    if previous and previous.parent.name == version:
        from .factor_compute_preflight import metric_publication_expectation, verify_terminal_publication

        verify_publication(plan, previous, requested=payload["logical_roster"], verify_files=True)
        verify_terminal_publication(metric_publication_expectation(payload), result)
        return dict(version=version, recovery="verified_controller_readback")
    if (previous.parent.name if previous else None) != payload.get("cache_generation"):
        raise ValueError("stale_generation_base")

    def verify(folder):
        values = folder / "factor_values"
        meta = json.loads((values / "_meta.json").read_bytes())
        receipt = json.loads((folder / "published.json").read_bytes())
        attempt = json.loads((folder / "controller_attempt.json").read_bytes())
        if (attempt["task_id"] != payload["task_id"] or attempt["version"] != version or attempt["failed"]
                or attempt["base"] != payload.get("cache_generation")
                or attempt["logical_roster"] != payload["logical_roster"]
                or attempt["logical_binding_digest"] != payload["logical_binding_digest"]
                or attempt["host_runtime_binding"] != payload["host_runtime_binding"]
                or attempt["publication_meta_sha256"] != receipt["meta_sha256"]
                or attempt["publish_only"] != sorted(payload["factor_names"])
                or receipt["previous"] != payload.get("cache_generation") or receipt["version"] != version
                or receipt["meta_sha256"] != digest(meta) or meta["producer_attempt"] != payload["task_id"]
                or meta["producer_generation"] != version or meta["logical_roster"] != payload["logical_roster"]
                or meta["logical_binding_digest"] != identity["logical_binding_digest"]
                or meta["host_runtime_binding"] != payload["host_runtime_binding"]
                or set(meta["factors"]) != {item[0] for item in payload["logical_roster"].values()}):
            raise ValueError("publication_attempt_mismatch")
        if any(not isinstance(v, list) or len(v) != 2 or not isinstance(v[0], str)
               or len(path_key(v[0]).parts) != 1 for v in payload["logical_roster"].values()):
            raise ValueError("unsafe_factor_name")
        verify_metric_contract(plan, meta, marker=receipt, requested=payload["logical_roster"])
        for name, entry in meta["factors"].items():
            if not valid_metrics(values, name, entry, verify_file=True):
                raise ValueError("metric_readback_failed")

    def promote(folder):
        values = folder / "factor_values"
        verify_publication(plan, values, requested=payload["logical_roster"], verify_files=True)
        marker = attempt_path(plan, payload["task_id"])
        receipt = (folder / "controller_attempt.json").read_bytes()
        if marker.exists():
            if marker.read_bytes() != receipt:
                raise ValueError("controller_attempt_already_claimed")
        else:
            with marker.open("xb") as handle:
                handle.write(receipt)
                handle.flush()
                os.fsync(handle.fileno())
        publish_generation(plan, values, previous)
        if published_root(plan) != values:
            raise ValueError("generation_pointer_changed")
        verify_replica(base.parent.parent, folder.relative_to(base.parent.parent) / "published.json")

    return receive_generation(stream, checksum, identity, base, max_bytes=max_bytes, verify=verify, publish=promote)


def export_monthly(producer, binding, version, worker, logical, stream):
    """Export a single controller-addressed producer version over the pinned operator SSH session."""
    from .factor_compute_preflight import attempt_path
    from .task_runtime_probe import verify_replica
    from .monthly_factor_plan import digest

    if (not re.fullmatch("[a-f0-9]{64}", binding) or not re.fullmatch("[a-f0-9]{64}", logical)
            or uuid.UUID(version).hex != version or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,180}", worker)):
        raise ValueError("invalid_producer_address")
    base = producer / "monthly" / binding
    folder = base / version
    verify_replica(producer, folder.relative_to(producer) / "published.json")
    marker = base / ("attempt-" + digest(worker) + ".json")
    attempt = json.loads(marker.read_bytes())
    if (marker.name != attempt_path(dict(binding_digest=binding), worker).name or attempt["version"] != version
            or attempt["task_id"] != worker or attempt["logical_binding_digest"] != logical):
        raise ValueError("unverified_producer_attempt")
    return send_generation(folder, dict(binding_digest=binding, version=version, task_id=worker,
                                        logical_binding_digest=logical), stream, attempt=marker)


def pull_completed_monthly(config, result):
    """Fetch successful cold monthly results on an authenticated connection, before job acceptance."""
    import shlex
    import subprocess
    from .native_custom_host import release_root
    from .task_admission import REMOTE, _node1_ssh, node_runtime_settings

    if isinstance(config, str):
        config = json.loads(config)
    payload = config["payload"]
    plan = payload["monthly_binding"]
    if (config["dataset_binding"] != plan["dataset_binding"] or config["dataset_binding"]["node_id"] != REMOTE
            or not payload.get("logical_binding_digest") or result["worker_task_id"] != payload["task_id"]
            or result.get("success") is not True or payload.get("source_cache")):
        raise ValueError("untrusted_publication_request")
    settings = node_runtime_settings()
    root, manifest = release_root(settings)
    request = dict(binding=plan["binding_digest"], version=result["published_generation"],
                   worker=payload["task_id"], logical=payload["logical_binding_digest"])
    require_controller()
    bootstrap = Path(__file__).with_name("task_runtime_probe.py").read_text()
    # Never import the remote checkout before measuring its bytes. Load the pinned
    # controller probe from stdin and keep stdout exclusively for framed artifact data.
    remote = """
import sys, json
from pathlib import Path
spec=json.loads(sys.stdin.buffer.readline())
root=Path(spec['release'])
scope={'__name__':'pinned_probe','__package__':None}
exec(compile(sys.stdin.buffer.read(),'<pinned_probe>','exec'),scope)
scope['verify_checkout'](root,spec['manifest'])
sys.path.insert(0,str(root))
wire=sys.stdout.buffer
sys.stdout=sys.stderr
from backend.services.quantevolver.compute_generation_transfer import export_monthly
from backend.services.quantevolver.native_custom_host import native_cache_root
receipt=export_monthly(native_cache_root(root),stream=wire,**spec['address'])
wire.flush()
print(receipt,file=sys.stderr)
"""
    cmd, env = _node1_ssh(settings.node1_host, "exec " + shlex.join(
        [settings.node1_python, "-I", "-B", "-c", remote]))
    # Stream to an isolated spool. Validate transport completion and the receipt before publication.
    body = json.dumps(dict(release=root, manifest=manifest, address=request)).encode() + b"\n" + bootstrap.encode()
    from .factor_compute_preflight import generation_root

    base = generation_root(plan)
    base.mkdir(parents=True, exist_ok=True)
    if base.resolve() != base.absolute() or base.is_symlink():
        raise ValueError("unsafe_controller_namespace")
    with tempfile.TemporaryFile(dir=base) as spool:
        result_ssh = subprocess.run(cmd, env=env, input=body, stdout=spool, stderr=subprocess.PIPE, timeout=3600)
        if result_ssh.returncode or not re.fullmatch(b"[0-9a-f]{64}", result_ssh.stderr.strip()):
            raise ValueError("generation_transfer_interrupted")
        spool.seek(0)
        return import_publication(spool, result_ssh.stderr.strip().decode(), payload, result, max_bytes=512 * 1024**3)
