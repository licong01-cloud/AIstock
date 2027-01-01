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
DISK_RESERVE = 4 * 1024**3
MAX_TRANSFER = 512 * 1024**3


def require_disk(base, additional):
    if shutil.disk_usage(base).free < DISK_RESERVE + additional:
        raise ValueError("generation_capacity_insufficient")


def spool_generation(source, spool, base, *, max_bytes):
    """Budget both the growing spool and its future staged copy on this volume."""
    require_disk(base, 1)
    header = source.readline(MAX_HEADER + 1)
    if not header.endswith(b"\n") or len(header) > MAX_HEADER:
        raise ValueError("invalid_generation_header")
    inventory = json.loads(header)["files"]
    if not inventory or any(type(size) is not int or size < 0 for _, size, _ in inventory):
        raise ValueError("invalid_artifact_inventory")
    declared = sum(size for _, size, _ in inventory)
    if declared > max_bytes:
        raise ValueError("generation_capacity_insufficient")
    require_disk(base, len(header) + 2 * declared)
    spool.write(header)
    remaining = declared
    while remaining:
        block = source.read(min(remaining, CHUNK))
        if not block:
            raise EOFError("generation_stream_interrupted")
        require_disk(base, remaining + declared)
        spool.write(block)
        remaining -= len(block)
    if source.read(1):
        raise ValueError("unexpected_generation_bytes")
    spool.flush()
    require_disk(base, declared)
    spool.seek(0)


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
            or shutil.disk_usage(base).free < total + DISK_RESERVE):
        raise ValueError("generation_capacity_insufficient")
    require_controller()
    outstanding = total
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
                    require_disk(base, outstanding)
                    out.write(block)
                    outstanding -= len(block)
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


def _install_attempt(path, folder):
    """An interrupted transfer can only reconnect to the same sealed attempt."""
    receipt = (folder / "controller_attempt.json").read_bytes()
    if path.exists():
        if path.read_bytes() != receipt:
            raise ValueError("controller_attempt_already_claimed")
    else:
        with path.open("xb") as handle:
            handle.write(receipt)
            handle.flush()
            os.fsync(handle.fileno())


def _import_parked(stream, checksum, payload, result, identity, base, previous, max_bytes, *, expected):
    from .factor_compute_preflight import (
        attempt_path, publication_lock, published_root, valid_metrics, verify_metric_coverage, write_index,
    )
    from .factor_identity import verify_metric_contract
    from .monthly_factor_plan import digest, preview

    plan = payload["monthly_binding"]
    worker = payload["task_id"]
    version = identity["version"]
    parent = previous.parent.name if previous else None
    roster = payload["logical_roster"]
    failed = sorted(result["retry_factor_names"])
    names = {v[0] for v in roster.values()}
    if (not failed or len(failed) != len(set(failed)) or not set(failed) < set(payload["factor_names"])
            or parent != payload.get("cache_generation") or result.get("status") != "failed"):
        raise ValueError("invalid_partial_delta")

    def verify(folder):
        root = folder / "factor_values"
        meta = json.loads((root / "_meta.json").read_bytes())
        marker = json.loads((folder / "controller_attempt.json").read_bytes())
        if ((folder / "published.json").exists() or (folder / "current.json").exists()
                or json.loads((folder / "base.json").read_bytes()) != parent
                or marker["base"] != parent or marker["version"] != version or marker["task_id"] != worker
                or marker.get("publish_only") or marker["meta_sha256"] != digest(meta)
                or meta["producer_attempt"] != worker or meta["producer_generation"] != version
                or meta["frozen_identity"] != preview(plan) or set(meta["factors"]) != names
                or any(marker[k] != payload[k] or meta[k] != payload[k] for k in (
                    "logical_roster", "logical_binding_digest", "host_runtime_binding"))
                or sorted(marker["failed"]) != failed
                or {n: v for n, v in meta["factors"].items() if v["status"] == "error"} != marker["failed"]):
            raise ValueError("invalid_partial_receipt")
        verify_metric_contract(plan, meta, marker=marker, requested=roster, published=False)
        verify_metric_coverage(meta, expected, worker, version, roster, failed=failed)
        for key, (name, sha) in roster.items():
            entry = meta["factors"][name]
            if (len(path_key(name).parts) != 1
                    or ("code_hash" in entry and entry["code_hash"] != sha[:16])
                    or entry.get("factor_id", key) != key
                    or (name not in failed and (entry["status"] != "ok"
                        or not valid_metrics(root, name, entry, verify_file=True)))):
                raise ValueError("invalid_partial_metrics")
        _verify_retained(payload, meta, failed)

    def install(folder):
        marker = json.loads((folder / "controller_attempt.json").read_bytes())
        with publication_lock(base):
            if published_root(plan) != previous:
                raise ValueError("stale_generation_base")
            _install_attempt(attempt_path(plan, worker), folder)
            write_index(base / "incomplete.json", marker)

    return receive_generation(stream, checksum, identity, base, max_bytes=max_bytes, verify=verify, publish=install)


def _verify_retained(payload, meta, failed):
    from .factor_identity import cache_plan, inspect_source

    proof = payload.get("source_cache")
    if not proof:
        return
    plan = payload["monthly_binding"]
    cache_plan(payload, verify_files=False)
    _, _, source = inspect_source(plan, proof, payload["logical_roster"])
    prior = json.loads((source / "_meta.json").read_bytes())
    if not set(failed) <= set(proof["failed"]):
        raise ValueError("invalid_retry_delta")
    for name, entry in prior["factors"].items():
        if name not in proof["failed"] and meta["factors"].get(name) != entry:
            raise ValueError("retained_factor_changed")


def import_publication(stream, checksum, payload, result, *, max_bytes):
    """Install a sealed publication or a non-public partial attempt."""
    from .factor_compute_preflight import (
        attempt_path, generation_root, metric_publication_expectation, published_root, publish_generation,
        valid_metrics, verify_metric_coverage, verify_metric_result, verify_publication,
    )
    from .factor_identity import verify_identity, verify_metric_contract, version_hex
    from .monthly_factor_plan import digest
    from .task_runtime_probe import verify_replica

    plan = payload["monthly_binding"]
    partial = result.get("success") is False and result.get("parked") is True
    if partial and payload.get("host_continuation"):
        raise ValueError("continuation_incomplete")
    version = version_hex(result["cache_generation"] if partial else result["published_generation"])
    verify_identity(plan, payload)
    expected = metric_publication_expectation(payload)
    verify_metric_result(expected, result, version, strict=True)
    if (result.get("recovery") or (partial and result.get("published_generation"))
            or not re.fullmatch("[a-f0-9]{64}", plan["binding_digest"])
            or (not partial and (result.get("success") is not True or result.get("parked")
                                 or result["published_generation"] != version))):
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
    if partial:
        return _import_parked(stream, checksum, payload, result, identity, base, previous, max_bytes,
                              expected=expected)
    if previous and previous.parent.name == version:
        from .factor_compute_preflight import verify_terminal_publication

        if payload.get("host_continuation"):
            verify_recovery_history(previous.parent, payload)

        verify_publication(plan, previous, requested=payload["logical_roster"], verify_files=True)
        verify_terminal_publication(expected, result)
        return dict(version=version, recovery="verified_controller_readback")
    if (previous.parent.name if previous else None) != payload.get("cache_generation"):
        raise ValueError("stale_generation_base")

    def verify(folder):
        if payload.get("host_continuation"):
            verify_recovery_history(folder, payload)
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
        _verify_retained(payload, meta, [])
        verify_metric_contract(plan, meta, marker=receipt, requested=payload["logical_roster"])
        verify_metric_coverage(meta, expected, payload["task_id"], version, payload["logical_roster"])
        for name, entry in meta["factors"].items():
            if not valid_metrics(values, name, entry, verify_file=True):
                raise ValueError("metric_readback_failed")

    def promote(folder):
        values = folder / "factor_values"
        verify_publication(plan, values, requested=payload["logical_roster"], verify_files=True)
        _install_attempt(attempt_path(plan, payload["task_id"]), folder)
        publish_generation(plan, values, previous)
        if published_root(plan) != values:
            raise ValueError("generation_pointer_changed")
        verify_replica(base.parent.parent, folder.relative_to(base.parent.parent) / "published.json")

    return receive_generation(stream, checksum, identity, base, max_bytes=max_bytes, verify=verify, publish=promote)


def export_monthly(producer, binding, version, worker, logical, stream, *, partial=False):
    """Export a single controller-addressed producer version over the pinned operator SSH session."""
    from .factor_compute_preflight import attempt_path
    from .task_runtime_probe import verify_replica
    from .monthly_factor_plan import digest

    if (not re.fullmatch("[a-f0-9]{64}", binding) or not re.fullmatch("[a-f0-9]{64}", logical)
            or uuid.UUID(version).hex != version or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,180}", worker)):
        raise ValueError("invalid_producer_address")
    base = producer / "monthly" / binding
    folder = base / version
    if not partial:
        verify_replica(producer, folder.relative_to(producer) / "published.json")
    marker = base / ("attempt-" + digest(worker) + ".json")
    attempt = json.loads(marker.read_bytes())
    if partial:
        if not attempt.get("failed") or (folder / "published.json").exists():
            raise ValueError("invalid_parked_generation")
        verify_replica(producer, marker.relative_to(producer))
    if (marker.name != attempt_path(dict(binding_digest=binding), worker).name or attempt["version"] != version
            or attempt["task_id"] != worker or attempt["logical_binding_digest"] != logical):
        raise ValueError("unverified_producer_attempt")
    return send_generation(folder, dict(binding_digest=binding, version=version, task_id=worker,
                                        logical_binding_digest=logical), stream, attempt=marker)


def pull_completed_monthly(config, result):
    """Read back the submitted worker release before accepting its terminal receipt."""
    import shlex
    from .task_admission import _node1_ssh, node_runtime_settings

    settings = node_runtime_settings()
    command, body = monthly_export_command(settings, config, result)
    cmd, env = _node1_ssh(settings.node1_host, "exec " + shlex.join(command))
    return receive_monthly_command(cmd, env, body, config, result)


def monthly_export_command(settings, config, result):
    from .native_custom_host import pinned_release
    from .task_admission import REMOTE

    if isinstance(config, str):
        config = json.loads(config)
    payload = config["payload"]
    plan = payload["monthly_binding"]
    partial = result.get("success") is False and result.get("parked") is True
    source = payload.get("source_cache")
    if (config["dataset_binding"] != plan["dataset_binding"] or config["dataset_binding"]["node_id"] != REMOTE
            or not payload.get("logical_binding_digest") or result["worker_task_id"] != payload["task_id"]
            or (result.get("success") is not True and not partial)
            or (source and (not source.get("failed") or source["source_binding_digest"] != plan["binding_digest"]))):
        raise ValueError("untrusted_publication_request")
    root, manifest = pinned_release(settings, config["monthly_tools"])
    request = dict(binding=plan["binding_digest"], partial=partial,
                   version=result["cache_generation"] if partial else result["published_generation"],
                   worker=payload["task_id"], logical=payload["logical_binding_digest"])
    require_controller()
    bootstrap = Path(__file__).with_name("task_runtime_probe.py").read_text(encoding="utf-8")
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
    # Stream to an isolated spool. Validate transport completion and the receipt before publication.
    body = json.dumps(dict(release=root, manifest=manifest, address=request)).encode() + b"\n" + bootstrap.encode()
    return [settings.node1_python, "-I", "-B", "-c", remote], body


def receive_monthly_command(cmd, env, body, config, result):
    from concurrent.futures import ThreadPoolExecutor
    import subprocess

    from .factor_compute_preflight import generation_root

    if isinstance(config, str):
        config = json.loads(config)
    payload = config["payload"]
    require_controller()
    base = generation_root(payload["monthly_binding"])
    base.mkdir(parents=True, exist_ok=True)
    if base.resolve() != base.absolute() or base.is_symlink():
        raise ValueError("unsafe_controller_namespace")

    require_disk(base, 1)
    with tempfile.TemporaryFile(dir=base) as spool, ThreadPoolExecutor(max_workers=1) as pool:
        read_fd, write_fd = os.pipe()

        def run_transfer():
            with os.fdopen(write_fd, "wb") as sink:
                return subprocess.run(cmd, env=env, input=body, stdout=sink,
                                      stderr=subprocess.PIPE, timeout=3600)

        with os.fdopen(read_fd, "rb") as source:
            transfer = pool.submit(run_transfer)
            spool_generation(source, spool, base, max_bytes=MAX_TRANSFER)
        result_ssh = transfer.result()
        if result_ssh.returncode or not re.fullmatch(b"[0-9a-f]{64}", result_ssh.stderr.strip()):
            raise ValueError("generation_transfer_interrupted")
        return import_publication(spool, result_ssh.stderr.strip().decode(), payload, result, max_bytes=MAX_TRANSFER)


def empty_generation_bundle(original, *, staging=None):
    """Only the incident's null base, two predecessor claims and three checkpoints travel."""
    import base64
    from .factor_zero_base import inspect_chain

    root, proofs = inspect_chain(original, original["task_id"], staging=staging)
    folder = root.parent
    files = {}
    for path in folder.rglob("*"):
        if path.is_symlink():
            raise ValueError("unsafe_recovery_path")
        if path.is_file():
            data = path.read_bytes()
            files[path.relative_to(folder).as_posix()] = base64.b64encode(data).decode("ascii")
    if len(files) != 6 or sum(map(len, files.values())) > MAX_HEADER:
        raise ValueError("unexpected_recovery_extent")
    identity = json.dumps(files, sort_keys=True, separators=(",", ":")).encode()
    return dict(files=files, sha256=hashlib.sha256(identity).hexdigest(), proof=proofs[-1])


def install_empty_generation(payload, original):
    """Verify in a private directory, atomically install once, then reopen the final bytes."""
    import base64
    from .factor_compute_preflight import generation_root, published_root
    from .factor_zero_base import INCIDENT, _claim_name, _worker_key

    bundle = payload["host_continuation"]["bundle"]
    proof = payload["zero_base"]
    workers = [a["worker"] for a in proof["ancestors"]] + [proof["worker"]]
    expected = {"base.json", _claim_name(1), _claim_name(2)}
    expected.update(f"factor_values/checkpoints/{_worker_key(w)}.progress.json" for w in workers)
    if (set(bundle["files"]) != expected or bundle["proof"] != proof
            or sum(map(len, bundle["files"].values())) > MAX_HEADER or proof["version"] != INCIDENT["version"]):
        raise ValueError("invalid_original_staging")
    plan = payload["monthly_binding"]
    base = generation_root(plan)
    if base.is_symlink() or base.resolve() != base.absolute() or published_root(plan):
        raise ValueError("target_generation_conflict")
    base.parent.mkdir(parents=True, exist_ok=True)
    require_disk(base.parent, MAX_HEADER)
    with tempfile.TemporaryDirectory(dir=base.parent) as scratch:
        stage = Path(scratch)
        version = stage / INCIDENT["version"]
        (version / "factor_values/single").mkdir(parents=True)
        (version / "factor_values/checkpoints").mkdir()
        for name, encoded in bundle["files"].items():
            with (version / path_key(name)).open("xb") as stream:
                stream.write(base64.b64decode(encoded, validate=True))
        if empty_generation_bundle(original, staging=stage) != bundle:
            raise ValueError("target_stage_checksum_changed")
        base.mkdir(exist_ok=True)
        if any(base.iterdir()) or base.is_symlink():
            raise ValueError("target_generation_conflict")
        version.rename(base / INCIDENT["version"])
    if empty_generation_bundle(original, staging=base) != bundle or published_root(plan):
        raise ValueError("installed_generation_changed")
    return base / INCIDENT["version"] / "factor_values"


def verify_recovery_history(folder, payload):
    """The published producer must still contain the three original exits and this one successor."""
    import base64
    from .factor_zero_base import _claim_record, _claim_name

    evidence = payload["host_continuation"]["bundle"]
    for name, encoded in evidence["files"].items():
        path = folder / path_key(name)
        if path.is_symlink() or not path.is_file() or path.read_bytes() != base64.b64decode(encoded, validate=True):
            raise ValueError("historical_bytes_changed")
    claims = {p.name for p in folder.glob("recovery*.json")}
    if claims != {_claim_name(n) for n in range(1, 4)}:
        raise ValueError("unexpected_generation_claim")
    successor = json.loads((folder / _claim_name(3)).read_bytes())
    expected = _claim_record(payload["zero_base"], payload["resumed_from_task_id"], payload["task_id"])
    if successor != expected:
        raise ValueError("unexpected_generation_successor")
