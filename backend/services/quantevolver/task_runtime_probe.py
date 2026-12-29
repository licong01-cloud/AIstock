"""Read-only, code-owned node observations for dispatch. No database access or job creation."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
CUSTOM = {"official_factor_full_compute": "official_evaluation", "official_evaluation": "official_evaluation",
          "correlation_compute": "correlation_compute"}


def code_digest(task):
    paths = ["services/quantevolver/task_runtime_probe.py"]
    if task in CUSTOM:
        paths.append(f"scripts/run_{CUSTOM[task]}_wsl.py")
        paths.extend(f"services/quantevolver/{name}.py" for name in (
            "factor_identity", "monthly_factor_plan", "factor_compute_preflight", "wsl_custom_compute",
            "official_factor_batch_compute_service", "factor_official_evaluation_service", "task_admission",
            "qe_eval_v2_metric_engine", "correlation_compute_service",
            "correlation_chunks", "factor_zero_base", "qe_wsl_workload_guard", "wsl_runtime_guard"))
    else:
        paths.append("services/quantevolver/config_composer.py")
    h = hashlib.sha256()
    for path in paths:
        data = (ROOT / "backend" / path).read_bytes().replace(b"\r\n", b"\n")
        h.update(hashlib.sha256(data).digest())
    return h.hexdigest()


def verify_replica(cache, relative):
    """An index copy alone is insufficient. Read the target worker's actual frozen bytes."""
    from .factor_compute_preflight import valid_metrics
    from .factor_identity import verify_metric_contract
    from .monthly_factor_plan import digest
    from uuid import UUID

    receipt = cache / relative
    data = receipt.read_bytes()
    marker = json.loads(data)
    version = UUID(marker["version"]).hex
    published = receipt.name == "published.json"
    base = receipt.parent.parent if published else receipt.parent
    root = base / version / "factor_values"
    current = base / "current.json"
    pointer = json.loads(current.read_bytes())["version"] if current.is_file() else None
    publish_only = bool(marker.get("publish_only")) and not published
    if pointer != (version if published else marker["base"]) and not (publish_only and pointer == version):
        raise ValueError("cache_generation_mismatch")
    meta = json.loads((root / "_meta.json").read_bytes())
    if (not meta.get("factors") or meta["frozen_identity"]["binding_digest"] != base.name
            or digest(meta) != marker.get("publication_meta_sha256" if publish_only else "meta_sha256")):
        raise ValueError("cache_index_mismatch")
    verify_metric_contract(meta["frozen_identity"], meta, marker=None if publish_only else marker,
                           published=published or publish_only)
    for name, entry in meta["factors"].items():
        if not published and name in marker.get("failed", {}):
            if (entry != marker["failed"][name] or entry.get("status") != "error"
                    or marker["task_id"] != meta.get("producer_attempt") or version != meta.get("producer_generation")):
                raise ValueError("resume_failure_mismatch")
            continue
        if (Path(name).name != name or entry.get("status") != "ok"
                or not valid_metrics(root, name, entry, verify_file=True)):
            raise ValueError("cache_readback_failed")
    return hashlib.sha256(data).hexdigest()


def isolation_reason(runtime, kind):
    """Take a read-only snapshot. reserve() still checks and claims under its own lock."""
    from . import qe_wsl_workload_guard as guard

    env = dict(os.environ, XDG_RUNTIME_DIR=str(runtime), DBUS_SESSION_BUS_ADDRESS=f"unix:path={runtime}/bus")
    state = runtime / "aistock-qe-memory"
    if state.is_symlink() or (state.exists() and state.stat().st_uid != os.getuid()):
        raise RuntimeError("unsafe lease directory")
    path = state / "leases.json"
    # The worker publishes leases by atomic replacement. Never create or amend the file.
    try:
        records = json.loads(path.read_bytes())
    except FileNotFoundError:
        records = {}
    records = guard.live_records(records, unit_reader=lambda name: guard.show_unit(name, env))
    parent = guard.show_unit(guard.SLICE, env)
    guard.validate_slice(parent)
    if not parent.get("ControlGroup"):
        raise RuntimeError("unknown slice control group")
    snapshot = guard.memory_snapshot(parent["ControlGroup"])
    policy = dict(schema=guard.SCHEMA, kind=kind, peak_bytes=guard.PEAK_BYTES[kind],
                  budget_bytes=guard.MEMORY_BYTES + guard.SWAP_BYTES,
                  resident_budget_bytes=guard.MEMORY_BYTES, swap_bytes=guard.SWAP_BYTES,
                  job_swap_bytes=guard.job_swap_bytes(kind))
    return guard.admission_reason(records, policy, snapshot)


def observe(request):
    task = request["task_type"]
    mem = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    result = dict(cpu_count=len(os.sched_getaffinity(0)),
                  memory_available_mb=int(mem["MemAvailable"].split()[0]) // 1024,
                  memory_total_mb=int(mem["MemTotal"].split()[0]) // 1024)
    if request.get("gpu"):
        try:
            output = subprocess.run(["nvidia-smi", "--query-gpu=memory.total,memory.free",
                                     "--format=csv,noheader,nounits"], capture_output=True,
                                    text=True, check=True, timeout=3)
            total, free = map(int, output.stdout.splitlines()[0].split(","))
            result.update(gpu_vram_mb=total, vram_free_mb=free)
        except (OSError, ValueError, IndexError, subprocess.SubprocessError):
            result["gpu_probe_error"] = "gpu_telemetry_unavailable"
    if task in CUSTOM:
        from .wsl_runtime_guard import is_wsl_runtime
        from . import qe_wsl_workload_guard as guard

        handler = ROOT / "backend/scripts" / f"run_{CUSTOM[task]}_wsl.py"
        result["handler_available"] = handler.is_file() and os.access(handler, os.R_OK)
        if not is_wsl_runtime():
            result["worker_error"] = "wsl_runtime_required"
        elif not shutil.which("systemd-run"):
            result["worker_error"] = "isolation_runner_unavailable"
        else:
            try:
                kind = "gpu" if request.get("gpu") else ("cpu" if task == "correlation_compute" else guard.OFFICIAL)
                reason = isolation_reason(Path(f"/run/user/{os.getuid()}"), kind)
                if reason:
                    result["worker_error"] = reason
                result["isolation_verified"] = reason is None
            except (RuntimeError, OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError, AttributeError):
                result["worker_error"] = "isolation_capacity_unverified"
        cache = ROOT / "rdagent_assets/factor_values"
        result.update(cache_path=str(cache), storage_writable=cache.is_dir() and os.access(cache, os.W_OK | os.X_OK))
        if cache.is_dir():
            stat = cache.stat()
            result["cache_stat"] = [stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns]
        if request.get("cache_ref"):
            relative = Path(request["cache_ref"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("invalid cache reference")
            try:
                result["readback_sha256"] = verify_replica(cache, relative)
            except (OSError, ValueError, TypeError, KeyError):
                result["cache_error"] = "target_cache_not_readable"
                result["readback_sha256"] = None
    else:
        result["handler_available"] = importlib.util.find_spec("rdagent") is not None
        workspace = request.get("workspace_base")
        result["storage_writable"] = bool(workspace and Path(workspace).is_dir()
                                          and os.access(workspace, os.W_OK | os.X_OK))
    try:
        result["code_sha256"] = code_digest(task)
    except OSError:
        result["code_sha256"] = None
    return result


if __name__ == "__main__":
    print(json.dumps(observe(json.load(sys.stdin)), allow_nan=False))
