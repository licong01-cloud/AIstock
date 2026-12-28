"""Custom scheduler bootstrap. Keep imports light until kernel verification."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sys

from . import qe_wsl_workload_guard as guard

CONTRACT = "qe-custom-scope-v1"
ROOT = Path("/sys/fs/cgroup")
GIB = guard.GIB
PEAK = guard.PEAK_BYTES["cpu"]
_peak = PEAK
_scope = None
last_proof = None


def current_group():
    line = Path("/proc/self/cgroup").read_text().strip()
    if not line.startswith("0::/") or len(line.splitlines()) != 1:
        raise RuntimeError("custom_compute_requires_cgroup_v2")
    return line[3:]


def reserve(runtime, env, identity, unit, kind="cpu"):
    import fcntl

    state = runtime / "aistock-qe-memory"
    state.mkdir(mode=0o700, exist_ok=True)
    if state.is_symlink() or state.stat().st_uid != os.getuid():
        raise RuntimeError("unsafe lease directory")
    path = state / "leases.json"
    policy = dict(schema=guard.SCHEMA, kind=kind, peak_bytes=guard.PEAK_BYTES[kind],
                  budget_bytes=guard.MEMORY_BYTES + guard.SWAP_BYTES,
                  resident_budget_bytes=guard.MEMORY_BYTES, swap_bytes=guard.SWAP_BYTES,
                  job_swap_bytes=guard.JOB_SWAP_BYTES)
    with (state / "leases.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        records = json.loads(path.read_text()) if path.exists() else {}
        records = guard.live_records(records, unit_reader=lambda name: guard.show_unit(name, env))
        parent = guard.show_unit(guard.SLICE, env)
        guard.validate_slice(parent)
        snapshot = guard.memory_snapshot(parent["ControlGroup"])
        reason = guard.admission_reason(records, policy, snapshot)
        if reason or identity in records:
            raise RuntimeError(f"custom_compute_admission_denied:{reason or 'duplicate'}")
        records[identity] = dict(pid=os.getpid(), start=guard.process_start(os.getpid()),
                                 unit=unit, peak_bytes=guard.PEAK_BYTES[kind], kind=kind)
        guard.atomic_json(path, records)


def read_group(path):
    return {name: int((path / ("memory." + name)).read_text())
            for name in ("max", "current", "swap.max", "swap.current")}


class InsufficientHeadroom(RuntimeError):
    """The latest verified sample cannot admit another worker."""


def budget(job, parent, available, requested, base, peak, *, running=0, resident_bytes=None, running_peak=None):
    running_peak = peak if running_peak is None else running_peak
    if (min(base, available, job["current"], parent["current"], running) < 0
            or min(peak, running_peak, requested, job["max"], parent["max"]) <= 0
            or (resident_bytes is not None and resident_bytes < 0)):
        raise ValueError("invalid custom compute estimates")
    parent_free = parent["max"] - parent["current"]
    free = min(job["max"] - job["current"], parent_free, available - guard.HOST_RESERVE_BYTES)
    # base is the *pending* allocation. Neither cgroup attributes pages to a dataset.
    remaining = free - base - GIB
    for group in (job, parent):
        # Swap is a separate stop condition. A saturated allowance never
        # increases physical concurrency, even if host RAM looks plentiful.
        if group.get("swap.current", 0) and group["swap.current"] >= group["swap.max"]:
            remaining = 0
    # Only the job delta since the resident, pre-fork sample can pay down the
    # live cohort's reservation. Parent/sibling growth never earns credit.
    charged = 0 if resident_bytes is None else max(0, job["current"] - resident_bytes)
    pending = max(0, running * running_peak - charged)
    slots = max(0, min(requested, (remaining - pending) // peak))
    return dict(job=job, parent=parent, host_available_bytes=available,
                effective_cgroup_limit_bytes=min(job["max"], parent["max"]),
                parent_slice_headroom_bytes=parent_free, estimated_base_bytes=base,
                estimated_worker_peak_bytes=peak, running_worker_peak_bytes=running_peak,
                resident_baseline_bytes=resident_bytes, sampled_pending_running_bytes=pending,
                net_headroom_bytes=remaining, pending_running_bytes=pending,
                sampled_running_workers=running, sampled_additional_workers=slots,
                running_workers=running, additional_workers=slots, effective_max_workers=running + slots)


def capacity(requested, *, base=0, peak=4 * GIB, running=0, resident_bytes=None, running_peak=None):
    global last_proof
    if _scope is None:
        return requested
    job = read_group(_scope)
    parent = read_group(_scope.parent)
    if (current_group() != "/" + _scope.relative_to(ROOT).as_posix()
            or not 0 < job["max"] <= _peak or not 0 <= job["swap.max"] <= guard.JOB_SWAP_BYTES
            or (parent["max"], parent["swap.max"]) != (guard.MEMORY_BYTES, guard.SWAP_BYTES)):
        raise RuntimeError("custom_compute_scope_limits_mismatch")
    if (job["swap.current"] > job["swap.max"] or parent["swap.current"] > parent["swap.max"]):
        raise RuntimeError("custom_compute_swap_pressure")
    snapshot = guard.memory_snapshot(str(_scope.parent.relative_to(ROOT)))
    proof = budget(job, parent, snapshot["available"], requested, base, peak,
                   running=running, resident_bytes=resident_bytes, running_peak=running_peak)
    last_proof = {"cgroup": current_group(), **proof}
    print(json.dumps({"type": "progress", "phase": "scope_verified", **last_proof}), flush=True)
    if not proof["additional_workers"]:
        raise InsufficientHeadroom("custom_compute_insufficient_headroom")
    return proof["additional_workers"]


def record_running(count):
    """Consume admitted slots on start. Exits require a fresh sample before reuse."""
    global last_proof
    if last_proof is None or count == last_proof["running_workers"]:
        return
    change = count - last_proof["running_workers"]
    peak = last_proof["running_worker_peak_bytes"]
    if change > 0:
        additional = max(0, last_proof["additional_workers"] - change)
        pending = last_proof["pending_running_bytes"] + change * peak
    else:
        additional, pending = 0, count * peak
    last_proof = {**last_proof, "running_workers": count, "pending_running_bytes": pending,
                  "additional_workers": additional, "effective_max_workers": count + additional}


def enter(payload):
    global _scope, last_proof, _peak
    from .correlation_chunks import device_route

    route = device_route(payload)
    kind = "gpu" if route["compute_device"] == "cuda" else "cpu"
    _peak = guard.PEAK_BYTES[kind]
    _scope = last_proof = None
    if payload.get("compute_isolation", CONTRACT) != CONTRACT:
        raise ValueError("custom_compute_isolation_contract_mismatch")
    group = current_group()
    pid = os.getpid()
    start = guard.process_start(pid)
    if not start:
        raise RuntimeError("custom_compute_unknown_incarnation")
    identity = hashlib.sha256(f"{pid}:{start}".encode()).hexdigest()
    unit = f"qe-job-{identity[:40]}.scope"
    runtime = Path(f"/run/user/{os.getuid()}")
    expected = f"/user.slice/user-{os.getuid()}.slice/user@{os.getuid()}.service/qe.slice/{guard.SLICE}/{unit}"
    if os.environ.get("AISTOCK_CUSTOM_SCOPE") is None:
        if group == guard.API_GROUP:
            api = ROOT / group.lstrip("/")
            guard.validate_control_limits(api)
            observed = tuple(int((api / name).read_text()) for name in ("memory.max", "memory.swap.max"))
            if observed != tuple(size * GIB for size in guard.CONTROL_PROFILE_GIB):
                raise RuntimeError("custom_compute_unapproved_control_profile")
        if os.getpgrp() != pid or os.getsid(0) != pid:
            raise RuntimeError("custom_compute_requires_original_session")
        env = dict(os.environ, XDG_RUNTIME_DIR=str(runtime), AISTOCK_CUSTOM_SCOPE=identity,
                   DBUS_SESSION_BUS_ADDRESS=f"unix:path={runtime}/bus")
        reserve(runtime, env, identity, unit, kind)
        for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
            env[key] = "1"
        cmd = ["/usr/bin/systemd-run", "--user", "--scope", "--collect", "--quiet", "--same-dir",
               f"--slice={guard.SLICE}", f"--unit={unit}", "--property=MemoryHigh=infinity",
               f"--property=MemoryMax={_peak}", f"--property=MemorySwapMax={guard.JOB_SWAP_BYTES}",
               "--", sys.executable, *sys.argv]
        os.execve(cmd[0], cmd, env)
        raise RuntimeError("custom_compute_scope_exec_returned")
    records = json.loads((runtime / "aistock-qe-memory/leases.json").read_text())
    record = dict(pid=pid, start=start, unit=unit, peak_bytes=guard.PEAK_BYTES[kind], kind=kind)
    if (group != expected or os.environ["AISTOCK_CUSTOM_SCOPE"] != identity
            or records.get(identity) != record or os.getpgrp() != pid or os.getsid(0) != pid):
        raise RuntimeError("custom_compute_scope_identity_mismatch")
    _scope = ROOT / group.lstrip("/")
    for path in (_scope, _scope.parent):
        if (path / "memory.high").read_text().strip() != "max":
            raise RuntimeError("custom_compute_unexpected_memory_high")
    (_scope / "memory.oom.group").write_text("1")
    if (_scope / "memory.oom.group").read_text().strip() != "1":
        raise RuntimeError("custom_compute_oom_group_unavailable")
    requested = max(1, int(payload.get("workers") or payload.get("max_workers") or 4))
    workers = capacity(requested, base=4 * GIB, peak=4 * GIB)
    for field in ("workers", "max_workers"):
        if field in payload:
            payload[field] = min(max(1, int(payload[field] or 1)), workers)


def limit_mb(configured, fraction):
    if _scope is None:
        return configured
    return min(configured, int(read_group(_scope)["max"] * fraction / (1024 * 1024)))


def scheduler_result(result, payload):
    """record_result expands our fields *after* setting the scheduler's numeric task_id."""
    data = dict(result)
    worker = data.pop("task_id", None) or data.get("worker_task_id") or payload.get("task_id")
    if worker is not None:
        data["worker_task_id"] = worker
    return data


def failed_exit(results, remote, worker=None):
    rows = results.get("items") if isinstance(results, dict) else None
    if not isinstance(rows, list) or len(rows) != 1:
        return False
    row = rows[0]
    return (isinstance(row, dict) and remote is not None and str(row.get("task_id")) == str(remote)
            and (worker is None or "worker_task_id" not in row or row["worker_task_id"] == worker)
            and row.get("success") is False
            and type(row.get("returncode")) is int and row["returncode"] != 0)
