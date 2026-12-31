"""Custom scheduler bootstrap. Keep imports light until kernel verification."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import shutil

from . import qe_wsl_workload_guard as guard

CONTRACT = "qe-custom-scope-v1"
ROOT = Path("/sys/fs/cgroup")
GIB = guard.GIB
MIB = 1024**2
FACTOR_WORKER_ENV = "AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB"
PEAK = guard.PEAK_BYTES["cpu"]
OFFICIAL_PEAK = guard.PEAK_BYTES[guard.OFFICIAL]
FACTOR_PEAK = 12 * GIB
CONTEXT_RESERVE = 4 * GIB
WINDOWS_START = 20 * GIB
WINDOWS_FLOOR = 16 * GIB
METRIC_PEAK = 8 * GIB
_peak = PEAK
_scope = None
last_proof = None
_pressure = None


def current_group():
    line = Path("/proc/self/cgroup").read_text().strip()
    if not line.startswith("0::/") or len(line.splitlines()) != 1:
        raise RuntimeError("custom_compute_requires_cgroup_v2")
    return line[3:]


def factor_batch(task, payload):
    return task == guard.OFFICIAL or (task == "official_evaluation" and guard.OFFICIAL in (
        payload.get("task_type"), payload.get("handler_task_type")))


def require_factor_cpu(*policies):
    """The full batch forks CPU workers, including via the evaluation compatibility runner."""
    from .correlation_chunks import device_route

    if device_route(*policies)["compute_device"] != "cpu":
        raise ValueError("official_factor_full_compute_requires_cpu")


def workload_kind(runner, payload):
    """Only the actual entrypoint and execution device determine the lease."""
    from .correlation_chunks import device_route

    name = os.path.basename(runner)
    if name == "run_official_factor_full_compute_wsl.py" or (
            name == "run_official_evaluation_wsl.py" and factor_batch("official_evaluation", payload)):
        require_factor_cpu(payload)
        return guard.OFFICIAL
    if device_route(payload)["compute_device"] == "cuda":
        return "gpu"
    if name == "run_official_evaluation_wsl.py":
        return guard.OFFICIAL
    return "cpu"


def lease_policy(kind):
    return dict(schema=guard.SCHEMA, kind=kind, peak_bytes=guard.PEAK_BYTES[kind],
                budget_bytes=guard.MEMORY_BYTES + guard.SWAP_BYTES,
                resident_budget_bytes=guard.MEMORY_BYTES, swap_bytes=guard.SWAP_BYTES,
                    job_swap_bytes=guard.job_swap_bytes(kind))


def reserve(runtime, env, identity, unit, kind="cpu"):
    import fcntl

    state = runtime / "aistock-qe-memory"
    state.mkdir(mode=0o700, exist_ok=True)
    if state.is_symlink() or state.stat().st_uid != os.getuid():
        raise RuntimeError("unsafe lease directory")
    path = state / "leases.json"
    policy = lease_policy(kind)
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
    group = {name: int((path / ("memory." + name)).read_text())
             for name in ("max", "current", "swap.max", "swap.current")}
    fields = ("anon", "file", "active_file", "inactive_file", "file_dirty",
              "file_writeback", "shmem", "file_mapped")
    try:
        rows = dict(line.split() for line in (path / "memory.stat").read_text().splitlines())
        stat = {key: int(rows[key]) for key in fields}
        if min(stat.values()) < 0:
            raise ValueError("negative cgroup counter")
    except (OSError, KeyError, ValueError):
        # memory.current is mandatory. Optional, non-atomic breakdowns never
        # grant headroom, including when a kernel omits individual fields.
        return {**group, "stat": None, "clean_inactive_file_estimate_bytes": None}
    protected = sum(stat[k] for k in ("shmem", "file_mapped", "file_dirty", "file_writeback"))
    candidate = min(stat["inactive_file"], stat["file"] - stat["active_file"])
    return {**group, "stat": stat, "clean_inactive_file_estimate_bytes": max(0, candidate - protected)}


def official_scope():
    return _scope is not None and _peak == OFFICIAL_PEAK


def load_estimates():
    if official_scope():
        return dict(base=CONTEXT_RESERVE, peak=factor_worker_peak())
    return dict(base=4 * GIB, peak=4 * GIB)


class InsufficientHeadroom(RuntimeError):
    """The latest verified sample cannot admit another worker."""


def budget(job, parent, available, requested, base, peak, *, running=0, resident_bytes=None, running_peak=None,
           private_growth=0):
    running_peak = peak if running_peak is None else running_peak
    if (min(base, available, job["current"], parent["current"], running, private_growth) < 0
            or min(peak, running_peak, requested, job["max"], parent["max"]) <= 0
            or (resident_bytes is not None and resident_bytes < 0)):
        raise ValueError("invalid custom compute estimates")
    parent_free = parent["max"] - parent["current"]
    free = min(job["max"] - job["current"], parent_free, available - guard.HOST_RESERVE_BYTES)
    # base is the *pending* allocation. Neither cgroup attributes pages to a dataset.
    # Hold room for faulting the large shared base back in. Do not count
    # inactive file pages as cash: reclaim is neither synchronous nor assured.
    official = job["max"] == OFFICIAL_PEAK
    swap_in = job.get("swap.current", 0) if official else 0
    remaining = free - base - GIB - swap_in
    for group in (job, parent):
        # Swap is a separate stop condition. A saturated allowance never
        # increases physical concurrency, even if host RAM looks plentiful.
        if group.get("swap.current", 0) and group["swap.current"] >= group["swap.max"]:
            remaining = 0
    # Only the job delta since the resident, pre-fork sample can pay down the
    # live cohort's reservation. Parent/sibling growth never earns credit.
    # Never credit HDF shmem, Arrow page cache or the fork-shared base.
    charged = 0 if resident_bytes is None else max(0, job["current"] - resident_bytes)
    if official:
        charged = min(charged, private_growth, (job.get("stat") or {}).get("anon", 0))
    pending = max(0, running * running_peak - charged)
    slots = max(0, min(requested, (remaining - pending) // peak))
    return dict(job=job, parent=parent, host_available_bytes=available,
                effective_cgroup_limit_bytes=min(job["max"], parent["max"]),
                parent_slice_headroom_bytes=parent_free, estimated_base_bytes=base,
                estimated_worker_peak_bytes=peak, running_worker_peak_bytes=running_peak,
                resident_baseline_bytes=resident_bytes, sampled_pending_running_bytes=pending,
                running_credit_bytes=min(charged, running * running_peak),
                swap_in_reserve_bytes=swap_in, net_headroom_bytes=remaining, pending_running_bytes=pending,
                sampled_running_workers=running, sampled_additional_workers=slots,
                running_workers=running, additional_workers=slots, effective_max_workers=running + slots)


def windows_available():
    """Read the physical host, never Linux MemAvailable or the WSL VM ceiling."""
    output = subprocess.check_output([
        "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe",
        "-NoLogo", "-NonInteractive", "-NoProfile", "-Command",
        "Add-Type -AssemblyName Microsoft.VisualBasic -ErrorAction Stop; "
        "(New-Object Microsoft.VisualBasic.Devices.ComputerInfo).AvailablePhysicalMemory",
    ], timeout=5, stderr=subprocess.PIPE)
    return int(output.strip())


def check_windows(proof):
    try:
        available = windows_available()
    except (OSError, ValueError, subprocess.SubprocessError):
        available = None
    pending = (proof["estimated_base_bytes"] + GIB + proof["swap_in_reserve_bytes"]
               + proof["pending_running_bytes"])
    peak = proof["estimated_worker_peak_bytes"]
    required = max(WINDOWS_START, WINDOWS_FLOOR + pending + peak)
    proof.update(windows_available_bytes=available, windows_required_bytes=required,
                 windows_start_bytes=WINDOWS_START, windows_floor_bytes=WINDOWS_FLOOR,
                 windows_after_one_bytes=None if available is None else available - pending - peak)
    if available is None:
        proof["windows_error"] = "windows_physical_memory_unverified"
    elif available < WINDOWS_START:
        proof["windows_error"] = "windows_physical_memory_below_watermark"
    elif available < required:
        proof["windows_error"] = "windows_projected_headroom_insufficient"
    slots = 0 if proof.get("windows_error") else (available - pending - WINDOWS_FLOOR) // peak
    proof["additional_workers"] = min(proof["additional_workers"], slots)
    proof["effective_max_workers"] = proof["running_workers"] + proof["additional_workers"]
    return proof


def _static_reserve(size):
    if type(size) is not int or size < 0:
        raise ValueError("invalid_official_factor_static_estimate")
    return (size + MIB - 1) // MIB * MIB


def factor_worker_peak(static_bytes=0, *, worker_mb=None):
    """One official worker, including a full projected read rounded up once to MiB."""
    if worker_mb is None:
        worker_mb = os.environ.get(FACTOR_WORKER_ENV, FACTOR_PEAK // MIB)
    raw = str(worker_mb).strip()
    if not raw.isdecimal() or int(raw) <= 0:
        raise ValueError("invalid_official_factor_worker_estimate")
    return max(FACTOR_PEAK, int(raw) * MIB) + _static_reserve(static_bytes)


def factor_estimates(plan, *, worker_mb=None):
    """Charge disjoint load and compute phases once, including the first child."""
    compute = factor_worker_peak(worker_mb=worker_mb)
    static = _static_reserve(plan.get("static_file_bytes", 0) + plan.get("static_worker_bytes", 0))
    # A bounded read and conversion fit inside the 12 GiB factor envelope
    # only while leaving at least a metric worker's worth for arithmetic.
    # A dynamic/full-width read has no such guarantee.
    if plan.get("full_width", True):
        peak = compute + static
    else:
        peak = max(compute, METRIC_PEAK + static)
    # Legacy headers bundled one unrounded full read with the parent. Split
    # those exact bytes out before reserving the rounded peak in the worker.
    shared = plan.get("shared_base_bytes")
    if shared is None:
        read = plan.get("static_file_bytes", 0) + plan.get("static_worker_bytes", 0)
        shared = max(0, plan["projected_current_bytes"] - read)
    resident = shared + CONTEXT_RESERVE
    base = max(resident, plan["projected_current_bytes"] - peak)
    return dict(base=base, peak=peak), peak - compute


def factor_preflight(plan, snapshot, requested, *, worker_mb=None, native_linux=False):
    """Apply the runner's pre-load envelope to an empty job in the observed slice."""
    estimates, read_reserve = factor_estimates(plan, worker_mb=worker_mb)
    job = dict(max=OFFICIAL_PEAK, current=0)
    parent = dict(max=guard.MEMORY_BYTES, current=snapshot["training_memory"],
                  **{"swap.current": snapshot["training_swap"], "swap.max": guard.SWAP_BYTES})
    proof = budget(job, parent, snapshot["available"], requested, **estimates)
    proof.update(load_plan=plan, observed_available_bytes=snapshot["available"],
                 compute_peak_bytes=estimates["peak"] - read_reserve,
                 first_worker_peak_bytes=estimates["peak"],
                 kernel_additional_workers=proof["additional_workers"])
    if "disk_free_bytes" in snapshot:
        reason = guard.pressure_reason(snapshot)
        if reason:
            proof.update(pressure=dict(reason=reason, **snapshot), additional_workers=0, effective_max_workers=0)
    return proof if native_linux else check_windows(proof)


class PressureWindow:
    """Job-local occupancy and growth, host-wide paging and worst full PSI."""

    def __init__(self):
        self.first = None
        self.previous = None

    def observe(self, job, parent, sample, growth_limit_mb):
        if growth_limit_mb <= 0:
            raise ValueError("invalid swap growth budget")
        growth_limit_mb = min(growth_limit_mb, guard.SWAP_GROWTH_STOP_MB)
        now = sample["sample_time"]
        if self.first is None:
            self.first = (now, job["swap.current"])
        previous = self.previous or sample
        elapsed = now - previous["sample_time"]
        if elapsed < 0:
            raise ValueError("pressure_clock_regressed")
        rates = {}
        for key in ("swap_in_bytes", "swap_out_bytes"):
            delta = sample[key] - previous[key]
            if delta < 0:
                raise ValueError("paging_counter_regressed")
            rates[key + "_per_sec"] = delta / elapsed if elapsed else None
        if self.previous is None or elapsed >= 1:
            self.previous = dict(sample)
        growth = max(0, job["swap.current"] - self.first[1])
        reason = guard.pressure_reason(sample)
        if not all(0 <= sample[field] <= 100 for field in ("memory_full_avg10", "io_full_avg10")):
            raise ValueError("invalid pressure sample")
        if min(job["swap.max"], parent["swap.max"]) <= 0:
            raise ValueError("invalid swap quota")
        if min(job["swap.current"], parent["swap.current"], sample["swap_free"],
               sample["disk_free_bytes"], sample["swap_in_bytes"], sample["swap_out_bytes"]) < 0:
            raise ValueError("negative pressure counter")
        if job["swap.current"] >= job["swap.max"] or parent["swap.current"] >= parent["swap.max"]:
            reason = "swap_quota_exhausted"
        elif job.get("current", 0) >= job.get("max", OFFICIAL_PEAK) or (
                parent.get("current", 0) >= parent.get("max", guard.MEMORY_BYTES)):
            reason = "physical_quota_exhausted"
        elif growth >= growth_limit_mb * MIB:
            reason = "swap_growth_hard_stop_exceeded"
        elif sample["swap_free"] < guard.HOST_RESERVE_BYTES:
            reason = "host_swap_reserve_exhausted"
        elif not reason and elapsed >= 1 and sum(rates.values()) * 10 >= growth_limit_mb * MIB:
            # A 10s window at this rate would move the entire growth budget,
            # even with zero net growth (alternating page-in/page-out).
            reason = "paging_rate_exceeded"
        return dict(**sample, **rates, elapsed_sec=now - self.first[0], interval_sec=elapsed,
                    job_memory_bytes=job.get("current"), slice_memory_bytes=parent.get("current"),
                    job_swap_max_bytes=job["swap.max"], slice_swap_max_bytes=parent["swap.max"],
                    job_swap_bytes=job["swap.current"], slice_swap_bytes=parent["swap.current"],
                    host_swap_used_bytes=sample.get("swap_used"),
                    swap_growth_bytes=growth, growth_limit_mb=growth_limit_mb, reason=reason)


def pressure_sample(job, parent, snapshot, limit_mb):
    global _pressure
    if not official_scope():
        return None
    if _pressure is None:
        _pressure = PressureWindow()
    sample = dict(snapshot)
    for field, resource in (("memory_full_avg10", "memory"), ("io_full_avg10", "io")):
        values = (sample[field], guard.pressure_full(_scope / (resource + ".pressure")))
        if not all(0 <= value <= 100 for value in values):
            raise ValueError("invalid job pressure")
        sample[field] = max(values)
    return _pressure.observe(job, parent, sample, limit_mb)


def runtime_pressure(limit_mb, directory):
    if not official_scope():
        return None
    snapshot = guard.memory_snapshot(str(_scope.parent.relative_to(ROOT)))
    directory = Path(directory)
    while not directory.exists() and directory != directory.parent:
        directory = directory.parent
    snapshot["disk_free_bytes"] = min(snapshot["disk_free_bytes"], shutil.disk_usage(directory).free)
    job, parent = read_group(_scope), read_group(_scope.parent)
    if ((job["max"], job["swap.max"]) != (OFFICIAL_PEAK, guard.job_swap_bytes(guard.OFFICIAL))
            or (parent["max"], parent["swap.max"]) != (guard.MEMORY_BYTES, guard.SWAP_BYTES)):
        raise RuntimeError("custom_compute_scope_limits_mismatch")
    return pressure_sample(job, parent, snapshot, limit_mb)


def capacity(requested, *, growth_limit_mb=guard.SWAP_GROWTH_STOP_MB, base=0, peak=4 * GIB, running=0,
             resident_bytes=None, running_peak=None, check_host=False, private_growth=0):
    """Convert sampling failures into a fresh denial so admitted work can drain."""
    global last_proof
    if _scope is None:
        return requested
    try:
        return _measured_capacity(
            requested, growth_limit_mb=growth_limit_mb, base=base, peak=peak, running=running,
            resident_bytes=resident_bytes, running_peak=running_peak, check_host=check_host, private_growth=private_growth,
        )
    except InsufficientHeadroom:
        raise
    except (OSError, KeyError, ValueError, RuntimeError, TypeError) as exc:
        # Without a sample, reserve each live worker's full peak until it exits.
        worker_peak = peak if running_peak is None else running_peak
        last_proof = dict(additional_workers=0, effective_max_workers=running,
                          running_workers=running, running_worker_peak_bytes=worker_peak,
                          pending_running_bytes=running * worker_peak,
                          pressure=dict(reason="pressure_unavailable", error=f"{type(exc).__name__}: {exc}"))
        print(json.dumps(dict(type="progress", phase="scope_denied", **last_proof)), flush=True)
        raise InsufficientHeadroom(f"pressure_unavailable: {exc}") from exc


def _measured_capacity(requested, *, growth_limit_mb, base=0, peak=4 * GIB, running=0,
                       resident_bytes=None, running_peak=None, check_host=False, private_growth=0):
    global last_proof
    job = read_group(_scope)
    parent = read_group(_scope.parent)
    if official_scope() and (job["max"], job["swap.max"]) != (OFFICIAL_PEAK, guard.job_swap_bytes(guard.OFFICIAL)):
        raise RuntimeError("custom_compute_scope_limits_mismatch")
    if (current_group() != "/" + _scope.relative_to(ROOT).as_posix()
            or not 0 < job["max"] <= _peak
            or not 0 <= job["swap.max"] <= guard.job_swap_bytes(guard.OFFICIAL if official_scope() else "cpu")
            or (parent["max"], parent["swap.max"]) != (guard.MEMORY_BYTES, guard.SWAP_BYTES)):
        raise RuntimeError("custom_compute_scope_limits_mismatch")
    if not official_scope() and (job["swap.current"] > job["swap.max"]
                                 or parent["swap.current"] > parent["swap.max"]):
        raise RuntimeError("custom_compute_swap_pressure")
    snapshot = guard.memory_snapshot(str(_scope.parent.relative_to(ROOT)))
    proof = budget(job, parent, snapshot["available"], requested, base, peak,
                   running=running, resident_bytes=resident_bytes, running_peak=running_peak,
                   private_growth=private_growth)
    if check_host:
        from .native_custom_host import native_profile

        if not native_profile():
            check_windows(proof)
    pressure = pressure_sample(job, parent, snapshot, growth_limit_mb)
    if pressure:
        proof["pressure"] = pressure
        if pressure["reason"]:
            proof.update(additional_workers=0, effective_max_workers=running)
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
    global _scope, last_proof, _peak, _pressure
    kind = workload_kind(sys.argv[0], payload)
    _peak = guard.PEAK_BYTES[kind]
    _scope = last_proof = _pressure = None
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
               f"--property=MemoryMax={_peak}", f"--property=MemorySwapMax={guard.job_swap_bytes(kind)}",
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
    # The catalog and verified local dataset are available only inside compute().
    # The bootstrap gate covers context startup. The exact plan gates every base read.
    limits = {}
    if official_scope():
        from .official_factor_batch_compute_service import FactorResourceLimits

        limits["growth_limit_mb"] = FactorResourceLimits.from_env().swap_growth_hard_stop_mb
    workers = capacity(requested, check_host=official_scope(), **limits, **load_estimates())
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
