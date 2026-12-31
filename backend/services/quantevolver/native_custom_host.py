"""Host-local resource accounting for the independent Linux factor worker."""
from __future__ import annotations

import hashlib
import json
import re
import sys
from functools import lru_cache
from pathlib import Path, PurePosixPath

GIB = 1024**3
# A fixed-size streaming reader, SSH buffers, metadata verification and pointer promotion.
CONTROLLER_RESERVE = GIB


def controller_budget(physical, commit):
    if type(physical) is not int or type(commit) is not int:
        raise ValueError("controller_memory_unknown")
    return dict(physical_available=physical, commit_available=commit, reserved=CONTROLLER_RESERVE,
                physical_floor=16 * GIB, commit_floor=20 * GIB,
                admitted=physical - CONTROLLER_RESERVE >= 16 * GIB and commit - CONTROLLER_RESERVE >= 20 * GIB)


def controller_memory():
    """Read the Windows host, independent of the worker's cgroup and WSL process budget."""
    import ctypes
    from ctypes import wintypes

    class PerformanceInfo(ctypes.Structure):
        _fields_ = [("cb", wintypes.DWORD)] + [(name, ctypes.c_size_t) for name in (
            "CommitTotal", "CommitLimit", "CommitPeak", "PhysicalTotal", "PhysicalAvailable",
            "SystemCache", "KernelTotal", "KernelPaged", "KernelNonpaged", "PageSize")
        ] + [(name, wintypes.DWORD) for name in ("HandleCount", "ProcessCount", "ThreadCount")]

    if sys.platform != "win32":
        raise RuntimeError("controller_memory_unknown")
    counters = PerformanceInfo()
    if not ctypes.windll.psapi.GetPerformanceInfo(ctypes.byref(counters), ctypes.sizeof(counters)):
        raise ctypes.WinError()
    return controller_budget(counters.PhysicalAvailable * counters.PageSize,
                             (counters.CommitLimit - counters.CommitTotal) * counters.PageSize)


def release_root(settings):
    """Use the same deterministic Git archive and canonical manifest as monthly deployment."""
    import subprocess

    root = Path(__file__).resolve().parents[3]
    revision = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"],
                                       timeout=8, text=True).strip()
    return pinned_release(settings, dict(commit=revision, manifest_sha256=manifest_checksum(root, revision)))


def pinned_release(settings, launch):
    revision = launch["commit"]
    manifest = launch["manifest_sha256"]
    if not re.fullmatch("[0-9a-f]{40}", revision) or not re.fullmatch("[0-9a-f]{64}", manifest):
        raise ValueError("invalid_worker_release")
    tools = PurePosixPath(settings.node1_project_root).parent / ".aistock-monthly-tools"
    return str(tools / revision), manifest


@lru_cache(maxsize=2)
def manifest_checksum(root, revision):
    from ..dataset_release.monthly_node_tools import _bundle

    manifest, _ = _bundle(root, revision)
    encoded = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode() + b"\n"
    return hashlib.sha256(encoded).hexdigest()


def native_cache_root(root):
    """Keep generated values outside the immutable commit. Require prior namespace provisioning."""
    return root.parent.parent / ".aistock-custom-compute" / "rdagent_assets/factor_values"


@lru_cache(maxsize=1)
def native_profile():
    """Verify the monthly tool location and scheduler runner without consulting caller environment."""
    import os

    from . import qe_wsl_workload_guard as guard
    from .task_runtime_probe import CUSTOM, verify_checkout

    root = Path(__file__).resolve().parents[3]
    if sys.platform != "linux" or root.parent.name != ".aistock-monthly-tools" or root.is_symlink():
        return False
    runners = {root / "backend/scripts" / f"run_{name}_wsl.py" for name in CUSTOM.values()}
    if Path(sys.argv[0]).resolve() not in runners:
        return False

    marker = root / "node_tools_manifest.json"
    if (not marker.is_file() or marker.is_symlink() or len(root.name) != 40
            or any(c not in "0123456789abcdef" for c in root.name)):
        return False
    receipt = json.loads(marker.read_bytes())
    if not receipt.get("files") or receipt["source_commit"] != root.name:
        return False
    # Check both the deployed inventory and the guarded parent again after re-exec.
    runtime = f"/run/user/{os.getuid()}"
    env = dict(os.environ, XDG_RUNTIME_DIR=runtime, DBUS_SESSION_BUS_ADDRESS=f"unix:path={runtime}/bus")
    parent = guard.show_unit(guard.SLICE, env)
    guard.validate_slice(parent)
    if not parent.get("ControlGroup"):
        raise RuntimeError("native_controller_group_missing")
    guard.memory_snapshot(parent["ControlGroup"])
    verify_checkout(root, hashlib.sha256(marker.read_bytes()).hexdigest())
    return True


def require_controller():
    proof = controller_memory()
    if not proof["admitted"]:
        raise RuntimeError("controller_memory_insufficient")
    return proof


def remote_transport(task, request, observed, obs, cache, reference, checksum):
    """Require measured producer, consumer, storage and transport on both participants."""
    from .task_runtime_probe import verify_replica

    obs.update(readback_verified=False, consumer_ready=False, readback_source="generation_stream_v1")
    if obs.get("cache_error"):
        return
    if (observed.get("transport") != "generation_stream_v1" or not obs.get("code_match")
            or not obs.get("handler_available") or not obs.get("controller_headroom", {}).get("admitted")
            or not observed.get("storage_writable") or observed.get("isolation_verified") is not True):
        obs["cache_error"] = "remote_generation_transport_unverified"
        return
    if (task == "official_factor_full_compute" and request.get("_for_submission")
            and (not isinstance(request.get("task_id"), str)
                 or not re.fullmatch(r"[A-Za-z0-9_.-]{1,180}", request["task_id"]))):
        obs["cache_error"] = "remote_publication_identity_required"
        return
    if reference:
        if task == "official_factor_full_compute" and request.get("source_cache"):
            from .factor_identity import cache_plan, verify_identity

            plan = request["monthly_binding"]
            proof = request["source_cache"]
            verify_identity(plan, request)
            if (not proof.get("failed") or proof["source_binding_digest"] != plan["binding_digest"]
                    or not request.get("resumed_from_task_id") or request.get("zero_base")
                    or proof["source_attempt_id"] == request.get("task_id")):
                obs["cache_error"] = "remote_retry_identity_required"
                return
            cache_plan(request)
        elif task != "correlation_compute":
            obs["cache_error"] = "remote_indexed_transfer_required"
            return
        if observed.get("readback_sha256") != checksum or verify_replica(cache, reference) != checksum:
            obs["cache_error"] = "remote_replica_changed"
            return
        obs["readback_verified"] = obs["consumer_ready"] = True
        return
    continuation = request.get("host_continuation")
    if continuation:
        from .factor_identity import verify_continuation

        verify_continuation(request)
        if task != "official_factor_full_compute" or not request.get("_for_submission"):
            raise ValueError("invalid_continuation_transport")
    if (task == "correlation_compute" or request.get("source_cache") or request.get("cache_generation")
            or (request.get("resumed_from_task_id") and not continuation)):
        obs["cache_error"] = "remote_replica_required"
        return
    if task == "official_factor_full_compute" and request.get("monthly_binding"):
        from .factor_compute_preflight import published_root
        from .factor_identity import verify_identity

        plan = request["monthly_binding"]
        if not request.get("logical_roster") or not request.get("factor_names"):
            obs["cache_error"] = "remote_publication_identity_required"
            return
        verify_identity(plan, request)
        if published_root(plan) or observed.get("cache_nonempty") is not False:
            obs["cache_error"] = "remote_base_refresh_required"
            return
    elif task != "official_evaluation":
        obs["cache_error"] = "remote_publication_identity_required"
        return
    import os

    ready = cache.is_dir() and os.access(cache, os.W_OK | os.R_OK | os.X_OK)
    obs["readback_verified"] = obs["consumer_ready"] = ready
