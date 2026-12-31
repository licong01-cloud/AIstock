"""Host-local resource accounting for the independent Linux factor worker."""
from __future__ import annotations

from pathlib import Path, PurePosixPath
from functools import lru_cache
import sys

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
    tools = PurePosixPath(settings.node1_project_root).parent / ".aistock-monthly-tools"
    return str(tools / revision), manifest_checksum(root, revision)


@lru_cache(maxsize=2)
def manifest_checksum(root, revision):
    import hashlib
    import json
    from ..dataset_release.monthly_node_tools import _bundle

    manifest, _ = _bundle(root, revision)
    encoded = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                         allow_nan=False).encode() + b"\n"
    return hashlib.sha256(encoded).hexdigest()


def native_profile():
    """Verify the monthly tool location and scheduler runner without consulting caller environment."""
    from .task_runtime_probe import CUSTOM

    root = Path(__file__).resolve().parents[3]
    if sys.platform != "linux" or root.parent.name != ".aistock-monthly-tools":
        return False
    runners = {root / "backend/scripts" / f"run_{name}_wsl.py" for name in CUSTOM.values()}
    return (Path(sys.argv[0]).resolve() in runners and (root / "node_tools_manifest.json").is_file()
            and len(root.name) == 40 and all(c in "0123456789abcdef" for c in root.name))


def require_controller():
    proof = controller_memory()
    if not proof["admitted"]:
        raise RuntimeError("controller_memory_insufficient")
    return proof
