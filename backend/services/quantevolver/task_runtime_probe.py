"""Read-only, code-owned node observations for dispatch. No database access or job creation."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import stat
import subprocess
import sys

# node1 runs this file from stdin, outside the legacy AIstock checkout.
ROOT = Path(__file__).resolve().parents[3] if __package__ else None
CUSTOM = {"official_factor_full_compute": "official_evaluation", "official_evaluation": "official_evaluation",
          "correlation_compute": "correlation_compute"}
COMMANDS = {"fin_factor": "factor", "fin_factor_report": "factor_from_report",
            "fin_model": "model", "fin_quant": "quant"}

# Reviewed RD-Agent dispatch and result-reader bytes, identical on both deployed
# releases (4008ba7 and e5d7596). An unrelated release change need not invalidate them.
WORKER_DIGESTS = {
    "custom": "0d630dd420b35573cae9e31c502ebe04d39422364794832ff6b4d0b85693912f",
    "qe_evolution": "e9332a0e54ae42079524e3e44f9ac2b0d1dc3e72e3e1d0f00742dbef5414a213",
    "fin_quant": "ecb20b8bf542105b2767c3ea93cdb1c34206e45d8ab39cf695bc4a630563e250",
    "fin_factor": "dd38da33ddabf28327b622c72f66bb0fc1d672e8940461a66806943ba6d669d4",
    "fin_factor_report": "effd2d5b7dfcf1db5d650921afefb15078408ee4c19c46e8a11cb7562e9e2d15",
    "fin_model": "826b11beca2db887da95187ba4d39e6e36e8f3d4aebd29c8456655e4587a4c88",
}


def digest_files(root, paths):
    h = hashlib.sha256()
    for path in paths:
        data = (root / path).read_bytes().replace(b"\r\n", b"\n")
        h.update(hashlib.sha256(data).digest())
    return h.hexdigest()


def release_digest(repo, task):
    files = ["scheduler/worker_stub", "scheduler/task_service", "runtime_state", "results_api_server"]
    if task in COMMANDS:
        files.extend(["cli", "qlib_rd_loop/" + COMMANDS[task]])
    elif task == "qe_evolution":
        files.append("api_endpoints/qe_evolution_api")
    return digest_files(repo / "rdagent/app", (name + ".py" for name in files))


def code_digest(task):
    if task not in CUSTOM:
        return WORKER_DIGESTS.get(task)
    paths = ["services/quantevolver/task_runtime_probe.py", f"scripts/run_{CUSTOM[task]}_wsl.py"]
    paths.extend(f"services/quantevolver/{name}.py" for name in (
        "factor_identity", "monthly_factor_plan", "factor_compute_preflight", "wsl_custom_compute",
        "official_factor_batch_compute_service", "backtest_base_data_memory_cache",
        "factor_official_evaluation_service", "task_admission", "offline_code_text_factor_executor",
        "qe_eval_v2_metric_engine", "correlation_compute_service",
        "correlation_chunks", "factor_zero_base", "qe_wsl_workload_guard", "wsl_runtime_guard"))
    return digest_files(ROOT / "backend", paths)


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
    if published and receipt.parent.name != version:
        raise ValueError("cache_generation_mismatch")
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


def isolation_reason(runtime, kind, *, factor=None, result=None):
    """Take a read-only snapshot. reserve() still checks and claims under its own lock."""
    from . import qe_wsl_workload_guard as guard
    from .wsl_custom_compute import lease_policy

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
    if factor:
        from .backtest_base_data_memory_cache import projected_load_plan

        inputs = {"supplemental_data_dir": factor.get("supplemental")}
        if factor.get("column_sets"):
            inputs["column_sets"] = factor["column_sets"]
        plan = projected_load_plan(factor["directory"], **inputs)
    snapshot = guard.memory_snapshot(parent["ControlGroup"])
    if factor:
        from .wsl_custom_compute import FACTOR_WORKER_ENV, factor_preflight

        worker_mb = factor.get("worker_mb")
        if worker_mb is None and FACTOR_WORKER_ENV not in os.environ:
            from dotenv import dotenv_values

            worker_mb = dotenv_values(ROOT / ".env").get(FACTOR_WORKER_ENV)
        result["factor_headroom"] = factor_preflight(plan, snapshot, factor["workers"], worker_mb=worker_mb)
    return guard.admission_reason(records, lease_policy(kind), snapshot)


def accessible(directory):
    return directory.is_dir() and os.access(directory, os.R_OK | os.W_OK | os.X_OK)


def scheduler_user_matches(port):
    """The Results API hosts the scheduler. Match its listening socket UID without connecting."""
    if not port or os.getuid() != os.geteuid():
        return False
    owners = set()
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(table, encoding="ascii") as stream:
                for row in stream:
                    fields = row.split()
                    if len(fields) >= 8 and fields[3] == "0A" and fields[1].endswith(f":{port:04X}"):
                        owners.add(int(fields[7]))
        except FileNotFoundError:
            continue
    return owners == {os.getuid()}


def scheduler_storage(state):
    """Check existing objects or their nearest creatable parent without touching a ledger."""
    data = state / "scheduler/data"
    logs = state / "scheduler/logs"
    if not state.is_dir():
        return False
    if any(path.is_symlink() for path in (state / "scheduler", data, logs)):
        return False
    for directory in (data, logs):
        parent = directory
        while parent != state and not parent.exists():
            parent = parent.parent
        if not accessible(parent):
            return False
    for name in ("tasks.jsonl", "results.jsonl"):
        path = data / name
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(mode) or not mode & 0o222 or not os.access(path, os.R_OK | os.W_OK):
            return False
    return True


def resolve_cli(search):
    """Resolve the actual command without running it or importing the worker."""
    if not search:
        return None
    command = shutil.which("rdagent", path=search)
    if not command:
        return None
    cli = Path(command)
    python = Path(sys.executable)
    if not cli.is_file() or cli.resolve() != python.with_name("rdagent").resolve():
        return None
    with cli.open("rb") as stream:
        shebang = stream.readline(4096).rstrip()
        entry = stream.read(4096).splitlines()
    interpreter = Path(os.fsdecode(shebang[2:]))
    if (not shebang.startswith(b"#!") or not interpreter.is_absolute() or interpreter.resolve() != python.resolve()
            or b"from rdagent.app.cli import app" not in entry
            or not python.is_file() or not os.access(python, os.X_OK)):
        return None
    return command


def observe_release(request, result):
    task = request["task_type"]
    paths = request.get("paths")
    if not paths:
        result.update(handler_available=False, storage_writable=False, worker_error="worker_paths_unverified")
        return
    repo = Path(paths["repo_root"])
    result.update(release=repo.name, kernel=platform.release(), python=platform.python_version())
    try:
        result["release_sha256"] = release_digest(repo, task)
    except OSError:
        result["worker_error"] = "worker_release_unreadable"
    if task not in CUSTOM:
        result["code_sha256"] = result.get("release_sha256")
    if task in COMMANDS or task in CUSTOM:
        if not scheduler_user_matches(request.get("scheduler_port")):
            result.update(worker_error="scheduler_user_unverified", storage_writable=False)
        else:
            result["storage_writable"] = scheduler_storage(Path(paths["log_root"]).parent)
    if task in COMMANDS:
        # RD-Agent uses state_path("log") for both CLI output and /tasks/.../loops.
        # It does not publish under QE_WORKSPACE_WSL or repo_root/log.
        result["cli_path"] = resolve_cli(request.get("search_path"))
        result["handler_available"] = bool(result["cli_path"])
        log = Path(paths["log_root"])
        workspace = Path(paths["workspace_root"])
        result["storage_writable"] = result["storage_writable"] and accessible(log) and accessible(workspace)
        result["storage_readable"] = log.is_dir() and os.access(log, os.R_OK | os.X_OK)
        if result["storage_readable"]:
            with os.scandir(log) as entries:
                next(entries, None)  # Even an empty directory must be listable.
    elif task == "qe_evolution":
        result["handler_available"] = bool(result.get("release_sha256"))
        result["storage_writable"] = accessible(Path(request["workspace_base"]))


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
    observe_release(request, result)
    if task in CUSTOM and ROOT is None:
        # The native Linux host has neither the WSL runner nor its shared mount.
        return dict(result, worker_error="wsl_runtime_required", handler_available=False,
                    storage_writable=False, isolation_verified=False)
    if not request.get("paths"):
        return result
    qe_wsl = task == "qe_evolution" and ROOT is not None
    if task in CUSTOM or qe_wsl:
        from .wsl_runtime_guard import is_wsl_runtime
        from .wsl_custom_compute import workload_kind

        if not qe_wsl:
            if (request.get("runner_root") != str(ROOT) or request.get("interpreter") != sys.executable
                    or not os.access(sys.executable, os.X_OK)):
                return dict(result, worker_error="worker_environment_mismatch", handler_available=False)
            handler = ROOT / "backend/scripts" / f"run_{CUSTOM[task]}_wsl.py"
            result.update(runner_root=str(ROOT), interpreter=sys.executable)
            result["handler_available"] = handler.is_file() and os.access(handler, os.R_OK)
        if not is_wsl_runtime():
            result["worker_error"] = "wsl_runtime_required"
        elif not shutil.which("systemd-run", path=request.get("search_path")):
            result["worker_error"] = "isolation_runner_unavailable"
        else:
            try:
                # The GPU probe may only be checking a VRAM floor. It does not select CUDA.
                # QE reserves the conservative GPU lease until model selection.
                if qe_wsl:
                    kind = "gpu"
                else:
                    policy = {"compute_device": request["compute_device"]}
                    if task == "official_factor_full_compute" or request.get("factor_base"):
                        policy["handler_task_type"] = "official_factor_full_compute"
                    kind = workload_kind(handler.name, policy)
                extra = {}
                if request.get("factor_base"):
                    extra = dict(factor=request["factor_base"], result=result)
                reason = isolation_reason(Path(f"/run/user/{os.getuid()}"), kind, **extra)
                if reason:
                    result["worker_error"] = reason
                result["isolation_verified"] = reason is None
            except (RuntimeError, OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError, AttributeError):
                result["worker_error"] = "isolation_capacity_unverified"
    if task in CUSTOM:
        cache = ROOT / "rdagent_assets/factor_values"
        result.update(cache_path=str(cache), storage_writable=result["storage_writable"] and cache.is_dir()
                      and os.access(cache, os.W_OK | os.X_OK))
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
        try:
            result["code_sha256"] = code_digest(task)
        except OSError:
            result["code_sha256"] = None
    return result


if __name__ == "__main__":
    request = json.load(sys.stdin) if __package__ else json.loads(sys.argv[1])
    print(json.dumps(observe(request), allow_nan=False))
