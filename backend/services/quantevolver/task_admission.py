"""Deterministic task placement. Only node-owned observations count as execution evidence."""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
from pathlib import Path
import posixpath
import re
import shlex
import subprocess
import sys
from urllib.parse import urlsplit

import httpx

from .task_runtime_probe import COMMANDS, CUSTOM, WORKER_DIGESTS, code_digest

REMOTE = "rdagent-node1"
LOCAL = "wsl2-5080"
RESOURCE_FIELDS = ("required_cpu", "required_memory_mb", "required_vram_mb", "compute_device",
                   "execution_environment_manifest_sha256")
PROFILES = {REMOTE: {"cpu_count": 24, "gpu_vram_mb": 6144}, LOCAL: {"gpu_vram_mb": 16384}}
TASKS = set(CUSTOM) | {"fin_factor", "fin_factor_report", "fin_quant", "fin_model", "qe_evolution",
                       "backtest", "prediction_replay", "absolute_target_replay", "model_training",
                       "factor_metrics", "factor_correlation", "light_gpu", "heavy_gpu", "cpu"}


class AdmissionError(ValueError):
    def __init__(self, code, **context):
        self.error_code = code
        self.detail = dict(error_code=code, **context)
        super().__init__(code)


def dispatch_payload(task, options, binding):
    """Materialize the worker options without controller-only fields such as custom_env."""
    payload = dict(options.get("payload") or {})
    payload.update({k: v for k, v in binding.items() if k not in ("dataset_binding", "node_id")})
    if task in CUSTOM:
        payload.pop("zero_base", None)
        payload.pop("resume_attempt_id", None)
        if options.get("compute_device"):
            payload["compute_device"] = options["compute_device"]
    return payload


def requirements(task, options, *, worker_payload=None):
    if task not in TASKS:
        raise AdmissionError("unsupported_task_type", task_type=task)
    device = options.get("compute_device")
    nested = (options.get("payload") or {}).get("compute_device")
    if nested is not None and nested not in ("cpu", "cuda", "gpu"):
        raise AdmissionError("unsupported_compute_device")
    if device is not None and nested is not None and device != nested and (device, nested) not in (
            ("cuda", "gpu"), ("gpu", "cuda")):
        raise AdmissionError("conflicting_compute_device")
    if device is None:
        device = nested
    if device not in (None, "cpu", "cuda", "gpu"):
        raise AdmissionError("unsupported_compute_device")
    vram = options.get("required_vram_mb") or 0
    nested_vram = (options.get("payload") or {}).get("required_vram_mb")
    if nested_vram is not None:
        if type(nested_vram) is not int or nested_vram < 0 or (vram and vram != nested_vram):
            raise AdmissionError("conflicting_vram_requirement")
        vram = nested_vram
    cpu = options.get("required_cpu") or 1
    ram = options.get("required_memory_mb") or 0
    for key in ("required_cpu", "required_memory_mb"):
        inner = (options.get("payload") or {}).get(key)
        if inner is None:
            continue
        if type(inner) is not int or inner < 0 or options.get(key) not in (None, inner):
            raise AdmissionError("conflicting_hardware_requirement", field=key)
        if key == "required_cpu":
            cpu = inner or 1
        else:
            ram = inner
    if any(type(v) is not int or v < 0 for v in (vram, cpu, ram)):
        raise AdmissionError("invalid_hardware_requirements")
    training = task in {"fin_model", "model_training", "qe_evolution"}
    if device == "cpu" and (vram or task in ("light_gpu", "heavy_gpu")):
        raise AdmissionError("conflicting_compute_device")
    # A declared size without a device is a frozen hardware contract. Explicit
    # device requests for training continue to reserve the heavy profile.
    if task == "heavy_gpu" or (training and device != "cpu" and (not vram or device is not None)):
        vram = max(8192, vram)
    elif device in ("cuda", "gpu") or task == "light_gpu":
        vram = vram or 4096
    execution = {}
    if task in CUSTOM:
        from .qe_wsl_workload_guard import HOST_RESERVE_BYTES
        from .wsl_custom_compute import factor_batch, lease_policy, require_factor_cpu, workload_kind

        # Correlation applies device_route to the entire request at dispatch.
        policies = options if task == "correlation_compute" or worker_payload is None else worker_payload
        if factor_batch(task, options.get("payload") or policies):
            try:
                require_factor_cpu({"compute_device": device}, policies)
            except ValueError as exc:
                raise AdmissionError("official_factor_full_compute_requires_cpu") from exc
        kind = workload_kind(f"run_{task}_wsl.py", policies)
        execution["compute_device"] = "cuda" if kind == "gpu" else "cpu"
        if kind == "gpu":
            vram = vram or 4096
        ram = max(ram, (lease_policy(kind)["peak_bytes"] + HOST_RESERVE_BYTES) // 1024**2)
    return dict(task_type=task, required_cpu=cpu, required_memory_mb=ram or 4096, required_vram_mb=vram,
                workload="heavy_gpu" if vram > 6144 else "light_gpu" if vram else "cpu", **execution)


def require_host_binding(binding, envelope):
    """Check execution pins against the resolved envelope, never the cache owner."""
    from ..dataset_release.active_task_binding import frozen_dataset_environment

    host = binding.get("host_runtime_binding")
    if not host:
        return
    if not host.get("binding_sha256"):
        raise AdmissionError("host_runtime_binding_incomplete")
    if not envelope or host["binding_sha256"] != envelope.get("binding_sha256"):
        raise AdmissionError("host_runtime_binding_mismatch", field="binding_sha256")
    env = frozen_dataset_environment(envelope)
    expected = {key: envelope[key] for key in (
        "node_id", "consumer_id", "generation", "profile_sha256", "dataset_manifest_sha256", "release_id", "cutoff")}
    expected.update(candidate_root=env["AISTOCK_DATASET_ROOT"], factor_data_dir=env["RDAGENT_FACTOR_DATA_WSL"],
                    qlib_bin_path=env["QE_QLIB_DATA_PATH"])
    if binding.get("binding_digest"):
        expected["legacy_binding_digest"] = binding["binding_digest"]
    for key, value in expected.items():
        if key in host and host[key] != value:
            raise AdmissionError("host_runtime_binding_mismatch", field=key)


def dispatch_binding(options):
    """Resolve all allowed locations once. A cache UUID is distinct from a dataset generation."""
    payload = options.get("payload") or {}
    scopes = [options, payload]
    for scope in (options, payload):
        monthly = scope.get("monthly_binding")
        if monthly is not None:
            if not isinstance(monthly, dict) or not isinstance(monthly.get("dataset_binding"), dict):
                raise AdmissionError("monthly_binding_incomplete")
            scopes.append(monthly)
    pins = set()
    if (payload.get("compute_device") and options.get("compute_device")
            and payload["compute_device"] != options["compute_device"]):
        raise AdmissionError("conflicting_compute_device")
    for scope in scopes:
        for field in ("dataset_binding", "host_runtime_binding"):
            value = scope.get(field)
            if value is not None:
                if not isinstance(value, dict) or not str(value.get("node_id") or "").strip():
                    raise AdmissionError("bound_node_required")
                pins.add(str(value["node_id"]).strip())
        pins.update(str(scope[k]).strip() for k in ("node_id", "bound_node_id") if str(scope.get(k) or "").strip())
    if len(pins) > 1:
        raise AdmissionError("bound_node_mismatch", nodes=sorted(pins))
    resolved = {}
    for key in ("dataset_binding", "monthly_binding", "host_runtime_binding", "cache_generation",
                "binding_digest", "resumed_from_task_id", "dataset_profile_path"):
        values = [s[key] for s in scopes if s.get(key) is not None]
        if values:
            if not values[0] or any(x != values[0] for x in values):
                raise AdmissionError(key + "_mismatch")
            resolved[key] = values[0]
    if pins:
        resolved["node_id"] = pins.pop()
        if "dataset_binding" in resolved:
            require_host_binding(resolved, resolved["dataset_binding"])
    elif resolved or any(obj.get(key) for obj in scopes for key in (
            "source_binding_digest", "source_cache", "logical_binding_digest", "legacy_binding_digest",
            "remote_task_id", "resume_attempt_id", "zero_base")):
        raise AdmissionError("bound_node_required")
    return resolved


def candidate_nodes(spec, options):
    pinned = dispatch_binding(options).get("node_id")
    if pinned:
        return [pinned]
    return [LOCAL, REMOTE] if spec["workload"] == "heavy_gpu" else [REMOTE, LOCAL]


def evaluate_candidate(node, spec, evidence):
    node_id = node["node_id"]
    hardware = {**PROFILES.get(node_id, {}), **{k: node[k] for k in (
        "cpu_count", "gpu_vram_mb", "memory_total_mb") if node.get(k) is not None}}
    hardware.update({k: evidence[k] for k in ("cpu_count", "memory_total_mb", "gpu_vram_mb") if k in evidence})
    route, execute, publish = [], [], []

    def minimum(values, key, required, errors, code):
        if not required:
            return
        value = values.get(key)
        if type(value) is not int or value < 0:
            errors.append(dict(code=key + "_unverified", required=required))
        elif value < required:
            errors.append(dict(code=code, available=value, required=required))

    if node.get("missing"):
        route.append(dict(code="node_not_registered"))
    minimum(hardware, "gpu_vram_mb", spec["required_vram_mb"], route, "gpu_capacity_insufficient")
    minimum(hardware, "cpu_count", spec["required_cpu"], route, "cpu_capacity_insufficient")
    if "memory_total_mb" in hardware:
        minimum(hardware, "memory_total_mb", spec["required_memory_mb"], route, "memory_capacity_insufficient")
    if node.get("status") == "offline":
        execute.append(dict(code="node_offline"))
    for error in evidence.get("errors", []):
        blocker = dict(code=error)
        if error == "ssh_transport_failed" and evidence.get("ssh_failure_reason"):
            blocker["reason"] = evidence["ssh_failure_reason"]
        execute.append(blocker)
    if evidence.get("continuation_probe") and evidence.get("running_tasks_state") != "verified_idle":
        execute.append(dict(code="continuation_scheduler_not_idle"))
    if evidence.get("cache_error"):
        execute.append(dict(code=evidence["cache_error"]))
    if evidence.get("worker_error"):
        execute.append(dict(code=evidence["worker_error"]))
    headroom = evidence.get("factor_headroom")
    if headroom is not None:
        if headroom.get("windows_error"):
            execute.append(dict(code=headroom["windows_error"], available=headroom.get("windows_available_bytes"),
                                required=headroom["windows_required_bytes"]))
        if not headroom.get("kernel_additional_workers"):
            execute.append(dict(code="custom_compute_insufficient_headroom",
                                available=headroom["net_headroom_bytes"],
                                required=headroom["estimated_worker_peak_bytes"]))
    for key, code in (("online", "scheduler_unreachable"), ("handler_available", "handler_unavailable"),
                      ("dataset_readable", "dataset_unreadable"), ("manifest_match", "manifest_mismatch"),
                      ("code_match", "worker_code_mismatch")):
        if evidence.get(key) is not True:
            execute.append(dict(code=code if key in evidence else key + "_unverified",
                                handler=CUSTOM.get(spec["task_type"], spec["task_type"])))
    minimum(evidence, "memory_available_mb", spec["required_memory_mb"], execute, "memory_insufficient")
    minimum(evidence, "vram_free_mb", spec["required_vram_mb"], execute, "vram_insufficient")
    for key, code in (("storage_writable", "result_store_unavailable"),
                      ("readback_verified", "publish_readback_unverified"),
                      ("consumer_ready", "downstream_consumer_unavailable")):
        if evidence.get(key) is not True:
            publish.append(dict(code=code))
    blockers = [dict(layer=layer, **reason) for layer, reasons in (
        ("route_eligible", route), ("executable_verified", execute), ("publish_readback_ready", publish))
        for reason in reasons]
    return dict(node_id=node_id, **spec, hardware=hardware, route_eligible=not route,
                **({"factor_headroom": headroom} if headroom is not None else {}),
                **({"worker_launch": evidence["worker_launch"]} if not blockers and evidence.get("worker_launch") else {}),
                **({"monthly_tools": evidence["monthly_tools"]} if not blockers and evidence.get("monthly_tools") else {}),
                executable_verified=not (route or execute), publish_readback_ready=not publish,
                running_tasks_state=evidence.get("running_tasks_state", "unknown"),
                readback_source=evidence.get("readback_source"),
                **{k: evidence[k] for k in ("readback_task_id", "readback_failure", "readback_loops",
                                            "controller_headroom", "native_compute", "historical_success") if k in evidence},
                blockers=blockers, admitted=not blockers)


def node_runtime_settings():
    from ..dataset_release.monthly_worker_nodes import MonthlyNodeRuntimeSettings

    try:
        return MonthlyNodeRuntimeSettings.from_env()
    except RuntimeError as exc:
        raise AdmissionError("node_probe_configuration_missing") from exc


def _node1_ssh(host, remote):
    """Use the monthly worker's direct destination, independent of interactive SSH config."""
    windows = sys.platform == "win32"
    keys = ("HOME", "SSH_AUTH_SOCK")
    executable = "ssh"
    if windows:
        # Windows OpenSSH can exit 255 with empty stderr without PROGRAMDATA.
        keys += ("SYSTEMROOT", "PROGRAMDATA", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "WINDIR")
        root = Path(os.environ.get("SYSTEMROOT", ""))
        if not root.is_absolute() or not os.environ.get("PROGRAMDATA"):
            raise AdmissionError("ssh_environment_missing")
        executable = str(root / "System32" / "OpenSSH" / "ssh.exe")
    env = {key: os.environ[key] for key in keys if os.environ.get(key)}
    # -F isolates config only. Require the existing host key and never update it during preflight.
    command = [executable, "-T", "-F", "NUL" if windows else "/dev/null",
               "-o", "BatchMode=yes", "-o", "ConnectTimeout=5",
               "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no", host, remote]
    return command, env


def _ssh_failure_reason(stderr):
    """Map local OpenSSH diagnostics to fixed labels. Never retain the diagnostic text."""
    message = (stderr or b"")[:4096].lower()
    if isinstance(message, bytes):
        message = message.decode("ascii", errors="replace")
    for reason, fragments in (
        ("ssh_config_invalid", ("bad owner or permissions", "open user config file", "bad configuration option",
                                "no such identity", "identity file", "bad permissions")),
        ("ssh_host_key_failed", ("host key verification failed", "host identification has changed")),
        ("ssh_name_resolution_failed", ("could not resolve hostname",)),
        ("ssh_authentication_failed", ("permission denied", "authentication failed", "too many authentication failures")),
        ("ssh_network_unreachable", ("connection refused", "timed out", "no route to host", "network is unreachable",
                                     "connection reset", "connection closed")),
    ):
        if any(fragment in message for fragment in fragments):
            return reason
    return "ssh_unknown"


def factor_column_sets(payload):
    """Use exactly the requested roster, including zero-base retries with no committed delta."""
    from .backtest_base_data_memory_cache import static_columns
    from .factor_eligibility_service import FactorEligibilityService

    names = payload.get("factor_names")
    definitions = payload.get("definitions")
    if not names and definitions and payload.get("logical_roster"):
        names = [payload["logical_roster"][key][0] for key in definitions]
    # A legacy roster with no code digests is still routable, but cannot
    # prove a width before the worker resolves the catalog. Use full width.
    if not names or not definitions or not all(isinstance(d, dict) and d.get("digest")
                                                for d in definitions.values()):
        return None
    rows = FactorEligibilityService().list_eligible_factors(
        factor_names=names, include_disabled=bool(payload.get("include_disabled", False))
    )
    if len(rows) != len(names) or {r["factor_name"] for r in rows} != set(names):
        raise AdmissionError("factor_projection_roster_mismatch")
    for row in rows:
        digest = hashlib.sha256(row["code_text"].encode("utf-8")).hexdigest()[:16]
        if definitions.get(str(row["id"]), {}).get("digest") != digest:
            raise AdmissionError("factor_projection_definition_mismatch")
    return [static_columns(row["code_text"]) for row in rows]


def native_observation(node_id, request):
    """Use only the operator's existing node endpoints and fixed module, never request-supplied paths."""
    from ..dataset_release.monthly_subprocess import run_headless

    settings = node_runtime_settings()
    if request.get("factor_directory"):
        request = dict(request)
        request["factor_base"] = dict(directory=request.pop("factor_directory"),
                                      supplemental=request.pop("factor_supplemental", None),
                                      column_sets=request.pop("factor_columns", None),
                                      workers=request.pop("factor_workers"),
                                      worker_mb=request.pop("factor_worker_mb", None))
    module = "backend.services.quantevolver.task_runtime_probe"
    env = None
    if node_id == LOCAL:
        if request["task_type"] in CUSTOM:
            request = dict(request, runner_root=settings.wsl_project_root, interpreter=settings.wsl_python)
        body = json.dumps(request).encode()
        command = ["wsl.exe", "-d", settings.wsl_distro, "--cd", settings.wsl_project_root,
                   "--", settings.wsl_python, "-B", "-m", module]
    elif node_id == REMOTE and not settings.node1_host.startswith("-"):
        # Only the controller selects a custom release. Never import the legacy checkout.
        body = Path(__file__).with_name("task_runtime_probe.py").read_bytes()
        if request["task_type"] in CUSTOM:
            from .native_custom_host import release_root
            root, checksum = release_root(settings)
            request.update(runner_root=root, interpreter=settings.node1_python, runner_manifest=checksum)
            # A full roster can exceed the Windows CreateProcess command-line limit.
            # Feed it over stdin, separately from the immutable controller probe.
            # The bootstrap reads the body before executing any Python on the checkout.
            bootstrap = ("import json,sys; sys.argv=['-',sys.stdin.buffer.readline().decode()]; "
                         "exec(compile(sys.stdin.buffer.read(),'<task_runtime_probe>','exec'))")
            body = json.dumps(request).encode() + b"\n" + body
            remote = "exec " + shlex.join([settings.node1_python, "-I", "-B", "-c", bootstrap])
        else:
            remote = "exec " + shlex.join([settings.node1_python, "-I", "-B", "-", json.dumps(request)])
        command, env = _node1_ssh(settings.node1_host, remote)
    else:
        raise AdmissionError("node_probe_unconfigured")
    # Full frozen-generation verification streams the factor files as well as the index.
    timeout = 300 if request.get("cache_ref") else 25 if request.get("factor_base") else 12
    try:
        result = run_headless(command, input=body, capture_output=True, timeout=timeout, check=True, env=env)
    except FileNotFoundError:
        if node_id == REMOTE:
            raise AdmissionError("ssh_client_missing") from None
        raise
    observed = json.loads(result.stdout)
    if node_id == REMOTE and request["task_type"] in CUSTOM:
        if (observed.get("handler_available") is True
                and (observed.get("runner_root") != request["runner_root"]
                     or observed.get("interpreter") != settings.node1_python
                     or observed.get("release_manifest_sha256") != request["runner_manifest"])):
            observed.update(worker_error="worker_environment_mismatch", handler_available=False, isolation_verified=False)
        if observed.get("handler_available") is not True:
            return observed
    if request.get("factor_base"):
        from .wsl_custom_compute import factor_worker_peak

        proof = observed.get("factor_headroom")
        override = request["factor_base"].get("worker_mb")
        if (not isinstance(proof, dict) or not proof.get("load_plan")
                or type(proof.get("compute_peak_bytes")) is not int
                or type(proof.get("first_worker_peak_bytes")) is not int
                or type(proof.get("estimated_worker_peak_bytes")) is not int
                or proof["estimated_worker_peak_bytes"] != proof["first_worker_peak_bytes"]
                or proof["estimated_worker_peak_bytes"] < proof["compute_peak_bytes"]
                or (override is not None and proof["compute_peak_bytes"] != factor_worker_peak(worker_mb=override))
                or type(proof.get("kernel_additional_workers")) is not int
                or type(proof.get("additional_workers")) is not int
                or (node_id == LOCAL and not proof.get("windows_error")
                    and type(proof.get("windows_available_bytes")) is not int)):
            observed.pop("factor_headroom", None)
            observed.setdefault("worker_error", "factor_base_memory_unverified")
            observed["isolation_verified"] = False
    return observed


def cache_reference(options):
    from .official_factor_batch_compute_service import OFFICIAL_FACTOR_CACHE_ROOT
    from .factor_compute_preflight import attempt_path
    from .factor_identity import version_hex

    source = options.get("source_cache") or options.get("resume_proof") or {}
    version = source.get("cache_generation") or options.get("cache_generation")
    if not version:
        return None, None
    binding = source.get("source_binding_digest") or options["binding_digest"]
    if len(binding) != 64 or bytes.fromhex(binding).hex() != binding:
        raise AdmissionError("invalid_cache_binding")
    worker = source.get("source_attempt_id")
    path = (attempt_path({"binding_digest": binding}, worker) if worker else
            OFFICIAL_FACTOR_CACHE_ROOT / "monthly" / binding / version_hex(version) / "published.json")
    return path.relative_to(OFFICIAL_FACTOR_CACHE_ROOT).as_posix(), hashlib.sha256(path.read_bytes()).hexdigest()


async def qe_readback(node_id):
    from ...db.pg_pool import get_conn
    from ..dispatch_service import _loop_has_metric
    from .qe_workspace_client import QEWorkspaceClient

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""SELECT task_id, loop_id FROM qe_evolution_loops
                       WHERE node_id=%s AND status='completed'
                       ORDER BY updated_at DESC NULLS LAST, loop_id DESC LIMIT 1""", (node_id,))
        row = cur.fetchone()
    if not row:
        return False
    async with QEWorkspaceClient.for_node(node_id) as workspace:
        result = await workspace.get_loop_metrics(str(row[0]), str(row[1]))
    metrics = result.get("metrics", result)
    # /metrics returns the raw Qlib summary before the evolution service aliases it.
    aliases = {"IC", "ICIR", "Rank IC", "Rank_IC", "1day.excess_return_with_cost.information_ratio",
               "1day.excess_return_with_cost.annualized_return", "1day.excess_return_with_cost.max_drawdown"}
    return isinstance(metrics, dict) and any(
        type(value) in (int, float) and math.isfinite(value) and (name in aliases or _loop_has_metric({name: value}))
        for name, value in metrics.items())


def scheduler_records(response):
    rows = response.get("items") if isinstance(response, dict) else response
    if not isinstance(rows, list) or not all(
        isinstance(r, dict) and r.get("status") and r.get("task_type")
        and (r["task_type"] != "rdagent" or r.get("command")) for r in rows
    ):
        raise AdmissionError("scheduler_response_invalid")
    return rows


async def serving_protocol(client, node, task, workspace_config, obs, *, continuation=False):
    from ..dispatch_service import running_tasks_state

    metrics = await client.get_system_metrics()
    obs["running_tasks_state"] = running_tasks_state(metrics)
    response = await client.list_scheduler_tasks()
    records = scheduler_records(response)
    if continuation:
        from .factor_host_continuation import require_native_idle

        if not isinstance(response, dict):
            raise AdmissionError("scheduler_response_invalid")
        require_native_idle(metrics, records)
        obs["running_tasks_state"] = "verified_idle"
    active = [r.get("id") for r in records if r["status"] == "running"]
    if not continuation and active and obs["running_tasks_state"] != "busy":
        obs["running_tasks_state"] = running_tasks_state({"running_tasks": active})
    response = await client.proxy_request("GET", "/_debug/paths", timeout=10)
    response.raise_for_status()
    paths = response.json()
    if paths.get("ok") is not True:
        raise AdmissionError("worker_paths_unverified")
    paths = {key: paths.get(key) for key in ("repo_root", "log_root", "workspace_root")}
    for path in paths.values():
        if (not isinstance(path, str) or not path.startswith("/") or path.startswith("//") or path == "/"
                or posixpath.normpath(path) != path or "\x00" in path):
            raise AdmissionError("worker_paths_unverified")
    state, leaf = posixpath.split(paths["log_root"])
    if leaf != "log" or paths["workspace_root"] != posixpath.join(state, "workspace"):
        raise AdmissionError("worker_state_mismatch")
    versions = metrics.get("versions") or {}
    commit = versions.get("rdagent_commit")
    release = posixpath.basename(paths["repo_root"])
    if (not re.fullmatch("[0-9a-f]{40}", release) or not isinstance(commit, str)
            or len(commit) < 7 or not release.startswith(commit)):
        raise AdmissionError("worker_release_mismatch")
    if task == "qe_evolution" and (not workspace_config.get("workspace_base")
                                  or workspace_config["workspace_base"] != node.get("workspace_base")):
        raise AdmissionError("qe_workspace_mismatch")
    return paths, versions, records


def registered_handler(task, health, paths, versions, manifest, native, obs):
    handler = CUSTOM.get(task, task)
    if "handlers" in health:
        declared = health["handlers"]
        if not (isinstance(declared, list) and handler in declared
                or isinstance(declared, dict) and declared.get(handler) is True):
            return False
    expected = WORKER_DIGESTS.get("custom" if task in CUSTOM else task)
    kernel = (manifest.get("os") or {}).get("release")
    python = (manifest.get("python") or {}).get("version")
    if not (paths and expected and native.get("release_sha256") == expected
            and native.get("release") == posixpath.basename(paths["repo_root"])
            and kernel and kernel == native.get("kernel")
            and python and python == versions.get("python_version") == native.get("python")):
        obs["errors"].append("worker_release_unverified")
        return False
    return native.get("handler_available") is True


def launch_environment(task, node, options, paths):
    """Bind scheduler defaults to the observed worker. Never send the caller's environment."""
    from ..dispatch_service import _apply_rdagent_conda_defaults, _custom_worker_env, _normalize_env_overrides
    from .wsl_custom_compute import FACTOR_WORKER_ENV, factor_batch, factor_worker_peak

    if task not in COMMANDS and task not in CUSTOM:
        return {}, None
    normalize = _custom_worker_env if task in CUSTOM else _normalize_env_overrides
    overrides = normalize(options.get("custom_env"))
    launch = {"RDAGENT_STATE_ROOT": posixpath.dirname(paths["log_root"])}
    if factor_batch(task, options.get("payload") or options) and FACTOR_WORKER_ENV in overrides:
        try:
            factor_worker_peak(worker_mb=overrides[FACTOR_WORKER_ENV])
        except ValueError as exc:
            raise AdmissionError("invalid_official_factor_worker_estimate") from exc
        launch[FACTOR_WORKER_ENV] = overrides[FACTOR_WORKER_ENV]
    if "PATH" in overrides:
        launch["PATH"] = overrides["PATH"]
    if task in COMMANDS:
        if "QLIB_WSL_CONDA_SH" in overrides:
            launch["QLIB_WSL_CONDA_SH"] = overrides["QLIB_WSL_CONDA_SH"]
        _apply_rdagent_conda_defaults(launch, node)
    search = launch.get("PATH")
    if (any(overrides.get(key, value) != value for key, value in launch.items())
            or any(key in overrides for key in ("PYTHONHOME", "PYTHONPATH"))
            or (search is not None and any(not p.startswith("/") or "\x00" in p for p in search.split(":")))):
        raise AdmissionError("worker_environment_mismatch")
    return launch, search


def latest_success(task, records):
    # Manual discovery assigns a default command even when the original command is unknown.
    matches = [r for r in records if r["status"] in ("success", "completed") and r.get("source") != "manual"
               and (r.get("task_type") == task or
                    (r.get("task_type") == "rdagent" and r.get("command") == task))]
    return max(matches, key=lambda r: str(r.get("updated_at") or ""), default=None)


async def ordinary_readback(client, task, records, native, obs):
    from ..dispatch_service import DispatchService

    prior = latest_success(task, records)
    if prior is None:
        # The reader and handler share state_path("log"). This is readiness only,
        # never proof that an experiment has produced any metrics.
        obs["readback_source"] = "result_directory"
        ready = (task in COMMANDS and obs["code_match"] and obs["handler_available"]
                 and native.get("storage_writable") is True and native.get("storage_readable") is True)
        obs["readback_verified"] = obs["consumer_ready"] = ready
        return
    obs["readback_source"] = "scheduler_success"
    if not prior.get("id"):
        raise AdmissionError("scheduler_success_identity_missing")
    verified, reason, meta = await DispatchService()._validate_remote_rdagent_success(
        task=dict(task_type=task, remote_task_id=prior["id"]), client=client, progress=prior)
    obs["consumer_ready"] = obs["readback_verified"] = verified and bool(meta.get("loop_count"))
    obs["readback_task_id"] = prior["id"]
    obs["readback_failure"] = reason
    obs["readback_loops"] = meta.get("loop_count")
    folder = native.get("legacy_factor_directory")
    if (task == "fin_factor" and folder and reason == "remote_success_without_rdagent_log_dir"
            and not prior.get("rdagent_log_dir") and prior.get("source") == "scheduler"
            and prior.get("command") == task and type(prior.get("loop_n")) is int and 0 < prior["loop_n"] <= 128
            and not meta.get("scheduler_task_error") and meta.get("scheduler_status") == prior["status"]
            and native.get("storage_writable") is True and native.get("storage_readable") is True
            and obs["code_match"] and obs["handler_available"]):
        # Legacy scheduler did not index the log. Cross-check every parsed experiment
        # against the attempt-specific native log. Global result-file scans mix jobs.
        response = await client.get_rdagent_loops(folder)
        loops = response.get("loops") if isinstance(response, dict) else None
        if (not isinstance(response, dict) or response.get("ok") is not True or response.get("task_id") != folder
                or not isinstance(loops, list) or len(loops) != prior["loop_n"]
                or any(not isinstance(row, dict) or type(row.get("loop_id")) is not int
                       or row.get("exp_type") != "QlibFactorExperiment"
                       or not isinstance(row.get("tested_factors"), list) or not row["tested_factors"]
                       or row.get("tested_count") != len(row["tested_factors"]) for row in loops)
                or sorted(row["loop_id"] for row in loops) != list(range(len(loops)))):
            return
        names = [name for loop in loops for name in loop["tested_factors"]]
        if any(not isinstance(name, str) or not 4 <= len(name.strip()) <= 512
               or any(not char.isprintable() for char in name) for name in names):
            return
        groups = [row["tested_factors"] for row in sorted(loops, key=lambda item: item["loop_id"])]
        verified = await asyncio.to_thread(match_factor_log, prior["id"], groups, native["log_root"])
        if verified:
            from ..dispatch_service import _loop_has_success_evidence

            obs.update(readback_source="verified_legacy_factor_loops", readback_loops=len(loops),
                       readback_verified=True, consumer_ready=True,
                       historical_success=any(_loop_has_success_evidence(row) for row in loops))


FACTOR_LOG_PROBE = r"""
import json, pathlib, re, sys
path = pathlib.Path(sys.argv[1]).parent / 'scheduler/logs' / (sys.argv[2] + '.log')
if (path.resolve() != path.absolute() or not path.is_file() or path.stat().st_size > 128 * 1024**2):
    raise ValueError('invalid native log')
groups = json.load(sys.stdin)
pending = [set(group) for group in groups]
if not pending or any(not group for group in pending):
    raise ValueError('empty loop')
current = None
with path.open('r', encoding='utf-8', errors='replace') as stream:
    for line in stream:
        marker = re.search(r'(?i)\bloop(?:_id)?[ #:=\[]+(\d+)\b', line)
        if marker:
            current = int(marker[1])
        if current is None or current >= len(pending):
            continue
        remaining = pending[current]
        remaining.difference_update([name for name in remaining
                                     if re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', line)])
print(json.dumps(not any(pending)))
"""


def match_factor_log(remote_id, names, log_root):
    """Compare names on the node. Keep the scheduler log off the controller."""
    from ..dataset_release.monthly_subprocess import run_headless

    settings = node_runtime_settings()
    if (not str(remote_id).isdecimal() or not isinstance(log_root, str) or not log_root.startswith("/")
            or posixpath.basename(log_root) != "log" or posixpath.normpath(log_root) != log_root):
        return False
    command, env = _node1_ssh(settings.node1_host, "exec " + shlex.join(
        [settings.node1_python, "-I", "-B", "-c", FACTOR_LOG_PROBE, log_root, str(remote_id)]))
    result = run_headless(command, input=json.dumps(names).encode(), env=env,
                          capture_output=True, timeout=12, check=True)
    return json.loads(result.stdout) is True


def cutoff_date(value):
    from datetime import date

    value = str(value or "").strip()
    if len(value) == 8 and value.isdigit():
        value = f"{value[:4]}-{value[4:6]}-{value[6:]}"
    return date.fromisoformat(value)


async def observe_node(node, spec, envelope, options):
    from ...infra.compute_node_client import ComputeNodeClient
    from .qe_workspace_client import QEWorkspaceClient
    from .wsl_custom_compute import FACTOR_WORKER_ENV, MIB, factor_batch

    task, node_id = spec["task_type"], node["node_id"]
    continuation = options.get("_continuation_probe") is True
    obs = {"errors": [], "continuation_probe": continuation}
    if not node.get("api_base_url") or node.get("status") == "offline":
        return dict(errors=["node_api_unavailable"])
    client = ComputeNodeClient(node["api_base_url"])
    health = await client.probe_health()
    obs["online"] = health.get("online") is True and health.get("status") == "ok"
    if not obs["online"]:
        return obs
    manifest, workspace_config = {}, {}
    try:
        if continuation:
            base = node["api_base_url"].rstrip("/")
            probe = QEWorkspaceClient(base_url=f"{base}/api/v1/qe_workspace", node_id=node_id)
        else:
            probe = QEWorkspaceClient.for_node(node_id)
        async with probe as workspace:
            root = envelope["binding"]["candidate_root"]
            snapshot = await workspace.get_dataset_identity(node_id=node_id, data_root_uri=root)
            data = snapshot.dataset or {}
            obs["dataset_readable"] = (snapshot.complete and data.get("resolved_node_id") == node_id
                                       and data.get("resolved_data_root_uri") == root)
            obs["manifest_match"] = data.get("dataset_manifest_sha256") == envelope["dataset_manifest_sha256"]
            try:
                if cutoff_date(data.get("cutoff_trade_date")) != cutoff_date(envelope.get("cutoff")):
                    obs["errors"].append("dataset_cutoff_mismatch")
            except ValueError:
                obs["errors"].append("dataset_cutoff_unverified")
            env = await workspace.get_execution_environment()
            manifest = getattr(env, "manifest", {})
            if task == "qe_evolution":
                workspace_config = await workspace.get_workspace_config()
            expected = options.get("execution_environment_manifest_sha256")
            if expected and expected != env.execution_environment_manifest_sha256:
                obs["errors"].append("execution_environment_mismatch")
    except Exception as exc:
        if "cutoff_trade_date" in getattr(exc, "context", {}).get("missing_fields", []):
            obs["errors"].append("dataset_cutoff_unverified")
        obs["errors"].append(getattr(exc, "reason_code", None) or "snapshot_probe_failed")
    try:
        paths, versions, records = await serving_protocol(
            client, node, task, workspace_config, obs, continuation=continuation)
        launch, search = launch_environment(task, node, options, paths)
        historical = {}
        if task == "fin_factor" and node_id == REMOTE:
            legacy = latest_success(task, records)
            if (legacy and legacy.get("id") and not legacy.get("rdagent_log_dir")
                    and legacy.get("command") == task and legacy.get("source") == "scheduler"
                    and legacy.get("created_at") and legacy.get("updated_at") and legacy.get("loop_n")):
                historical["legacy_factor"] = {k: legacy[k] for k in ("id", "created_at", "updated_at", "loop_n")}
        ref, checksum = None, None
        if task in CUSTOM:
            try:
                ref, checksum = cache_reference(options)
            except FileNotFoundError:
                obs["cache_error"] = "cache_not_synchronized"
        api = urlsplit(node["api_base_url"])
        resource_probe = {}
        payload = options.get("payload") or options
        if task in CUSTOM and node_id in (LOCAL, REMOTE) and factor_batch(task, payload):
            from ..dataset_release.active_task_binding import frozen_dataset_environment

            directory = frozen_dataset_environment(envelope)["RDAGENT_FACTOR_DATA_WSL"]
            if payload.get("factor_data_dir") and payload["factor_data_dir"] != directory:
                raise AdmissionError("factor_base_binding_mismatch")
            supplemental = payload.get("supplemental_data_dir")
            if supplemental:
                root = envelope["binding"]["candidate_root"]
                if posixpath.commonpath([root, posixpath.normpath(supplemental)]) != root:
                    raise AdmissionError("factor_base_binding_mismatch")
            resource_probe = dict(factor_directory=directory,
                                  factor_columns=await asyncio.to_thread(factor_column_sets, payload),
                                  factor_supplemental=supplemental,
                                  factor_worker_mb=launch.get(FACTOR_WORKER_ENV),
                                  factor_workers=max(1, int(payload.get("workers") or payload.get("max_workers") or 1)))
        native = await asyncio.to_thread(native_observation, node_id, dict(
            task_type=task, gpu=bool(spec["required_vram_mb"]), compute_device=spec.get("compute_device"),
            scheduler_port=api.port or (443 if api.scheme == "https" else 80),
            cache_ref=ref, workspace_base=node.get("workspace_base"), paths=paths, search_path=search,
            **resource_probe, **historical,
            **({"cache_binding": options.get("binding_digest")} if task in CUSTOM and node_id == REMOTE else {}),
        ))
        failures = native.get("errors") or []
        prior_errors = obs["errors"]
        obs.update(native)
        obs["errors"] = [*prior_errors, *failures]
        if node_id == REMOTE and task in CUSTOM:
            from .native_custom_host import controller_memory

            try:
                obs["controller_headroom"] = controller_memory()
                if not obs["controller_headroom"]["admitted"]:
                    obs["errors"].append("controller_memory_insufficient")
            except (RuntimeError, OSError, ValueError):
                obs["errors"].append("controller_memory_unknown")
            if resource_probe and not native.get("factor_headroom"):
                obs["errors"].append("factor_base_memory_unverified")
        if resource_probe and native.get("factor_headroom"):
            # Pin the WSL-side default too. The controller's process environment is not the worker's.
            launch[FACTOR_WORKER_ENV] = str(native["factor_headroom"]["compute_peak_bytes"] // MIB)
        if task in COMMANDS and native.get("handler_available") is True:
            # Do not accept a pre-upgrade probe that merely checked a sibling
            # executable without resolving the scheduler's search path.
            if native.get("cli_path") not in {posixpath.join(d, "rdagent") for d in search.split(":")}:
                raise AdmissionError("worker_environment_mismatch")
        if task in CUSTOM and native.get("handler_available") is True:
            from ..dispatch_service import _normalize_env_overrides

            runner = native.get("runner_root")
            interpreter = native.get("interpreter")
            overrides = _normalize_env_overrides(options.get("custom_env"))
            if (not runner or not interpreter or overrides.get("AISTOCK_REPO_ROOT", runner) != runner
                    or overrides.get("AISTOCK_SCHEDULER_PYTHON", interpreter) != interpreter):
                raise AdmissionError("worker_environment_mismatch")
            launch.update(AISTOCK_REPO_ROOT=runner, AISTOCK_SCHEDULER_PYTHON=interpreter)
        if options.get("_for_submission"):
            obs["worker_launch"] = launch
        obs["code_match"] = bool(native.get("code_sha256") and native["code_sha256"] == code_digest(task))
        obs["handler_available"] = registered_handler(task, health, paths, versions, manifest, native, obs)
        if task in CUSTOM or (task == "qe_evolution" and node_id == LOCAL):
            if native.get("isolation_verified") is not True and not obs.get("worker_error"):
                obs["worker_error"] = "isolation_capacity_unverified"
        if task in CUSTOM:
            from .official_factor_batch_compute_service import OFFICIAL_FACTOR_CACHE_ROOT as cache
            if task == "correlation_compute":
                if not ref:
                    obs.setdefault("cache_error", "cache_generation_required")
                elif not ref.endswith("/published.json"):
                    obs["cache_error"] = "correlation_requires_publication"
            if node_id != LOCAL:
                from .native_custom_host import remote_transport

                remote_transport(task, {**options, **payload, "_for_submission": options.get("_for_submission")},
                                 native, obs, cache, ref, checksum)
                if (options.get("_for_submission") and task == "official_factor_full_compute"
                        and obs.get("consumer_ready") and obs.get("handler_available")):
                    obs["monthly_tools"] = dict(commit=posixpath.basename(native["runner_root"]),
                                                manifest_sha256=native["release_manifest_sha256"])
                return obs
            if obs.get("cache_error"):
                obs.update(readback_verified=False, consumer_ready=False)
                return obs
            resolved = cache.resolve()
            shared = (node_id == LOCAL and os.name == "nt" and native["cache_path"] ==
                      "/mnt/" + resolved.drive[0].lower() + resolved.as_posix()[2:])
            # A copied marker proves an input, never a write-through mount.
            shared = shared or (os.name == "posix" and str(resolved) == native["cache_path"]
                                and node_id == os.getenv("AISTOCK_COMPUTE_NODE_ID"))
            if not shared and cache.is_dir():
                stat = cache.stat()
                shared = bool(stat.st_ino and native.get("cache_stat") ==
                              [stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns])
            obs["readback_verified"] = shared and (not ref or native.get("readback_sha256") == checksum)
            obs["consumer_ready"] = False
            if ref:
                from .task_runtime_probe import verify_replica

                try:
                    obs["consumer_ready"] = shared and verify_replica(cache, ref) == checksum
                except (OSError, KeyError, TypeError, ValueError):
                    obs["cache_error"] = "consumer_cache_not_readable"
            elif task != "correlation_compute" and not options.get("source_cache"):
                # Cold start has no values yet. Verify access to the actual publication namespace.
                namespace = cache / "monthly"
                binding = options.get("binding_digest")
                if binding:
                    if len(binding) != 64 or bytes.fromhex(binding).hex() != binding:
                        raise AdmissionError("invalid_cache_binding")
                    namespace /= binding
                while namespace != cache and not namespace.exists():
                    namespace = namespace.parent
                obs["consumer_ready"] = (shared and namespace.is_dir()
                                         and os.access(namespace, os.R_OK | os.W_OK | os.X_OK))
        else:
            capabilities = node.get("capabilities")
            obs["handler_available"] = (obs["handler_available"] and isinstance(capabilities, list)
                                        and task in capabilities)
            if task == "qe_evolution":
                obs["readback_source"] = "completed_qe_loop"
                obs["consumer_ready"] = obs["readback_verified"] = await qe_readback(node_id)
                return obs
            await ordinary_readback(client, task, records, native, obs)
    except AdmissionError as exc:
        obs["errors"].append(exc.detail["error_code"])
    except subprocess.TimeoutExpired:
        obs["errors"].append("worker_probe_timeout")
    except subprocess.CalledProcessError as exc:
        # Do not echo stderr (paths and environment may be private).
        if node_id == REMOTE and exc.returncode == 255:
            obs["errors"].append("ssh_transport_failed")
            obs["ssh_failure_reason"] = _ssh_failure_reason(exc.stderr)
        else:
            cause = {127: "interpreter_missing", 126: "interpreter_not_executable"}
            obs["errors"].append(cause.get(exc.returncode, f"worker_probe_exit_{exc.returncode}"))
    except (OSError, subprocess.SubprocessError, httpx.HTTPError, ValueError, RuntimeError,
            KeyError, TypeError, AttributeError) as exc:
        obs["errors"].append("worker_probe_failed:" + type(exc).__name__)
    return obs
