"""Fail closed on unindexed monthly workspaces. Preserve original evidence."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import uuid

from .factor_compute_preflight import attempt_path, generation_root, published_root
from .wsl_custom_compute import CONTRACT, failed_exit

# ATT_1CD60CAC0C9F pre-dates launch receipts. Pin the independently verified
# scheduler bytes and progress SHA. Never generalize a missing PID into death.
INCIDENT = dict(
    batch="8ff1e5b4b1bcfe6e07e5baa75ea95cd344b4c1124089c85dde651f7ffcd33f4e",
    dispatch="4bf1e142-ceab-4d9b-9c21-b791c942cd38",
    worker="bf3bc102-1192-4563-b63b-08aeca68f8d6",
    remote="286",
    version="d9c6ad228d63492fa29e52091954e4bd",
    binding="1122f26523b2e5d1229e52093052aca0ae7c07f555e462657cbc643f10962c7e",
    progress="b7858a66d2b8ea52a93e36cf535a88ae398102fe944177b5cc35a579f31f8168",
    native="fde89b1e8fb27a9e943434144b97f70a52600b1ac26507e4c15c7e67fae6b292",
    log="1dd7c4e2f3608dabb2ff48553b5c59ec12c59c496ac2d057e138eb7967161550",
)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def frozen(payload):
    from .monthly_factor_plan import digest

    plan = payload["monthly_binding"]
    keys = ("binding_digest", "release_id", "manifest_sha256", "pit_version")
    if any(not plan.get(k) or payload.get(k) != plan[k] for k in keys):
        raise ValueError("retry identity differs from monthly plan")
    names = payload["factor_names"]
    if (not isinstance(names, list) or not names or len(set(names)) != len(names)
            or len(names) != len(payload["definitions"])):
        raise ValueError("ambiguous factor roster")
    return digest([plan, names, payload["definitions"]])


def validate_empty(root, worker, count):
    if (root.is_symlink() or root.parent.is_symlink()
            or {p.name for p in root.parent.iterdir()} != {"base.json", "factor_values"}
            or json.loads((root.parent / "base.json").read_bytes()) is not None
            or {p.name for p in root.iterdir()} != {"single", "checkpoints"}
            or not (root / "single").is_dir() or any((root / "single").iterdir())):
        raise ValueError("workspace is not empty staging")
    progress = root / "checkpoints" / f"{worker}.progress.json"
    if (list(progress.parent.iterdir()) != [progress]
            or any(p.is_symlink() for p in [root / "single", progress.parent, progress, root.parent / "base.json"])):
        raise ValueError("unexpected staging artifacts")
    data = progress.read_bytes()
    row = json.loads(data)
    required = dict(schema_version="official_factor_compute_progress_v1", task_id=worker,
                    last_event="factor_plan_ready", status="running", total_factors=count,
                    active_factor_names=[], completed_count=0, value_ready_count=0,
                    success_count=0, failed_count=0)
    if any(row.get(k) != v for k, v in required.items()):
        raise ValueError("zero progress not proven")
    return sha(data)


def inspect_empty(payload, worker):
    plan = payload["monthly_binding"]
    if (not isinstance(worker, str) or not worker or "/" in worker
            or "\\" in worker or ".." in worker or ":" in worker):
        raise ValueError("invalid attempt key")
    if len(plan["binding_digest"]) != 64 or bytes.fromhex(plan["binding_digest"]).hex() != plan["binding_digest"]:
        raise ValueError("invalid monthly digest")
    base = generation_root(plan)
    if (base.is_symlink() or published_root(plan) or payload.get("cache_generation") is not None
            or attempt_path(plan, worker).exists()
            or (base / "incomplete.json").exists() or (base / "publish.lock").exists()):
        raise ValueError("base or persisted attempt exists")
    versions = list(base.iterdir())
    if len(versions) != 1 or uuid.UUID(versions[0].name).hex != versions[0].name:
        raise ValueError("ambiguous unpublished generation")
    root = versions[0] / "factor_values"
    fingerprint = frozen(payload)
    checksum = validate_empty(root, worker, len(payload["factor_names"]))
    receipt_bytes = (root / "checkpoints" / f"{worker}.progress.json").read_bytes()
    if sha(receipt_bytes) != checksum:
        raise ValueError("progress changed during read")
    receipt = json.loads(receipt_bytes)
    if receipt.get("frozen_batch") != fingerprint or worker == INCIDENT["worker"]:
        if (worker, plan["binding_digest"], root.parent.name, checksum, fingerprint) != (
                INCIDENT["worker"], INCIDENT["binding"], INCIDENT["version"], INCIDENT["progress"], INCIDENT["batch"]):
            raise ValueError("unbound progress")
    return root, dict(version=root.parent.name, worker=worker, frozen_batch=fingerprint, progress=checksum)


def claim(payload):
    root, proof = inspect_empty(payload, payload["resume_attempt_id"])
    if proof["worker"] == INCIDENT["worker"] and payload.get("resumed_from_task_id") != INCIDENT["dispatch"]:
        raise ValueError("incorrect incident lineage")
    if (payload["zero_base"] != proof or not payload.get("resumed_from_task_id")
            or payload["task_id"] == proof["worker"]):
        raise ValueError("retry staging changed")
    # Atomic exclusive claim on the shared filesystem, including across WSL processes.
    with (root.parent / "recovery.json").open("x", encoding="utf8") as file:
        json.dump(dict(**proof, dispatch=payload["resumed_from_task_id"], attempt=payload["task_id"]), file)
    return root, None


def incident_task(task, payload):
    return (str(task.get("task_id")) == INCIDENT["dispatch"]
            and str(task.get("remote_task_id")) == INCIDENT["remote"]
            and payload.get("task_id") == INCIDENT["worker"]
            and payload.get("binding_digest") == INCIDENT["binding"])


def orphan_record(state, incident, payload):
    """Read both persisted scheduler ledgers. Called only after owner restores the API."""
    remote = incident["remote"]
    log = state / "logs" / (remote + ".log")
    pid = state / "logs" / "_pids" / (remote + ".pid.json")
    rows = [line for line in (state / "data/tasks.jsonl").read_bytes().splitlines()
            if str(json.loads(line)["id"]) == remote]
    if len(rows) != 1 or sha(rows[0]) != incident["native"] or sha(log.read_bytes()) != incident["log"]:
        raise ValueError("scheduler evidence changed")
    row = json.loads(rows[0])
    if row["status"] != "running" or pid.exists() or pid.is_symlink() or not remote.isdecimal():
        raise ValueError("native attempt may still be live")
    if any(str(json.loads(line)["task_id"]) == remote
           for line in (state / "data/results.jsonl").read_bytes().splitlines()):
        raise ValueError("result exists")
    native = row["payload"]
    if (native["task_id"] != payload["task_id"] or frozen(native) != frozen(payload)
            or native["monthly_binding"] != payload["monthly_binding"]):
        raise ValueError("scheduler payload changed")
    return row


async def verify_retry(client, original, prior, payload):
    """The controller can time out while the worker continues. Re-read native state."""
    remote = str(original["remote_task_id"])
    task = (await client.get_scheduler_task(remote))["task"]
    if str(original.get("node_id")) != str(prior["monthly_binding"]["dataset_binding"]["node_id"]):
        raise ValueError("original node differs from frozen binding")
    if (str(task["id"]) != remote or task["status"] not in ("fail", "failed")
            or task["payload"]["task_id"] != prior["task_id"]
            or task["payload"]["monthly_binding"] != prior["monthly_binding"]
            or task["payload"]["definitions"] != prior["definitions"]
            or task["payload"]["factor_names"] != prior["factor_names"]):
        raise ValueError("native failure or frozen payload not confirmed")
    plan = prior["monthly_binding"]
    if str(original["task_id"]) != str(payload["resumed_from_task_id"]):
        raise ValueError("original dispatch key changed")
    if str(original["task_id"]) == INCIDENT["dispatch"] and not incident_task(original, prior):
        raise ValueError("incident attempt identity changed")
    if incident_task(original, prior) and frozen(prior) != INCIDENT["batch"]:
        raise ValueError("incident authority changed")
    if attempt_path(plan, prior["task_id"]).is_file() and not incident_task(original, prior):
        return
    if ((not incident_task(original, prior) and prior.get("compute_isolation") != CONTRACT)
            or frozen(prior) != frozen(payload) or frozen(task["payload"]) != frozen(prior)):
        raise ValueError("unverified full retry")
    results = (await client.get_scheduler_results(remote))["items"]
    if incident_task(original, prior):
        if results or not restored_and_idle():
            raise ValueError("unexpected incident results")
    elif not failed_exit({"items": results}, remote):
        raise ValueError("native crash result unavailable")
    _, payload["zero_base"] = inspect_empty(prior, prior["task_id"])


async def reconcile_orphan(client, original, state, check_runtime):
    """Owner-only repair of 286, after restoration. No queue submission or cancellation."""
    config = original["config"]
    payload = (json.loads(config) if isinstance(config, str) else config)["payload"]
    if (not incident_task(original, payload) or original["status"] not in ("running", "failed")
            or original["task_type"] != "official_factor_full_compute"
            or str(original["node_id"]) != str(payload["monthly_binding"]["dataset_binding"]["node_id"])):
        raise ValueError("wrong dispatch")
    remote = INCIDENT["remote"]
    native = (await client.get_scheduler_task(remote))["task"]
    if frozen(payload) != INCIDENT["batch"]:
        raise ValueError("persisted incident identity changed")
    if native["status"] not in ("fail", "running") or (await client.get_scheduler_results(remote))["items"] != []:
        raise ValueError("remote task is not orphaned")
    inspect_empty(payload, payload["task_id"])
    if check_runtime() is not True:
        raise ValueError("live runtime or incomplete liveness scan")
    if (native["status"] == "fail" and str(native["id"]) == remote
            and native["payload"]["task_id"] == payload["task_id"] and frozen(native["payload"]) == frozen(payload)):
        return "already_failed"
    row = orphan_record(state, INCIDENT, payload)
    if (native["payload"] != row["payload"] or native["name"] != row["name"]
            or str(native["id"]) != remote or native["task_type"] != row["task_type"]):
        raise ValueError("native record changed")
    response = await client.proxy_request(
        "POST", f"scheduler/tasks/{remote}/status", json_body={"status": "fail"})
    response.raise_for_status()
    final = (await client.get_scheduler_task(remote))["task"]
    if final["status"] != "fail" or str(final["id"]) != remote or final["payload"] != native["payload"]:
        raise ValueError("native failure readback missing")
    return "reconciled_failed"


def restored_and_idle():
    """Require a new API incarnation after the incident and no surviving custom handler."""
    import subprocess

    script = """
import pathlib, subprocess
unit = 'rdagent-qe-api.service'
props = subprocess.check_output(['systemctl', 'show', unit, '-p', 'MainPID,ActiveState,ControlGroup'],text=True)
values = dict(line.split('=', 1) for line in props.splitlines())
pid = int(values['MainPID'])
group = '/qe.slice/qe-control.slice/' + unit
if pid <= 1 or values['ActiveState'] != 'active' or values['ControlGroup'] != group:
    raise RuntimeError('API identity unavailable')
proc = pathlib.Path('/proc')
start = (proc / str(pid) / 'stat').read_text().rsplit(')', 1)[1].split()[19]
import os
boot = int(next(row.split()[1] for row in (proc / 'stat').read_text().splitlines() if row.startswith('btime ')))
if boot + int(start) / os.sysconf('SC_CLK_TCK') <= 1798439970:
    raise RuntimeError('old API incarnation')
if (proc / '330208').exists():
    raise RuntimeError('incident PID still present or reused')
for item in proc.glob('[0-9]*'):
    if item.name == str(os.getpid()):
        continue
    try:
        cmd = (item / 'cmdline').read_bytes()
        group_path = (item / 'cgroup').read_text()
    except (FileNotFoundError, ProcessLookupError):
        continue
    if (b'run_official_' in cmd or b'run_correlation_compute_wsl' in cmd
            or '/qe-training.slice/qe-job-' in group_path or (group in group_path and item.name != str(pid))):
        raise RuntimeError('compute state not idle')
print('verified')
"""
    command = ["python3", "-"]
    if os.name == "nt":
        command = ["wsl.exe", "-d", "Ubuntu", "--", *command]
    check = subprocess.run(command, input=script, check=True, timeout=15, text=True, capture_output=True)
    return check.stdout.strip() == "verified"


if __name__ == "__main__":
    import argparse
    import asyncio

    from ..dispatch_service import DispatchService

    parser = argparse.ArgumentParser(description="Owner repair of incident 286 after service restoration")
    parser.add_argument("--mark-orphan-failed", required=True, choices=[INCIDENT["dispatch"]])
    args = parser.parse_args()
    service = DispatchService()
    original = service.get_task(args.mark_orphan_failed)
    if not original or not original.get("node_id"):
        raise SystemExit("incident controller row unavailable")
    node_client = service.get_node_client(original["node_id"])
    state_dir = Path("F:/Dev/RD-Agent-state/scheduler" if os.name == "nt" else "/mnt/f/Dev/RD-Agent-state/scheduler")
    print(asyncio.run(reconcile_orphan(node_client, original, state_dir, restored_and_idle)))
