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
    roster="4369afdc8c86f63483854c2ba29f655f1d1443f2f8178d2006c453ed8250a6b5",
    dispatch="4bf1e142-ceab-4d9b-9c21-b791c942cd38",
    worker="bf3bc102-1192-4563-b63b-08aeca68f8d6",
    remote="286",
    updated_at="2026-12-28T14:36:31.027526+08:00",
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
        json.dump(dict(**proof, dispatch=payload["resumed_from_task_id"], attempt=payload["task_id"],
                       calc_batch_id=str(uuid.UUID(proof["version"]))), file)
    return root, None


def incident_task(task, payload):
    return (str(task.get("task_id")) == INCIDENT["dispatch"]
            and str(task.get("remote_task_id")) == INCIDENT["remote"]
            and payload.get("task_id") == INCIDENT["worker"]
            and payload.get("binding_digest") == INCIDENT["binding"])


async def _verify_incident(client, native, payload, state, check_runtime):
    remote = INCIDENT["remote"]
    if (frozen(payload) != INCIDENT["batch"] or str(native["id"]) != remote
            or native["status"] not in ("running", "fail")
            or native["payload"]["task_id"] != payload["task_id"]
            or frozen(native["payload"]) != INCIDENT["batch"]):
        raise ValueError("incident task identity changed")
    response = await client.get_scheduler_results(remote)
    items = response.get("items") if isinstance(response, dict) else None
    if not isinstance(items, list) or len(items) != 0:
        raise ValueError("unexpected incident results")
    proof = check_runtime(state, native["status"])
    native_digest = sha(json.dumps(native["payload"], sort_keys=True, separators=(",", ":")).encode())
    if (not isinstance(proof, dict) or proof.get("remote") != remote
            or proof.get("native") != INCIDENT["native"] or proof.get("log") != INCIDENT["log"]
            or native_digest != proof.get("payload") or native["name"] != proof.get("name")
            or native["status"] != proof.get("status") or native["updated_at"] != proof.get("updated_at")
            or native["task_type"] != proof.get("task_type")):
        raise ValueError("native record changed or incomplete liveness evidence")
    return inspect_empty(payload, payload["task_id"])[1]


async def verify_retry(client, original, prior, payload):
    """The controller can time out while the worker continues. Re-read native state."""
    remote = str(original["remote_task_id"])
    response = await client.get_scheduler_task(remote)
    task = response.get("task") if isinstance(response, dict) else None
    if str(original.get("node_id")) != str(prior["monthly_binding"]["dataset_binding"]["node_id"]):
        raise ValueError("original node differs from frozen binding")
    if (not isinstance(task, dict) or str(task.get("id")) != remote or task.get("status") not in ("fail", "failed")
            or task["payload"]["task_id"] != prior["task_id"]
            or task["payload"]["monthly_binding"] != prior["monthly_binding"]
            or task["payload"]["definitions"] != prior["definitions"]
            or task["payload"]["factor_names"] != prior["factor_names"]):
        raise ValueError("native failure or frozen payload not confirmed")
    plan = prior["monthly_binding"]
    if str(original["task_id"]) != str(payload["resumed_from_task_id"]):
        raise ValueError("original dispatch key changed")
    incident = incident_task(original, prior)
    if not incident and (str(original["task_id"]) == INCIDENT["dispatch"] or prior["task_id"] == INCIDENT["worker"]
                         or (plan["binding_digest"] == INCIDENT["binding"] and remote == INCIDENT["remote"])):
        raise ValueError("incident attempt identity changed")
    if incident and frozen(prior) != INCIDENT["batch"]:
        raise ValueError("incident authority changed")
    if attempt_path(plan, prior["task_id"]).is_file() and not incident:
        return
    if ((not incident and prior.get("compute_isolation") != CONTRACT)
            or frozen(prior) != frozen(payload) or frozen(task["payload"]) != frozen(prior)):
        raise ValueError("unverified full retry")
    if incident:
        payload["zero_base"] = await _verify_incident(client, task, prior, None, runtime_manifest)
        return
    if not failed_exit(await client.get_scheduler_results(remote), remote, prior["task_id"]):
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
    await _verify_incident(client, native, payload, state, check_runtime)
    if native["status"] == "fail":
        return "already_failed"
    response = await client.proxy_request(
        "POST", f"scheduler/tasks/{remote}/status", json_body={"status": "fail"})
    response.raise_for_status()
    final = (await client.get_scheduler_task(remote))["task"]
    if final["status"] != "fail" or str(final["id"]) != remote or final["payload"] != native["payload"]:
        raise ValueError("native failure readback missing")
    await _verify_incident(client, final, payload, state, check_runtime)
    return "reconciled_failed"


def runtime_manifest(state, status):
    """The worker owns /proc, logs and ledgers. Only a fresh manifest crosses the boundary."""
    import subprocess
    import time

    probe = Path(__file__).resolve().parents[2] / "scripts" / "inspect_custom_compute_orphan_wsl.py"
    command = ["python3", "-I", str(probe)]
    if os.name == "nt":
        # Resolve the reviewed source via the worker's normal WSL mapping.
        command = ["wsl.exe", "-d", "Ubuntu", "--cd", str(probe.parent), "--", "python3", "-I", probe.name]
    request = json.dumps(dict(state=str(state) if state is not None else None, incident=INCIDENT, status=status))
    check = subprocess.run(command, input=request, check=True, timeout=15, text=True, capture_output=True)
    result = json.loads(check.stdout)
    if (result.get("remote") != INCIDENT["remote"] or not 0 <= time.time() - result["observed"] <= 15
            or int(result["restored_pid"]) <= 1):
        raise ValueError("runtime evidence unavailable")
    return result


if __name__ == "__main__":
    import argparse
    import asyncio

    from ..dispatch_service import DispatchService

    parser = argparse.ArgumentParser(description="Owner repair of incident 286 after service restoration")
    parser.add_argument("--mark-orphan-failed", required=True, choices=[INCIDENT["dispatch"]])
    parser.add_argument("--scheduler-state", required=True, help="absolute scheduler state directory on the worker")
    args = parser.parse_args()
    service = DispatchService()
    original = service.get_task(args.mark_orphan_failed)
    if not original or not original.get("node_id"):
        raise SystemExit("incident controller row unavailable")
    node_client = service.get_node_client(original["node_id"])
    print(asyncio.run(reconcile_orphan(node_client, original, args.scheduler_state, runtime_manifest)))
