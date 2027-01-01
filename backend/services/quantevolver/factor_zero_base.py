"""Fail closed on unindexed monthly workspaces. Preserve original evidence."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import uuid
from datetime import datetime, timezone
from typing import Any

from . import wsl_custom_compute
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


# The first deployed retry didn't persist frozen_batch. Only these historical
# bytes, attached to the original pinned claim, qualify for that exception.
LEGACY_RETRY = dict(
    worker="official_factor_retry_1798475239304_80236",
    dispatch="03db9990-9588-4711-b585-e94666b7b4c0",
    remote="287",
    progress="a97455e5763749c6873c1baf3533639d727645a327cd916cd43b86f4e43df5ff",
    recovery="e06ac5aab84f6d6a160ee4242de79f5f08dfa7e9f951074c5140e5405b4ad5c8",
)


def _worker_key(value):
    if (not isinstance(value, str) or not value or value.strip(" .") != value or ".." in value
            or any(c in value for c in "/\\:\0")):
        raise ValueError("invalid attempt key")
    return value


def _progress(root, worker, payload, fingerprint, previous):
    from .monthly_factor_plan import digest

    data = (root / "checkpoints" / f"{worker}.progress.json").read_bytes()
    row = json.loads(data)
    required = dict(schema_version="official_factor_compute_progress_v1", task_id=worker,
                    status="running", total_factors=len(payload["factor_names"]),
                    active_factor_names=[], completed_count=0, value_ready_count=0,
                    success_count=0, failed_count=0)
    if not isinstance(row, dict) or any(type(row.get(k)) is not type(v) or row[k] != v for k, v in required.items()):
        raise ValueError("zero progress not proven")
    if row.get("last_event") == "worker_admission_denied":
        scope = row.get("scope")
        if not isinstance(scope, dict) or any(type(scope.get(k)) is not int or scope[k] != 0 for k in (
                "running_workers", "additional_workers", "effective_max_workers")):
            raise ValueError("unverified pre-launch denial")
    elif row.get("last_event") != "factor_plan_ready":
        raise ValueError("unexpected zero progress event")
    checksum = sha(data)
    if worker == INCIDENT["worker"]:
        if (previous or (payload["binding_digest"], root.parent.name, checksum, fingerprint) != (
                INCIDENT["binding"], INCIDENT["version"], INCIDENT["progress"], INCIDENT["batch"])):
            raise ValueError("unbound incident progress")
    elif worker == LEGACY_RETRY["worker"]:
        if (previous != LEGACY_RETRY["recovery"] or checksum != LEGACY_RETRY["progress"]
                or fingerprint != INCIDENT["batch"] or row.get("roster_digest") != INCIDENT["roster"]):
            raise ValueError("unbound legacy retry")
    elif (row.get("frozen_batch") != fingerprint
          or (previous and row.get("roster_digest") != digest(sorted(payload["factor_names"])))):
        raise ValueError("unbound progress")
    return checksum


def _claim_name(number):
    return "recovery.json" if number == 1 else f"recovery.{number}.json"


def _claim_record(proof, dispatch, attempt):
    return dict(**proof, dispatch=dispatch, attempt=attempt, calc_batch_id=str(uuid.UUID(proof["version"])))


def inspect_empty(payload, worker):
    root, proofs = inspect_chain(payload, worker)
    return root, proofs[-1]


def inspect_chain(payload, worker, *, staging=None):
    """Reconstruct each worker's proof from disk, in claim order through the tip."""
    plan = payload["monthly_binding"]
    _worker_key(worker)
    if len(plan["binding_digest"]) != 64 or bytes.fromhex(plan["binding_digest"]).hex() != plan["binding_digest"]:
        raise ValueError("invalid monthly digest")
    base = staging if staging is not None else generation_root(plan)
    if base.is_symlink() or (staging is None and published_root(plan)) or payload.get("cache_generation") is not None:
        raise ValueError("base or persisted attempt exists")
    versions = list(base.iterdir())
    if len(versions) != 1 or uuid.UUID(versions[0].name).hex != versions[0].name:
        raise ValueError("ambiguous unpublished generation")
    folder = versions[0]
    root = folder / "factor_values"
    if (folder.is_symlink() or root.is_symlink() or (folder / "base.json").is_symlink()
            or not (folder / "base.json").is_file()
            or json.loads((folder / "base.json").read_bytes()) is not None
            or {p.name for p in root.iterdir()} != {"single", "checkpoints"}
            or any(p.is_symlink() for p in root.iterdir()) or any((root / "single").iterdir())):
        raise ValueError("workspace is not empty staging")
    claims = []
    paths = {p.name: p for p in folder.iterdir() if p.name not in ("base.json", "factor_values")}
    for number in range(1, len(paths) + 1):
        path = paths.get(_claim_name(number))
        if not path or path.is_symlink() or not path.is_file():
            raise ValueError("unexpected staging artifacts")
        data = path.read_bytes()
        record = json.loads(data)
        if not isinstance(record, dict) or not isinstance(record.get("dispatch"), str) or not record["dispatch"]:
            raise ValueError("invalid recovery")
        claims.append((record, sha(data)))

    workers = [_worker_key(r.get("worker")) for r, _ in claims] + [worker]
    if payload.get("task_id") == worker and not claims and (
            "zero_base" in payload or payload.get("resumed_from_task_id") is not None
            or payload.get("resume_attempt_id") is not None):
        raise ValueError("missing recovery claim")
    expected = {f"{key}.progress.json" for key in workers}
    files = list((root / "checkpoints").iterdir())
    if (len(set(key.casefold() for key in workers)) != len(workers)
            or {p.name for p in files} != expected or any(p.is_symlink() or not p.is_file() for p in files)):
        raise ValueError("ambiguous attempt progress")
    fingerprint = frozen(payload)
    ancestors = []
    proofs = []
    previous = None
    for i, key in enumerate(workers):
        checksum = _progress(root, key, payload, fingerprint, previous)
        proof = dict(version=folder.name, worker=key, frozen_batch=fingerprint, progress=checksum)
        if previous:
            proof.update(previous_recovery=previous, ancestors=list(ancestors))
        proofs.append(proof)
        if i == len(claims):
            return root, proofs
        record, previous = claims[i]
        dispatch = record["dispatch"]
        if (record != _claim_record(proof, dispatch, workers[i + 1])
                or any(a["dispatch"] == dispatch for a in ancestors)
                or (key == INCIDENT["worker"] and dispatch != INCIDENT["dispatch"])
                or (key == LEGACY_RETRY["worker"] and dispatch != LEGACY_RETRY["dispatch"])):
            raise ValueError("broken recovery chain")
        if i + 1 == len(claims) and payload.get("task_id") == worker:
            if (payload.get("zero_base") != proof or payload.get("resumed_from_task_id") != dispatch
                    or payload.get("resume_attempt_id") != key):
                raise ValueError("failed source differs from claim")
        ancestors.append(dict(dispatch=dispatch, worker=key))


def validate_successor(payload, proof):
    dispatch = payload.get("resumed_from_task_id")
    attempt = _worker_key(payload["task_id"])
    ancestors = proof.get("ancestors", [])
    if (proof["worker"] == INCIDENT["worker"] and dispatch != INCIDENT["dispatch"]
            or proof["worker"] == LEGACY_RETRY["worker"] and dispatch != LEGACY_RETRY["dispatch"]):
        raise ValueError("incorrect incident lineage")
    if (payload["zero_base"] != proof or not isinstance(dispatch, str) or not dispatch
            or dispatch in {a["dispatch"] for a in ancestors}
            or attempt.casefold() in {a["worker"].casefold() for a in [*ancestors, proof]}):
        raise ValueError("retry staging changed")


def verify_ancestor_entry(prior, ancestors, proofs, index):
    """A dispatch carries its parent's proof. The original has no entry proof."""
    previous = ancestors[index - 1] if index else None
    if (not isinstance(prior, dict) or prior.get("task_id") != ancestors[index]["worker"]
            or prior.get("cache_generation") is not None
            or prior.get("resumed_from_task_id") != (previous and previous["dispatch"])
            or prior.get("resume_attempt_id") != (previous and previous["worker"])
            or ("zero_base" in prior if not index else prior.get("zero_base") != proofs[index - 1])):
        raise ValueError("failed ancestor differs from recovery chain")


def claim(payload):
    root, proof = inspect_empty(payload, payload["resume_attempt_id"])
    validate_successor(payload, proof)
    # Contenders for the same parent always race on the same name. A torn
    # claim, or a claim without its own progress, blocks further recovery.
    path = root.parent / _claim_name(len(proof.get("ancestors", [])) + 1)
    with path.open("x", encoding="utf8") as file:
        json.dump(_claim_record(proof, payload["resumed_from_task_id"], payload["task_id"]), file)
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


async def _verify_native_failure(client, original, prior, payload, *, source):
    """Verify one native exit. Only a direct indexed source may skip empty staging."""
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
    if source and str(original["task_id"]) != str(payload["resumed_from_task_id"]):
        raise ValueError("original dispatch key changed")
    incident = incident_task(original, prior)
    if not incident and (str(original["task_id"]) == INCIDENT["dispatch"] or prior["task_id"] == INCIDENT["worker"]
                         or (plan["binding_digest"] == INCIDENT["binding"] and remote == INCIDENT["remote"])):
        raise ValueError("incident attempt identity changed")
    if incident and frozen(prior) != INCIDENT["batch"]:
        raise ValueError("incident authority changed")
    legacy = prior["task_id"] == LEGACY_RETRY["worker"]
    if legacy or str(original["task_id"]) == LEGACY_RETRY["dispatch"]:
        if not legacy or str(original["task_id"]) != LEGACY_RETRY["dispatch"] or remote != LEGACY_RETRY["remote"]:
            raise ValueError("legacy retry identity changed")
    if source and not incident and not legacy and attempt_path(plan, prior["task_id"]).is_file():
        if not prior.get("logical_roster") and not payload.get("source_cache"):
            from .factor_compute_preflight import indexed_source

            marker, _, _ = indexed_source(plan, prior["task_id"], requested=payload["factor_names"],
                                          source_requested=prior["factor_names"])
            if marker["base"] != prior.get("cache_generation"):
                raise ValueError("retry base changed")
            if not marker.get("publish_only"):
                payload["resume_requested"] = list(prior["factor_names"])
        return False
    if ((not incident and prior.get("compute_isolation") != CONTRACT)
            or frozen(prior) != frozen(payload) or frozen(task["payload"]) != frozen(prior)):
        raise ValueError("unverified full retry")
    if incident:
        await _verify_incident(client, task, prior, None, runtime_manifest)
        return True
    if any(task["payload"].get(k) != prior.get(k) for k in (
            "zero_base", "resume_attempt_id", "resumed_from_task_id", "compute_isolation", "cache_generation")):
        raise ValueError("native retry lineage changed")
    results = await client.get_scheduler_results(remote)
    if (not failed_exit(results, remote, prior["task_id"])
            or ((legacy or prior.get("zero_base")) and results["items"][0].get("worker_task_id") != prior["task_id"])):
        raise ValueError("native crash result unavailable")
    return True


async def verify_retry(client, original, prior, payload, *, get_dispatch=None):
    """Read every native exit before opening the submission transaction."""
    from .monthly_factor_plan import digest

    if not await _verify_native_failure(client, original, prior, payload, source=True):
        return {}
    _, proofs = inspect_chain(prior, prior["task_id"])
    proof = proofs[-1]
    verified = {}
    remotes = {str(original["remote_task_id"])}
    # Walk back to 286 last so its fresh worker-wide idle check covers the chain.
    ancestors = proof.get("ancestors", [])
    for index in reversed(range(len(ancestors))):
        ancestor = ancestors[index]
        dispatch = ancestor["dispatch"]
        row = get_dispatch(dispatch) if get_dispatch else None
        if (not row or str(row["task_id"]) != dispatch or row["status"] != "failed"
                or row["task_type"] != "official_factor_full_compute"
                or str(row["node_id"]) != str(original["node_id"]) or not row["remote_task_id"]):
            raise ValueError("failed ancestor dispatch unavailable")
        config = row["config"]
        config = json.loads(config) if isinstance(config, str) else config
        previous = config["payload"]
        remote = str(row["remote_task_id"])
        if (remote in remotes or previous["task_id"] != ancestor["worker"]
                or config.get("dataset_binding") != prior["monthly_binding"]["dataset_binding"]):
            raise ValueError("ancestor identity changed")
        await _verify_native_failure(client, row, previous, payload, source=False)
        verify_ancestor_entry(previous, ancestors, proofs, index)
        remotes.add(remote)
        verified[dispatch] = (remote, digest(config))
    payload["zero_base"] = proof
    return verified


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
    inspect_empty(payload, payload["task_id"])
    if native["status"] == "fail":
        return "already_failed"
    response = await client.proxy_request(
        "POST", f"scheduler/tasks/{remote}/status", json_body={"status": "fail"})
    response.raise_for_status()
    final = (await client.get_scheduler_task(remote))["task"]
    if final["status"] != "fail" or str(final["id"]) != remote or final["payload"] != native["payload"]:
        raise ValueError("native failure readback missing")
    await _verify_incident(client, final, payload, state, check_runtime)
    inspect_empty(payload, payload["task_id"])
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

SOURCE_DISPATCH = "ba7f23a4-d907-4ad0-84b3-0f326fc35848"


def require_incident(source_id, remotes, proof, prior):
    ancestors = proof.get("ancestors", [])
    if (source_id != SOURCE_DISPATCH or remotes != [INCIDENT["remote"], LEGACY_RETRY["remote"], "288"]
            or ancestors != [dict(dispatch=a["dispatch"], worker=a["worker"]) for a in (INCIDENT, LEGACY_RETRY)]
            or proof["version"] != INCIDENT["version"] or proof["frozen_batch"] != INCIDENT["batch"]
            or frozen(prior) != INCIDENT["batch"] or proof["worker"] != prior["task_id"]
            or len(prior["factor_names"]) != 606 or len(prior["definitions"]) != 606):
        raise ValueError("historical_lineage_changed")


def claim_continuation(payload):
    from .compute_generation_transfer import install_empty_generation, verify_recovery_history
    from .factor_identity import verify_continuation

    prior = verify_continuation(payload)
    root = install_empty_generation(payload, prior)
    proof = payload["zero_base"]
    validate_successor(payload, proof)
    path = root.parent / _claim_name(len(proof["ancestors"]) + 1)
    with path.open("x", encoding="utf8") as stream:
        json.dump(_claim_record(proof, SOURCE_DISPATCH, payload["task_id"]), stream)
        stream.flush()
        os.fsync(stream.fileno())
    verify_recovery_history(root.parent, payload)
    return root, None


class OfficialFactorComputeProgressReceipt:
    """Persist restart-safe, factor-level progress without changing the official snapshot."""

    def __init__(self, task_id: str) -> None:
        from .official_factor_batch_compute_service import OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR

        self._task_id = task_id
        self._path = OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR / f"{task_id}.progress.json"
        self._total = 0
        self._value_ready: set[str] = set()
        self._completed: dict[str, bool] = {}
        self._active: set[str] = set()
        self._status = "running"
        self._last_event = ""

    def observe(self, event: dict[str, Any]) -> None:
        event_type = str(event.get("type") or "")
        if event_type == "factor_plan_ready":
            self._total = int(event.get("eligible_count") or 0)
        elif event_type == "factor_started":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.add(name)
        elif event_type == "factor_done":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._value_ready.add(name)
        elif event_type == "factor_failed":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.discard(name)
                self._completed[name] = False
        elif event_type == "metric_done":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.discard(name)
                self._completed[name] = bool(event.get("ok"))
        elif event_type in {"success", "failed"}:
            self._status = "success" if event_type == "success" else "failed"
            result = event.get("result")
            if isinstance(result, dict):
                runtime_validation = result.get("runtime_validation")
                factor_results = runtime_validation.get("factor_results", []) if isinstance(runtime_validation, dict) else []
                for item in factor_results:
                    if isinstance(item, dict) and item.get("name"):
                        self._completed[str(item["name"])] = bool(item.get("success"))
        if "active_factor_names" in event:
            self._active = set(event["active_factor_names"])
        # A pre-load refusal refreshes scope without advancing the zero-output
        # checkpoint that factor_zero_base verifies before a same-batch retry.
        if event_type != "worker_admission_denied" or self._last_event != "factor_plan_ready":
            self._last_event = event_type
        self._write(self._last_event)

    def _write(self, event_type: str) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        success_count = sum(1 for ok in self._completed.values() if ok)
        failed_count = sum(1 for ok in self._completed.values() if not ok)
        payload = {
            "schema_version": "official_factor_compute_progress_v1",
            "scope": wsl_custom_compute.last_proof,
            "frozen_batch": getattr(self, "frozen_batch", None),
            "roster_digest": getattr(self, "roster_digest", None),
            "task_id": self._task_id,
            "status": self._status,
            "total_factors": self._total,
            "value_ready_count": len(self._value_ready),
            "completed_count": len(self._completed),
            "success_count": success_count,
            "failed_count": failed_count,
            "active_factor_names": sorted(self._active),
            "last_event": event_type,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        tmp = self._path.with_suffix(".progress.json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self._path)
