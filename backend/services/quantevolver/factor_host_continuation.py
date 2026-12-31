"""Controlled projection and single-use submission of the frozen monthly incident."""
from __future__ import annotations

import asyncio
import json

from . import factor_zero_base as lineage
from .factor_compute_preflight import active_compute, generation_root, inspect_generation
from .factor_identity import batch_identity, logical_inputs, verify_projection
from .monthly_factor_plan import digest, preview, resolve_monthly_plan
from .task_admission import COMMANDS, LOCAL, REMOTE, scheduler_records

FULL = "official_factor_full_compute"


def inspect_native_processes(node):
    """A scheduler tombstone cannot exclude an orphaned custom scope after a disconnect."""
    import shlex
    import subprocess
    from ..dataset_release.monthly_subprocess import run_headless
    from .task_admission import _node1_ssh, node_runtime_settings

    settings = node_runtime_settings()
    env = None
    if node == LOCAL:
        command = ["wsl.exe", "-d", settings.wsl_distro, "--", settings.wsl_python, "-I", "-B", "-"]
    elif node == REMOTE and not settings.node1_host.startswith("-"):
        command, env = _node1_ssh(settings.node1_host, "exec " + shlex.join(
            [settings.node1_python, "-I", "-B", "-"]))
    else:
        raise ValueError("continuation_node_unknown")
    # Only return counts. Never export process command lines or environments.
    program = """
from pathlib import Path
import json, os, time
observed = active = 0
patterns = (b'run_official_factor_full_compute_wsl.py', b'run_official_evaluation_wsl.py',
            b'run_correlation_compute_wsl.py')
for process in Path('/proc').glob('[0-9]*'):
    if process.name == str(os.getpid()):
        continue
    try:
        command = (process/'cmdline').read_bytes()
        group = (process/'cgroup').read_bytes()
    except (ProcessLookupError, FileNotFoundError):
        continue
    observed += 1
    if any(name in command for name in patterns) or b'/qe-training.slice/qe-job-' in group:
        active += 1
# Inspect the same operator runtime directory as wsl_custom_compute.reserve.
# Stale, provably dead owners are not active. Unreadable state is not idle.
runtime = Path('/run/user') / str(os.getuid())
ledger = runtime / "aistock-qe-memory" / "leases.json"
leases = 0
if not runtime.is_dir() or runtime.stat().st_uid != os.getuid() or ledger.parent.is_symlink():
    raise RuntimeError("runtime authority unavailable")
if ledger.is_symlink():
    raise RuntimeError("invalid lease ledger")
if ledger.exists():
    records = json.loads(ledger.read_bytes())
    if not isinstance(records, dict) or ledger.stat().st_uid != os.getuid():
        raise RuntimeError("invalid lease owner")
    for entry in records.values():
        pid = entry["pid"]
        if type(pid) is not int or pid < 1 or not entry["unit"] or not entry["start"]:
            raise RuntimeError("unidentified lease")
        if (Path("/proc") / str(pid)).exists():
            leases += 1
print(json.dumps(dict(scanned=observed,active=active,leases=leases,observed_at=int(time.time()))))
"""
    try:
        result = run_headless(command, input=program.encode(), env=env, capture_output=True, timeout=12, check=True)
        evidence = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, TypeError, ValueError):
        raise ValueError("continuation_native_observation_unavailable") from None
    if (not isinstance(evidence, dict) or type(evidence.get("scanned")) is not int or evidence["scanned"] < 2
            or type(evidence.get("active")) is not int or evidence["active"] != 0
            or type(evidence.get("leases")) is not int or evidence["leases"] != 0):
        raise ValueError("continuation_native_job_active")
    return evidence


async def check_native_idle(client):
    """A negative controller observation alone cannot prove a native exit."""
    metrics = await client.get_system_metrics()
    rows = scheduler_records(await client.list_scheduler_tasks())
    raw = metrics.get("running_tasks")
    # The old scheduler exports a literal "None" for a manual discovery
    # with a null id. Resolve the whole list; a missing or anonymous compute is busy.
    if not isinstance(raw, list) or any(x != "None" for x in raw):
        raise ValueError("native_execution_unresolved")
    placeholders = [r for r in rows if r.get("id") is None and r["status"] == "running"]
    if len(placeholders) != len(raw) or any(
            r["task_type"] != "rdagent" or r.get("source") != "scheduler" or r.get("command") not in COMMANDS
            for r in placeholders):
        raise ValueError("unresolved_native_scheduler_identity")
    for row in rows:
        if (row["task_type"] in (FULL, "official_evaluation", "correlation_compute")
                or row.get("command") in (FULL, "official_evaluation", "correlation_compute")):
            if row["status"] not in ("success", "completed", "fail", "failed", "cancelled", "canceled"):
                raise ValueError("native_compute_still_active")


async def audit_empty_retry(service, source_id, target_node):
    """Resolve only from persisted keys. Never accept a caller-supplied binding or worker identity."""
    if source_id != lineage.SOURCE_DISPATCH or target_node != REMOTE:
        raise ValueError("invalid_continuation_source")
    row = service.get_task(source_id)
    if (not row or str(row["task_id"]) != source_id or row["status"] != "failed"
            or row["task_type"] != FULL or not row["remote_task_id"]
            or {row["node_id"], target_node} != {LOCAL, REMOTE}):
        raise ValueError("invalid_continuation_source")
    config = row["config"]
    if isinstance(config, str):
        config = json.loads(config)
    prior = config["payload"]
    source = prior["monthly_binding"]
    if (prior.get("logical_binding_digest") is not None or prior.get("cache_generation") is not None
            or config["dataset_binding"] != source["dataset_binding"]
            or row["node_id"] != source["dataset_binding"]["node_id"]):
        raise ValueError("unexpected_continuation_lineage")
    target = await asyncio.to_thread(resolve_monthly_plan, target_node, {})
    if source["dataset_binding"]["binding_sha256"] == target["dataset_binding"]["binding_sha256"]:
        raise ValueError("ambiguous_target_envelope")
    if not prior.get("factor_names") or len(set(prior["factor_names"])) != len(prior["factor_names"]):
        raise ValueError("continuation_source_changed")
    if prior.get("monthly_binding", {}).get("binding_digest") == target.get("binding_digest"):
        raise ValueError("continuation_target_unchanged")
    catalog = await asyncio.to_thread(inspect_generation, source, prior["factor_names"])
    record = verify_projection(prior, target, catalog)
    target_root = generation_root(target)
    if target_root.is_symlink() or (target_root.exists() and any(target_root.iterdir())):
        raise ValueError("continuation_destination_occupied")
    if (target["dataset_binding"]["node_id"] != target_node
            or prior.get("workers") != 1 or prior.get("compute_device") not in (None, "cpu")
            or any(row.get("state") != "enabled" for row in prior["definitions"].values())):
        raise ValueError("continuation_resource_or_catalog_changed")
    origin = service.get_node_client(row["node_id"])
    destination = service.get_node_client(target_node)
    candidate = dict(prior, resumed_from_task_id=source_id)
    verified = await lineage.verify_retry(origin, row, prior, candidate, get_dispatch=service.get_task)
    proof = candidate.get("zero_base")
    if not verified or not proof or proof["worker"] != prior["task_id"]:
        raise ValueError("empty_staging_unverified")
    ancestors = proof.get("ancestors", [])
    chain = [str(verified[item["dispatch"]][0]) for item in ancestors] + [str(row["remote_task_id"])]
    if len(set(chain)) != len(chain) or len(verified) != len(ancestors):
        raise ValueError("ambiguous_native_attempt")
    lineage.require_incident(source_id, chain, proof, prior)
    record["ancestor_configs"] = verified
    record["source_remote_id"] = str(row["remote_task_id"])
    record["catalog_batches"] = catalog["batches"]
    await asyncio.gather(check_native_idle(origin), check_native_idle(destination))
    scans = await asyncio.gather(*(asyncio.to_thread(inspect_native_processes, node) for node in (LOCAL, REMOTE)))
    record["process_observations"] = dict(zip((LOCAL, REMOTE), scans))

    # Also look for a submitted successor, including one with unknown submission outcome.
    # Admission rechecks under the logical transaction lock before inserting a generation claim.
    projection = dict(candidate, monthly_binding=target, logical_binding_digest=record["logical_binding_digest"])
    if await asyncio.to_thread(active_compute, target, projection):
        raise ValueError("continuation_already_claimed")
    return dict(**record, preserved_cache_generation=proof["version"], verified_ancestors=chain,
                source_attempt=prior["task_id"], source_receipt=proof, logical_roster=catalog["logical_roster"],
                contract_sha256=digest(logical_inputs(source)), workers=prior["workers"],
                roster_size=len(prior["definitions"]), native_idle=[LOCAL, REMOTE],
                source_dispatch=source_id, source_config_sha256=digest(config),
                recovery_digest=digest(proof), target_dataset_binding=target["dataset_binding"], target_plan=target)


async def preview_empty_retry(service, source_id, target_node, *, submission=None):
    """Read-only. Target envelope is regenerated after validation, never parsed from a submission."""
    from .node_execution import preflight_task_candidates

    record = await audit_empty_retry(service, source_id, target_node)
    plan = record.pop("target_plan")
    config = service.get_task(source_id)["config"]
    if isinstance(config, str):
        config = json.loads(config)
    if digest(config) != record["source_config_sha256"]:
        raise ValueError("continuation_source_changed")
    prior = config["payload"]
    roster = record.pop("logical_roster")
    proof = record.pop("source_receipt")
    envelope = record.pop("target_dataset_binding")
    physical = batch_identity(plan, roster)
    options = dict(node_id=target_node, dataset_binding=envelope, monthly_binding=plan,
                   compute_device="cpu", **preview(plan), **physical,
                   workers=record["workers"], factor_names=prior["factor_names"], definitions=prior["definitions"])
    if prior.get("supplemental_data_dir") or prior.get("supplemental_data_dir_wsl"):
        raise ValueError("continuation_supplemental_unmapped")
    from .compute_generation_transfer import empty_generation_bundle
    from .task_runtime_probe import code_digest

    bundle = await asyncio.to_thread(empty_generation_bundle, prior)
    if bundle["proof"] != proof:
        raise ValueError("continuation_progress_changed")
    record["staging_sha256"] = bundle["sha256"]
    record["code_sha256"] = code_digest(FULL)
    if not record["code_sha256"]:
        raise ValueError("continuation_code_unverified")
    record["frozen_recovery"] = proof
    record["roster_digest"] = digest(sorted(prior["factor_names"]))
    options.update(_for_submission=True, task_id=(submission or {}).get("worker", prior["task_id"]),
                   max_workers=1)
    result = await preflight_task_candidates(FULL, options, get_node=service.get_node)
    if result["selected_node_id"] and (result["selected_node_id"] != target_node
                                       or result["dataset_binding"] != envelope):
        raise ValueError("continuation_destination_changed")
    destination = next((r for r in result["candidates"] if r["node_id"] == target_node), None)
    if len(result["candidates"]) != 1 or not destination or result.get("pinned") is not True:
        raise ValueError("continuation_route_not_pinned")
    record["destination_envelope_sha256"] = digest(envelope)
    record["target_plan_sha256"] = digest(plan)
    record["worker_release"] = destination.get("monthly_tools")
    record["launch_sha256"] = digest(destination.get("worker_launch"))
    if result["selected_node_id"] and (not destination.get("monthly_tools") or not destination.get("worker_launch")
                                       or destination.get("blockers") != [] or not destination.get("admitted")):
        raise ValueError("continuation_runtime_unverified")
    scans = record.pop("process_observations")
    receipt = digest(record)
    pins = dict(preview_receipt_sha256=receipt, expected_source_config_sha256=record["source_config_sha256"],
                expected_recovery_digest=record["recovery_digest"],
                expected_cache_generation=record["preserved_cache_generation"])
    if submission is not None:
        if not result["selected_node_id"]:
            raise ValueError("continuation_target_unavailable")
        submission.update(plan=plan, record=record, projection=verify_projection(
            prior, plan, dict(names={k: v[0] for k, v in roster.items()}, definitions=prior["definitions"],
                              batches=record["catalog_batches"], logical_roster=roster)),
            prior=prior, roster=roster, bundle=bundle, destination=destination, pins=pins)
    result = {**result, "candidates": [
        {k: v for k, v in item.items() if k != "worker_launch"} for item in result["candidates"]
    ]}
    return dict(**result, preview_receipt_sha256=receipt, source_config_sha256=record["source_config_sha256"],
                recovery_digest=record["recovery_digest"], cache_generation=record["preserved_cache_generation"],
                continuation=dict(record, receipt_sha256=receipt),
                process_observations=scans, admitted=bool(result["selected_node_id"]), read_only=True)

AUTH_ACTION = "official_factor_full_compute.host_continuation"


def verify_grant(operation):
    """Only a controller-owned, read-only per-operation grant can authorize rebinding."""
    import os
    import re
    from datetime import datetime, timezone
    from pathlib import Path

    ref = operation["authorization_ref"]
    directory = os.environ.get("AISTOCK_HOST_CONTINUATION_GRANTS")
    if (not directory or not Path(directory).is_absolute()
            or not re.fullmatch("HC_[A-Za-z0-9_-]{12,96}", ref)):
        raise ValueError("continuation_authority_missing")
    path = Path(directory) / (ref + ".json")
    try:
        if path.parent.is_symlink() or path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
            raise ValueError
        grant = json.loads(path.read_bytes())
        if not isinstance(grant, dict):
            raise ValueError
        deadline = datetime.fromisoformat(grant["expires_at"])
        if (grant["action"] != AUTH_ACTION or grant["operation"] != operation
                or grant["status"] != "approved" or grant["consumed"] != 0 or grant["limit"] != 1
                or type(grant["consumed"]) is not int or type(grant["limit"]) is not int
                or deadline <= datetime.now(timezone.utc)):
            raise ValueError
    except (OSError, KeyError, TypeError, ValueError):
        raise ValueError("continuation_authority_invalid") from None
    return digest(grant)


def lookup_dispatch(operation):
    from ...db.pg_pool import get_conn
    from psycopg2.extras import RealDictCursor

    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        return existing_dispatch(cur, operation)


def existing_dispatch(cur, operation):
    """The dispatch itself is the durable consumption receipt, even on an ambiguous network exit."""
    cur.execute("""
        SELECT task_id, status, remote_task_id, config -> 'continuation_grant' AS grant
        FROM infra.dispatch_tasks
        WHERE config -> 'continuation_grant' -> 'operation' ->> 'idempotency_key' = %s
           OR config -> 'continuation_grant' -> 'operation' ->> 'authorization_ref' = %s
           OR config #>> '{payload,resumed_from_task_id}' = %s
    """, (operation["idempotency_key"], operation["authorization_ref"], operation["source_dispatch_id"]))
    rows = cur.fetchall()
    if not rows:
        # An operator may archive a dispatch before its job record ages out.
        # Losing the worker address must not restore the consumed grant.
        cur.execute("""
            SELECT job_id FROM market.ingestion_jobs
            WHERE summary -> 'continuation_grant' -> 'operation' ->> 'idempotency_key' = %s
               OR summary -> 'continuation_grant' -> 'operation' ->> 'authorization_ref' = %s
               OR summary -> 'continuation_grant' -> 'operation' ->> 'source_dispatch_id' = %s
        """, (operation["idempotency_key"], operation["authorization_ref"], operation["source_dispatch_id"]))
        if cur.fetchall():
            raise ValueError("continuation_receipt_archived")
        return None
    stored = rows[0]["grant"]
    if isinstance(stored, str):
        stored = json.loads(stored)
    if len(rows) != 1 or (stored or {}).get("operation") != operation:
        raise ValueError("continuation_already_claimed")
    row = rows[0]
    return dict(task_id=str(row["task_id"]), status=row["status"], remote_task_id=row["remote_task_id"],
                replayed=True)


def lock_authority(cur, payload):
    grant = payload["host_continuation"]["grant"]
    operation = grant["operation"]
    for key in ("authorization_ref", "idempotency_key"):
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("host-continuation:" + operation[key],))
    if existing_dispatch(cur, operation) or verify_grant(operation) != grant["sha256"]:
        raise ValueError("continuation_authority_changed")


def bind_submission(service, state, operation, grant):
    from .factor_identity import verify_continuation
    from .factor_metrics_scheduler import factor_metrics_scheduler as scheduler
    from .wsl_custom_compute import CONTRACT

    record, plan, prior = state["record"], state["plan"], state["prior"]
    source = service.get_task(record["source_dispatch"])
    config = source["config"]
    if isinstance(config, str):
        config = json.loads(config)
    if (str(source["remote_task_id"]) != record["source_remote_id"]
            or digest(config) != record["source_config_sha256"]
            or grant != verify_grant(operation) or prior.get("force") or prior.get("force_recompute")
            or prior.get("include_disabled")):
        raise ValueError("continuation_source_or_grant_changed")
    bound = dict(monthly_binding=plan, definitions=prior["definitions"], **batch_identity(plan, state["roster"]))
    payload = scheduler._build_official_full_compute_payload(
        factor_names=prior["factor_names"], options=bound, max_workers=1,
        timeout_per_factor=int(prior.get("timeout_per_factor") or 600))
    evidence = dict(original=prior, projection=state["projection"], remotes=record["verified_ancestors"],
                    batches=record["catalog_batches"], bundle=state["bundle"],
                    grant=dict(operation=operation, sha256=grant))
    evidence["receipt"] = record
    payload.update(task_id=state["worker"], compute_device="cpu", compute_isolation=CONTRACT,
                   resumed_from_task_id=record["source_dispatch"], resume_attempt_id=prior["task_id"],
                   zero_base=record["frozen_recovery"], host_continuation=evidence)
    verify_continuation(payload)
    return payload, source


async def submit_controlled(service, source_id, request):
    import uuid
    from .factor_metrics_scheduler import factor_metrics_scheduler as scheduler
    from ..dispatch_service import (
        _custom_worker_env, _merge_dataset_environment, _require_active_dispatch_payload, frozen_dataset_environment,
    )

    operation = dict(request, source_dispatch_id=source_id)
    if source_id != lineage.SOURCE_DISPATCH or request["target_node_id"] != REMOTE:
        raise ValueError("invalid_continuation_source")
    existing = await asyncio.to_thread(lookup_dispatch, operation)
    if existing:
        return existing
    grant = verify_grant(operation)
    state = dict(worker=str(uuid.uuid4()))
    try:
        await preview_empty_retry(service, source_id, request["target_node_id"], submission=state)
        if any(request[key] != value for key, value in state["pins"].items()):
            raise ValueError("continuation_preview_changed")
        payload, original = bind_submission(service, state, operation, grant)
        candidate = state["destination"]
        node = service.get_node(request["target_node_id"])
        if not node or node["node_id"] != REMOTE:
            raise ValueError("continuation_destination_changed")
        envelope = state["plan"]["dataset_binding"]
        environment = _custom_worker_env(candidate["worker_launch"])
        dataset_env = frozen_dataset_environment(envelope)
        _require_active_dispatch_payload(payload, dataset_env)
        _merge_dataset_environment(environment, dataset_env)
        config = dict(task_type=FULL, payload=payload, dataset_binding=envelope, monthly_tools=candidate["monthly_tools"],
                      continuation_grant=payload["host_continuation"]["grant"])
        data = dict(task_type=FULL, task_name="monthly_continuation_" + state["worker"], node_id=REMOTE,
                    config=config, retry_source=original, env_overrides=environment, total_loops=1,
                    verified_ancestors=state["record"]["ancestor_configs"], time_limit="72:00:00",
                    _insert_metrics_job=scheduler.continuation_job(payload))
        created = service._insert_task(data)
    except Exception:
        existing = await asyncio.to_thread(lookup_dispatch, operation)
        if existing:
            return existing
        raise
    try:
        task = await service._launch_custom(created, data, node, config, environment)
    finally:
        scheduler.monitor_continuation(created, payload)
    return dict(task_id=str(task["task_id"]), status=task["status"], remote_task_id=task.get("remote_task_id"),
                replayed=False)


def custom_scheduler_request(data, task_type, payload, env_overrides):
    """The normal and controlled paths use exactly the same native worker adapter."""
    scheduler_task_type = task_type
    scheduler_payload_payload = payload
    if task_type == "official_factor_full_compute":
        # Older workers route the full-compute handler through official_evaluation.
        scheduler_task_type = "official_evaluation"
        scheduler_payload_payload = dict(payload)
        scheduler_payload_payload.setdefault("task_type", task_type)
        scheduler_payload_payload["handler_task_type"] = task_type

    scheduler_payload = {
        "name": data["task_name"],
        "task_type": scheduler_task_type,
        "payload": scheduler_payload_payload,
        "loop_n": 1,
        "all_duration": data.get("all_duration") or data.get("time_limit") or "24:00:00",
        "env_overrides": env_overrides,
    }
    return scheduler_payload
