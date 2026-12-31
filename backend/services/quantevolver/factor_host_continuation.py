"""Controller-side projection of a frozen attempt. No submit, claim, or re-sign here."""
from __future__ import annotations

import asyncio
import json

from . import factor_zero_base as lineage
from .factor_compute_preflight import active_compute, catalog_digest, inspect_generation
from .factor_identity import batch_identity, logical_inputs
from .monthly_factor_plan import digest, preview, resolve_monthly_plan, verify_worker
from .task_admission import COMMANDS, LOCAL, REMOTE, scheduler_records

FULL = "official_factor_full_compute"


def verify_projection(prior, target, catalog):
    """Validate each physical authority independently before comparing economic inputs."""
    source = prior["monthly_binding"]
    verify_worker(prior)
    verify_worker(dict(monthly_binding=target, dataset_binding=target["dataset_binding"], **preview(target)))
    if (source["dataset_binding"]["node_id"] == target["dataset_binding"]["node_id"]
            or source["binding_digest"] == target["binding_digest"]
            or logical_inputs(source) != logical_inputs(target)
            or source["manifest"] != target["manifest"] or source["calendar"] != target["calendar"]
            or source["execution"] != "TWAP"):
        raise ValueError("continuation_release_changed")
    roster = catalog["logical_roster"]
    if prior.get("catalog_digest") is not None and prior["catalog_digest"] != catalog_digest(catalog):
        raise ValueError("continuation_catalog_changed")
    if (not roster or catalog["definitions"] != prior["definitions"]
            or set(roster) != set(prior["definitions"])
            or sorted(v[0] for v in roster.values()) != sorted(prior["factor_names"])
            or any(prior["definitions"][k]["digest"] != sha[:16] for k, (_, sha) in roster.items())):
        raise ValueError("continuation_roster_changed")
    identity = batch_identity(source, roster)
    if identity["logical_binding_digest"] != batch_identity(target, roster)["logical_binding_digest"]:
        raise ValueError("continuation_contract_changed")
    return dict(source_node_id=source["dataset_binding"]["node_id"],
                target_node_id=target["dataset_binding"]["node_id"],
                source_binding_digest=source["binding_digest"], target_binding_digest=target["binding_digest"],
                logical_binding_digest=identity["logical_binding_digest"], catalog_sha256=catalog_digest(catalog),
                roster_sha256=digest(roster), frozen_batch=lineage.frozen(prior))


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
print(json.dumps(dict(scanned=observed,active=active,observed_at=int(time.time()))))
"""
    try:
        result = run_headless(command, input=program.encode(), env=env, capture_output=True, timeout=12, check=True)
        evidence = json.loads(result.stdout)
    except (OSError, subprocess.SubprocessError, TypeError, ValueError):
        raise ValueError("continuation_native_observation_unavailable") from None
    if (not isinstance(evidence, dict) or type(evidence.get("scanned")) is not int or evidence["scanned"] < 2
            or type(evidence.get("active")) is not int or evidence["active"] != 0):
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


async def preview_empty_retry(service, source_id, target_node):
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
    record["frozen_recovery"] = proof
    record["roster_digest"] = digest(sorted(prior["factor_names"]))
    result = await preflight_task_candidates(FULL, options, get_node=service.get_node)
    if result["selected_node_id"] and (result["selected_node_id"] != target_node
                                       or result["dataset_binding"] != envelope):
        raise ValueError("continuation_destination_changed")
    destination = next((r for r in result["candidates"] if r["node_id"] == target_node), None)
    if len(result["candidates"]) != 1 or not destination or result.get("pinned") is not True:
        raise ValueError("continuation_route_not_pinned")
    record["destination_envelope_sha256"] = digest(envelope)
    record["receipt_sha256"] = digest(record)
    return dict(**result, continuation=record, admitted=bool(result["selected_node_id"]), read_only=True)
