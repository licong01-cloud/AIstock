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
    chain = [verified[item["dispatch"]][0] for item in ancestors] + [str(row["remote_task_id"])]
    if len(set(chain)) != len(chain) or len(verified) != len(ancestors):
        raise ValueError("ambiguous_native_attempt")
    await asyncio.gather(check_native_idle(origin), check_native_idle(destination))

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
    if prior.get("supplemental_data_dir"):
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
