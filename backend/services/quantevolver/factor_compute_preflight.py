"""Generation-scoped cache, staged metric publication and read-only readiness checks."""
from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
import uuid
import os
import shutil
from typing import Any

from .monthly_factor_plan import cache_delta, current_plan, preview
from .factor_eligibility_service import FactorEligibilityService
from .factor_identity import (
    BindingConflict, batch_identity, cache_plan, check_request, inspect_source, logical_inputs,
    logical_roster, monthly_identity, verify_metric_contract, version_hex,
)

from ...data_service.moneyflow_contract import MONEYFLOW_UNIT_CONTRACT_VERSION



def factor_route(plan, options, *, correlation, resolver, submit=False):
    """Plan only new work. A legacy digest or an existing generation always pins its owner."""
    import asyncio
    from .node_execution import preflight_task_candidates
    from .task_admission import AdmissionError

    envelope = plan.get("dataset_binding") or {}
    if not envelope.get("node_id"):
        return plan, {}
    task = "correlation_compute" if correlation else "official_factor_full_compute"
    request = dict(options)
    source = options.get("source_binding_digest")
    if source:
        request["source_cache"] = {k: options.get(k) for k in (
            "source_binding_digest", "source_attempt_id", "cache_generation")}
    # Never reinterpret a pre-existing local generation as a cold start on another host.
    pinned = (options.get("node_id") or options.get("binding_digest") or options.get("cache_generation")
              or options.get("resumed_from_task_id") or options.get("factor_data_dir")
              or options.get("qlib_bin_path") or generation_root(plan).exists())
    if pinned:
        from .task_admission import REMOTE

        request.update(node_id=envelope["node_id"], dataset_binding=envelope, binding_digest=plan["binding_digest"])
        if not correlation and not submit and (source or (
                not options.get("cache_generation") and not options.get("resumed_from_task_id")
                and envelope["node_id"] == REMOTE)):
            projection = _batch_payload(plan, options, correlation=False)
            request.update(projection)
        if not source and not options.get("cache_generation"):
            current = published_root(plan)
            if current:
                request["cache_generation"] = current.parent.name
    if submit and pinned:
        return plan, {}  # Dispatch rechecks this exact envelope immediately before insertion.
    if not pinned and not correlation:
        from .task_admission import REMOTE

        def remote_preview():
            candidate = resolver(dict(options, node_id=REMOTE))
            if logical_inputs(candidate) != logical_inputs(plan):
                raise BindingConflict("route_snapshot_changed")
            names = options.get("factor_names")
            if isinstance(names, str):
                names = [name.strip() for name in names.split(",") if name.strip()]
            delta = input_delta(candidate, names, options, False)
            roster = delta["logical_roster"]
            if not roster:
                raise BindingConflict("empty_logical_roster")
            return dict(monthly_binding=candidate, **preview(candidate), **batch_identity(candidate, roster),
                        factor_names=delta["pending"], definitions=delta["definitions"])

        request["_monthly_preview"] = remote_preview
    admission = asyncio.run(preflight_task_candidates(task, request))
    selected = admission["selected_node_id"]
    if not selected and submit:
        raise AdmissionError("no_verified_execution_node", **admission)
    if selected and selected != envelope["node_id"]:
        candidate = resolver(dict(options, node_id=selected))
        if logical_inputs(candidate) != logical_inputs(plan):
            raise BindingConflict("route_snapshot_changed")
        plan = candidate
    if selected and "dataset_binding" in admission and admission["dataset_binding"] != plan.get("dataset_binding"):
        raise BindingConflict("route_snapshot_changed")
    return plan, admission


def build_official_cache_preflight(
    *,
    plan: dict,
    factor_names=None,
    eligible_factor_count: int,
    options=None,
    correlation=False,
) -> dict[str, Any]:
    """Describe whether the existing official cache can feed correlation safely."""
    target_end = plan["target_end"]
    delta = input_delta(plan, factor_names, options or {}, correlation)
    roster = delta.pop("logical_roster", {})
    identity = batch_identity(plan, roster) if roster else {}
    identity.pop("logical_roster", None)
    source = delta.get("source_cache")
    generation = Path(delta["root"]).parent.name if delta["root"] else None
    authoritative_count = len(delta["names"]) - len(delta["disabled"])
    blockers = []
    if delta["unknown"]:
        blockers.append("requested_factors_unknown")
    if correlation and factor_names:
        enabled = {delta["names"][k] for k, v in delta["definitions"].items() if v["state"] != "disabled"}
        if set(factor_names) != enabled:
            blockers.append("full_matrix_roster_required")
    if delta["pending"]:
        blockers.append("official_cache_factor_coverage_incomplete")
    if len(delta["ready"]) < 2:
        blockers.append("at_least_two_ready_factors_required")
    if not delta["root"]:
        blockers.append("same_version_cache_pending")
    existing = None
    if not correlation:
        if identity:
            payload = dict(**preview(plan), monthly_binding=plan, **identity,
                           factor_names=list(delta["names"].values()),
                           cache_generation=source["base"] if source else generation, source_cache=source,
                           resumed_from_task_id=(options or {}).get("resumed_from_task_id"),
                           resume_attempt_id=(options or {}).get("source_attempt_id"),
                           definitions=delta["definitions"])
            existing = active_compute(plan, payload)
        else:
            existing = active_compute(plan)
    if correlation and generation and identity and not delta["pending"]:
        payload = dict(**preview(plan), monthly_binding=plan, **identity, cache_generation=generation,
                       factor_names=[delta["names"][key] for key in delta["ready"]])
        existing = active_compute(plan, payload, "correlation_compute")
        if existing:
            blockers.append("logical_batch_already_submitted")
        pointer = Path(delta["root"]) / "matrices" / (catalog_digest(delta) + ".json")
        if pointer.exists():
            blockers.append("matrix_already_published")
    return {
        **delta, **identity, "cache_generation": generation,
        "cache_binding_digest": source["source_binding_digest"] if source else plan.get("binding_digest"),
        "ok": not blockers,
        "target_end": target_end,
        "eligible_factor_count": authoritative_count,
        "catalog_available_count": eligible_factor_count,
        "cached_factor_count": len(delta["ready"]),
        "cache_as_of_date": target_end if delta["root"] else None,
        "cache_window_backtest_end": target_end if delta["root"] else None,
        "cache_source": "official_offline_backtest_factor_data",
        "cache_root": delta["root"],
        "integrity_ok": not blockers,
        "expected_moneyflow_unit_contract_version": MONEYFLOW_UNIT_CONTRACT_VERSION,
        "blockers": blockers,
        "existing_job": existing,
    }


class ComputeConflict(ValueError):
    def __init__(self, conflict):
        self.conflict = conflict
        self.detail = {"error_code": "compute_busy", **conflict}
        super().__init__(f"active or unresolved official compute {conflict['task_id']} "
                         f"({conflict['job_status']})")


def logical_conflict(cur, payload, task_type, *, lock=False):
    """Serialize new claims even when neither host can see the other's staging directory."""
    from .monthly_factor_plan import digest

    plan = payload["monthly_binding"]
    domain = [task_type, plan["release_id"], plan["manifest_sha256"], plan.get("pit_digest"),
              plan["backtest_end"]]
    if lock:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("factor-batch:" + digest(domain),))
    cur.execute("""
        SELECT task_id, status, remote_task_id, node_id FROM infra.dispatch_tasks
        WHERE task_type = %s
          AND config #>> '{payload,monthly_binding,release_id}' = %s
          AND config #>> '{payload,monthly_binding,manifest_sha256}' = %s
          AND config #>> '{payload,monthly_binding,pit_digest}' IS NOT DISTINCT FROM %s
          AND config #>> '{payload,monthly_binding,backtest_end}' = %s
          AND (config #> '{payload,factor_names}') ?| %s::text[]
          AND (status IN ('pending','unknown','queued','running','paused')
               OR (config #>> '{payload,resumed_from_task_id}' = %s)
               OR (config #>> '{payload,cache_generation}' IS NOT DISTINCT FROM %s
                   AND (config #>> '{payload,logical_binding_digest}' = %s
                        OR config #>> '{payload,logical_binding_digest}' IS NULL)
                   AND (status IN ('success','completed')
                        OR (status = 'failed' AND %s AND node_id <> %s))))
        ORDER BY created_at DESC LIMIT 1
    """, (*domain, payload["factor_names"], payload.get("resumed_from_task_id"),
          payload.get("cache_generation"), payload.get("logical_binding_digest"),
          not payload.get("resumed_from_task_id") and task_type == "official_factor_full_compute",
          plan["dataset_binding"]["node_id"]))
    row = cur.fetchone()
    if not row and payload.get("resumed_from_task_id") and task_type == "official_factor_full_compute":
        # Both physical retry routes hold the same batch lock until their insert commits.
        cur.execute("""
            SELECT job_id FROM market.ingestion_jobs
            WHERE summary #>> '{continuation_grant,operation,source_dispatch_id}' = %s
               OR summary ->> 'resumed_from_task_id' = %s
            LIMIT 1
        """, (payload["resumed_from_task_id"], payload["resumed_from_task_id"]))
        if cur.fetchone():
            raise ValueError("continuation_successor_consumed")
    if row:
        return dict(status="busy", error_code="logical_batch_already_submitted", task_id=str(row["task_id"]),
                    node_id=row["node_id"], job_status=row["status"], remote_task_id=row["remote_task_id"])
    return None


def _submission_conflict(cur, node, payload):
    # Do not infer native death from a failed controller row. Checking both
    # containments makes force/order changes irrelevant without blocking deltas.
    plan = payload.get("monthly_binding") or {}
    roster = json.dumps(payload.get("factor_names") or [])
    retry = payload.get("resumed_from_task_id")
    # Indexed retries have already proved the native failure and are re-locked
    # against that exact source below. Older failed subset ancestors may repeat.
    indexed = bool(retry and not payload.get("zero_base"))
    ancestors = [a["dispatch"] for a in (payload.get("zero_base") or {}).get("ancestors", [])]
    cur.execute("""
        SELECT task_id, status, remote_task_id FROM infra.dispatch_tasks
        WHERE node_id = %s AND task_type = 'official_factor_full_compute'
          AND (status IN ('pending', 'unknown', 'queued', 'running', 'paused')
               OR (config -> 'payload' ->> 'resumed_from_task_id' = %s
                   AND config -> 'payload' -> 'zero_base' IS NOT NULL)
               OR (status = 'failed' AND task_id IS DISTINCT FROM %s
                   AND task_id::text <> ALL(%s::text[])
                   AND config #>> '{payload,monthly_binding,binding_digest}' = %s
                   AND config #>> '{payload,cache_generation}' IS NOT DISTINCT FROM %s
                   AND config #> '{payload,factor_names}' @> %s::jsonb
                   AND config #> '{payload,factor_names}' <@ %s::jsonb))
        ORDER BY created_at DESC LIMIT 1
    """, (node, retry, retry, ancestors, None if indexed else plan.get("binding_digest"),
          payload.get("cache_generation"), roster, roster))
    row = cur.fetchone()
    if row:
        return dict(status="busy", task_id=str(row["task_id"]), job_status=row["status"],
                    remote_task_id=row["remote_task_id"])
    if indexed:
        proof = payload.get("source_cache")
        owner = {"binding_digest": proof["source_binding_digest"]} if proof else plan
        marker = attempt_path(owner, proof["source_attempt_id"] if proof else payload["resume_attempt_id"])
        attempt = json.loads(marker.read_bytes())
        if attempt.get("publish_only"):
            # A CAS winner may only need publication readback, with a changed current pointer.
            return None
    if plan and not payload.get("zero_base") and not payload.get("source_cache"):
        return staging_conflict(payload)
    return None


def staging_conflict(payload):
    """Independent worker fence, including pre-contract unindexed incident staging."""
    from .factor_zero_base import INCIDENT, frozen
    from .monthly_factor_plan import digest

    plan = payload["monthly_binding"]
    if payload.get("resumed_from_task_id") and not (
            payload.get("source_cache") or payload.get("zero_base")):
        cache_plan(payload, verify_files=False)
    version = payload.get("cache_generation")
    current = published_root(plan)
    if version != (current.parent.name if current else None):
        raise ValueError("official compute base changed, refresh delta")
    base = generation_root(plan)
    if not base.exists():
        return None
    roster = digest(sorted(payload["factor_names"]))
    for folder in base.iterdir():
        if (plan["binding_digest"] == INCIDENT["binding"] and folder.name == INCIDENT["version"]
                and version is None and roster == INCIDENT["roster"]):
            return dict(status="busy", task_id=INCIDENT["dispatch"], job_status="unpublished",
                        generation=folder.name, worker_task_id=INCIDENT["worker"])
        if not folder.is_dir() or (folder / "published.json").is_file():
            continue
        origin = folder / "base.json"
        if not origin.is_file() or json.loads(origin.read_bytes()) != version:
            continue
        for path in (folder / "factor_values/checkpoints").glob("*.progress.json"):
            receipt = json.loads(path.read_bytes())
            worker = receipt["task_id"]
            if attempt_path(plan, worker).is_file():
                continue
            fingerprint = receipt.get("frozen_batch")
            if (receipt.get("roster_digest") == roster
                    or (fingerprint and len(payload["definitions"]) == len(payload["factor_names"])
                        and fingerprint == frozen(payload))):
                return dict(status="busy", task_id=worker, job_status="unpublished",
                            generation=folder.name, worker_task_id=worker)
    return None


def lock_compute_submission(cur, node, payload, source=None, verified_ancestors=None, *,
                            task_type="official_factor_full_compute"):
    # Pre-portable attempts must take the same transaction lock as their logical
    # successors. A per-node lock cannot exclude a concurrent retry on another host.
    portable = payload.get("logical_binding_digest") or (payload.get("monthly_binding") and monthly_identity(payload))
    if portable or (payload.get("monthly_binding") and task_type == "official_factor_full_compute"):
        conflict = logical_conflict(cur, payload, task_type, lock=True)
        if conflict:
            raise ComputeConflict(conflict)
    if payload.get("host_continuation"):
        if task_type != "official_factor_full_compute" or not payload.get("zero_base") or not portable:
            raise ValueError("invalid_continuation_claim")
        from .factor_host_continuation import lock_authority

        lock_authority(cur, payload)
    if portable:
        # Dispatch has hashed every file before opening the transaction. Recheck the
        # exact pointer, marker and metric receipts here. The worker re-hashes the files.
        pinned = cache_plan(payload, verify_files=False)
        if task_type == "correlation_compute":
            current = published_root(pinned)
            if not current or current.parent.name != payload["cache_generation"]:
                raise BindingConflict("cache_generation_mismatch")
            pointer = current / "matrices" / (payload["catalog_digest"] + ".json")
            if pointer.exists():
                raise BindingConflict("matrix_already_published")
            return
    elif task_type == "correlation_compute":
        return
    legacy_retry = (payload.get("resumed_from_task_id") and payload.get("monthly_binding")
                    and not payload.get("zero_base") and not payload.get("logical_roster"))
    if legacy_retry and source:
        config = source["config"]
        prior = (json.loads(config) if isinstance(config, str) else config)["payload"]
        if (prior["task_id"] != payload.get("resume_attempt_id")
                or payload.get("resume_requested", prior["factor_names"]) != prior["factor_names"]):
            raise BindingConflict("resume_source_mismatch")
        payload = dict(payload, resume_requested=prior["factor_names"])
        cache_plan(payload)
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("official-compute:" + str(node),))
    if legacy_retry:
        cache_plan(payload, verify_files=False)
    conflict = _submission_conflict(cur, node, payload)
    if conflict:
        raise ComputeConflict(conflict)
    if payload.get("zero_base"):
        from .factor_zero_base import INCIDENT, inspect_chain, validate_successor, verify_ancestor_entry
        from .monthly_factor_plan import digest

        ancestors = payload["zero_base"].get("ancestors", [])
        if INCIDENT["worker"] in [a["worker"] for a in [*ancestors, payload["zero_base"]]]:
            cur.execute("""
                SELECT job_id FROM market.ingestion_jobs
                WHERE job_id = %s AND status = 'failed' AND finished_at IS NOT NULL
                  AND summary ->> 'dispatch_task_id' = %s
                  AND summary ->> 'binding_digest' = %s
                FOR UPDATE
            """, (INCIDENT["worker"], INCIDENT["dispatch"], INCIDENT["binding"]))
            if not cur.fetchone():
                raise ValueError("original business job has not reconciled")
        historical = payload.get("host_continuation")
        if historical:
            from .factor_identity import verify_continuation
            from .compute_generation_transfer import empty_generation_bundle

            target_root = generation_root(payload["monthly_binding"])
            if target_root.is_symlink() or (target_root.exists() and any(target_root.iterdir())):
                raise ValueError("continuation_destination_occupied")
            original = verify_continuation(payload)
            if (not source or str(source["remote_task_id"]) != "288"
                    or source["node_id"] != original["monthly_binding"]["dataset_binding"]["node_id"]
                    or source["node_id"] == node or node != payload["monthly_binding"]["dataset_binding"]["node_id"]
                    or empty_generation_bundle(original) != historical["bundle"]):
                raise ValueError("historical_source_changed")
            node = source["node_id"]
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("official-compute:" + str(node),))
            source_claim = dict(original, resumed_from_task_id=payload["resumed_from_task_id"],
                                zero_base=payload["zero_base"])
            conflict = _submission_conflict(cur, node, source_claim)
            if conflict:
                raise ComputeConflict(conflict)
            payload = dict(payload, monthly_binding=original["monthly_binding"])
        proof_input = original if historical else payload
        _, proofs = inspect_chain(proof_input, payload["resume_attempt_id"])
        validate_successor(payload, proofs[-1])
        # Only the exact failed predecessors in the verified on-disk chain
        # are exempt from the roster conflict. Lock them until insert commits.
        for i, ancestor in enumerate(ancestors):
            cur.execute("""
                SELECT remote_task_id, config FROM infra.dispatch_tasks
                WHERE task_id = %s AND node_id = %s AND status = 'failed'
                  AND task_type = 'official_factor_full_compute' AND remote_task_id IS NOT NULL
                FOR UPDATE
            """, (ancestor["dispatch"], node))
            row = cur.fetchone()
            config = row["config"] if row else None
            if isinstance(config, str):
                config = json.loads(config)
            expected = (verified_ancestors or {}).get(ancestor["dispatch"])
            if not isinstance(config, dict) or (str(row["remote_task_id"]), digest(config)) != expected:
                raise ValueError("ancestor differs from verified native identity")
            verify_ancestor_entry(config.get("payload"), ancestors, proofs, i)
    if payload.get("resumed_from_task_id"):
        if not source or str(source["task_id"]) != str(payload["resumed_from_task_id"]):
            raise ValueError("unverified retry source")
        config = source["config"]
        prior = (json.loads(config) if isinstance(config, str) else config)["payload"]
        if payload.get("host_continuation"):
            envelope = payload["host_continuation"]
            operation = envelope["grant"]["operation"]
            if (prior != envelope["original"] or digest(config) != operation["expected_source_config_sha256"]
                    or operation["source_dispatch_id"] != payload["resumed_from_task_id"]
                    or operation["target_node_id"] != envelope["projection"]["target_node_id"]
                    or operation["expected_recovery_digest"] != digest(payload["zero_base"])
                    or operation["expected_cache_generation"] != payload["zero_base"]["version"]):
                raise BindingConflict("continuation_source_changed")
        elif not payload.get("source_cache") and monthly_identity(prior) != monthly_identity(payload):
            raise BindingConflict("resume_source_mismatch")
        if payload.get("logical_roster") and not payload.get("host_continuation"):
            if (prior["task_id"] != payload.get("resume_attempt_id")
                    or prior.get("cache_generation") != payload.get("cache_generation")
                    or prior.get("logical_roster") != payload["logical_roster"]
                    or not set(payload["factor_names"]) <= set(prior["factor_names"])):
                raise BindingConflict("resume_source_mismatch")
        cur.execute("""
            SELECT task_id FROM infra.dispatch_tasks
            WHERE task_id = %s AND node_id = %s AND remote_task_id = %s
              AND task_type = 'official_factor_full_compute' AND status = 'failed'
              AND config = %s::jsonb FOR UPDATE
        """, (source["task_id"], source["node_id"] if payload.get("source_cache") else node, source["remote_task_id"],
              config if isinstance(config, str) else json.dumps(config)))
        if not cur.fetchone():
            raise ValueError("original failed dispatch changed during admission")
        if payload.get("host_continuation"):
            from .factor_host_continuation import verify_final_admission

            verify_final_admission(cur, envelope)


def active_compute(plan, payload=None, task_type="official_factor_full_compute"):
    from psycopg2.extras import RealDictCursor
    from ...db.pg_pool import get_conn

    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        if payload and payload.get("logical_binding_digest"):
            conflict = logical_conflict(cur, payload, task_type)
            if conflict or task_type == "correlation_compute":
                return conflict
        return _submission_conflict(cur, plan["dataset_binding"]["node_id"], payload or {})


def default_publication(resolver, options):
    """Keep the usual local namespace. Only use its peer for the exact same monthly inputs."""
    from .task_admission import LOCAL, REMOTE

    plan = resolver(options)
    owner = (plan.get("dataset_binding") or {}).get("node_id")
    if owner not in (LOCAL, REMOTE) or published_root(plan):
        return plan
    peer = REMOTE if owner == LOCAL else LOCAL
    try:
        other = resolver(dict(options, node_id=peer))
    except (ValueError, RuntimeError, KeyError) as exc:
        raise BindingConflict("peer_publication_unverified", node_id=peer,
                              binding_digest=plan["binding_digest"]) from exc
    if other.get("dataset_binding", {}).get("node_id") == peer and logical_inputs(other) == logical_inputs(plan):
        root = published_root(other)
        if root:
            verify_publication(other, root)
            return other
    return plan


def generation_root(plan):
    from .official_factor_batch_compute_service import OFFICIAL_FACTOR_CACHE_ROOT

    return OFFICIAL_FACTOR_CACHE_ROOT / "monthly" / plan["binding_digest"]


def published_root(plan):
    base = generation_root(plan)
    pointer = base / "current.json"
    if not pointer.exists():
        return None
    version = uuid.UUID(json.loads(pointer.read_text(encoding="utf-8"))["version"])
    return base / version.hex / "factor_values"


def verify_publication(plan, root, *, requested=None, verify_files=False):
    try:
        marker = json.loads((root.parent / "published.json").read_bytes())
        meta = json.loads((root / "_meta.json").read_bytes())
        if (marker["version"] != root.parent.name or marker["binding_digest"] != plan["binding_digest"]
                or root.parent.parent != generation_root(plan)):
            raise BindingConflict("publication_identity_mismatch")
        if meta["factors"] or meta.get("logical_binding_digest"):
            verify_metric_contract(plan, meta, marker=marker, requested=requested)
        for name, entry in meta["factors"].items():
            if not valid_metrics(root, name, entry, verify_file=verify_files):
                raise BindingConflict("cache_readback_failed", factor=name)
        return meta
    except BindingConflict:
        raise
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise BindingConflict("cache_not_readable") from exc


def inspect_generation(plan, names=None, *, root=None, rows=None):
    if rows is None:
        rows = FactorEligibilityService().list_eligible_factors(
            factor_names=names, include_disabled=True, source_mode="official_offline")
    roster = logical_roster(rows) if all("code_text" in r for r in rows) else {}
    explicit = root is not None
    active = root if explicit else published_root(plan)
    root = active
    failures = {}
    if not explicit:
        failure_path = generation_root(plan) / "incomplete.json"
        if failure_path.exists():
            attempt = json.loads(failure_path.read_text(encoding="utf-8"))
            if attempt["base"] == (active.parent.name if active else None):
                failures = attempt["failed"]
    if root and (not root.is_dir() or root.name != "factor_values"):
        raise ValueError("frozen generation unavailable")
    meta = {}
    if root:
        if not explicit or (root.parent / "published.json").exists():
            meta = verify_publication(plan, root, requested=None if explicit else roster, verify_files=not explicit)
            if explicit and meta.get("logical_roster"):
                verify_metric_contract(plan, meta, requested=roster)
        else:
            meta = json.loads((root / "_meta.json").read_bytes())
            if meta.get("metric_contract"):
                verify_metric_contract(plan, meta, requested=roster, published=False)
    definitions = {}
    records = {}
    by_id = {}
    batches = {}
    for row in rows:
        name = row["factor_name"]
        key = str(row["id"])
        by_id[key] = name
        definitions[key] = dict(state="enabled" if row["is_available"] else "disabled",
                                digest=row["code_text_hash"])
        entry = meta.get("factors", {}).get(name, {})
        if name in failures and (entry.get("status") != "ok"
                                 or entry.get("code_hash") != definitions[key]["digest"]):
            entry = failures[name]
        if entry.get("status") == "error" and entry.get("binding_digest") == plan["binding_digest"]:
            records[key] = dict(binding_digest=entry["binding_digest"], definition_digest=entry.get("code_hash"),
                                moneyflow=entry.get("moneyflow_unit_contract_version"), status="FAILED")
            continue
        if not root:
            continue
        if (entry.get("factor_id") != key or entry.get("window_train_start") != plan["start_date"]
                or entry.get("window_backtest_end") != plan["backtest_end"]
                or not (root / "single" / f"{name}.parquet").is_file()):
            continue
        batches[key] = entry.get("calc_batch_id")
        if not valid_metrics(root, name, entry):
            continue
        records[key] = dict(binding_digest=entry.get("binding_digest"),
                            definition_digest=entry.get("code_hash"),
                            moneyflow=entry.get("moneyflow_unit_contract_version"),
                            status="SUCCESS" if entry.get("status") == "ok" else "FAILED")
        if (entry.get("classification") in ("constant", "immature")
                and records[key]["binding_digest"] == plan["binding_digest"]
                and records[key]["definition_digest"] == definitions[key]["digest"]
                and records[key]["moneyflow"] == MONEYFLOW_UNIT_CONTRACT_VERSION):
            definitions[key]["state"] = entry["classification"]
    delta = cache_delta(plan, definitions, records, MONEYFLOW_UNIT_CONTRACT_VERSION)
    pending = [by_id[k] for k in delta["missing"] + delta["failed"]]
    unknown = sorted(set(names or []) - set(by_id.values()))
    return dict(**delta, batches=batches, names=by_id, pending=pending + unknown, unknown=unknown,
                root=str(root) if root else None, definitions=definitions, logical_roster=roster)


def input_delta(plan, names, options, correlation):
    if options.get("source_binding_digest") is not None:
        if correlation and (options.get("resumed_from_task_id") or options.get("source_attempt_id")):
            raise BindingConflict("correlation_requires_publication")
        rows = FactorEligibilityService().list_eligible_factors(
            factor_names=None if correlation else names, include_disabled=True, source_mode="official_offline")
        proof, source, root = inspect_source(plan, options, logical_roster(rows))
        delta = inspect_generation(source, names, root=root, rows=rows)
        if sorted(delta["pending"]) != proof["failed"] or delta["unknown"]:
            raise BindingConflict("cache_coverage_mismatch")
        delta["source_cache"] = proof
        return delta
    try:
        delta = inspect_generation(plan, None if correlation else names)
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise BindingConflict("cache_not_readable") from exc
    check_request(plan, options, delta.get("logical_roster", {}))
    if options.get("cache_generation") is not None:
        if not delta["root"]:
            raise BindingConflict("cache_not_synchronized")
        root = Path(delta["root"])
        if version_hex(options["cache_generation"]) != root.parent.name:
            raise BindingConflict("cache_generation_mismatch")
        if delta["pending"] or delta["unknown"]:
            raise BindingConflict("cache_coverage_mismatch")
        require_cache_bytes(root, delta)
    return delta


def require_cache_bytes(root, delta):
    try:
        entries = json.loads((root / "_meta.json").read_bytes())["factors"]
        for key, item in delta["definitions"].items():
            name = delta["names"][key]
            if item["state"] != "disabled" and not valid_metrics(root, name, entries[name], verify_file=True):
                raise BindingConflict("cache_readback_failed", factor=name)
    except (OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise BindingConflict("cache_not_readable") from exc


def batch_inputs(options, *, correlation=False):
    plan, _ = factor_route(current_plan(options), options, correlation=correlation, resolver=current_plan, submit=True)
    return _batch_payload(plan, options, correlation=correlation)


def _batch_payload(plan, options, *, correlation):
    """Bind preview and submission to the same resolved plan and verified retry delta."""
    requested = options.get("factor_names")
    if isinstance(requested, str):
        requested = [name.strip() for name in requested.split(",") if name.strip()]
    delta = input_delta(plan, requested, options, correlation)
    source = delta.get("source_cache")
    roster = delta.get("logical_roster")
    from .task_admission import RESOURCE_FIELDS

    identity = dict(batch_identity(plan, roster), logical_roster=roster) if roster else {}
    identity.update({k: options[k] for k in RESOURCE_FIELDS if options.get(k) is not None})
    if source:
        identity.update(source_cache=source, resumed_from_task_id=source["resumed_from_task_id"])
    if not requested and not correlation and options.get("include_disabled"):
        raise ValueError("disabled factors require explicit selection")
    if not delta["definitions"]:
        raise ValueError("empty eligible catalog")
    if options.get("as_of_date") not in (None, plan["backtest_end"]):
        raise ValueError("refresh preview: as_of_date")
    if requested and not any(item["state"] == "enabled" for item in delta["definitions"].values()):
        raise ValueError("requested catalog has no enabled factors")
    if delta["unknown"]:
        raise ValueError(f"unknown factors: {delta['unknown']}")
    if not correlation and options.get("force"):
        delta["pending"] = [delta["names"][k] for k, item in delta["definitions"].items()
                            if item["state"] == "enabled"]
    if correlation and (options.get("include_disabled") or options.get("db_threshold")):
        raise ValueError("monthly matrix requires all enabled factors and all measured pairs")
    if correlation and requested:
        selected = {delta["names"][k] for k, item in delta["definitions"].items() if item["state"] != "disabled"}
        if set(requested) != selected:
            raise ValueError("subset cannot replace the full published matrix")
    if correlation and (delta["pending"] or len(delta["ready"]) < 2):
        raise ValueError(f"same-version cache pending: {delta['pending']}")
    names = ([delta["names"][key] for key in delta["ready"]] if correlation
             else delta["pending"])
    return dict(**preview(plan), **identity, monthly_binding=plan, factor_names=names,
                catalog_digest=catalog_digest(delta),
                definitions={k: v for k, v in delta["definitions"].items() if delta["names"][k] in names},
                cache_generation=source["base"] if source else (
                    Path(delta["root"]).parent.name if delta["root"] else None))


def attempt_path(plan, task):
    from .monthly_factor_plan import digest
    return generation_root(plan) / ("attempt-" + digest(str(task)) + ".json")


def write_index(path, value):
    temp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    os.replace(temp, path)


def _legacy_coverage(source, attempt, source_requested, entries):
    """An unsealed index cannot prove its own completeness."""
    from .factor_zero_base import _worker_key

    worker = _worker_key(attempt["task_id"])
    failed = set(attempt["failed"])
    receipts = [attempt]
    latest = source.parent.parent / "incomplete.json"
    if latest.exists():
        other = json.loads(latest.read_bytes())
        # The rolling pointer may already refer to a different generation.
        if other["task_id"] == worker or other["version"] == attempt["version"]:
            if any(other[k] != attempt[k] for k in ("task_id", "version", "base", "failed")):
                raise BindingConflict("cache_coverage_mismatch")
            receipts.append(other)
    checkpoint = source / "checkpoints" / f"{worker}.json"
    if checkpoint.exists():
        receipt = json.loads(checkpoint.read_bytes())
        if (receipt["task_id"] != worker or set(receipt["retry_factor_names"]) != failed
                or not {"requested_factor_names", "completed_factor_names"} <= receipt.keys()
                or any(item["name"] not in failed for item in receipt.get("failed_factors", []))):
            raise BindingConflict("cache_coverage_mismatch")
        receipts.append(receipt)
    requests = [r["requested_factor_names"] for r in receipts if "requested_factor_names" in r]
    if source_requested is not None:
        requests.append(source_requested)
    completed = [r["completed_factor_names"] for r in receipts if "completed_factor_names" in r]
    successes = {frozenset(names) - failed for names in requests}
    successes.update(frozenset(names) for names in completed)
    if (any(not isinstance(names, list) or len(set(names)) != len(names) for names in requests + completed)
            or any(not failed <= set(names) for names in requests) or len(successes) > 1
            or any(names & failed or not names <= entries.keys() for names in successes)):
        raise BindingConflict("cache_coverage_mismatch")


def indexed_source(plan, worker, *, requested=None, source_requested=None, verify_files=True):
    """Verify a retry before copying, including attempts predating logical identity seals."""
    from .monthly_factor_plan import digest

    try:
        attempt = json.loads(attempt_path(plan, worker).read_bytes())
        version = version_hex(attempt["version"])
        source = generation_root(plan) / version / "factor_values"
        active = published_root(plan)
        current = active.parent.name if active else None
        base = attempt["base"]
        if not worker or attempt["task_id"] != worker:
            raise BindingConflict("resume_source_mismatch")
        if (attempt["version"] != version or version == base
                or json.loads((source.parent / "base.json").read_bytes()) != base):
            raise BindingConflict("resume_generation_mismatch")
        meta = json.loads((source / "_meta.json").read_bytes())
        producer = meta["producer_attempt"]
        if (not producer or meta["producer_generation"] != version
                or meta.get("producer_task_id", producer) != producer):
            raise BindingConflict("resume_generation_mismatch")
        failed = attempt["failed"]
        publishing = attempt.get("publish_only")
        if publishing:
            # A pointer retry may acknowledge the original producer under a new worker ID.
            if (current not in (base, version) or failed or meta.get("snapshot_status") != "complete"
                    or (requested is not None and sorted(requested) != publishing)
                    or ("publication_meta_sha256" in attempt and attempt["publication_meta_sha256"] != digest(meta))):
                raise BindingConflict("publication_retry_mismatch")
            if worker != producer:
                original = json.loads(attempt_path(plan, producer).read_bytes())
                if original.get("task_id") != producer or dict(original, task_id=worker) != attempt:
                    raise BindingConflict("publication_retry_mismatch")
            verify_metric_contract(plan, meta)
        else:
            if (current != base or producer != worker or (source.parent / "published.json").exists()
                    or (meta.get("pending_snapshot") or {}).get("task_id") not in (None, worker)):
                raise BindingConflict("resume_generation_mismatch")
            if (not failed or (requested is not None and sorted(requested) != sorted(failed))
                    or {n: e for n, e in meta["factors"].items() if e["status"] == "error"} != failed):
                raise BindingConflict("resume_failure_mismatch")
            if "meta_sha256" in attempt and attempt["meta_sha256"] != digest(meta):
                raise BindingConflict("source_receipt_mismatch")
            if "meta_sha256" not in attempt and not meta.get("logical_roster"):
                _legacy_coverage(source, attempt, source_requested, meta["factors"])
            verify_metric_contract(plan, meta, marker=attempt if attempt.get("logical_binding_digest") else None,
                                   published=False)
        if not (source / "single").is_dir():
            raise BindingConflict("cache_not_synchronized")
        entries = meta["factors"]
        metric_files = {metric_path(source, name).name for name in entries}
        if (not entries or any(item[0] not in entries for item in meta.get("logical_roster", {}).values())
                or any(path.stem not in entries for path in (source / "single").glob("*.parquet"))
                or any(path.name not in metric_files for path in (source / "metrics").glob("*.json"))):
            raise BindingConflict("cache_coverage_mismatch")
        for name, entry in entries.items():
            if name not in failed and (entry["status"] != "ok" or Path(name).name != name
                                       or not (source / "single" / f"{name}.parquet").is_file()
                                       or not valid_metrics(source, name, entry, verify_file=verify_files)):
                raise BindingConflict("cache_readback_failed", factor=name)
        return attempt, source, meta
    except BindingConflict:
        raise
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise BindingConflict("resume_index_unverified") from exc


def stage_generation(plan, resume=None, *, frozen_source=None, requested=None, source_requested=None):
    version = uuid.uuid4().hex
    root = generation_root(plan) / version / "factor_values"
    previous = published_root(plan)
    source = previous
    if previous and not resume:
        verify_publication(plan, previous, verify_files=True)
    if resume:
        attempt, source, prior_meta = indexed_source(plan, resume, requested=requested, source_requested=source_requested)
        if attempt.get("publish_only"):
            raise BindingConflict("publication_retry_mismatch")
        if frozen_source:
            from .monthly_factor_plan import digest
            if (digest(attempt) != frozen_source["marker_digest"]
                    or attempt["version"] != frozen_source["cache_generation"]):
                raise BindingConflict("resume_generation_mismatch")
        if attempt["base"] != (previous.parent.name if previous else None):
            raise ValueError("retry base changed")
    if source and (source / "single").is_dir() and (source / "_meta.json").is_file():
        try:
            json.loads((source / "_meta.json").read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            if resume:
                raise BindingConflict("cache_not_readable")
            (root / "single").mkdir(parents=True)
        else:
            shutil.copytree(source / "single", root / "single")
            if (source / "metrics").is_dir():
                shutil.copytree(source / "metrics", root / "metrics")
            shutil.copyfile(source / "_meta.json", root / "_meta.json")
    else:
        (root / "single").mkdir(parents=True)
    if resume:
        meta = json.loads((root / "_meta.json").read_bytes())
        if (meta != prior_meta or json.loads(attempt_path(plan, resume).read_bytes()) != attempt
                or (frozen_source and digest(meta) != attempt["meta_sha256"])):
            raise BindingConflict("frozen_cache_changed")
        for name, entry in meta["factors"].items():
            if entry.get("status") == "ok" and not valid_metrics(root, name, entry, verify_file=True):
                raise BindingConflict("cache_readback_failed", factor=name)
    write_index(root.parent / "base.json", previous.parent.name if previous else None)
    return root, previous


@contextmanager
def publication_lock(base):
    lock = base / "publish.lock"
    try:
        handle = lock.open("x")
    except FileExistsError as exc:
        raise ValueError("concurrent cache publication, refresh delta") from exc
    try:
        yield
    finally:
        handle.close()
        lock.unlink()


def publish_generation(plan, root, previous):
    from .monthly_factor_plan import digest
    base = generation_root(plan)
    with publication_lock(base):
        if root.parent.parent != base or root == previous:
            raise ValueError("generation outside the pinned workspace")
        if published_root(plan) != previous:
            raise ValueError("concurrent cache publication, refresh delta")
        manifest = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
        if (manifest.get("snapshot_status") != "complete" or not manifest.get("metric_contract")
                or manifest.get("frozen_identity") != preview(plan)):
            raise ValueError("unpromoted metric generation")
        if manifest["factors"] or manifest.get("logical_binding_digest"):
            verify_metric_contract(plan, manifest)
        for name, entry in manifest["factors"].items():
            if entry.get("status") == "ok" and not valid_metrics(root, name, entry, verify_file=True):
                raise ValueError(f"metric readback failed: {name}")
        if json.loads(
                (root.parent / "base.json").read_bytes()) != (previous.parent.name if previous else None):
            raise BindingConflict("publication_generation_mismatch")
        pointer = root.parent / "current.json"
        receipt = root.parent / "published.json"
        expected = {
            **preview(plan), "version": root.parent.name, "meta_sha256": digest(manifest),
            **{k: manifest[k] for k in ("logical_binding_digest", "host_runtime_binding") if k in manifest},
            "previous": previous.parent.name if previous else None,
        }
        if receipt.exists():
            actual = json.loads(receipt.read_bytes())
            if actual != expected and (manifest.get("logical_binding_digest") or
                                       actual != {k: v for k, v in expected.items() if k != "meta_sha256"}):
                raise BindingConflict("publication_receipt_mismatch")
        else:
            write_index(receipt, expected)
        pointer.write_text(json.dumps({"version": root.parent.name}), encoding="utf-8")
        os.replace(pointer, base / "current.json")


def value_checksum(root, name):
    import hashlib

    digest = hashlib.sha256()
    with (root / "single" / f"{name}.parquet").open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def metric_path(root, name):
    from .monthly_factor_plan import digest
    return root / "metrics" / (digest(name) + ".json")


def valid_metrics(root, name, entry, *, verify_file=False):
    from .monthly_factor_plan import digest
    from .qe_eval_v2_metric_engine import EVAL_WINDOWS

    try:
        data = json.loads(metric_path(root, name).read_text(encoding="utf-8"))
        rows = data["rows"]
        return (digest(data) == entry.get("metric_digest")
                and data.get("calculation_digest") == entry.get("calculation_digest")
                and data.get("definition_sha256") == entry.get("definition_sha256")
                and data["value_sha256"] == entry["value_sha256"]
                and (not verify_file or value_checksum(root, name) == entry["value_sha256"])
                and len(rows) == len(EVAL_WINDOWS)
                and {row["eval_window"] for row in rows} == set(EVAL_WINDOWS)
                and all(row["factor_name"] == name and row["factor_catalog_id"] == entry["factor_id"]
                        and row["calc_batch_id"] == entry["calc_batch_id"]
                        and ("calc_engine" not in entry or row.get("calc_engine") == entry["calc_engine"])
                        and row["binding_digest"] == entry["binding_digest"]
                        and row["snapshot_date"] == entry["window_backtest_end"] for row in rows))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def stage_metrics(plan, root, requested, metrics, batch, task, *, identity=None, legacy_rows=None):
    from .monthly_factor_plan import digest
    from .factor_official_evaluation_service import CALC_ENGINE, _metric_enrichment
    from datetime import datetime, timezone

    meta_path = root / "_meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {"factors": {}}
    calculation = digest(logical_inputs(plan))
    roster = (identity or {}).get("logical_roster") or {}
    # A verified pre-G14 empty-batch retry retains its original physical attempt.
    # Bind the NEW output to the code actually consumed. Do not retrofit an
    # identity onto the old dispatch, attempt marker or an existing publication.
    if legacy_rows is not None:
        roster = logical_roster(legacy_rows)
        if (identity or not roster or set(requested) != {value[0] for value in roster.values()}
                or len(requested) != len(roster) or set(meta["factors"]) != set(requested)):
            raise BindingConflict("legacy_publication_roster_mismatch")
    elif not identity and meta.get("logical_roster"):
        # A pre-G14 retry can now have indexed successes. Carry the verified
        # roster forward when only the remaining failures were requested.
        roster = meta["logical_roster"]
        if (meta.get("logical_binding_digest") != digest([logical_inputs(plan), roster])
                or not set(requested) <= {item[0] for item in roster.values()}):
            raise BindingConflict("legacy_publication_roster_mismatch")
    if identity and (not roster or digest([logical_inputs(plan), roster]) != identity["logical_binding_digest"]):
        raise BindingConflict("logical_binding_mismatch")
    if (meta.get("calculation_digest", calculation) != calculation
            or any(entry.get("status") == "ok" and name not in requested
                   and entry.get("calculation_digest") != calculation for name, entry in meta["factors"].items())):
        raise BindingConflict("metric_contract_mismatch")
    for field in ("logical_binding_digest", "host_runtime_binding", "logical_roster"):
        meta.pop(field, None)
    if identity:
        meta.update(identity)
    elif roster:
        meta.update(logical_roster=roster, logical_binding_digest=digest([logical_inputs(plan), roster]))
    meta.update(metric_contract=2, calculation_digest=calculation, producer_attempt=str(task), producer_task_id=str(task),
                producer_generation=root.parent.name, calc_engine=CALC_ENGINE)
    meta["frozen_identity"] = preview(plan)
    (root / "metrics").mkdir(exist_ok=True)
    grouped = {name: [] for name in requested}
    for row in metrics:
        grouped[row["factor_name"]].append(row)
    failed = {}
    inserted = 0
    for name, rows in grouped.items():
        entry = meta["factors"].setdefault(name, {})
        if (entry.get("status") == "ok" and entry.get("calc_batch_id") == batch
                and entry.get("binding_digest") == plan["binding_digest"]):
            definition = roster.get(entry["factor_id"])
            if roster and (not definition or definition[0] != name or definition[1][:16] != entry["code_hash"]):
                raise BindingConflict("factor_definition_mismatch", factor=name)
            entry.update(calculation_digest=calculation, definition_sha256=definition[1] if definition else None,
                         calc_engine=CALC_ENGINE)
            normalized = [dict(row) for row in rows]
            for row in normalized:
                if row.get("calc_engine", CALC_ENGINE) != CALC_ENGINE:
                    raise BindingConflict("metric_contract_mismatch", factor=name)
                row.update(_metric_enrichment(row))
                row.update(calc_batch_id=batch, factor_catalog_id=entry["factor_id"],
                           snapshot_date=plan["backtest_end"], calc_engine=CALC_ENGINE,
                           binding_digest=plan["binding_digest"], calculated_at=datetime.now(timezone.utc).isoformat())
            entry["value_sha256"] = value_checksum(root, name)
            payload = json.loads(json.dumps(dict(rows=normalized, value_sha256=entry["value_sha256"],
                                                 calculation_digest=calculation,
                                                 definition_sha256=entry["definition_sha256"]),
                                            default=str, allow_nan=False))
            entry["metric_digest"] = digest(payload)
            write_index(metric_path(root, name), payload)
            if valid_metrics(root, name, entry, verify_file=True):
                inserted += len(rows)
                continue
        entry.update(status="error", binding_digest=plan["binding_digest"],
                     moneyflow_unit_contract_version=MONEYFLOW_UNIT_CONTRACT_VERSION)
        failed[name] = entry
    write_index(meta_path, meta)
    attempt = dict(version=root.parent.name, base=json.loads((root.parent / "base.json").read_text()),
                   failed=failed, task_id=str(task), meta_sha256=digest(meta))
    if identity:
        attempt.update(identity)
    write_index(attempt_path(plan, task), attempt)
    write_index(generation_root(plan) / "incomplete.json", attempt)
    return inserted, list(failed)


def metric_rows(root, names=None, batch=None, window=None):
    if not root or (names is not None and not names):
        return
    meta = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
    for name, entry in meta["factors"].items():
        if names is not None and name not in names:
            continue
        if batch and batch != entry.get("calc_batch_id"):
            continue
        if not valid_metrics(root, name, entry):
            raise ValueError("incomplete published metrics")
        for row in json.loads(metric_path(root, name).read_text(encoding="utf-8"))["rows"]:
            if window is None or row["eval_window"] == window:
                yield row


def published_versions(plan):
    root = published_root(plan)
    while root:
        yield root
        receipt = root.parent / "published.json"
        if not receipt.is_file():
            return
        previous = json.loads(receipt.read_text(encoding="utf-8"))["previous"]
        root = generation_root(plan) / uuid.UUID(previous).hex / "factor_values" if previous else None


def catalog_digest(delta):
    from .monthly_factor_plan import digest
    return digest({key: [delta["names"][key], definition, delta["batches"].get(key)]
                   for key, definition in delta["definitions"].items()})


def resolve_published_version(binding_digest, version):
    """Explicit immutable read. Only the CAS winner and its ancestors are published."""
    import re

    if not re.fullmatch("[0-9a-f]{64}", binding_digest):
        raise ValueError("invalid binding digest")
    version = uuid.UUID(version).hex
    for root in published_versions({"binding_digest": binding_digest}):
        if root.parent.name == version:
            receipt = json.loads((root.parent / "published.json").read_text(encoding="utf-8"))
            if receipt["binding_digest"] != binding_digest or receipt["version"] != version:
                raise ValueError("invalid publication identity")
            return root, receipt
    raise ValueError("unknown published generation")



def metric_publication_expectation(payload):
    """Freeze the submitted attempt independently of the worker's eventual output UUID."""
    from .monthly_factor_plan import publication_address

    return dict(publication_address(payload),
                **({"required_version": payload["zero_base"]["version"]} if payload.get("host_continuation") else {}),
                worker_task_id=payload["task_id"],
                requested_factors=sorted(payload["factor_names"]), base=payload.get("cache_generation"),
                logical_binding_digest=payload.get("logical_binding_digest"),
                host_runtime_binding=payload.get("host_runtime_binding"),
                resume_proof=payload.get("resume_proof"))


def verify_metric_result(expected, result, version, *, strict=False):
    """Validate the terminal envelope before remote staging. Local legacy receipts can omit echoes."""
    worker = expected.get("worker_task_id")
    logical = expected["logical_binding_digest"]
    names = expected["requested_factors"]
    if expected.get("required_version", version) != version:
        raise BindingConflict("original_generation_changed")
    if strict and (not names or not expected["host_runtime_binding"]
                   or result.get("host_runtime_binding") != expected["host_runtime_binding"]
                   or not isinstance(result.get("requested_factors"), list)
                   or result.get("calc_batch_id") != str(uuid.UUID(version))):
        raise BindingConflict("metric_result_identity_mismatch")
    if (not worker or result.get("worker_task_id") != worker
            or result.get("execution_binding_digest") != expected["execution_binding_digest"]
            or result.get("host_runtime_binding", expected["host_runtime_binding"]) != expected["host_runtime_binding"]
            or result.get("logical_binding_digest") != logical
            or version_hex(result.get("calc_batch_id")) != version
            or ("requested_factors" in result and sorted(result["requested_factors"]) != names)):
        raise BindingConflict("metric_result_identity_mismatch")


def _verify_metric_attempt(expected, result, root, receipt, plan):
    from .monthly_factor_plan import digest

    version = root.parent.name
    verify_metric_result(expected, result, version)
    worker = expected["worker_task_id"]
    logical = expected["logical_binding_digest"]
    names = expected["requested_factors"]

    # Only a controller-verified pointer retry can acknowledge another producer.
    producer = worker
    proof = None
    if result.get("recovery") == "publication_readback_only":
        proof = expected.get("resume_proof")
        if (not proof or proof["cache_generation"] != version
                or proof["source_binding_digest"] != plan["binding_digest"]):
            raise BindingConflict("publication_retry_mismatch")
        producer = proof["source_attempt_id"]
    marker = json.loads(attempt_path(plan, producer).read_bytes())
    roster = marker.get("logical_roster")
    if (marker["task_id"] != producer or marker["version"] != version or marker["failed"]
            or marker["base"] != expected["base"] or receipt["previous"] != expected["base"]
            or marker.get("publish_only") != names or marker.get("publication_meta_sha256") != receipt["meta_sha256"]
            or marker.get("host_runtime_binding") != expected["host_runtime_binding"]
            or marker.get("logical_binding_digest") != logical
            or (logical and (not roster or digest([logical_inputs(plan), roster]) != logical))
            or (proof and digest(marker) != proof["marker_digest"])):
        raise BindingConflict("metric_attempt_mismatch")

    # The attempt roster may be a subset of the promoted catalog. Verify the latter
    # under its own seal, then prove coverage and batch ownership of the delta.
    meta = verify_publication(plan, root, requested=roster)
    verify_metric_coverage(meta, expected, producer, version, roster)


def verify_metric_coverage(meta, expected, producer, version, roster, *, failed=()):
    """Require the submitted host and establish ownership of every completed delta row."""
    names = expected["requested_factors"]
    if (meta.get("producer_attempt") != producer or meta.get("producer_generation") != version
            or meta.get("host_runtime_binding") != expected["host_runtime_binding"]
            or any(meta.get("logical_roster", {}).get(k) != v for k, v in (roster or {}).items())):
        raise BindingConflict("metric_producer_mismatch")
    batch = str(uuid.UUID(version))
    for name in names:
        if name in failed:
            continue
        entry = meta["factors"].get(name)
        if not entry or entry.get("calc_batch_id") != batch:
            raise BindingConflict("metric_publication_coverage_mismatch", factor=name)


def verify_terminal_publication(expected, result):
    """Only acknowledge an address that the controller can actually read."""
    from .monthly_factor_plan import terminal_publication

    matrix = "matrix_batch" in expected
    ref = terminal_publication(result, matrix=matrix).get("publication")
    if (not ref or result.get("success") is not True
            or ref["binding_digest"] != expected["publication_binding_digest"]
            or result.get("execution_binding_digest", expected["execution_binding_digest"])
            != expected["execution_binding_digest"]):
        raise BindingConflict("publication_address_mismatch")
    if matrix:
        from .correlation_compute_service import archived_matrix

        if (ref != expected["publication"] or not archived_matrix(
                ref["binding_digest"], ref["cache_generation"], ref["catalog_digest"], ref["matrix_batch"])):
            raise BindingConflict("matrix_publication_unavailable")
    else:
        if ref["cache_generation"] != result.get("published_generation"):
            raise BindingConflict("metric_publication_unavailable")
        try:
            root, receipt = resolve_published_version(ref["binding_digest"], ref["cache_generation"])
            plan = json.loads((root / "_meta.json").read_bytes())["frozen_identity"]
            if expected.get("worker_task_id"):
                _verify_metric_attempt(expected, result, root, receipt, plan)
            elif expected.get("publication") == ref:
                # already_current pins a previously published UUID, with no new worker.
                verify_publication(plan, root)
            else:
                raise BindingConflict("metric_publication_unbound")
        except BindingConflict:
            raise
        except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
            raise BindingConflict("metric_publication_unavailable") from exc



def recover_metric_publication(plan, config, resume):
    """Reopen a sealed attempt without entering generation computation."""
    attempt = json.loads(attempt_path(plan, resume).read_text(encoding="utf-8"))
    if not attempt.get("publish_only"):
        return None
    names = sorted(config["factor_names"])
    if attempt["failed"] or names != attempt["publish_only"]:
        raise ValueError("publication retry differs from completed attempt")
    root = generation_root(plan) / uuid.UUID(attempt["version"]).hex / "factor_values"
    current = published_root(plan)
    if current != root and attempt["base"] != (current.parent.name if current else None):
        raise ValueError("retry base changed")
    delta = inspect_generation(plan, root=root)
    meta = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
    if (meta.get("frozen_identity") != preview(plan) or meta.get("snapshot_status") != "complete"
            or delta["pending"] or not delta["ready"]
            or any(delta["definitions"][key]["digest"] != item["digest"]
                   for key, item in config["definitions"].items())
            or any(not valid_metrics(root, name, meta["factors"][name], verify_file=True) for name in names)):
        raise ValueError("publication retry metric readback failed")
    task = config["task_id"]
    if current != root:
        write_index(attempt_path(plan, task), dict(attempt, task_id=task))
        publish_generation(plan, root, current)
    return dict(preview(plan), success=True, status="success", task_id=task,
                execution_binding_digest=config.get("monthly_binding", plan)["binding_digest"],
                logical_binding_digest=config.get("logical_binding_digest"),
                calc_batch_id=str(uuid.UUID(root.parent.name)),
                cache_root=str(root), cache_generation=root.parent.name,
                published_generation=root.parent.name, requested_factors=names,
                retry_factor_names=[], success_count=len(names), fail_count=0,
                total_metrics_inserted=0, recovery="publication_readback_only")
