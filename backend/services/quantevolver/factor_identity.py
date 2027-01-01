"""Portable monthly factor identity. Never use a logical hash as a directory name."""
from __future__ import annotations

import hashlib
import json
import re
from uuid import UUID

from ...data_service.moneyflow_contract import MONEYFLOW_UNIT_CONTRACT_VERSION
from .monthly_factor_plan import digest, monthly_plan
from .task_admission import RESOURCE_FIELDS


class BindingConflict(ValueError):
    def __init__(self, code, **context):
        self.detail = {"error_code": code, **context}
        super().__init__(code + (": " + context["reason"] if "reason" in context else ""))


# Allowlist only. A deployment profile hashes node roots and must stay host-local.
LOGICAL_FIELDS = (
    "release_id", "manifest_sha256", "pit_version", "universe_key", "rule_digest",
    "pit_digest", "authority_generation", "formal_digest", "calendar_digest",
    "calendar_start", "calendar_end", "start_date", "backtest_end", "execution",
)
BINDING_FIELDS = ("logical_binding_digest", "legacy_binding_digest", "host_runtime_binding",
                  "logical_roster", "source_cache", "resumed_from_task_id", *RESOURCE_FIELDS)
OPTIONAL_IDENTITY = ("logical_binding_digest", "logical_roster", "source_cache", "host_runtime_binding")


def monthly_identity(payload):
    """A JSON null is absent. Empty strings and containers are still supplied claims."""
    return {key: payload[key] for key in OPTIONAL_IDENTITY if payload.get(key) is not None}


def canonical_monthly_payload(payload):
    return {key: value for key, value in payload.items() if value is not None or key not in OPTIONAL_IDENTITY}


def logical_inputs(plan):
    from .qe_eval_v2_metric_engine import EVAL_WINDOWS, HOLDING_PERIODS, N_GROUPS, H20_HAC_LAG
    from .factor_official_evaluation_service import CALC_ENGINE

    return dict(schema="monthly-factor-v1", **{k: plan.get(k) for k in LOGICAL_FIELDS},
                engine=CALC_ENGINE, windows=EVAL_WINDOWS, horizons=HOLDING_PERIODS,
                groups=N_GROUPS, h20_hac_lag=H20_HAC_LAG,
                moneyflow=MONEYFLOW_UNIT_CONTRACT_VERSION)


def host_binding(plan):
    envelope = plan.get("dataset_binding") or {}
    return dict(node_id=envelope.get("node_id"), profile_sha256=plan.get("profile_sha256"),
                candidate_root=(envelope.get("binding") or {}).get("candidate_root"),
                binding_sha256=envelope.get("binding_sha256"), factor_data_dir=plan.get("factor_data_dir"),
                qlib_bin_path=plan.get("qlib_bin_path"), legacy_binding_digest=plan["binding_digest"])


def logical_roster(rows):
    roster = {}
    names = set()
    for row in rows:
        if not row["is_available"]:
            continue
        name, key = row["factor_name"], str(row["id"])
        code = row.get("code_text")
        if not code or not name or key in roster or name in names:
            raise BindingConflict("factor_definition_unverified", factor=name)
        sha = hashlib.sha256(code.encode("utf-8")).hexdigest()
        if row["code_text_hash"] not in (sha, sha[:16]):
            raise BindingConflict("factor_code_mismatch", factor=name)
        names.add(name)
        roster[key] = [name, sha]
    return roster


def batch_identity(plan, roster):
    return dict(logical_binding_digest=digest([logical_inputs(plan), roster]), logical_roster=roster,
                legacy_binding_digest=plan["binding_digest"], host_runtime_binding=host_binding(plan))


def verify_metric_contract(plan, meta, *, marker=None, requested=None, published=True):
    """Check the original producer and full publication independently of any requested subset."""
    from .monthly_factor_plan import preview

    inputs = logical_inputs(plan)
    contract = digest(inputs)
    if (meta.get("metric_contract") != 2 or meta.get("calculation_digest") != contract
            or meta.get("calc_engine") != inputs["engine"]):
        raise BindingConflict("metric_contract_mismatch")
    if meta.get("frozen_identity") != preview(plan):
        raise BindingConflict("cache_identity_mismatch")
    roster = meta.get("logical_roster") or {}
    if meta.get("logical_binding_digest") or roster:
        if not roster or digest([logical_inputs(plan), roster]) != meta.get("logical_binding_digest"):
            raise BindingConflict("cache_catalog_identity_mismatch")
    if marker is not None:
        if (marker.get("meta_sha256") != digest(meta)
                or marker.get("logical_binding_digest") != meta.get("logical_binding_digest")
                or (published and (meta.get("snapshot_status") != "complete"
                                   or any(marker.get(k) != v for k, v in preview(plan).items())))):
            raise BindingConflict("source_receipt_mismatch")
    if published and roster and set(meta["factors"]) != {v[0] for v in roster.values()}:
        raise BindingConflict("cache_catalog_identity_mismatch")
    for key, definition in (requested or {}).items():
        if key in roster and roster[key] != definition:
            raise BindingConflict("factor_definition_mismatch", factor=definition[0])
        if published and definition[0] in meta["factors"] and roster.get(key) != definition:
            raise BindingConflict("factor_definition_unverified", factor=definition[0])
    for name, entry in meta["factors"].items():
        if entry.get("status") != "ok":
            if published:
                raise BindingConflict("cache_coverage_mismatch", factor=name)
            continue
        if (entry.get("calculation_digest") != contract or entry.get("binding_digest") != plan["binding_digest"]
                or entry.get("calc_engine") != inputs["engine"]):
            raise BindingConflict("metric_contract_mismatch", factor=name)
        key = entry["factor_id"]
        recorded = roster.get(key)
        if recorded and (recorded[0] != name or recorded[1][:16] != entry["code_hash"]
                         or entry.get("definition_sha256") != recorded[1]):
            raise BindingConflict("factor_definition_mismatch", factor=name)
        if published and roster and not recorded:
            raise BindingConflict("factor_definition_unverified", factor=name)


def verify_identity(plan, payload):
    roster = payload.get("logical_roster")
    if not roster or any(payload.get(k) != v for k, v in batch_identity(plan, roster).items()):
        raise BindingConflict("logical_binding_mismatch")
    by_name = {v[0]: k for k, v in roster.items()}
    names = payload["factor_names"]
    if len(set(names)) != len(names) or len(by_name) != len(roster):
        raise BindingConflict("factor_roster_mismatch")
    for name in names:
        key = by_name.get(name)
        code = payload["definitions"].get(key, {}).get("digest")
        if not key or not code or code not in (roster[key][1], roster[key][1][:16]):
            raise BindingConflict("factor_definition_mismatch", factor=name)


def check_request(plan, options, roster):
    logical = batch_identity(plan, roster)["logical_binding_digest"] if roster else None
    if options.get("logical_binding_digest") not in (None, logical):
        raise BindingConflict("logical_binding_mismatch", expected=logical)
    if options.get("legacy_binding_digest") not in (None, plan.get("binding_digest")):
        raise BindingConflict("legacy_binding_mismatch")
    if options.get("source_binding_digest") is not None:
        if not all(options.get(k) for k in ("logical_binding_digest", "node_id", "cache_generation")):
            raise BindingConflict("cross_host_identity_incomplete")
        if options.get("force") or options.get("force_recompute"):
            raise BindingConflict("cross_host_force_forbidden")
    elif options.get("resumed_from_task_id") or options.get("source_attempt_id"):
        raise BindingConflict("resume_source_binding_required")


def version_hex(value):
    try:
        return UUID(str(value)).hex
    except ValueError as exc:
        raise BindingConflict("cache_generation_invalid") from exc


def inspect_source(plan, options, roster, *, verify_files=True):
    """Re-open the synchronized *source namespace* on each participant, including the worker."""
    from .factor_compute_preflight import attempt_path, generation_root, published_root, valid_metrics
    from .factor_zero_base import INCIDENT

    check_request(plan, options, roster)
    binding = options["source_binding_digest"]
    if not isinstance(binding, str) or not re.fullmatch("[0-9a-f]{64}", binding):
        raise BindingConflict("source_binding_invalid")
    version = version_hex(options["cache_generation"])
    if version == INCIDENT["version"]:
        raise BindingConflict("legacy_generation_read_only")
    source = {"binding_digest": binding}
    worker = options.get("source_attempt_id")
    if bool(worker) != bool(options.get("resumed_from_task_id")):
        raise BindingConflict("resume_identity_incomplete")
    try:
        base = generation_root(source)
        root = base / version / "factor_values"
        current = published_root(source)
        pointer = current.parent.name if current else None
        if not root.is_dir() or root.resolve() != base.resolve() / version / "factor_values":
            raise BindingConflict("cache_not_synchronized", generation=version)
        failed = []
        if worker:
            marker = json.loads(attempt_path(source, worker).read_bytes())
            if (marker["version"] != version or marker["task_id"] != worker
                    or marker["base"] != pointer or pointer == version
                    or json.loads((root.parent / "base.json").read_bytes()) != pointer
                    or (root.parent / "published.json").exists()):
                raise BindingConflict("resume_generation_mismatch")
            failed = sorted(marker["failed"])
            if not failed or len(failed) >= len(roster):
                raise BindingConflict("resume_requires_partial_cache")
        else:
            if current != root:
                raise BindingConflict("cache_generation_mismatch", current=pointer)
            marker = json.loads((root.parent / "published.json").read_bytes())
            if marker["version"] != version or marker["binding_digest"] != binding:
                raise BindingConflict("publication_identity_mismatch")
        meta = json.loads((root / "_meta.json").read_bytes())
        frozen = meta["frozen_identity"]
        if (monthly_plan(frozen, {}) != frozen or frozen["binding_digest"] != binding
                or logical_inputs(frozen) != logical_inputs(plan)):
            raise BindingConflict("source_logical_binding_mismatch")
        if not worker and (meta.get("snapshot_status") != "complete"
                           or any(marker.get(k) != v for k, v in frozen.items())):
            raise BindingConflict("publication_identity_mismatch")
        logical = options["logical_binding_digest"]
        if (not roster or not meta.get("logical_roster") or marker.get("meta_sha256") != digest(meta)
                or (worker and (meta.get("logical_binding_digest") != logical
                                or meta.get("producer_attempt") != worker or meta.get("producer_generation") != version))
                or any(meta["logical_roster"].get(k) != v for k, v in roster.items())):
            raise BindingConflict("source_receipt_mismatch")
        verify_metric_contract(frozen, meta, marker=marker, requested=roster, published=not worker)
        if not set(failed) <= {v[0] for v in roster.values()}:
            raise BindingConflict("resume_roster_mismatch")
        for key, (name, sha) in roster.items():
            entry = meta["factors"][name]
            if name in failed:
                if entry != marker["failed"][name] or entry.get("status") != "error":
                    raise BindingConflict("resume_failure_mismatch", factor=name)
                continue
            if (entry.get("status") != "ok" or entry.get("binding_digest") != binding
                    or entry.get("factor_id") != key or entry.get("code_hash") != sha[:16]
                    or entry.get("window_train_start") != plan["start_date"]
                    or entry.get("window_backtest_end") != plan["backtest_end"]
                    or entry.get("moneyflow_unit_contract_version") != MONEYFLOW_UNIT_CONTRACT_VERSION
                    or not valid_metrics(root, name, entry, verify_file=verify_files)):
                raise BindingConflict("cache_readback_failed", factor=name)
        proof = dict(source_binding_digest=binding, cache_generation=version, source_attempt_id=worker,
                     resumed_from_task_id=options.get("resumed_from_task_id"),
                     node_id=host_binding(plan)["node_id"], logical_binding_digest=logical,
                     marker_digest=digest(marker), failed=failed, base=pointer)
        return proof, frozen, root
    except BindingConflict:
        raise
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise BindingConflict("cache_not_readable", generation=version) from exc


def indexed_retry(payload, worker, *, verify_files=True):
    """Bind a same-host retry to the worker receipt, never just the original request."""
    from .factor_compute_preflight import attempt_path, generation_root, published_root, valid_metrics

    plan = payload["monthly_binding"]
    try:
        marker = json.loads(attempt_path(plan, worker).read_bytes())
        version = version_hex(marker["version"])
        root = generation_root(plan) / version / "factor_values"
        active = published_root(plan)
        current = active.parent.name if active else None
        base = payload.get("cache_generation")
        if (not worker or worker == payload.get("task_id") or marker["task_id"] != worker
                or marker["version"] != version or marker["base"] != base or base == version
                or json.loads((root.parent / "base.json").read_bytes()) != base
                or marker["logical_binding_digest"] != payload["logical_binding_digest"]
                or marker["logical_roster"] != payload["logical_roster"]
                or marker["host_runtime_binding"] != payload["host_runtime_binding"]):
            raise BindingConflict("resume_generation_mismatch")
        meta = json.loads((root / "_meta.json").read_bytes())
        names = sorted(payload["factor_names"])
        if meta.get("producer_generation") != version or (
                not marker.get("publish_only") and meta.get("producer_attempt") != worker):
            raise BindingConflict("resume_generation_mismatch")
        failed = marker["failed"]
        if marker.get("publish_only"):
            if (current not in (base, version) or failed or names != marker["publish_only"]
                    or meta.get("snapshot_status") != "complete" or digest(meta) != marker["publication_meta_sha256"]):
                raise BindingConflict("publication_retry_mismatch")
            verify_metric_contract(plan, meta, requested=payload["logical_roster"])
        else:
            if (current != base or (root.parent / "published.json").exists()
                    or not failed or len(failed) >= len(payload["logical_roster"]) or names != sorted(failed)
                    or payload.get("force") or payload.get("force_recompute")
                    or {n: e for n, e in meta["factors"].items() if e.get("status") == "error"} != failed):
                raise BindingConflict("resume_failure_mismatch")
            verify_metric_contract(plan, meta, marker=marker, requested=payload["logical_roster"], published=False)
            for key, (name, sha) in payload["logical_roster"].items():
                entry = meta["factors"][name]
                if entry.get("code_hash") != sha[:16] or entry.get("factor_id", key) != key:
                    raise BindingConflict("factor_definition_mismatch", factor=name)
                if name not in failed and entry["status"] != "ok":
                    raise BindingConflict("resume_failure_mismatch", factor=name)
        for name, entry in meta["factors"].items():
            if name not in failed and not valid_metrics(root, name, entry, verify_file=verify_files):
                raise BindingConflict("cache_readback_failed", factor=name)
        return dict(cache_generation=version, source_attempt_id=worker, marker_digest=digest(marker),
                    source_binding_digest=plan["binding_digest"], resumed_from_task_id=payload["resumed_from_task_id"])
    except BindingConflict:
        raise
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise BindingConflict("resume_index_unverified") from exc


def cache_plan(payload, *, verify_files=True):
    """Verify before staging or consuming, leaving the target runtime envelope unchanged."""
    plan = payload["monthly_binding"]
    if monthly_identity(payload):
        verify_identity(plan, payload)
    proof = payload.get("source_cache")
    if not proof:
        if payload.get("logical_roster"):
            if payload.get("resumed_from_task_id") and not payload.get("zero_base"):
                observed = indexed_retry(payload, payload.get("resume_attempt_id"), verify_files=verify_files)
                if observed != payload.get("resume_proof"):
                    raise BindingConflict("resume_index_changed")
            elif payload.get("cache_generation"):
                from .factor_compute_preflight import published_root, verify_publication
                current = published_root(plan)
                if not current or current.parent.name != version_hex(payload["cache_generation"]):
                    raise BindingConflict("cache_generation_mismatch")
                verify_publication(plan, current, requested=payload["logical_roster"], verify_files=verify_files)
        elif payload.get("resumed_from_task_id") and not payload.get("zero_base"):
            from .factor_compute_preflight import indexed_source

            marker, _, _ = indexed_source(plan, payload.get("resume_attempt_id"), requested=payload["factor_names"],
                                          source_requested=payload.get("resume_requested"),
                                          verify_files=verify_files)
            if marker["base"] != payload.get("cache_generation"):
                raise BindingConflict("resume_generation_mismatch")
        return plan
    if payload.get("force") or payload.get("force_recompute"):
        raise BindingConflict("cross_host_force_forbidden")
    observed, frozen, _ = inspect_source(plan, proof, payload["logical_roster"], verify_files=verify_files)
    if (observed != proof or proof["node_id"] != host_binding(plan)["node_id"]
            or proof["base"] != payload.get("cache_generation")
            or proof["resumed_from_task_id"] != payload.get("resumed_from_task_id")
            or (proof["failed"] and sorted(payload["factor_names"]) != proof["failed"])):
        raise BindingConflict("frozen_cache_changed")
    return {**plan, **frozen}


def verify_projection(prior, target, catalog):
    """Validate each physical authority independently before comparing economic inputs."""
    from . import factor_zero_base as lineage
    from .factor_compute_preflight import catalog_digest
    from .monthly_factor_plan import preview, verify_worker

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


def verify_continuation(payload):
    from .factor_zero_base import INCIDENT, require_incident, validate_successor
    from .monthly_factor_plan import preview

    evidence = payload["host_continuation"]
    grant = evidence["grant"]["operation"]
    receipt = evidence["receipt"]
    if (digest(receipt) != grant["preview_receipt_sha256"]
            or receipt["target_plan_sha256"] != digest(payload["monthly_binding"])
            or receipt["staging_sha256"] != evidence["bundle"]["sha256"]
            or receipt["source_dispatch"] != grant["source_dispatch_id"]
            or receipt["source_config_sha256"] != grant["expected_source_config_sha256"]
            or receipt["target_node_id"] != grant["target_node_id"]
            or receipt["frozen_recovery"] != payload["zero_base"]
            or receipt["verified_ancestors"] != evidence["remotes"]
            or receipt["catalog_batches"] != evidence["batches"]
            or receipt["preserved_cache_generation"] != grant["expected_cache_generation"]
            or digest(payload["zero_base"]) != grant["expected_recovery_digest"]
            or any(receipt.get(k) != v for k, v in evidence["projection"].items())):
        raise BindingConflict("historical_receipt_changed")
    prior = evidence["original"]
    plan = payload["monthly_binding"]
    proof = payload["zero_base"]
    require_incident(payload["resumed_from_task_id"], evidence["remotes"], proof, prior)
    validate_successor(payload, proof)
    if (plan["dataset_binding"]["node_id"] != evidence["projection"]["target_node_id"]
            or payload["resume_attempt_id"] != proof["worker"]
            or payload.get("compute_device") != "cpu" or payload.get("include_disabled")
            or payload.get("host_runtime_binding") != host_binding(plan)):
        raise BindingConflict("historical_runtime_changed")
    verify_identity(plan, payload)
    if (any(payload.get(k) != v for k, v in preview(plan).items())
            or payload.get("source_cache") or payload.get("cache_generation") or payload.get("resume_proof")
            or payload.get("force") or payload.get("force_recompute")
            or payload.get("resume_requested") or payload.get("source_binding_digest")
            or payload.get("task_id") in {prior["task_id"], payload["resumed_from_task_id"]}
            or payload["resume_attempt_id"] != prior["task_id"]
            or payload["workers"] != 1 or payload.get("max_workers", 1) != 1
            or payload["factor_names"] != prior["factor_names"]
            or payload["definitions"] != prior["definitions"]
            or digest(sorted(payload["factor_names"])) != INCIDENT["roster"]):
        raise BindingConflict("historical_attempt_changed")
    catalog = dict(logical_roster=payload["logical_roster"], definitions=payload["definitions"],
                   names={key: value[0] for key, value in payload["logical_roster"].items()},
                   batches=evidence["batches"])
    projection = verify_projection(prior, plan, catalog)
    if projection != evidence["projection"]:
        raise BindingConflict("historical_projection_changed")
    return prior


def prepare_monthly_attempt(config):
    import os
    from .monthly_factor_plan import verify_worker

    config = canonical_monthly_payload(config)
    universe = verify_worker(config)
    plan = cache_plan(config)
    if config["monthly_binding"]["dataset_binding"]["binding_sha256"] != os.environ.get(
            "AISTOCK_DATASET_BINDING_SHA256"):
        raise ValueError("worker environment differs from frozen dispatch")
    if not config.get("factor_names"):
        raise ValueError("empty monthly delta cannot expand to all factors")
    # The dispatch ID identifies the failed row. Its worker ID indexes staging.
    resume = None
    if config.get("resumed_from_task_id"):
        resume = config.get("resume_attempt_id")
        if not resume:
            raise ValueError("monthly retry lacks the failed worker attempt key")
    return config, universe, plan, resume
