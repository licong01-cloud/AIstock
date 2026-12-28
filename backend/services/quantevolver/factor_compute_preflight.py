"""Generation-scoped cache, staged metric publication and read-only readiness checks."""
from __future__ import annotations

import json
from pathlib import Path
import uuid
import os
import shutil
from typing import Any

from .monthly_factor_plan import cache_delta, current_plan, preview
from .factor_eligibility_service import FactorEligibilityService

from ...data_service.moneyflow_contract import MONEYFLOW_UNIT_CONTRACT_VERSION



def build_official_cache_preflight(
    *,
    plan: dict,
    factor_names=None,
    eligible_factor_count: int,
) -> dict[str, Any]:
    """Describe whether the existing official cache can feed correlation safely."""
    target_end = plan["target_end"]
    delta = inspect_generation(plan, factor_names)
    authoritative_count = len(delta["names"]) - len(delta["disabled"])
    blockers = []
    if delta["unknown"]:
        blockers.append("requested_factors_unknown")
    if delta["pending"]:
        blockers.append("official_cache_factor_coverage_incomplete")
    if len(delta["ready"]) < 2:
        blockers.append("at_least_two_ready_factors_required")
    if not delta["root"]:
        blockers.append("same_version_cache_pending")
    return {
        **delta,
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
        "existing_job": active_compute(plan),
    }


def lock_compute_submission(cur, node, payload):
    # Same transaction as INSERT. Previews and two concurrent retry requests
    # cannot both win after reading the same failed dispatch.
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("official-compute:" + str(node),))
    cur.execute("""
        SELECT task_id FROM infra.dispatch_tasks
        WHERE node_id = %s AND task_type = 'official_factor_full_compute'
          AND (status IN ('pending', 'queued', 'running', 'paused')
               OR (config::jsonb -> 'payload' ->> 'resumed_from_task_id' = %s
                   AND config::jsonb -> 'payload' -> 'zero_base' IS NOT NULL))
        LIMIT 1
    """, (node, payload.get("resumed_from_task_id")))
    if cur.fetchone():
        raise ValueError("active computation or claimed empty attempt, reconcile before retry")
    if payload.get("zero_base"):
        from .factor_zero_base import INCIDENT

        if payload["zero_base"]["worker"] == INCIDENT["worker"]:
            cur.execute("""
                SELECT job_id FROM market.ingestion_jobs
                WHERE job_id = %s AND status = 'failed' AND finished_at IS NOT NULL
                  AND summary ->> 'dispatch_task_id' = %s
                  AND summary ->> 'binding_digest' = %s
                FOR UPDATE
            """, (INCIDENT["worker"], INCIDENT["dispatch"], INCIDENT["binding"]))
            if not cur.fetchone():
                raise ValueError("original business job has not reconciled")


def active_compute(plan):
    from ...db.pg_pool import get_conn

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT task_id, status FROM infra.dispatch_tasks
            WHERE task_type = 'official_factor_full_compute'
              AND status IN ('pending', 'queued', 'running', 'paused')
              AND node_id = %s ORDER BY created_at DESC LIMIT 1
        """, (plan["dataset_binding"]["node_id"],))
        row = cur.fetchone()
    if row:
        return dict(status="busy", task_id=str(row[0]), job_status=row[1])
    return None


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


def inspect_generation(plan, names=None, *, root=None, rows=None):
    if rows is None:
        rows = FactorEligibilityService().list_eligible_factors(
            factor_names=names, include_disabled=True, source_mode="official_offline")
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
        try:
            meta = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            # An unreadable index has no reusable entries. Repair remains schedulable.
            meta = {}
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
                root=str(root) if root else None, definitions=definitions)


def batch_inputs(options, *, correlation=False):
    plan = current_plan(options)
    requested = options.get("factor_names")
    if isinstance(requested, str):
        requested = [name.strip() for name in requested.split(",") if name.strip()]
    delta = inspect_generation(plan, None if correlation else requested)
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
    return dict(**preview(plan), monthly_binding=plan, factor_names=names,
                catalog_digest=catalog_digest(delta),
                definitions={k: v for k, v in delta["definitions"].items() if delta["names"][k] in names},
                cache_generation=Path(delta["root"]).parent.name if delta["root"] else None)


def attempt_path(plan, task):
    from .monthly_factor_plan import digest
    return generation_root(plan) / ("attempt-" + digest(str(task)) + ".json")


def write_index(path, value):
    temp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    os.replace(temp, path)


def stage_generation(plan, resume=None):
    version = uuid.uuid4().hex
    root = generation_root(plan) / version / "factor_values"
    previous = published_root(plan)
    source = previous
    if resume:
        attempt = json.loads(attempt_path(plan, resume).read_text(encoding="utf-8"))
        if attempt["base"] != (previous.parent.name if previous else None):
            raise ValueError("retry base changed")
        source = generation_root(plan) / uuid.UUID(attempt["version"]).hex / "factor_values"
        if not (source / "_meta.json").is_file():
            raise ValueError("retry workspace unavailable")
    if source and (source / "single").is_dir() and (source / "_meta.json").is_file():
        try:
            json.loads((source / "_meta.json").read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            (root / "single").mkdir(parents=True)
        else:
            shutil.copytree(source / "single", root / "single")
            if (source / "metrics").is_dir():
                shutil.copytree(source / "metrics", root / "metrics")
            shutil.copyfile(source / "_meta.json", root / "_meta.json")
    else:
        (root / "single").mkdir(parents=True)
    write_index(root.parent / "base.json", previous.parent.name if previous else None)
    return root, previous


def publish_generation(plan, root, previous):
    base = generation_root(plan)
    lock = base / "publish.lock"
    try:
        handle = lock.open("x")
    except FileExistsError as exc:
        raise ValueError("concurrent cache publication, refresh delta") from exc
    try:
        if root.parent.parent != base or root == previous:
            raise ValueError("generation outside the pinned workspace")
        if published_root(plan) != previous:
            raise ValueError("concurrent cache publication, refresh delta")
        manifest = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
        if (manifest.get("snapshot_status") != "complete" or not manifest.get("metric_contract")
                or manifest.get("frozen_identity") != preview(plan)):
            raise ValueError("unpromoted metric generation")
        for name, entry in manifest["factors"].items():
            if entry.get("status") == "ok" and not valid_metrics(root, name, entry, verify_file=True):
                raise ValueError(f"metric readback failed: {name}")
        pointer = root.parent / "current.json"
        write_index(root.parent / "published.json", {
            **preview(plan), "version": root.parent.name,
            "previous": previous.parent.name if previous else None,
        })
        pointer.write_text(json.dumps({"version": root.parent.name}), encoding="utf-8")
        os.replace(pointer, base / "current.json")
    finally:
        handle.close()
        lock.unlink()


def value_checksum(root, name):
    import hashlib

    with (root / "single" / f"{name}.parquet").open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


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
                and data["value_sha256"] == entry["value_sha256"]
                and (not verify_file or value_checksum(root, name) == entry["value_sha256"])
                and len(rows) == len(EVAL_WINDOWS)
                and {row["eval_window"] for row in rows} == set(EVAL_WINDOWS)
                and all(row["factor_name"] == name and row["factor_catalog_id"] == entry["factor_id"]
                        and row["calc_batch_id"] == entry["calc_batch_id"]
                        and row["binding_digest"] == entry["binding_digest"]
                        and row["snapshot_date"] == entry["window_backtest_end"] for row in rows))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def stage_metrics(plan, root, requested, metrics, batch, task):
    from .monthly_factor_plan import digest
    from .factor_official_evaluation_service import CALC_ENGINE, _metric_enrichment
    from datetime import datetime, timezone

    meta_path = root / "_meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {"factors": {}}
    meta["metric_contract"] = 1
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
            normalized = [dict(row) for row in rows]
            for row in normalized:
                row.update(_metric_enrichment(row))
                row.update(calc_batch_id=batch, factor_catalog_id=entry["factor_id"],
                           snapshot_date=plan["backtest_end"], calc_engine=CALC_ENGINE,
                           binding_digest=plan["binding_digest"], calculated_at=datetime.now(timezone.utc).isoformat())
            entry["value_sha256"] = value_checksum(root, name)
            payload = json.loads(json.dumps({"rows": normalized, "value_sha256": entry["value_sha256"]},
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
                   failed=failed, task_id=str(task))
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
