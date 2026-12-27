"""Compact read-only readiness checks for official factor compute workflows."""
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


def active_compute(plan):
    from ...db.pg_pool import get_conn

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT task_id, status FROM infra.dispatch_tasks
            WHERE task_type = 'official_factor_full_compute'
              AND status IN ('queued', 'running', 'paused')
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
    root = root or published_root(plan)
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
    delta = inspect_generation(plan, requested)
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
    if correlation and requested:
        full = FactorEligibilityService().list_eligible_factors(
            include_disabled=False, source_mode="official_offline")
        if set(delta["names"].values()) != {item["factor_name"] for item in full}:
            raise ValueError("subset cannot replace the full published matrix")
    if correlation and (delta["pending"] or len(delta["ready"]) < 2):
        raise ValueError(f"same-version cache pending: {delta['pending']}")
    names = ([delta["names"][key] for key in delta["ready"]] if correlation
             else delta["pending"])
    return dict(**preview(plan), monthly_binding=plan, factor_names=names,
                definitions={k: v for k, v in delta["definitions"].items() if delta["names"][k] in names},
                cache_generation=Path(delta["root"]).parent.name if delta["root"] else None)


def stage_generation(plan):
    version = uuid.uuid4().hex
    root = generation_root(plan) / version / "factor_values"
    previous = published_root(plan)
    if previous and (previous / "single").is_dir() and (previous / "_meta.json").is_file():
        try:
            json.loads((previous / "_meta.json").read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            (root / "single").mkdir(parents=True)
        else:
            shutil.copytree(previous / "single", root / "single")
            shutil.copyfile(previous / "_meta.json", root / "_meta.json")
    else:
        (root / "single").mkdir(parents=True)
    return root, previous


def publish_generation(plan, root, previous):
    base = generation_root(plan)
    lock = base / "publish.lock"
    handle = lock.open("x")
    try:
        if published_root(plan) != previous:
            raise ValueError("concurrent cache publication, refresh delta")
        pointer = root.parent / "current.json"
        pointer.write_text(json.dumps({"version": root.parent.name}), encoding="utf-8")
        os.replace(pointer, base / "current.json")
    finally:
        handle.close()
        lock.unlink()
