"""Factor independent metrics facade for MCP access."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from psycopg2.extras import RealDictCursor

from backend.db.pg_pool import get_conn
from backend.services.quantevolver.factor_compute_preflight import default_publication, factor_route
from backend.services.mcp_payload_budget import artifact_ref, clamp_limit, clamp_offset, strip_forbidden_fields, summary_envelope
from backend.services.quantevolver.factor_metrics_scheduler import FACTOR_METRICS_DATASET_PATTERN, factor_metrics_scheduler
from backend.services.quantevolver.monthly_factor_plan import current_plan, preview, frozen_job_identity
from backend.services.quantevolver.factor_compute_preflight import build_official_cache_preflight

router = APIRouter(prefix="/factor-metrics", tags=["factor-metrics"])
SUBMIT_FACTOR_METRICS_CONFIRM = "SUBMIT_FACTOR_METRICS"
CALC_ENGINE = "qe_eval_v2"


class FactorMetricsPlanRequest(BaseModel):
    factor_names: list[str] | None = None
    dataset: str = Field(default="factor_metrics_compute", pattern=FACTOR_METRICS_DATASET_PATTERN)
    release_id: str | None = None
    binding_digest: str | None = None
    logical_binding_digest: str | None = None
    source_binding_digest: str | None = None
    cache_generation: str | None = None
    node_id: str | None = None
    source_attempt_id: str | None = None
    resumed_from_task_id: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)

    class Config:
        extra = "forbid"


class FactorMetricsSubmitRequest(FactorMetricsPlanRequest):
    confirm: str | None = None
    schedule_id: str | None = None


def request_options(req):
    options = dict(req.options)
    for key in ("logical_binding_digest", "source_binding_digest", "cache_generation", "node_id",
                "source_attempt_id", "resumed_from_task_id", "binding_digest", "release_id"):
        value = getattr(req, key)
        if value is not None:
            if options.get(key, value) != value:
                raise HTTPException(409, f"refresh preview: {key}")
            options[key] = value
    return options


def _rows(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]


def _one(sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = _rows(sql, params)
    return rows[0] if rows else None


def _job(job_id: str) -> dict[str, Any] | None:
    return _one(
        """
        SELECT job_id::text, job_type, status, created_at, started_at,
               finished_at AS completed_at, summary
        FROM market.ingestion_jobs
        WHERE job_id::text = %s
          AND COALESCE(summary->>'mode', '') <> 'factor_retry_admission'
          AND COALESCE(summary->>'job_type', '') <> 'factor_retry_admission'
          AND starts_with(COALESCE(NULLIF(summary->>'dataset', ''), job_type), 'factor_metrics_')
        """,
        (job_id,),
    )


@router.post("/plan")
def plan_metrics(req: FactorMetricsPlanRequest) -> dict[str, Any]:
    names = [str(name).strip() for name in (req.factor_names or []) if str(name).strip()]
    if names:
        found = _rows("SELECT factor_name, source, is_available FROM aistock_factor_catalog WHERE factor_name = ANY(%s) ORDER BY factor_name", (names,))
        eligible_count = sum(bool(row.get("is_available")) for row in found)
    else:
        found = _rows("SELECT factor_name, source, is_available FROM aistock_factor_catalog WHERE is_available = TRUE ORDER BY factor_name LIMIT 20")
        count_row = _one("SELECT COUNT(*) AS total FROM aistock_factor_catalog WHERE is_available = TRUE") or {}
        eligible_count = int(count_row.get("total") or 0)
    try:
        options = request_options(req)
        if req.factor_names is not None:
            options["factor_names"] = names
        plan, admission = factor_route(current_plan(options), options, correlation=False, resolver=current_plan)
        cache_preflight = build_official_cache_preflight(
            plan=plan, factor_names=names, eligible_factor_count=eligible_count, options=options, correlation=False,
        )
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    return {
        "ok": True,
        "domain": "factor_metrics",
        "plan_type": "submit_factor_metrics",
        "dataset": req.dataset,
        "requested_factor_count": len(names) if names else "all_available",
        "eligible_factor_count": eligible_count,
        "eligible_preview": strip_forbidden_fields(found[:20]),
        "eligible_preview_count": min(len(found), 20),
        **preview(plan),
        "cache_preflight": cache_preflight,
        "task_admission": admission,
        "node_id": (plan.get("dataset_binding") or {}).get("node_id"),
        **{k: cache_preflight[k] for k in ("logical_binding_digest", "legacy_binding_digest",
                                          "host_runtime_binding", "cache_binding_digest", "cache_generation") if k in cache_preflight},
        "cache_rebuild_required": not cache_preflight["ok"],
        "required_confirmation": SUBMIT_FACTOR_METRICS_CONFIRM,
        "async_job": True,
        "submit_tool": "aistock-factor-metrics/factor_metrics_submit_confirmed",
        "omitted_sections": ["factor_values", "full_universe_rows", "ic_time_series"],
    }


@router.post("/validate-inputs")
def validate_inputs(req: FactorMetricsPlanRequest) -> dict[str, Any]:
    plan = plan_metrics(req)
    blockers: list[str] = []
    admission = plan.get("task_admission")
    if admission and not admission["selected_node_id"]:
        blockers.append("no_verified_execution_node")
    if plan["cache_preflight"].get("existing_job"):
        blockers.append("logical_batch_already_submitted")
    if req.factor_names is not None and not plan["eligible_preview"]:
        blockers.append("no_requested_factors_found")
    return {
        "ok": not blockers,
        "domain": "factor_metrics",
        "blockers": blockers,
        "warnings": list(plan["cache_preflight"].get("blockers") or []),
        "plan": plan,
    }


@router.post("/submit-confirmed")
def submit_confirmed(req: FactorMetricsSubmitRequest) -> dict[str, Any]:
    if req.confirm != SUBMIT_FACTOR_METRICS_CONFIRM:
        raise HTTPException(status_code=400, detail={"error": "confirmation_required", "expected": SUBMIT_FACTOR_METRICS_CONFIRM})
    from backend.services.quantevolver.monthly_factor_plan import require_preview

    options = request_options(req)
    try:
        require_preview(options)
        current_plan(options)
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    if req.factor_names is not None:
        options["factor_names"] = [str(name).strip() for name in req.factor_names if str(name).strip()]
    options["one_shot"] = True
    try:
        job_id = factor_metrics_scheduler.submit_job(req.schedule_id, req.dataset, options, triggered_by="mcp")
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    if isinstance(job_id, dict):
        return job_id
    return {"ok": True, "domain": "factor_metrics", "job_id": str(job_id), "status": "submitted", "confirmation": SUBMIT_FACTOR_METRICS_CONFIRM, "detail_tool": "aistock-factor-metrics/factor_metrics_get_job"}


@router.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    row = _job(job_id)
    if not row:
        raise HTTPException(status_code=404, detail={"error": "job_not_found", "job_id": job_id})
    summary = row.get("summary") or {}
    if isinstance(summary, str):
        summary = json.loads(summary)
    row["summary"] = strip_forbidden_fields(summary)
    return {**frozen_job_identity(row["summary"]), "ok": True, "domain": "factor_metrics", "job": strip_forbidden_fields(row), "omitted_sections": ["dispatch_full_log", "raw_result_payload"]}


@router.get("/results")
def get_result(
    factor_name: str | None = None,
    calc_batch_id: str | None = None,
    eval_window: str | None = None,
    binding_digest: str | None = None,
    cache_generation: str | None = None,
    limit: int | None = Query(None, ge=1),
    offset: int | None = Query(0, ge=0),
) -> dict[str, Any]:
    safe_limit = clamp_limit(limit)
    safe_offset = clamp_offset(offset)
    from backend.services.quantevolver.factor_compute_preflight import (
        inspect_generation, metric_rows, published_versions,
    )

    if binding_digest or cache_generation:
        from backend.services.quantevolver.factor_compute_preflight import resolve_published_version
        if not binding_digest or not cache_generation:
            raise HTTPException(409, "history requires binding and cache generation")
        try:
            root, plan = resolve_published_version(binding_digest, cache_generation)
        except (ValueError, OSError) as exc:
            raise HTTPException(409, "metric_publication_unavailable") from exc
        rows = list(metric_rows(root, {factor_name} if factor_name else None, calc_batch_id, eval_window))
    elif calc_batch_id:
        plan = default_publication(current_plan, {})
        rows = list(metric_rows(next((version for version in published_versions(plan)
                                      if version.parent.name == str(calc_batch_id).replace("-", "")), None),
                                {factor_name} if factor_name else None, calc_batch_id, eval_window))
    else:
        try:
            plan = default_publication(current_plan, {})
            delta = inspect_generation(plan, [factor_name] if factor_name else None)
        except (ValueError, OSError) as exc:
            raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
        names = {delta["names"][key] for key in delta["ready"]}
        from pathlib import Path
        rows = list(metric_rows(Path(delta["root"]) if delta["root"] else None, names, window=eval_window))
    rows.sort(key=lambda row: (row["factor_name"], row["eval_window"]))
    total = len(rows)
    rows = [{k: v for k, v in row.items() if k not in ("monthly_ic_series", "reports")}
            for row in rows[safe_offset:safe_offset + safe_limit]]
    response = summary_envelope(
        domain="factor_metrics.result",
        items=rows,
        total=total,
        limit=safe_limit,
        offset=safe_offset,
        omitted_sections=["ic_time_series", "monthly_ic_rows", "group_return_details", "raw_factor_values"],
        detail_tool="aistock-factor-library/factor_library_get_metric_summary",
        detail_args_hint={"factor_name": factor_name or "<factor_name>"},
    )
    response.update(frozen_job_identity(plan))
    if cache_generation:
        response["cache_generation"] = cache_generation
    elif calc_batch_id:
        response["cache_generation"] = UUID(calc_batch_id).hex if rows else None
    elif delta["root"]:
        response["cache_generation"] = Path(delta["root"]).parent.name
    else:
        response.update(ok=False, status="pending", error_code="metric_publication_unavailable",
                        message="Use the job publication address for an explicit generation")
    return response


@router.get("/compare-versions")
def compare_versions(factor_name: str, limit: int | None = Query(20, ge=1)) -> dict[str, Any]:
    safe_limit = clamp_limit(limit)
    from backend.services.quantevolver.factor_compute_preflight import metric_rows, published_versions

    rows = []
    for root in published_versions(default_publication(current_plan, {})):
        rows.extend(row for row in metric_rows(root, {factor_name}, str(UUID(root.parent.name))))
        if len(rows) >= safe_limit:
            break
    rows = rows[:safe_limit]
    return summary_envelope(domain="factor_metrics.compare_versions", items=rows, total=len(rows), limit=safe_limit, omitted_sections=["full_metric_json", "time_series"])


@router.get("/export-result-ref")
def export_result_ref(factor_name: str | None = None, calc_batch_id: str | None = None) -> dict[str, Any]:
    from backend.services.quantevolver.factor_compute_preflight import published_root, published_versions

    plan = default_publication(current_plan, {})
    root = published_root(plan)
    if calc_batch_id:
        root = next((item for item in published_versions(plan)
                     if item.parent.name == UUID(calc_batch_id).hex), None)
    if root is None:
        return {**frozen_job_identity(plan), "ok": False, "status": "pending", "artifact_ref": None}
    identity = dict(**frozen_job_identity(plan), cache_generation=root.parent.name,
                    factor_name=factor_name, calc_batch_id=calc_batch_id)
    return {**identity, "ok": True, "domain": "factor_metrics.export_ref",
            "artifact_ref": artifact_ref("factor_metrics_result", str(root / "metrics"),
                                         {**identity, "inline": False})}
