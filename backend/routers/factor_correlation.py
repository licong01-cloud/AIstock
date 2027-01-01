"""Factor correlation facade for MCP access."""

from __future__ import annotations

import json
from typing import Any
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from psycopg2.extras import RealDictCursor

from backend.db.pg_pool import get_conn
from backend.services.quantevolver.factor_compute_preflight import default_publication, factor_route
from backend.services.mcp_payload_budget import artifact_ref, clamp_limit, clamp_offset, strip_forbidden_fields, summary_envelope
from backend.services.quantevolver.correlation_scheduler import CORRELATION_DATASET_PATTERN, correlation_scheduler
from backend.services.quantevolver.factor_compute_preflight import build_official_cache_preflight
from backend.services.quantevolver.monthly_factor_plan import current_plan, preview, frozen_job_identity

from backend.services.quantevolver.correlation_compute_service import matrix_snapshot, query_pairs
from backend.services.quantevolver.factor_compute_preflight import inspect_generation, metric_rows


def matrix_identity(matrix):
    return {k: matrix["metadata"][k] for k in ("binding_digest", "cache_generation", "catalog_digest", "matrix_batch")}


router = APIRouter(prefix="/factor-correlation", tags=["factor-correlation"])
SUBMIT_FACTOR_CORRELATION_CONFIRM = "SUBMIT_FACTOR_CORRELATION"


class FactorCorrelationPlanRequest(BaseModel):
    factor_names: list[str] | None = None
    dataset: str = Field(default="correlation_full", pattern=CORRELATION_DATASET_PATTERN)
    method: str = "spearman_ewma"
    release_id: str | None = None
    binding_digest: str | None = None
    logical_binding_digest: str | None = None
    source_binding_digest: str | None = None
    cache_generation: str | None = None
    node_id: str | None = None
    source_attempt_id: str | None = None
    resumed_from_task_id: str | None = None
    compute_device: str | None = None
    gpu: int | None = None
    GPU: int | None = None
    allow_gpu: bool | None = None
    options: dict[str, Any] = Field(default_factory=dict)

    class Config:
        extra = "forbid"


class FactorCorrelationSubmitRequest(FactorCorrelationPlanRequest):
    confirm: str | None = None
    schedule_id: str | None = None


def request_options(req):
    options = dict(req.options)
    for key in ("logical_binding_digest", "source_binding_digest", "cache_generation", "node_id",
                "source_attempt_id", "resumed_from_task_id", "binding_digest", "release_id", "gpu", "GPU", "allow_gpu", "compute_device"):
        value = getattr(req, key)
        if value is not None:
            if options.get(key, value) != value:
                raise HTTPException(409, f"refresh preview: {key}")
            options[key] = value
    from backend.services.quantevolver.correlation_chunks import device_route
    try:
        options.update(device_route(options))
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    return options


def _rows(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]


def _one(sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = _rows(sql, params)
    return rows[0] if rows else None


@router.post("/plan")
def plan_correlation(req: FactorCorrelationPlanRequest) -> dict[str, Any]:
    names = [str(name).strip() for name in (req.factor_names or []) if str(name).strip()]
    if names:
        found = _rows("SELECT factor_name, source, is_available FROM aistock_factor_catalog WHERE factor_name = ANY(%s) ORDER BY factor_name", (names,))
        count = sum(bool(row.get("is_available")) for row in found)
    else:
        found = _rows("SELECT factor_name, source, is_available FROM aistock_factor_catalog WHERE is_available = TRUE ORDER BY factor_name LIMIT 20")
        count_row = _one("SELECT COUNT(*) AS total FROM aistock_factor_catalog WHERE is_available = TRUE") or {}
        count = int(count_row.get("total") or 0)
    try:
        options = request_options(req)
        plan, admission = factor_route(current_plan(options), options, correlation=True, resolver=current_plan)
        cache_preflight = build_official_cache_preflight(
            plan=plan, factor_names=names, eligible_factor_count=count, options=options, correlation=True,
        )
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    return {
        "ok": True,
        "domain": "factor_correlation",
        "plan_type": "submit_factor_correlation",
        "dataset": req.dataset,
        "method": req.method,
        "eligible_preview": strip_forbidden_fields(found[:20]),
        "eligible_factor_count": count,
        "eligible_factor_count_preview": min(len(found), 20),
        "estimated_pair_count": max(0, count * (count - 1) // 2),
        **preview(plan),
        "cache_preflight": cache_preflight,
        "task_admission": admission,
        "node_id": (plan.get("dataset_binding") or {}).get("node_id"),
        **{k: cache_preflight[k] for k in ("logical_binding_digest", "legacy_binding_digest",
                                          "host_runtime_binding", "cache_binding_digest", "cache_generation") if k in cache_preflight},
        "required_confirmation": SUBMIT_FACTOR_CORRELATION_CONFIRM,
        "async_job": True,
        "matrix_inline_allowed": False,
        "omitted_sections": ["full_correlation_matrix", "factor_value_panel", "daily_pair_correlations"],
    }


@router.post("/validate-inputs")
def validate_inputs(req: FactorCorrelationPlanRequest) -> dict[str, Any]:
    plan = plan_correlation(req)
    blockers: list[str] = []
    admission = plan.get("task_admission")
    if admission and not admission["selected_node_id"]:
        blockers.append("no_verified_execution_node")
    if int(plan["eligible_factor_count"] or 0) < 2:
        blockers.append("at_least_two_factors_required")
    blockers.extend(plan["cache_preflight"].get("blockers") or [])
    return {"ok": not blockers, "domain": "factor_correlation", "blockers": blockers, "plan": plan,
            "existing_job": plan["cache_preflight"].get("existing_job")}


@router.post("/submit-confirmed")
def submit_confirmed(req: FactorCorrelationSubmitRequest) -> dict[str, Any]:
    if req.confirm != SUBMIT_FACTOR_CORRELATION_CONFIRM:
        raise HTTPException(status_code=400, detail={"error": "confirmation_required", "expected": SUBMIT_FACTOR_CORRELATION_CONFIRM})
    from backend.services.quantevolver.monthly_factor_plan import require_preview

    options = request_options(req)
    try:
        require_preview(options)
        current_plan(options)
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    if req.factor_names is not None:
        options["factor_names"] = [str(name).strip() for name in req.factor_names if str(name).strip()]
    options["method"] = req.method
    options["one_shot"] = True
    try:
        job_id = correlation_scheduler.submit_job(req.schedule_id, req.dataset, options, triggered_by="mcp")
    except ValueError as exc:
        raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    if isinstance(job_id, dict):
        return job_id
    return {"ok": True, "domain": "factor_correlation", "job_id": str(job_id), "status": "submitted", "confirmation": SUBMIT_FACTOR_CORRELATION_CONFIRM, "detail_tool": "aistock-factor-correlation/factor_corr_get_job"}


@router.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    row = _one(
        """
        SELECT job_id::text, job_type, status, created_at, started_at,
               finished_at AS completed_at, summary
        FROM market.ingestion_jobs
        WHERE job_id::text = %s
          AND COALESCE(summary->>'mode', '') <> 'factor_retry_admission'
          AND COALESCE(summary->>'job_type', '') <> 'factor_retry_admission'
          AND starts_with(COALESCE(NULLIF(summary->>'dataset', ''), job_type), 'correlation_')
        """,
        (job_id,),
    )
    if not row:
        raise HTTPException(status_code=404, detail={"error": "job_not_found", "job_id": job_id})
    if isinstance(row.get("summary"), str):
        row["summary"] = json.loads(row["summary"])
    row["summary"] = strip_forbidden_fields(row.get("summary") or {})
    return {**frozen_job_identity(row["summary"]), "ok": True, "domain": "factor_correlation", "job": strip_forbidden_fields(row), "omitted_sections": ["full_dispatch_log", "full_matrix"]}


@router.get("/top-pairs")
def get_top_pairs(
    min_abs_corr: float = Query(0.7, ge=0, le=1),
    method: str | None = None,
    limit: int | None = Query(None, ge=1),
    offset: int | None = Query(0, ge=0),
) -> dict[str, Any]:
    matrix = get_matrix_ref()
    if not matrix["artifact_ref"]:
        return {"ok": False, "status": "pending", "items": [], "total": 0}
    safe_limit = clamp_limit(limit)
    safe_offset = clamp_offset(offset)
    predicate = "abs(correlation) >= ?"
    params = [min_abs_corr]
    if method:
        predicate += " AND method = ?"
        params.append(method)
    rows, total = query_pairs(matrix["metadata"], predicate, params, limit=safe_limit, offset=safe_offset)
    return {**matrix_identity(matrix), **summary_envelope(
        domain="factor_correlation.top_pairs",
        items=rows,
        total=total,
        limit=safe_limit,
        offset=safe_offset,
        omitted_sections=["daily_correlations", "full_matrix"],
        detail_tool="aistock-factor-correlation/factor_corr_get_matrix_ref",
        detail_args_hint={"method": method, "as_of_date": "<as_of_date>"},
    )}


@router.get("/clusters")
def get_clusters(min_abs_corr: float = Query(0.7, ge=0, le=1), limit: int | None = Query(None, ge=1)) -> dict[str, Any]:
    matrix = get_matrix_ref()
    if not matrix["artifact_ref"]:
        return {"ok": False, "status": "pending", "items": [], "total": 0}
    safe_limit = clamp_limit(limit)
    pairs, _ = query_pairs(matrix["metadata"], "abs(correlation) >= ?", (min_abs_corr,), limit=safe_limit * 5)
    clusters: dict[str, set[str]] = {}
    for row in pairs:
        anchor = row["factor_a"]
        clusters.setdefault(anchor, set()).update([row["factor_a"], row["factor_b"]])
    items = [{"cluster_id": key, "factor_count": len(values), "factors_preview": sorted(values)[:20]} for key, values in list(clusters.items())[:safe_limit]]
    return {**matrix_identity(matrix), **summary_envelope(domain="factor_correlation.clusters", items=items, total=len(items), limit=safe_limit, omitted_sections=["full_graph", "full_matrix"])}


@router.get("/suggest-replacements")
def suggest_replacements(factor_name: str, max_abs_corr: float = Query(0.4, ge=0, le=1), limit: int | None = Query(None, ge=1)) -> dict[str, Any]:
    matrix = get_matrix_ref()
    if not matrix["artifact_ref"]:
        return {"ok": False, "status": "pending", "items": [], "total": 0}
    safe_limit = clamp_limit(limit)
    meta = matrix["metadata"]
    pairs, _ = query_pairs(meta, "(factor_a = ? OR factor_b = ?) AND abs(correlation) <= ?",
                           (factor_name, factor_name, max_abs_corr))
    measured = {row["factor_b"] if row["factor_a"] == factor_name else row["factor_a"]:
                abs(row["correlation"]) for row in pairs}
    rows = []
    for metric in metric_rows(Path(meta["hdf5_path"]).parents[2], set(measured), window="full"):
        name = metric["factor_name"]
        rows.append(dict(factor_name=name, abs_corr_to_target=measured[name],
                         **{k: metric.get(k) for k in ("rank_ic_mean", "icir", "coverage", "snapshot_date")}))
    rows.sort(key=lambda item: tuple((item[k] is None, -(item[k] or 0)) for k in ("rank_ic_mean", "icir"))
              + (item["factor_name"],))
    total = len(rows)
    rows = rows[:safe_limit]
    return {**matrix_identity(matrix), **summary_envelope(domain="factor_correlation.replacements", items=rows, total=total, limit=safe_limit, omitted_sections=["full_factor_metrics", "factor_values"])}


@router.get("/matrix-ref")
def get_matrix_ref(as_of_date: str | None = None, matrix_batch: str | None = None,
                   binding_digest: str | None = None, cache_generation: str | None = None,
                   catalog_digest: str | None = None) -> dict[str, Any]:
    if binding_digest or cache_generation or catalog_digest:
        from backend.services.quantevolver.correlation_compute_service import archived_matrix
        if not all((binding_digest, cache_generation, catalog_digest, matrix_batch)):
            raise HTTPException(409, "historical matrix requires binding, generation, catalog and batch")
        try:
            row = archived_matrix(binding_digest, cache_generation, catalog_digest, matrix_batch)
        except (ValueError, OSError) as exc:
            raise HTTPException(409, "matrix_publication_unavailable") from exc
        if row and as_of_date and row["as_of_date"] != as_of_date:
            raise HTTPException(409, "historical matrix date mismatch")
        plan = frozen_job_identity(row or dict(binding_digest=binding_digest, cache_generation=cache_generation,
                                                catalog_digest=catalog_digest, matrix_batch=matrix_batch))
    else:
        try:
            plan = default_publication(current_plan, {"as_of_date": as_of_date})
            delta = inspect_generation(plan)
            row = matrix_snapshot(plan, delta, matrix_batch)
            if not row and delta["root"]:
                plan = dict(plan, cache_generation=Path(delta["root"]).parent.name)
        except ValueError as exc:
            raise HTTPException(409, getattr(exc, "detail", str(exc))) from exc
    if not row:
        return {**preview(plan), "status": "pending", "ok": False, "domain": "factor_correlation.matrix_ref",
                "artifact_ref": None, "error_code": "matrix_publication_unavailable",
                "message": "Use the job publication address for an explicit generation", "matrix_inline_allowed": False}
    return {
        **preview(plan),
        "ok": True,
        "domain": "factor_correlation.matrix_ref",
        "matrix_inline_allowed": False,
        **{k: row[k] for k in ("cache_generation", "catalog_digest", "matrix_batch")},
        "metadata": strip_forbidden_fields(row),
        "artifact_ref": artifact_ref("factor_correlation_matrix", row["hdf5_path"],
                                     {k: row[k] for k in ("binding_digest", "cache_generation", "catalog_digest",
                                                         "matrix_batch", "as_of_date", "num_factors")}),
        "omitted_sections": ["full_correlation_matrix"],
    }
