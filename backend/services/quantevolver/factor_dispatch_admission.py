"""Transactional admission and durable retry receipts for monthly dispatches."""
import json

from .factor_compute_preflight import lock_compute_submission


def admit_dispatch(cur, data, dispatch_id):
    """Record consumption before dispatch insert, in the same logical-lock transaction."""
    payload = data["config"]["payload"]
    task_type = data["task_type"]
    lock_compute_submission(cur, data["node_id"], payload, data.get("retry_source"),
                            data.get("verified_ancestors"), task_type=task_type)
    insert_job = data.get("_insert_metrics_job")
    if insert_job is not None:
        insert_job(cur, dispatch_id)
    elif task_type == "official_factor_full_compute" and payload.get("resumed_from_task_id"):
        # init describes full-compute scope. Only admission succeeded, so omit the metrics dataset.
        summary = dict(mode="factor_retry_admission", job_type="factor_retry_admission",
                       logical_binding_digest=payload.get("logical_binding_digest"),
                       cache_generation=payload.get("cache_generation"),
                       required_version=(payload.get("zero_base") or {}).get("version"),
                       dispatch_task_id=str(dispatch_id), resumed_from_task_id=str(payload["resumed_from_task_id"]),
                       worker_task_id=payload["task_id"], node_id=data["node_id"])
        cur.execute("""
            INSERT INTO market.ingestion_jobs (job_id, job_type, status, created_at, finished_at, summary)
            VALUES (%s, 'init', 'success', NOW(), NOW(), %s)
        """, (str(dispatch_id), json.dumps(summary)))
