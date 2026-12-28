from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock

from backend.services.quantevolver import correlation_scheduler as scheduler_module
from backend.services.quantevolver.correlation_scheduler import CorrelationScheduler


def test_submit_uses_schema_valid_job_type_and_keeps_dataset_identity(monkeypatch) -> None:
    connection = MagicMock()
    connection.__enter__.return_value = connection
    cursor = connection.cursor.return_value.__enter__.return_value
    scheduler = CorrelationScheduler()
    dispatch = MagicMock()
    dispatch.create_and_submit_task = AsyncMock(
        return_value={"task_id": "dispatch-rejected", "status": "failed"}
    )
    scheduler._dispatch_service = dispatch

    monkeypatch.setattr(scheduler_module, "get_conn", lambda: connection)
    monkeypatch.setattr(scheduler, "_resolve_factor_names", lambda *_args: ["factor_a"])
    monkeypatch.setattr(scheduler, "_update_job_status", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scheduler, "_update_schedule_status", lambda *_args, **_kwargs: None)

    from backend.services.quantevolver import factor_compute_preflight
    monkeypatch.setattr(factor_compute_preflight, "batch_inputs", lambda *args, **kwargs: {
        "factor_names": ["factor_a", "factor_b"], "monthly_binding": {"dataset_binding": {}}, "cache_generation": "cache", "catalog_digest": "catalog",
        "as_of_date": "2024-03-28", "data_date": "2024-03-28",
    })
    scheduler.submit_job(
        schedule_id=None,
        dataset="correlation_full",
        options={"factor_names": ["factor_a"], "node_id": "node-1",
                 "resources": {"budget": {"GPU": 0}}},
    )

    connection.commit.assert_called_once_with()
    cursor.execute.assert_called_once()
    insert_sql, insert_params = cursor.execute.call_args.args
    assert "INSERT INTO market.ingestion_jobs" in insert_sql
    assert insert_params[1] == "init"
    summary = json.loads(insert_params[2])
    assert summary["job_type"] == "init"
    assert summary["dataset"] == "correlation_full"
    dispatch_request = dispatch.create_and_submit_task.await_args.args[0]
    assert dispatch_request["task_type"] == "correlation_compute"
    assert dispatch_request["payload"]["compute_device"] == "cpu"
    assert {"GPU": 0} in dispatch_request["payload"]["device_constraints"]
    assert dispatch_request["payload"]["gpu"] == 0
    assert dispatch_request["payload"]["allow_gpu"] is False
    assert dispatch_request["payload"]["factor_names"] == ["factor_a", "factor_b"]
    assert dispatch_request["payload"]["as_of_date"] == dispatch_request["payload"]["data_date"] == "2024-03-28"
    assert dispatch_request["dataset_binding"] == dispatch_request["payload"]["monthly_binding"]["dataset_binding"]
