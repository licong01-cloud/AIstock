from __future__ import annotations

import ast
import asyncio
import json
import sys
from pathlib import Path

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from starlette.background import BackgroundTasks

from backend.routers import quantevolver as router
from backend.services import manual_factor_service as manual_svc
from backend.services.quantevolver.factor_official_evaluation_service import FactorOfficialEvaluationService


def test_manual_factor_workspace_prefers_active_dataset_profile(monkeypatch) -> None:
    monkeypatch.setattr(manual_svc, "FACTOR_WORKSPACE_WSL", "/legacy/r7/factor_data")
    monkeypatch.setattr(
        "backend.services.quantevolver.node_execution.resolve_default_qe_node_id",
        lambda: "wsl2-5080",
    )
    monkeypatch.setattr(
        "backend.services.quantevolver.qe_active_dataset_profile.resolve_active_dataset_node_binding",
        lambda *, node_id: {
            "node_id": node_id,
            "factor_data_dir": "/releases/r8/components/factor_h5_static_candidate_v2",
        },
    )

    assert manual_svc._require_factor_workspace_wsl() == "/releases/r8/components/factor_h5_static_candidate_v2"


def test_manual_factor_workspace_uses_legacy_env_without_active_profile(monkeypatch) -> None:
    monkeypatch.setattr(manual_svc, "FACTOR_WORKSPACE_WSL", "/legacy/factor_data")
    monkeypatch.setattr(
        "backend.services.quantevolver.node_execution.resolve_default_qe_node_id",
        lambda: "wsl2-5080",
    )
    monkeypatch.setattr(
        "backend.services.quantevolver.qe_active_dataset_profile.resolve_active_dataset_node_binding",
        lambda *, node_id: None,
    )

    assert manual_svc._require_factor_workspace_wsl() == "/legacy/factor_data"


def test_official_evaluation_prefers_active_profile_paths(monkeypatch) -> None:
    captured = {}

    class _ForbiddenComposer:
        def _fetch_workspace_config(self, node_id=None):
            raise AssertionError("legacy workspace config must not be read while an active profile exists")

    class _FakeFullComputeDispatch:
        def __init__(self, dispatch_service=None):
            pass

        def submit(self, **kwargs):
            captured.update(kwargs)
            return {"ok": True, "status": "running", "task_id": "r8-task"}

    monkeypatch.setattr(
        "backend.services.quantevolver.config_composer.ConfigComposer",
        lambda: _ForbiddenComposer(),
    )
    monkeypatch.setattr(
        "backend.services.quantevolver.qe_active_dataset_profile.resolve_active_dataset_node_binding",
        lambda *, node_id: {
            "node_id": node_id,
            "factor_data_dir": "/releases/r8/components/factor_h5_static_candidate_v2",
            "qlib_data_path": "/releases/r8/components/daily_bin_candidate",
            "generation": "20260918-v11",
            "profile_sha256": "r8-profile-sha",
        },
    )
    monkeypatch.setattr(
        "backend.services.quantevolver.official_factor_full_compute_dispatch_service.OfficialFactorFullComputeDispatchService",
        _FakeFullComputeDispatch,
    )

    service = FactorOfficialEvaluationService.__new__(FactorOfficialEvaluationService)
    service._dispatch_service = object()
    result = service.compute(
        factor_names=["Alpha_Test"],
        start_date="2018-08-01",
        end_date="2026-08-31",
    )

    assert result["success"] is True
    assert captured["factor_data_dir"] == "/releases/r8/components/factor_h5_static_candidate_v2"
    assert captured["qlib_bin_path"] == "/releases/r8/components/daily_bin_candidate"
    assert captured["universe_key"] == "aistock_equity_pit_canonical_v2"
    assert captured["node_id"] == "wsl2-5080"
    assert result["active_profile_generation"] == "20260918-v11"
    assert result["active_profile_sha256"] == "r8-profile-sha"
    assert result["universe_key"] == "aistock_equity_pit_canonical_v2"


def test_official_full_compute_dispatch_preserves_explicit_universe_key(monkeypatch) -> None:
    from backend.services.quantevolver import factor_compute_preflight
    monkeypatch.setattr(factor_compute_preflight, "active_compute", lambda plan, payload: None)
    monkeypatch.setattr(factor_compute_preflight, "batch_inputs", lambda opts: {
        **opts, "backtest_end": opts["end_date"], "universe_key": "aistock_equity_pit_canonical_v2", "monthly_binding": {"dataset_binding": {}},
    })
    from backend.services.quantevolver.official_factor_full_compute_dispatch_service import (
        OfficialFactorFullComputeDispatchService,
    )

    captured = {}

    class _FakeDispatchService:
        async def create_and_submit_task(self, payload):
            captured.update(payload)
            return {"task_id": "official-r8", "status": "queued"}

    result = OfficialFactorFullComputeDispatchService(_FakeDispatchService()).submit(
        factor_names=["factor_a"],
        factor_data_dir="/releases/r8/components/factor_h5_static_candidate_v2",
        qlib_bin_path="/releases/r8/components/daily_bin_candidate",
        start_date="2018-08-01",
        end_date="2026-08-31",
        universe_key="aistock_equity_pit_canonical_v2",
    )

    assert result["ok"] is True
    assert captured["payload"]["universe_key"] == "aistock_equity_pit_canonical_v2"


def test_official_full_compute_binds_explicit_profile_paths_once(monkeypatch) -> None:
    from backend.services.quantevolver import (
        official_factor_full_compute_dispatch_service as service_mod,
    )

    captured = {}
    frozen = {
        "profile_sha256": "a" * 64,
        "cutoff": "2026-08-31",
    }

    class _FakeDispatchService:
        async def create_and_submit_task(self, payload):
            captured.update(payload)
            return {"task_id": "official-r8", "status": "queued"}

    monkeypatch.setattr(
        service_mod,
        "freeze_explicit_dataset_task_binding",
        lambda **_kwargs: frozen,
    )
    monkeypatch.setattr(
        service_mod,
        "frozen_dataset_environment",
        lambda _binding: {
            "RDAGENT_FACTOR_DATA_WSL": "/releases/r8/components/factor_h5_static_candidate_v2",
            "QE_QLIB_DATA_PATH": "/releases/r8/components/daily_bin_candidate",
        },
    )

    result = service_mod.OfficialFactorFullComputeDispatchService(
        _FakeDispatchService()
    ).submit(
        factor_names=["factor_a"],
        factor_data_dir=None,
        start_date="2018-08-01",
        end_date="2026-08-31",
        dataset_profile_path="X:/profiles/r8.json",
        expected_profile_sha256="a" * 64,
    )

    assert captured["dataset_binding"] is frozen
    assert captured["payload"]["factor_data_dir"].endswith(
        "/factor_h5_static_candidate_v2"
    )
    assert captured["payload"]["qlib_bin_path"].endswith("/daily_bin_candidate")
    assert captured["payload"]["universe_key"] == "aistock_equity_pit_canonical_v2"
    assert result["payload"]["dataset_profile_sha256"] == "a" * 64


def test_cache_status_sort_keeps_numeric_scores_comparable():
    rows = [
        {"factor_name": "missing", "cache_status": "no_cache"},
        {"factor_name": "covered", "cache_status": "ok", "cache_coverage_status": "covered"},
        {"factor_name": "partial", "cache_status": "partial", "cache_coverage_status": "partial"},
    ]

    sorted_rows = router._sort_factor_cache_rows(rows, sort_field="cache_status", sort_order="desc")

    assert [row["factor_name"] for row in sorted_rows] == ["covered", "partial", "missing"]


def test_factor_cache_delete_refuses_while_dispatch_task_is_running(monkeypatch):
    monkeypatch.setattr(
        router,
        "_list_factor_cache_dispatch_tasks",
        lambda: ([{"task_id": "active-task", "status": "running"}], None),
    )

    with pytest.raises(HTTPException, match="cache deletion refused") as exc_info:
        router.factor_cache_clear_all()

    assert exc_info.value.status_code == 409


def test_factor_cache_status_reads_worker_progress_receipt(monkeypatch, tmp_path):
    monkeypatch.setattr(router, "FACTOR_CACHE_ROOT", tmp_path)
    checkpoints = tmp_path / "checkpoints"
    checkpoints.mkdir()
    (checkpoints / "worker-task.progress.json").write_text(
        json.dumps({
            "schema_version": "official_factor_compute_progress_v1",
            "task_id": "worker-task",
            "total_factors": 10,
            "completed_count": 4,
            "success_count": 4,
            "failed_count": 0,
        }),
        encoding="utf-8",
    )

    progress = router._load_official_factor_live_progress({"dispatch_payload": {"task_id": "worker-task"}})

    assert progress["completed_count"] == 4


class _FactorCodeConn:
    def __init__(self, row):
        self.row = row
        self.cur = type("Cur", (), {})()
        self.cur.description = [
            ("factor_name",),
            ("source",),
            ("transformation_status",),
            ("last_transformation_at",),
            ("qe_code_path",),
            ("asset_path",),
        ]
        self.cur.fetchone = lambda: self.row
        self.cur.execute = lambda *args, **kwargs: None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        conn = self

        class _CursorCM:
            def __enter__(self):
                return conn.cur

            def __exit__(self, exc_type, exc, tb):
                return False

        return _CursorCM()


class _FakeComposer:
    def _get_experiment_record(self, experiment_id):
        return {"node_id": "node-a"}

    def _fetch_workspace_config(self, node_id=None):
        return {"factor_data_dir": "/mnt/f/factor_data", "qlib_data_path": "/mnt/f/qlib_bin"}


class _NoopCursor:
    rowcount = 1

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, *args, **kwargs):
        return None


class _NoopConn:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return _NoopCursor()

    def commit(self):
        return None


def test_factor_cache_compute_submits_official_dispatch(monkeypatch):
    captured = {}

    class _FakeDispatchService:
        def submit(self, **kwargs):
            captured.update(kwargs)
            return {
                "ok": True,
                "status": "running",
                "task_id": "official_factor_full_test",
                "dispatch_task_id": "official_factor_full_test",
                "remote_task_id": "remote-1",
                "node_id": kwargs.get("node_id"),
                "payload": {
                    "batch_size": kwargs.get("batch_size"),
                    "cache_source": "official_offline_backtest_factor_data",
                    "code_source": "code_text",
                },
                "cache_root": "rdagent_assets/factor_values",
            }

    monkeypatch.setattr(router, "_invalidate_cache_meta", lambda *args, **kwargs: None)
    monkeypatch.setattr("backend.services.quantevolver.config_composer.ConfigComposer", _FakeComposer)
    monkeypatch.setattr(
        "backend.services.quantevolver.official_factor_full_compute_dispatch_service.OfficialFactorFullComputeDispatchService",
        lambda: _FakeDispatchService(),
    )

    req = router.FactorCacheComputeRequest(
        binding_digest="a" * 64, release_id="preview",
        factor_names=["factor_a", "factor_b"],
        experiment_id="exp-1",
        start_date="2018-08-01",
        end_date="2026-04-30",
        workers=4,
        force=True,
    )
    result = router.factor_cache_compute(req, BackgroundTasks())

    assert result["ok"] is True
    assert result["dispatch_task_id"] == "official_factor_full_test"
    assert result["cache_source"] == "official_offline_backtest_factor_data"
    assert result["code_source"] == "code_text"
    assert captured["factor_names"] == ["factor_a", "factor_b"]
    # Empty inputs delegate both paths to the same active consumer in submit().
    assert not captured["factor_data_dir"]
    assert captured["qlib_bin_path"] is None
    assert captured["start_date"] == "2018-08-01"
    assert captured["end_date"] == "2026-04-30"
    assert captured["node_id"] == "node-a"
    assert captured["include_disabled"] is False
    assert captured["batch_size"] == 16
    assert "official_factor_full_test" in router._active_cache_tasks


def test_official_full_compute_custom_dispatch_uses_legacy_wsl_runner(monkeypatch):
    from backend.services import dispatch_service as dispatch_mod

    captured = {}

    class _FakeClient:
        def __init__(self, base_url):
            captured["base_url"] = base_url

        async def create_task(self, payload):
            captured["scheduler_payload"] = payload
            return {"task": {"id": "remote-1"}}

    svc = dispatch_mod.DispatchService()
    monkeypatch.setattr(dispatch_mod, "ComputeNodeClient", _FakeClient)
    monkeypatch.setattr(dispatch_mod, "get_conn", lambda: _NoopConn())
    monkeypatch.setattr(
        dispatch_mod,
        "_freeze_dispatch_dataset_binding",
        lambda **_kwargs: None,
    )
    def _fake_insert_task(data):
        captured["insert_task"] = data
        return {"task_id": "local-1"}

    monkeypatch.setattr(svc, "_insert_task", _fake_insert_task)
    monkeypatch.setattr(svc, "_add_event", lambda *args, **kwargs: captured.setdefault("events", []).append((args, kwargs)))
    monkeypatch.setattr(svc, "_update_task_fields", lambda *args, **kwargs: captured.setdefault("updates", []).append((args, kwargs)))
    monkeypatch.setattr(svc, "_start_collector", lambda *args, **kwargs: captured.setdefault("collector", args))

    result = asyncio.run(
        svc._create_custom_task(
            {
                "task_name": "official-factor-full-smoke",
                "task_type": "official_factor_full_compute",
                "payload": {
                    "factor_names": ["Alpha_Test"],
                    "start_date": "2018-08-01",
                    "end_date": "2026-04-30",
                    "cache_source": "official_offline_backtest_factor_data",
                },
            },
            {"node_id": "wsl2-5080", "api_base_url": "http://127.0.0.1:9000"},
        )
    )

    assert result["status"] == "running"
    assert captured["insert_task"]["task_type"] == "official_factor_full_compute"
    scheduler_payload = captured["scheduler_payload"]
    assert scheduler_payload["task_type"] == "official_evaluation"
    assert scheduler_payload["payload"]["handler_task_type"] == "official_factor_full_compute"
    assert scheduler_payload["payload"]["task_type"] == "official_factor_full_compute"
    assert scheduler_payload["payload"]["cache_source"] == "official_offline_backtest_factor_data"


def test_official_evaluation_wsl_runner_delegates_full_compute_payload(monkeypatch, tmp_path, capsys):
    from backend.scripts import run_official_evaluation_wsl as runner

    payload = {
        "handler_task_type": "official_factor_full_compute",
        "factor_names": ["Alpha_Test"],
        "start_date": "2018-08-01",
        "end_date": "2026-04-30",
    }
    payload_path = tmp_path / "payload.json"
    payload_path.write_text(json.dumps(payload), encoding="utf-8")
    captured = {}

    class _FakeFullCompute:
        def compute(self, data):
            captured["payload"] = data
            return {"success": True, "status": "success", "cache_source": "official_offline_backtest_factor_data"}

    class _LegacyEvaluationShouldNotRun:
        def __init__(self):
            raise AssertionError("official_factor_full_compute payload must not use legacy local evaluation")

    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda operation: None)
    from backend.services.quantevolver import official_factor_batch_compute_service as batch

    monkeypatch.setattr(runner.wsl_custom_compute, "enter", lambda payload: None)
    monkeypatch.setattr(batch, "OfficialFactorBatchComputeService", lambda: _FakeFullCompute())
    monkeypatch.setattr(sys, "argv", [str(Path(runner.__file__)), str(payload_path)])

    assert runner.main() == 0
    emitted = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert emitted["type"] == "result"
    assert emitted["data"]["success"] is True
    assert captured["payload"] == payload


@pytest.mark.parametrize(
    "script_name",
    [
        "run_correlation_compute_wsl.py",
        "run_official_evaluation_wsl.py",
        "run_official_factor_full_compute_wsl.py",
    ],
)
def test_wsl_factor_runners_never_override_explicit_task_environment(script_name: str) -> None:
    script_path = Path(__file__).resolve().parents[3] / "backend" / "scripts" / script_name
    tree = ast.parse(script_path.read_text(encoding="utf-8"))
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "load_dotenv"
    ]

    assert len(calls) == 1
    override = next((item.value for item in calls[0].keywords if item.arg == "override"), None)
    assert isinstance(override, ast.Constant)
    assert override.value is False


def test_factor_metrics_scheduler_submits_official_full_compute_dispatch(monkeypatch):
    from backend.services.quantevolver import factor_metrics_scheduler as scheduler_mod

    captured = {}

    class _FakeDispatchService:
        async def create_and_submit_task(self, data):
            captured["dispatch"] = data
            return {"task_id": "dispatch-factor-metrics", "status": "failed"}

    monkeypatch.setattr(scheduler_mod, "DispatchService", lambda: _FakeDispatchService())
    monkeypatch.setattr(scheduler_mod, "get_conn", lambda: _NoopConn())
    monkeypatch.setattr("backend.services.quantevolver.config_composer.ConfigComposer", _FakeComposer)

    monkeypatch.setattr("backend.services.quantevolver.factor_compute_preflight.batch_inputs", lambda opts, **kwargs: {
        **opts, "definitions": {}, "monthly_binding": {
            "dataset_binding": {}, "backtest_end": opts["end_date"], "start_date": opts["start_date"],
            "factor_data_dir": "/mnt/f/factor_data", "qlib_bin_path": "/mnt/f/qlib_bin",
        },
    })
    monkeypatch.setattr("backend.services.quantevolver.factor_compute_preflight.active_compute", lambda plan, payload: None)
    scheduler = scheduler_mod.FactorMetricsScheduler()
    try:
        job_id = scheduler.submit_job(
            None,
            "factor_metrics_compute",
            {
                "factor_names": ["factor_a"],
                "include_disabled": True,
                "start_date": "2018-08-01",
                "end_date": "2026-04-30",
                "workers": 2,
                "timeout_per_factor": 900,
                "node_id": "node-a",
                "universe_key": "aistock_equity_pit_canonical_v2",
            },
            triggered_by="manual",
        )
    finally:
        scheduler.shutdown(wait=False)

    assert str(job_id)
    dispatch = captured["dispatch"]
    assert dispatch["task_type"] == "official_factor_full_compute"
    assert dispatch["task_name"].startswith("official_factor_full_compute_2026-04-30_")
    payload = dispatch["payload"]
    assert payload["task_type"] == "official_factor_full_compute"
    assert payload["handler_task_type"] == "official_factor_full_compute"
    assert payload["factor_names"] == ["factor_a"]
    assert payload["factor_data_dir"] == "/mnt/f/factor_data"
    assert payload["qlib_bin_path"] == "/mnt/f/qlib_bin"
    assert payload["start_date"] == "2018-08-01"
    assert payload["end_date"] == "2026-04-30"
    assert payload["include_disabled"] is True
    assert payload["workers"] == 2
    assert payload["max_workers"] == 2
    assert payload["batch_size"] == 8
    assert payload["universe_key"] == "aistock_equity_pit_canonical_v2"
    assert payload["cache_source"] == "official_offline_backtest_factor_data"


def test_factor_job_status_queries_use_finished_at(monkeypatch):
    from backend.routers import factor_correlation, factor_metrics

    captured: list[str] = []

    def _capture(sql, _params=()):
        captured.append(sql)
        return []

    monkeypatch.setattr(factor_metrics, "_rows", _capture)
    monkeypatch.setattr(factor_correlation, "_rows", _capture)

    assert factor_metrics._job("job-1") is None
    with pytest.raises(HTTPException) as exc_info:
        factor_correlation.get_job("job-2")

    assert exc_info.value.status_code == 404
    assert len(captured) == 2
    assert all("finished_at AS completed_at" in sql for sql in captured)
    assert all(" started_at, completed_at" not in sql for sql in captured)


def test_factor_cache_compute_explicit_factors_can_include_disabled(monkeypatch):
    captured = {}

    class _FakeDispatchService:
        def submit(self, **kwargs):
            captured.update(kwargs)
            return {
                "ok": True,
                "status": "running",
                "task_id": "official_factor_full_disabled",
                "dispatch_task_id": "official_factor_full_disabled",
                "payload": {
                    "batch_size": kwargs.get("batch_size"),
                    "include_disabled": kwargs.get("include_disabled"),
                },
                "cache_root": "rdagent_assets/factor_values",
            }

    monkeypatch.setattr(router, "_invalidate_cache_meta", lambda *args, **kwargs: None)
    monkeypatch.setattr("backend.services.quantevolver.config_composer.ConfigComposer", _FakeComposer)
    monkeypatch.setattr(
        "backend.services.quantevolver.official_factor_full_compute_dispatch_service.OfficialFactorFullComputeDispatchService",
        lambda: _FakeDispatchService(),
    )

    req = router.FactorCacheComputeRequest(
        binding_digest="a" * 64, release_id="preview",
        factor_names=["disabled_factor"],
        include_disabled=True,
        start_date="2018-08-01",
        end_date="2026-04-30",
    )
    result = router.factor_cache_compute(req, BackgroundTasks())

    assert result["ok"] is True
    assert result["include_disabled"] is True
    assert captured["include_disabled"] is True
    assert router._active_cache_tasks["official_factor_full_disabled"]["include_disabled"] is True


def test_factor_cache_compute_blocks_legacy_resume(monkeypatch):
    monkeypatch.setattr("backend.services.quantevolver.config_composer.ConfigComposer", _FakeComposer)

    with pytest.raises(ValidationError) as exc:
        router.FactorCacheComputeRequest(
            start_date="2018-08-01",
            end_date="2026-04-30",
            resume_task_id="legacy",
        )

    assert "resume_task_id" in str(exc.value)
    assert "Extra inputs are not permitted" in str(exc.value)


def test_factor_cache_retry_failed_submits_only_persisted_retry_subset(monkeypatch):
    captured = {}

    class _EligibilityCursor:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params):
            captured["eligibility_query"] = (sql, params)

        def fetchall(self):
            return [("factor_b",), ("factor_c",)]

    class _EligibilityConn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def cursor(self):
            return _EligibilityCursor()

    class _FakeDispatchService:
        def submit(self, **kwargs):
            captured["dispatch"] = kwargs
            return {
                "ok": True,
                "status": "queued",
                "task_id": "retry-dispatch-1",
                "dispatch_task_id": "retry-dispatch-1",
                "remote_task_id": "remote-retry-1",
                "payload": {"batch_size": kwargs["batch_size"]},
            }

    failed_task = {
        "task_id": "dispatch-failed-1",
        "status": "failed",
        "node_id": "wsl2-5080",
        "dispatch_payload": {
            "monthly_binding": {"release_id": "frozen-original"},
            "task_id": "worker-failed-1",
            "factor_data_dir": "/home/lc999/data/factor_data",
            "qlib_bin_path": "/home/lc999/data/qlib_bin",
            "start_date": "2018-08-01",
            "end_date": "2026-06-30",
            "timeout_per_factor": 1800,
            "include_disabled": False,
        },
    }
    router._active_cache_tasks.clear()
    monkeypatch.setattr(router, "_load_factor_cache_dispatch_task_detail", lambda *args, **kwargs: failed_task)
    monkeypatch.setattr(
        router,
        "_load_official_factor_checkpoint",
        lambda task: {"retry_factor_names": ["factor_b", "factor_c", "factor_b"]},
    )
    monkeypatch.setattr(router, "get_conn", lambda: _EligibilityConn())
    monkeypatch.setattr(router, "_invalidate_cache_meta", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "backend.services.quantevolver.official_factor_full_compute_dispatch_service.OfficialFactorFullComputeDispatchService",
        lambda: _FakeDispatchService(),
    )

    result = router.factor_cache_retry_failed("dispatch-failed-1", router.FactorCacheRetryFailedRequest(workers=1))

    assert result["ok"] is True
    assert result["resumed_from_task_id"] == "dispatch-failed-1"
    assert result["recovery_source"] == "checkpoint"
    assert result["retry_factor_count"] == 2
    assert captured["dispatch"]["resume_payload"]["monthly_binding"] == {"release_id": "frozen-original"}
    assert captured["dispatch"]["factor_names"] == ["factor_b", "factor_c"]
    assert captured["dispatch"]["workers"] == 1
    assert captured["dispatch"]["force"] is False
    assert captured["dispatch"]["resumed_from_task_id"] == "dispatch-failed-1"
    assert captured["dispatch"]["start_date"] == "2018-08-01"
    assert captured["dispatch"]["end_date"] == "2026-06-30"
    assert router._active_cache_tasks["retry-dispatch-1"]["factor_count"] == 2


def test_factor_cache_retry_failed_refuses_to_guess_failed_subset(monkeypatch):
    failed_task = {"task_id": "dispatch-failed-2", "status": "failed", "dispatch_payload": {}}
    monkeypatch.setattr(router, "_load_factor_cache_dispatch_task_detail", lambda *args, **kwargs: failed_task)
    monkeypatch.setattr(router, "_retry_factor_names_from_terminal_task", lambda task: ([], "unavailable"))

    with pytest.raises(router.HTTPException) as exc:
        router.factor_cache_retry_failed("dispatch-failed-2", router.FactorCacheRetryFailedRequest())

    assert exc.value.status_code == 409
    assert "persisted retry_factor_names" in str(exc.value.detail)


def test_factor_cache_status_removes_terminal_in_memory_task(monkeypatch):
    router._active_cache_tasks.clear()
    router._active_cache_tasks["dispatch-terminal-1"] = {
        "task_id": "dispatch-terminal-1",
        "dispatch_task_id": "dispatch-terminal-1",
        "status": "running",
    }
    monkeypatch.setattr(
        router,
        "_load_factor_cache_dispatch_task_detail",
        lambda *args, **kwargs: {"task_id": "dispatch-terminal-1", "status": "failed"},
    )

    result = router.factor_cache_compute_status("dispatch-terminal-1")

    assert result["status"] == "failed"
    assert "dispatch-terminal-1" not in router._active_cache_tasks


def test_factor_cache_status_recovers_official_dispatch_after_restart(monkeypatch):
    class _FakeDispatchService:
        def __init__(self):
            self.progress_read = False

        def get_task(self, task_id):
            return {
                "task_id": task_id,
                "task_name": "official_factor_full_compute_2026-04-30",
                "task_type": "official_factor_full_compute",
                "node_id": "wsl2-5080",
                "remote_task_id": "268",
                "status": "running",
                "created_at": "2026-06-21T02:53:22+08:00",
                "started_at": "2026-06-21T02:53:22+08:00",
                "config": {
                    "task_type": "official_factor_full_compute",
                    "payload": {
                        "factor_names": [],
                        "factor_data_dir": "/mnt/f/factor_data",
                        "qlib_bin_path": "/home/lc999/data/qlib_bin",
                        "start_date": "2018-08-01",
                        "end_date": "2026-04-30",
                        "window_train_start": "2018-08-01",
                        "window_backtest_end": "2026-04-30",
                        "workers": 4,
                        "batch_size": 16,
                        "cache_source": "official_offline_backtest_factor_data",
                        "code_source": "code_text",
                    },
                },
            }

        def get_node_client(self, node_id):
            svc = self

            class _FakeClient:
                async def get_task_progress(self, remote_task_id):
                    svc.progress_read = True
                    return {"status": "running", "progress_pct": 42, "log_tail": "remote-tail"}

            return _FakeClient()

        def get_task_logs_full(self, task_id, offset=0, limit=1000):
            return {"lines": ["line-a", "line-b"]}

    router._active_cache_tasks.clear()
    fake = _FakeDispatchService()
    monkeypatch.setattr(router, "_get_dispatch_service", lambda: fake)

    result = router.factor_cache_compute_status("dispatch-task-1")

    assert fake.progress_read is True
    assert result["task_id"] == "dispatch-task-1"
    assert result["dispatch_task_id"] == "dispatch-task-1"
    assert result["remote_task_id"] == "268"
    assert result["node_id"] == "wsl2-5080"
    assert result["status"] == "running"
    assert result["remote_status"] == "running"
    assert result["progress_pct"] == 42
    assert result["status_source"] == "dispatch_persistent"
    assert result["window_train_start"] == "2018-08-01"
    assert result["window_backtest_end"] == "2026-04-30"
    assert result["factor_data_dir"] == "/mnt/f/factor_data"
    assert result["qlib_bin_path"] == "/home/lc999/data/qlib_bin"
    assert result["cache_source"] == "official_offline_backtest_factor_data"
    assert result["code_source"] == "code_text"
    assert result["factor_count"] == "all_enabled_code_text"
    assert result["recent_log"] == "line-a\nline-b"


def test_factor_cache_status_ignores_non_official_dispatch_task(monkeypatch):
    class _FakeDispatchService:
        def get_task(self, task_id):
            return {"task_id": task_id, "task_type": "fin_factor", "status": "running"}

    router._active_cache_tasks.clear()
    monkeypatch.setattr(router, "_get_dispatch_service", lambda: _FakeDispatchService())

    with pytest.raises(router.HTTPException) as exc:
        router.factor_cache_compute_status("legacy-task")

    assert exc.value.status_code == 404


def test_factor_cache_active_tasks_merges_dispatch_after_restart(monkeypatch):
    class _FakeDispatchService:
        def list_tasks(self, **kwargs):
            assert kwargs["task_type"] == "official_factor_full_compute"
            return [
                {
                    "task_id": "persisted-1",
                    "task_type": "official_factor_full_compute",
                    "node_id": "wsl2-5080",
                    "remote_task_id": "268",
                    "status": "failed",
                    "started_at": "2026-06-21T02:53:22+08:00",
                    "finished_at": "2026-06-21T03:12:32+08:00",
                    "error_message": "memory_gate_failed",
                    "config": {
                        "payload": {
                            "workers": 4,
                            "batch_size": 16,
                            "start_date": "2018-08-01",
                            "end_date": "2026-04-30",
                            "cache_source": "official_offline_backtest_factor_data",
                            "code_source": "code_text",
                        }
                    },
                }
            ]

    router._active_cache_tasks.clear()
    router._active_cache_tasks["memory-1"] = {
        "task_id": "memory-1",
        "status": "running",
        "started_at": "2026-06-21T04:00:00+08:00",
    }
    monkeypatch.setattr(router, "_get_dispatch_service", lambda: _FakeDispatchService())

    result = router.factor_cache_active_tasks()
    tasks = result["tasks"]
    task_ids = [task["task_id"] for task in tasks]

    assert result["ok"] is True
    assert task_ids[:2] == ["memory-1", "persisted-1"]
    persisted = next(task for task in tasks if task["task_id"] == "persisted-1")
    assert persisted["status"] == "failed"
    assert persisted["remote_task_id"] == "268"
    assert persisted["error"] == "memory_gate_failed"
    assert persisted["window_train_start"] == "2018-08-01"
    assert persisted["window_backtest_end"] == "2026-04-30"


def test_factor_cache_active_tasks_reports_dispatch_listing_error(monkeypatch):
    class _BrokenDispatchService:
        def list_tasks(self, **kwargs):
            raise RuntimeError("dispatch db unavailable")

    router._active_cache_tasks.clear()
    router._active_cache_tasks["memory-1"] = {"task_id": "memory-1", "status": "running"}
    monkeypatch.setattr(router, "_get_dispatch_service", lambda: _BrokenDispatchService())

    result = router.factor_cache_active_tasks()

    assert result["ok"] is True
    assert result["tasks"] == [{"task_id": "memory-1", "status": "running"}]
    assert result["dispatch_task_source"] == "unavailable"
    assert result["dispatch_error"] == "dispatch db unavailable"


def test_factor_list_clears_stale_cache_task_selection():
    source = Path("frontend/src/app/quantevolver/components/FactorList.tsx").read_text(encoding="utf-8")

    assert "!tasks.some((task: CacheTask) => task.task_id === selectedCacheTaskId)" in source
    assert "setSelectedCacheTask(null)" in source
    assert "r.status === 404" in source
    assert "setSelectedCacheTaskId(current => current === taskId ? null : current)" in source
    assert "dispatch/WSL 状态同步异常" in source


def test_factor_list_exposes_explicit_failed_subset_resume_action():
    source = Path("frontend/src/app/quantevolver/components/FactorList.tsx").read_text(encoding="utf-8")

    assert "retryFailedCacheTask" in source
    assert "/factor-cache/compute-status/${encodeURIComponent(task.task_id)}/retry-failed" in source
    assert 'selectedCacheTask.status === "failed"' in source
    assert "严格续算失败因子" in source


def test_official_evaluation_compute_forwards_to_full_compute_without_data_snapshot(monkeypatch):
    import asyncio

    captured = {}

    class _FakeOfficialEvaluationService:
        def compute(self, **kwargs):
            captured.update(kwargs)
            return {
                "ok": True,
                "success": True,
                "task_type": "official_factor_full_compute",
                "task_id": "official_factor_full_route",
                "cache_source": "official_offline_backtest_factor_data",
            }

    monkeypatch.setattr(
        "backend.services.quantevolver.factor_official_evaluation_service.FactorOfficialEvaluationService",
        lambda: _FakeOfficialEvaluationService(),
    )

    req = router.OfficialEvaluationComputeRequest(
        factor_names=["factor_a"],
        start_date="2018-08-01",
        end_date="2026-04-30",
        max_workers=2,
        force=True,
    )
    result = asyncio.run(router.official_evaluation_compute(req))

    assert result["task_type"] == "official_factor_full_compute"
    assert captured["factor_names"] == ["factor_a"]
    assert captured["data_date"] == "2026-04-30"
    assert captured["start_date"] == "2018-08-01"
    assert captured["end_date"] == "2026-04-30"
    assert captured["max_workers"] == 2
    assert captured["force"] is True


def test_factor_list_metric_buttons_submit_official_cache_compute():
    source = Path("frontend/src/app/quantevolver/components/FactorList.tsx").read_text(encoding="utf-8")
    batch_metrics = source[source.index("async function batchFetchMetrics"):source.index("async function batchAnalyze")]
    task_metrics = source[source.index("async function computeSelectedTasksMetrics"):source.index("async function analyzeSelectedTasksFactors")]

    assert "/factor-cache/compute" in source
    assert "submitOfficialFullCompute" in batch_metrics
    assert "submitOfficialFullCompute" in task_metrics
    assert "include_disabled: includeDisabled" in source
    assert "official-evaluation/compute" not in batch_metrics
    assert "official-evaluation/compute" not in task_metrics
    assert "activeSnapshot" not in batch_metrics
    assert "activeSnapshot" not in task_metrics


def test_factor_list_exposes_selected_or_full_compute_without_duplicate_force_action():
    source = Path("frontend/src/app/quantevolver/components/FactorList.tsx").read_text(encoding="utf-8")

    assert "全量计算独立指标并刷新官方缓存" in source
    assert "计算选中因子 (" in source
    assert "生成/更新官方共用缓存" not in source
    assert "强制重算官方缓存" not in source
    assert "triggerCacheCompute(undefined, true)" not in source
    assert "`${API}/factor-metrics/plan`" in source
    assert "确认提交正式计算任务？" in source
    assert "不会先清空整个缓存" in source


def test_factor_list_shows_single_official_cache_timestamp_column():
    source = Path("frontend/src/app/quantevolver/components/FactorList.tsx").read_text(encoding="utf-8")

    assert "\u5b98\u65b9\u66f4\u65b0\u65f6\u95f4" in source
    assert "\u6307\u6807\u8ba1\u7b97{getSortIndicator" not in source
    assert "\u7f13\u5b58\u5f00\u59cb{getSortIndicator" not in source
    assert "\u7f13\u5b58\u7ed3\u675f{getSortIndicator" not in source
    assert "\u7f13\u5b58\u8ba1\u7b97{getSortIndicator" not in source
    assert "\u5b98\u65b9\u7f13\u5b58\u8282\u70b9" in source
    assert "WSL\u7f13\u5b58" not in source
    compute_panel = Path("frontend/src/app/quantevolver/factor-correlation/components/ComputePanel.tsx").read_text(encoding="utf-8")
    assert "\u5168\u91cf\u8ba1\u7b97" not in compute_panel
    assert "\u5168\u91cf\u91cd\u7b97\u76f8\u5173\u6027" in compute_panel


def test_factor_transformation_status_exposes_non_official_fields(monkeypatch):
    class _FakeTransformationService:
        def get_factor_transformation_status(self, **kwargs):
            return {
                "ok": True,
                "total": 1,
                "items": [
                    {
                        "factor_name": "factor_a",
                        "source": "rdagent_task_sync",
                        "has_realtime_code": 1,
                        "qe_code_path": "rdagent_assets/qe_factors/factor_a.py",
                        "has_original_code": True,
                    }
                ],
            }

    monkeypatch.setattr(
        "backend.services.quantevolver.factor_transformation_service.FactorTransformationService",
        lambda: _FakeTransformationService(),
    )

    result = router.get_factor_transformation_status()
    item = result["items"][0]

    assert item["has_non_official_code"] is True
    assert item["non_official_code_path"] == "rdagent_assets/qe_factors/factor_a.py"
    assert "has_realtime_code" not in item
    assert "qe_code_path" not in item


def test_factor_transformation_code_endpoint_exposes_non_official_fields(monkeypatch, tmp_path):
    transformed = tmp_path / "factor_a_live.py"
    original = tmp_path / "factor_a_original.py"
    transformed.write_text("LIVE_CODE = 1", encoding="utf-8")
    original.write_text("OFFICIAL_CODE = 1", encoding="utf-8")
    row = (
        "factor_a",
        "rdagent_task_sync",
        "SUCCESS",
        None,
        str(transformed),
        str(original),
    )
    monkeypatch.setattr(router, "get_conn", lambda: _FactorCodeConn(row))

    result = router.get_factor_non_official_code("factor_a")
    factor = result["factor"]

    assert result["ok"] is True
    assert factor["non_official_code_path"] == str(transformed)
    assert factor["transformed_code_text"] == "LIVE_CODE = 1"
    assert factor["code_text"] == "OFFICIAL_CODE = 1"
    assert "qe_code_path" not in factor
    assert "realtime_code_text" not in factor

