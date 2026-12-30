"""Offline regression checks for QE history, archive and dispatch read paths."""

from __future__ import annotations

import json
from contextlib import nullcontext
from unittest.mock import Mock, patch

from backend.services import dispatch_service as dispatch
from backend.services import rdagent_factor_catalog_sync as catalog
from backend.services import rdagent_results_api_client as results
from backend.services.qe_archive import source_assembler as archive
from backend.services.quantevolver import payload_summary, qe_run_registry
from backend.services.quantevolver.correlation_scheduler import CorrelationScheduler
from backend.services.quantevolver.factor_metrics_scheduler import FactorMetricsScheduler


def _connection(cursor):
    connection = Mock()
    connection.cursor.return_value = nullcontext(cursor)
    return lambda: nullcontext(connection)


def test_history_preserves_first_parent_direct_match_and_task_id_type():
    cursor = Mock()
    evolution = [
        dict(task_id=task, base_experiment_id=base, max_loops=5, current_loop=index,
             task_status="running", loop_status="running", count=1)
        for index, (task, base) in enumerate([("7", "a"), ("7", "b"), ("8", "a")], 1)
    ]
    cursor.fetchall.side_effect = [evolution, [], [dict(parent_experiment_id="multi", status="queued", count=2)]]
    rows = [
        {"experiment_id": "b", "qe_task_id": "7", "custom_params": '{"_qe_run_registration":{}}'},
        {"experiment_id": "child", "qe_task_id": "7"},
        {"experiment_id": "multi", "qe_task_id": "7"},
        {"qe_task_id": 7}, {"qe_task_id": ["7"]}, {"qe_task_id": "8"},
    ]
    projected = qe_run_registry.QERunRegistry(_connection(cursor)).project_history(rows)
    assert cursor.execute.call_count == 3
    assert projected[0]["progress_summary"]["current"] == 2
    assert projected[1]["progress_summary"]["current"] == 1
    assert projected[1]["progress_summary"]["counts"] == {"running": 2}
    assert projected[2]["progress_summary"]["kind"] == "multi_alpha"
    assert all("progress_summary" not in row for row in projected[3:] + rows)


def test_position_dates_include_idle_days_and_trades_outside_the_curve():
    enhanced = {
        "return_curves": {"dates": ["2026-01-02", "2026-01-02", "2026-01-04"]},
        "stock_trades": {
            "A": [{"date": "2026-01-01", "type": "buy"}, {"date": "2026-01-03", "side": "sell"}],
            "B": [{"date": "2026-01-03", "type": "buy"}, {"date": "2026-01-03", "type": "sell"}],
        },
    }
    assert payload_summary._derive_position_counts_from_stock_trades(enhanced) == {
        "position_count_min": 0, "position_count_avg": 0.5, "position_count_max": 1,
        "position_count_p95": 1, "final_stock_count": 0,
    }


def test_dispatch_log_page_preserves_slice_tail_and_missing_source(tmp_path, monkeypatch):
    monkeypatch.setattr(dispatch, "DISPATCH_LOGS_DIR", tmp_path)
    service = dispatch.DispatchService()
    service.get_task = Mock(return_value={"log_tail": "a\r\nb\n"})
    log = tmp_path / "t" / "output.log"
    log.parent.mkdir()
    expected = {"task_id": "t", "lines": ["b"], "total": 2, "offset": 1}
    assert service.get_task_logs_full("t", 1) == {**expected, "source": "db_log_tail"}
    log.write_bytes(b"")
    assert service.get_task_logs_full("t", 1) == expected
    log.write_bytes(b"first\r\n\nbad\xff\rlast")
    lines = ["first", "", "bad\ufffd", "last"]
    for offset, limit in [(0, 1), (1, 2), (2, 9), (6, 2), (0, 0), (-2, 1), (0, -1), (2**70, 1)]:
        assert service.get_task_logs_full("t", offset, limit) == {
            "task_id": "t", "lines": lines[offset:offset + limit], "total": 4, "offset": offset,
        }
    assert service.get_task.call_count == 2


def test_factor_cache_only_parses_selected_nonblank_tail(tmp_path):
    from backend.routers import quantevolver as api

    log = tmp_path / "output.log"
    log.write_bytes(b"x\r\n" * 55 + b"last")
    assert api._load_factor_cache_memory_task_detail({"log_path": str(log)})["recent_log"] == "x\n" * 49 + "last"
    log.write_bytes(b'bad\n {"i": 1} \n\n {"i": 2}\n  \n')
    assert api._load_failed_tail(log, 2) == [{"i": 1}, {"i": 2}]
    assert api._load_failed_tail(log, 3) == []
    assert api._load_failed_tail(log, -1) == [{"i": 1}, {"i": 2}]
    log.write_bytes(b'{"i": 0}\n{"i": 1}')
    assert api._load_failed_tail(log, 0) == [{"i": 0}, {"i": 1}]
    assert api._load_failed_tail(log, 2**70) == [{"i": 0}, {"i": 1}]


def test_node_snapshot_has_one_encoding_for_write_and_comparison(monkeypatch):
    cursor = Mock()
    cursor.fetchone.return_value = None
    monkeypatch.setattr(dispatch, "get_conn", _connection(cursor))
    metrics = {"running_tasks": ["id"], "job": {"progress": 0}}
    encoded = json.dumps(metrics)
    with patch.object(dispatch.json, "dumps", wraps=json.dumps) as dumps:
        assert dispatch.DispatchService().update_node_status("node", "busy", metrics) is False
    assert cursor.execute.call_args.args[1] == ("busy", encoded, "node", "busy", encoded)
    assert dumps.call_count == 1


def test_scheduler_statuses_and_terminal_counts_are_consistent():
    for scheduler in (CorrelationScheduler, FactorMetricsScheduler):
        for remote, local, flag in [
            ("pending", "queued", "pending"), ("queued", "queued", "pending"),
            ("paused", "running", "running"), ("running", "running", "running"),
            ("success", "success", "success"), ("failed", "failed", "failed"),
            ("canceled", "canceled", "failed"), ("unknown", "running", "running"),
        ]:
            assert scheduler._map_dispatch_status(remote) == local
            counts = scheduler._build_counters(local, -2)
            assert counts[flag] == 1 and counts["total"] == 1
            assert counts["done"] == int(flag in {"success", "failed"})
            assert counts["progress"] == (100 if local == "success" else 0)
        assert scheduler._build_counters("running", 106)["progress"] == 100


def test_archive_decodes_loop_metrics_once_and_preserves_pending_priority():
    cursor = Mock()
    columns = ["task_id", "loop_id", "run_ids", "status", "metrics_json"]
    cursor.description = [(key,) for key in columns]
    metrics = '{"IC":0,"ic":null,"Rank_IC":-0.1,"unused":5}'
    cursor.fetchall.side_effect = [
        [("t", "l", ["a", "b", "c"], "completed", metrics)],
        [("a", {"asset_status": "stored"}), ("b", {"readback_pending": True, "asset_status": "b"}),
         ("c", {"readback_pending": True, "asset_status": "c"})],
    ]
    assembler = archive.QEArchiveSourceAssembler(_connection(cursor))
    with patch.object(archive.json, "loads", wraps=json.loads) as loads:
        item, = assembler._list_task_loop_items(["t", " t "])["t"]
    assert item["archive_status"] == "archive_pending" and item["asset_status"] == "b"
    assert item["IC"] == 0 and item["ic"] is None and item["Rank_IC"] == -0.1
    assert "unused" not in item and item["run_ids"] == ["a", "b", "c"]
    assert [call.args[0] for call in loads.call_args_list].count(metrics) == 1


def test_loop_trace_encoding_reused_only_after_success(monkeypatch):
    cursor = Mock(rowcount=1)
    monkeypatch.setattr(catalog, "get_conn", _connection(cursor))
    metrics = {"IC": 0, "label": "指标"}
    data = {"factors": {name: {} for name in ("a", "b", "c")}, "loop_metrics": metrics}
    encoded = json.dumps(metrics, ensure_ascii=False)
    with patch.object(catalog.json, "dumps", side_effect=[ValueError("bad trace"), encoded, encoded]) as dumps:
        result = catalog.sync_factors_from_loop("t", 7, data)
    assert not result.ok and result.inserted == 2 and len(result.errors) == 1
    assert " a " in result.errors[0] and "bad trace" in result.errors[0]
    params = [call.args[1] for call in cursor.execute.call_args_list]
    assert [(row[0], row[11], row[12]) for row in params[:-1]] == [("b", 1, encoded), ("c", 2, encoded)]
    assert params[-1] == (2, "t")
    assert dumps.call_count == 2


def test_stream_download_closes_response_on_http_error_and_partial_read(tmp_path, monkeypatch, caplog):
    from fastapi import HTTPException

    client = results.RDAgentResultsApiClient(base_url="https://example.invalid")
    response = Mock(spec=results.requests.Response, status_code=418)
    response.close.side_effect = [OSError("close failed"), None, None]
    response.raise_for_status.side_effect = results.requests.HTTPError("denied")
    get = Mock(return_value=response)
    monkeypatch.setattr(results.requests, "get", get)
    target = tmp_path / "nested" / "file"
    try:
        client._download_file("/x", target_path=str(target))
    except HTTPException as error:
        assert error.status_code == 418 and "denied" in error.detail
    else:
        raise AssertionError("HTTP error was lost")
    assert not target.exists()
    assert "stream close failed" in caplog.text
    response.raise_for_status.side_effect = None
    response.iter_content.return_value = [b"a", b"", b"b"]
    assert client._download_file("/x", target_path=str(target))
    assert target.read_bytes() == b"ab"
    def interrupted(chunk_size):
        assert chunk_size == 8192
        yield b"partial"
        raise results.requests.Timeout()

    response.iter_content.side_effect = interrupted
    assert client.download_asset_bundle("key", str(target)) is False
    assert target.read_bytes() == b"partial"
    assert get.call_args.kwargs == {"stream": True, "timeout": 60.0}
    assert response.close.call_count == 3
