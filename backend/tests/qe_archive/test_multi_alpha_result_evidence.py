from __future__ import annotations

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from io import BytesIO
from threading import Barrier
from uuid import uuid4
from zipfile import ZipFile


from backend.services.qe_archive.archive_service import QEArchiveService
from backend.services.qe_archive.event_capture import QEArchiveEventCapture
from backend.services.qe_archive.ingest_history import record_ingest_history
from backend.services.qe_archive.source_assembler import QEArchiveSourceAssembler
from backend.services.qe_archive.worker_service import QEArchiveWorkerService
from backend.services.qe_archive.models import canonical_json_dumps, sha256_json, to_record_dict
from backend.services.qe_archive.payload_extractor import QEArchivePayloadExtractor
from backend.services.qe_archive.realtime_ingestion import QEArchiveRealtimeIngestion
from backend.services.qe_archive.repository import QEArchiveRepository
from backend.services.qe_archive.semantic_identity import IDENTITY_PARAM, IDENTITY_SCHEMA, decide_duplicate, parse_identity
from backend.services.qe_archive.verified_readback import (
    HUB_ARCHIVE_SCHEMA,
    HubArchiveExportError,
    export_hub_readback,
    assemble_hub_delivery,
    verify_committed_archive,
)
from backend.services.qe_archive.worker_service import _archive_report_to_worker_result
from backend.services.quantevolver.qe_run_registry import QE_RUN_REGISTRATION_PARAM, QERunRegistry, QERunRegistryError

from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from backend.services.multi_alpha.combine_backtest import (
    ingest_enhanced_metrics, parse_request, persisted_backtest_config_for,
)
from backend.services.qe_archive.multi_alpha_result_evidence import (
    load_selected_baseline_evidence, require_archive_preview,
)
from backend.services.qe_archive.handlers.multi_alpha_combine_archive_handler import MultiAlphaCombineArchiveHandler


@pytest.fixture
def sealed_baseline(tmp_path):
    request = parse_request({
        "roster": [{"leg_id": "AF", "seed_run_ids": ["s42", "s2024", "s2026"]}],
        "weighting_schemes": [], "walk_forward": {"enabled": False},
        "prediction_task_selection": {"include_baseline": True, "include_loo": False, "baseline_only": True},
        "oos_start": "2026-04-01", "oos_end": "2026-04-02",
        "backtest_config": {"node_id": "wsl2-5080"},
    })
    raw = {"absolute_returns": {"cagr": -.1, "max_drawdown": -.2, "sharpe": -.3}}
    path = tmp_path / "qlib_results_enhanced.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    metrics = ingest_enhanced_metrics(path)
    metrics.update(prediction_store_manifest=None, pred_persisted=False)
    manifest = {
        "run_id": "macb_1", "child_id": "c1", "attempt_id": "a1", "node_id": "wsl2-5080",
        "qe_task_id": "remote1", "qe_loop_id": "Loop1", "artifact_manifest_hash": "published",
        "raw_result_file": path.name, "raw_result_hash": sha256_json(raw), "metrics_hash": sha256_json(metrics),
        "result_window": {"effective_start": "2026-04-01", "effective_end": "2026-04-02", "trading_date_count": 2},
        "prediction_store_manifest": None,
    }
    manifest["prediction_window"] = deepcopy(manifest["result_window"])
    manifest["manifest_hash"] = sha256_json(manifest)
    (tmp_path / "result_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    source = {"run": {"id": "macb_1", "status": "succeeded", "roster_hash": "fixture",
                       "roster_json": [{"leg_id": "AF", "seed_run_ids": []}],
                       "backtest_config_json": persisted_backtest_config_for(request),
                       "oos_start": request.oos_start, "oos_end": request.oos_end},
              "scheme_results": [],
              "children": [{"child_id": "c1", "run_id": "macb_1", "child_kind": "baseline",
                            "child_key": "baseline:AF", "status": "succeeded", "selected_attempt_id": "a1"}],
              "attempts": [{"attempt_id": "a1", "child_id": "c1", "run_id": "macb_1", "node_id": "wsl2-5080",
                            "qe_task_id": "remote1", "qe_loop_id": "Loop1", "status": "succeeded",
                            "result_manifest_json": manifest, "result_manifest_hash": sha256_json(manifest)}]}
    artifacts = SimpleNamespace(workspace=tmp_path, artifact_manifest={"manifest_hash": "published"})
    adapter = SimpleNamespace(load_published_artifacts=lambda **_: artifacts,
                              load_collected_metrics=lambda _: ingest_enhanced_metrics(path))
    return source, adapter, tmp_path


def test_real_hash_only_manifest_yields_negative_metrics_without_mutating_identity(sealed_baseline):
    source, adapter, _ = sealed_baseline
    before = deepcopy(source)
    evidence = load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)
    assert evidence["metrics"]["cagr"] == -.1
    assert evidence["metrics"]["sharpe"] == -.3
    assert evidence["new_fit_predict_backtest"] == 0
    assert source == before


@pytest.mark.parametrize("mutation,reason", [
    (lambda s: s["children"][0].update(selected_attempt_id="missing"), "selected_attempt_missing"),
    (lambda s: s["children"].append(deepcopy(s["children"][0])), "exact_single_child"),
    (lambda s: s["attempts"][0].update(status="failed"), "remote_attempt_mismatch"),
    (lambda s: s["attempts"][0].update(result_manifest_hash="bad"), "manifest_hash_mismatch"),
    (lambda s: s["children"][0].update(run_id="other"), "child_identity_mismatch"),
])
def test_rejects_wrong_selected_attempt_and_frozen_identity(sealed_baseline, mutation, reason):
    source, adapter, _ = sealed_baseline
    mutation(source)
    with pytest.raises(ValueError, match=reason):
        load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)


@pytest.mark.parametrize("name", ["qlib_results_enhanced.json", "result_manifest.json"])
def test_missing_sealed_file_never_falls_back(sealed_baseline, name):
    source, adapter, directory = sealed_baseline
    (directory / name).unlink()
    with pytest.raises(FileNotFoundError):
        load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)


def test_changed_raw_result_is_not_accepted(sealed_baseline):
    source, adapter, directory = sealed_baseline
    (directory / "qlib_results_enhanced.json").write_text('{"absolute_returns":{"cagr":9}}', encoding="utf-8")
    with pytest.raises(ValueError, match="raw_result_hash_mismatch"):
        load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)


def test_changed_metric_reader_is_not_accepted(sealed_baseline):
    source, adapter, _ = sealed_baseline
    adapter.load_collected_metrics = lambda _: {"cagr": 9}
    with pytest.raises(ValueError, match="metrics_hash_mismatch"):
        load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)


def test_shortened_window_is_not_accepted_even_when_manifest_is_resealed(sealed_baseline):
    source, adapter, directory = sealed_baseline
    manifest = source["attempts"][0]["result_manifest_json"]
    manifest["result_window"]["effective_end"] = "2026-04-01"
    manifest["manifest_hash"] = sha256_json({k: v for k, v in manifest.items() if k != "manifest_hash"})
    source["attempts"][0]["result_manifest_hash"] = sha256_json(manifest)
    (directory / "result_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="frozen_window_mismatch"):
        load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)


@pytest.mark.parametrize("report", [
    {"run_id": "r", "dry_run": True, "written": False, "skipped_reason": "qe_lifecycle_no_evaluable_result"},
    {"run_id": "other", "dry_run": True, "written": False},
    {"run_id": "r", "dry_run": False, "written": True},
])
def test_successful_http_payload_is_not_sufficient_for_preview(report):
    with pytest.raises(ValueError):
        require_archive_preview(report, "r")


def test_eligible_preview_makes_no_write():
    require_archive_preview({"run_id": "r", "dry_run": True, "written": False}, "r")


def test_handler_uses_verified_baseline_and_retains_evidence(sealed_baseline, monkeypatch):
    source, adapter, _ = sealed_baseline
    before = deepcopy(source)
    writes = []
    repository = SimpleNamespace(fetch_multi_alpha_combine_run=lambda _: source,
                                 archive_multi_alpha_bundle=lambda **kw: writes.append(kw) or {"rows_upserted": 1})
    handler = MultiAlphaCombineArchiveHandler(repository=repository,
        baseline_evidence_loader=lambda s: load_selected_baseline_evidence(s, adapter_factory=lambda: adapter))
    bundle = SimpleNamespace(archive_run={}, run_header={}, run_source={"metadata": {}}, legs=[],
                             leg_sources=[], schemes=[], loo=[], recovery_children=[], recovery_attempts=[],
                             stats={"run_id": "macb_1"})
    monkeypatch.setattr(handler, "build_bundle", lambda _: bundle)
    assert handler.archive_run("macb_1", dry_run=True)["written"] is False
    assert writes == []
    assert handler.archive_run("macb_1", dry_run=False)["written"] is True
    evidence = writes[0]["run_source"]["metadata"]["selected_baseline_result"]
    assert evidence["metrics"]["cagr"] == -.1 and evidence["attempt_id"] == "a1"
    assert writes[0]["schemes"] == [] and source == before


def test_zero_returns_remain_evaluable(sealed_baseline):
    from backend.services.qe_archive.asset_lifecycle import classify_qe_result, QEValueClass
    source, adapter, directory = sealed_baseline
    raw = {"absolute_returns": {"cagr": 0, "max_drawdown": 0, "sharpe": 0}}
    (directory / "qlib_results_enhanced.json").write_text(json.dumps(raw), encoding="utf-8")
    metrics = ingest_enhanced_metrics(directory / "qlib_results_enhanced.json")
    metrics.update(prediction_store_manifest=None, pred_persisted=False)
    manifest = source["attempts"][0]["result_manifest_json"]
    manifest.update(raw_result_hash=sha256_json(raw), metrics_hash=sha256_json(metrics))
    manifest["manifest_hash"] = sha256_json({k: v for k, v in manifest.items() if k != "manifest_hash"})
    source["attempts"][0]["result_manifest_hash"] = sha256_json(manifest)
    (directory / "result_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    evidence = load_selected_baseline_evidence(source, adapter_factory=lambda: adapter)
    assert evidence["metrics"]["cagr"] == 0
    assert classify_qe_result({"status": "succeeded", "metrics": evidence["metrics"]}).value_class != QEValueClass.X


def test_prediction_metadata_numbers_do_not_make_empty_financial_metrics_evaluable(sealed_baseline):
    source, _, _ = sealed_baseline
    repository = SimpleNamespace(fetch_multi_alpha_combine_run=lambda _: source)
    handler = MultiAlphaCombineArchiveHandler(repository=repository, baseline_evidence_loader=lambda _: {
        "attempt_id": "a1", "metrics": {"cagr": None, "sharpe": None, "max_drawdown": None,
            "calmar": None, "prediction_store_manifest": {"row_count": 10000}}})
    assert handler.archive_run("macb_1")["skipped_reason"] == "qe_lifecycle_no_evaluable_result"


@pytest.mark.parametrize("policy", ["SKIP", "smoke"])
def test_existing_exclusion_does_not_read_baseline_artifacts(sealed_baseline, policy):
    source, _, _ = sealed_baseline
    if policy == "SKIP":
        source["run"]["backtest_config_json"]["archive_policy"] = "SKIP"
    else:
        source["run"]["backtest_config_json"]["purpose"] = "smoke"
    def forbidden(_):
        raise AssertionError("excluded run must not load assets")
    repository = SimpleNamespace(fetch_multi_alpha_combine_run=lambda _: source)
    handler = MultiAlphaCombineArchiveHandler(repository=repository, baseline_evidence_loader=forbidden)
    assert handler.archive_run("macb_1")["skipped_reason"]


# Regression coverage for terminal archive readback.
@pytest.mark.parametrize(
    "result",
    [
        {"run_id": None, "quality": {"passed": True}},
        {"run_id": "run-1", "stats": {"written": False}, "quality": {"passed": True}},
        {"run_id": "run-1", "stats": {"written": True}},
        {"run_id": "run-1", "stats": {"written": True}, "quality": {"passed": False}},
        {
            "run_id": "run-1",
            "stats": {"written": True},
            "quality": {"passed": True, "archive_state": "ENQUEUED_ONLY"},
        },
    ],
)
def test_worker_does_not_complete_without_verified_readback(result):
    outcome = _archive_report_to_worker_result({"results": [result]})

    assert not outcome.success
    assert outcome.error


def test_worker_accepts_a_verified_negative_result():
    outcome = _archive_report_to_worker_result(
        {
            "results": [
                {
                    "run_id": "run-1",
                    "stats": {"written": True},
                    "quality": {"passed": True, "archive_state": "ARCHIVED_VERIFIED"},
                    "metrics": {"annualized_return": -0.13},
                }
            ]
        }
    )

    assert outcome.success
    assert outcome.run_id == "run-1"

def test_realtime_provenance_gap_stays_pending_instead_of_recording_a_policy_skip(monkeypatch):
    class Assembler:
        def assemble_experiment_payload(self, experiment_id):
            return {
                "source_system": "qe",
                "source_id": experiment_id,
                "status": "completed",
                "config": {"factor_list": []},
                "metrics": {"annualized_return": 0.13},
            }

    class Capture:
        def enqueue_experiment_completed_result(self, **kwargs):
            assert kwargs["archive_policy"] == "AUTO"
            assert kwargs["payload"]["_qe_asset_lifecycle"]["reason_code"] == "qe_lifecycle_identity_incomplete"
            return {"inserted": True, "event_id": "existing-payload"}

    def unexpected_skip(*args, **kwargs):
        pytest.fail("missing evidence was recorded as a policy skip")

    monkeypatch.setattr("backend.services.qe_archive.realtime_ingestion.record_policy_skip", unexpected_skip)
    monkeypatch.setattr("backend.services.qe_archive.realtime_ingestion.record_ingest_history", lambda **kwargs: None)
    result = QEArchiveRealtimeIngestion(
        assembler=Assembler(), event_capture=Capture(), enabled=True, mode="outbox"
    ).archive_experiment_completed(experiment_id="incomplete")
    assert result["queued"]
    assert not result["archived"]


@pytest.mark.parametrize("terminal", ["failed", "interrupted", "skipped"])
def test_queued_terminal_keeps_realtime_outbox_ownership(terminal):
    attempts = []

    class Source:
        def assemble_experiment_payload(self, experiment_id):
            return {"source_system": "qe", "source_id": experiment_id, "experiment_id": experiment_id,
                    "status": terminal, "hub_archive_evidence": {"result": {"reason": "frozen"}}}

    class Sink:
        def enqueue_experiment_completed_result(self, **kwargs):
            attempts.append(kwargs)
            return {"inserted": False, "event_id": "existing", "duplicate": True}

    delivery = QEArchiveRealtimeIngestion(assembler=Source(), event_capture=Sink(), service=object(),
                                          enabled=True, mode="outbox")
    reply = delivery.archive_experiment_completed(experiment_id="retry-only")
    assert reply["archived"] is False and reply["duplicate"]
    assert attempts[0]["archive_policy"] == "AUTO"
    assert attempts[0]["payload"]["status"] == terminal


def _completed_payload(source_id):
    return {
        "source_system": "qe_native_research",
        "source_id": source_id,
        "experiment_id": source_id,
        "task_id": "fixture-native-account",
        "status": "completed",
        "model_type": "LGBModel",
        "config": {
            "factor_list": ["alpha_b", "alpha_a"],
            "model": {"model_id": "LGBModel"},
            "data_split": {"backtest_start": "2025-01-02", "backtest_end": "2025-01-31"},
        },
        "metrics": {"annualized_return": -0.13, "max_drawdown": -0.08},
        "enhanced_metrics": {"summary": {"trading_days": 20}},
    }


def _readback_for_test(extracted):
    return {
        "logical_experiment_id": extracted.run.logical_experiment_id,
        "status": extracted.run.status,
        "research_valid": extracted.run.research_valid,
        "archived_at": datetime.now(timezone.utc),
        "config_capture_complete": extracted.config.config_capture_complete,
        "config_sha256": extracted.config.config_sha256,
        "canonical_config": extracted.config.canonical_config,
        "factor_list": extracted.config.factor_list,
        "factor_count": extracted.run.factor_count,
        "metrics": [to_record_dict(metric) for metric in extracted.metrics],
        "raw_payloads": [
            {**to_record_dict(raw), "payload_sha256": sha256_json(raw.payload_json)}
            for raw in extracted.raw_payloads
        ],
    }


@pytest.mark.parametrize(
    ("contaminate", "error"),
    [
        (lambda seen: seen.update(config_sha256="0" * 64), "ARCHIVE_CONFIG_IDENTITY_MISMATCH"),
        (lambda seen: seen["metrics"][0].update(value_num=0.13), "ARCHIVE_METRICS_MISMATCH"),
        (lambda seen: seen["raw_payloads"][0]["payload_json"].update(status="failed"), "ARCHIVE_ORIGINAL_PAYLOAD_MISMATCH"),
        (lambda seen: seen.update(archived_at=None), "ARCHIVE_COMMIT_TIMESTAMP_MISSING"),
        (lambda seen: seen.update(config_capture_complete=False), "ARCHIVE_CONFIGURATION_INCOMPLETE"),
    ],
)
def test_committed_archive_rejects_a_changed_result(contaminate, error):
    expected = QEArchivePayloadExtractor().extract(_completed_payload("complete-native"))
    assert expected.config.config_capture_complete
    observed = deepcopy(_readback_for_test(expected))
    assert verify_committed_archive(expected, observed)["archive_state"] == "ARCHIVED_VERIFIED"

    contaminate(observed)

    checked = verify_committed_archive(expected, observed)
    assert checked["archive_state"] == "ARCHIVE_PENDING"
    assert error in checked["failures"]



def _add_hub_result(payload, factor_names, *, suffix=""):
    identity = _locked_identity(factor_names[0])
    identity["factor_list"] = factor_names
    identity["factor_versions"] = {
        name: {"mechanism": "test-transform", "version": "test-version"} for name in factor_names
    }
    payload["config"]["runtime_flags"] = {IDENTITY_PARAM: identity}
    payload["external_job_id"] = payload["source_id"]
    binding = {
        "node_id": "isolated-native-node",
        "stage": "RUNNING",
        "node_revision": 3,
        "attempt_id": "isolated-native-attempt" + suffix,
        "job_id": "isolated-native-job" + suffix,
    }
    source = {
        "task_id": payload["task_id"],
        "attempt_id": binding["attempt_id"],
        "job_id": binding["job_id"],
        "external_job_id": payload["external_job_id"],
        "source_system": payload["source_system"],
        "source_type": "experiment_completion",
        "source_id": payload["source_id"],
        "source_sub_id": None,
    }
    check = {
        "state": "DISTINCT",
        "identity_sha256": parse_identity(identity).experiment_sha256,
        "factor_list": factor_names,
        "missing_identity": [],
        "differences": [],
    }
    proof = {
        "type": "EXPERIMENT_DUPLICATE_CHECK",
        "schema_version": HUB_ARCHIVE_SCHEMA,
        "state": check["state"],
        "identity_sha256": check["identity_sha256"],
        "factor_list": factor_names,
    }
    payload["hub_archive_evidence"] = {
        "result": {
            "type": "EXPERIMENT_RESULT",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "node_id": binding["node_id"],
            "stage": binding["stage"],
            "node_revision": binding["node_revision"],
            "source": source,
            "state": "SUCCEEDED",
            "metrics": payload["metrics"],
        },
        "duplicate_check": check,
        "warehouse": {**proof, "channel": "WAREHOUSE"},
        "in_flight": {**proof, "channel": "IN_FLIGHT"},
    }
    return binding


def _verify_with_hub_pr42(export, directory, repo_path):
    pinned_commit = "f664a20bbedb56b7da3aa59e26a6cc56aeff7148"
    checkout = directory / "pinned-hub"
    checkout.mkdir()
    archive = subprocess.check_output(
        ["git", "-C", repo_path, "archive", "--format=zip", pinned_commit, "backend"], timeout=20
    )
    with ZipFile(BytesIO(archive)) as tracked_files:
        tracked_files.extractall(checkout)
    isolated_runtime = directory / "runtime"
    objects_dir = isolated_runtime / "evidence" / "objects"
    objects_dir.mkdir(parents=True)
    for ref, body in export["objects"].items():
        raw = canonical_json_dumps(body).encode("utf-8")
        assert sha256_json(body) == ref
        (objects_dir / f"{ref}.json").write_bytes(raw)

    isolated_check = """
import json
import sys
from backend.models import ExperimentArchiveDeliveryRequest
from backend.review_and_delivery import _verify_archive_result, _verify_archive_readback, record_experiment_archive

data = json.load(sys.stdin)
request = ExperimentArchiveDeliveryRequest.model_validate(data)
run = data["experiment_runs"][0]
receipt = data["archive_readback"][0]
node = {"node_id": "isolated-native-node"}
attempt = {"stage": request.stage, "node_revision": request.node_revision}
_verify_archive_result(node, attempt, run)
verified = _verify_archive_readback(run, receipt)
assert verified["metrics"]["annualized_return"] == -0.13
try:
    _verify_archive_readback(run, {**receipt, "archive_state": "ENQUEUED_ONLY"})
except Exception as exc:
    assert str(exc) == "ARCHIVE_ENQUEUED_ONLY"
else:
    raise AssertionError("Hub accepted an enqueued-only receipt")
try:
    duplicate = request.model_copy(update={"archive_readback": [request.archive_readback[0]] * 2})
    record_experiment_archive(node["node_id"], duplicate)
except Exception as exc:
    assert str(exc) == "ARCHIVE_JOB_MAPPING_CONFLICT"
else:
    raise AssertionError("Hub accepted a duplicate readback to substitute another job")
try:
    _verify_archive_readback(run, {**receipt, "readback_sha256": "0" * 64})
except Exception as exc:
    assert str(exc) == "ARCHIVE_EVIDENCE_UNVERIFIED"
else:
    raise AssertionError("Hub accepted a mismatched content digest")

# Exercise the pinned delivery gate against an isolated evidence ledger.
# The in-memory view contains the Hub tables only and cannot dispatch.
import sqlite3
from backend.review_and_delivery import archive_delivery_status_on_conn
connection = sqlite3.connect(":memory:")
connection.row_factory = sqlite3.Row
connection.executescript('''
CREATE TABLE research_trees(tree_id,tree_kind);
INSERT INTO research_trees VALUES ('test','RESEARCH');
CREATE TABLE dispatch_attempts(attempt_id,node_id,target_role,stage,node_revision);
CREATE TABLE node_progress_reports(node_id,attempt_id,job_ids_json);
CREATE TABLE dispatch_events(event_id INTEGER PRIMARY KEY,node_id,event_type,payload_json);
''')
node.update(tree_id="test", contract={}, metrics={}, workflow_version=2, status="RUNNING")
connection.execute("INSERT INTO dispatch_attempts VALUES (?,?,?,?,?)",
                   (request.attempt_id,node["node_id"],"executor",request.stage,request.node_revision))
connection.execute("INSERT INTO node_progress_reports VALUES (?,?,?)",
                   (node["node_id"],request.attempt_id,json.dumps([receipt["job_id"],"absent-job"])))
def gate():
    return archive_delivery_status_on_conn(connection, node, {"experiment_output":"NO_EXPERIMENT_OUTPUT"})
assert gate()["state"] == "ARCHIVE_PENDING"
for kind, body in [("EXPERIMENT_ARCHIVE_DECLARED", data), ("EXPERIMENT_ARCHIVE_READBACK", verified)]:
    connection.execute("INSERT INTO dispatch_events(node_id,event_type,payload_json) VALUES (?,?,?)",
                       (node["node_id"],kind,json.dumps(body)))
assert gate()["missing_job_ids"] == ["absent-job"]
connection.execute("UPDATE node_progress_reports SET job_ids_json=?", (json.dumps([receipt["job_id"]]),))
assert gate()["state"] == ("ARCHIVED_VERIFIED" if run["state"] == "SUCCEEDED" else "ARCHIVED_NON_SUCCESS")
connection.execute("UPDATE dispatch_attempts SET node_revision=node_revision+1")
assert gate()["state"] == "ARCHIVE_PENDING"
connection.close()
"""
    env = {
        **os.environ,
        "AISTOCK_HUB_RUNTIME_DIR": str(isolated_runtime),
        "AISTOCK_HUB_DISABLE_EXTERNAL_DISPATCH": "1",
        "AISTOCK_HUB_MOBILE_ENABLED": "0",
        "PYTHONPATH": str(checkout),
        "PYTHONIOENCODING": "utf-8",
    }
    process = subprocess.run(
        [sys.executable, "-c", isolated_check],
        input=json.dumps({key: value for key, value in export.items() if key != "objects"}),
        cwd=checkout,
        env=env,
        encoding="utf-8",
        capture_output=True,
        check=False,
        timeout=20,
    )
    assert process.returncode == 0, process.stderr


@pytest.mark.parametrize("status, state, archive_state", [
    ("completed", "SUCCEEDED", "ARCHIVED_VERIFIED"),
    ("failed", "FAILED", "FAILED_ARCHIVED"),
    ("interrupted", "FAILED", "FAILED_ARCHIVED"),
    ("cancelled", "FAILED", "FAILED_ARCHIVED"),
    ("canceled", "FAILED", "FAILED_ARCHIVED"),
    ("timeout", "FAILED", "FAILED_ARCHIVED"),
    ("skipped", "SKIPPED", "SKIPPED_ARCHIVED"),
])
def test_postgres_worker_readback_uses_the_exact_native_source(
    dev_conn_provider, tmp_path, monkeypatch, status, state, archive_state,
):
    source_id = f"qe-archive-verify-dev-{uuid4().hex}"

    @contextmanager
    def committed_connection():
        with dev_conn_provider() as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database()")
                assert cur.fetchone() == ("aistock_dev",)
                assert conn.info.port == 5433
            yield conn

    repository = QEArchiveRepository(connection_provider=committed_connection)
    service = QEArchiveService(repository=repository, resource_phase_service=object())
    payload = _completed_payload(source_id)
    payload["status"] = status
    if status != "completed":
        payload["research_valid"] = False
    binding = _add_hub_result(payload, payload["config"]["factor_list"])
    payload["hub_archive_evidence"]["result"]["state"] = state
    if status != "completed":
        payload["hub_archive_evidence"]["result"]["reason"] = "DEV terminal test event"
    preview = service.process_payload(payload)
    assert preview.extracted.config.config_capture_complete
    assert repository.get_committed_run_readback(preview.extracted.source) is None

    history_id = None
    try:
        def disconnect(*args, **kwargs):
            raise ConnectionError("test interruption before archive commit")

        if status != "completed":
            event = service.process_payload(payload, dry_run=False)
            assert event.stats["archive_state"] == archive_state
            assert not event.stats["written"]
            assert repository.get_committed_run_readback(preview.extracted.source) is None
            replay = service.process_payload(payload, dry_run=False)
            assert replay.stats["record_id"] == event.stats["record_id"]
            with pytest.raises(ValueError, match="ARCHIVE_TERMINAL_EVIDENCE_MISSING"):
                service.process_payload({**payload, "metrics": {"annualized_return": 1}}, dry_run=False)
            late = deepcopy(payload)
            late["hub_archive_evidence"]["result"]["reason"] = "changed reason"
            with pytest.raises(ValueError, match="ARCHIVE_VERIFIED_RESULT_CONFLICT"):
                service.process_payload(late, dry_run=False)
            event_source = replace(preview.extracted.source, run_id=event.stats["record_id"])
            export = export_hub_readback(repository, event_source, environment="DEV", **binding)
            assert export["archive_readback"][0]["archive_state"] == archive_state
            if repo_path := os.environ.get("AISTOCK_HUB_ARCHIVE_COMPAT_REPO"):
                _verify_with_hub_pr42(export, tmp_path, repo_path)
            return
        with monkeypatch.context() as cut:
            cut.setattr(QEArchiveRepository, "replace_raw_payloads", disconnect)
            with pytest.raises(ConnectionError, match="test interruption"):
                service.process_payload(payload, dry_run=False)
        assert repository.get_committed_run_readback(preview.extracted.source) is None

        first = service.process_payload(payload, dry_run=False)
        second = service.process_payload(payload, dry_run=False)
        assert first.run_id == second.run_id == preview.run_id
        committed = repository.get_committed_run_readback(second.extracted.source)
        verification = verify_committed_archive(second.extracted, committed)
        assert verification["archive_state"] == archive_state
        history_id = record_ingest_history(
            source_system=second.extracted.source.source_system,
            source_type=second.extracted.source.source_type,
            source_id=source_id,
            ingest_status="completed",
            trigger_reason="backfill",
            repository=repository,
            run_id=second.run_id,
            result_fingerprint=verification["readback_sha256"],
            stats={"quality": verification},
        )
        assert service.process_payload(payload, dry_run=False).stats["reused_verified_archive"]
        capture = QEArchiveEventCapture(repository=repository, enabled=True)
        assert capture.enqueue_research_result({"experiment_output": "NO_EXPERIMENT_OUTPUT"})["inserted"] is False
        with pytest.raises(ValueError, match="FALSE_EXEMPTION"):
            capture.enqueue_research_result({"experiment_output": "NO_EXPERIMENT_OUTPUT", "job_ids": ["a"]})
        with monkeypatch.context() as isolated:
            # Call the registered handler directly. Never claim another DEV user's event.
            isolated.setattr(repository, "insert_outbox_event", lambda event: captured.append(event) or True)
            captured = []
            response = capture.enqueue_research_result(payload)
            assert response["inserted"] and "archive_state" not in response
            assert captured[0].payload["routing_class"] == "archive"
            assert captured[0].payload["original_result"] == payload
            worker = QEArchiveWorkerService(repository=repository, enabled=False)
            verdict = worker._handle_research_result(captured[0])
            assert verdict.success, verdict.error
            assert verdict.run_id == second.run_id
        changed = {**payload, "metrics": {"annualized_return": 0.20}}
        with pytest.raises(ValueError, match="ARCHIVE_VERIFIED_RESULT_CONFLICT"):
            service.process_payload(changed, dry_run=False)
        assert repository.get_committed_run_readback(
            replace(second.extracted.source, source_id=f"{source_id}-wrong")
        ) is None
        assert any(row["value_num"] == -0.13 for row in committed["metrics"])
        export = export_hub_readback(repository, second.extracted.source, environment="DEV", **binding)
        assert export["experiment_runs"][0]["metrics"]["annualized_return"] == -0.13
        assert export["archive_readback"][0]["archive_state"] == archive_state
        with pytest.raises(HubArchiveExportError, match="ARCHIVE_ENVIRONMENT_MISMATCH"):
            export_hub_readback(repository, second.extracted.source, environment="PRODUCTION", **binding)
        with pytest.raises(HubArchiveExportError, match="ARCHIVE_ORIGINAL_RESULT_MISMATCH"):
            export_hub_readback(
                repository, second.extracted.source, environment="DEV", **{**binding, "node_revision": 2},
            )
        scope = dict(attempt_id=binding["attempt_id"], stage=binding["stage"],
                     node_revision=binding["node_revision"], node_id=binding["node_id"], environment="DEV")
        jobs = [binding["job_id"]]
        assert assemble_hub_delivery([export], expected_jobs=jobs, **scope) == export
        from backend.services.qe_archive.verified_readback import export_job_manifest

        declared = {"job_id": jobs[0], "record_id": second.run_id, **export["experiment_runs"][0]["source"]}
        first_receipt = {**scope, "kind": "BLOCKED", "report_id": "r1", "path": "same.json", "jobs": [declared]}
        last_receipt = {**first_receipt, "report_id": "r2", "jobs": [{**declared, "external_job_id": "wrong"}]}
        history = [first_receipt, last_receipt]
        selection = {"report_id": "r1", "sha256": sha256_json(first_receipt), "path": "same.json"}
        def deliver(ref, entries=history):
            return export_job_manifest(repository, jobs=[declared], reports=entries, receipt=ref, **scope)

        superseded = {**first_receipt, "job_ids": [*jobs, "previously-declared"]}
        with pytest.raises(HubArchiveExportError, match="JOB_MAPPING"):
            deliver({**selection, "sha256": sha256_json(superseded)}, [superseded])
        stale = {**first_receipt, "node_revision": first_receipt["node_revision"] - 1}
        with pytest.raises(HubArchiveExportError, match="SCOPE"):
            deliver({**selection, "sha256": sha256_json(stale)}, [stale])
        result = deliver(selection)
        assert result["manifest"]["jobs"] == [declared]
        assert result["manifest"]["receipt"] == selection
        from backend.routers import qe_archive as api

        with monkeypatch.context() as local:
            local.setattr(api, "get_repository", lambda: repository)
            request = api.QEArchiveDeliveryRequest(jobs=[declared], reports=history, receipt=selection, **scope)
            response = api.read_qe_archive_delivery(request)
            assert response["data"]["manifest_sha256"] == result["manifest_sha256"]
            assert response["data"]["manifest"]["jobs"][0]["external_job_id"] == source_id
        assert result["delivery"]["experiment_runs"] == export["experiment_runs"]
        for bad in ({"path": "same.json"}, {**selection, "sha256": "0" * 64}, {**selection, "report_id": "r2"}):
            with pytest.raises(HubArchiveExportError, match="RECEIPT"):
                deliver(bad)
        with pytest.raises(HubArchiveExportError, match="RECEIPT"):
            deliver(selection, [first_receipt, first_receipt])
        with pytest.raises(HubArchiveExportError, match="JOB_MAPPING"):
            deliver({"report_id": "r2", "sha256": sha256_json(last_receipt), "path": "same.json"})
        for candidates, expected, error in [
            ([export], [*jobs, "missing"], "JOB_MAPPING"),
            ([export, export], [*jobs, "missing"], "JOB_MAPPING"),
            ([export], [], "JOB_MAPPING"),
            ([], jobs, "JOB_MAPPING"),
        ]:
            with pytest.raises(HubArchiveExportError, match=error):
                assemble_hub_delivery(candidates, expected_jobs=expected, **scope)
        with pytest.raises(HubArchiveExportError, match="AMBIGUOUS"):
            assemble_hub_delivery([export], expected_jobs=jobs, legacy_blocked_ids=["a", "b"], **scope)
        with pytest.raises(HubArchiveExportError, match="SCOPE"):
            assemble_hub_delivery([export], expected_jobs=jobs, **{**scope, "node_revision": 1})
        with pytest.raises(HubArchiveExportError, match="SCOPE"):
            assemble_hub_delivery([export], expected_jobs=jobs, **{**scope, "environment": "PRODUCTION"})
        damaged = deepcopy(export)
        damaged["objects"][export["archive_readback"][0]["readback_sha256"]]["metrics"] = {}
        with pytest.raises(HubArchiveExportError, match="DIGEST"):
            assemble_hub_delivery([damaged], expected_jobs=jobs, **scope)
        alias_id = source_id + "-ref"
        alias = _completed_payload(alias_id)
        alias["task_id"] += "-ref"
        alias_binding = _add_hub_result(alias, alias["config"]["factor_list"], suffix="-ref")
        sealed = alias["hub_archive_evidence"]
        sealed["duplicate_check"]["state"] = sealed["warehouse"]["state"] = "EXACT_REUSE"
        sealed["reuse_ref"] = {
            "record_id": second.run_id, "source_system": second.extracted.source.source_system,
            "source_type": second.extracted.source.source_type, "source_id": source_id,
            "result_sha256": export["experiment_runs"][0]["result_sha256"],
        }
        invalid = deepcopy(alias)
        invalid["hub_archive_evidence"]["reuse_ref"]["result_sha256"] = "0" * 64
        with pytest.raises(HubArchiveExportError, match="REUSE_OWNER_MISMATCH"):
            service.process_payload(invalid, dry_run=False)
        reference = service.process_payload(alias, dry_run=False)
        ref_source = replace(reference.extracted.source, run_id=reference.stats["record_id"])
        assert repository.get_committed_run_readback(reference.extracted.source) is None
        linked = export_hub_readback(repository, ref_source, environment="DEV", **alias_binding)
        ref_body = linked["objects"][linked["archive_readback"][0]["readback_sha256"]]
        assert ref_body["reuse_ref"]["source"] == export["experiment_runs"][0]["source"]
        assert ref_body["source"]["task_id"] == alias["task_id"]
        if repo_path := os.environ.get("AISTOCK_HUB_ARCHIVE_COMPAT_REPO"):
            _verify_with_hub_pr42(export, tmp_path, repo_path)
            reuse_dir = tmp_path / "reference"
            reuse_dir.mkdir()
            _verify_with_hub_pr42(linked, reuse_dir, repo_path)
    finally:
        with committed_connection() as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM qe_archive.ingest_history WHERE history_id=%s AND source_id=%s",
                (repository.terminal_history_id(preview.extracted.source), source_id),
            )
            if status == "completed":
                ref_source = replace(preview.extracted.source, source_id=source_id + "-ref")
                cur.execute(
                    "DELETE FROM qe_archive.ingest_history WHERE history_id=%s AND source_id=%s",
                    (repository.terminal_history_id(ref_source), ref_source.source_id),
                )
            if history_id:
                cur.execute(
                    "DELETE FROM qe_archive.ingest_history WHERE run_id=%s AND source_id=%s",
                    (preview.run_id, source_id),
                )
                cur.execute(
                    "DELETE FROM qe_archive.ingest_history WHERE history_id = %s AND source_id = %s",
                    (history_id, source_id),
                )
            cur.execute(
                "DELETE FROM qe_archive.run WHERE run_id = %s AND experiment_id = %s",
                (preview.run_id, source_id),
            )

def test_loop_keeps_linked_execution_columns_and_rejects_stale_parent_fallback():
    loop = {"loop_id": "testLoop1", "task_id": "test", "experiment_id": "linked", "config_json": {}}
    linked = {"experiment_id": "linked", "factor_names": ["second", "first"],
              "data_split": {"backtest_start": "2025-02-11", "backtest_end": "2025-02-28"}}
    task = {"task_id": "test", "base_factor_names": ["stale"]}
    built = QEArchiveSourceAssembler.build_loop_payload(loop, task, linked)
    assert built["factor_list"] == ["second", "first"]
    assert built["config"]["data_split"] == linked["data_split"]
    loop["config_json"] = {"factor_list": []}
    assert QEArchiveSourceAssembler.build_loop_payload(loop, task, linked)["factor_list"] == []


def _locked_identity(factor):
    return {
        "schema_version": IDENTITY_SCHEMA,
        "config_capture_complete": True,
        "factor_list": [factor],
        "factor_versions": {factor: {"mechanism": "transform-1", "version": "factor-v2"}},
        "recipe_config": {"weights": [1]},
        "config": {"label_horizon": 20, "freq": "1min"},
        "pit": {"snapshot_id": "dev-manifest", "policy_version": "asof-v1"},
        "dates": {"start": "2025-01-02", "end": "2025-01-31"},
        "model": {"id": "LGBModel", "version": "preset-2", "seed": 0},
        "account": {"rule_version": "account-v1", "starting_cash": 10000},
        "execution": {"algorithm": "TWAP", "version": "engine-v3", "interval_minutes": 5},
    }


@pytest.mark.parametrize("key", ["parent", "loop"])
def test_archive_owner_retry_is_bound_to_pending_status_and_identity(key):
    class Cursor:
        def __init__(self):
            self.origin = None
            self.row = None

        def execute(self, query, args):
            if "FOR UPDATE" in query:
                assert ("qe_evolution_loops" if key == "loop" else "qe_experiments") in query
                assert args == (IDENTITY_PARAM, "same-owner")
                self.row = self.origin

        def fetchone(self):
            return self.row

    cur = Cursor()
    signature = _locked_identity("leg-x")
    cur.origin = ("pending" if key == "loop" else "created", signature)
    kwargs = {"loop_id" if key == "loop" else "experiment_id": "same-owner"}
    claim = QERunRegistry._check_single_archive_identity
    assert claim(None, cur, {IDENTITY_PARAM: signature}, ["leg-x"], **kwargs)["idempotent_retry"]
    changed = deepcopy(signature)
    changed["model"]["seed"] += 1
    with pytest.raises(QERunRegistryError, match="identity_conflict"):
        claim(None, cur, {IDENTITY_PARAM: changed}, ["leg-x"], **kwargs)


def test_legacy_identity_from_execution_fields():
    from backend.services.qe_archive.semantic_identity import capture_identity

    original = _locked_identity("x")
    flags = {k: v for k, v in original.items() if k not in {
        "schema_version", "config_capture_complete", "model", "dates", "factor_list",
    }}
    flags.update(random_seed=0, model_version=original["model"]["version"])
    split = {"test_start": original["dates"]["start"], "test_end": original["dates"]["end"]}
    spec = capture_identity(flags, ["x"], original["model"]["id"], split)
    assert parse_identity(spec).experiment_sha256 == parse_identity(original).experiment_sha256
    with pytest.raises(ValueError, match="model.seed"):
        capture_identity({**flags, IDENTITY_PARAM: original, "random_seed": 2}, ["x"], original["model"]["id"], split)
    assert not capture_identity({}, [], None, {})["config_capture_complete"]
    incomplete = capture_identity({**flags, "config_capture_complete": False}, ["x"], original["model"]["id"], split)
    assert parse_identity(incomplete).experiment_sha256 is None
    assembled = QEArchiveSourceAssembler.build_experiment_payload({
        "experiment_id": "legacy-experiment", "model_id": original["model"]["id"], "custom_params": flags,
        "factor_names": ["x"], "data_split": split, "status": "completed",
    })
    captured = assembled["config"]["runtime_flags"][IDENTITY_PARAM]
    assert parse_identity(captured).experiment_sha256 == parse_identity(original).experiment_sha256
    row = {"experiment_id": "source", "custom_params": {"external_job_id": "native-before"},
           "result_files": {"hub_archive_evidence": {"result": {"state": "SUCCEEDED"}}}}
    assert QEArchiveSourceAssembler.build_experiment_payload(row)["external_job_id"] == "native-before"
    row["result_files"]["external_job_id"] = "swapped"
    with pytest.raises(ValueError, match="EXTERNAL_JOB_ID_CONFLICT"):
        QEArchiveSourceAssembler.build_experiment_payload(row)
    with pytest.raises(QERunRegistryError, match="incomplete"):
        QERunRegistry._check_single_archive_identity(None, None, {"external_job_id": "external-missing"}, ["x"])


def test_frozen_minute_strategy_identity_survives_experiment_and_loop_runtime_projection():
    spec = _locked_identity("leg-x")
    spec["config"]["freq"] = "1min"
    spec["execution"]["algorithm"] = "TWAP"
    before = parse_identity(spec).experiment_sha256
    flags = {IDENTITY_PARAM: deepcopy(spec), "freq": "1min", "execution_algo": "TWAP"}
    experiment = QEArchiveSourceAssembler.build_experiment_payload({
        "experiment_id": "minute-source", "model_id": spec["model"]["id"],
        "factor_names": ["leg-x"], "custom_params": flags, "status": "completed",
    })
    planned = {"task_id": "m", "loop_id": "m_Loop1", "config_json": {
        "runtime_flags": deepcopy(flags), "factor_list": ["leg-x"], "execution_algo_params": {},
    }}
    loop = QEArchiveSourceAssembler.build_loop_payload(planned, {"task_id": "m", "execution_algo": "TWAP"}, {})
    for payload in (experiment, loop):
        stored = payload["config"]["runtime_flags"][IDENTITY_PARAM]
        identity = parse_identity(stored)
        assert identity.experiment_sha256 == before
        owner = {"identity": spec, "record_id": "owner", "channel": "WAREHOUSE", "readback_verified": True}
        assert decide_duplicate(identity, [owner])["state"] == "EXACT_REUSE"
    flags["execution_algo"] = "VWAP"
    with pytest.raises(ValueError, match="execution.algorithm"):
        QEArchiveSourceAssembler.build_experiment_payload({
            "experiment_id": "conflict", "factor_names": ["leg-x"], "custom_params": flags,
        })


def test_unversioned_recipe_is_not_admitted_as_distinct_or_reusable():
    decision = QERunRegistry._check_single_archive_identity(None, None, {}, [])
    assert decision["state"] == "IDENTITY_INCOMPLETE"
    assert "factor_list" in decision["missing_identity"]
    with pytest.raises(QERunRegistryError, match="model.seed"):
        QERunRegistry._check_single_archive_identity(
            None, None, {IDENTITY_PARAM: _locked_identity("f"), "random_seed": 812}, ["f"],
        )


def test_recipe_identity_survives_seed_change_but_experiment_identity_does_not():
    source = _locked_identity("factor-A")
    candidate = deepcopy(source)
    candidate["model"]["seed"] = 1
    identity = parse_identity(source)
    assert identity.recipe_sha256 == parse_identity(candidate).recipe_sha256
    near = decide_duplicate(identity, [{"identity": candidate, "record_id": "r", "channel": "WAREHOUSE"}])
    assert near["state"] == "NEAR_MATCH"
    assert near["differences"] == ["model.seed"]


def test_empty_or_unverified_experiment_never_claims_new_or_exact_reuse():
    source = _locked_identity("factor-A")
    assert decide_duplicate(parse_identity({**source, "factor_list": []}), [])["state"] == "IDENTITY_INCOMPLETE"
    response = decide_duplicate(parse_identity(source), [
        {"identity": source, "record_id": "existing", "channel": "WAREHOUSE"}
    ])
    assert response["state"] == "IDENTITY_INCOMPLETE"
    assert response["reference"] == "existing"


def test_postgres_single_admission_serializes_same_identity_across_request_ids(dev_conn_provider):
    replay_key = f"qe-claim-dev-{uuid4().hex}"
    left, right = f"{replay_key}-left", f"{replay_key}-right"
    spec = _locked_identity(replay_key)
    barrier = Barrier(2)

    @contextmanager
    def committed_connection():
        with dev_conn_provider() as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database()")
                assert cur.fetchone() == ("aistock_dev",)
                assert conn.info.port == 5433
            yield conn

    def reserve(experiment_id, seed=None):
        if seed is None:
            barrier.wait(timeout=10)
        current = deepcopy(spec)
        if seed is not None:
            current["model"]["seed"] = seed
        registry = QERunRegistry(connection_factory=committed_connection)
        try:
            return registry.reserve_single(
                experiment_id=experiment_id,
                experiment_name="archive admission test",
                workspace_path=None,
                factor_names=[replay_key],
                model_id=spec["model"]["id"],
                strategy_id=None,
                data_split={},
                custom_params={QE_RUN_REGISTRATION_PARAM: {"purpose": "validation"}, IDENTITY_PARAM: current},
            )
        except QERunRegistryError as exc:
            if seed is not None:
                raise
            assert exc.reason_code == "qe_experiment_semantic_duplicate"
            return json.loads(exc.message)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(reserve, [left, right]))
        success, duplicate = sorted(results, key=lambda row: "experiment_id" not in row)
        assert success["duplicate_check"]["state"] == "NO_MATCH"
        assert duplicate["state"] == "IN_FLIGHT_FOLLOW"
        assert duplicate["reference"] == success["experiment_id"]
        assert reserve(success["experiment_id"], spec["model"]["seed"])["experiment_id"] == success["experiment_id"]
        with pytest.raises(QERunRegistryError, match="identity_conflict"):
            reserve(success["experiment_id"], spec["model"]["seed"] + 1)
        with committed_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT experiment_id FROM qe_experiments WHERE experiment_id = ANY(%s)", ([left, right],))
            assert cur.fetchall() == [(success["experiment_id"],)]
    finally:
        with committed_connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM qe_experiments WHERE experiment_id = ANY(%s)", ([left, right],))
