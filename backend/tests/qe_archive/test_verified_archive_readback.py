"""Regression coverage for terminal archive readback."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from io import BytesIO
from threading import Barrier
from uuid import uuid4
from zipfile import ZipFile

import pytest

from backend.services.qe_archive.archive_service import QEArchiveService
from backend.services.qe_archive.ingest_history import record_ingest_history
from backend.services.qe_archive.models import canonical_json_dumps, sha256_json, to_record_dict
from backend.services.qe_archive.payload_extractor import QEArchivePayloadExtractor
from backend.services.qe_archive.realtime_ingestion import QEArchiveRealtimeIngestion
from backend.services.qe_archive.repository import QEArchiveRepository
from backend.services.qe_archive.semantic_identity import IDENTITY_PARAM, IDENTITY_SCHEMA, decide_duplicate, parse_identity
from backend.services.qe_archive.verified_readback import (
    HUB_ARCHIVE_SCHEMA,
    HubArchiveExportError,
    export_hub_readback,
    verify_committed_archive,
)
from backend.services.qe_archive.worker_service import _archive_report_to_worker_result
from backend.services.quantevolver.qe_run_registry import QE_RUN_REGISTRATION_PARAM, QERunRegistry, QERunRegistryError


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



def _add_hub_result(payload, factor_names):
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
        "attempt_id": "isolated-native-attempt",
        "job_id": "isolated-native-job",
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


def test_postgres_worker_readback_uses_the_exact_native_source(dev_conn_provider, tmp_path, monkeypatch):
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
    binding = _add_hub_result(payload, payload["config"]["factor_list"])
    preview = service.process_payload(payload)
    assert preview.extracted.config.config_capture_complete
    assert repository.get_committed_run_readback(preview.extracted.source) is None

    history_id = None
    try:
        def disconnect(*args, **kwargs):
            raise ConnectionError("test interruption before archive commit")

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
        assert verification["archive_state"] == "ARCHIVED_VERIFIED"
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
        changed = {**payload, "metrics": {"annualized_return": 0.20}}
        with pytest.raises(ValueError, match="ARCHIVE_VERIFIED_RESULT_CONFLICT"):
            service.process_payload(changed, dry_run=False)
        assert repository.get_committed_run_readback(
            replace(second.extracted.source, source_id=f"{source_id}-wrong")
        ) is None
        assert any(row["value_num"] == -0.13 for row in committed["metrics"])
        export = export_hub_readback(repository, second.extracted.source, environment="DEV", **binding)
        assert export["experiment_runs"][0]["metrics"]["annualized_return"] == -0.13
        with pytest.raises(HubArchiveExportError, match="ARCHIVE_ENVIRONMENT_MISMATCH"):
            export_hub_readback(repository, second.extracted.source, environment="PRODUCTION", **binding)
        with pytest.raises(HubArchiveExportError, match="ARCHIVE_ORIGINAL_RESULT_MISMATCH"):
            export_hub_readback(
                repository, second.extracted.source, environment="DEV", **{**binding, "node_revision": 2},
            )
        if repo_path := os.environ.get("AISTOCK_HUB_ARCHIVE_COMPAT_REPO"):
            _verify_with_hub_pr42(export, tmp_path, repo_path)
    finally:
        with committed_connection() as conn, conn.cursor() as cur:
            if history_id:
                cur.execute(
                    "DELETE FROM qe_archive.ingest_history WHERE history_id = %s AND source_id = %s",
                    (history_id, source_id),
                )
            cur.execute(
                "DELETE FROM qe_archive.run WHERE run_id = %s AND experiment_id = %s",
                (preview.run_id, source_id),
            )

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

    def reserve(experiment_id):
        barrier.wait(timeout=10)
        registry = QERunRegistry(connection_factory=committed_connection)
        try:
            return registry.reserve_single(
                experiment_id=experiment_id,
                experiment_name="archive admission test",
                workspace_path=None,
                factor_names=[replay_key],
                model_id="LGBModel",
                strategy_id=None,
                data_split={},
                custom_params={QE_RUN_REGISTRATION_PARAM: {"purpose": "validation"}, IDENTITY_PARAM: spec},
            )
        except QERunRegistryError as exc:
            assert exc.reason_code == "qe_experiment_semantic_duplicate"
            return json.loads(exc.message)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(reserve, [left, right]))
        success, duplicate = sorted(results, key=lambda row: "experiment_id" not in row)
        assert success["duplicate_check"]["state"] == "NO_MATCH"
        assert duplicate["state"] == "IN_FLIGHT_FOLLOW"
        assert duplicate["reference"] == success["experiment_id"]
        with committed_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT experiment_id FROM qe_experiments WHERE experiment_id = ANY(%s)", ([left, right],))
            assert cur.fetchall() == [(success["experiment_id"],)]
    finally:
        with committed_connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM qe_experiments WHERE experiment_id = ANY(%s)", ([left, right],))
