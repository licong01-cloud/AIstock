from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_historical_range.candidate_producer import HistoricalRangeCandidateProducer
from backend.services.advisory_account_decision.prediction_cache import AdvisoryRolePredictionCache


def test_native_resume_prepares_only_uncommitted_role_dates(monkeypatch, tmp_path):
    dates = tuple(date(2026, 12, d) for d in range(1, 5))
    plan = {"plan_hash": "1" * 64, "days": [{"decision_date": str(d)} for d in dates]}
    program = SimpleNamespace(research_program_id="p", selection_input_source_plan=plan,
        admitted_package_projection=SimpleNamespace(account_decision_method="r2719_role_separated"),
        package_id="package", runtime_config={}, program_config={"target_count": 10})
    request = SimpleNamespace(resolved_request=SimpleNamespace(frozen_programs=[program]))
    service = SimpleNamespace(resolve=lambda **kwargs: (SimpleNamespace(manifest_sha256="2" * 64), None, None))
    producer = object.__new__(HistoricalRangeCandidateProducer)
    producer._source_plan = lambda *args: plan
    producer._prepared_role_plans = set()
    producer._account_decision_service = service
    producer._artifact_store = SimpleNamespace(root=tmp_path)
    calls = []
    monkeypatch.setattr(AdvisoryRolePredictionCache, "prepare",
        lambda self, **kwargs: calls.append(kwargs["dates"]) or [])
    tail = dates[1:]
    assert producer.prepare_prediction_range(request_payload=request, research_program_id="p",
        missing_dates=tail, block_size=2) is None
    assert calls == [tail]
    producer.prepare_prediction_range(request_payload=request, research_program_id="p",
        missing_dates=tail[1:], block_size=2)
    assert calls == [tail]  # No re-preparation and no inference of the committed prefix.
    with pytest.raises(ValueError, match="frozen calendar"):
        producer.prepare_account_role_predictions(request_payload=request, program=program,
            missing_dates=(date(2026, 12, 5),))


def test_new_file_blocks_prefetch_concurrently_and_preserve_order_and_database_boundary():
    from contextlib import contextmanager
    from threading import Barrier, Lock
    from backend.services.advisory_historical_range import input_source_plan as sources

    dates = tuple(date(2026, 12, day) for day in range(1, 28))
    plan = {
        "run_id": "r", "plan_hash": "p",
        "trading_calendar": [str(day) for day in dates],
        "replay_panel_policy": {"schema_version": sources.REPLAY_PANEL_POLICY},
        "file_source": {"binding": {"files": {"daily_pv": {}}}},
        "routes": [{"decision_date": str(day), "data_cutoff": str(day),
                    "source": "DATASET_FILES" if i < 24 else "DATABASE"}
                   for i, day in enumerate(dates)],
    }
    program = SimpleNamespace(research_program_id="p", admitted_package_projection=SimpleNamespace())
    request = SimpleNamespace(resolved_request=SimpleNamespace(
        frozen_programs=[program], date_plan=SimpleNamespace(ordered_trade_dates=dates),
    ))
    producer = object.__new__(HistoricalRangeCandidateProducer)
    producer._source_plan = lambda *_args: plan
    calls = []
    lock = Lock()
    barrier = Barrier(3, timeout=10)

    @contextmanager
    def batch_dates(**kwargs):
        with lock:
            calls.append(kwargs["trade_dates"])
        if kwargs["trade_dates"][0] in dates[:24]:
            barrier.wait()
        yield

    producer._batch_inference_provider = SimpleNamespace(batch_dates=batch_dates)
    producer.produce = lambda **kwargs: SimpleNamespace(candidate_artifact_ref=str(kwargs["decision_trade_date"]))
    block = producer.prediction_block_dates(request_payload=request, research_program_id="p",
                                            current=dates[0], block_size=2)
    assert block == dates[:24]
    results = list(producer._produce_prediction_blocks(request_payload=request, research_program_id="p",
        missing_dates=block, block_size=2, request_artifact_ref=None, plan=plan))
    assert results == [(day, str(day)) for day in dates[:24]]
    assert sorted(calls) == [dates[:8], dates[8:16], dates[16:24]]
    assert producer.prediction_block_dates(request_payload=request, research_program_id="p",
                                            current=dates[24], block_size=2) == dates[24:]

def test_isolated_process_receipt_is_exact_and_credentials_are_not_in_spec(monkeypatch, tmp_path):
    import json
    from uuid import uuid4
    from contextlib import contextmanager
    from pathlib import Path
    from backend.services.advisory_historical_range import candidate_block_worker as worker
    from backend.services.advisory_historical_range.models import HistoricalRangeArtifactRefV1
    from backend.tests.advisory_historical_range.test_r3_executor import _sealed_execution_context

    _, _, _, claim, _, _, candidate_ref, _, _ = _sealed_execution_context(tmp_path)

    test_credential = uuid4().hex

    @contextmanager
    def factory():
        yield SimpleNamespace(info=SimpleNamespace(host="127.0.0.1", port=5433, dbname="aistock_dev",
                                                   user="reader", password=test_credential))

    runner = worker.CandidateBlockProcessRunner(conn_factory=factory, artifact_root=tmp_path,
        runtime_root=tmp_path, package_root=tmp_path, repository_root=Path.cwd(),
        bridge_root=tmp_path, source_cache_root=tmp_path)
    request = SimpleNamespace(resolved_request=SimpleNamespace(request_payload_sha256="a" * 64))
    day = claim.decision_trade_date
    response_day = [str(day)]

    def run(args, **kwargs):
        spec = json.loads(kwargs["input"])
        assert test_credential not in kwargs["input"] and test_credential not in str(args)
        assert kwargs["env"]["TDX_DB_PASSWORD"] == test_credential
        assert kwargs["env"]["PGOPTIONS"] == "-c default_transaction_read_only=on"
        return SimpleNamespace(returncode=0, stdout=worker._RECEIPT + json.dumps({
            "resolved_request_hash": spec["resolved_request_hash"], "program_id": spec["program_id"],
            "status": "COMPLETE", "results": [{"trade_date": response_day[0],
                                               "candidate_ref": candidate_ref.model_dump(mode="json")}],
        }))

    monkeypatch.setattr(worker.subprocess, "run", run)
    args = dict(request_ref=HistoricalRangeArtifactRefV1.model_validate(claim.request_ref),
                request_payload=request, research_program_id="program", block=(day,), wanted=(day,))
    assert list(runner.produce(**args)) == [(day, candidate_ref)]
    response_day[0] = "2020-01-01"
    with pytest.raises(ValueError, match="receipt differs"):
        list(runner.produce(**args))
