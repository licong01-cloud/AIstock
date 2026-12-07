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
