"""Exercise real native artifact contracts; inference here is a unit-test seam."""

from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.historical import produce_role_candidate
from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
from backend.services.advisory_historical_range.models import (
    HistoricalRangeAlphaMode,
    HistoricalRangeSourceRevisionRefV1,
)
from backend.services.trading_core.errors import DataUnavailableError


class DecisionFixture:
    calls = 0
    verifications = 0

    def resolve(self, **_):
        return None

    def decide(self, **_):
        self.calls += 1
        return SimpleNamespace(
            main_scores={"000001.SZ": 0.75, "000002.SZ": 0.25},
            last_buy_scores={"000001.SZ": 0.1},
            receipt={
                "snapshot": {"holdings": {}},
                "plan": {"orders": [{"symbol": "000001.SZ", "side": "BUY", "shares": 100}]},
                "receipt_sha256": "1" * 64,
                "role_request_sha256": "2" * 64,
                "pit_universe_sha256": "3" * 64,
                "pit_universe_count": 2,
                "source_receipt": {"source": "DATASET_FILES"},
                "source_plan_sha256": "4" * 64,
                "clocks": {
                    "decision_date": "2026-12-01",
                    "data_cutoff": "2026-12-01",
                    "target_trade_date": "2026-12-01",
                },
            },
        )

    def verify_receipt(self, _):
        self.verifications += 1


def fixture(tmp_path):
    program = SimpleNamespace(
        research_program_id="advisory-research",
        package_id="role-package",
        package_version="1",
        manifest_sha256="a" * 64,
        alpha_mode=HistoricalRangeAlphaMode.MULTI_ALPHA,
        frozen_program_hash="b" * 64,
        selection_semantics_hash="c" * 64,
        code_release_hash="d" * 64,
        program_config={"target_count": 2},
        selection_input_source_plan={
            "plan_hash": "4" * 64,
            "days": [{"decision_date": "2026-12-01", "data_cutoff": "2026-12-01", "target_trade_date": "2026-12-01"}],
        },
        admitted_package_projection=SimpleNamespace(account_decision_method="r2719_role_separated", components=[]),
    )
    request = SimpleNamespace(
        resolved_request=SimpleNamespace(request_payload_sha256="e" * 64),
        source_revision_catalog=SimpleNamespace(
            calendar_identity_hash="f" * 64, catalog_hash="5" * 64, query_contract_hash="6" * 64
        ),
    )
    service = DecisionFixture()
    kwargs = {
        "service": service,
        "artifact_store": HistoricalRangeArtifactStore(root=tmp_path / "native-artifacts"),
        "request_payload": request,
        "program": program,
        "runtime_config": {"runtime_profile": {"selection": {"top_k": 2}}},
        "decision_trade_date": date(2026, 12, 1),
        "range_run_id": "isolated-range",
        "day_run_id": "isolated-day",
        "source_refs": (HistoricalRangeSourceRevisionRefV1(revision_id="input-rev", revision_hash="7" * 64),),
        "request_artifact_ref": None,
    }
    return service, kwargs


def test_historical_role_candidate_closes_native_artifact_and_exact_retry(tmp_path):
    service, kwargs = fixture(tmp_path)
    first = produce_role_candidate(**kwargs)
    assert len(first.candidates) == 2
    assert [row.symbol for row in first.candidates if row.membership_status == "INCLUDED"] == ["000001.SZ"]
    assert first.stage_trace["hmm_adjusted"]["status"] == "NOT_APPLICABLE"
    assert first.stage_trace["selection_effective"]["output_count"] == 1
    assert first.source_revision_refs == kwargs["source_refs"]
    again = produce_role_candidate(**kwargs, expected_candidate_ref=first.candidate_artifact_ref)
    assert again == first
    assert service.calls == 1 and service.verifications == 1


def test_restored_candidate_rejects_a_changed_frozen_request(tmp_path):
    service, kwargs = fixture(tmp_path)
    first = produce_role_candidate(**kwargs)
    kwargs["request_payload"].resolved_request.request_payload_sha256 = "8" * 64
    with pytest.raises(DataUnavailableError, match="frozen request"):
        produce_role_candidate(**kwargs, expected_candidate_ref=first.candidate_artifact_ref)
    assert service.calls == 1
