"""Database-only reader and isolated scheduled producer contracts."""
from datetime import date, datetime, timezone
from types import SimpleNamespace as NS

import pytest

from backend.services.advisory_model_first.economic_sector_snapshot_service_v1 import AdvisorySectorSnapshotService, empty
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha

NOW = datetime(2026, 12, 2, 3, tzinfo=timezone.utc)


def payload(program="p", list_id="list", target="2026-08-28"):
    bands = [dict(low_cny=9.9, high_cny=9.91, tick_cny=.01, node_count=2,
                  expected_net_bps_min=20., expected_net_bps_max=30., downside_q90_bps_max=200.),
             dict(low_cny=9.95, high_cny=9.96, tick_cny=.01, node_count=2,
                  expected_net_bps_min=18., expected_net_bps_max=28., downside_q90_bps_max=220.)]
    result = empty(program, target, list_id, "COMPUTED", decision_date="2026-08-27", target_date=target,
                   candidate_receipt=dict(program_id=program, list_version_id=list_id, binding_version_id="binding",
                       source_review_policy_sha256=None, native_receipt_created=False,
                       candidate_scope="ORIGINAL_PUBLISHED_TOP20", candidate_count=2, original_list_item_count=2),
                   model_sha256="a" * 64, config_sha256="b" * 64, bundle_sha256="c" * 64)
    result["candidates"] = [dict(instrument="000001.SZ", selection_effective_rank=1, status="ACCEPTABLE_PRICE_SET",
                                 legal_node_count=8, unknown_node_count=2, intervals=bands),
                            dict(instrument="000002.SZ", selection_effective_rank=2, status="UNKNOWN_INPUT_OR_SUPPORT",
                                 legal_node_count=10, unknown_node_count=10, intervals=[])]
    result["projection_sha256"] = sha(result)
    return result


def row(result=None):
    result = result or payload()
    return dict(snapshot_id="d" * 64, program_id=result["program_id"], list_version_id=result["candidate_receipt"]["list_version_id"],
                target_date=date.fromisoformat(result["target_date"]), config_identity="e" * 64,
                source_revision_sha256="f" * 64, status="READY", captured_at=NOW, completed_at=NOW,
                payload_json=result, payload_sha256=sha(result), error_json=None)


def reader(saved=None, *, binding=None):
    repo = NS(binding=lambda: binding or dict(status="READY", program_id="p", config_identity="e" * 64),
              read=lambda **_: saved)
    def forbidden(*a, **kw):
        pytest.fail("GET attempted configuration loading or computation")
    return AdvisorySectorSnapshotService(repository=repo, config_path="F:/not-opened.json",
                                         config_loader=forbidden, producer=forbidden)


def test_get_returns_full_database_snapshot_without_assets_compute_or_writes():
    original = row()
    value = reader(original).read_day(program_id="p", list_version_id="list", target_date="2026-08-28")
    assert value["candidates"] == original["payload_json"]["candidates"]
    assert len(value["candidates"][0]["intervals"]) == 2
    assert value["candidates"][1]["status"] == "UNKNOWN_INPUT_OR_SUPPORT"
    assert value["snapshot"]["storage"] == "POSTGRES" and value["snapshot"]["captured_at"] == NOW.isoformat()
    assert value["database_written"] is value["deployable"] is False
    assert "snapshot" not in original["payload_json"], "GET must not mutate stored bytes"


@pytest.mark.parametrize("state", ["GENERATING", "FAILED"])
def test_unfinished_row_is_visible_and_is_not_no_candidates(state):
    saved = row()
    saved.update(status=state, payload_json=None, payload_sha256=None)
    value = reader(saved).read_day(program_id="p")
    assert value["status"] == state and value["candidates"] == []


def test_absent_and_incompatible_states_never_infer():
    assert reader().read_day(program_id="p")["status"] == "NOT_CAPTURED"
    assert reader().read_day(program_id="other")["status"] == "MODEL_INPUT_INCOMPATIBLE"
    assert reader(binding=dict(status="FAILED", error_json={"reason_code": "bad"})).read_day(program_id="p")["status"] == "INPUT_UNAVAILABLE"


@pytest.mark.parametrize("mutation", [lambda x: x["payload_json"]["candidates"].clear(),
    lambda x: x.update(list_version_id="foreign"), lambda x: x.update(target_date=date(2026, 8, 31))])
def test_hash_and_identity_drift_cannot_be_displayed(mutation):
    saved = row()
    mutation(saved)
    with pytest.raises(ValueError):
        reader(saved).read_day(program_id="p", list_version_id="list")


class CollectionRepo:
    def __init__(self, drift=False):
        self.drift, self.source_calls, self.claims, self.completed, self.failures = drift, 0, [], [], []

    def set_binding(self, **kw):
        self.binding_value = kw

    def lists(self, *args):
        return [dict(list_version_id="list", target_trade_date="2026-08-28"),
                dict(list_version_id="older", target_trade_date="2026-08-27")]

    def sources(self, version):
        self.source_calls += 1
        return dict(revision=2 if self.drift and self.source_calls > 1 else 1)

    def claim(self, **kw):
        self.claims.append(kw)
        return dict(snapshot_id="d" * 64, **kw)

    def complete(self, *args, **kw):
        self.completed.append((args, kw))

    def fail(self, *args):
        self.failures.append(args)


@pytest.mark.parametrize("drift", [False, True])
def test_collector_one_list_per_cycle_and_revision_change_is_visible(drift):
    repo = CollectionRepo(drift=drift)
    config = NS(bundle=NS(scope={"program_id": "p"}), source_identity="e" * 64, verify_unchanged=lambda: None)
    producer = NS(read_day=lambda **kw: payload())
    result = AdvisorySectorSnapshotService(repository=repo, config_path="F:/test", config_loader=lambda _: config,
                                           producer=producer, now=lambda: NOW).run_once()
    assert len(repo.claims) == 1
    assert result["status"] == ("FAILED" if drift else "READY")
    assert len(repo.completed) == (0 if drift else 1)
    assert len(repo.failures) == (1 if drift else 0)
    if not drift:
        assert result["historical_reconstruction"] is True


def test_after_baseline_collection_failure_does_not_raise_or_change_publication():
    from backend.services.advisory_forward.service import AdvisoryForwardService
    service = object.__new__(AdvisoryForwardService)
    service.now_provider = lambda: NOW
    service.sector_price_service = NS(run_once=lambda: (_ for _ in ()).throw(RuntimeError("failure")))
    assert service._sector_price_after_baseline() == {"status": "FAILED", "error_type": "RuntimeError"}
    service.repository = NS(pending_settlements=lambda **kw: [])
    service._recover_pending_publications = lambda *args: None
    service._evaluate_mature_model_observations = lambda *args, **kw: None
    service._publication_due = lambda now: False
    service._retry_one_model_observation = lambda result: None
    service._entry_price_after_baseline = lambda: {"status": "NOT_CONFIGURED"}
    service._entry_value_after_baseline = lambda: {"status": "NOT_CONFIGURED"}
    service._lstm_shadow_after_baseline = lambda: {"status": "NOT_CONFIGURED"}
    result = service._run_once()
    assert result["results"] == [] and result["publication_due"] is False
    assert result["sector_price"]["status"] == "FAILED"
