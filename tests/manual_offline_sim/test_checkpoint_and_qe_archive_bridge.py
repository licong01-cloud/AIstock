"""C08 / D-05 tests: factorless qe_archive readback, legacy QE unrelaxed, single claim authority, disconnect/lost-receipt/concurrency."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from fastapi import HTTPException
import pytest

from backend.routers import qe_archive as qe_router
from backend.services.manual_offline_sim.archive_bridge import (
    ManualOfflineSimulator,
    ManualSimArchiveBridge,
    ManualSimClaimRequiredError,
    validate_manual_sim_claim_id,
)
from backend.services.manual_offline_sim.checkpoint_store import ClaimAuthorityError, ManualSimClaimAuthority
from backend.services.manual_offline_sim.data_pit_adapter import QuoteCustodyCatalog
from backend.services.manual_offline_sim.shared_capacity_matcher import SharedMinuteCapacityMatcher
from backend.services.manual_offline_sim.ten_accounts_catalog import compile_ten_accounts
from backend.services.qe_archive.repository import QEArchiveRepository
from backend.services.qe_archive.semantic_identity import (
    IDENTITY_SCHEMA,
    MANUAL_SIM_IDENTITY_SCHEMA,
    decide_duplicate,
    parse_identity,
)
from backend.services.qe_archive.verified_readback import HubArchiveExportError, export_hub_readback
from backend.services.trading_core.models import OrderSide
from ._fixtures import CST, InMemoryQEArchiveRepo, make_bar, make_base_contract, make_order, make_registry


def test_factorless_manual_identity_and_legacy_qe_unrelaxed() -> None:
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    raw_manual = plan02.semantic_identity.model_dump(mode="python")
    parsed = parse_identity(raw_manual)
    assert parsed.missing == () and parsed.experiment_sha256 == plan02.manual_semantic_identity_sha256
    assert "factor_list" in parse_identity({**raw_manual, "factor_list": ["alpha_001"]}).missing

    # Legacy QE empty factor_list stays 100% rejected
    legacy_qe = {
        "schema_version": IDENTITY_SCHEMA, "config_capture_complete": True, "factor_list": [], "factor_versions": {},
        "recipe_config": {"weights": [1]}, "config": {"freq": "1min"}, "pit": {"snapshot_id": "s1", "policy_version": "p1"},
        "dates": {"start": "2026-01-06", "end": "2026-01-10"}, "model": {"id": "LGB", "version": "v1", "seed": 0},
        "account": {"rule_version": "a1"}, "execution": {"algorithm": "TWAP", "version": "v1"},
    }
    assert "factor_list" in parse_identity(legacy_qe).missing and parse_identity(legacy_qe).experiment_sha256 is None

    dec = decide_duplicate(parsed, [{"record_id": "run_other_seed", "channel": "WAREHOUSE", "identity": {**raw_manual, "random_seed": 99}, "readback_verified": True}])
    assert dec["state"] == "NEAR_MATCH" and "random_seed" in dec["differences"]


def test_qe_archive_factorless_true_readback_reuse_failed_skipped_and_tamper_rejection(tmp_path: Path) -> None:
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    reg = make_registry()
    catalog = QuoteCustodyCatalog(reg)
    matcher = SharedMinuteCapacityMatcher(registry=reg, custody_catalog=catalog)
    sim = ManualOfflineSimulator(work_dir=tmp_path)

    with pytest.raises(ManualSimClaimRequiredError):
        validate_manual_sim_claim_id("")
    with pytest.raises(ManualSimClaimRequiredError):
        sim.run_account(plan=plan02, claim_id=None, matcher=matcher, custody_catalog=catalog, orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={})

    d1 = date(2026, 5, 11)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    o1 = make_order("o1", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))
    bundle = sim.run_account(plan=plan02, claim_id="msim_claim_primary_01", matcher=matcher, custody_catalog=catalog, orders_by_date={d1: [o1]}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}})
    assert sim.economic_start_count == 1
    assert sim.run_account(plan=plan02, claim_id="msim_claim_primary_01", matcher=matcher, custody_catalog=catalog, orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}) == bundle
    assert sim.economic_start_count == 1

    payload = ManualSimArchiveBridge.build_qe_archive_payload(plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", task_id="TASK_PRIMARY")
    repo = InMemoryQEArchiveRepo()
    stored = repo.store_completed(payload)
    assert stored["source"].source_type == "manual_account_study"
    rb = export_hub_readback(repo, stored["source"], node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")
    assert rb["archive_readback"][0]["archive_state"] == "ARCHIVED_VERIFIED"
    assert rb["archive_readback"][0]["duplicate_check"]["factor_list"] == []
    assert rb["archive_readback"][0]["duplicate_check"]["identity_protocol"] == MANUAL_SIM_IDENTITY_SCHEMA

    # EXACT_REUSE reusing original master record
    reuse_payload = ManualSimArchiveBridge.build_qe_archive_payload(
        plan=plan02, bundle=deepcopy(bundle), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_2", job_id="JOB_02_R", task_id="TASK_ALIAS",
        duplicate_state="EXACT_REUSE", warehouse_proof_state="EXACT_REUSE", in_flight_proof_state="DISTINCT",
        reuse_ref={"record_id": stored["run_id"], "source_system": stored["source"].source_system, "source_type": stored["source"].source_type, "source_id": stored["source"].source_id, "source_sub_id": stored["source"].source_sub_id, "result_sha256": rb["experiment_runs"][0]["result_sha256"]},
    )
    reuse_payload["source_id"] = reuse_payload["external_job_id"] = "msim_claim_reuse_02"
    reuse_payload["hub_archive_evidence"]["result"]["source"]["source_id"] = reuse_payload["hub_archive_evidence"]["result"]["source"]["external_job_id"] = "msim_claim_reuse_02"
    reuse_rb = export_hub_readback(repo, repo.store_terminal(reuse_payload), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_2", job_id="JOB_02_R", environment="DEV")
    assert reuse_rb["archive_readback"][0]["record_type"] == "reuse_reference"

    # FAILED & SKIPPED fidelity
    for st, exp in (("failed", "FAILED_ARCHIVED"), ("skipped", "SKIPPED_ARCHIVED")):
        tp = deepcopy(payload)
        tp["status"], tp["source_id"], tp["external_job_id"] = st, f"msim_claim_{st}", f"msim_claim_{st}"
        tp["hub_archive_evidence"]["result"]["state"] = st.upper()
        tp["hub_archive_evidence"]["result"]["reason"] = f"REASON_{st.upper()}"
        tp["hub_archive_evidence"]["result"]["source"]["source_id"] = tp["hub_archive_evidence"]["result"]["source"]["external_job_id"] = f"msim_claim_{st}"
        assert export_hub_readback(repo, repo.store_terminal(tp), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")["archive_readback"][0]["archive_state"] == exp

    # Tampered digest rejected
    repo.readback_hashes[stored["run_id"]] = "0" * 64
    with pytest.raises(HubArchiveExportError, match="ARCHIVE_READBACK_UNVERIFIED"):
        export_hub_readback(repo, stored["source"], node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")


def test_checkpoint_resume_and_c08_disconnect_lost_receipt_and_concurrency(tmp_path: Path) -> None:
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan01, plan02 = plans["01"], plans["02"]
    reg = make_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    b2 = make_bar(d2, 14, 31, low="10.00", high="10.50", close="10.40", amount="1040000.00")

    def _orders():
        return {
            d1: [make_order("o1", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))],
            d2: [make_order("o2", side=OrderSide.SELL, limit_price="10.30", effective_at=datetime(2026, 5, 12, 14, 30, 10, tzinfo=CST))],
        }

    cp_dir = tmp_path / "cp"
    full = ManualOfflineSimulator(work_dir=tmp_path / "full").run_account(
        plan=plan02, claim_id="msim_claim_cp_01", matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date=_orders(), bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}}, checkpoint_dir=cp_dir,
    )
    resumed = ManualOfflineSimulator(work_dir=tmp_path / "res").run_account(
        plan=plan02, claim_id="msim_claim_cp_01", matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date=_orders(), bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}}, resume_from=cp_dir / f"checkpoint_{d1.isoformat()}.json",
    )
    assert resumed.metrics["final_nav_cny"] == full.metrics["final_nav_cny"] and resumed.metrics["total_return"] == full.metrics["total_return"]

    auth = ManualSimClaimAuthority(tmp_path / "hub_claims.sqlite")
    with pytest.raises(ClaimAuthorityError, match="SLOT_OWNED_BY_QE"):
        auth.claim_slot(auth_group_id="G1", account_slot="11", canonical_economic_identity_sha256=plan01.manual_semantic_identity_sha256, job_name="bad")
    with pytest.raises(ClaimAuthorityError, match="SEQUENTIAL_SLOT_GATE_BLOCKED"):
        auth.claim_slot(auth_group_id="G1", account_slot="02", canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, job_name="early")

    with ThreadPoolExecutor(max_workers=6) as pool:
        decs = list(pool.map(lambda i: auth.claim_slot(auth_group_id="G1", account_slot="01", canonical_economic_identity_sha256=plan01.manual_semantic_identity_sha256, job_name=f"job_{i}"), range(6)))
    winners = [d for d in decs if d.action == "CLAIMED_NEW"]
    assert len(winners) == 1 and len([d for d in decs if d.action == "IN_FLIGHT_FOLLOW"]) == 5
    cid = winners[0].claim_id

    auth.mark_outcome_unknown(cid)
    with pytest.raises(ClaimAuthorityError, match="UNPROVEN_ZERO_START_RELEASE_FORBIDDEN"):
        auth.release_confirmed_unstarted(cid, positive_zero_start_proof={"zero_started": True, "zero_in_flight": False})

    sim_bf = ManualOfflineSimulator(work_dir=tmp_path / "bf")
    comp = sim_bf.run_account(plan=plan01, claim_id=cid, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {}}, archive_available=False)
    assert comp.three_state.warehouse_archive_state == "COMPUTED_PENDING_ARCHIVE" and sim_bf.economic_start_count == 1
    bf_file = tmp_path / "bf" / f"bundle_{cid}.json"
    ManualSimArchiveBridge.save_bundle(bf_file, comp, ManualSimArchiveBridge.build_qe_archive_payload(plan=plan01, bundle=comp, node_id="N_C08", stage="RUNNING", node_revision=1, attempt_id="ATT_BF", job_id="JOB_01", task_id="T_BF"))
    assert sim_bf.query_claim_state(cid)["found"] is True

    repo = InMemoryQEArchiveRepo()
    bf_res = ManualSimArchiveBridge.retry_archive_from_bundle(bundle_path=bf_file, archive_writer=repo.store_completed, repository=repo, node_id="N_C08", stage="RUNNING", node_revision=1, attempt_id="ATT_BF", job_id="JOB_01", environment="DEV")
    assert bf_res["recomputed"] is False and bf_res["backfill_only"] is True and sim_bf.economic_start_count == 1
    auth.mark_archived_verified(cid, external_run_id=bf_res["run_id"])
    assert auth.claim_slot(auth_group_id="G1", account_slot="02", canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, job_name="job_02").action == "CLAIMED_NEW"


def test_router_and_repository_manual_sim_dedup_dual_verification(monkeypatch: pytest.MonkeyPatch) -> None:
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    raw_id = plan02.semantic_identity.model_dump(mode="python")
    colliding = {**raw_id, "random_seed": 777}

    class _Cur:
        description: list[tuple[str]] = []
        _rows: list[tuple[Any, ...]] = []
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql: str, params: Any = None) -> None:
            if "FROM qe_archive.run r" in sql:
                self.description = [(c,) for c in ("run_id", "source_system", "source_type", "source_id", "source_sub_id", "result_fingerprint", "legacy_factors", "config_sha256", "identity")]
                self._rows = [("run_col", "manual_offline_sim", "manual_account_study", "c_old", "02", "a" * 64, [], plan02.config_sha256, colliding)]
            else:
                self.description, self._rows = [("record_id",), ("identity",), ("legacy_factors",)], []
        def fetchall(self): return self._rows

    @contextmanager
    def _prov():
        yield type("_Conn", (), {"cursor": lambda self: _Cur()})()

    monkeypatch.setattr(qe_router, "get_repository", lambda: QEArchiveRepository(connection_provider=_prov))
    resp = qe_router.check_qe_archive_duplicate({**raw_id, "config_sha256": plan02.config_sha256, "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA})
    assert resp["data"]["state"] == "NEAR_MATCH" and "random_seed" in resp["data"]["differences"]
    with pytest.raises(HTTPException) as exc:
        qe_router.check_qe_archive_duplicate({**raw_id, "identity_protocol": IDENTITY_SCHEMA})
    assert exc.value.status_code == 400
    assert ManualSimArchiveBridge.map_dedup_to_hub_state(warehouse_response={"state": "NO_MATCH"}, in_flight_response={"state": "NO_MATCH"})["hub_state"] == "DISTINCT"
    assert ManualSimArchiveBridge.map_dedup_to_hub_state(warehouse_response={"state": "NO_MATCH"}, in_flight_response={"state": "IN_FLIGHT_FOLLOW", "reference": "e1"})["allow_launch"] is False
