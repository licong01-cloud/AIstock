"""C08 / D-05 / R2-closure tests: shared claim authority, cross-dir/recovery ownership, cross-plan tamper guard, scenario/operator/early-board enforcement, 120s delay floor, and day-end/PARTIAL_UNKNOWN checkpoint parity."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
from typing import Any
from fastapi import HTTPException
import pytest

from backend.routers import qe_archive as qe_router
from backend.services.manual_offline_sim.archive_bridge import (
    ManualOfflineSimulator,
    ManualSimArchiveBridge,
    ManualSimClaimRequiredError,
    ManualSimInFlightConflictError,
    SimulationAccountBundle,
    ThreeDimensionalRunStatus,
    _compute_bundle_sha256,
    validate_manual_sim_claim_id,
)
from backend.services.manual_offline_sim.checkpoint_store import ClaimAuthorityError, ManualSimClaimAuthority
from backend.services.manual_offline_sim.contracts import BaseRuleContractV1
from backend.services.manual_offline_sim.data_pit_adapter import QuoteCustodyCatalog
from backend.services.manual_offline_sim.early_board_fsm import EarlyBoardIntentTracker, LateFillReport
from backend.services.manual_offline_sim.operator_scheduler import OperatorActionType, OperatorEvent
from backend.services.manual_offline_sim.shared_capacity_matcher import MatcherOrder, SharedMinuteCapacityMatcher
from backend.services.manual_offline_sim.ten_accounts_catalog import compile_ten_accounts
from backend.services.qe_archive.models import RunSourceRecord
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


def _claim(auth: ManualSimClaimAuthority, plan: Any, *, group: str = "G1", job: str = "job", seq: bool = False) -> str:
    dec = auth.claim_slot(
        auth_group_id=group, account_slot=plan.scenario.account_slot or "02",
        canonical_economic_identity_sha256=plan.manual_semantic_identity_sha256,
        job_name=job, enforce_sequential_gate=seq,
    )
    return dec.claim_id


def _distinct_lookups(plan: Any) -> dict[str, dict[str, Any]]:
    sha = plan.manual_semantic_identity_sha256
    return {
        "warehouse_lookup": {"state": "NO_MATCH", "identity_sha256": sha},
        "in_flight_lookup": {"state": "NO_MATCH", "identity_sha256": sha},
    }


def test_factorless_manual_identity_and_legacy_qe_unrelaxed() -> None:
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    raw_manual = plan02.semantic_identity.model_dump(mode="python")
    parsed = parse_identity(raw_manual)
    assert parsed.missing == () and parsed.experiment_sha256 == plan02.manual_semantic_identity_sha256
    assert "factor_list" in parse_identity({**raw_manual, "factor_list": ["alpha_001"]}).missing

    legacy_qe = {
        "schema_version": IDENTITY_SCHEMA, "config_capture_complete": True, "factor_list": [], "factor_versions": {},
        "recipe_config": {"weights": [1]}, "config": {"freq": "1min"}, "pit": {"snapshot_id": "s1", "policy_version": "p1"},
        "dates": {"start": "2026-01-06", "end": "2026-01-10"}, "model": {"id": "LGB", "version": "v1", "seed": 0},
        "account": {"rule_version": "a1"}, "execution": {"algorithm": "TWAP", "version": "v1"},
    }
    assert "factor_list" in parse_identity(legacy_qe).missing and parse_identity(legacy_qe).experiment_sha256 is None
    dec = decide_duplicate(parsed, [{"record_id": "run_s", "channel": "WAREHOUSE", "identity": {**raw_manual, "random_seed": 99}, "readback_verified": True}])
    assert dec["state"] == "NEAR_MATCH" and "random_seed" in dec["differences"]


def test_p0_1_shared_claim_cross_dir_blocking_lost_receipt_and_recovery_ownership(tmp_path: Path) -> None:
    """P0-1: Shared SQLite claim binding, cross-dir duplicate start blocked (1 start total), lost-receipt reconcile, and exclusive recovery ownership."""
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan01, plan02, plan03 = plans["01"], plans["02"], plans["03"]
    reg = make_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=60)
    b2 = make_bar(d2, 14, 31, low="10.00", high="10.40", close="10.30", amount="1030000.00", receipt_offset_sec=60)
    auth = ManualSimClaimAuthority(tmp_path / "hub.sqlite")
    sim_a = ManualOfflineSimulator(work_dir=tmp_path / "dir_a")

    with pytest.raises(ManualSimClaimRequiredError):
        validate_manual_sim_claim_id("")
    with pytest.raises(ManualSimClaimRequiredError, match="CLAIM_AUTH_GROUP_REQUIRED"):
        sim_a.run_account(plan=plan02, claim_id="abcdef", claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}, required_trade_dates=[d1])
    with pytest.raises(ManualSimClaimRequiredError, match="UNISSUED_CLAIM_ID"):
        sim_a.run_account(plan=plan02, claim_id="abcdef", auth_group_id="G1", claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}, required_trade_dates=[d1])

    cid02 = _claim(auth, plan02, group="G1", job="j02")
    with pytest.raises(ManualSimClaimRequiredError, match="CLAIM_IDENTITY_CONFLICT"):
        sim_a.run_account(plan=plan01, claim_id=cid02, auth_group_id="G1", claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}, required_trade_dates=[d1])
    with pytest.raises(ManualSimClaimRequiredError, match="CLAIM_AUTH_GROUP_MISMATCH"):
        sim_a.run_account(plan=plan02, claim_id=cid02, auth_group_id="G_WRONG", claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}, required_trade_dates=[d1])

    # Run in dir_a -> 1 start total in shared SQLite
    bundle_a = sim_a.run_account(
        plan=plan02, claim_id=cid02, auth_group_id="G1", claim_authority=auth,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {}},
        required_trade_dates=[d1],
    )
    assert auth.economic_start_count(claim_id=cid02) == 1
    assert sim_a.durable_economic_start_count(claim_id=cid02) == 1

    # Duplicate submit in EMPTY dir_b while EXTERNAL_DISPATCHED -> BLOCKED (still 1 start total!)
    sim_b = ManualOfflineSimulator(work_dir=tmp_path / "dir_b")
    with pytest.raises(ManualSimInFlightConflictError, match="CLAIM_ALREADY_COMPLETED_RECONCILE_REQUIRED"):
        sim_b.run_account(
            plan=plan02, claim_id=cid02, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {}},
            required_trade_dates=[d1],
        )
    assert auth.economic_start_count(claim_id=cid02) == 1

    # Lost receipt -> EXTERNAL_OUTCOME_UNKNOWN -> reconcile returns sealed bundle verbatim with ZERO extra starts!
    auth.mark_outcome_unknown(cid02)
    rec = sim_b.reconcile_claim(claim_id=cid02, claim_authority=auth, plan=plan02, auth_group_id="G1")
    assert rec["bundle"] == bundle_a and rec["economic_start_count"] == 1
    # After ARCHIVED_VERIFIED, empty dir_b is STILL blocked from starting a second computation!
    auth.mark_archived_verified(cid02, external_run_id=bundle_a.external_run_id)
    with pytest.raises(ManualSimInFlightConflictError, match="CLAIM_ALREADY_ARCHIVED_VERIFIED"):
        sim_b.run_account(
            plan=plan02, claim_id=cid02, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {}},
            required_trade_dates=[d1],
        )
    assert auth.economic_start_count(claim_id=cid02) == 1

    # Simulated mid-run crash (IN_FLIGHT) + cross-dir in-flight block + exclusive recovery ownership!
    cid03 = _claim(auth, plan03, group="G1", job="j03")
    cp_dir = tmp_path / "cp_03"
    # Crash on day 2 via invalid order on day 2 after day 1 checkpoint is saved
    with pytest.raises(ValueError, match="violates board-lot rule"):
        ManualOfflineSimulator(work_dir=tmp_path / "dir_03_a").run_account(
            plan=plan03, claim_id=cid03, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={d2: [make_order("bad_lot", account_id="ACC_03", qty=150, limit_price="10.30", effective_at=datetime(2026, 5, 12, 14, 30, 10, tzinfo=CST))]},
            bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
            raw_marks_by_date={d1: {}, d2: {}}, required_trade_dates=[d1, d2], checkpoint_dir=cp_dir,
        )
    assert auth.economic_start_count(claim_id=cid03) == 1
    cp_d1 = cp_dir / f"checkpoint_{d1.isoformat()}.json"
    assert cp_d1.exists()

    # Empty dir_03_b without recovery_owner_token CANNOT start or resume!
    with pytest.raises(ManualSimInFlightConflictError, match="CLAIM_ALREADY_ACCEPTED_IN_FLIGHT"):
        ManualOfflineSimulator(work_dir=tmp_path / "dir_03_b").run_account(
            plan=plan03, claim_id=cid03, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
            raw_marks_by_date={d1: {}, d2: {}}, required_trade_dates=[d1, d2],
        )
    with pytest.raises(ManualSimInFlightConflictError, match="RECOVERY_OWNERSHIP_REQUIRED"):
        ManualOfflineSimulator(work_dir=tmp_path / "dir_03_b").run_account(
            plan=plan03, claim_id=cid03, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
            raw_marks_by_date={d1: {}, d2: {}}, required_trade_dates=[d1, d2], resume_from=cp_d1,
        )

    # Reconcile & acquire exclusive recovery ownership -> second concurrent acquisition blocked!
    auth.mark_outcome_unknown(cid03)
    rec_token = auth.acquire_recovery_ownership(
        claim_id=cid03, canonical_economic_identity_sha256=plan03.manual_semantic_identity_sha256,
        auth_group_id="G1", account_slot="03",
    )
    with pytest.raises(ClaimAuthorityError, match="CONCURRENT_RECOVERY_CONFLICT"):
        auth.acquire_recovery_ownership(
            claim_id=cid03, canonical_economic_identity_sha256=plan03.manual_semantic_identity_sha256,
            auth_group_id="G1", account_slot="03",
        )
    # Concurrent resume race using the same token -> strictly 1 succeeds, 1 fails, start count stays 1!
    def _try_resume(idx: int) -> str:
        try:
            ManualOfflineSimulator(work_dir=tmp_path / f"dir_03_rec_{idx}").run_account(
                plan=plan03, claim_id=cid03, auth_group_id="G1", claim_authority=auth,
                matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
                orders_by_date={}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
                raw_marks_by_date={d1: {}, d2: {}}, required_trade_dates=[d1, d2],
                resume_from=cp_d1, recovery_owner_token=rec_token,
            )
            return "OK"
        except ManualSimInFlightConflictError:
            return "BLOCKED"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(_try_resume, [0, 1]))
    assert sorted(outcomes) == ["BLOCKED", "OK"]
    assert auth.economic_start_count(claim_id=cid03) == 1


def test_p0_2_cross_plan_mismatch_missing_coverage_validity_readback_and_terminal_retry(tmp_path: Path) -> None:
    """P0-2: Cross-plan bundle/payload mismatch rejected (0 writes), missing/empty coverage rejected, economic_validity readback, and failed/skipped retry fidelity."""
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan02, plan03 = plans["02"], plans["03"]
    reg = make_registry()
    auth = ManualSimClaimAuthority(tmp_path / "hub.sqlite")
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=60)
    o1 = make_order("o1", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))

    # Missing required_trade_dates rejected BEFORE execution (0 starts)
    cid02 = auth.claim_slot(
        auth_group_id="G1", account_slot="02", job_name="j_primary",
        canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256,
        enforce_sequential_gate=False, hub_claim_id="MSC_0123456789ABCDEF",
    ).claim_id
    with pytest.raises(ValueError, match="REQUIRED_TRADE_DATES_MISSING"):
        ManualOfflineSimulator(work_dir=tmp_path / "sim_no_cov").run_account(
            plan=plan02, claim_id=cid02, auth_group_id="G1", claim_authority=auth,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={}, bars_by_date_symbol={d1: {}}, raw_marks_by_date={},
        )
    assert auth.economic_start_count(claim_id=cid02) == 0

    # Nonempty map with an empty day {d1: {}} produces INVALID (never VALID!)
    auth_empty = ManualSimClaimAuthority(tmp_path / "hub_empty.sqlite")
    cid_empty = _claim(auth_empty, plan02, group="G1", job="j_empty")
    inv_bundle = ManualOfflineSimulator(work_dir=tmp_path / "sim_empty_day").run_account(
        plan=plan02, claim_id=cid_empty, auth_group_id="G1", claim_authority=auth_empty,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={}, bars_by_date_symbol={d1: {}}, raw_marks_by_date={d1: {}},
        required_trade_dates=[d1, d2],
    )
    assert inv_bundle.three_state.economic_validity_state == "INVALID"
    assert inv_bundle.three_state.warehouse_archive_state == "COMPUTED_PENDING_ARCHIVE"

    # Valid run for plan02
    bundle = ManualOfflineSimulator(work_dir=tmp_path / "sim").run_account(
        plan=plan02, claim_id=cid02, auth_group_id="G1", claim_authority=auth,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [o1]}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}}, required_trade_dates=[d1],
    )
    assert bundle.three_state.warehouse_archive_state == "COMPUTED_PENDING_ARCHIVE"
    assert bundle.three_state.economic_validity_state == "VALID"

    # Cross-plan build (plan03 + bundle from plan02) -> REJECTED!
    with pytest.raises(ValueError, match="ARCHIVE_PAYLOAD_SLOT_MISMATCH|ARCHIVE_PAYLOAD_IDENTITY_MISMATCH"):
        ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan03, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1,
            attempt_id="A1", job_id="J1", task_id="T1", **_distinct_lookups(plan03),
        )

    # Missing lookups or forged lookup proof -> REJECTED!
    with pytest.raises(ValueError, match="LOOKUP_DERIVED_PROOFS_REQUIRED"):
        ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1,
            attempt_id="A1", job_id="J1", task_id="T1", duplicate_state="DISTINCT",
            warehouse_proof_state="DISTINCT", in_flight_proof_state="DISTINCT",
        )
    with pytest.raises(ValueError, match="DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED"):
        ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1,
            attempt_id="A1", job_id="J1", task_id="T1",
            warehouse_lookup={"state": "NO_MATCH", "identity_sha256": plan02.manual_semantic_identity_sha256},
            in_flight_lookup={"state": "NEAR_MATCH", "identity_sha256": plan02.manual_semantic_identity_sha256},
            duplicate_state="DISTINCT",
        )

    payload = ManualSimArchiveBridge.build_qe_archive_payload(
        plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1,
        attempt_id="ATT_1", job_id="JOB_02", task_id="TASK_PRIMARY", **_distinct_lookups(plan02),
    )

    # Cross-plan save_bundle (payload identity swapped to plan03) -> REJECTED with 0 disk writes!
    bad_payload = deepcopy(payload)
    bad_payload["runtime_flags"]["_qe_archive_semantic_identity"] = plan03.semantic_identity.model_dump(mode="python")
    bad_path = tmp_path / "never_written.json"
    with pytest.raises(ValueError, match="ARCHIVE_PAYLOAD_IDENTITY_MISMATCH"):
        ManualSimArchiveBridge.save_bundle(bad_path, bundle, bad_payload)
    assert not bad_path.exists()

    # Handcrafted mismatched envelope with re-signed outer hashes -> retry rejects with ZERO writer calls!
    bf_path = ManualSimArchiveBridge.save_bundle(tmp_path / "sealed.json", bundle, payload)
    tampered = json.loads(bf_path.read_text(encoding="utf-8"))
    tampered["archive_payload"]["economic_validity_state"] = "INVALID"
    tampered_path = tmp_path / "tampered.json"
    tampered_path.write_text(json.dumps(tampered), encoding="utf-8")

    writer_calls = 0
    repo = InMemoryQEArchiveRepo()

    def _spy_writer(p: dict[str, Any]) -> Any:
        nonlocal writer_calls
        writer_calls += 1
        return repo.store_completed(p) if p["status"] == "completed" else repo.store_terminal(p)

    with pytest.raises(ValueError, match="SEALED_BUNDLE_TAMPERED"):
        ManualSimArchiveBridge.retry_archive_from_bundle(
            bundle_path=tampered_path, archive_writer=_spy_writer, repository=repo,
            node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV",
        )
    assert writer_calls == 0

    # Valid sealed bundle -> writes once, verifies ARCHIVED_VERIFIED AND preserves economic_validity_state in readback!
    res = ManualSimArchiveBridge.retry_archive_from_bundle(
        bundle_path=bf_path, archive_writer=_spy_writer, repository=repo,
        node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV",
    )
    assert writer_calls == 1 and res["warehouse_archive_state"] == "ARCHIVED_VERIFIED"
    assert res["economic_validity_state"] == "VALID"
    rb = res["readback"]
    assert rb["archive_readback"][0]["duplicate_check"]["identity_protocol"] == MANUAL_SIM_IDENTITY_SCHEMA
    assert rb["objects"][rb["experiment_runs"][0]["result_sha256"]]["economic_validity_state"] == "VALID"

    # Terminal failed & skipped bundles succeed through retry_archive_from_bundle without demanding ARCHIVED_VERIFIED!
    for st, expected_state in (("failed", "FAILED_ARCHIVED"), ("skipped", "SKIPPED_ARCHIVED")):
        term_cid = f"msim_claim_{st}_02"
        term_sha = _compute_bundle_sha256(
            claim_id=term_cid, account_slot="02", auth_group_id="G1",
            identity_sha256=plan02.manual_semantic_identity_sha256, config_sha256=plan02.config_sha256,
            status=st, economic_validity_state="INVALID", metrics=bundle.metrics,
            daily_navs=bundle.daily_navs, non_success_reason=f"REASON_{st.upper()}",
        )
        term_bundle = SimulationAccountBundle(
            manual_sim_claim_id=term_cid, account_slot="02", auth_group_id="G1",
            scenario_id=plan02.scenario.scenario_id,
            manual_semantic_identity_sha256=plan02.manual_semantic_identity_sha256,
            config_sha256=plan02.config_sha256, external_run_id=f"run_{st}",
            status=st, metrics=dict(bundle.metrics), daily_navs=list(bundle.daily_navs),
            three_state=ThreeDimensionalRunStatus("COMPUTED_PENDING_ARCHIVE", "PENDING", "INVALID"),
            bundle_sha256=term_sha, non_success_reason=f"REASON_{st.upper()}",
        )
        term_payload = ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan02, bundle=term_bundle, node_id="N_T", stage="RUNNING", node_revision=1,
            attempt_id="ATT_1", job_id=f"JOB_{st}", task_id=f"TASK_{st}", **_distinct_lookups(plan02),
        )
        term_path = ManualSimArchiveBridge.save_bundle(tmp_path / f"sealed_{st}.json", term_bundle, term_payload)
        term_res = ManualSimArchiveBridge.retry_archive_from_bundle(
            bundle_path=term_path, archive_writer=_spy_writer, repository=repo,
            node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id=f"JOB_{st}", environment="DEV",
        )
        assert term_res["warehouse_archive_state"] == expected_state
        assert term_res["economic_validity_state"] == "INVALID"

    # EXACT_REUSE + post-store tamper check
    reuse_cid = "msim_claim_reuse_02"
    reuse_sha = _compute_bundle_sha256(
        claim_id=reuse_cid, account_slot="02", auth_group_id="G1",
        identity_sha256=plan02.manual_semantic_identity_sha256, config_sha256=plan02.config_sha256,
        status="completed", economic_validity_state="VALID", metrics=bundle.metrics, daily_navs=bundle.daily_navs,
    )
    reuse_bundle = SimulationAccountBundle(
        manual_sim_claim_id=reuse_cid, account_slot="02", auth_group_id="G1",
        scenario_id=plan02.scenario.scenario_id,
        manual_semantic_identity_sha256=plan02.manual_semantic_identity_sha256,
        config_sha256=plan02.config_sha256, external_run_id="run_reuse",
        status="completed", metrics=dict(bundle.metrics), daily_navs=list(bundle.daily_navs),
        three_state=ThreeDimensionalRunStatus("COMPUTED_PENDING_ARCHIVE", "PENDING", "VALID"),
        bundle_sha256=reuse_sha,
    )
    reuse_payload = ManualSimArchiveBridge.build_qe_archive_payload(
        plan=plan02, bundle=reuse_bundle, node_id="N_T", stage="RUNNING", node_revision=1,
        attempt_id="ATT_2", job_id="JOB_02_R", task_id="TASK_ALIAS",
        warehouse_lookup={"state": "EXACT_REUSE", "identity_sha256": plan02.manual_semantic_identity_sha256},
        in_flight_lookup={"state": "NO_MATCH", "identity_sha256": plan02.manual_semantic_identity_sha256},
        reuse_ref={"record_id": res["run_id"], "source_system": "manual_offline_sim", "source_type": "manual_account_study", "source_id": cid02, "source_sub_id": "02", "result_sha256": rb["experiment_runs"][0]["result_sha256"]},
    )
    assert export_hub_readback(repo, repo.store_terminal(reuse_payload), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_2", job_id="JOB_02_R", environment="DEV")["archive_readback"][0]["record_type"] == "reuse_reference"

    repo.readback_hashes[res["run_id"]] = "0" * 64
    with pytest.raises(HubArchiveExportError, match="ARCHIVE_READBACK_UNVERIFIED"):
        export_hub_readback(repo, RunSourceRecord(res["run_id"], "manual_offline_sim", "manual_account_study", cid02, "02"), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")


def test_p1_1_and_p1_2_forged_twap_slice_operator_timing_reconciled_qty_and_120s_delay_floor(tmp_path: Path) -> None:
    """P1-1 + P1-2: Forged is_twap_slice rejected, operator completion time & early-board re_orderable_qty applied before match, 120s delay floor enforced."""
    base_120 = BaseRuleContractV1(
        contract_id="BASE_120S", dataset_release="ds", dataset_manifest_sha256="f003224d" + "0" * 56,
        upstream_selection_sha256="1" * 64, date_start=date(2026, 5, 11), date_end=date(2026, 5, 12),
        security_registry_sha256="2" * 64, corporate_action_asset_sha256="3" * 64,
        account_feedback_delay_sec=120,
    )
    plans = compile_ten_accounts(base_120)
    plan01, plan02, plan05 = plans["01"], plans["02"], plans["05"]
    reg = make_registry()
    d1 = date(2026, 5, 11)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=0)
    b2 = make_bar(d1, 14, 32, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=0)

    # 1) Account 01 rejects caller-forged is_twap_slice=True!
    auth_f = ManualSimClaimAuthority(tmp_path / "hub_forged.sqlite")
    cid_f = _claim(auth_f, plan01, group="G1", job="j_forged")
    forged_twap = MatcherOrder(
        order_id="forged_1", parent_order_id="p_forged", account_id="ACC_01", symbol="002840.SZ",
        side=OrderSide.BUY, original_qty=600, remaining_qty=600, limit_price=Decimal("10.15"),
        order_effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST), frozen_plan_order=1, is_twap_slice=True,
    )
    with pytest.raises(ValueError, match="TWAP_MATCHED_FORGED_SLICE_PROVENANCE"):
        ManualOfflineSimulator(work_dir=tmp_path / "w_forged").run_account(
            plan=plan01, claim_id=cid_f, auth_group_id="G1", claim_authority=auth_f,
            matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={d1: [forged_twap]}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}},
            raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}}, required_trade_dates=[d1],
        )

    # Account 01 succeeds via runner TWAPAlgo generator
    auth_tw = ManualSimClaimAuthority(tmp_path / "hub_twap.sqlite")
    cid_tw = _claim(auth_tw, plan01, group="G1", job="j_twap")
    tw_b = ManualOfflineSimulator(work_dir=tmp_path / "w_twap").run_account(
        plan=plan01, claim_id=cid_tw, auth_group_id="G1", claim_authority=auth_tw,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={},
        twap_intents_by_date={d1: [{"parent_order_id": "pt1", "symbol": "002840.SZ", "side": "BUY", "total_qty": 600, "limit_price": "10.15"}]},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
        required_trade_dates=[d1],
    )
    assert tw_b.metrics["total_fills"] == 1 and tw_b.three_state.economic_validity_state == "VALID"

    # 2) Operator completion timestamp applied BEFORE matching (pushes 14:30:10 -> 14:31:20 so b1 14:31 skipped, fills on b2 14:32!)
    # AND 120s plan delay floor enforced even when matcher has default 65s delay!
    auth_op = ManualSimClaimAuthority(tmp_path / "hub_op.sqlite")
    cid_op = _claim(auth_op, plan02, group="G1", job="j_op")
    op_order = make_order("o_op", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))
    op_ev = OperatorEvent(
        event_id="ev_op", symbol="002840.SZ", action_type=OperatorActionType.NORMAL_BUY,
        market_occurred_at=datetime(2026, 5, 11, 14, 30, 50, tzinfo=CST),
        visible_at=datetime(2026, 5, 11, 14, 31, 0, tzinfo=CST),
        deadline_at=datetime(2026, 5, 11, 14, 57, 0, tzinfo=CST),
        duration_sec=20, frozen_plan_order=1, payload={"order_id": "o_op"},
    )
    # Spy on matcher/ledger confirmation timestamp via subclassed matcher or ledger check via checkpoint
    cp_op = tmp_path / "cp_op"
    sim_op = ManualOfflineSimulator(work_dir=tmp_path / "w_op")
    # Capture exact confirm_ts via wrapping apply_fill through a custom matcher check
    default_matcher = SharedMinuteCapacityMatcher(registry=reg, account_feedback_delay_sec=65)
    seen_confirms: list[datetime] = []
    orig_match = default_matcher.match_minute

    def _spy_match(*args: Any, **kwargs: Any) -> Any:
        outs = orig_match(*args, **kwargs)
        for o in outs:
            if o.filled_qty > 0 and o.receipt_confirmed_at is not None:
                seen_confirms.append(o.receipt_confirmed_at)
        return outs

    default_matcher.match_minute = _spy_match  # type: ignore[method-assign]
    b_op = sim_op.run_account(
        plan=plan02, claim_id=cid_op, auth_group_id="G1", claim_authority=auth_op,
        matcher=default_matcher, custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [op_order]}, bars_by_date_symbol={d1: {"002840.SZ": [b1, b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}}, required_trade_dates=[d1],
        operator_events_by_date={d1: [op_ev]}, checkpoint_dir=cp_op,
    )
    assert b_op.metrics["total_fills"] == 1
    assert op_order.order_effective_at == datetime(2026, 5, 11, 14, 31, 20, tzinfo=CST)
    # Filled on b2 (14:32:00); 120s plan floor requires confirm >= 14:34:00 (NOT +65s = 14:33:05!)
    assert seen_confirms == [b2.bar_start + timedelta(seconds=120)]

    # 3) Early-board reconciled re_orderable_qty applied BEFORE reservation & matching (prevents duplicate fill!)
    auth_eb = ManualSimClaimAuthority(tmp_path / "hub_eb.sqlite")
    cid_eb = _claim(auth_eb, plan05, group="G1", job="j_eb")
    tr = EarlyBoardIntentTracker("i_full", "002840.SZ", OrderSide.BUY, 1000)
    sealed_dn = make_bar(d1, 10, 10, high="9.10", low="9.00", close="9.00", up_limit="11.00", down_limit="9.00")
    tr.observe_touch_and_recheck(trigger_bar=sealed_dn, recheck_bar=sealed_dn, expected_order_effective_at=datetime(2026, 5, 11, 10, 13, 0, tzinfo=CST), order_id="e_buy_1")
    tr.record_known_fill(600)
    tr.request_cancel_remainder(datetime(2026, 5, 11, 14, 0, 20, tzinfo=CST))
    # Late report confirms remaining 400 filled -> re_orderable_qty == 0 -> replacement order of 400 MUST NOT fill!
    late_400 = LateFillReport("r_400", "e_buy_1", "002840.SZ", 400, Decimal("9.00"), datetime(2026, 5, 11, 13, 59, 0, tzinfo=CST), datetime(2026, 5, 11, 14, 1, 0, tzinfo=CST), True, True)
    repl_order = make_order("repl_400", account_id="ACC_05", qty=400, limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))
    b_eb = ManualOfflineSimulator(work_dir=tmp_path / "w_eb").run_account(
        plan=plan05, claim_id=cid_eb, auth_group_id="G1", claim_authority=auth_eb,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={d1: [repl_order]}, bars_by_date_symbol={d1: {"002840.SZ": [b1]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}}, required_trade_dates=[d1],
        early_board_reconciliations_by_date={d1: [(tr, datetime(2026, 5, 11, 14, 1, 15, tzinfo=CST), [late_400], datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST))]},
    )
    assert tr.re_orderable_qty == 0 and repl_order.remaining_qty == 0 and b_eb.metrics["total_fills"] == 0


def test_p1_4_day_end_unfilled_and_partial_unknown_checkpoint_parity_plus_c08_concurrency(tmp_path: Path) -> None:
    """P1-4 + C08: Identical day-end unfilled expiration & PARTIAL_UNKNOWN preservation across mid-run and final-day resume + concurrent claim authority."""
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan01, plan02, plan05 = plans["01"], plans["02"], plans["05"]
    reg = make_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    b2 = make_bar(d2, 14, 31, low="10.00", high="10.50", close="10.40", amount="1040000.00")

    def _orders_with_unfilled_day1() -> dict[date, list[MatcherOrder]]:
        return {
            d1: [
                make_order("o_fill", account_id="ACC_05", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
                # Unfillable on day 1 (limit 9.50 < low 9.90), would fill on day 2 if wrongly carried over!
                make_order("o_unfilled", account_id="ACC_05", limit_price="9.50", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST)),
            ],
        }

    def _unreconciled_tracker_day1() -> list[tuple[EarlyBoardIntentTracker, datetime | None, list[LateFillReport], datetime]]:
        tr = EarlyBoardIntentTracker("i_unk", "002840.SZ", OrderSide.SELL, 1000)
        sealed = make_bar(d1, 10, 10, high="11.00", low="10.90", close="11.00", up_limit="11.00", down_limit="9.00")
        tr.observe_touch_and_recheck(trigger_bar=sealed, recheck_bar=sealed, expected_order_effective_at=datetime(2026, 5, 11, 10, 13, 0, tzinfo=CST), order_id="e_unk")
        tr.request_cancel_remainder(datetime(2026, 5, 11, 14, 0, 20, tzinfo=CST))
        bad_rep = LateFillReport("r_bad", "e_unk", "002840.SZ", 100, Decimal("11.00"), datetime(2026, 5, 11, 13, 59, 0, tzinfo=CST), datetime(2026, 5, 11, 14, 1, 0, tzinfo=CST), False, True)
        return [(tr, datetime(2026, 5, 11, 14, 1, 15, tzinfo=CST), [bad_rep], datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST))]

    # Continuous 2-day run with unfilled day-1 order AND unresolved day-1 early-board report -> PARTIAL_UNKNOWN
    auth_full = ManualSimClaimAuthority(tmp_path / "hub_full.sqlite")
    cid_full = _claim(auth_full, plan05, group="G1", job="cp_full")
    cp_dir = tmp_path / "cp"
    full = ManualOfflineSimulator(work_dir=tmp_path / "full").run_account(
        plan=plan05, claim_id=cid_full, auth_group_id="G1", claim_authority=auth_full,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date=_orders_with_unfilled_day1(),
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}},
        required_trade_dates=[d1, d2],
        early_board_reconciliations_by_date={d1: _unreconciled_tracker_day1()},
        checkpoint_dir=cp_dir,
    )
    assert full.metrics["total_fills"] == 1
    assert full.three_state.economic_validity_state == "PARTIAL_UNKNOWN"

    # Helper to clone the exact claim_id in an isolated crash-recovery authority DB so bundle_sha256 is directly comparable
    def _make_inflight_recovery_auth(db_file: Path) -> tuple[ManualSimClaimAuthority, str]:
        a = ManualSimClaimAuthority(db_file)
        with a._connect() as conn:
            now = a._now_iso()
            conn.execute(
                "INSERT INTO manual_sim_claims VALUES (?, 'G1', '05', ?, 'cp_rec', 'EXTERNAL_OUTCOME_UNKNOWN', ?, ?, ?)",
                (cid_full, plan05.manual_semantic_identity_sha256, full.external_run_id, now, now),
            )
            conn.execute(
                "INSERT INTO manual_sim_claim_executions VALUES (?, ?, 'G1', '05', ?, 'IN_FLIGHT', 'own_crashed', NULL, 0, NULL, NULL, 'crashed_dir', ?)",
                (cid_full, plan05.manual_semantic_identity_sha256, full.external_run_id, now),
            )
            conn.execute(
                "INSERT INTO manual_sim_economic_starts (claim_id, canonical_economic_identity_sha256, auth_group_id, account_slot, work_dir, started_at) VALUES (?, ?, 'G1', '05', 'crashed_dir', ?)",
                (cid_full, plan05.manual_semantic_identity_sha256, now),
            )
        tok = a.acquire_recovery_ownership(
            claim_id=cid_full, canonical_economic_identity_sha256=plan05.manual_semantic_identity_sha256,
            auth_group_id="G1", account_slot="05",
        )
        return a, tok

    # 1) Resume after day 1 -> unfilled day-1 order does NOT fill on day 2, PARTIAL_UNKNOWN preserved, bundle byte-for-byte identical!
    auth_r1, tok_r1 = _make_inflight_recovery_auth(tmp_path / "hub_r1.sqlite")
    res1 = ManualOfflineSimulator(work_dir=tmp_path / "res1").run_account(
        plan=plan05, claim_id=cid_full, auth_group_id="G1", claim_authority=auth_r1,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date=_orders_with_unfilled_day1(),
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}},
        required_trade_dates=[d1, d2],
        resume_from=cp_dir / f"checkpoint_{d1.isoformat()}.json", recovery_owner_token=tok_r1,
    )
    assert res1 == full and auth_r1.economic_start_count(claim_id=cid_full) == 1

    # 2) Resume from FINAL-DAY checkpoint -> preserves exact marked NAV, PARTIAL_UNKNOWN, AND exact bundle_sha256!
    auth_r2, tok_r2 = _make_inflight_recovery_auth(tmp_path / "hub_r2.sqlite")
    res_final = ManualOfflineSimulator(work_dir=tmp_path / "res_final").run_account(
        plan=plan05, claim_id=cid_full, auth_group_id="G1", claim_authority=auth_r2,
        matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg),
        orders_by_date={},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}},
        required_trade_dates=[d1, d2],
        resume_from=cp_dir / f"checkpoint_{d2.isoformat()}.json", recovery_owner_token=tok_r2,
    )
    assert res_final == full and res_final.three_state.economic_validity_state == "PARTIAL_UNKNOWN"

    # Concurrent claim_slot with same economic identity & different job_name -> strictly 1 winner + sequential gate
    auth2 = ManualSimClaimAuthority(tmp_path / "hub_conc.sqlite")
    with pytest.raises(ClaimAuthorityError, match="SLOT_OWNED_BY_QE"):
        auth2.claim_slot(auth_group_id="G1", account_slot="11", canonical_economic_identity_sha256=plan01.manual_semantic_identity_sha256, job_name="bad")
    with pytest.raises(ClaimAuthorityError, match="SEQUENTIAL_SLOT_GATE_BLOCKED"):
        auth2.claim_slot(auth_group_id="G1", account_slot="02", canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, job_name="early")
    with ThreadPoolExecutor(max_workers=6) as pool:
        decs = list(pool.map(lambda i: auth2.claim_slot(auth_group_id="G1", account_slot="01", canonical_economic_identity_sha256=plan01.manual_semantic_identity_sha256, job_name=f"job_{i}"), range(6)))
    winners = [d for d in decs if d.action == "CLAIMED_NEW"]
    assert len(winners) == 1 and len([d for d in decs if d.action == "IN_FLIGHT_FOLLOW"]) == 5
    auth2.mark_outcome_unknown(winners[0].claim_id)
    with pytest.raises(ClaimAuthorityError, match="UNPROVEN_ZERO_START_RELEASE_FORBIDDEN"):
        auth2.release_confirmed_unstarted(winners[0].claim_id, positive_zero_start_proof={"zero_started": True, "zero_in_flight": False})
    auth2.mark_archived_verified(winners[0].claim_id, external_run_id="run_01")
    assert auth2.claim_slot(auth_group_id="G1", account_slot="02", canonical_economic_identity_sha256=plan02.manual_semantic_identity_sha256, job_name="j02").action == "CLAIMED_NEW"


def test_p1_5_router_and_repository_reverse_config_sha256_fallback_and_collision(monkeypatch: pytest.MonkeyPatch) -> None:
    """P1-5: Both forward collision (same config_sha256, diff seed -> NEAR_MATCH) AND reverse mismatch (diff config_sha256, same identity -> EXACT_REUSE via fallback!)."""
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    raw_id = plan02.semantic_identity.model_dump(mode="python")
    stored_cfg_sha = plan02.config_sha256
    alt_cfg_sha = "f" * 64
    cols = [(c,) for c in ("run_id", "source_system", "source_type", "source_id", "source_sub_id", "result_fingerprint", "legacy_factors", "config_sha256", "identity")]

    class _Cur:
        def __init__(self, row_identity: dict[str, Any]) -> None:
            self.row_identity = row_identity
            self.description: list[tuple[str]] = []
            self._rows: list[tuple[Any, ...]] = []
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql: str, params: Any = None) -> None:
            if "FROM qe_archive.run r" in sql:
                self.description = cols
                if "AND c.config_sha256 = %s" in sql and params[1] != stored_cfg_sha:
                    self._rows = []  # Prefilter misses when caller passes mismatched config_sha256!
                else:
                    self._rows = [("run_owner", "manual_offline_sim", "manual_account_study", "c_old", "02", "a" * 64, [], stored_cfg_sha, self.row_identity)]
            else:
                self.description, self._rows = [("record_id",), ("identity",), ("legacy_factors",)], []
        def fetchall(self): return self._rows

    @contextmanager
    def _prov_col():
        yield type("_C", (), {"cursor": lambda self: _Cur({**raw_id, "random_seed": 777})})()

    monkeypatch.setattr(qe_router, "get_repository", lambda: QEArchiveRepository(connection_provider=_prov_col))
    resp = qe_router.check_qe_archive_duplicate({**raw_id, "config_sha256": stored_cfg_sha, "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA})
    assert resp["data"]["state"] == "NEAR_MATCH" and "random_seed" in resp["data"]["differences"]

    @contextmanager
    def _prov_rev():
        yield type("_C", (), {"cursor": lambda self: _Cur(raw_id)})()

    repo_rev = QEArchiveRepository(connection_provider=_prov_rev)
    monkeypatch.setattr(repo_rev, "get_committed_run_readback", lambda s: {"logical_experiment_id": "x", "status": "completed", "research_valid": True, "config_sha256": stored_cfg_sha, "canonical_config": {}, "factor_list": [], "factor_count": 0, "config_capture_complete": True, "metrics": [], "raw_payloads": []})
    monkeypatch.setattr("backend.services.qe_archive.verified_readback.committed_readback_sha256", lambda obs: "a" * 64)
    monkeypatch.setattr(qe_router, "get_repository", lambda: repo_rev)
    rev_resp = qe_router.check_qe_archive_duplicate({**raw_id, "config_sha256": alt_cfg_sha, "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA})
    assert rev_resp["data"]["state"] == "EXACT_REUSE" and rev_resp["data"]["reference"] == "run_owner"

    with pytest.raises(HTTPException) as exc:
        qe_router.check_qe_archive_duplicate({**raw_id, "identity_protocol": IDENTITY_SCHEMA})
    assert exc.value.status_code == 400
    assert ManualSimArchiveBridge.map_dedup_to_hub_state(warehouse_response={"state": "NO_MATCH"}, in_flight_response={"state": "NO_MATCH"})["hub_state"] == "DISTINCT"
    assert ManualSimArchiveBridge.map_dedup_to_hub_state(warehouse_response={"state": "NO_MATCH"}, in_flight_response={"state": "IN_FLIGHT_FOLLOW", "reference": "e1"})["allow_launch"] is False
