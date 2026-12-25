"""C08 / D-05 / R1-fix tests: authoritative claim, durable lock, tamper-proof retry, scenario-bound runner, full checkpoint parity, reverse config_sha256 fallback."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime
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
    validate_manual_sim_claim_id,
)
from backend.services.manual_offline_sim.checkpoint_store import ClaimAuthorityError, ManualSimClaimAuthority
from backend.services.manual_offline_sim.data_pit_adapter import QuoteCustodyCatalog
from backend.services.manual_offline_sim.early_board_fsm import EarlyBoardIntentTracker, LateFillReport
from backend.services.manual_offline_sim.shared_capacity_matcher import SharedMinuteCapacityMatcher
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


def test_p0_claim_authority_durable_lock_tamper_guard_and_scenario_enforcement(tmp_path: Path) -> None:
    """Covers R1 P0-1, P0-2, P1-1, P1-2 through the actual ManualOfflineSimulator.run_account path."""
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan01, plan02 = plans["01"], plans["02"]
    reg = make_registry()
    auth = ManualSimClaimAuthority(tmp_path / "hub.sqlite")
    sim = ManualOfflineSimulator(work_dir=tmp_path / "w1")

    # P0-1: Invented claim_id="abcdef" rejected!
    with pytest.raises(ManualSimClaimRequiredError):
        validate_manual_sim_claim_id("")
    with pytest.raises(ManualSimClaimRequiredError, match="UNISSUED_CLAIM_ID"):
        sim.run_account(plan=plan02, claim_id="abcdef", claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={})

    cid02 = _claim(auth, plan02, job="j02")
    # P0-1: Mismatched plan under same claim rejected!
    with pytest.raises(ManualSimClaimRequiredError, match="CLAIM_IDENTITY_CONFLICT"):
        sim.run_account(plan=plan01, claim_id=cid02, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={})

    # P0-2: Empty trading days -> INVALID + COMPUTED_PENDING_ARCHIVE (never VALID or ARCHIVED_VERIFIED!)
    empty_b = ManualOfflineSimulator(work_dir=tmp_path / "w_empty").run_account(
        plan=plan02, claim_id=cid02, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={},
        required_trade_dates=[date(2026, 5, 11)],
    )
    assert empty_b.three_state.economic_validity_state == "INVALID"
    assert empty_b.three_state.warehouse_archive_state == "COMPUTED_PENDING_ARCHIVE"

    # P0-1: Restarted second worker sharing work_dir returns identical sealed bundle with durable start count == 1!
    sim_restart = ManualOfflineSimulator(work_dir=tmp_path / "w_empty")
    assert sim_restart.run_account(plan=plan02, claim_id=cid02, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={}) == empty_b
    assert sim_restart.durable_economic_start_count() == 1

    # P0-1: Pre-existing in-flight acceptance without sealed bundle blocks concurrent second worker!
    cid03 = _claim(auth, plans["03"], job="j03")
    shared_dir = tmp_path / "w_race"
    shared_dir.mkdir()
    (shared_dir / f"acceptance_{cid03}.json").write_text(json.dumps({"manual_sim_claim_id": cid03, "canonical_economic_identity_sha256": plans["03"].manual_semantic_identity_sha256, "account_slot": "03", "external_run_id": "r1"}), encoding="utf-8")
    with pytest.raises(ManualSimInFlightConflictError, match="CLAIM_ALREADY_ACCEPTED_IN_FLIGHT"):
        ManualOfflineSimulator(work_dir=shared_dir).run_account(plan=plans["03"], claim_id=cid03, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg), custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={}, bars_by_date_symbol={}, raw_marks_by_date={})

    # P1-1 & P1-2: Account 01 rejects unsliced manual order; fresh 150-share buy rejected in run_account; receipt_confirmed_at > bar_end!
    d1 = date(2026, 5, 11)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=60)
    cid01 = _claim(auth, plan01, job="j01")
    with pytest.raises(ValueError, match="TWAP_MATCHED_REQUIRES_PURE_TWAP_SLICES"):
        ManualOfflineSimulator(work_dir=tmp_path / "w_01_bad").run_account(
            plan=plan01, claim_id=cid01, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
            custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={d1: [make_order("o_unsliced", account_id="ACC_01", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))]},
            bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
        )

    # Account 01 succeeds via pure TWAP intents & fresh 150-share buy on manual account fails board-lot admission!
    twap_b = ManualOfflineSimulator(work_dir=tmp_path / "w_01_ok").run_account(
        plan=plan01, claim_id=cid01, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={},
        twap_intents_by_date={d1: [{"parent_order_id": "pt1", "symbol": "002840.SZ", "side": "BUY", "total_qty": 600, "limit_price": "10.15"}]},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
    )
    assert twap_b.metrics["total_fills"] == 1 and twap_b.three_state.economic_validity_state == "VALID"

    cid04 = _claim(auth, plans["04"], job="j04")
    with pytest.raises(ValueError, match="violates board-lot rule"):
        ManualOfflineSimulator(work_dir=tmp_path / "w_04_badlot").run_account(
            plan=plans["04"], claim_id=cid04, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
            custody_catalog=QuoteCustodyCatalog(reg),
            orders_by_date={d1: [make_order("o_bad150", account_id="ACC_04", qty=150, limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))]},
            bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
        )

    # P1-1: Late unverified early-board cancellation in run_account -> PARTIAL_UNKNOWN
    cid05 = _claim(auth, plans["05"], job="j05")
    tr = EarlyBoardIntentTracker("i1", "002840.SZ", OrderSide.SELL, 1000)
    sealed = make_bar(d1, 10, 10, high="11.00", low="10.90", close="11.00", up_limit="11.00", down_limit="9.00")
    tr.observe_touch_and_recheck(trigger_bar=sealed, recheck_bar=sealed, expected_order_effective_at=datetime(2026, 5, 11, 10, 13, 0, tzinfo=CST), order_id="e1")
    tr.request_cancel_remainder(datetime(2026, 5, 11, 14, 0, 20, tzinfo=CST))
    bad_rep = LateFillReport("r_bad", "e1", "002840.SZ", 100, Decimal("11.00"), datetime(2026, 5, 11, 13, 59, 0, tzinfo=CST), datetime(2026, 5, 11, 14, 1, 0, tzinfo=CST), False, True)
    b05 = ManualOfflineSimulator(work_dir=tmp_path / "w_05").run_account(
        plan=plans["05"], claim_id=cid05, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {}},
        early_board_reconciliations_by_date={d1: [(tr, datetime(2026, 5, 11, 14, 1, 15, tzinfo=CST), [bad_rep], datetime(2026, 5, 11, 14, 30, 0, tzinfo=CST))]},
    )
    assert b05.three_state.economic_validity_state == "PARTIAL_UNKNOWN"


def test_qe_archive_true_readback_reuse_failed_skipped_and_prewrite_tamper_zero_writes(tmp_path: Path) -> None:
    """C08 + P0-2: True readback, EXACT_REUSE owner check, FAILED/SKIPPED, and pre-write tamper rejection with 0 writes."""
    plan02 = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))["02"]
    reg = make_registry()
    auth = ManualSimClaimAuthority(tmp_path / "hub.sqlite")
    cid = _claim(auth, plan02, job="j_primary")
    d1 = date(2026, 5, 11)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00", receipt_offset_sec=60)
    o1 = make_order("o1", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))
    bundle = ManualOfflineSimulator(work_dir=tmp_path / "sim").run_account(
        plan=plan02, claim_id=cid, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={d1: [o1]},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}}, raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}},
    )
    assert bundle.three_state.warehouse_archive_state == "COMPUTED_PENDING_ARCHIVE"

    # Reject DISTINCT unless BOTH channels prove DISTINCT
    with pytest.raises(ValueError, match="DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED"):
        ManualSimArchiveBridge.build_qe_archive_payload(
            plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="A1", job_id="J1", task_id="T1",
            duplicate_state="DISTINCT", warehouse_proof_state="DISTINCT", in_flight_proof_state="NEAR_MATCH",
        )

    payload = ManualSimArchiveBridge.build_qe_archive_payload(
        plan=plan02, bundle=bundle, node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", task_id="TASK_PRIMARY",
        duplicate_state="DISTINCT", warehouse_proof_state="DISTINCT", in_flight_proof_state="DISTINCT",
    )
    # P0-2: Tampering with saved bundle before retry -> raises SEALED_BUNDLE_TAMPERED with ZERO writer calls!
    bf_path = ManualSimArchiveBridge.save_bundle(tmp_path / "sealed.json", bundle, payload)
    tampered = json.loads(bf_path.read_text(encoding="utf-8"))
    tampered["archive_payload"]["metrics"]["total_return"] = 99.9
    tampered_path = tmp_path / "tampered.json"
    tampered_path.write_text(json.dumps(tampered), encoding="utf-8")
    writer_calls = 0

    def _spy_writer(p):
        nonlocal writer_calls
        writer_calls += 1
        return repo.store_completed(p)

    repo = InMemoryQEArchiveRepo()
    with pytest.raises(ValueError, match="SEALED_BUNDLE_TAMPERED"):
        ManualSimArchiveBridge.retry_archive_from_bundle(
            bundle_path=tampered_path, archive_writer=_spy_writer, repository=repo,
            node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV",
        )
    assert writer_calls == 0

    # Valid sealed bundle -> writes once & promotes to ARCHIVED_VERIFIED only after real readback!
    res = ManualSimArchiveBridge.retry_archive_from_bundle(
        bundle_path=bf_path, archive_writer=_spy_writer, repository=repo,
        node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV",
    )
    assert writer_calls == 1 and res["warehouse_archive_state"] == "ARCHIVED_VERIFIED"
    rb = res["readback"]
    assert rb["archive_readback"][0]["duplicate_check"]["identity_protocol"] == MANUAL_SIM_IDENTITY_SCHEMA

    # EXACT_REUSE + FAILED/SKIPPED + tamper after store
    reuse_payload = ManualSimArchiveBridge.build_qe_archive_payload(
        plan=plan02, bundle=deepcopy(bundle), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_2", job_id="JOB_02_R", task_id="TASK_ALIAS",
        duplicate_state="EXACT_REUSE", warehouse_proof_state="EXACT_REUSE", in_flight_proof_state="DISTINCT",
        reuse_ref={"record_id": res["run_id"], "source_system": "manual_offline_sim", "source_type": "manual_account_study", "source_id": cid, "source_sub_id": "02", "result_sha256": rb["experiment_runs"][0]["result_sha256"]},
    )
    reuse_payload["source_id"] = reuse_payload["external_job_id"] = "msim_claim_reuse_02"
    reuse_payload["hub_archive_evidence"]["result"]["source"]["source_id"] = reuse_payload["hub_archive_evidence"]["result"]["source"]["external_job_id"] = "msim_claim_reuse_02"
    assert export_hub_readback(repo, repo.store_terminal(reuse_payload), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_2", job_id="JOB_02_R", environment="DEV")["archive_readback"][0]["record_type"] == "reuse_reference"

    for st, exp in (("failed", "FAILED_ARCHIVED"), ("skipped", "SKIPPED_ARCHIVED")):
        tp = deepcopy(payload)
        tp["status"], tp["source_id"], tp["external_job_id"] = st, f"msim_claim_{st}", f"msim_claim_{st}"
        tp["hub_archive_evidence"]["result"]["state"], tp["hub_archive_evidence"]["result"]["reason"] = st.upper(), f"REASON_{st.upper()}"
        tp["hub_archive_evidence"]["result"]["source"]["source_id"] = tp["hub_archive_evidence"]["result"]["source"]["external_job_id"] = f"msim_claim_{st}"
        assert export_hub_readback(repo, repo.store_terminal(tp), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")["archive_readback"][0]["archive_state"] == exp

    repo.readback_hashes[res["run_id"]] = "0" * 64
    with pytest.raises(HubArchiveExportError, match="ARCHIVE_READBACK_UNVERIFIED"):
        export_hub_readback(repo, RunSourceRecord(res["run_id"], "manual_offline_sim", "manual_account_study", cid, "02"), node_id="N_T", stage="RUNNING", node_revision=1, attempt_id="ATT_1", job_id="JOB_02", environment="DEV")


def test_p1_4_full_bundle_checkpoint_resume_parity_and_c08_concurrency(tmp_path: Path) -> None:
    """P1-4 + C08: Full bundle & digest parity on mid-run and final-day-with-holdings resume + concurrent claim authority."""
    plans = compile_ten_accounts(make_base_contract(contract_id="BASE_C08", date_start=date(2026, 5, 11), date_end=date(2026, 5, 12)))
    plan01, plan02 = plans["01"], plans["02"]
    reg = make_registry()
    d1, d2 = date(2026, 5, 11), date(2026, 5, 12)
    b1 = make_bar(d1, 14, 31, low="9.90", high="10.20", close="10.10", amount="1010000.00")
    b2 = make_bar(d2, 14, 31, low="10.00", high="10.50", close="10.40", amount="1040000.00")

    def _orders_hold():
        return {d1: [make_order("o1", limit_price="10.15", effective_at=datetime(2026, 5, 11, 14, 30, 10, tzinfo=CST))]}

    auth = ManualSimClaimAuthority(tmp_path / "hub_cp.sqlite")
    cid = _claim(auth, plan02, job="cp_job")
    cp_dir = tmp_path / "cp"
    full = ManualOfflineSimulator(work_dir=tmp_path / "full").run_account(
        plan=plan02, claim_id=cid, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date=_orders_hold(),
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}}, checkpoint_dir=cp_dir,
    )
    # 1) Resume after day 1 -> ENTIRE bundle & digest byte-for-byte identical (metrics, fees, fills, daily_navs, bundle_sha256!)
    res1 = ManualOfflineSimulator(work_dir=tmp_path / "res1").run_account(
        plan=plan02, claim_id=cid, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date=_orders_hold(),
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}},
        resume_from=cp_dir / f"checkpoint_{d1.isoformat()}.json",
    )
    assert res1 == full

    # 2) Resume from FINAL-DAY checkpoint with open holdings -> preserves exact marked NAV & bundle_sha256 (not raw cash!)
    res_final = ManualOfflineSimulator(work_dir=tmp_path / "res_final").run_account(
        plan=plan02, claim_id=cid, claim_authority=auth, matcher=SharedMinuteCapacityMatcher(registry=reg),
        custody_catalog=QuoteCustodyCatalog(reg), orders_by_date={},
        bars_by_date_symbol={d1: {"002840.SZ": [b1]}, d2: {"002840.SZ": [b2]}},
        raw_marks_by_date={d1: {"002840.SZ": Decimal("10.10")}, d2: {"002840.SZ": Decimal("10.40")}},
        resume_from=cp_dir / f"checkpoint_{d2.isoformat()}.json",
    )
    assert res_final == full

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

    # 1) Forward collision: same config_sha256, different random_seed -> NEAR_MATCH
    @contextmanager
    def _prov_col():
        yield type("_C", (), {"cursor": lambda self: _Cur({**raw_id, "random_seed": 777})})()

    monkeypatch.setattr(qe_router, "get_repository", lambda: QEArchiveRepository(connection_provider=_prov_col))
    resp = qe_router.check_qe_archive_duplicate({**raw_id, "config_sha256": stored_cfg_sha, "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA})
    assert resp["data"]["state"] == "NEAR_MATCH" and "random_seed" in resp["data"]["differences"]

    # 2) Reverse mismatch (P1-5): caller passes WRONG config_sha256 (alt_cfg_sha), identical economic identity -> MUST fall back and find owner!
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
