"""Manual-sim archive bridge, claim-id idempotent enforcement, and offline simulator runner (C08 / D-05)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

from backend.services.qe_archive.models import RunSourceRecord, sha256_json
from backend.services.qe_archive.semantic_identity import IDENTITY_PARAM, MANUAL_SIM_IDENTITY_SCHEMA
from backend.services.qe_archive.verified_readback import HUB_ARCHIVE_SCHEMA, export_hub_readback

from .checkpoint_store import CheckpointStore
from .contracts import (
    CompiledManualPlan,
    MANUAL_SIM_SOURCE_SYSTEM,
    MANUAL_SIM_SOURCE_TYPE,
    canonical_json,
    sha256_canonical,
)
from .data_pit_adapter import ObservedMinuteBar, QuoteCustodyCatalog
from .ledger_accounting import ManualAccountLedger
from .shared_capacity_matcher import AccountMinuteCapacityPool, MatcherOrder, SharedMinuteCapacityMatcher


WarehouseArchiveState = Literal[
    "ARCHIVED_VERIFIED",
    "COMPUTED_PENDING_ARCHIVE",
    "FAILED_ARCHIVED",
    "SKIPPED_ARCHIVED",
]
HubAcceptanceState = Literal["ACCEPTED", "REJECTED", "PENDING"]
EconomicValidityState = Literal["VALID", "PARTIAL_UNKNOWN", "INVALID"]


class ManualSimClaimRequiredError(ValueError):
    """Raised when AIstock simulation is launched without a valid Hub manual_sim_claim_id."""

    def __init__(self, message: str = "valid manual_sim_claim_id from Hub is required") -> None:
        super().__init__(f"MANUAL_SIM_CLAIM_ID_REQUIRED: {message}")
        self.reason_code = "MANUAL_SIM_CLAIM_ID_REQUIRED"


def validate_manual_sim_claim_id(claim_id: Any) -> str:
    if not isinstance(claim_id, str) or not claim_id.strip():
        raise ManualSimClaimRequiredError("missing or blank manual_sim_claim_id")
    cleaned = claim_id.strip()
    if len(cleaned) < 6 or len(cleaned) > 128:
        raise ManualSimClaimRequiredError("manual_sim_claim_id length must be between 6 and 128 chars")
    return cleaned


@dataclass(frozen=True)
class ThreeDimensionalRunStatus:
    warehouse_archive_state: WarehouseArchiveState
    hub_acceptance_state: HubAcceptanceState
    economic_validity_state: EconomicValidityState


@dataclass(frozen=True)
class SimulationAccountBundle:
    manual_sim_claim_id: str
    account_slot: str
    scenario_id: str
    manual_semantic_identity_sha256: str
    config_sha256: str
    external_run_id: str
    status: Literal["completed", "failed", "skipped"]
    metrics: dict[str, Any]
    daily_navs: list[dict[str, Any]]
    three_state: ThreeDimensionalRunStatus
    bundle_sha256: str
    non_success_reason: str | None = None


class ManualSimArchiveBridge:
    """Bridges manual_offline_sim sealed bundles with PR #7667 qe_archive & Hub readback."""

    @staticmethod
    def map_dedup_to_hub_state(
        *,
        warehouse_response: Mapping[str, Any],
        in_flight_response: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Explicit AIstock dedup/check -> Hub ExperimentDuplicateCheck state transition (v1.3 Section 4.9)."""
        w_state = str(warehouse_response.get("state") or "")
        i_state = str(in_flight_response.get("state") or "")
        if "IDENTITY_INCOMPLETE" in {w_state, i_state}:
            missing = sorted(
                set(warehouse_response.get("missing_identity") or [])
                | set(in_flight_response.get("missing_identity") or [])
            )
            return {"hub_state": "INCOMPLETE_IDENTITY", "allow_launch": False, "missing_identity": missing}
        if i_state == "IN_FLIGHT_FOLLOW":
            return {
                "hub_state": "IN_FLIGHT_FOLLOW",
                "allow_launch": False,
                "reference": in_flight_response.get("reference"),
            }
        if w_state == "EXACT_REUSE":
            return {
                "hub_state": "EXACT_REUSE",
                "allow_launch": False,
                "reference": warehouse_response.get("reference"),
            }
        if "NEAR_MATCH" in {w_state, i_state}:
            diffs = list(warehouse_response.get("differences") or in_flight_response.get("differences") or [])
            return {"hub_state": "NEAR_MATCH", "allow_launch": True, "differences": diffs}
        # NO_MATCH requires BOTH channels independently proving NO_MATCH before Hub DISTINCT!
        if w_state == "NO_MATCH" and i_state == "NO_MATCH":
            return {"hub_state": "DISTINCT", "allow_launch": True}
        return {
            "hub_state": "INCOMPLETE_IDENTITY",
            "allow_launch": False,
            "missing_identity": ["dual_channel_proof_incomplete"],
        }

    @staticmethod
    def build_qe_archive_payload(
        *,
        plan: CompiledManualPlan,
        bundle: SimulationAccountBundle,
        node_id: str,
        stage: str,
        node_revision: int,
        attempt_id: str,
        job_id: str,
        task_id: str,
        duplicate_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] = "DISTINCT",
        warehouse_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] = "DISTINCT",
        in_flight_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"] = "DISTINCT",
        differences: Sequence[str] = (),
        reuse_ref: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build a factorless manual_offline_sim archive payload compliant with v1.3 Section 4.9."""
        claim_id = validate_manual_sim_claim_id(bundle.manual_sim_claim_id)
        identity_dict = plan.semantic_identity.model_dump(mode="python")
        identity_sha = plan.manual_semantic_identity_sha256

        result_state = {"completed": "SUCCEEDED", "failed": "FAILED", "skipped": "SKIPPED"}[bundle.status]
        source_dict = {
            "task_id": task_id,
            "attempt_id": attempt_id,
            "job_id": job_id,
            "external_job_id": claim_id,
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "source_type": MANUAL_SIM_SOURCE_TYPE,
            "source_id": claim_id,
            "source_sub_id": bundle.account_slot,
        }
        result_obj: dict[str, Any] = {
            "type": "EXPERIMENT_RESULT",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "node_id": node_id,
            "stage": stage,
            "node_revision": node_revision,
            "source": source_dict,
            "state": result_state,
            "metrics": dict(bundle.metrics),
        }
        if result_state != "SUCCEEDED":
            result_obj["reason"] = bundle.non_success_reason or "MANUAL_SIM_NON_SUCCESS"

        warehouse_proof = {
            "type": "EXPERIMENT_DUPLICATE_CHECK",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "channel": "WAREHOUSE",
            "state": warehouse_proof_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        in_flight_proof = {
            "type": "EXPERIMENT_DUPLICATE_CHECK",
            "schema_version": HUB_ARCHIVE_SCHEMA,
            "channel": "IN_FLIGHT",
            "state": in_flight_proof_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        dup_check = {
            "state": duplicate_state,
            "identity_sha256": identity_sha,
            "factor_list": [],
            "missing_identity": [],
            "differences": list(differences),
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "identity_protocol": MANUAL_SIM_IDENTITY_SCHEMA,
        }
        hub_evidence: dict[str, Any] = {
            "result": result_obj,
            "duplicate_check": dup_check,
            "warehouse": warehouse_proof,
            "in_flight": in_flight_proof,
        }
        if reuse_ref is not None:
            hub_evidence["reuse_ref"] = dict(reuse_ref)

        return {
            "source_system": MANUAL_SIM_SOURCE_SYSTEM,
            "source_id": claim_id,
            "source_sub_id": bundle.account_slot,
            "external_job_id": claim_id,
            "manual_sim_claim_id": claim_id,
            "logical_experiment_id": f"manual_sim:{identity_sha[:24]}",
            "task_id": task_id,
            "node_id": node_id,
            "status": bundle.status,
            "factor_list": [],
            "canonical_config": {
                "base_rule_contract_sha256": plan.base_contract.base_rule_contract_sha256,
                "compiled_scenario_canonical_json": plan.compiled_scenario_canonical_json,
                "manual_sim_claim_id": claim_id,
                "backtest_start": plan.base_contract.date_start.isoformat(),
                "backtest_end": plan.base_contract.date_end.isoformat(),
            },
            "data_split": {
                "backtest_start": plan.base_contract.date_start.isoformat(),
                "backtest_end": plan.base_contract.date_end.isoformat(),
            },
            "runtime_flags": {
                IDENTITY_PARAM: identity_dict,
                "manual_sim_claim_id": claim_id,
            },
            "metrics": dict(bundle.metrics),
            "enhanced_metrics": {"daily_navs": list(bundle.daily_navs)},
            "hub_archive_evidence": hub_evidence,
        }

    @staticmethod
    def save_bundle(bundle_path: Path, bundle: SimulationAccountBundle, archive_payload: Mapping[str, Any]) -> Path:
        bundle_path = Path(bundle_path)
        bundle_path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "bundle": {
                "manual_sim_claim_id": bundle.manual_sim_claim_id,
                "account_slot": bundle.account_slot,
                "scenario_id": bundle.scenario_id,
                "manual_semantic_identity_sha256": bundle.manual_semantic_identity_sha256,
                "config_sha256": bundle.config_sha256,
                "external_run_id": bundle.external_run_id,
                "status": bundle.status,
                "metrics": bundle.metrics,
                "daily_navs": bundle.daily_navs,
                "three_state": {
                    "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
                    "hub_acceptance_state": bundle.three_state.hub_acceptance_state,
                    "economic_validity_state": bundle.three_state.economic_validity_state,
                },
                "bundle_sha256": bundle.bundle_sha256,
                "non_success_reason": bundle.non_success_reason,
            },
            "archive_payload": dict(archive_payload),
        }
        tmp = bundle_path.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(record), encoding="utf-8")
        os.replace(tmp, bundle_path)
        return bundle_path

    @staticmethod
    def retry_archive_from_bundle(
        *,
        bundle_path: Path,
        archive_writer: Any,
        repository: Any,
        node_id: str,
        stage: str,
        node_revision: int,
        attempt_id: str,
        job_id: str,
        environment: str,
    ) -> dict[str, Any]:
        """Backfill-only archive retry from a sealed COMPUTED_PENDING_ARCHIVE bundle (ZERO recomputation)."""
        saved = json.loads(Path(bundle_path).read_text(encoding="utf-8"))
        bundle_data = saved["bundle"]
        archive_payload = saved["archive_payload"]
        claim_id = validate_manual_sim_claim_id(bundle_data["manual_sim_claim_id"])

        written = archive_writer(archive_payload)
        run_id = written["run_id"]
        source = RunSourceRecord(
            run_id=run_id,
            source_system=MANUAL_SIM_SOURCE_SYSTEM,
            source_type=MANUAL_SIM_SOURCE_TYPE,
            source_id=claim_id,
            source_sub_id=bundle_data["account_slot"],
        )
        readback = export_hub_readback(
            repository,
            source,
            node_id=node_id,
            stage=stage,
            node_revision=node_revision,
            attempt_id=attempt_id,
            job_id=job_id,
            environment=environment,
        )
        return {
            "recomputed": False,
            "backfill_only": True,
            "manual_sim_claim_id": claim_id,
            "run_id": run_id,
            "readback": readback,
        }


class ManualOfflineSimulator:
    """Idempotent claim-bound offline simulator runner (forbids launching without valid claim_id)."""

    def __init__(self, *, work_dir: Path) -> None:
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self._executed_claims: dict[str, SimulationAccountBundle] = {}
        self.economic_start_count: int = 0

    def query_claim_state(self, claim_id: str) -> dict[str, Any]:
        """Read-only reconciliation probe by Hub upon disconnect / lost receipt."""
        bundle = self._executed_claims.get(claim_id)
        if bundle is not None:
            return {
                "found": True,
                "manual_sim_claim_id": claim_id,
                "external_run_id": bundle.external_run_id,
                "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
                "bundle_sha256": bundle.bundle_sha256,
            }
        bundle_file = self.work_dir / f"bundle_{claim_id}.json"
        if bundle_file.exists():
            saved = json.loads(bundle_file.read_text(encoding="utf-8"))
            b = saved["bundle"]
            return {
                "found": True,
                "manual_sim_claim_id": claim_id,
                "external_run_id": b["external_run_id"],
                "warehouse_archive_state": b["three_state"]["warehouse_archive_state"],
                "bundle_sha256": b["bundle_sha256"],
            }
        return {"found": False, "manual_sim_claim_id": claim_id}

    def run_account(
        self,
        *,
        plan: CompiledManualPlan,
        claim_id: str | None,
        matcher: SharedMinuteCapacityMatcher,
        custody_catalog: QuoteCustodyCatalog,
        orders_by_date: Mapping[date, Sequence[MatcherOrder]],
        bars_by_date_symbol: Mapping[date, Mapping[str, Sequence[ObservedMinuteBar]]],
        raw_marks_by_date: Mapping[date, Mapping[str, Decimal]],
        resume_from: Path | None = None,
        checkpoint_dir: Path | None = None,
        archive_available: bool = True,
    ) -> SimulationAccountBundle:
        """Execute a compiled plan strictly bound to a Hub manual_sim_claim_id (idempotent on retries)."""
        valid_claim_id = validate_manual_sim_claim_id(claim_id)

        # Idempotent follow: retries with the same claim_id NEVER start a second economic computation!
        if valid_claim_id in self._executed_claims:
            return self._executed_claims[valid_claim_id]

        self.economic_start_count += 1
        account_slot = plan.scenario.account_slot or "02"
        ledger = ManualAccountLedger(
            portfolio_id=f"manual_{account_slot}_{valid_claim_id}",
            initial_cash=plan.base_contract.initial_cash_cny,
            seat_count=plan.base_contract.seat_count,
            fee_schedule=plan.base_contract.fee_schedule,
        )

        resumed_date: date | None = None
        if resume_from is not None:
            cp_store = CheckpointStore(resume_from.parent)
            restored = cp_store.load_and_restore(
                checkpoint_path=resume_from,
                expected_claim_id=valid_claim_id,
                expected_identity_sha256=plan.manual_semantic_identity_sha256,
                ledger=ledger,
                custody_catalog=custody_catalog,
            )
            resumed_date = restored["trade_date"]

        cp_writer = CheckpointStore(checkpoint_dir) if checkpoint_dir is not None else None
        daily_navs: list[dict[str, Any]] = []
        total_fills = 0
        total_fees = Decimal("0.00")

        for trade_date in sorted(bars_by_date_symbol.keys()):
            if resumed_date is not None and trade_date <= resumed_date:
                continue
            ledger.settle_trade_date(trade_date)
            day_bars_map = bars_by_date_symbol[trade_date]
            day_orders = list(orders_by_date.get(trade_date, ()))

            orders_by_sym: dict[str, list[MatcherOrder]] = {}
            for order in day_orders:
                orders_by_sym.setdefault(order.symbol, []).append(order)

            for symbol, sym_orders in sorted(orders_by_sym.items()):
                sym_bars = sorted(day_bars_map.get(symbol, ()), key=lambda b: b.bar_start)
                pools = {
                    b.minute_end_sec: AccountMinuteCapacityPool.from_bar(
                        account_id=sym_orders[0].account_id,
                        bar=b,
                        vol_cap_ratio=plan.base_contract.vol_cap_ratio,
                        amount_cap_ratio=plan.base_contract.amount_cap_ratio,
                    )
                    for b in sym_bars
                }
                for b in sym_bars:
                    outcomes = matcher.match_minute(
                        minute_bar=b,
                        active_orders=sym_orders,
                        capacity_pool=pools[b.minute_end_sec],
                        entry_point="full_pool",
                        provided_day_bars=sym_bars,
                    )
                    for outcome in outcomes:
                        if outcome.filled_qty > 0 and outcome.exec_price is not None and outcome.bar_end is not None:
                            breakdown = ledger.apply_fill(
                                parent_order_id=outcome.parent_order_id,
                                symbol=outcome.symbol,
                                side=outcome.side,
                                qty=outcome.filled_qty,
                                price=outcome.exec_price,
                                trade_time=outcome.bar_end,
                                receipt_confirmed_at=outcome.bar_end,
                            )
                            total_fills += 1
                            total_fees += breakdown.total_fee

            cons = ledger.verify_daily_conservation(
                trade_date=trade_date,
                raw_marks=raw_marks_by_date.get(trade_date, {}),
            )
            daily_navs.append(
                {
                    "trade_date": trade_date.isoformat(),
                    "cash_avail": str(cons.cash_avail),
                    "nav_verified": str(cons.nav_verified),
                }
            )
            if cp_writer is not None:
                cp_writer.save(
                    trade_date=trade_date,
                    manual_sim_claim_id=valid_claim_id,
                    manual_semantic_identity_sha256=plan.manual_semantic_identity_sha256,
                    event_seq=len(ledger.events),
                    ledger=ledger,
                    custody_catalog=custody_catalog,
                    active_orders=[],
                    operator_busy_until=None,
                )

        final_nav = Decimal(daily_navs[-1]["nav_verified"]) if daily_navs else ledger.cash_avail
        total_return = (final_nav - plan.base_contract.initial_cash_cny) / plan.base_contract.initial_cash_cny
        metrics = {
            "initial_cash_cny": str(plan.base_contract.initial_cash_cny),
            "final_nav_cny": str(final_nav),
            "total_return": float(total_return),
            "total_fills": total_fills,
            "total_fees_cny": str(total_fees),
            "trading_days": len(daily_navs),
        }
        external_run_id = f"msim_run_{sha256_json({'claim': valid_claim_id, 'id': plan.manual_semantic_identity_sha256})[:20]}"
        three_state = ThreeDimensionalRunStatus(
            warehouse_archive_state="ARCHIVED_VERIFIED" if archive_available else "COMPUTED_PENDING_ARCHIVE",
            hub_acceptance_state="PENDING",
            economic_validity_state="VALID",
        )
        bundle_digest = sha256_canonical(
            {
                "claim_id": valid_claim_id,
                "identity": plan.manual_semantic_identity_sha256,
                "metrics": metrics,
                "daily_navs": daily_navs,
            }
        )
        bundle = SimulationAccountBundle(
            manual_sim_claim_id=valid_claim_id,
            account_slot=account_slot,
            scenario_id=plan.scenario.scenario_id,
            manual_semantic_identity_sha256=plan.manual_semantic_identity_sha256,
            config_sha256=plan.config_sha256,
            external_run_id=external_run_id,
            status="completed",
            metrics=metrics,
            daily_navs=daily_navs,
            three_state=three_state,
            bundle_sha256=bundle_digest,
        )
        self._executed_claims[valid_claim_id] = bundle
        return bundle
