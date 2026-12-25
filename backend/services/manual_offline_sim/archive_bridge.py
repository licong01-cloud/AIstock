"""Manual-sim archive bridge, authoritative claim enforcement, and scenario-bound offline runner (C08 / D-05)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

from backend.services.qe_archive.models import RunSourceRecord, sha256_json
from backend.services.qe_archive.semantic_identity import IDENTITY_PARAM, MANUAL_SIM_IDENTITY_SCHEMA
from backend.services.qe_archive.verified_readback import HUB_ARCHIVE_SCHEMA, export_hub_readback
from backend.services.trading_core.corporate_actions import DistributionTerms
from backend.services.trading_core.models import OrderSide

from .checkpoint_store import CheckpointStore, ManualSimClaimAuthority
from .contracts import (
    CompiledManualPlan,
    MANUAL_SIM_SOURCE_SYSTEM,
    MANUAL_SIM_SOURCE_TYPE,
    canonical_json,
    sha256_canonical,
)
from .data_pit_adapter import ObservedMinuteBar, QuoteCustodyCatalog
from .early_board_fsm import EarlyBoardIntentTracker, LateFillReport
from .ledger_accounting import ManualAccountLedger, SameDayCorpActionEvidence
from .operator_scheduler import OperatorEvent, SingleOperatorScheduler
from .shared_capacity_matcher import (
    AccountMinuteCapacityPool,
    MatcherOrder,
    SharedMinuteCapacityMatcher,
    generate_twap_pure_slices,
)


WarehouseArchiveState = Literal[
    "ARCHIVED_VERIFIED",
    "COMPUTED_PENDING_ARCHIVE",
    "FAILED_ARCHIVED",
    "SKIPPED_ARCHIVED",
]
HubAcceptanceState = Literal["ACCEPTED", "REJECTED", "PENDING"]
EconomicValidityState = Literal["VALID", "PARTIAL_UNKNOWN", "INVALID"]


class ManualSimClaimRequiredError(ValueError):
    """Raised when AIstock simulation is launched without a valid authoritative Hub manual_sim_claim_id."""

    def __init__(self, message: str = "valid manual_sim_claim_id from Hub is required", *, reason_code: str = "MANUAL_SIM_CLAIM_ID_REQUIRED") -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


class ManualSimInFlightConflictError(RuntimeError):
    """Raised when a second worker attempts to start an already-accepted in-flight claim."""

    def __init__(self, message: str, *, reason_code: str = "CLAIM_ALREADY_ACCEPTED_IN_FLIGHT") -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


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


def _compute_bundle_sha256(
    *,
    claim_id: str,
    identity_sha256: str,
    metrics: Mapping[str, Any],
    daily_navs: Sequence[Mapping[str, Any]],
) -> str:
    return sha256_canonical(
        {
            "claim_id": claim_id,
            "identity": identity_sha256,
            "metrics": dict(metrics),
            "daily_navs": list(daily_navs),
        }
    )


def _bundle_to_dict(bundle: SimulationAccountBundle) -> dict[str, Any]:
    return {
        "manual_sim_claim_id": bundle.manual_sim_claim_id,
        "account_slot": bundle.account_slot,
        "scenario_id": bundle.scenario_id,
        "manual_semantic_identity_sha256": bundle.manual_semantic_identity_sha256,
        "config_sha256": bundle.config_sha256,
        "external_run_id": bundle.external_run_id,
        "status": bundle.status,
        "metrics": dict(bundle.metrics),
        "daily_navs": list(bundle.daily_navs),
        "three_state": {
            "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
            "hub_acceptance_state": bundle.three_state.hub_acceptance_state,
            "economic_validity_state": bundle.three_state.economic_validity_state,
        },
        "bundle_sha256": bundle.bundle_sha256,
        "non_success_reason": bundle.non_success_reason,
    }


def _bundle_from_dict(data: Mapping[str, Any]) -> SimulationAccountBundle:
    ts = data["three_state"]
    return SimulationAccountBundle(
        manual_sim_claim_id=str(data["manual_sim_claim_id"]),
        account_slot=str(data["account_slot"]),
        scenario_id=str(data["scenario_id"]),
        manual_semantic_identity_sha256=str(data["manual_semantic_identity_sha256"]),
        config_sha256=str(data["config_sha256"]),
        external_run_id=str(data["external_run_id"]),
        status=data["status"],
        metrics=dict(data["metrics"]),
        daily_navs=list(data["daily_navs"]),
        three_state=ThreeDimensionalRunStatus(
            warehouse_archive_state=ts["warehouse_archive_state"],
            hub_acceptance_state=ts["hub_acceptance_state"],
            economic_validity_state=ts["economic_validity_state"],
        ),
        bundle_sha256=str(data["bundle_sha256"]),
        non_success_reason=data.get("non_success_reason"),
    )


class ManualSimArchiveBridge:
    """Bridges sealed manual_offline_sim bundles with PR #7667 qe_archive & Hub readback."""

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
        duplicate_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"],
        warehouse_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"],
        in_flight_proof_state: Literal["DISTINCT", "EXACT_REUSE", "NEAR_MATCH"],
        differences: Sequence[str] = (),
        reuse_ref: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build a factorless manual_offline_sim archive payload requiring explicit dual-channel proofs."""
        claim_id = validate_manual_sim_claim_id(bundle.manual_sim_claim_id)
        if duplicate_state == "DISTINCT" and not (
            warehouse_proof_state == "DISTINCT" and in_flight_proof_state == "DISTINCT"
        ):
            raise ValueError("DUAL_CHANNEL_DISTINCT_PROOF_REQUIRED")
        if duplicate_state == "EXACT_REUSE" and reuse_ref is None:
            raise ValueError("EXACT_REUSE_REQUIRES_REUSE_REF")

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
        """Persist cryptographically sealed bundle + bound archive payload atomically."""
        if archive_payload.get("manual_sim_claim_id") != bundle.manual_sim_claim_id:
            raise ValueError("ARCHIVE_PAYLOAD_CLAIM_MISMATCH")
        if archive_payload.get("metrics") != bundle.metrics:
            raise ValueError("ARCHIVE_PAYLOAD_METRICS_MISMATCH")

        bundle_path = Path(bundle_path)
        bundle_path.parent.mkdir(parents=True, exist_ok=True)
        bundle_dict = _bundle_to_dict(bundle)
        payload_dict = dict(archive_payload)
        payload_sha = sha256_canonical(payload_dict)
        envelope_body = {
            "bundle": bundle_dict,
            "archive_payload": payload_dict,
            "archive_payload_sha256": payload_sha,
        }
        record = {
            **envelope_body,
            "envelope_sha256": sha256_canonical(envelope_body),
        }
        tmp = bundle_path.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(record), encoding="utf-8")
        os.replace(tmp, bundle_path)
        return bundle_path

    @staticmethod
    def verify_sealed_bundle_file(bundle_path: Path) -> dict[str, Any]:
        """Verify cryptographic envelope, bundle digest, and archive payload binding BEFORE any write."""
        saved = json.loads(Path(bundle_path).read_text(encoding="utf-8"))
        stored_env_sha = saved.get("envelope_sha256")
        body = {
            "bundle": saved.get("bundle"),
            "archive_payload": saved.get("archive_payload"),
            "archive_payload_sha256": saved.get("archive_payload_sha256"),
        }
        if not stored_env_sha or sha256_canonical(body) != stored_env_sha:
            raise ValueError("SEALED_BUNDLE_TAMPERED: envelope_sha256 mismatch")

        bundle_data = saved["bundle"]
        archive_payload = saved["archive_payload"]
        if sha256_canonical(archive_payload) != saved["archive_payload_sha256"]:
            raise ValueError("SEALED_BUNDLE_TAMPERED: archive_payload_sha256 mismatch")

        expected_bundle_sha = _compute_bundle_sha256(
            claim_id=bundle_data["manual_sim_claim_id"],
            identity_sha256=bundle_data["manual_semantic_identity_sha256"],
            metrics=bundle_data["metrics"],
            daily_navs=bundle_data["daily_navs"],
        )
        if bundle_data.get("bundle_sha256") != expected_bundle_sha:
            raise ValueError("SEALED_BUNDLE_TAMPERED: bundle_sha256 mismatch")
        if archive_payload.get("manual_sim_claim_id") != bundle_data["manual_sim_claim_id"]:
            raise ValueError("SEALED_BUNDLE_TAMPERED: claim_id mismatch")
        if archive_payload.get("metrics") != bundle_data["metrics"]:
            raise ValueError("SEALED_BUNDLE_TAMPERED: archive_payload metrics mismatch")
        result_metrics = (
            archive_payload.get("hub_archive_evidence", {}).get("result", {}).get("metrics")
        )
        if result_metrics != bundle_data["metrics"]:
            raise ValueError("SEALED_BUNDLE_TAMPERED: hub_archive_evidence metrics mismatch")
        return saved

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
        """Backfill-only archive write after strict pre-write integrity verification (ZERO recomputation)."""
        # P0-2: Verify sealed bundle & payload digests BEFORE invoking archive_writer!
        saved = ManualSimArchiveBridge.verify_sealed_bundle_file(bundle_path)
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
        archive_state = readback["archive_readback"][0]["archive_state"]
        if archive_state != "ARCHIVED_VERIFIED":
            raise ValueError(f"ARCHIVE_READBACK_NOT_VERIFIED: got {archive_state}")
        return {
            "recomputed": False,
            "backfill_only": True,
            "manual_sim_claim_id": claim_id,
            "run_id": run_id,
            "warehouse_archive_state": "ARCHIVED_VERIFIED",
            "readback": readback,
        }


class ManualOfflineSimulator:
    """Authoritative-claim-bound, durable-lock, scenario-enforced offline simulator runner."""

    def __init__(self, *, work_dir: Path) -> None:
        self.work_dir = Path(work_dir)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self._executed_claims: dict[str, SimulationAccountBundle] = {}

    @property
    def economic_start_count(self) -> int:
        return self.durable_economic_start_count()

    def durable_economic_start_count(self) -> int:
        """Durable start count persisted across restarts and concurrent simulator instances."""
        starts_log = self.work_dir / "economic_starts.jsonl"
        if not starts_log.exists():
            return 0
        return sum(1 for line in starts_log.read_text(encoding="utf-8").splitlines() if line.strip())

    def _record_durable_start(self, *, claim_id: str, identity_sha256: str, account_slot: str) -> None:
        starts_log = self.work_dir / "economic_starts.jsonl"
        entry = canonical_json(
            {"claim_id": claim_id, "identity_sha256": identity_sha256, "account_slot": account_slot}
        )
        with starts_log.open("a", encoding="utf-8") as fh:
            fh.write(entry + "\n")

    def _acceptance_path(self, claim_id: str) -> Path:
        return self.work_dir / f"acceptance_{claim_id}.json"

    def _computed_bundle_path(self, claim_id: str) -> Path:
        return self.work_dir / f"computed_bundle_{claim_id}.json"

    def _save_computed_bundle(self, bundle: SimulationAccountBundle) -> Path:
        target = self._computed_bundle_path(bundle.manual_sim_claim_id)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(_bundle_to_dict(bundle)), encoding="utf-8")
        os.replace(tmp, target)
        return target

    def _load_computed_bundle(self, claim_id: str) -> SimulationAccountBundle | None:
        target = self._computed_bundle_path(claim_id)
        if not target.exists():
            return None
        data = json.loads(target.read_text(encoding="utf-8"))
        bundle = _bundle_from_dict(data)
        expected_sha = _compute_bundle_sha256(
            claim_id=bundle.manual_sim_claim_id,
            identity_sha256=bundle.manual_semantic_identity_sha256,
            metrics=bundle.metrics,
            daily_navs=bundle.daily_navs,
        )
        if bundle.bundle_sha256 != expected_sha:
            raise ValueError("COMPUTED_BUNDLE_DIGEST_MISMATCH")
        return bundle

    def query_claim_state(self, claim_id: str) -> dict[str, Any]:
        """Read-only reconciliation probe by Hub upon disconnect / lost receipt."""
        bundle = self._executed_claims.get(claim_id) or self._load_computed_bundle(claim_id)
        if bundle is not None:
            return {
                "found": True,
                "manual_sim_claim_id": claim_id,
                "external_run_id": bundle.external_run_id,
                "warehouse_archive_state": bundle.three_state.warehouse_archive_state,
                "bundle_sha256": bundle.bundle_sha256,
            }
        acc_path = self._acceptance_path(claim_id)
        if acc_path.exists():
            acc = json.loads(acc_path.read_text(encoding="utf-8"))
            return {
                "found": True,
                "in_flight": True,
                "manual_sim_claim_id": claim_id,
                "external_run_id": acc["external_run_id"],
                "warehouse_archive_state": "COMPUTED_PENDING_ARCHIVE",
            }
        return {"found": False, "manual_sim_claim_id": claim_id}

    def run_account(
        self,
        *,
        plan: CompiledManualPlan,
        claim_id: str | None,
        claim_authority: ManualSimClaimAuthority,
        matcher: SharedMinuteCapacityMatcher,
        custody_catalog: QuoteCustodyCatalog,
        orders_by_date: Mapping[date, Sequence[MatcherOrder]],
        bars_by_date_symbol: Mapping[date, Mapping[str, Sequence[ObservedMinuteBar]]],
        raw_marks_by_date: Mapping[date, Mapping[str, Decimal]],
        auth_group_id: str | None = None,
        required_trade_dates: Sequence[date] | None = None,
        twap_intents_by_date: Mapping[date, Sequence[Mapping[str, Any]]] | None = None,
        operator_events_by_date: Mapping[date, Sequence[OperatorEvent]] | None = None,
        early_board_reconciliations_by_date: Mapping[date, Sequence[tuple[EarlyBoardIntentTracker, datetime | None, list[LateFillReport], datetime]]] | None = None,
        corporate_actions_by_date: Mapping[date, tuple[Sequence[DistributionTerms], str, Mapping[str, SameDayCorpActionEvidence] | None]] | None = None,
        delistings_by_date: Mapping[date, Sequence[tuple[str, Decimal | None, date | None]]] | None = None,
        resume_from: Path | None = None,
        checkpoint_dir: Path | None = None,
    ) -> SimulationAccountBundle:
        """Execute a compiled plan strictly bound to an authoritative Hub claim & durable lock.

        Always returns ``warehouse_archive_state='COMPUTED_PENDING_ARCHIVE'`` until an actual
        warehouse write and independent ``export_hub_readback`` verify the archived run.
        """
        valid_claim_id = validate_manual_sim_claim_id(claim_id)
        account_slot = plan.scenario.account_slot or ""

        # P0-1: Verify claim against authoritative Hub SQLite ledger BEFORE any execution
        claim = claim_authority.get_claim(valid_claim_id)
        if claim is None:
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} was not issued by authoritative claim ledger",
                reason_code="UNISSUED_CLAIM_ID",
            )
        if claim["claim_state"] == "RELEASED_FAILED":
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} is RELEASED_FAILED and cannot execute",
                reason_code="CLAIM_RELEASED_FAILED",
            )
        if claim["canonical_economic_identity_sha256"] != plan.manual_semantic_identity_sha256:
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} economic identity mismatches compiled plan",
                reason_code="CLAIM_IDENTITY_CONFLICT",
            )
        if account_slot and claim["account_slot"] != account_slot:
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} bound to slot {claim['account_slot']!r}, not {account_slot!r}",
                reason_code="CLAIM_SLOT_MISMATCH",
            )
        if auth_group_id is not None and claim["auth_group_id"] != auth_group_id:
            raise ManualSimClaimRequiredError(
                f"claim_id={valid_claim_id!r} auth_group_id mismatch",
                reason_code="CLAIM_AUTH_GROUP_MISMATCH",
            )

        # Idempotent durable check: if already computed & sealed on disk, verify identity & return verbatim
        existing_bundle = self._executed_claims.get(valid_claim_id) or self._load_computed_bundle(valid_claim_id)
        if existing_bundle is not None:
            if existing_bundle.manual_semantic_identity_sha256 != plan.manual_semantic_identity_sha256:
                raise ManualSimClaimRequiredError(
                    "cached bundle identity conflict",
                    reason_code="CLAIM_IDENTITY_CONFLICT",
                )
            self._executed_claims[valid_claim_id] = existing_bundle
            return existing_bundle

        external_run_id = (
            f"msim_run_{sha256_json({'claim': valid_claim_id, 'id': plan.manual_semantic_identity_sha256})[:20]}"
        )
        acc_path = self._acceptance_path(valid_claim_id)
        acceptance_body = canonical_json(
            {
                "manual_sim_claim_id": valid_claim_id,
                "canonical_economic_identity_sha256": plan.manual_semantic_identity_sha256,
                "account_slot": claim["account_slot"],
                "external_run_id": external_run_id,
            }
        )

        # P0-1: Atomic exclusive durable acceptance lock BEFORE first economic step!
        acquired_fresh = False
        try:
            fd = os.open(str(acc_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            try:
                os.write(fd, acceptance_body.encode("utf-8"))
            finally:
                os.close(fd)
            acquired_fresh = True
        except FileExistsError:
            prev_acc = json.loads(acc_path.read_text(encoding="utf-8"))
            if prev_acc.get("canonical_economic_identity_sha256") != plan.manual_semantic_identity_sha256:
                raise ManualSimClaimRequiredError(
                    "existing durable acceptance record conflicts with plan identity",
                    reason_code="CLAIM_IDENTITY_CONFLICT",
                )
            # Check again in case sibling worker just finished sealing
            sealed_now = self._load_computed_bundle(valid_claim_id)
            if sealed_now is not None:
                self._executed_claims[valid_claim_id] = sealed_now
                return sealed_now
            if resume_from is None:
                raise ManualSimInFlightConflictError(
                    f"claim_id={valid_claim_id!r} is already accepted in-flight in {self.work_dir}"
                )

        if acquired_fresh:
            self._record_durable_start(
                claim_id=valid_claim_id,
                identity_sha256=plan.manual_semantic_identity_sha256,
                account_slot=claim["account_slot"],
            )
            if claim["claim_state"] == "CLAIMED_RESERVED":
                claim_authority.mark_dispatched(valid_claim_id, external_run_id=external_run_id)

        ledger = ManualAccountLedger(
            portfolio_id=f"manual_{claim['account_slot']}_{valid_claim_id}",
            initial_cash=plan.base_contract.initial_cash_cny,
            seat_count=plan.base_contract.seat_count,
            fee_schedule=plan.base_contract.fee_schedule,
        )

        # P1-4: Restore full cumulative state when resuming from checkpoint
        resumed_date: date | None = None
        daily_navs: list[dict[str, Any]] = []
        total_fills = 0
        total_fees = Decimal("0.00")
        last_marked_nav: Decimal | None = None
        carry_orders: list[MatcherOrder] = []
        operator_busy_until: datetime | None = None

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
            daily_navs = list(restored["daily_navs"])
            total_fills = int(restored["total_fills"])
            total_fees = Decimal(restored["total_fees_cny"])
            last_marked_nav = restored["last_marked_nav_cny"]
            carry_orders = list(restored["active_orders"])
            operator_busy_until = restored["operator_busy_until"]

        cp_writer = CheckpointStore(checkpoint_dir) if checkpoint_dir is not None else None
        all_dates = sorted(bars_by_date_symbol.keys())
        missing_required_dates = [
            d for d in (required_trade_dates or ()) if d not in bars_by_date_symbol
        ]
        has_partial_unknown = False

        for trade_date in all_dates:
            if resumed_date is not None and trade_date <= resumed_date:
                continue
            ledger.settle_trade_date(trade_date)
            day_bars_map = bars_by_date_symbol[trade_date]

            # Symmetric corporate actions OPEN phase
            ca_entry = (corporate_actions_by_date or {}).get(trade_date)
            if ca_entry is not None:
                _, rec_sha, _ = ca_entry
                ledger.advance_corporate_actions(
                    trade_date=trade_date,
                    phase="OPEN",
                    record_terms=(),
                    record_source_sha256=rec_sha,
                )

            # Delisting transitions
            for delist_sym, last_close, last_close_date in (delistings_by_date or {}).get(trade_date, ()):
                if delist_sym in ledger.positions:
                    ledger.freeze_delisted_position(
                        symbol=delist_sym,
                        delist_date=trade_date,
                        last_verified_close=last_close,
                        last_verified_close_date=last_close_date,
                    )

            # Single-operator serial scheduling for manual events
            day_op_events = (operator_events_by_date or {}).get(trade_date, ())
            if day_op_events:
                sched = SingleOperatorScheduler(busy_until=operator_busy_until)
                for ev in day_op_events:
                    sched.enqueue_event(ev)
                sched.drain_all()
                operator_busy_until = sched.busy_until

            # Early-board late report reconciliation
            for tracker, cancel_at, late_reports, norm_base in (early_board_reconciliations_by_date or {}).get(trade_date, ()):
                tracker.reconcile_cancel_and_late_reports(
                    cancel_confirmed_at=cancel_at,
                    late_reports=late_reports,
                    normal_window_base_at=norm_base,
                )
                if tracker.state.value == "UNRECONCILED":
                    has_partial_unknown = True

            # Build / validate scenario-governed orders for this trade date (P1-1)
            day_orders: list[MatcherOrder] = [*carry_orders, *list(orders_by_date.get(trade_date, ()))]
            carry_orders = []

            if plan.scenario.mode == "twap_matched" and twap_intents_by_date and trade_date in twap_intents_by_date:
                for intent in twap_intents_by_date[trade_date]:
                    sym = str(intent["symbol"])
                    sym_bars = sorted(day_bars_map.get(sym, ()), key=lambda b: b.bar_start)
                    day_orders.extend(
                        generate_twap_pure_slices(
                            account_id=str(intent.get("account_id") or f"ACC_{claim['account_slot']}"),
                            parent_order_id=str(intent["parent_order_id"]),
                            symbol=sym,
                            side=OrderSide(intent["side"]),
                            total_qty=int(intent["total_qty"]),
                            limit_price=Decimal(str(intent["limit_price"])),
                            slice_schedule_bars=sym_bars,
                            split_count=plan.scenario.twap_split_count,
                            frozen_plan_order=int(intent.get("frozen_plan_order", 0)),
                            terminal_cutoff_time=plan.scenario.normal_window.terminal_cutoff_time,
                        )
                    )

            # P1-1 & P1-2: Enforce compiled scenario rules and declared lot-size admission checks!
            for order in day_orders:
                self._validate_order_against_scenario(plan=plan, order=order)
                held_qty = ledger.positions[order.symbol].quantity if order.symbol in ledger.positions else 0
                matcher.admit_new_order(order, held_qty=held_qty)

            orders_by_sym: dict[str, list[MatcherOrder]] = {}
            for order in day_orders:
                orders_by_sym.setdefault(order.symbol, []).append(order)

            for symbol, sym_orders in sorted(orders_by_sym.items()):
                sym_bars = sorted(day_bars_map.get(symbol, ()), key=lambda b: b.bar_start)
                if not sym_bars:
                    has_partial_unknown = True
                    continue

                # Reserve buy cash/seat before matching
                reserved_parents: list[tuple[str, str, datetime]] = []
                for o in sym_orders:
                    if o.side == OrderSide.BUY and o.remaining_qty > 0:
                        ledger.reserve_buy(
                            parent_order_id=o.parent_order_id,
                            symbol=o.symbol,
                            qty=o.remaining_qty,
                            limit_price=o.limit_price,
                            timestamp=o.order_effective_at,
                        )
                        reserved_parents.append((o.parent_order_id, o.symbol, o.order_effective_at))

                pools = {
                    b.minute_end_sec: AccountMinuteCapacityPool.from_bar(
                        account_id=sym_orders[0].account_id,
                        bar=b,
                        vol_cap_ratio=plan.base_contract.vol_cap_ratio,
                        amount_cap_ratio=plan.base_contract.amount_cap_ratio,
                    )
                    for b in sym_bars
                }
                last_confirm_at: datetime | None = None
                for b in sym_bars:
                    outcomes = matcher.match_minute(
                        minute_bar=b,
                        active_orders=sym_orders,
                        capacity_pool=pools[b.minute_end_sec],
                        entry_point="full_pool",
                        provided_day_bars=sym_bars,
                    )
                    for outcome in outcomes:
                        if outcome.evidence_level == "UNKNOWN":
                            has_partial_unknown = True
                        if outcome.filled_qty > 0 and outcome.exec_price is not None and outcome.bar_end is not None:
                            # P1-2: Never confirm at bar_end; use strict receipt_confirmed_at >= visible_at!
                            confirm_ts = outcome.receipt_confirmed_at or max(
                                b.visible_at,
                                b.bar_start + timedelta(seconds=plan.base_contract.account_feedback_delay_sec),
                            )
                            last_confirm_at = confirm_ts if last_confirm_at is None else max(last_confirm_at, confirm_ts)
                            breakdown = ledger.apply_fill(
                                parent_order_id=outcome.parent_order_id,
                                symbol=outcome.symbol,
                                side=outcome.side,
                                qty=outcome.filled_qty,
                                price=outcome.exec_price,
                                trade_time=outcome.bar_end,
                                receipt_confirmed_at=confirm_ts,
                            )
                            total_fills += 1
                            total_fees += breakdown.total_fee

                # Release any unused buy cash reservations at confirmation clock
                release_ts = last_confirm_at or (
                    sym_bars[-1].visible_at + timedelta(seconds=plan.base_contract.account_feedback_delay_sec)
                )
                for pid, sym, _ in reserved_parents:
                    ledger.release_buy_reservation(
                        parent_order_id=pid,
                        symbol=sym,
                        timestamp=release_ts,
                        reason="END_OF_DAY_UNUSED_RESERVATION_RELEASE",
                    )

            # Symmetric corporate actions CLOSE phase
            if ca_entry is not None:
                rec_terms, rec_sha, same_day_ev = ca_entry
                ledger.advance_corporate_actions(
                    trade_date=trade_date,
                    phase="CLOSE",
                    record_terms=rec_terms,
                    record_source_sha256=rec_sha,
                    same_day_evidence=same_day_ev,
                )

            cons = ledger.verify_daily_conservation(
                trade_date=trade_date,
                raw_marks=raw_marks_by_date.get(trade_date, {}),
            )
            if cons.has_unknown_recovery or ledger.unverified_corp_action_evidence:
                has_partial_unknown = True
            last_marked_nav = cons.nav_verified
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
                    active_orders=[o for o in day_orders if o.remaining_qty > 0],
                    operator_busy_until=operator_busy_until,
                    daily_navs=daily_navs,
                    total_fills=total_fills,
                    total_fees_cny=total_fees,
                    last_marked_nav_cny=last_marked_nav,
                )

        # P1-4: Use restored/computed last_marked_nav (never raw cash_avail when holdings exist!)
        if daily_navs:
            final_nav = Decimal(daily_navs[-1]["nav_verified"])
        elif last_marked_nav is not None:
            final_nav = last_marked_nav
        else:
            final_nav = ledger.cash_avail

        total_return = (final_nav - plan.base_contract.initial_cash_cny) / plan.base_contract.initial_cash_cny
        metrics = {
            "initial_cash_cny": str(plan.base_contract.initial_cash_cny),
            "final_nav_cny": str(final_nav),
            "total_return": float(total_return),
            "total_fills": total_fills,
            "total_fees_cny": str(total_fees),
            "trading_days": len(daily_navs),
        }

        # P0-2: Derive economic validity from real coverage/accounting; NEVER certify unwritten archive!
        if len(daily_navs) == 0 or missing_required_dates:
            econ_validity: EconomicValidityState = "INVALID"
        elif has_partial_unknown or ledger.unverified_corp_action_evidence or any(
            rec.recovery_status == "UNKNOWN_RECOVERY" for rec in ledger.delisted_positions.values()
        ):
            econ_validity = "PARTIAL_UNKNOWN"
        else:
            econ_validity = "VALID"

        three_state = ThreeDimensionalRunStatus(
            warehouse_archive_state="COMPUTED_PENDING_ARCHIVE",
            hub_acceptance_state="PENDING",
            economic_validity_state=econ_validity,
        )
        bundle_digest = _compute_bundle_sha256(
            claim_id=valid_claim_id,
            identity_sha256=plan.manual_semantic_identity_sha256,
            metrics=metrics,
            daily_navs=daily_navs,
        )
        bundle = SimulationAccountBundle(
            manual_sim_claim_id=valid_claim_id,
            account_slot=claim["account_slot"],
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
        # P0-2: Persist sealed computed bundle atomically BEFORE returning!
        self._save_computed_bundle(bundle)
        self._executed_claims[valid_claim_id] = bundle
        return bundle

    @staticmethod
    def _validate_order_against_scenario(*, plan: CompiledManualPlan, order: MatcherOrder) -> None:
        if plan.scenario.mode == "twap_matched":
            if not order.is_twap_slice:
                raise ValueError("TWAP_MATCHED_REQUIRES_PURE_TWAP_SLICES")
            if order.is_early_board_order:
                raise ValueError("TWAP_MATCHED_FORBIDS_EARLY_BOARD_ORDERS")
            return

        # manual_offline mode
        if order.is_twap_slice:
            raise ValueError("MANUAL_MODE_FORBIDS_TWAP_SLICE")
        if order.is_early_board_order:
            eb = plan.scenario.early_board_window
            if not eb.enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_BOARD_ORDER")
            if order.side == OrderSide.SELL and not eb.sell_at_up_limit_enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_SELL_BOARD_ORDER")
            if order.side == OrderSide.BUY and not eb.buy_at_down_limit_enabled:
                raise ValueError("SCENARIO_FORBIDS_EARLY_BUY_BOARD_ORDER")
            if order.order_effective_at.time() >= eb.must_be_effective_before:
                raise ValueError("EARLY_BOARD_ORDER_EFFECTIVE_AT_OR_AFTER_CUTOFF")
