"""Atomic daily checkpoints and single-claim-authority SQLite ledger mirror (C08 / D-05)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Literal, Mapping
from uuid import uuid4

from backend.services.trading_core.corporate_actions import DistributionState
from backend.services.trading_core.models import OrderSide, PositionLot

from .contracts import canonical_json, sha256_canonical
from .data_pit_adapter import QuoteCustodyCatalog
from .ledger_accounting import DelistedPositionRecord, ManualAccountLedger
from .shared_capacity_matcher import MatcherOrder, stamp_order_exemption_proof
from .ten_accounts_catalog import QE_RESERVED_SLOTS, TEN_ACCOUNT_SLOTS


ClaimState = Literal[
    "CLAIMED_RESERVED",
    "EXTERNAL_DISPATCHED",
    "EXTERNAL_OUTCOME_UNKNOWN",
    "ARCHIVED_VERIFIED",
    "RELEASED_FAILED",
]

ACTIVE_CLAIM_STATES = (
    "CLAIMED_RESERVED",
    "EXTERNAL_DISPATCHED",
    "EXTERNAL_OUTCOME_UNKNOWN",
    "ARCHIVED_VERIFIED",
)


class ClaimAuthorityError(ValueError):
    def __init__(self, message: str, *, reason_code: str) -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


class CheckpointError(ValueError):
    def __init__(self, message: str, *, reason_code: str) -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


class CheckpointStore:
    """Atomic per-trade-date checkpoint persistence and deterministic restoration."""

    def __init__(self, base_dir: Path) -> None:
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def checkpoint_path(self, trade_date: date) -> Path:
        return self.base_dir / f"checkpoint_{trade_date.isoformat()}.json"

    def save(
        self,
        *,
        trade_date: date,
        manual_sim_claim_id: str,
        manual_semantic_identity_sha256: str,
        event_seq: int,
        ledger: ManualAccountLedger,
        custody_catalog: QuoteCustodyCatalog,
        active_orders: list[MatcherOrder],
        operator_busy_until: datetime | None,
        daily_navs: list[dict[str, Any]] | None = None,
        total_fills: int = 0,
        total_fees_cny: Decimal = Decimal("0.00"),
        total_commission_cny: Decimal = Decimal("0.00"),
        total_stamp_tax_cny: Decimal = Decimal("0.00"),
        total_transfer_fee_cny: Decimal = Decimal("0.00"),
        max_conservation_residual_cny: Decimal = Decimal("0.00"),
        operator_click_count: int = 0,
        operator_active_seconds: int = 0,
        operator_missed_busy_count: int = 0,
        operator_missed_cutoff_count: int = 0,
        daily_operator_workload: list[dict[str, Any]] | None = None,
        last_marked_nav_cny: Decimal | None = None,
        has_partial_unknown: bool = False,
        unknown_evidence_reasons: list[str] | None = None,
        day_end_unfilled_order_policy: str = "EXPIRE_AT_CLOSE",
    ) -> Path:
        payload = {
            "schema_version": "manual_sim_checkpoint_v1",
            "trade_date": trade_date.isoformat(),
            "manual_sim_claim_id": manual_sim_claim_id,
            "manual_semantic_identity_sha256": manual_semantic_identity_sha256,
            "event_seq": event_seq,
            "opening_cash_total": str(ledger._opening_cash_total),
            "cash_avail": str(ledger.cash_avail),
            "cash_frozen": str(ledger.cash_frozen),
            "cash_journal": [[reason, str(delta)] for reason, delta in ledger._cash_journal],
            "expected_physical_qty": dict(sorted(ledger._expected_physical_qty.items())),
            "credited_share_terms": sorted(ledger._credited_share_terms),
            "distribution_state": (
                ledger.distribution_state.model_dump(mode="json")
                if ledger.distribution_state is not None
                else None
            ),
            "unverified_corp_action_evidence": list(ledger.unverified_corp_action_evidence),
            "occupied_seats": sorted(ledger.occupied_seats),
            "positions": {
                sym: {
                    "portfolio_id": lot.portfolio_id,
                    "symbol": lot.symbol,
                    "quantity": lot.quantity,
                    "available_quantity": lot.available_quantity,
                    "avg_cost": lot.avg_cost,
                    "trade_date": lot.trade_date.isoformat(),
                }
                for sym, lot in sorted(ledger.positions.items())
            },
            "delisted_positions": {
                sym: {
                    "symbol": rec.symbol,
                    "quantity": rec.quantity,
                    "delist_date": rec.delist_date.isoformat(),
                    "recovery_status": rec.recovery_status,
                    "last_verified_close": str(rec.last_verified_close) if rec.last_verified_close is not None else None,
                    "last_verified_close_date": (
                        rec.last_verified_close_date.isoformat() if rec.last_verified_close_date else None
                    ),
                }
                for sym, rec in sorted(ledger.delisted_positions.items())
            },
            "parent_order_fee_states": ledger.fee_calculator.export_states(),
            "consumed_minute_digests": custody_catalog.export_consumed_digests(ledger.portfolio_id),
            "active_orders": [
                {
                    "order_id": o.order_id,
                    "parent_order_id": o.parent_order_id,
                    "account_id": o.account_id,
                    "symbol": o.symbol,
                    "side": o.side.value,
                    "original_qty": o.original_qty,
                    "filled_qty": o.filled_qty,
                    "remaining_qty": o.remaining_qty,
                    "limit_price": str(o.limit_price),
                    "order_effective_at": o.order_effective_at.isoformat(),
                    "frozen_plan_order": o.frozen_plan_order,
                    "is_early_board_order": o.is_early_board_order,
                    "is_twap_slice": o.is_twap_slice,
                    "replaces_order_id": o.replaces_order_id,
                    "replacement_attempt": o.replacement_attempt,
                    "original_limit_price": str(o.original_limit_price) if o.original_limit_price is not None else None,
                }
                for o in active_orders
            ],
            "operator_busy_until": operator_busy_until.isoformat() if operator_busy_until else None,
            "daily_navs": list(daily_navs or []),
            "total_fills": int(total_fills),
            "total_fees_cny": str(total_fees_cny),
            "total_commission_cny": str(total_commission_cny),
            "total_stamp_tax_cny": str(total_stamp_tax_cny),
            "total_transfer_fee_cny": str(total_transfer_fee_cny),
            "max_conservation_residual_cny": str(max_conservation_residual_cny),
            "operator_click_count": int(operator_click_count),
            "operator_active_seconds": int(operator_active_seconds),
            "operator_missed_busy_count": int(operator_missed_busy_count),
            "operator_missed_cutoff_count": int(operator_missed_cutoff_count),
            "daily_operator_workload": list(daily_operator_workload or []),
            "last_marked_nav_cny": str(last_marked_nav_cny) if last_marked_nav_cny is not None else None,
            "has_partial_unknown": bool(has_partial_unknown),
            "unknown_evidence_reasons": list(unknown_evidence_reasons or []),
            "day_end_unfilled_order_policy": str(day_end_unfilled_order_policy),
        }
        payload["checkpoint_sha256"] = sha256_canonical(payload)

        target = self.checkpoint_path(trade_date)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(canonical_json(payload), encoding="utf-8")
        os.replace(tmp, target)
        return target

    def load_and_restore(
        self,
        *,
        checkpoint_path: Path,
        expected_claim_id: str,
        expected_identity_sha256: str,
        ledger: ManualAccountLedger,
        custody_catalog: QuoteCustodyCatalog,
    ) -> dict[str, Any]:
        raw = json.loads(Path(checkpoint_path).read_text(encoding="utf-8"))
        stored_sha = raw.pop("checkpoint_sha256", None)
        if not stored_sha or sha256_canonical(raw) != stored_sha:
            raise CheckpointError("checkpoint digest tampered", reason_code="CHECKPOINT_DIGEST_MISMATCH")
        if raw.get("manual_sim_claim_id") != expected_claim_id:
            raise CheckpointError("checkpoint claim_id mismatch", reason_code="CHECKPOINT_CLAIM_MISMATCH")
        if raw.get("manual_semantic_identity_sha256") != expected_identity_sha256:
            raise CheckpointError("checkpoint identity mismatch", reason_code="CHECKPOINT_IDENTITY_MISMATCH")

        ledger._opening_cash_total = Decimal(raw["opening_cash_total"])
        ledger.cash_avail = Decimal(raw["cash_avail"])
        ledger.cash_frozen = Decimal(raw["cash_frozen"])
        ledger._cash_journal = [(str(r), Decimal(d)) for r, d in raw.get("cash_journal", [])]
        ledger._expected_physical_qty = {str(k): int(v) for k, v in raw.get("expected_physical_qty", {}).items()}
        ledger._credited_share_terms = set(raw.get("credited_share_terms", []))
        ledger.distribution_state = (
            DistributionState.model_validate(raw["distribution_state"])
            if raw.get("distribution_state") is not None
            else None
        )
        ledger.unverified_corp_action_evidence = list(raw.get("unverified_corp_action_evidence", []))
        ledger.occupied_seats = set(raw["occupied_seats"])
        ledger.positions = {
            sym: PositionLot(
                portfolio_id=item["portfolio_id"],
                symbol=item["symbol"],
                quantity=int(item["quantity"]),
                available_quantity=int(item["available_quantity"]),
                avg_cost=float(item["avg_cost"]),
                trade_date=date.fromisoformat(item["trade_date"]),
            )
            for sym, item in raw["positions"].items()
        }
        ledger.delisted_positions = {
            sym: DelistedPositionRecord(
                symbol=item["symbol"],
                quantity=int(item["quantity"]),
                delist_date=date.fromisoformat(item["delist_date"]),
                recovery_status=item["recovery_status"],
                last_verified_close=(
                    Decimal(item["last_verified_close"]) if item["last_verified_close"] is not None else None
                ),
                last_verified_close_date=(
                    date.fromisoformat(item["last_verified_close_date"])
                    if item["last_verified_close_date"]
                    else None
                ),
            )
            for sym, item in raw["delisted_positions"].items()
        }
        for fee_state in raw["parent_order_fee_states"]:
            ledger.fee_calculator.restore_parent_order_fee_state(
                parent_order_id=fee_state["parent_order_id"],
                symbol=fee_state["symbol"],
                side=OrderSide(fee_state["side"]),
                cumulative_notional=Decimal(fee_state["cumulative_notional"]),
                charged_commission=Decimal(fee_state["charged_commission"]),
                charged_stamp_tax=Decimal(fee_state["charged_stamp_tax"]),
                charged_transfer_fee=Decimal(fee_state["charged_transfer_fee"]),
            )
        custody_catalog.restore_consumed_digests(ledger.portfolio_id, raw["consumed_minute_digests"])

        # Preserve original order_effective_at verbatim on recovery (D-06) and bind
        # verified checkpoint-restore exemption proof after digest verification!
        restored_orders: list[MatcherOrder] = []
        for o in raw["active_orders"]:
            restored_order = MatcherOrder(
                order_id=o["order_id"],
                parent_order_id=o["parent_order_id"],
                account_id=o["account_id"],
                symbol=o["symbol"],
                side=OrderSide(o["side"]),
                original_qty=int(o["original_qty"]),
                filled_qty=int(o["filled_qty"]),
                remaining_qty=int(o["remaining_qty"]),
                limit_price=Decimal(o["limit_price"]),
                order_effective_at=datetime.fromisoformat(o["order_effective_at"]),
                frozen_plan_order=int(o["frozen_plan_order"]),
                is_early_board_order=bool(o["is_early_board_order"]),
                is_twap_slice=bool(o["is_twap_slice"]),
                is_recovered_order=True,
                replaces_order_id=o.get("replaces_order_id"),
                replacement_attempt=int(o.get("replacement_attempt", 0)),
                original_limit_price=(
                    Decimal(o["original_limit_price"]) if o.get("original_limit_price") is not None else None
                ),
            )
            stamp_order_exemption_proof(restored_order, source="checkpoint_restore")
            restored_orders.append(restored_order)
        busy_until = (
            datetime.fromisoformat(raw["operator_busy_until"]) if raw.get("operator_busy_until") else None
        )
        restored_fee_states = raw.get("parent_order_fee_states", [])
        inferred_comm = sum((Decimal(str(fs.get("charged_commission", "0.00"))) for fs in restored_fee_states), Decimal("0.00"))
        inferred_stamp = sum((Decimal(str(fs.get("charged_stamp_tax", "0.00"))) for fs in restored_fee_states), Decimal("0.00"))
        inferred_xfer = sum((Decimal(str(fs.get("charged_transfer_fee", "0.00"))) for fs in restored_fee_states), Decimal("0.00"))
        return {
            "trade_date": date.fromisoformat(raw["trade_date"]),
            "event_seq": int(raw["event_seq"]),
            "active_orders": restored_orders,
            "operator_busy_until": busy_until,
            "daily_navs": list(raw.get("daily_navs", [])),
            "total_fills": int(raw.get("total_fills", 0)),
            "total_fees_cny": Decimal(raw.get("total_fees_cny", "0.00")),
            "total_commission_cny": (
                Decimal(raw["total_commission_cny"]) if "total_commission_cny" in raw else inferred_comm
            ),
            "total_stamp_tax_cny": (
                Decimal(raw["total_stamp_tax_cny"]) if "total_stamp_tax_cny" in raw else inferred_stamp
            ),
            "total_transfer_fee_cny": (
                Decimal(raw["total_transfer_fee_cny"]) if "total_transfer_fee_cny" in raw else inferred_xfer
            ),
            "max_conservation_residual_cny": Decimal(raw.get("max_conservation_residual_cny", "0.00")),
            "operator_click_count": int(raw.get("operator_click_count", 0)),
            "operator_active_seconds": int(raw.get("operator_active_seconds", 0)),
            "operator_missed_busy_count": int(raw.get("operator_missed_busy_count", 0)),
            "operator_missed_cutoff_count": int(raw.get("operator_missed_cutoff_count", 0)),
            "daily_operator_workload": list(raw.get("daily_operator_workload", [])),
            "last_marked_nav_cny": (
                Decimal(raw["last_marked_nav_cny"]) if raw.get("last_marked_nav_cny") is not None else None
            ),
            "has_partial_unknown": bool(raw.get("has_partial_unknown", False)),
            "unknown_evidence_reasons": list(raw.get("unknown_evidence_reasons", [])),
            "day_end_unfilled_order_policy": str(raw.get("day_end_unfilled_order_policy", "EXPIRE_AT_CLOSE")),
        }


@dataclass(frozen=True)
class ClaimDecision:
    action: Literal["CLAIMED_NEW", "EXACT_REUSE", "IN_FLIGHT_FOLLOW"]
    claim_id: str
    claim_state: ClaimState
    external_run_id: str | None = None


class ManualSimClaimAuthority:
    """SQLite single-claim-authority matching v1.3 Section 4.8 & 5.2 DDL.

    Enforces:
    - Two partial unique indexes over active states (CLAIMED_RESERVED, EXTERNAL_DISPATCHED,
      EXTERNAL_OUTCOME_UNKNOWN, ARCHIVED_VERIFIED):
        1. UNIQUE(auth_group_id, account_slot)
        2. UNIQUE(canonical_economic_identity_sha256)
    - Sequential slot gate (slot i requires slot i-1 ARCHIVED_VERIFIED).
    - Strict 01-10 slot boundary (rejects QE-owned 11-12).
    - Disconnect / lost-receipt handling via EXTERNAL_OUTCOME_UNKNOWN with zero double-starts.
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, isolation_level=None, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS manual_sim_claims (
                    claim_id TEXT PRIMARY KEY,
                    auth_group_id TEXT NOT NULL,
                    account_slot TEXT NOT NULL,
                    canonical_economic_identity_sha256 TEXT NOT NULL,
                    job_name TEXT NOT NULL,
                    claim_state TEXT NOT NULL CHECK(claim_state IN (
                        'CLAIMED_RESERVED',
                        'EXTERNAL_DISPATCHED',
                        'EXTERNAL_OUTCOME_UNKNOWN',
                        'ARCHIVED_VERIFIED',
                        'RELEASED_FAILED'
                    )),
                    external_run_id TEXT DEFAULT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_manual_sim_claims_active_slot
                    ON manual_sim_claims(auth_group_id, account_slot)
                    WHERE claim_state IN (
                        'CLAIMED_RESERVED', 'EXTERNAL_DISPATCHED',
                        'EXTERNAL_OUTCOME_UNKNOWN', 'ARCHIVED_VERIFIED'
                    );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_manual_sim_claims_active_identity
                    ON manual_sim_claims(canonical_economic_identity_sha256)
                    WHERE claim_state IN (
                        'CLAIMED_RESERVED', 'EXTERNAL_DISPATCHED',
                        'EXTERNAL_OUTCOME_UNKNOWN', 'ARCHIVED_VERIFIED'
                    );
                CREATE TABLE IF NOT EXISTS manual_sim_claim_executions (
                    claim_id TEXT PRIMARY KEY,
                    canonical_economic_identity_sha256 TEXT NOT NULL,
                    auth_group_id TEXT NOT NULL,
                    account_slot TEXT NOT NULL,
                    external_run_id TEXT NOT NULL,
                    execution_state TEXT NOT NULL CHECK(execution_state IN (
                        'IN_FLIGHT',
                        'COMPLETED_SEALED'
                    )),
                    owner_token TEXT NOT NULL,
                    recovery_owner_token TEXT DEFAULT NULL,
                    recovery_claimed INTEGER NOT NULL DEFAULT 0,
                    sealed_bundle_json TEXT DEFAULT NULL,
                    bundle_sha256 TEXT DEFAULT NULL,
                    work_dir TEXT DEFAULT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_manual_sim_claim_exec_claim_identity
                    ON manual_sim_claim_executions(claim_id, canonical_economic_identity_sha256);
                CREATE TABLE IF NOT EXISTS manual_sim_economic_starts (
                    start_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    claim_id TEXT NOT NULL,
                    canonical_economic_identity_sha256 TEXT NOT NULL,
                    auth_group_id TEXT NOT NULL,
                    account_slot TEXT NOT NULL,
                    work_dir TEXT NOT NULL,
                    started_at TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_manual_sim_starts_claim_identity
                    ON manual_sim_economic_starts(claim_id, canonical_economic_identity_sha256);
                """
            )

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def claim_slot(
        self,
        *,
        auth_group_id: str,
        account_slot: str,
        canonical_economic_identity_sha256: str,
        job_name: str,
        enforce_sequential_gate: bool = True,
        hub_claim_id: str | None = None,
    ) -> ClaimDecision:
        if hub_claim_id is not None:
            import re

            if not re.fullmatch(r"MSC_[0-9A-F]{16}", hub_claim_id):
                raise ValueError("Invalid Hub claim")
        if account_slot in QE_RESERVED_SLOTS:
            raise ClaimAuthorityError(
                f"account_slot={account_slot!r} is owned by QE_NODE (11-12 forbidden)",
                reason_code="SLOT_OWNED_BY_QE",
            )
        if account_slot not in TEN_ACCOUNT_SLOTS:
            raise ClaimAuthorityError(
                f"account_slot={account_slot!r} outside allowed 01-10 manual simulation budget",
                reason_code="SLOT_OUT_OF_BUDGET",
            )

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")

            # 1. Check canonical economic identity first (catches same-identity different-job-name concurrency!)
            row = conn.execute(
                """
                SELECT claim_id, claim_state, external_run_id, auth_group_id, account_slot
                FROM manual_sim_claims
                WHERE canonical_economic_identity_sha256 = ?
                  AND claim_state IN ('CLAIMED_RESERVED', 'EXTERNAL_DISPATCHED',
                                      'EXTERNAL_OUTCOME_UNKNOWN', 'ARCHIVED_VERIFIED')
                """,
                (canonical_economic_identity_sha256,),
            ).fetchone()
            if row is not None:
                if hub_claim_id and (row["claim_id"], row["auth_group_id"], row["account_slot"]) != (
                    hub_claim_id, auth_group_id, account_slot
                ):
                    conn.execute("ROLLBACK")
                    raise ValueError("Hub mirror conflict")
                conn.execute("COMMIT")
                if row["claim_state"] == "ARCHIVED_VERIFIED":
                    return ClaimDecision(
                        action="EXACT_REUSE",
                        claim_id=row["claim_id"],
                        claim_state="ARCHIVED_VERIFIED",
                        external_run_id=row["external_run_id"],
                    )
                return ClaimDecision(
                    action="IN_FLIGHT_FOLLOW",
                    claim_id=row["claim_id"],
                    claim_state=row["claim_state"],
                    external_run_id=row["external_run_id"],
                )

            # 2. Check slot occupation conflict
            slot_row = conn.execute(
                """
                SELECT claim_id, canonical_economic_identity_sha256, claim_state
                FROM manual_sim_claims
                WHERE auth_group_id = ? AND account_slot = ?
                  AND claim_state IN ('CLAIMED_RESERVED', 'EXTERNAL_DISPATCHED',
                                      'EXTERNAL_OUTCOME_UNKNOWN', 'ARCHIVED_VERIFIED')
                """,
                (auth_group_id, account_slot),
            ).fetchone()
            if slot_row is not None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"slot {account_slot} already occupied by claim_id={slot_row['claim_id']} "
                    f"({slot_row['claim_state']})",
                    reason_code="SLOT_ALREADY_OCCUPIED_CONFLICT",
                )

            # 3. Sequential gate: slot i requires slot i-1 to be ARCHIVED_VERIFIED
            if enforce_sequential_gate:
                slot_idx = TEN_ACCOUNT_SLOTS.index(account_slot)
                if slot_idx > 0:
                    prev_slot = TEN_ACCOUNT_SLOTS[slot_idx - 1]
                    prev_row = conn.execute(
                        """
                        SELECT claim_id FROM manual_sim_claims
                        WHERE auth_group_id = ? AND account_slot = ? AND claim_state = 'ARCHIVED_VERIFIED'
                        """,
                        (auth_group_id, prev_slot),
                    ).fetchone()
                    if prev_row is None:
                        conn.execute("ROLLBACK")
                        raise ClaimAuthorityError(
                            f"sequential gate blocked: previous slot {prev_slot} is not ARCHIVED_VERIFIED",
                            reason_code="SEQUENTIAL_SLOT_GATE_BLOCKED",
                        )

            claim_id = hub_claim_id or f"msim_claim_{uuid4().hex[:16]}"
            now = self._now_iso()
            conn.execute(
                """
                INSERT INTO manual_sim_claims (
                    claim_id, auth_group_id, account_slot,
                    canonical_economic_identity_sha256, job_name,
                    claim_state, external_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'CLAIMED_RESERVED', NULL, ?, ?)
                """,
                (claim_id, auth_group_id, account_slot, canonical_economic_identity_sha256, job_name, now, now),
            )
            conn.execute("COMMIT")
            return ClaimDecision(action="CLAIMED_NEW", claim_id=claim_id, claim_state="CLAIMED_RESERVED")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def mark_dispatched(self, claim_id: str, *, external_run_id: str) -> None:
        self._transition(
            claim_id,
            allowed_from=("CLAIMED_RESERVED", "EXTERNAL_OUTCOME_UNKNOWN"),
            target="EXTERNAL_DISPATCHED",
            external_run_id=external_run_id,
        )

    def mark_outcome_unknown(self, claim_id: str) -> None:
        """Retain dual unique-index lock upon disconnect or lost receipt (forbids second start)."""
        self._transition(
            claim_id,
            allowed_from=("CLAIMED_RESERVED", "EXTERNAL_DISPATCHED"),
            target="EXTERNAL_OUTCOME_UNKNOWN",
        )

    def mark_archived_verified(self, claim_id: str, *, external_run_id: str) -> None:
        self._transition(
            claim_id,
            allowed_from=("EXTERNAL_DISPATCHED", "EXTERNAL_OUTCOME_UNKNOWN"),
            target="ARCHIVED_VERIFIED",
            external_run_id=external_run_id,
        )

    def release_confirmed_unstarted(
        self,
        claim_id: str,
        *,
        positive_zero_start_proof: Mapping[str, bool],
    ) -> None:
        """Release ONLY when positive proof confirms zero start, zero checkpoint, zero bundle, zero archive."""
        required_keys = ("zero_started", "zero_in_flight", "zero_checkpoint", "zero_bundle", "zero_archive")
        if not all(positive_zero_start_proof.get(k) is True for k in required_keys):
            raise ClaimAuthorityError(
                "cannot release claim without positive proof of zero start/in-flight/checkpoint/bundle/archive",
                reason_code="UNPROVEN_ZERO_START_RELEASE_FORBIDDEN",
            )
        with self._connect() as conn:
            started = conn.execute(
                "SELECT 1 FROM manual_sim_economic_starts WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            has_exec = conn.execute(
                "SELECT 1 FROM manual_sim_claim_executions WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            if started is not None or has_exec is not None:
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} already has recorded economic execution/start and cannot be released",
                    reason_code="UNPROVEN_ZERO_START_RELEASE_FORBIDDEN",
                )
        self._transition(
            claim_id,
            allowed_from=("CLAIMED_RESERVED", "EXTERNAL_OUTCOME_UNKNOWN"),
            target="RELEASED_FAILED",
        )

    def economic_start_count(self, *, claim_id: str | None = None) -> int:
        """Shared durable economic start count across all workers and directories."""
        with self._connect() as conn:
            if claim_id is not None:
                row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM manual_sim_economic_starts WHERE claim_id = ?",
                    (claim_id,),
                ).fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) AS cnt FROM manual_sim_economic_starts").fetchone()
            return int(row["cnt"]) if row is not None else 0

    def reconcile_claim(self, claim_id: str) -> dict[str, Any]:
        """Read-only reconciliation over shared durable claim + execution + start ledger."""
        with self._connect() as conn:
            claim = conn.execute("SELECT * FROM manual_sim_claims WHERE claim_id = ?", (claim_id,)).fetchone()
            if claim is None:
                return {"found": False, "manual_sim_claim_id": claim_id}
            exec_row = conn.execute(
                "SELECT * FROM manual_sim_claim_executions WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            starts_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM manual_sim_economic_starts WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            return {
                "found": True,
                "manual_sim_claim_id": claim["claim_id"],
                "auth_group_id": claim["auth_group_id"],
                "account_slot": claim["account_slot"],
                "canonical_economic_identity_sha256": claim["canonical_economic_identity_sha256"],
                "claim_state": claim["claim_state"],
                "execution_attempt_id": (
                    json.loads(exec_row["sealed_bundle_json"]).get("execution_attempt_id")
                    if exec_row is not None and exec_row["sealed_bundle_json"] else None
                ),
                "external_run_id": (
                    exec_row["external_run_id"] if exec_row is not None else claim["external_run_id"]
                ),
                "execution_state": exec_row["execution_state"] if exec_row is not None else "NONE",
                "in_flight": bool(exec_row is not None and exec_row["execution_state"] == "IN_FLIGHT"),
                "has_recovery_owner": bool(exec_row is not None and exec_row["recovery_owner_token"]),
                "economic_start_count": int(starts_row["cnt"]) if starts_row is not None else 0,
                "bundle_sha256": exec_row["bundle_sha256"] if exec_row is not None else None,
                "sealed_bundle": (
                    json.loads(exec_row["sealed_bundle_json"])
                    if exec_row is not None and exec_row["sealed_bundle_json"]
                    else None
                ),
            }

    def acquire_recovery_ownership(
        self,
        *,
        claim_id: str,
        canonical_economic_identity_sha256: str,
        auth_group_id: str,
        account_slot: str,
    ) -> str:
        """Grant exclusive single-winner recovery ownership for an IN_FLIGHT claim after reconciliation."""
        if not isinstance(auth_group_id, str) or not auth_group_id.strip():
            raise ClaimAuthorityError("non-empty auth_group_id is required", reason_code="CLAIM_AUTH_GROUP_REQUIRED")
        if not isinstance(account_slot, str) or not account_slot.strip():
            raise ClaimAuthorityError("non-empty account_slot is required", reason_code="CLAIM_SLOT_MISMATCH")

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            claim = conn.execute("SELECT * FROM manual_sim_claims WHERE claim_id = ?", (claim_id,)).fetchone()
            if claim is None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(f"unknown claim_id={claim_id!r}", reason_code="UNISSUED_CLAIM_ID")
            if claim["claim_state"] == "RELEASED_FAILED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(f"claim_id={claim_id!r} is RELEASED_FAILED", reason_code="CLAIM_RELEASED_FAILED")
            if claim["claim_state"] == "ARCHIVED_VERIFIED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(f"claim_id={claim_id!r} is already ARCHIVED_VERIFIED", reason_code="CLAIM_ALREADY_ARCHIVED_VERIFIED")
            if claim["canonical_economic_identity_sha256"] != canonical_economic_identity_sha256:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError("economic identity mismatch", reason_code="CLAIM_IDENTITY_CONFLICT")
            if claim["auth_group_id"] != auth_group_id.strip():
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError("auth_group_id mismatch", reason_code="CLAIM_AUTH_GROUP_MISMATCH")
            if claim["account_slot"] != account_slot.strip():
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError("account_slot mismatch", reason_code="CLAIM_SLOT_MISMATCH")
            if claim["claim_state"] not in ("EXTERNAL_DISPATCHED", "EXTERNAL_OUTCOME_UNKNOWN"):
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} in state {claim['claim_state']} cannot grant recovery ownership",
                    reason_code="RECOVERY_OWNERSHIP_REQUIRED",
                )
            exec_row = conn.execute(
                "SELECT * FROM manual_sim_claim_executions WHERE claim_id = ? AND canonical_economic_identity_sha256 = ?",
                (claim_id, canonical_economic_identity_sha256),
            ).fetchone()
            if exec_row is None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError("no in-flight execution record exists", reason_code="RECOVERY_OWNERSHIP_REQUIRED")
            if exec_row["execution_state"] == "COMPLETED_SEALED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError("claim already completed and sealed", reason_code="CLAIM_ALREADY_COMPLETED_RECONCILE_REQUIRED")
            if exec_row["recovery_owner_token"] is not None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"recovery ownership already held for claim_id={claim_id!r}",
                    reason_code="CONCURRENT_RECOVERY_CONFLICT",
                )

            token = f"msim_rec_{uuid4().hex}"
            conn.execute(
                """
                UPDATE manual_sim_claim_executions
                SET recovery_owner_token = ?, recovery_claimed = 0, updated_at = ?
                WHERE claim_id = ? AND canonical_economic_identity_sha256 = ?
                """,
                (token, self._now_iso(), claim_id, canonical_economic_identity_sha256),
            )
            conn.execute("COMMIT")
            return token
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def begin_claim_execution(
        self,
        *,
        claim_id: str,
        canonical_economic_identity_sha256: str,
        auth_group_id: str,
        account_slot: str,
        external_run_id: str,
        work_dir: str,
        is_resume: bool = False,
        recovery_owner_token: str | None = None,
    ) -> dict[str, Any]:
        """Atomically bind acceptance, start-counting, and recovery ownership in shared SQLite."""
        if not isinstance(auth_group_id, str) or not auth_group_id.strip():
            raise ClaimAuthorityError("non-empty auth_group_id is required", reason_code="CLAIM_AUTH_GROUP_REQUIRED")
        if not isinstance(account_slot, str) or not account_slot.strip():
            raise ClaimAuthorityError("non-empty account_slot is required", reason_code="CLAIM_SLOT_MISMATCH")
        clean_group = auth_group_id.strip()
        clean_slot = account_slot.strip()
        if claim_id.startswith("MSC_"):
            from .archive_bridge import archive_run_id

            if external_run_id != archive_run_id(claim_id, clean_slot):
                raise ValueError("Hub archive ID mismatch")

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            claim = conn.execute("SELECT * FROM manual_sim_claims WHERE claim_id = ?", (claim_id,)).fetchone()
            if claim is None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} was not issued by authoritative claim ledger",
                    reason_code="UNISSUED_CLAIM_ID",
                )
            if claim["claim_state"] == "RELEASED_FAILED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} is RELEASED_FAILED and cannot execute",
                    reason_code="CLAIM_RELEASED_FAILED",
                )
            if claim["canonical_economic_identity_sha256"] != canonical_economic_identity_sha256:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} economic identity mismatches compiled plan",
                    reason_code="CLAIM_IDENTITY_CONFLICT",
                )
            if claim["account_slot"] != clean_slot:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} bound to slot {claim['account_slot']!r}, not {clean_slot!r}",
                    reason_code="CLAIM_SLOT_MISMATCH",
                )
            if claim["auth_group_id"] != clean_group:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} auth_group_id mismatch",
                    reason_code="CLAIM_AUTH_GROUP_MISMATCH",
                )

            exec_row = conn.execute(
                "SELECT * FROM manual_sim_claim_executions WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            if exec_row is not None and exec_row["canonical_economic_identity_sha256"] != canonical_economic_identity_sha256:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    "existing durable execution record conflicts with plan identity",
                    reason_code="CLAIM_IDENTITY_CONFLICT",
                )

            state = claim["claim_state"]
            if state == "ARCHIVED_VERIFIED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} is already ARCHIVED_VERIFIED; route through reconciliation/EXACT_REUSE",
                    reason_code="CLAIM_ALREADY_ARCHIVED_VERIFIED",
                )

            now = self._now_iso()
            if state == "CLAIMED_RESERVED":
                if is_resume:
                    conn.execute("ROLLBACK")
                    raise ClaimAuthorityError(
                        f"cannot resume unstarted CLAIMED_RESERVED claim_id={claim_id!r}",
                        reason_code="RECOVERY_OWNERSHIP_REQUIRED",
                    )
                if exec_row is not None:
                    conn.execute("ROLLBACK")
                    raise ClaimAuthorityError(
                        f"claim_id={claim_id!r} already has an accepted execution record",
                        reason_code="CLAIM_ALREADY_ACCEPTED_IN_FLIGHT",
                    )
                owner_token = f"msim_own_{uuid4().hex}"
                conn.execute(
                    """
                    INSERT INTO manual_sim_claim_executions (
                        claim_id, canonical_economic_identity_sha256, auth_group_id,
                        account_slot, external_run_id, execution_state, owner_token,
                        recovery_owner_token, recovery_claimed, sealed_bundle_json,
                        bundle_sha256, work_dir, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 'IN_FLIGHT', ?, NULL, 0, NULL, NULL, ?, ?)
                    """,
                    (
                        claim_id,
                        canonical_economic_identity_sha256,
                        clean_group,
                        clean_slot,
                        external_run_id,
                        owner_token,
                        work_dir,
                        now,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO manual_sim_economic_starts (
                        claim_id, canonical_economic_identity_sha256, auth_group_id,
                        account_slot, work_dir, started_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (claim_id, canonical_economic_identity_sha256, clean_group, clean_slot, work_dir, now),
                )
                conn.execute(
                    """
                    UPDATE manual_sim_claims
                    SET claim_state = 'EXTERNAL_DISPATCHED', external_run_id = ?, updated_at = ?
                    WHERE claim_id = ?
                    """,
                    (external_run_id, now, claim_id),
                )
                conn.execute("COMMIT")
                return {
                    "mode": "FRESH_START",
                    "owner_token": owner_token,
                    "external_run_id": external_run_id,
                }

            # state in ('EXTERNAL_DISPATCHED', 'EXTERNAL_OUTCOME_UNKNOWN')
            if not is_resume:
                conn.execute("ROLLBACK")
                if exec_row is not None and exec_row["execution_state"] == "COMPLETED_SEALED":
                    raise ClaimAuthorityError(
                        f"claim_id={claim_id!r} is already COMPLETED_SEALED; route through reconcile_claim",
                        reason_code="CLAIM_ALREADY_COMPLETED_RECONCILE_REQUIRED",
                    )
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} is {state} and cannot start a duplicate computation",
                    reason_code="CLAIM_ALREADY_ACCEPTED_IN_FLIGHT",
                )

            # Authorized checkpoint recovery path
            if exec_row is None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} has no in-flight execution record; route through reconciliation",
                    reason_code="RECOVERY_OWNERSHIP_REQUIRED",
                )
            if exec_row["execution_state"] == "COMPLETED_SEALED":
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"claim_id={claim_id!r} is already COMPLETED_SEALED; resume forbidden",
                    reason_code="CLAIM_ALREADY_COMPLETED_RECONCILE_REQUIRED",
                )
            if not recovery_owner_token or exec_row["recovery_owner_token"] != recovery_owner_token:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"resume_from for claim_id={claim_id!r} requires exclusive reconciled recovery_owner_token",
                    reason_code="RECOVERY_OWNERSHIP_REQUIRED",
                )
            if int(exec_row["recovery_claimed"]) != 0:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"recovery ownership for claim_id={claim_id!r} is already claimed by another worker",
                    reason_code="CONCURRENT_RECOVERY_CONFLICT",
                )

            conn.execute(
                """
                UPDATE manual_sim_claim_executions
                SET recovery_claimed = 1, owner_token = ?, work_dir = ?, updated_at = ?
                WHERE claim_id = ? AND canonical_economic_identity_sha256 = ?
                """,
                (recovery_owner_token, work_dir, now, claim_id, canonical_economic_identity_sha256),
            )
            if state == "EXTERNAL_OUTCOME_UNKNOWN":
                conn.execute(
                    """
                    UPDATE manual_sim_claims
                    SET claim_state = 'EXTERNAL_DISPATCHED', updated_at = ?
                    WHERE claim_id = ?
                    """,
                    (now, claim_id),
                )
            conn.execute("COMMIT")
            return {
                "mode": "AUTHORIZED_RECOVERY",
                "owner_token": recovery_owner_token,
                "external_run_id": exec_row["external_run_id"],
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def complete_claim_execution(
        self,
        *,
        claim_id: str,
        canonical_economic_identity_sha256: str,
        owner_token: str,
        bundle_dict: Mapping[str, Any],
        bundle_sha256: str,
    ) -> None:
        """Atomically seal the completed bundle in the shared durable execution record."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            exec_row = conn.execute(
                "SELECT * FROM manual_sim_claim_executions WHERE claim_id = ? AND canonical_economic_identity_sha256 = ?",
                (claim_id, canonical_economic_identity_sha256),
            ).fetchone()
            if exec_row is None or exec_row["owner_token"] != owner_token:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"caller does not own active execution for claim_id={claim_id!r}",
                    reason_code="EXECUTION_OWNERSHIP_LOST",
                )
            conn.execute(
                """
                UPDATE manual_sim_claim_executions
                SET execution_state = 'COMPLETED_SEALED',
                    sealed_bundle_json = ?,
                    bundle_sha256 = ?,
                    updated_at = ?
                WHERE claim_id = ? AND canonical_economic_identity_sha256 = ?
                """,
                (
                    canonical_json(dict(bundle_dict)),
                    bundle_sha256,
                    self._now_iso(),
                    claim_id,
                    canonical_economic_identity_sha256,
                ),
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def get_claim(self, claim_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM manual_sim_claims WHERE claim_id = ?", (claim_id,)).fetchone()
            return dict(row) if row is not None else None

    def _transition(
        self,
        claim_id: str,
        *,
        allowed_from: tuple[ClaimState, ...],
        target: ClaimState,
        external_run_id: str | None = None,
    ) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT claim_state, external_run_id, account_slot FROM manual_sim_claims WHERE claim_id = ?",
                (claim_id,),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(f"unknown claim_id={claim_id}", reason_code="CLAIM_NOT_FOUND")
            if row["claim_state"] not in allowed_from:
                conn.execute("ROLLBACK")
                raise ClaimAuthorityError(
                    f"invalid transition {row['claim_state']} -> {target} for {claim_id}",
                    reason_code="INVALID_CLAIM_TRANSITION",
                )
            run_id = external_run_id if external_run_id is not None else row["external_run_id"]
            if claim_id.startswith("MSC_") and run_id is not None:
                from .archive_bridge import archive_run_id

                if run_id != archive_run_id(claim_id, row["account_slot"]):
                    raise ValueError("Hub archive ID mismatch")
            conn.execute(
                """
                UPDATE manual_sim_claims
                SET claim_state = ?, external_run_id = ?, updated_at = ?
                WHERE claim_id = ?
                """,
                (target, run_id, self._now_iso(), claim_id),
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()
