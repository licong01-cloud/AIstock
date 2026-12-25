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
from .shared_capacity_matcher import MatcherOrder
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
        last_marked_nav_cny: Decimal | None = None,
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
                }
                for o in active_orders
            ],
            "operator_busy_until": operator_busy_until.isoformat() if operator_busy_until else None,
            "daily_navs": list(daily_navs or []),
            "total_fills": int(total_fills),
            "total_fees_cny": str(total_fees_cny),
            "last_marked_nav_cny": str(last_marked_nav_cny) if last_marked_nav_cny is not None else None,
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

        # Preserve original order_effective_at verbatim on recovery (D-06)!
        restored_orders = [
            MatcherOrder(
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
            )
            for o in raw["active_orders"]
        ]
        busy_until = (
            datetime.fromisoformat(raw["operator_busy_until"]) if raw.get("operator_busy_until") else None
        )
        return {
            "trade_date": date.fromisoformat(raw["trade_date"]),
            "event_seq": int(raw["event_seq"]),
            "active_orders": restored_orders,
            "operator_busy_until": busy_until,
            "daily_navs": list(raw.get("daily_navs", [])),
            "total_fills": int(raw.get("total_fills", 0)),
            "total_fees_cny": Decimal(raw.get("total_fees_cny", "0.00")),
            "last_marked_nav_cny": (
                Decimal(raw["last_marked_nav_cny"]) if raw.get("last_marked_nav_cny") is not None else None
            ),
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
    ) -> ClaimDecision:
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
                SELECT claim_id, claim_state, external_run_id
                FROM manual_sim_claims
                WHERE canonical_economic_identity_sha256 = ?
                  AND claim_state IN ('CLAIMED_RESERVED', 'EXTERNAL_DISPATCHED',
                                      'EXTERNAL_OUTCOME_UNKNOWN', 'ARCHIVED_VERIFIED')
                """,
                (canonical_economic_identity_sha256,),
            ).fetchone()
            if row is not None:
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

            claim_id = f"msim_claim_{uuid4().hex[:16]}"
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
        self._transition(
            claim_id,
            allowed_from=("CLAIMED_RESERVED", "EXTERNAL_OUTCOME_UNKNOWN"),
            target="RELEASED_FAILED",
        )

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
                "SELECT claim_state, external_run_id FROM manual_sim_claims WHERE claim_id = ?",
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
