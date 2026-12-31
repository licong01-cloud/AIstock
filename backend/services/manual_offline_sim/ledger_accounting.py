"""Single canonical itemized fee accounting, cash/seat separation, corporate actions, and delisting (C05/C06/D-04)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from typing import Any, Literal, Mapping, Sequence

from backend.execution_algos.board_lot import round_to_board_lot
from backend.services.trading_core.corporate_actions import (
    DistributionClaim,
    DistributionFact,
    DistributionState,
    DistributionTerms,
    DividendClock,
    advance_distributions,
)
from backend.services.trading_core.models import OrderSide, PositionLot

from .contracts import (
    DelistingPositionStatus,
    DelistingRecoveryStatus,
    FeeScheduleV1,
)


_CENT = Decimal("0.01")
_ZERO = Decimal("0.00")


def _money(val: Decimal | int | float | str) -> Decimal:
    return Decimal(str(val)).quantize(_CENT, rounding=ROUND_HALF_UP)


class LedgerConservationError(RuntimeError):
    """Raised immediately when end-of-day NAV or per-stock reconciliation fails."""


@dataclass(frozen=True)
class ItemizedFeeBreakdown:
    parent_order_id: str
    symbol: str
    side: OrderSide
    notional: Decimal
    delta_commission: Decimal
    stamp_tax: Decimal
    transfer_fee: Decimal
    total_fee: Decimal


@dataclass
class ParentOrderFeeState:
    parent_order_id: str
    symbol: str
    side: OrderSide
    cumulative_notional: Decimal = _ZERO
    charged_commission: Decimal = _ZERO
    charged_stamp_tax: Decimal = _ZERO
    charged_transfer_fee: Decimal = _ZERO

    @property
    def total_charged_fee(self) -> Decimal:
        return _money(self.charged_commission + self.charged_stamp_tax + self.charged_transfer_fee)


class CanonicalItemizedFeeCalculator:
    """Single canonical fee-debit authority (ZERO double-charging with InMemoryLedger).

    Binds commission 5 CNY floor, sell-only stamp tax (no floor), and transfer fee
    to a unified ``parent_order_id`` across reservation, partial fills, cancel-replace
    (new parent_order_id starts a fresh 5 CNY floor), and checkpoint restoration.
    """

    def __init__(self, schedule: FeeScheduleV1) -> None:
        self.schedule = schedule
        self._states: dict[tuple[str, str, OrderSide], ParentOrderFeeState] = {}

    def estimate_max_buy_fee(self, *, symbol: str, qty: int, limit_price: Decimal) -> Decimal:
        if qty <= 0 or limit_price <= 0:
            return _ZERO
        notional = _money(Decimal(qty) * limit_price)
        comm = max(
            self.schedule.min_commission_cny,
            _money(notional * self.schedule.commission_rate),
        )
        transfer_rate = (
            self.schedule.transfer_fee_sh_rate
            if symbol.endswith(".SH")
            else self.schedule.transfer_fee_sz_rate
        )
        transfer = _money(notional * transfer_rate)
        return _money(comm + transfer)

    def calculate_and_record(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        side: OrderSide,
        qty: int,
        price: Decimal,
    ) -> ItemizedFeeBreakdown:
        breakdown = self.preview(
            parent_order_id=parent_order_id, symbol=symbol, side=side, qty=qty, price=price
        )
        self.record(breakdown)
        return breakdown

    def preview(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        side: OrderSide,
        qty: int,
        price: Decimal,
    ) -> ItemizedFeeBreakdown:
        if qty <= 0 or price <= 0:
            raise ValueError("qty and price must be positive")
        notional = _money(Decimal(qty) * price)
        key = (parent_order_id, symbol, side)
        state = self._states.get(key)
        if state is None:
            state = ParentOrderFeeState(parent_order_id=parent_order_id, symbol=symbol, side=side)

        new_cum_notional = _money(state.cumulative_notional + notional)
        raw_cum_comm = _money(new_cum_notional * self.schedule.commission_rate)
        target_cum_comm = max(self.schedule.min_commission_cny, raw_cum_comm)
        delta_comm = _money(max(_ZERO, target_cum_comm - state.charged_commission))

        stamp_tax = (
            _money(notional * self.schedule.stamp_tax_sell_rate)
            if side == OrderSide.SELL
            else _ZERO
        )
        transfer_rate = (
            self.schedule.transfer_fee_sh_rate
            if symbol.endswith(".SH")
            else self.schedule.transfer_fee_sz_rate
        )
        transfer_fee = _money(notional * transfer_rate)
        total_fee = _money(delta_comm + stamp_tax + transfer_fee)

        return ItemizedFeeBreakdown(
            parent_order_id=parent_order_id,
            symbol=symbol,
            side=side,
            notional=notional,
            delta_commission=delta_comm,
            stamp_tax=stamp_tax,
            transfer_fee=transfer_fee,
            total_fee=total_fee,
        )

    def record(self, breakdown: ItemizedFeeBreakdown) -> None:
        """Commit an accepted fill before previewing the next fill for this parent."""
        key = (breakdown.parent_order_id, breakdown.symbol, breakdown.side)
        state = self._states.get(key)
        if state is None:
            state = ParentOrderFeeState(*key)
            self._states[key] = state
        state.cumulative_notional = _money(state.cumulative_notional + breakdown.notional)
        state.charged_commission = _money(state.charged_commission + breakdown.delta_commission)
        state.charged_stamp_tax = _money(state.charged_stamp_tax + breakdown.stamp_tax)
        state.charged_transfer_fee = _money(state.charged_transfer_fee + breakdown.transfer_fee)

    def restore_parent_order_fee_state(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        side: OrderSide,
        cumulative_notional: Decimal,
        charged_commission: Decimal,
        charged_stamp_tax: Decimal = _ZERO,
        charged_transfer_fee: Decimal = _ZERO,
    ) -> None:
        key = (parent_order_id, symbol, side)
        restored = ParentOrderFeeState(
            parent_order_id=parent_order_id,
            symbol=symbol,
            side=side,
            cumulative_notional=_money(cumulative_notional),
            charged_commission=_money(charged_commission),
            charged_stamp_tax=_money(charged_stamp_tax),
            charged_transfer_fee=_money(charged_transfer_fee),
        )
        existing = self._states.get(key)
        if existing is not None and existing != restored:
            raise ValueError(f"conflicting restored fee state for parent_order_id={parent_order_id}")
        self._states[key] = restored

    def export_states(self) -> list[dict[str, Any]]:
        return [
            {
                "parent_order_id": s.parent_order_id,
                "symbol": s.symbol,
                "side": s.side.value,
                "cumulative_notional": str(s.cumulative_notional),
                "charged_commission": str(s.charged_commission),
                "charged_stamp_tax": str(s.charged_stamp_tax),
                "charged_transfer_fee": str(s.charged_transfer_fee),
            }
            for _, s in sorted(self._states.items(), key=lambda item: (item[0][0], item[0][1], item[0][2].value))
        ]


CashSeatEventType = Literal[
    "CASH_LOCKED",
    "FILL_SETTLED",
    "CASH_UNLOCKED",
    "POSITIVE_NET_SELL_CASH_AVAILABLE",
    "POSITION_FULLY_CLEARED",
    "SEAT_RELEASED",
]


@dataclass(frozen=True)
class CashSeatEvent:
    event_type: CashSeatEventType
    timestamp: datetime
    symbol: str
    parent_order_id: str | None
    cash_delta: Decimal = _ZERO
    free_seats_after: int = 0
    detail: str = ""


@dataclass(frozen=True)
class SameDayCorpActionEvidence:
    """Real visibility proof when DistributionTerms has known_at == record_date."""

    terms_sha256: str
    announced_at: datetime
    cutoff_at: datetime
    verified: bool


@dataclass(frozen=True)
class DelistedPositionRecord:
    symbol: str
    quantity: int
    delist_date: date
    status: DelistingPositionStatus = "DELISTED_FROZEN"
    recovery_status: DelistingRecoveryStatus = "UNKNOWN_RECOVERY"
    last_verified_close: Decimal | None = None
    last_verified_close_date: date | None = None
    verified_liquidation_cash_cny: Decimal | None = None

    def sensitivity_scenarios(self) -> dict[str, Any]:
        """Strictly dated sensitivity scenarios; NEVER claims last close is a provable upper bound."""
        last_close_val = (
            _money(Decimal(self.quantity) * self.last_verified_close)
            if self.last_verified_close is not None
            else None
        )
        return {
            "symbol": self.symbol,
            "quantity": self.quantity,
            "status": self.status,
            "recovery_status": self.recovery_status,
            "zero_recovery_scenario_cny": str(_ZERO),
            "dated_last_close_reference_scenario_cny": str(last_close_val) if last_close_val is not None else None,
            "dated_last_close_as_of": (
                self.last_verified_close_date.isoformat() if self.last_verified_close_date else None
            ),
            "is_provable_upper_bound": False,
            "provable_bounds_status": "UNKNOWN" if self.recovery_status == "UNKNOWN_RECOVERY" else "VERIFIED",
        }


@dataclass(frozen=True)
class DailyConservationReport:
    trade_date: date
    cash_avail: Decimal
    cash_frozen: Decimal
    physical_holdings_mv: Decimal
    cash_receivable: Decimal
    verified_in_flight_shares_receivable_mv: Decimal
    liabilities: Decimal
    nav_verified: Decimal
    residual_cny: Decimal
    per_stock_reconciliation: dict[str, dict[str, Any]]
    delisted_sensitivity: list[dict[str, Any]]
    has_unknown_recovery: bool


class ManualAccountLedger:
    """Authoritative offline ledger with single-entry itemized fees, cash/seat separation, and corporate actions."""

    def __init__(
        self,
        *,
        portfolio_id: str,
        initial_cash: Decimal,
        seat_count: int = 10,
        fee_schedule: FeeScheduleV1 | None = None,
        dividend_clock: DividendClock = "PAY_DATE_BEFORE_ORDERS",
    ) -> None:
        self.portfolio_id = portfolio_id
        self._opening_cash_total: Decimal = _money(initial_cash)
        self.cash_avail: Decimal = _money(initial_cash)
        self.cash_frozen: Decimal = _ZERO
        self.seat_count = seat_count
        self.occupied_seats: set[str] = set()
        self.positions: dict[str, PositionLot] = {}
        self.delisted_positions: dict[str, DelistedPositionRecord] = {}
        self.fee_calculator = CanonicalItemizedFeeCalculator(fee_schedule or FeeScheduleV1())
        self.dividend_clock: DividendClock = dividend_clock
        self.distribution_state: DistributionState | None = None
        self.unverified_corp_action_evidence: list[dict[str, Any]] = []
        self._cash_reservations: dict[str, Decimal] = {}
        self._seat_reservations: dict[str, str] = {}  # parent_order_id -> symbol
        self.events: list[CashSeatEvent] = []
        self.fee_breakdowns: list[ItemizedFeeBreakdown] = []
        # Independent audit trails for P1-3 conservation & per-stock zero-overlap verification
        self._cash_journal: list[tuple[str, Decimal]] = []
        self._expected_physical_qty: dict[str, int] = {}
        self._credited_share_terms: set[str] = set()

    @property
    def free_seats(self) -> int:
        reserved_new_symbols = {
            sym for sym in self._seat_reservations.values()
            if sym not in self.occupied_seats
        }
        return max(0, self.seat_count - len(self.occupied_seats) - len(reserved_new_symbols))

    @staticmethod
    def compute_normal_buy_anchor(
        *,
        sell_start_at: datetime,
        no_normal_sell_anchor_at: datetime,
        last_normal_sell_confirm_at: datetime | None,
        first_positive_net_cash_at: datetime | None,
        wait_after_anchor_sec: int = 300,
    ) -> datetime:
        """Compute normal buy window start anchor (C04/C05).

        When there are NO normal sell orders, uses ``no_normal_sell_anchor_at`` (14:30:00)
        AND still adds ``wait_after_anchor_sec`` (300s -> 14:35:00)!
        """
        if last_normal_sell_confirm_at is None:
            anchor = no_normal_sell_anchor_at
        else:
            anchor = (
                max(last_normal_sell_confirm_at, first_positive_net_cash_at)
                if first_positive_net_cash_at is not None
                else last_normal_sell_confirm_at
            )
        return anchor + timedelta(seconds=wait_after_anchor_sec)

    def size_buy_quantity_with_fees(
        self,
        *,
        symbol: str,
        target_budget_cny: Decimal,
        limit_price: Decimal,
    ) -> int:
        """Compute max legal board-lot buy qty whose limit notional + max estimated fee fits in budget & cash_avail."""
        effective_budget = min(_money(target_budget_cny), self.cash_avail)
        if effective_budget <= _ZERO or limit_price <= _ZERO:
            return 0
        raw_qty = int(effective_budget // limit_price)
        qty = round_to_board_lot(raw_qty, symbol, side="BUY", allow_sell_residual=False)
        while qty > 0:
            est_notional = _money(Decimal(qty) * limit_price)
            est_fee = self.fee_calculator.estimate_max_buy_fee(
                symbol=symbol,
                qty=qty,
                limit_price=limit_price,
            )
            if est_notional + est_fee <= effective_budget:
                return qty
            # Step down by one board lot increment
            qty = round_to_board_lot(qty - 1, symbol, side="BUY", allow_sell_residual=False)
        return 0

    def reserve_buy(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        qty: int,
        limit_price: Decimal,
        timestamp: datetime,
    ) -> Decimal:
        """Lock cash (including estimated fee ceiling) and seat for a buy order."""
        if symbol not in self.occupied_seats and self.free_seats <= 0:
            raise ValueError(f"NO_FREE_SEAT for buy symbol={symbol}")
        est_notional = _money(Decimal(qty) * limit_price)
        est_fee = self.fee_calculator.estimate_max_buy_fee(symbol=symbol, qty=qty, limit_price=limit_price)
        required = _money(est_notional + est_fee)
        if required > self.cash_avail:
            raise ValueError(f"INSUFFICIENT_CASH: required={required}, cash_avail={self.cash_avail}")
        self.cash_avail = _money(self.cash_avail - required)
        self.cash_frozen = _money(self.cash_frozen + required)
        self._cash_reservations[parent_order_id] = _money(
            self._cash_reservations.get(parent_order_id, _ZERO) + required
        )
        if symbol not in self.occupied_seats:
            self._seat_reservations[parent_order_id] = symbol
        self.events.append(
            CashSeatEvent(
                event_type="CASH_LOCKED",
                timestamp=timestamp,
                symbol=symbol,
                parent_order_id=parent_order_id,
                cash_delta=-required,
                free_seats_after=self.free_seats,
                detail=f"qty={qty}, limit={limit_price}, est_fee={est_fee}",
            )
        )
        return required

    def release_buy_reservation(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        timestamp: datetime,
        reason: str = "UNFILLED_OR_CANCELLED",
    ) -> Decimal:
        locked = self._cash_reservations.pop(parent_order_id, _ZERO)
        self._seat_reservations.pop(parent_order_id, None)
        if locked > _ZERO:
            self.cash_frozen = _money(self.cash_frozen - locked)
            self.cash_avail = _money(self.cash_avail + locked)
            self.events.append(
                CashSeatEvent(
                    event_type="CASH_UNLOCKED",
                    timestamp=timestamp,
                    symbol=symbol,
                    parent_order_id=parent_order_id,
                    cash_delta=locked,
                    free_seats_after=self.free_seats,
                    detail=reason,
                )
            )
        return locked

    def apply_fill(
        self,
        *,
        parent_order_id: str,
        symbol: str,
        side: OrderSide,
        qty: int,
        price: Decimal,
        trade_time: datetime,
        receipt_confirmed_at: datetime,
    ) -> ItemizedFeeBreakdown:
        """Apply fill with SINGLE canonical itemized fee debit and strict cash/seat separation."""
        if symbol in self.delisted_positions:
            raise ValueError(f"cannot trade DELISTED_FROZEN position {symbol}")
        breakdown = self.fee_calculator.preview(
            parent_order_id=parent_order_id,
            symbol=symbol,
            side=side,
            qty=qty,
            price=price,
        )
        trade_date = trade_time.date()

        if side == OrderSide.BUY:
            total_cost = _money(breakdown.notional + breakdown.total_fee)
            reserved = self._cash_reservations.get(parent_order_id, _ZERO)
            from_frozen = min(reserved, total_cost)
            from_avail = _money(total_cost - from_frozen)
            if from_avail > self.cash_avail:
                raise ValueError(
                    f"INSUFFICIENT_CASH on buy fill: total_cost={total_cost}, "
                    f"from_frozen={from_frozen}, cash_avail={self.cash_avail}"
                )
            self.cash_frozen = _money(self.cash_frozen - from_frozen)
            self.cash_avail = _money(self.cash_avail - from_avail)
            self._cash_journal.append((f"BUY:{parent_order_id}:{symbol}", -total_cost))
            self._expected_physical_qty[symbol] = self._expected_physical_qty.get(symbol, 0) + qty
            if parent_order_id in self._cash_reservations:
                self._cash_reservations[parent_order_id] = _money(reserved - from_frozen)

            current = self.positions.get(symbol)
            if current is None:
                self.positions[symbol] = PositionLot(
                    portfolio_id=self.portfolio_id,
                    symbol=symbol,
                    quantity=qty,
                    available_quantity=0,  # T+1 locked on purchase day
                    avg_cost=float(breakdown.notional / Decimal(qty)),
                    trade_date=trade_date,
                )
            else:
                new_qty = current.quantity + qty
                cur_cost = _money(Decimal(str(current.avg_cost)) * Decimal(current.quantity))
                new_avg = (cur_cost + breakdown.notional) / Decimal(new_qty)
                self.positions[symbol] = current.model_copy(
                    update={
                        "quantity": new_qty,
                        "avg_cost": float(new_avg),
                        "trade_date": max(current.trade_date, trade_date),
                    }
                )
            self.occupied_seats.add(symbol)
            self._seat_reservations.pop(parent_order_id, None)
            self.events.append(
                CashSeatEvent(
                    event_type="FILL_SETTLED",
                    timestamp=receipt_confirmed_at,
                    symbol=symbol,
                    parent_order_id=parent_order_id,
                    cash_delta=-total_cost,
                    free_seats_after=self.free_seats,
                    detail=f"BUY qty={qty} price={price} fee={breakdown.total_fee}",
                )
            )
            self.fee_calculator.record(breakdown)
            self.fee_breakdowns.append(breakdown)
            return breakdown

        # SELL side
        current = self.positions.get(symbol)
        if current is None or current.quantity < qty:
            raise ValueError(f"SELL_EXCEEDS_HELD_QUANTITY for {symbol}")
        if current.available_quantity < qty:
            raise ValueError(f"T1_LOCKED: available={current.available_quantity} < sell={qty} for {symbol}")

        net_proceeds = _money(breakdown.notional - breakdown.total_fee)
        self.cash_avail = _money(self.cash_avail + net_proceeds)
        self._cash_journal.append((f"SELL:{parent_order_id}:{symbol}", net_proceeds))
        new_exp_qty = self._expected_physical_qty.get(symbol, current.quantity) - qty
        if new_exp_qty <= 0:
            self._expected_physical_qty.pop(symbol, None)
        else:
            self._expected_physical_qty[symbol] = new_exp_qty
        remaining_qty = current.quantity - qty
        remaining_avail = current.available_quantity - qty

        self.events.append(
            CashSeatEvent(
                event_type="FILL_SETTLED",
                timestamp=receipt_confirmed_at,
                symbol=symbol,
                parent_order_id=parent_order_id,
                cash_delta=net_proceeds,
                free_seats_after=self.free_seats,
                detail=f"SELL qty={qty} price={price} fee={breakdown.total_fee}",
            )
        )
        if net_proceeds > _ZERO:
            self.events.append(
                CashSeatEvent(
                    event_type="POSITIVE_NET_SELL_CASH_AVAILABLE",
                    timestamp=receipt_confirmed_at,
                    symbol=symbol,
                    parent_order_id=parent_order_id,
                    cash_delta=net_proceeds,
                    free_seats_after=self.free_seats,
                )
            )

        if remaining_qty == 0:
            del self.positions[symbol]
            self.events.append(
                CashSeatEvent(
                    event_type="POSITION_FULLY_CLEARED",
                    timestamp=receipt_confirmed_at,
                    symbol=symbol,
                    parent_order_id=parent_order_id,
                    free_seats_after=self.free_seats,
                )
            )
            # Seat is ONLY released upon confirmed full clearance!
            if symbol in self.occupied_seats and symbol not in self.delisted_positions:
                self.occupied_seats.remove(symbol)
                self.events.append(
                    CashSeatEvent(
                        event_type="SEAT_RELEASED",
                        timestamp=receipt_confirmed_at,
                        symbol=symbol,
                        parent_order_id=parent_order_id,
                        free_seats_after=self.free_seats,
                    )
                )
        else:
            # Partial sell NEVER releases the occupied seat!
            self.positions[symbol] = current.model_copy(
                update={
                    "quantity": remaining_qty,
                    "available_quantity": remaining_avail,
                }
            )
        self.fee_calculator.record(breakdown)
        self.fee_breakdowns.append(breakdown)
        return breakdown

    def settle_trade_date(self, settlement_date: date) -> None:
        """Unlock T+1 shares bought before settlement_date."""
        for symbol, lot in list(self.positions.items()):
            if lot.trade_date < settlement_date:
                self.positions[symbol] = lot.model_copy(update={"available_quantity": lot.quantity})

    def advance_corporate_actions(
        self,
        *,
        trade_date: date,
        phase: Literal["OPEN", "CLOSE"],
        record_terms: Sequence[DistributionTerms],
        record_source_sha256: str,
        same_day_evidence: Mapping[str, SameDayCorpActionEvidence] | None = None,
    ) -> DistributionState:
        """Symmetrically advance corporate actions (01 and 02-10 use identical logic).

        Handles ``known_at == record_date`` (allowed by corporate_actions.py:L35-37)
        explicitly: verified same-day announcements are recorded; unverified same-day
        announcements are segregated into ``UNVERIFIED_CORP_ACTION_EVIDENCE``.
        """
        prior_terms: list[DistributionTerms] = []
        same_day_verified_terms: list[DistributionTerms] = []
        evidence_map = same_day_evidence or {}

        for terms in record_terms:
            if phase == "CLOSE" and terms.known_at == trade_date and terms.record_date == trade_date:
                ev = evidence_map.get(terms.terms_sha256)
                if ev is not None and ev.verified and ev.announced_at <= ev.cutoff_at:
                    same_day_verified_terms.append(terms)
                else:
                    self.unverified_corp_action_evidence.append(
                        {
                            "status": "UNVERIFIED_CORP_ACTION_EVIDENCE",
                            "trade_date": trade_date.isoformat(),
                            "symbol": terms.symbol,
                            "terms_sha256": terms.terms_sha256,
                            "known_at": terms.known_at.isoformat(),
                            "record_date": terms.record_date.isoformat(),
                            "reason": "SAME_DAY_ANNOUNCEMENT_VISIBILITY_UNVERIFIED",
                        }
                    )
            else:
                prior_terms.append(terms)

        transition = advance_distributions(
            portfolio_id=self.portfolio_id,
            trade_date=trade_date,
            phase=phase,
            clock=self.dividend_clock,
            state=self.distribution_state,
            positions=self.positions,
            record_terms=tuple(prior_terms),
            record_source_sha256=record_source_sha256,
        )
        self.positions = dict(transition.positions)
        if transition.cash_delta:
            self.cash_avail = _money(self.cash_avail + transition.cash_delta)
            self._cash_journal.append((f"CORP_ACTION_CASH:{trade_date.isoformat()}:{phase}", _money(transition.cash_delta)))
        for fact in transition.state.facts:
            if fact.operation == "SHARES" and fact.terms_sha256 not in self._credited_share_terms:
                self._credited_share_terms.add(fact.terms_sha256)
                self._expected_physical_qty[fact.symbol] = self._expected_physical_qty.get(fact.symbol, 0) + int(fact.shares)
        for sym, lot in self.positions.items():
            if lot.quantity > 0:
                self.occupied_seats.add(sym)

        state = transition.state
        if phase == "CLOSE" and same_day_verified_terms:
            claims = list(state.claims)
            facts = list(state.facts)
            seen = {c.terms.terms_sha256 for c in claims}
            for terms in sorted(same_day_verified_terms, key=lambda t: (t.symbol, t.ex_date, t.terms_sha256)):
                if terms.terms_sha256 in seen:
                    raise ValueError("duplicate economic distribution event")
                seen.add(terms.terms_sha256)
                lot = self.positions.get(terms.symbol)
                if lot is None or not lot.quantity:
                    continue
                cash = terms.cash_yuan_per_record_share * lot.quantity
                if terms.symbol.endswith(".SZ"):
                    cash = cash.quantize(_CENT, rounding=ROUND_DOWN)
                claim = DistributionClaim(
                    terms=terms,
                    recorded_quantity=lot.quantity,
                    cash=cash,
                    shares=terms.stock_per_record_share * lot.quantity,
                )
                claims.append(claim)
                facts.append(
                    DistributionFact(
                        operation="RECORD",
                        terms_sha256=terms.terms_sha256,
                        source_rows_sha256=terms.source_rows_sha256,
                        symbol=terms.symbol,
                        record_quantity=lot.quantity,
                        cash=cash,
                        shares=claim.shares,
                    )
                )
            state = state.model_copy(update={"claims": tuple(claims), "facts": tuple(facts)})

        self.distribution_state = state
        return state

    def freeze_delisted_position(
        self,
        *,
        symbol: str,
        delist_date: date,
        last_verified_close: Decimal | None,
        last_verified_close_date: date | None,
    ) -> DelistedPositionRecord:
        """Freeze held shares upon delisting as DELISTED_FROZEN + UNKNOWN_RECOVERY.

        Retains occupied seat; never counts last close as cash, never zero-fills, never drops sample.
        """
        lot = self.positions.pop(symbol, None)
        if lot is None or lot.quantity <= 0:
            raise ValueError(f"no held position to freeze for delisted symbol={symbol}")
        self._expected_physical_qty.pop(symbol, None)
        rec = DelistedPositionRecord(
            symbol=symbol,
            quantity=lot.quantity,
            delist_date=delist_date,
            status="DELISTED_FROZEN",
            recovery_status="UNKNOWN_RECOVERY",
            last_verified_close=_money(last_verified_close) if last_verified_close is not None else None,
            last_verified_close_date=last_verified_close_date,
        )
        self.delisted_positions[symbol] = rec
        self.occupied_seats.add(symbol)
        return rec

    def settle_verified_delisting_liquidation(
        self,
        *,
        symbol: str,
        liquidation_cash_cny: Decimal,
        timestamp: datetime,
    ) -> DelistedPositionRecord:
        rec = self.delisted_positions.get(symbol)
        if rec is None:
            raise ValueError(f"no DELISTED_FROZEN position for {symbol}")
        cash_val = _money(liquidation_cash_cny)
        if cash_val < _ZERO:
            raise ValueError("liquidation_cash_cny cannot be negative")
        self.cash_avail = _money(self.cash_avail + cash_val)
        self._cash_journal.append((f"DELIST_LIQUIDATION:{symbol}", cash_val))
        settled = DelistedPositionRecord(
            symbol=rec.symbol,
            quantity=0,
            delist_date=rec.delist_date,
            status="DELISTED_FROZEN",
            recovery_status="VERIFIED_LIQUIDATION",
            last_verified_close=rec.last_verified_close,
            last_verified_close_date=rec.last_verified_close_date,
            verified_liquidation_cash_cny=cash_val,
        )
        del self.delisted_positions[symbol]
        if symbol in self.occupied_seats and symbol not in self.positions:
            self.occupied_seats.remove(symbol)
            self.events.append(
                CashSeatEvent(
                    event_type="SEAT_RELEASED",
                    timestamp=timestamp,
                    symbol=symbol,
                    parent_order_id=None,
                    cash_delta=cash_val,
                    free_seats_after=self.free_seats,
                    detail="VERIFIED_DELISTING_LIQUIDATION",
                )
            )
        return settled

    def verify_daily_conservation(
        self,
        *,
        trade_date: date,
        raw_marks: Mapping[str, Decimal | float],
        liabilities: Decimal = _ZERO,
        expected_nav: Decimal | None = None,
    ) -> DailyConservationReport:
        """Verify full EOD conservation equation and per-stock physical vs receivable reconciliation."""
        liabilities_d = _money(liabilities)
        physical_mv = _ZERO
        per_stock: dict[str, dict[str, Any]] = {}

        # Active physical positions + mark_positions reference for sold-out shares holding bonus receivables
        shares_receivable: dict[str, Decimal] = {}
        cash_receivable = _ZERO
        if self.distribution_state is not None:
            cash_receivable = _money(self.distribution_state.cash_receivable)
            shares_receivable = self.distribution_state.shares_receivable()
            # P1-3: Detect duplicate share recognition (same entitlement both credited to physical AND pending receivable)
            for claim in self.distribution_state.claims:
                if claim.recognized and not claim.shares_posted and claim.shares:
                    if claim.terms.terms_sha256 in self._credited_share_terms:
                        raise LedgerConservationError(
                            f"DUPLICATE_SHARE_ENTITLEMENT_OVERLAP: terms_sha256={claim.terms.terms_sha256} "
                            f"for {claim.terms.symbol} is both credited physically and pending receivable"
                        )
            marked_universe = self.distribution_state.mark_positions(self.positions)
        else:
            marked_universe = dict(self.positions)

        # P1-3: Verify actual physical quantities match independently tracked fill+corp-action quantities
        all_phys_symbols = set(self.positions.keys()) | set(self._expected_physical_qty.keys())
        for sym in sorted(all_phys_symbols):
            actual_qty = self.positions[sym].quantity if sym in self.positions else 0
            expected_qty = self._expected_physical_qty.get(sym, 0)
            if actual_qty != expected_qty:
                raise LedgerConservationError(
                    f"PHYSICAL_POSITION_RECONCILIATION_MISMATCH for {sym}: "
                    f"actual_qty={actual_qty} != expected_qty={expected_qty}"
                )

        inflight_shares_mv = _ZERO
        for symbol in sorted(marked_universe.keys()):
            phys_lot = self.positions.get(symbol)
            phys_qty = phys_lot.quantity if phys_lot is not None else 0
            rec_shares = shares_receivable.get(symbol, Decimal(0))
            if phys_qty > 0 or rec_shares > 0:
                raw_mark = raw_marks.get(symbol)
                if raw_mark is None:
                    raise LedgerConservationError(f"missing authoritative raw mark price for {symbol}")
                mark_dec = Decimal(str(raw_mark))
                if not mark_dec.is_finite() or mark_dec <= 0:
                    raise LedgerConservationError(f"invalid raw mark price for {symbol}: {raw_mark}")
                phys_val = _money(Decimal(phys_qty) * mark_dec)
                rec_val = _money(rec_shares * mark_dec)
                physical_mv = _money(physical_mv + phys_val)
                inflight_shares_mv = _money(inflight_shares_mv + rec_val)
                per_stock[symbol] = {
                    "physical_qty": phys_qty,
                    "expected_physical_qty": self._expected_physical_qty.get(symbol, 0),
                    "physical_mv": str(phys_val),
                    "in_flight_shares_receivable": str(rec_shares),
                    "in_flight_shares_receivable_mv": str(rec_val),
                    "zero_overlap_verified": True,
                }

        lhs_nav = _money(
            self.cash_avail
            + self.cash_frozen
            + physical_mv
            + cash_receivable
            + inflight_shares_mv
            - liabilities_d
        )
        # P1-3: Reconstruct expected NAV independently from opening cash + cash journal + marks - liabilities
        independent_cash_total = _money(
            self._opening_cash_total + sum((delta for _, delta in self._cash_journal), _ZERO)
        )
        independent_expected_nav = _money(
            independent_cash_total
            + physical_mv
            + cash_receivable
            + inflight_shares_mv
            - liabilities_d
        )
        nav_ref = _money(expected_nav) if expected_nav is not None else independent_expected_nav
        residual = abs(lhs_nav - nav_ref)
        independent_residual = abs(lhs_nav - independent_expected_nav)
        if residual > _CENT or independent_residual > _CENT:
            raise LedgerConservationError(
                f"daily conservation violated on {trade_date}: lhs={lhs_nav}, nav_ref={nav_ref}, "
                f"independent_expected_nav={independent_expected_nav}, residual={max(residual, independent_residual)}"
            )

        delisted_sensitivity = [
            rec.sensitivity_scenarios() for _, rec in sorted(self.delisted_positions.items())
        ]
        has_unknown_recovery = any(
            rec.recovery_status == "UNKNOWN_RECOVERY" for rec in self.delisted_positions.values()
        )
        return DailyConservationReport(
            trade_date=trade_date,
            cash_avail=self.cash_avail,
            cash_frozen=self.cash_frozen,
            physical_holdings_mv=physical_mv,
            cash_receivable=cash_receivable,
            verified_in_flight_shares_receivable_mv=inflight_shares_mv,
            liabilities=liabilities_d,
            nav_verified=lhs_nav,
            residual_cny=residual,
            per_stock_reconciliation=per_stock,
            delisted_sensitivity=delisted_sensitivity,
            has_unknown_recovery=has_unknown_recovery,
        )
