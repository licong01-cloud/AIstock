"""Unified forward minute matcher and TWAP pure-slice adapter (C03 / D-06).

Key invariants enforced strictly:
1. Next-complete-minute matching ONLY: ``bar.bar_start > order.order_effective_at``
   (strict inequality; equality excluded; enforced on initial, recovered, cancel-replace,
   and TWAP slice orders; zero fill + rollback when no eligible bar before cutoff).
2. Frozen ``ref_exec_price`` source & raw CNY/share unit; missing/invalid -> UNFILLABLE/UNKNOWN.
3. Normal limit orders fill inside [bar.low, bar.high] & [down_limit, up_limit] and no worse
   than limit price:
   - BUY:  ``min(limit_price, clamp(ref_exec_price, bar.low, bar.high))``
   - SELL: ``max(limit_price, clamp(ref_exec_price, bar.low, bar.high))``
4. Pre-placed board-price orders fill strictly at exact ``up_limit`` (SELL) / ``down_limit`` (BUY).
5. Preserve declared lot-size rules vs partial-fill remainders: NEVER re-round already-filled
   quantities or valid partial-fill remainders.
6. Account 01 consumes ONLY pure TWAPAlgo slices (NEVER double-matches native_research step output),
   and accounts 01 and 02-10 roll independently with zero cross-account volume contention.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
import hashlib
import hmac
import secrets
from typing import Mapping, Sequence

from backend.execution_algos.base_algo import OrderState
from backend.execution_algos.board_lot import board_lot_rule, round_to_board_lot
from backend.execution_algos.twap_algo import TWAPAlgo
from backend.services.trading_core.models import OrderSide

from .contracts import EvidenceLevel, MatcherRefPriceSource
from .data_pit_adapter import ObservedMinuteBar, QuoteCustodyCatalog
from .security_identity import TradeDateSecurityRegistry, validate_canonical_security_id


_CENT = Decimal("0.01")
_EXEMPTION_SECRET = secrets.token_bytes(32)


def _compute_exemption_proof(order: MatcherOrder, *, source: str) -> str:
    msg = (
        f"{source}|{order.order_id}|{order.parent_order_id}|{order.symbol}|{order.side.value}|"
        f"{order.original_qty}|{order.filled_qty}|{order.remaining_qty}|"
        f"{order.competing_reconciled_deduction_qty}"
    ).encode("utf-8")
    return f"{source}:{hmac.new(_EXEMPTION_SECRET, msg, hashlib.sha256).hexdigest()}"


def stamp_order_exemption_proof(order: MatcherOrder, *, source: str) -> None:
    """Bind a board-lot partial/recovery/reconciliation exemption to verified internal state."""
    if source not in {"partial_fill", "checkpoint_restore", "early_board_reconciled"}:
        raise ValueError(f"invalid exemption proof source: {source!r}")
    order._exemption_proof = _compute_exemption_proof(order, source=source)


def verify_order_exemption_proof(order: MatcherOrder) -> bool:
    """Return True iff the order carries an untampered internal exemption proof for its exact state."""
    proof = order._exemption_proof
    if not isinstance(proof, str) or ":" not in proof:
        return False
    source, _ = proof.split(":", 1)
    if source not in {"partial_fill", "checkpoint_restore", "early_board_reconciled"}:
        return False
    expected = _compute_exemption_proof(order, source=source)
    return hmac.compare_digest(proof, expected)


def validate_declared_order_qty(
    *,
    symbol: str,
    side: OrderSide,
    qty: int,
    held_qty: int = 0,
) -> int:
    """Validate declared NEW order quantity against A-share board-lot rules.

    Note: Applied ONLY at new order submission time. Already-filled quantities
    and valid partial-fill remainders are NEVER re-rounded!
    """
    if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0:
        raise ValueError(f"declared order qty must be positive int, got {qty!r}")
    min_qty, increment = board_lot_rule(symbol)
    if qty >= min_qty and qty % increment == 0:
        return qty
    if side == OrderSide.SELL and held_qty > 0 and qty == held_qty:
        return qty
    raise ValueError(
        f"declared {side.value} order qty={qty} for {symbol} violates board-lot rule "
        f"(min_qty={min_qty}, increment={increment}, held_qty={held_qty})"
    )


def round_declared_buy_qty(symbol: str, raw_qty: int) -> int:
    return round_to_board_lot(raw_qty, symbol, side="BUY", allow_sell_residual=False)


def clamp_decimal(value: Decimal, low: Decimal, high: Decimal) -> Decimal:
    if value < low:
        return low
    if value > high:
        return high
    return value


@dataclass
class MatcherOrder:
    """Pending order participating in forward minute matching."""

    order_id: str
    parent_order_id: str
    account_id: str
    symbol: str
    side: OrderSide
    original_qty: int
    remaining_qty: int
    limit_price: Decimal
    order_effective_at: datetime
    frozen_plan_order: int
    filled_qty: int = 0
    is_early_board_order: bool = False
    is_twap_slice: bool = False
    is_recovered_order: bool = False
    unreconciled_competing_blocks_order: bool = False
    competing_reconciled_deduction_qty: int = 0
    terminal_cutoff_time: time = time(14, 57, 0)
    replaces_order_id: str | None = None
    replacement_attempt: int = 0
    original_limit_price: Decimal | None = None
    _exemption_proof: str | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.original_qty <= 0:
            raise ValueError("original_qty must be positive")
        if self.filled_qty < 0 or self.remaining_qty < 0:
            raise ValueError("filled_qty and remaining_qty must be non-negative")
        if self.filled_qty + self.remaining_qty + self.competing_reconciled_deduction_qty > self.original_qty:
            raise ValueError("filled + remaining + competing_deduction exceeds original_qty")
        if self.replacement_attempt < 0:
            raise ValueError("replacement_attempt must be non-negative")
        if self.replaces_order_id is not None and self.replacement_attempt == 0:
            self.replacement_attempt = 1
        self.limit_price = self.limit_price.quantize(_CENT, rounding=ROUND_HALF_UP)
        if self.original_limit_price is not None:
            self.original_limit_price = self.original_limit_price.quantize(_CENT, rounding=ROUND_HALF_UP)

    @property
    def is_complete(self) -> bool:
        return self.remaining_qty == 0


@dataclass(frozen=True)
class MatchOutcome:
    order_id: str
    parent_order_id: str
    account_id: str
    symbol: str
    side: OrderSide
    bar_start: datetime | None
    bar_end: datetime | None
    filled_qty: int
    remaining_qty_after: int
    exec_price: Decimal | None
    notional_cny: Decimal
    evidence_level: EvidenceLevel
    reason_code: str
    unfilled_rolled_back: bool = False
    receipt_confirmed_at: datetime | None = None


@dataclass
class AccountMinuteCapacityPool:
    """Single-account, single-symbol, single-minute shared capacity pool.

    Scoped strictly to ONE account_id so accounts 01 and 02-10 never contend
    on volume or amount caps.
    """

    account_id: str
    symbol: str
    trade_date: date
    minute_end_sec: int
    vol_cap: int
    amount_cap: Decimal
    consumed_vol: int = 0
    consumed_amount: Decimal = field(default_factory=lambda: Decimal("0.00"))

    @classmethod
    def from_bar(
        cls,
        *,
        account_id: str,
        bar: ObservedMinuteBar,
        vol_cap_ratio: Decimal = Decimal("0.01"),
        amount_cap_ratio: Decimal = Decimal("0.01"),
    ) -> AccountMinuteCapacityPool:
        vol_cap = int((Decimal(bar.volume) * vol_cap_ratio).to_integral_value(rounding=ROUND_DOWN))
        amount_cap = (bar.effective_amount_lower * amount_cap_ratio).quantize(_CENT, rounding=ROUND_DOWN)
        return cls(
            account_id=account_id,
            symbol=bar.symbol,
            trade_date=bar.trade_date,
            minute_end_sec=bar.minute_end_sec,
            vol_cap=max(0, vol_cap),
            amount_cap=max(Decimal("0.00"), amount_cap),
        )

    @property
    def remaining_vol(self) -> int:
        return max(0, self.vol_cap - self.consumed_vol)

    @property
    def remaining_amount(self) -> Decimal:
        return max(Decimal("0.00"), self.amount_cap - self.consumed_amount)

    def consume(self, qty: int, notional: Decimal) -> None:
        if qty < 0 or notional < 0:
            raise ValueError("capacity consumption must be non-negative")
        if qty > self.remaining_vol or notional > self.remaining_amount:
            raise ValueError("capacity pool over-consumed")
        self.consumed_vol += qty
        self.consumed_amount = (self.consumed_amount + notional).quantize(_CENT, rounding=ROUND_HALF_UP)


class SharedMinuteCapacityMatcher:
    """Deterministic forward minute matcher shared by account 01 (TWAP slices) and 02-10 (manual)."""

    def __init__(
        self,
        *,
        registry: TradeDateSecurityRegistry,
        custody_catalog: QuoteCustodyCatalog | None = None,
        ref_price_source: MatcherRefPriceSource = "FROZEN_1MIN_RAW_VWAP",
        vol_cap_ratio: Decimal = Decimal("0.01"),
        amount_cap_ratio: Decimal = Decimal("0.01"),
        account_feedback_delay_sec: int = 65,
    ) -> None:
        self._registry = registry
        self._custody = custody_catalog
        self._ref_price_source: MatcherRefPriceSource = ref_price_source
        self._vol_cap_ratio = vol_cap_ratio
        self._amount_cap_ratio = amount_cap_ratio
        self._account_feedback_delay_sec = account_feedback_delay_sec

    @property
    def account_feedback_delay_sec(self) -> int:
        return self._account_feedback_delay_sec

    @staticmethod
    def _validate_order_lot_admission(order: MatcherOrder, *, held_qty: int = 0) -> None:
        """Enforce board-lot rules strictly; exemptions require verified internal proof."""
        if order.remaining_qty == 0:
            return
        has_verified_proof = verify_order_exemption_proof(order)

        if order.side == OrderSide.BUY:
            # A BUY declaration's original_qty MUST always satisfy board-lot rules;
            # caller-supplied flags (is_recovered_order, filled_qty, competing_deduction)
            # can NEVER exempt an invalid original BUY quantity.
            validate_declared_order_qty(
                symbol=order.symbol,
                side=order.side,
                qty=order.original_qty,
                held_qty=0,
            )
            if order.remaining_qty != order.original_qty:
                try:
                    validate_declared_order_qty(
                        symbol=order.symbol,
                        side=order.side,
                        qty=order.remaining_qty,
                        held_qty=0,
                    )
                except ValueError as exc:
                    if not has_verified_proof:
                        raise ValueError(
                            f"UNVERIFIED_LOT_EXEMPTION: order {order.order_id!r} remaining_qty="
                            f"{order.remaining_qty} lacks verified prior-fill/recovery/reconciliation proof"
                        ) from exc
            return

        # SELL orders: valid board lot, full residual of held_qty, or verified partial/recovery/reconciled proof.
        if has_verified_proof:
            return
        validate_declared_order_qty(
            symbol=order.symbol,
            side=order.side,
            qty=order.remaining_qty,
            held_qty=held_qty,
        )

    def admit_new_order(self, order: MatcherOrder, *, held_qty: int = 0) -> None:
        """Validate declared order against canonical exchange & board-lot rules at admission.

        Valid partial-fill remainders and restored orders carrying verified internal proofs
        are NEVER re-rounded; caller-forged exemption flags on fresh orders are rejected.
        """
        self._validate_order_lot_admission(order, held_qty=held_qty)

    def match_minute(
        self,
        *,
        minute_bar: ObservedMinuteBar,
        active_orders: Sequence[MatcherOrder],
        capacity_pool: AccountMinuteCapacityPool,
        entry_point: str = "full_pool",
        provided_day_bars: Sequence[ObservedMinuteBar] | None = None,
        min_feedback_delay_sec: int | None = None,
        held_qty_by_symbol: Mapping[str, int] | None = None,
    ) -> list[MatchOutcome]:
        """Match active orders for ONE account on ONE minute bar."""
        canonical = validate_canonical_security_id(
            minute_bar.symbol,
            trade_date=minute_bar.trade_date,
            registry=self._registry,
        )
        if capacity_pool.symbol != canonical or capacity_pool.minute_end_sec != minute_bar.minute_end_sec:
            raise ValueError("capacity_pool scope does not match minute_bar")

        if self._custody is not None:
            if provided_day_bars is not None:
                self._custody.verify_cross_section_custody(
                    account_id=capacity_pool.account_id,
                    trade_date=minute_bar.trade_date,
                    symbol=canonical,
                    provided_bars=provided_day_bars,
                    entry_point=entry_point,
                )
            self._custody.record_consumed_bar(
                account_id=capacity_pool.account_id,
                bar=minute_bar,
                entry_point=entry_point,
            )

        # Deterministic allocation priority: (order_effective_at ASC, frozen_plan_order ASC, order_id ASC)
        ordered = sorted(
            active_orders,
            key=lambda item: (item.order_effective_at, item.frozen_plan_order, item.order_id),
        )

        ref_price = minute_bar.ref_exec_price(self._ref_price_source)
        outcomes: list[MatchOutcome] = []

        for order in ordered:
            # Validate order security identity verbatim (never normalize case!)
            order_symbol = validate_canonical_security_id(
                order.symbol,
                trade_date=minute_bar.trade_date,
                registry=self._registry,
            )
            if order_symbol != canonical:
                raise ValueError(f"order symbol {order_symbol!r} mismatches bar symbol {canonical!r}")
            if order.account_id != capacity_pool.account_id:
                raise ValueError("cross-account capacity pool contention is forbidden")

            # Enforce board-lot admission on BOTH BUY and SELL orders in direct match_minute too;
            # exemptions are granted ONLY for verified prior-fill/recovery/reconciliation state.
            held_qty = int(held_qty_by_symbol.get(canonical, 0)) if held_qty_by_symbol is not None else 0
            self._validate_order_lot_admission(order, held_qty=held_qty)

            if order.remaining_qty == 0:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=0,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="NA",
                        reason_code="ALREADY_COMPLETE",
                    )
                )
                continue

            # C03-A: Unverified competing order -> fail-closed 0 fill
            if order.unreconciled_competing_blocks_order:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="UNKNOWN",
                        reason_code="UNVERIFIED_COMPETING_ORDER",
                    )
                )
                continue

            # Cutoff check: strictly before terminal_cutoff_time
            if minute_bar.bar_start.time() >= order.terminal_cutoff_time:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="PROVEN_UNORDERABLE",
                        reason_code="CUTOFF_1457",
                        unfilled_rolled_back=True,
                    )
                )
                continue

            # D-06 STRICT NEXT-COMPLETE-MINUTE RULE: bar.bar_start > order.order_effective_at
            # Equality is STRICTLY excluded; applies to initial, recovery, cancel-replace, and TWAP slices!
            if not (minute_bar.bar_start > order.order_effective_at):
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="PROVEN_UNORDERABLE",
                        reason_code="BAR_NOT_STRICTLY_AFTER_EFFECTIVE_AT",
                    )
                )
                continue

            if minute_bar.is_suspended:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="PROVEN_UNORDERABLE",
                        reason_code="SUSPENDED",
                    )
                )
                continue

            # Frozen ref_exec_price missing/invalid -> fail-closed UNFILLABLE / UNKNOWN
            if ref_price is None:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="UNKNOWN",
                        reason_code="UNFILLABLE_MISSING_OR_INVALID_REF_PRICE",
                    )
                )
                continue

            exec_price, price_reason = self._resolve_execution_price(
                order=order,
                bar=minute_bar,
                ref_price=ref_price,
            )
            if exec_price is None:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="PROVEN_UNORDERABLE",
                        reason_code=price_reason,
                    )
                )
                continue

            # Joint volume + amount + order-remaining feasibility (NEVER re-round filled or remainder!)
            max_by_vol = capacity_pool.remaining_vol
            max_by_amt = int((capacity_pool.remaining_amount // exec_price)) if exec_price > 0 else 0
            fill_qty = min(order.remaining_qty, max_by_vol, max_by_amt)

            if fill_qty <= 0:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="CONDITIONAL_CAPACITY_BOUND",
                        reason_code="CAPACITY_1PCT_BOUND",
                    )
                )
                continue

            notional = (Decimal(fill_qty) * exec_price).quantize(_CENT, rounding=ROUND_HALF_UP)
            # Guard rounding boundary where fill_qty * exec_price rounds 0.01 above remaining_amount
            while fill_qty > 0 and notional > capacity_pool.remaining_amount:
                fill_qty -= 1
                notional = (Decimal(fill_qty) * exec_price).quantize(_CENT, rounding=ROUND_HALF_UP)

            if fill_qty <= 0:
                outcomes.append(
                    MatchOutcome(
                        order_id=order.order_id,
                        parent_order_id=order.parent_order_id,
                        account_id=order.account_id,
                        symbol=canonical,
                        side=order.side,
                        bar_start=minute_bar.bar_start,
                        bar_end=minute_bar.bar_end,
                        filled_qty=0,
                        remaining_qty_after=order.remaining_qty,
                        exec_price=None,
                        notional_cny=Decimal("0.00"),
                        evidence_level="CONDITIONAL_CAPACITY_BOUND",
                        reason_code="CAPACITY_1PCT_BOUND",
                    )
                )
                continue

            capacity_pool.consume(fill_qty, notional)
            # Preserve exact integer filled_qty and exact remainder with ZERO re-rounding!
            order.filled_qty += fill_qty
            order.remaining_qty -= fill_qty
            if order.remaining_qty > 0:
                stamp_order_exemption_proof(order, source="partial_fill")

            effective_delay_sec = max(
                self._account_feedback_delay_sec,
                int(min_feedback_delay_sec) if min_feedback_delay_sec is not None else 0,
            )
            confirmed_at = max(
                minute_bar.visible_at,
                minute_bar.bar_start + timedelta(seconds=effective_delay_sec),
            )

            outcomes.append(
                MatchOutcome(
                    order_id=order.order_id,
                    parent_order_id=order.parent_order_id,
                    account_id=order.account_id,
                    symbol=canonical,
                    side=order.side,
                    bar_start=minute_bar.bar_start,
                    bar_end=minute_bar.bar_end,
                    filled_qty=fill_qty,
                    remaining_qty_after=order.remaining_qty,
                    exec_price=exec_price,
                    notional_cny=notional,
                    # Proxy simulation can NEVER claim RAW_TRADE_RECEIPT_FACT!
                    evidence_level="SIMULATED_FILL_UNDER_FROZEN_PROXY",
                    reason_code="MATCHED_UNDER_FROZEN_PROXY",
                    receipt_confirmed_at=confirmed_at,
                )
            )

        return outcomes

    def match_order_across_bars(
        self,
        *,
        order: MatcherOrder,
        day_bars: Sequence[ObservedMinuteBar],
        pools_by_minute: Mapping[int, AccountMinuteCapacityPool] | None = None,
        entry_point: str = "order_chain",
    ) -> list[MatchOutcome]:
        """Match an order across a sequence of minute bars, rolling back unfilled remainder if no bar is eligible."""
        eligible_outcomes: list[MatchOutcome] = []
        eligible_bar_found = False
        sorted_bars = sorted(day_bars, key=lambda b: b.bar_start)

        for bar in sorted_bars:
            if bar.bar_start.time() >= order.terminal_cutoff_time:
                continue
            if not (bar.bar_start > order.order_effective_at):
                continue
            eligible_bar_found = True
            pool = (
                pools_by_minute[bar.minute_end_sec]
                if pools_by_minute is not None and bar.minute_end_sec in pools_by_minute
                else AccountMinuteCapacityPool.from_bar(
                    account_id=order.account_id,
                    bar=bar,
                    vol_cap_ratio=self._vol_cap_ratio,
                    amount_cap_ratio=self._amount_cap_ratio,
                )
            )
            outcomes = self.match_minute(
                minute_bar=bar,
                active_orders=[order],
                capacity_pool=pool,
                entry_point=entry_point,
                provided_day_bars=sorted_bars,
            )
            eligible_outcomes.extend(outcomes)
            if order.remaining_qty == 0:
                break

        if not eligible_bar_found and order.remaining_qty > 0:
            eligible_outcomes.append(
                MatchOutcome(
                    order_id=order.order_id,
                    parent_order_id=order.parent_order_id,
                    account_id=order.account_id,
                    symbol=order.symbol,
                    side=order.side,
                    bar_start=None,
                    bar_end=None,
                    filled_qty=0,
                    remaining_qty_after=order.remaining_qty,
                    exec_price=None,
                    notional_cny=Decimal("0.00"),
                    evidence_level="PROVEN_UNORDERABLE",
                    reason_code="NO_ELIGIBLE_MINUTE_BEFORE_CUTOFF",
                    unfilled_rolled_back=True,
                )
            )
        return eligible_outcomes

    @staticmethod
    def _resolve_execution_price(
        *,
        order: MatcherOrder,
        bar: ObservedMinuteBar,
        ref_price: Decimal,
    ) -> tuple[Decimal | None, str]:
        # Pre-placed board-price order: strictly exact up_limit / down_limit
        if order.is_early_board_order:
            if order.side == OrderSide.SELL:
                if order.limit_price != bar.up_limit:
                    return None, "EARLY_SELL_PRICE_NOT_EXACT_UP_LIMIT"
                if bar.high < bar.up_limit:
                    return None, "EARLY_SELL_UP_LIMIT_NOT_TOUCHED"
                return bar.up_limit.quantize(_CENT, rounding=ROUND_HALF_UP), "OK"
            else:
                if order.limit_price != bar.down_limit:
                    return None, "EARLY_BUY_PRICE_NOT_EXACT_DOWN_LIMIT"
                if bar.low > bar.down_limit:
                    return None, "EARLY_BUY_DOWN_LIMIT_NOT_TOUCHED"
                return bar.down_limit.quantize(_CENT, rounding=ROUND_HALF_UP), "OK"

        # Normal limit order: must lie inside daily [down_limit, up_limit]
        if order.limit_price < bar.down_limit or order.limit_price > bar.up_limit:
            return None, "LIMIT_PRICE_OUT_OF_DAILY_BOUNDS"

        clamped_ref = clamp_decimal(ref_price, bar.low, bar.high).quantize(_CENT, rounding=ROUND_HALF_UP)

        if order.side == OrderSide.BUY:
            if bar.low >= bar.up_limit:
                return None, "LIMIT_UP_BUY_BLOCKED"
            if bar.low > order.limit_price:
                return None, "LIMIT_PRICE_NOT_REACHED"
            exec_price = min(order.limit_price, clamped_ref).quantize(_CENT, rounding=ROUND_HALF_UP)
            return exec_price, "OK"
        else:
            if bar.high <= bar.down_limit:
                return None, "LIMIT_DOWN_SELL_BLOCKED"
            if bar.high < order.limit_price:
                return None, "LIMIT_PRICE_NOT_REACHED"
            exec_price = max(order.limit_price, clamped_ref).quantize(_CENT, rounding=ROUND_HALF_UP)
            return exec_price, "OK"


def generate_twap_pure_slices(
    *,
    account_id: str,
    parent_order_id: str,
    symbol: str,
    side: OrderSide,
    total_qty: int,
    limit_price: Decimal,
    slice_schedule_bars: Sequence[ObservedMinuteBar],
    split_count: int = 6,
    frozen_plan_order: int = 0,
    terminal_cutoff_time: time = time(14, 57, 0),
) -> list[MatcherOrder]:
    """Consume ONLY pure TWAPAlgo slice quantities without mutating any ledger or calling native_research.

    Each slice is assigned ``order_effective_at = schedule_bar.bar_start - 1s`` or the
    caller-defined slice submission timestamp BEFORE the target minute so it passes
    through the exact same ``SharedMinuteCapacityMatcher`` as manual accounts 02-10.
    """
    if total_qty <= 0 or not slice_schedule_bars:
        return []
    algo = TWAPAlgo(config={"split_count": split_count})
    state = OrderState(
        symbol=symbol,
        side=side.value,
        total_quantity=total_qty,
    )
    slices: list[MatcherOrder] = []
    for idx, bar in enumerate(sorted(slice_schedule_bars, key=lambda b: b.bar_start)):
        if algo.is_complete(state):
            break
        if bar.is_suspended or bar.volume <= 0 or bar.close <= 0:
            algo.handle_limit_state_no_fill(
                state,
                reason="SUSPENDED_OR_ZERO_VOLUME",
                context={"symbol": symbol, "bar_start": bar.bar_start.isoformat()},
            )
            continue
        step = algo.compute_step(
            state,
            {"close": float(bar.close), "volume": int(bar.volume)},
            {},
        )
        if step is None or step.quantity <= 0:
            continue
        # Slice submitted strictly before bar.bar_start (e.g., previous minute close)
        # so the strict `bar.bar_start > order_effective_at` rule holds uniformly.
        slice_effective_at = bar.bar_start.replace(microsecond=0)
        # Submit 1 microsecond prior to target slice minute start so the intended slice minute is the next complete bar
        from datetime import timedelta

        slice_effective_at = slice_effective_at - timedelta(microseconds=1)
        slices.append(
            MatcherOrder(
                order_id=f"{parent_order_id}_twap_s{idx + 1}",
                parent_order_id=parent_order_id,
                account_id=account_id,
                symbol=symbol,
                side=side,
                original_qty=int(step.quantity),
                remaining_qty=int(step.quantity),
                limit_price=limit_price,
                order_effective_at=slice_effective_at,
                frozen_plan_order=frozen_plan_order,
                is_early_board_order=False,
                is_twap_slice=True,
                terminal_cutoff_time=terminal_cutoff_time,
            )
        )
    return slices
