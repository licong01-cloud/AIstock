"""Corporate distributions for simulated accounts that hold physical shares."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_DOWN, Decimal
from typing import Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.services.trading_core.models import PositionLot


DividendClock = Literal["PAY_DATE_BEFORE_ORDERS", "PAY_DATE_AFTER_CLOSE"]
DISTRIBUTION_STATE_KEY = "raw_share_distributions_v1"


class DistributionTerms(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str = Field(pattern=r"^\d{6}\.(SH|SZ|BJ)$")
    known_at: date
    record_date: date
    ex_date: date
    cash_pay_date: date | None
    stock_list_date: date | None
    cash_yuan_per_record_share: Decimal = Field(ge=0)
    stock_per_record_share: Decimal = Field(ge=0)
    source_rows_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    terms_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")

    @model_validator(mode="after")
    def validate_dates(self) -> DistributionTerms:
        if not self.known_at <= self.record_date < self.ex_date:
            raise ValueError("distribution notice, record and ex dates are out of order")
        if not (self.cash_yuan_per_record_share or self.stock_per_record_share):
            raise ValueError("distribution has no cash or stock")
        if self.cash_yuan_per_record_share and (
            self.cash_pay_date is None or self.cash_pay_date < self.ex_date
        ):
            raise ValueError("distribution cash payment date is missing or before ex date")
        if self.stock_per_record_share and (
            self.stock_list_date is None or self.stock_list_date < self.ex_date
        ):
            raise ValueError("distribution stock listing date is missing or before ex date")
        return self


class DistributionClaim(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    terms: DistributionTerms
    recorded_quantity: int = Field(gt=0)
    cash: Decimal = Field(ge=0)
    shares: Decimal = Field(ge=0)
    recognized: bool = False
    cash_posted: bool = False
    shares_posted: bool = False

    @property
    def pending(self) -> bool:
        return not self.recognized or bool(
            (self.cash and not self.cash_posted) or (self.shares and not self.shares_posted)
        )


class DistributionFact(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    operation: Literal["RECORD", "RECOGNIZE", "CASH", "SHARES"]
    terms_sha256: str
    source_rows_sha256: str
    symbol: str
    record_quantity: int
    cash: Decimal
    shares: Decimal


class DistributionState(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    portfolio_id: str
    trade_date: date
    phase: Literal["OPEN", "CLOSE"]
    clock: DividendClock
    claims: tuple[DistributionClaim, ...]
    facts: tuple[DistributionFact, ...] = ()
    record_source_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")

    @property
    def cash_receivable(self) -> Decimal:
        return sum(
            (claim.cash for claim in self.claims if claim.recognized and not claim.cash_posted),
            Decimal(0),
        )

    def shares_receivable(self) -> dict[str, Decimal]:
        result: dict[str, Decimal] = defaultdict(Decimal)
        for claim in self.claims:
            if claim.recognized and not claim.shares_posted and claim.shares:
                if claim.shares != claim.shares.to_integral_value():
                    raise ValueError("fractional share entitlement valuation requires allocation evidence")
                result[claim.terms.symbol] += claim.shares
        return dict(result)

    def receivable_value(self, marks: Mapping[str, float]) -> Decimal:
        value = self.cash_receivable
        for symbol, shares in self.shares_receivable().items():
            mark = Decimal(str(marks[symbol]))
            if not mark.is_finite() or mark <= 0:
                raise ValueError("distribution receivable requires an authoritative raw share mark")
            value += shares * mark
        return value

    def mark_positions(self, positions: Mapping[str, PositionLot]) -> dict[str, PositionLot]:
        """Add symbol references for shares still receivable and absent from physical lots."""
        values = dict(positions)
        for symbol in self.shares_receivable().keys() - positions.keys():
            values[symbol] = PositionLot(
                portfolio_id=self.portfolio_id, symbol=symbol, quantity=0, available_quantity=0,
                avg_cost=0, trade_date=self.trade_date,
            )
        return values


@dataclass(frozen=True)
class DistributionTransition:
    state: DistributionState
    positions: dict[str, PositionLot]
    cash_delta: Decimal


def _fact(operation: str, claim: DistributionClaim) -> DistributionFact:
    return DistributionFact(
        operation=operation,
        terms_sha256=claim.terms.terms_sha256,
        source_rows_sha256=claim.terms.source_rows_sha256,
        symbol=claim.terms.symbol,
        record_quantity=claim.recorded_quantity,
        cash=claim.cash,
        shares=claim.shares,
    )


def _credit_shares(
    positions: dict[str, PositionLot],
    *,
    portfolio_id: str,
    claim: DistributionClaim,
    trade_date: date,
) -> None:
    if claim.shares != claim.shares.to_integral_value():
        raise ValueError("fractional share credit requires allocation evidence")
    symbol = claim.terms.symbol
    shares = int(claim.shares)
    old = positions.get(symbol)
    positions[symbol] = PositionLot(
        portfolio_id=portfolio_id,
        symbol=symbol,
        quantity=shares + (old.quantity if old else 0),
        available_quantity=shares + (old.available_quantity if old else 0),
        avg_cost=old.avg_cost * old.quantity / (old.quantity + shares) if old else 0,
        trade_date=trade_date,
    )


def advance_distributions(
    *,
    portfolio_id: str,
    trade_date: date,
    phase: Literal["OPEN", "CLOSE"],
    clock: DividendClock,
    state: DistributionState | None,
    positions: Mapping[str, PositionLot],
    record_terms: tuple[DistributionTerms, ...],
    record_source_sha256: str,
) -> DistributionTransition:
    """Compute the next phase. The account commits the transition with its own positions and cash."""
    lots = dict(positions)
    if any(lot.portfolio_id != portfolio_id or symbol != lot.symbol for symbol, lot in lots.items()):
        raise ValueError("corporate distribution position scope disagrees with account")
    if state is not None and (state.portfolio_id != portfolio_id or state.clock != clock):
        raise ValueError("corporate distribution state scope disagrees with account")
    if state is not None and (state.trade_date, state.phase) == (trade_date, phase):
        if state.record_source_sha256 != record_source_sha256 and phase == "CLOSE":
            raise ValueError("committed record-date source changed")
        return DistributionTransition(state, lots, Decimal(0))
    if phase == "OPEN" and state is not None and not (state.phase == "CLOSE" and state.trade_date < trade_date):
        raise ValueError("corporate distribution requires the preceding session close")
    if phase == "CLOSE" and (state is None or state.phase != "OPEN" or state.trade_date != trade_date):
        raise ValueError("corporate distribution close requires the recorded session opening")

    facts: list[DistributionFact] = [] if phase == "OPEN" else list(state.facts)
    claims: list[DistributionClaim] = []
    cash_delta = Decimal(0)
    for claim in state.claims if state else ():
        terms = claim.terms
        if not claim.recognized and terms.ex_date <= trade_date:
            if terms.ex_date != trade_date or phase != "OPEN":
                raise ValueError("corporate distribution ex-date recognition was skipped")
            claim = claim.model_copy(update={"recognized": True})
            facts.append(_fact("RECOGNIZE", claim))
        cash_phase = phase == ("OPEN" if clock == "PAY_DATE_BEFORE_ORDERS" else "CLOSE")
        if claim.recognized and claim.cash and not claim.cash_posted and terms.cash_pay_date <= trade_date:
            if terms.cash_pay_date != trade_date:
                raise ValueError("corporate distribution cash payment date was skipped")
            if cash_phase:
                cash_delta += claim.cash
                claim = claim.model_copy(update={"cash_posted": True})
                facts.append(_fact("CASH", claim))
        if claim.recognized and claim.shares and not claim.shares_posted and terms.stock_list_date <= trade_date:
            if terms.stock_list_date != trade_date or phase != "OPEN":
                raise ValueError("corporate distribution stock listing date was skipped")
            _credit_shares(lots, portfolio_id=portfolio_id, claim=claim, trade_date=trade_date)
            claim = claim.model_copy(update={"shares_posted": True})
            facts.append(_fact("SHARES", claim))
        if claim.pending:
            claims.append(claim)

    if phase == "CLOSE":
        seen: set[str] = set()
        for terms in sorted(record_terms, key=lambda item: (item.symbol, item.ex_date, item.terms_sha256)):
            if terms.record_date != trade_date:
                raise ValueError("corporate distribution has an incorrect record date")
            if terms.terms_sha256 in seen:
                raise ValueError("duplicate economic distribution event")
            seen.add(terms.terms_sha256)
            lot = lots.get(terms.symbol)
            if lot is None or not lot.quantity:
                continue
            if not terms.known_at < trade_date:
                raise ValueError("distribution terms were not known before the account record date")
            cash = terms.cash_yuan_per_record_share * lot.quantity
            if terms.symbol.endswith(".SZ"):
                cash = cash.quantize(Decimal("0.01"), rounding=ROUND_DOWN)
            claim = DistributionClaim(
                terms=terms,
                recorded_quantity=lot.quantity,
                cash=cash,
                shares=terms.stock_per_record_share * lot.quantity,
            )
            claims.append(claim)
            facts.append(_fact("RECORD", claim))

    return DistributionTransition(
        DistributionState(
            portfolio_id=portfolio_id,
            trade_date=trade_date,
            phase=phase,
            clock=clock,
            claims=tuple(claims),
            facts=tuple(facts),
            record_source_sha256=record_source_sha256,
        ),
        lots,
        cash_delta,
    )
