"""Minute-level PIT quote visibility, custody catalog, and 218-day coverage verification (C02/C03)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Iterable, Literal, Mapping, Sequence

from .contracts import MatcherRefPriceSource, sha256_canonical
from .security_identity import TradeDateSecurityRegistry, validate_canonical_security_id


_PRICE_QUANT = Decimal("0.01")
_REF_TOLERANCE = Decimal("0.01")


class MinuteCustodyConflictError(ValueError):
    """Raised when consumed minute bars are tampered with, swapped across sources, or truncated."""

    def __init__(self, message: str, *, reason_code: str) -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


@dataclass(frozen=True)
class ObservedMinuteBar:
    """Authoritative raw 1-minute bar with explicit PIT visibility metadata and units."""

    symbol: str
    trade_date: date
    bar_start: datetime
    bar_end: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    amount: Decimal
    up_limit: Decimal
    down_limit: Decimal
    actual_receipt_at: datetime
    source_available_at: datetime
    source_id: str
    raw_bin_ref: str
    agreed_delay_sec: int = 5
    amount_lower: Decimal | None = None
    is_suspended: bool = False
    adj_factor: Decimal | None = None
    price_unit: Literal["CNY_PER_SHARE"] = "CNY_PER_SHARE"
    volume_unit: Literal["SHARES"] = "SHARES"
    amount_unit: Literal["CNY"] = "CNY"

    def __post_init__(self) -> None:
        if self.bar_end <= self.bar_start:
            raise ValueError("bar_end must be strictly after bar_start")
        if self.agreed_delay_sec < 0:
            raise ValueError("agreed_delay_sec must be non-negative")

    @property
    def minute_end_sec(self) -> int:
        return int(self.bar_end.timestamp())

    @property
    def effective_amount_lower(self) -> Decimal:
        return self.amount if self.amount_lower is None else self.amount_lower

    @property
    def visible_at(self) -> datetime:
        """Lower bound on when this complete minute bar becomes observable."""
        delayed_end = self.bar_end + timedelta(seconds=self.agreed_delay_sec)
        return max(self.actual_receipt_at, self.source_available_at, delayed_end)

    def has_valid_units_and_bounds(self) -> bool:
        if self.price_unit != "CNY_PER_SHARE" or self.volume_unit != "SHARES" or self.amount_unit != "CNY":
            return False
        if self.is_suspended or not isinstance(self.volume, int) or isinstance(self.volume, bool) or self.volume <= 0:
            return False
        decimals = (
            self.open,
            self.high,
            self.low,
            self.close,
            self.amount,
            self.effective_amount_lower,
            self.up_limit,
            self.down_limit,
        )
        if any((not isinstance(val, Decimal)) or (not val.is_finite()) or val <= 0 for val in decimals):
            return False
        if self.down_limit >= self.up_limit:
            return False
        if self.low > self.high:
            return False
        if self.low < self.down_limit or self.high > self.up_limit:
            return False
        if not (self.low <= self.open <= self.high and self.low <= self.close <= self.high):
            return False
        if self.effective_amount_lower > self.amount:
            return False
        return True

    def ref_exec_price(self, source: MatcherRefPriceSource) -> Decimal | None:
        """Compute frozen reference execution price in raw CNY/share, or fail-closed None."""
        if not self.has_valid_units_and_bounds():
            return None
        try:
            if source == "FROZEN_1MIN_RAW_VWAP":
                raw_ref = (self.amount / Decimal(self.volume)).quantize(_PRICE_QUANT, rounding=ROUND_HALF_UP)
            elif source == "FROZEN_1MIN_RAW_CLOSE":
                raw_ref = self.close.quantize(_PRICE_QUANT, rounding=ROUND_HALF_UP)
            else:
                return None
        except (InvalidOperation, ZeroDivisionError):
            return None
        if not raw_ref.is_finite() or raw_ref <= 0:
            return None
        if raw_ref < self.low - _REF_TOLERANCE or raw_ref > self.high + _REF_TOLERANCE:
            return None
        if raw_ref < self.down_limit or raw_ref > self.up_limit:
            return None
        return raw_ref

    def record_sha256(self) -> str:
        return sha256_canonical(
            {
                "symbol": self.symbol,
                "trade_date": self.trade_date.isoformat(),
                "bar_start": self.bar_start.isoformat(),
                "bar_end": self.bar_end.isoformat(),
                "open": str(self.open),
                "high": str(self.high),
                "low": str(self.low),
                "close": str(self.close),
                "volume": self.volume,
                "amount": str(self.amount),
                "amount_lower": str(self.effective_amount_lower),
                "up_limit": str(self.up_limit),
                "down_limit": str(self.down_limit),
                "actual_receipt_at": self.actual_receipt_at.isoformat(),
                "source_available_at": self.source_available_at.isoformat(),
                "agreed_delay_sec": self.agreed_delay_sec,
                "source_id": self.source_id,
                "raw_bin_ref": self.raw_bin_ref,
                "is_suspended": self.is_suspended,
                "price_unit": self.price_unit,
                "volume_unit": self.volume_unit,
                "amount_unit": self.amount_unit,
            }
        )


@dataclass(frozen=True)
class MissingBarEvidence:
    symbol: str
    trade_date: date
    minute_end_sec: int | None
    evidence_level: Literal["UNKNOWN", "NA"]
    reason_code: str


@dataclass(frozen=True)
class DayCoverageReport:
    trade_date: date
    expected_symbols: tuple[str, ...]
    selection_complete: bool
    minute_market_complete: bool
    status_complete: bool
    missing_minute_symbols: tuple[str, ...]
    suspended_symbols: tuple[str, ...]
    unknown_status_symbols: tuple[str, ...]
    evidence_level: Literal["SIMULATED_FILL_UNDER_FROZEN_PROXY", "UNKNOWN", "NA"]
    catalog_sha256: str


@dataclass(frozen=True)
class _ConsumedMinuteRecord:
    source_id: str
    record_sha256: str
    entry_points: tuple[str, ...] = field(default_factory=tuple)


class QuoteCustodyCatalog:
    """Per-account minute custody catalog enforcing PIT visibility and anti-tamper/anti-truncation.

    Every entry point (order_submission, order_chain, minute_support, full_pool, checkpoint_recovery)
    must validate against this catalog so consumed minutes can never be swapped, altered, or deleted.
    """

    def __init__(self, registry: TradeDateSecurityRegistry) -> None:
        self._registry = registry
        self._bars: dict[tuple[str, date, str, int], ObservedMinuteBar] = {}
        self._symbol_minutes: dict[tuple[str, date, str], dict[int, ObservedMinuteBar]] = {}
        self._consumed: dict[tuple[str, date, str, int], _ConsumedMinuteRecord] = {}
        self._day_catalog_sha: dict[tuple[str, date], str] = {}

    def seal_day(
        self,
        *,
        account_id: str,
        trade_date: date,
        expected_symbols: Sequence[str],
        bars_by_symbol: Mapping[str, Sequence[ObservedMinuteBar]],
        suspended_symbols: Iterable[str] = (),
        unknown_status_symbols: Iterable[str] = (),
    ) -> DayCoverageReport:
        validated_expected = tuple(
            validate_canonical_security_id(sym, trade_date=trade_date, registry=self._registry)
            for sym in expected_symbols
        )
        susp_set = {
            validate_canonical_security_id(sym, trade_date=trade_date, registry=self._registry)
            for sym in suspended_symbols
        }
        unk_set = {
            validate_canonical_security_id(sym, trade_date=trade_date, registry=self._registry)
            for sym in unknown_status_symbols
        }

        record_digests: list[dict[str, Any]] = []
        missing_minute_symbols: list[str] = []

        for raw_sym, bars in bars_by_symbol.items():
            sym = validate_canonical_security_id(raw_sym, trade_date=trade_date, registry=self._registry)
            self._check_against_consumed(
                account_id=account_id,
                trade_date=trade_date,
                symbol=sym,
                provided_bars=bars,
                entry_point="seal_day",
            )
            minute_map: dict[int, ObservedMinuteBar] = {}
            for bar in bars:
                if bar.symbol != sym or bar.trade_date != trade_date:
                    raise MinuteCustodyConflictError(
                        f"bar scope mismatch ({bar.symbol}, {bar.trade_date}) vs ({sym}, {trade_date})",
                        reason_code="MINUTE_CONTENT_CONFLICT",
                    )
                key = (account_id, trade_date, sym, bar.minute_end_sec)
                self._bars[key] = bar
                minute_map[bar.minute_end_sec] = bar
                record_digests.append(
                    {
                        "symbol": sym,
                        "minute_end_sec": bar.minute_end_sec,
                        "record_sha256": bar.record_sha256(),
                    }
                )
            self._symbol_minutes[(account_id, trade_date, sym)] = minute_map

        for sym in validated_expected:
            if not self._symbol_minutes.get((account_id, trade_date, sym)):
                missing_minute_symbols.append(sym)

        catalog_sha = sha256_canonical(
            {
                "account_id": account_id,
                "trade_date": trade_date.isoformat(),
                "expected_symbols": list(validated_expected),
                "records": sorted(record_digests, key=lambda item: (item["symbol"], item["minute_end_sec"])),
            }
        )
        self._day_catalog_sha[(account_id, trade_date)] = catalog_sha
        selection_complete = len(validated_expected) > 0
        minute_market_complete = len(missing_minute_symbols) == 0
        status_complete = len(unk_set) == 0
        evidence_level: Literal["SIMULATED_FILL_UNDER_FROZEN_PROXY", "UNKNOWN", "NA"] = (
            "SIMULATED_FILL_UNDER_FROZEN_PROXY"
            if (selection_complete and minute_market_complete and status_complete)
            else "UNKNOWN"
        )
        return DayCoverageReport(
            trade_date=trade_date,
            expected_symbols=validated_expected,
            selection_complete=selection_complete,
            minute_market_complete=minute_market_complete,
            status_complete=status_complete,
            missing_minute_symbols=tuple(sorted(missing_minute_symbols)),
            suspended_symbols=tuple(sorted(susp_set)),
            unknown_status_symbols=tuple(sorted(unk_set)),
            evidence_level=evidence_level,
            catalog_sha256=catalog_sha,
        )

    def verify_cross_section_custody(
        self,
        *,
        account_id: str,
        trade_date: date,
        symbol: str,
        provided_bars: Sequence[ObservedMinuteBar],
        entry_point: str,
    ) -> str:
        """Verify that no consumed minute was deleted, truncated, swapped across sources, or altered."""
        canonical = validate_canonical_security_id(symbol, trade_date=trade_date, registry=self._registry)
        self._check_against_consumed(
            account_id=account_id,
            trade_date=trade_date,
            symbol=canonical,
            provided_bars=provided_bars,
            entry_point=entry_point,
        )
        return canonical

    def _check_against_consumed(
        self,
        *,
        account_id: str,
        trade_date: date,
        symbol: str,
        provided_bars: Sequence[ObservedMinuteBar],
        entry_point: str,
    ) -> None:
        provided_by_end = {bar.minute_end_sec: bar for bar in provided_bars}
        for (acc, tdate, sym, minute_end), consumed in self._consumed.items():
            if acc != account_id or tdate != trade_date or sym != symbol:
                continue
            bar = provided_by_end.get(minute_end)
            if bar is None:
                raise MinuteCustodyConflictError(
                    f"previously consumed minute_end_sec={minute_end} for {symbol} on {trade_date} "
                    f"was deleted/truncated at entry_point={entry_point}",
                    reason_code="MINUTE_CONTENT_CONFLICT",
                )
            if bar.source_id != consumed.source_id:
                raise MinuteCustodyConflictError(
                    f"minute_end_sec={minute_end} for {symbol} changed source from "
                    f"{consumed.source_id!r} to {bar.source_id!r} at entry_point={entry_point}",
                    reason_code="MINUTE_SOURCE_CONFLICT",
                )
            if bar.record_sha256() != consumed.record_sha256:
                raise MinuteCustodyConflictError(
                    f"minute_end_sec={minute_end} for {symbol} content digest changed at entry_point={entry_point}",
                    reason_code="MINUTE_CONTENT_CONFLICT",
                )

    def record_consumed_bar(
        self,
        *,
        account_id: str,
        bar: ObservedMinuteBar,
        entry_point: str,
    ) -> None:
        canonical = validate_canonical_security_id(bar.symbol, trade_date=bar.trade_date, registry=self._registry)
        key = (account_id, bar.trade_date, canonical, bar.minute_end_sec)
        digest = bar.record_sha256()
        existing = self._consumed.get(key)
        if existing is not None:
            if existing.source_id != bar.source_id:
                raise MinuteCustodyConflictError(
                    f"source mismatch on consumed minute {bar.minute_end_sec} for {canonical} at {entry_point}",
                    reason_code="MINUTE_SOURCE_CONFLICT",
                )
            if existing.record_sha256 != digest:
                raise MinuteCustodyConflictError(
                    f"content mismatch on consumed minute {bar.minute_end_sec} for {canonical} at {entry_point}",
                    reason_code="MINUTE_CONTENT_CONFLICT",
                )
            if entry_point not in existing.entry_points:
                self._consumed[key] = _ConsumedMinuteRecord(
                    source_id=existing.source_id,
                    record_sha256=existing.record_sha256,
                    entry_points=(*existing.entry_points, entry_point),
                )
            return
        self._consumed[key] = _ConsumedMinuteRecord(
            source_id=bar.source_id,
            record_sha256=digest,
            entry_points=(entry_point,),
        )

    def get_visible_bar(
        self,
        *,
        account_id: str,
        trade_date: date,
        symbol: str,
        minute_end_sec: int,
        as_of: datetime,
        entry_point: str = "quote_lookup",
    ) -> ObservedMinuteBar | MissingBarEvidence:
        """Return bar ONLY if visible_at <= as_of; never leak future bars or zero-fill missing ones."""
        canonical = validate_canonical_security_id(symbol, trade_date=trade_date, registry=self._registry)
        bar = self._bars.get((account_id, trade_date, canonical, minute_end_sec))
        if bar is None:
            return MissingBarEvidence(
                symbol=canonical,
                trade_date=trade_date,
                minute_end_sec=minute_end_sec,
                evidence_level="UNKNOWN",
                reason_code="MINUTE_BAR_MISSING",
            )
        if bar.visible_at > as_of:
            return MissingBarEvidence(
                symbol=canonical,
                trade_date=trade_date,
                minute_end_sec=minute_end_sec,
                evidence_level="NA",
                reason_code="MINUTE_BAR_NOT_YET_VISIBLE_PIT",
            )
        self.record_consumed_bar(account_id=account_id, bar=bar, entry_point=entry_point)
        return bar

    def get_latest_visible_bar(
        self,
        *,
        account_id: str,
        trade_date: date,
        symbol: str,
        as_of: datetime,
        entry_point: str = "quote_lookup",
    ) -> ObservedMinuteBar | MissingBarEvidence:
        canonical = validate_canonical_security_id(symbol, trade_date=trade_date, registry=self._registry)
        minute_map = self._symbol_minutes.get((account_id, trade_date, canonical), {})
        visible = [bar for bar in minute_map.values() if bar.visible_at <= as_of]
        if not visible:
            return MissingBarEvidence(
                symbol=canonical,
                trade_date=trade_date,
                minute_end_sec=None,
                evidence_level="UNKNOWN",
                reason_code="NO_VISIBLE_MINUTE_BAR_AS_OF",
            )
        latest = max(visible, key=lambda b: b.minute_end_sec)
        self.record_consumed_bar(account_id=account_id, bar=latest, entry_point=entry_point)
        return latest

    def export_consumed_digests(self, account_id: str) -> dict[str, dict[str, str]]:
        out: dict[str, dict[str, str]] = {}
        for (acc, tdate, sym, minute_end), rec in sorted(self._consumed.items()):
            if acc != account_id:
                continue
            key = f"{tdate.isoformat()}|{sym}|{minute_end}"
            out[key] = {"source_id": rec.source_id, "record_sha256": rec.record_sha256}
        return out

    def restore_consumed_digests(self, account_id: str, digests: Mapping[str, Mapping[str, str]]) -> None:
        for composite_key, info in digests.items():
            tdate_s, sym, minute_end_s = composite_key.split("|")
            key = (account_id, date.fromisoformat(tdate_s), sym, int(minute_end_s))
            self._consumed[key] = _ConsumedMinuteRecord(
                source_id=str(info["source_id"]),
                record_sha256=str(info["record_sha256"]),
                entry_points=("checkpoint_recovery",),
            )
