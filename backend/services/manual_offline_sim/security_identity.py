"""Canonical security identity verification: strict regex + trade-date exchange mapping (C03)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import re
from typing import Iterable, Literal

from .contracts import sha256_canonical


CANONICAL_SECURITY_ID_RE = re.compile(r"^[0-9]{6}\.(SH|SZ)$")
ExchangeCode = Literal["SH", "SZ"]


class SecurityIdentityError(ValueError):
    """Raised on malformed, non-canonical, alias, or exchange-mismatched security IDs."""

    def __init__(self, message: str, *, reason_code: str) -> None:
        super().__init__(f"{reason_code}: {message}")
        self.reason_code = reason_code


@dataclass(frozen=True)
class SecurityRegistryEntry:
    """Authoritative trade-date security-to-exchange listing span."""

    symbol: str
    exchange: ExchangeCode
    list_date: date
    delist_date: date | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not CANONICAL_SECURITY_ID_RE.fullmatch(self.symbol):
            raise SecurityIdentityError(
                f"registry symbol must match ^[0-9]{{6}}\\.(SH|SZ)$, got {self.symbol!r}",
                reason_code="INVALID_REGISTRY_SYMBOL",
            )
        suffix = self.symbol.split(".")[1]
        if suffix != self.exchange:
            raise SecurityIdentityError(
                f"registry symbol suffix {suffix!r} disagrees with exchange {self.exchange!r}",
                reason_code="REGISTRY_EXCHANGE_DISAGREEMENT",
            )
        if self.delist_date is not None and self.delist_date < self.list_date:
            raise SecurityIdentityError(
                f"delist_date {self.delist_date} precedes list_date {self.list_date}",
                reason_code="REGISTRY_DATE_SPAN_INVALID",
            )


class TradeDateSecurityRegistry:
    """Immutable trade-date security-to-exchange registry (as_of = trade_date)."""

    def __init__(self, entries: Iterable[SecurityRegistryEntry]) -> None:
        by_code: dict[str, list[SecurityRegistryEntry]] = {}
        canonical_rows: list[dict[str, str | None]] = []
        for entry in entries:
            code = entry.symbol[:6]
            by_code.setdefault(code, []).append(entry)
            canonical_rows.append(
                {
                    "symbol": entry.symbol,
                    "exchange": entry.exchange,
                    "list_date": entry.list_date.isoformat(),
                    "delist_date": entry.delist_date.isoformat() if entry.delist_date else None,
                }
            )
        self._by_code = by_code
        self.registry_sha256 = sha256_canonical(
            sorted(canonical_rows, key=lambda row: (row["symbol"] or "", row["list_date"] or ""))
        )

    def lookup(self, code6: str, trade_date: date) -> SecurityRegistryEntry | None:
        candidates = self._by_code.get(code6, ())
        for entry in candidates:
            if entry.list_date <= trade_date and (entry.delist_date is None or trade_date <= entry.delist_date):
                return entry
        return None

    def lookup_including_delisted(self, code6: str, trade_date: date) -> SecurityRegistryEntry | None:
        """Return entry even after delist_date (for DELISTED_FROZEN lifecycle tracking)."""
        candidates = self._by_code.get(code6, ())
        for entry in candidates:
            if entry.list_date <= trade_date:
                return entry
        return None


def validate_canonical_security_id(
    raw_symbol: object,
    *,
    trade_date: date,
    registry: TradeDateSecurityRegistry,
    allow_delisted_position: bool = False,
) -> str:
    """Validate security identity BEFORE pool/intent/quote/receipt admission.

    CRITICAL: Never normalizes case (e.g. '002840.sz' is rejected verbatim) and
    always checks trade-date security-to-exchange mapping (e.g. '002840.SH' is rejected).
    """
    if not isinstance(raw_symbol, str):
        raise SecurityIdentityError(
            f"security_id must be str, got {type(raw_symbol).__name__}",
            reason_code="NON_CANONICAL_SECURITY_ID",
        )
    if not CANONICAL_SECURITY_ID_RE.fullmatch(raw_symbol):
        raise SecurityIdentityError(
            f"security_id {raw_symbol!r} failed canonical regex ^[0-9]{{6}}\\.(SH|SZ)$ (aliases/lowercase forbidden)",
            reason_code="NON_CANONICAL_SECURITY_ID",
        )
    code6, suffix = raw_symbol.split(".")
    entry = (
        registry.lookup_including_delisted(code6, trade_date)
        if allow_delisted_position
        else registry.lookup(code6, trade_date)
    )
    if entry is None:
        raise SecurityIdentityError(
            f"security_id {raw_symbol!r} is not listed on trade_date={trade_date.isoformat()}",
            reason_code="SECURITY_NOT_LISTED_ON_TRADE_DATE",
        )
    if entry.exchange != suffix or entry.symbol != raw_symbol:
        raise SecurityIdentityError(
            f"security_id {raw_symbol!r} exchange suffix {suffix!r} mismatches authoritative "
            f"trade-date mapping {entry.symbol!r}",
            reason_code="EXCHANGE_MAPPING_MISMATCH",
        )
    return raw_symbol
