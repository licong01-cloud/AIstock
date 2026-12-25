"""Shared read-only CN A-share continuous-session and TDX minute-bar normalization."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

CHINA = timezone(timedelta(hours=8))
UTC = timezone.utc
ONE_MINUTE = timedelta(minutes=1)
CLOSE_DELAY = timedelta(seconds=5)


def utc(value: Any) -> datetime:
    result = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    if not isinstance(result, datetime) or result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("timezone-aware timestamp required")
    return result.astimezone(UTC)


def decimal_value(value: Any) -> Decimal:
    if isinstance(value, (bool, float)):
        raise ValueError("decimal string required")
    try:
        result = Decimal(value)
    except (ValueError, TypeError, ArithmeticError) as exc:
        raise ValueError("invalid decimal") from exc
    if not result.is_finite():
        raise ValueError("finite decimal required")
    return result


def sessions(trade_date: date) -> tuple[tuple[datetime, datetime], ...]:
    return tuple(
        (
            datetime.combine(trade_date, start, CHINA).astimezone(UTC),
            datetime.combine(trade_date, end, CHINA).astimezone(UTC),
        )
        for start, end in ((time(9, 30), time(11, 30)), (time(13), time(14, 57)))
    )


def _canonical_decimal(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value.normalize(), "f") if value else "0"


@dataclass(frozen=True)
class TdxMinuteBar:
    start: datetime
    end: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume_shares: Decimal
    amount_cny: Decimal | None
    received_at: datetime

    def content_identity(self) -> tuple[Any, ...]:
        return (
            self.start.isoformat(),
            self.end.isoformat(),
            _canonical_decimal(self.open),
            _canonical_decimal(self.high),
            _canonical_decimal(self.low),
            _canonical_decimal(self.close),
            _canonical_decimal(self.volume_shares),
            _canonical_decimal(self.amount_cny),
        )


def normalize_tdx_minute_bars(
    rows: list[dict[str, Any]],
    *,
    trade_date: date,
    received_at: datetime,
) -> tuple[TdxMinuteBar, ...]:
    """Normalize closed continuous-session TDX minute rows into raw-CNY/share bars.

    The shared TDX adapter already converts prices to CNY, while ``volume`` is
    expressed in 100-share hands.
    """

    trading_windows = sessions(trade_date)
    result: dict[str, TdxMinuteBar] = {}
    for row in rows:
        end = utc(row["time"])
        start = end - ONE_MINUTE
        if end.astimezone(CHINA).date() != trade_date:
            raise ValueError("TDX_BAR_DATE_MISMATCH")
        # Auction observations and the unfinished tail are explicitly excluded.
        if not any(left <= start < end <= right for left, right in trading_windows):
            continue
        if end > received_at - CLOSE_DELAY:
            continue
        hands = Decimal(str(row["volume"]))
        shares = Decimal(str(row["volume_shares"])) if "volume_shares" in row else hands * 100
        if "volume_shares" in row and shares // 100 != hands:
            raise ValueError("TDX_VOLUME_UNITS_MISMATCH")
        received_utc = utc(received_at)
        open_price = decimal_value(str(row["open"]))
        high_price = decimal_value(str(row["high"]))
        low_price = decimal_value(str(row["low"]))
        close_price = decimal_value(str(row["close"]))
        shares_dec = decimal_value(shares)
        amount_cny = decimal_value(str(row["amount"])) if row.get("amount") is not None else None
        if any(price <= 0 for price in (open_price, high_price, low_price, close_price)):
            raise ValueError("positive OHLC price required")
        if shares_dec < 0:
            raise ValueError("non-negative volume_shares required")
        if amount_cny is not None and amount_cny < 0:
            raise ValueError("non-negative amount_cny required")
        if start.second or start.microsecond:
            raise ValueError("minute-aligned one-minute bar required")
        if not low_price <= min(open_price, close_price) <= max(open_price, close_price) <= high_price:
            raise ValueError("invalid OHLC order")
        bar = TdxMinuteBar(
            start=start,
            end=end,
            open=open_price,
            high=high_price,
            low=low_price,
            close=close_price,
            volume_shares=shares_dec,
            amount_cny=amount_cny,
            received_at=received_utc,
        )
        key = end.isoformat()
        if key in result and result[key].content_identity() != bar.content_identity():
            raise ValueError("TDX_DUPLICATE_BAR_CONFLICT")
        result[key] = bar
    return tuple(result[k] for k in sorted(result))
