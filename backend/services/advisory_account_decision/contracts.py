"""Immutable pre-decision account facts; no inferred cash or research positions."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, ValidationError, field_validator, model_validator

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError

HASH = r"^[0-9a-f]{64}$"
BINDING_KEY = "advisory_account_decision"


class StrictFact(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    @field_validator("*", mode="after")
    @classmethod
    def nonblank_text(cls, value):
        if isinstance(value, str) and (not value.strip() or value != value.strip()):
            raise ValueError("Account identifiers must be nonblank and have no surrounding whitespace")
        return value


class AccountDecisionBinding(StrictFact):
    account_id: str = Field(min_length=1, max_length=160)
    snapshot_stream_id: str = Field(min_length=1, max_length=160)
    package_id: str = Field(min_length=1, max_length=160)
    manifest_sha256: str = Field(pattern=HASH)
    runtime_variant_id: str = Field(min_length=1, max_length=160)
    runtime_variant_hash: str = Field(pattern=HASH)


class AccountHolding(StrictFact):
    physical_shares: int = Field(gt=0, strict=True)
    sellable_shares: int = Field(ge=0, strict=True)
    prior_mark_cny: FiniteFloat = Field(gt=0)
    quoted: bool = Field(strict=True)

    @model_validator(mode="after")
    def check_sellable(self):
        if self.sellable_shares > self.physical_shares:
            raise ValueError("Sellable quantity exceeds physical shares")
        return self


class AccountQuote(StrictFact):
    raw_price: FiniteFloat = Field(gt=0)
    minimum_shares: int = Field(gt=0, strict=True)


class CorporateActionBalance(StrictFact):
    status: Literal["RECONCILED"]
    receivable_value_cny: FiniteFloat = Field(ge=0)
    source_receipt_sha256: str = Field(pattern=HASH)
    as_of_trade_date: date


class AdvisoryAccountSnapshot(StrictFact):
    schema_version: Literal["advisory_account_decision_snapshot_v1"] = "advisory_account_decision_snapshot_v1"
    owner_scope: Literal["ADVISORY"]
    source_kind: Literal["ACCOUNT_LEDGER", "VIRTUAL_PORTFOLIO"]
    source_snapshot_id: str = Field(min_length=1, max_length=200)
    source_ledger_sha256: str = Field(pattern=HASH)
    account_id: str = Field(min_length=1, max_length=160)
    snapshot_stream_id: str = Field(min_length=1, max_length=160)
    package_id: str = Field(min_length=1, max_length=160)
    manifest_sha256: str = Field(pattern=HASH)
    decision_date: date
    data_cutoff: date
    target_trade_date: date
    state_as_of: datetime
    spendable_cash_cny: FiniteFloat = Field(ge=0)
    corporate_actions: CorporateActionBalance
    holdings: dict[str, AccountHolding]
    buy_quotes: dict[str, AccountQuote]
    buy_blocked: dict[str, str]
    sell_blocked: dict[str, str]
    forced_exits: dict[str, str]
    snapshot_sha256: str | None = Field(default=None, pattern=HASH)

    @field_validator("holdings", "buy_quotes", "buy_blocked", "sell_blocked", "forced_exits")
    @classmethod
    def canonical_symbols(cls, value):
        if any(not k or k != k.strip().upper() for k in value):
            raise ValueError("Account symbols must be nonempty canonical codes")
        return value

    @model_validator(mode="after")
    def close_snapshot(self):
        if self.data_cutoff > self.decision_date or self.decision_date > self.target_trade_date:
            raise ValueError("Account snapshot clocks are not ordered")
        if self.state_as_of.tzinfo is None or self.state_as_of.utcoffset() is None:
            raise ValueError("Account snapshot needs an aware observation timestamp")
        from zoneinfo import ZoneInfo

        if self.state_as_of.astimezone(ZoneInfo("Asia/Shanghai")).date() != self.decision_date:
            raise ValueError("Account snapshot must describe the decision day's account state")
        if self.corporate_actions.as_of_trade_date != self.data_cutoff:
            raise ValueError("Corporate-action balances do not match signal cutoff")
        if not set(self.sell_blocked).issubset(self.holdings) or not set(self.forced_exits).issubset(self.holdings):
            raise ValueError("Sell restrictions must refer to actual holdings")
        if set(self.buy_quotes) & set(self.buy_blocked):
            raise ValueError("A buy quote and an explicit buy block conflict")
        if any(
            not reason.strip()
            for m in [self.buy_blocked, self.sell_blocked, self.forced_exits]
            for reason in m.values()
        ):
            raise ValueError("Trading restrictions require an explicit reason")
        digest = canonical_json_sha256(self.model_dump(mode="json", exclude={"snapshot_sha256"}))
        if self.snapshot_sha256 is not None and self.snapshot_sha256 != digest:
            raise ValueError("Account snapshot content hash mismatch")
        object.__setattr__(self, "snapshot_sha256", digest)
        return self

    def require_binding(self, binding: AccountDecisionBinding, clocks) -> None:
        expected = (
            binding.account_id,
            binding.snapshot_stream_id,
            binding.package_id,
            binding.manifest_sha256,
            clocks.decision_date,
            clocks.data_cutoff,
            clocks.target_trade_date,
        )
        actual = (
            self.account_id,
            self.snapshot_stream_id,
            self.package_id,
            self.manifest_sha256,
            self.decision_date,
            self.data_cutoff,
            self.target_trade_date,
        )
        if actual != expected:
            raise DataUnavailableError(
                "Advisory account snapshot differs from its binding or clock",
                context={"reason_code": "ADVISORY_ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH"},
            )


def require_account_binding(config: dict) -> AccountDecisionBinding:
    raw = config.get(BINDING_KEY)
    if not isinstance(raw, dict):
        raise DataUnavailableError(
            "Role-separated Advisory requires its own explicit account binding",
            context={"reason_code": "ADVISORY_ACCOUNT_BINDING_REQUIRED"},
        )
    try:
        return AccountDecisionBinding.model_validate(raw)
    except ValidationError as exc:
        raise RuntimeConfigInvalidError(
            "Advisory account binding is incomplete or invalid",
            context={"reason_code": "ADVISORY_ACCOUNT_BINDING_INVALID"},
        ) from exc
