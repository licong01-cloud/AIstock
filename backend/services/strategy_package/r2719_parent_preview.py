"""Typed, side-effect-free entry to the two native R2719 parent-decision hooks."""

from dataclasses import asdict
from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, model_validator

from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError

from .frozen_runtime_self_check import RUNTIME_ASSET_ADMISSION_KEY
from .manifest import compute_manifest_sha256
from .models import SourceType, StrategyPackageManifest
from .r2719_account_decision import AccountDecisionHolding, build_account_decision
from .r2719_policy import (
    BuySeat,
    EntryQuote,
    GraphPair,
    R2719_BUY_START,
    SaleHolding,
    choose_voluntary_sell_pair,
    replace_last_natural_buy,
    replace_voluntary_sell,
)
from .runtime_variant import StrategyPackageRuntimeVariant, canonical_json_sha256, derive_locked_core_hash


class AccountState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: str = Field(min_length=1)
    signal_date: date
    trade_date: date
    dataset_manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    spendable_cash: FiniteFloat = Field(ge=0)

    @model_validator(mode="after")
    def require_prior_signal(self):
        if self.signal_date >= self.trade_date:
            raise ValueError("R2719 requires the prior trading close for decisions")
        return self


class ParentSeat(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    weight: FiniteFloat = Field(ge=0)
    budget_cny: FiniteFloat = Field(ge=0)


class BuyQuote(BaseModel):
    model_config = ConfigDict(extra="forbid")

    raw_price: FiniteFloat = Field(gt=0)
    minimum_shares: int = Field(gt=0)


class BuyParentPreview(BaseModel):
    model_config = ConfigDict(extra="forbid")

    phase: Literal["last_natural_buy"]
    account: AccountState
    ranked_top: list[str]
    native_seats_after_sell: list[ParentSeat]
    current_holdings: set[str]
    raw_quotes: dict[str, BuyQuote]
    seed2024_scores: dict[str, FiniteFloat]


class SellableHolding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    held_shares: int = Field(ge=0)
    sellable_shares: int = Field(ge=0)
    quoted: bool

    @model_validator(mode="after")
    def validate_quantity(self):
        if self.sellable_shares > self.held_shares:
            raise ValueError("sellable shares exceed current holdings")
        return self


class PairScores(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pair: tuple[str, str]
    residuals: tuple[tuple[FiniteFloat, FiniteFloat], tuple[FiniteFloat, FiniteFloat], tuple[FiniteFloat, FiniteFloat]]
    breadth: tuple[FiniteFloat, FiniteFloat] | None


class SellParentPreview(BaseModel):
    model_config = ConfigDict(extra="forbid")

    phase: Literal["voluntary_sell"]
    account: AccountState
    native_voluntary_sells: list[str]
    native_sell_candidates: list[str]
    main_scores: dict[str, FiniteFloat]
    holdings: dict[str, SellableHolding]
    forced_exits: set[str]
    pair_features: PairScores | None


class DecisionHolding(SellableHolding):
    symbol: str
    prior_mark_cny: FiniteFloat | None = Field(gt=0)


class UnscoredGraphPair(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pair: tuple[str, str]
    reason: Literal["UNKNOWN_FULL_GRAPH_KEY"]


class AccountPlanPreview(BaseModel):
    model_config = ConfigDict(extra="forbid")

    phase: Literal["day_plan"]
    account: AccountState
    receivable_value_cny: FiniteFloat = Field(ge=0)
    ordered_holdings: list[DecisionHolding]
    ranked_main: list[str]
    main_scores: dict[str, FiniteFloat]
    last_buy_scores: dict[str, FiniteFloat]
    raw_quotes: dict[str, BuyQuote]
    forced_exits: set[str]
    sell_blocked: set[str]
    sell_graph: PairScores | UnscoredGraphPair | None


ParentPreviewInput = Annotated[
    BuyParentPreview | SellParentPreview | AccountPlanPreview, Field(discriminator="phase"),
]


def preview_native_parent(
    manifest: StrategyPackageManifest,
    variant: StrategyPackageRuntimeVariant,
    request: ParentPreviewInput,
    *,
    expected_signal_date: date,
) -> dict:
    evidence = manifest.source_evidence.get("r2719")
    manifest_matches = variant.manifest_sha256 == manifest.manifest_sha256
    if not manifest_matches and RUNTIME_ASSET_ADMISSION_KEY in manifest.source_evidence:
        original_evidence = {name: value for name, value in manifest.source_evidence.items()
                             if name not in {RUNTIME_ASSET_ADMISSION_KEY, "account_decision_input_assets"}}
        original = manifest.model_copy(update={"source_evidence": original_evidence})
        manifest_matches = variant.manifest_sha256 == compute_manifest_sha256(original)
    if (manifest.source.source_type != SourceType.VERIFIED_QE_REPLAY or not evidence
            or variant.package_id != manifest.package_id or not manifest_matches
            or variant.locked_core_hash != derive_locked_core_hash(manifest)
            or request.account.dataset_manifest_sha256 != evidence["dataset_manifest_sha256"]
            or request.account.signal_date != expected_signal_date):
        raise RuntimeConfigInvalidError("R2719 preview requires the registered package, matching variant and bound data")
    strategy = variant.variant_config.get("strategy_config", {})
    clock = strategy.get("dividend_settlement")
    original = evidence["accounts"].get(clock)
    if original is None or original["original_profile"] != variant.variant_config:
        raise RuntimeConfigInvalidError("R2719 preview requires an original verified native runtime variant")
    if isinstance(request, AccountPlanPreview):
        outcome = _preview_account_plan(variant, request)
    elif isinstance(request, BuyParentPreview):
        ranked = request.ranked_top
        buy_symbols = [row.symbol for row in request.native_seats_after_sell]
        params = strategy["params"]
        parent_lot = variant.variant_config["execution_policy"]["exchange"]["trade_unit"]
        if (len(ranked) > variant.variant_config["portfolio_policy"]["topk"] or len(set(ranked)) != len(ranked)
                or len(set(buy_symbols)) != len(buy_symbols)
                or any(quote.minimum_shares != parent_lot for quote in request.raw_quotes.values())):
            raise RuntimeConfigInvalidError("R2719 buy context does not match the original seat contract")
        seats = [BuySeat(row.symbol, row.symbol, row.weight, row.budget_cny) for row in request.native_seats_after_sell]
        result = seats
        if request.account.signal_date >= R2719_BUY_START:
            result = replace_last_natural_buy(
                seats, ranked_top=ranked, current_holdings=request.current_holdings,
                spendable_cash=request.account.spendable_cash,
                quotes={symbol: EntryQuote(**quote.model_dump()) for symbol, quote in request.raw_quotes.items()},
                min_price=params.get("min_trade_price", 0.5), max_price=params.get("max_trade_price", 5000.0),
                seed2024_scores=request.seed2024_scores,
            )
        outcome = {"buy_seats": [asdict(row) for row in result]}
    else:
        candidates = set(request.native_sell_candidates)
        original = request.native_voluntary_sells
        if (not set(original) <= candidates or not candidates <= request.main_scores.keys()
                or not candidates <= request.holdings.keys() or len(set(original)) != len(original)):
            raise RuntimeConfigInvalidError("R2719 sell context does not match the original sell candidates")
        pair = choose_voluntary_sell_pair(
            original, request.native_sell_candidates, main_scores=request.main_scores,
            holdings={symbol: SaleHolding(**holdings.model_dump()) for symbol, holdings in request.holdings.items()},
            forced_exits=request.forced_exits,
        )
        features = request.pair_features
        if features is not None and features.pair != pair:
            raise RuntimeConfigInvalidError("R2719 graph residuals refer to a different sell pair")
        graph = GraphPair(features.residuals, features.breadth) if features is not None else None
        result = replace_voluntary_sell(original, pair, signal_date=request.account.signal_date, pair_features=graph)
        outcome = {"sell_pair": pair, "voluntary_sells": result}
    canonical_input = request.model_dump(mode="json")
    for field in ("current_holdings", "forced_exits", "sell_blocked"):
        if field in canonical_input:
            canonical_input[field].sort()
    return {
        "status": "PARENT_RULE_PREVIEW",
        "phase": request.phase,
        "package_id": manifest.package_id,
        "source_id": manifest.source.source_id,
        "variant_id": variant.variant_id,
        "variant_hash": variant.variant_hash,
        "context": request.account.model_dump(mode="json"),
        "input_sha256": canonical_json_sha256(canonical_input),
        **outcome,
    }


def _preview_account_plan(variant: StrategyPackageRuntimeVariant, request: AccountPlanPreview) -> dict:
    holdings = {
        row.symbol: AccountDecisionHolding(row.held_shares, row.sellable_shares, row.prior_mark_cny, row.quoted)
        for row in request.ordered_holdings
    }
    if len(holdings) != len(request.ordered_holdings):
        raise RuntimeConfigInvalidError("Account decision holdings may not repeat a symbol")

    def graph_for(pair: tuple[str, str]) -> GraphPair | None:
        features = request.sell_graph
        if features is None or features.pair != pair:
            raise DataUnavailableError("Account decision graph input is missing for the chosen sell pair",
                                       context={"pair": list(pair), "trade_date": request.account.trade_date.isoformat()})
        if isinstance(features, UnscoredGraphPair):
            return None
        return GraphPair(features.residuals, features.breadth)

    original_profile = variant.variant_config
    params = {**original_profile["strategy_config"]["params"], "topk": original_profile["portfolio_policy"]["topk"]}
    parent_lot = original_profile["execution_policy"]["exchange"]["trade_unit"]
    if any(quote.minimum_shares != parent_lot for quote in request.raw_quotes.values()):
        raise RuntimeConfigInvalidError("Account decision quote does not match the original lot contract")
    plan = build_account_decision(
        signal_date=request.account.signal_date, scores=request.main_scores, ranking=tuple(request.ranked_main),
        last_buy_scores=request.last_buy_scores, holdings=holdings, spendable_cash_cny=request.account.spendable_cash,
        receivable_value_cny=request.receivable_value_cny, graph_pair=graph_for,
        buy_quotes={symbol: EntryQuote(**quote.model_dump()) for symbol, quote in request.raw_quotes.items()},
        forced_exits=request.forced_exits, sell_blocked=request.sell_blocked, params=params,
    )
    if plan.sell_pair is None and request.sell_graph is not None:
        raise RuntimeConfigInvalidError("Account decision graph input was provided without a sell pair")
    return {"plan": asdict(plan)}
