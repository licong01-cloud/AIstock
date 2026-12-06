"""Shared target, rebalance, trading-rule and execution-plan services.

This module is broker-neutral. LocalSim and MiniQMT must both consume the
objects produced here; broker adapters may submit/cancel/sync, but must not
recompute strategy targets or re-implement A-share board-lot rules.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date
from typing import Any

from backend.execution_algos.board_lot import board_lot_rule, round_to_board_lot
from backend.execution_algos.adaptive_is.contracts import ControlRevision
from backend.services.miniqmt_execution_runtime.b0_quote_v2 import (
    B0QuoteV2RevisionV1,
    ParentQuoteControlAssignmentV1,
    QuoteControlBindingV1,
    quote_evidence_policy,
    source_build_manifest,
)
from backend.services.selection_center.models import SignalSnapshot, TargetPosition
from backend.services.strategy_package.execution_policy import (
    local_sim_twap_only_policy_snapshot,
    validate_frozen_execution_policy_snapshot,
)
from backend.services.strategy_package.models import StrategyPackageManifest
from backend.services.strategy_package.r2719_account_decision import AccountDecisionPlan
from backend.services.strategy_package.runtime import TargetPositionEngine
from backend.services.trading_core.errors import (
    ArtifactGenerationFailedError,
    InvalidStateTransitionError,
    RuntimeConfigInvalidError,
)
from backend.services.trading_core.models import OrderIntent, OrderSide, OrderType, PositionLot

from .models import (
    ExecutionPathNotCanonicalError,
    ExecutionPlan,
    ExecutionPlanIntent,
    SimulationReleaseBinding,
    StrategyRuntimeRelease,
    TradingRuleDecision,
    canonical_json_sha256,
)
from backend.services.simulation_data.daily_context import (
    DailyTradingContextV1,
    DailyTradingContextV2,
    SimulationBrokerBackend,
)
from backend.services.simulation_signal.contracts import DailySelectionEvidence
from .daily_limit_authority import parse_daily_trading_context


TRADING_RULE_SOURCE_VERSION = "a_share_board_lot_v20260504"
TRADABILITY_BLOCK_REASON_CODES = frozenset(
    {
        "SUSPENDED_BY_SUSPEND_D",
        "NO_TRADABLE_REALTIME_QUOTE",
        "REALTIME_QUOTE_MISSING",
        "LIMIT_UP_BUY_BLOCKED",
        "LIMIT_DOWN_SELL_BLOCKED",
        "DAILY_LIMIT_AUTHORITY_SYMBOL_UNAVAILABLE",
    }
)


def _immutable_execution_policy_json(execution_policy: dict[str, Any]) -> dict[str, Any]:
    """Return the immutable business-policy snapshot carried by a release.

    ``StrategyRuntimeReleaseService.create_release`` stores the business
    payload under ``execution_policy.policy_json`` while retaining the outer
    version/hash envelope.  B0 quote-control validation must read that exact
    snapshot without changing the envelope persisted in the execution plan.
    """

    policy_json = execution_policy.get("policy_json")
    return dict(policy_json) if isinstance(policy_json, dict) else dict(execution_policy)


def _execution_plan_policy_identity(
    *,
    execution_policy: dict[str, Any],
    runtime_release: StrategyRuntimeRelease,
    binding: SimulationReleaseBinding,
) -> tuple[str, str]:
    """Resolve the policy identity persisted by an execution plan.

    LocalSIM may receive a scheduler-owned runtime-mode snapshot whose identity
    intentionally differs from the strategy release's research policy.  Only
    a complete, hash-valid frozen snapshot can override the plan identity.
    Legacy raw test/fixture payloads and all MiniQMT plans retain the release
    identity.
    """

    if binding.broker_backend is not SimulationBrokerBackend.LOCAL_SIM or "policy_json" not in execution_policy:
        return runtime_release.execution_policy_version_id, runtime_release.execution_policy_sha256
    snapshot = validate_frozen_execution_policy_snapshot(
        execution_policy,
        context={
            "stage": "LOCAL_SIM_EXECUTION_PLAN_POLICY_IDENTITY",
            "release_id": runtime_release.release_id,
            "binding_id": binding.binding_id,
        },
    )
    policy_id = next(
        str(snapshot[field])
        for field in ("policy_version_id", "validated_execution_policy_id", "policy_id")
        if field in snapshot
    )
    return policy_id, str(snapshot["policy_sha256"])


@dataclass(frozen=True)
class RebalanceIntentResult:
    order_intents: list[OrderIntent]
    trading_rule_decisions: list[TradingRuleDecision]


class TargetPositionService:
    """Build shared target positions from daily selection evidence."""

    def __init__(self, *, target_engine: TargetPositionEngine | None = None) -> None:
        self.target_engine = target_engine or TargetPositionEngine()

    def build_target_positions(
        self,
        *,
        selection_evidence: DailySelectionEvidence,
        signal_snapshot: SignalSnapshot,
        runtime_release: StrategyRuntimeRelease,
        binding: SimulationReleaseBinding | None = None,
        total_equity: float | None = None,
        top_k: int | None = None,
        manifest: StrategyPackageManifest | None = None,
        current_positions: dict[str, PositionLot] | None = None,
        current_prices: dict[str, float] | None = None,
    ) -> list[TargetPosition]:
        self._validate_signal_identity(
            selection_evidence=selection_evidence,
            signal_snapshot=signal_snapshot,
            runtime_release=runtime_release,
        )
        if signal_snapshot.valid_no_candidate:
            return []
        equity = float(total_equity if total_equity is not None else binding.capital_allocation if binding else 0)
        if equity <= 0:
            raise RuntimeConfigInvalidError(
                "TargetPositionService requires positive total_equity or binding capital_allocation",
                context={"package_id": runtime_release.package_id, "release_id": runtime_release.release_id},
            )
        effective_top_k = int(top_k or len(signal_snapshot.candidates))
        targets = self.target_engine.build_targets(
            snapshot=signal_snapshot,
            total_equity=equity,
            top_k=effective_top_k,
            manifest=manifest,
            current_positions=current_positions or {},
            current_prices=current_prices or {},
        )
        return [
            target.model_copy(
                update={
                    "metadata": {
                        **target.metadata,
                        "daily_selection_evidence_id": selection_evidence.evidence_id,
                        "daily_selection_evidence_hash": selection_evidence.artifact_hash,
                        "release_id": runtime_release.release_id,
                        "release_hash": runtime_release.release_hash,
                        "daily_strategy_profile_version_id": runtime_release.daily_strategy_profile_version_id,
                    }
                }
            )
            for target in targets
        ]

    @staticmethod
    def _validate_signal_identity(
        *,
        selection_evidence: DailySelectionEvidence,
        signal_snapshot: SignalSnapshot,
        runtime_release: StrategyRuntimeRelease,
    ) -> None:
        context = {
            "evidence_id": selection_evidence.evidence_id,
            "snapshot_id": signal_snapshot.snapshot_id,
            "release_id": runtime_release.release_id,
        }
        if selection_evidence.package_id != signal_snapshot.package_id:
            raise InvalidStateTransitionError(
                "selection evidence package does not match signal snapshot", context=context
            )
        if selection_evidence.package_id != runtime_release.package_id:
            raise InvalidStateTransitionError(
                "selection evidence package does not match runtime release", context=context
            )
        if selection_evidence.manifest_sha256 != signal_snapshot.manifest_sha256:
            raise InvalidStateTransitionError(
                "selection evidence manifest does not match signal snapshot", context=context
            )
        if selection_evidence.manifest_sha256 != runtime_release.manifest_sha256:
            raise InvalidStateTransitionError(
                "selection evidence manifest does not match runtime release", context=context
            )
        if selection_evidence.release_id and selection_evidence.release_id != runtime_release.release_id:
            raise InvalidStateTransitionError(
                "selection evidence release_id does not match runtime release", context=context
            )
        if selection_evidence.release_hash and selection_evidence.release_hash != runtime_release.release_hash:
            raise InvalidStateTransitionError(
                "selection evidence release_hash does not match runtime release", context=context
            )


class TradingRuleService:
    """Authoritative A-share trading-rule decision service for simulation runtimes."""

    source_version = TRADING_RULE_SOURCE_VERSION

    def decide_order_quantity(
        self,
        *,
        symbol: str,
        side: OrderSide | str,
        requested_quantity: int,
        tplus1_available_quantity: int | None = None,
        price_limit_rule: dict[str, Any] | None = None,
        tradability_status: dict[str, Any] | None = None,
    ) -> TradingRuleDecision:
        side_value = side if isinstance(side, OrderSide) else OrderSide(str(side).upper())
        requested = int(requested_quantity)
        min_qty, increment = board_lot_rule(symbol)
        market_board = self.market_board(symbol)
        available = int(tplus1_available_quantity) if tplus1_available_quantity is not None else None
        effective_price_limit_rule = dict(price_limit_rule or {})
        if tradability_status:
            effective_price_limit_rule["pre_trade_tradability"] = dict(tradability_status)
            if not bool(tradability_status.get("is_tradable", True)):
                return self._build_decision(
                    symbol=symbol,
                    market_board=market_board,
                    side=side_value,
                    requested_quantity=max(requested, 0),
                    legal_quantity=0,
                    lot_rule={"min_quantity": min_qty, "increment": increment},
                    price_limit_rule=effective_price_limit_rule,
                    tplus1_available_quantity=available,
                    decision="REJECT",
                    reason_code=_tradability_reason_code(tradability_status),
                )
            quote_evidence = tradability_status.get("quote_evidence")
            blocked_sides = (
                {str(value).strip().upper() for value in (quote_evidence.get("blocked_sides") or [])}
                if isinstance(quote_evidence, dict)
                else set()
            )
            if side_value.value in blocked_sides:
                return self._build_decision(
                    symbol=symbol,
                    market_board=market_board,
                    side=side_value,
                    requested_quantity=max(requested, 0),
                    legal_quantity=0,
                    lot_rule={"min_quantity": min_qty, "increment": increment},
                    price_limit_rule=effective_price_limit_rule,
                    tplus1_available_quantity=available,
                    decision="REJECT",
                    reason_code=("LIMIT_UP_BUY_BLOCKED" if side_value == OrderSide.BUY else "LIMIT_DOWN_SELL_BLOCKED"),
                )

        if requested <= 0:
            return self._build_decision(
                symbol=symbol,
                market_board=market_board,
                side=side_value,
                requested_quantity=max(requested, 0),
                legal_quantity=0,
                lot_rule={"min_quantity": min_qty, "increment": increment},
                price_limit_rule=effective_price_limit_rule,
                tplus1_available_quantity=available,
                decision="REJECT",
                reason_code="INVALID_QUANTITY",
            )

        emittable = requested
        reason_code = "OK"
        if side_value == OrderSide.SELL and available is not None and available < requested:
            emittable = max(available, 0)
            reason_code = "TPLUS1_AVAILABLE_PARTIAL" if emittable > 0 else "TPLUS1_AVAILABLE_ZERO"

        legal_quantity = round_to_board_lot(emittable, symbol, side=side_value.value)
        if legal_quantity <= 0:
            decision = "REJECT"
            reason_code = reason_code if reason_code != "OK" else "BOARD_LOT_ZERO"
        elif legal_quantity == requested and reason_code == "OK":
            decision = "EMIT"
        else:
            decision = "ADJUST"
            if reason_code == "OK":
                reason_code = "BOARD_LOT_ADJUSTED"

        return self._build_decision(
            symbol=symbol,
            market_board=market_board,
            side=side_value,
            requested_quantity=requested,
            legal_quantity=legal_quantity,
            lot_rule={"min_quantity": min_qty, "increment": increment},
            price_limit_rule=effective_price_limit_rule,
            tplus1_available_quantity=available,
            decision=decision,
            reason_code=reason_code,
        )

    @staticmethod
    def market_board(symbol: str) -> str:
        code = str(symbol).split(".")[0].strip()
        if code.startswith(("688", "689")):
            return "STAR"
        if code.startswith(("300", "301", "302")):
            return "CHINEXT"
        if code.startswith(("60", "00")):
            return "MAIN"
        return "UNKNOWN"

    def _build_decision(
        self,
        *,
        symbol: str,
        market_board: str,
        side: OrderSide,
        requested_quantity: int,
        legal_quantity: int,
        lot_rule: dict[str, Any],
        price_limit_rule: dict[str, Any],
        tplus1_available_quantity: int | None,
        decision: str,
        reason_code: str,
    ) -> TradingRuleDecision:
        payload = {
            "schema_version": "trading_rule_decision_v1",
            "symbol": symbol,
            "market_board": market_board,
            "side": side.value,
            "requested_quantity": requested_quantity,
            "legal_quantity": legal_quantity,
            "lot_rule": lot_rule,
            "price_limit_rule": price_limit_rule,
            "tplus1_available_quantity": tplus1_available_quantity,
            "decision": decision,
            "reason_code": reason_code,
            "source_version": self.source_version,
        }
        digest = canonical_json_sha256(payload)
        return TradingRuleDecision(
            decision_id=f"trd_{digest[:16]}",
            symbol=symbol,
            market_board=market_board,
            side=side,
            requested_quantity=requested_quantity,
            legal_quantity=legal_quantity,
            lot_rule=lot_rule,
            price_limit_rule=price_limit_rule,
            tplus1_available_quantity=tplus1_available_quantity,
            decision=decision,  # type: ignore[arg-type]
            reason_code=reason_code,
            source_version=self.source_version,
            decision_hash=digest,
        )


def _tradability_reason_code(status: dict[str, Any]) -> str:
    raw_reason = str(status.get("reason_code") or "").strip().upper()
    if raw_reason in TRADABILITY_BLOCK_REASON_CODES:
        return raw_reason
    return "SUSPENDED_OR_NO_QUOTE_BLOCKED"


class RebalanceIntentService:
    """Diff current strategy positions and shared targets into order intents."""

    def __init__(self, *, trading_rule_service: TradingRuleService | None = None) -> None:
        self.trading_rule_service = trading_rule_service or TradingRuleService()

    def compile_account_orders(
        self, *, plan: AccountDecisionPlan, package_id: str, portfolio_id: str, strategy_id: str,
        trade_date: date, current_positions: dict[str, PositionLot],
        pre_trade_tradability: dict[str, dict[str, Any]],
    ) -> RebalanceIntentResult:
        """Keep the account decision's requested shares, then apply shared trading rules."""
        intents, decisions = [], []
        if len({row.symbol for row in plan.orders}) != len(plan.orders):
            raise RuntimeConfigInvalidError("Native account decision repeats a stock in the daily parent orders")
        for row in plan.orders:
            side = OrderSide(row.side)
            holding = current_positions.get(row.symbol)
            current_quantity = int(holding.quantity) if holding is not None else 0
            available = int(holding.available_quantity) if holding is not None else 0
            decision = self.trading_rule_service.decide_order_quantity(
                symbol=row.symbol, side=side, requested_quantity=row.shares,
                tplus1_available_quantity=available if side is OrderSide.SELL else None,
                tradability_status=pre_trade_tradability.get(row.symbol),
            )
            decisions.append(decision)
            if decision.legal_quantity <= 0 or decision.decision == "REJECT":
                continue
            delta = row.shares if side is OrderSide.BUY else -row.shares
            metadata = {
                "strategy_id": strategy_id, "reference_price": row.reference_price_cny,
                "reference_price_source": "NATIVE_ACCOUNT_DECISION", "requested_quantity": row.shares,
                "current_quantity": current_quantity, "target_quantity": max(0, current_quantity + delta),
                "delta_quantity": delta, "current_available_quantity": available if holding is not None else None,
                "target_weight": row.weight, "native_budget_cny": row.budget_cny, "original_symbol": row.original_symbol,
                "rebalance_reason": f"NATIVE_ACCOUNT_{row.side}", "trading_rule_decision_id": decision.decision_id,
                "trading_rule_decision_hash": decision.decision_hash, "trading_rule_reason_code": decision.reason_code,
            }
            identity = canonical_json_sha256([package_id, portfolio_id, trade_date.isoformat(), row.symbol,
                                               side.value, decision.legal_quantity, metadata])
            intents.append(OrderIntent(intent_id=f"intent_{identity[:16]}", package_id=package_id,
                                       portfolio_id=portfolio_id, symbol=row.symbol, side=side,
                                       quantity=decision.legal_quantity, target_trade_date=trade_date,
                                       metadata=metadata))
        return RebalanceIntentResult(order_intents=intents, trading_rule_decisions=decisions)

    def build_order_intents(
        self,
        *,
        package_id: str,
        portfolio_id: str,
        strategy_id: str,
        trade_date: date,
        current_positions: dict[str, PositionLot],
        target_positions: list[TargetPosition],
        current_prices: dict[str, float] | None = None,
        pre_trade_tradability: dict[str, dict[str, Any]] | None = None,
    ) -> RebalanceIntentResult:
        if not target_positions and not current_positions:
            return RebalanceIntentResult(order_intents=[], trading_rule_decisions=[])
        if not target_positions and current_positions:
            # Empty daily targets are valid when the strategy must liquidate
            # existing holdings that dropped out of the authoritative signal.
            target_positions = []
        elif not target_positions:
            raise ArtifactGenerationFailedError(
                "RebalanceIntentService requires target positions",
                context={"package_id": package_id, "portfolio_id": portfolio_id, "strategy_id": strategy_id},
            )
        target_by_symbol = {target.symbol: target for target in target_positions}
        symbols = sorted(set(current_positions) | set(target_by_symbol))
        order_intents: list[OrderIntent] = []
        trading_rule_decisions: list[TradingRuleDecision] = []

        for symbol in symbols:
            position = current_positions.get(symbol)
            current_quantity = int(position.quantity) if position is not None else 0
            current_available = int(position.available_quantity) if position is not None else None
            target = target_by_symbol.get(symbol)
            target_quantity = int(target.target_quantity) if target is not None else 0
            delta_quantity = target_quantity - current_quantity
            if delta_quantity == 0:
                continue
            side = OrderSide.BUY if delta_quantity > 0 else OrderSide.SELL
            requested_quantity = abs(delta_quantity)
            decision = self.trading_rule_service.decide_order_quantity(
                symbol=symbol,
                side=side,
                requested_quantity=requested_quantity,
                tplus1_available_quantity=current_available if side == OrderSide.SELL else None,
                tradability_status=(pre_trade_tradability or {}).get(symbol),
            )
            trading_rule_decisions.append(decision)
            if decision.legal_quantity <= 0 or decision.decision == "REJECT":
                continue

            rebalance_reason = target.reason if target is not None else "DROPPED_FROM_SELECTION"
            frozen_reference_price = self._frozen_reference_price(
                target=target,
                current_price=(current_prices or {}).get(symbol),
            )
            reference_price_source = (
                "TARGET_POSITION"
                if target is not None and frozen_reference_price is not None
                else "CURRENT_MARK"
                if frozen_reference_price is not None
                else None
            )
            intent_payload = {
                "schema_version": "shared_rebalance_intent_v1",
                "package_id": package_id,
                "portfolio_id": portfolio_id,
                "strategy_id": strategy_id,
                "trade_date": trade_date.isoformat(),
                "symbol": symbol,
                "side": side.value,
                "quantity": decision.legal_quantity,
                "target_quantity": target_quantity,
                "current_quantity": current_quantity,
                "current_available_quantity": current_available,
                "requested_quantity": requested_quantity,
                "trading_rule_decision_id": decision.decision_id,
                "rebalance_reason": rebalance_reason,
                "reference_price": frozen_reference_price,
                "reference_price_source": reference_price_source,
            }
            intent_hash = canonical_json_sha256(intent_payload)
            order_intents.append(
                OrderIntent(
                    intent_id=f"intent_{intent_hash[:16]}",
                    package_id=package_id,
                    portfolio_id=portfolio_id,
                    symbol=symbol,
                    side=side,
                    quantity=decision.legal_quantity,
                    order_type=OrderType.MARKET,
                    target_trade_date=trade_date,
                    metadata={
                        "strategy_id": strategy_id,
                        "target_quantity": target_quantity,
                        "current_quantity": current_quantity,
                        "current_available_quantity": current_available,
                        "requested_quantity": requested_quantity,
                        "delta_quantity": delta_quantity,
                        "target_weight": target.target_weight if target is not None else None,
                        "target_reference_price": target.reference_price if target is not None else None,
                        "reference_price": frozen_reference_price,
                        "reference_price_source": reference_price_source,
                        "rebalance_reason": rebalance_reason,
                        "target_metadata": target.metadata if target is not None else {},
                        "trading_rule_decision_id": decision.decision_id,
                        "trading_rule_decision_hash": decision.decision_hash,
                        "trading_rule_reason_code": decision.reason_code,
                        "shared_rebalance_intent_hash": intent_hash,
                    },
                )
            )
        return RebalanceIntentResult(order_intents=order_intents, trading_rule_decisions=trading_rule_decisions)

    @staticmethod
    def _frozen_reference_price(*, target: TargetPosition | None, current_price: float | None) -> float | None:
        candidates = (target.reference_price if target is not None else None, current_price)
        for candidate in candidates:
            if candidate is None:
                continue
            try:
                value = float(candidate)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                return value
        return None


class ExecutionPlanCompiler:
    """Compile shared rebalance intents into an immutable broker-neutral plan."""

    def compile_plan(
        self,
        *,
        runtime_release: StrategyRuntimeRelease,
        binding: SimulationReleaseBinding,
        selection_evidence: DailySelectionEvidence,
        order_intents: list[OrderIntent],
        trading_rule_decisions: list[TradingRuleDecision],
        portfolio_id: str | None = None,
        execution_policy_payload: dict[str, Any] | None = None,
        tail_policy_payload: dict[str, Any] | None = None,
    ) -> ExecutionPlan:
        self._validate_identity(runtime_release=runtime_release, binding=binding, selection_evidence=selection_evidence)
        execution_policy = dict(
            execution_policy_payload or runtime_release.release_config_json.get("execution_policy") or {}
        )
        self._reject_paper_only_policy(execution_policy)
        if binding.broker_backend is SimulationBrokerBackend.LOCAL_SIM:
            execution_policy = local_sim_twap_only_policy_snapshot()
        tail_policy = dict(tail_policy_payload or runtime_release.release_config_json.get("tail_policy") or {})
        execution_policy_version_id, execution_policy_sha256 = _execution_plan_policy_identity(
            execution_policy=execution_policy,
            runtime_release=runtime_release,
            binding=binding,
        )
        decision_by_id = {decision.decision_id: decision for decision in trading_rule_decisions}
        missing = [
            intent.metadata.get("trading_rule_decision_id")
            for intent in order_intents
            if intent.metadata.get("trading_rule_decision_id") not in decision_by_id
        ]
        if missing:
            raise ArtifactGenerationFailedError(
                "ExecutionPlanCompiler requires every intent to reference a TradingRuleDecision",
                context={"missing_trading_rule_decision_ids": missing},
            )
        effective_portfolio_id = str(
            portfolio_id or (order_intents[0].portfolio_id if order_intents else binding.strategy_id)
        ).strip()
        if not effective_portfolio_id:
            raise RuntimeConfigInvalidError(
                "ExecutionPlanCompiler requires portfolio_id",
                context={"release_id": runtime_release.release_id, "binding_id": binding.binding_id},
            )

        schedule_window = execution_policy.get("schedule_window")
        if not isinstance(schedule_window, dict):
            schedule_window = {"mode": "full_day", "source": runtime_release.execution_policy_version_id}
        risk_context = (
            execution_policy.get("risk_context") if isinstance(execution_policy.get("risk_context"), dict) else {}
        )
        quote_control = QuoteControlBindingV1.from_binding_config(binding.binding_config_json)
        if (
            binding.broker_backend is SimulationBrokerBackend.MINIQMT_SIM
            and quote_control.control_revision is not ControlRevision.B0_QUOTE_V2
        ):
            raise ExecutionPathNotCanonicalError(
                "LEGACY_B0 MiniQMT bindings cannot compile a new execution plan or parent intent",
                context={
                    "reason_code": "MINIQMT_LEGACY_B0_NEW_PARENT_FORBIDDEN",
                    "binding_id": binding.binding_id,
                    "binding_hash": binding.binding_hash,
                    "control_revision": quote_control.control_revision.value,
                    "required_control_revision": ControlRevision.B0_QUOTE_V2.value,
                    "broker_called": False,
                    "legacy_fallback": False,
                },
            )
        quote_revision: B0QuoteV2RevisionV1 | None = None
        if quote_control.control_revision == ControlRevision.B0_QUOTE_V2:
            quote_policy = _immutable_execution_policy_json(execution_policy)
            benchmark_policy_version, mark_policy_version, markout_max_lag_ms = quote_evidence_policy(quote_policy)
            manifest = source_build_manifest()
            quote_revision = B0QuoteV2RevisionV1.build(
                execution_policy=quote_policy,
                execution_policy_version_id=runtime_release.execution_policy_version_id,
                execution_policy_sha256=runtime_release.execution_policy_sha256,
                adapter_version=manifest.adapter_version,
                adapter_sha256=manifest.adapter_sha256,
                code_revision=manifest.code_revision,
                code_sha256=manifest.code_sha256,
                evidence_schema_version=manifest.evidence_schema_version,
                evidence_schema_sha256=manifest.evidence_schema_sha256,
                benchmark_policy_version=benchmark_policy_version,
                mark_policy_version=mark_policy_version,
                markout_max_lag_ms=markout_max_lag_ms,
            )

        seed_intents: list[dict[str, Any]] = []
        quote_assignments: list[dict[str, Any]] = []
        for intent in order_intents:
            quote_assignment = None
            if quote_control.explicitly_configured:
                quote_assignment = ParentQuoteControlAssignmentV1.build(
                    binding_id=binding.binding_id,
                    binding_hash=binding.binding_hash or "",
                    trade_date=selection_evidence.target_trade_date,
                    parent_intent_id=intent.intent_id,
                    control_revision=quote_control.control_revision,
                    revision=quote_revision,
                )
                quote_assignments.append(quote_assignment.canonical_payload())
            frozen_reference_price = intent.metadata.get("reference_price")
            price_policy = {
                "order_type": intent.order_type.value,
                "limit_price": intent.limit_price,
                "reference_price": frozen_reference_price,
                "reference_price_source": intent.metadata.get("reference_price_source"),
            }
            seed_intents.append(
                {
                    "intent_id": intent.intent_id,
                    "symbol": intent.symbol,
                    "side": intent.side.value,
                    "target_quantity": int(intent.metadata.get("target_quantity") or 0),
                    "delta_quantity": int(intent.metadata.get("delta_quantity") or 0),
                    "order_quantity": intent.quantity,
                    "target_weight": intent.metadata.get("target_weight"),
                    "reference_price": frozen_reference_price,
                    "current_quantity": int(intent.metadata.get("current_quantity") or 0),
                    "current_available_quantity": intent.metadata.get("current_available_quantity"),
                    "rebalance_reason": str(intent.metadata.get("rebalance_reason") or ""),
                    "trading_rule_decision_id": str(intent.metadata["trading_rule_decision_id"]),
                    "order_type": intent.order_type.value,
                    "limit_price": intent.limit_price,
                    "schedule_window": schedule_window,
                    "price_policy": price_policy,
                    "risk_context": risk_context,
                    "metadata": {
                        "source_order_intent_id": intent.intent_id,
                        "reference_price_source": intent.metadata.get("reference_price_source"),
                        **(
                            {"quote_control_assignment": quote_assignment.canonical_payload()}
                            if quote_assignment is not None
                            else {}
                        ),
                    },
                }
            )
        seed_intents.sort(key=lambda item: (item["symbol"], item["side"], item["intent_id"]))
        quote_assignments.sort(key=lambda item: str(item["parent_intent_id"]))
        daily_trading_context = self._daily_trading_context_carrier(
            binding=binding,
            target_trade_date=selection_evidence.target_trade_date,
            trading_rule_decisions=trading_rule_decisions,
        )
        payload = {
            "schema_version": "execution_plan_v1",
            "strategy_id": binding.strategy_id,
            "portfolio_id": effective_portfolio_id,
            "package_id": runtime_release.package_id,
            "release_id": runtime_release.release_id,
            "release_hash": runtime_release.release_hash,
            "binding_id": binding.binding_id,
            "binding_hash": binding.binding_hash,
            "selection_evidence_id": selection_evidence.evidence_id,
            "selection_evidence_hash": selection_evidence.artifact_hash,
            "target_trade_date": selection_evidence.target_trade_date.isoformat(),
            "execution_policy": {
                "version_id": execution_policy_version_id,
                "sha256": execution_policy_sha256,
                "payload": execution_policy,
            },
            "tail_policy": {
                "version_id": runtime_release.tail_policy_version_id,
                "sha256": runtime_release.tail_policy_sha256,
                "payload": tail_policy,
            },
            "intents": seed_intents,
            "trading_rule_decision_ids": sorted(decision_by_id),
            "trading_rule_decisions": [
                {
                    **decision.canonical_payload(),
                    "decision_id": decision.decision_id,
                    "decision_hash": decision.decision_hash,
                }
                for decision in sorted(trading_rule_decisions, key=lambda item: item.decision_id)
            ],
        }
        if daily_trading_context is not None:
            payload["daily_trading_context"] = daily_trading_context
        if quote_control.explicitly_configured:
            payload["quote_control"] = {
                "binding": quote_control.canonical_payload(),
                "revision": quote_revision.canonical_payload() if quote_revision else None,
                "assignments": quote_assignments,
            }
        plan_hash = canonical_json_sha256(payload)
        plan_id = f"plan_{plan_hash[:16]}"
        plan_intents = [
            ExecutionPlanIntent(
                intent_id=item["intent_id"],
                plan_id=plan_id,
                strategy_id=binding.strategy_id,
                portfolio_id=effective_portfolio_id,
                package_id=runtime_release.package_id,
                release_id=runtime_release.release_id,
                release_hash=runtime_release.release_hash or "",
                binding_id=binding.binding_id,
                binding_hash=binding.binding_hash or "",
                symbol=item["symbol"],
                side=OrderSide(item["side"]),
                target_quantity=item["target_quantity"],
                delta_quantity=item["delta_quantity"],
                order_quantity=item["order_quantity"],
                target_weight=item["target_weight"],
                current_quantity=item["current_quantity"],
                current_available_quantity=item["current_available_quantity"],
                rebalance_reason=item["rebalance_reason"],
                trading_rule_decision_id=item["trading_rule_decision_id"],
                schedule_window=item["schedule_window"],
                price_policy=item["price_policy"],
                risk_context=item["risk_context"],
                metadata=item["metadata"],
            )
            for item in seed_intents
        ]
        return ExecutionPlan(
            plan_id=plan_id,
            strategy_id=binding.strategy_id,
            portfolio_id=effective_portfolio_id,
            package_id=runtime_release.package_id,
            release_id=runtime_release.release_id,
            release_hash=runtime_release.release_hash or "",
            binding_id=binding.binding_id,
            binding_hash=binding.binding_hash or "",
            selection_evidence_id=selection_evidence.evidence_id,
            selection_evidence_hash=selection_evidence.artifact_hash,
            target_trade_date=selection_evidence.target_trade_date,
            execution_policy_version_id=execution_policy_version_id,
            execution_policy_sha256=execution_policy_sha256,
            tail_policy_version_id=runtime_release.tail_policy_version_id,
            tail_policy_sha256=runtime_release.tail_policy_sha256,
            intents=plan_intents,
            trading_rule_decisions=trading_rule_decisions,
            plan_payload_json=payload,
            plan_hash=plan_hash,
        )

    @staticmethod
    def _daily_trading_context_carrier(
        *,
        binding: SimulationReleaseBinding,
        target_trade_date: date,
        trading_rule_decisions: list[TradingRuleDecision],
    ) -> dict[str, Any] | None:
        carriers: dict[str, dict[str, Any]] = {}
        referenced_decisions = 0
        for decision in trading_rule_decisions:
            status = decision.price_limit_rule.get("pre_trade_tradability")
            reference = status.get("daily_trading_context") if isinstance(status, dict) else None
            if reference is None:
                continue
            referenced_decisions += 1
            carrier = reference.get("context") if isinstance(reference, dict) else None
            if not isinstance(reference, dict) or not isinstance(carrier, dict):
                raise RuntimeConfigInvalidError(
                    "LocalSIM trading decision is missing DailyTradingContextV1 evidence",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_MISSING",
                        "binding_id": binding.binding_id,
                        "symbol": decision.symbol,
                        "decision_id": decision.decision_id,
                    },
                )
            try:
                context = parse_daily_trading_context(carrier)
            except Exception as exc:
                raise RuntimeConfigInvalidError(
                    "simulation trading decision carries an invalid daily trading context",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_INVALID",
                        "binding_id": binding.binding_id,
                        "symbol": decision.symbol,
                    },
                ) from exc
            fact = context.symbols.get(decision.symbol)
            common_conflict = (
                context.trade_date != target_trade_date
                or fact is None
                or reference.get("context_id") != context.context_id
                or reference.get("context_hash") != context.context_hash
                or reference.get("symbol_fact") != (fact.canonical_payload() if fact is not None else None)
            )
            version_conflict = False
            if isinstance(context, DailyTradingContextV1):
                version_conflict = (
                    binding.broker_backend is not SimulationBrokerBackend.LOCAL_SIM
                    or reference.get("source") != "market.stk_limit"
                    or reference.get("stk_limit_row_hash") != (fact.stk_limit_row_hash if fact is not None else None)
                )
            elif isinstance(context, DailyTradingContextV2):
                version_conflict = (
                    context.broker_backend is not binding.broker_backend
                    or reference.get("broker_backend") != context.broker_backend.value
                    or reference.get("authority_state") != (fact.authority_state.value if fact is not None else None)
                    or reference.get("limit_authority") != (fact.limit_authority.value if fact is not None else None)
                    or reference.get("source_evidence_hash")
                    != (fact.source_evidence_hash if fact is not None else None)
                )
            else:  # pragma: no cover - parser is an explicit V1/V2 discriminator.
                version_conflict = True
            if common_conflict or version_conflict:
                raise RuntimeConfigInvalidError(
                    "daily trading context does not close over the trading decision",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_CONFLICT",
                        "binding_id": binding.binding_id,
                        "symbol": decision.symbol,
                        "context_id": context.context_id,
                    },
                )
            carriers[context.context_hash] = context.carrier_payload()
        if not trading_rule_decisions or referenced_decisions == 0:
            return None
        if referenced_decisions != len(trading_rule_decisions):
            raise RuntimeConfigInvalidError(
                "LocalSIM execution plan cannot mix frozen and unfrozen trading decisions",
                context={
                    "reason_code": "DAILY_TRADING_CONTEXT_PLAN_PARTIAL_COVERAGE",
                    "binding_id": binding.binding_id,
                    "decision_count": len(trading_rule_decisions),
                    "referenced_decision_count": referenced_decisions,
                },
            )
        if len(carriers) != 1:
            raise RuntimeConfigInvalidError(
                "simulation execution plan requires exactly one daily trading context",
                context={
                    "reason_code": "DAILY_TRADING_CONTEXT_PLAN_IDENTITY_CONFLICT",
                    "binding_id": binding.binding_id,
                    "context_hashes": sorted(carriers),
                },
            )
        return next(iter(carriers.values()))

    @staticmethod
    def _validate_identity(
        *,
        runtime_release: StrategyRuntimeRelease,
        binding: SimulationReleaseBinding,
        selection_evidence: DailySelectionEvidence,
    ) -> None:
        context = {
            "release_id": runtime_release.release_id,
            "binding_id": binding.binding_id,
            "evidence_id": selection_evidence.evidence_id,
        }
        if binding.release_id != runtime_release.release_id or binding.release_hash != runtime_release.release_hash:
            raise InvalidStateTransitionError("simulation binding does not match runtime release", context=context)
        if selection_evidence.package_id != runtime_release.package_id:
            raise InvalidStateTransitionError(
                "selection evidence does not match runtime release package", context=context
            )
        if selection_evidence.release_id and selection_evidence.release_id != runtime_release.release_id:
            raise InvalidStateTransitionError(
                "selection evidence release_id does not match runtime release", context=context
            )
        if selection_evidence.release_hash and selection_evidence.release_hash != runtime_release.release_hash:
            raise InvalidStateTransitionError(
                "selection evidence release_hash does not match runtime release", context=context
            )

    @staticmethod
    def _reject_paper_only_policy(policy: dict[str, Any]) -> None:
        policy_json = _immutable_execution_policy_json(policy)
        algo_code = str(policy_json.get("algo_code") or policy_json.get("policy_version_id") or "").strip().lower()
        if bool(policy_json.get("paper_only")) or algo_code in {"paper_only", "selection_order_builder", "manual"}:
            raise RuntimeConfigInvalidError(
                "ExecutionPlanCompiler only accepts validated execution policies, not paper-only or manual algorithms",
                context={"execution_policy": policy},
            )
