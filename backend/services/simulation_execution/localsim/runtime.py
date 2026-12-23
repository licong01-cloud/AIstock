"""LocalSIM in-process broker matching causal minute bars.

Strategy Engine design 2026-05-08 鎼?.6 (R-Q9 D1/D2/D3). LocalSim is the
default Paper Trading v2 backend. It binds to a single ``portfolio_id`` and
matches OrderIntents against TDX or DB historical minute bars in-process
via the existing ``MinuteExecutionEngine`` + ``OMS`` + ``InMemoryLedger``
stack.

Execution contract:
  - Historical LocalSIM remains synchronous because the authoritative closed
    day is complete at submission time.
  - Same-day TDX LocalSIM is a scheduler-owned durable minute loop. Submit only
    consumes bars after the frozen causality cursor; partial orders remain
    active and are restored on later scheduler ticks.
  - Fill callbacks produced by the current tick are dispatched before that
    tick returns, but callers must not interpret submit return as terminal.

Multi-package binding (R-Q9 D2): each portfolio creates its own
``LocalSimBackend`` instance; instances do not share state, supporting N
parallel portfolios per process.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, date, datetime, time
from decimal import Decimal
from typing import Any, Callable, Iterable, Mapping
from uuid import uuid4

from backend.execution_algos.board_lot import board_lot_rule
from backend.services.simulation_data.minute_provider import (
    SimulationMinuteMarketDataProvider,
)
from backend.services.simulation_data.contracts import (
    LocalSimMarketSnapshotV1,
    LocalSimMarketSnapshotV2,
    MinuteDataSource,
    assert_broker_market_source_match,
    pre_trade_tradability_is_suspended,
)
from backend.services.strategy_package.execution_policy import (
    validate_frozen_execution_policy_snapshot,
)
from backend.services.strategy_package.models import StrategyPackageManifest
from backend.services.trading_core.execution_algo_retirement import (
    require_execution_algo_active,
)
from backend.services.simulation_data.daily_context import parse_daily_trading_context
from backend.services.simulation_execution.localsim.models import (
    LocalSimExecutionRuntimeStatus,
    LocalSimExecutionStateV1,
    LocalSimMarketMarkProvenance,
    LocalSimMarketMarkV1,
)
from backend.services.simulation_data.daily_context import canonical_json_sha256
from backend.services.simulation_data.daily_context import (
    DailyTradingContextV1,
    DailyTradingContextV2,
    DailyTradingSymbolFactV1,
    DailyTradingSymbolFactV2,
    SimulationBrokerBackend,
)
from backend.services.trading_core.errors import (
    BrokerConnectivityError,
    BrokerRejectedError,
    BrokerSubmitError,
    DataUnavailableError,
    ExecutionAlgoError,
    InvalidStateTransitionError,
    RiskRuleError,
    RuntimeConfigInvalidError,
    TradingCoreError,
)
from backend.services.trading_core.execution_algo_capabilities import require_execution_algo_supports_mode
from backend.services.trading_core.ledger import FeeModel, InMemoryLedger
from backend.services.trading_core.minute_execution import MinuteExecutionEngine
from backend.services.trading_core.models import (
    Fill,
    Order,
    OrderEvent,
    OrderEventType,
    OrderIntent,
    OrderSide,
    OrderStatus,
    PositionLot,
)
from backend.services.trading_core.oms import OMS

from backend.services.simulation_execution.broker import (
    BackendId,
    BrokerAccountSnapshot,
    BrokerBackend,
    BrokerBindCapacity,
    CancelAck,
    FillEvent,
    MarketDataChannel,
    MarketDataChannelKind,
    OrderHandle,
    OrderHandleStatus,
    OrderHandleStatusState,
    SubscriptionHandle,
)


_REALTIME_SNAPSHOT_MAX_WORKERS = 16
_MARKET_STATE_NO_FILL_REASONS = frozenset(
    {
        "LIMIT_UP_BUY_BLOCKED",
        "LIMIT_DOWN_SELL_BLOCKED",
        "ZERO_VOLUME",
    }
)


_BACKEND_ID: BackendId = "local_sim"
_BACKEND_VERSION = "1.0.0"

_CHANNEL_KIND_BY_SOURCE: dict[MinuteDataSource, MarketDataChannelKind] = {
    MinuteDataSource.TDX_REALTIME: "in_process_tdx",
    MinuteDataSource.DB_HISTORICAL: "in_process_db",
    MinuteDataSource.DATASET_FILES: "in_process_files",
}


class _OrderRecord:
    """Internal bookkeeping per submitted OrderIntent.

    Realtime LocalSIM keeps the durable execution state active across scheduler
    ticks; historical execution may still resolve synchronously.
    """

    __slots__ = ("handle", "order", "status", "fills", "events", "execution_state")

    def __init__(
        self,
        handle: OrderHandle,
        order: Order,
        status: OrderHandleStatus,
        fills: list[Fill],
        events: list[OrderEvent],
        execution_state: LocalSimExecutionStateV1 | None = None,
    ) -> None:
        self.handle = handle
        self.order = order
        self.status = status
        self.fills = fills
        self.events = events
        self.execution_state = execution_state


class LocalSimBackend(BrokerBackend):
    backend_id: BackendId = _BACKEND_ID
    backend_version: str = _BACKEND_VERSION

    def __init__(
        self,
        *,
        portfolio_id: str,
        initial_cash: float,
        data_source: MinuteDataSource,
        manifest: StrategyPackageManifest | None,
        package_id: str | None = None,
        market_data_provider: Any | None = None,
        oms: OMS | None = None,
        execution_engine: MinuteExecutionEngine | None = None,
        fee_model: FeeModel | None = None,
        execution_policy: Mapping[str, Any] | None = None,
        initial_available_cash: float | None = None,
        initial_positions: Mapping[str, PositionLot] | None = None,
        scheduler_as_of_time: datetime | None = None,
        historical_suspension_provider: Any | None = None,
        frozen_research_inputs: bool = False,
        causal_historical_replay: bool = False,
        manual_buy_blacklist: Iterable[Mapping[str, Any]] | None = None,
    ) -> None:
        if not portfolio_id:
            raise ValueError("portfolio_id is required")
        if initial_cash <= 0:
            raise ValueError("initial_cash must be positive")
        # R-Q9 D3 belt-and-suspenders: even though service.create_portfolio
        # already validated the binding, recheck at backend init so a misuse
        # path that bypasses the service still fails fast.
        assert_broker_market_source_match(self.backend_id, data_source)
        if causal_historical_replay:
            from backend.services.simulation_runtime.localsim_reconstruction_inputs import FrozenHistoricalMarketProvider
            if data_source != MinuteDataSource.DB_HISTORICAL or not isinstance(market_data_provider, FrozenHistoricalMarketProvider):
                raise ValueError("LOCALSIM_CAUSAL_HISTORY_REQUIRES_SEALED_PROVIDER")
        self._causal_historical_replay = causal_historical_replay

        self._portfolio_id = portfolio_id
        self._package_id = package_id or (manifest.package_id if manifest else None)
        if self._package_id is None:
            raise ValueError("LocalSIM requires an explicit package or frozen research scope")
        self._manifest = manifest
        self._execution_policy = self._resolve_execution_policy(
            manifest=manifest,
            execution_policy=execution_policy,
        )
        self._data_source = data_source
        from backend.services.selection_center.runtime_profile import SelectionPhase2Fields

        self._position_controls = SelectionPhase2Fields(manual_buy_blacklist=list(manual_buy_blacklist)) if manual_buy_blacklist is not None else None
        from .timing import ALGO_CODE as timing_algo_code

        timing_selected = self._execution_policy["algo_code"] == timing_algo_code
        if timing_selected:
            from backend.services.position_timing.intraday.contracts import MarketView

            if data_source != MinuteDataSource.DATASET_FILES or not isinstance(market_data_provider, MarketView):
                raise ValueError("LOCALSIM_TIMING_EXPLICIT_FROZEN_MARKET_REQUIRED")
        if frozen_research_inputs:
            from .native_research import FrozenResearchMarketProvider

            if (data_source != MinuteDataSource.DATASET_FILES or timing_selected or manifest is None
                    or not isinstance(market_data_provider, FrozenResearchMarketProvider)
                    or market_data_provider.package_id != self._package_id):
                raise ValueError("LOCALSIM_NATIVE_FROZEN_RESEARCH_SCOPE_INVALID")
            market_data_provider.validate()
        if data_source == MinuteDataSource.DATASET_FILES and not timing_selected and not frozen_research_inputs:
            from backend.services.simulation_data.frozen_file_adapters import FileMinuteMarketDataProvider
            from backend.services.simulation_runtime.localsim_file_inputs import (
                current_file_dataset, historical_suspension_provider as file_suspension_provider,
            )
            dataset = current_file_dataset(required=True)
            market_data_provider = market_data_provider or FileMinuteMarketDataProvider(dataset)
            historical_suspension_provider = historical_suspension_provider or file_suspension_provider(dataset)
        self._market_data_provider = market_data_provider or SimulationMinuteMarketDataProvider()
        from .suspension import LocalSimHistoricalSuspensionProvider

        self._historical_suspension_provider = historical_suspension_provider
        if self._data_source == MinuteDataSource.DB_HISTORICAL and self._historical_suspension_provider is None and isinstance(
            self._market_data_provider, SimulationMinuteMarketDataProvider,
        ):
            self._historical_suspension_provider = LocalSimHistoricalSuspensionProvider(
                conn_factory=self._market_data_provider.conn_factory,
            )
        self._historical_suspension_statuses: dict[str, dict[str, Any]] = {}
        self._oms = oms or OMS()
        self._execution_engine = execution_engine or MinuteExecutionEngine(oms=self._oms)
        self._ledger = InMemoryLedger(
            portfolio_id=portfolio_id,
            initial_cash=initial_cash,
            fee_model=fee_model,
        )
        if initial_available_cash is not None:
            if initial_available_cash < 0:
                raise ValueError("initial_available_cash must be non-negative")
            self._ledger.cash = float(initial_available_cash)
        for symbol, lot in dict(initial_positions or {}).items():
            if lot.portfolio_id != portfolio_id:
                raise ValueError("initial_positions lot portfolio_id must match LocalSim portfolio_id")
            self._ledger.positions[str(symbol)] = lot
        self._records: dict[str, _OrderRecord] = {}  # keyed by handle_id
        self._intent_index: dict[str, str] = {}  # intent_id -> handle_id
        self._subscribers: dict[str, Callable[[FillEvent], None]] = {}
        self._lock = threading.RLock()
        self._closed = False
        self._scheduler_as_of_time = scheduler_as_of_time
        self._eligible_bar_after: datetime | None = None
        self._bound_plan_id: str | None = None
        self._batch_snapshot: dict[str, Any] | None = None
        self._batch_plan_id: str | None = None
        self._deferred_fill_events: list[FillEvent] = []
        self._runtime_run_id: str | None = None
        self._runtime_binding_id: str | None = None
        self._market_snapshot: LocalSimMarketSnapshotV1 | LocalSimMarketSnapshotV2 | None = None
        self._daily_trading_context: DailyTradingContextV1 | DailyTradingContextV2 | None = None
        self._historical_terminalization_plan_id: str | None = None

    # ----- Read accessors used by adapter / tests -----
    def open_timing_execution(self, *, plan: Any, delay_seconds: int, mode: str,
                              run_id: str, binding_id: str, submitted_at: datetime | None = None) -> Any:
        """Opt-in plan execution on this backend's sole OMS/ledger, without I/O."""
        from .timing import ALGO_CODE, TimingExecution

        self._ensure_alive()
        if self._execution_policy["algo_code"] != ALGO_CODE:
            raise ValueError("LOCALSIM_TIMING_POLICY_NOT_SELECTED")
        if self._records or getattr(self, "_timing_execution", None) is not None:
            raise ValueError("LOCALSIM_TIMING_SINGLE_ORDER_SCOPE_REQUIRED")
        execution = TimingExecution(self, plan=plan, market=self._market_data_provider,
                                    delay_seconds=delay_seconds, mode=mode,
                                    run_id=run_id, binding_id=binding_id, submitted_at=submitted_at)
        self._timing_execution = execution
        self._register_timing_execution(execution)
        return execution

    def _register_timing_execution(self, execution: Any) -> None:
        handle = OrderHandle(handle_id="lsh_" + execution.order.order_id,
                             backend_id=self.backend_id, submitted_at=execution.order.created_at,
                             intent_id=execution.order.intent_id)
        execution.handle = handle
        self._records[handle.handle_id] = _OrderRecord(
            handle, execution.order, self._build_status(handle.handle_id, execution.order),
            list(execution.fills), list(execution.events), execution.execution_state,
        )
        self._intent_index[handle.intent_id] = handle.handle_id
        if not hasattr(self, "_timing_executions"):
            self._timing_executions = {}
        self._timing_executions[handle.handle_id] = execution

    def open_timing_portfolio_execution(self, *, plan: Any, market: Any,
                                        delay_seconds: int, run_id: str,
                                        binding_id: str, submitted_at: datetime | None = None,
                                        facade: Any | None = None) -> Any:
        """Explicit offline multi-parent scope on this backend's one account.

        The single-plan study API remains exclusive. This API is for the new
        continuous research consumer; it does not change broker submission or
        select this policy for any existing account.
        """
        from .timing import ALGO_CODE, CLOSED_LOOP_MODE, TimingExecution

        self._ensure_alive()
        if self._execution_policy["algo_code"] != ALGO_CODE:
            raise ValueError("LOCALSIM_TIMING_POLICY_NOT_SELECTED")
        if getattr(self, "_timing_execution", None) is not None:
            raise ValueError("LOCALSIM_TIMING_SINGLE_ORDER_SCOPE_REQUIRED")
        scope = (run_id, binding_id, plan.target_trade_date)
        if getattr(self, "_timing_portfolio_scope", scope) != scope:
            raise ValueError("LOCALSIM_TIMING_PORTFOLIO_SCOPE_CONFLICT")
        executions = getattr(self, "_timing_executions", {})
        conflicting = [e for e in executions.values() if e.facade.plan.plan_id == plan.plan_id]
        human_successor = submitted_at is not None and all(
            e.facade.plan.revision < plan.revision and e.order.status in {
                OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED} for e in conflicting)
        if len(self._records) != len(executions) or conflicting and not human_successor:
            raise ValueError("LOCALSIM_TIMING_PORTFOLIO_PARENT_CONFLICT")
        execution = TimingExecution(self, plan=plan, market=market,
                                    delay_seconds=delay_seconds, mode=CLOSED_LOOP_MODE,
                                    run_id=run_id, binding_id=binding_id,
                                    submitted_at=submitted_at, facade=facade)
        self._timing_portfolio_scope = scope
        self._register_timing_execution(execution)
        return execution

    def _sync_timing_execution(self, execution: Any, fills: list[Fill]) -> None:
        record = self._records[execution.handle.handle_id]
        record.order, record.execution_state = execution.order, execution.execution_state
        record.status = self._build_status(record.handle.handle_id, execution.order)
        record.fills, record.events = list(execution.fills), list(execution.events)
        self._dispatch_record_fills(record, fills)

    @property
    def portfolio_id(self) -> str:
        return self._portfolio_id

    @property
    def package_id(self) -> str:
        return self._package_id

    @property
    def data_source(self) -> MinuteDataSource:
        return self._data_source

    @property
    def scheduler_as_of_time(self) -> datetime | None:
        return self._scheduler_as_of_time

    @property
    def historical_terminalization_plan_id(self) -> str | None:
        """Return the exact plan currently bound to non-economic historical closure."""

        return self._historical_terminalization_plan_id

    def clear_historical_terminalization_scope(self, *, plan_id: str) -> None:
        """Release an exact historical-closure scope after persistence finishes."""

        exact_plan_id = str(plan_id or "").strip()
        with self._lock:
            if not exact_plan_id or self._historical_terminalization_plan_id not in {None, exact_plan_id}:
                raise BrokerSubmitError(
                    "LocalSim historical terminalization scope cannot be cleared by another plan",
                    context={
                        "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_SCOPE_CONFLICT",
                        "plan_id": exact_plan_id or None,
                        "historical_terminalization_plan_id": self._historical_terminalization_plan_id,
                    },
                )
            self._historical_terminalization_plan_id = None

    def _provider_requires_frozen_daily_context(self) -> bool:
        """Distinguish the strict production feed from explicit test doubles.

        The capability belongs to the provider contract.  LocalSIM must not
        depend on a concrete Paper v2 adapter type to enforce production daily
        context semantics.
        """

        return getattr(self._market_data_provider, "requires_frozen_daily_context", False) is True

    def _uses_causal_minute_loop(self) -> bool:
        return self._data_source == MinuteDataSource.TDX_REALTIME or self._causal_historical_replay

    def configure_execution_runtime(self, *, run_id: str, binding_id: str) -> None:
        """Bind the immutable scheduler/run identity used by durable state."""
        run_id = str(run_id or "").strip()
        binding_id = str(binding_id or "").strip()
        if not run_id or not binding_id:
            raise BrokerSubmitError(
                "LocalSim durable execution requires run_id and binding_id",
                context={"reason_code": "LOCALSIM_RUNTIME_SCOPE_MISSING"},
            )
        with self._lock:
            if self._runtime_run_id not in {None, run_id} or self._runtime_binding_id not in {None, binding_id}:
                raise BrokerSubmitError(
                    "LocalSim runtime identity cannot be rebound",
                    context={
                        "reason_code": "LOCALSIM_RUNTIME_SCOPE_IDENTITY_CONFLICT",
                        "current_run_id": self._runtime_run_id,
                        "incoming_run_id": run_id,
                        "current_binding_id": self._runtime_binding_id,
                        "incoming_binding_id": binding_id,
                    },
                )
            self._runtime_run_id = run_id
            self._runtime_binding_id = binding_id

    def restore_execution_state(
        self, *, order: Order, state: LocalSimExecutionStateV1,
        cumulative_notional: Decimal | None = None, charged_fee: Decimal | None = None,
    ) -> OrderHandle:
        """Restore one order without replaying already applied bars."""
        self._ensure_alive()
        with self._lock:
            self._require_runtime_scope()
            if state.run_id != self._runtime_run_id or state.binding_id != self._runtime_binding_id:
                raise BrokerSubmitError(
                    "LocalSim restored state does not match bound runtime identity",
                    context={
                        "reason_code": "LOCALSIM_RESTORE_RUNTIME_IDENTITY_CONFLICT",
                        "state_id": state.state_id,
                        "state_run_id": state.run_id,
                        "bound_run_id": self._runtime_run_id,
                        "state_binding_id": state.binding_id,
                        "bound_binding_id": self._runtime_binding_id,
                    },
                )
            if order.order_id != state.order_id or order.intent_id != state.intent_id:
                raise BrokerSubmitError(
                    "LocalSim restored order does not match durable state",
                    context={
                        "reason_code": "LOCALSIM_RESTORE_ORDER_IDENTITY_CONFLICT",
                        "state_id": state.state_id,
                        "state_order_id": state.order_id,
                        "order_id": order.order_id,
                        "state_intent_id": state.intent_id,
                        "order_intent_id": order.intent_id,
                    },
                )
            order_side = getattr(order.side, "value", order.side)
            state_side = getattr(state.side, "value", state.side)
            order_status = getattr(order.status, "value", order.status)
            if (
                order.portfolio_id != state.portfolio_id
                or order.symbol != state.symbol
                or order_side != state_side
                or order.quantity != state.total_quantity
                or order.filled_quantity != state.filled_quantity
                or order.remaining_quantity != state.remaining_quantity
                or order_status != state.order_status
            ):
                raise BrokerSubmitError(
                    "LocalSim restored order facts do not close over the durable state",
                    context={
                        "reason_code": "LOCALSIM_RESTORE_ORDER_STATE_CONFLICT",
                        "state_id": state.state_id,
                        "order_id": order.order_id,
                        "state_symbol": state.symbol,
                        "order_symbol": order.symbol,
                        "state_total_quantity": state.total_quantity,
                        "order_quantity": order.quantity,
                        "state_filled_quantity": state.filled_quantity,
                        "order_filled_quantity": order.filled_quantity,
                    },
                )
            runtime_algo_code = str(self._execution_policy.get("algo_code") or "").strip().upper()
            state_algo_code = str(state.algo_code or "").strip().upper()
            if not runtime_algo_code or state_algo_code != runtime_algo_code:
                raise BrokerSubmitError(
                    "LocalSim restored state execution policy does not match the frozen runtime policy",
                    context={
                        "reason_code": "LOCALSIM_RESTORE_EXECUTION_POLICY_CONFLICT",
                        "state_id": state.state_id,
                        "order_id": order.order_id,
                        "state_algo_code": state_algo_code or None,
                        "runtime_algo_code": runtime_algo_code or None,
                    },
                )
            if state.intent_id in self._intent_index:
                raise BrokerSubmitError(
                    "LocalSim durable state was restored more than once",
                    context={"reason_code": "LOCALSIM_RESTORE_DUPLICATE_INTENT", "state_id": state.state_id},
                )
            history_required = (
                order.filled_quantity > 0
                and not state.is_terminal
                and self._historical_terminalization_plan_id is None
            )
            if (
                (cumulative_notional is None) != (charged_fee is None)
                or (history_required and cumulative_notional is None)
            ):
                raise BrokerSubmitError(
                    "LocalSim filled order continuation requires actual order fee history",
                    context={"reason_code": "LOCALSIM_RESTORE_ORDER_FEE_HISTORY_MISSING", "order_id": order.order_id},
                )
            if cumulative_notional is not None and charged_fee is not None:
                try:
                    self._ledger.restore_order_fee_state(
                        order_id=order.order_id, symbol=order.symbol, side=order.side,
                        cumulative_notional=cumulative_notional, charged_fee=charged_fee,
                    )
                except ValueError as exc:
                    raise BrokerSubmitError(
                        "LocalSim order fee history is invalid or conflicting",
                        context={"reason_code": "LOCALSIM_RESTORE_ORDER_FEE_HISTORY_INVALID", "order_id": order.order_id},
                    ) from exc
            handle = OrderHandle(
                handle_id=f"lsh_{state.state_id[-32:]}",
                backend_id=self.backend_id,
                submitted_at=state.created_at,
                intent_id=state.intent_id,
            )
            self._records[handle.handle_id] = _OrderRecord(
                handle=handle,
                order=order,
                status=self._build_status(handle.handle_id, order),
                fills=[],
                events=[],
                execution_state=state,
            )
            self._intent_index[state.intent_id] = handle.handle_id
            return handle

    def terminalize_historical_residuals(
        self,
        *,
        plan_id: str,
        orders: Iterable[Order],
        states: Iterable[LocalSimExecutionStateV1],
        residual_classifications: Mapping[str, str],
        as_of_time: datetime,
        cross_day_buy_blocks: Mapping[str, Any] | None = None,
    ) -> tuple[OrderHandle, ...]:
        """Close an exact prior-day durable generation without replaying market data.

        The lifecycle scheduler owns the cross-day decision and proves the
        predecessor economic/projection receipts before calling this method.
        The execution backend remains the sole owner of per-intent state
        transitions.  No order, fill, cash, position or market-data operation
        is performed here; only the still-active durable states advance once
        to an audited residual terminal state.
        """

        self._ensure_alive()
        exact_plan_id = str(plan_id or "").strip()
        if not exact_plan_id or as_of_time.time() < time(15, 0):
            raise BrokerSubmitError(
                "LocalSim historical residual terminalization requires an exact plan after market close",
                context={
                    "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_SCOPE_INVALID",
                    "plan_id": exact_plan_id or None,
                    "as_of_time": as_of_time.isoformat(),
                },
            )
        exact_orders = tuple(orders)
        exact_states = tuple(states)
        orders_by_intent = {order.intent_id: order for order in exact_orders}
        states_by_intent = {state.intent_id: state for state in exact_states}
        expected_intents = set(states_by_intent)
        allowed_classifications = {
            "CAPITAL_RESIDUAL",
            "SCHEDULE_RESIDUAL_AT_HISTORICAL_CLOSE",
        }
        if (
            not exact_states
            or len(orders_by_intent) != len(exact_orders)
            or len(states_by_intent) != len(exact_states)
            or set(orders_by_intent) != expected_intents
            or set(residual_classifications) != {
                state.intent_id for state in exact_states if not state.is_terminal
            }
            or any(value not in allowed_classifications for value in residual_classifications.values())
            or any(
                state.plan_id != exact_plan_id
                or state.trade_date != as_of_time.date()
                or state.run_id != self._runtime_run_id
                or state.binding_id != self._runtime_binding_id
                for state in exact_states
            )
        ):
            raise BrokerSubmitError(
                "LocalSim historical residual inputs do not close over the durable generation",
                context={
                    "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_IDENTITY_CONFLICT",
                    "plan_id": exact_plan_id,
                    "order_intent_ids": sorted(orders_by_intent),
                    "state_intent_ids": sorted(states_by_intent),
                    "classification_intent_ids": sorted(residual_classifications),
                },
            )

        if cross_day_buy_blocks:
            from backend.services.selection_center.runtime_profile import ManualBuyBlacklistEntry

            for symbol, block in cross_day_buy_blocks.items():
                entry = ManualBuyBlacklistEntry.model_validate(block["entry"])
                admission_day = date.fromisoformat(block["admission_trade_date"])
                if (entry.symbol != symbol or admission_day <= as_of_time.date()
                        or entry.effective_from > admission_day.isoformat()
                        or (entry.effective_to and entry.effective_to <= admission_day.isoformat())
                        or not all(block.get(key) for key in ("binding_id", "release_id", "release_hash"))):
                    raise BrokerSubmitError("LocalSim cross-day manual blacklist evidence is invalid",
                                            context={"reason_code": "LOCALSIM_BLACKLIST_BINDING_CONFLICT"})

        with self._lock:
            if self._batch_snapshot is not None or self._bound_plan_id not in {None, exact_plan_id}:
                raise BrokerSubmitError(
                    "LocalSim historical residual terminalization conflicts with an active runtime scope",
                    context={
                        "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_RUNTIME_CONFLICT",
                        "plan_id": exact_plan_id,
                        "bound_plan_id": self._bound_plan_id,
                        "active_batch_plan_id": self._batch_plan_id,
                    },
                )
            # Rebuild the non-economic in-process records from the exact durable
            # predecessor on every attempt.  This keeps a retry idempotent if a
            # later persistence/projection step failed after this transition.
            self._records = {}
            self._intent_index = {}
            self._bound_plan_id = exact_plan_id
            self._scheduler_as_of_time = as_of_time
            self._historical_terminalization_plan_id = exact_plan_id
            handles: list[OrderHandle] = []
            for intent_id in sorted(expected_intents):
                order = orders_by_intent[intent_id]
                state = states_by_intent[intent_id]
                handle = self.restore_execution_state(order=order, state=state)
                record = self._records[handle.handle_id]
                if not state.is_terminal:
                    block = (cross_day_buy_blocks or {}).get(state.symbol) if state.side == OrderSide.BUY else None
                    sequence = state.sequence + 1
                    payload = state.model_dump(mode="python")
                    payload.update(
                        {
                            "runtime_status": LocalSimExecutionRuntimeStatus.EXPIRED_WITH_RESIDUAL,
                            "terminal_reason": "MANUAL_BUY_BLACKLIST_ACTIVE" if block else "HISTORICAL_MARKET_SESSION_CLOSED_WITH_REMAINING_QUANTITY",
                            "residual_classification": residual_classifications[intent_id],
                            "waiting_reason_code": None,
                            "waiting_context": {"cross_day_buy_block": block,
                                                "prior_session_reason": "HISTORICAL_MARKET_SESSION_CLOSED_WITH_REMAINING_QUANTITY"} if block else None,
                            "sequence": sequence,
                            "idempotency_key": canonical_json_sha256(
                                [
                                    "localsim_state_transition_v1",
                                    state.state_id,
                                    sequence,
                                    "HISTORICAL_EXPIRED_WITH_RESIDUAL",
                                    residual_classifications[intent_id],
                                    *([block] if block else []),
                                ]
                            ),
                            "state_hash": "",
                            "updated_at": datetime.now(UTC),
                        }
                    )
                    record.execution_state = LocalSimExecutionStateV1.model_validate(payload)
                handles.append(handle)
            return tuple(handles)

    def advance_realtime_execution(self, *, as_of_time: datetime) -> tuple[OrderHandle, ...]:
        """Apply each newly observed causal minute exactly once to restored states."""
        self._ensure_alive()
        if not self._uses_causal_minute_loop():
            raise BrokerSubmitError(
                "incremental LocalSim advancement is only valid for TDX realtime",
                context={"reason_code": "LOCALSIM_INCREMENTAL_SOURCE_INVALID", "source": self._data_source.value},
            )
        self._scheduler_as_of_time = as_of_time
        self._require_runtime_scope()
        plan_id = self._bound_plan_id
        if plan_id is None:
            raise BrokerSubmitError(
                "LocalSim realtime advancement is missing the bound execution plan",
                context={"reason_code": "LOCALSIM_CAUSALITY_SCOPE_MISSING"},
            )
        with self._lock:
            active_records = tuple(
                record
                for record in self._records.values()
                if record.execution_state is not None and not record.execution_state.is_terminal
            )
        blocks = self._position_controls.manual_buy_blocks(as_of_time.date()) if self._position_controls else {}
        blocked_handles = {record.handle.handle_id: blocks[record.order.symbol] for record in active_records
                           if record.order.side == OrderSide.BUY and record.order.symbol in blocks}
        active_records = tuple(record for record in active_records if record.handle.handle_id not in blocked_handles)
        trade_dates = {record.execution_state.trade_date for record in active_records}
        if len(trade_dates) > 1:
            raise BrokerSubmitError(
                "LocalSim active execution states span multiple trade dates",
                context={
                    "reason_code": "LOCALSIM_ACTIVE_TRADE_DATE_CONFLICT",
                    "trade_dates": sorted(item.isoformat() for item in trade_dates),
                    "plan_id": plan_id,
                },
            )
        if active_records:
            self._prepare_realtime_market_snapshot(
                symbols={
                    *(record.order.symbol for record in active_records),
                    *self._ledger.positions,
                },
                trade_date=next(iter(trade_dates)),
                as_of_time=as_of_time,
            )
        self.begin_plan_submission(plan_id=plan_id)
        try:
            with self._lock:
                self._ledger.fills = []
                self._ledger.cash_entries = []
                ordered_records = sorted(
                    self._records.values(),
                    key=lambda item: item.order.side != OrderSide.SELL,
                )
                for record in ordered_records:
                    record.fills = []
                    record.events = []
                handles: list[OrderHandle] = []
                for record in ordered_records:
                    state = record.execution_state
                    if state is None:
                        raise BrokerSubmitError(
                            "realtime LocalSim order is missing durable execution state",
                            context={
                                "reason_code": "LOCALSIM_DURABLE_STATE_MISSING",
                                "order_id": record.order.order_id,
                                "intent_id": record.order.intent_id,
                            },
                        )
                    if state.is_terminal:
                        handles.append(record.handle)
                        continue
                    if record.handle.handle_id in blocked_handles:
                        self.cancel(record.handle, reason_code="MANUAL_BUY_BLACKLIST_ACTIVE",
                                    reason_context={"entry": blocked_handles[record.handle.handle_id],
                                                    "admission_trade_date": as_of_time.date().isoformat()})
                        handles.append(record.handle)
                        continue
                    try:
                        market_input = self._load_realtime_market_input(
                            symbol=record.order.symbol,
                            trade_date=state.trade_date,
                            as_of_time=as_of_time,
                        )
                        self._validate_replayed_cursor_bar(state=state, observed_bars=market_input.minute_bars)
                    except BrokerConnectivityError as exc:
                        error_context = dict(getattr(exc, "context", None) or {})
                        reason_code = str(
                            error_context.get("reason_code") or "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE"
                        )
                        if self._market_data_failure_is_terminal(exc):
                            rejected_order, rejected_event = self._oms.reject_order(
                                record.order,
                                reason_code,
                            )
                            record.order = rejected_order
                            record.events = [rejected_event]
                            record.status = self._build_status(record.handle.handle_id, rejected_order)
                            record.execution_state = self._terminal_market_data_state(
                                state=state,
                                reason_code=reason_code,
                                context=error_context,
                                order_status=rejected_order.status.value,
                            )
                        else:
                            record.execution_state = self._waiting_execution_state(
                                state=state,
                                runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_DATA,
                                reason_code=reason_code,
                                context=error_context,
                            )
                        handles.append(record.handle)
                        continue
                    cursor = state.last_processed_bar_time or state.causality_cursor
                    new_bars = [
                        bar
                        for bar in market_input.minute_bars
                        if self._naive_for_compare(bar.bar_time) > self._naive_for_compare(cursor)
                    ]
                    if new_bars:
                        final_order, engine_state, fills, events = self._execution_engine.execute_order_incremental(
                            order=record.order,
                            execution_state=state,
                            new_bars=new_bars,
                            algo_code=str(self._execution_policy["algo_code"]),
                            algo_config=dict(self._execution_policy.get("algo_config") or {}),
                            market_context=self._incremental_market_context(
                                market_input.market_context,
                                observed_until=as_of_time,
                                causal_bar_count=len(new_bars),
                            ),
                        )
                        final_order, engine_state, fills, events, capital_wait = self._fit_buy_fills_to_available_cash(
                            order_before=record.order,
                            engine_state=engine_state,
                            final_order=final_order,
                            fills=fills,
                            events=events,
                        )
                        market_state_wait = self._market_state_wait_from_events(events=events, bars=new_bars)
                        runtime_wait = self._resolve_execution_wait(
                            capital_wait=capital_wait,
                            market_state_wait=market_state_wait,
                        )
                        if capital_wait is not None and not fills:
                            record.order = final_order
                            record.status = self._build_status(record.handle.handle_id, final_order)
                            record.execution_state = self._waiting_execution_state(
                                state=state,
                                runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_CAPITAL,
                                reason_code="LOCALSIM_WAITING_FOR_SELL_PROCEEDS",
                                context=capital_wait,
                            )
                        else:
                            self._apply_incremental_effects(
                                record=record, final_order=final_order, fills=fills, events=events
                            )
                            record.execution_state = self._next_execution_state(
                                previous=state,
                                engine_state=engine_state,
                                order=final_order,
                                bars=new_bars,
                                fill_count=len(fills),
                                runtime_status_override=runtime_wait[0],
                                waiting_reason_code=runtime_wait[1],
                                waiting_context=runtime_wait[2],
                            )
                    elif (
                        not market_input.minute_bars
                        and as_of_time.time() < time(15, 0)
                        and self._realtime_market_is_suspended(
                            market_context=market_input.market_context,
                            symbol=record.order.symbol,
                            trade_date=state.trade_date,
                        )
                    ):
                        record.execution_state = self._waiting_execution_state(
                            state=record.execution_state,
                            runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_STATE,
                            reason_code="LOCALSIM_SUSPENDED_NO_BAR",
                            context={
                                "symbol": record.order.symbol,
                                "trade_date": state.trade_date.isoformat(),
                                "observed_until": as_of_time.isoformat(),
                                "suspend_status": dict(market_input.market_context["suspend_status"]),
                            },
                        )
                    record.execution_state = self._expire_residual_after_complete_close(
                        state=record.execution_state,
                        observed_bars=market_input.minute_bars,
                        market_context=market_input.market_context,
                        as_of_time=as_of_time,
                        increment_sequence=not bool(new_bars),
                    )
                    handles.append(record.handle)
        except Exception:
            self.rollback_plan_submission(plan_id=plan_id)
            raise
        self.commit_plan_submission(plan_id=plan_id)
        return tuple(handles)

    # ----- BrokerBackend Protocol -----
    def bind_execution_plan(self, *, plan: Any, as_of_time: datetime) -> None:
        """Bind the immutable scheduler cursor used to prevent look-ahead fills."""
        if not self._uses_causal_minute_loop():
            from .suspension import REFERENCE_KEY, SUSPENSION_KEY, validate_suspension_fact, validate_suspension_reference

            statuses = {}
            for decision in getattr(plan, "trading_rule_decisions", ()):
                status = decision.price_limit_rule.get("pre_trade_tradability")
                if isinstance(status, dict) and REFERENCE_KEY in status:
                    validate_suspension_reference(status[REFERENCE_KEY], symbol=decision.symbol,
                                                  trade_date=plan.target_trade_date)
                if isinstance(status, dict) and SUSPENSION_KEY in status:
                    validate_suspension_fact(status[SUSPENSION_KEY], symbol=decision.symbol,
                                             trade_date=plan.target_trade_date)
                if isinstance(status, dict):
                    statuses[decision.symbol] = deepcopy(status)
            self._historical_suspension_statuses = statuses
            if (self._data_source in {MinuteDataSource.DB_HISTORICAL, MinuteDataSource.DATASET_FILES}
                    and isinstance(self._market_data_provider, SimulationMinuteMarketDataProvider)):
                symbols = set(self._ledger.positions)
                symbols.update(intent.symbol for intent in getattr(plan, "intents", ()))
                self._market_data_provider.prepare_historical_day(
                    trade_date=plan.target_trade_date, source=self._data_source, symbols=tuple(sorted(symbols)),
                )
            return
        payload = getattr(plan, "plan_payload_json", {}).get("local_sim_execution_causality")
        if not isinstance(payload, dict) or not payload.get("eligible_bar_after"):
            raise BrokerSubmitError(
                "LocalSim realtime execution plan is missing causality evidence",
                context={"plan_id": getattr(plan, "plan_id", None)},
            )
        try:
            cursor = datetime.fromisoformat(str(payload["eligible_bar_after"]))
        except ValueError as exc:
            raise BrokerSubmitError(
                "LocalSim realtime execution plan has an invalid causality cursor",
                context={
                    "plan_id": getattr(plan, "plan_id", None),
                    "eligible_bar_after": payload.get("eligible_bar_after"),
                },
            ) from exc
        target_trade_date = getattr(plan, "target_trade_date", None)
        if target_trade_date is None or as_of_time.date() != target_trade_date or cursor.date() != target_trade_date:
            raise BrokerSubmitError(
                "LocalSim realtime causality times must match the execution trade date",
                context={
                    "plan_id": getattr(plan, "plan_id", None),
                    "target_trade_date": str(target_trade_date),
                    "as_of_time": as_of_time.isoformat(),
                    "eligible_bar_after": cursor.isoformat(),
                },
            )
        plan_payload = getattr(plan, "plan_payload_json", {})
        raw_daily_context = plan_payload.get("daily_trading_context") if isinstance(plan_payload, dict) else None
        if not isinstance(raw_daily_context, dict):
            if not self._provider_requires_frozen_daily_context():
                # Untyped, DB-free broker test doubles predate the persisted
                # plan contract. Runtime ExecutionPlan objects never enter
                # this compatibility branch.
                self._bound_plan_id = str(getattr(plan, "plan_id"))
                self._scheduler_as_of_time = as_of_time
                self._eligible_bar_after = cursor
                symbols = {
                    str(getattr(intent, "symbol", "") or "").strip()
                    for intent in tuple(getattr(plan, "intents", ()) or ())
                }
                symbols.update(self._ledger.positions)
                self._prepare_realtime_market_snapshot(
                    symbols=symbols,
                    trade_date=getattr(plan, "target_trade_date"),
                    as_of_time=as_of_time,
                )
                return
            raise BrokerSubmitError(
                "LocalSim realtime execution plan is missing its daily trading context",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_MISSING",
                    "plan_id": getattr(plan, "plan_id", None),
                },
            )
        try:
            daily_context = parse_daily_trading_context(raw_daily_context)
        except Exception as exc:
            raise BrokerSubmitError(
                "LocalSim realtime execution plan has an invalid daily trading context",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_INVALID",
                    "plan_id": getattr(plan, "plan_id", None),
                },
            ) from exc
        if (
            isinstance(daily_context, DailyTradingContextV2)
            and daily_context.broker_backend is not SimulationBrokerBackend.LOCAL_SIM
        ):
            raise BrokerSubmitError(
                "LocalSim realtime execution plan carries a cross-broker daily trading context",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_BROKER_CONFLICT",
                    "plan_id": getattr(plan, "plan_id", None),
                    "broker_backend": daily_context.broker_backend.value,
                },
            )
        if daily_context.trade_date != target_trade_date:
            raise BrokerSubmitError(
                "LocalSim daily trading context trade_date conflicts with the execution plan",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_IDENTITY_CONFLICT",
                    "plan_id": getattr(plan, "plan_id", None),
                    "target_trade_date": str(target_trade_date),
                    "context_trade_date": daily_context.trade_date.isoformat(),
                },
            )
        self._bound_plan_id = str(getattr(plan, "plan_id"))
        self._scheduler_as_of_time = as_of_time
        self._eligible_bar_after = cursor
        symbols = {
            str(getattr(intent, "symbol", "") or "").strip() for intent in tuple(getattr(plan, "intents", ()) or ())
        }
        symbols.update(self._ledger.positions)
        missing_context_symbols = sorted(symbols - set(daily_context.symbols))
        if missing_context_symbols:
            raise BrokerSubmitError(
                "LocalSim daily trading context does not cover the runtime symbol set",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_SYMBOL_MISSING",
                    "plan_id": getattr(plan, "plan_id", None),
                    "context_id": daily_context.context_id,
                    "missing_symbols": missing_context_symbols,
                },
            )
        self._daily_trading_context = daily_context
        self._prepare_realtime_market_snapshot(
            symbols=symbols,
            trade_date=getattr(plan, "target_trade_date"),
            as_of_time=as_of_time,
        )

    def begin_plan_submission(self, *, plan_id: str) -> None:
        with self._lock:
            if self._batch_snapshot is not None:
                raise BrokerSubmitError(
                    "LocalSim plan submission transaction is already active",
                    context={"active_plan_id": self._batch_plan_id, "plan_id": plan_id},
                )
            self._batch_snapshot = self._snapshot_mutable_state()
            self._batch_plan_id = plan_id
            self._deferred_fill_events = []

    def commit_plan_submission(self, *, plan_id: str) -> None:
        with self._lock:
            self._require_active_batch(plan_id)
            events = list(self._deferred_fill_events)
            self._batch_snapshot = None
            self._batch_plan_id = None
            self._deferred_fill_events = []
        for event in events:
            self._dispatch_fill(event)

    def rollback_plan_submission(self, *, plan_id: str) -> None:
        with self._lock:
            self._require_active_batch(plan_id)
            snapshot = self._batch_snapshot
            assert snapshot is not None
            self._restore_mutable_state(snapshot)
            self._batch_snapshot = None
            self._batch_plan_id = None
            self._deferred_fill_events = []

    def submit_order_intent(self, intent: OrderIntent) -> OrderHandle:
        self._ensure_alive()
        from .timing import ALGO_CODE

        if self._execution_policy["algo_code"] == ALGO_CODE:
            raise BrokerSubmitError("LocalSIM timing requires an explicit plan and execution clock",
                                    context={"reason_code": "LOCALSIM_TIMING_PLAN_REQUIRED"})
        if intent.portfolio_id != self._portfolio_id:
            raise BrokerSubmitError(
                "OrderIntent.portfolio_id does not match LocalSim binding",
                context={
                    "intent_id": intent.intent_id,
                    "intent_portfolio_id": intent.portfolio_id,
                    "backend_portfolio_id": self._portfolio_id,
                },
            )
        if intent.package_id != self._package_id:
            raise BrokerSubmitError(
                "OrderIntent.package_id does not match LocalSim binding",
                context={
                    "intent_id": intent.intent_id,
                    "intent_package_id": intent.package_id,
                    "backend_package_id": self._package_id,
                },
            )
        if self._position_controls is not None and intent.side == OrderSide.BUY:
            blocks = self._position_controls.manual_buy_blocks(intent.target_trade_date)
            if intent.symbol in blocks:
                raise BrokerSubmitError("LocalSim BUY is blocked by the frozen manual blacklist",
                                        context={"reason_code": "MANUAL_BUY_BLACKLIST_ACTIVE", "entry": blocks[intent.symbol]})
        with self._lock:
            if intent.intent_id in self._intent_index:
                raise BrokerSubmitError(
                    "OrderIntent already submitted to this LocalSim instance",
                    context={"intent_id": intent.intent_id},
                )

            historical_suspended = False
            if self._data_source in {MinuteDataSource.DB_HISTORICAL, MinuteDataSource.DATASET_FILES} and not self._causal_historical_replay:
                status = self._historical_suspension_statuses.get(intent.symbol)
                if status is None and self._historical_suspension_provider is not None:
                    status = self._historical_suspension_provider.load_statuses(
                        symbols=[intent.symbol], trade_date=intent.target_trade_date,
                    ).get(intent.symbol)
                historical_suspended = pre_trade_tradability_is_suspended(status, symbol=intent.symbol)
                if historical_suspended:
                    from .suspension import SUSPENSION_KEY, validate_suspension_fact

                    validate_suspension_fact((status or {}).get(SUSPENSION_KEY, {}), symbol=intent.symbol,
                                             trade_date=intent.target_trade_date)
            market_input = None
            market_data_error: BrokerConnectivityError | None = None
            try:
                if self._uses_causal_minute_loop():
                    self._require_runtime_scope()
                    if self._eligible_bar_after is None or self._scheduler_as_of_time is None:
                        raise DataUnavailableError(
                            "LocalSim realtime execution is missing bound plan causality",
                            context={"reason_code": "LOCALSIM_CAUSALITY_SCOPE_MISSING", "intent_id": intent.intent_id},
                        )
                    market_input = self._load_realtime_market_input(
                        symbol=intent.symbol,
                        trade_date=intent.target_trade_date,
                        as_of_time=self._scheduler_as_of_time,
                    )
                    cursor_cmp = self._naive_for_compare(self._eligible_bar_after)
                    causal_bars = [
                        bar for bar in market_input.minute_bars if self._naive_for_compare(bar.bar_time) > cursor_cmp
                    ]
                    market_input = replace(
                        market_input,
                        minute_bars=causal_bars,
                        market_context=self._incremental_market_context(
                            market_input.market_context,
                            observed_until=self._scheduler_as_of_time,
                            causal_bar_count=len(causal_bars),
                        ),
                    )
                elif not historical_suspended:
                    market_input = self._market_data_provider.load_symbol_input(
                        symbol=intent.symbol,
                        trade_date=intent.target_trade_date,
                        source=self._data_source,
                        min_bars=1,
                    )
            except BrokerConnectivityError as exc:
                if not self._uses_causal_minute_loop():
                    raise
                market_data_error = exc
            except DataUnavailableError as exc:
                # Missing minute bars / pre_close / suspend 閳?treat as a
                # connectivity-class fault: the data layer the broker depends
                # on is unavailable, not an order-shape problem.
                raise BrokerConnectivityError(
                    "LocalSim could not load minute market data",
                    context={
                        "intent_id": intent.intent_id,
                        "symbol": intent.symbol,
                        "trade_date": intent.target_trade_date.isoformat(),
                        "source": self._data_source.value,
                        "cause": exc.message,
                    },
                ) from exc

            order = self._oms.create_order(intent)
            execution_state: LocalSimExecutionStateV1 | None = None
            try:
                if self._uses_causal_minute_loop():
                    execution_state = self._new_execution_state(intent=intent, order=order)
                    if market_data_error is not None:
                        error_context = dict(getattr(market_data_error, "context", None) or {})
                        reason_code = str(
                            error_context.get("reason_code") or "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE"
                        )
                        if self._market_data_failure_is_terminal(market_data_error):
                            final_order, terminal_event = self._oms.reject_order(order, reason_code)
                            execution_state = self._terminal_market_data_state(
                                state=execution_state,
                                reason_code=reason_code,
                                context=error_context,
                                order_status=final_order.status.value,
                            )
                            fills, events = [], [terminal_event]
                        else:
                            execution_state = self._waiting_execution_state(
                                state=execution_state,
                                runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_DATA,
                                reason_code=reason_code,
                                context=error_context,
                            )
                            final_order, fills, events = order, [], []
                    elif market_input is not None and market_input.minute_bars:
                        final_order, engine_state, fills, events = self._execution_engine.execute_order_incremental(
                            order=order,
                            execution_state=execution_state,
                            new_bars=list(market_input.minute_bars),
                            algo_code=str(self._execution_policy["algo_code"]),
                            algo_config=dict(self._execution_policy.get("algo_config") or {}),
                            market_context=market_input.market_context,
                        )
                        final_order, engine_state, fills, events, capital_wait = self._fit_buy_fills_to_available_cash(
                            order_before=order,
                            engine_state=engine_state,
                            final_order=final_order,
                            fills=fills,
                            events=events,
                        )
                        market_state_wait = self._market_state_wait_from_events(
                            events=events,
                            bars=list(market_input.minute_bars),
                        )
                        runtime_wait = self._resolve_execution_wait(
                            capital_wait=capital_wait,
                            market_state_wait=market_state_wait,
                        )
                        if capital_wait is not None and not fills:
                            execution_state = self._waiting_execution_state(
                                state=execution_state,
                                runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_CAPITAL,
                                reason_code="LOCALSIM_WAITING_FOR_SELL_PROCEEDS",
                                context=capital_wait,
                            )
                        else:
                            execution_state = self._next_execution_state(
                                previous=execution_state,
                                engine_state=engine_state,
                                order=final_order,
                                bars=list(market_input.minute_bars),
                                fill_count=len(fills),
                                runtime_status_override=runtime_wait[0],
                                waiting_reason_code=runtime_wait[1],
                                waiting_context=runtime_wait[2],
                            )
                    else:
                        final_order, fills, events = order, [], []
                        if (
                            market_input is not None
                            and self._scheduler_as_of_time.time() < time(15, 0)
                            and self._realtime_market_is_suspended(
                                market_context=market_input.market_context,
                                symbol=intent.symbol,
                                trade_date=intent.target_trade_date,
                            )
                        ):
                            execution_state = self._waiting_execution_state(
                                state=execution_state,
                                runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_STATE,
                                reason_code="LOCALSIM_SUSPENDED_NO_BAR",
                                context={
                                    "symbol": intent.symbol,
                                    "trade_date": intent.target_trade_date.isoformat(),
                                    "observed_until": self._scheduler_as_of_time.isoformat(),
                                    "suspend_status": dict(market_input.market_context["suspend_status"]),
                                },
                            )
                    if market_input is not None:
                        execution_state = self._expire_residual_after_complete_close(
                            state=execution_state,
                            observed_bars=market_input.minute_bars,
                            market_context=market_input.market_context,
                            as_of_time=self._scheduler_as_of_time,
                            increment_sequence=not bool(market_input.minute_bars),
                        )
                elif historical_suspended:
                    final_order, event = self._oms.reject_order(order, "SUSPENDED_BY_SUSPEND_D")
                    fills, events = [], [event]
                else:
                    final_order, fills, events = self._execution_engine.execute_order(
                        order=order,
                        minute_bars=market_input.minute_bars,
                        algo_code=str(self._execution_policy["algo_code"]),
                        algo_config=dict(self._execution_policy.get("algo_config") or {}),
                        market_context=market_input.market_context,
                        allow_partial_fill=bool(
                            (self._execution_policy.get("algo_config") or {}).get("allow_partial_fill", True)
                        ),
                    )
                    final_order, _, fills, events, _ = self._fit_buy_fills_to_available_cash(
                        order_before=order,
                        engine_state=None,
                        final_order=final_order,
                        fills=fills,
                        events=events,
                    )
            except (ExecutionAlgoError, RiskRuleError, InvalidStateTransitionError) as exc:
                # Backend rejected 閳?distinct from connectivity (data fine,
                # order semantics violated).
                rejection_handle = OrderHandle(
                    handle_id=f"lsh_{uuid4().hex}",
                    backend_id=self.backend_id,
                    submitted_at=datetime.now(UTC),
                    intent_id=intent.intent_id,
                )
                rejection_status = OrderHandleStatus(
                    handle_id=rejection_handle.handle_id,
                    state="rejected",
                    filled_quantity=0,
                    avg_fill_price=None,
                    last_event_at=datetime.now(UTC),
                    rejection_reason=exc.message,
                )
                self._records[rejection_handle.handle_id] = _OrderRecord(
                    handle=rejection_handle,
                    order=order,
                    status=rejection_status,
                    fills=[],
                    events=[],
                )
                self._intent_index[intent.intent_id] = rejection_handle.handle_id
                raise BrokerRejectedError(
                    "LocalSim backend rejected the order",
                    context={
                        "intent_id": intent.intent_id,
                        "handle_id": rejection_handle.handle_id,
                        "symbol": intent.symbol,
                        "side": intent.side.value,
                        "quantity": intent.quantity,
                        "cause": exc.message,
                        "cause_code": exc.error_code,
                        "cause_context": dict(exc.context or {}),
                    },
                ) from exc

            ledger_snapshot = self._snapshot_ledger_state()
            try:
                for fill in fills:
                    self._ledger.apply_fill(fill)
            except Exception as exc:
                self._restore_ledger_state(ledger_snapshot)
                if not isinstance(exc, (RiskRuleError, TradingCoreError)):
                    raise
                # Ledger refused (e.g. insufficient cash). Order matched at
                # the algo layer but the simulated account cannot absorb it.
                rejection_handle = OrderHandle(
                    handle_id=f"lsh_{uuid4().hex}",
                    backend_id=self.backend_id,
                    submitted_at=datetime.now(UTC),
                    intent_id=intent.intent_id,
                )
                rejection_status = OrderHandleStatus(
                    handle_id=rejection_handle.handle_id,
                    state="rejected",
                    filled_quantity=0,
                    avg_fill_price=None,
                    last_event_at=datetime.now(UTC),
                    rejection_reason=getattr(exc, "message", str(exc)),
                )
                self._records[rejection_handle.handle_id] = _OrderRecord(
                    handle=rejection_handle,
                    order=order,
                    status=rejection_status,
                    fills=[],
                    events=[],
                )
                self._intent_index[intent.intent_id] = rejection_handle.handle_id
                raise BrokerRejectedError(
                    "LocalSim ledger rejected the order",
                    context={
                        "intent_id": intent.intent_id,
                        "handle_id": rejection_handle.handle_id,
                        "cause": getattr(exc, "message", str(exc)),
                        "cause_code": getattr(exc, "error_code", "UNKNOWN"),
                    },
                ) from exc

            handle = OrderHandle(
                handle_id=f"lsh_{uuid4().hex}",
                backend_id=self.backend_id,
                submitted_at=datetime.now(UTC),
                intent_id=intent.intent_id,
            )
            status = self._build_status(handle.handle_id, final_order)
            self._records[handle.handle_id] = _OrderRecord(
                handle=handle,
                order=final_order,
                status=status,
                fills=list(fills),
                events=list(events),
                execution_state=execution_state,
            )
            self._intent_index[intent.intent_id] = handle.handle_id

        # Synchronous fan-out to subscribers (inside the same submit call).
        for fill in fills:
            event = FillEvent(
                handle_id=handle.handle_id,
                intent_id=intent.intent_id,
                fill_quantity=fill.quantity,
                fill_price=Decimal(repr(fill.price)),
                fill_ts=fill.trade_time,
                venue=self.backend_id,
            )
            if self._batch_snapshot is not None:
                self._deferred_fill_events.append(event)
            else:
                self._dispatch_fill(event)
        return handle

    def cancel(self, handle: OrderHandle, *, reason_code: str = "USER_CANCELLED",
               reason_context: Mapping[str, Any] | None = None) -> CancelAck:
        self._ensure_alive()
        with self._lock:
            timing = getattr(self, "_timing_executions", {}).get(handle.handle_id)
            if timing is not None:
                accepted = timing.order.status not in {OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED}
                if accepted:
                    timing.cancel(reason_code)
                return CancelAck(handle_id=handle.handle_id, accepted=accepted,
                                 reason="user_cancel" if accepted else "order already terminal")
            record = self._records.get(handle.handle_id)
            if record is None:
                raise BrokerSubmitError(
                    "unknown OrderHandle",
                    context={"handle_id": handle.handle_id},
                )
            if record.status.state in {"filled", "rejected", "cancelled"}:
                return CancelAck(
                    handle_id=handle.handle_id,
                    accepted=False,
                    reason=f"order already in terminal state {record.status.state}",
                )
            # Synchronous matching means the only non-terminal state is
            # ``partial_filled``. Cancel the OMS order and update status.
            try:
                cancelled_order, event = self._oms.cancel_order(record.order, "user_cancel" if reason_code == "USER_CANCELLED" else reason_code)
            except InvalidStateTransitionError as exc:
                raise BrokerSubmitError(
                    "OMS rejected cancel",
                    context={
                        "handle_id": handle.handle_id,
                        "cause": exc.message,
                    },
                ) from exc
            record.order = cancelled_order
            record.events.append(event)
            record.status = OrderHandleStatus(
                handle_id=handle.handle_id,
                state="cancelled",
                filled_quantity=cancelled_order.filled_quantity,
                avg_fill_price=(
                    Decimal(repr(cancelled_order.avg_fill_price))
                    if cancelled_order.avg_fill_price is not None
                    else None
                ),
                last_event_at=datetime.now(UTC),
                rejection_reason=None,
            )
            if record.execution_state is not None:
                state = record.execution_state
                payload = state.model_dump(mode="python")
                sequence = state.sequence + 1
                payload.update(
                    {
                        "order_status": cancelled_order.status.value,
                        "runtime_status": LocalSimExecutionRuntimeStatus.CANCELLED,
                        "terminal_reason": reason_code,
                        **({"waiting_reason_code": None, "waiting_context": dict(reason_context)} if reason_context else {}),
                        "sequence": sequence,
                        "idempotency_key": canonical_json_sha256(
                            ["localsim_state_transition_v1", state.state_id, sequence, "CANCELLED",
                             *([reason_code, reason_context] if reason_code != "USER_CANCELLED" else [])]
                        ),
                        "state_hash": "",
                        "updated_at": datetime.now(UTC),
                    }
                )
                record.execution_state = LocalSimExecutionStateV1.model_validate(payload)
            return CancelAck(
                handle_id=handle.handle_id,
                accepted=True,
                reason="user_cancel" if reason_code == "USER_CANCELLED" else reason_code,
            )

    def query_status(self, handle: OrderHandle) -> OrderHandleStatus:
        self._ensure_alive()
        with self._lock:
            record = self._records.get(handle.handle_id)
            if record is None:
                raise BrokerSubmitError(
                    "unknown OrderHandle",
                    context={"handle_id": handle.handle_id},
                )
            return record.status

    def subscribe_fill_callback(self, cb: Callable[[FillEvent], None]) -> SubscriptionHandle:
        self._ensure_alive()
        sub_id = f"lsub_{uuid4().hex}"
        with self._lock:
            self._subscribers[sub_id] = cb
        return SubscriptionHandle(subscription_id=sub_id, backend_id=self.backend_id)

    def unsubscribe_fill_callback(self, handle: SubscriptionHandle) -> None:
        with self._lock:
            self._subscribers.pop(handle.subscription_id, None)

    def query_account(self) -> BrokerAccountSnapshot:
        self._ensure_alive()
        with self._lock:
            cash = Decimal(repr(self._ledger.cash))
            # NAV here = cash + cost-basis position value. LocalSim cannot
            # mark-to-market without a price feed; the adapter calls
            # ledger.account_snapshot(prices=...) with explicit prices for the
            # full mtm view. query_account() is a backend-level summary.
            position_cost = sum(
                (Decimal(repr(lot.avg_cost)) * lot.quantity for lot in self._ledger.positions.values()),
                Decimal(0),
            )
            nav = cash + position_cost
            return BrokerAccountSnapshot(
                backend_id=self.backend_id,
                cash=cash,
                nav=nav,
                margin_used=None,
                as_of=datetime.now(UTC),
            )

    def query_positions(self) -> dict[str, PositionLot]:
        self._ensure_alive()
        with self._lock:
            return dict(self._ledger.positions)

    def export_execution_snapshot(self, *, handles: Iterable[OrderHandle] | None = None) -> dict[str, Any]:
        """Export synchronous LocalSim side effects for durable adapter persistence."""

        self._ensure_alive()
        with self._lock:
            if handles is None:
                records = list(self._records.values())
            else:
                records = []
                for handle in handles:
                    record = self._records.get(handle.handle_id)
                    if record is None:
                        raise BrokerSubmitError(
                            "unknown OrderHandle",
                            context={"handle_id": handle.handle_id},
                        )
                    records.append(record)
            return {
                "orders": tuple(record.order for record in records),
                "fills": tuple(fill for record in records for fill in record.fills),
                "events": tuple(event for record in records for event in record.events),
                "cash_entries": tuple(self._ledger.cash_entries),
                "positions": dict(self._ledger.positions),
                "account": self.query_account(),
                "handle_statuses": tuple(record.status for record in records),
                "execution_states": tuple(
                    record.execution_state for record in records if record.execution_state is not None
                ),
                "market_snapshot": (
                    None
                    if self._market_snapshot is None
                    else {
                        "schema_version": self._market_snapshot.schema_version,
                        "snapshot_id": self._market_snapshot.snapshot_id,
                        "snapshot_hash": self._market_snapshot.snapshot_hash,
                        "trade_date": self._market_snapshot.trade_date.isoformat(),
                        "as_of_time": self._market_snapshot.as_of_time.isoformat(),
                        "source": self._market_snapshot.source.value,
                        "symbols": sorted(self._market_snapshot.market_inputs),
                        "errors": {symbol: dict(error) for symbol, error in self._market_snapshot.errors.items()},
                    }
                ),
            }

    def resolve_position_mark_tradability(
        self,
        *,
        symbols: Iterable[str],
        trade_date: date,
        pre_trade_tradability: Mapping[str, Mapping[str, Any]],
    ) -> Mapping[str, Mapping[str, Any]]:
        """Resolve frozen facts for holdings omitted from the order plan."""
        if (
            self._historical_terminalization_plan_id is not None
            or self._data_source not in {MinuteDataSource.DB_HISTORICAL, MinuteDataSource.DATASET_FILES}
            or self._historical_suspension_provider is None
        ):
            return pre_trade_tradability
        missing = [symbol for symbol in symbols if symbol not in pre_trade_tradability]
        if not missing:
            return pre_trade_tradability
        resolved = self._historical_suspension_provider.load_statuses(
            symbols=missing, trade_date=trade_date, valuation_symbols=missing,
        )
        return {**resolved, **pre_trade_tradability}

    def load_authoritative_position_marks(
        self,
        *,
        symbols: Iterable[str],
        trade_date: date,
        as_of_time: datetime,
        pre_trade_tradability: Mapping[str, Mapping[str, Any]],
        previous_marks: Mapping[str, Any] | None = None,
    ) -> dict[str, LocalSimMarketMarkV1]:
        """Load position marks from the same explicit minute source used by execution."""

        self._ensure_alive()
        if as_of_time.date() != trade_date:
            raise DataUnavailableError(
                "LocalSim position mark as-of time does not match the run trade date",
                context={
                    "reason_code": "LOCALSIM_MARK_AS_OF_DATE_CONFLICT",
                    "trade_date": trade_date.isoformat(),
                    "as_of_time": as_of_time.isoformat(),
                },
            )
        records: dict[str, LocalSimMarketMarkV1] = {}
        normalized_symbols = sorted({str(item or "").strip() for item in symbols if str(item or "").strip()})
        if self._historical_terminalization_plan_id is not None and normalized_symbols:
            previous = dict(previous_marks or {})
            if set(previous) != set(normalized_symbols):
                raise DataUnavailableError(
                    "LocalSim historical terminalization requires the exact predecessor market marks",
                    context={
                        "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_MARKS_MISSING",
                        "plan_id": self._historical_terminalization_plan_id,
                        "expected_symbols": normalized_symbols,
                        "actual_symbols": sorted(previous),
                    },
                )
            try:
                records = {
                    symbol: LocalSimMarketMarkV1.model_validate(previous[symbol])
                    for symbol in normalized_symbols
                }
            except Exception as exc:
                raise DataUnavailableError(
                    "LocalSim historical terminalization predecessor marks are invalid",
                    context={
                        "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_MARKS_INVALID",
                        "plan_id": self._historical_terminalization_plan_id,
                    },
                ) from exc
            if any(record.as_of_time.date() != trade_date for record in records.values()):
                raise DataUnavailableError(
                    "LocalSim historical terminalization predecessor marks have the wrong trade date",
                    context={
                        "reason_code": "LOCALSIM_HISTORICAL_RESIDUAL_MARK_DATE_CONFLICT",
                        "plan_id": self._historical_terminalization_plan_id,
                        "trade_date": trade_date.isoformat(),
                    },
                )
            return records
        if self._data_source == MinuteDataSource.TDX_REALTIME and normalized_symbols:
            self._prepare_realtime_market_snapshot(
                symbols=normalized_symbols,
                trade_date=trade_date,
                as_of_time=as_of_time,
            )
        statuses = self.resolve_position_mark_tradability(
            symbols=normalized_symbols, trade_date=trade_date, pre_trade_tradability=pre_trade_tradability,
        )
        if isinstance(self._market_data_provider, SimulationMinuteMarketDataProvider):
            self._market_data_provider.prepare_historical_valuation(
                trade_date=trade_date, source=self._data_source,
                symbols=tuple(symbol for symbol in normalized_symbols
                              if not pre_trade_tradability_is_suspended(statuses.get(symbol), symbol=symbol)),
            )
        for symbol in normalized_symbols:
            tradability = statuses.get(symbol)
            suspended = pre_trade_tradability_is_suspended(
                tradability,
                symbol=symbol,
            )
            if suspended:
                from .suspension import (
                    NATIVE_PRE_CLOSE_KEY, REFERENCE_KEY, validate_suspended_native_pre_close,
                    validate_suspension_reference,
                )

                if isinstance(tradability, Mapping) and NATIVE_PRE_CLOSE_KEY in tradability:
                    native = validate_suspended_native_pre_close(tradability[NATIVE_PRE_CLOSE_KEY],
                                                                symbol=symbol, trade_date=trade_date)
                    records[symbol] = LocalSimMarketMarkV1(
                        symbol=symbol, price=native["pre_close"], as_of_time=as_of_time,
                        source=native["price_source"] + ":frozen_historical_suspension",
                        provenance=LocalSimMarketMarkProvenance.SUSPENDED_PREV_CLOSE,
                        suspension_reference=native,
                    )
                    continue
                if isinstance(tradability, Mapping) and REFERENCE_KEY in tradability:
                    reference = validate_suspension_reference(tradability[REFERENCE_KEY], symbol=symbol,
                                                              trade_date=trade_date)
                    records[symbol] = LocalSimMarketMarkV1(
                        symbol=symbol, price=reference["reference_close"], as_of_time=as_of_time,
                        source=reference["reference_source"] + ":strategy_package_reference_price_availability_v1",
                        provenance=LocalSimMarketMarkProvenance.SUSPENDED_REFERENCE_CLOSE,
                        suspension_reference=reference,
                    )
                    continue
                daily_reference = tradability.get("daily_trading_context") if isinstance(tradability, Mapping) else None
                raw_fact = daily_reference.get("symbol_fact") if isinstance(daily_reference, Mapping) else None
                schema_version = daily_reference.get("schema_version") if isinstance(daily_reference, Mapping) else None
                if not isinstance(raw_fact, Mapping):
                    raise DataUnavailableError(
                        "LocalSim suspended position mark requires the frozen daily trading fact",
                        context={
                            "reason_code": "LOCALSIM_SUSPENDED_DAILY_FACT_MISSING",
                            "symbol": symbol,
                            "trade_date": trade_date.isoformat(),
                        },
                    )
                try:
                    fact = (
                        DailyTradingSymbolFactV1.model_validate(dict(raw_fact))
                        if schema_version == "daily_trading_context_reference_v1"
                        else DailyTradingSymbolFactV2.model_validate(dict(raw_fact))
                    )
                except Exception as exc:
                    raise DataUnavailableError(
                        "LocalSim suspended position mark daily fact is invalid",
                        context={
                            "reason_code": "LOCALSIM_SUSPENDED_DAILY_FACT_INVALID",
                            "symbol": symbol,
                            "trade_date": trade_date.isoformat(),
                        },
                    ) from exc
                if fact.symbol != symbol or fact.trade_date != trade_date or fact.pre_close is None:
                    raise DataUnavailableError(
                        "LocalSim suspended daily fact identity does not match the requested position",
                        context={
                            "reason_code": "LOCALSIM_SUSPENDED_DAILY_FACT_IDENTITY_CONFLICT",
                            "symbol": symbol,
                            "trade_date": trade_date.isoformat(),
                        },
                    )
                records[symbol] = LocalSimMarketMarkV1(
                    symbol=symbol,
                    price=float(fact.pre_close),
                    as_of_time=as_of_time,
                    source=(
                        f"{fact.pre_close_source}:frozen_daily_trading_context_v1"
                        if isinstance(fact, DailyTradingSymbolFactV1)
                        else f"{fact.limit_authority.value}:frozen_daily_trading_context_v2"
                    ),
                    provenance=LocalSimMarketMarkProvenance.SUSPENDED_PREV_CLOSE,
                )
                continue

            if self._data_source == MinuteDataSource.TDX_REALTIME:
                try:
                    market_input = self._load_realtime_market_input(
                        symbol=symbol,
                        trade_date=trade_date,
                        as_of_time=as_of_time,
                    )
                except BrokerConnectivityError as exc:
                    if self._market_data_failure_is_terminal(exc):
                        raise
                    previous_raw = (previous_marks or {}).get(symbol)
                    if previous_raw is None:
                        raise
                    previous = LocalSimMarketMarkV1.model_validate(previous_raw)
                    if (
                        previous.symbol != symbol
                        or previous.source != self._data_source.value
                        or previous.provenance != LocalSimMarketMarkProvenance.REALTIME_MINUTE_CLOSE
                        or previous.as_of_time.date() != trade_date
                        or previous.as_of_time.replace(tzinfo=None) > as_of_time.replace(tzinfo=None)
                    ):
                        raise DataUnavailableError(
                            "LocalSim previous market mark cannot prove the current position identity",
                            context={
                                "reason_code": "LOCALSIM_PREVIOUS_MARK_IDENTITY_CONFLICT",
                                "symbol": symbol,
                                "trade_date": trade_date.isoformat(),
                            },
                        )
                    error_context = dict(getattr(exc, "context", None) or {})
                    source_reason = str(error_context.get("reason_code") or "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE")
                    records[symbol] = previous.model_copy(
                        update={
                            "reuse_reason_code": "LOCALSIM_REALTIME_MARK_REUSED_AFTER_TRANSIENT_SOURCE_FAILURE",
                            "source_error_reason_code": source_reason,
                            "reused_from_mark_hash": previous.mark_hash,
                            "mark_hash": "",
                        }
                    )
                    continue
                provenance = LocalSimMarketMarkProvenance.REALTIME_MINUTE_CLOSE
            elif self._data_source in {MinuteDataSource.DB_HISTORICAL, MinuteDataSource.DATASET_FILES}:
                market_input = self._market_data_provider.load_symbol_input(
                    symbol=symbol,
                    trade_date=trade_date,
                    source=self._data_source,
                    min_bars=1,
                    require_suspend_status=True,
                )
                provenance = LocalSimMarketMarkProvenance.HISTORICAL_MINUTE_CLOSE
            else:
                raise DataUnavailableError(
                    "LocalSim position mark source is unsupported",
                    context={
                        "reason_code": "LOCALSIM_MARK_SOURCE_INVALID",
                        "source": self._data_source.value,
                    },
                )
            if (
                market_input.symbol != symbol
                or market_input.trade_date != trade_date
                or market_input.source != self._data_source
            ):
                raise DataUnavailableError(
                    "LocalSim position mark input identity conflicts with the requested stream",
                    context={
                        "reason_code": "LOCALSIM_MARK_INPUT_IDENTITY_CONFLICT",
                        "symbol": symbol,
                        "trade_date": trade_date.isoformat(),
                        "source": self._data_source.value,
                    },
                )
            cutoff = self._naive_for_compare(as_of_time)
            observed = [bar for bar in market_input.minute_bars if self._naive_for_compare(bar.bar_time) <= cutoff]
            if not observed:
                raise DataUnavailableError(
                    "LocalSim position mark source has no observed minute close at the snapshot time",
                    context={
                        "reason_code": "LOCALSIM_MARK_PRICE_MISSING",
                        "symbol": symbol,
                        "trade_date": trade_date.isoformat(),
                        "source": self._data_source.value,
                        "as_of_time": as_of_time.isoformat(),
                    },
                )
            latest = max(observed, key=lambda item: self._naive_for_compare(item.bar_time))
            if bool(latest.is_suspended):
                raise DataUnavailableError(
                    "LocalSim minute mark reports suspension without authoritative previous-close provenance",
                    context={
                        "reason_code": "LOCALSIM_SUSPENDED_PREV_CLOSE_UNPROVEN",
                        "symbol": symbol,
                        "bar_time": latest.bar_time.isoformat(),
                    },
                )
            records[symbol] = LocalSimMarketMarkV1(
                symbol=symbol,
                price=float(latest.close),
                as_of_time=latest.bar_time,
                source=self._data_source.value,
                provenance=provenance,
            )
        return records

    def market_data_channel(self) -> MarketDataChannel:
        return MarketDataChannel(
            backend_id=self.backend_id,
            source=self._data_source,
            channel_kind=_CHANNEL_KIND_BY_SOURCE[self._data_source],
        )

    def bind_capacity(self) -> BrokerBindCapacity:
        # LocalSim is per-portfolio (R-Q9 D2 閳?multi-package parallelism is
        # achieved by spawning one LocalSim per portfolio, not by sharing a
        # single LocalSim across portfolios).
        return BrokerBindCapacity(
            backend_id=self.backend_id,
            max_concurrent_packages=1,
            rejection_reason_if_exceeded=("LocalSim is per-portfolio; create a new instance per portfolio"),
        )

    # ----- Lifecycle -----
    def shutdown(self) -> None:
        with self._lock:
            self._closed = True
            self._subscribers.clear()

    # ----- Internals -----
    @staticmethod
    def _naive_for_compare(value: datetime) -> datetime:
        return value.replace(tzinfo=None) if value.tzinfo is not None else value

    def _require_runtime_scope(self) -> None:
        if self._runtime_run_id is None or self._runtime_binding_id is None:
            raise BrokerSubmitError(
                "LocalSim realtime execution is missing durable runtime scope",
                context={"reason_code": "LOCALSIM_RUNTIME_SCOPE_MISSING", "plan_id": self._bound_plan_id},
            )

    def _prepare_realtime_market_snapshot(
        self,
        *,
        symbols: Iterable[str],
        trade_date: date,
        as_of_time: datetime,
    ) -> LocalSimMarketSnapshotV1 | LocalSimMarketSnapshotV2:
        normalized = sorted({str(symbol or "").strip() for symbol in symbols if str(symbol or "").strip()})
        current = self._market_snapshot
        if current is not None and current.trade_date == trade_date and current.as_of_time == as_of_time:
            current_symbols = set(current.market_inputs).union(current.errors)
            requested_symbols = set(normalized)
            if requested_symbols.issubset(current_symbols):
                return current
            raise BrokerConnectivityError(
                "LocalSim realtime market snapshot coverage is immutable within one cadence",
                context={
                    "reason_code": "LOCALSIM_MARKET_SNAPSHOT_SYMBOL_MISSING",
                    "trade_date": trade_date.isoformat(),
                    "as_of_time": as_of_time.isoformat(),
                    "snapshot_id": current.snapshot_id,
                    "snapshot_symbols": sorted(current_symbols),
                    "missing_symbols": sorted(requested_symbols - current_symbols),
                },
            )

        def load_symbol(symbol: str) -> tuple[Any | None, dict[str, Any] | None]:
            try:
                return (
                    self._load_realtime_market_input_uncached(
                        symbol=symbol,
                        trade_date=trade_date,
                        as_of_time=as_of_time,
                    ),
                    None,
                )
            except BrokerConnectivityError as exc:
                context = dict(getattr(exc, "context", None) or {})
                return (
                    None,
                    {
                        "reason_code": str(context.get("reason_code") or "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE"),
                        "message": str(getattr(exc, "message", None) or str(exc)),
                        "context": context,
                    },
                )

        if len(normalized) <= 1:
            outcomes = {symbol: load_symbol(symbol) for symbol in normalized}
        else:
            with ThreadPoolExecutor(
                max_workers=min(_REALTIME_SNAPSHOT_MAX_WORKERS, len(normalized)),
                thread_name_prefix="localsim-market-snapshot",
            ) as executor:
                futures = {symbol: executor.submit(load_symbol, symbol) for symbol in normalized}
                outcomes = {symbol: futures[symbol].result() for symbol in normalized}
        market_inputs: dict[str, Any] = {}
        errors: dict[str, dict[str, Any]] = {}
        for symbol in normalized:
            market_input, error = outcomes[symbol]
            if market_input is not None:
                market_inputs[symbol] = market_input
            elif error is not None:
                errors[symbol] = error
            else:
                raise BrokerConnectivityError(
                    "LocalSim realtime market snapshot worker returned no result",
                    context={
                        "reason_code": "LOCALSIM_MARKET_SNAPSHOT_WORKER_RESULT_MISSING",
                        "symbol": symbol,
                        "trade_date": trade_date.isoformat(),
                        "as_of_time": as_of_time.isoformat(),
                    },
                )
        daily_context = self._daily_trading_context
        if daily_context is None or daily_context.trade_date != trade_date:
            if not self._provider_requires_frozen_daily_context():
                snapshot = LocalSimMarketSnapshotV1(
                    trade_date=trade_date,
                    as_of_time=as_of_time,
                    source=self._data_source,
                    market_inputs=market_inputs,
                    errors=errors,
                )
                self._market_snapshot = snapshot
                return snapshot
            raise BrokerConnectivityError(
                "LocalSim realtime snapshot is missing its frozen daily context",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_MISSING",
                    "trade_date": trade_date.isoformat(),
                },
            )
        missing_context_symbols = sorted(set(normalized) - set(daily_context.symbols))
        if missing_context_symbols:
            raise BrokerConnectivityError(
                "LocalSim realtime snapshot symbols are not covered by the frozen daily context",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_CONTEXT_SYMBOL_MISSING",
                    "context_id": daily_context.context_id,
                    "missing_symbols": missing_context_symbols,
                },
            )
        if self._causal_historical_replay:
            snapshot = self._market_data_provider.freeze_snapshot(
                market_inputs=market_inputs, errors=errors, as_of_time=as_of_time,
            )
            self._market_snapshot = snapshot
            return snapshot
        snapshot = LocalSimMarketSnapshotV2(
            trade_date=trade_date,
            as_of_time=as_of_time,
            source=self._data_source,
            market_inputs=market_inputs,
            errors=errors,
            daily_trading_context_id=daily_context.context_id,
            daily_trading_context_hash=daily_context.context_hash,
            symbol_set_hash=canonical_json_sha256(normalized),
        )
        self._market_snapshot = snapshot
        return snapshot

    def _load_realtime_market_input(self, *, symbol: str, trade_date: Any, as_of_time: datetime) -> Any:
        snapshot = self._market_snapshot
        if snapshot is None or snapshot.trade_date != trade_date or snapshot.as_of_time != as_of_time:
            raise BrokerConnectivityError(
                "LocalSim realtime market snapshot is not prepared for the requested cadence",
                context={
                    "reason_code": "LOCALSIM_MARKET_SNAPSHOT_SCOPE_MISSING",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                    "as_of_time": as_of_time.isoformat(),
                    "snapshot_trade_date": snapshot.trade_date.isoformat() if snapshot else None,
                    "snapshot_as_of_time": snapshot.as_of_time.isoformat() if snapshot else None,
                },
            )
        market_input = snapshot.market_inputs.get(symbol)
        if market_input is not None:
            return market_input
        error = snapshot.errors.get(symbol)
        if error is None:
            raise BrokerConnectivityError(
                "LocalSim realtime market snapshot does not cover the requested symbol",
                context={
                    "reason_code": "LOCALSIM_MARKET_SNAPSHOT_SYMBOL_MISSING",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                    "as_of_time": as_of_time.isoformat(),
                    "snapshot_id": snapshot.snapshot_id,
                    "snapshot_symbols": sorted(set(snapshot.market_inputs).union(snapshot.errors)),
                },
            )
        assert error is not None
        raise BrokerConnectivityError(
            str(error.get("message") or "LocalSim realtime market data is unavailable"),
            context=dict(error.get("context") or {}),
        )

    def _load_realtime_market_input_uncached(self, *, symbol: str, trade_date: Any, as_of_time: datetime) -> Any:
        daily_context = self._daily_trading_context
        fact = daily_context.symbols.get(symbol) if daily_context is not None else None
        if daily_context is None or fact is None or daily_context.trade_date != trade_date:
            if not self._provider_requires_frozen_daily_context():
                try:
                    market_input = self._market_data_provider.load_observed_intraday(
                        symbol=symbol,
                        trade_date=trade_date,
                        source=self._data_source,
                        until_time=as_of_time,
                        require_suspend_status=True,
                    )
                except DataUnavailableError as exc:
                    raise BrokerConnectivityError(
                        "LocalSim could not load injected test minute market data",
                        context={
                            "reason_code": "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE",
                            "symbol": symbol,
                            "trade_date": trade_date.isoformat(),
                            "source": self._data_source.value,
                            "observed_until": as_of_time.isoformat(),
                            "cause": exc.message,
                        },
                    ) from exc
                self._validate_observed_bar_stream(
                    symbol=symbol,
                    trade_date=trade_date,
                    observed_bars=market_input.minute_bars,
                )
                return market_input
            raise BrokerConnectivityError(
                "LocalSim realtime stream is missing its frozen daily trading fact",
                context={
                    "reason_code": "LOCALSIM_DAILY_TRADING_FACT_MISSING",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                },
            )
        if isinstance(daily_context, DailyTradingContextV1):
            frozen_reference = {
                "schema_version": "daily_trading_context_reference_v1",
                "context_id": daily_context.context_id,
                "context_hash": daily_context.context_hash,
                "trade_date": daily_context.trade_date.isoformat(),
                "symbol_set_hash": daily_context.symbol_set_hash,
                "stk_limit_row_hash": fact.stk_limit_row_hash,
                "source": "market.stk_limit",
                "symbol_fact": fact.canonical_payload(),
            }
        else:
            frozen_reference = {
                "schema_version": "daily_trading_context_reference_v2",
                "context_id": daily_context.context_id,
                "context_hash": daily_context.context_hash,
                "trade_date": daily_context.trade_date.isoformat(),
                "symbol_set_hash": daily_context.symbol_set_hash,
                "broker_backend": daily_context.broker_backend.value,
                "authority_state": fact.authority_state.value,
                "limit_authority": fact.limit_authority.value,
                "source_evidence_hash": fact.source_evidence_hash,
                "symbol_fact": fact.canonical_payload(),
            }
        try:
            loader_kwargs = {
                "symbol": symbol,
                "trade_date": trade_date,
                "source": self._data_source,
                "until_time": as_of_time,
                "require_suspend_status": True,
                "frozen_daily_fact": frozen_reference,
            }
            try:
                market_input = self._market_data_provider.load_observed_intraday(**loader_kwargs)
            except TypeError as exc:
                if "frozen_daily_fact" not in str(exc) or self._provider_requires_frozen_daily_context():
                    raise
                # Compatibility for DB-free injected test providers. The
                # production provider above never enters this branch.
                loader_kwargs.pop("frozen_daily_fact")
                market_input = self._market_data_provider.load_observed_intraday(**loader_kwargs)
        except DataUnavailableError as exc:
            raise BrokerConnectivityError(
                "LocalSim could not load realtime minute market data",
                context={
                    "reason_code": "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                    "source": self._data_source.value,
                    "observed_until": as_of_time.isoformat(),
                    "cause": exc.message,
                },
            ) from exc
        self._validate_observed_bar_stream(symbol=symbol, trade_date=trade_date, observed_bars=market_input.minute_bars)
        return market_input

    def _validate_observed_bar_stream(self, *, symbol: str, trade_date: Any, observed_bars: Iterable[Any]) -> None:
        previous_time: datetime | None = None
        seen: dict[datetime, str] = {}
        for bar in observed_bars:
            identity = self._bar_identity(bar)
            if bar.symbol != symbol or bar.bar_time.date() != trade_date:
                raise BrokerConnectivityError(
                    "LocalSim realtime minute bar identity conflicts with the requested stream",
                    context={
                        "reason_code": "LOCALSIM_MINUTE_BAR_IDENTITY_CONFLICT",
                        "requested_symbol": symbol,
                        "requested_trade_date": trade_date.isoformat(),
                        "bar_symbol": bar.symbol,
                        "bar_time": bar.bar_time.isoformat(),
                    },
                )
            existing = seen.get(bar.bar_time)
            if existing is not None:
                raise BrokerConnectivityError(
                    "LocalSim realtime minute stream contains a duplicate bar time",
                    context={
                        "reason_code": (
                            "LOCALSIM_MINUTE_BAR_PAYLOAD_CONFLICT"
                            if existing != identity
                            else "LOCALSIM_MINUTE_BAR_DUPLICATE"
                        ),
                        "symbol": symbol,
                        "bar_time": bar.bar_time.isoformat(),
                        "first_identity": existing,
                        "duplicate_identity": identity,
                    },
                )
            if previous_time is not None and bar.bar_time <= previous_time:
                raise BrokerConnectivityError(
                    "LocalSim realtime minute stream is not strictly ordered",
                    context={
                        "reason_code": "LOCALSIM_MINUTE_BAR_OUT_OF_ORDER",
                        "symbol": symbol,
                        "previous_bar_time": previous_time.isoformat(),
                        "bar_time": bar.bar_time.isoformat(),
                    },
                )
            seen[bar.bar_time] = identity
            previous_time = bar.bar_time

    def _validate_replayed_cursor_bar(self, *, state: LocalSimExecutionStateV1, observed_bars: Iterable[Any]) -> None:
        if state.last_processed_bar_time is None or state.last_applied_bar_identity is None:
            return
        matching = [bar for bar in observed_bars if bar.bar_time == state.last_processed_bar_time]
        if not matching:
            raise BrokerConnectivityError(
                "LocalSim realtime source cannot read back the last applied minute bar",
                context={
                    "reason_code": "LOCALSIM_LAST_APPLIED_BAR_READBACK_MISSING",
                    "state_id": state.state_id,
                    "symbol": state.symbol,
                    "last_processed_bar_time": state.last_processed_bar_time.isoformat(),
                },
            )
        actual_identity = self._bar_identity(matching[0])
        if actual_identity != state.last_applied_bar_identity:
            raise BrokerConnectivityError(
                "LocalSim last applied minute bar payload changed after persistence",
                context={
                    "reason_code": "LOCALSIM_LAST_APPLIED_BAR_PAYLOAD_CONFLICT",
                    "state_id": state.state_id,
                    "symbol": state.symbol,
                    "bar_time": state.last_processed_bar_time.isoformat(),
                    "expected_identity": state.last_applied_bar_identity,
                    "actual_identity": actual_identity,
                },
            )

    def _bar_identity(self, bar: Any) -> str:
        return canonical_json_sha256(
            {
                "schema_version": "localsim_minute_bar_identity_v1",
                "source": self._data_source.value,
                "bar": bar.model_dump(mode="json"),
            }
        )

    def _incremental_market_context(
        self,
        market_context: Mapping[str, Any],
        *,
        observed_until: datetime,
        causal_bar_count: int,
    ) -> dict[str, Any]:
        capability = require_execution_algo_supports_mode(
            self._execution_policy, mode="LIVE_ONLY", package_id=self._package_id
        )
        return {
            **dict(market_context),
            "eligible_bar_after": self._eligible_bar_after.isoformat() if self._eligible_bar_after else None,
            "observed_until": observed_until.isoformat(),
            "causal_bar_count": causal_bar_count,
            "live_step_mode": capability.live_step_mode,
            "plan_horizon_bars": capability.plan_horizon_bars,
            "v25_realtime_streaming": False,
        }

    def _new_execution_state(self, *, intent: OrderIntent, order: Order) -> LocalSimExecutionStateV1:
        self._require_runtime_scope()
        if self._bound_plan_id is None or self._eligible_bar_after is None:
            raise BrokerSubmitError(
                "LocalSim realtime execution is missing bound plan identity",
                context={"reason_code": "LOCALSIM_CAUSALITY_SCOPE_MISSING", "intent_id": intent.intent_id},
            )
        algo_code = str(self._execution_policy["algo_code"]).strip().upper()
        algo_instance_digest = canonical_json_sha256(
            [
                "localsim_algo_instance_v1",
                self._runtime_binding_id,
                intent.target_trade_date.isoformat(),
                self._bound_plan_id,
                intent.intent_id,
                algo_code,
            ]
        )
        return LocalSimExecutionStateV1(
            run_id=str(self._runtime_run_id),
            binding_id=str(self._runtime_binding_id),
            trade_date=intent.target_trade_date,
            plan_id=self._bound_plan_id,
            intent_id=intent.intent_id,
            algo_instance_id=f"lsalgo_{algo_instance_digest[:32]}",
            portfolio_id=self._portfolio_id,
            order_id=order.order_id,
            symbol=order.symbol,
            side=order.side,
            total_quantity=order.quantity,
            filled_quantity=0,
            remaining_quantity=order.quantity,
            algo_code=algo_code,
            order_status=order.status.value,
            runtime_status=LocalSimExecutionRuntimeStatus.WAITING_FOR_CAUSAL_BAR,
            algo_state={
                "total_quantity": order.quantity,
                "executed_quantity": 0,
                "step": 0,
                "is_complete": False,
                "causality_mode": "strict_no_backfill",
            },
            schedule_version=f"{algo_code}:persisted_plan_v1",
            causality_cursor=self._eligible_bar_after,
            idempotency_key=canonical_json_sha256(
                ["localsim_state_transition_v1", self._bound_plan_id, intent.intent_id, 0, "WAITING_FOR_CAUSAL_BAR"]
            ),
        )

    def _next_execution_state(
        self,
        *,
        previous: LocalSimExecutionStateV1,
        engine_state: Any,
        order: Order,
        bars: list[Any],
        fill_count: int,
        runtime_status_override: LocalSimExecutionRuntimeStatus | None = None,
        waiting_reason_code: str | None = None,
        waiting_context: dict[str, Any] | None = None,
    ) -> LocalSimExecutionStateV1:
        if not bars:
            return previous
        last_bar = max(bars, key=lambda item: item.bar_time)
        last_bar_identity = self._bar_identity(last_bar)
        algo_state = dict(getattr(engine_state, "algo_state", {}) or {})
        raw_step = algo_state.get("step", previous.next_slice_index)
        if isinstance(raw_step, bool) or not isinstance(raw_step, int) or raw_step < 0:
            raise ExecutionAlgoError(
                "LocalSim execution state contains an invalid next slice index",
                context={
                    "reason_code": "LOCALSIM_NEXT_SLICE_INDEX_INVALID",
                    "state_id": previous.state_id,
                    "raw_step": raw_step,
                },
            )
        sequence = previous.sequence + 1
        payload = previous.model_dump(mode="python")
        payload.update(
            {
                "filled_quantity": order.filled_quantity,
                "remaining_quantity": order.remaining_quantity,
                "order_status": order.status.value,
                "runtime_status": (
                    runtime_status_override
                    or (
                        LocalSimExecutionRuntimeStatus.FILLED
                        if order.status == OrderStatus.FILLED
                        else LocalSimExecutionRuntimeStatus.ACTIVE
                    )
                ),
                "algo_state": algo_state,
                "plan": deepcopy(getattr(engine_state, "plan", None)),
                "plan_sha256": None,
                "next_slice_index": raw_step,
                "last_processed_bar_time": getattr(engine_state, "last_processed_bar_time", last_bar.bar_time),
                "last_applied_bar_identity": last_bar_identity,
                "market_session": self._market_session(last_bar.bar_time),
                "latest_order_sequence": previous.latest_order_sequence + 1,
                "latest_fill_sequence": previous.latest_fill_sequence + fill_count,
                "latest_cash_sequence": previous.latest_cash_sequence + fill_count,
                "latest_position_sequence": previous.latest_position_sequence + fill_count,
                "sequence": sequence,
                "terminal_reason": None,
                "residual_classification": None,
                "waiting_reason_code": waiting_reason_code,
                "waiting_context": waiting_context,
                "idempotency_key": canonical_json_sha256(
                    [
                        "localsim_state_transition_v1",
                        previous.state_id,
                        sequence,
                        last_bar_identity,
                        runtime_status_override.value if runtime_status_override else None,
                        waiting_reason_code,
                    ]
                ),
                "state_hash": "",
                "updated_at": datetime.now(UTC),
            }
        )
        return LocalSimExecutionStateV1.model_validate(payload)

    @staticmethod
    def _market_state_wait_from_events(
        *,
        events: Iterable[OrderEvent],
        bars: Iterable[Any],
    ) -> tuple[str, dict[str, Any]] | None:
        latest_bar_time = max((bar.bar_time for bar in bars), default=None)
        if latest_bar_time is None:
            return None
        for event in reversed(list(events)):
            reason = str(event.reason or "").strip().upper()
            if (
                event.event_type != OrderEventType.NO_FILL
                or event.event_time != latest_bar_time
                or reason not in _MARKET_STATE_NO_FILL_REASONS
            ):
                continue
            metadata = dict(event.metadata or {})
            raw_context = metadata.get("no_fill_context")
            context = dict(raw_context) if isinstance(raw_context, Mapping) else {}
            context.update(
                {
                    "bar_time": latest_bar_time.isoformat(),
                    "reason_code": reason,
                }
            )
            return reason, context
        return None

    @staticmethod
    def _resolve_execution_wait(
        *,
        capital_wait: dict[str, Any] | None,
        market_state_wait: tuple[str, dict[str, Any]] | None,
    ) -> tuple[LocalSimExecutionRuntimeStatus | None, str | None, dict[str, Any] | None]:
        if capital_wait is not None:
            return (
                LocalSimExecutionRuntimeStatus.WAITING_FOR_CAPITAL,
                "LOCALSIM_WAITING_FOR_SELL_PROCEEDS",
                capital_wait,
            )
        if market_state_wait is not None:
            return (
                LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_STATE,
                market_state_wait[0],
                market_state_wait[1],
            )
        return None, None, None

    def _waiting_execution_state(
        self,
        *,
        state: LocalSimExecutionStateV1,
        runtime_status: LocalSimExecutionRuntimeStatus,
        reason_code: str,
        context: Mapping[str, Any],
    ) -> LocalSimExecutionStateV1:
        waiting_context = {str(key): value for key, value in context.items()}
        if (
            state.runtime_status == runtime_status
            and state.waiting_reason_code == reason_code
            and state.waiting_context == waiting_context
        ):
            return state
        sequence = state.sequence + 1
        payload = state.model_dump(mode="python")
        payload.update(
            {
                "runtime_status": runtime_status,
                "terminal_reason": None,
                "residual_classification": None,
                "waiting_reason_code": reason_code,
                "waiting_context": waiting_context,
                "sequence": sequence,
                "idempotency_key": canonical_json_sha256(
                    [
                        "localsim_state_transition_v1",
                        state.state_id,
                        sequence,
                        runtime_status.value,
                        reason_code,
                        waiting_context,
                    ]
                ),
                "state_hash": "",
                "updated_at": datetime.now(UTC),
            }
        )
        return LocalSimExecutionStateV1.model_validate(payload)

    def _terminal_market_data_state(
        self,
        *,
        state: LocalSimExecutionStateV1,
        reason_code: str,
        context: Mapping[str, Any],
        order_status: str,
    ) -> LocalSimExecutionStateV1:
        if state.runtime_status == LocalSimExecutionRuntimeStatus.FAILED_TERMINAL:
            return state
        sequence = state.sequence + 1
        payload = state.model_dump(mode="python")
        payload.update(
            {
                "runtime_status": LocalSimExecutionRuntimeStatus.FAILED_TERMINAL,
                "order_status": order_status,
                "terminal_reason": reason_code,
                "residual_classification": "MARKET_DATA_INTEGRITY_FAILURE",
                "waiting_reason_code": None,
                "waiting_context": {str(key): value for key, value in context.items()},
                "sequence": sequence,
                "idempotency_key": canonical_json_sha256(
                    ["localsim_state_transition_v1", state.state_id, sequence, "FAILED_TERMINAL", reason_code]
                ),
                "state_hash": "",
                "updated_at": datetime.now(UTC),
            }
        )
        return LocalSimExecutionStateV1.model_validate(payload)

    @staticmethod
    def _market_data_failure_is_terminal(exc: BrokerConnectivityError) -> bool:
        reason_code = str((getattr(exc, "context", None) or {}).get("reason_code") or "")
        return reason_code in {
            "LOCALSIM_MINUTE_BAR_IDENTITY_CONFLICT",
            "LOCALSIM_MINUTE_BAR_PAYLOAD_CONFLICT",
            "LOCALSIM_MINUTE_BAR_DUPLICATE",
            "LOCALSIM_MINUTE_BAR_OUT_OF_ORDER",
            "LOCALSIM_LAST_APPLIED_BAR_PAYLOAD_CONFLICT",
            "LOCALSIM_MARKET_SNAPSHOT_SCOPE_MISSING",
            "LOCALSIM_MARKET_SNAPSHOT_SYMBOL_MISSING",
            "LOCALSIM_SUSPEND_STATUS_SCHEMA_INVALID",
        }

    @staticmethod
    def _realtime_market_is_suspended(
        *,
        market_context: Mapping[str, Any],
        symbol: str,
        trade_date: date,
    ) -> bool:
        suspend_status = market_context.get("suspend_status")
        if not isinstance(suspend_status, Mapping):
            raise BrokerConnectivityError(
                "LocalSim realtime market input has no valid suspension evidence",
                context={
                    "reason_code": "LOCALSIM_SUSPEND_STATUS_SCHEMA_INVALID",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                    "suspend_status_type": type(suspend_status).__name__,
                },
            )
        is_suspended = suspend_status.get("is_suspended")
        if not isinstance(is_suspended, bool):
            raise BrokerConnectivityError(
                "LocalSim realtime suspension evidence requires a boolean is_suspended",
                context={
                    "reason_code": "LOCALSIM_SUSPEND_STATUS_SCHEMA_INVALID",
                    "symbol": symbol,
                    "trade_date": trade_date.isoformat(),
                    "is_suspended_type": type(is_suspended).__name__,
                },
            )
        return is_suspended

    def _fit_buy_fills_to_available_cash(
        self,
        *,
        order_before: Order,
        engine_state: Any,
        final_order: Order,
        fills: list[Fill],
        events: list[OrderEvent],
    ) -> tuple[Order, Any, list[Fill], list[OrderEvent], dict[str, Any] | None]:
        if order_before.side != OrderSide.BUY or not fills:
            return final_order, engine_state, fills, events, None
        ledger_snapshot = self._snapshot_ledger_state()
        accepted_fills: list[Fill] = []
        accepted_events: list[OrderEvent] = []
        current_order = order_before
        attempted_quantity = sum(fill.quantity for fill in fills)
        projected_cash = self._ledger.cash
        try:
            for index, fill in enumerate(fills):
                accepted_quantity = self._max_affordable_buy_quantity(fill)
                if accepted_quantity <= 0:
                    continue
                accepted_fill = (
                    fill
                    if accepted_quantity == fill.quantity
                    else Fill.model_validate(
                        {
                            **fill.model_dump(mode="python"),
                            "quantity": accepted_quantity,
                            "metadata": {
                                **dict(fill.metadata),
                                "capital_limited_from_quantity": fill.quantity,
                                "capital_authority": "LocalSim ledger cash after committed sell fills",
                            },
                        }
                    )
                )
                self._ledger.apply_fill(accepted_fill)
                current_order, accepted_event = self._oms.apply_fill(current_order, accepted_fill)
                if index < len(events):
                    accepted_event = accepted_event.model_copy(update={"event_id": events[index].event_id})
                accepted_fills.append(accepted_fill)
                accepted_events.append(accepted_event)
            projected_cash = self._ledger.cash
        finally:
            self._restore_ledger_state(ledger_snapshot)
        accepted_quantity = sum(fill.quantity for fill in accepted_fills)
        if accepted_quantity == attempted_quantity:
            return final_order, engine_state, fills, events, None
        capital_dependency = {
            "schema_version": "local_sim_capital_dependency_order_v1",
            "status": "CAPITAL_LIMITED",
            "attempted_quantity": attempted_quantity,
            "accepted_quantity": accepted_quantity,
            "waiting_quantity": attempted_quantity - accepted_quantity,
            "available_cash_after_accepted_fills": projected_cash,
            "capital_authority": "LocalSim ledger cash after committed sell fills",
        }
        current_order = current_order.model_copy(
            update={
                "metadata": {
                    **dict(current_order.metadata),
                    "local_sim_capital_dependency": capital_dependency,
                }
            }
        )
        adjusted_engine_state = engine_state
        if engine_state is not None:
            algo_state = dict(getattr(engine_state, "algo_state", {}) or {})
            algo_state.update(
                {
                    "executed_quantity": current_order.filled_quantity,
                    "is_complete": current_order.remaining_quantity <= 0,
                }
            )
            adjusted_engine_state = engine_state.model_copy(
                update={
                    "algo_state": algo_state,
                    "filled_quantity": current_order.filled_quantity,
                    "remaining_quantity": current_order.remaining_quantity,
                    "order_status": current_order.status.value,
                }
            )
        return (
            current_order,
            adjusted_engine_state,
            accepted_fills,
            accepted_events,
            capital_dependency,
        )

    def _max_affordable_buy_quantity(self, fill: Fill) -> int:
        min_qty, increment = board_lot_rule(fill.symbol)
        max_units = fill.quantity // increment
        minimum_units = (min_qty + increment - 1) // increment
        if max_units < minimum_units:
            return 0
        low = minimum_units
        high = max_units
        accepted_units = 0
        while low <= high:
            middle = (low + high) // 2
            quantity = middle * increment
            candidate = Fill.model_validate({**fill.model_dump(mode="python"), "quantity": quantity})
            snapshot = self._snapshot_ledger_state()
            try:
                self._ledger.apply_fill(candidate)
            except RiskRuleError:
                high = middle - 1
            else:
                accepted_units = middle
                low = middle + 1
            finally:
                self._restore_ledger_state(snapshot)
        return accepted_units * increment

    def _expire_residual_after_complete_close(
        self,
        *,
        state: LocalSimExecutionStateV1,
        observed_bars: Iterable[Any],
        market_context: Mapping[str, Any],
        as_of_time: datetime,
        increment_sequence: bool,
    ) -> LocalSimExecutionStateV1:
        if state.is_terminal or as_of_time.time() < time(15, 0):
            return state
        latest_bar_time = max((bar.bar_time for bar in observed_bars), default=None)
        if latest_bar_time is None or latest_bar_time.time() < time(15, 0):
            suspended = self._realtime_market_is_suspended(
                market_context=market_context,
                symbol=state.symbol,
                trade_date=state.trade_date,
            )
            if not suspended:
                raise BrokerConnectivityError(
                    "LocalSim cannot terminalize residual before the closing minute is observed",
                    context={
                        "reason_code": "LOCALSIM_CLOSE_BAR_MISSING",
                        "state_id": state.state_id,
                        "symbol": state.symbol,
                        "trade_date": state.trade_date.isoformat(),
                        "latest_bar_time": latest_bar_time.isoformat() if latest_bar_time else None,
                        "observed_until": as_of_time.isoformat(),
                    },
                )
        payload = state.model_dump(mode="python")
        sequence = state.sequence + (1 if increment_sequence else 0)
        suspended_without_close = latest_bar_time is None or latest_bar_time.time() < time(15, 0)
        market_blocked = (
            state.runtime_status == LocalSimExecutionRuntimeStatus.WAITING_FOR_MARKET_STATE
            and state.waiting_reason_code in _MARKET_STATE_NO_FILL_REASONS
            and state.last_processed_bar_time == latest_bar_time
            and (state.side != OrderSide.BUY or state.remaining_quantity >= board_lot_rule(state.symbol)[0])
        )
        payload.update(
            {
                "runtime_status": LocalSimExecutionRuntimeStatus.EXPIRED_WITH_RESIDUAL,
                "terminal_reason": (
                    "MARKET_SESSION_CLOSED_SUSPENDED"
                    if suspended_without_close
                    else "MARKET_SESSION_CLOSED_WITH_REMAINING_QUANTITY"
                ),
                "residual_classification": (
                    "SUSPENDED_AT_CLOSE"
                    if suspended_without_close
                    else "MARKET_STATE_RESIDUAL_AT_CLOSE"
                    if market_blocked
                    else "SCHEDULE_RESIDUAL_AT_CLOSE"
                ),
                "waiting_reason_code": None,
                "waiting_context": state.waiting_context if market_blocked or suspended_without_close else None,
                "sequence": sequence,
                "idempotency_key": canonical_json_sha256(
                    ["localsim_state_transition_v1", state.state_id, sequence, "EXPIRED_WITH_RESIDUAL"]
                ),
                "state_hash": "",
                "updated_at": datetime.now(UTC),
            }
        )
        return LocalSimExecutionStateV1.model_validate(payload)

    @staticmethod
    def _market_session(bar_time: datetime) -> str:
        return "AM" if bar_time.time() <= time(11, 30) else "PM"

    def _apply_incremental_effects(
        self,
        *,
        record: _OrderRecord,
        final_order: Order,
        fills: list[Fill],
        events: list[OrderEvent],
    ) -> None:
        ledger_snapshot = self._snapshot_ledger_state()
        try:
            for fill in fills:
                self._ledger.apply_fill(fill)
        except Exception:
            self._restore_ledger_state(ledger_snapshot)
            raise
        record.order = final_order
        record.status = self._build_status(record.handle.handle_id, final_order)
        record.fills.extend(fills)
        record.events.extend(events)
        self._dispatch_record_fills(record, fills)

    def _dispatch_record_fills(self, record: _OrderRecord, fills: list[Fill]) -> None:
        for fill in fills:
            fill_event = FillEvent(
                handle_id=record.handle.handle_id,
                intent_id=record.handle.intent_id,
                fill_quantity=fill.quantity,
                fill_price=Decimal(repr(fill.price)),
                fill_ts=fill.trade_time,
                venue=self.backend_id,
            )
            if self._batch_snapshot is not None:
                self._deferred_fill_events.append(fill_event)
            else:
                self._dispatch_fill(fill_event)

    def _snapshot_ledger_state(self) -> dict[str, Any]:
        return {
            "cash": self._ledger._cash,
            "positions": deepcopy(self._ledger.positions),
            "fills": deepcopy(self._ledger.fills),
            "cash_entries": deepcopy(self._ledger.cash_entries),
            "order_fee_state": deepcopy(self._ledger._order_fee_state),
        }

    def _restore_ledger_state(self, snapshot: Mapping[str, Any]) -> None:
        self._ledger._cash = snapshot["cash"]
        self._ledger.positions = deepcopy(snapshot["positions"])
        self._ledger.fills = deepcopy(snapshot["fills"])
        self._ledger.cash_entries = deepcopy(snapshot["cash_entries"])
        self._ledger._order_fee_state = deepcopy(snapshot["order_fee_state"])

    def _snapshot_mutable_state(self) -> dict[str, Any]:
        return {
            "ledger": self._snapshot_ledger_state(),
            "records": deepcopy(self._records),
            "intent_index": deepcopy(self._intent_index),
            "oms_state": deepcopy(self._oms.__dict__),
        }

    def _restore_mutable_state(self, snapshot: Mapping[str, Any]) -> None:
        self._restore_ledger_state(snapshot["ledger"])
        self._records = deepcopy(snapshot["records"])
        self._intent_index = deepcopy(snapshot["intent_index"])
        self._oms.__dict__.clear()
        self._oms.__dict__.update(deepcopy(snapshot["oms_state"]))

    def _require_active_batch(self, plan_id: str) -> None:
        if self._batch_snapshot is None or self._batch_plan_id != plan_id:
            raise BrokerSubmitError(
                "LocalSim plan submission transaction does not match",
                context={"active_plan_id": self._batch_plan_id, "plan_id": plan_id},
            )

    def _ensure_alive(self) -> None:
        if self._closed:
            raise BrokerConnectivityError(
                "LocalSimBackend has been shut down",
                context={
                    "backend_id": self.backend_id,
                    "portfolio_id": self._portfolio_id,
                },
            )

    @staticmethod
    def _resolve_execution_policy(
        *,
        manifest: StrategyPackageManifest | None,
        execution_policy: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        snapshot = validate_frozen_execution_policy_snapshot(
            execution_policy,
            context={
                "stage": "LOCAL_SIM_BROKER_INITIALIZATION",
                "package_id": manifest.package_id if manifest else None,
                "manifest_sha256": manifest.manifest_sha256 if manifest else None,
                "manifest_version": manifest.manifest_version if manifest else None,
                "manifest_policy_consulted": False,
            },
        )
        policy_json = dict(snapshot["policy_json"])
        algo_code = require_execution_algo_active(
            policy_json.get("algo_code"),
            operation="localsim_backend_initialize",
            semantic_path="execution_policy.policy_json.algo_code",
        )
        from .timing import ALGO_CODE, require_timing_policy

        if algo_code == ALGO_CODE:
            require_timing_policy(snapshot)
            return policy_json
        if manifest is None:
            raise ValueError("LOCALSIM_STRATEGY_PACKAGE_MANIFEST_REQUIRED")
        if algo_code != "TWAP":
            raise RuntimeConfigInvalidError(
                "LocalSimBackend only accepts the explicit TWAP runtime policy",
                context={
                    "reason_code": "LOCALSIM_TWAP_ONLY_POLICY_REQUIRED",
                    "package_id": manifest.package_id,
                    "manifest_sha256": manifest.manifest_sha256,
                    "algo_code": algo_code or None,
                    "required_algo_code": "TWAP",
                    "fallback_used": False,
                },
            )
        return policy_json

    def _build_status(self, handle_id: str, order: Order) -> OrderHandleStatus:
        state = _ORDER_STATUS_TO_HANDLE_STATE.get(order.status)
        if state is None:
            raise BrokerSubmitError(
                "LocalSim received an unexpected OMS order status",
                context={"handle_id": handle_id, "order_status": order.status.value},
            )
        return OrderHandleStatus(
            handle_id=handle_id,
            state=state,
            filled_quantity=order.filled_quantity,
            avg_fill_price=(Decimal(repr(order.avg_fill_price)) if order.avg_fill_price is not None else None),
            last_event_at=order.updated_at,
            rejection_reason=None,
        )

    def _dispatch_fill(self, event: FillEvent) -> None:
        with self._lock:
            subscribers: Iterable[Callable[[FillEvent], None]] = list(self._subscribers.values())
        for cb in subscribers:
            cb(event)


_ORDER_STATUS_TO_HANDLE_STATE: dict[OrderStatus, OrderHandleStatusState] = {
    OrderStatus.PENDING: "pending",
    OrderStatus.SUBMITTED: "pending",
    OrderStatus.PARTIALLY_FILLED: "partial_filled",
    OrderStatus.FILLED: "filled",
    OrderStatus.CANCELLED: "cancelled",
    OrderStatus.REJECTED: "rejected",
}
