"""An Advisory-owned next-open reference book carried by immutable day receipts.

This records hypothetical recommendation references, not account fills or a
LocalSIM/QE ledger. Corporate-action math and market readers are shared.
"""

from datetime import date, datetime, time
from decimal import Decimal
from math import isfinite
from zoneinfo import ZoneInfo

from backend.db.pg_pool import capture_read_snapshot
from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.simulation_data.frozen_file_adapters import FileLimitPriceProvider, FileSuspendProvider
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.trading_core.corporate_action_source import load_record_distributions
from backend.services.trading_core.corporate_actions import DistributionState, advance_distributions
from backend.services.trading_core.errors import DataUnavailableError
from backend.services.trading_core.limit_price_provider import StkLimitPriceProvider
from backend.services.trading_core.models import PositionLot
from .contracts import AdvisoryAccountSnapshot
from .replay_config import REPLAY_KEY
from backend.services.advisory_historical_range.models import HistoricalRangeArtifactRefV1


class HistoricalReferenceMarket:
    def __init__(self, *, plan, clocks):
        self.plan, self.clocks = plan, clocks
        self.session = None

    def __enter__(self):
        self.session = sources.create_input_session(
            self.plan, self.clocks, consumer_scope="ADVISORY", run_id=self.plan["run_id"], max_bytes=64 * 1024**2
        )
        self.dataset = self.session.file_dataset
        return self

    def __exit__(self, *_):
        self.session.close()

    def rows(self, symbols):
        symbols = sorted(set(symbols))
        day = self.clocks.decision_date
        if not symbols:
            return {}
        if self.dataset is not None:
            from backend.data_service.frozen_dataset import raw_price_li

            limits = FileLimitPriceProvider(self.dataset).get_limit_prices(symbols, day)
            suspended = FileSuspendProvider(self.dataset).get_suspended_symbols(symbols, day)
            prices = self.dataset.h5("daily_pv", symbols, day, day, ["open", "close", "factor"])
            prices = {str(index[1]): row for index, row in prices.iterrows()}
            result = {}
            for symbol in symbols:
                price_row = prices.get(symbol)
                factor = float(price_row["factor"]) if price_row is not None else None
                values = {
                    field: float(price_row[field])
                    if price_row is not None and isfinite(float(price_row[field]))
                    else None
                    for field in ("open", "close")
                }
                if any(v is not None for v in values.values()) and (
                    factor is None or not isfinite(factor) or factor <= 0
                ):
                    raise DataUnavailableError("Advisory reference prices lack their raw-share adjustment factor")
                result[symbol] = {
                    field: float(raw_price_li(value, Decimal(str(factor))) / 1000) if value is not None else None
                    for field, value in values.items()
                }
                result[symbol].update(
                    suspended=suspended.get(symbol, {}).get("suspension_day_authority", {}).get("state")
                    == "FULL_DAY_SUSPENDED",
                    pre_close=limits[symbol].pre_close,
                    up_limit=limits[symbol].up_limit,
                    down_limit=limits[symbol].down_limit,
                )
            self.dataset.assert_unchanged()
            return result
        with capture_read_snapshot() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT ts_code,open_li/1000.0,close_li/1000.0 FROM market.kline_daily_raw
                WHERE trade_date=%s AND ts_code=ANY(%s)""",
                (day, symbols),
            )
            prices = {
                row[0]: {
                    "open": float(row[1]) if row[1] is not None else None,
                    "close": float(row[2]) if row[2] is not None else None,
                }
                for row in cur.fetchall()
            }
            cur.execute(
                "SELECT ts_code,trade_date,suspend_type,suspend_timing FROM market.suspend_d WHERE trade_date=%s AND ts_code=ANY(%s) AND suspend_type='S'",
                (day, symbols),
            )
            from backend.services.selection_center.suspension_provider import project_selection_suspension_days

            projected, _ = project_selection_suspension_days(
                [dict(zip(("ts_code", "trade_date", "suspend_type", "suspend_timing"), row)) for row in cur.fetchall()],
                symbols=symbols,
                required_dates=[day],
                usage="D_EFFECTIVE_MARKET_STATE",
            )
            if any(row["state"] == "UNRESOLVED" for row in projected):
                raise DataUnavailableError("Advisory reference suspension state is unresolved")
            suspended = {row["ts_code"] for row in projected if row["state"] == "FULL_DAY_SUSPENDED"}
            limits = StkLimitPriceProvider().get_limit_prices(symbols, day)
        return {
            symbol: {
                **prices.get(symbol, {"open": None, "close": None}),
                "suspended": symbol in suspended,
                "pre_close": limits[symbol].pre_close,
                "up_limit": limits[symbol].up_limit,
                "down_limit": limits[symbol].down_limit,
            }
            for symbol in symbols
        }


def build_historical_signal_snapshot(*, program, binding, clocks, prepared, predecessor, day_run_id,
                                     market_factory=HistoricalReferenceMarket):
    from backend.services.advisory_historical_range.list_transition import _core_episode
    from .signal import snapshot_from_state

    episodes = tuple(_core_episode(row) for row in predecessor.active_episodes)
    scores = prepared["days"][str(clocks.decision_date)]["main_lstm_2026"]
    top = sorted(scores, key=lambda s: (-scores[s], s))[:max(50, program.program_config["target_count"])]
    symbols = set(top) | {e.symbol for e in episodes}
    with market_factory(plan=program.selection_input_source_plan, clocks=clocks) as reader:
        rows = reader.rows(symbols)
    return snapshot_from_state(binding=binding, clocks=clocks, episodes=episodes, market=rows,
                               source_id=day_run_id)

    def distributions(self, symbols):
        return load_record_distributions(
            trade_date=self.clocks.decision_date, held_symbols=symbols, dataset=self.dataset
        )


def build_historical_snapshot(
    *,
    program,
    manifest,
    binding,
    clocks,
    prepared,
    predecessor,
    artifact_store,
    range_run_id,
    day_run_id,
    market_factory=HistoricalReferenceMarket,
):
    policy = program.runtime_config[REPLAY_KEY]
    old = None
    previous_hash = None
    if predecessor.day_receipt_ref is not None:
        previous_hash = predecessor.day_receipt_ref.semantic_content_hash
        previous = artifact_store.load(predecessor.day_receipt_ref)
        candidate = artifact_store.load(
            HistoricalRangeArtifactRefV1.model_validate(previous.payload["candidate_artifact_ref"])
        )
        receipt = candidate.payload["raw_inference_receipt"]["advisory_account_decision_receipt"]
        from .service import AdvisoryAccountDecisionService

        AdvisoryAccountDecisionService().verify_receipt(receipt)
        old = receipt["historical_account"]
        if old["range_run_id"] != range_run_id or old["account_id"] != binding.account_id:
            raise DataUnavailableError("Historical Advisory predecessor belongs to another reference book")
        pending_orders = receipt["plan"]["orders"]
        if date.fromisoformat(old["decision_date"]) >= clocks.decision_date:
            raise DataUnavailableError("Historical Advisory predecessor clocks are not increasing")
        cash = Decimal(old["cash_cny"])
        positions = {
            symbol: PositionLot.model_validate(
                {**lot, "available_quantity": lot["quantity"], "trade_date": str(clocks.decision_date)}
            )
            for symbol, lot in old["positions"].items()
        }
        distribution = DistributionState.model_validate(old["distribution_state"])
        last_marks = {symbol: float(value) for symbol, value in old["last_marks"].items()}
    else:
        if str(clocks.decision_date) != program.selection_input_source_plan["days"][0]["decision_date"]:
            raise DataUnavailableError("Only the first historical Advisory day may initialize a new reference book")
        cash, positions, distribution, last_marks, pending_orders = (
            Decimal(str(policy["initial_cash_cny"])),
            {},
            None,
            {},
            [],
        )
    clock_policy = policy["dividend_settlement"]
    no_terms_sha = canonical_json_sha256({"phase": "OPEN", "day": str(clocks.decision_date)})
    opening = advance_distributions(
        portfolio_id=binding.account_id,
        trade_date=clocks.decision_date,
        phase="OPEN",
        clock=clock_policy,
        state=distribution,
        positions=positions,
        record_terms=(),
        record_source_sha256=no_terms_sha,
    )
    cash += opening.cash_delta
    positions = opening.positions
    day_scores = prepared["days"][str(clocks.decision_date)]["main_lstm_2026"]
    topk = program.program_config["target_count"]
    top = sorted(day_scores, key=lambda s: (-day_scores[s], s))[:topk]
    all_symbols = (
        set(top)
        | set(positions)
        | {order["symbol"] for order in pending_orders}
        | set(opening.state.shares_receivable())
    )
    profile = manifest.source_evidence["r2719"]["accounts"][clock_policy]["original_profile"]
    exchange = profile["execution_policy"]["exchange"]
    references = []
    with market_factory(plan=program.selection_input_source_plan, clocks=clocks) as market:
        rows = market.rows(all_symbols)
        for order in sorted(pending_orders, key=lambda row: 0 if row["side"] == "SELL" else 1):
            symbol, side, quantity = order["symbol"], order["side"], order["shares"]
            row = rows[symbol]
            price = row["open"]
            if row["suspended"]:
                references.append({**order, "reference_status": "UNEXECUTABLE_SUSPENDED"})
                continue
            if price is None or not isfinite(price) or price <= 0:
                raise DataUnavailableError(
                    "Historical Advisory reference order lacks an authoritative next-open price",
                    context={"symbol": symbol, "trade_date": str(clocks.decision_date)},
                )
            if (side == "BUY" and price >= row["up_limit"]) or (side == "SELL" and price <= row["down_limit"]):
                references.append({**order, "reference_status": "UNEXECUTABLE_AT_LIMIT"})
                continue
            lot = positions.get(symbol)
            if side == "SELL":
                if lot is None or quantity > lot.available_quantity:
                    raise DataUnavailableError("Historical Advisory reference sell exceeds its own sellable shares")
                fee = max(
                    Decimal(str(exchange["min_cost"])),
                    Decimal(str(price)) * quantity * Decimal(str(exchange["close_cost"])),
                )
                cash += Decimal(str(price)) * quantity - fee
                if lot.quantity == quantity:
                    del positions[symbol]
                else:
                    positions[symbol] = lot.model_copy(
                        update={
                            "quantity": lot.quantity - quantity,
                            "available_quantity": lot.available_quantity - quantity,
                        }
                    )
            else:
                lot_size = exchange["trade_unit"]
                raw_price = Decimal(str(price))
                capacity = max(
                    0,
                    min(
                        int(cash // (raw_price * (1 + Decimal(str(exchange["open_cost"]))))),
                        int((cash - Decimal(str(exchange["min_cost"]))) // raw_price),
                    )
                    // lot_size
                    * lot_size,
                )
                quantity = min(quantity, capacity)
                if not quantity:
                    references.append({**order, "reference_status": "UNEXECUTABLE_REFERENCE_CASH"})
                    continue
                fee = max(
                    Decimal(str(exchange["min_cost"])),
                    Decimal(str(price)) * quantity * Decimal(str(exchange["open_cost"])),
                )
                cash -= Decimal(str(price)) * quantity + fee
                before = lot.quantity if lot else 0
                positions[symbol] = PositionLot(
                    portfolio_id=binding.account_id,
                    symbol=symbol,
                    quantity=before + quantity,
                    available_quantity=lot.available_quantity if lot else 0,
                    avg_cost=((lot.avg_cost * before if lot else 0) + price * quantity) / (before + quantity),
                    trade_date=clocks.decision_date,
                )
            references.append(
                {
                    **order,
                    "reference_status": "HYPOTHETICAL_REFERENCE_ONLY",
                    "reference_shares": quantity,
                    "reference_price_cny": price,
                    "reference_fee_cny": str(fee),
                }
            )
        if cash < 0:
            raise DataUnavailableError("Historical Advisory reference book has negative spendable cash")
        terms, terms_source = market.distributions(positions)
        closed = advance_distributions(
            portfolio_id=binding.account_id,
            trade_date=clocks.decision_date,
            phase="CLOSE",
            clock=clock_policy,
            state=opening.state,
            positions=positions,
            record_terms=terms,
            record_source_sha256=terms_source,
        )
        cash += closed.cash_delta
        positions = closed.positions
        needed = set(positions) | set(closed.state.shares_receivable()) | set(top)
        if needed - set(rows):
            rows.update(market.rows(needed - set(rows)))
        marks = {}
        for symbol in needed:
            row = rows[symbol]
            close = row["close"]
            if close is None and row["suspended"]:
                close = last_marks.get(symbol) or row["pre_close"]
            if close is None or not isfinite(close) or close <= 0:
                raise DataUnavailableError(
                    "Historical Advisory account needs a valid dated raw-share mark", context={"symbol": symbol}
                )
            marks[symbol] = close
        members = set(prepared["receipt"]["source_members"][str(clocks.data_cutoff)])
        state = {
            "schema_version": "advisory_reference_book_state_v1",
            "account_id": binding.account_id,
            "range_run_id": range_run_id,
            "day_run_id": day_run_id,
            "decision_date": str(clocks.decision_date),
            "previous_day_receipt_sha256": previous_hash,
            "source_plan_sha256": program.selection_input_source_plan["plan_hash"],
            "cash_cny": str(cash),
            "positions": {s: p.model_dump(mode="json") for s, p in positions.items()},
            "distribution_state": closed.state.model_dump(mode="json"),
            "last_marks": marks,
            "reference_orders": references,
            "market_rows_sha256": canonical_json_sha256(rows),
            "execution_evidence_level": "NEXT_OPEN_REFERENCE_NOT_ACTUAL_FILLS",
            "sellable_projection": "NEXT_SESSION_T_PLUS_ONE_FROM_PHYSICAL_SHARES",
        }
        snapshot = AdvisoryAccountSnapshot(
            owner_scope="ADVISORY",
            source_kind="VIRTUAL_PORTFOLIO",
            source_snapshot_id=day_run_id,
            source_ledger_sha256=canonical_json_sha256(state),
            account_id=binding.account_id,
            snapshot_stream_id=binding.snapshot_stream_id,
            package_id=binding.package_id,
            manifest_sha256=binding.manifest_sha256,
            decision_date=clocks.decision_date,
            data_cutoff=clocks.data_cutoff,
            target_trade_date=clocks.target_trade_date,
            state_as_of=datetime.combine(clocks.decision_date, time(15, 0), ZoneInfo("Asia/Shanghai")),
            spendable_cash_cny=float(cash),
            corporate_actions={
                "status": "RECONCILED",
                "receivable_value_cny": float(closed.state.receivable_value(marks)),
                "source_receipt_sha256": canonical_json_sha256(closed.state.model_dump(mode="json")),
                "as_of_trade_date": clocks.data_cutoff,
            },
            holdings={
                s: {
                    "physical_shares": p.quantity,
                    "sellable_shares": p.quantity,
                    "prior_mark_cny": marks[s],
                    "quoted": not rows[s]["suspended"],
                }
                for s, p in positions.items()
                if p.quantity > 0
            },
            buy_quotes={
                s: {"raw_price": marks[s], "minimum_shares": exchange["trade_unit"]}
                for s in top
                if s not in positions and not rows[s]["suspended"]
            },
            buy_blocked={s: "SUSPENDED" for s in top if s not in positions and rows[s]["suspended"]},
            sell_blocked={s: "SUSPENDED" for s in positions if rows[s]["suspended"]},
            forced_exits={s: "OUTSIDE_DATED_PIT_UNIVERSE" for s in positions if s not in members},
        )
    return snapshot, state
