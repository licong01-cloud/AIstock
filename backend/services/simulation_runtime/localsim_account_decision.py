"""LocalSIM transport from shared role scores to a frozen daily decision."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from typing import Any

from backend.db.pg_pool import capture_read_snapshot
from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.selection_center.models import SelectionCandidate
from backend.services.simulation_signal.contracts import DailySelectionEvidence
from backend.services.simulation_signal.strategy_package_selection import StrategyPackageSelectionResult
from backend.services.strategy_package.account_decision_contract import uses_account_decision
from backend.services.strategy_package.account_decision_worker import AccountDecisionWorker
from backend.services.strategy_package.r2719_account_decision import AccountDecisionHolding, build_account_decision
from backend.services.strategy_package.r2719_policy import EntryQuote, GraphPair
from backend.services.strategy_package.repository import StrategyPackageRepository
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError

from .localsim_input_source_plan import current_source_plan, day_route, freeze_replay_plan
from .localsim_file_inputs import current_file_dataset
from .selection_progress import check_budget, node_completed
from .models import SimulationBrokerBackend

ROLE_STRATEGY_FAMILY = "r2719"


def _strategy_config(release):
    profile = release.release_config_json.get("metadata", {}).get("localsim_runtime_profile_config") or {}
    return (profile.get("runtime_variant_materialized_config") or {}).get("strategy_config") or {}


def is_account_decision_release(release) -> bool:
    return _strategy_config(release).get("strategy_family") == ROLE_STRATEGY_FAMILY


def distribution_clock(release):
    return _strategy_config(release)["dividend_settlement"]


def previous_account_session(trade_date):
    plan = current_source_plan()
    if plan is not None:
        return _clocks(plan, trade_date).data_cutoff
    with capture_read_snapshot() as conn, conn.cursor() as cur:
        cur.execute("""SELECT max(cal_date) FROM market.trading_calendar
                       WHERE is_trading AND cal_date < %s""", (trade_date,))
        result = cur.fetchone()[0]
    if result is None:
        raise DataUnavailableError("LocalSIM account decision has no preceding exchange session")
    return result


@dataclass(frozen=True)
class LocalSimRoleSignals:
    manifest: Any
    plan: dict
    clocks: SelectionSignalDayV1
    main_scores: dict[str, float]
    last_buy_scores: dict[str, float]
    source_receipt: dict
    execution_pit_members: frozenset[str] | None


def _clocks(plan, trade_date):
    row = next((row for row in plan["days"] if row["decision_date"] == str(trade_date)), None)
    if row is None:
        raise DataUnavailableError("Account decision source plan has no requested trade date")
    return SelectionSignalDayV1(*(date.fromisoformat(row[key]) for key in
                                 ("decision_date", "data_cutoff", "target_trade_date")))


def _execution_pit_members(plan, trade_date):
    route = day_route(plan, trade_date)
    policy = plan["native_policy"]
    if route["source"] == "DATASET_FILES":
        dataset = current_file_dataset(required=True)
        members = dataset.members(trade_date, universe_key=policy["universe_key"])
        source_identity = dataset.identity
    else:
        from backend.services.canonical_pit_inference_boundary import resolve_inference_pit_identity
        from backend.services.stock_universe_pit_service import StockUniversePitService

        identity = resolve_inference_pit_identity(
            plan["runtime_pit_identity"], version_tag="localsim_account_execution", allow_active_canonical_pointer=False,
        )
        pit = identity.binding
        with capture_read_snapshot():
            members = StockUniversePitService().get_eligible_codes(
                trade_date=trade_date, universe_key=pit.universe_key, ensure=False,
                authority_binding=pit, consumer="inference_engine",
            )
        source_identity = canonical_json_sha256(identity.as_dict())
    if not members:
        raise DataUnavailableError("Account decision execution-day PIT members are missing",
                                   context={"trade_date": str(trade_date), "source": route["source"]})
    return frozenset(members), {
        "source": route["source"], "source_identity": source_identity, "trade_date": str(trade_date),
        "members_sha256": canonical_json_sha256(sorted(members)),
    }


class LocalSimAccountDecisionService:
    def __init__(self, *, package_repository=None, worker=None):
        self.package_repository = package_repository or StrategyPackageRepository()
        self.worker = worker or AccountDecisionWorker(temporary_root=Path("X:/AIstock_temp/LOCALSIM/account-decision"))

    def _manifest(self, release):
        manifest = self.package_repository.get(release.package_id).current_manifest()
        if manifest.manifest_sha256 != release.manifest_sha256 or not uses_account_decision(manifest):
            raise RuntimeConfigInvalidError("LocalSIM account strategy disagrees with its immutable package")
        accounts = manifest.source_evidence["r2719"]["accounts"]
        strategy = _strategy_config(release)
        clock = strategy.get("dividend_settlement")
        if clock not in accounts or accounts[clock]["original_profile"]["strategy_config"] != strategy:
            raise RuntimeConfigInvalidError("LocalSIM account decision requires the bound variant's original strategy parameters")
        return manifest

    @staticmethod
    def _live_database_plan(manifest, release, trade_date, runtime_config):
        with capture_read_snapshot() as conn, conn.cursor() as cur:
            cur.execute("""SELECT cal_date FROM market.trading_calendar
                           WHERE is_trading AND cal_date <= %s ORDER BY cal_date DESC LIMIT 1000""", (trade_date,))
            calendar = sorted(row[0] for row in cur.fetchall())
        run_id = "lsroles_live_" + canonical_json_sha256([release.release_hash, str(trade_date)])[:24]
        return freeze_replay_plan(
            mode="DATABASE_ONLY", run_id=run_id, manifest=manifest, runtime_config=runtime_config,
            calendar=calendar, trading_days=(trade_date,),
        )

    @staticmethod
    def _file_block(plan, trade_date):
        all_days = tuple(date.fromisoformat(row["decision_date"]) for row in plan["days"])
        for block in sources.prediction_date_blocks(all_days, block_size=32, source_plan=plan,
                                                    native_file_block_size=32):
            if trade_date in block:
                return tuple(_clocks(plan, day) for day in block)
        raise DataUnavailableError("Account decision file source block is missing")

    def prepare_range(self, *, release, plan, dates):
        manifest = self._manifest(release)
        blocks = set()
        for trade_date in dates:
            clocks = _clocks(plan, trade_date)
            if sources.resolve_prediction_source(plan, clocks)["source"] != "DATASET_FILES":
                continue
            block = self._file_block(plan, trade_date)
            if block not in blocks:
                self.worker.run_roles(manifest=manifest, plan=plan, clocks=block)
                blocks.add(block)

    def run_selection(self, *, binding, release, trade_date, data_source, runtime_config, created_by):
        if binding.broker_backend is not SimulationBrokerBackend.LOCAL_SIM:
            raise RuntimeConfigInvalidError("Role-separated account decisions require the LocalSIM account")
        manifest = self._manifest(release)
        plan = current_source_plan()
        if plan is None:
            plan = self._live_database_plan(manifest, release, trade_date, runtime_config)
        clock = _clocks(plan, trade_date)
        route = sources.resolve_prediction_source(plan, clock)
        first_stage = (self._file_block(plan, trade_date) if route["source"] == "DATASET_FILES" else (clock,))
        check_budget()
        predicted = self.worker.run_roles(manifest=manifest, plan=plan, clocks=first_stage)
        role_scores = predicted["days"][str(trade_date)]
        main = role_scores["main_lstm_2026"]
        last_buy = role_scores["last_buy_lstm_2024"]
        if not main or not set(main) <= set(predicted["receipt"]["source_members"][str(clock.data_cutoff)]):
            raise DataUnavailableError("Account decision main scores are outside the frozen stock pool")
        allowed = None
        risk_receipt = None
        if _strategy_config(release)["params"]["risk_policy_enabled"]:
            allowed, risk_receipt = _execution_pit_members(plan, trade_date)
            main = {symbol: value for symbol, value in main.items() if symbol in allowed}
            if not main:
                raise DataUnavailableError("Account decision has no scores within the execution-day PIT universe")
        node_completed()
        ranking = sorted(main, key=lambda symbol: (-main[symbol], symbol))
        profile = manifest.source_evidence["r2719"]["accounts"][_strategy_config(release)["dividend_settlement"]]["original_profile"]
        top = [SelectionCandidate(symbol=stock, rank=i, score=main[stock])
               for i, stock in enumerate(ranking[:profile["portfolio_policy"]["topk"]], 1)]
        receipt = {k: v for k, v in predicted["receipt"].items() if k != "source_members"}
        receipt.update(request_sha256=predicted["request_sha256"], scores_sha256=canonical_json_sha256(role_scores))
        if risk_receipt is not None:
            receipt["execution_pit"] = risk_receipt
        evidence_payload = {
            "schema_version": "localsim_account_role_signal_v1", "package_id": binding.package_id,
            "manifest_sha256": manifest.manifest_sha256, "release_id": release.release_id, "release_hash": release.release_hash,
            "clocks": clock.to_dict(), "data_source": data_source, "source_plan_sha256": plan["plan_hash"],
            "role_inputs": receipt, "selected_candidates": [item.model_dump(mode="json") for item in top],
        }
        artifact_hash = canonical_json_sha256(evidence_payload)
        evidence = DailySelectionEvidence(
            evidence_id=f"dse_{artifact_hash[:16]}", target_trade_date=trade_date, cutoff_date=clock.data_cutoff,
            package_id=binding.package_id, manifest_sha256=manifest.manifest_sha256, release_id=release.release_id,
            release_hash=release.release_hash, runtime_profile_version_id=release.runtime_profile_version_id,
            runtime_profile_hash=release.runtime_profile_sha256, source_type="account_decision_role_scores",
            data_source=data_source, candidate_count=len(top), excluded_count=0, artifact_hash=artifact_hash,
            evidence_payload_json=evidence_payload, created_by=created_by,
        )
        return StrategyPackageSelectionResult(
            runtime_config=runtime_config, package_results={binding.package_id: top}, aggregate_results=top,
            excluded_results={binding.package_id: []}, manifest_sha256_by_package={binding.package_id: manifest.manifest_sha256},
            evidence_by_package={binding.package_id: evidence},
            account_decision_signals=LocalSimRoleSignals(manifest, plan, clock, main, last_buy, receipt, allowed),
        )

    def build_account_plan(self, *, selection, release, context, pre_trade_tradability):
        from backend.services.simulation_data.daily_context import DailyTradingSymbolFactV1, DailyTradingSymbolFactV2
        from backend.services.simulation_data.frozen_file_adapters import FileLimitPriceProvider
        from backend.services.trading_core.limit_price_provider import StkLimitPriceProvider

        signals = selection.account_decision_signals
        if not isinstance(signals, LocalSimRoleSignals) or context.cash is None:
            raise DataUnavailableError("LocalSIM account decision needs role scores and settled pre-trade cash")
        if context.account_decision_receivables_cny is None:
            raise DataUnavailableError(
                "LocalSIM account decision needs corporate-action balances bound to the settled portfolio",
                context={"reason_code": "LOCALSIM_ACCOUNT_DECISION_CLEARING_UNAVAILABLE",
                         "trade_date": str(signals.clocks.target_trade_date)},
            )
        strategy = _strategy_config(release)
        profile = signals.manifest.source_evidence["r2719"]["accounts"][strategy["dividend_settlement"]]["original_profile"]
        params = {**strategy["params"], "topk": profile["portfolio_policy"]["topk"]}
        ranking = tuple(sorted(signals.main_scores, key=lambda stock: (-signals.main_scores[stock], stock)))
        candidates = [stock for stock in ranking[:params["topk"]] if stock not in context.current_positions]
        distribution = context.distribution_state
        ex_symbols = set()
        if distribution is not None:
            marked_symbols = context.current_positions.keys() | distribution.shares_receivable().keys()
            ex_symbols = {fact.symbol for fact in distribution.facts if fact.operation == "RECOGNIZE"} & marked_symbols
        quote_symbols = sorted(set(candidates) | ex_symbols)
        dataset = current_file_dataset()
        if context.market_data_source == "TDX_REALTIME":
            quotes = {}
            for stock in quote_symbols:
                reference = pre_trade_tradability.get(stock, {}).get("daily_trading_context") or {}
                schema = reference.get("schema_version")
                if schema == "daily_trading_context_reference_v2":
                    quotes[stock] = DailyTradingSymbolFactV2.model_validate(reference["symbol_fact"])
                elif schema == "daily_trading_context_reference_v1":
                    quotes[stock] = DailyTradingSymbolFactV1.model_validate(reference["symbol_fact"])
        else:
            prices = FileLimitPriceProvider(dataset) if dataset is not None else StkLimitPriceProvider()
            quotes = prices.get_limit_prices(quote_symbols, signals.clocks.target_trade_date) if quote_symbols else {}
        lot = profile["execution_policy"]["exchange"]["trade_unit"]
        reference_prices = {symbol: float(value.pre_close) for symbol, value in quotes.items()
                            if value.pre_close is not None and value.pre_close > 0}
        buy_quotes = {symbol: EntryQuote(reference_prices[symbol], lot) for symbol in candidates
                      if symbol in reference_prices}
        unpriced = [stock for stock in candidates if stock not in buy_quotes
                    and pre_trade_tradability.get(stock, {}).get("is_tradable", True)]
        if unpriced:
            raise DataUnavailableError("LocalSIM account decision buy seats lack authoritative pre-close prices",
                                       context={"symbols": unpriced, "trade_date": str(signals.clocks.target_trade_date)})
        if ex_symbols - reference_prices.keys():
            raise DataUnavailableError(
                "LocalSIM ex-date holdings need the exchange's raw ex-rights reference price",
                context={"reason_code": "LOCALSIM_EX_RIGHTS_REFERENCE_UNAVAILABLE",
                         "symbols": sorted(ex_symbols - reference_prices.keys())},
            )
        account_prices = {**context.current_prices, **{symbol: reference_prices[symbol] for symbol in ex_symbols}}
        receivables = (float(distribution.receivable_value(account_prices)) if distribution is not None
                       else context.account_decision_receivables_cny)
        holdings = {symbol: AccountDecisionHolding(
            int(position.quantity), int(position.available_quantity), account_prices.get(symbol),
            account_prices.get(symbol, 0) > 0,
        ) for symbol, position in context.current_positions.items()}
        graph_lookup = {}

        def load_graph(pair):
            found = self.worker.run_roles(
                manifest=signals.manifest, plan=signals.plan, clocks=(signals.clocks,), graph_pair=pair,
            )
            graph_lookup.update(request_sha256=found["request_sha256"], **found["receipt"])
            if signals.source_receipt["source"] == "DATABASE" and (
                signals.source_receipt.get("database_revision") is None
                or signals.source_receipt["database_revision"] != found["receipt"].get("database_revision")
            ):
                raise DataUnavailableError("LocalSIM role models observed different database input revisions",
                                           context={"reason_code": "LOCALSIM_ACCOUNT_ROLE_SOURCE_CHANGED"})
            graph = found["graph"]
            return GraphPair(tuple(tuple(x) for x in graph["residuals"]),
                             tuple(graph["breadth"]) if graph["breadth"] is not None else None) if graph else None

        forced_exits = set(holdings) - signals.execution_pit_members if signals.execution_pit_members is not None else set()
        native = build_account_decision(
            signal_date=signals.clocks.data_cutoff, scores=signals.main_scores, ranking=ranking,
            last_buy_scores=signals.last_buy_scores, holdings=holdings, spendable_cash_cny=context.cash,
            receivable_value_cny=receivables, buy_quotes=buy_quotes,
            forced_exits=forced_exits, sell_blocked=set(),
            graph_pair=load_graph, params=params,
        )
        input_hash = canonical_json_sha256({
            "signal": signals.source_receipt, "cash": context.cash, "receivables": receivables,
            "holdings": {s: asdict(v) for s, v in holdings.items()},
            "buy_quotes": {s: asdict(v) for s, v in buy_quotes.items()},
            "graph_lookup": {k: v for k, v in graph_lookup.items() if k != "source_members"},
            "pre_trade_tradability": pre_trade_tradability, "variant": strategy, "forced_exits": sorted(forced_exits),
        })
        return native, input_hash
