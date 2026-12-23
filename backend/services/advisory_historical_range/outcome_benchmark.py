"""Immutable, operation-shared equal-weight benchmark for historical outcomes.

The frozen selection-effective layer is the policy's tradability/industry
universe. Each leg retains its exact own source revision and execution bars.
Native Phase1 benchmark valuation is performed once per decision/entry/exit
window; leaf outcomes bind the resulting evidence rather than revalue the legs.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from functools import lru_cache
from types import SimpleNamespace

from pydantic import BaseModel, ConfigDict, model_validator

from backend.services.advisory_phase1.outcome_engine import (
    CorporateActionEffect, FrozenEqualWeight, PositionPathValuationCore, SourceMemberBinding,
    TerminalDisposition, TerminalResolution, _MissingInput,
)
from backend.services.advisory_phase1.source_revision import SourceRevisionMemberInput, build_source_revision_set
from backend.services.trading_core.corporate_action_source import normalize_distributions, read_distribution_rows
from .canonical import canonical_json_sha256, canonicalize
from .models import HistoricalRangeArtifactKind, HistoricalRangeArtifactRefV1
from .outcome_source import HistoricalRangeOutcomeSourceError
from .outcome_source_fast import CompactDailyBar, CompactPricePath, CompactSymbolPathRequest, compact_source_bundle


@dataclass(frozen=True, slots=True)
class BenchmarkWindow:
    decision: date
    entry: date
    exit: date


@dataclass(frozen=True, slots=True)
class FrozenBenchmarkResult:
    artifact_ref: HistoricalRangeArtifactRefV1
    window_hash: str
    window: BenchmarkWindow
    net_return: Decimal | None
    gross_return: Decimal | None
    source_closed_at: datetime
    reason_code: str | None

    def bind(self, source):
        return HistoricalRangeBenchmarkInput(
            artifact_ref=self.artifact_ref, window_hash=self.window_hash,
            decision_trade_date=self.window.decision, entry_trade_date=self.window.entry, exit_trade_date=self.window.exit,
            net_return=self.net_return, gross_return=self.gross_return,
            source_closed_at=self.source_closed_at, reason_code=self.reason_code,
            source=SourceMemberBinding.model_validate(source.model_dump(mode="json")),
        )


class HistoricalRangeBenchmarkInput(BaseModel):
    """Small reference to an immutable native benchmark-window proof."""
    model_config = ConfigDict(extra="forbid", frozen=True)
    artifact_ref: HistoricalRangeArtifactRefV1
    window_hash: str
    decision_trade_date: date
    entry_trade_date: date
    exit_trade_date: date
    net_return: Decimal | None
    gross_return: Decimal | None
    source_closed_at: datetime
    reason_code: str | None
    source: SourceMemberBinding

    @model_validator(mode="after")
    def _closure(self):
        if (self.artifact_ref.artifact_kind is not HistoricalRangeArtifactKind.REQUEST
                or self.artifact_ref.payload_schema_version != "advisory_hr_benchmark_windows_v1"
                or self.source_closed_at.tzinfo is None or self.source_closed_at.utcoffset() is None
                or self.source.source_role != "BENCHMARK" or self.source.partition_content_hash != self.window_hash
                or not self.decision_trade_date < self.entry_trade_date <= self.exit_trade_date):
            raise ValueError("benchmark input does not bind its exact window and source")
        if (self.reason_code is None) != (self.net_return is not None and self.gross_return is not None):
            raise ValueError("benchmark numeric values and unavailable reason disagree")
        return self


class BenchmarkValuationCore(PositionPathValuationCore):
    def _cashflow_result(self, payload, *, evidence_only_field):
        persisted = {key: value for key, value in payload.items() if key != evidence_only_field}
        if (any(not value.is_finite() for value in persisted.values())
                or any(persisted[key] < 0 for key in ("entry_quantity", "exit_quantity", "buy_notional_yuan",
                    "sell_notional_yuan", "buy_fee_yuan", "sell_fee_yuan", "entry_cash_yuan", "residual_cash_yuan"))
                or persisted["buy_execution_price_yuan"] <= 0 or persisted["sell_execution_price_yuan"] <= 0):
            raise ValueError("benchmark cashflow violates the native valuation contract")
        return SimpleNamespace(terminal_value_yuan=persisted["terminal_value_yuan"])


@lru_cache(maxsize=128)
def _equal_weight(count):
    return FrozenEqualWeight(denominator=count)


class HistoricalRangeBenchmarkProvider:
    def __init__(self, *, inputs, source_provider, policy, request, store, resolved_request_hash):
        self._inputs = inputs
        self._source = source_provider
        self._policy = policy
        self._request = request
        self._store = store
        self._resolved_request_hash = resolved_request_hash
        self._label = datetime.combine(request.label_as_of_trade_date, time(23, 59, 59), tzinfo=UTC)
        self._results = {}
        self._dividends = {}
        self._action_source_available = False
        self._terminal = TerminalResolution(disposition=TerminalDisposition.NONE)

    def _windows(self):
        calendar = self._policy.calendar
        windows = set()
        for day in self._inputs.benchmark_rosters:
            for horizon in self._request.horizons:
                _, entry, _, exit_day = calendar.timeline(decision_date=day, horizon_trading_days=horizon)
                windows.add(BenchmarkWindow(day, entry, exit_day))
        for (_, kind, _, _), metadata in self._inputs._metadata.items():
            if kind != "EPISODE" or not metadata["episode_closed"]:
                continue
            day = metadata["decision_trade_date"]
            entry = calendar.next_trading_day(day)
            earliest = calendar.next_trading_day(entry)
            exit_day = metadata["end_decision_trade_date"]
            windows.add(BenchmarkWindow(day, entry, max(earliest, exit_day)))
            windows.add(BenchmarkWindow(day, entry, max(earliest, calendar.next_trading_day(exit_day))))
        return sorted(windows, key=lambda item: (item.decision, item.entry, item.exit))

    def _load_actions(self):
        # Only the registered DB route may read the DB distribution authority.
        # A file route without a frozen distribution component stays unavailable.
        if self._request.database_source_binding is None:
            return
        symbols = sorted({symbol for _, members in self._inputs.benchmark_rosters.values() for symbol in members})
        with self._source._conn_factory() as connection:
            connection.set_session(readonly=True, autocommit=False)
            rows = read_distribution_rows(min(self._inputs.benchmark_rosters), self._label.date(), symbols,
                                          connection=connection)
            connection.rollback()
        groups = defaultdict(list)
        for row in rows:
            groups[row["ts_code"]].append(row)
        for symbol, values in groups.items():
            self._dividends[symbol] = tuple(values)
        self._action_source_available = True

    def prepare(self):
        if self._policy.benchmark.universe_layer != "tradability_industry_universe":
            raise ValueError("the registered benchmark layer has no historical source adapter")
        if not self._inputs.benchmark_rosters:
            raise ValueError("benchmark requires the verified selection-effective roster")
        self._load_actions()
        entries = []
        for window in self._windows():
            row = self._evaluate(window)
            row = canonicalize(row)
            window_hash = canonical_json_sha256(row)
            entries.append({"window_hash": window_hash, "evidence": row})
            self._results[window] = (window_hash, row)
        artifact = self._store.publish_payload(
            artifact_kind=HistoricalRangeArtifactKind.REQUEST,
            producer_contract_version="advisory_hr_benchmark_v1",
            payload_schema_version="advisory_hr_benchmark_windows_v1",
            resolved_request_hash=self._resolved_request_hash,
            payload={"range_run_id": self._request.range_run_ids[0],
                     "policy_bundle_hash": self._request.policy_bundle_hash,
                     "label_as_of_trade_date": self._label.date().isoformat(), "windows": entries},
            upstream_refs=tuple(sorted({ref for ref, _ in self._inputs.benchmark_rosters.values()},
                                       key=lambda ref: ref.semantic_content_hash)),
        )
        self._results = {window: FrozenBenchmarkResult(
            artifact.ref, digest, window, Decimal(row["net_return"]) if row["net_return"] is not None else None,
            Decimal(row["gross_return"]) if row["gross_return"] is not None else None,
            self._label, row["reason_code"],
        ) for window, (digest, row) in self._results.items()}

    def get(self, decision, entry, exit_day):
        return self._results.get(BenchmarkWindow(decision, entry, exit_day))

    def _evaluate(self, window):
        ref, symbols = self._inputs.benchmark_rosters[window.decision]
        evidence = {"decision_trade_date": window.decision, "entry_trade_date": window.entry,
                    "exit_trade_date": window.exit, "roster_ref": ref.model_dump(mode="json"),
                    "symbols": symbols, "net_return": None, "gross_return": None,
                    "reason_code": None, "gaps": [], "legs": []}
        if not symbols:
            evidence["reason_code"] = "ADVISORY_HR_BENCHMARK_EMPTY_FROZEN_LAYER"
            return evidence
        if window.exit > self._label.date():
            evidence["reason_code"] = "ADVISORY_HR_BENCHMARK_WINDOW_NOT_DUE"
            return evidence
        if not self._action_source_available:
            evidence["reason_code"] = "ADVISORY_HR_BENCHMARK_DISTRIBUTION_SOURCE_UNAVAILABLE"
            return evidence
        roster_hash = canonical_json_sha256({"ref": ref.model_dump(mode="json"), "symbols": symbols})
        constituent = SourceMemberBinding(source_role="BENCHMARK_CONSTITUENTS",
            source_member_key=roster_hash, partition_content_hash=roster_hash)
        legs = []
        for symbol in symbols:
            try:
                leg, proof = self._leg(symbol, window, len(symbols))
                legs.append(leg)
                evidence["legs"].append(proof)
            except (HistoricalRangeOutcomeSourceError, ValueError) as exc:
                evidence["gaps"].append({"symbol": symbol, "reason": str(exc),
                                          "context": getattr(exc, "context", {})})
        if len(legs) != len(symbols):
            evidence["reason_code"] = "ADVISORY_HR_BENCHMARK_LEG_SOURCE_UNAVAILABLE"
            return evidence
        weight = _equal_weight(len(symbols))
        # All legs have one verified market path for their unique frozen symbol.
        # The native benchmark formula needs no per-leg Pydantic reconstruction.
        if tuple(leg.symbol for leg in legs) != symbols or len(symbols) != len(set(symbols)):
            raise ValueError("benchmark leg roster differs from its frozen equal-weight universe")
        portfolio = SimpleNamespace(universe_layer=self._policy.benchmark.universe_layer,
                                    constituent_source=constituent, legs=tuple(legs))
        constituent_hash = canonical_json_sha256(canonicalize({
            "universe_layer": portfolio.universe_layer,
            "constituent_source": constituent.model_dump(mode="python"),
            "constituents": [{"symbol": symbol, "frozen_weight": weight.model_dump(mode="python")} for symbol in symbols],
        }))
        native_request = SimpleNamespace(benchmark=portfolio, policies=self._policy, label_as_of_ts=self._label,
            label_source_revision_set=SimpleNamespace(members=(SimpleNamespace(
                member_key=constituent.source_member_key, available_at_max=self._label),)))
        try:
            net, gross, _closed = BenchmarkValuationCore()._benchmark_returns(native_request, window.entry, window.exit)
        except _MissingInput as exc:
            evidence["reason_code"] = "ADVISORY_HR_BENCHMARK_LEG_EXECUTION_UNAVAILABLE"
            evidence["gaps"].append({"reason": exc.reason_code, "source_role": exc.source_role})
            return evidence
        evidence["net_return"] = net
        evidence["gross_return"] = gross
        evidence["portfolio_constituent_hash"] = constituent_hash
        return evidence

    def _leg(self, symbol, window, count):
        rows = self._source._load_symbol_rows_as_of(symbol=symbol, start_trade_date=window.decision,
            end_trade_date=window.exit, label_as_of_trade_date=self._label.date())
        member_inputs, registry = self._source._source_revision_inputs(symbol=symbol,
            start_trade_date=window.decision, end_trade_date=window.exit, label_as_of_ts=self._label, rows=rows)
        bundle = compact_source_bundle(member_inputs=member_inputs, query_registry_hash=registry, label_as_of_ts=self._label)
        request = CompactSymbolPathRequest(symbol=symbol, start_trade_date=window.decision, end_trade_date=window.exit,
            label_as_of_trade_date=self._label.date(), source_available_at=self._label,
            price_source=bundle.price_source, adjustment_source=bundle.adjustment_source,
            tradability_source=bundle.tradability_source,
            expected_source_revision_set_hash=bundle.source_revision_set.source_revision_set_hash)
        _, bars, missing = self._source._symbol_path_inputs(request, rows=rows)
        if missing:
            raise ValueError(f"benchmark missing trading dates: {missing}")
        marks = {bar["trade_date"]: CompactDailyBar.create(**bar) for bar in bars
                 if bar["trade_date"] in {window.entry, window.exit}}
        entry, exit_bar = marks.get(window.entry), marks.get(window.exit)
        if entry is None or exit_bar is None:
            raise ValueError(f"benchmark endpoint missing: {window.entry}/{window.exit}")
        if entry.open_li is None or entry.adj_factor is None:
            raise ValueError(f"benchmark entry mark unavailable: {window.entry}")
        if entry.entry_executable and (exit_bar.close_li is None or exit_bar.adj_factor is None or not exit_bar.sell_executable):
            raise ValueError(f"benchmark exit mark or sell unavailable: {window.exit}")
        def relevant(row):
            start, end = window.entry.isoformat(), window.exit.isoformat()
            return any(start <= (row.get(field) or "") <= end for field in ("record_date", "ex_date"))

        raw_rows = tuple(sorted((row for row in self._dividends.get(symbol, ()) if relevant(row)),
                                key=canonical_json_sha256))
        terms = normalize_distributions(raw_rows)
        actions = []
        confirmed_dates = set()
        for term in terms:
            if term.known_at > self._label.date():
                raise ValueError(f"distribution terms not known by benchmark label: {term.record_date}/{term.ex_date}")
            if window.entry <= term.ex_date <= window.exit:
                confirmed_dates.add(term.ex_date)
            # The frozen window buys at the entry open and sells at the exit
            # close; it has no remaining shares at the exit-day record close.
            if not window.entry <= term.record_date < window.exit:
                continue
            if term.ex_date > window.exit:
                raise ValueError(f"distribution entitlement not fully within benchmark window: {term.record_date}/{term.ex_date}")
            source_ref = SourceMemberBinding(source_role="CORPORATE_ACTION", source_member_key=term.terms_sha256,
                                             partition_content_hash=term.source_rows_sha256)
            actions.append(CorporateActionEffect(symbol=symbol, effective_trade_date=term.ex_date,
                quantity_multiplier=Decimal("1") + term.stock_per_record_share,
                cashflow_yuan_per_share=term.cash_yuan_per_record_share,
                rights_subscription_cash_required_yuan_per_share=Decimal("0"),
                source_available_at=datetime.combine(term.known_at, time(23,59,59), tzinfo=UTC), source=source_ref))
        previous = None
        for bar in bars:
            trade_date, factor = bar["trade_date"], bar["adj_factor"]
            if trade_date < window.entry or factor is None:
                continue
            if previous is not None and previous != factor and trade_date not in confirmed_dates:
                raise ValueError(f"unexplained benchmark adjustment on {trade_date}")
            previous = factor
        price_path = CompactPricePath.create(symbol, (entry, exit_bar))
        leg = SimpleNamespace(symbol=symbol, frozen_weight=_equal_weight(count), price_path=price_path,
                              corporate_actions=tuple(actions), terminal=self._terminal)
        # Persist endpoint evidence exactly once with common source bindings;
        # the native bar SHA still binds every raw field and the window hashes
        # bind the complete path used to check adjustment changes.
        mark_fields = ("trade_date", "open_li", "high_li", "low_li", "close_li", "adj_factor",
                       "entry_executable", "sell_executable", "source_hash")
        return leg, {"symbol": symbol, "source_revision_set_hash": bundle.source_revision_set.source_revision_set_hash,
                     "distribution_rows_hash": canonical_json_sha256(raw_rows), "distribution_rows": raw_rows,
                     "source_bindings": [binding.model_dump(mode="json") for binding in
                         (bundle.price_source, bundle.adjustment_source, bundle.tradability_source)],
                     "marks": [{name: getattr(bar, name) for name in mark_fields} for bar in (entry, exit_bar)],
                     "corporate_actions": [action.model_dump(mode="json") for action in actions]}


def bind_benchmark_source(bundle, result):
    """Append the benchmark window proof to the existing canonical source revision set."""
    if result is None:
        return bundle, None
    compact = hasattr(bundle, "member_inputs")
    if compact:
        original = bundle.member_inputs
        registry_hash = bundle.query_registry_hash
        label = bundle.source_revision_set.label_as_of_ts
    else:
        original = tuple(member.model_dump(mode="python", exclude={"partition_key_hash", "availability_event_hash", "member_key"})
                         for member in bundle.source_revision_set.members)
        registry_hash = bundle.source_revision_set.query_registry_hash
        label = bundle.source_revision_set.label_as_of_ts
    member = dict(original[0], source_role="BENCHMARK", dataset_name="advisory.frozen_benchmark_windows",
        query_template_id="advisory_hr_benchmark_window_v1", query_template_hash=canonical_json_sha256("advisory_hr_benchmark_window_v1"),
        revision_id="benchmark-"+result.window_hash[:32], schema_fingerprint="advisory_hr_benchmark_windows_v1",
        row_count=1, partition_content_hash=result.window_hash, quality_status="PASS" if not result.reason_code else "PENDING",
        reason_codes=(result.reason_code,) if result.reason_code else ())
    registry = canonical_json_sha256({"market_registry": registry_hash, "benchmark": "advisory_hr_benchmark_window_v1"})
    if compact:
        updated = compact_source_bundle(member_inputs=(*original, member), query_registry_hash=registry, label_as_of_ts=label)
        return updated, result.bind(updated.benchmark_source)
    source_set = build_source_revision_set(query_registry_hash=registry, requested_source_cutoff=label,
        label_as_of_ts=label, research_only=True, members=[SourceRevisionMemberInput(**value) for value in (*original,member)])
    benchmark = next(m for m in source_set.members if m.source_role=="BENCHMARK")
    binding = SourceMemberBinding(source_role="BENCHMARK",source_member_key=benchmark.member_key,
                                  partition_content_hash=benchmark.partition_content_hash)
    return bundle.model_copy(update={"source_revision_set":source_set}), result.bind(binding)
