"""Unified event-risk policy for selection, Paper v2, and future QE wiring.

The first implemented provider is the ST PIT universe. Announcement-risk
events will map into the same decision contract, so trading adapters do not
need a second architecture when announcement warnings are enabled later.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field

from backend.db.pg_pool import get_conn
from backend.services.selection_center.canonical_pit_runtime import SelectionPitRuntimeLease
from backend.services.selection_center.models import SelectionCandidate, SelectionExclusion, TargetPosition
from backend.services.selection_center.prospective_evidence import (
    CandidateStageName,
    RiskAdjustmentResult,
    StageReceiptStatus,
    build_stage_receipt,
    canonical_evidence_json_sha256,
)
from backend.services.selection_center.runtime_profile import RuntimeRiskPolicyProfile
from backend.services.stock_universe_pit_service import require_live_st_pit_universe_key
from backend.services.trading_core.errors import (
    ArtifactGenerationFailedError,
    DataUnavailableError,
    RuntimeConfigInvalidError,
    UnsupportedFeatureError,
)
from backend.services.trading_core.models import PositionLot


class RiskDecision(BaseModel):
    model_config = ConfigDict(extra="forbid")

    symbol: str
    can_buy: bool = True
    force_exit: bool = False
    hold_only: bool = False
    sell_only: bool = False
    position_target_override: int | None = None
    score_multiplier: float = 1.0
    score_delta: float = 0.0
    rank_penalty: float = 0.0
    max_weight_multiplier: float | None = None
    reason_codes: list[str] = Field(default_factory=list)
    source_events: list[dict[str, Any]] = Field(default_factory=list)

    def merge(self, other: "RiskDecision") -> "RiskDecision":
        return RiskDecision(
            symbol=self.symbol,
            can_buy=self.can_buy and other.can_buy,
            force_exit=self.force_exit or other.force_exit,
            hold_only=self.hold_only or other.hold_only,
            sell_only=self.sell_only or other.sell_only,
            position_target_override=(
                0
                if self.position_target_override == 0 or other.position_target_override == 0
                else self.position_target_override
                if self.position_target_override is not None
                else other.position_target_override
            ),
            score_multiplier=self.score_multiplier * other.score_multiplier,
            score_delta=self.score_delta + other.score_delta,
            rank_penalty=self.rank_penalty + other.rank_penalty,
            max_weight_multiplier=self._merge_cap(self.max_weight_multiplier, other.max_weight_multiplier),
            reason_codes=_dedupe([*self.reason_codes, *other.reason_codes]),
            source_events=[*self.source_events, *other.source_events],
        )

    @staticmethod
    def _merge_cap(left: float | None, right: float | None) -> float | None:
        if left is None:
            return right
        if right is None:
            return left
        return min(left, right)


def _canonical_event_known_date(source, published, effective, metadata) -> date:
    # Canonical snapshot/terminal rows carry the dated observation or lifecycle
    # effective date. Announcement rows carry their publication knowledge clock.
    if source in {"market.stock_st", "market.stock_st_initial", "market.stock_basic"}:
        known = effective
    elif source == "market.stock_st_events":
        known = published
        if known is None and isinstance(metadata, dict) and metadata.get("known_date"):
            known = date.fromisoformat(metadata["known_date"])
    else:
        raise ValueError("unknown canonical PIT event source")
    if type(known) is not date:
        raise ValueError("canonical PIT event has no provable knowledge date")
    return known


def confirmed_st_exit_decisions(
    *, symbols: list[str], trade_date: date, cutoff_date: date,
    profile: RuntimeRiskPolicyProfile, conn_factory=get_conn,
    event_loader=None, eligibility_provider=None,
) -> dict[str, RiskDecision]:
    """Resolve explicit ST events using the very same canonical PIT authority.

    Absence from the eligible universe alone can also mean IPO/delist or
    missing evidence. It is never proof that a holding became ST.
    """
    if not symbols:
        return {}
    if cutoff_date >= trade_date or profile.canonical_pit_runtime_lease is None:
        raise DataUnavailableError("ST exit requires a frozen PIT lease and prior data cutoff",
                                   context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
    lease = SelectionPitRuntimeLease.from_mapping(profile.canonical_pit_runtime_lease)
    lease.require_trade_date(cutoff_date)
    requested = sorted(set(symbols))
    if event_loader is None:
        def event_loader():
            with conn_factory() as conn, conn.cursor() as cur:
                cur.execute("""
                    SELECT ts_code, event_kind, action_date, source, source_pub_date,
                           source_effective_date, terminal, metadata
                    FROM market.stock_universe_pit_events
                    WHERE universe_key=%s AND rule_version=%s AND ts_code=ANY(%s)
                      AND event_kind IN ('st_negative','st_restore','delist_event','delisted',
                                         'paused_listing','delisting_confirmed') AND action_date<=%s
                """, (lease.universe_key, lease.rule_version, requested, trade_date))
                return cur.fetchall()
    try:
        non_st_kinds = {"delist_event", "delisted", "paused_listing", "delisting_confirmed"}
        events = []
        terminal_symbols = set()
        for symbol, kind, action_date, source, published, effective, terminal, metadata in event_loader():
            known = _canonical_event_known_date(source, published, effective, metadata)
            if (symbol not in requested or kind not in {"st_negative", "st_restore"} | non_st_kinds
                    or type(action_date) is not date or action_date > trade_date or type(terminal) is not bool):
                raise ValueError("invalid canonical ST event identity or clock")
            if known <= cutoff_date:
                if kind in non_st_kinds:
                    terminal_symbols.add(symbol)
                else:
                    events.append((symbol, action_date, known, kind, source))
        latest = {}
        for symbol, action_date, known, kind, source in sorted(
            events, key=lambda row: (row[1], row[3] == "st_restore", row[2])
        ):
            latest[symbol] = {
                "source_table": "market.stock_universe_pit_events",
                "event_kind": kind,
                "source": source,
                "action_date": action_date.isoformat(),
                "known_date": known.isoformat(),
                "universe_key": lease.universe_key,
                "rule_version": lease.rule_version,
                "authority_id": lease.authority_id,
            }
        risk_profile = profile.model_copy(update={"canonical_pit_observation_date": cutoff_date})
        eligibility = (eligibility_provider or StPitRiskDecisionProvider(conn_factory=conn_factory)).evaluate(
            symbols=requested, trade_date=trade_date, profile=risk_profile,
        )
        missing = [symbol for symbol in requested if symbol not in eligibility or (
            symbol not in latest and symbol not in terminal_symbols
            and "st_pit_not_eligible" in eligibility[symbol].reason_codes
        )]
        if missing:
            raise DataUnavailableError("ST exit lacks explicit event evidence for ineligible holdings",
                                       context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE", "symbols": missing})
        conflicting = [symbol for symbol, event in latest.items()
                       if event["event_kind"] == "st_negative" and symbol not in terminal_symbols
                       and "st_pit_not_eligible" not in eligibility[symbol].reason_codes]
        if conflicting:
            raise DataUnavailableError("ST exit event conflicts with canonical PIT qualification",
                                       context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE", "symbols": conflicting})
    except DataUnavailableError:
        raise
    except Exception as exc:
        raise DataUnavailableError("ST exit event evidence is unavailable",
                                   context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"}) from exc
    return {
        symbol: RiskDecision(
            symbol=symbol, can_buy=False, force_exit=True, sell_only=True,
            position_target_override=0, reason_codes=["ST_FORCE_EXIT_CONFIRMED"],
            source_events=[event],
        )
        for symbol, event in latest.items()
        if event["event_kind"] == "st_negative" and symbol not in terminal_symbols
    }


class RiskDecisionProvider(Protocol):
    def evaluate(
        self,
        *,
        symbols: list[str],
        trade_date: date,
        profile: RuntimeRiskPolicyProfile,
        current_positions: dict[str, PositionLot] | None = None,
    ) -> dict[str, RiskDecision]: ...


class StPitRiskDecisionProvider:
    """Map ST PIT buy-universe spans to the unified risk decision contract."""

    source_name = "market.stock_universe_pit_spans"

    def __init__(self, conn_factory: Any | None = None, *, require_ready_state: bool = True,
                 span_loader=None, target_event_loader=None) -> None:
        self._conn_factory = conn_factory or get_conn
        self._require_ready_state = bool(require_ready_state)
        self._span_loader = span_loader
        self._target_event_loader = target_event_loader

    def evaluate(
        self,
        *,
        symbols: list[str],
        trade_date: date,
        profile: RuntimeRiskPolicyProfile,
        current_positions: dict[str, PositionLot] | None = None,
    ) -> dict[str, RiskDecision]:
        normalized = _normalize_symbols(symbols)
        if not normalized:
            return {}
        authority_lease = (
            SelectionPitRuntimeLease.from_mapping(profile.canonical_pit_runtime_lease)
            if profile.canonical_pit_runtime_lease is not None
            else None
        )
        observation_date = profile.canonical_pit_observation_date or trade_date
        if observation_date > trade_date or (observation_date != trade_date and authority_lease is None):
            raise RuntimeConfigInvalidError("ST PIT observation date requires a canonical Advisory binding")
        if authority_lease is not None:
            authority_lease.require_trade_date(observation_date)
            universe_key = authority_lease.universe_key
        else:
            universe_key = require_live_st_pit_universe_key(profile.st_universe_key)
        if self._span_loader is None and authority_lease is None and profile.strict_data_ready and self._require_ready_state:
            self._require_ready_pit_state(universe_key=universe_key, trade_date=trade_date)
        if self._span_loader is not None:
            rows = self._span_loader(normalized, observation_date, universe_key,
                                     rule_version=authority_lease.rule_version if authority_lease else None)
        else:
            try:
                with self._conn_factory() as conn:
                    with conn.cursor() as cur:
                        sql = """
                            SELECT ts_code, eligible_start, eligible_end, entry_reason,
                                   exit_reason, rule_version, metadata
                              FROM market.stock_universe_pit_spans
                             WHERE universe_key = %s
                               AND ts_code = ANY(%s)
                               AND eligible_start <= %s
                               AND eligible_end >= %s
                        """
                        params: tuple[Any, ...] = (universe_key, normalized, observation_date, observation_date)
                        if authority_lease is not None:
                            sql += " AND rule_version = %s"
                            params = (*params, authority_lease.rule_version)
                        cur.execute(sql, params)
                        rows = cur.fetchall()
            except Exception as exc:
                raise DataUnavailableError(
                    "ST PIT risk policy lookup failed",
                    context={
                        "trade_date": trade_date.isoformat(),
                        "symbol_count": len(normalized),
                        "universe_key": universe_key,
                    },
                ) from exc
        eligible = {str(row[0]) for row in rows}
        target_events: dict[str, list[dict[str, Any]]] = {}
        if observation_date < trade_date:
            eligible, target_events = self._apply_known_target_events(
                symbols=normalized, eligible=eligible, observation_date=observation_date,
                target_date=trade_date, authority_lease=authority_lease,
            )
        span_context = {
            str(row[0]): {
                "source_table": self.source_name,
                "universe_key": universe_key,
                "authority_id": authority_lease.authority_id if authority_lease is not None else None,
                "activation_generation": (
                    authority_lease.activation_generation if authority_lease is not None else None
                ),
                "visible_trade_date": observation_date.isoformat(),
                **({"target_trade_date": trade_date.isoformat(),
                    "known_target_events": target_events.get(str(row[0]), [])}
                   if observation_date < trade_date else {}),
                "eligible_start": row[1].isoformat() if row[1] else None,
                "eligible_end": row[2].isoformat() if row[2] else None,
                "entry_reason": row[3],
                "exit_reason": row[4],
                "rule_version": row[5],
                "metadata": row[6] or {},
            }
            for row in rows
        }
        decisions: dict[str, RiskDecision] = {}
        holding_symbols = set(current_positions or {})
        for symbol in normalized:
            if symbol in eligible:
                decisions[symbol] = RiskDecision(
                    symbol=symbol,
                    source_events=[span_context.get(symbol, {"source_table": self.source_name})],
                )
                continue
            hard_actions = set(profile.hard_actions)
            force_exit = symbol in holding_symbols and "force_exit" in hard_actions
            decisions[symbol] = RiskDecision(
                symbol=symbol,
                can_buy="block_buy" not in hard_actions,
                force_exit=force_exit,
                sell_only=force_exit,
                position_target_override=0 if force_exit else None,
                reason_codes=["st_pit_not_eligible"],
                source_events=[
                    {
                        "source_table": self.source_name,
                        "universe_key": universe_key,
                        "authority_id": authority_lease.authority_id if authority_lease is not None else None,
                        "activation_generation": (
                            authority_lease.activation_generation if authority_lease is not None else None
                        ),
                        "visible_trade_date": observation_date.isoformat(),
                        **({"target_trade_date": trade_date.isoformat(),
                            "known_target_events": target_events.get(symbol, [])}
                           if observation_date < trade_date else {}),
                        "event_type": "st_pit_not_eligible",
                        "risk_level": "P0_BLOCK",
                        "action": sorted(hard_actions),
                        "rule_version": (
                            authority_lease.rule_version if authority_lease is not None else profile.policy_version
                        ),
                    }
                ],
            )
        return decisions

    def _apply_known_target_events(self, *, symbols, eligible, observation_date, target_date, authority_lease):
        """Apply already-published canonical actions; never construct future spans.

        The score universe and IPO eligibility remain D based. Future restores
        can cancel a nonterminal block on a D-eligible candidate, but cannot add
        an unscored or D-ineligible stock. Terminal exclusions are irreversible.
        """
        try:
            if self._target_event_loader is not None:
                rows = self._target_event_loader(symbols, observation_date, target_date, authority_lease)
            else:
                with self._conn_factory() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            SELECT ts_code, event_kind, action_date, source, source_pub_date,
                                   source_effective_date, terminal, metadata
                              FROM market.stock_universe_pit_events
                             WHERE universe_key=%s AND rule_version=%s AND ts_code=ANY(%s)
                               AND action_date>%s AND action_date<=%s
                        """, (authority_lease.universe_key, authority_lease.rule_version,
                              symbols, observation_date, target_date))
                        rows = cur.fetchall()
            events = []
            for symbol, kind, action_date, source, published, effective, terminal, metadata in rows:
                known = _canonical_event_known_date(source, published, effective, metadata)
                if known > observation_date:
                    continue
                if (symbol not in symbols or type(action_date) is not date
                        or not observation_date < action_date <= target_date or type(terminal) is not bool
                        or kind not in {"st_negative", "delist_event", "delisted", "paused_listing",
                                        "delisting_confirmed", "st_restore"}):
                    raise ValueError("canonical target event identity/action is invalid")
                events.append((symbol, kind, action_date, known, terminal))
            # Same action precedence as the canonical span producer: terminal,
            # negative, then restore. Nothing reclassifies raw announcements.
            events.sort(key=lambda e: (e[2], 0 if e[4] else 2 if e[1] == "st_restore" else 1))
            blocked, terminal_symbols, evidence = set(), set(), {}
            for symbol, kind, action_date, known, terminal in events:
                evidence.setdefault(symbol, []).append({
                    "source_table": "market.stock_universe_pit_events", "event_kind": kind,
                    "action_date": action_date.isoformat(), "known_date": known.isoformat(),
                    "universe_key": authority_lease.universe_key, "rule_version": authority_lease.rule_version,
                })
                if terminal:
                    terminal_symbols.add(symbol)
                elif kind == "st_restore":
                    blocked.discard(symbol)
                else:
                    blocked.add(symbol)
            return eligible.difference(blocked, terminal_symbols), evidence
        except Exception as exc:
            raise DataUnavailableError(
                "canonical PIT known-target risk events are unavailable",
                context={"observation_date": observation_date.isoformat(), "target_trade_date": target_date.isoformat(),
                         "universe_key": authority_lease.universe_key},
            ) from exc

    def _require_ready_pit_state(self, *, universe_key: str, trade_date: date) -> None:
        """Paper/Selection are consumers; data management owns PIT rebuilds."""

        try:
            with self._conn_factory() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT status, dirty, start_date, end_date, last_error
                          FROM market.stock_universe_pit_state
                         WHERE universe_key = %s
                        """,
                        (universe_key,),
                    )
                    row = cur.fetchone()
        except Exception as exc:
            raise DataUnavailableError(
                "ST PIT risk policy readiness check failed",
                context={"trade_date": trade_date.isoformat(), "universe_key": universe_key},
            ) from exc
        if not row:
            raise DataUnavailableError(
                "ST PIT risk policy universe state is missing",
                context={"trade_date": trade_date.isoformat(), "universe_key": universe_key},
            )
        status, dirty, start_date, end_date, last_error = row
        if str(status or "").lower() != "ready" or bool(dirty) or start_date is None or end_date is None:
            raise DataUnavailableError(
                "ST PIT risk policy universe is not ready",
                context={
                    "trade_date": trade_date.isoformat(),
                    "universe_key": universe_key,
                    "status": status,
                    "dirty": bool(dirty),
                    "start_date": start_date.isoformat() if start_date else None,
                    "end_date": end_date.isoformat() if end_date else None,
                    "last_error": last_error,
                },
            )
        if start_date > trade_date or end_date < trade_date:
            raise DataUnavailableError(
                "ST PIT risk policy universe does not cover trade_date",
                context={
                    "trade_date": trade_date.isoformat(),
                    "universe_key": universe_key,
                    "start_date": start_date.isoformat(),
                    "end_date": end_date.isoformat(),
                },
            )


class AnnouncementRiskDecisionProvider:
    """Reserved provider for future announcement title/PDF risk events."""

    def evaluate(
        self,
        *,
        symbols: list[str],
        trade_date: date,
        profile: RuntimeRiskPolicyProfile,
        current_positions: dict[str, PositionLot] | None = None,
    ) -> dict[str, RiskDecision]:
        raise UnsupportedFeatureError(
            "announcement_risk provider is not implemented yet",
            context={"trade_date": trade_date.isoformat(), "symbol_count": len(symbols)},
        )


class StockRiskPolicyService:
    def __init__(
        self,
        providers: dict[str, RiskDecisionProvider] | None = None,
    ) -> None:
        self.providers = providers or {
            "st_pit": StPitRiskDecisionProvider(),
            "announcement_risk": AnnouncementRiskDecisionProvider(),
        }

    def evaluate(
        self,
        *,
        symbols: list[str],
        trade_date: date,
        profile: RuntimeRiskPolicyProfile,
        current_positions: dict[str, PositionLot] | None = None,
    ) -> dict[str, RiskDecision]:
        normalized = _normalize_symbols(symbols)
        if not profile.enabled or not normalized:
            return {symbol: RiskDecision(symbol=symbol) for symbol in normalized}
        merged = {symbol: RiskDecision(symbol=symbol) for symbol in normalized}
        for provider_name in profile.providers:
            provider = self.providers.get(provider_name)
            if provider is None:
                raise RuntimeConfigInvalidError(
                    "risk policy provider is not registered",
                    context={"provider": provider_name, "registered": sorted(self.providers)},
                )
            decisions = provider.evaluate(
                symbols=normalized,
                trade_date=trade_date,
                profile=profile,
                current_positions=current_positions,
            )
            for symbol, decision in decisions.items():
                merged[symbol] = merged.get(symbol, RiskDecision(symbol=symbol)).merge(decision)
        return merged

    def apply_to_candidates(
        self,
        *,
        candidates: list[SelectionCandidate],
        decisions: dict[str, RiskDecision],
        trade_date: date,
        package_id: str,
        manifest_sha256: str,
        top_k: int,
        allow_empty: bool = False,
    ) -> tuple[list[SelectionCandidate], list[SelectionExclusion]]:
        result = self.apply_to_candidates_with_receipt(
            candidates=candidates,
            decisions=decisions,
            trade_date=trade_date,
            package_id=package_id,
            manifest_sha256=manifest_sha256,
            top_k=top_k,
            allow_empty=allow_empty,
        )
        return result.candidates, result.exclusions

    def apply_to_candidates_with_receipt(
        self,
        *,
        candidates: list[SelectionCandidate],
        decisions: dict[str, RiskDecision],
        trade_date: date,
        package_id: str,
        manifest_sha256: str,
        top_k: int,
        allow_empty: bool = False,
        profile: RuntimeRiskPolicyProfile | None = None,
    ) -> RiskAdjustmentResult:
        """Apply the existing risk decisions once and retain a typed stage receipt."""
        if top_k <= 0:
            raise RuntimeConfigInvalidError(
                "risk policy candidate filter requires positive top_k",
                context={"package_id": package_id, "top_k": top_k},
            )
        adjusted: list[SelectionCandidate] = []
        excluded: list[SelectionExclusion] = []
        ordered = sorted(candidates, key=lambda item: (item.rank, -item.score, item.symbol))
        uses_score_overlay = any(
            decisions.get(candidate.symbol, RiskDecision(symbol=candidate.symbol)).score_multiplier != 1.0
            or decisions.get(candidate.symbol, RiskDecision(symbol=candidate.symbol)).score_delta != 0.0
            or decisions.get(candidate.symbol, RiskDecision(symbol=candidate.symbol)).rank_penalty != 0.0
            or decisions.get(candidate.symbol, RiskDecision(symbol=candidate.symbol)).max_weight_multiplier is not None
            for candidate in ordered
        )
        for candidate in ordered:
            decision = decisions.get(candidate.symbol, RiskDecision(symbol=candidate.symbol))
            risk_context = self._decision_context(
                decision=decision,
                trade_date=trade_date,
                package_id=package_id,
                manifest_sha256=manifest_sha256,
            )
            if not decision.can_buy:
                excluded.append(
                    SelectionExclusion(
                        symbol=candidate.symbol,
                        score=candidate.score,
                        rank=candidate.rank,
                        reason="risk_policy_block_buy",
                        source="runtime_profile.risk_policy",
                        context=risk_context,
                    )
                )
                continue
            score = candidate.score * decision.score_multiplier + decision.score_delta
            target_weight = candidate.target_weight
            if target_weight is not None and decision.max_weight_multiplier is not None:
                target_weight *= decision.max_weight_multiplier
            component_scores = dict(candidate.component_scores or {})
            component_scores.setdefault("raw_rank", candidate.rank)
            component_scores["event_risk"] = risk_context
            component_scores["event_risk"]["risk_sort_rank"] = candidate.rank + float(decision.rank_penalty or 0)
            adjusted.append(
                candidate.model_copy(
                    update={
                        "score": score,
                        "rank": candidate.rank,
                        "target_weight": target_weight,
                        "component_scores": component_scores,
                        "reason": candidate.reason or "risk_policy_adjusted",
                    }
                )
            )
        if uses_score_overlay:
            adjusted.sort(
                key=lambda item: (
                    -item.score,
                    (item.component_scores.get("event_risk") or {}).get("risk_sort_rank", item.rank),
                    item.symbol,
                )
            )
        else:
            adjusted.sort(
                key=lambda item: (
                    (item.component_scores.get("event_risk") or {}).get("risk_sort_rank", item.rank),
                    -item.score,
                    item.symbol,
                )
            )
        reranked = []
        for final_rank, candidate in enumerate(adjusted, start=1):
            reranked.append(candidate.model_copy(update={"rank": final_rank}))
        if not reranked and allow_empty:
            return self._result_with_receipt(
                candidates=[],
                exclusions=excluded,
                input_count=len(ordered),
                decisions=decisions,
                profile=profile,
                trade_date=trade_date,
                package_id=package_id,
                manifest_sha256=manifest_sha256,
                uses_score_overlay=uses_score_overlay,
            )
        if not reranked:
            raise ArtifactGenerationFailedError(
                "all ranked candidates are excluded by risk policy",
                context={
                    "package_id": package_id,
                    "manifest_sha256": manifest_sha256,
                    "trade_date": trade_date.isoformat(),
                    "candidate_count": len(candidates),
                    "excluded_count": len(excluded),
                    "exclusion_reasons": sorted({item.reason for item in excluded}),
                },
            )
        return self._result_with_receipt(
            candidates=reranked,
            exclusions=excluded,
            input_count=len(ordered),
            decisions=decisions,
            profile=profile,
            trade_date=trade_date,
            package_id=package_id,
            manifest_sha256=manifest_sha256,
            uses_score_overlay=uses_score_overlay,
        )

    @staticmethod
    def _result_with_receipt(
        *,
        candidates: list[SelectionCandidate],
        exclusions: list[SelectionExclusion],
        input_count: int,
        decisions: dict[str, RiskDecision],
        profile: RuntimeRiskPolicyProfile | None,
        trade_date: date,
        package_id: str,
        manifest_sha256: str,
        uses_score_overlay: bool,
    ) -> RiskAdjustmentResult:
        normalized_decisions = {
            symbol: decision.model_dump(mode="json") for symbol, decision in sorted(decisions.items())
        }
        policy_metadata = {
            "status": "COMPLETE",
            "enabled": profile.enabled if profile is not None else None,
            "policy_version": profile.policy_version if profile is not None else None,
            "providers": list(profile.providers) if profile is not None else [],
            "hard_actions": sorted(profile.hard_actions) if profile is not None else [],
            "strict_data_ready": profile.strict_data_ready if profile is not None else None,
            "decision_count": len(normalized_decisions),
            "decision_hash": canonical_evidence_json_sha256(normalized_decisions),
            "trade_date": trade_date.isoformat(),
            "package_id": package_id,
            "manifest_sha256": manifest_sha256,
            "uses_score_overlay": uses_score_overlay,
        }
        receipt = build_stage_receipt(
            stage=CandidateStageName.RISK_POLICY_ADJUSTED,
            status=StageReceiptStatus.COMPLETE,
            input_count=input_count,
            candidates=candidates,
            exclusions=exclusions,
            semantic_payload=policy_metadata,
        )
        return RiskAdjustmentResult(
            candidates=candidates,
            exclusions=exclusions,
            receipt=receipt,
            risk_metadata=policy_metadata,
        )

    def forced_exit_targets(
        self,
        *,
        decisions: dict[str, RiskDecision],
        current_positions: dict[str, PositionLot],
        trade_date: date,
        package_id: str,
        manifest_sha256: str,
        existing_target_symbols: set[str],
    ) -> list["TargetPosition"]:
        targets: list[TargetPosition] = []
        for symbol, position in sorted(current_positions.items()):
            decision = decisions.get(symbol)
            if decision is None or not decision.force_exit or symbol in existing_target_symbols:
                continue
            targets.append(
                TargetPosition(
                    symbol=symbol,
                    target_quantity=0,
                    target_weight=None,
                    reference_price=None,
                    score=0.0,
                    rank=999999,
                    reason="risk_policy_forced_exit",
                    metadata={
                        "risk_policy": self._decision_context(
                            decision=decision,
                            trade_date=trade_date,
                            package_id=package_id,
                            manifest_sha256=manifest_sha256,
                        )
                    },
                )
            )
        return targets

    @staticmethod
    def _decision_context(
        *,
        decision: RiskDecision,
        trade_date: date,
        package_id: str,
        manifest_sha256: str,
    ) -> dict[str, Any]:
        return {
            "package_id": package_id,
            "manifest_sha256": manifest_sha256,
            "trade_date": trade_date.isoformat(),
            "can_buy": decision.can_buy,
            "force_exit": decision.force_exit,
            "hold_only": decision.hold_only,
            "sell_only": decision.sell_only,
            "position_target_override": decision.position_target_override,
            "score_multiplier": decision.score_multiplier,
            "score_delta": decision.score_delta,
            "rank_penalty": decision.rank_penalty,
            "max_weight_multiplier": decision.max_weight_multiplier,
            "reason_codes": decision.reason_codes,
            "source_events": decision.source_events,
        }


def _normalize_symbols(symbols: list[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for symbol in symbols:
        text = str(symbol or "").strip().upper()
        if not text or text in seen:
            continue
        normalized.append(text)
        seen.add(text)
    return normalized


def _dedupe(values: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        text = str(value or "").strip()
        if not text or text in seen:
            continue
        result.append(text)
        seen.add(text)
    return result
