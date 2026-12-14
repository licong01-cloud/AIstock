from dataclasses import replace
from datetime import date

from backend.services.advisory_list_transition import (
    SIGNAL_RECOMMENDATION_POLICY, LEGACY_RECOMMENDATION_POLICY,
    AdvisoryListTransitionEngine, AdvisoryTransitionCandidateV1 as Candidate,
    AdvisoryTransitionEpisodeV1 as Episode, AdvisoryTransitionPolicyV1 as Policy,
    AdvisoryTransitionRankObservationV1 as Observation,
)
from backend.services.advisory_signal_policy import TRACKING_KEY

DAY = date(2026, 2, 5)


def test_first_signal_state_preserves_holds_and_fills_only_vacant_legacy_seats():
    from types import SimpleNamespace

    from backend.services.advisory_program import AdvisoryRecommendationListItem
    from backend.services.advisory_signal_policy import previous_signal_episodes

    previous = SimpleNamespace(summary_json={}, trade_date=DAY, target_count=2)
    def item(symbol, rank, pending):
        return AdvisoryRecommendationListItem(
            list_item_id=symbol, list_version_id="v1", program_id="p", binding_version_id="b",
            symbol=symbol, rank=rank, item_state="WATCH" if pending else "ACTIVE",
            action="WATCH" if pending else "HOLD",
            reason_code="PENDING_TARGET_OPEN_ENTRY" if pending else "PENDING_TARGET_OPEN_REVIEW",
        )

    items = [item("B", 2, True), item("H", 8, False), item("A", 1, True)]
    recovered = previous_signal_episodes(previous, items, [])
    assert [(row.symbol, row.current_rank) for row in recovered] == [("H", 8), ("A", 1)]
    assert len(items) == 3


def policy(**overrides):
    return Policy(**dict(dict(target_count=10, rank_enter_threshold=10, rank_exit_threshold=20,
                             rank_exit_confirm_days=2, daily_replacement_budget=5,
                             stop_loss_bps=800, take_profit_bps=1800, trailing_stop_bps=700,
                             time_stop_days=20, recommendation_policy_version=SIGNAL_RECOMMENDATION_POLICY),
                        **overrides))


def candidate(i, *, paused=False, mark=10):
    return Candidate(f"{i:06d}.SZ", i, 1 / i, mark, mark,
                     entry_mark_available=not paused and mark is not None,
                     exit_mark_available=not paused and mark is not None,
                     evidence={"suspended": paused})


def episode(i, **overrides):
    return Episode(**dict(dict(episode_id=f"ep_{i}", symbol=f"{i:06d}.SZ", entry_signal_date=date(2026, 1, 5),
                              effective_entry_date=date(2026, 1, 6), entry_price=10, entry_rank=i,
                              current_rank=i, still_active_mark_price=10), **overrides))


def run(candidates, episodes, *, rules=None):
    return AdvisoryListTransitionEngine().transition(
        policy=rules or policy(), decision_trade_date=DAY, candidates=candidates, active_episodes=episodes,
        rank_observation=Observation("COMPLETE", max(c.rank for c in candidates),
                                     {e.symbol: next((c.rank for c in candidates if c.symbol == e.symbol), None)
                                      for e in episodes}),
        episode_identity_allocator=lambda c: "new_" + c.symbol,
        effective_entry_date=lambda c: DAY, effective_exit_date=lambda e: DAY,
        defer_stop_before_effective_entry=False, historical_mode=True,
    )


def test_strong_signal_at_twenty_days_retains_episode_anchor_and_counts():
    old = episode(1, holding_trading_days=20)
    result = run([candidate(1)], [old])
    retained = result.active_episodes[0]
    assert retained.episode_id == old.episode_id
    assert retained.entry_price == old.entry_price
    assert retained.holding_trading_days == 21
    assert retained.evidence["time_review"]["due"]
    assert not any(d.action == "EXIT" for d in result.decisions)
    legacy = run([candidate(1)], [old], rules=policy(recommendation_policy_version=LEGACY_RECOMMENDATION_POLICY))
    assert legacy.decisions[0].reason_code == "TIME_STOP"


def test_six_paused_names_free_slots_and_refill_does_not_use_five_active_exits():
    result = run([candidate(i, paused=i <= 6) for i in range(1, 17)], [episode(i) for i in range(1, 11)])
    assert len(result.active_episodes) == 10
    assert {e.symbol for e in result.active_episodes} == {f"{i:06d}.SZ" for i in range(7, 17)}
    paused = [d for d in result.decisions if d.reason_code == "RECOMMENDATION_PAUSED"]
    assert len(paused) == 6
    assert all(d.exit_price is None and d.episode.return_bps is None for d in paused)
    assert result.replacement_budget_used == 0


def test_risk_exits_refill_without_five_entry_limit():
    result = run([candidate(i, mark=8 if i <= 7 else 10) for i in range(1, 18)],
                 [episode(i) for i in range(1, 11)])
    assert len(result.active_episodes) == 10
    assert len([d for d in result.decisions if d.reason_code == "STOP_LOSS"]) == 7
    assert result.replacement_budget_used == 0


def test_rank_exits_still_obey_five_replacements():
    existing = [episode(i, weak_rank_confirm_days=1) for i in range(21, 31)]
    result = run([candidate(i) for i in range(1, 31)], existing)
    assert result.replacement_budget_used == 5
    assert sum(d.action == "EXIT" for d in result.decisions) == 5
    assert len(result.active_episodes) == 10


def test_paused_missing_signal_is_unknown_and_resume_opens_new_segment():
    first = run([candidate(1, paused=True), candidate(2)], [episode(1)])
    paused = next(d.episode for d in first.decisions if d.symbol == "000001.SZ")
    missing = run([candidate(2)], [paused])
    tracked = next(d for d in missing.decisions if d.symbol == paused.symbol)
    assert tracked.episode.evidence[TRACKING_KEY]["signal_status"] == "UNKNOWN"
    assert tracked.exit_price is None
    resumed = run([candidate(1), candidate(2)], [paused])
    entry = next(d for d in resumed.decisions if d.symbol == paused.symbol)
    assert entry.action == "ENTER"
    assert entry.episode.episode_id != paused.episode_id
    assert entry.episode.holding_trading_days == 0


def test_paused_weak_signal_tracks_exit_without_a_fabricated_exit_price():
    old = episode(1, weak_rank_confirm_days=1,
                  evidence={TRACKING_KEY: {"state": "PAUSED", "paused_since": "2026-02-04"}})
    weak = replace(candidate(1, paused=True), rank=30)
    result = run([weak, candidate(2)], [old])
    decision = next(d for d in result.decisions if d.symbol == old.symbol)
    assert decision.reason_code == "RECOMMENDATION_EXIT_PENDING"
    assert decision.exit_price is None
    assert decision.episode.evidence[TRACKING_KEY]["exit_signal_date"] == str(DAY)


def test_insufficient_eligible_candidates_do_not_force_fill():
    result = run([candidate(1, paused=True), candidate(2)], [episode(1)])
    assert len(result.active_episodes) == 1
    assert result.active_episodes[0].symbol == "000002.SZ"


def test_historical_adapter_paused_state_roundtrip_and_resume_has_new_episode():
    from datetime import UTC, datetime, timedelta
    from backend.services.advisory_historical_range.list_transition import HistoricalRangeListTransitionAdapter
    from backend.services.advisory_historical_range.models import (
        HistoricalRangeArtifactKind, HistoricalRangePredecessorStateV1,
    )
    from backend.services.advisory_historical_range.semantics import current_list_semantics
    from backend.tests.advisory_historical_range.conftest import artifact_ref, digest
    from backend.tests.advisory_historical_range.test_r3_list_projection import _program, _candidate_payload, _mark_set

    semantics = current_list_semantics()
    document = _program().model_dump(mode="json")
    document.update(list_semantics_version=semantics.schema_version,
                    list_semantics_hash=semantics.semantics_hash, frozen_program_hash=None)
    frozen = type(_program()).model_validate(document)
    previous = None
    previous_episodes = ()
    for ordinal in range(3):
        day = date(2026, 6, 3) + timedelta(days=ordinal)
        raw = _candidate_payload().model_dump(mode="json")
        raw.update(day_run_id=f"day_{ordinal+1}", decision_trade_date=str(day),
                   candidate_input_hash=digest(f"input-{ordinal}"), stage_closure_hash=None)
        for fact in raw["candidates"]:
            from backend.services.advisory_historical_range.models import derive_prefixed_id
            fact.update(day_run_id=raw["day_run_id"], candidate_id=derive_prefixed_id("ahc",
                {"day_run_id": raw["day_run_id"], "symbol": fact["symbol"]}), candidate_content_hash=None)
        payload = type(_candidate_payload()).model_validate(raw)
        raw = _mark_set().model_dump(mode="json")
        cutoff = datetime.combine(day, datetime.min.time(), UTC).replace(hour=15)
        raw.update(day_run_id=payload.day_run_id, decision_trade_date=str(day), mark_set_hash=None)
        for mark in raw["marks"]:
            mark.update(decision_trade_date=str(day), fact_effective_at=cutoff.isoformat(), decision_cutoff=cutoff.isoformat())
            if ordinal == 1:
                mark.update(availability="MARKET_STATE_NO_QUOTE", mark_quality="SUSPENDED_CARRY_FORWARD",
                            tradability_status="SUSPENDED")
        marks = type(_mark_set()).model_validate(raw)
        projected = HistoricalRangeListTransitionAdapter().build_projection(program=frozen, candidate_payload=payload,
            decision_mark_set=marks, decision_mark_set_ref=artifact_ref(HistoricalRangeArtifactKind.DECISION_MARK_SET, f"m{ordinal}"),
            previous_episodes=previous_episodes, entry_sequences_by_symbol={"000001.SZ": 1} if ordinal else {},
            previous_list_version_id=previous.list_version_id if previous else None,
            previous_list_hash=previous.list_content_hash if previous else None,
            previous_day_receipt_hash=digest(f"r{ordinal}") if previous else None,
            day_input_hash=digest(f"input{ordinal}"), next_trade_date=day + timedelta(days=1), is_range_end=False,
            decision_cutoff=cutoff, semantics=semantics)
        assert not projected.blocking_diagnostics
        assert projected.list_version is not None
        if ordinal == 1:
            assert projected.list_version.active_count == 0
            assert projected.episodes[0].recommendation_state == "EXITED"
            assert projected.episodes[0].mark_json["signal_tracking"]["state"] == "PAUSED"
            assert projected.items[0].execution_status == "NOT_APPLICABLE"
            assert projected.items[0].intended_execution_trade_date is None
            predecessor = HistoricalRangePredecessorStateV1(day_run_id="following", list_version=projected.list_version,
                active_episodes=projected.episodes, day_receipt_ref=artifact_ref(HistoricalRangeArtifactKind.DAY_RECEIPT, "r"))
            assert type(predecessor).model_validate_json(predecessor.model_dump_json()) == predecessor
        if ordinal == 2:
            assert projected.items[0].action.value == "ENTER"
            assert projected.episodes[0].entry_sequence == 2
            assert projected.episodes[0].episode_id != previous_episodes[0].episode_id
        previous, previous_episodes = projected.list_version, projected.episodes
