"""Versioned recommendation membership, independent of hypothetical execution.

The legacy engine remains available for sealed requests. Paused segments keep
their original anchor for follow-up, but neither their shares nor an assumed
sale can consume a recommendation slot. Raw model ranks are never rewritten.
"""
from dataclasses import asdict, replace
from datetime import date

from backend.services.advisory_list_transition import (
    ACTION_ENTER, ACTION_EXIT, ACTION_HOLD, ACTION_WATCH,
    EXIT_ST_FORCE, MANUAL_BUY_BLOCKED, LEGACY_RECOMMENDATION_POLICY, SIGNAL_RECOMMENDATION_POLICY,
    AdvisoryListTransitionResultV1, AdvisoryTransitionDecisionV1,
)

TRACKING_KEY = "advisory_signal_tracking"
PAUSED = "RECOMMENDATION_PAUSED"
EXIT_PENDING = "RECOMMENDATION_EXIT_PENDING"
REVIEW_DUE = "TIME_REVIEW_DUE"


def dump_episodes(episodes):
    from backend.services.advisory_historical_range.canonical import canonicalize
    return [canonicalize(asdict(episode)) for episode in episodes]


def restore_episodes(rows):
    from backend.services.advisory_list_transition import AdvisoryTransitionEpisodeV1
    episodes = []
    for row in rows:
        values = dict(row)
        for key in ("entry_signal_date", "effective_entry_date"):
            values[key] = date.fromisoformat(str(values[key]))
        for key in ("entry_price", "entry_score", "current_score", "return_bps", "max_runup_bps",
                    "max_drawdown_bps", "still_active_mark_price"):
            if values.get(key) is not None:
                values[key] = float(values[key])
        episodes.append(AdvisoryTransitionEpisodeV1(**values))
    if len({e.symbol for e in episodes}) != len(episodes):
        raise ValueError("saved recommendation state contains duplicate symbols")
    return tuple(episodes)


def policy_for_program(program):
    from backend.services.advisory_list_transition import AdvisoryTransitionPolicyV1
    return AdvisoryTransitionPolicyV1(target_count=program.target_count,
        **{k: int(program.review_policy[k]) for k in ("rank_enter_threshold", "rank_exit_threshold",
            "rank_exit_confirm_days", "daily_replacement_budget", "stop_loss_bps", "take_profit_bps",
            "trailing_stop_bps", "time_stop_days")},
        take_profit_mode=program.review_policy.get("take_profit_mode", "trailing"),
        recommendation_policy_version=SIGNAL_RECOMMENDATION_POLICY)


def previous_signal_episodes(previous_list, previous_items, financial_episodes):
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256
    from backend.services.advisory_list_transition import AdvisoryTransitionEpisodeV1
    from backend.services.advisory_workbench.projection import membership
    state = (previous_list.summary_json if previous_list else {}).get("signal_state")
    if state is not None:
        if state.get("state_sha256") != canonical_json_sha256({k: v for k, v in state.items() if k != "state_sha256"}):
            raise ValueError("saved recommendation state hash changed")
        return restore_episodes(state["episodes"])
    financial = {e.symbol: e for e in financial_episodes if e.status == "ACTIVE"}
    members = [item for item in previous_items if membership(asdict(item)) == "IN_SCOPE"]
    if previous_list is not None and len(members) > previous_list.target_count:
        # Legacy lists published every entry candidate before the target open.
        # Keep occupied seats and admit pending names in their published order of rank.
        held = [item for item in members if item.action != "WATCH"]
        pending = [item for item in members if item.action == "WATCH"]
        vacancies = previous_list.target_count - len(held)
        if vacancies < 0 or any(item.rank is None for item in pending):
            raise ValueError("legacy list cannot resolve occupied seats and ranked pending entries")
        members = held + sorted(pending, key=lambda item: (item.rank, item.symbol))[:vacancies]
    result = []
    for item in members:
        old = financial.get(item.symbol)
        result.append(AdvisoryTransitionEpisodeV1(
            episode_id=old.episode_id if old else "sigep_" + canonical_json_sha256(
                [item.list_version_id, item.symbol])[:32], symbol=item.symbol,
            entry_signal_date=old.signal_date if old else previous_list.trade_date,
            effective_entry_date=old.effective_entry_date if old else previous_list.trade_date,
            entry_price=old.entry_price if old else None, entry_rank=old.entry_rank if old else item.rank or 1,
            entry_score=old.entry_score if old else item.score, current_rank=item.rank, current_score=item.score,
            holding_trading_days=old.holding_trading_days if old else 0,
            return_bps=old.return_bps if old else None,
            max_runup_bps=old.max_runup_bps if old else None, max_drawdown_bps=old.max_drawdown_bps if old else None,
            weak_rank_confirm_days=old.weak_rank_confirm_days if old else 0,
            stock_name=item.stock_name, evidence={"entry_anchor_unknown": old is None,
                "counter_status": "KNOWN" if old else "UNKNOWN", "bootstrap_list_id": item.list_version_id}))
    return tuple(result)


def build_signal_publication(*, program, binding_version_id, review_run_id, target_trade_date,
                             decision_as_of_trade_date, selection_run_id, candidates, active_episodes,
                             previous_list, previous_items, signal_market, universe_receipt=None,
                             account_decision_receipt=None, position_controls=None):
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256, canonicalize
    from backend.services.advisory_list_transition import (
        AdvisoryListTransitionEngine, AdvisoryTransitionCandidateV1, AdvisoryTransitionRankObservationV1,
    )
    from backend.services.advisory_program import AdvisoryRecommendationListItem, AdvisoryRecommendationListVersion
    episodes = (previous_signal_episodes(previous_list, previous_items, active_episodes)
                if previous_list is None or previous_list.binding_version_id == binding_version_id else ())
    observed = {c.symbol: c for c in candidates}
    manual_blocks = (position_controls or {}).get("manual_buy_blocks", {})
    st_exits = (position_controls or {}).get("st_exit_suggestions", {})
    financial = {e.symbol: e for e in active_episodes if e.status == "ACTIVE"}
    reference_episodes = {e.symbol: e for e in active_episodes}
    normalized = []
    for e in episodes:
        fact = financial.get(e.symbol)
        mark = signal_market.get(e.symbol)
        if fact and fact.effective_entry_date == e.effective_entry_date:
            e = replace(e, entry_price=fact.entry_price, evidence={**(e.evidence or {}), "entry_anchor_unknown": False})
        elif e.effective_entry_date == decision_as_of_trade_date and mark and not mark.suspended and mark.next_open_executable:
            e = replace(e, entry_price=mark.next_open_executable,
                        evidence={**(e.evidence or {}), "entry_anchor_unknown": False, "entry_reference_basis": "next_open_executable"})
        normalized.append(e)
    episodes = tuple(normalized)
    ports = []
    for symbol in sorted(set(observed) | {e.symbol for e in episodes} | set(st_exits)):
        candidate, mark = observed.get(symbol), signal_market.get(symbol)
        price = (mark.signal_close or mark.mark_price) if mark else None
        known_pause = bool(mark and mark.suspended)
        ports.append(AdvisoryTransitionCandidateV1(
            symbol, candidate.rank if candidate else max((c.rank for c in candidates), default=0) + 1,
            candidate.score if candidate else None, price, price,
            entry_mark_available=bool(price and not known_pause), exit_mark_available=bool(price and not known_pause),
            stock_name=candidate.stock_name if candidate else None,
            evidence={"suspended": known_pause, "signal_status": "KNOWN" if candidate else "UNKNOWN",
                      **({"manual_buy_blacklist": manual_blocks[symbol]} if symbol in manual_blocks else {}),
                      **({"st_force_exit": st_exits[symbol]} if symbol in st_exits else {})}))
    observation = AdvisoryTransitionRankObservationV1("COMPLETE", max((c.rank for c in candidates), default=0),
                                                       {e.symbol: observed[e.symbol].rank if e.symbol in observed else None
                                                        for e in episodes})
    policy = policy_for_program(program)
    missing = [c.symbol for c in ports if c.score is not None and c.rank <= policy.rank_enter_threshold
               and not suspended(c) and c.entry_mark is None and c.symbol not in manual_blocks]
    if missing:
        from backend.services.trading_core.errors import DataUnavailableError
        raise DataUnavailableError("recommendation prices are missing without a confirmed suspension",
                                   context={"reason_code": "ADVISORY_SIGNAL_MARKET_INPUT_MISSING", "symbols": missing})
    args = dict(policy=policy, decision_trade_date=decision_as_of_trade_date, candidates=ports,
                active_episodes=episodes, rank_observation=observation,
                episode_identity_allocator=lambda c: "sigep_" + canonical_json_sha256(
                    [program.program_id, binding_version_id, str(target_trade_date), c.symbol])[:32],
                effective_entry_date=lambda c: target_trade_date, effective_exit_date=lambda e: target_trade_date,
                historical_mode=False, defer_stop_before_effective_entry=False)
    if account_decision_receipt is not None:
        from backend.services.advisory_account_decision.transition import account_plan_transition
        result = account_plan_transition(receipt=account_decision_receipt, **args)
    else:
        result = AdvisoryListTransitionEngine().transition(**args)
    if result.blocking_diagnostics:
        raise ValueError("recommendation signal inputs are unavailable: " + ",".join(result.blocking_diagnostics))
    list_id = "advlv_" + canonical_json_sha256(
        [program.program_id, binding_version_id, str(target_trade_date), selection_run_id])[:32]
    previous = {i.symbol: i for i in previous_items}
    items, carried = [], {}
    for d in result.decisions:
        old, c = previous.get(d.symbol), observed.get(d.symbol)
        state = tracking(d.episode) if d.episode else {}
        paused = state.get("state") in {"PAUSED", "EXIT_PENDING"}
        if d.episode is not None and (d.action in {ACTION_ENTER, ACTION_HOLD} or paused):
            carried[d.symbol] = d.episode
        reason = d.reason_code if d.action != ACTION_WATCH or paused or d.reason_code in {MANUAL_BUY_BLOCKED, EXIT_ST_FORCE} else "OUTSIDE_ENTRY_THRESHOLD"
        evidence = {
            "schema_version": "advisory_forward_signal_item_v1", "source_run_id": selection_run_id,
            "decision_as_of_trade_date": str(decision_as_of_trade_date), "target_trade_date": str(target_trade_date),
            "recommendation_policy_version": SIGNAL_RECOMMENDATION_POLICY,
            "reference_execution_status": "UNKNOWN_NOT_BROKER_EXECUTION",
            "signal_episode_id": d.episode.episode_id if d.episode else None,
            "time_review": (d.episode.evidence or {}).get("time_review") if d.episode else None,
            TRACKING_KEY: state or None,
            **({"manual_buy_blacklist": manual_blocks[d.symbol]} if d.symbol in manual_blocks else {}),
            **({"st_force_exit": {"status": "EXIT_RECOMMENDED", "evidence": st_exits[d.symbol]}}
               if d.symbol in st_exits else {}),
        }
        items.append(AdvisoryRecommendationListItem(
            list_item_id="advli_" + canonical_json_sha256([list_id, d.symbol])[:32], list_version_id=list_id,
            program_id=program.program_id, binding_version_id=binding_version_id, symbol=d.symbol,
            item_state="WAITING" if paused else "ACTIVE" if d.action in {ACTION_ENTER, ACTION_HOLD} else "WATCH" if d.action == ACTION_WATCH else "WAITING",
            action=d.action, reason_code=reason,
            episode_id=(reference_episodes[d.symbol].episode_id if d.symbol in reference_episodes and d.episode
                        and reference_episodes[d.symbol].effective_entry_date == d.episode.effective_entry_date else None),
            stock_name=c.stock_name if c else d.episode.stock_name if d.episode else None,
            previous_action=old.action if old else None, rank=c.rank if c else None, score=c.score if c else None,
            previous_rank=old.rank if old else None, previous_score=old.score if old else None,
            effective_trade_date=target_trade_date, price_basis=program.entry_price_basis,
            component_scores_json=c.component_scores if c else {}, evidence_json=evidence,
            operation_advice_json={**evidence, "action": d.action, "reason_code": reason,
                "human_label": "ST 强退建议，实际成交状态待独立确认" if d.symbol in st_exits else
                    "个股禁买，暂不进入荐股列表" if reason == MANUAL_BUY_BLOCKED else
                    "退出建议，停牌期间暂不可执行" if state.get("state") == "EXIT_PENDING" else
                    "暂停推荐，单独跟踪，不占推荐名额" if paused else
                    "继续推荐，达到复核日数不自动退出" if evidence["time_review"] and evidence["time_review"]["due"] else
                    "按有效选股信号生成推荐，实际买卖由人工决定"}))
    state = {"policy_version": SIGNAL_RECOMMENDATION_POLICY, "episodes": dump_episodes(carried.values())}
    state["state_sha256"] = canonical_json_sha256(state)
    entered = sum(i.action == ACTION_ENTER for i in items)
    held = sum(i.action == ACTION_HOLD for i in items)
    exited = sum(i.action == ACTION_EXIT for i in items)
    summary = {
        "schema_version": "advisory_forward_signal_summary_v1", "signal_state": state,
        "recommendation_policy_version": SIGNAL_RECOMMENDATION_POLICY,
        "target_shortfall": max(0, program.target_count - entered - held),
        "shortfall_reason": "INSUFFICIENT_ELIGIBLE_CANDIDATES" if entered + held < program.target_count else None,
        "replacement_budget_used": result.replacement_budget_used,
        "paused_tracking_count": sum(is_tracking(e) for e in carried.values()),
        "selection_run_id": selection_run_id, "publication_stage": "AFTER_CLOSE_PUBLISH", "manual_gate": False,
        "advisory_date_context": {"decision_as_of_trade_date": str(decision_as_of_trade_date),
            "selection_as_of_trade_date": str(decision_as_of_trade_date), "target_trade_date": str(target_trade_date)},
        "universe_receipt": universe_receipt,
        "signal_market_receipt": canonicalize({s: asdict(m) for s, m in signal_market.items()}),
        "signal_market_sha256": canonical_json_sha256({s: asdict(m) for s, m in signal_market.items()}),
    }
    return AdvisoryRecommendationListVersion(list_version_id=list_id, program_id=program.program_id,
        binding_version_id=binding_version_id, review_run_id=review_run_id, trade_date=target_trade_date,
        previous_list_version_id=previous_list.list_version_id if previous_list else None, version_status="PUBLISHED",
        target_count=program.target_count, active_count=entered + held, entered_count=entered, held_count=held,
        exited_count=exited, waiting_count=sum(i.item_state == "WAITING" for i in items),
        changed_count=entered + exited, turnover_rate=(entered + exited) / program.target_count,
        overlap_rate=held / len(episodes) if episodes else None, summary_json=summary), items


def suspended(candidate):
    return bool(candidate and (
        (candidate.evidence or {}).get("suspended") is True
        or candidate.reason_code in {"SUSPENDED", "FULL_DAY_SUSPENDED"}
    ))


def tracking(episode):
    return dict((episode.evidence or {}).get(TRACKING_KEY) or {})


def is_tracking(episode):
    return tracking(episode).get("state") in {"PAUSED", "EXIT_PENDING"}


def signal_transition(*, engine=None, native_builder=None, policy, decision_trade_date,
                      candidates, active_episodes, rank_observation, **kwargs):
    """Reuse rank/risk logic; separate paused follow-up and refill vacancies.

    The rank-exit budget remains five (or the program's configured value).
    All resulting vacancies can be filled: risk exits, suspensions, and an
    existing shortfall do not consume that active replacement budget.
    """
    if rank_observation.status == "DATA_UNAVAILABLE":
        return AdvisoryListTransitionResultV1((), tuple(active_episodes), (), (),
                                              ("ADVISORY_HR_RANK_OBSERVATION_DATA_UNAVAILABLE",), 0)
    by_symbol = {c.symbol: c for c in candidates}
    if len(by_symbol) != len(candidates):
        raise ValueError("recommendation candidates contain duplicate symbols")
    normal, monitored = [], []
    for episode in active_episodes:
        (monitored if is_tracking(episode) or suspended(by_symbol.get(episode.symbol)) else normal).append(episode)
    available = tuple(c for c in candidates if not suspended(c))
    # Today's risk exits must not consume the eligible-entry cutoff before
    # the engine skips them. Walk the original candidate pool in raw-rank
    # order; the target_count limits membership after those exclusions.
    eligible = frozenset(c.symbol for c in available
                         if c.entry_mark_available and c.entry_mark is not None and c.score is not None
                         and not (c.evidence or {}).get("manual_buy_blacklist")
                         and not (c.evidence or {}).get("st_force_exit"))
    legacy = replace(policy, time_stop_days=0, recommendation_policy_version=LEGACY_RECOMMENDATION_POLICY)
    if native_builder:
        result = native_builder(policy=legacy, decision_trade_date=decision_trade_date,
                                candidates=available, active_episodes=normal,
                                rank_observation=rank_observation, **kwargs)
    else:
        result = engine.transition(policy=legacy, decision_trade_date=decision_trade_date,
                                   candidates=available, active_episodes=normal, rank_observation=rank_observation,
                                   _fill_all_vacancies=True, _eligible_entry_symbols=eligible, **kwargs)
    if result.blocking_diagnostics:
        return result
    decisions = list(result.decisions)
    handled = {d.symbol for d in decisions if d.action in {ACTION_ENTER, ACTION_HOLD}}
    # An evaluated resume may start a new segment. It never silently restores
    # the original entry, consecutive-days counter, or entry price.
    for episode in monitored:
        candidate = by_symbol.get(episode.symbol)
        if episode.symbol in handled:
            continue
        prior = tracking(episode)
        weak = (candidate.rank > policy.rank_exit_threshold
                if candidate and candidate.score is not None else None)
        count = episode.weak_rank_confirm_days + 1 if weak else 0 if weak is False else episode.weak_rank_confirm_days
        st_exit = bool(candidate and (candidate.evidence or {}).get("st_force_exit"))
        exit_signal = st_exit or bool(weak and count >= policy.rank_exit_confirm_days)
        state = {
            **prior, "policy_version": SIGNAL_RECOMMENDATION_POLICY,
            "state": "EXIT_PENDING" if exit_signal else "PAUSED",
            "paused_since": prior.get("paused_since", str(decision_trade_date)),
            "signal_status": "UNKNOWN" if weak is None else "EXIT" if exit_signal else "REVIEWED",
            "exit_signal_date": (prior.get("exit_signal_date") or str(decision_trade_date)) if exit_signal else None,
        }
        current = replace(episode, weak_rank_confirm_days=count, return_bps=None,
                          current_rank=candidate.rank if candidate and candidate.score is not None else None,
                          current_score=candidate.score if candidate else None,
                          still_active_mark_price=None, evidence={**(episode.evidence or {}), TRACKING_KEY: state})
        reason = EXIT_ST_FORCE if st_exit else EXIT_PENDING if exit_signal else PAUSED
        action = ACTION_WATCH if prior else ACTION_EXIT
        exit_price = None
        if candidate and not suspended(candidate) and candidate.exit_mark_available and candidate.exit_mark is not None:
            state = {**state, "state": "CLOSED", "signal_status": "EXIT" if exit_signal else "NOT_SELECTED"}
            current = replace(current, evidence={**(current.evidence or {}), TRACKING_KEY: state})
            action, reason = ACTION_EXIT, EXIT_ST_FORCE if st_exit else "RESUMED_EXIT_SIGNAL" if exit_signal else "RESUMED_NOT_SELECTED"
            exit_price = candidate.exit_mark
        decisions = [d for d in decisions if d.symbol != episode.symbol]
        if candidate is not None:
            decisions.append(AdvisoryTransitionDecisionV1(action, episode.symbol, reason, current, candidate,
                                                          exit_price=exit_price))
        else:
            # Missing evidence remains explicit and cannot be turned into a
            # fabricated weak-rank observation or a sale at the last quote.
            from backend.services.advisory_list_transition import AdvisoryTransitionCandidateV1
            missing = AdvisoryTransitionCandidateV1(episode.symbol, rank_observation.synthetic_missing_rank,
                                                    None, None, None, False, False,
                                                    evidence={"signal_status": "UNKNOWN"})
            decisions.append(AdvisoryTransitionDecisionV1(action, episode.symbol, reason, current, missing))
    active = []
    for episode in result.active_episodes:
        evidence = {**(episode.evidence or {}), "recommendation_policy_version": SIGNAL_RECOMMENDATION_POLICY}
        due = (None if evidence.get("counter_status") == "UNKNOWN" else
               bool(policy.time_stop_days and episode.holding_trading_days >= policy.time_stop_days))
        evidence["time_review"] = {"due": due, "threshold_trading_days": policy.time_stop_days,
                                   "action": "REVIEW_ONLY"}
        updated = replace(episode, evidence=evidence)
        active.append(updated)
        decisions = [replace(d, episode=updated, reason_code=REVIEW_DUE if due and d.reason_code == "NONE" else d.reason_code)
                     if d.episode and d.episode.episode_id == episode.episode_id else d for d in decisions]
    decided = {d.symbol for d in decisions}
    blocked = [replace(candidate, reason_code=MANUAL_BUY_BLOCKED) for candidate in candidates
               if candidate.symbol not in decided and (candidate.evidence or {}).get("manual_buy_blacklist")]
    decisions.extend(AdvisoryTransitionDecisionV1(ACTION_WATCH, candidate.symbol, MANUAL_BUY_BLOCKED, None, candidate)
                     for candidate in blocked)
    return replace(result, decisions=tuple(decisions), active_episodes=tuple(active))
