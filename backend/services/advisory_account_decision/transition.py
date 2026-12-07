"""Project an already computed account plan without applying a second rank policy."""

from dataclasses import replace

from backend.services.advisory_list_transition import (
    AdvisoryListTransitionEngine,
    AdvisoryListTransitionError,
    AdvisoryListTransitionResultV1,
    AdvisoryTransitionDecisionV1,
    AdvisoryTransitionEpisodeV1,
)
from backend.services.advisory_historical_range.canonical import canonical_json_sha256


def planned_symbols(receipt):
    if receipt.get("recommendation_policy_version") == "advisory_recommendation_signal_v1":
        selected = receipt["plan"]["selected_symbols"]
        if len(selected) != len(set(selected)):
            raise AdvisoryListTransitionError("Recommendation plan contains duplicate symbols")
        return set(selected)
    shares = {s: h["physical_shares"] for s, h in receipt["snapshot"]["holdings"].items()}
    for order in receipt["plan"]["orders"]:
        if order["side"] not in {"BUY", "SELL"} or type(order["shares"]) is not int or order["shares"] <= 0:
            raise AdvisoryListTransitionError("Account plan contains an invalid side or share quantity")
        old = shares.get(order["symbol"], 0)
        shares[order["symbol"]] = old + order["shares"] * (1 if order["side"] == "BUY" else -1)
    if any(v < 0 for v in shares.values()):
        raise AdvisoryListTransitionError("Account plan sells more shares than it owns")
    return {s for s, n in shares.items() if n > 0}


def account_plan_transition(
    *,
    receipt,
    policy,
    decision_trade_date,
    candidates,
    active_episodes,
    episode_identity_allocator,
    effective_entry_date,
    entry_mark_unavailable_action=None,
    rank_observation=None,
    **_,
):
    if canonical_json_sha256({k: v for k, v in receipt.items() if k != "receipt_sha256"}) != receipt["receipt_sha256"]:
        raise AdvisoryListTransitionError("Account decision receipt hash mismatch")
    from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY
    if policy.recommendation_policy_version == SIGNAL_RECOMMENDATION_POLICY:
        if receipt.get("recommendation_policy_version") != SIGNAL_RECOMMENDATION_POLICY:
            raise AdvisoryListTransitionError("Signal lists require a versioned recommendation-state role receipt")
        from backend.services.advisory_signal_policy import signal_transition
        return signal_transition(
            native_builder=lambda **kwargs: account_plan_transition(receipt=receipt, **kwargs), policy=policy,
            decision_trade_date=decision_trade_date, candidates=candidates, active_episodes=active_episodes,
            rank_observation=rank_observation, episode_identity_allocator=episode_identity_allocator,
            effective_entry_date=effective_entry_date, entry_mark_unavailable_action=entry_mark_unavailable_action,
        )
    desired = planned_symbols(receipt)
    if len(desired) > policy.target_count:
        raise AdvisoryListTransitionError("Account plan exceeds the recommendation target contract")
    old = {episode.symbol: episode for episode in active_episodes}
    by_symbol = {candidate.symbol: candidate for candidate in candidates}
    missing = (desired | set(old) | receipt["snapshot"]["holdings"].keys()) - by_symbol.keys()
    if missing:
        raise AdvisoryListTransitionError(
            "Account plan lacks dated mark/rank observations for " + ",".join(sorted(missing))
        )
    decisions, active, exited, watch, diagnostics = [], [], [], [], []
    for symbol in sorted(
        desired | set(old) | receipt["snapshot"]["holdings"].keys(), key=lambda s: (by_symbol[s].rank, s)
    ):
        candidate = by_symbol[symbol]
        episode = old.get(symbol)
        evidence = candidate.evidence or {}
        unscored = (
            evidence.get("rank_status") or evidence.get("component_scores", {}).get("rank_status")
        ) == "UNKNOWN_UNSCORED_ACCOUNT_HOLDING"
        if symbol not in desired and episode is None:
            # A real account can predate its Advisory tracking history. Carry
            # its SELL intent, but never fabricate an entry episode or return.
            watch.append(candidate)
            decisions.append(
                AdvisoryTransitionDecisionV1("WATCH", symbol, "ACCOUNT_SELL_PLAN_UNTRACKED", None, candidate)
            )
            continue
        if symbol in desired and episode is None:
            if symbol in receipt["snapshot"]["holdings"] and unscored:
                watch.append(candidate)
                decisions.append(
                    AdvisoryTransitionDecisionV1("WATCH", symbol, "ACCOUNT_HOLD_PLAN_UNTRACKED", None, candidate)
                )
                continue
            if not candidate.entry_mark_available or candidate.entry_mark is None:
                if entry_mark_unavailable_action == "WAITING":
                    decisions.append(AdvisoryTransitionDecisionV1("WAITING", symbol, "WAITING_PRICE", None, candidate))
                    continue
                diagnostics.append("ADVISORY_ACCOUNT_ENTRY_MARK_UNAVAILABLE:" + symbol)
                continue
            observed = symbol in receipt["snapshot"]["holdings"]
            reason = "ACCOUNT_OBSERVED_HOLDING" if observed else "ACCOUNT_BUY_PLAN"
            episode = AdvisoryTransitionEpisodeV1(
                episode_id=episode_identity_allocator(candidate),
                symbol=symbol,
                entry_signal_date=decision_trade_date,
                effective_entry_date=effective_entry_date(candidate),
                entry_price=candidate.entry_mark,
                entry_rank=candidate.rank,
                entry_score=candidate.score,
                current_rank=candidate.rank,
                current_score=candidate.score,
                still_active_mark_price=candidate.entry_mark,
                evidence={
                    "account_receipt_sha256": receipt["receipt_sha256"],
                    "price_basis": "RECOMMENDATION_REFERENCE_NOT_ACCOUNT_COST",
                },
            )
            active.append(episode)
            decisions.append(
                AdvisoryTransitionDecisionV1(
                    "ENTER", symbol, reason, episode, candidate, entry_price=candidate.entry_mark
                )
            )
        else:
            if not candidate.exit_mark_available or candidate.exit_mark is None:
                if entry_mark_unavailable_action == "WAITING":
                    active.append(episode)
                    decisions.append(
                        AdvisoryTransitionDecisionV1("WAITING", symbol, "WAITING_PRICE", episode, candidate)
                    )
                    continue
                diagnostics.append("ADVISORY_ACCOUNT_MARK_UNAVAILABLE:" + symbol)
                continue
            marked = AdvisoryListTransitionEngine._mark_episode(episode, candidate, policy, increment_weak=None)
            if unscored:
                marked = replace(marked, current_rank=None, current_score=None)
            if symbol in desired:
                active.append(marked)
                decisions.append(AdvisoryTransitionDecisionV1("HOLD", symbol, "ACCOUNT_HOLD_PLAN", marked, candidate))
            else:
                reason = "ACCOUNT_SELL_PLAN" if symbol in receipt["snapshot"]["holdings"] else "ACCOUNT_HOLDING_ABSENT"
                completed = replace(marked, still_active_mark_price=candidate.exit_mark)
                exited.append(completed)
                decisions.append(
                    AdvisoryTransitionDecisionV1(
                        "EXIT", symbol, reason, completed, candidate, exit_price=candidate.exit_mark
                    )
                )
    for candidate in candidates:
        if (
            candidate.symbol not in desired
            and candidate.symbol not in old
            and candidate.symbol not in receipt["snapshot"]["holdings"]
        ):
            watch.append(candidate)
            decisions.append(
                AdvisoryTransitionDecisionV1("WATCH", candidate.symbol, "ACCOUNT_NO_BUY_PLAN", None, candidate)
            )
    return AdvisoryListTransitionResultV1(
        tuple(decisions),
        tuple(active),
        tuple(exited),
        tuple(watch),
        tuple(diagnostics),
        sum(d.action == "EXIT" for d in decisions),
    )
