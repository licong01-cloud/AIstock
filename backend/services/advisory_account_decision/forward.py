"""Publish account plans as recommendations, keeping fills and account ledgers separate."""

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.trading_core.errors import DataUnavailableError
from .contracts import AdvisoryAccountSnapshot
from .transition import planned_symbols


def build_forward_account_list(
    *,
    receipt,
    program,
    binding_version_id,
    review_run_id,
    target_trade_date,
    decision_as_of_trade_date,
    selection_run_id,
    candidates,
    active_episodes,
    previous_list,
    previous_items,
    universe_receipt=None,
):
    from backend.services.advisory_program import AdvisoryRecommendationListItem, AdvisoryRecommendationListVersion

    snapshot = AdvisoryAccountSnapshot.model_validate(receipt["snapshot"])
    from backend.services.strategy_package.r2719_policy import R2719_COMBINATION

    if (
        receipt["decision_method"] != R2719_COMBINATION
        or canonical_json_sha256({k: v for k, v in receipt.items() if k != "receipt_sha256"})
        != receipt["receipt_sha256"]
    ):
        raise DataUnavailableError(
            "Forward account plan has an invalid decision method or receipt hash",
            context={"reason_code": "ADVISORY_ACCOUNT_PUBLICATION_RECEIPT_INVALID"},
        )
    expected = (program.package_ids, decision_as_of_trade_date.isoformat(), target_trade_date.isoformat())
    actual = ([receipt["package_id"]], receipt["clocks"]["data_cutoff"], receipt["clocks"]["target_trade_date"])
    if expected != actual:
        raise DataUnavailableError(
            "Account plan differs from the forward publication context",
            context={"reason_code": "ADVISORY_ACCOUNT_PUBLICATION_CONTEXT_MISMATCH"},
        )
    list_id = (
        "advlv_"
        + canonical_json_sha256([program.program_id, binding_version_id, str(target_trade_date), selection_run_id])[:32]
    )
    selected = planned_symbols(receipt)
    by_symbol = {candidate.symbol: candidate for candidate in candidates}
    active = {episode.symbol: episode for episode in active_episodes}
    previous = {item.symbol: item for item in previous_items}
    orders = {}
    for row in receipt["plan"]["orders"]:
        orders.setdefault(row["symbol"], []).append(row)
    symbols = selected | set(snapshot.holdings) | set(by_symbol) | set(active)
    items = []
    for symbol in sorted(symbols, key=lambda s: ((by_symbol[s].rank if s in by_symbol else float("inf")), s)):
        candidate, old, prior = by_symbol.get(symbol), active.get(symbol), previous.get(symbol)
        sold = symbol in snapshot.holdings and symbol not in selected
        if sold and old is None:
            action, state, reason = "WATCH", "WATCH", "ACCOUNT_SELL_PLAN_UNTRACKED"
        elif sold:
            action, state, reason = "EXIT", "WAITING", "ACCOUNT_SELL_PLAN"
        elif symbol in snapshot.holdings:
            action, state, reason = "HOLD", "ACTIVE", "ACCOUNT_HOLD_PLAN"
        elif symbol in selected:
            action, state, reason = "WATCH", "WATCH", "ACCOUNT_BUY_PLAN"
        elif old is not None:
            action, state, reason = "EXIT", "WAITING", "ACCOUNT_HOLDING_ABSENT"
        else:
            action, state, reason = "WATCH", "WATCH", "ACCOUNT_NO_BUY_PLAN"
        evidence = {
            "schema_version": "advisory_forward_account_plan_item_v1",
            "account_id": snapshot.account_id,
            "snapshot_sha256": snapshot.snapshot_sha256,
            "account_decision_receipt_sha256": receipt["receipt_sha256"],
            "source_run_id": selection_run_id,
            "decision_as_of_trade_date": str(decision_as_of_trade_date),
            "target_trade_date": str(target_trade_date),
            "execution_evidence_level": "RECOMMENDATION_ONLY_NOT_EXECUTED",
        }
        items.append(
            AdvisoryRecommendationListItem(
                list_item_id="advli_" + canonical_json_sha256([list_id, symbol])[:32],
                list_version_id=list_id,
                program_id=program.program_id,
                binding_version_id=binding_version_id,
                symbol=symbol,
                item_state=state,
                action=action,
                reason_code=reason,
                episode_id=old.episode_id if old else None,
                stock_name=candidate.stock_name if candidate else old.stock_name if old else None,
                previous_action=prior.action if prior else None,
                rank=candidate.rank if candidate else None,
                score=candidate.score if candidate else None,
                previous_rank=prior.rank if prior else None,
                previous_score=prior.score if prior else None,
                price_basis=program.entry_price_basis,
                effective_trade_date=target_trade_date,
                component_scores_json=candidate.component_scores if candidate else {},
                evidence_json=evidence,
                operation_advice_json={
                    **evidence,
                    "action": action,
                    "reason_code": reason,
                    "account_orders": orders.get(symbol, []),
                    "execution_status": "NOT_DUE",
                    "human_label": {
                        "ACCOUNT_SELL_PLAN_UNTRACKED": "账户计划卖出；尚无荐股跟踪记录，历史收益未知",
                        "ACCOUNT_SELL_PLAN": "账户计划卖出；尚未确认成交",
                        "ACCOUNT_HOLD_PLAN": "账户计划继续持有",
                        "ACCOUNT_BUY_PLAN": "账户计划买入；尚未确认成交",
                        "ACCOUNT_HOLDING_ABSENT": "账户快照已不持有，结束荐股跟踪",
                        "ACCOUNT_NO_BUY_PLAN": "原始主排序候选；本次账户未生成买入计划",
                    }[reason],
                },
            )
        )
    held = sum(item.action == "HOLD" for item in items)
    return AdvisoryRecommendationListVersion(
        list_version_id=list_id,
        program_id=program.program_id,
        binding_version_id=binding_version_id,
        review_run_id=review_run_id,
        trade_date=target_trade_date,
        previous_list_version_id=previous_list.list_version_id if previous_list else None,
        version_status="PUBLISHED",
        target_count=program.target_count,
        active_count=held,
        entered_count=0,
        held_count=held,
        exited_count=0,
        waiting_count=sum(i.item_state == "WAITING" for i in items),
        changed_count=sum(i.action != i.previous_action for i in items),
        turnover_rate=None,
        overlap_rate=None,
        summary_json={
            "schema_version": "advisory_forward_account_plan_summary_v1",
            "account_decision": receipt,
            "planned_buy_count": sum(o["side"] == "BUY" for o in receipt["plan"]["orders"]),
            "planned_sell_count": sum(o["side"] == "SELL" for o in receipt["plan"]["orders"]),
            "advisory_date_context": {
                "decision_as_of_trade_date": str(decision_as_of_trade_date),
                "selection_as_of_trade_date": str(decision_as_of_trade_date),
                "target_trade_date": str(target_trade_date),
            },
            "selection_run_id": selection_run_id,
            "publication_stage": "AFTER_CLOSE_PUBLISH",
            "execution_evidence_level": "RECOMMENDATION_ONLY_NOT_EXECUTED",
            "manual_gate": False,
        },
    ), items
