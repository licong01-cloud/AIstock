"""Account-state-dependent controls applied after the frozen strategy targets."""
from __future__ import annotations

from backend.services.selection_center.risk_policy import StockRiskPolicyService, confirmed_st_exit_decisions
from backend.services.selection_center.runtime_profile import parse_selection_runtime_profile
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError

from .localsim_file_inputs import current_file_dataset


def cap_manual_buy_targets(targets, positions, blocks):
    effective = []
    receipts = []
    for target in targets:
        position = positions.get(target.symbol)
        current = int(position.quantity) if position is not None else 0
        if target.symbol not in blocks or target.target_quantity <= current:
            effective.append(target)
            continue
        receipt = {
            "symbol": target.symbol,
            "reason_code": "MANUAL_BUY_BLACKLIST_ACTIVE",
            "entry": blocks[target.symbol],
            "strategy_target_quantity": target.target_quantity,
            "current_quantity": current,
            "effective_target_quantity": current,
            "blocked_buy_quantity": target.target_quantity - current,
        }
        receipts.append(receipt)
        effective.append(target.model_copy(update={
            "target_quantity": current,
            "target_weight": None,
            "reason": "manual_buy_blacklist_cap",
            "metadata": {**target.metadata, "manual_buy_blacklist": receipt},
        }))
    return effective, receipts


def release_manual_buy_blacklist(release):
    config = (release.release_config_json.get("metadata") or {}).get("selection_runtime_config") or {}
    runtime_profile = config.get("runtime_profile") or {}
    if "manual_buy_blacklist" not in runtime_profile:
        return None
    profile = parse_selection_runtime_profile(config)
    return [row.model_dump(mode="json") for row in profile.manual_buy_blacklist or []]


def apply_localsim_position_controls(*, release, evidence, targets, positions, candidates=()):
    config = (release.release_config_json.get("metadata") or {}).get("selection_runtime_config") or {}
    runtime_profile = config.get("runtime_profile") or {}
    if not any(key in runtime_profile for key in ("manual_buy_blacklist", "st_force_exit")):
        return targets, None
    from backend.services.selection_center.canonical_pit_runtime import CANONICAL_PIT_RUNTIME_LEASE_KEY

    observed_lease = evidence.evidence_payload_json.get(CANONICAL_PIT_RUNTIME_LEASE_KEY)
    if observed_lease is not None:
        if config.get(CANONICAL_PIT_RUNTIME_LEASE_KEY) not in (None, observed_lease):
            raise DataUnavailableError("ST position controls differ from the daily frozen PIT authority",
                                       context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
        config = {**config, CANONICAL_PIT_RUNTIME_LEASE_KEY: observed_lease}
    profile = parse_selection_runtime_profile(config)
    manual_blocks = profile.manual_buy_blocks(evidence.target_trade_date)
    effective, blocked = cap_manual_buy_targets(targets, positions, manual_blocks)
    holdings = {symbol: lot for symbol, lot in positions.items() if lot.quantity > 0}
    forced = []
    if profile.st_force_exit and holdings:
        if current_file_dataset() is not None:
            # The frozen membership spans do not encode the reason for a gap.
            raise DataUnavailableError("historical ST exit requires frozen dated ST event evidence",
                                       context={"reason_code": "FROZEN_DATASET_ST_FORCE_EXIT_UNAVAILABLE"})
        if evidence.cutoff_date is None:
            raise DataUnavailableError("ST exit is missing the frozen data cutoff",
                                       context={"reason_code": "ST_FORCE_EXIT_PIT_UNAVAILABLE"})
        decisions = confirmed_st_exit_decisions(
            symbols=list(holdings), trade_date=evidence.target_trade_date,
            cutoff_date=evidence.cutoff_date, profile=profile.risk_policy,
        )
        forced = StockRiskPolicyService().forced_exit_targets(
            decisions=decisions, current_positions=holdings, trade_date=evidence.target_trade_date,
            package_id=release.package_id, manifest_sha256=release.manifest_sha256,
            existing_target_symbols=set(),
        )
        forced_symbols = {target.symbol for target in forced}
        effective = [target for target in effective if target.symbol not in forced_symbols] + forced
    return effective, {
        "manual_buy_blocks": blocked,
        "manual_buy_candidate_blocks": [
            {"symbol": candidate.symbol, "rank": candidate.rank, "entry": manual_blocks[candidate.symbol],
             "reason_code": "MANUAL_BUY_BLACKLIST_ACTIVE", "existing_position": candidate.symbol in holdings}
            for candidate in candidates if candidate.symbol in manual_blocks
        ],
        "manual_buy_replacements": [{"symbol": target.symbol, **target.metadata["manual_buy_replacement"]}
                                    for target in effective if target.metadata.get("manual_buy_replacement")],
        "st_force_exit_targets": [
            {"symbol": target.symbol, "target_quantity": 0, "current_quantity": holdings[target.symbol].quantity,
             "risk_policy": target.metadata["risk_policy"]} for target in forced
        ],
    }


def st_exit_execution_receipt(position_controls, orders, *, economic_receipt_id, terminal):
    """Project only cumulative order facts after existing durable persistence."""
    target_symbols = {target["symbol"] for target in position_controls.get("st_force_exit_targets", [])}
    orders_by_symbol = {}
    for order in orders:
        if order.side.value == "SELL" and order.symbol in target_symbols:
            if order.symbol in orders_by_symbol:
                raise RuntimeConfigInvalidError("ST exit order population contains multiple sell orders for one symbol")
            orders_by_symbol[order.symbol] = order
    rows = []
    for target in position_controls.get("st_force_exit_targets", []):
        order = orders_by_symbol.get(target["symbol"])
        if order is None and target["intent_quantity"] > 0:
            rows.append({**target, "execution_status": "UNAVAILABLE",
                         "filled_quantity": None, "remaining_exit_quantity": None})
            continue
        filled = int(order.filled_quantity) if order is not None else 0
        remaining = target["current_quantity"] - filled
        if not 0 <= filled <= target["intent_quantity"] or remaining < 0:
            raise RuntimeConfigInvalidError("ST exit order facts differ from the frozen target")
        if remaining == 0:
            status = "FILLED"
        elif order is None:
            status = "NOT_EMITTED"
        else:
            status = "UNFILLED_REMAINDER" if terminal else "IN_FLIGHT"
        rows.append({
            **target, "execution_status": status, "order_id": order.order_id if order else None,
            "order_status": order.status.value if order else None,
            "filled_quantity": filled, "remaining_exit_quantity": remaining,
        })
    return {"economic_receipt_id": economic_receipt_id, "targets": rows}


def read_committed_st_exit_execution(run_payload, orders):
    """Reconstruct the display receipt from the exact committed order hashes.

    Projection replay or a failure after the economic commit cannot invent a
    fill, lose a T+1 residual, or rely on a stale auxiliary run field.
    """
    from backend.services.simulation_execution.localsim.models import LocalSimEconomicReceiptV1, LocalSimProjectionOutboxV1
    from backend.services.simulation_execution.localsim.persistence import local_sim_hashed_fact_map

    controls = run_payload.get("position_controls") or {}
    raw_outbox = run_payload.get("local_sim_projection_outbox_v1")
    if not controls.get("st_force_exit_targets") or raw_outbox is None:
        return None
    outbox = LocalSimProjectionOutboxV1.model_validate(raw_outbox)
    raw_receipt = (run_payload.get("local_sim_economic_receipts_v1") or {}).get(outbox.receipt_id)
    if raw_receipt is None:
        raise DataUnavailableError("ST exit economic receipt is missing", context={"reason_code": "ST_EXIT_RECEIPT_UNAVAILABLE"})
    receipt = LocalSimEconomicReceiptV1.model_validate(raw_receipt)
    if (receipt.receipt_id != outbox.receipt_id or receipt.run_id != outbox.run_id or receipt.plan_id != outbox.plan_id
            or receipt.generation != outbox.generation
            or receipt.economic_hash != outbox.economic_hash
            or local_sim_hashed_fact_map(tuple(orders), identity_field="order_id", fact_type="order") != receipt.economic_facts.get("order_hashes")):
        raise DataUnavailableError("ST exit order facts differ from the committed generation",
                                   context={"reason_code": "ST_EXIT_RECEIPT_UNAVAILABLE", "receipt_id": receipt.receipt_id})
    persistence = (outbox.projection_payload.get("completed_persistence")
                   or outbox.projection_payload.get("local_sim_persistence") or {})
    return st_exit_execution_receipt(controls, orders, economic_receipt_id=receipt.receipt_id,
                                     terminal=bool(persistence.get("economic_terminal") or persistence.get("terminal")))


def require_buy_intents_admitted(*, release, trade_date, intents):
    config = (release.release_config_json.get("metadata") or {}).get("selection_runtime_config") or {}
    if not (config.get("runtime_profile") or {}).get("manual_buy_blacklist"):
        return
    blocks = parse_selection_runtime_profile(config).manual_buy_blocks(trade_date)
    denied = [intent.symbol for intent in intents if intent.side.value == "BUY" and intent.symbol in blocks]
    if denied:
        raise RuntimeConfigInvalidError("execution plan contains a prohibited BUY",
                                       context={"reason_code": "MANUAL_BUY_BLACKLIST_ACTIVE", "symbols": sorted(set(denied))})
