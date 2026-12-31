"""Deterministic LocalSim calculations behind the scheduler facade.

Each delegate receives the live scheduler module as _origin. Resolve collaborators
there at call time so existing scheduler patches and overrides stay effective.
"""

from __future__ import annotations


def _impl__build_dynamic_target_equity_basis(_origin, /, *, binding, cash, frozen_cash, positions, prices, source):
    invalid_marks: list[dict[str, _origin.Any]] = []
    market_value = 0.0
    for symbol, position in positions.items():
        quantity = int(position.quantity)
        if quantity <= 0:
            continue
        raw_price = prices.get(symbol)
        try:
            price = float(raw_price) if raw_price is not None else float("nan")
        except (TypeError, ValueError):
            price = float("nan")
        if not _origin.math.isfinite(price) or price <= 0:
            invalid_marks.append({"symbol": symbol, "price": raw_price})
            continue
        market_value += quantity * price
    if invalid_marks:
        raise _origin.DataUnavailableError(
            "dynamic target sizing requires positive finite marks for all held positions",
            context={
                "strategy_id": binding.strategy_id,
                "binding_id": binding.binding_id,
                "broker_backend": binding.broker_backend.value,
                "invalid_marks": invalid_marks,
            },
        )
    total_equity = float(cash) + float(frozen_cash) + market_value
    if total_equity <= 0:
        raise _origin.RuntimeConfigInvalidError(
            "dynamic target sizing requires positive strategy-slot total_equity",
            context={
                "strategy_id": binding.strategy_id,
                "binding_id": binding.binding_id,
                "broker_backend": binding.broker_backend.value,
                "cash": float(cash),
                "frozen_cash": float(frozen_cash),
                "market_value": market_value,
            },
        )
    return total_equity, {
        "schema_version": "simulation_target_equity_basis_v1",
        "source": source,
        "strategy_id": binding.strategy_id,
        "binding_id": binding.binding_id,
        "broker_backend": binding.broker_backend.value,
        "cash": float(cash),
        "frozen_cash": float(frozen_cash),
        "market_value": market_value,
        "total_equity": total_equity,
        "capital_allocation": float(binding.capital_allocation),
        "position_count": sum(1 for position in positions.values() if int(position.quantity) > 0),
    }


def _impl__frozen_pre_trade_tradability(_origin, /, plan):
    statuses: dict[str, dict[str, _origin.Any]] = {}
    for decision in plan.trading_rule_decisions:
        raw = decision.price_limit_rule.get("pre_trade_tradability")
        if raw is None:
            continue
        if not isinstance(raw, dict):
            raise _origin.DataUnavailableError(
                "frozen execution plan pre-trade tradability carrier is invalid",
                context={
                    "reason_code": "SIMULATION_FROZEN_PRE_TRADE_TRADABILITY_INVALID",
                    "plan_id": plan.plan_id,
                    "decision_id": decision.decision_id,
                    "symbol": decision.symbol,
                    "actual_type": type(raw).__name__,
                },
            )
        candidate = _origin.deepcopy(raw)
        reference = candidate.get("daily_trading_context")
        if reference is not None:
            if not isinstance(reference, dict) or not isinstance(reference.get("context"), dict):
                raise _origin.DataUnavailableError(
                    "frozen execution plan daily trading context reference is invalid",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_INVALID",
                        "plan_id": plan.plan_id,
                        "symbol": decision.symbol,
                    },
                )
            try:
                from .daily_limit_authority import parse_daily_trading_context

                daily_context = parse_daily_trading_context(reference["context"])
            except Exception as exc:
                raise _origin.DataUnavailableError(
                    "frozen execution plan daily trading context cannot be read back",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_INVALID",
                        "plan_id": plan.plan_id,
                        "symbol": decision.symbol,
                    },
                ) from exc
            fact = daily_context.symbols.get(decision.symbol)
            if (
                fact is None
                or reference.get("context_id") != daily_context.context_id
                or reference.get("context_hash") != daily_context.context_hash
                or reference.get("symbol_fact") != fact.canonical_payload()
                or plan.plan_payload_json.get("daily_trading_context") != daily_context.carrier_payload()
            ):
                raise _origin.DataUnavailableError(
                    "frozen execution plan daily trading context reference conflicts with plan identity",
                    context={
                        "reason_code": "DAILY_TRADING_CONTEXT_DECISION_REFERENCE_CONFLICT",
                        "plan_id": plan.plan_id,
                        "symbol": decision.symbol,
                    },
                )
        previous = statuses.get(decision.symbol)
        if previous is not None and previous != candidate:
            raise _origin.DataUnavailableError(
                "frozen execution plan contains conflicting pre-trade tradability evidence",
                context={
                    "reason_code": "SIMULATION_FROZEN_PRE_TRADE_TRADABILITY_CONFLICT",
                    "plan_id": plan.plan_id,
                    "symbol": decision.symbol,
                    "existing": previous,
                    "received": candidate,
                },
            )
        statuses[decision.symbol] = candidate
    return dict(sorted(statuses.items()))


def _impl__settle_local_sim_positions_for_trade_date(_origin, /, *, positions, trade_date, strategy_id, binding_id):
    settled: dict[str, _origin.PositionLot] = {}
    adjusted: list[dict[str, _origin.Any]] = []
    for symbol, position in positions.items():
        updated = position
        if position.trade_date < trade_date and int(position.available_quantity) < int(position.quantity):
            updated = position.model_copy(update={"available_quantity": int(position.quantity)})
            adjusted.append(
                {
                    "symbol": symbol,
                    "trade_date": position.trade_date.isoformat(),
                    "previous_available_quantity": int(position.available_quantity),
                    "settled_available_quantity": int(updated.available_quantity),
                    "quantity": int(position.quantity),
                }
            )
        settled[symbol] = updated
    return settled, {
        "schema_version": "localsim_tplus1_settlement_v1",
        "strategy_id": strategy_id,
        "binding_id": binding_id,
        "trade_date": trade_date.isoformat(),
        "position_count": len(positions),
        "settled_position_count": len(adjusted),
        "settled_positions": adjusted,
    }


def _impl__pre_trade_tradability_diagnostics(_origin, /, statuses):
    blocked = [
        {
            "symbol": symbol,
            "reason_code": status.get("reason_code"),
            "source": status.get("source"),
        }
        for symbol, status in sorted(statuses.items())
        if isinstance(status, dict) and not bool(status.get("is_tradable", True))
    ]
    return {
        "schema_version": "pre_trade_tradability_diagnostics_v1",
        "symbol_count": len(statuses),
        "blocked_symbol_count": len(blocked),
        "blocked_symbols": blocked,
    }


def _impl__validate_manifest_identity(_origin, /, *, manifest, runtime_release, binding):
    if manifest is None:
        return
    if manifest.package_id != binding.package_id or manifest.package_id != runtime_release.package_id:
        raise _origin.DataUnavailableError(
            "LocalSim manifest package_id does not match runtime release binding",
            context={
                "manifest_package_id": manifest.package_id,
                "release_package_id": runtime_release.package_id,
                "binding_package_id": binding.package_id,
            },
        )
    if (
        manifest.manifest_sha256 != binding.manifest_sha256
        or manifest.manifest_sha256 != runtime_release.manifest_sha256
    ):
        raise _origin.DataUnavailableError(
            "LocalSim manifest hash does not match runtime release binding",
            context={
                "manifest_sha256": manifest.manifest_sha256,
                "release_manifest_sha256": runtime_release.manifest_sha256,
                "binding_manifest_sha256": binding.manifest_sha256,
            },
        )


def _impl__json_safe_preview(_origin, /, value):
    if isinstance(value, dict):
        return {str(key): _origin._json_safe_preview(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_origin._json_safe_preview(item) for item in value]
    if isinstance(value, _origin.date | _origin.datetime):
        return value.isoformat()
    if isinstance(value, _origin.Decimal):
        return str(value)
    return value


def _impl__simulation_retry_source_fingerprint(_origin, /, *, run, retry_key):
    payload = dict(run.run_payload_json or {})
    payload.pop(_origin.SIMULATION_SCHEDULER_RETRY_CONTROL_PAYLOAD_KEY, None)
    payload.pop(_origin.SIMULATION_SCHEDULER_RETRY_CLAIMS_PAYLOAD_KEY, None)
    if retry_key == _origin._SIMULATION_BINDING_RETRY_KEY:
        payload = {
            key: _origin.deepcopy(payload.get(key))
            for key in (
                "submit_failure",
                "pre_run_failure",
                "broker_called",
                "submitted_intents",
                "failed_intents",
                "qmt_batch_id",
                "qmt_batch_status",
                "qmt_batch_result",
                "pre_trade_blocked_order_generation",
            )
            if key in payload
        }
    elif retry_key.startswith(_origin._SIMULATION_RECOVERY_RETRY_KEY_PREFIX):
        # Recovery attempts may durably advance evidence before failing. Those writes
        # describe progress for the same frozen run authority and must not make the
        # next scheduler tick look like a new source. Keep only the bounded preflight
        # carriers whose repair must bypass backoff; deep execution/economic evidence
        # remains excluded. Frozen run/binding/release/plan identity is hashed below.
        payload = {
            key: _origin.deepcopy(payload.get(key))
            for key in (
                "local_sim_projection_outbox_v1",
                "local_sim_projection_readback_failure",
                "local_sim_projection_terminal_failure",
                "local_sim_projection_readback_terminal_failure",
                "local_sim_persistence",
            )
            if key in payload
        }
    return _origin.canonical_json_sha256(
        {
            "schema_version": "simulation_scheduler_retry_source_v1",
            "retry_key": retry_key,
            "run_id": run.run_id,
            "trade_date": run.trade_date.isoformat(),
            "strategy_id": run.strategy_id,
            "binding_id": run.binding_id,
            "binding_hash": run.binding_hash,
            "release_id": run.release_id,
            "release_hash": run.release_hash,
            "execution_plan_id": run.execution_plan_id,
            "execution_plan_hash": run.execution_plan_hash,
            "status": run.status.value,
            "run_payload_json": payload,
        }
    )


def _impl__simulation_retry_error_evidence(_origin, /, *, exc, failure_stage):
    context = getattr(exc, "context", None)
    reason_code = context.get("reason_code") if isinstance(context, dict) else None
    normalized = _origin.simulation_retry_json_safe_evidence(
        {
            "type": type(exc).__name__,
            "message": str(exc),
            "reason_code": str(reason_code) if reason_code is not None else None,
            "context": _origin.deepcopy(context) if isinstance(context, dict) else context,
            "failure_stage": failure_stage,
        }
    )
    if not isinstance(normalized, dict):
        raise AssertionError("simulation retry error evidence normalization must return an object")
    return normalized


def _impl__pre_run_failure_diagnostic_with_unknown_side_effect(_origin, /, diagnostic):
    preserved = {
        key: value
        for key, value in diagnostic.items()
        if key not in {"broker_called", "submitted_intents", "failed_intents"}
    }
    return {
        **preserved,
        "broker_side_effect_state": "UNKNOWN",
        "next_action": (
            "reconcile broker and durable outbox state before any retry; the scheduler cannot prove whether "
            "the callback/clock tick produced a broker side effect"
        ),
    }


def _impl__preplan_unknown_failure_evidence(_origin, /, *, binding, diagnostic):
    context = diagnostic.get("context") if isinstance(diagnostic.get("context"), dict) else {}
    ordered_failures = context.get("ordered_failures")
    if not isinstance(ordered_failures, list):
        return None
    matching = [
        dict(item)
        for item in ordered_failures
        if isinstance(item, dict) and item.get("binding_id") == binding.binding_id
    ]
    if not matching:
        return None
    bounded = matching[:_origin._MINIQMT_KERNEL_PRODUCT_FAILURE_EVIDENCE_LIMIT]
    observed_failure_count = context.get("failure_count")
    failure_count = (
        observed_failure_count
        if type(observed_failure_count) is int and observed_failure_count >= len(matching)
        else len(matching)
    )
    observed_truncated_count = context.get("truncated_failure_count")
    truncated_failure_count = (
        observed_truncated_count
        if type(observed_truncated_count) is int and observed_truncated_count >= 0
        else max(0, failure_count - len(bounded))
    )
    normalized = _origin.simulation_retry_json_safe_evidence(bounded)
    if not isinstance(normalized, list):
        raise AssertionError("MiniQMT preplan unknown failure evidence must normalize to a list")
    runtime_ids = sorted(
        {
            str(item.get("runtime_id") or "").strip()
            for item in matching
            if str(item.get("runtime_id") or "").strip()
        }
    )
    runtime_authority_by_sha256: dict[str, dict[str, _origin.Any]] = {}
    for item in matching:
        authority = item.get("scheduler_runtime_authority")
        if not isinstance(authority, _origin.Mapping):
            continue
        normalized_authority = _origin.simulation_retry_json_safe_evidence(dict(authority))
        if not isinstance(normalized_authority, dict):
            raise AssertionError("MiniQMT runtime authority must normalize to an object")
        runtime_authority_by_sha256[_origin.canonical_json_sha256(normalized_authority)] = normalized_authority
    runtime_authorities = [runtime_authority_by_sha256[key] for key in sorted(runtime_authority_by_sha256)]
    identity_payload = {
        "schema_version": "miniqmt_preplan_unknown_failure_identity_v2",
        "binding_id": binding.binding_id,
        "runtime_ids": runtime_ids,
        "failure_count": failure_count,
        "all_failures_sha256": context.get("all_failures_sha256"),
        "omitted_failures_sha256": context.get("omitted_failures_sha256"),
        "runtime_authorities": runtime_authorities,
    }
    return {
        "schema_version": "miniqmt_preplan_unknown_failure_v1",
        "binding_id": binding.binding_id,
        "strategy_id": binding.strategy_id,
        "runtime_ids": runtime_ids,
        "failure_count": failure_count,
        "evidence_limit": _origin._MINIQMT_KERNEL_PRODUCT_FAILURE_EVIDENCE_LIMIT,
        "truncated_failure_count": truncated_failure_count,
        "ordered_failures": normalized,
        "all_failures_sha256": context.get("all_failures_sha256"),
        "omitted_failures_sha256": context.get("omitted_failures_sha256"),
        "runtime_authorities": runtime_authorities,
        "failure_fingerprint": _origin.canonical_json_sha256(identity_payload),
    }


def _impl__is_pre_run_failure_run(_origin, /, run):
    payload = run.run_payload_json
    if run.execution_plan_id:
        return False
    if isinstance(payload.get("pre_run_failure"), dict):
        return True
    if payload.get("broker_called") is not None:
        return False
    if isinstance(payload.get("submit_failure"), dict):
        return False
    if isinstance(payload.get("qmt_batch_result"), dict):
        return False
    if isinstance(payload.get("local_sim_persistence"), dict):
        return False
    return True


def _impl__simulation_daily_run_identity(_origin, /, *, runtime_release, binding, trade_date):
    return {
        "schema_version": "simulation_daily_run_identity_v1",
        "strategy_id": binding.strategy_id,
        "binding_id": binding.binding_id,
        "binding_hash": binding.binding_hash,
        "release_id": runtime_release.release_id,
        "release_hash": runtime_release.release_hash,
        "broker_backend": binding.broker_backend.value,
        "trade_date": trade_date.isoformat(),
    }


def _impl__with_pre_run_failure_observation(_origin, /, existing, diagnostic):
    previous = existing.run_payload_json.get("pre_run_failure")
    if not isinstance(previous, dict):
        return diagnostic
    try:
        observed_count = int(previous.get("observed_count") or 0) + 1
    except (TypeError, ValueError):
        observed_count = 1
    return {
        **diagnostic,
        "first_observed_at": str(previous.get("first_observed_at") or diagnostic["first_observed_at"]),
        "observed_count": observed_count,
    }


def _impl__pre_run_failure_error_payload(_origin, /, run, *, exc):
    pre_run_failure = run.run_payload_json.get("pre_run_failure")
    if isinstance(pre_run_failure, dict):
        return {
            "type": str(pre_run_failure.get("error_type") or run.status.value),
            "message": str(pre_run_failure.get("message") or run.status.value),
            "context": _origin.SimulationLifecycleScheduler._flatten_pre_run_failure_context(pre_run_failure),
        }
    terminal_failure = run.run_payload_json.get("pre_run_failure_observed_after_terminal")
    if isinstance(terminal_failure, dict):
        return {
            "type": str(terminal_failure.get("error_type") or run.status.value),
            "message": str(terminal_failure.get("message") or run.status.value),
            "context": _origin.SimulationLifecycleScheduler._flatten_pre_run_failure_context(terminal_failure),
        }
    if exc is not None:
        context = getattr(exc, "context", None)
        return {
            "type": type(exc).__name__,
            "message": str(exc),
            "context": context if isinstance(context, dict) else {"run_id": run.run_id},
        }
    failure = run.run_payload_json.get("submit_failure")
    if isinstance(failure, dict):
        context = failure.get("context") if isinstance(failure.get("context"), dict) else {"run_id": run.run_id}
        return {
            "type": str(failure.get("type") or run.status.value),
            "message": str(failure.get("message") or run.status.value),
            "context": _origin.SimulationLifecycleScheduler._flatten_pre_run_failure_context(context),
        }
    return {"type": run.status.value, "message": run.status.value, "context": {"run_id": run.run_id}}


def _impl__flatten_pre_run_failure_context(_origin, /, context):
    nested = context.get("context")
    if not isinstance(nested, dict):
        return context
    return {
        **nested,
        "pre_run_failure": context,
        "reason_code": str(context.get("reason_code") or nested.get("reason_code") or "PRE_RUN_FAILED"),
        "stage": str(context.get("stage") or "PRE_RUN_FAILED"),
        "failure_stage": context.get("failure_stage") or nested.get("failure_stage"),
        "binding_id": context.get("binding_id") or nested.get("binding_id"),
        "strategy_id": context.get("strategy_id") or nested.get("strategy_id"),
        "package_id": context.get("package_id") or nested.get("package_id"),
        "release_id": context.get("release_id") or nested.get("release_id"),
        "manifest_sha256": context.get("manifest_sha256") or nested.get("manifest_sha256"),
        "blocked_check": context.get("blocked_check") or nested.get("blocked_check"),
        "missing_relative_paths": context.get("missing_relative_paths") or nested.get("missing_relative_paths"),
        "trade_date": context.get("trade_date") or nested.get("trade_date"),
        "broker_backend": context.get("broker_backend"),
        "data_source": context.get("data_source"),
    }


def _impl__exception_context(_origin, /, exc):
    raw_context = getattr(exc, "context", None)
    return _origin._json_safe_preview(raw_context) if isinstance(raw_context, dict) else {}


def _impl__pre_run_failure_reason_code(_origin, /, exc, context):
    reason_code = context.get("reason_code")
    if reason_code:
        return str(reason_code)
    blocked_context = _origin.SimulationLifecycleScheduler._pre_run_failure_blocked_check_context(context)
    if blocked_context and blocked_context.get("reason_code"):
        return str(blocked_context["reason_code"])
    return str(getattr(exc, "error_code", type(exc).__name__))


def _impl__pre_run_failure_stage(_origin, /, exc, context):
    for key in ("failure_stage", "phase", "stage"):
        value = str(context.get(key) or "").strip().lower()
        if value in {
            "context",
            "selection",
            "selection_inference",
            "preflight",
            "validate",
            "validation",
            "build_plan",
            "planning",
            "binding_tick",
            "miniqmt_event_loop_submit",
            "miniqmt_reconcile_after_submit",
        }:
            return "validate" if value == "validation" else value
        if value in {"submit_preflight", "pre_submit"}:
            return "pre_submit"
    if isinstance(context.get("preflight"), dict) or context.get("blocked_check"):
        return "preflight"
    if type(exc).__name__ == "LiveInferencePreflightError":
        return "preflight"
    return "pre_run"


def _impl__pre_run_failure_blocked_check(_origin, /, context):
    raw_blocked = context.get("blocked_check")
    if isinstance(raw_blocked, dict):
        name = raw_blocked.get("name")
        return str(name) if name else None
    if raw_blocked:
        return str(raw_blocked)
    check = _origin.SimulationLifecycleScheduler._pre_run_failure_blocked_check_payload(context)
    if not check:
        return None
    name = check.get("name")
    return str(name) if name else None


def _impl__pre_run_failure_blocked_check_context(_origin, /, context):
    raw_blocked = context.get("blocked_check")
    if isinstance(raw_blocked, dict):
        raw_context = raw_blocked.get("context")
        return dict(raw_context) if isinstance(raw_context, dict) else {}
    check = _origin.SimulationLifecycleScheduler._pre_run_failure_blocked_check_payload(context)
    if check:
        raw_context = check.get("context")
        return dict(raw_context) if isinstance(raw_context, dict) else {}
    return {}


def _impl__pre_run_failure_blocked_check_payload(_origin, /, context):
    preflight = context.get("preflight")
    checks = preflight.get("checks") if isinstance(preflight, dict) else None
    if not isinstance(checks, list):
        return None
    for check in checks:
        if isinstance(check, dict) and str(check.get("status") or "").upper() == "BLOCKED":
            return check
    return None


def _impl__pre_run_failure_missing_relative_paths(_origin, /, context, *, blocked_context):
    paths = _origin.SimulationLifecycleScheduler._string_list(context.get("missing_relative_paths"))
    if paths:
        return paths
    return _origin.SimulationLifecycleScheduler._string_list((blocked_context or {}).get("missing_relative_paths"))


def _impl__string_list(_origin, /, value):
    if isinstance(value, list | tuple | set):
        return [str(item) for item in value if str(item).strip()]
    if value is None:
        return []
    text = str(value).strip()
    return [text] if text else []


def _impl__validate_historical_localsim_recovery_identity(_origin, /, *, run, plan, binding, runtime_release):
    config = binding.binding_config_json
    native_id = (config.get("metadata") or {}).get("localsim_account_id")
    group = run.account_group_id
    plan_group = plan.account_group_id
    if native_id and run.strategy_slot_id is None and binding.account_group_id == native_id:
        if group is None:
            group = native_id
        if plan_group is None:
            plan_group = native_id
    expected = {
        "strategy_id": run.strategy_id,
        "package_id": run.package_id,
        "manifest_sha256": run.manifest_sha256,
        "release_id": run.release_id,
        "release_hash": run.release_hash,
        "binding_id": run.binding_id,
        "binding_hash": run.binding_hash,
        "account_group_id": group,
        "strategy_slot_id": run.strategy_slot_id,
        "trade_date": run.trade_date.isoformat(),
        "execution_plan_id": run.execution_plan_id,
        "execution_plan_hash": run.execution_plan_hash,
        "broker_backend": _origin.SimulationBrokerBackend.LOCAL_SIM.value,
    }
    actual = {
        "strategy_id": plan.strategy_id,
        "package_id": plan.package_id,
        "manifest_sha256": binding.manifest_sha256,
        "release_id": plan.release_id,
        "release_hash": plan.release_hash,
        "binding_id": plan.binding_id,
        "binding_hash": plan.binding_hash,
        "account_group_id": plan_group,
        "strategy_slot_id": plan.strategy_slot_id,
        "trade_date": plan.target_trade_date.isoformat(),
        "execution_plan_id": plan.plan_id,
        "execution_plan_hash": plan.plan_hash,
        "broker_backend": binding.broker_backend.value,
    }
    drift = {
        field: {"expected": expected[field], "actual": actual[field]}
        for field in expected
        if expected[field] != actual[field]
    }
    if run.broker_backend != _origin.SimulationBrokerBackend.LOCAL_SIM:
        drift["run.broker_backend"] = {"expected": "local_sim", "actual": run.broker_backend.value}
    if native_id:
        account = run.strategy_id
        native_fields = {
            "binding.broker_account_id": (account, binding.broker_account_id),
            "binding.localsim_account_id": (account, native_id),
            "binding.account_group_id": (account, binding.account_group_id),
            "plan.portfolio_id": (account, plan.portfolio_id),
            "plan.selection_evidence_id": (run.selection_evidence_id, plan.selection_evidence_id),
            "plan.selection_evidence_hash": (run.selection_artifact_hash, plan.selection_evidence_hash),
        }
        for field in ("strategy_id", "broker_account_id", "account_group_id"):
            native_fields[f"binding_config.{field}"] = (account, config.get(field))
        for field, wanted in {
            "strategy_id": account, "portfolio_id": account, "package_id": run.package_id,
            "binding_id": run.binding_id, "binding_hash": run.binding_hash,
            "release_id": run.release_id, "release_hash": run.release_hash,
        }.items():
            native_fields[f"plan_payload.{field}"] = (wanted, plan.plan_payload_json.get(field))
        if plan.plan_payload_json.get("account_group_id") is not None:
            native_fields["plan_payload.account_group_id"] = (account, plan.plan_payload_json["account_group_id"])
        for field, (wanted, observed) in native_fields.items():
            if observed != wanted:
                drift[field] = {"expected": wanted, "actual": observed}
    release_drift = {
        "package_id": runtime_release.package_id,
        "manifest_sha256": runtime_release.manifest_sha256,
        "release_id": runtime_release.release_id,
        "release_hash": runtime_release.release_hash,
    }
    binding_drift = {
        "strategy_id": binding.strategy_id,
        "package_id": binding.package_id,
        "release_id": binding.release_id,
        "release_hash": binding.release_hash,
        "binding_id": binding.binding_id,
        "binding_hash": binding.binding_hash,
        "account_group_id": binding.account_group_id,
        "strategy_slot_id": binding.strategy_slot_id,
    }
    for identity_field, actual_value in release_drift.items():
        if actual_value != expected[identity_field]:
            drift[f"runtime_release.{identity_field}"] = {
                "expected": expected[identity_field],
                "actual": actual_value,
            }
    for identity_field, actual_value in binding_drift.items():
        if actual_value != expected[identity_field]:
            drift[f"binding.{identity_field}"] = {
                "expected": expected[identity_field],
                "actual": actual_value,
            }
    if drift:
        raise _origin.DataUnavailableError(
            "Historical LocalSim durable recovery identity does not close over the frozen run",
            context={
                "reason_code": "LOCALSIM_HISTORICAL_RECOVERY_IDENTITY_CONFLICT",
                "run_id": run.run_id,
                "binding_id": run.binding_id,
                "plan_id": run.execution_plan_id,
                "identity_drift": drift,
            },
        )


def _impl__is_deterministic_localsim_submit_failure(_origin, /, exc):
    if not isinstance(exc, _origin.BrokerRejectedError):
        return False
    context = getattr(exc, "context", None)
    if not isinstance(context, dict):
        return False
    cause = str(context.get("cause") or "").lower()
    cause_code = str(context.get("cause_code") or "").upper()
    if "LOCAL_SIM_BOARD_LOT_VIOLATION" in cause_code or "LOCAL_SIM_BOARD_LOT_VIOLATION".lower() in cause:
        return True
    return False


def _impl__deterministic_localsim_submit_reason_code(_origin, /, context):
    cause_code = str(context.get("cause_code") or "").upper()
    cause = str(context.get("cause") or "").upper()
    if "LOCAL_SIM_BOARD_LOT_VIOLATION" in cause_code or "LOCAL_SIM_BOARD_LOT_VIOLATION" in cause:
        return "LOCAL_SIM_BOARD_LOT_VIOLATION"
    return "LOCAL_SIM_DETERMINISTIC_SUBMIT_REJECTED"


def _impl__local_sim_mark_failure_allows_valuation_pending(_origin, /, exc):
    allowed = {
        "LOCALSIM_MARK_PRICE_MISSING",
        "LOCALSIM_REALTIME_MARKET_DATA_UNAVAILABLE",
    }
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        context = dict(getattr(current, "context", None) or {})
        if str(context.get("reason_code") or "") in allowed:
            return True
        current = current.__cause__ or current.__context__
    return False


def _impl__filter_local_sim_snapshot_by_plan(_origin, /, *, execution, orders, fills, events, cash_entries):
    plan_intent_ids = {intent.intent_id for intent in execution.execution_plan.intents}
    unexpected_orders = tuple(order for order in orders if getattr(order, "intent_id", None) not in plan_intent_ids)
    if unexpected_orders:
        raise _origin.DataUnavailableError(
            "LocalSim execution snapshot contains orders outside the frozen execution plan",
            context={
                "reason_code": "LOCALSIM_SNAPSHOT_PLAN_IDENTITY_CONFLICT",
                "run_id": execution.run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "unexpected_order_ids": sorted(str(getattr(order, "order_id", "")) for order in unexpected_orders),
                "unexpected_intent_ids": sorted(
                    str(getattr(order, "intent_id", "")) for order in unexpected_orders
                ),
            },
        )
    selected_orders = tuple(order for order in orders if getattr(order, "intent_id", None) in plan_intent_ids)
    selected_order_ids = {getattr(order, "order_id", None) for order in selected_orders}
    unexpected_fills = tuple(fill for fill in fills if getattr(fill, "order_id", None) not in selected_order_ids)
    unexpected_events = tuple(
        event
        for event in events
        if getattr(event, "order_id", None) not in selected_order_ids
        or (
            getattr(event, "fill", None) is not None
            and getattr(getattr(event, "fill", None), "fill_id", None)
            not in {
                getattr(fill, "fill_id", None)
                for fill in fills
                if getattr(fill, "order_id", None) in selected_order_ids
            }
        )
    )
    selected_fill_ids = {
        getattr(fill, "fill_id", None) for fill in fills if getattr(fill, "order_id", None) in selected_order_ids
    }
    unexpected_cash_entries = tuple(
        entry for entry in cash_entries if getattr(entry, "fill_id", None) not in selected_fill_ids
    )
    if unexpected_fills or unexpected_events or unexpected_cash_entries:
        raise _origin.DataUnavailableError(
            "LocalSim execution snapshot contains economic facts outside the frozen execution plan",
            context={
                "reason_code": "LOCALSIM_SNAPSHOT_PLAN_IDENTITY_CONFLICT",
                "run_id": execution.run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "unexpected_fill_ids": sorted(str(getattr(fill, "fill_id", "")) for fill in unexpected_fills),
                "unexpected_event_ids": sorted(str(getattr(event, "event_id", "")) for event in unexpected_events),
                "unexpected_cash_fill_ids": sorted(
                    str(getattr(entry, "fill_id", "")) for entry in unexpected_cash_entries
                ),
            },
        )
    selected_fills = tuple(fill for fill in fills if getattr(fill, "order_id", None) in selected_order_ids)
    selected_fill_ids = {getattr(fill, "fill_id", None) for fill in selected_fills}
    selected_events = tuple(
        event
        for event in events
        if getattr(event, "order_id", None) in selected_order_ids
        and (
            getattr(event, "fill", None) is None
            or getattr(getattr(event, "fill", None), "fill_id", None) in selected_fill_ids
        )
    )
    selected_cash_entries = tuple(
        entry for entry in cash_entries if getattr(entry, "fill_id", None) in selected_fill_ids
    )
    return selected_orders, selected_fills, selected_events, selected_cash_entries


def _impl__local_sim_historical_residual_payload(_origin, /, *, run, orders):
    payload = run.run_payload_json.get("local_sim_cash_fit")
    if isinstance(payload, dict):
        if payload.get("schema_version") != "localsim_capital_dependency_v1":
            raise _origin.DataUnavailableError(
                "LocalSim capital-dependency plan payload has an invalid schema",
                context={
                    "reason_code": "LOCALSIM_CAPITAL_DEPENDENCY_SCHEMA_INVALID",
                    "run_id": run.run_id,
                    "schema_version": payload.get("schema_version"),
                },
            )
        prepared_raw = payload.get("prepared_intent_count")
        if isinstance(prepared_raw, bool) or not isinstance(prepared_raw, int) or prepared_raw < 0:
            raise _origin.DataUnavailableError(
                "LocalSim capital-dependency prepared intent count is invalid",
                context={
                    "reason_code": "LOCALSIM_CAPITAL_DEPENDENCY_COUNT_INVALID",
                    "run_id": run.run_id,
                    "prepared_intent_count": prepared_raw,
                },
            )
        prepared_intent_count = prepared_raw
    else:
        prepared_intent_count = len(orders)
    residual_orders: list[dict[str, _origin.Any]] = []
    capital_residual_count = 0
    schedule_residual_count = 0
    for order in orders:
        dependency = (
            order.metadata.get("local_sim_capital_dependency")
            if isinstance(getattr(order, "metadata", None), dict)
            else None
        )
        if int(getattr(order, "remaining_quantity", 0) or 0) <= 0:
            continue
        if isinstance(dependency, dict):
            if (
                dependency.get("schema_version") != "local_sim_capital_dependency_order_v1"
                or dependency.get("status") != "CAPITAL_LIMITED"
            ):
                raise _origin.DataUnavailableError(
                    "LocalSim order capital-dependency payload has an invalid schema or status",
                    context={
                        "reason_code": "LOCALSIM_CAPITAL_DEPENDENCY_ORDER_INVALID",
                        "run_id": run.run_id,
                        "order_id": order.order_id,
                        "intent_id": order.intent_id,
                    },
                )
            counts = {
                field: dependency.get(field)
                for field in ("attempted_quantity", "accepted_quantity", "waiting_quantity")
            }
            if (
                any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts.values())
                or counts["attempted_quantity"] != counts["accepted_quantity"] + counts["waiting_quantity"]
            ):
                raise _origin.DataUnavailableError(
                    "LocalSim order capital-dependency quantities are invalid",
                    context={
                        "reason_code": "LOCALSIM_CAPITAL_DEPENDENCY_ORDER_COUNT_INVALID",
                        "run_id": run.run_id,
                        "order_id": order.order_id,
                        **counts,
                    },
                )
        classification = (
            "CAPITAL_RESIDUAL" if isinstance(dependency, dict) else "SCHEDULE_RESIDUAL_AT_HISTORICAL_CLOSE"
        )
        if classification == "CAPITAL_RESIDUAL":
            capital_residual_count += 1
        else:
            schedule_residual_count += 1
        residual_orders.append(
            {
                "order_id": order.order_id,
                "intent_id": order.intent_id,
                "symbol": order.symbol,
                "side": order.side.value,
                "order_quantity": order.quantity,
                "filled_quantity": order.filled_quantity,
                "remaining_quantity": order.remaining_quantity,
                "classification": classification,
                "capital_dependency": (dict(dependency) if isinstance(dependency, dict) else None),
            }
        )
    if not residual_orders:
        return None
    return {
        "schema_version": "localsim_historical_residual_v1",
        "status": "HISTORICAL_EXECUTION_RESIDUAL",
        "reason": "historical_broker_execution_ended_with_remaining_quantity",
        "prepared_intent_count": prepared_intent_count,
        "residual_order_count": len(residual_orders),
        "capital_residual_count": capital_residual_count,
        "schedule_residual_count": schedule_residual_count,
        "residual_orders": residual_orders,
    }


def _impl__validate_local_sim_snapshot_for_progress(_origin, /, *, run, execution, orders):
    if len(orders) != len(execution.execution_plan.intents):
        raise _origin.DataUnavailableError(
            "LocalSim execution snapshot order count does not match execution plan intents",
            context={
                "reason_code": "LOCALSIM_DURABLE_ORDER_PLAN_MISMATCH",
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "expected_order_count": len(execution.execution_plan.intents),
                "actual_order_count": len(orders),
            },
        )


def _impl__validate_local_sim_execution_states(_origin, /, *, binding, run, execution, orders, states):
    expected_intents = {intent.intent_id for intent in execution.execution_plan.intents}
    actual_intents = {state.intent_id for state in states}
    if len(states) != len(actual_intents) or actual_intents != expected_intents:
        raise _origin.DataUnavailableError(
            "LocalSim durable execution states do not match execution plan intents",
            context={
                "reason_code": "LOCALSIM_DURABLE_STATE_PLAN_MISMATCH",
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "expected_intent_ids": sorted(expected_intents),
                "actual_intent_ids": sorted(actual_intents),
                "state_count": len(states),
            },
        )
    orders_by_intent = {str(order.intent_id): order for order in orders}
    if len(orders_by_intent) != len(orders) or set(orders_by_intent) != expected_intents:
        raise _origin.DataUnavailableError(
            "LocalSim durable orders do not form a one-to-one map with execution plan intents",
            context={
                "reason_code": "LOCALSIM_DURABLE_ORDER_PLAN_MISMATCH",
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "expected_intent_ids": sorted(expected_intents),
                "actual_intent_ids": sorted(orders_by_intent),
                "order_count": len(orders),
            },
        )
    intents_by_id = {intent.intent_id: intent for intent in execution.execution_plan.intents}
    for state in states:
        if (
            state.run_id != run.run_id
            or state.binding_id != binding.binding_id
            or state.plan_id != execution.execution_plan.plan_id
            or state.trade_date != run.trade_date
        ):
            raise _origin.DataUnavailableError(
                "LocalSim durable execution state identity conflicts with the active run",
                context={
                    "reason_code": "LOCALSIM_DURABLE_STATE_IDENTITY_CONFLICT",
                    "state_id": state.state_id,
                    "state_run_id": state.run_id,
                    "run_id": run.run_id,
                    "state_binding_id": state.binding_id,
                    "binding_id": binding.binding_id,
                    "state_plan_id": state.plan_id,
                    "plan_id": execution.execution_plan.plan_id,
                    "state_trade_date": state.trade_date.isoformat(),
                    "trade_date": run.trade_date.isoformat(),
                },
            )
        order = orders_by_intent[state.intent_id]
        intent = intents_by_id[state.intent_id]
        order_side = getattr(getattr(order, "side", None), "value", getattr(order, "side", None))
        intent_side = getattr(getattr(intent, "side", None), "value", getattr(intent, "side", None))
        state_side = getattr(state.side, "value", state.side)
        if (
            state.order_id != str(getattr(order, "order_id", ""))
            or state.portfolio_id != execution.execution_plan.portfolio_id
            or state.symbol != str(getattr(order, "symbol", ""))
            or state.symbol != intent.symbol
            or state_side != order_side
            or state_side != intent_side
            or state.total_quantity != int(getattr(order, "quantity", -1))
            or state.total_quantity != intent.order_quantity
            or state.filled_quantity != int(getattr(order, "filled_quantity", -1))
            or state.remaining_quantity != int(getattr(order, "remaining_quantity", -1))
            or state.order_status
            != str(getattr(getattr(order, "status", None), "value", getattr(order, "status", "")))
        ):
            raise _origin.DataUnavailableError(
                "LocalSim durable state, order and frozen intent identities do not close",
                context={
                    "reason_code": "LOCALSIM_DURABLE_ACTION_CHAIN_CONFLICT",
                    "run_id": run.run_id,
                    "plan_id": execution.execution_plan.plan_id,
                    "intent_id": state.intent_id,
                    "state_id": state.state_id,
                    "state_order_id": state.order_id,
                    "order_id": str(getattr(order, "order_id", "")),
                    "state_symbol": state.symbol,
                    "order_symbol": str(getattr(order, "symbol", "")),
                    "intent_symbol": intent.symbol,
                },
            )


def _impl__validate_local_sim_snapshot_for_success(_origin, /, self, *, run, execution, orders, fills, cash_entries):
    if len(orders) != len(execution.execution_plan.intents):
        raise _origin.DataUnavailableError(
            "LocalSim execution snapshot order count does not match execution plan intents",
            context={
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "expected_order_count": len(execution.execution_plan.intents),
                "actual_order_count": len(orders),
            },
        )
    historical_residual = self._local_sim_historical_residual_payload(run=run, orders=orders)
    if fills and not cash_entries:
        raise _origin.DataUnavailableError(
            "LocalSim execution fills require matching durable cash ledger entries",
            context={
                "reason_code": "LOCALSIM_PERSISTENCE_FILL_CASH_MISMATCH",
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "order_count": len(orders),
                "fill_count": len(fills),
                "cash_ledger_count": len(cash_entries),
            },
        )
    if not fills and historical_residual is None:
        raise _origin.DataUnavailableError(
            "LocalSim execution cannot terminate without durable fills or explicit capital residual evidence",
            context={
                "reason_code": "LOCALSIM_PERSISTENCE_EMPTY_EFFECTS",
                "run_id": run.run_id,
                "plan_id": execution.execution_plan.plan_id,
                "order_count": len(orders),
                "fill_count": len(fills),
                "cash_ledger_count": len(cash_entries),
            },
        )


def _impl__validate_local_sim_historical_suspended_mark(
    _origin, /, *, record, tradability, trade_date, snapshot_time, source, historical_terminalization,
):
    from backend.services.simulation_execution.localsim.suspension import (
        NATIVE_PRE_CLOSE_KEY, REFERENCE_KEY, validate_suspended_native_pre_close,
        validate_suspension_reference,
    )

    keys = [key for key in (NATIVE_PRE_CLOSE_KEY, REFERENCE_KEY) if key in tradability]
    if source not in {_origin.MinuteDataSource.DB_HISTORICAL.value, _origin.MinuteDataSource.DATASET_FILES.value} or len(keys) != 1:
        raise _origin.DataUnavailableError(
            "LocalSim historical suspended mark requires one frozen valuation authority",
            context={"reason_code": "LOCALSIM_SUSPENDED_MARK_AUTHORITY_CONFLICT", "symbol": record.symbol},
        )
    if keys[0] == NATIVE_PRE_CLOSE_KEY:
        reference = validate_suspended_native_pre_close(
            tradability[NATIVE_PRE_CLOSE_KEY], symbol=record.symbol, trade_date=trade_date, price=record.price,
        )
        expected_provenance = _origin.LocalSimMarketMarkProvenance.SUSPENDED_PREV_CLOSE
        expected_source = reference["price_source"] + ":frozen_historical_suspension"
    else:
        reference = validate_suspension_reference(
            tradability[REFERENCE_KEY], symbol=record.symbol, trade_date=trade_date, price=record.price,
        )
        expected_provenance = _origin.LocalSimMarketMarkProvenance.SUSPENDED_REFERENCE_CLOSE
        expected_source = reference["reference_source"] + ":strategy_package_reference_price_availability_v1"
    if (
        record.suspension_reference != reference
        or record.provenance != expected_provenance
        or record.source != expected_source
        or record.as_of_time.date() != trade_date
        or (not historical_terminalization
            and record.as_of_time.replace(tzinfo=None) != snapshot_time.replace(tzinfo=None))
    ):
        raise _origin.DataUnavailableError(
            "LocalSim suspended mark does not match its frozen valuation evidence",
            context={"reason_code": "LOCALSIM_SUSPENDED_MARK_EVIDENCE_CONFLICT", "symbol": record.symbol,
                     "trade_date": trade_date.isoformat()},
        )


def _impl__cash_after_local_sim(_origin, /, cash_entries, context):
    if cash_entries:
        return float(getattr(cash_entries[-1], "cash_after"))
    if context.cash is not None:
        return float(context.cash)
    raise _origin.DataUnavailableError(
        "LocalSim persistence requires account cash or cash ledger entries",
        context={
            "reason_code": "LOCALSIM_PERSISTENCE_CASH_CONTEXT_MISSING",
            "stage": "LOCAL_SIM_PERSISTENCE",
            "required_action": (
                "persist LocalSim cash ledger entries or provide explicit account cash; do not infer missing cash"
            ),
        },
    )


def _impl__local_sim_snapshot_time(_origin, /, *, fills, events, run, local_broker, market_data_source):
    if fills:
        return max(getattr(fill, "trade_time") for fill in fills)
    if events:
        return max(getattr(event, "event_time") for event in events)
    broker_as_of_time = getattr(local_broker, "scheduler_as_of_time", None)
    if isinstance(broker_as_of_time, _origin.datetime):
        if broker_as_of_time.date() != run.trade_date:
            raise _origin.DataUnavailableError(
                "LocalSim broker as-of time does not match the run trade date",
                context={
                    "reason_code": "LOCALSIM_MARK_AS_OF_DATE_CONFLICT",
                    "run_id": run.run_id,
                    "trade_date": run.trade_date.isoformat(),
                    "as_of_time": broker_as_of_time.isoformat(),
                },
            )
        return broker_as_of_time
    if market_data_source == _origin.MinuteDataSource.TDX_REALTIME.value:
        raise _origin.DataUnavailableError(
            "LocalSim realtime account snapshot has no authoritative as-of time",
            context={
                "reason_code": "LOCALSIM_MARK_AS_OF_TIME_MISSING",
                "run_id": run.run_id,
            },
        )
    return _origin.datetime.combine(run.trade_date, _origin._POST_CLOSE_RECONCILE_TIME, tzinfo=_origin.SCHEDULER_TZ)


def _impl__should_mark_existing_no_rebalance(_origin, /, *, run, plan, submit):
    if not submit or plan.intents or run.run_payload_json.get("broker_called"):
        return False
    if _origin.SimulationLifecycleScheduler._execution_plan_has_pre_trade_blocks(plan):
        return False
    return run.status in {
        _origin.SimulationDailyRunStatus.CREATED,
        _origin.SimulationDailyRunStatus.PRECHECKING,
        _origin.SimulationDailyRunStatus.SIGNAL_GENERATING,
        _origin.SimulationDailyRunStatus.TARGET_GENERATING,
        _origin.SimulationDailyRunStatus.PLANNING_EXECUTION,
        _origin.SimulationDailyRunStatus.FAILED_RETRYABLE,
        _origin.SimulationDailyRunStatus.SUBMITTING,
    }


def _impl__execution_plan_has_pre_trade_blocks(_origin, /, plan):
    for decision in plan.trading_rule_decisions:
        if decision.price_limit_rule.get("pre_trade_tradability") and not bool(
            decision.price_limit_rule["pre_trade_tradability"].get("is_tradable", True)
        ):
            return True
        if str(decision.reason_code).upper() in {
            "SUSPENDED_BY_SUSPEND_D",
            "NO_TRADABLE_REALTIME_QUOTE",
            "REALTIME_QUOTE_MISSING",
            "SUSPENDED_OR_NO_QUOTE_BLOCKED",
        }:
            return True
    return False


def _impl__result_status_after_post_submit(_origin, /, execution_status, *, tail_result, reconciliation):
    if tail_result is not None:
        return "TAIL_HANDLED" if tail_result.get("success") else "TAIL_HANDLING_FAILED"
    if reconciliation is not None:
        run = reconciliation.get("run") if isinstance(reconciliation.get("run"), dict) else {}
        submit_result_gate = (
            reconciliation.get("submit_result_gate")
            if isinstance(reconciliation.get("submit_result_gate"), dict)
            else {}
        )
        run_status_gate = (
            reconciliation.get("run_status_gate") if isinstance(reconciliation.get("run_status_gate"), dict) else {}
        )
        status = submit_result_gate.get("status") or run_status_gate.get("status") or run.get("status")
        if status == "PENDING":
            return "RECONCILIATION_PENDING_OPEN_ORDERS"
        if execution_status not in {"SUBMITTED", "RECOVERED"}:
            return "BROKER_SUBMIT_FAILED_RECONCILED" if status == "SUCCEEDED" else "BROKER_SUBMIT_FAILED"
        return "RECONCILED" if status == "SUCCEEDED" else "RECONCILIATION_WARNING"
    return execution_status


def _impl__local_sim_terminal_capacity_residual_status(_origin, /, run, *, fallback):
    if run.broker_backend != _origin.SimulationBrokerBackend.LOCAL_SIM:
        return fallback
    if run.status != _origin.SimulationDailyRunStatus.FAILED_TERMINAL:
        return fallback
    terminalization = run.run_payload_json.get("local_sim_capacity_residual_terminalization")
    if isinstance(terminalization, dict):
        if int(terminalization.get("schedule_residual_count") or 0) > 0:
            return "LOCALSIM_EXECUTION_RESIDUAL_TERMINAL"
        return "LOCALSIM_CAPACITY_RESIDUAL_TERMINAL"
    return fallback
