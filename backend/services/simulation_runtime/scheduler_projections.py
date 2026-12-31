"""Read-only scheduler projections. Resolve patched globals through the original module."""

from __future__ import annotations


def _impl_ProductionSimulationRunContextProvider__status(_origin, /, self):
    return {
        "provider_mode": self.provider_mode,
        "provider_name": type(self).__name__,
        "ready": True,
        "localsim_state_source": "paper_v2_portfolio",
        "miniqmt_state_source": "broker_authoritative_positions_with_strategy_slot_projection",
        "planning_market_price_source": "market.kline_daily_raw_latest_close",
        "existing_plan_market_data_policy": {
            "planning_market_tables_reloaded": False,
            "localsim": "frozen_plan_tradability+TDX_REALTIME_CAUSAL_MINUTE",
            "miniqmt": f"frozen_plan_tradability+{_origin.MINIQMT_REALTIME_QUOTE_SOURCE}",
        },
        "pre_trade_tradability_gate": {
            "source": type(self._pre_trade_tradability_provider).__name__,
            "localsim_same_day_quote_required": False,
            "localsim_execution_authority": "TDX_REALTIME_CAUSAL_MINUTE",
            "miniqmt_quote_required": True,
            "miniqmt_quote_source": _origin.MINIQMT_REALTIME_QUOTE_SOURCE,
            "historical_quote_required": False,
        },
        "localsim_market_data_source_policy": {
            "same_day": _origin.MinuteDataSource.TDX_REALTIME.value,
            "historical": "persisted_portfolio_data_source",
        },
        "localsim_broker_enabled": self._enable_localsim_broker or self._local_broker_factory is not None,
        "miniqmt_preview_enabled": True,
        "miniqmt_submit_enabled": self._enable_miniqmt_submit,
        "miniqmt_submit_default": False,
    }


def _impl_MiniQMTPreviewBatchSubmitResult__to_dict(_origin, /, self):
    return {
        "success": self.success,
        "batch_id": self.batch_id,
        "batch_status": self.batch_status,
        "preflight_passed": self.preflight_passed,
        "retry_of_batch_id": self.retry_of_batch_id,
        "total": self.total,
        "succeeded": self.succeeded,
        "failed": self.failed,
        "results": [result.to_dict() for result in self.results],
        "compensation_required": self.compensation_required,
        "compensation_hint": self.compensation_hint,
        "compensation_actions": list(self.compensation_actions),
        "preview_only": True,
    }


def _impl_module___miniqmt_reconciliation_diagnostic_adjustment_symbols(_origin, /, diagnostics):
    if not isinstance(diagnostics, dict):
        return set()
    symbols: set[str] = set()
    for key in ("dropped_positions", "capped_positions"):
        rows = diagnostics.get(key)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol") or "").strip()
            if symbol:
                symbols.add(symbol)
    return symbols


def _impl_module___context_provider_status(_origin, /, provider):
    status_fn = getattr(provider, "status", None)
    if callable(status_fn):
        try:
            payload = dict(status_fn())
        except Exception as exc:  # noqa: BLE001
            payload = {
                "provider_mode": getattr(provider, "provider_mode", "unknown"),
                "provider_name": type(provider).__name__,
                "ready": False,
                "diagnostic": f"context provider status failed: {type(exc).__name__}: {exc}",
            }
    else:
        payload = {
            "provider_mode": getattr(provider, "provider_mode", type(provider).__name__),
            "provider_name": type(provider).__name__,
            "ready": True,
        }
    payload.setdefault("provider_name", type(provider).__name__)
    payload.setdefault("provider_mode", getattr(provider, "provider_mode", type(provider).__name__))
    return payload


def _impl_SimulationSchedulerRunOnceResult__submitted_count(_origin, /, self):
    return sum(
        1
        for item in self.results
        if item.status
        in {
            "SUBMITTED",
            "RECONCILED",
            "RECONCILIATION_PENDING_OPEN_ORDERS",
            "TAIL_HANDLED",
            "RECONCILIATION_WARNING",
            "NO_REBALANCE",
        }
    )


def _impl_SimulationLifecycleScheduler__status(_origin, /, self):
    provider_status = _origin._context_provider_status(self.context_provider)
    return {
        "ok": True,
        "scheduler": "simulation_lifecycle_scheduler",
        "autostart": False,
        "default_submit": False,
        "approval_states": [state.value for state in _origin.DEFAULT_SCHEDULER_SIM_BINDING_STATES],
        "sim_binding_selection_policy": "all_non_retired",
        "manual_tick_endpoint_enabled": False,
        "scheduler_control_api_enabled": False,
        "context_provider": provider_status,
        "context_provider_mode": provider_status.get("provider_mode"),
        "schedule_windows": list(_origin.DEFAULT_SCHEDULER_WINDOWS),
        "schedule_timezone": _origin.SCHEDULER_TZ_NAME,
        "restart_recovery_mode": "persisted_state_only",
        "window_orchestration": {
            "pre_open": "readiness",
            "selection": "daily_selection_evidence",
            "planning": "execution_plan",
            "execution": "submit_and_reconcile",
            "post_close_reconcile": "post_close_terminalization",
        },
        "miniqmt_sim_runtime": {
            "sim_runtime_kind": "KERNEL_V2",
            "runtime_selector_effect": "code_owned_kernel_v2_only",
            "legacy_product_route_retired": True,
            "live_forbidden": True,
        },
        "miniqmt_quote_context": self._miniqmt_quote_context_health(),
        "miniqmt_quote_ingress_activation": self._miniqmt_quote_ingress_activation_health(),
        "b0_quote_v2_controllers": (
            self._b0_quote_v2_controller_factory.health()
            if self._b0_quote_v2_controller_factory is not None
            else {"status": "DISABLED", "controller_count": 0}
        ),
        "binding_watchdog": {
            "timeout_env_var": _origin.SIMULATION_BINDING_WATCHDOG_TIMEOUT_ENV,
            "timeout_seconds": self._timeout_seconds_from_env(
                _origin.SIMULATION_BINDING_WATCHDOG_TIMEOUT_ENV,
                _origin.DEFAULT_SIMULATION_BINDING_WATCHDOG_TIMEOUT_SECONDS,
            ),
            "miniqmt_submit_timeout_env_var": _origin.SIMULATION_MINIQMT_SUBMIT_TIMEOUT_ENV,
            "miniqmt_submit_timeout_seconds": self._timeout_seconds_from_env(
                _origin.SIMULATION_MINIQMT_SUBMIT_TIMEOUT_ENV,
                _origin.DEFAULT_MINIQMT_SUBMIT_TIMEOUT_SECONDS,
            ),
            "miniqmt_reconcile_timeout_env_var": _origin.SIMULATION_MINIQMT_RECONCILE_TIMEOUT_ENV,
            "miniqmt_reconcile_timeout_seconds": self._timeout_seconds_from_env(
                _origin.SIMULATION_MINIQMT_RECONCILE_TIMEOUT_ENV,
                _origin.DEFAULT_MINIQMT_RECONCILE_TIMEOUT_SECONDS,
            ),
            "miniqmt_tick_driver_timeout_env_var": _origin.SIMULATION_MINIQMT_TICK_DRIVER_TIMEOUT_ENV,
            "miniqmt_tick_driver_timeout_seconds": self._timeout_seconds_from_env(
                _origin.SIMULATION_MINIQMT_TICK_DRIVER_TIMEOUT_ENV,
                _origin.DEFAULT_MINIQMT_TICK_DRIVER_TIMEOUT_SECONDS,
            ),
            **self._binding_tick_status(),
        },
        "selection_inference": self._selection_inference_status(),
    }


def _impl_SimulationLifecycleScheduler___bounded_kernel_product_failure_evidence(_origin, /, failures):
    normalized_all = _origin.simulation_retry_json_safe_evidence([dict(item) for item in failures])
    if not isinstance(normalized_all, list) or any(not isinstance(item, dict) for item in normalized_all):
        raise AssertionError("MiniQMT kernel-product failure evidence must normalize to ordered objects")
    bounded = normalized_all[:_origin._MINIQMT_KERNEL_PRODUCT_FAILURE_EVIDENCE_LIMIT]
    omitted = normalized_all[_origin._MINIQMT_KERNEL_PRODUCT_FAILURE_EVIDENCE_LIMIT:]
    all_failures_sha256 = _origin.canonical_json_sha256(
        {
            "schema_version": "miniqmt_kernel_product_failure_set_identity_v1",
            "ordered_failures": normalized_all,
        }
    )
    omitted_failures_sha256 = (
        _origin.canonical_json_sha256(
            {
                "schema_version": "miniqmt_kernel_product_omitted_failure_identity_v1",
                "ordered_failures": omitted,
            }
        )
        if omitted
        else None
    )
    return {
        "failure_count": len(normalized_all),
        "evidence_limit": _origin._MINIQMT_KERNEL_PRODUCT_FAILURE_EVIDENCE_LIMIT,
        "truncated_failure_count": len(omitted),
        "all_failures_sha256": all_failures_sha256,
        "omitted_failures_sha256": omitted_failures_sha256,
        "ordered_failures": bounded,
    }


def _impl_SimulationLifecycleScheduler___selection_inference_status(_origin, /, self):
    now = _origin.monotonic_time.monotonic()
    with self._selection_inference_lock:
        shutdown = self._selection_inference_shutdown
        in_flight = []
        for entry in self._selection_inference_inflight.values():
            timing = entry.progress.snapshot(now)
            in_flight.append(
                {
                    **entry.context,
                    "started_at": entry.started_at,
                    "elapsed_seconds": round(max(0.0, now - entry.started_monotonic), 3),
                    "timeout_seconds": self._selection_inference_timeout_seconds,
                    **timing,
                    "timed_out": bool(timing["expired_budget"]),
                    "done": entry.future.done(),
                }
            )
    return {
        "mode": "artifact_hit_sync_else_background",
        "timeout_env_var": _origin.SIMULATION_SELECTION_INFERENCE_TIMEOUT_ENV,
        "max_workers_env_var": _origin.SIMULATION_SELECTION_INFERENCE_MAX_WORKERS_ENV,
        "timeout_seconds": self._selection_inference_timeout_seconds,
        "shutdown": shutdown,
        "in_flight_count": len(in_flight),
        "in_flight": in_flight,
    }


def _impl_SimulationLifecycleScheduler___recovery_backoff_diagnostic(_origin, /, *, stage, run, reason, retry_entry):
    return {
        "schema_version": "simulation_scheduler_recovery_backoff_v1",
        "terminalization_succeeded": False,
        "status": "RECOVERY_BACKOFF",
        "stage": stage,
        "reason_code": "SIMULATION_SCHEDULER_RECOVERY_BACKOFF_NOT_DUE",
        "retry_reason": reason,
        "run_id": run.run_id,
        "trade_date": run.trade_date.isoformat(),
        "strategy_id": run.strategy_id,
        "broker_backend": run.broker_backend.value,
        "retry_control": _origin.deepcopy(retry_entry),
        "alert": {
            "severity": "WARNING",
            "reason_code": "SIMULATION_SCHEDULER_RECOVERY_BACKOFF_NOT_DUE",
            "stage": stage,
            "auto_retry": True,
            "next_retry_at": (
                retry_entry.get("next_retry_at") or retry_entry.get("lease_until")
                if isinstance(retry_entry, dict)
                else None
            ),
        },
    }


def _impl_SimulationLifecycleScheduler___recovery_failure_diagnostic(_origin, /, *, stage, exc, run):
    context = getattr(exc, "context", None)
    reason_code = (
        "SIMULATION_SCHEDULER_RECOVERY_ITEM_FAILED"
        if run is not None
        else "SIMULATION_SCHEDULER_RECOVERY_STAGE_FAILED"
    )
    diagnostic = {
        "schema_version": "simulation_scheduler_recovery_failure_v1",
        "terminalization_succeeded": False,
        "status": "RECOVERY_FAILED",
        "stage": stage,
        "reason_code": reason_code,
        "error": {
            "type": type(exc).__name__,
            "message": str(exc),
            "context": dict(context) if isinstance(context, dict) else context,
        },
        "alert": {
            "severity": "ERROR",
            "reason_code": reason_code,
            "stage": stage,
            "message": str(exc),
        },
    }
    if run is not None:
        diagnostic.update(
            {
                "run_id": run.run_id,
                "trade_date": run.trade_date.isoformat(),
                "strategy_id": run.strategy_id,
                "broker_backend": run.broker_backend.value,
            }
        )
    return diagnostic


def _impl_SimulationLifecycleScheduler___binding_tick_status(_origin, /, self):
    now = _origin.monotonic_time.monotonic()
    with self._binding_tick_lock:
        in_flight = [
            {
                **entry.context,
                "started_at": entry.started_at,
                "elapsed_seconds": round(max(0.0, now - entry.started_monotonic), 3),
                "timeout_seconds": entry.timeout_seconds,
                "timed_out": entry.timed_out,
                "thread_alive": entry.thread.is_alive(),
                "result_ready": not entry.result_queue.empty(),
            }
            for entry in sorted(self._binding_tick_inflight.values(), key=lambda item: item.key)
        ]
    return {
        "single_flight_scope": "binding_id+trade_date",
        "in_flight_count": len(in_flight),
        "in_flight": in_flight,
    }


def _impl_SimulationLifecycleScheduler___preplan_unknown_terminal_result(_origin, /, self, *, binding, run, data_source):
    proof = run.run_payload_json.get("miniqmt_preplan_unknown_reconciliation")
    if (
        not isinstance(proof, dict)
        or run.execution_plan_id is not None
        or run.status != _origin.SimulationDailyRunStatus.FAILED_TERMINAL
        or proof.get("status")
        not in {
            "BROKER_SIDE_EFFECT_RECONCILED_TERMINAL",
            "RUNTIME_IDENTITY_INVALID_TERMINAL",
        }
    ):
        return None
    reason_code = str(proof.get("reason_code") or "MINIQMT_PREPLAN_UNKNOWN_RECONCILIATION_TERMINAL")
    return _origin.SimulationSchedulerBindingResult(
        binding_id=binding.binding_id,
        strategy_id=binding.strategy_id,
        broker_backend=binding.broker_backend,
        status=run.status.value,
        run=run,
        error={
            "type": "MiniQMTPreplanUnknownOutcome",
            "message": "preplan UNKNOWN broker outcome was closed without creating a replacement plan",
            "context": dict(proof),
        },
        lifecycle_diagnostic={
            **proof,
            "alert": {
                "severity": "ERROR",
                "reason_code": reason_code,
                "automatic": True,
            },
        },
        data_source=self._effective_market_data_source_for_binding(
            binding=binding,
            trade_date=run.trade_date,
            default_data_source=data_source,
        ),
    )


def _impl_SimulationLifecycleScheduler___preplan_unknown_reconciliation_result(_origin, /, self, *, binding, run, data_source, proof):
    reason_code = str(proof["reason_code"])
    return _origin.SimulationSchedulerBindingResult(
        binding_id=binding.binding_id,
        strategy_id=binding.strategy_id,
        broker_backend=binding.broker_backend,
        status=run.status.value,
        run=run,
        error={
            "type": "MiniQMTPreplanUnknownOutcome",
            "message": "preplan UNKNOWN broker outcome is not eligible for plan creation",
            "context": dict(proof),
        },
        lifecycle_diagnostic={
            **proof,
            "alert": {
                "severity": "ERROR" if run.status == _origin.SimulationDailyRunStatus.FAILED_TERMINAL else "WARNING",
                "reason_code": reason_code,
                "automatic": True,
                "auto_retry": bool(proof.get("auto_retry")),
            },
        },
        data_source=self._effective_market_data_source_for_binding(
            binding=binding,
            trade_date=run.trade_date,
            default_data_source=data_source,
        ),
    )


def _impl_SimulationLifecycleScheduler___miniqmt_event_loop_pending_after_close(_origin, /, payload):
    if not _origin.SimulationLifecycleScheduler._mini_qmt_event_loop_has_pending_algos(payload):
        return None
    driver = (
        payload.get("miniqmt_event_loop_tick_driver")
        if isinstance(payload.get("miniqmt_event_loop_tick_driver"), dict)
        else {}
    )
    pending_parent_ids = (
        driver.get("pending_parent_intent_ids") if isinstance(driver.get("pending_parent_intent_ids"), list) else []
    )
    return {
        "schema_version": "miniqmt_event_loop_pending_after_close_v1",
        "reason_code": "MINIQMT_EVENT_LOOP_PENDING_ALGOS_MARKET_CLOSED",
        "stage": "MINIQMT_POST_CLOSE_TERMINALIZATION",
        "reason": "event_loop_algorithms_remained_running_without_child_order_until_market_close",
        "pending_intents": payload.get("pending_intents"),
        "pending_parent_intent_ids": list(pending_parent_ids),
        "qmt_batch_id": payload.get("qmt_batch_id"),
        "qmt_batch_status": payload.get("qmt_batch_status"),
    }


def _impl_SimulationLifecycleScheduler___latest_miniqmt_payload_evidence(_origin, /, payload, key):
    for container_key in ("reconcile_after_submit", "sync_after_submit", "sync_before_submit"):
        container = payload.get(container_key)
        if not isinstance(container, dict):
            continue
        evidence = container.get(key)
        if isinstance(evidence, dict):
            return evidence
    return {}


def _impl_SimulationLifecycleScheduler___run_has_broker_side_effect_evidence(_origin, /, run):
    payload = run.run_payload_json if isinstance(run.run_payload_json, dict) else {}
    if bool(payload.get("broker_called")):
        return True
    if payload.get("broker_side_effect_state") == "UNKNOWN":
        return True
    raw_submitted = payload.get("submitted_intents")
    if raw_submitted is not None:
        try:
            if int(raw_submitted) > 0:
                return True
        except (TypeError, ValueError):
            return True
    return _origin.SimulationLifecycleScheduler._mini_qmt_batch_has_broker_side_effect_evidence(payload)


def _impl_SimulationLifecycleScheduler___roll_forward_validation_evidence(_origin, /, *, source_release, source_binding, trade_date, authoritative_manifest_sha256):
    evidence = _origin.deepcopy(source_release.validation_evidence or {})
    created_by = _origin.SimulationLifecycleScheduler._roll_forward_created_by(source_binding.broker_backend)
    evidence.update(
        {
            "source": created_by,
            "purpose": f"{source_binding.broker_backend.value} unattended daily roll-forward",
            "target_trade_date": trade_date.isoformat(),
            "extends_release_id": source_release.release_id,
            "extends_binding_id": source_binding.binding_id,
            "manifest_identity": {
                "source": "strategy_package_current_manifest",
                "source_release_manifest_sha256": source_release.manifest_sha256,
                "authoritative_manifest_sha256": authoritative_manifest_sha256,
                "identity_changed": source_release.manifest_sha256 != authoritative_manifest_sha256,
                "strategy_package_revalidation_performed": False,
            },
            "execution_policy_authority": _origin.SimulationLifecycleScheduler._roll_forward_execution_policy_authority(
                source_release=source_release,
                broker_backend=source_binding.broker_backend,
            ),
        }
    )
    return evidence


def _impl_SimulationLifecycleScheduler___roll_forward_binding_metadata(_origin, /, *, source_release, source_binding, new_release, trade_date, authoritative_manifest_sha256):
    config = source_binding.binding_config_json or {}
    metadata = _origin.deepcopy(config.get("metadata") if isinstance(config, dict) else {}) or {}
    created_by = _origin.SimulationLifecycleScheduler._roll_forward_created_by(source_binding.broker_backend)
    purpose = _origin.SimulationLifecycleScheduler._roll_forward_purpose(source_binding.broker_backend)
    metadata.update(
        {
            "source": created_by,
            "purpose": purpose,
            "broker_backend": source_binding.broker_backend.value,
            "target_trade_date": trade_date.isoformat(),
            "extends_release_id": source_release.release_id,
            "extends_binding_id": source_binding.binding_id,
            "new_release_id": new_release.release_id,
            "manifest_identity_source": "strategy_package_current_manifest",
            "source_release_manifest_sha256": source_release.manifest_sha256,
            "authoritative_manifest_sha256": authoritative_manifest_sha256,
            "manifest_identity_changed": source_release.manifest_sha256 != authoritative_manifest_sha256,
            "roll_forward_policy": {
                "schema_version": "localsim_roll_forward_policy_v1",
                "immutable_daily_binding": True,
                "new_strategy_package_supported": True,
            },
        }
    )
    return metadata


def _impl_SimulationLifecycleScheduler___selection_inference_pending_error(_origin, /, self, entry, *, elapsed_seconds, timing):
    return _origin.DataUnavailableError(
        "simulation scheduler selection inference is running asynchronously; tick will continue",
        context={
            **entry.context,
            **timing,
            "timed_out": bool(timing["expired_budget"]),
            "reason_code": "SIMULATION_SELECTION_INFERENCE_IN_PROGRESS",
            "failure_stage": "SELECTION_INFERENCE",
            "started_at": entry.started_at,
            "elapsed_seconds": round(max(0.0, elapsed_seconds), 3),
            "timeout_seconds": self._selection_inference_timeout_seconds,
        },
    )


def _impl_SimulationLifecycleScheduler___selection_inference_timeout_error(_origin, /, self, entry, *, elapsed_seconds, timing):
    return _origin.ArtifactGenerationFailedError(
        "simulation scheduler selection inference timed out; tick remains non-blocking",
        context={
            **entry.context,
            **timing,
            "timed_out": True,
            "reason_code": "SIMULATION_SELECTION_INFERENCE_TIMEOUT",
            "failure_stage": "SELECTION_INFERENCE",
            "started_at": entry.started_at,
            "elapsed_seconds": round(max(0.0, elapsed_seconds), 3),
            "timeout_seconds": self._selection_inference_timeout_seconds,
            "thread_isolated": True,
        },
    )


def _impl_SimulationLifecycleScheduler___miniqmt_optional_nonnegative_counter(_origin, /, container, key, *, field_path):
    if key not in container or container.get(key) in (None, ""):
        return None
    value = container.get(key)
    try:
        if isinstance(value, bool):
            raise ValueError("boolean is not an execution counter")
        parsed_decimal = _origin.Decimal(str(value))
        if not parsed_decimal.is_finite() or parsed_decimal != parsed_decimal.to_integral_value():
            raise ValueError("counter is not a finite integer")
        parsed = int(parsed_decimal)
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT event-loop evidence contains an invalid counter",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_COUNTER_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_EVIDENCE_PARSE",
                "field_path": field_path,
                "value": value,
            },
        ) from exc
    if parsed < 0:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT event-loop evidence contains a negative counter",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_COUNTER_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_EVIDENCE_PARSE",
                "field_path": field_path,
                "value": value,
            },
        )
    return parsed


def _impl_SimulationLifecycleScheduler___validated_miniqmt_tick_driver_result(_origin, /, cls, result_payload):
    if result_payload.get("schema_version") != "miniqmt_event_loop_tick_driver_v1":
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver result schema is missing or unsupported",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "schema_version": result_payload.get("schema_version"),
            },
        )
    raw_evidence = result_payload.get("runtime_evidence")
    if not isinstance(raw_evidence, dict):
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver result requires typed runtime evidence",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": "runtime_evidence",
            },
        )
    evidence = dict(raw_evidence)
    top_source = str(result_payload.get("source") or "").strip()
    evidence_source = str(evidence.get("source") or "").strip()
    if top_source != "simulation_runtime_event_loop_tick_driver" or evidence_source != top_source:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver result source identity is invalid",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_IDENTITY_CONFLICT",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "result_source": top_source,
                "evidence_source": evidence_source,
            },
        )
    result_runtime_id = str(result_payload.get("runtime_id") or "").strip()
    evidence_runtime_id = str(evidence.get("runtime_id") or "").strip()
    if not result_runtime_id or evidence_runtime_id != result_runtime_id:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver result runtime identity is missing or conflicting",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_IDENTITY_CONFLICT",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "result_runtime_id": result_runtime_id or None,
                "evidence_runtime_id": evidence_runtime_id or None,
            },
        )
    counts: dict[str, int] = {}
    for key in ("submitted_child_count", "rejected_child_count", "pending_algo_count"):
        top_value = cls._miniqmt_optional_nonnegative_counter(
            result_payload,
            key,
            field_path=key,
        )
        evidence_value = cls._miniqmt_optional_nonnegative_counter(
            evidence,
            key,
            field_path=f"runtime_evidence.{key}",
        )
        if top_value is None or evidence_value is None:
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver result is missing a required execution counter",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_COUNTER_MISSING",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field": key,
                    "top_level_present": top_value is not None,
                    "runtime_evidence_present": evidence_value is not None,
                },
            )
        if top_value != evidence_value:
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver result contains conflicting execution counters",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_COUNTER_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field": key,
                    "top_level_value": top_value,
                    "runtime_evidence_value": evidence_value,
                },
            )
        counts[key] = top_value
    trade_event_count = cls._miniqmt_optional_nonnegative_counter(
        evidence,
        "trade_event_count",
        field_path="runtime_evidence.trade_event_count",
    )
    if trade_event_count is None:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver runtime evidence is missing trade_event_count",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_COUNTER_MISSING",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field": "trade_event_count",
                "runtime_evidence_present": False,
            },
        )
    return (
        evidence,
        counts["submitted_child_count"],
        counts["rejected_child_count"],
        counts["pending_algo_count"],
    )


def _impl_SimulationLifecycleScheduler___validated_miniqmt_tick_driver_batch_results(_origin, /, cls, result_payload):
    raw_batch_results = result_payload.get("batch_results")
    if not isinstance(raw_batch_results, dict):
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver result batch_results contract is invalid",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": "batch_results",
                "value_type": type(raw_batch_results).__name__,
            },
        )
    validated: dict[str, dict[str, _origin.Any]] = {}
    for raw_batch_id, raw_batch in raw_batch_results.items():
        if not isinstance(raw_batch_id, str) or not raw_batch_id.strip():
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result key must be a non-empty string",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": "batch_results.<key>",
                    "value_type": type(raw_batch_id).__name__,
                },
            )
        batch_id = raw_batch_id.strip()
        field_prefix = f"batch_results.{batch_id}"
        if not isinstance(raw_batch, dict):
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result row must be a mapping",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": field_prefix,
                    "value_type": type(raw_batch).__name__,
                },
            )
        embedded_batch_id = raw_batch.get("batch_id")
        if not isinstance(embedded_batch_id, str) or embedded_batch_id.strip() != batch_id:
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result identity conflicts with its mapping key",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": f"{field_prefix}.batch_id",
                    "mapping_batch_id": batch_id,
                    "embedded_batch_id": embedded_batch_id,
                },
            )
        batch_status = cls._validated_miniqmt_tick_driver_batch_status(
            raw_batch.get("batch_status"),
            field_path=f"{field_prefix}.batch_status",
        )
        result_json = raw_batch.get("result_json")
        metadata = raw_batch.get("metadata")
        if not isinstance(result_json, dict) or not isinstance(metadata, dict):
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result carriers must be mappings",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": field_prefix,
                    "result_json_type": type(result_json).__name__,
                    "metadata_type": type(metadata).__name__,
                },
            )
        cls._validated_miniqmt_tick_driver_result_rows(
            result_json.get("results"),
            field_path=f"{field_prefix}.result_json.results",
        )
        validated[batch_id] = {
            "batch_id": batch_id,
            "batch_status": batch_status,
            "result_json": dict(result_json),
            "metadata": dict(metadata),
        }
    return validated


def _impl_SimulationLifecycleScheduler___validated_miniqmt_tick_driver_batch_status(_origin, /, value, *, field_path):
    if not isinstance(value, str) or not value.strip():
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver batch status must be a non-empty string",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_STATUS_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": field_path,
                "value_type": type(value).__name__,
            },
        )
    normalized = value.strip().upper()
    try:
        return _origin.OrderBatchStatus(normalized).value
    except ValueError as exc:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver batch status is unsupported",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_STATUS_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": field_path,
                "value": value,
            },
        ) from exc


def _impl_SimulationLifecycleScheduler___validated_miniqmt_tick_driver_result_rows(_origin, /, value, *, field_path):
    if not isinstance(value, list):
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver batch results must be a list",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": field_path,
                "value_type": type(value).__name__,
            },
        )
    validated: list[dict[str, _origin.Any]] = []
    for index, raw_result in enumerate(value):
        if not isinstance(raw_result, dict):
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result item must be a mapping",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": f"{field_path}[{index}]",
                    "value_type": type(raw_result).__name__,
                },
            )
        for boolean_field in ("success", "broker_called"):
            if not isinstance(raw_result.get(boolean_field), bool):
                raise _origin.RuntimeConfigInvalidError(
                    "MiniQMT tick-driver batch result boolean is invalid",
                    context={
                        "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                        "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                        "field_path": f"{field_path}[{index}].{boolean_field}",
                        "value_type": type(raw_result.get(boolean_field)).__name__,
                    },
                )
        for identity_field in ("intent_id", "qmt_order_id"):
            identity_value = raw_result.get(identity_field)
            if identity_value is not None and (not isinstance(identity_value, str) or not identity_value.strip()):
                raise _origin.RuntimeConfigInvalidError(
                    "MiniQMT tick-driver batch result identity is invalid",
                    context={
                        "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                        "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                        "field_path": f"{field_path}[{index}].{identity_field}",
                        "value_type": type(identity_value).__name__,
                    },
                )
        if raw_result["success"] is True and (
            raw_result.get("intent_id") is None
            or raw_result.get("qmt_order_id") is None
            or raw_result["broker_called"] is not True
        ):
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT successful tick-driver batch result lacks accepted broker identity",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": f"{field_path}[{index}]",
                },
            )
        if raw_result["broker_called"] is False and raw_result.get("qmt_order_id") is not None:
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT no-broker tick-driver batch result cannot carry qmt_order_id",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": f"{field_path}[{index}].qmt_order_id",
                },
            )
        preflight = raw_result.get("preflight")
        if not isinstance(preflight, dict) or not isinstance(preflight.get("allowed"), bool):
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch result preflight is invalid",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_SCHEMA_INVALID",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": f"{field_path}[{index}].preflight",
                    "value_type": type(preflight).__name__,
                },
            )
        validated.append(dict(raw_result))
    return validated


def _impl_SimulationLifecycleScheduler___validated_miniqmt_tick_driver_exact_counter(_origin, /, value, *, field_path):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver durable batch cardinality must be a non-negative integer",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_CARDINALITY_INVALID",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": field_path,
                "value": value,
            },
        )
    return value


def _impl_SimulationLifecycleScheduler___miniqmt_tick_driver_parent_outcome_counts(_origin, /, rows, *, field_path):
    succeeded = 0
    failed = 0
    pending = 0
    seen_intent_ids: set[str] = set()
    for row in rows:
        intent_id = str(row.get("intent_id") or "").strip()
        if intent_id and intent_id in seen_intent_ids:
            raise _origin.RuntimeConfigInvalidError(
                "MiniQMT tick-driver batch contains duplicate parent intent outcomes",
                context={
                    "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_IDENTITY_CONFLICT",
                    "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                    "field_path": field_path,
                    "intent_id": intent_id,
                },
            )
        if intent_id:
            seen_intent_ids.add(intent_id)
        if row["success"] is True:
            succeeded += 1
            continue
        preflight = row["preflight"]
        message = str(row.get("broker_message") or "").lower()
        if (
            row["broker_called"] is False
            and row.get("qmt_order_id") is None
            and preflight["allowed"] is True
            and ("pending tick trigger" in message or "algo dispatched" in message)
        ):
            pending += 1
            continue
        failed += 1
    if succeeded + failed + pending != len(rows):
        raise _origin.RuntimeConfigInvalidError(
            "MiniQMT tick-driver parent outcomes do not close to batch cardinality",
            context={
                "reason_code": "MINIQMT_EVENT_LOOP_TICK_DRIVER_BATCH_CARDINALITY_CONFLICT",
                "stage": "MINIQMT_EVENT_LOOP_TICK_DRIVER_PERSIST",
                "field_path": field_path,
                "total": len(rows),
                "succeeded": succeeded,
                "failed": failed,
                "pending": pending,
            },
        )
    return succeeded, failed, pending


def _impl_SimulationLifecycleScheduler___mini_qmt_event_loop_has_submitted_children(_origin, /, payload):
    for key in ("submitted_intents", "triggered_child_order_count"):
        parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
            payload,
            key,
            field_path=key,
        )
        if parsed is not None and parsed > 0:
            return True
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    for key in ("succeeded", "submitted_child_count", "triggered_child_order_count"):
        parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
            batch,
            key,
            field_path=f"qmt_batch_result.{key}",
        )
        if parsed is not None and parsed > 0:
            return True
    runtime_evidence = batch.get("runtime_evidence") if isinstance(batch.get("runtime_evidence"), dict) else {}
    parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
        runtime_evidence,
        "submitted_child_count",
        field_path="qmt_batch_result.runtime_evidence.submitted_child_count",
    )
    return parsed is not None and parsed > 0


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_open_order_evidence(_origin, /, payload):
    for container_key in ("reconcile_after_submit", "sync_after_submit", "sync_before_submit"):
        container = payload.get(container_key)
        if not isinstance(container, dict):
            continue
        open_order_evidence = container.get("open_order_evidence")
        if isinstance(open_order_evidence, dict) and int(open_order_evidence.get("open_order_count") or 0) > 0:
            return True
    return False


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_deferred_dependent_buy(_origin, /, payload):
    summary = _origin.SimulationLifecycleScheduler._mini_qmt_batch_residual_summary(payload)
    return bool(summary.get("noncompensating_residual")) and int(summary.get("dependent_buy_count") or 0) > 0


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_retryable_buy_residual(_origin, /, payload, *, allowed_error_codes):
    summary = _origin.SimulationLifecycleScheduler._mini_qmt_batch_residual_summary(
        payload,
        allowed_error_codes=allowed_error_codes,
    )
    return bool(summary.get("noncompensating_residual"))


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_noncompensating_residual(_origin, /, payload):
    summary = _origin.SimulationLifecycleScheduler._mini_qmt_batch_residual_summary(payload)
    return bool(summary.get("noncompensating_residual"))


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_broker_side_effect_evidence(_origin, /, payload):
    if bool(payload.get("broker_called")):
        return True
    if payload.get("miniqmt_side_effect_state") == "UNKNOWN_TIMEOUT":
        return True
    if isinstance(payload.get("miniqmt_submit_timeout"), dict):
        return True
    for container_key in ("reconcile_after_submit", "sync_after_submit", "sync_before_submit"):
        container = payload.get(container_key)
        if not isinstance(container, dict):
            continue
        side_effect_evidence = container.get("side_effect_evidence")
        if (
            isinstance(side_effect_evidence, dict)
            and int(side_effect_evidence.get("broker_side_effect_count") or 0) > 0
        ):
            return True
        open_order_evidence = container.get("open_order_evidence")
        if isinstance(open_order_evidence, dict) and int(open_order_evidence.get("open_order_count") or 0) > 0:
            return True
    return False


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_has_duplicate_order_remark(_origin, /, payload):
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    results = batch.get("results")
    if not isinstance(results, list):
        return False
    for result in results:
        if not isinstance(result, dict):
            continue
        preflight = result.get("preflight") if isinstance(result.get("preflight"), dict) else {}
        errors = preflight.get("errors")
        if not isinstance(errors, list):
            continue
        for error in errors:
            if isinstance(error, dict) and str(error.get("code") or "").upper() == "DUPLICATE_ORDER_REMARK":
                return True
    return False


def _impl_SimulationLifecycleScheduler___mini_qmt_event_loop_has_pending_algos(_origin, /, payload):
    for key in ("pending_intents", "event_loop_pending_count"):
        parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
            payload,
            key,
            field_path=key,
        )
        if parsed is not None and parsed > 0:
            return True
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    for key in ("pending", "pending_child_trigger_count"):
        parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
            batch,
            key,
            field_path=f"qmt_batch_result.{key}",
        )
        if parsed is not None and parsed > 0:
            return True
    runtime_evidence = batch.get("runtime_evidence") if isinstance(batch.get("runtime_evidence"), dict) else {}
    parsed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
        runtime_evidence,
        "pending_algo_count",
        field_path="qmt_batch_result.runtime_evidence.pending_algo_count",
    )
    return parsed is not None and parsed > 0


def _impl_SimulationLifecycleScheduler___miniqmt_capacity_residual_observability(_origin, /, payload, *, reason, source):
    summary = _origin.SimulationLifecycleScheduler._mini_qmt_batch_residual_summary(payload)
    capacity_residual_count = int(summary.get("capacity_residual_count") or 0)
    if (
        not bool(summary.get("noncompensating_residual"))
        or capacity_residual_count <= 0
        or int(summary.get("dependent_buy_count") or 0) > 0
    ):
        return None
    submit_gate = _origin.SimulationLifecycleScheduler._latest_miniqmt_payload_evidence(payload, "submit_result_gate")
    terminalization = payload.get("miniqmt_post_close_terminalization")
    if not isinstance(terminalization, dict):
        terminalization = {}
    gate_reason = str(submit_gate.get("reason") or "")
    terminal_reason = str(terminalization.get("reason") or "")
    is_succeeded_capacity_residual = (
        bool(submit_gate.get("terminal_capacity_residual"))
        and str(submit_gate.get("status") or "").upper() == "SUCCEEDED"
    ) or terminalization.get("audit_state") == "succeeded_with_capacity_residual"
    if not is_succeeded_capacity_residual and reason not in {
        "miniqmt_capacity_residual_skipped_and_reconciled",
        "miniqmt_post_close_capacity_residual_skipped",
    }:
        return None
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    failed_intents_raw = payload.get("failed_intents", batch.get("failed", 0))
    try:
        failed_intents = max(int(failed_intents_raw or 0), 0)
    except (TypeError, ValueError) as exc:
        raise _origin.DataUnavailableError(
            "MiniQMT capacity residual observability found invalid failed_intents",
            context={
                "reason_code": "MINIQMT_CAPACITY_RESIDUAL_FAILED_INTENTS_INVALID",
                "failed_intents": failed_intents_raw,
                "qmt_batch_id": payload.get("qmt_batch_id"),
                "qmt_batch_status": payload.get("qmt_batch_status") or batch.get("batch_status"),
            },
        ) from exc
    alert = {
        "schema_version": "simulation_runtime_alert_v1",
        "severity": "warning",
        "reason_code": "MINIQMT_SUCCEEDED_WITH_CAPACITY_RESIDUAL",
        "message": "MiniQMT run succeeded with capacity residual; monitoring must not treat it as clean success",
        "capacity_residual_count": capacity_residual_count,
        "failed_intents": failed_intents,
        "qmt_batch_id": payload.get("qmt_batch_id"),
        "qmt_batch_status": payload.get("qmt_batch_status") or batch.get("batch_status"),
    }
    return {
        "schema_version": "miniqmt_capacity_residual_observability_v1",
        "succeeded_with_capacity_residual": True,
        "reason": reason or gate_reason or terminal_reason or "miniqmt_capacity_residual_succeeded",
        "source": source
        or (
            "post_close_terminalization"
            if terminalization.get("audit_state") == "succeeded_with_capacity_residual"
            else "submit_result_gate"
        ),
        "qmt_batch_id": payload.get("qmt_batch_id"),
        "qmt_batch_status": payload.get("qmt_batch_status") or batch.get("batch_status"),
        "failed_intents": failed_intents,
        "failed_result_count": int(summary.get("failed_result_count") or 0),
        "capacity_residual_count": capacity_residual_count,
        "dependent_buy_count": int(summary.get("dependent_buy_count") or 0),
        "unknown_residual_count": int(summary.get("unknown_residual_count") or 0),
        "error_codes": list(summary.get("error_codes") or []),
        "residual_summary": summary,
        "alert": alert,
    }


def _impl_SimulationLifecycleScheduler___miniqmt_capacity_residual_payload_patch(_origin, /, observability):
    if not observability:
        return {}
    alert = observability.get("alert") if isinstance(observability.get("alert"), dict) else None
    patch: dict[str, _origin.Any] = {
        "succeeded_with_capacity_residual": True,
        "capacity_residual_count": int(observability.get("capacity_residual_count") or 0),
        "capacity_residual_failed_intents": int(observability.get("failed_intents") or 0),
        "miniqmt_capacity_residual_observability": observability,
    }
    if alert is not None:
        patch["simulation_alerts"] = [alert]
    return patch


def _impl_SimulationLifecycleScheduler___miniqmt_capacity_residual_result_fields(_origin, /, run):
    if run is None or run.broker_backend != _origin.SimulationBrokerBackend.MINIQMT_SIM:
        return {}
    observability = _origin.SimulationLifecycleScheduler._miniqmt_capacity_residual_observability(run.run_payload_json)
    if not observability:
        return {}
    return {
        "succeeded_with_capacity_residual": True,
        "capacity_residual_count": int(observability.get("capacity_residual_count") or 0),
        "capacity_residual_failed_intents": int(observability.get("failed_intents") or 0),
        "miniqmt_capacity_residual_observability": observability,
        "alert": observability.get("alert"),
    }


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_residual_summary(_origin, /, payload, *, allowed_error_codes):
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    status = str(payload.get("qmt_batch_status") or batch.get("batch_status") or "").upper()
    summary: dict[str, _origin.Any] = {
        "schema_version": "miniqmt_batch_residual_summary_v1",
        "qmt_batch_status": status,
        "partial": status == "PARTIAL",
        "compensation_required": bool(batch.get("compensation_required")),
        "failed_result_count": 0,
        "broker_called_failed_count": 0,
        "dependent_buy_count": 0,
        "capacity_residual_count": 0,
        "unknown_residual_count": 0,
        "error_codes": [],
        "noncompensating_residual": False,
    }
    if status != "PARTIAL" or bool(batch.get("compensation_required")):
        return summary
    results = batch.get("results")
    if not isinstance(results, list):
        return summary
    error_codes_seen: set[str] = set()
    for result in results:
        if not isinstance(result, dict) or bool(result.get("success")):
            continue
        summary["failed_result_count"] = int(summary["failed_result_count"]) + 1
        if bool(result.get("broker_called")):
            summary["broker_called_failed_count"] = int(summary["broker_called_failed_count"]) + 1
            continue
        preflight = result.get("preflight") if isinstance(result.get("preflight"), dict) else {}
        errors = preflight.get("errors")
        if not isinstance(errors, list):
            summary["unknown_residual_count"] = int(summary["unknown_residual_count"]) + 1
            continue
        error_codes = {
            str(error.get("code") or "").upper()
            for error in errors
            if isinstance(error, dict) and str(error.get("code") or "").strip()
        }
        error_codes_seen.update(error_codes)
        if not error_codes or not error_codes <= allowed_error_codes:
            summary["unknown_residual_count"] = int(summary["unknown_residual_count"]) + 1
            continue
        if error_codes <= _origin._MINIQMT_DEPENDENT_BUY_RETRY_ERROR_CODES:
            summary["dependent_buy_count"] = int(summary["dependent_buy_count"]) + 1
        elif error_codes <= _origin._MINIQMT_CAPACITY_RESIDUAL_RETRY_ERROR_CODES:
            summary["capacity_residual_count"] = int(summary["capacity_residual_count"]) + 1
        else:
            summary["unknown_residual_count"] = int(summary["unknown_residual_count"]) + 1
    failed_count = int(summary["failed_result_count"])
    known_residual_count = int(summary["dependent_buy_count"]) + int(summary["capacity_residual_count"])
    summary["error_codes"] = sorted(error_codes_seen)
    summary["noncompensating_residual"] = (
        failed_count > 0
        and known_residual_count == failed_count
        and int(summary["broker_called_failed_count"]) == 0
        and int(summary["unknown_residual_count"]) == 0
    )
    return summary


def _impl_SimulationLifecycleScheduler___mini_qmt_batch_succeeded(_origin, /, payload):
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    status = str(payload.get("qmt_batch_status") or batch.get("batch_status") or "").upper()
    if status not in {"SUCCEEDED", "PREVIEW_SUCCEEDED"}:
        return False
    if batch.get("success") is False:
        return False
    failed_container = batch if "failed" in batch else payload
    failed_key = "failed" if "failed" in batch else "failed_intents"
    failed = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
        failed_container,
        failed_key,
        field_path="qmt_batch_result.failed" if "failed" in batch else "failed_intents",
    )
    total_container = batch if "total" in batch else payload
    total_key = "total" if "total" in batch else "submitted_intents"
    total = _origin.SimulationLifecycleScheduler._miniqmt_optional_nonnegative_counter(
        total_container,
        total_key,
        field_path="qmt_batch_result.total" if "total" in batch else "submitted_intents",
    )
    failed = failed if failed is not None else 0
    total = total if total is not None else 0
    return total > 0 and failed == 0


def _impl_SimulationLifecycleScheduler___miniqmt_pending_event_loop_evidence(_origin, /, payload):
    batch = payload.get("qmt_batch_result") if isinstance(payload.get("qmt_batch_result"), dict) else {}
    runtime_evidence = batch.get("runtime_evidence") if isinstance(batch.get("runtime_evidence"), dict) else {}
    payload_batch_id = str(payload.get("qmt_batch_id") or "").strip()
    result_batch_id = str(batch.get("batch_id") or "").strip()
    runtime_id = str(runtime_evidence.get("runtime_id") or "").strip()
    source = str(runtime_evidence.get("source") or "").strip()
    payload_batch_status = str(payload.get("qmt_batch_status") or "").strip().upper()
    result_batch_status = str(batch.get("batch_status") or "").strip().upper()
    accepted_sources = {
        "simulation_runtime_event_loop_submit",
        "simulation_runtime_event_loop_tick_driver",
    }
    conflicts: list[str] = []

    def required_count(raw: _origin.Any, field: str) -> int | None:
        if raw is None:
            conflicts.append(f"{field}_missing")
            return None
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            conflicts.append(f"{field}_invalid")
            return None
        return raw

    if not payload_batch_id:
        conflicts.append("payload_batch_id_missing")
    if not result_batch_id:
        conflicts.append("result_batch_id_missing")
    if payload_batch_id and result_batch_id and payload_batch_id != result_batch_id:
        conflicts.append("batch_id_conflict")
    if payload_batch_status != _origin.OrderBatchStatus.SUBMITTING.value:
        conflicts.append("payload_batch_not_submitting")
    if result_batch_status != _origin.OrderBatchStatus.SUBMITTING.value:
        conflicts.append("result_batch_not_submitting")
    if payload_batch_status and result_batch_status and payload_batch_status != result_batch_status:
        conflicts.append("batch_status_conflict")
    if not runtime_id:
        conflicts.append("runtime_id_missing")
    if source not in accepted_sources:
        conflicts.append("runtime_evidence_source_invalid")

    pending_counts = {
        "payload_pending_intents": required_count(payload.get("pending_intents"), "payload_pending_intents"),
        "result_pending": required_count(batch.get("pending"), "result_pending"),
        "result_pending_child_trigger_count": required_count(
            batch.get("pending_child_trigger_count"),
            "result_pending_child_trigger_count",
        ),
        "runtime_pending_algo_count": required_count(
            runtime_evidence.get("pending_algo_count"),
            "runtime_pending_algo_count",
        ),
    }
    valid_pending_counts = [value for value in pending_counts.values() if value is not None]
    pending_count = pending_counts["runtime_pending_algo_count"]
    if len(valid_pending_counts) == len(pending_counts) and len(set(valid_pending_counts)) != 1:
        conflicts.append("pending_count_conflict")
    if pending_count == 0:
        conflicts.append("no_pending_algos")

    failure_counts = {
        "payload_failed_intents": required_count(payload.get("failed_intents"), "payload_failed_intents"),
        "result_failed": required_count(batch.get("failed"), "result_failed"),
        "runtime_rejected_child_count": required_count(
            runtime_evidence.get("rejected_child_count"),
            "runtime_rejected_child_count",
        ),
    }
    valid_failure_counts = [value for value in failure_counts.values() if value is not None]
    failed_count = max(valid_failure_counts) if valid_failure_counts else None
    if any(value > 0 for value in valid_failure_counts):
        conflicts.append("failed_or_rejected_algos_present")

    active_count = required_count(runtime_evidence.get("active_algo_count"), "runtime_active_algo_count")
    if active_count is not None and pending_count is not None and active_count < pending_count:
        conflicts.append("active_algo_count_below_pending")
    return {
        "schema_version": "miniqmt_pending_event_loop_evidence_v1",
        "eligible": not conflicts,
        "batch_id": payload_batch_id or result_batch_id or None,
        "runtime_id": runtime_id or None,
        "runtime_evidence_source": source or None,
        "batch_status": payload_batch_status or result_batch_status or None,
        "active_algo_count": active_count,
        "pending_algo_count": pending_count,
        "failed_or_rejected_count": failed_count,
        "identity_sources": {
            "payload_batch_id": payload_batch_id or None,
            "result_batch_id": result_batch_id or None,
            "payload_batch_status": payload_batch_status or None,
            "result_batch_status": result_batch_status or None,
        },
        "pending_count_sources": pending_counts,
        "failure_count_sources": failure_counts,
        "conflicts": conflicts,
    }


def _impl_SimulationLifecycleBackgroundScheduler__status(_origin, /, self):
    thread = self._thread
    base = self.lifecycle_scheduler.status()
    with self._lock:
        thread_alive = bool(thread and thread.is_alive())
        running = bool(thread_alive and not self._stop_event.is_set())
        last_run_at = self._last_run_at
        last_result = _origin.deepcopy(self._last_result)
        last_blocking_result = _origin.deepcopy(self._last_blocking_result)
        scheduler_loop_health = self._scheduler_loop_health_locked()
    return {
        **base,
        "autostart": running,
        "running": running,
        "thread_alive": thread_alive,
        "scheduler_control_api_enabled": False,
        "manual_tick_endpoint_enabled": False,
        "interval_seconds": self._interval_seconds,
        "default_submit": self._default_submit,
        "data_source": self._data_source,
        "data_source_policy": self._data_source_policy(),
        "miniqmt_enabled": self._miniqmt_enabled,
        "scheduled_broker_backends": (
            [_origin.SimulationBrokerBackend.LOCAL_SIM.value, _origin.SimulationBrokerBackend.MINIQMT_SIM.value]
            if self._miniqmt_enabled
            else [_origin.SimulationBrokerBackend.LOCAL_SIM.value]
        ),
        "limit": self._limit,
        "last_run_at": last_run_at.isoformat() if last_run_at else None,
        "last_result": last_result,
        "last_blocking_result": last_blocking_result,
        "scheduler_loop_health": scheduler_loop_health,
        "trading_calendar_policy": self._trading_calendar_policy(),
        "localsim_replay_lifecycle_owner_enabled": self._localsim_replay_lifecycle_owner is not None,
    }


def _impl_SimulationLifecycleBackgroundScheduler___scheduler_loop_health_locked(_origin, /, self):
    if self._active_loop_failure is not None:
        status = "BLOCKED"
        reason_code = "SIMULATION_BACKGROUND_SCHEDULER_RUN_LOOP_EXCEPTION"
    elif self._last_successful_loop_tick_at is not None:
        status = "HEALTHY"
        reason_code = "SIMULATION_BACKGROUND_SCHEDULER_RUN_LOOP_OK"
    else:
        status = "NOT_YET_RUN"
        reason_code = "SIMULATION_BACKGROUND_SCHEDULER_LOOP_NOT_YET_RUN"
    return {
        "schema_version": "simulation_background_scheduler_loop_health_v1",
        "status": status,
        "reason_code": reason_code,
        "active_failure": _origin.deepcopy(self._active_loop_failure),
        "last_failure": _origin.deepcopy(self._last_loop_failure),
        "last_successful_tick_at": (
            self._last_successful_loop_tick_at.isoformat()
            if self._last_successful_loop_tick_at is not None
            else None
        ),
        "consecutive_failure_count": self._loop_consecutive_failure_count,
        "total_failure_count": self._loop_total_failure_count,
        "total_success_count": self._loop_total_success_count,
        "execution_gate": False,
        "auto_clears_on_success": True,
    }


def _impl_SimulationLifecycleBackgroundScheduler___result_has_blocking_evidence(_origin, /, result):
    if isinstance(result.get("errors"), list) and bool(result["errors"]):
        return True
    summary = result.get("summary") if isinstance(result.get("summary"), dict) else {}
    for summary_field in ("failed_count", "stale_recovery_failed_count"):
        try:
            if int(summary.get(summary_field) or 0) > 0:
                return True
        except (TypeError, ValueError):
            return True
    processed = result.get("processed")
    if isinstance(processed, list):
        for item in processed:
            if not isinstance(item, dict):
                return True
            if isinstance(item.get("error"), dict):
                return True
            if str(item.get("status") or "").upper() in {
                _origin.SimulationDailyRunStatus.FAILED_RETRYABLE.value,
                _origin.SimulationDailyRunStatus.FAILED_TERMINAL.value,
            }:
                return True
    terminalized = result.get("terminalized_runs")
    if isinstance(terminalized, list) and any(
        isinstance(item, dict) and item.get("terminalization_succeeded") is False for item in terminalized
    ):
        return True
    return False
