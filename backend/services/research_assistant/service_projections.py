"""Stateless projections. Resolve service dependencies at call time for patch compatibility."""


def _impl_module___litellm_message_content(_origin, /, value):
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return _origin.json.dumps(value, ensure_ascii=False, sort_keys=True)


def _impl_module___litellm_compatible_messages(_origin, /, messages):
    normalized: list[dict[str, _origin.Any]] = []
    for raw in messages:
        if not isinstance(raw, dict):
            continue
        message = dict(raw)
        role = str(message.get("role") or "user")
        if role == "tool" and not message.get("tool_call_id"):
            normalized.append(
                {
                    "role": "user",
                    "content": _origin.json.dumps(
                        {
                            "type": "INTERNAL_TOOL_OBSERVATION",
                            "instruction": "Use this as audited context. It is not a provider-native tool response.",
                            "content": _origin._litellm_message_content(message.get("content")),
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                }
            )
            continue
        message["role"] = role
        if message.get("content") is None:
            message["content"] = ""
        elif not isinstance(message.get("content"), (str, list)):
            message["content"] = _origin._litellm_message_content(message.get("content"))
        normalized.append(message)
    return normalized


def _impl_module___attr_or_key(_origin, /, value, key, default):
    if isinstance(value, dict):
        return value.get(key, default)
    return getattr(value, key, default)


def _impl_module___parse_tool_arguments(_origin, /, arguments):
    if isinstance(arguments, dict):
        return dict(arguments)
    if arguments in (None, ""):
        return {}
    try:
        parsed = _origin.json.loads(str(arguments))
    except (TypeError, ValueError, _origin.json.JSONDecodeError):
        return {"value": arguments}
    return dict(parsed) if isinstance(parsed, dict) else {"value": parsed}


def _impl_module___parse_json_object(_origin, /, text):
    raw = text.strip()
    candidates = [raw]
    candidates.extend(match.group(1).strip() for match in _origin._JSON_OBJECT_FENCE_RE.finditer(text))
    for candidate in candidates:
        try:
            value = _origin.json.loads(candidate)
        except _origin.json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _impl_module___extract_litellm_tool_calls(_origin, /, message, registry):
    raw_calls = _origin._attr_or_key(message, "tool_calls", []) or []
    if not isinstance(raw_calls, list):
        return []
    calls: list[_origin.McpToolCall] = []
    for index, raw in enumerate(raw_calls):
        function = _origin._attr_or_key(raw, "function", {}) or {}
        function_name = str(_origin._attr_or_key(function, "name", "") or "").strip()
        mapping = (registry or {}).get(function_name)
        if not mapping:
            continue
        if str(mapping.get("kind") or "mcp") != "mcp":
            continue
        server_key = str(mapping.get("server_key") or "").strip()
        tool_name = str(mapping.get("tool_name") or "").strip()
        if not server_key or not tool_name:
            continue
        arguments = _origin._parse_tool_arguments(_origin._attr_or_key(function, "arguments", {}) or {})
        call_id = str(_origin._attr_or_key(raw, "id", "") or f"tool_call_{index:03d}")
        calls.append(
            _origin.McpToolCall(
                server_key=server_key,
                tool_name=tool_name,
                payload_json=arguments,
                stable_call_id=call_id,
                reason=f"native_function_call:{function_name}",
            )
        )
    return sorted(calls, key=lambda call: call.sorted_key())


def _impl_module___extract_litellm_skill_calls(_origin, /, message, registry):
    raw_calls = _origin._attr_or_key(message, "tool_calls", []) or []
    if not isinstance(raw_calls, list):
        return []
    calls: list[_origin.SkillFunctionCall] = []
    for index, raw in enumerate(raw_calls):
        function = _origin._attr_or_key(raw, "function", {}) or {}
        function_name = str(_origin._attr_or_key(function, "name", "") or "").strip()
        mapping = (registry or {}).get(function_name)
        if not mapping or str(mapping.get("kind") or "mcp") != "skill":
            continue
        skill_id = str(mapping.get("skill_id") or "").strip()
        skill_key = str(mapping.get("skill_key") or skill_id).strip()
        if not skill_id or not skill_key:
            continue
        arguments = _origin._parse_tool_arguments(_origin._attr_or_key(function, "arguments", {}) or {})
        call_id = str(_origin._attr_or_key(raw, "id", "") or f"skill_call_{index:03d}")
        calls.append(
            _origin.SkillFunctionCall(
                skill_id=skill_id,
                skill_key=skill_key,
                payload_json=arguments,
                stable_call_id=call_id,
                function_name=function_name,
            )
        )
    return sorted(calls, key=lambda call: (call.skill_key, call.stable_call_id))


def _impl_module___safe_jsonable(_origin, /, value):
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, _origin.datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _origin._safe_jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_origin._safe_jsonable(item) for item in value]
    if hasattr(value, "model_dump"):
        try:
            return _origin._safe_jsonable(value.model_dump())
        except Exception:  # noqa: BLE001 - preserve explicit unsupported object metadata below.
            pass
    if hasattr(value, "dict"):
        try:
            return _origin._safe_jsonable(value.dict())
        except Exception:  # noqa: BLE001 - preserve explicit unsupported object metadata below.
            pass
    attrs = {
        key: getattr(value, key)
        for key in (
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "reasoning_tokens",
            "cache_creation_input_tokens",
            "cache_read_input_tokens",
            "completion_tokens_details",
            "prompt_tokens_details",
        )
        if hasattr(value, key)
    }
    if attrs:
        return _origin._safe_jsonable(attrs)
    return {"unsupported_usage_object_type": type(value).__name__, "repr": repr(value)[:200]}


def _impl_module___usage_field(_origin, /, usage, *keys):
    for key in keys:
        if key in usage:
            return usage.get(key)
    return None


def _impl_module___as_nonnegative_int(_origin, /, value):
    if value is None or value == "":
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number >= 0 else None


def _impl_module___usage_detail_value(_origin, /, usage, detail_key, *keys):
    detail = usage.get(detail_key)
    if isinstance(detail, dict):
        return _origin._as_nonnegative_int(_origin._usage_field(detail, *keys))
    return None


def _impl_module___build_request_meta(_origin, /, messages, tools):
    return {
        "message_count": len(messages),
        "tool_schema_count": len(tools or []),
        "estimated_input_chars": sum(len(_origin._litellm_message_content(message.get("content"))) for message in messages),
        "prompt_text_retained": False,
    }


def _impl_module___build_response_meta(_origin, /, content, tool_calls, *, skill_calls, finish_reason):
    return {
        "content_chars": len(content or ""),
        "tool_call_count": len(tool_calls),
        "skill_call_count": len(skill_calls or []),
        "finish_reason": finish_reason,
        "prompt_text_retained": False,
    }


def _impl_ResearchAssistantService___exception_reason_code(_origin, /, exc, *, server_key, tool_name):
    message = str(exc)
    lowered = message.lower()
    if isinstance(exc, KeyError) and "approved capability not found for tool" in lowered:
        return "capability_not_found"
    unavailable_terms = (
        "connection refused",
        "refused",
        "connection reset",
        "timed out",
        "timeout",
        "connection",
        "unavailable",
        "offline",
        "database is locked",
        "could not connect",
    )
    if (server_key == "aistock-local-data" or tool_name.startswith("local_data_")) and any(term in lowered for term in unavailable_terms):
        return "data_source_unavailable"
    return "tool_execution_error"


def _impl_ResearchAssistantService___tool_error_payload(_origin, /, cls, call, exc, *, stage):
    reason_code = cls._exception_reason_code(exc, server_key=call.server_key, tool_name=call.tool_name)
    return {
        "reason_code": reason_code,
        "code": reason_code,
        "stage": stage,
        "server_key": call.server_key,
        "tool_name": call.tool_name,
        "exception_type": type(exc).__name__,
        "message": str(exc),
    }


def _impl_ResearchAssistantService___normalize_tool_error_payload(_origin, /, cls, call, error, *, stage):
    raw_code = str(error.get("reason_code") or error.get("code") or "")
    raw_message = str(error.get("human_reason") or error.get("message") or error.get("error_summary") or raw_code)
    reason_code = raw_code
    if not reason_code or reason_code in {"execution_failed", "local_data_daily_status_read_failed"}:
        synthetic = RuntimeError(raw_message)
        reason_code = cls._exception_reason_code(synthetic, server_key=call.server_key, tool_name=call.tool_name)
    return {
        "reason_code": reason_code or "tool_execution_error",
        "code": reason_code or "tool_execution_error",
        "stage": stage,
        "server_key": call.server_key,
        "tool_name": call.tool_name,
        "exception_type": str(error.get("exception_type") or error.get("error_type") or raw_code or "ToolExecutionError"),
        "message": raw_message,
        "retryable": bool(error.get("retryable", False)),
        "audit_link": error.get("audit_link"),
        "next_step": error.get("next_step"),
    }


def _impl_ResearchAssistantService___render_tool_error_reply(_origin, /, error):
    route = f"{error.get('server_key')}/{error.get('tool_name')}"
    catalog_reason = str(error.get("catalog_reason") or "")
    catalog_fragment = f"catalog_reason={catalog_reason}; " if catalog_reason else ""
    return (
        "工具调用失败："
        f"reason_code={error.get('reason_code') or error.get('code')}; "
        f"{catalog_fragment}"
        f"tool={route}; "
        f"exception_type={error.get('exception_type') or 'Error'}; "
        f"error_summary={error.get('message') or error.get('human_reason') or ''}"
    ).strip()


def _impl_ResearchAssistantService___render_chat_turn_error_reply(_origin, /, error):
    return (
        "对话轮处理失败："
        f"reason_code={error.get('reason_code') or error.get('code')}; "
        f"stage={error.get('stage') or 'chat_turn'}; "
        f"exception_type={error.get('exception_type') or 'Error'}; "
        f"error_summary={error.get('message') or error.get('human_reason') or ''}"
    ).strip()


def _impl_ResearchAssistantService___render_runtime_config_error_reply(_origin, /, error):
    return (
        "Research Assistant runtime config 校验失败，已 fail-closed 停止本轮对话："
        f"reason_code={error.get('reason_code') or error.get('code')}; "
        f"stage={error.get('stage') or 'runtime_config_validation'}; "
        f"activation_id={error.get('activation_id')}; "
        f"config_key={error.get('config_key')}; "
        f"capability_key={error.get('capability_key')}; "
        f"field={error.get('field')}; "
        f"actual_type={error.get('actual_type')}; "
        f"operator_action={error.get('operator_action') or _origin.ResearchAssistantService._runtime_config_operator_action()}"
    ).strip()


def _impl_ResearchAssistantService___tool_error_from_cards(_origin, /, cls, cards):
    candidates: list[dict[str, _origin.Any]] = []
    react = cards.get("react_grounding") if isinstance(cards.get("react_grounding"), dict) else {}
    evidence_guard = react.get("evidence_guard") if isinstance(react.get("evidence_guard"), dict) else {}
    react_guard_reason = str(evidence_guard.get("reason") or "")
    react_grounding_allowed = bool(
        evidence_guard.get("allowed")
        and (
            react_guard_reason == "ok"
            or react_guard_reason.startswith("guard_disabled")
            or react_guard_reason.startswith("annotated:")
        )
    )
    if react_grounding_allowed:
        return None
    for item in react.get("tool_errors") or []:
        if isinstance(item, dict):
            if item.get("terminal_program_error") is False:
                continue
            candidates.append(item)
    execution = cards.get("mcp_execution_result") if isinstance(cards.get("mcp_execution_result"), dict) else {}
    if isinstance(execution.get("error"), dict):
        candidates.append(execution["error"])
    for item in candidates:
        reason_code = str(item.get("reason_code") or item.get("code") or "")
        if reason_code in cls.PROGRAM_ERROR_REASON_CODES:
            return item
    return None


def _impl_ResearchAssistantService___chat_turn_unexpected_error_payload(_origin, /, cls, exc):
    message = str(exc)
    reason_code = "llm_completion_truncated" if message.startswith("llm_completion_truncated") else "chat_turn_unexpected_error"
    stage = "llm_completion" if reason_code == "llm_completion_truncated" else "chat_turn"
    return {
        "reason_code": reason_code,
        "code": reason_code,
        "stage": stage,
        "server_key": None,
        "tool_name": None,
        "exception_type": type(exc).__name__,
        "message": message,
    }


def _impl_ResearchAssistantService___runtime_config_operator_action(_origin, /):
    return "fix configs/research_assistant/runtime_context.yaml and reload/restart Research Assistant"


def _impl_ResearchAssistantService___capability_registry_operator_action(_origin, /):
    return "run RA capability sync or apply backend/db/migrations/ra_upgrade/010_repair_capability_registry_mcp_tool_refs.sql, then restart Research Assistant"


def _impl_ResearchAssistantService___runtime_config_activation_metadata(_origin, /, activation):
    return {
        "activation_id": str(activation.get("activation_id") or ""),
        "config_key": str(activation.get("config_key") or _origin.RUNTIME_CONFIG_KEY),
        "config_version": activation.get("config_version"),
        "source_id": activation.get("source_id"),
    }


def _impl_ResearchAssistantService___payload_for_runtime_config_error(_origin, /, exc, activation):
    reason_code = (
        "runtime_config_invalid_capability_mcp_tool_refs"
        if exc.field == "mcp_tool_refs"
        else "runtime_config_invalid_workflow_capability"
    )
    metadata = _origin.ResearchAssistantService._runtime_config_activation_metadata(activation)
    activation_id = str(metadata["activation_id"])
    config_key = str(metadata["config_key"])
    message = (
        f"active RA runtime config is invalid: activation_id={activation_id}; "
        f"config_key={config_key}; capability_index={exc.index}; "
        f"capability_key={exc.capability_key}; field={exc.field}; "
        f"actual_type={exc.actual_type}; operator_action={_origin.ResearchAssistantService._runtime_config_operator_action()}"
    )
    if exc.entry_index is not None:
        message = (
            f"active RA runtime config is invalid: activation_id={activation_id}; "
            f"config_key={config_key}; capability_index={exc.index}; "
            f"capability_key={exc.capability_key}; field={exc.field}; "
            f"entry_index={exc.entry_index}; actual_type={exc.actual_type}; "
            f"operator_action={_origin.ResearchAssistantService._runtime_config_operator_action()}"
        )
    return {
        "reason_code": reason_code,
        "code": reason_code,
        "stage": "runtime_config_validation",
        **metadata,
        "capability_index": exc.index,
        "capability_key": exc.capability_key,
        "field": exc.field,
        "entry_index": exc.entry_index,
        "actual_type": exc.actual_type,
        "exception_type": type(exc).__name__,
        "message": message,
        "operator_action": _origin.ResearchAssistantService._runtime_config_operator_action(),
    }


def _impl_ResearchAssistantService___payload_for_capability_registry_mcp_refs_error(_origin, /, cls, *, capability_key, field, actual_type, detail, source, entry_index, exception_type):
    reason_code = f"capability_registry_invalid_{field}"
    message = (
        f"capability registry is invalid: source={source}; capability_key={capability_key}; "
        f"field={field}; actual_type={actual_type}; detail={detail}; "
        f"operator_action={cls._capability_registry_operator_action()}"
    )
    if entry_index is not None:
        message = (
            f"capability registry is invalid: source={source}; capability_key={capability_key}; "
            f"field={field}; entry_index={entry_index}; actual_type={actual_type}; detail={detail}; "
            f"operator_action={cls._capability_registry_operator_action()}"
        )
    return {
        "reason_code": reason_code,
        "code": reason_code,
        "stage": "capability_registry_validation",
        "activation_id": None,
        "config_key": "assistant_capabilities",
        "config_version": None,
        "source_id": source,
        "capability_key": capability_key,
        "field": field,
        "entry_index": entry_index,
        "actual_type": actual_type,
        "exception_type": exception_type,
        "message": message,
        "operator_action": cls._capability_registry_operator_action(),
    }


def _impl_ResearchAssistantService___payload_for_capability_registry_repair_error(_origin, /, cls, *, capability_key, capability_id, exc):
    reason_code = "capability_registry_repair_failed"
    return {
        "reason_code": reason_code,
        "code": reason_code,
        "stage": "capability_registry_validation",
        "activation_id": None,
        "config_key": "assistant_capabilities",
        "config_version": None,
        "source_id": "assistant_capabilities",
        "capability_key": capability_key,
        "capability_id": capability_id,
        "field": "mcp_tool_refs",
        "actual_type": type(exc).__name__,
        "exception_type": type(exc).__name__,
        "message": (
            f"capability registry empty mcp_tool_refs repair failed: capability_key={capability_key}; "
            f"capability_id={capability_id}; error={exc}; operator_action={cls._capability_registry_operator_action()}"
        ),
        "operator_action": cls._capability_registry_operator_action(),
    }


def _impl_ResearchAssistantService___chat_turn_config_error_payload(_origin, /, cls, exc):
    error = dict(exc.error_payload)
    reason_code = str(error.get("reason_code") or "runtime_config_invalid_active_config")
    error.update(
        {
            "reason_code": reason_code,
            "code": reason_code,
            "stage": error.get("stage") or "runtime_config_validation",
            "server_key": None,
            "tool_name": None,
            "exception_type": error.get("exception_type") or type(exc).__name__,
            "message": error.get("message") or str(exc),
            "operator_action": error.get("operator_action") or cls._runtime_config_operator_action(),
        }
    )
    return error


def _impl_ResearchAssistantService___llm_usage_bucket_from_events(_origin, /, items, bucket_start, granularity, *, model):
    summary = _origin.ResearchAssistantService._llm_usage_summary_from_events(items)
    usage_counts = _origin.ResearchAssistantService._llm_usage_status_counts(items, "usage_status")
    cost_counts = _origin.ResearchAssistantService._llm_usage_status_counts(items, "cost_status")
    providers = sorted({str(item.get("provider") or "unknown") for item in items})
    return {
        "bucket_start": bucket_start.isoformat(),
        "bucket_end": (bucket_start + (_origin.timedelta(hours=1) if granularity == "hour" else _origin.timedelta(days=1))).isoformat(),
        "provider": providers[0] if len(providers) == 1 else "mixed",
        "model": model,
        "call_count": summary["call_count"],
        "prompt_tokens": summary["prompt_tokens"],
        "completion_tokens": summary["completion_tokens"],
        "total_tokens": summary["total_tokens"],
        "total_cost_usd": summary["total_cost_usd"],
        "usage_status": _origin.ResearchAssistantService._llm_usage_rollup_status(usage_counts),
        "cost_status": _origin.ResearchAssistantService._llm_usage_rollup_status(cost_counts),
        "usage_status_counts": usage_counts,
        "cost_status_counts": cost_counts,
    }


def _impl_ResearchAssistantService___llm_usage_model_row(_origin, /, model, items):
    summary = _origin.ResearchAssistantService._llm_usage_summary_from_events(items)
    usage_counts = _origin.ResearchAssistantService._llm_usage_status_counts(items, "usage_status")
    cost_counts = _origin.ResearchAssistantService._llm_usage_status_counts(items, "cost_status")
    providers = sorted({str(item.get("provider") or "unknown") for item in items})
    return {
        "provider": providers[0] if len(providers) == 1 else "mixed",
        "model": model,
        "call_count": summary["call_count"],
        "prompt_tokens": summary["prompt_tokens"],
        "completion_tokens": summary["completion_tokens"],
        "total_tokens": summary["total_tokens"],
        "total_cost_usd": summary["total_cost_usd"],
        "usage_status": _origin.ResearchAssistantService._llm_usage_rollup_status(usage_counts),
        "cost_status": _origin.ResearchAssistantService._llm_usage_rollup_status(cost_counts),
        "usage_status_counts": usage_counts,
        "cost_status_counts": cost_counts,
    }


def _impl_ResearchAssistantService___compact_llm_usage_model_rows(_origin, /, rows, limit_models):
    limit = max(1, int(limit_models))
    if len(rows) <= limit:
        return rows, {str(row.get("model") or "unknown") for row in rows}
    kept = rows[: max(0, limit - 1)]
    rest = rows[max(0, limit - 1) :]
    usage_counts = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
    cost_counts = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
    for row in rest:
        for key, value in (row.get("usage_status_counts") or {}).items():
            usage_counts[str(key)] = usage_counts.get(str(key), 0) + int(value or 0)
        for key, value in (row.get("cost_status_counts") or {}).items():
            cost_counts[str(key)] = cost_counts.get(str(key), 0) + int(value or 0)
    other_cost_available = any(row.get("total_cost_usd") is not None for row in rest)
    other = {
        "provider": "mixed",
        "model": "other",
        "call_count": sum(int(row.get("call_count") or 0) for row in rest),
        "prompt_tokens": sum(int(row.get("prompt_tokens") or 0) for row in rest),
        "completion_tokens": sum(int(row.get("completion_tokens") or 0) for row in rest),
        "total_tokens": sum(int(row.get("total_tokens") or 0) for row in rest),
        "total_cost_usd": f"{sum(float(row.get('total_cost_usd') or 0) for row in rest if row.get('total_cost_usd') is not None):.10f}" if other_cost_available else None,
        "usage_status": _origin.ResearchAssistantService._llm_usage_rollup_status(usage_counts),
        "cost_status": _origin.ResearchAssistantService._llm_usage_rollup_status(cost_counts),
        "usage_status_counts": usage_counts,
        "cost_status_counts": cost_counts,
    }
    kept_models = {str(row.get("model") or "unknown") for row in kept}
    return [*kept, other], kept_models


def _impl_ResearchAssistantService___compact_llm_usage_time_series(_origin, /, time_series, kept_models, granularity):
    grouped: dict[tuple[str, str], list[dict[str, _origin.Any]]] = {}
    for bucket in time_series:
        model = str(bucket.get("model") or "unknown")
        bucket_start = str(bucket.get("bucket_start") or "")
        grouped.setdefault((bucket_start, model if model in kept_models else "other"), []).append(bucket)
    compacted: list[dict[str, _origin.Any]] = []
    for (bucket_start, model), rows in sorted(grouped.items(), key=lambda item: item[0]):
        usage_counts = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
        cost_counts = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
        for row in rows:
            for key, value in (row.get("usage_status_counts") or {}).items():
                usage_counts[str(key)] = usage_counts.get(str(key), 0) + int(value or 0)
            for key, value in (row.get("cost_status_counts") or {}).items():
                cost_counts[str(key)] = cost_counts.get(str(key), 0) + int(value or 0)
        bucket_start_dt = _origin.datetime.fromisoformat(bucket_start)
        cost_available = any(row.get("total_cost_usd") is not None for row in rows)
        providers = {str(row.get("provider") or "unknown") for row in rows}
        compacted.append(
            {
                "bucket_start": bucket_start,
                "bucket_end": (bucket_start_dt + (_origin.timedelta(hours=1) if granularity == "hour" else _origin.timedelta(days=1))).isoformat(),
                "provider": rows[0].get("provider") if model != "other" and len(providers) == 1 else "mixed",
                "model": model,
                "call_count": sum(int(row.get("call_count") or 0) for row in rows),
                "prompt_tokens": sum(int(row.get("prompt_tokens") or 0) for row in rows),
                "completion_tokens": sum(int(row.get("completion_tokens") or 0) for row in rows),
                "total_tokens": sum(int(row.get("total_tokens") or 0) for row in rows),
                "total_cost_usd": f"{sum(float(row.get('total_cost_usd') or 0) for row in rows if row.get('total_cost_usd') is not None):.10f}" if cost_available else None,
                "usage_status": _origin.ResearchAssistantService._llm_usage_rollup_status(usage_counts),
                "cost_status": _origin.ResearchAssistantService._llm_usage_rollup_status(cost_counts),
                "usage_status_counts": usage_counts,
                "cost_status_counts": cost_counts,
            }
        )
    return compacted


def _impl_ResearchAssistantService___llm_usage_status_counts(_origin, /, events, field):
    counts = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
    for event in events:
        status = str(event.get(field) or "unavailable")
        counts[status] = counts.get(status, 0) + 1
    return counts


def _impl_ResearchAssistantService___llm_usage_status_breakdown_from_report(_origin, /, time_series, events):
    usage = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
    cost = {"recorded": 0, "estimated": 0, "unavailable": 0, "failed": 0}
    used_bucket_counts = False
    for bucket in time_series:
        usage_counts = bucket.get("usage_status_counts")
        cost_counts = bucket.get("cost_status_counts")
        if isinstance(usage_counts, dict):
            used_bucket_counts = True
            for key, value in usage_counts.items():
                usage[str(key)] = usage.get(str(key), 0) + int(value or 0)
        if isinstance(cost_counts, dict):
            used_bucket_counts = True
            for key, value in cost_counts.items():
                cost[str(key)] = cost.get(str(key), 0) + int(value or 0)
    if used_bucket_counts:
        return {"usage": usage, "cost": cost}
    for event in events:
        usage_status = str(event.get("usage_status") or "unavailable")
        cost_status = str(event.get("cost_status") or "unavailable")
        usage[usage_status] = usage.get(usage_status, 0) + 1
        cost[cost_status] = cost.get(cost_status, 0) + 1
    return {"usage": usage, "cost": cost}


def _impl_ResearchAssistantService___llm_usage_rollup_status(_origin, /, counts):
    present = {key for key, value in counts.items() if int(value or 0) > 0}
    if not present:
        return "unavailable"
    if len(present) == 1:
        return next(iter(present))
    return "mixed"


def _impl_ResearchAssistantService___llm_usage_summary_from_events(_origin, /, events):
    totals = {
        "call_count": len(events),
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
        "reasoning_tokens": 0,
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": 0,
        "estimated_usage_event_count": 0,
        "unavailable_usage_event_count": 0,
        "unavailable_cost_event_count": 0,
        "failed_cost_event_count": 0,
        "total_cost_usd": 0.0,
        "currency": "USD",
        "usage_status": "recorded" if events else "unavailable",
        "cost_status": "recorded" if events else "unavailable",
        "cost_reason_code": None,
    }
    cost_available = False
    for event in events:
        for key in ("prompt_tokens", "completion_tokens", "total_tokens", "reasoning_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"):
            totals[key] += int(event.get(key) or 0)
        if event.get("prompt_tokens_estimated") or event.get("completion_tokens_estimated") or event.get("usage_status") == "estimated":
            totals["estimated_usage_event_count"] += 1
        if event.get("usage_status") in {"unavailable", "failed"}:
            totals["unavailable_usage_event_count"] += 1
        if event.get("cost_status") == "unavailable":
            totals["unavailable_cost_event_count"] += 1
            totals["cost_reason_code"] = totals["cost_reason_code"] or event.get("cost_reason_code")
        if event.get("cost_status") == "failed":
            totals["failed_cost_event_count"] += 1
            totals["cost_reason_code"] = totals["cost_reason_code"] or event.get("cost_reason_code")
        if event.get("total_cost_usd") is not None:
            cost_available = True
            totals["total_cost_usd"] += float(event.get("total_cost_usd") or 0)
    if totals["unavailable_usage_event_count"]:
        totals["usage_status"] = "unavailable"
    elif totals["estimated_usage_event_count"]:
        totals["usage_status"] = "estimated"
    if totals["failed_cost_event_count"]:
        totals["cost_status"] = "failed"
    elif totals["unavailable_cost_event_count"]:
        totals["cost_status"] = "unavailable"
    elif not cost_available:
        totals["cost_status"] = "unavailable"
    totals["total_cost_usd"] = f"{totals['total_cost_usd']:.10f}" if cost_available else None
    return totals


def _impl_ResearchAssistantService___conversation_title(_origin, /, message):
    return (message.strip().replace("\n", " ")[:48] or "新的对话")


def _impl_ResearchAssistantService___public_conversation(_origin, /, conversation):
    if not isinstance(conversation, dict):
        return None
    return {
        "conversation_id": conversation.get("conversation_id"),
        "user_id": conversation.get("user_id"),
        "title": conversation.get("title"),
        "status": conversation.get("status"),
        "created_at": conversation.get("created_at"),
        "updated_at": conversation.get("updated_at"),
    }


def _impl_ResearchAssistantService___public_conversation_message(_origin, /, message):
    content_json = message.get("content_json") if isinstance(message.get("content_json"), dict) else {}
    public: dict[str, _origin.Any] = {
        "message_id": message.get("message_id"),
        "conversation_id": message.get("conversation_id"),
        "role": message.get("role"),
        "content_text": message.get("content_text"),
        "task_id": message.get("task_id"),
        "prompt_bundle_id": message.get("prompt_bundle_id"),
        "trace_id": message.get("trace_id"),
        "is_visible": message.get("is_visible"),
        "created_at": message.get("created_at"),
        "updated_at": message.get("updated_at"),
    }
    if message.get("role") == "assistant":
        public["content_json"] = {
            "audit_summary": content_json.get("audit_summary") if isinstance(content_json.get("audit_summary"), dict) else {},
            "decision_request": content_json.get("decision_request") if isinstance(content_json.get("decision_request"), dict) else None,
        }
    else:
        public["content_json"] = {
            "phase": content_json.get("phase"),
            "dialogue_intent": content_json.get("dialogue_intent"),
            "dialogue_mode": content_json.get("dialogue_mode"),
        }
    return public


def _impl_ResearchAssistantService___public_task(_origin, /, task):
    if not isinstance(task, dict):
        return None
    return {
        "task_id": task.get("task_id"),
        "task_type": task.get("task_type"),
        "title": task.get("title"),
        "status": task.get("status"),
        "risk_level": task.get("risk_level"),
        "created_by": task.get("created_by"),
        "created_at": task.get("created_at"),
        "updated_at": task.get("updated_at"),
        "completed_at": task.get("completed_at"),
    }


def _impl_ResearchAssistantService___public_task_events(_origin, /, events):
    return [
        {
            "event_id": event.get("event_id"),
            "task_id": event.get("task_id"),
            "event_type": event.get("event_type"),
            "severity": event.get("severity"),
            "message": event.get("message"),
            "created_at": event.get("created_at"),
        }
        for event in events
        if isinstance(event, dict)
    ]


def _impl_ResearchAssistantService___public_chat_cards(_origin, /, cls, cards, *, developer_diagnostics):
    public_keys = {
        "intent_type",
        "dialogue_mode",
        "mode_decision",
        "status_rail",
        "capability_summary",
        "safety",
        "main_reply_policy",
        "ui_display",
        "context_health",
        "local_data_management",
        "local_data_phases",
        "decision_request",
        "approval_confirmation",
    }
    if developer_diagnostics:
        public_keys.update(
            {
                "action_proposals",
                "capability_cards",
                "missing_capability_keys",
                "mcp_route_decision",
                "runtime_mcp_catalog",
                "plan_card",
                "clarification_card",
                "runtime_code",
                "mcp_summary_result",
                "mcp_result_cards",
                "mcp_tool_event",
                "mcp_execution_result",
                "skill_reuse_result",
                "react_grounding",
                "tool_errors",
                "error_card",
                "mcp_preflight_result",
            }
        )
    elif isinstance(cards.get("mcp_execution_result"), dict):
        execution = cards["mcp_execution_result"]
        if execution.get("status") in {"failed", "blocked", "rejected"} or execution.get("error"):
            public_keys.add("mcp_execution_result")
    elif cards.get("error_card"):
        public_keys.add("error_card")
    public = {key: value for key, value in cards.items() if key in public_keys}
    ui_display = dict(public.get("ui_display") if isinstance(public.get("ui_display"), dict) else {})
    ui_display["developer_diagnostics"] = bool(developer_diagnostics)
    public["ui_display"] = ui_display
    if isinstance(public.get("mcp_summary_result"), dict):
        public["mcp_summary_result"] = cls._compact_chat_mcp_summary_result(public["mcp_summary_result"])
    if isinstance(public.get("mcp_result_cards"), list):
        public["mcp_result_cards"] = public["mcp_result_cards"][:3]
    if isinstance(public.get("mcp_execution_result"), dict):
        execution = dict(public["mcp_execution_result"])
        if isinstance(execution.get("human_cards"), list):
            execution["human_cards"] = execution["human_cards"][:3]
        public["mcp_execution_result"] = execution
    return public


def _impl_ResearchAssistantService___compact_chat_mcp_summary_result(_origin, /, summary):
    compact = dict(summary)
    items = compact.get("items") if isinstance(compact.get("items"), list) else []
    compact["items"] = items[:3]
    compact["items_truncated"] = max(0, len(items) - len(compact["items"]))
    if isinstance(compact.get("artifact_refs"), list):
        compact["artifact_refs"] = compact["artifact_refs"][:3]
    return compact


def _impl_ResearchAssistantService___public_prompt_bundle(_origin, /, bundle):
    selection_trace = bundle.get("selection_trace_json") if isinstance(bundle.get("selection_trace_json"), dict) else {}
    return {
        "prompt_bundle_id": bundle["prompt_bundle_id"],
        "phase": bundle["phase"],
        "checksum": bundle["checksum"],
        "activation_id": bundle.get("activation_id"),
        "node_count": len(bundle.get("node_refs") or []),
        "selected_prompt_keys": [str(item.get("prompt_key")) for item in bundle.get("node_refs", []) if isinstance(item, dict)],
        "selection_trace_json": {
            "algorithm": selection_trace.get("algorithm"),
            "dialogue_intent": selection_trace.get("dialogue_intent"),
            "dialogue_mode": selection_trace.get("dialogue_mode"),
            "phase": selection_trace.get("phase"),
        },
    }


def _impl_ResearchAssistantService___context_pack_evidence_manifest(_origin, /, context_pack):
    pack_json = context_pack.get("pack_json") if isinstance(context_pack.get("pack_json"), dict) else {}
    memory_route = pack_json.get("memory_route") if isinstance(pack_json.get("memory_route"), dict) else {}
    graph_context = pack_json.get("graph_context") if isinstance(pack_json.get("graph_context"), dict) else {}
    memory_items = pack_json.get("memory_items") if isinstance(pack_json.get("memory_items"), list) else []
    compact_memories: list[dict[str, _origin.Any]] = []
    for item in memory_items[:12]:
        if not isinstance(item, dict):
            continue
        compact_memories.append(
            {
                "memory_id": item.get("memory_id"),
                "memory_type": item.get("memory_type"),
                "tree_path": item.get("tree_path"),
                "scope": item.get("scope"),
                "resident": bool(item.get("resident")),
                "route_reason": item.get("route_reason"),
                "content_text": str(item.get("content_text") or "")[:280],
                "evidence_refs": list(item.get("evidence_refs") or [])[:4],
            }
        )
    relation_refs = graph_context.get("relation_refs") if isinstance(graph_context.get("relation_refs"), list) else []
    compact_relations: list[dict[str, _origin.Any]] = []
    for item in relation_refs[:12]:
        if not isinstance(item, dict):
            continue
        compact_relations.append(
            {
                "relation_id": item.get("relation_id"),
                "relation_type": item.get("relation_type"),
                "source_entity_key": item.get("source_entity_key"),
                "target_entity_key": item.get("target_entity_key"),
                "neighbor_entity_key": item.get("neighbor_entity_key"),
                "neighbor_summary": item.get("neighbor_summary"),
                "evidence_refs": list(item.get("evidence_refs") or [])[:4],
            }
        )
    graph_sources = ["graph_context"] if compact_relations else []
    graph_as_of = "LIVE" if compact_relations else None
    return {
        "memory_route": {
            "route_reason": memory_route.get("route_reason"),
            "matched_branches": list(memory_route.get("matched_branches") or [])[:12],
        },
        "memory_items": compact_memories,
        "graph_context": {
            "route_reason": graph_context.get("route_reason"),
            "source": graph_sources[0] if graph_sources else None,
            "source_refs": graph_sources,
            "as_of": graph_as_of,
            "seed_entity_keys": list(graph_context.get("seed_entity_keys") or [])[:12],
            "neighbor_entity_keys": list(graph_context.get("neighbor_entity_keys") or [])[:12],
            "relation_refs": compact_relations,
        },
    }


def _impl_ResearchAssistantService___graph_context_tool_result(_origin, /, graph_context):
    relation_refs = graph_context.get("relation_refs") if isinstance(graph_context.get("relation_refs"), list) else []
    if not relation_refs:
        return None
    payload = {
        "response_mode": "graph_context",
        "source": _origin.GRAPH_CONTEXT_SOURCE,
        "source_refs": [_origin.GRAPH_CONTEXT_SOURCE],
        "as_of": _origin.GRAPH_CONTEXT_AS_OF,
        "graph_context": {
            "seed_entity_keys": list(graph_context.get("seed_entity_keys") or [])[:12],
            "neighbor_entity_keys": list(graph_context.get("neighbor_entity_keys") or [])[:12],
            "relation_refs": relation_refs[:12],
        },
    }
    return _origin.McpToolResult(
        server_key="research-assistant",
        tool_name="graph_context",
        status="succeeded",
        payload_json=payload,
        source_refs=[_origin.GRAPH_CONTEXT_SOURCE],
        as_of=_origin.GRAPH_CONTEXT_AS_OF,
        summary=f"{len(relation_refs)} graph_context relations available for synthesis",
        executed=True,
        stable_call_id="graph_context",
    )


def _impl_ResearchAssistantService___react_grounding_card(_origin, /, react_result):
    tool_errors: list[dict[str, _origin.Any]] = []
    tool_results = list(getattr(react_result, "tool_results", []) or [])
    executed_tools: list[dict[str, _origin.Any]] = []
    seen_executed: set[tuple[str, str]] = set()
    for index, result in enumerate(tool_results):
        if bool(getattr(result, "executed", False)) and str(getattr(result, "status", "")) in {"succeeded", "success", "ok"}:
            executed_key = (str(getattr(result, "server_key", "")), str(getattr(result, "tool_name", "")))
            if executed_key[0] and executed_key[1] and executed_key not in seen_executed:
                seen_executed.add(executed_key)
                executed_tools.append(
                    {
                        "server_key": executed_key[0],
                        "tool_name": executed_key[1],
                        "status": str(getattr(result, "status", "")),
                        "side_effect_level": str(getattr(result, "side_effect_level", "read_only") or "read_only"),
                    }
                )
        error = result.error_json if isinstance(result.error_json, dict) else {}
        reason_code = str(error.get("reason_code") or error.get("code") or result.blocked_reason or "")
        if result.status in {"failed", "rejected"} and reason_code in _origin.ResearchAssistantService.PROGRAM_ERROR_REASON_CODES:
            later_success = any(
                bool(getattr(item, "executed", False))
                and str(getattr(item, "status", "")) in {"succeeded", "success", "ok"}
                for item in tool_results[index + 1 :]
            )
            terminal_program_error = not (later_success and error.get("recoverable_catalog_rejection"))
            item = dict(error)
            item.setdefault("reason_code", reason_code)
            item.setdefault("server_key", result.server_key)
            item.setdefault("tool_name", result.tool_name)
            item.setdefault("message", result.summary)
            item.setdefault("side_effect_level", str(getattr(result, "side_effect_level", "read_only") or "read_only"))
            item["terminal_program_error"] = terminal_program_error
            if not terminal_program_error:
                item["diagnostic_only"] = True
            tool_errors.append(item)
    return {
        "schema_version": "research_assistant_react_grounding_v1",
        "iterations": react_result.iterations,
        "tool_call_count": len(react_result.tool_calls),
        "tool_result_count": len(react_result.tool_results),
        "stopped_reason": react_result.stopped_reason,
        "executed_tools": executed_tools,
        "tool_errors": tool_errors,
        "evidence_guard": {
            "allowed": react_result.evidence_guard.allowed,
            "reason": react_result.evidence_guard.reason,
            "source_count": react_result.evidence_guard.source_count,
            "as_of_count": react_result.evidence_guard.as_of_count,
        },
    }


def _impl_ResearchAssistantService___is_business_synthesis_summary(_origin, /, summary):
    if not isinstance(summary, dict):
        return False
    if str(summary.get("response_mode") or "") in _origin.BUSINESS_SYNTHESIS_RESPONSE_MODES:
        return True
    return bool(summary.get("local_data_daily_status"))


def _impl_ResearchAssistantService___contains_agentic_template_marker(_origin, /, text):
    lowered = text.lower()
    return any(marker and marker.lower() in lowered for marker in _origin.AGENTIC_SYNTHESIS_FORBIDDEN_MARKERS)


def _impl_ResearchAssistantService___business_synthesis_failure_text(_origin, /, text):
    if _origin.ResearchAssistantService._is_insufficient_evidence_text(text):
        return text
    return "Insufficient evidence: business reply synthesis did not pass grounding guard."


def _impl_ResearchAssistantService___react_has_grounded_business_tool_execution(_origin, /, react_active, react_card, react_guard):
    if (
        not react_active
        or react_guard.get("allowed") is not True
    ):
        return False
    guard_reason = str(react_guard.get("reason") or "")
    if not (
        guard_reason in {"ok", "read_only_partial_evidence_degraded"}
        or guard_reason.startswith("guard_disabled")
        or guard_reason.startswith("annotated:")
    ):
        return False
    executed_tools = react_card.get("executed_tools") if isinstance(react_card.get("executed_tools"), list) else []
    for item in executed_tools:
        if not isinstance(item, dict):
            continue
        server_key = str(item.get("server_key") or "")
        tool_name = str(item.get("tool_name") or "")
        side_effect = str(item.get("side_effect_level") or "read_only")
        if not server_key or not tool_name:
            continue
        if server_key == "research-assistant":
            continue
        if side_effect == "read_only":
            return True
    return False


def _impl_ResearchAssistantService___strip_mcp_business_forbidden_marker_tokens(_origin, /, text):
    cleaned = text
    for marker in sorted(_origin.MCP_BUSINESS_REPLY_FORBIDDEN_MARKERS, key=len, reverse=True):
        if marker:
            cleaned = _origin.re.sub(_origin.re.escape(marker), "", cleaned, flags=_origin.re.IGNORECASE)
    return cleaned


def _impl_ResearchAssistantService___mcp_business_text_signal_count(_origin, /, text):
    return len(_origin.re.findall(r"[A-Za-z0-9\u4e00-\u9fff]", text))


def _impl_ResearchAssistantService___mcp_business_line_has_substantive_residue(_origin, /, line):
    if not _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(line):
        return True
    stripped = _origin.ResearchAssistantService._strip_mcp_business_forbidden_marker_tokens(line)
    stripped_count = _origin.ResearchAssistantService._mcp_business_text_signal_count(stripped)
    return stripped_count > 0


def _impl_ResearchAssistantService___clean_mcp_business_forbidden_markers(_origin, /, text):
    replacements = {
        "Evidence: source=": "证据来源：",
        "server_key=": "服务：",
        "tool_name=": "工具：",
        "source=": "来源：",
        "as_of=": "截至：",
        "server_key": "服务",
        "tool_name": "工具",
        "selected_tool": "已选工具",
        "detail_tool": "详情工具",
        "detail tool": "详情工具",
        "raw_payload": "原始数据",
        "omitted_sections": "省略的内部字段",
        "mcp_summary_result": "工具摘要",
        "mcp_execution_result": "工具执行结果",
        "response_mode": "回复模式",
        "summary_envelope": "摘要信封",
        "summary_adapter": "摘要适配器",
        "research_assistant_catalog_summary_adapter": "目录摘要适配器",
        "mcp_tool_event": "工具事件",
        "mcp route": "工具路由",
        "Route decision": "路由判断",
        "route decision": "路由判断",
        "artifact_ref": "产物引用",
        "payload budget": "载荷预算",
        "transport": "传输通道",
        "summary-first": "摘要优先",
        "summary_first": "摘要优先",
        "我只展示概要": "仅展示概要",
    }
    kept_lines: list[str] = []
    for line in text.splitlines():
        if not _origin.ResearchAssistantService._mcp_business_line_has_substantive_residue(line):
            continue
        cleaned_line = line
        for marker, replacement in sorted(replacements.items(), key=lambda item: len(item[0]), reverse=True):
            cleaned_line = _origin.re.sub(_origin.re.escape(marker), replacement, cleaned_line, flags=_origin.re.IGNORECASE)
        cleaned_line = _origin.re.sub(r"[ \t]{2,}", " ", cleaned_line).strip(" \t:：,，;；")
        if cleaned_line:
            kept_lines.append(cleaned_line)
    cleaned = "\n".join(kept_lines).strip()
    if _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(cleaned):
        cleaned = _origin.ResearchAssistantService._strip_mcp_business_forbidden_marker_tokens(cleaned)
        cleaned = _origin.re.sub(r"[ \t]{2,}", " ", cleaned).strip(" \t:：,，;；")
    return cleaned


def _impl_ResearchAssistantService___mcp_business_cleaned_text_has_substance(_origin, /, text, *, original_text):
    if _origin.ResearchAssistantService._mcp_business_text_signal_count(text) < 12:
        return False
    if not original_text or not _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(original_text):
        return True
    stripped_original = _origin.ResearchAssistantService._strip_mcp_business_forbidden_marker_tokens(original_text)
    raw_count = max(_origin.ResearchAssistantService._mcp_business_text_signal_count(original_text), 1)
    stripped_count = _origin.ResearchAssistantService._mcp_business_text_signal_count(stripped_original)
    return stripped_count >= 12 and (stripped_count / raw_count) >= 0.45


def _impl_ResearchAssistantService___mcp_result_source_refs(_origin, /, summary_result, tool_event):
    source = summary_result.get("source") or tool_event.get("transport") or tool_event.get("tool_event_id") or "mcp_tool_event"
    refs = [str(source)] if source else []
    source_refs = summary_result.get("source_refs") if isinstance(summary_result.get("source_refs"), list) else []
    for item in source_refs:
        ref = str(item)
        if ref and ref not in refs:
            refs.append(ref)
    evidence_sources = summary_result.get("evidence_sources") if isinstance(summary_result.get("evidence_sources"), list) else []
    for item in evidence_sources:
        ref = str(item)
        if ref and ref not in refs:
            refs.append(ref)
    return refs


def _impl_ResearchAssistantService___compact_mcp_summary_for_cards(_origin, /, summary_result):
    items = summary_result.get("items") if isinstance(summary_result.get("items"), list) else []
    return {
        "source": summary_result.get("source"),
        "domain": summary_result.get("domain"),
        "total": summary_result.get("total"),
        "returned_count": len(items),
        "limit": summary_result.get("limit"),
        "offset": summary_result.get("offset"),
        "summary_first": summary_result.get("summary_first"),
        "response_mode": summary_result.get("response_mode"),
        "detail_tool": summary_result.get("detail_tool"),
        "detail_args_hint": summary_result.get("detail_args_hint") if isinstance(summary_result.get("detail_args_hint"), dict) else {},
        "artifact_ref_count": len(summary_result.get("artifact_refs") or []),
        "omitted_sections": list(summary_result.get("omitted_sections") or []),
    }


def _impl_ResearchAssistantService___mcp_executed_status_rail(_origin, /):
    return [
        {"label": "接收任务", "status": "done"},
        {"label": "理解意图", "status": "done"},
        {"label": "MCP 路由", "status": "done"},
        {"label": "MCP 预检", "status": "done"},
        {"label": "只读执行", "status": "done"},
        {"label": "详情按需展开", "status": "idle"},
    ]


def _impl_ResearchAssistantService___dialogue_card_template(_origin, /, dialogue_intent, intent_config):
    templates = intent_config.get("card_templates") if isinstance(intent_config, dict) else {}
    if not isinstance(templates, dict):
        return {}
    template = templates.get(dialogue_intent.value) or templates.get(_origin.DialogueIntent.GENERAL_CHAT.value) or {}
    return dict(template) if isinstance(template, dict) else {}


def _impl_ResearchAssistantService___capability_cards(_origin, /, capabilities, capability_keys):
    return [
        {
            "capability_key": str(item.get("capability_key")),
            "title": str(item.get("title") or item.get("capability_key")),
            "risk": str(item.get("risk_level") or "medium"),
            "side_effect": str(item.get("side_effect_level") or "read_only"),
            "status": "available",
            "required_confirmations": item.get("required_confirmations") or [],
        }
        for item in capabilities
        if str(item.get("capability_key")) in capability_keys
    ]


def _impl_ResearchAssistantService___status_rail(_origin, /, mode, intent_config):
    rails = intent_config.get("status_rails") if isinstance(intent_config, dict) else {}
    if not isinstance(rails, dict):
        return []
    selected = rails.get(mode) or rails.get("answered") or []
    if not isinstance(selected, list):
        return []
    return [
        {"label": str(item.get("label") or ""), "status": str(item.get("status") or "idle")}
        for item in selected
        if isinstance(item, dict)
    ]


def _impl_ResearchAssistantService___render_mcp_execution_reply(_origin, /, execution, summary):
    return _origin.ResearchAssistantService._render_generic_mcp_business_reply(execution, summary)


def _impl_ResearchAssistantService___render_semantic_clarification_reply(_origin, /, route, cards):
    clarification = cards.get("clarification_card") if isinstance(cards.get("clarification_card"), dict) else {}
    questions = clarification.get("questions") if isinstance(clarification.get("questions"), list) else route.get("clarification_questions")
    clean_questions = [str(item).strip() for item in (questions or []) if str(item).strip()]
    if not clean_questions:
        clean_questions = ["你希望按哪个指标比较：收益、Sharpe/IR、稳定性，还是最新状态？"]
    lines = [
        "这个问题需要先确认比较口径，我不会直接按默认状态列表或健康检查来回答。",
        "请先确认：" + clean_questions[0],
    ]
    if len(clean_questions) > 1:
        lines.extend(f"- {question}" for question in clean_questions[1:3])
    reason = str(route.get("reason") or "").strip()
    if reason:
        lines.append(f"原因：{reason}")
    return "\n".join(lines)


def _impl_ResearchAssistantService___humanize_business_identifier(_origin, /, value):
    raw = value.strip().strip("/")
    if "/" in raw:
        raw = raw.split("/")[-1]
    words = [part for part in raw.replace("-", "_").split("_") if part]
    acronyms = {"api", "bug", "ic", "mcp", "qe", "rankic", "url"}
    rendered = [word.upper() if word.lower() in acronyms else word for word in words]
    return " ".join(rendered) if rendered else "\u4e1a\u52a1\u67e5\u8be2"


def _impl_ResearchAssistantService___business_label_for_domain(_origin, /, domain, route):
    if domain:
        return _origin.ResearchAssistantService._humanize_business_identifier(domain)
    return _origin.ResearchAssistantService._humanize_business_identifier(route)


def _impl_ResearchAssistantService___friendly_field_label(_origin, /, key):
    labels = {
        "title": "\u540d\u79f0",
        "item_type": "\u7c7b\u578b",
        "risk_level": "\u98ce\u9669",
        "side_effect_level": "\u6267\u884c\u8fb9\u754c",
        "requires_approval": "\u9700\u5ba1\u6279",
        "status": "\u72b6\u6001",
        "summary": "\u6982\u8981",
        "query": "\u68c0\u7d22\u8bcd",
        "result_type": "\u7c7b\u578b",
        "url": "\u94fe\u63a5",
        "safety_boundary": "\u5b89\u5168\u8fb9\u754c",
        "requested_args": "\u6761\u4ef6",
        "next_action": "\u4e0b\u4e00\u6b65",
    }
    return labels.get(key, _origin.ResearchAssistantService._humanize_business_identifier(key))


def _impl_ResearchAssistantService___render_generic_business_item(_origin, /, item, *, max_fields):
    hidden = {
        "server_key",
        "tool_name",
        "item_type",
        "risk_level",
        "side_effect_level",
        "requires_approval",
        "summary_first_contract",
        "detail_ref",
        "detail_tool",
        "detail_args_hint",
        "source",
        "provider",
        "as_of",
        "evidence_ref",
        "evidence_policy",
        "artifact_refs",
        "omitted_sections",
        "pagination",
    }

    def visible_value(value: _origin.Any) -> str:
        if value in (None, "", []):
            return ""
        if isinstance(value, dict):
            parts = []
            for nested_key, nested_value in value.items():
                nested_key_text = str(nested_key)
                if nested_key_text in hidden or _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(nested_key_text):
                    continue
                nested_rendered = visible_value(nested_value)
                if nested_rendered:
                    parts.append(f"{_origin.ResearchAssistantService._friendly_field_label(nested_key_text)}={nested_rendered}")
                if len(parts) >= max_fields:
                    break
            return "\uff1b".join(parts)
        if isinstance(value, list):
            rendered_items = [visible_value(item) for item in value[:max_fields]]
            return "\uff0c".join(item for item in rendered_items if item)
        text = str(value)
        return "" if _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(text) else text

    title = visible_value(item.get("title") or item.get("summary") or item.get("item_type") or item.get("tool_name")) or "\u8bb0\u5f55"
    preferred = (
        "status",
        "summary",
        "result_type",
        "query",
        "url",
        "requested_args",
        "safety_boundary",
        "next_action",
    )
    bits: list[str] = []
    for key in preferred:
        value = item.get(key)
        if key in hidden or value in (None, "", []):
            continue
        rendered_value = visible_value(value)
        if not rendered_value:
            continue
        bits.append(f"{_origin.ResearchAssistantService._friendly_field_label(key)}={rendered_value}")
        if len(bits) >= max_fields:
            break
    if not bits:
        for key, value in item.items():
            key_text = str(key)
            if key_text in hidden or _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(key_text) or value in (None, "", [], {}):
                continue
            rendered_value = visible_value(value)
            if not rendered_value:
                continue
            bits.append(f"{_origin.ResearchAssistantService._friendly_field_label(key_text)}={rendered_value}")
            if len(bits) >= max_fields:
                break
    return f"{title}\uff1a" + ("\uff1b".join(bits) if bits else "\u6682\u65e0\u53ef\u5c55\u793a\u7684\u5173\u952e\u5b57\u6bb5")


def _impl_ResearchAssistantService___render_generic_mcp_business_reply(_origin, /, execution, summary):
    route = str(execution.get("route") or "")
    items = summary.get("items") if isinstance(summary.get("items"), list) else []
    domain = str(summary.get("domain") or "")
    label = _origin.ResearchAssistantService._business_label_for_domain(domain, route)
    total = summary.get("total")
    total_count = total if isinstance(total, int) else len(items)
    lines = [
        f"\u5df2\u5b8c\u6210{label}\u67e5\u8be2\u3002",
        f"\u6c47\u603b\uff1a\u5171 {total_count} \u9879\uff0c\u672c\u6b21\u5c55\u793a {len(items)} \u9879\u3002",
    ]
    if not items:
        lines.append("\u6682\u65e0\u53ef\u5c55\u793a\u7684\u4e1a\u52a1\u8bb0\u5f55\uff0c\u53ef\u4ee5\u6362\u68c0\u7d22\u6761\u4ef6\u6216\u6307\u5b9a\u5bf9\u8c61 ID \u7ee7\u7eed\u67e5\u770b\u3002")
    else:
        lines.append("\u660e\u7ec6\uff1a")
        for item in items[:20]:
            if isinstance(item, dict):
                lines.append(f"- {_origin.ResearchAssistantService._render_generic_business_item(item)}")
    if len(items) > 20:
        lines.append(f"\u53e6\u6709 {len(items) - 20} \u9879\u672a\u5728\u4e3b\u56de\u590d\u5c55\u5f00\uff0c\u53ef\u7ee7\u7eed\u6309\u6761\u4ef6\u7b5b\u9009\u6216\u6307\u5b9a\u5355\u9879\u67e5\u770b\u3002")
    if domain == "external_research":
        lines.append("\u8fd9\u4e9b\u53ea\u662f\u5916\u90e8\u7814\u7a76\u7ebf\u7d22\uff0c\u672a\u4fdd\u5b58\u4e3a\u8bc1\u636e\uff0c\u4e0d\u7b49\u540c\u4e8e\u6700\u7ec8\u7ed3\u8bba\u3002")
    lines.append("\u672c\u8f6e\u53ea\u8fdb\u884c\u67e5\u8be2/\u6982\u8981\u6574\u7406\uff0c\u672a\u6267\u884c\u5199\u5165\u3001\u63d0\u4ea4\u3001\u8bad\u7ec3\u3001\u56de\u8865\u6216\u664b\u5347\u64cd\u4f5c\u3002")
    return "\n".join(lines)


def _impl_ResearchAssistantService___is_insufficient_evidence_text(_origin, /, text):
    lower = text.lower()
    return "insufficient evidence" in lower or "max tool iterations reached" in lower


def _impl_ResearchAssistantService___contains_mcp_business_forbidden_marker(_origin, /, text):
    lower = text.lower()
    return any(marker.lower() in lower for marker in _origin.MCP_BUSINESS_REPLY_FORBIDDEN_MARKERS)


def _impl_ResearchAssistantService___route_needs_concrete_target_hint(_origin, /, route):
    tool_name = str(route.get("tool_name") or "").lower()
    side_effect = str(route.get("side_effect") or "read_only")
    if side_effect != "read_only":
        return True
    collection_terms = ("list", "search", "overview", "summary", "health", "catalog", "available")
    if any(term in tool_name for term in collection_terms):
        return False
    object_terms = ("get", "detail", "validate", "bind", "plan", "promote", "retire", "deprecate")
    return any(term in tool_name for term in object_terms)


def _impl_ResearchAssistantService___render_mcp_safe_preflight_reply(_origin, /, route_or_execution, preflight):
    route = str(route_or_execution.get("route") or "")
    if not route and route_or_execution.get("server_key") and route_or_execution.get("tool_name"):
        route = f"{route_or_execution.get('server_key')}/{route_or_execution.get('tool_name')}"
    domain = str(route_or_execution.get("domain") or "")
    side_effect = str(route_or_execution.get("side_effect") or route_or_execution.get("status") or "plan_or_preflight")
    label = _origin.ResearchAssistantService._business_label_for_domain(domain, route)
    lines = [
        f"{label}需要先做方案/预检；本轮未执行写入、训练、回补或晋升。",
    ]
    if side_effect in {"approval_required", "preflight_required", "preflight_failed", "confirmed_action"}:
        lines.append("安全边界：需先展示预检结果，并在对话内获得明确确认后才能进入下一步。")
    else:
        lines.append("安全边界：只会生成方案或预检说明，不会直接提交高风险操作。")
    failed_checks = preflight.get("failed_checks") if isinstance(preflight.get("failed_checks"), list) else []
    if failed_checks:
        rendered = "; ".join(
            str(item.get("detail") or item.get("check") or item)
            for item in failed_checks[:3]
            if isinstance(item, dict)
        )
        lines.append(f"预检阻断：{rendered}。")
    approval_id = str(route_or_execution.get("approval_id") or preflight.get("approval_id") or "")
    missing = preflight.get("missing_confirmations") if isinstance(preflight.get("missing_confirmations"), list) else []
    if missing and not approval_id:
        lines.append("需要确认：" + "，".join(str(item) for item in missing[:3]) + "。")
    elif missing:
        lines.append("需要确认：用户在对话内明确批准本次 pending_action。")
    if approval_id:
        lines.append(f"审批 ID：{approval_id}")
        lines.append("如需执行，请直接回复“确认执行/同意/执行”；如不同意，请回复“取消/不执行”。不再需要逐字确认口令。")
    lines.append("下一步：请先补充必要 ID/参数，或明确说“先给预检”、“我确认执行”等边界。")
    return "\n".join(lines)


def _impl_ResearchAssistantService___render_skill_reuse_preflight_reply(_origin, /, skill_reuse):
    skill_key = str(skill_reuse.get("skill_key") or "selected_skill")
    lines = [
        f"已将技能 {skill_key} 转成待审批的复用提案；本轮没有直接执行技能。",
        "安全边界：LLM 只能选择技能并生成 Action Proposal，执行必须由用户确认。",
    ]
    approval_id = str(skill_reuse.get("approval_id") or "")
    if approval_id:
        lines.append(f"审批 ID：{approval_id}")
        lines.append("如需继续，请直接回复“确认执行/同意/执行”；如不同意，请回复“取消/不执行”。不再需要逐字确认口令。")
    else:
        reason_codes = skill_reuse.get("reason_codes") if isinstance(skill_reuse.get("reason_codes"), list) else []
        if reason_codes:
            lines.append("阻断原因：" + "；".join(str(item) for item in reason_codes[:3]))
    return "\n".join(lines)


def _impl_ResearchAssistantService___render_qe_draft_safe_reply(_origin, /, cards):
    plan = cards.get("plan_card") if isinstance(cards.get("plan_card"), dict) else {}
    steps = [str(item) for item in plan.get("steps", []) if str(item)]
    clarification = cards.get("clarification_card") if isinstance(cards.get("clarification_card"), dict) else {}
    questions = [str(item) for item in clarification.get("questions", []) if str(item)]
    lines = [
        "已收到 QE 实验草案需求；本轮只做草案，不执行、物化或启动训练。",
        "本轮只生成方案，不会执行、物化或启动训练。",
        "草案框架：",
    ]
    if steps:
        for step in steps[:5]:
            lines.append(f"- {step}")
    else:
        lines.extend(
            [
                "- 明确实验目标、股票池、时间窗、频率和标签口径。",
                "- 固定 seed、成本假设、数据版本和训练/回测边界。",
                "- 先形成 template draft 与校验项，确认后再进入 preflight。",
            ]
        )
    if questions:
        lines.append("需要你补充的关键参数：" + "；".join(questions[:3]) + "。")
    lines.append("如果你确认目标和约束，我再把它整理成可校验的 QE template 草案。")
    return "\n".join(lines)


def _impl_ResearchAssistantService___render_react_execution_fallback_reply(_origin, /, execution, summary):
    return _origin.ResearchAssistantService._render_mcp_execution_reply(execution, summary)


def _impl_ResearchAssistantService___strip_assistant_tool_choice_markup(_origin, /, text):
    cleaned = _origin.re.sub(r"<assistant_tool_choice\b[^>]*>.*?</assistant_tool_choice>", "", text, flags=_origin.re.IGNORECASE | _origin.re.DOTALL)
    return cleaned.strip()


def _impl_ResearchAssistantService___should_render_mcp_route_reply(_origin, /, route, mode_decision, raw_text):
    if not isinstance(route, dict) or not route.get("server_key") or not route.get("tool_name"):
        return False
    if "<assistant_tool_choice" in raw_text.lower():
        return True
    guarded_intents = {
        _origin.DialogueIntent.VALIDATION_ISSUE_REQUEST,
        _origin.DialogueIntent.FACTOR_LIBRARY_REQUEST,
        _origin.DialogueIntent.FACTOR_METRICS_REQUEST,
        _origin.DialogueIntent.FACTOR_CORRELATION_REQUEST,
        _origin.DialogueIntent.MODEL_REGISTRY_REQUEST,
        _origin.DialogueIntent.STRATEGY_GOVERNANCE_REQUEST,
        _origin.DialogueIntent.EXECUTION_POLICY_REQUEST,
        _origin.DialogueIntent.EXTERNAL_RESEARCH_REQUEST,
        _origin.DialogueIntent.STOCK_ANALYSIS_REQUEST,
        _origin.DialogueIntent.QE_WAREHOUSE_REQUEST,
        _origin.DialogueIntent.RESEARCH_PIPELINE_REQUEST,
    }
    return mode_decision.intent_type in guarded_intents


def _impl_ResearchAssistantService___render_mcp_route_reply(_origin, /, route):
    if not isinstance(route, dict):
        return "\u6211\u8fd8\u9700\u8981\u5148\u786e\u8ba4\u4e1a\u52a1\u57df\u548c\u76ee\u6807\uff0c\u4e0d\u4f1a\u7528\u6a21\u578b\u731c\u6d4b\u4e1a\u52a1\u6570\u636e\u3002"
    server_key = str(route.get("server_key") or "")
    tool_name = str(route.get("tool_name") or "")
    domain = str(route.get("domain") or "")
    side_effect = str(route.get("side_effect") or "read_only")
    label = _origin.ResearchAssistantService._business_label_for_domain(domain, f"{server_key}/{tool_name}")
    lines = [f"\u5df2\u8bc6\u522b\u4e3a{label}\u9700\u6c42\uff0c\u6211\u4f1a\u6309\u8be5\u4e1a\u52a1\u57df\u5904\u7406\u3002"]
    if side_effect == "read_only":
        lines.append("\u8fd9\u662f\u53ea\u8bfb\u67e5\u8be2\uff0c\u4e0b\u4e00\u6b65\u5e94\u76f4\u63a5\u7ed9\u51fa\u4e1a\u52a1\u5217\u8868\u3001\u72b6\u6001\u6c47\u603b\u6216\u5173\u952e\u6307\u6807\u3002")
    elif side_effect == "plan_or_preflight":
        lines.append("\u8fd9\u662f\u65b9\u6848/\u9884\u68c0\u7c7b\u9700\u6c42\uff0c\u53ea\u751f\u6210\u65b9\u6848\u548c\u5b89\u5168\u6821\u9a8c\uff0c\u4e0d\u4f1a\u6267\u884c\u5199\u5165\u6216\u957f\u4efb\u52a1\u3002")
    else:
        lines.append("\u8fd9\u662f\u9700\u786e\u8ba4\u7684\u64cd\u4f5c\uff0c\u5fc5\u987b\u5148\u5c55\u793a\u9884\u68c0\u3001\u786e\u8ba4\u53e3\u4ee4\u548c\u5ba1\u6279\u8fb9\u754c\uff0c\u786e\u8ba4\u524d\u4e0d\u4f1a\u6267\u884c\u3002")
    if _origin.ResearchAssistantService._route_needs_concrete_target_hint(route):
        lines.append("\u5982\u679c\u672a\u6307\u5b9a\u5bf9\u8c61 ID \u6216\u5fc5\u8981\u53c2\u6570\uff0c\u6211\u5e94\u5148\u5217\u51fa\u5019\u9009\u5bf9\u8c61\u6216\u8bf7\u4f60\u8865\u5145\u6761\u4ef6\uff0c\u4e0d\u5bf9\u4e0d\u660e\u786e\u5bf9\u8c61\u505a\u8be6\u60c5\u5224\u65ad\u3001\u53d8\u66f4\u6216\u664b\u5347\u3002")
    return "\n".join(lines)


def _impl_ResearchAssistantService___render_mcp_tool_catalog_reply(_origin, /, catalog):
    lines = [
        "\u53ef\u4ee5\uff0c\u6211\u4f1a\u6309 AIstock \u4e1a\u52a1\u76ee\u6807\u9009\u62e9\u5bf9\u5e94\u4e1a\u52a1\u80fd\u529b\u3002",
        f"\u5f53\u524d\u53ef\u7528\u76ee\u5f55\uff1a{catalog.get('server_count', 0)} \u4e2a\u4e1a\u52a1\u57df\uff0c{catalog.get('tool_count', 0)} \u4e2a\u53ef\u7528\u80fd\u529b\uff0c{catalog.get('capability_count', 0)} \u4e2a\u5df2\u6279\u51c6\u80fd\u529b\u3002",
        "\u4f60\u53ef\u4ee5\u76f4\u63a5\u7528\u81ea\u7136\u8bed\u8a00\u63d0\u9700\u6c42\uff0c\u6211\u5e94\u8be5\u8fd4\u56de\u4e1a\u52a1\u7ed3\u679c\uff0c\u800c\u4e0d\u662f\u8fd0\u884c\u8fc7\u7a0b\u8bf4\u660e\u3002",
    ]
    tools_by_server = catalog.get("tools_by_server") if isinstance(catalog.get("tools_by_server"), dict) else {}
    servers_by_key = catalog.get("servers_by_key") if isinstance(catalog.get("servers_by_key"), dict) else {}
    if tools_by_server:
        lines.append("\u4e1a\u52a1\u5206\u7c7b\u6982\u89c8\uff1a")
        for server_key in sorted(str(key) for key in tools_by_server):
            tools = tools_by_server.get(server_key) or []
            server = servers_by_key.get(server_key) if isinstance(servers_by_key.get(server_key), dict) else {}
            health = server.get("health_json") if isinstance(server.get("health_json"), dict) else {}
            display_name = str(health.get("display_name_zh") or server.get("title") or server_key)
            aliases = health.get("business_aliases_zh") if isinstance(health.get("business_aliases_zh"), list) else []
            alias_text = "\uff08" + "\uff0c".join(str(item) for item in aliases[:3]) + "\uff09" if aliases else ""
            sample = []
            for tool in tools:
                if not isinstance(tool, dict):
                    continue
                raw_tool_name = str(tool.get("tool_name") or "")
                if "artifact_ref" in raw_tool_name.lower():
                    continue
                display = str(tool.get("title") or "").strip() or _origin.ResearchAssistantService._humanize_business_identifier(raw_tool_name)
                if _origin.ResearchAssistantService._contains_mcp_business_forbidden_marker(display):
                    display = _origin.ResearchAssistantService._humanize_business_identifier(raw_tool_name)
                sample.append(display)
            preview_names = []
            for name in sample:
                if name and name not in preview_names:
                    preview_names.append(name)
                if len(preview_names) >= 8:
                    break
            preview = "\uff0c".join(preview_names)
            suffix = f"\uff0c\u5171 {len(sample)} \u4e2a" if len(sample) > 8 else f"\uff0c\u5171 {len(sample)} \u4e2a"
            lines.append(f"- {display_name}{alias_text}\uff1a{preview}{suffix}")
    else:
        lines.append("\u6682\u672a\u8bfb\u5230\u53ef\u7528\u5de5\u5177\u76ee\u5f55\uff0c\u9700\u5148\u5237\u65b0\u80fd\u529b\u76ee\u5f55\u3002")
    lines.append("\u793a\u4f8b\uff1a\u68c0\u67e5\u672c\u5730\u6570\u636e\u540c\u6b65\u3001\u67e5\u770b QE \u6570\u4ed3\u5065\u5eb7\u3001\u641c\u7d22\u56e0\u5b50\u5e93\u3001\u6bd4\u8f83\u6a21\u578b\u8868\u73b0\u3001\u5224\u65ad\u7b56\u7565\u5305\u662f\u5426\u53ef\u8fdb\u5165 Paper v2\u3002")
    return "\n".join(lines)
