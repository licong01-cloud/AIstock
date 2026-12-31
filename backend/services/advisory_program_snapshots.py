"""Frozen advisory projections. Resolve collaborators on the live advisory_program facade."""

from __future__ import annotations

def _impl_normalize_advisory_review_policy(_origin, /, raw, *, target_count):
    if target_count <= 0 or target_count > 100:
        raise _origin.RuntimeConfigInvalidError(
            "advisory target_count must be between 1 and 100", context={"target_count": target_count},
        )
    policy = {
        **_origin.DEFAULT_REVIEW_POLICY,
        "rank_enter_threshold": target_count, "rank_exit_threshold": target_count * 2,
        **dict(raw or {}),
    }
    for key in (
        "rank_enter_threshold", "rank_exit_threshold", "rank_exit_confirm_days", "daily_replacement_budget",
        "stop_loss_bps", "take_profit_bps", "trailing_stop_bps", "time_stop_days",
    ):
        policy[key] = int(policy[key])
        if policy[key] < 0:
            raise _origin.RuntimeConfigInvalidError(
                "advisory review policy values must be non-negative", context={"field": key},
            )
    if policy["rank_enter_threshold"] <= 0 or policy["rank_exit_threshold"] < policy["rank_enter_threshold"]:
        raise _origin.RuntimeConfigInvalidError("rank_exit_threshold must be >= rank_enter_threshold > 0")
    if policy["daily_replacement_budget"] <= 0:
        raise _origin.RuntimeConfigInvalidError("daily_replacement_budget must be positive")
    return policy

def _impl__with_advisory_date_context(_origin, /, runtime_config, *, target_trade_date, selection_as_of_trade_date):
    config = _origin.deepcopy(dict(runtime_config or {}))
    date_context = dict(config.get("advisory_date_context") or {})
    date_context["target_trade_date"] = target_trade_date.isoformat()
    if selection_as_of_trade_date is not None:
        if selection_as_of_trade_date >= target_trade_date:
            raise _origin.RuntimeConfigInvalidError(
                "selection_as_of_trade_date must be before target_trade_date",
                context={
                    "target_trade_date": target_trade_date.isoformat(),
                    "selection_as_of_trade_date": selection_as_of_trade_date.isoformat(),
                },
            )
        config["selection_price_mode"] = _origin.SELECTION_PRICE_MODE_DAILY_DB_ONLY
        date_context["selection_as_of_trade_date"] = selection_as_of_trade_date.isoformat()
        artifact_config = _origin.deepcopy(
            config.get("selection_artifact_config") or config.get("selection_artifact") or {}
        )
        if not isinstance(artifact_config, dict):
            raise _origin.RuntimeConfigInvalidError(
                "advisory review selection_artifact_config must be an object",
                context={"selection_artifact_config_type": type(artifact_config).__name__},
            )
        artifact_config["cutoff_date"] = selection_as_of_trade_date.isoformat()
        artifact_config.setdefault("pit_mode", "PREVIOUS_TRADING_DAY_CLOSE")
        artifact_config["cutoff_policy"] = "FIXED_CUTOFF"
        artifact_config["fixed_cutoff"] = True
        config["selection_artifact_config"] = artifact_config
        if "selection_artifact" in config:
            config["selection_artifact"] = artifact_config

        runtime_profile = _origin.deepcopy(config.get("runtime_profile") or {})
        if not isinstance(runtime_profile, dict):
            raise _origin.RuntimeConfigInvalidError(
                "advisory review runtime_config.runtime_profile must be an object",
                context={"runtime_profile_type": type(runtime_profile).__name__},
            )
        tradability = _origin.deepcopy(runtime_profile.get("tradability") or {})
        if not isinstance(tradability, dict):
            raise _origin.RuntimeConfigInvalidError(
                "advisory review runtime_config.runtime_profile.tradability must be an object",
                context={"tradability_type": type(tradability).__name__},
            )
        # Tomorrow's suspend_d is not available after today's close; the
        # target list is generated from the explicit PIT cutoff and later
        # reviews re-check tradability when data exists.
        tradability["exclude_suspended"] = False
        runtime_profile["tradability"] = tradability
        config["runtime_profile"] = runtime_profile
    config["advisory_date_context"] = date_context
    return config

def _impl__review_runtime_config(_origin, /, program, runtime_config):
    config = _origin.deepcopy(dict(runtime_config or {}))
    config["advisory_recommendation_policy_version"] = program.recommendation_policy_version
    display_top_n = int(config.get("display_top_n") or config.get("top_k") or program.target_count)
    requested_top_k = int(config.get("top_k") or display_top_n)
    top_k = max(requested_top_k, int(program.review_policy["rank_exit_threshold"]), program.target_count)
    runtime_profile = _origin.deepcopy(config.get("runtime_profile") or {})
    if not isinstance(runtime_profile, dict):
        raise _origin.RuntimeConfigInvalidError(
            "advisory review runtime_config.runtime_profile must be an object",
            context={"program_id": program.program_id, "runtime_profile_type": type(runtime_profile).__name__},
        )
    selection_profile = _origin.deepcopy(runtime_profile.get("selection") or {})
    if not isinstance(selection_profile, dict):
        raise _origin.RuntimeConfigInvalidError(
            "advisory review runtime_profile.selection must be an object",
            context={"program_id": program.program_id, "selection_type": type(selection_profile).__name__},
        )
    selection_profile["top_k"] = max(int(selection_profile.get("top_k") or 0), top_k)
    runtime_profile["selection"] = selection_profile
    runtime_profile.setdefault("tradability", {"exclude_suspended": True})
    _origin._advisory_review_selection_defaults(runtime_profile)
    artifact_config = _origin.deepcopy(config.get("selection_artifact_config") or config.get("selection_artifact") or {})
    if not isinstance(artifact_config, dict):
        raise _origin.RuntimeConfigInvalidError(
            "advisory review selection_artifact_config must be an object",
            context={"program_id": program.program_id, "selection_artifact_config_type": type(artifact_config).__name__,},
        )
    artifact_config.setdefault("auto_generate", True)
    artifact_config.setdefault("inference_backend", "wsl")
    artifact_config.setdefault("pit_mode", "PREVIOUS_TRADING_DAY_CLOSE")
    config["top_k"] = top_k
    config["display_top_n"] = display_top_n
    config["st_pit_authoritative"] = bool(config.get("st_pit_authoritative", True))
    config["runtime_profile"] = runtime_profile
    config["selection_artifact_config"] = artifact_config
    return config

def _impl__normalize_universe_selection(_origin, /, value):
    try:
        return _origin.normalize_advisory_universe_selection(value)
    except _origin.AdvisoryUniverseContractError as exc:
        raise _origin.RuntimeConfigInvalidError(str(exc), context={"reason_code": exc.reason_code, **exc.context},) from exc

def _impl__runtime_config_for_binding(_origin, /, self, binding, override, *, manual_review):
    base = _origin.deepcopy(binding.runtime_config_json)
    bound_selection = self._normalize_universe_selection(base.get("universe_selection"))
    requested = _origin.deepcopy(dict(override or {}))
    if "universe_selection" in requested:
        requested_selection = self._normalize_universe_selection(requested.get("universe_selection"))
        if requested_selection != bound_selection:
            raise _origin.RuntimeConfigInvalidError(
                "advisory review universe_selection must match the active binding",
                context={
                    "reason_code": _origin.REASON_ADVISORY_UNIVERSE_BINDING_MISMATCH,
                    "binding_version_id": binding.binding_version_id, "bound_universe_selection": bound_selection,
                    "requested_universe_selection": requested_selection,
                },
            )
    versioned_controls = base.get("selection_controls_version") == _origin.SELECTION_CONTROLS_VERSION
    if manual_review or versioned_controls:
        requested_profile = requested.get("runtime_profile")
        requested = _origin.strip_selection_controls(requested)
        if isinstance(requested_profile, _origin.Mapping) and not versioned_controls:
            bound_profile = base.get("runtime_profile")
            bound_hmm = bound_profile.get("hmm") if isinstance(bound_profile, _origin.Mapping) else None
            requested_hmm = requested_profile.get("hmm")
            if (
                isinstance(bound_hmm, _origin.Mapping) and bound_hmm.get("enabled") is False
                and isinstance(requested_hmm, _origin.Mapping) and "enabled" not in requested_hmm
            ):
                # Legacy reviews may supply metadata for a disabled HMM.
                requested["runtime_profile"]["hmm"] = dict(requested_hmm)
        requested.pop("selection_controls_version", None)
        for package_id in binding.package_ids:
            if not isinstance(requested.get(package_id), _origin.Mapping):
                continue
            package_override = _origin.strip_selection_controls(requested[package_id])
            if manual_review and not versioned_controls and isinstance(package_override.get("runtime_profile"), dict):
                bound_package = base.get(package_id)
                if not isinstance(bound_package, _origin.Mapping) or "runtime_profile" not in bound_package:
                    # A new package-level profile replaces the inherited global profile at selection time.
                    package_profile = _origin.deepcopy(dict(base.get("runtime_profile") or {}))
                    _origin._advisory_review_selection_defaults(package_profile)
                    package_override["runtime_profile"] = _origin._deep_merge_dicts(
                        package_profile, package_override["runtime_profile"]
                    )
            requested[package_id] = package_override
    merged = _origin._deep_merge_dicts(base, requested)
    merged["universe_selection"] = bound_selection
    if versioned_controls:
        _origin._pin_package_selection_controls(merged, binding.package_ids)
    return merged

def _impl__normalize_weights(_origin, /, package_ids, raw):
    values = dict(raw or {package_id: 1.0 for package_id in package_ids})
    if set(values) != set(package_ids):
        raise _origin.RuntimeConfigInvalidError(
            "advisory package_weights must match package_ids exactly",
            context={"package_ids": package_ids, "weight_keys": sorted(values)},
        )
    out: dict[str, float] = {}
    for package_id in package_ids:
        value = _origin._optional_float(values[package_id])
        if value is None or value <= 0:
            raise _origin.RuntimeConfigInvalidError(
                "advisory package weight must be positive", context={"package_id": package_id}
            )
        out[package_id] = value
    return out

def _impl__normalize_review_policy(_origin, /, raw, *, target_count):
    return _origin.normalize_advisory_review_policy(raw, target_count=target_count)

def _impl__normalize_price_basis(_origin, /, value):
    text = str(value or "").strip()
    if text not in _origin.SUPPORTED_PRICE_BASIS:
        raise _origin.RuntimeConfigInvalidError(
            "unsupported advisory price basis",
            context={"price_basis": value, "supported": sorted(_origin.SUPPORTED_PRICE_BASIS)},
        )
    return text

def _impl__leaderboard_key(_origin, /, sort_by):
    desc = {
        "win_rate": "win_rate", "all_episode_win_rate": "win_rate", "avg_return_bps": "avg_return_bps",
        "median_return_bps": "median_return_bps", "entered_episode_count": "entered_episode_count",
    }
    asc = {"enabled_since": "enabled_since", "max_drawdown_bps": "max_drawdown_bps"}
    if sort_by in asc:
        field_name = asc[sort_by]
        return lambda row: (_origin._sort_none_last(row.get(field_name)), row["program_id"])
    field_name = desc.get(sort_by, "win_rate")
    return lambda row: (-_origin._sort_number(row.get(field_name)), row["program_id"])

def _impl_candidates_from_selection_run(_origin, /, run):
    return [
        _origin.AdvisoryCandidate(
            symbol=item.symbol, rank=item.rank, score=item.score, reference_price=item.reference_price,
            signal_close=item.previous_close, next_open_executable=item.selection_entry_price,
            next_close=item.current_price, component_scores=dict(item.component_scores or {}), stock_name=item.stock_name,
            source_run_id=run.run_id, selection_entry_price_time=item.selection_entry_price_time,
            reference_price_trade_date=_origin._candidate_reference_trade_date_from_selection(
                item, run.trade_date, runtime_config=run.runtime_config
            ),
        )
        for item in run.aggregate_results
    ]

def _impl__candidate_reference_trade_date_from_selection(_origin, /, item, fallback, *, runtime_config):
    display = (getattr(item, "component_scores", None) or {}).get("selection_result_display")
    display = display if isinstance(display, dict) else {}
    point_in_time = (runtime_config or {}).get("point_in_time_context")
    point_in_time = point_in_time if isinstance(point_in_time, dict) else {}
    for raw in (
        display.get("reference_price_trade_date"),
        (getattr(item, "component_scores", None) or {}).get("reference_price_trade_date"),
        point_in_time.get("reference_price_trade_date"), point_in_time.get("cutoff_date"),
        getattr(item, "selection_entry_price_time", None), display.get("selection_entry_price_time"),
    ):
        parsed = _origin._date_from_candidate_time(raw)
        if parsed is not None:
            return parsed
    return fallback

def _impl_program_to_dict(_origin, /, program):
    return _origin._json_ready(_origin.asdict(program))

def _impl_episode_to_dict(_origin, /, episode):
    return _origin._json_ready(_origin.asdict(episode))

def _impl_binding_to_dict(_origin, /, binding):
    payload = _origin._json_ready(_origin.asdict(binding))
    try:
        payload["universe_selection"] = _origin.normalize_advisory_universe_selection(
            binding.runtime_config_json.get("universe_selection")
        )
    except _origin.AdvisoryUniverseContractError as exc:
        raise _origin.RuntimeConfigInvalidError(str(exc), context={"reason_code": exc.reason_code, **exc.context},) from exc
    payload["binding_interval_semantics"] = _origin.BINDING_INTERVAL_SEMANTICS
    payload["binding_payload_hash"] = _origin.hashlib.sha256(
        _origin.json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return payload

def _impl_list_version_to_dict(_origin, /, list_version):
    payload = _origin._json_ready(_origin.asdict(list_version))
    context = _origin._list_version_advisory_date_context(list_version)
    payload["target_trade_date"] = context["target_trade_date"] or list_version.trade_date.isoformat()
    payload["selection_as_of_trade_date"] = context["selection_as_of_trade_date"]
    return payload

def _impl_list_item_to_dict(_origin, /, item):
    return _origin._json_ready(_origin.asdict(item))

def _impl_decision_to_dict(_origin, /, decision):
    return _origin._json_ready(_origin.asdict(decision))

def _impl_review_result_to_dict(_origin, /, result):
    return {
        "program": _origin.program_to_dict(result.program), "trade_date": result.trade_date.isoformat(),
        "review_status": result.review_status, "decisions": [_origin.decision_to_dict(row) for row in result.decisions],
        "active_pool": [_origin.episode_to_dict(row) for row in result.active_pool],
        "metrics": _origin._json_ready(result.metrics), "preview": result.preview,
        "binding_version_id": result.binding_version_id, "review_run_id": result.review_run_id,
        "list_version_id": result.list_version_id, "change_summary": _origin._json_ready(result.change_summary),
        "list_items": [_origin.list_item_to_dict(row) for row in result.list_items],
    }

def _impl__list_version_advisory_date_context(_origin, /, list_version):
    summary = dict(list_version.summary_json or {})
    context = dict(summary.get("advisory_date_context") or {})
    target = context.get("target_trade_date") or summary.get("target_trade_date")
    selection_as_of = context.get("selection_as_of_trade_date") or summary.get("selection_as_of_trade_date")
    return {
        "target_trade_date": str(target) if target else None,
        "selection_as_of_trade_date": str(selection_as_of) if selection_as_of else None,
    }

def _impl__candidate_from_mapping(_origin, /, row):
    symbol = str(row.get("symbol") or row.get("code") or "").strip().upper()
    if not symbol:
        raise _origin.RuntimeConfigInvalidError("advisory candidate symbol is required")
    rank = _origin._optional_int(row.get("rank"))
    if rank is None or rank <= 0:
        raise _origin.RuntimeConfigInvalidError(
            "advisory candidate rank must be positive", context={"symbol": symbol, "rank": row.get("rank")}
        )
    return _origin.AdvisoryCandidate(
        symbol=symbol, rank=rank, score=_origin._optional_float(row.get("score")),
        reference_price=_origin._optional_float(row.get("reference_price")),
        signal_close=_origin._optional_float(row.get("signal_close")),
        next_open_executable=_origin._optional_float(row.get("next_open_executable")),
        next_close=_origin._optional_float(row.get("next_close")),
        component_scores=dict(row.get("component_scores") or row.get("fusion_evidence") or {}),
        stock_name=row.get("stock_name"), source_run_id=row.get("source_run_id"),
        selection_entry_price_time=row.get("selection_entry_price_time"),
        reference_price_trade_date=_origin._candidate_reference_trade_date_from_mapping(row),
    )

def _impl__candidate_reference_trade_date_from_mapping(_origin, /, row):
    component_scores = row.get("component_scores") or row.get("fusion_evidence") or {}
    display = component_scores.get("selection_result_display") if isinstance(component_scores, dict) else None
    display = display if isinstance(display, dict) else {}
    for raw in (
        row.get("reference_price_trade_date"), display.get("reference_price_trade_date"),
        component_scores.get("reference_price_trade_date") if isinstance(component_scores, dict) else None,
        row.get("selection_entry_price_time"), display.get("selection_entry_price_time"),
    ):
        parsed = _origin._date_from_candidate_time(raw)
        if parsed is not None:
            return parsed
    return None

def _impl__market_from_mapping(_origin, /, symbol, row, *, trade_date):
    return _origin.AdvisoryMarketMark(
        symbol=str(row.get("symbol") or symbol).strip().upper(),
        trade_date=_origin.date.fromisoformat(str(row["trade_date"])) if row.get("trade_date") else trade_date,
        mark_price=_origin._optional_float(row.get("mark_price") or row.get("current_price")),
        signal_close=_origin._optional_float(row.get("signal_close")),
        next_open_executable=_origin._optional_float(row.get("next_open_executable")),
        next_close=_origin._optional_float(row.get("next_close")), suspended=bool(row.get("suspended", False)),
        price_quality_status=str(row.get("price_quality_status") or "OK"),
    )

def _impl__candidate_evidence(_origin, /, candidate, program):
    payload: dict[str, _origin.Any] = {
        "program_id": program.program_id, "program_version": program.version,
        "review_policy_sha256": program.review_policy_sha256, "price_basis": program.entry_price_basis,
        "package_mode": program.package_mode, "package_ids": program.package_ids,
        "fusion_policy_sha256": program.fusion_policy_sha256,
    }
    if candidate is not None:
        payload.update(
            {
                "symbol": candidate.symbol, "rank": candidate.rank, "score": candidate.score,
                "stock_name": candidate.stock_name, "source_run_id": candidate.source_run_id,
                "selection_entry_price_time": candidate.selection_entry_price_time,
                "reference_price_trade_date": candidate.reference_price_trade_date.isoformat()
                if candidate.reference_price_trade_date
                else None,
                "component_scores": _origin.deepcopy(candidate.component_scores),
            }
        )
    return payload

def _impl__display_stock_name(_origin, /, row):
    for key in ("stock_name", "symbol_name"):
        value = row.get(key)
        if value:
            return str(value)
    metadata = row.get("metadata")
    if isinstance(metadata, dict):
        for key in ("stock_name", "symbol_name"):
            value = metadata.get(key)
            if value:
                return str(value)
    evidence = (
        row.get("evidence_json") or row.get("evidence") or row.get("component_scores_json") or row.get("component_scores")
    )
    if isinstance(evidence, dict):
        for key in ("stock_name", "symbol_name"):
            value = evidence.get(key)
            if value:
                return str(value)
        display = evidence.get("selection_result_display")
        if isinstance(display, dict):
            for key in ("stock_name", "symbol_name"):
                value = display.get(key)
                if value:
                    return str(value)
    return None

def _impl__episode_with_metric_mark(_origin, /, episode, mark, *, program):
    return_bps = (float(mark.mark_price) / episode.entry_price - 1.0) * 10000.0
    runup_bps = return_bps
    drawdown_bps = return_bps
    if mark.max_price is not None and mark.max_price > 0:
        runup_bps = (float(mark.max_price) / episode.entry_price - 1.0) * 10000.0
    if mark.min_price is not None and mark.min_price > 0:
        drawdown_bps = (float(mark.min_price) / episode.entry_price - 1.0) * 10000.0
    exit_reason = _origin._metric_exit_reason(
        return_bps=return_bps, max_runup_bps=max(_origin._coalesce_float(episode.max_runup_bps, runup_bps), runup_bps),
        holding_days=max(int(episode.holding_trading_days or 0), int(mark.observation_count or 0)), program=program,
    )
    return _origin.replace(
        episode, holding_trading_days=max(int(episode.holding_trading_days or 0), int(mark.observation_count or 0)),
        return_bps=return_bps, is_win=return_bps > 0, win_rate_inclusion_status=_origin.WIN_OPEN_MARK,
        max_runup_bps=max(_origin._coalesce_float(episode.max_runup_bps, runup_bps), runup_bps),
        max_drawdown_bps=min(_origin._coalesce_float(episode.max_drawdown_bps, drawdown_bps), drawdown_bps),
        still_active_mark_price=mark.mark_price, price_quality_status="OPEN_MARK_TO_MARKET",
        evidence_json={
            **_origin.deepcopy(episode.evidence_json),
            "open_mark_to_market": {
                "trade_date": mark.trade_date.isoformat(), "mark_price": mark.mark_price,
                "observation_count": mark.observation_count, "metric_exit_reason": exit_reason,
            },
        },
    )

def _impl__metric_exit_reason(_origin, /, *, return_bps, max_runup_bps, holding_days, program):
    policy = program.review_policy
    if int(policy["stop_loss_bps"]) > 0 and return_bps <= -int(policy["stop_loss_bps"]):
        return _origin.EXIT_STOP_LOSS
    if int(policy["time_stop_days"]) > 0 and holding_days >= int(policy["time_stop_days"]):
        return _origin.EXIT_TIME_STOP
    take_bps = int(policy["take_profit_bps"])
    trailing_bps = int(policy["trailing_stop_bps"])
    if take_bps > 0:
        if str(policy.get("take_profit_mode") or "trailing") == "fixed" and return_bps >= take_bps:
            return _origin.EXIT_TAKE_PROFIT
        if max_runup_bps >= take_bps and trailing_bps > 0 and return_bps <= max_runup_bps - trailing_bps:
            return _origin.EXIT_TRAILING_TAKE_PROFIT
    return None

def _impl__not_in_current_topk_candidate(_origin, /, episode, *, rank, trade_date, candidate_count):
    component_scores = {
        **_origin.deepcopy(episode.evidence_json.get("component_scores") or {}),
        "active_holding_review": {
            "reason_code": _origin.REVIEW_REASON_NOT_IN_CURRENT_TOPK, "trade_date": trade_date.isoformat(),
            "candidate_count": candidate_count, "previous_rank": episode.current_rank,
            "previous_score": episode.current_score,
        },
    }
    return _origin.AdvisoryCandidate(
        symbol=episode.symbol, rank=rank, score=episode.current_score,
        reference_price=episode.still_active_mark_price or episode.entry_price, stock_name=episode.stock_name,
        source_run_id=episode.source_run_id, component_scores=component_scores,
    )

def _impl__not_in_current_topk_rank(_origin, /, candidates):
    observed_max_rank = max((row.rank for row in candidates), default=0)
    return observed_max_rank + 1

def _impl__hold_reason(_origin, /, evidence):
    if _origin._candidate_reason_code(evidence) == _origin.REVIEW_REASON_NOT_IN_CURRENT_TOPK:
        return _origin.REVIEW_REASON_NOT_IN_CURRENT_TOPK
    return _origin.EXIT_NONE

def _impl__candidate_reason_code(_origin, /, candidate):
    component_scores = candidate.component_scores if candidate else None
    if not isinstance(component_scores, dict):
        return None
    active_review = component_scores.get("active_holding_review")
    if isinstance(active_review, dict) and active_review.get("reason_code"):
        return str(active_review["reason_code"])
    return None

def _impl__exit_reason(_origin, /, episode, *, evidence, program):
    policy = program.review_policy
    return_bps = episode.return_bps
    if return_bps is None:
        return None
    if int(policy["stop_loss_bps"]) > 0 and return_bps <= -int(policy["stop_loss_bps"]):
        return _origin.EXIT_STOP_LOSS
    if int(policy["time_stop_days"]) > 0 and episode.holding_trading_days >= int(policy["time_stop_days"]):
        return _origin.EXIT_TIME_STOP
    if evidence.rank > int(policy["rank_exit_threshold"]):
        return _origin.EXIT_ALPHA_RANK_DROP
    take_bps = int(policy["take_profit_bps"])
    trailing_bps = int(policy["trailing_stop_bps"])
    if take_bps > 0:
        if str(policy.get("take_profit_mode") or "trailing") == "fixed" and return_bps >= take_bps:
            return _origin.EXIT_TAKE_PROFIT
        if (
            (episode.max_runup_bps or 0) >= take_bps
            and trailing_bps > 0
            and return_bps <= float(episode.max_runup_bps or 0) - trailing_bps
        ):
            return _origin.EXIT_TRAILING_TAKE_PROFIT
    return None

def _impl__li_price(_origin, /, value):
    parsed = _origin._optional_float(value)
    if parsed is None or parsed <= 0:
        return None
    return parsed / _origin.MARKET_PRICE_UNIT_DIVISOR

def _impl__forward_episode_id(_origin, /, *, program_id, target_trade_date, symbol):
    payload = "\x1f".join((program_id, target_trade_date.isoformat(), symbol.strip().upper()))
    return f"advep_{_origin.hashlib.sha256(payload.encode('utf-8')).hexdigest()[:32]}"

def _impl__price_for_basis(_origin, /, mark, candidate, basis):
    if basis == _origin.PRICE_BASIS_NEXT_OPEN:
        values = [getattr(mark, "next_open_executable", None), getattr(candidate, "next_open_executable", None)]
    elif basis == _origin.PRICE_BASIS_SIGNAL_CLOSE:
        values = [
            getattr(mark, "signal_close", None),
            getattr(candidate, "signal_close", None),
            getattr(candidate, "reference_price", None),
            getattr(mark, "mark_price", None),
        ]
    else:
        values = [
            getattr(mark, "next_close", None),
            getattr(candidate, "next_close", None),
            getattr(mark, "mark_price", None),
            getattr(candidate, "reference_price", None),
        ]
    if mark is not None and mark.suspended:
        return None
    for value in values:
        parsed = _origin._optional_float(value)
        if parsed is not None and parsed > 0:
            return parsed
    return None

def _impl__candidate_reference_date(_origin, /, candidate):
    if candidate is None:
        return None
    if candidate.reference_price_trade_date is not None:
        return candidate.reference_price_trade_date
    return _origin._date_from_candidate_time(candidate.selection_entry_price_time)

def _impl__date_from_candidate_time(_origin, /, value):
    if value is None or value == "":
        return None
    if isinstance(value, _origin.date):
        return value
    text = str(value)
    if len(text) >= 10:
        try:
            return _origin.date.fromisoformat(text[:10])
        except ValueError:
            return None
    return None

def _impl__latest_by_episode_id(_origin, /, rows):
    latest: dict[str, _origin.AdvisoryEpisode] = {}
    for row in rows:
        current = latest.get(row.episode_id)
        if current is None or row.updated_at >= current.updated_at:
            latest[row.episode_id] = row
    return sorted(
        latest.values(),
        key=lambda row: (row.status != _origin.EPISODE_STATUS_ACTIVE, row.entry_rank, row.symbol, row.episode_id),
    )

def _impl__selection_mode_for_package_mode(_origin, /, package_mode):
    if package_mode == _origin.PACKAGE_MODE_SINGLE:
        return _origin.SelectionMode.SINGLE_PACKAGE
    if package_mode in {_origin.PACKAGE_MODE_FUSION, _origin.PACKAGE_MODE_WEIGHTED_RANK_FUSION}:
        return _origin.SelectionMode.WEIGHTED_FUSION
    if package_mode == _origin.PACKAGE_MODE_UNION:
        return _origin.SelectionMode.UNION
    if package_mode == _origin.PACKAGE_MODE_INTERSECTION:
        return _origin.SelectionMode.INTERSECTION
    raise _origin.RuntimeConfigInvalidError("unsupported advisory package_mode", context={"package_mode": package_mode})

def _impl__program_with_binding(_origin, /, program, binding):
    return _origin.replace(
        program, package_mode=binding.package_mode, package_ids=list(binding.package_ids),
        package_weights=dict(binding.package_weights), fusion_method=binding.fusion_method,
        package_set_hash=binding.package_set_hash,
        fusion_policy_sha256=binding.fusion_policy_sha256,
    )

def _impl__operation_advice(
    _origin, /, *, action, reason_code, trade_date, price_basis, effective_trade_date, rank, score, entry_price,
    exit_price,
):
    labels = {
        _origin.ACTION_ENTER: "建议进入荐股列表", _origin.ACTION_HOLD: "建议保留在荐股列表", _origin.ACTION_EXIT: "建议退出荐股列表",
        _origin.ACTION_WAITING: "等待数据或可交易性确认",
    }
    price = exit_price if action == _origin.ACTION_EXIT else entry_price
    return {
        "advice_type": action, "human_label": labels.get(action, action), "reason_code": reason_code,
        "reason_summary": reason_code, "trade_date": trade_date.isoformat(), "price_basis": price_basis,
        "suggested_price": price,
        "effective_trade_date": effective_trade_date.isoformat() if effective_trade_date else None, "rank": rank,
        "score": score, "fallback_plan": "若数据未就绪、停牌或无法成交，则保持 WAITING 并在下一交易日继续复评。",
        "risk_note": "该建议为模型复评结果，不保证实际成交价格或收益；系统不以回放收益或换手指标作为自动门禁。",
    }

def _impl__binding_payload(_origin, /, binding):
    return _origin._json_ready(_origin.asdict(binding))

def _impl__binding_sql_params(_origin, /, binding):
    return (
        binding.binding_version_id, binding.program_id, binding.program_version, binding.package_mode,
        _origin.psycopg2.extras.Json(binding.package_ids), _origin.psycopg2.extras.Json(binding.package_weights),
        binding.fusion_method, binding.package_set_hash, binding.fusion_policy_sha256,
        _origin.psycopg2.extras.Json(binding.runtime_config_json),
        binding.effective_from_trade_date, binding.effective_to_trade_date, binding.activation_status,
        binding.activation_reason, binding.source_replay_run_id, binding.created_by, binding.created_at,
        binding.activated_at, _origin.psycopg2.extras.Json(_origin._binding_payload(binding)),
    )

def _impl__review_run_payload(_origin, /, review_run):
    return _origin._json_ready(_origin.asdict(review_run))

def _impl__review_run_sql_params(_origin, /, review_run):
    return (
        review_run.review_run_id, review_run.program_id, review_run.binding_version_id, review_run.trade_date,
        review_run.run_type, review_run.status, review_run.data_source, review_run.selection_run_id,
        _origin.psycopg2.extras.Json(review_run.selection_run_ids),
        _origin.psycopg2.extras.Json(review_run.runtime_config_json), review_run.started_at, review_run.finished_at,
        _origin.psycopg2.extras.Json(review_run.error_json or {}), review_run.created_by,
        _origin.psycopg2.extras.Json(_origin._review_run_payload(review_run)),
    )

def _impl__list_version_payload(_origin, /, list_version):
    return _origin._json_ready(_origin.asdict(list_version))

def _impl__list_version_sql_params(_origin, /, list_version):
    return (
        list_version.list_version_id, list_version.program_id, list_version.binding_version_id,
        list_version.review_run_id, list_version.trade_date, list_version.previous_list_version_id,
        list_version.version_status, list_version.target_count, list_version.active_count,
        list_version.entered_count, list_version.held_count, list_version.exited_count,
        list_version.waiting_count, list_version.changed_count, list_version.turnover_rate, list_version.overlap_rate,
        _origin.psycopg2.extras.Json(list_version.summary_json), list_version.created_at,
        _origin.psycopg2.extras.Json(_origin._list_version_payload(list_version)),
    )

def _impl__list_item_payload(_origin, /, item):
    return _origin._json_ready(_origin.asdict(item))

def _impl__list_item_sql_params(_origin, /, item):
    return (
        item.list_item_id, item.list_version_id, item.program_id, item.binding_version_id, item.episode_id,
        item.symbol, item.item_state, item.action, item.previous_action, item.rank, item.score,
        item.previous_rank, item.previous_score, item.entry_price, item.exit_price, item.price_basis,
        item.effective_trade_date, item.reason_code, _origin.psycopg2.extras.Json(item.operation_advice_json),
        _origin.psycopg2.extras.Json(item.component_scores_json), _origin.psycopg2.extras.Json(item.evidence_json),
        item.created_at, _origin.psycopg2.extras.Json(_origin._list_item_payload(item)),
    )

def _impl__program_sql_params(_origin, /, program):
    return (
        program.program_id, program.program_name, program.status, program.target_count, program.package_mode,
        _origin.psycopg2.extras.Json(program.package_ids), _origin.psycopg2.extras.Json(program.package_weights),
        program.fusion_method, program.package_set_hash, program.fusion_policy_sha256,
        _origin.psycopg2.extras.Json(program.review_policy),
        program.review_policy_sha256, program.entry_price_basis, program.exit_price_basis,
        _origin.psycopg2.extras.Json(program.review_schedule),
        program.version, program.created_by, program.enabled_since, program.last_review_status,
        program.latest_review_trade_date, _origin.psycopg2.extras.Json(_origin.program_to_dict(program)),
        program.created_at, program.updated_at,
    )

def _impl__episode_sql_params(_origin, /, episode):
    return (
        episode.episode_id, episode.program_id, episode.program_version, episode.symbol, episode.status,
        episode.signal_date, episode.effective_entry_date, episode.entry_price, episode.entry_price_basis,
        episode.entry_rank, episode.entry_score, episode.current_rank, episode.current_score,
        episode.exit_signal_date, episode.effective_exit_date, episode.exit_price, episode.exit_price_basis,
        episode.exit_reason, episode.holding_trading_days, episode.return_bps, episode.is_win,
        episode.win_rate_inclusion_status, episode.max_runup_bps, episode.max_drawdown_bps,
        episode.still_active_mark_price, episode.price_quality_status, episode.weak_rank_confirm_days,
        episode.source_run_id, _origin.psycopg2.extras.Json(episode.evidence_json),
        _origin.psycopg2.extras.Json(_origin.episode_to_dict(episode)), episode.created_at, episode.updated_at,
    )

def _impl__json_ready(_origin, /, value):
    if isinstance(value, _origin.datetime):
        return value.isoformat()
    if isinstance(value, _origin.date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _origin._json_ready(child) for key, child in value.items()}
    if isinstance(value, list):
        return [_origin._json_ready(child) for child in value]
    return value

def _impl__parse_date(_origin, /, value):
    if value is None or value == "":
        return None
    if isinstance(value, _origin.date):
        return value
    return _origin.date.fromisoformat(str(value))

def _impl__parse_datetime(_origin, /, value):
    if value is None or value == "":
        return None
    if isinstance(value, _origin.datetime):
        return value
    return _origin.datetime.fromisoformat(str(value))

def _impl__canonical_sha256(_origin, /, payload):
    encoded = _origin.json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str).encode(
        "utf-8"
    )
    return _origin.hashlib.sha256(encoded).hexdigest()

def _impl__deep_merge_dicts(_origin, /, base, override):
    merged = _origin.deepcopy(dict(base or {}))
    for key, value in dict(override or {}).items():
        if isinstance(value, _origin.Mapping) and isinstance(merged.get(key), _origin.Mapping):
            merged[key] = _origin._deep_merge_dicts(merged[key], value)
        else:
            merged[key] = _origin.deepcopy(value)
    return merged

def _impl__optional_float(_origin, /, value):
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if _origin.isfinite(parsed) else None

def _impl__optional_int(_origin, /, value):
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None

def _impl__coalesce_float(_origin, /, value, fallback):
    return float(value) if value is not None else float(fallback)

def _impl__sort_number(_origin, /, value):
    parsed = _origin._optional_float(value)
    return parsed if parsed is not None else -(10**18)

def _impl__sort_none_last(_origin, /, value):
    if value is None:
        return (1, "")
    return (0, str(value))

def _impl__recommendation_tracking_episodes(_origin, /, rows):
    latest = {}
    for row in rows:
        old = latest.get(row.symbol)
        if old is None or (row.signal_date, row.updated_at) > (old.signal_date, old.updated_at):
            latest[row.symbol] = row
    return [row for row in latest.values() if row.status == _origin.EPISODE_STATUS_ACTIVE
            or (row.evidence_json.get("advisory_signal_tracking") or {}).get("state") in {"PAUSED", "EXIT_PENDING"}]
