"""Advisory task adapter to the public source plan, not a second input algorithm.

Only selection inputs are routed here. Private decision marks/outcomes keep
their own explicitly registered sources. No active pointer is read on restore.
"""
from contextlib import contextmanager
from datetime import date

from . import input_source_plan as sources
from .canonical import canonical_json_sha256
from .selection_signal_kernel import SelectionSignalDayV1


PLAN_SOURCE_ROLES = frozenset({"code_release", "package_runtime_assets", "hmm_frozen_evidence",
                               "selection_input_plan"})
GLOBAL_PIT_BINDING_POLICY = "advisory_global_pit_v1"


def _source_run_id(request, program, date_plan):
    return "ahrinput_" + canonical_json_sha256({
        "client_idempotency_key": request.client_idempotency_key,
        "user_request_semantic_hash": request.user_request_semantic_hash,
        "research_program_id": program.research_program_id,
        "manifest": program.manifest_sha256, "runtime": program.runtime_config_hash,
        "code": program.code_release_hash, "date_plan": date_plan.date_plan_hash,
    })[:32]


def native_input_policy(program, *, global_pit=False):
    from backend.services.canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY, CANONICAL_PIT_RULE_VERSION
    from backend.services.strategy_package.selection_computation import (
        parse_selection_runtime_profile_for_computation, selection_runtime_profile_sha256,
    )
    profile = parse_selection_runtime_profile_for_computation(program.runtime_config)
    required = ["daily", "minute", "factor", "pit"]
    if profile.tradability.exclude_suspended:
        required.append("suspend")
    if profile.industry_blacklist:
        required.append("sector")
    if getattr(program.admitted_package_projection, "account_decision_method", None) is not None and "sector" not in required:
        required.append("sector")
    policy = {"policy_hash": selection_runtime_profile_sha256(profile),
            "universe_key": CANONICAL_PIT_UNIVERSE_KEY, "rule_version": CANONICAL_PIT_RULE_VERSION,
            "reader_contract": sources.READER_CONTRACT, "required_components": required}
    if global_pit:
        policy["pit_binding_policy"] = GLOBAL_PIT_BINDING_POLICY
    return policy


def uses_global_pit_source_plan(program):
    plan = program.selection_input_source_plan
    policy = plan["native_policy"].get("pit_binding_policy") if plan is not None else None
    if policy is not None and policy != GLOBAL_PIT_BINDING_POLICY:
        raise sources.SourcePlanError("SOURCE_TASK_PIT_POLICY_UNSUPPORTED")
    return policy == GLOBAL_PIT_BINDING_POLICY


def _days(date_plan, program):
    warmup = date_plan.per_program_input_warmup_ranges[program.research_program_id]
    return [{"decision_date": str(day), "data_cutoff": str(day), "target_trade_date": str(day),
             "history_start": str(min(window.window_start_trade_date for component in warmup.components
                                      for window in component.day_windows if window.decision_trade_date == day))}
            for day in date_plan.ordered_trade_dates]


def _prediction_calendar(snapshot, requested_dates):
    cutoff = snapshot["binding"]["profile"]["cutoff"]
    frozen = [day for day in snapshot["calendar"] if day <= cutoff]
    if requested_dates[-1] <= cutoff:
        return frozen

    from backend.db.pg_pool import capture_read_snapshot

    # The public date plan lists output days only. Seal the additional
    # post-release calendar dates consumed by a short task's native warmup.
    with capture_read_snapshot() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT cal_date FROM market.trading_calendar "
                "WHERE is_trading = TRUE AND cal_date > %s AND cal_date <= %s ORDER BY cal_date",
                (cutoff, requested_dates[-1]),
            )
            suffix = [str(row[0]) for row in cur.fetchall()]
    return frozen + suffix


def freeze_program_input_sources(*, request, date_plan, frozen_programs):
    """Freeze once before publishing the planning artifact; no model/price read."""
    mode = request.selection_input_source_mode
    if mode is None:
        return frozen_programs
    snapshot = (None if mode == "DATABASE_ONLY" else sources.freeze_file_source(
        consumer_scope="ADVISORY", run_id="creation-" + request.user_request_semantic_hash))
    trading_calendar = [str(day) for day in date_plan.ordered_trade_dates]
    if mode == "FILE_THEN_DATABASE":
        trading_calendar = _prediction_calendar(snapshot, trading_calendar)
    if snapshot is not None and any(getattr(p.admitted_package_projection,"account_decision_method",None) for p in frozen_programs):
        from backend.data_service.frozen_dataset import extend_static_projection_binding
        from backend.services.simulation_runtime.localsim_corporate_actions import bind_corporate_actions
        from backend.services.advisory_historical_range.input_source_plan import freeze_file_source
        binding = extend_static_projection_binding(snapshot["binding"])
        binding = bind_corporate_actions(binding, start=date_plan.ordered_trade_dates[0],
            run_id="advisory-creation-" + request.user_request_semantic_hash, consumer_scope="ADVISORY")
        snapshot = freeze_file_source(binding=binding, consumer_scope="ADVISORY",
            run_id="advisory-creation-" + request.user_request_semantic_hash)
    programs = []
    runtime_pit_identity = None
    for program in frozen_programs:
        calendar = trading_calendar
        if (getattr(program.admitted_package_projection,"account_decision_method",None) is not None
                and mode in {"FILE_ONLY","DATABASE_ONLY"}):
            from backend.services.advisory_account_decision.source_plan import historical_account_calendar
            calendar = historical_account_calendar(date_plan=date_plan,program=program,snapshot=snapshot,mode=mode)
        plan = sources.build_source_plan(mode=mode, consumer_scope="ADVISORY",
            run_id=_source_run_id(request, program, date_plan), days=_days(date_plan, program),
            trading_calendar=calendar,
            native_policy=native_input_policy(program, global_pit=mode != "FILE_ONLY" or
                getattr(program.admitted_package_projection,"account_decision_method",None) is not None), file_source=snapshot,
            runtime_pit_identity=runtime_pit_identity, package_identity=(program.package_id, program.manifest_sha256))
        if runtime_pit_identity is None:
            runtime_pit_identity = plan.get("runtime_pit_identity")
        payload = program.model_dump(mode="json")
        payload.update(selection_input_source_plan=plan, frozen_program_hash=None)
        programs.append(type(program).model_validate(payload))
    return tuple(programs)


def validate_program_source_plan(*, program, date_plan=None, request=None):
    plan = program.selection_input_source_plan
    if plan is None:
        return None
    plan = sources.validate_source_plan(plan, consumer_scope="ADVISORY", run_id=plan["run_id"])
    if (canonical_json_sha256(program.semantic_payload()) != program.frozen_program_hash
            or plan["native_policy"] != native_input_policy(program, global_pit=uses_global_pit_source_plan(program))):
        raise sources.SourcePlanError("SOURCE_TASK_PROGRAM_IDENTITY_MISMATCH")
    if date_plan is not None and plan["days"] != _days(date_plan, program):
        raise sources.SourcePlanError("SOURCE_TASK_DATE_PLAN_MISMATCH")
    if request is not None and (plan["run_id"] != _source_run_id(request, program, date_plan)
                                or plan["mode"] != request.selection_input_source_mode):
        raise sources.SourcePlanError("SOURCE_TASK_REQUEST_MISMATCH")
    return plan


def validate_task_raw_inputs(*, plan, prepared, decision_trade_date, program, date_plan):
    clocks = SelectionSignalDayV1(decision_trade_date, decision_trade_date, decision_trade_date)
    route = sources.resolve_prediction_source(plan, clocks)
    metadata = prepared.raw.artifact.metadata
    components = program.admitted_package_projection.components
    legs = metadata.get("component_artifacts")
    if legs is None and len(components) == 1:
        context = metadata.get("provider_metadata", {}).get("selection_native_input_context")
        normalized = metadata.get("artifact_input_context")
        common_fields = ("requested_trade_date", "effective_trade_date", "score_trade_date", "pit_mode",
                         "calendar_version", "calendar_hash", "calendar_source", "universe_input_hash",
                         "window_start_date", "required_window", "window_resolution", "window_lineage_hash")
        if (not isinstance(context, dict) or not isinstance(normalized, dict)
                or any(context.get(k) != normalized.get(k) for k in common_fields)):
            raise sources.SourcePlanError("SOURCE_TASK_NATIVE_CONTEXT_MISMATCH")
        legs = {components[0].component_id: {
            "input_context": context,
            "source_read_receipts": list(prepared.raw.source_read_receipts)}}
    if not isinstance(legs, dict) or set(legs) != {c.component_id for c in components}:
        raise sources.SourcePlanError("SOURCE_TASK_COMPONENT_RECEIPTS_MISSING")
    warmup = date_plan.per_program_input_warmup_ranges[program.research_program_id]
    windows = {c.component_id: next(w.window_start_trade_date for w in c.day_windows
                                  if w.decision_trade_date == decision_trade_date) for c in warmup.components}
    actual = {}
    for component in components:
        payload = legs[component.component_id]
        context = payload.get("input_context") or {}
        seed_inputs = payload.get("seed_input_evidence")
        if seed_inputs:
            for seed_input in seed_inputs.values():
                _verify_capture_archive(seed_input["input_context"], seed_input.get("capture_node_index"))
        else:
            node_index = (payload.get("capture_node_index")
                          or metadata.get("provider_metadata", {}).get("inference_batch_index"))
            _verify_capture_archive(context, node_index)
        receipt = sources.input_receipt(route, payload)
        resolution = ("frozen_file_calendar" if route["source"] == "DATASET_FILES"
                      and component.window_resolution == "trading_calendar" else component.window_resolution)
        if route.get("frozen_prefix_cutoff") and resolution == "trading_calendar":
            resolution = "frozen_prediction_plan_calendar"
        if (context.get("source_plan_receipt") != receipt
                or context.get("window_start_date") != str(windows[component.component_id])
                or context.get("required_window") != component.required_window
                or context.get("window_resolution") != resolution):
            raise sources.SourcePlanError("SOURCE_TASK_ACTUAL_RECEIPT_MISMATCH", component=component.component_id)
        actual[component.component_id] = receipt
    return {"schema_version": "advisory_task_selection_input_evidence_v1", "plan_hash": plan["plan_hash"],
            "source_run_id": plan["run_id"], "clocks": clocks.to_dict(), "component_receipts": actual}


def _verify_capture_archive(input_context, node_index):
    capture = input_context.get("input_capture") or {}
    if "partition_refs_artifact" in capture:
        from pathlib import Path

        from .source_evidence import read_input_capture

        if not node_index:
            raise sources.SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID")
        read_input_capture(Path(node_index).parent, input_context)


@contextmanager
def selection_day_providers(*, plan, day: date, database_providers):
    """Reuse the existing shared file adapters and unique native policy engine."""
    route = sources.resolve_day_source(plan, SelectionSignalDayV1(day, day, day))
    if route["source"] == "DATABASE":
        yield database_providers
        return
    from backend.data_service.frozen_dataset import FrozenDataset, content_pin
    from backend.services.selection_center.risk_policy import (
        AnnouncementRiskDecisionProvider, StPitRiskDecisionProvider, StockRiskPolicyService,
    )
    from backend.services.simulation_data.frozen_file_adapters import FileTradabilityFilter
    from backend.services.strategy_package.selection_computation import StrategyPackageSelectionReadOnlyProvidersV1

    dataset = FrozenDataset(plan["file_source"]["binding"], consumer_scope="ADVISORY", run_id=plan["run_id"])
    try:
        pin = plan["file_source"]["suspend_meta_pin"]
        content_pin(dataset.root, pin["path"], expected=pin["sha256"])
        yield StrategyPackageSelectionReadOnlyProvidersV1(
            risk_policy=StockRiskPolicyService(providers={
                "st_pit": StPitRiskDecisionProvider(require_ready_state=False, span_loader=dataset.spans),
                "announcement_risk": AnnouncementRiskDecisionProvider(),
            }), tradability=FileTradabilityFilter(dataset))
        dataset.assert_unchanged()
    finally:
        dataset.close()
