"""Native historical candidate adapter for account-dependent role decisions."""

from decimal import Decimal

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeCandidateArtifactPayloadV2,
    HistoricalRangeCandidateFactV1,
    HistoricalRangeCandidateProductionResultV1,
    build_candidate_artifact_payload,
    build_candidate_input_hash,
    derive_prefixed_id,
)
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.strategy_package.selection_computation import (
    parse_selection_runtime_profile_for_computation,
    selection_runtime_profile_sha256,
)
from backend.services.trading_core.errors import DataUnavailableError
from .service import DECISION_KEY
from .transition import planned_symbols


def produce_role_candidate(
    *,
    service,
    artifact_store,
    request_payload,
    program,
    runtime_config,
    decision_trade_date,
    range_run_id,
    day_run_id,
    source_refs,
    request_artifact_ref,
    prepared=None,
    expected_candidate_ref=None,
    historical_context=None,
):
    resolved = request_payload.resolved_request
    plan = program.selection_input_source_plan
    row = next(row for row in plan["days"] if row["decision_date"] == str(decision_trade_date))
    from datetime import date

    clocks = SelectionSignalDayV1(
        *(date.fromisoformat(row[key]) for key in ["decision_date", "data_cutoff", "target_trade_date"])
    )
    target_count = program.program_config["target_count"]
    service.resolve(package_id=program.package_id, config=runtime_config, target_count=target_count)
    if expected_candidate_ref is not None:
        old = artifact_store.load(expected_candidate_ref)
        payload = HistoricalRangeCandidateArtifactPayloadV2.model_validate(old.payload)
        receipt = payload.raw_inference_receipt[DECISION_KEY]
        service.verify_receipt(receipt)
        if (
            old.resolved_request_hash != resolved.request_payload_sha256
            or old.range_run_id != range_run_id
            or old.day_run_id != day_run_id
            or payload.range_run_id != range_run_id
            or payload.day_run_id != day_run_id
            or payload.research_program_id != program.research_program_id
            or payload.decision_trade_date != decision_trade_date
            or payload.manifest_sha256 != program.manifest_sha256
            or payload.package_id != program.package_id
            or receipt["clocks"] != clocks.to_dict()
            or receipt["source_plan_sha256"] != plan["plan_hash"]
            or payload.source_revision_refs != source_refs
        ):
            raise DataUnavailableError("Restored Advisory role candidate differs from its frozen request")
        return _result(payload, expected_candidate_ref)
    historical_args = {}
    if historical_context is not None:
        from .historical_book import build_historical_snapshot

        manifest, _, binding = service.resolve(
            package_id=program.package_id, config=runtime_config, target_count=target_count
        )
        if program.list_semantics_version == "advisory_historical_range_list_semantics_v3":
            from .historical_book import build_historical_signal_snapshot
            historical_args = {"recommendation_snapshot": build_historical_signal_snapshot(
                program=program, binding=binding, clocks=clocks, prepared=prepared,
                predecessor=historical_context, day_run_id=day_run_id)}
        else:
            snapshot, state = build_historical_snapshot(
            program=program,
            manifest=manifest,
            binding=binding,
            clocks=clocks,
            prepared=prepared,
            predecessor=historical_context,
            artifact_store=artifact_store,
            range_run_id=range_run_id,
            day_run_id=day_run_id,
        )
            historical_args = {"historical_snapshot": snapshot, "historical_state": state}
    decision = service.decide(
        **historical_args,
        package_id=program.package_id,
        config=runtime_config,
        source_plan=plan,
        clocks=clocks,
        prepared=prepared,
        target_count=target_count,
    )
    selected = planned_symbols(decision.receipt)
    main = decision.main_scores
    order = sorted(main, key=lambda s: (-main[s], s))
    ranks = {s: i for i, s in enumerate(order, 1)}
    signal_policy = decision.receipt.get("recommendation_policy_version") == "advisory_recommendation_signal_v1"
    exposed = set(decision.receipt["plan"]["candidate_pool"]) if signal_policy else selected
    count, included = len(main), len(exposed & main.keys())
    trace = {}
    for stage, status, outputs in [
        ("alpha_raw", "COMPLETE", count),
        ("hmm_adjusted", "NOT_APPLICABLE", 0),
        ("risk_policy_adjusted", "NOT_APPLICABLE", 0),
        ("selection_effective", "COMPLETE", included),
    ]:
        semantic = {
            "decision_method": program.admitted_package_projection.account_decision_method,
            "account_decision_receipt_sha256": decision.receipt["receipt_sha256"],
            "stage": stage,
        }
        trace[stage] = {
            "stage": stage,
            "status": status,
            "input_count": count,
            "output_count": outputs,
            "excluded_count": count - outputs if status == "COMPLETE" else 0,
            "semantic_payload": semantic,
            "receipt_hash": canonical_json_sha256(semantic),
        }
    trace[DECISION_KEY] = decision.receipt
    roles = [c.model_dump(mode="json") for c in program.admitted_package_projection.components]
    role_hash = canonical_json_sha256(roles)
    trace["role_contract"] = {"components": roles, "roles_projection_sha256": role_hash}
    facts = []
    for symbol in sorted(main):
        lineage = {
            "decision_method": program.admitted_package_projection.account_decision_method,
            "main_lstm_2026": main[symbol],
            "last_buy_lstm_2024": decision.last_buy_scores.get(symbol),
            "account_decision_receipt_sha256": decision.receipt["receipt_sha256"],
            "role_request_sha256": decision.receipt["role_request_sha256"],
            "roles_projection_sha256": role_hash,
        }
        score = Decimal(str(main[symbol]))
        facts.append(
            HistoricalRangeCandidateFactV1(
                candidate_id=derive_prefixed_id("ahc", {"day_run_id": day_run_id, "symbol": symbol}),
                day_run_id=day_run_id,
                symbol=symbol,
                membership_status="INCLUDED" if symbol in exposed else "EXCLUDED",
                alpha_raw_rank=ranks[symbol],
                alpha_raw_score=score,
                selection_effective_rank=ranks[symbol] if symbol in exposed else None,
                selection_effective_score=score if symbol in exposed else None,
                component_lineage_json=lineage,
                component_lineage_hash=canonical_json_sha256(lineage),
            )
        )
    runtime_hash = selection_runtime_profile_sha256(parse_selection_runtime_profile_for_computation(runtime_config))
    source_receipt = decision.receipt["source_receipt"]
    # The score cohort itself is tied to the worker's dated PIT verification;
    # account positions outside that cohort stay explicit unscored holdings.
    universe_hash = decision.receipt["pit_universe_sha256"]
    header = {
        "runtime_profile_hash": runtime_hash,
        "selection_semantics_hash": program.selection_semantics_hash,
        "code_release_hash": program.code_release_hash,
        "calendar_identity_hash": request_payload.source_revision_catalog.calendar_identity_hash,
        "universe_identity_hash": universe_hash,
        "decision_method": program.admitted_package_projection.account_decision_method,
        "manifest_sha256": program.manifest_sha256,
        "role_request_sha256": decision.receipt["role_request_sha256"],
        "account_decision_receipt_sha256": decision.receipt["receipt_sha256"],
    }
    raw_hash = canonical_json_sha256(header)
    candidate_input = build_candidate_input_hash(
        range_run_id=range_run_id,
        research_program_id=program.research_program_id,
        decision_trade_date=decision_trade_date,
        frozen_program_hash=program.frozen_program_hash,
        runtime_profile_hash=runtime_hash,
        selection_semantics_hash=program.selection_semantics_hash,
        code_release_hash=program.code_release_hash,
        calendar_identity_hash=request_payload.source_revision_catalog.calendar_identity_hash,
        universe_identity_hash=universe_hash,
        source_revision_catalog_hash=request_payload.source_revision_catalog.catalog_hash,
        query_contract_hash=request_payload.source_revision_catalog.query_contract_hash,
    )
    outcome = "CANDIDATES_AVAILABLE" if included else "VALID_NO_CANDIDATE"
    reasons = () if included else ("ACCOUNT_NO_BUY_PLAN",)
    payload = build_candidate_artifact_payload(
        range_run_id=range_run_id,
        day_run_id=day_run_id,
        research_program_id=program.research_program_id,
        decision_trade_date=decision_trade_date,
        candidate_input_hash=candidate_input,
        package_id=program.package_id,
        package_version=program.package_version,
        manifest_sha256=program.manifest_sha256,
        alpha_mode=program.alpha_mode,
        runtime_profile_hash=runtime_hash,
        selection_semantics_hash=program.selection_semantics_hash,
        code_release_hash=program.code_release_hash,
        calendar_identity_hash=request_payload.source_revision_catalog.calendar_identity_hash,
        universe_identity_hash=universe_hash,
        universe_count=decision.receipt["pit_universe_count"],
        raw_signal_identity_hash=raw_hash,
        raw_signal_semantic_header=header,
        raw_inference_receipt={
            "status": "COMPLETE",
            "score_count": count,
            DECISION_KEY: decision.receipt,
            "source_receipt": source_receipt,
        },
        source_read_receipt_hashes=(canonical_json_sha256(source_receipt),),
        stage_trace=trace,
        candidate_outcome=outcome,
        no_candidate_reason_codes=reasons,
        candidates=tuple(facts),
        source_revision_refs=source_refs,
    )
    stored = artifact_store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT,
        producer_contract_version="advisory_historical_range_candidate_producer_v2",
        payload_schema_version=payload["schema_version"],
        payload=payload,
        resolved_request_hash=resolved.request_payload_sha256,
        range_run_id=range_run_id,
        day_run_id=day_run_id,
        upstream_refs=(request_artifact_ref,) if request_artifact_ref else (),
        source_revision_refs=source_refs,
    )
    readback = artifact_store.load(stored.ref)
    parsed = HistoricalRangeCandidateArtifactPayloadV2.model_validate(readback.payload)
    if (
        canonical_json_sha256(parsed.model_dump(mode="json")) != canonical_json_sha256(payload)
        or readback.source_revision_refs != source_refs
        or readback.range_run_id != range_run_id
        or readback.day_run_id != day_run_id
        or readback.resolved_request_hash != resolved.request_payload_sha256
    ):
        raise DataUnavailableError("Advisory account candidate readback differs from the produced facts")
    return _result(parsed, stored.ref)


def _result(payload, ref):
    return HistoricalRangeCandidateProductionResultV1(
        research_program_id=payload.research_program_id,
        range_run_id=payload.range_run_id,
        day_run_id=payload.day_run_id,
        decision_trade_date=payload.decision_trade_date,
        candidate_input_hash=payload.candidate_input_hash,
        candidate_outcome=payload.candidate_outcome,
        no_candidate_reason_codes=payload.no_candidate_reason_codes,
        candidates=payload.candidates,
        candidate_artifact_ref=ref,
        stage_trace=payload.stage_trace,
        source_revision_refs=payload.source_revision_refs,
        raw_signal_identity_hash=payload.raw_signal_identity_hash,
    )
