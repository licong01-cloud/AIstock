"""Recover exit-rank context only. An unpublished attempt is never an entry signal."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from itertools import pairwise
from math import isfinite
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import ValidationError

from backend.services.advisory_forward.errors import (
    REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
    AdvisoryForwardModelEvaluationError,
)
from backend.services.selection_center.canonical_pit_runtime import (
    CANONICAL_PIT_RUNTIME_LEASE_KEY,
    CANONICAL_PIT_RUNTIME_PROFILE_KEY,
    SelectionPitRuntimeLease,
)
from backend.services.selection_center.models import SelectionMode, SelectionRun, SelectionRunStatus
from backend.services.selection_center.prospective_evidence import SourceReadReceipt, canonical_evidence_json_sha256
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.strategy_package.selection_artifact import (
    SELECTION_SCORE_ARTIFACT_CONTRACT_V2,
    SelectionScoreArtifact,
    _semantic_source_receipt_entries,
    selection_artifact_runtime_hash_v2,
)
from backend.services.trading_core.errors import DataUnavailableError, RuntimeConfigInvalidError


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SHA = re.compile("[0-9a-f]{64}")


def _local_day(value: Any) -> date | None:
    if isinstance(value, str):
        try:
            if len(value) == 10:
                return date.fromisoformat(value)
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(_SHANGHAI).date()
    return None


def _visible(value: Any, cutoff: date, target: date, *, context: bool = False) -> bool:
    """Inspect facts inside both selected and excluded rows, including nested provider events."""
    if isinstance(value, list):
        return all(_visible(item, cutoff, target) for item in value)
    if not isinstance(value, Mapping):
        return True
    for key, fact in value.items():
        if key in ("context", "component_scores", "event_risk", "eligibility", "risk_context", "metadata",
                   "reference_price_availability", "eligibility_snapshot", "risk_snapshot"):
            if not isinstance(fact, Mapping):
                return False
        if key in ("source_events", "known_target_events"):
            clock = "visible_trade_date" if key == "source_events" else "known_date"
            if not isinstance(fact, list) or any(
                not isinstance(event, Mapping) or not event.get(clock) for event in fact
            ):
                return False
        # StockRiskPolicyService labels a decision with the requested session.
        # This is distinct from the visibility/effective clocks of its inputs.
        if (key == "target_trade_date" or (context and key == "trade_date")) and fact == target.isoformat():
            continue
        if key == "action_date" and value.get("known_date") and fact == target.isoformat():
            continue  # canonical known-target action, known_date is still checked
        if key.endswith("_dates") and (not isinstance(fact, list) or any(
            (day := _local_day(item)) is None or day > cutoff for item in fact
        )):
            return False
        if key.endswith(("_date", "_at", "_time", "_timestamp", "_as_of", "_asof", "_ts")) or key in {
            "date", "timestamp", "as_of", "asof", "eligible_start", "eligible_end", "effective_from", "known_since",
        }:
            if fact is None and key in {"selection_entry_price_time", "current_price_time", "quote_date"}:
                continue
            day = _local_day(fact)
            if day is None or day > cutoff:
                return False
        if not _visible(fact, cutoff, target, context=key in ("context", "event_risk")):
            return False
    return True


def _source_reads_match(score: SelectionScoreArtifact, clock: Mapping, reads: list, cutoff: date) -> bool:
    # A multi-Alpha parent cannot borrow a missing leg's PIT proof from another leg.
    windows = clock.get("per_leg_window_lineage")
    if windows is None:
        windows = {None: clock}
    if not isinstance(windows, Mapping) or not windows:
        return False
    roles = {leg: set() for leg in windows}
    reference_read = False
    for item in reads:
        if not isinstance(item, Mapping):
            return False
        receipt = SourceReadReceipt.model_validate(item)
        if not _SHA.fullmatch(str(receipt.content_hash)):
            return False
        # first_observed_at is deliberately not part of the producer's revision hash.
        for timestamp in (receipt.first_observed_at, receipt.available_at):
            if timestamp is not None and timestamp > score.created_at:
                return False
        partition = (receipt.partition_ref or "").split(":")
        if len(partition) > 2 or partition[-1] != cutoff.isoformat() or date.fromisoformat(partition[0]) > cutoff:
            return False
        if receipt.source_role == "reference_price":
            reference_read = True
            continue  # a parent-level read
        window = windows.get(receipt.leg_id)
        if not isinstance(window, Mapping):
            return False
        if receipt.source_role == "pit_universe" and (
            len(partition) != 1 or receipt.content_hash != clock["universe_input_hash"]
            or receipt.row_count != score.universe_count
        ):
            return False
        if receipt.source_role == "trading_calendar" and (
            receipt.content_hash != window.get("window_lineage_hash", clock.get("calendar_hash"))
        ):
            return False
        roles[receipt.leg_id].add(receipt.source_role)
    required = {"pit_universe", "trading_calendar"}
    if clock.get("qe_native_panel_binding_hash"):
        required.add("qe_factor_panel")
    else:
        required.update(("market_history", "fundamental_moneyflow"))
    return (
        reference_read == (clock.get("reference_price_trade_date") is not None)
        and all(required <= seen for seen in roles.values())
        and canonical_evidence_json_sha256(_semantic_source_receipt_entries(reads)) == score.source_revision_set_hash
    )


def _matches_score_rows(score: SelectionScoreArtifact, run: SelectionRun, package: str) -> bool:
    rows = {item.get("symbol"): item for item in score.scores_json}
    if len(rows) != score.score_count:
        return False
    profile = run.runtime_config["package_runtime_configs"][package]["runtime_profile"]
    hmm, risk = profile.get("hmm", {}), profile.get("risk_policy", {})
    if not isinstance(hmm, Mapping) or not isinstance(risk, Mapping):
        return False
    for candidate in run.package_results[package]:
        raw = rows.get(candidate.symbol)
        details = candidate.component_scores
        event = details.get("event_risk")
        if raw is None or not isinstance(event, Mapping):
            return False
        if risk.get("enabled") and "st_pit" in risk.get("providers", ["st_pit"]) and not event.get("source_events"):
            return False
        # HMM can reorder and adjust the raw universe before the risk stage.
        if not hmm.get("enabled"):
            base, multiplier, delta = raw.get("score"), event.get("score_multiplier"), event.get("score_delta")
            if (
                not all(type(v) in (int, float) and isfinite(v) for v in (base, multiplier, delta))
                or type(raw.get("rank")) is not int or raw["rank"] != details.get("raw_rank")
                or base * multiplier + delta != candidate.score
            ):
                return False
    return all(candidate.symbol in rows for candidate in run.excluded_results.get(package, []))


def _score_inputs_match(row: Mapping, run: SelectionRun, package: str, manifest: str) -> bool:
    """V1 DSE has no input versions. Require the original, independently retained inference inputs."""
    raw = row.get("score_artifact")
    if (not isinstance(raw, Mapping) or not isinstance(raw.get("created_at"), str)
            or _local_day(raw["created_at"]) != row["decision_as_of_trade_date"]):
        return False
    score = SelectionScoreArtifact.model_validate(raw)
    cutoff, target = row["decision_as_of_trade_date"], row["target_trade_date"]
    metadata = score.metadata
    clock = metadata.get("artifact_input_context")
    reads = metadata.get("source_read_receipts")
    if (
        score.created_at > row["evidence_created_at"]
        or score.artifact_contract_version != SELECTION_SCORE_ARTIFACT_CONTRACT_V2
        or not score.artifact_id
        or score.status.value != "SUCCEEDED"
        or score.package_id != package or score.manifest_sha256 != manifest
        or score.trade_date != target or score.data_source != run.data_source
        or metadata.get("authority_scope") != "authoritative_selection"
        or not isinstance(clock, Mapping) or not isinstance(reads, list) or not reads
        or clock.get("requested_trade_date") != target.isoformat()
        or clock.get("cutoff_date") != cutoff.isoformat()
        or clock.get("score_trade_date") != cutoff.isoformat()
        or clock.get("effective_trade_date") != cutoff.isoformat()
        or clock.get("reference_price_trade_date") != (
            cutoff.isoformat() if run.runtime_config["selection_artifact_config"].get("include_reference_price", True)
            else None
        )
        or not _SHA.fullmatch(str(clock.get("universe_input_hash")))
        or canonical_evidence_json_sha256(clock) != score.artifact_input_context_hash
        or canonical_json_sha256(score.scores_json) != score.artifact_sha256
        or canonical_evidence_json_sha256(score.canonical_v2_header()) != score.artifact_payload_sha256
    ):
        return False
    config = dict(run.runtime_config["selection_artifact_config"])
    if metadata.get("source_type") == "live_multi_alpha_inference_v1":
        if (
            not isinstance(metadata.get("provider_version"), str) or not metadata["provider_version"]
            or not isinstance(clock.get("per_leg_window_lineage"), Mapping)
        ):
            return False
        config.update(multi_alpha_final_topk=40, multi_alpha_provider_version=metadata["provider_version"])
    elif metadata.get("source_type") != "live_qe_model_inference_v1":
        return False
    if score.runtime_config_hash != selection_artifact_runtime_hash_v2({"selection_artifact_config": config}):
        return False

    return (
        _source_reads_match(score, clock, reads, cutoff)
        and _visible(score.scores_json, cutoff, target)
        and _matches_score_rows(score, run, package)
    )


def _matches_frozen_selection(
    row: dict, run: SelectionRun, reference: SelectionRun, package: str, manifest: str
) -> bool:
    # Only decode/validate already loaded candidate data here. Never fold a
    # repository or file access error into a missing-day diagnosis.
    try:
        return _valid_selection(row, run, reference, package, manifest)
    except (ValueError, TypeError, OverflowError, RuntimeConfigInvalidError):
        return False


def _valid_selection(
    row: dict, run: SelectionRun, reference: SelectionRun, package: str, manifest: str
) -> bool:
    """Check the dated single-package Selection receipt against the preceding published run."""
    target = row["target_trade_date"].isoformat()
    cutoff = row["decision_as_of_trade_date"].isoformat()
    payload = row.get("evidence_payload_json")
    digest = row.get("artifact_hash")
    evidence_time = row.get("evidence_created_at")
    if (
        not isinstance(run, SelectionRun)
        or run.run_id != row["selection_run_id"]
        or run.mode != SelectionMode.SINGLE_PACKAGE
        or run.status != SelectionRunStatus.SUCCEEDED
        or run.trade_date != row["target_trade_date"]
        or type(row.get("program_version")) is not int or not row.get("binding_version_id")
        or run.data_source != "DB_HISTORICAL"
        or run.package_ids != [package]
        or reference.package_ids != [package]
        or run.manifest_sha256_by_package != {package: manifest}
        or reference.manifest_sha256_by_package != {package: manifest}
        or any(_local_day(ts) != row["decision_as_of_trade_date"]
               for ts in (run.created_at, run.completed_at, evidence_time))
        or run.created_at > run.completed_at or evidence_time > run.completed_at
        or row.get("run_created_at") != run.created_at or row.get("run_completed_at") != run.completed_at
        or row.get("retained_config") != run.runtime_config
        or not isinstance(payload, Mapping)
        or not isinstance(digest, str)
        or canonical_json_sha256(payload) != digest
        or row.get("evidence_id") != f"dse_{digest[:16]}"
        or payload.get("schema_version") != "daily_selection_evidence_v1"
        or payload.get("source_type") != "live_qe_model_inference_v1"
        or payload.get("data_source") != run.data_source
        or payload.get("package_id") != package
        or payload.get("manifest_sha256") != manifest
        or payload.get("target_trade_date") != target
        or payload.get("cutoff_date") != cutoff
    ):
        return False

    config = run.runtime_config
    if not isinstance(config, Mapping) or not isinstance(reference.runtime_config, Mapping):
        return False
    refs = config.get("daily_selection_evidence")
    if (
        not isinstance(refs, Mapping)
        or not isinstance(refs.get("evidence_ids_by_package"), Mapping)
        or not isinstance(refs.get("artifact_hash_by_package"), Mapping)
        or refs.get("evidence_ids_by_package") != {package: row["evidence_id"]}
        or refs.get("artifact_hash_by_package") != {package: digest}
    ):
        return False
    if not _matches_runtime(config, reference.runtime_config, payload, package, target, cutoff):
        return False
    selected = payload.get("selected_candidates")
    excluded = payload.get("excluded_candidates")
    if (
        not isinstance(selected, list) or not isinstance(excluded, list)
        or len(excluded) != row.get("excluded_count")
        or not all(isinstance(item, Mapping) and isinstance(item.get("component_scores"), Mapping) for item in selected)
        or not all(isinstance(item, Mapping) and isinstance(item.get("context"), Mapping) for item in excluded)
        or not _visible([*selected, *excluded], row["decision_as_of_trade_date"], run.trade_date)
        or set(run.package_results) != {package} or set(run.excluded_results) - {package}
    ):
        return False
    # The exclusion table is ordered by raw rank, not necessarily by stage.
    stored_exclusions = [item.model_dump(mode="json") for item in run.excluded_results.get(package, [])]
    if sorted(map(canonical_json_sha256, excluded)) != sorted(map(canonical_json_sha256, stored_exclusions)):
        return False
    if any(item.get("reason") == "risk_policy_block_buy" and not item["context"].get("source_events")
           for item in excluded):
        return False
    results = sorted(run.aggregate_results, key=lambda item: item.rank)
    package_rows = sorted(run.package_results[package], key=lambda item: item.rank)
    return (
        len(selected) == len(results) == len(package_rows) == 40
        and len({item.symbol.upper() for item in results}) == 40
        and all(
            type(item.get("rank")) is int
            and item["rank"] == result.rank == original.rank == rank
            and item.get("symbol") == result.symbol == original.symbol
            and bool(result.symbol.strip())
            and type(item.get("score")) in (int, float)
            and isfinite(result.score)
            and item["score"] == result.score == original.score
            and result.component_scores.get("event_risk") == original.component_scores.get("event_risk")
            and item.get("component_scores") == {
                key: value for key, value in original.component_scores.items()
                if key not in ("selection_result_display", "selection_price_guidance")
            }
            for rank, (item, result, original) in enumerate(zip(selected, results, package_rows, strict=True), start=1)
        )
        and _score_inputs_match(row, run, package, manifest)
    )


def _matches_runtime(config: dict, previous: dict, payload: dict, package: str, target: str, cutoff: str) -> bool:
    pit = {
        "pit_mode": "PREVIOUS_TRADING_DAY_CLOSE",
        "calendar_source": "market.trading_calendar",
        "trade_date": target,
        "effective_trade_date": target,
        "requested_trade_date": target,
        "cutoff_date": cutoff,
        "score_trade_date": cutoff,
        "reference_price_trade_date": cutoff,
    }
    dates = {"target_trade_date": target, "selection_as_of_trade_date": cutoff}
    artifact = payload.get("selection_artifact_config")
    if (
        not isinstance(artifact, Mapping)
        or payload.get("point_in_time_context") != pit
        or artifact.get("cutoff_date") != cutoff
        or artifact.get("fixed_cutoff") is not True
        or artifact.get("cutoff_policy") != "FIXED_CUTOFF"
        or artifact.get("pit_mode") != pit["pit_mode"]
    ):
        return False

    # The generated runtime hash includes cutoff_date. Compare the frozen
    # settings with only that date advanced, at both levels of Selection.
    children = config.get("package_runtime_configs")
    previous_children = previous.get("package_runtime_configs")
    if not isinstance(children, Mapping) or not isinstance(previous_children, Mapping):
        return False
    child, previous_child = children.get(package), previous_children.get(package)
    if not isinstance(child, Mapping) or not isinstance(previous_child, Mapping):
        return False
    lease = payload.get(CANONICAL_PIT_RUNTIME_LEASE_KEY)
    if lease is not None:
        SelectionPitRuntimeLease.from_mapping(lease).require_trade_date(date.fromisoformat(cutoff))
    for current, frozen in ((config, previous), (child, previous_child)):
        profile = frozen.get("runtime_profile")
        frozen_artifact = frozen.get("selection_artifact_config")
        binding = current.get("runtime_profile_binding")
        if (
            not isinstance(profile, Mapping) or not isinstance(frozen_artifact, Mapping)
            or not isinstance(binding, Mapping)
            or any(key in profile and not isinstance(profile[key], Mapping)
                   for key in ("selection", "risk_policy", "hmm", "tradability"))
            or current.get(CANONICAL_PIT_RUNTIME_LEASE_KEY) != lease
            or current.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY) != frozen.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY)
            or (CANONICAL_PIT_RUNTIME_PROFILE_KEY in current) != (lease is not None)
            or ("qe_backtest_runtime_contract" in current
                and not isinstance(current["qe_backtest_runtime_contract"], Mapping))
        ):
            return False
        expected_artifact = {**frozen_artifact, "cutoff_date": cutoff}
        # Hash the persisted normalized profile, without applying today's defaults.
        settings = {"runtime_profile": profile, "selection_artifact_config": artifact}
        if lease is not None:
            pointer = current.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY)
            if not isinstance(pointer, Mapping) or pointer.get("authority_id") != lease.get("authority_id"):
                return False
            settings[CANONICAL_PIT_RUNTIME_PROFILE_KEY] = pointer
        if (
            not profile
            or current.get("runtime_profile") != profile
            or expected_artifact != artifact
            or current.get("selection_artifact_config") != artifact
            or current.get("st_pit_authoritative") is not True
            or current.get("point_in_time_context") != pit
            or current.get("advisory_date_context") != dates
            or binding.get("config_sha256") != canonical_json_sha256(settings)
        ):
            return False
    return (
        config.get("top_k") == previous.get("top_k") == 40
        and child.get("runtime_profile") == payload.get("runtime_profile")
        and child.get("runtime_profile_binding") == payload.get("runtime_profile_binding")
        and payload.get("runtime_profile_hash") == child["runtime_profile_binding"]["config_sha256"]
        and child.get("qe_backtest_runtime_contract") == previous_child.get("qe_backtest_runtime_contract")
    )


def retained_input_sha256(row: Mapping) -> str:
    # PostgreSQL renders timestamptz (including to_jsonb) in the session zone.
    score = dict(row["score_artifact"])
    score["created_at"] = datetime.fromisoformat(score["created_at"]).astimezone(UTC)
    return canonical_evidence_json_sha256({
        "program_version": row["program_version"], "binding_version_id": row["binding_version_id"],
        "score_artifact": score, "retained_config": row["retained_config"],
        **{key: row[key].astimezone(UTC) for key in ("evidence_created_at", "run_created_at", "run_completed_at")},
    })


def rank_conflict(**context) -> AdvisoryForwardModelEvaluationError:
    return AdvisoryForwardModelEvaluationError(
        "recovered Selection identity conflicts with the frozen epoch",
        reason_code=REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
        context=context,
    )


def _anchors(rows: Any, watermark: date) -> dict[date, Mapping]:
    if not isinstance(rows, list):
        raise rank_conflict(as_of_trade_date=watermark.isoformat())
    anchors = {}
    for row in rows:
        if not isinstance(row, Mapping):
            raise rank_conflict(as_of_trade_date=watermark.isoformat())
        day = _local_day(row.get("target_trade_date"))
        cutoff = _local_day(row.get("decision_as_of_trade_date"))
        if (
            not day or not cutoff or not cutoff < day <= watermark or day in anchors
            or not all(isinstance(row.get(k), str) and row[k].strip()
                       for k in ("selection_run_id", "forward_run_id", "score_artifact_id", "evidence_id"))
            or not all(isinstance(row.get(k), str) and _SHA.fullmatch(row[k])
                       for k in ("artifact_hash", "rank_sha256", "input_sha256"))
            or row["evidence_id"] != f'dse_{row["artifact_hash"][:16]}'
        ):
            raise rank_conflict(as_of_trade_date=watermark.isoformat())
        anchors[day] = row
    return anchors


def check_rank_history(recovered: list, watermark: date, history: Sequence[Mapping]) -> None:
    """Compare both directions, including disappeared gaps and out-of-order evaluators."""
    current = _anchors(recovered, watermark)
    for head in history:
        prior_day = head["as_of_trade_date"]
        prior = _anchors(head["recovered_rank_contexts"], prior_day)
        for day in current.keys() | prior.keys():
            if day <= min(watermark, prior_day) and current.get(day) != prior.get(day):
                raise rank_conflict(evaluation_id=head["evaluation_id"], target_trade_date=day.isoformat())


def recover_rank_contexts(
    *, contexts: list[dict], selection_runs: dict[str, Any], repository, get_run, history: Sequence[Mapping] = (),
) -> list[dict]:
    recovered = []
    pinned = {}
    for head in history:
        pinned.update(_anchors(head["recovered_rank_contexts"], head["as_of_trade_date"]))
    scope = ("program_id", "program_version", "binding_version_id", "package_id", "manifest_sha256")
    for left, right in pairwise(contexts):
        after, before = left["target_trade_date"], right["target_trade_date"]
        if after >= right["decision_as_of_trade_date"]:
            continue
        if any(not left.get(key) or left[key] != right.get(key) for key in scope):
            continue
        previous_prediction, next_prediction = left.get("prediction_payload_json"), right.get("prediction_payload_json")
        if not isinstance(previous_prediction, Mapping) or not isinstance(next_prediction, Mapping):
            continue
        semantics = previous_prediction.get("selection_runtime_semantics_hash")
        if not semantics or semantics != next_prediction.get("selection_runtime_semantics_hash"):
            continue
        identity = {key: left[key] for key in scope}
        rows = repository.model_rank_gap_candidates(**identity, after=after, before=before)
        by_date: dict[date, dict[tuple[str, str], tuple[dict, SelectionRun]]] = {}
        for row in rows:
            target = row["target_trade_date"]
            if (not after <= row["decision_as_of_trade_date"] < target < before
                    or row.get("program_version") != left["program_version"]
                    or row.get("binding_version_id") != left["binding_version_id"]):
                continue
            try:
                run = get_run(row["selection_run_id"])
            except ValidationError:
                continue  # malformed SelectionRun JSON
            except DataUnavailableError as exc:
                if (exc.__cause__ is not None or str(exc) != "selection run does not exist"
                        or exc.context != {"run_id": row["selection_run_id"]}):
                    raise
                continue  # deleted after discovery
            if _matches_frozen_selection(
                row, run, selection_runs[left["selection_run_id"]], left["package_id"], left["manifest_sha256"]
            ):
                matches = by_date.setdefault(target, {})
                key = row["artifact_hash"], row["score_artifact"]["artifact_id"]
                if key not in matches or pinned.get(target, {}).get("selection_run_id") == run.run_id:
                    matches[key] = (row, run)
        for matches in by_date.values():
            # Identical retries share a digest. Never choose between conflicting rosters.
            if len(matches) != 1:
                continue
            row, run = next(iter(matches.values()))
            selection_runs[run.run_id] = run
            recovered.append(
                {
                    **identity,
                    "forward_run_id": row["forward_run_id"],
                    "selection_run_id": run.run_id,
                    "decision_as_of_trade_date": row["decision_as_of_trade_date"],
                    "target_trade_date": row["target_trade_date"],
                    "rank_evidence_id": row["evidence_id"],
                    "payload_sha256": row["artifact_hash"],
                    "score_artifact_id": row["score_artifact"]["artifact_id"],
                    "input_sha256": retained_input_sha256(row),
                }
            )
    return sorted([*contexts, *recovered], key=lambda row: row["target_trade_date"])
