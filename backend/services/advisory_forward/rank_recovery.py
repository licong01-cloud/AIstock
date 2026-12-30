"""Recover exit-rank context only. An unpublished attempt is never an entry signal."""

from __future__ import annotations

from datetime import date
from itertools import pairwise
from math import isfinite
from typing import Any

from backend.services.selection_center.models import SelectionRun, SelectionRunStatus
from backend.services.strategy_package.runtime_variant import canonical_json_sha256


def _matches_frozen_selection(
    row: dict, run: SelectionRun, reference: SelectionRun, package: str, manifest: str
) -> bool:
    """Check the dated single-package Selection receipt against the preceding published run."""
    target = row["target_trade_date"].isoformat()
    cutoff = row["decision_as_of_trade_date"].isoformat()
    payload = row["evidence_payload_json"]
    digest = row["artifact_hash"]
    if (
        run.run_id != row["selection_run_id"]
        or run.status != SelectionRunStatus.SUCCEEDED
        or run.trade_date != row["target_trade_date"]
        or run.data_source != "DB_HISTORICAL"
        or run.package_ids != [package]
        or reference.package_ids != [package]
        or run.manifest_sha256_by_package != {package: manifest}
        or reference.manifest_sha256_by_package != {package: manifest}
        or not isinstance(payload, dict)
        or canonical_json_sha256(payload) != digest
        or row["evidence_id"] != f"dse_{digest[:16]}"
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
    refs = config.get("daily_selection_evidence") or {}
    if (refs.get("evidence_ids_by_package") or {}).get(package) != row["evidence_id"] or (
        refs.get("artifact_hash_by_package") or {}
    ).get(package) != digest:
        return False
    if not _matches_runtime(config, reference.runtime_config, payload, package, target, cutoff):
        return False
    selected = payload.get("selected_candidates")
    results = sorted(run.aggregate_results, key=lambda item: item.rank)
    return (
        isinstance(selected, list)
        and len(selected) == len(results) == 40
        and all(
            isinstance(item, dict)
            and type(item.get("rank")) is int
            and item["rank"] == result.rank == rank
            and item.get("symbol") == result.symbol
            and bool(result.symbol.strip())
            and type(item.get("score")) in (int, float)
            and isfinite(result.score)
            and item["score"] == result.score
            for rank, (item, result) in enumerate(zip(selected, results, strict=True), start=1)
        )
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
    artifact = payload.get("selection_artifact_config") or {}
    if (
        payload.get("point_in_time_context") != pit
        or artifact.get("cutoff_date") != cutoff
        or artifact.get("fixed_cutoff") is not True
        or artifact.get("cutoff_policy") != "FIXED_CUTOFF"
        or artifact.get("pit_mode") != pit["pit_mode"]
    ):
        return False

    # The generated runtime hash includes cutoff_date. Compare the frozen
    # settings with only that date advanced, at both levels of Selection.
    child = (config.get("package_runtime_configs") or {}).get(package) or {}
    previous_child = (previous.get("package_runtime_configs") or {}).get(package) or {}
    for current, frozen in ((config, previous), (child, previous_child)):
        profile = frozen.get("runtime_profile")
        expected_artifact = {**(frozen.get("selection_artifact_config") or {}), "cutoff_date": cutoff}
        profile_hash = canonical_json_sha256({"runtime_profile": profile, "selection_artifact_config": artifact})
        if (
            not profile
            or current.get("runtime_profile") != profile
            or expected_artifact != artifact
            or current.get("selection_artifact_config") != artifact
            or current.get("st_pit_authoritative") is not True
            or current.get("point_in_time_context") != pit
            or current.get("advisory_date_context") != dates
            or (current.get("runtime_profile_binding") or {}).get("config_sha256") != profile_hash
        ):
            return False
    return (
        config.get("top_k") == previous.get("top_k") == 40
        and child.get("runtime_profile") == payload.get("runtime_profile")
        and child.get("runtime_profile_binding") == payload.get("runtime_profile_binding")
        and payload.get("runtime_profile_hash") == child["runtime_profile_binding"]["config_sha256"]
        and child.get("qe_backtest_runtime_contract") == previous_child.get("qe_backtest_runtime_contract")
    )


def recover_rank_contexts(*, contexts: list[dict], selection_runs: dict[str, Any], repository, get_run) -> list[dict]:
    recovered = []
    scope = ("program_id", "program_version", "binding_version_id", "package_id", "manifest_sha256")
    for left, right in pairwise(contexts):
        after, before = left["target_trade_date"], right["target_trade_date"]
        if after >= right["decision_as_of_trade_date"]:
            continue
        if any(not left.get(key) or left[key] != right.get(key) for key in scope):
            continue
        semantics = (left.get("prediction_payload_json") or {}).get("selection_runtime_semantics_hash")
        if not semantics or semantics != (right.get("prediction_payload_json") or {}).get(
            "selection_runtime_semantics_hash"
        ):
            continue
        identity = {key: left[key] for key in scope}
        rows = repository.model_rank_gap_candidates(**identity, after=after, before=before)
        by_date: dict[date, dict[str, tuple[dict, SelectionRun]]] = {}
        for row in rows:
            target = row["target_trade_date"]
            if not after <= row["decision_as_of_trade_date"] < target < before:
                continue
            run = get_run(row["selection_run_id"])
            if _matches_frozen_selection(
                row, run, selection_runs[left["selection_run_id"]], left["package_id"], left["manifest_sha256"]
            ):
                by_date.setdefault(target, {}).setdefault(row["artifact_hash"], (row, run))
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
                }
            )
    return sorted([*contexts, *recovered], key=lambda row: row["target_trade_date"])
