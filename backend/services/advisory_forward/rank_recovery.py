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
from backend.services.canonical_pit_inference_boundary import InferencePitMode
from backend.services.data_integrity.contracts import digest as input_digest
from backend.services.data_integrity.inputs import InputReadinessError, ready_binding, verify_capture
from backend.services.selection_center.canonical_pit_runtime import (
    CANONICAL_PIT_RUNTIME_LEASE_KEY,
    CANONICAL_PIT_RUNTIME_PROFILE_KEY,
    SelectionPitRuntimeLease,
)
from backend.services.selection_center.industry_provider import industry_info_from_candidate
from backend.services.selection_center.models import SelectionCandidate, SelectionMode, SelectionRun, SelectionRunStatus
from backend.services.selection_center.prospective_evidence import SourceReadReceipt, canonical_evidence_json_sha256
from backend.services.selection_center.risk_policy import RiskDecision, StPitRiskDecisionProvider, StockRiskPolicyService
from backend.services.selection_center.runtime_profile import (
    SelectionRuntimeProfile,
    parse_selection_runtime_profile,
    runtime_profile_config_sha256,
    validate_runtime_profile_binding,
)
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.strategy_package.selection_artifact import (
    SELECTION_SCORE_ARTIFACT_CONTRACT_V2,
    SelectionScoreArtifact,
    _semantic_source_receipt_entries,
    selection_artifact_runtime_hash_v2,
)
from backend.services.trading_core.errors import DataUnavailableError, HMMRuntimeUnavailableError, RuntimeConfigInvalidError


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SHA = re.compile("[0-9a-f]{64}")
_READINESS = "input_readiness_by_package"
_ST_ACTION_ORDER = {
    "delist_event": 0, "delisted": 0, "paused_listing": 0, "delisting_confirmed": 0,
    "st_negative": 1, "st_restore": 2,
}
REASON_SEQUENCE_INCOMPLETE = "ADVISORY_FORWARD_MODEL_EVALUATION_SEQUENCE_INCOMPLETE"
_INVALID_RECORD = (ValueError, TypeError, KeyError, OverflowError, RuntimeConfigInvalidError,
                   HMMRuntimeUnavailableError, InputReadinessError)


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
        if key == "action_date" and value.get("known_date") and (
            fact == target.isoformat() or (value.get("source_table") == "market.stock_universe_pit_events"
                                            and cutoff < date.fromisoformat(fact) <= target)
        ):
            continue  # canonical known-target action, known_date is still checked
        if key.endswith("_dates") and (not isinstance(fact, list) or any(
            (day := _local_day(item)) is None or day > cutoff for item in fact
        )):
            return False
        if key.endswith(("_date", "_at", "_time", "_timestamp", "_as_of", "_asof", "_ts")) or key in {
            "date", "timestamp", "as_of", "asof", "eligible_start", "eligible_end", "effective_from", "known_since",
            "start", "end", "effective_to", "visible_from", "available_from",
        }:
            if fact is None and key in {"selection_entry_price_time", "current_price_time", "quote_date"}:
                continue
            day = _local_day(fact)
            if day is None or day > cutoff:
                return False
        if not _visible(fact, cutoff, target, context=key in ("context", "event_risk")):
            return False
    return True


def _partition_versions(refs: list, start: str, end: str) -> dict:
    versions = {}
    if not isinstance(refs, list):
        raise ValueError("missing partition list")
    for ref in refs:
        if not isinstance(ref, dict):
            raise ValueError("invalid partition")
        dataset = ref["dataset"]
        fact = ref.get("fact_date", ref.get("trade_date"))
        revision = ref["data_revision"]
        if (not isinstance(dataset, str) or not dataset.strip()
                or date.fromisoformat(fact).isoformat() != fact or not start <= fact <= end
                or ref.get("trade_date", fact) != fact or (dataset, fact) in versions
                or type(revision) is not int or revision < 0):
            raise ValueError("inconsistent partition identity")
        versions[dataset, fact] = revision
    return versions


def _capture_matches(capture: dict, binding: dict | None, clock: Mapping, cutoff: date, lease) -> bool:
    day = cutoff.isoformat()
    if (not isinstance(capture, dict) or capture.get("end") != day
            or date.fromisoformat(capture["start"]).isoformat() != capture["start"] or capture["start"] > day
            or capture.get("universe_sha256", clock["universe_input_hash"]) != clock["universe_input_hash"]
            or capture.get("external_fallback_allowed", False) is not False
            or capture.get("model_compute_in_transaction", False) is not False
            or not isinstance(capture.get("pit_identity", {}), dict)):
        return False
    # Only the rolling identity has an optional snapshot date. Keep the original
    # capture (including explicit nulls) for verify_capture and all digest checks.
    pit = capture.get("pit_identity", {}).copy()
    if pit.get("mode") == InferencePitMode.ROLLING_RUNTIME:
        if not lease or any(pit.get(k) != v for k, v in lease.items() if k != "schema_version"):
            return False
        as_of = pit.pop("universe_as_of", None)
        if as_of is not None and (date.fromisoformat(as_of).isoformat() != as_of or as_of > day):
            return False
    if not _visible({**capture, "pit_identity": pit}, cutoff, cutoff):
        return False
    if "input_revision_sha256" in capture:
        # capture_inputs hashes the snapshot before inference adds PIT, universe and readiness.
        snapshot = {k: capture[k] for k in ("schema_version", "start", "end", "partition_refs",
                    "ledger_available", "snapshot_kind", "model_compute_in_transaction")}
        if input_digest(snapshot) != capture["input_revision_sha256"]:
            return False
    versions = _partition_versions(capture.get("partition_refs", []), capture["start"], day)
    if binding is None:
        return "readiness_binding_sha256" not in capture
    verify_capture(binding, capture)
    # verify_capture tolerates absent ledger rows for legacy reads. Forward recovery
    # must prove each revision in the certified dataset x trading-day window.
    expected = _partition_versions(binding["partition_refs"], capture["start"], day)
    return (capture.get("readiness_binding_sha256") == binding["binding_sha256"]
            and capture.get("ledger_available", True) is True and versions == expected)


def _input_context_matches(score: SelectionScoreArtifact, config: dict, clock: dict, cutoff: date, lease) -> bool:
    binding = None
    if _READINESS in config:
        bindings = config[_READINESS]
        if not isinstance(bindings, dict) or set(bindings) != {score.package_id}:
            return False
        binding = bindings[score.package_id]
        if (not isinstance(binding, dict) or binding.get("binding_id") != score.package_id
                or binding.get("manifest_sha256") != score.manifest_sha256
                or binding.get("data_date") != cutoff.isoformat() or binding.get("consumer") != "ADVISORY"
                or not isinstance(binding.get("global_pit"), dict) or not isinstance(binding.get("dependencies"), dict)
                or not isinstance(binding.get("input_scope", {}), dict)
                or not _visible(binding, cutoff, cutoff)):
            return False
        scope = binding.get("input_scope")
        if scope is not None and (scope.get("decision_date") != cutoff.isoformat()
                                  or scope.get("universe_sha256") != clock["universe_input_hash"]
                                  or scope.get("member_count") != score.universe_count):
            return False
        if lease is not None and any(
            binding["global_pit"].get(key) != value for key, value in lease.items() if key != "schema_version"
        ):
            return False
        refs = _partition_versions(binding["partition_refs"], date.min.isoformat(), cutoff.isoformat())
        datasets = binding["dependencies"]["datasets"]
        window = binding["dependencies"]["window_trading_days"]
        days = {day for _, day in refs}
        if (not days or max(days) != cutoff.isoformat() or type(window) is not int or window != len(days)
                or not isinstance(datasets, list) or len(datasets) != len(set(datasets))
                or {dataset for dataset, _ in refs} != set(datasets) or len(refs) != window * len(datasets)
                or ready_binding(binding) != binding):
            return False

    # A multi-alpha producer can retain the snapshots on its legs instead of the parent.
    components = score.metadata.get("component_artifacts")
    windows = clock.get("per_leg_window_lineage", {})
    contexts = [(clock, clock)]
    if components is not None:
        if not isinstance(components, dict) or not windows or set(components) != set(windows):
            return False
        for leg, component in components.items():
            if not isinstance(component, dict):
                return False
            contexts.append((component["input_context"], windows[leg]))
            seeds = component.get("seed_input_evidence", {})
            if not isinstance(seeds, dict):
                return False
            contexts.extend((seed["input_context"], windows[leg]) for seed in seeds.values())
    for context, window in contexts:
        if (not isinstance(context, dict) or any(context.get(k) != clock[k] for k in (
                "requested_trade_date", "effective_trade_date", "score_trade_date", "universe_input_hash"))
                or (context is not clock and any(context.get(k) != v for k, v in window.items()))):
            return False
        facts = {k: v for k, v in context.items() if k not in ("requested_trade_date", "input_capture")
                 and not (k == "reference_price_trade_date" and v is None)}
        if not _visible(facts, cutoff, cutoff):
            return False
        if "input_capture" in context:
            capture = context["input_capture"]
            if not _capture_matches(capture, binding, clock, cutoff, lease):
                return False
            if context.get("window_start_date", capture["start"]) != capture["start"]:
                return False
        elif binding is not None and (context is not clock or not components):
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
        if receipt.source_role in ("trading_calendar", "market_history", "fundamental_moneyflow"):
            if window.get("window_start_date", partition[0]) != partition[0]:
                return False
            capture = clock.get("input_capture")
            if isinstance(capture, Mapping) and capture.get("start") != partition[0]:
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


def _check_st_decision(decision: RiskDecision, risk: dict, run: SelectionRun, cutoff: str) -> None:
    """Reconstruct the candidate decision from the D universe and D-known actions on T."""
    lease = run.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
    observed = date.fromisoformat(cutoff)
    source, = decision.source_events
    if (source.get("source_table") != StPitRiskDecisionProvider.source_name
            or source.get("visible_trade_date") != cutoff or source.get("target_trade_date") != run.trade_date.isoformat()
            or type(source.get("activation_generation")) is not int
            or any(source.get(k) != lease[k] for k in ("authority_id", "activation_generation", "universe_key", "rule_version"))):
        raise ValueError("ST evidence differs from the frozen PIT authority or session")
    # Canonical order is action day, then terminal, negative, restore.
    terminal = blocked = False
    previous = (observed, 0)
    for event in source["known_target_events"]:
        action, priority = date.fromisoformat(event["action_date"]), _ST_ACTION_ORDER[event["event_kind"]]
        if (event.get("source_table") != "market.stock_universe_pit_events"
                or not observed < action <= run.trade_date or (action, priority) < previous
                or date.fromisoformat(event["known_date"]) > observed
                or any(event.get(k) != lease[k] for k in ("universe_key", "rule_version"))
                or any(event.get(k, decision.symbol) != decision.symbol for k in ("symbol", "ts_code"))):
            raise ValueError("invalid known ST action")
        previous = (action, priority)
        terminal = terminal or priority == 0
        blocked = terminal or event["event_kind"] == "st_negative"
    actions = sorted(risk["hard_actions"])
    if blocked:
        if (source.get("event_type") != "st_pit_not_eligible" or source.get("risk_level") != "P0_BLOCK"
                or source.get("action") != actions or "eligible_start" in source or "eligible_end" in source):
            raise ValueError("inconsistent ST exclusion")
    elif (not date.fromisoformat(source["eligible_start"]) <= observed <= date.fromisoformat(source["eligible_end"])
          or any(k in source for k in ("event_type", "risk_level", "action"))):
        raise ValueError("missing ST eligibility at cutoff")
    if decision != RiskDecision(symbol=decision.symbol, source_events=[source],
                                can_buy=not blocked or "block_buy" not in actions,
                                reason_codes=["st_pit_not_eligible"] if blocked else []):
        raise ValueError("ST decision contradicts retained facts")


def _risk_decision(event: dict, symbol: str, risk: dict, run: SelectionRun, cutoff: str, *, blocked: bool) -> RiskDecision:
    if not isinstance(event, dict):
        raise ValueError("missing risk context")
    decision = RiskDecision.model_validate(
        {"symbol": symbol, **{k: event[k] for k in RiskDecision.model_fields if k != "symbol"}}, strict=True,
    )
    if (decision.can_buy == blocked or any(e.get(k, symbol) != symbol
            for e in decision.source_events for k in ("symbol", "ts_code"))
            or not all(isfinite(v) for v in (decision.score_multiplier, decision.score_delta, decision.rank_penalty))):
        raise ValueError("inconsistent risk decision")
    if not risk.get("enabled"):
        if decision != RiskDecision(symbol=symbol):
            raise ValueError("disabled risk policy cannot change the roster")
    elif not decision.source_events or (blocked and "block_buy" not in risk["hard_actions"]):
        raise ValueError("unproven risk policy decision")
    elif "st_pit" in risk["providers"]:
        _check_st_decision(decision, risk, run, cutoff)
    if (decision.score_multiplier != 1 or decision.score_delta or decision.rank_penalty
            or decision.max_weight_multiplier is not None):
        if not risk.get("score_overlay", {}).get("enabled") or "event_signal_policy" not in risk["providers"]:
            raise ValueError("score adjustment outside the frozen risk policy")
    return decision


def _tradability_exclusion(item, profile: dict, identity: dict, cutoff: str) -> bool:
    context = item.context
    if (context.get("package_id") != identity["package_id"]
            or context.get("manifest_sha256") != identity["manifest_sha256"]
            or context.get("raw_rank") != item.rank):
        return False
    if item.reason == "outside_selection_top_k":
        return (item.source == "runtime_profile.selection.top_k" and context.get("top_k") == 40
                and context.get("trade_date") == identity["trade_date"].isoformat())
    if item.reason == "suspended_by_suspend_d":
        authority = context.get("suspension_day_authority", {})
        return (profile["tradability"]["exclude_suspended"] and item.source == "market.suspend_d"
                and context.get("suspend_type") == "S" and context.get("trade_date") == cutoff
                and isinstance(authority, dict) and authority.get("ts_code", item.symbol) == item.symbol
                and authority.get("trade_date", cutoff) == cutoff)
    if item.reason == "industry_blacklisted":
        industry = industry_info_from_candidate(item.symbol, context)
        return (item.source == "runtime_profile.industry_blacklist" and industry is not None
                and context.get("industry_trade_date", context.get("trade_date")) == cutoff
                and context.get("industry_blacklist") == profile["industry_blacklist"]
                and industry.match_blacklist(profile["industry_blacklist"]) ==
                (context.get("matched_blacklist"), context.get("matched_level")))
    return False


def _matches_score_rows(score: SelectionScoreArtifact, run: SelectionRun, package: str) -> bool:
    """Account for the raw prefix (including ties), then check risk and tradability order."""
    rows = {item["symbol"]: item for item in score.scores_json}
    selected = sorted(run.package_results[package], key=lambda c: c.rank)
    picked = {c.symbol: c for c in selected}
    excluded = run.excluded_results.get(package, [])
    removed = {c.symbol: c for c in excluded}
    if (any(not isinstance(s, str) or not s or s.strip() != s for s in rows)
            or len({s.upper() for s in rows}) != score.score_count
            or not picked.keys().isdisjoint(removed) or len(removed) != len(excluded)
            or not (picked.keys() | removed.keys()) <= rows.keys()
            or any(type(r["rank"]) is not int or type(r["score"]) not in (int, float) or not isfinite(r["score"])
                   for r in rows.values())
            or sorted(r["rank"] for r in rows.values()) != list(range(1, score.score_count + 1))
            or score.top_score_symbol not in rows or rows[score.top_score_symbol]["rank"] != 1):
        return False
    boundary = rows[selected[-1].symbol]
    last_rank = max(rows[s]["rank"] for s in picked)
    marginal = min(boundary["score"], selected[-1].score)
    if any(rows[s]["rank"] <= last_rank or rows[s]["score"] >= marginal
           for s in rows.keys() - picked.keys() - removed.keys()):
        return False

    profile = run.runtime_config["package_runtime_configs"][package]["runtime_profile"]
    hmm, risk = profile["hmm"], profile["risk_policy"]
    identity = dict(package_id=package, manifest_sha256=score.manifest_sha256, trade_date=run.trade_date)
    cutoff = run.runtime_config["selection_artifact_config"]["cutoff_date"]
    before_risk, decisions, blocks = [], {}, {}
    for symbol, raw in rows.items():
        candidate = picked.get(symbol)
        exclusion = removed.get(symbol)
        if not candidate and not exclusion:
            continue  # strictly below the admitted raw boundary, no tradability inspection required
        base, rank = raw["score"], raw["rank"]
        if candidate:
            details = candidate.component_scores
            if (not isinstance(raw.get("component_scores", {}), dict)
                    or type(details.get("raw_rank")) is not int or details["raw_rank"] != rank
                    or any(details.get(k) != v for k, v in raw.get("component_scores", {}).items())):
                return False
        if hmm.get("enabled"):
            # A coefficient without the original snapshot or a missing leg's
            # adjustment cannot prove which rows reached the risk stage.
            overlay = candidate.component_scores.get("hmm") if candidate else None
            if (not isinstance(overlay, dict) or overlay.get("enabled") is not True
                    or not hmm.get("model_snapshot_id") or overlay.get("model_snapshot_id") != hmm["model_snapshot_id"]
                    or overlay.get("effective_trade_date", overlay.get("trade_date")) != cutoff
                    or overlay.get("signal_preset") != hmm["signal_preset"]
                    or overlay.get("raw_rank") != rank or overlay.get("raw_score") != base
                    or type(overlay.get("coefficient")) not in (int, float) or not isfinite(overlay["coefficient"])):
                return False
            base *= overlay["coefficient"]
        elif candidate and "hmm" in candidate.component_scores:
            return False
        if candidate or (exclusion and exclusion.reason == "risk_policy_block_buy"):
            event = candidate.component_scores.get("event_risk") if candidate else exclusion.context
            decisions[symbol] = _risk_decision(event, symbol, risk, run, cutoff, blocked=not candidate)
            if exclusion:
                blocks[symbol] = exclusion
        elif not _tradability_exclusion(exclusion, profile, identity, cutoff):
            return False
        before_risk.append(SelectionCandidate(symbol=symbol, rank=rank, score=base))

    if hmm.get("enabled"):
        before_risk.sort(key=lambda c: (-c.score, c.rank, c.symbol))
        for position, item in enumerate(before_risk, 1):
            item.rank = position
    if (risk.get("enabled") and "event_signal_policy" in risk["providers"]
            and risk.get("score_overlay", {}).get("enabled") and len(decisions) != len(rows)):
        return False  # a missing adjustment may change the score ordering
    # Use the producer's pure transformation, never evaluate providers or read present-day risk data.
    ordered, rejected = StockRiskPolicyService().apply_to_candidates(
        candidates=before_risk, decisions=decisions, top_k=40, **identity,
    )
    if {c.symbol: c for c in rejected} != blocks:
        return False
    survivors = []
    for item in ordered:
        exclusion = removed.get(item.symbol)
        if exclusion:
            if (exclusion.rank != item.rank or exclusion.score != item.score
                    or (exclusion.reason == "outside_selection_top_k") != (len(survivors) == 40)):
                return False
        else:
            actual = picked[item.symbol]
            if (actual.score != item.score
                    or actual.component_scores["event_risk"] != item.component_scores["event_risk"]):
                return False
            survivors.append(item.symbol)
    return survivors == list(picked)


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
        parity = metadata.get("multi_alpha_parent_parity")
        if parity is not None or metadata.get("multi_alpha_parent_parity_hash") is not None:
            if (not isinstance(parity, dict)
                    or canonical_json_sha256(parity) != metadata.get("multi_alpha_parent_parity_hash")
                    or parity.get("parent_package_id") != package or parity.get("parent_manifest_sha256") != manifest
                    or set(parity["leg_ids"]) != set(clock["per_leg_window_lineage"])
                    or parity.get("combined_score_artifact_sha256") != score.artifact_sha256
                    or any(parity[k] != metadata.get(k) for k in (
                        "component_score_artifact_sha256", "combined_score_artifact_sha256", "weights",
                    ))):
                return False
        config.update(multi_alpha_final_topk=40, multi_alpha_provider_version=metadata["provider_version"])
    elif metadata.get("source_type") != "live_qe_model_inference_v1":
        return False
    if score.runtime_config_hash != selection_artifact_runtime_hash_v2({"selection_artifact_config": config}):
        return False

    return (
        _source_reads_match(score, clock, reads, cutoff)
        and _input_context_matches(score, config, clock, cutoff, run.runtime_config.get(CANONICAL_PIT_RUNTIME_LEASE_KEY))
        and _visible(score.scores_json, cutoff, target)
        and _matches_score_rows(score, run, package)
    )


def _matches_frozen_selection(
    row: dict, run: SelectionRun, reference: SelectionRun, package: str, manifest: str
) -> bool:
    # Only decode/validate already loaded candidate data here. Never fold a
    # repository or file access error into a missing-day diagnosis.
    try:
        return (reference.package_ids == [package] and reference.manifest_sha256_by_package == {package: manifest}
                and isinstance(reference.runtime_config, Mapping)
                and _valid_selection(row, run, package, manifest, previous=reference.runtime_config))
    except _INVALID_RECORD:
        return False


def locked_selection_matches(row: Mapping, packages: list, aggregate: list, excluded: list) -> bool:
    """Revalidate the retained facts after the epoch and source identity checks, without another connection."""
    try:
        package, manifest = row["package_id"], row["manifest_sha256"]
        if any((r["package_id"], r["manifest_sha256"]) != (package, manifest) for r in (*packages, *excluded)):
            return False
        run = SelectionRun(
            run_id=row["selection_run_id"], mode=row["mode"], status=row["status"], data_source=row["data_source"],
            trade_date=row["target_trade_date"], package_ids=row["package_ids"], runtime_config=row["retained_config"],
            created_at=row["run_created_at"], completed_at=row["run_completed_at"],
            manifest_sha256_by_package={package: manifest}, aggregate_results=aggregate,
            package_results={package: [dict(symbol=r["symbol"], rank=r["rank"], score=r["score"],
                                            component_scores=r["component_scores"]) for r in packages]},
            excluded_results={package: [dict(symbol=r["symbol"], rank=r["raw_rank"], score=r["score"],
                                             reason=r["reason"], source=r["source"], context=r["context"])
                                        for r in excluded]},
        )
        return _valid_selection(row, run, package, manifest)
    except _INVALID_RECORD:
        return False


def _selection_components(candidate: SelectionCandidate) -> dict:
    # These two fields are attached independently to the package and aggregate after DSE creation.
    return {k: v for k, v in candidate.component_scores.items()
            if k not in ("selection_result_display", "selection_price_guidance")}


def _valid_selection(
    row: Mapping, run: SelectionRun, package: str, manifest: str, *, previous: Mapping | None = None,
) -> bool:
    """Check the dated single-package Selection receipt and every retained result."""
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
        or run.manifest_sha256_by_package != {package: manifest}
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
    if not isinstance(config, Mapping):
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
    if not _matches_runtime(config, previous, payload, package, target, cutoff):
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
            and item.get("component_scores") == _selection_components(original) == _selection_components(result)
            for rank, (item, result, original) in enumerate(zip(selected, results, package_rows, strict=True), start=1)
        )
        and _score_inputs_match(row, run, package, manifest)
    )


def _valid_runtime_layer(config: dict) -> bool:
    # Parse legacy overrides separately. Normalization lets a profile shadow malformed overrides.
    objects = ("selection", "tradability", "risk_policy", "hmm", "daily_strategy_params", "package_runtime_configs",
               "runtime_profile", "runtime_profile_binding", "runtime_profile_activation",
               "selection_artifact_config", "selection_artifact", "runtime_variant", "model", "metadata",
               "qe_backtest_runtime_contract", "advisory_date_context", "point_in_time_context",
               "package_health", "package_weights", "validated_execution_policy", "daily_selection_evidence",
               CANONICAL_PIT_RUNTIME_LEASE_KEY, CANONICAL_PIT_RUNTIME_PROFILE_KEY)
    if any(key in config and not isinstance(config[key], dict) for key in objects):
        return False
    profile = config["runtime_profile"]
    SelectionRuntimeProfile.model_validate(profile, strict=True)
    overrides = {key: config[key] for key in SelectionRuntimeProfile.model_fields if key in config}
    SelectionRuntimeProfile.model_validate(overrides, strict=True)
    text_fields = ("hmm_config_id", "hmm_model_config_id", "hmm_model_snapshot_id", "hmm_model_version_id",
                   "hmm_signal_preset", "hmm_coefficients_path", "hmm_coefficients_file", "daily_strategy_id",
                   "runtime_config_scope", "selection_source")
    if (any(config.get(k) is not None and not isinstance(config[k], str) for k in text_fields)
            or any(key in config and type(config[key]) is not bool
                   for key in ("exclude_suspended", "enable_sector_hmm", "st_pit_authoritative"))
            or ("display_top_n" in config and (type(config["display_top_n"]) is not int
                                              or not 1 <= config["display_top_n"] <= 50))
            or ("sector_blacklist" in config and (not isinstance(config["sector_blacklist"], list)
                or not all(isinstance(item, str) for item in config["sector_blacklist"])))
            or ("top_k" in config and (type(config["top_k"]) is not int or config["top_k"] != 40))
            or profile.get("selection", {}).get("top_k") not in (None, 40)):
        return False
    parse_selection_runtime_profile(config)
    binding = validate_runtime_profile_binding(config)
    records = [binding]
    if "runtime_profile_activation" in config:
        records.append(config["runtime_profile_activation"])
    for record in records:
        if (not isinstance(record.get("profile_version_id"), str) or not record["profile_version_id"].strip()
                or not isinstance(record.get("config_sha256"), str) or not _SHA.fullmatch(record["config_sha256"])
                or any(record.get(key) is not None and not isinstance(record[key], str)
                       for key in ("activation_id", "profile_id", "profile_name", "source", "activated_by", "reason"))
                or (record.get("version_no") is not None and type(record["version_no"]) is not int)
                or ("trade_enabled" in record and record["trade_enabled"] is not True)):
            return False
    if "runtime_profile_activation" in config:
        activation = config["runtime_profile_activation"]
        cutoff = date.fromisoformat(config["selection_artifact_config"]["cutoff_date"])
        if binding["source"] != "runtime_config_activation" or not _visible(activation, cutoff, cutoff) or any(
            activation.get(key) != binding.get(key)
            for key in ("activation_id", "profile_id", "profile_name", "version_no")
        ):
            return False
    return binding["config_sha256"] == runtime_profile_config_sha256(config)


def _frozen_settings_match(config: dict, previous: Mapping, package: str) -> bool:
    children = previous.get("package_runtime_configs")
    if not isinstance(children, Mapping) or set(children) != {package} or previous.get("top_k") != 40:
        return False
    for current, frozen in ((config, previous), (config["package_runtime_configs"][package], children[package])):
        if not isinstance(frozen, Mapping) or not isinstance(frozen.get("selection_artifact_config"), Mapping):
            return False
        if any(current.get(key) != frozen.get(key) for key in (
            "runtime_profile", "qe_backtest_runtime_contract", "runtime_variant", "selection_artifact",
            "model", "metadata", CANONICAL_PIT_RUNTIME_PROFILE_KEY,
        )):
            return False
        # Daily inputs may advance, but a required binding must never disappear.
        artifact = current["selection_artifact_config"]
        expected = {**frozen["selection_artifact_config"], "cutoff_date": artifact["cutoff_date"]}
        if _READINESS in artifact:
            expected[_READINESS] = artifact[_READINESS]
        if expected != artifact:
            return False
    return True


def _matches_runtime(config: dict, previous: Mapping | None, payload: dict, package: str, target: str, cutoff: str) -> bool:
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

    children = config.get("package_runtime_configs")
    if not isinstance(children, Mapping) or set(children) != {package} or not isinstance(children[package], dict):
        return False
    child = children[package]
    lease = payload.get(CANONICAL_PIT_RUNTIME_LEASE_KEY)
    if lease is not None:
        SelectionPitRuntimeLease.from_mapping(lease).require_trade_date(date.fromisoformat(cutoff))
    for current in (config, child):
        if (
            not _valid_runtime_layer(current)
            or current.get(CANONICAL_PIT_RUNTIME_LEASE_KEY) != lease
            or current.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY) != config.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY)
            or (CANONICAL_PIT_RUNTIME_PROFILE_KEY in current) != (lease is not None)
            or not current.get("runtime_profile")
            or current.get("selection_artifact_config") != artifact
            or current.get("st_pit_authoritative") is not True
            or current.get("point_in_time_context") != pit
            or current.get("advisory_date_context") != dates
        ):
            return False
        if lease is not None:
            pointer = current.get(CANONICAL_PIT_RUNTIME_PROFILE_KEY)
            if not isinstance(pointer, Mapping) or pointer.get("authority_id") != lease.get("authority_id"):
                return False
    return (
        config.get("top_k") == 40
        and (previous is None or _frozen_settings_match(config, previous, package))
        and child.get("runtime_profile") == payload.get("runtime_profile")
        and child.get("runtime_profile_binding") == payload.get("runtime_profile_binding")
        and payload.get("runtime_profile_version_id") == child["runtime_profile_binding"]["profile_version_id"]
        and payload.get("runtime_profile_hash") == child["runtime_profile_binding"]["config_sha256"]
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
                    "rank_sha256": canonical_json_sha256([
                        {"symbol": c.symbol.upper(), "rank": c.rank, "score": c.score}
                        for c in sorted(run.aggregate_results, key=lambda c: c.rank)
                    ]),
                }
            )
    return sorted([*contexts, *recovered], key=lambda row: row["target_trade_date"])
