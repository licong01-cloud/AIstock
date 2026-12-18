"""Reissue immutable completed facts under a successor's local day identities."""

from dataclasses import dataclass
from typing import Any

from .models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeCandidateArtifactPayloadV2,
    HistoricalRangeClaimedDayV1,
    HistoricalRangeContinuationV1,
    HistoricalRangeContractError,
    HistoricalRangeDayReceiptPayloadV2,
    HistoricalRangeDayStatus,
    HistoricalRangeDecisionMarkSetV1,
    HistoricalRangeEpisodeSnapshotFactV1,
    HistoricalRangeFrozenProgramV1,
    HistoricalRangeListItemFactV1,
    HistoricalRangeListVersionFactV1,
    HistoricalRangeSourceRevisionCatalogV1,
    HistoricalRangeSuccessfulDayReadbackV1,
    build_candidate_input_hash,
    build_day_input_hash_v3,
    derive_day_run_id,
    derive_episode_id,
    derive_list_content_hash,
    derive_prefixed_id,
)


INHERITED_EVIDENCE_KEY = "inherited_day_receipt"
INHERITED_PRODUCER = "advisory_historical_range_continuation_v1"


@dataclass(frozen=True)
class InheritedDay:
    candidate: HistoricalRangeCandidateArtifactPayloadV2
    candidate_ref: HistoricalRangeArtifactRefV1
    mark_ref: HistoricalRangeArtifactRefV1
    input_hash: str
    list_version: HistoricalRangeListVersionFactV1
    items: tuple[HistoricalRangeListItemFactV1, ...]
    episodes: tuple[HistoricalRangeEpisodeSnapshotFactV1, ...]
    terminal_status: HistoricalRangeDayStatus
    reason_codes: tuple[str, ...]


def verify_inherited_source(*, store, lineage, candidate, ordinal):
    evidence = candidate.raw_inference_receipt.get(INHERITED_EVIDENCE_KEY)
    prefix = lineage.prefixes.get(candidate.research_program_id) if lineage else None
    if prefix is None or ordinal > prefix.completed_days:
        if evidence is not None:
            raise ValueError("only days inside the sealed prefix can carry inherited evidence")
        return
    parent_day = derive_day_run_id(prefix.range_run_id, candidate.decision_trade_date, ordinal)
    if not isinstance(evidence, dict) or any(evidence.get(key) != value for key, value in {
        "batch_id": lineage.batch_id, "range_run_id": prefix.range_run_id, "day_run_id": parent_day,
    }.items()):
        raise ValueError("inherited candidate omits the exact parent day identity")
    ref = HistoricalRangeArtifactRefV1.model_validate(evidence["receipt"])
    envelope = store.load_readonly(ref)
    if (envelope.artifact_kind is not HistoricalRangeArtifactKind.DAY_RECEIPT
            or envelope.resolved_request_hash != lineage.resolved_request_hash
            or envelope.range_run_id != prefix.range_run_id or envelope.day_run_id != parent_day):
        raise ValueError("inherited receipt differs from its parent request/range/day")
    receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(envelope.payload)
    parent_candidate_envelope = store.load_readonly(receipt.candidate_artifact_ref)
    if (parent_candidate_envelope.artifact_kind is not HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT
            or parent_candidate_envelope.resolved_request_hash != lineage.resolved_request_hash
            or parent_candidate_envelope.range_run_id != prefix.range_run_id
            or parent_candidate_envelope.day_run_id != parent_day):
        raise ValueError("inherited candidate differs from the parent day receipt")
    parent_candidate = HistoricalRangeCandidateArtifactPayloadV2.model_validate(parent_candidate_envelope.payload)

    def economic_payload(payload):
        excluded = {"range_run_id", "day_run_id", "candidate_input_hash", "stage_closure_hash",
                    "raw_inference_receipt", "candidates"}
        values = payload.model_dump(mode="json", exclude=excluded)
        values["raw_inference_receipt"] = {key: value for key, value in payload.raw_inference_receipt.items()
                                           if key != INHERITED_EVIDENCE_KEY}
        values["candidates"] = [item.model_dump(mode="json", exclude={"day_run_id", "candidate_id",
                                                                     "candidate_content_hash"})
                                for item in payload.candidates]
        return values

    if economic_payload(parent_candidate) != economic_payload(candidate):
        raise ValueError("inherited candidate changed the parent's committed selection facts")
    if ordinal == prefix.completed_days:
        if (ref.semantic_content_hash != prefix.last_day_receipt_hash
                or receipt.list_version.list_content_hash != prefix.last_list_hash):
            raise ValueError("inherited final prefix receipt differs from the sealed continuation")


def reissue_inherited_day(
    *, store: Any, claim: HistoricalRangeClaimedDayV1, lineage: HistoricalRangeContinuationV1,
    program: HistoricalRangeFrozenProgramV1, catalog: HistoricalRangeSourceRevisionCatalogV1,
    readback: HistoricalRangeSuccessfulDayReadbackV1,
) -> InheritedDay:
    prefix = lineage.prefixes[claim.research_program_id]
    parent_id = derive_day_run_id(prefix.range_run_id, claim.decision_trade_date, claim.ordinal)
    parent = readback.receipt
    old_candidate = readback.candidate_payload
    source_envelope = store.load_readonly(readback.receipt_ref)
    if (not 1 <= claim.ordinal <= prefix.completed_days
            or readback.ordinal != claim.ordinal or readback.decision_trade_date != claim.decision_trade_date
            or parent.day_run_id != parent_id or parent.range_run_id != prefix.range_run_id
            or old_candidate.research_program_id != claim.research_program_id
            or source_envelope.resolved_request_hash != lineage.resolved_request_hash
            or (claim.ordinal == prefix.completed_days
                and (readback.receipt_ref.semantic_content_hash != prefix.last_day_receipt_hash
                     or parent.list_version.list_content_hash != prefix.last_list_hash))):
        raise HistoricalRangeContractError(
            "ADVISORY_HR_CONTINUATION_PREFIX_MISMATCH", "completed parent day differs from the frozen continuation prefix",
            context={"day_run_id": parent_id, "batch_id": lineage.batch_id},
        )
    candidates = [
        {**item.model_dump(mode="python", exclude={"candidate_content_hash"}),
         "day_run_id": claim.day_run_id,
         "candidate_id": derive_prefixed_id("ahc", {"day_run_id": claim.day_run_id, "symbol": item.symbol})}
        for item in old_candidate.candidates
    ]
    candidate_input = build_candidate_input_hash(
        range_run_id=claim.range_run_id, research_program_id=claim.research_program_id,
        decision_trade_date=claim.decision_trade_date, frozen_program_hash=str(program.frozen_program_hash),
        runtime_profile_hash=old_candidate.runtime_profile_hash, code_release_hash=program.code_release_hash,
        selection_semantics_hash=program.selection_semantics_hash, calendar_identity_hash=catalog.calendar_identity_hash,
        universe_identity_hash=old_candidate.universe_identity_hash,
        source_revision_catalog_hash=str(catalog.catalog_hash), query_contract_hash=catalog.query_contract_hash,
    )
    candidate = HistoricalRangeCandidateArtifactPayloadV2.model_validate({
        **old_candidate.model_dump(mode="python", exclude={"candidates"}),
        "range_run_id": claim.range_run_id, "day_run_id": claim.day_run_id,
        "candidate_input_hash": candidate_input, "candidates": candidates,
        "raw_inference_receipt": {
            **old_candidate.raw_inference_receipt,
            INHERITED_EVIDENCE_KEY: {"batch_id": lineage.batch_id, "range_run_id": prefix.range_run_id,
                                     "day_run_id": parent_id, "receipt": readback.receipt_ref.model_dump(mode="json")},
        },
        "stage_closure_hash": None,
    })
    mark_set = HistoricalRangeDecisionMarkSetV1.model_validate({
        **readback.decision_mark_set.model_dump(mode="python"),
        "range_run_id": claim.range_run_id, "day_run_id": claim.day_run_id,
        "upstream_request_ref": claim.request_ref, "predecessor_day_receipt_ref": claim.previous_day_receipt_ref,
        "mark_set_hash": None,
    })

    def publish(payload, kind, upstream):
        return store.publish_payload(
            artifact_kind=kind, producer_contract_version=INHERITED_PRODUCER,
            payload_schema_version=payload.schema_version, resolved_request_hash=claim.resolved_request_hash,
            range_run_id=claim.range_run_id, day_run_id=claim.day_run_id,
            payload=payload.model_dump(mode="json"),
            source_revision_refs=payload.source_revision_refs, upstream_refs=upstream,
        ).ref

    candidate_ref = publish(candidate, HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, (claim.request_ref,))
    mark_ref = publish(mark_set, HistoricalRangeArtifactKind.DECISION_MARK_SET,
                       (claim.request_ref,) + ((claim.previous_day_receipt_ref,) if claim.previous_day_receipt_ref else ()))
    day_input = build_day_input_hash_v3(
        candidate_input_hash=candidate_input, candidate_artifact_ref=candidate_ref, decision_mark_set_ref=mark_ref,
        decision_mark_policy_hash=mark_set.mark_policy_hash, previous_list_hash=claim.previous_list_hash,
        previous_day_receipt_ref=claim.previous_day_receipt_ref, list_semantics_version=claim.list_semantics_version,
        list_semantics_hash=claim.list_semantics_hash,
    )
    list_id = derive_prefixed_id("ahrl", {
        "day_run_id": claim.day_run_id, "day_input_hash": day_input, "list_semantics_hash": claim.list_semantics_hash,
    })
    episodes = []
    episode_ids = {}
    for episode in parent.episode_snapshots:
        episode_id = derive_episode_id(claim.range_run_id, episode.symbol, episode.enter_decision_trade_date,
                                       episode.entry_sequence)
        episode_ids[episode.episode_id] = episode_id
        episodes.append(HistoricalRangeEpisodeSnapshotFactV1.model_validate({
            **episode.model_dump(mode="python", exclude={"evidence_hash"}),
            "range_run_id": claim.range_run_id, "list_version_id": list_id, "episode_id": episode_id,
            "episode_snapshot_id": derive_prefixed_id("ahres", {
                "list_version_id": list_id, "episode_id": episode_id, "decision_trade_date": claim.decision_trade_date,
            }),
        }))
    items = tuple(HistoricalRangeListItemFactV1.model_validate({
        **item.model_dump(mode="python", exclude={"evidence_hash"}),
        "list_version_id": list_id,
        "list_item_id": derive_prefixed_id("ahrli", {
            "list_version_id": list_id, "symbol": item.symbol, "action": item.action.value,
        }),
        "episode_id": episode_ids[item.episode_id] if item.episode_id is not None else None,
    }) for item in parent.items)
    predecessor_hash = claim.previous_day_receipt_ref.semantic_content_hash if claim.previous_day_receipt_ref else None
    list_version = parent.list_version.model_copy(update={
        "list_version_id": list_id, "day_run_id": claim.day_run_id, "range_run_id": claim.range_run_id,
        "previous_list_version_id": claim.previous_list_version_id, "previous_list_hash": claim.previous_list_hash,
        "previous_day_receipt_hash": predecessor_hash,
        "summary_json": {
            **parent.list_version.summary_json, "decision_mark_set_ref": mark_ref.model_dump(mode="json"),
            "stage_closure_hash": candidate.stage_closure_hash, "previous_list_hash": claim.previous_list_hash,
            "previous_day_receipt_hash": predecessor_hash,
        },
    })
    list_version = list_version.model_copy(update={"list_content_hash": derive_list_content_hash(list_version, items, episodes)})
    return InheritedDay(candidate, candidate_ref, mark_ref, day_input, list_version, items, tuple(episodes),
                        HistoricalRangeDayStatus(parent.terminal_status), parent.reason_codes)
