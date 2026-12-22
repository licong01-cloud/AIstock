"""Compact outcome-set receipts with dual-format reference recovery."""
from __future__ import annotations

from collections import defaultdict
from heapq import merge
from typing import Iterable

import orjson

from backend.services.historical_storage_core.bundle_cas import BundleRecord
from .canonical import canonical_json_bytes, canonical_sequence_sha256
from .models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeOutcomeBundleRefV2,
    HistoricalRangeOutcomeRefreshReceiptV1,
    HistoricalRangeOutcomeRefreshReceiptV2,
    HistoricalRangeSummaryArtifactV3,
)


def _entry_ref(manifest_sha256, entry):
    metadata = entry["ref_metadata"]
    return HistoricalRangeArtifactRefV1(
        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
        relative_path=f"outcome-bundles/{manifest_sha256}.jsonl.zst",
        file_sha256=manifest_sha256,
        semantic_content_hash=entry["identity"],
        payload_sha256=entry["outcome_content_hash"],
        producer_contract_version=metadata["producer_contract_version"],
        payload_schema_version=metadata["payload_schema_version"],
    )


def _descriptor(manifest_sha256, reader, *, reference_index=False):
    return HistoricalRangeOutcomeBundleRefV2(
        manifest_sha256=manifest_sha256,
        record_count=len(reader.entries),
        ordered_stream_sha256=reader.ordered_record_sha256,
        reference_index=reference_index,
    )


def _entries(store, bundle_refs):
    def stream(reader, descriptor):
        for entry in reader.entries.values():
            yield (entry["outcome_logical_id"], entry["outcome_content_hash"],
                   entry["identity"], descriptor.manifest_sha256, descriptor.reference_index)

    streams = []
    for descriptor in bundle_refs:
        reader = store._bundle_reader(descriptor.manifest_sha256)
        if (len(reader.entries) != descriptor.record_count
                or reader.ordered_record_sha256 != descriptor.ordered_stream_sha256):
            raise ValueError("outcome reference set descriptor differs from bundle manifest")
        # Retain only the merge keys. A range can span many manifests and a
        # generator closing over each reader would pin every full index.
        streams.append(iter(tuple(stream(reader, descriptor))))
    seen = set()
    for logical, content_hash, identity, manifest, reference_index in merge(*streams):
        if identity in seen:
            raise ValueError("outcome reference set contains a duplicate artifact")
        seen.add(identity)
        yield logical, content_hash, identity, manifest, reference_index


def _reference_set_digest(store, bundle_refs):
    return canonical_sequence_sha256(
        (logical, content_hash)
        for logical, content_hash, *_ in _entries(store, bundle_refs)
    )


def describe_outcome_refs(store, refs: Iterable[HistoricalRangeArtifactRefV1]):
    """Describe whole bundles directly and index only legacy or partial membership."""
    fast_describe = getattr(store, "describe_committed_outcome_refs", None)
    if fast_describe is not None:
        refs = tuple(refs)
        committed = fast_describe(refs)
        if committed is not None:
            return committed
    groups = defaultdict(list)
    indexed = []
    for ref in refs:
        if store.is_bundle_ref(ref):
            groups[ref.file_sha256].append(ref)
        else:
            indexed.append(ref)
    descriptors = []
    for manifest_sha, members in groups.items():
        reader = store._bundle_reader(manifest_sha)
        if len(members) == len(reader.entries) and all(
            _entry_ref(manifest_sha, reader.entries[ref.semantic_content_hash]) == ref for ref in members
        ):
            descriptors.append(_descriptor(manifest_sha, reader))
        else:
            indexed.extend(members)
    if indexed:
        entries = []
        for ref in indexed:
            if store.is_bundle_ref(ref):
                reader = store._bundle_reader(ref.file_sha256)
                entry = reader.entries[ref.semantic_content_hash]
                if _entry_ref(ref.file_sha256, entry) != ref:
                    raise ValueError("partial outcome reference differs from exact bundle record")
                logical = entry["outcome_logical_id"]
            else:
                envelope = store.load_readonly(ref)
                logical = envelope.payload["outcome_logical_id"]
            entries.append(BundleRecord(
                identity=ref.semantic_content_hash, logical_id=logical,
                content_hash=ref.payload_sha256,
                raw=canonical_json_bytes(ref.model_dump(mode="json")) + b"\n",
            ))
        result = store._bundles.publish(sorted(entries, key=lambda entry: (
            entry.logical_id, entry.content_hash, entry.identity,
        )))
        descriptors.append(_descriptor(
            result.manifest_sha256, store._bundle_reader(result.manifest_sha256),
            reference_index=True,
        ))
    bundles = tuple(sorted(descriptors, key=lambda item: item.manifest_sha256))
    return bundles, _reference_set_digest(store, bundles)


def iter_outcome_refs(store, receipt):
    if not isinstance(receipt, HistoricalRangeOutcomeRefreshReceiptV2):
        yield from receipt.outcome_refs
        return
    yield from iter_reference_set(store, receipt.bundle_refs, receipt.outcome_set_merkle_sha256)


def iter_reference_set(store, bundle_refs, digest):
    if _reference_set_digest(store, bundle_refs) != digest:
        raise ValueError("outcome reference set stream digest differs")
    for descriptor in bundle_refs:
        reader = store._bundle_reader(descriptor.manifest_sha256)
        for entry in reader.entries.values():
            if descriptor.reference_index:
                raw = reader.read(entry["identity"])
                ref = HistoricalRangeArtifactRefV1.model_validate(orjson.loads(raw))
                if (ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME
                        or ref.semantic_content_hash != entry["identity"]
                        or ref.payload_sha256 != entry["outcome_content_hash"]):
                    raise ValueError("outcome index record identity differs")
                yield ref
            else:
                yield _entry_ref(descriptor.manifest_sha256, entry)


def parse_refresh_receipt(payload):
    if payload.get("schema_version") == "advisory_historical_range_outcome_refresh_receipt_v2":
        return HistoricalRangeOutcomeRefreshReceiptV2.model_validate(payload)
    return HistoricalRangeOutcomeRefreshReceiptV1.model_validate(payload)


def make_refresh_receipt(store, *, compact: bool, outcome_refs=(), **fields):
    if not compact:
        return HistoricalRangeOutcomeRefreshReceiptV1(outcome_refs=outcome_refs, **fields)
    bundles, digest = describe_outcome_refs(store, outcome_refs)
    return HistoricalRangeOutcomeRefreshReceiptV2(
        bundle_refs=bundles, outcome_set_merkle_sha256=digest, **fields,
    )


def receipt_upstream_refs(receipt):
    if isinstance(receipt, HistoricalRangeOutcomeRefreshReceiptV1):
        return tuple((*receipt.outcome_refs, *receipt.summary_refs))
    # V2 binds outcome manifests in its hashed payload and retains summary refs
    # using the existing typed upstream envelope contract.
    return receipt.summary_refs


def summary_upstream_refs(artifact):
    return (
        (() if isinstance(artifact, HistoricalRangeSummaryArtifactV3) else artifact.covered_outcome_refs)
        + ((artifact.predecessor_summary_ref,) if artifact.predecessor_summary_ref is not None else ())
    )


def iter_summary_outcome_refs(store, artifact):
    if not isinstance(artifact, HistoricalRangeSummaryArtifactV3):
        yield from artifact.covered_outcome_refs
        return
    refs = sorted(iter_reference_set(store, artifact.covered_bundle_refs, artifact.covered_outcome_merkle_sha256),
                  key=lambda item: item.semantic_content_hash)
    if len(refs) != artifact.covered_outcome_count or canonical_sequence_sha256(
        ref.model_dump(mode="json") for ref in refs
    ) != artifact.covered_outcome_set_hash:
        raise ValueError("compact summary outcome coverage differs from exact refs")
    yield from refs
