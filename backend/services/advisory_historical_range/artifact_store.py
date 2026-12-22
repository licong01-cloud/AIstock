"""Explicit-root immutable CAS for Phase 1R historical-range artifacts."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import stat
import tempfile
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from typing import Any, Sequence

from backend.services.historical_storage_core.bundle_cas import BundleCAS, BundleRecord

from backend.services.advisory_historical_range.canonical import canonical_json_bytes, canonical_json_sha256
from .outcome_fast_contract import CompactOutcomeEnvelope, PublishedOutcomeEnvelope
from backend.services.advisory_historical_range.models import (
    REASON_ARTIFACT_COLLISION,
    REASON_ARTIFACT_NOT_FOUND,
    REASON_ARTIFACT_ROOT_INVALID,
    REASON_ARTIFACT_TAMPERED,
    HistoricalRangeArtifactEnvelopeV1,
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeCandidateArtifactPayloadV2,
    HistoricalRangeContractError,
    HistoricalRangePlanningArtifactEnvelopeV1,
    HistoricalRangeSourceRevisionRefV1,
    sealed_json_view,
)


ARTIFACT_ROOT_ENV = "AISTOCK_ADVISORY_HISTORICAL_RANGE_ARTIFACT_ROOT"
_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
_logger = logging.getLogger(__name__)

_NAMESPACE_BY_KIND: dict[HistoricalRangeArtifactKind, str] = {
    HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN: "source-requirement-plans",
    HistoricalRangeArtifactKind.SOURCE_CATALOG_CHECKPOINT: "source-catalog-checkpoints",
    HistoricalRangeArtifactKind.HMM_BINDING_SET: "hmm-binding-sets",
    HistoricalRangeArtifactKind.REQUEST: "requests",
    HistoricalRangeArtifactKind.DATE_PLAN: "date-plans",
    HistoricalRangeArtifactKind.FROZEN_PROGRAM: "frozen-programs",
    HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT: "candidate-artifacts",
    HistoricalRangeArtifactKind.DECISION_MARK_SET: "decision-mark-sets",
    HistoricalRangeArtifactKind.DAY_RECEIPT: "day-receipts",
    HistoricalRangeArtifactKind.RANGE_RECEIPT: "range-receipts",
    HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT: "outcome-refresh-receipts",
    HistoricalRangeArtifactKind.DATASET_BRIDGE_RECEIPT: "dataset-bridge-receipts",
    HistoricalRangeArtifactKind.OUTCOME: "outcomes",
    HistoricalRangeArtifactKind.SUMMARY: "summaries",
    HistoricalRangeArtifactKind.DATASET_BRIDGE: "dataset-bridges",
}

HistoricalRangeStoredEnvelope = HistoricalRangeArtifactEnvelopeV1 | HistoricalRangePlanningArtifactEnvelopeV1

# The same immutable candidate/request is consumed by the producer, day
# executor, and repository. A hit still reads and hashes the complete file.
# Only previously validated, read-only objects are retained, bounded by bytes.
_READBACK_CACHE_LIMIT = 64 * 1024**2
_READBACK_CACHE: OrderedDict[tuple[Path, str, str, str], tuple[int, HistoricalRangeArtifactEnvelopeV1, HistoricalRangeCandidateArtifactPayloadV2 | None]] = OrderedDict()
_READBACK_CACHE_BYTES = 0
_READBACK_CACHE_LOCK = RLock()


@dataclass(frozen=True)
class StoredHistoricalRangeArtifact:
    ref: HistoricalRangeArtifactRefV1
    path: Path
    idempotent: bool
    envelope: HistoricalRangeStoredEnvelope


class HistoricalRangeArtifactStore:
    """Publish and load exact Phase 1R refs without scanning or replacement."""

    def __init__(self, *, root: Path) -> None:
        self._root = _validate_external_root(root)
        self._bundles = BundleCAS(self._root)
        self._bundle_readers = OrderedDict()
        self._bundle_reader_limit = 16
        self._bundle_reader_record_limit = 150_000
        self._bundle_reader_records = 0
        self._bundle_lock = RLock()
        self._root_identity_hash = canonical_json_sha256(
            {
                "schema_version": "advisory_historical_range_artifact_root_identity_v1",
                "resolved_path": _normalized_path_identity(self._root),
            }
        )

    @classmethod
    def from_environment(
        cls,
        *,
        environ: Mapping[str, str] | None = None,
    ) -> "HistoricalRangeArtifactStore":
        values = os.environ if environ is None else environ
        raw = str(values.get(ARTIFACT_ROOT_ENV, "")).strip()
        if not raw:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_ROOT_INVALID,
                f"{ARTIFACT_ROOT_ENV} must be explicitly configured",
            )
        return cls(root=Path(raw))

    @property
    def root(self) -> Path:
        return self._root

    @property
    def root_identity_hash(self) -> str:
        return self._root_identity_hash

    def publish(self, envelope: HistoricalRangeArtifactEnvelopeV1) -> StoredHistoricalRangeArtifact:
        return self._publish(envelope)

    @staticmethod
    def is_bundle_ref(ref: HistoricalRangeArtifactRefV1) -> bool:
        return (
            ref.artifact_kind is HistoricalRangeArtifactKind.OUTCOME
            and ref.relative_path == f"outcome-bundles/{ref.file_sha256}.jsonl.zst"
        )

    def publish_outcome_bundle(
        self, envelopes: Sequence[HistoricalRangeArtifactEnvelopeV1],
    ) -> tuple[StoredHistoricalRangeArtifact, ...]:
        if not envelopes:
            return ()
        if any(item.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME for item in envelopes):
            raise ValueError("outcome bundle may only contain OUTCOME artifacts")
        ordered = sorted(envelopes, key=lambda item: (
            item.payload["outcome_logical_id"], item.payload_sha256, item.semantic_content_hash,
        ))
        bundle = self._bundles.publish(
            BundleRecord(
                item.semantic_content_hash, item.payload["outcome_logical_id"],
                item.payload_sha256, item.record_bytes if isinstance(item, CompactOutcomeEnvelope)
                else canonical_json_bytes(item.model_dump(mode="json")) + b"\n",
                {"producer_contract_version": item.producer_contract_version,
                 "payload_schema_version": item.payload_schema_version},
            ) for item in ordered
        )
        # Validate the durable compressed file and its complete index once.
        reader = self._bundle_reader(bundle.manifest_sha256)
        if set(reader.entries) != {item.semantic_content_hash for item in envelopes}:
            raise ValueError("published outcome bundle index differs from the batch")
        return tuple(
            StoredHistoricalRangeArtifact(
                ref=HistoricalRangeArtifactRefV1(
                    artifact_kind=item.artifact_kind,
                    relative_path=bundle.manifest_path.relative_to(self._root).as_posix(),
                    producer_contract_version=item.producer_contract_version,
                    payload_schema_version=item.payload_schema_version,
                    semantic_content_hash=item.semantic_content_hash,
                    payload_sha256=item.payload_sha256,
                    file_sha256=bundle.manifest_sha256,
                ),
                path=bundle.manifest_path,
                idempotent=False,
                envelope=item,
            )
            for item in envelopes
        )

    def verify_published_outcome(self, stored: StoredHistoricalRangeArtifact) -> HistoricalRangeArtifactEnvelopeV1:
        return self.verify_published_outcomes((stored,))[0]

    def admit_candidate_bundle(self, published, seal):
        """Admit a worker-verified immutable manifest without hashing it twice."""
        from backend.services.historical_storage_core.bundle_cas import _check_namespace, _stamp

        path = self._root / "outcome-bundles" / f"{seal.manifest_sha256}.jsonl.zst"
        _check_namespace(self._root, path.parent)
        observed = _stamp(path)
        if observed != seal.file_stamp or len(published) != seal.record_count:
            raise ValueError("worker candidate bundle changed after immutable verification")
        for fact, stored in published:
            ref, envelope = stored.ref, stored.envelope
            if (not self.is_bundle_ref(ref) or stored.path != path
                    or ref.file_sha256 != seal.manifest_sha256
                    or envelope.semantic_content_hash != ref.semantic_content_hash
                    or envelope.payload_sha256 != ref.payload_sha256
                    or envelope.producer_contract_version != ref.producer_contract_version
                    or envelope.payload_schema_version != ref.payload_schema_version
                    or envelope.payload["outcome_logical_id"] != fact.outcome_logical_id):
                raise ValueError("worker bundle contains a different candidate record")
        return path, observed, path, observed

    def verify_published_outcomes(self, stored_batch):
        readers = {}
        verified = []
        with self._bundle_lock:
            for stored in stored_batch:
                ref, envelope = stored.ref, stored.envelope
                if not self.is_bundle_ref(ref) or not isinstance(envelope, (HistoricalRangeArtifactEnvelopeV1, CompactOutcomeEnvelope, PublishedOutcomeEnvelope)):
                    raise ValueError("publication proof does not reference an outcome bundle")
                if (envelope.artifact_kind != ref.artifact_kind or envelope.semantic_content_hash != ref.semantic_content_hash
                        or envelope.payload_sha256 != ref.payload_sha256 or envelope.producer_contract_version != ref.producer_contract_version
                        or envelope.payload_schema_version != ref.payload_schema_version):
                    raise ValueError("publication proof differs from its exact ref")
                reader = readers.get(ref.file_sha256)
                if reader is None:
                    reader = self._bundle_reader(ref.file_sha256)
                    readers[ref.file_sha256] = reader
                entry = reader.entries[ref.semantic_content_hash]
                if isinstance(envelope, PublishedOutcomeEnvelope):
                    record_sha = envelope.record_sha256
                elif isinstance(envelope, CompactOutcomeEnvelope):
                    # The record bytes are the exact published envelope. Its
                    # mutable in-memory payload must still match those bytes.
                    record = envelope.verify_record_bytes()
                    record_sha = hashlib.sha256(record).hexdigest()
                else:
                    record = canonical_json_bytes(envelope.model_dump(mode="json")) + b"\n"
                    record_sha = hashlib.sha256(record).hexdigest()
                if (entry["record_sha256"] != record_sha
                        or entry["outcome_logical_id"] != envelope.payload["outcome_logical_id"]
                        or entry["outcome_content_hash"] != ref.payload_sha256):
                    raise ValueError("published outcome proof differs from the immutable index")
                verified.append(envelope)
            for reader in readers.values():
                reader.verify_stamp()
        return tuple(verified)

    @staticmethod
    def compact_outcome_payload(ref, payload):
        if not HistoricalRangeArtifactStore.is_bundle_ref(ref):
            return payload
        return HistoricalRangeArtifactStore.compact_outcome_identity(payload, ref.semantic_content_hash)

    @staticmethod
    def compact_outcome_identity(payload, semantic_content_hash):
        # Preserve every column/subject/predecessor field used by the existing
        # PostgreSQL guards and indexes. The full typed artifact lives in CAS.
        keys = (
            "outcome_logical_id", "outcome_version_id", "outcome_input_hash",
            "projection_group", "evaluation_window_type", "horizon_trade_days",
            "policy_bundle_hash", "label_as_of_trade_date", "source_revision_set_hash",
            "maturity_status", "next_refresh_trade_date", "producer_code_hash",
            "subject_ref", "predecessor_outcome_ref",
        )
        # The exact complete locator is already a separately indexed DB
        # column. Keep its semantic identity here without storing the same
        # path and three digests a second time in outcome_json.
        return {**{key: payload.get(key) for key in keys},
                "outcome_bundle_ref": semantic_content_hash}

    def restore_outcome_payload(self, ref, payload):
        if not self.is_bundle_ref(ref):
            return payload
        full = self.load_readonly(ref).payload
        expected = self.compact_outcome_payload(ref, full)
        if payload != expected and payload != {**expected, "outcome_bundle_ref": ref.model_dump(mode="json")}:
            raise ValueError("compact outcome DB identity differs from its exact bundle record")
        return full

    def _bundle_reader(self, manifest_sha256):
        with self._bundle_lock:
            reader = self._bundle_readers.get(manifest_sha256)
            if reader is None:
                reader = self._bundles.open(manifest_sha256)
                self._bundle_readers[manifest_sha256] = reader
                self._bundle_reader_records += len(reader.entries)
                while len(self._bundle_readers) > 1 and (len(self._bundle_readers) > self._bundle_reader_limit
                        or self._bundle_reader_records > self._bundle_reader_record_limit):
                    _, evicted = self._bundle_readers.popitem(last=False)
                    self._bundle_reader_records -= len(evicted.entries)
            else:
                reader.verify_stamp()
                self._bundle_readers.move_to_end(manifest_sha256)
            return reader

    def bundle_stamp(self, ref: HistoricalRangeArtifactRefV1) -> tuple:
        with self._bundle_lock:
            reader = self._bundle_reader(ref.file_sha256)
            if ref.semantic_content_hash not in reader.entries:
                raise ValueError("outcome bundle lacks the exact record")
            return (reader.manifest_path, reader.manifest_stamp, reader.bundle_path, reader.bundle_stamp)

    def publish_planning(
        self,
        envelope: HistoricalRangePlanningArtifactEnvelopeV1,
    ) -> StoredHistoricalRangeArtifact:
        return self._publish(envelope)

    def _publish(self, envelope: HistoricalRangeStoredEnvelope) -> StoredHistoricalRangeArtifact:
        identity = str(envelope.semantic_content_hash)
        content = canonical_json_bytes(envelope.model_dump(mode="json")) + b"\n"
        destination = self._destination(envelope.artifact_kind, identity)
        try:
            destination.parent.mkdir(parents=True, exist_ok=True)
            _assert_contained(path=destination, root=self._root)
            _assert_no_reparse_path(path=destination.parent, root=self._root)
        except HistoricalRangeContractError:
            raise
        except OSError as exc:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_ROOT_INVALID,
                "unable to prepare historical-range artifact namespace",
                context={"artifact_kind": envelope.artifact_kind.value, "errno": exc.errno},
            ) from exc
        if destination.exists():
            return self._existing(envelope=envelope, destination=destination, expected=content)

        temporary: Path | None = None
        try:
            descriptor, name = tempfile.mkstemp(
                prefix=f".{identity}.",
                suffix=".tmp",
                dir=destination.parent,
            )
            temporary = Path(name)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            if not _publish_no_replace(source=temporary, target=destination):
                return self._existing(envelope=envelope, destination=destination, expected=content)
            persisted = self._read_bytes(destination)
            if persisted != content:
                raise HistoricalRangeContractError(
                    REASON_ARTIFACT_TAMPERED,
                    "historical-range artifact readback differs from canonical bytes",
                    context={"artifact_kind": envelope.artifact_kind.value, "identity": identity},
                )
            loaded = self._parse_exact(
                raw=persisted,
                expected_kind=envelope.artifact_kind,
                expected_identity=identity,
            )
            return self._stored(loaded, destination, persisted, idempotent=False)
        except HistoricalRangeContractError:
            raise
        except OSError as exc:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_ROOT_INVALID,
                "unable to publish historical-range artifact",
                context={"artifact_kind": envelope.artifact_kind.value, "errno": exc.errno},
            ) from exc
        finally:
            if temporary is not None:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError as exc:
                    _logger.warning(
                        "historical_range_artifact_temp_cleanup_failed artifact_kind=%s identity_prefix=%s errno=%s",
                        envelope.artifact_kind.value,
                        identity[:12],
                        exc.errno,
                    )

    def publish_payload(
        self,
        *,
        artifact_kind: HistoricalRangeArtifactKind,
        producer_contract_version: str,
        payload_schema_version: str,
        resolved_request_hash: str,
        payload: dict[str, Any],
        range_run_id: str | None = None,
        day_run_id: str | None = None,
        source_revision_refs: tuple[HistoricalRangeSourceRevisionRefV1, ...] = (),
        upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...] = (),
    ) -> StoredHistoricalRangeArtifact:
        return self.publish(
            HistoricalRangeArtifactEnvelopeV1(
                artifact_kind=artifact_kind,
                producer_contract_version=producer_contract_version,
                payload_schema_version=payload_schema_version,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=day_run_id,
                source_revision_refs=source_revision_refs,
                upstream_refs=upstream_refs,
                payload=payload,
            )
        )

    def publish_planning_payload(
        self,
        *,
        artifact_kind: HistoricalRangeArtifactKind,
        planning_identity_hash: str,
        batch_id: str,
        catalog_generation: int,
        producer_contract_version: str,
        payload_schema_version: str,
        payload: dict[str, Any],
    ) -> StoredHistoricalRangeArtifact:
        return self.publish_planning(
            HistoricalRangePlanningArtifactEnvelopeV1(
                artifact_kind=artifact_kind,
                planning_identity_hash=planning_identity_hash,
                batch_id=batch_id,
                catalog_generation=catalog_generation,
                producer_contract_version=producer_contract_version,
                payload_schema_version=payload_schema_version,
                payload=payload,
            )
        )

    def load(self, ref: HistoricalRangeArtifactRefV1) -> HistoricalRangeArtifactEnvelopeV1:
        envelope = self._load(ref, planning=False)
        if not isinstance(envelope, HistoricalRangeArtifactEnvelopeV1):
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "planning artifact was loaded through the sealed artifact API",
            )
        return envelope

    def load_readonly(self, ref: HistoricalRangeArtifactRefV1) -> HistoricalRangeArtifactEnvelopeV1:
        """Internal read path; ordinary load keeps its mutable-copy contract."""
        envelope = self._load(ref, planning=False, readonly=True)
        if not isinstance(envelope, HistoricalRangeArtifactEnvelopeV1):
            raise HistoricalRangeContractError(REASON_ARTIFACT_TAMPERED,
                                               "planning artifact was loaded through the sealed artifact API")
        return envelope

    def load_planning(self, ref: HistoricalRangeArtifactRefV1) -> HistoricalRangePlanningArtifactEnvelopeV1:
        envelope = self._load(ref, planning=True)
        if not isinstance(envelope, HistoricalRangePlanningArtifactEnvelopeV1):
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "sealed artifact was loaded through the planning artifact API",
            )
        return envelope

    def _load(
        self,
        ref: HistoricalRangeArtifactRefV1,
        *,
        planning: bool,
        readonly: bool = False,
    ) -> HistoricalRangeStoredEnvelope:
        raw = self._read_ref_bytes(ref)
        file_sha256 = ref.file_sha256
        key = (self._root, ref.relative_path, file_sha256, ref.semantic_content_hash)
        with _READBACK_CACHE_LOCK:
            cached = _READBACK_CACHE.get(key) if readonly else None
            if cached is not None:
                _READBACK_CACHE.move_to_end(key)
        envelope = cached[1] if cached is not None else self._parse_exact(
            raw=raw,
            expected_kind=ref.artifact_kind,
            expected_identity=ref.semantic_content_hash,
            expected_planning=planning,
        )
        if (
            envelope.artifact_kind is not ref.artifact_kind
            or envelope.semantic_content_hash != ref.semantic_content_hash
            or
            envelope.producer_contract_version != ref.producer_contract_version
            or envelope.payload_schema_version != ref.payload_schema_version
            or envelope.payload_sha256 != ref.payload_sha256
        ):
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "artifact contract metadata differs from its exact ref",
                context={"relative_path": ref.relative_path},
            )
        if readonly and cached is None:
            return self._remember_readback(key, len(raw), envelope)
        return envelope

    def verify_ref_bytes(self, ref: HistoricalRangeArtifactRefV1) -> None:
        """Verify the exact bytes of a ref whose canonical content was already validated."""
        self._read_ref_bytes(ref)

    def _read_ref_bytes(self, ref: HistoricalRangeArtifactRefV1) -> bytes:
        if self.is_bundle_ref(ref):
            try:
                with self._bundle_lock:
                    reader = self._bundle_reader(ref.file_sha256)
                    raw = reader.read(ref.semantic_content_hash)
            except FileNotFoundError as exc:
                raise HistoricalRangeContractError(REASON_ARTIFACT_NOT_FOUND,
                    "exact outcome bundle is unavailable") from exc
            except (ValueError, KeyError, OSError) as exc:
                raise HistoricalRangeContractError(REASON_ARTIFACT_TAMPERED,
                    "outcome bundle verification failed") from exc
            return raw
        destination = self._destination(ref.artifact_kind, ref.semantic_content_hash)
        if ref.relative_path != destination.relative_to(self._root).as_posix():
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "artifact ref path differs from its content-addressed identity",
                context={"relative_path": ref.relative_path},
            )
        raw = self._read_bytes(destination)
        file_sha256 = hashlib.sha256(raw).hexdigest()
        if file_sha256 != ref.file_sha256:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "artifact raw file hash differs from its exact ref",
                context={"relative_path": ref.relative_path},
            )
        return raw

    @staticmethod
    def _remember_readback(key, size, envelope):
        global _READBACK_CACHE_BYTES
        frozen = envelope.model_copy(update={"payload": sealed_json_view(envelope.payload)})
        if size <= _READBACK_CACHE_LIMIT and isinstance(frozen, HistoricalRangeArtifactEnvelopeV1):
            with _READBACK_CACHE_LOCK:
                existing = _READBACK_CACHE.pop(key, None)
                if existing is not None:
                    _READBACK_CACHE_BYTES -= existing[0]
                while _READBACK_CACHE and _READBACK_CACHE_BYTES + size > _READBACK_CACHE_LIMIT:
                    _, (removed, _, _) = _READBACK_CACHE.popitem(last=False)
                    _READBACK_CACHE_BYTES -= removed
                _READBACK_CACHE[key] = (size, frozen, None)
                _READBACK_CACHE_BYTES += size
        return frozen

    def validated_candidate_payload(self, envelope, ref: HistoricalRangeArtifactRefV1):
        """Reuse the typed validation of exactly the immutable envelope already read."""
        if envelope.artifact_kind is not HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT:
            raise ValueError("candidate payload requires a candidate artifact")
        if (envelope.semantic_content_hash != ref.semantic_content_hash
                or envelope.payload_sha256 != ref.payload_sha256):
            raise ValueError("candidate payload envelope differs from its exact ref")
        key = (self._root, ref.relative_path, ref.file_sha256, ref.semantic_content_hash)
        with _READBACK_CACHE_LOCK:
            cached = _READBACK_CACHE.get(key)
            if cached is not None and cached[1] is envelope and cached[2] is not None:
                return cached[2]
        payload = HistoricalRangeCandidateArtifactPayloadV2.model_validate(envelope.payload)
        if cached is None or cached[1] is not envelope:
            return payload
        payload = payload.model_copy(update={
            "candidates": tuple(fact.model_copy(update={"component_lineage_json": sealed_json_view(fact.component_lineage_json)})
                                for fact in payload.candidates),
            "raw_signal_semantic_header": sealed_json_view(payload.raw_signal_semantic_header),
            "raw_inference_receipt": sealed_json_view(payload.raw_inference_receipt),
            "stage_trace": sealed_json_view(payload.stage_trace),
        })
        with _READBACK_CACHE_LOCK:
            current = _READBACK_CACHE.get(key)
            if current is not None and current[1] is envelope:
                _READBACK_CACHE[key] = (current[0], envelope, payload)
        return payload

    def _existing(
        self,
        *,
        envelope: HistoricalRangeStoredEnvelope,
        destination: Path,
        expected: bytes,
    ) -> StoredHistoricalRangeArtifact:
        persisted = self._read_bytes(destination)
        if persisted != expected:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_COLLISION,
                "same historical-range artifact identity already contains different bytes",
                context={
                    "artifact_kind": envelope.artifact_kind.value,
                    "semantic_content_hash": envelope.semantic_content_hash,
                },
            )
        loaded = self._parse_exact(
            raw=persisted,
            expected_kind=envelope.artifact_kind,
            expected_identity=str(envelope.semantic_content_hash),
        )
        return self._stored(loaded, destination, persisted, idempotent=True)

    def _stored(
        self,
        envelope: HistoricalRangeStoredEnvelope,
        path: Path,
        raw: bytes,
        *,
        idempotent: bool,
    ) -> StoredHistoricalRangeArtifact:
        ref = HistoricalRangeArtifactRefV1(
            artifact_kind=envelope.artifact_kind,
            relative_path=path.relative_to(self._root).as_posix(),
            producer_contract_version=envelope.producer_contract_version,
            payload_schema_version=envelope.payload_schema_version,
            semantic_content_hash=str(envelope.semantic_content_hash),
            payload_sha256=str(envelope.payload_sha256),
            file_sha256=hashlib.sha256(raw).hexdigest(),
        )
        if isinstance(envelope, HistoricalRangeArtifactEnvelopeV1) and envelope.artifact_kind in {
            HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, HistoricalRangeArtifactKind.REQUEST,
        }:
            self._remember_readback((self._root, ref.relative_path, ref.file_sha256, ref.semantic_content_hash), len(raw), envelope)
        return StoredHistoricalRangeArtifact(ref=ref, path=path, idempotent=idempotent, envelope=envelope)

    def _read_bytes(self, path: Path) -> bytes:
        try:
            _assert_contained(path=path, root=self._root)
            _assert_no_reparse_path(path=path, root=self._root)
            return path.read_bytes()
        except HistoricalRangeContractError:
            raise
        except FileNotFoundError as exc:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_NOT_FOUND,
                "exact historical-range artifact ref is unavailable",
                context={"relative_path": _safe_relative(path, self._root)},
            ) from exc
        except OSError as exc:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "historical-range artifact cannot be read safely",
                context={"relative_path": _safe_relative(path, self._root), "errno": exc.errno},
            ) from exc

    @staticmethod
    def _parse_exact(
        *,
        raw: bytes,
        expected_kind: HistoricalRangeArtifactKind,
        expected_identity: str,
        expected_planning: bool | None = None,
    ) -> HistoricalRangeStoredEnvelope:
        try:
            document = json.loads(raw.decode("utf-8"))
            planning = document.get("schema_version") == "advisory_historical_range_planning_artifact_envelope_v1"
            if expected_planning is not None and planning is not expected_planning:
                raise ValueError("artifact envelope kind differs from the requested API")
            envelope = (
                HistoricalRangePlanningArtifactEnvelopeV1.model_validate(document)
                if planning
                else HistoricalRangeArtifactEnvelopeV1.model_validate(document)
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "stored historical-range artifact is not a valid canonical envelope",
            ) from exc
        if envelope.artifact_kind is not expected_kind or envelope.semantic_content_hash != expected_identity:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "stored artifact identity differs from its path/ref",
            )
        canonical = canonical_json_bytes(envelope.model_dump(mode="json")) + b"\n"
        if canonical != raw:
            raise HistoricalRangeContractError(
                REASON_ARTIFACT_TAMPERED,
                "stored historical-range artifact is not canonical JSON",
            )
        return envelope

    def _destination(self, kind: HistoricalRangeArtifactKind, identity: str) -> Path:
        identity = _require_sha256(identity)
        return self._root / _NAMESPACE_BY_KIND[kind] / f"{identity}.json"


def _validate_external_root(root: Path) -> Path:
    expanded = root.expanduser()
    if not expanded.is_absolute():
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "historical-range artifact root must be an absolute path",
        )
    prospective = expanded.resolve(strict=False)
    repository_root = Path(__file__).resolve().parents[3]
    try:
        prospective.relative_to(repository_root)
    except ValueError:
        pass
    else:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "historical-range artifact root must be outside the repository",
        )

    existing_ancestor = expanded
    while not existing_ancestor.exists() and existing_ancestor != existing_ancestor.parent:
        existing_ancestor = existing_ancestor.parent
    _assert_existing_path_has_no_reparse(existing_ancestor)
    try:
        expanded.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "historical-range artifact root cannot be created",
            context={"errno": exc.errno},
        ) from exc
    _assert_existing_path_has_no_reparse(expanded)
    try:
        resolved = expanded.resolve(strict=True)
    except OSError as exc:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "historical-range artifact root cannot be resolved",
        ) from exc
    if not resolved.is_dir():
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "historical-range artifact root must be a directory",
        )
    return resolved


def _publish_no_replace(*, source: Path, target: Path) -> bool:
    if os.name == "nt":
        import ctypes

        move_file_ex = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move_file_ex.argtypes = (ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint32)
        move_file_ex.restype = ctypes.c_int
        if move_file_ex(str(source), str(target), 0x00000008):
            return True
        error_code = ctypes.get_last_error()
        if error_code in {80, 183}:
            return False
        raise ctypes.WinError(error_code)
    try:
        os.link(source, target)
    except FileExistsError:
        return False
    directory_fd = os.open(target.parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return True


def _assert_contained(*, path: Path, root: Path) -> None:
    try:
        parent = path.parent.resolve(strict=True)
        (parent / path.name).relative_to(root)
    except (OSError, ValueError) as exc:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_TAMPERED,
            "historical-range artifact path escapes its configured root",
        ) from exc


def _assert_no_reparse_path(*, path: Path, root: Path) -> None:
    try:
        relative = path.relative_to(root)
    except ValueError as exc:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_TAMPERED,
            "historical-range artifact path escapes its configured root",
        ) from exc
    current = root
    _assert_path_node_not_reparse(current)
    for part in relative.parts:
        current = current / part
        _assert_path_node_not_reparse(current)


def _assert_existing_path_has_no_reparse(path: Path) -> None:
    resolved_parts = path.parts
    if not resolved_parts:
        return
    current = Path(path.anchor)
    _assert_path_node_not_reparse(current)
    for part in resolved_parts[1:]:
        current = current / part
        _assert_path_node_not_reparse(current)


def _assert_path_node_not_reparse(path: Path) -> None:
    try:
        attributes = os.lstat(path)
    except OSError as exc:
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "artifact root/path contains an unreadable component",
            context={"path": str(path), "errno": exc.errno},
        ) from exc
    if stat.S_ISLNK(attributes.st_mode) or (
        getattr(attributes, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_ROOT_INVALID,
            "artifact root/path cannot traverse a symlink or reparse point",
            context={"path": str(path)},
        )


def _require_sha256(value: str) -> str:
    normalized = str(value or "").strip().lower()
    if len(normalized) != 64 or any(character not in "0123456789abcdef" for character in normalized):
        raise HistoricalRangeContractError(
            REASON_ARTIFACT_TAMPERED,
            "artifact identity must be lowercase sha256",
        )
    return normalized


def _normalized_path_identity(path: Path) -> str:
    value = str(path).replace("\\", "/")
    return value.casefold() if os.name == "nt" else value


def _safe_relative(path: Path, root: Path) -> str:
    try:
        return path.relative_to(root).as_posix()
    except ValueError:
        return "<outside-root>"
