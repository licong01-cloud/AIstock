"""Operation-local structures for canonical v2 outcome publication.

The durable envelope, artifact and fact bytes remain those of the existing
validated schemas. These structures are used only by the frozen evaluator and
are converted back through the strict public models on ordinary archive reads.
"""
from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import date
from hashlib import sha256
from typing import Any

import orjson

from .models import (
    ARTIFACT_ENVELOPE_SCHEMA_VERSION, OUTCOME_ARTIFACT_SCHEMA_VERSION_V2,
    HistoricalRangeArtifactKind, HistoricalRangeArtifactRefV1,
    HistoricalRangeEvaluationWindowType, HistoricalRangeOutcomeProjection,
    HistoricalRangeOutcomeRevisionReason, HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeSubjectType, require_sha256, derive_outcome_logical_id,
)


def primitive_bytes(value):
    return orjson.dumps(value, option=orjson.OPT_SORT_KEYS)


def primitive_hash(value):
    return sha256(primitive_bytes(value)).hexdigest()


def _ref_payload(ref):
    return ref.model_dump(mode="json") if ref is not None else None


@dataclass(frozen=True, slots=True)
class CompactOutcomeArtifact:
    payload: dict[str, Any]
    subject_ref: HistoricalRangeArtifactRefV1
    direct_upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    payload_bytes: bytes | memoryview

    @classmethod
    def create(cls, *, calculation_bytes=None, **values):
        refs = tuple(sorted(values["direct_upstream_refs"], key=lambda item: item.semantic_content_hash))
        subject, policy, predecessor = (values[name] for name in ("subject_ref", "policy_bundle_ref", "predecessor_outcome_ref"))
        if len(refs) != len({ref.semantic_content_hash for ref in refs}) or subject not in refs:
            raise ValueError("outcome artifact requires unique exact upstream refs including subject")
        if policy.artifact_kind is not HistoricalRangeArtifactKind.REQUEST or policy.payload_sha256 != values["policy_bundle_hash"] or policy not in refs:
            raise ValueError("outcome artifact lacks its exact frozen policy")
        if predecessor is not None and (predecessor.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME or predecessor not in refs):
            raise ValueError("outcome artifact lacks its exact predecessor")
        reasons = values["reason_codes"]
        if any(not value or value != value.strip() for value in reasons) or tuple(sorted(set(reasons))) != reasons:
            raise ValueError("outcome reason codes must be sorted and unique")
        calculations = values["calculation_results"]
        if (not calculations) != (values["maturity_status"] is HistoricalRangeOutcomeStatus.FAILED):
            raise ValueError("outcome maturity disagrees with its calculation results")
        if values["maturity_status"] is HistoricalRangeOutcomeStatus.FAILED and not reasons:
            raise ValueError("failed outcome lacks its reason")
        values = dict(values, schema_version=OUTCOME_ARTIFACT_SCHEMA_VERSION_V2,
                      subject_ref=_ref_payload(subject), policy_bundle_ref=_ref_payload(policy),
                      predecessor_outcome_ref=_ref_payload(predecessor),
                      direct_upstream_refs=[_ref_payload(ref) for ref in refs])
        for name in ("projection_group", "evaluation_window_type", "maturity_status"):
            values[name] = values[name].value
        for name in ("label_as_of_trade_date", "next_refresh_trade_date"):
            if values[name] is not None:
                values[name] = values[name].isoformat()
        values["reason_codes"] = list(reasons)
        values["calculation_results"] = list(calculations)
        if calculation_bytes is None:
            calculation_bytes = primitive_bytes(values["calculation_results"])
        if sha256(calculation_bytes).hexdigest() != values["calculation_result_set_hash"]:
            raise ValueError("calculation result set hash differs from the compact payload")
        prefix, marker, suffix = primitive_bytes(dict(values, calculation_results=None)).partition(b'"calculation_results":null')
        if not marker:
            raise ValueError("compact artifact lacks calculation results field")
        payload_bytes = prefix + b'"calculation_results":' + calculation_bytes + suffix
        return cls(values, subject, refs, payload_bytes)

    @property
    def schema_version(self):
        return self.payload["schema_version"]

    @property
    def outcome_input_hash(self):
        return self.payload["outcome_input_hash"]

    @property
    def calculation_results(self):
        return self.payload["calculation_results"]

    def model_dump(self, *, mode="python"):
        return self.payload


@dataclass(frozen=True, slots=True)
class CompactOutcomeEnvelope:
    payload: dict[str, Any]
    producer_contract_version: str
    payload_schema_version: str
    resolved_request_hash: str
    range_run_id: str
    upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    payload_sha256: str
    semantic_content_hash: str
    record_bytes: bytes
    payload_offset: int
    payload_size: int
    artifact_kind = HistoricalRangeArtifactKind.OUTCOME
    day_run_id = None
    source_revision_refs = ()

    @classmethod
    def create(cls, artifact, *, producer_contract_version, resolved_request_hash, range_run_id):
        require_sha256(resolved_request_hash, field_name="resolved_request_hash")
        if not range_run_id or not producer_contract_version:
            raise ValueError("outcome envelope requires exact run and contract identity")
        refs = tuple(sorted(artifact.direct_upstream_refs, key=lambda ref: (ref.artifact_kind.value, ref.semantic_content_hash, ref.relative_path)))
        payload_bytes = artifact.payload_bytes
        payload_hash = sha256(payload_bytes).hexdigest()
        header = {
            "schema_version": ARTIFACT_ENVELOPE_SCHEMA_VERSION,
            "artifact_kind": HistoricalRangeArtifactKind.OUTCOME.value,
            "producer_contract_version": producer_contract_version,
            "payload_schema_version": artifact.schema_version,
            "resolved_request_hash": resolved_request_hash,
            "range_run_id": range_run_id,
            "day_run_id": None,
            "source_revision_refs": [],
            "upstream_refs": [_ref_payload(ref) for ref in refs],
            "payload": None,
            "payload_sha256": payload_hash,
        }
        def with_payload(data):
            prefix, marker, suffix = primitive_bytes(data).partition(b'"payload":null')
            if not marker:
                raise ValueError("compact outcome envelope lacks its payload field")
            return prefix + b'"payload":' + payload_bytes + suffix
        semantic_hash = sha256(with_payload(header)).hexdigest()
        header["semantic_content_hash"] = semantic_hash
        record = with_payload(header) + b"\n"
        prefix, marker, _ = primitive_bytes(header).partition(b'"payload":null')
        if not marker:
            raise ValueError("compact outcome envelope lacks its payload field")
        return cls(artifact.payload, producer_contract_version, artifact.schema_version, resolved_request_hash,
                   range_run_id, refs, payload_hash, semantic_hash, record, len(prefix) + len(b'"payload":'), len(payload_bytes))

    def payload_view(self):
        return memoryview(self.record_bytes)[self.payload_offset:self.payload_offset+self.payload_size]

    def verify_record_bytes(self):
        document = self.model_dump(mode="json")
        payload_bytes = primitive_bytes(document.pop("payload"))
        if sha256(payload_bytes).hexdigest() != self.payload_sha256:
            raise ValueError("compact outcome payload changed after evaluation")
        document["payload"] = None
        prefix, marker, suffix = primitive_bytes(document).partition(b'"payload":null')
        if not marker or prefix + b'"payload":' + payload_bytes + suffix + b"\n" != self.record_bytes:
            raise ValueError("compact outcome envelope changed after publication")
        return self.record_bytes

    def model_dump(self, *, mode="json"):
        return {
            "schema_version": ARTIFACT_ENVELOPE_SCHEMA_VERSION, "artifact_kind": self.artifact_kind.value,
            "producer_contract_version": self.producer_contract_version, "payload_schema_version": self.payload_schema_version,
            "resolved_request_hash": self.resolved_request_hash, "range_run_id": self.range_run_id, "day_run_id": None,
            "source_revision_refs": [], "upstream_refs": [_ref_payload(ref) for ref in self.upstream_refs],
            "payload": self.payload, "payload_sha256": self.payload_sha256, "semantic_content_hash": self.semantic_content_hash,
        }


@dataclass(frozen=True, slots=True)
class CompactOutcomeFact:
    outcome_version_id: str
    outcome_logical_id: str
    outcome_version: int
    subject_type: HistoricalRangeOutcomeSubjectType
    subject_id: str
    projection: HistoricalRangeOutcomeProjection
    evaluation_window_type: HistoricalRangeEvaluationWindowType
    horizon_trade_days: int
    historical_range_policy_bundle_hash: str
    outcome_input_hash: str
    revision_reason: HistoricalRangeOutcomeRevisionReason
    producer_code_hash: str
    outcome_contract_version: str
    source_revision_set_hash: str
    predecessor_outcome_version_id: str | None
    predecessor_outcome_hash: str | None
    revision_evidence_ref: HistoricalRangeArtifactRefV1 | None
    revision_evidence_hash: str | None
    maturity_status: HistoricalRangeOutcomeStatus
    label_as_of_trade_date: date
    next_refresh_trade_date: date | None
    calculation_evidence_ref: HistoricalRangeArtifactRefV1 | None
    outcome_artifact_ref: HistoricalRangeArtifactRefV1
    outcome_json: dict[str, Any]
    validated_artifact: CompactOutcomeArtifact
    entry_execution_evidence_json: dict | None = None
    exit_execution_evidence_json: dict | None = None
    benchmark_hash: str | None = None
    cost_policy_hash: str | None = None
    corporate_action_hash: str | None = None
    outcome_content_hash: str | None = None

    def __post_init__(self):
        self._validate_identity()
        self._bind_content_hash()

    def _validate_identity(self):
        if self.outcome_logical_id != derive_outcome_logical_id(self.subject_type, self.subject_id, self.projection,
                self.evaluation_window_type, self.horizon_trade_days, self.historical_range_policy_bundle_hash):
            raise ValueError("outcome fact logical identity differs")
        if self.outcome_version == 1:
            if self.predecessor_outcome_version_id or self.predecessor_outcome_hash or self.revision_reason is not HistoricalRangeOutcomeRevisionReason.INITIAL:
                raise ValueError("initial outcome cannot carry predecessor identity")
        elif self.outcome_version < 1 or not self.predecessor_outcome_version_id or not self.predecessor_outcome_hash or self.revision_reason is HistoricalRangeOutcomeRevisionReason.INITIAL:
            raise ValueError("successor outcome lacks its predecessor identity")
        correction = self.revision_reason in (HistoricalRangeOutcomeRevisionReason.SOURCE_CORRECTION, HistoricalRangeOutcomeRevisionReason.CALCULATION_CORRECTION)
        if correction != (self.revision_evidence_ref is not None) or self.revision_evidence_hash != (self.revision_evidence_ref.semantic_content_hash if self.revision_evidence_ref else None):
            raise ValueError("outcome correction evidence differs")
        if self.outcome_artifact_ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME:
            raise ValueError("outcome artifact ref must be OUTCOME")
        if self.outcome_json != self.validated_artifact.payload:
            raise ValueError("outcome fact payload differs from its evaluated artifact")
        object.__setattr__(self, "maturity_status", HistoricalRangeOutcomeStatus(self.maturity_status))
        if isinstance(self.next_refresh_trade_date, str):
            object.__setattr__(self, "next_refresh_trade_date", date.fromisoformat(self.next_refresh_trade_date))
        checks = {
            "outcome_logical_id": self.outcome_logical_id, "outcome_version_id": self.outcome_version_id,
            "outcome_input_hash": self.outcome_input_hash, "projection_group": self.projection.value,
            "evaluation_window_type": self.evaluation_window_type.value, "horizon_trade_days": self.horizon_trade_days,
            "policy_bundle_hash": self.historical_range_policy_bundle_hash, "label_as_of_trade_date": self.label_as_of_trade_date.isoformat(),
            "source_revision_set_hash": self.source_revision_set_hash, "maturity_status": self.maturity_status.value,
            "next_refresh_trade_date": self.next_refresh_trade_date.isoformat() if self.next_refresh_trade_date else None,
            "producer_code_hash": self.producer_code_hash,
        }
        if any(self.outcome_json.get(name) != value for name, value in checks.items()):
            raise ValueError("outcome fact columns differ from the embedded V2 artifact")
        if (self.outcome_json["predecessor_outcome_ref"] is None) != (self.predecessor_outcome_version_id is None):
            raise ValueError("outcome fact predecessor differs from its artifact")
        if self.revision_evidence_ref is not None and self.revision_evidence_ref not in self.validated_artifact.direct_upstream_refs:
            raise ValueError("outcome fact correction evidence is absent from the artifact")

    def _bind_content_hash(self):
        fields_json = self.model_dump(mode="json", exclude={"outcome_content_hash", "outcome_json"})
        fields_json["outcome_json"] = None
        prefix, marker, suffix = primitive_bytes(fields_json).partition(b'"outcome_json":null')
        if not marker:
            raise ValueError("compact outcome fact has no artifact payload field")
        digest_builder = sha256(prefix + b'"outcome_json":')
        digest_builder.update(self.validated_artifact.payload_bytes)
        digest_builder.update(suffix)
        digest = digest_builder.hexdigest()
        if self.outcome_content_hash is not None and self.outcome_content_hash != digest:
            raise ValueError("outcome content hash differs")
        object.__setattr__(self, "outcome_content_hash", digest)

    @property
    def canonical_outcome_json(self):
        return self.outcome_json

    def model_dump(self, *, mode="json", exclude=()):
        result = {field.name: getattr(self, field.name) for field in fields(self)
                  if field.name not in exclude and field.name != "validated_artifact"}
        if mode == "json":
            for name in ("revision_evidence_ref", "calculation_evidence_ref", "outcome_artifact_ref"):
                if name in result:
                    result[name] = _ref_payload(result[name])
            for name in ("subject_type", "projection", "evaluation_window_type", "revision_reason", "maturity_status"):
                if name in result:
                    result[name] = result[name].value
            for name in ("label_as_of_trade_date", "next_refresh_trade_date"):
                if name in result and result[name] is not None:
                    result[name] = result[name].isoformat()
        return result


@dataclass(frozen=True, slots=True)
class PublishedOutcomeArtifact:
    """Only the fields needed after the exact record has been sealed."""

    payload: dict
    subject_ref: HistoricalRangeArtifactRefV1
    direct_upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    calculation_results: tuple[Any, ...]


@dataclass(frozen=True, slots=True)
class SealedOutcomeArtifact(PublishedOutcomeArtifact):
    """Compact fields with an exact view of the archived full payload bytes."""

    payload_bytes: memoryview


@dataclass(frozen=True, slots=True)
class SealedOutcomeEnvelope:
    producer_contract_version: str
    payload_schema_version: str
    resolved_request_hash: str
    range_run_id: str
    upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    payload_sha256: str
    semantic_content_hash: str
    record_bytes: bytes


def reduce_candidate_calculations(calculations):
    fields = (
        "projection", "maturity_status", "outcome_event_status", "entry_status",
        "missing_source_receipt_hash", "owner", "observed_holding_trading_days",
        "scheduled_maturity_ts", "projection_value_decimal", "decision_trade_date",
        "horizon_trading_days", "reason_codes",
    )
    result = []
    for raw in calculations:
        reduced = {key: raw[key] for key in fields}
        reduced["owner"] = {key: raw["owner"].get(key) for key in ("symbol", "canonical_signal_id")}
        result.append(reduced)
    return tuple(result)


class PublishedOutcomeFact(CompactOutcomeFact):
    """Worker-validated fact whose full immutable record is in the bundle."""

    def __post_init__(self):
        self._validate_identity()
        require_sha256(self.outcome_content_hash, field_name="outcome_content_hash")


@dataclass(frozen=True, slots=True)
class PublishedOutcomeEnvelope:
    payload: dict
    producer_contract_version: str
    payload_schema_version: str
    resolved_request_hash: str
    range_run_id: str
    upstream_refs: tuple[HistoricalRangeArtifactRefV1, ...]
    payload_sha256: str
    semantic_content_hash: str
    record_sha256: str
    transport_sha256: str | None
    artifact_kind = HistoricalRangeArtifactKind.OUTCOME
    day_run_id = None
    source_revision_refs = ()

    @staticmethod
    def _transport_hash(fact, *, record_sha256, payload_sha256, semantic_content_hash, upstream_refs):
        return primitive_hash({
            "fact": fact.model_dump(mode="json"),
            "calculations": fact.validated_artifact.calculation_results,
            "upstream_refs": [_ref_payload(ref) for ref in upstream_refs],
            "record_sha256": record_sha256,
            "payload_sha256": payload_sha256,
            "semantic_content_hash": semantic_content_hash,
        })

    @classmethod
    def from_sealed(cls, fact, envelope, *, compact_payload, bind_individual_proof=True):
        # The worker has constructed the full typed-equivalent fact, including
        # its exact archive content digest. Preserve the fields consumed by
        # summary/aggregate readers, and discard the bulky valuation evidence.
        calculations = fact.validated_artifact.calculation_results
        if not isinstance(fact.validated_artifact, PublishedOutcomeArtifact):
            calculations = reduce_candidate_calculations(calculations)
        artifact = PublishedOutcomeArtifact(compact_payload, fact.validated_artifact.subject_ref,
                                           fact.validated_artifact.direct_upstream_refs, tuple(calculations))
        values = {field.name: getattr(fact, field.name) for field in fields(fact)}
        values.update(outcome_json=compact_payload, validated_artifact=artifact)
        transported = PublishedOutcomeFact(**values)
        record_hash = sha256(envelope.record_bytes).hexdigest()
        digest = (cls._transport_hash(transported, record_sha256=record_hash, payload_sha256=envelope.payload_sha256,
                                      semantic_content_hash=envelope.semantic_content_hash, upstream_refs=envelope.upstream_refs)
                  if bind_individual_proof else None)
        return transported, cls(compact_payload, envelope.producer_contract_version, envelope.payload_schema_version,
                                envelope.resolved_request_hash, envelope.range_run_id, envelope.upstream_refs,
                                envelope.payload_sha256, envelope.semantic_content_hash, record_hash, digest)

    def verify_fact(self, fact):
        if (not isinstance(fact, PublishedOutcomeFact) or fact.outcome_json != self.payload
                or fact.outcome_artifact_ref.semantic_content_hash != self.semantic_content_hash
                or fact.outcome_artifact_ref.payload_sha256 != self.payload_sha256
                or fact.outcome_artifact_ref.producer_contract_version != self.producer_contract_version
                or fact.outcome_artifact_ref.payload_schema_version != self.payload_schema_version
                or fact.validated_artifact.subject_ref.model_dump(mode="json") != self.payload["subject_ref"]):
            raise ValueError("published outcome transport does not match its exact fact")
        if self._transport_hash(fact, record_sha256=self.record_sha256, payload_sha256=self.payload_sha256,
                                semantic_content_hash=self.semantic_content_hash,
                                upstream_refs=self.upstream_refs) != self.transport_sha256:
            raise ValueError("published outcome compact proof differs from the sealed worker result")
