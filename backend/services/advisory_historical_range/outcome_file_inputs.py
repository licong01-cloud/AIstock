"""Prepare immutable R3 subject inputs once; reuse the native owner projection.

Only run/day control-plane metadata uses SQL. Candidate, episode and list facts
come from the original content-addressed artifacts, never a rerun of Selection.
"""
from __future__ import annotations

import json
import os
import tempfile

import orjson
from collections import OrderedDict
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from typing import Any

import psycopg2.extras

from .artifact_store import HistoricalRangeArtifactStore
from .canonical import canonical_json_bytes, canonical_json_sha256, canonical_json_text
from .models import (
    HistoricalRangeArtifactRefV1,
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactEnvelopeV1,
    HistoricalRangeContractError,
    HistoricalRangeCandidateArtifactPayloadV2,
    HistoricalRangeCandidateFactV1,
    HistoricalRangeAlphaMode,
    HistoricalRangeSourceRevisionRefV1,
    HistoricalRangeDayReceiptPayloadV2,
    HistoricalRangeOutcomeSubjectType,
    REASON_ARTIFACT_TAMPERED,
    sealed_json_view,
)
from .outcome_evaluator import PostgresHistoricalRangeOutcomeSubjectInputProvider
from .retrospective_projection import PostgresHistoricalRangeCandidateProjectionLoader
from backend.services.advisory_phase0a.policy import canonical_json_sha256 as phase1_sha256
from .summary_service import PostgresHistoricalRangeSummaryContextProvider


class HistoricalRangeOutcomeReadCache(HistoricalRangeArtifactStore):
    """Operation-local cache of validated, sealed artifacts; no asset copies.

    Cache keys include the complete ref. A changed file fails instead of being
    silently refreshed, and every caller still checks its own run/day/payload
    and upstream contracts. This is not exported to shared selection or LocalSIM.
    """
    def __init__(self, *, root, max_bytes=128 * 1024 * 1024, max_entries=4096,
                 max_verified_bytes=16 * 1024 * 1024, max_verified_entries=4096):
        super().__init__(root=root)
        if min(max_bytes, max_entries, max_verified_bytes, max_verified_entries) < 1:
            raise ValueError("artifact cache bounds must be positive")
        self._cache = OrderedDict()
        self._cached_bytes = 0
        self._max_bytes = max_bytes
        self._max_entries = max_entries
        self._verified_headers = OrderedDict()
        self._verified_bytes = 0
        self._max_verified_bytes = max_verified_bytes
        self._max_verified_entries = max_verified_entries
        self._frozen_candidate_headers = {}

    def load_frozen_candidate_inputs(self, ref):
        """Read an exact committed R3 candidate ref for outcome-only consumption.

        The entire envelope, payload digest and raw file digest are closed
        against the durable R3 ref. Only included rows are materialized as typed
        facts because excluded rows cannot become outcome subjects.
        """
        if ref.artifact_kind is not HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT:
            raise ValueError("frozen candidate projection requires a candidate artifact")
        path = self.root / ref.relative_path
        before = self._file_stamp(path)
        raw = self._read_ref_bytes(ref)
        # Canonical R3 envelopes place the payload between fixed outer keys.
        # The SHA of all bytes is already checked above. Keep the exclusion
        # universe out of Python objects while decoding the committed roster.
        payload_key = b',"payload":'
        payload_start = raw.find(payload_key) + len(payload_key)
        payload_end = raw.rfind(b'},"payload_schema_version":') + 1
        if payload_start <= len(payload_key) or payload_end <= payload_start:
            return self._load_full_candidate_inputs(ref)
        try:
            doc = orjson.loads(raw[:payload_start] + b'{}' + raw[payload_end:])
            doc.pop("payload")
            candidate_key = b',"candidates":['
            candidate_start = raw.find(candidate_key, payload_start, payload_end) + len(candidate_key)
            candidate_end = raw.rfind(b'],"code_release_hash":', payload_start, payload_end)
            if candidate_start <= payload_start or candidate_end < candidate_start:
                raise ValueError("candidate array has no canonical boundary")
            stage_key = b',"stage_trace":'
            stage_start = raw.find(stage_key, candidate_end, payload_end) + len(stage_key)
            stage_end = raw.rfind(b',"universe_count":', candidate_end, payload_end)
            if stage_start <= candidate_end or stage_end <= stage_start:
                raise ValueError("candidate stage trace lacks its canonical boundary")
            payload = orjson.loads(
                raw[payload_start:candidate_start] + raw[candidate_end:stage_start] + b'{}' + raw[stage_end:payload_end]
            )
            stage_raw = raw[stage_start:stage_end]
            if sha256(stage_raw).hexdigest() != payload["stage_closure_hash"]:
                raise ValueError("candidate stage trace SHA differs from frozen identity")
            stage_trace = _compact_stage_trace(orjson.loads(stage_raw), canonical_raw=True)
            candidate_marker = b'{"advisory_model_rank":'
            included_marker = b'"membership_status":"INCLUDED"'
            count = raw.count(candidate_marker, candidate_start, candidate_end)
            included_count = raw.count(included_marker, candidate_start, candidate_end)
            if (count != payload["raw_inference_receipt"]["score_count"]
                    or included_count != stage_trace["selection_effective"]["output_count"]):
                raise ValueError("candidate array layout differs from committed stage counts")
            included_rows = []
            offset = candidate_start
            while (position := raw.find(included_marker, offset, candidate_end)) >= 0:
                first = raw.rfind(candidate_marker, candidate_start, position)
                last = raw.find(b',' + candidate_marker, position, candidate_end)
                if first < candidate_start:
                    raise ValueError("included candidate lacks its canonical record boundary")
                row = orjson.loads(raw[first:last if last >= 0 else candidate_end])
                if row["membership_status"] != "INCLUDED":
                    raise ValueError("included candidate marker is ambiguous")
                included_rows.append(row)
                offset = position + len(included_marker)
        except (ValueError, KeyError, TypeError):
            # Any alternate historical layout uses the original full validator.
            return self._load_full_candidate_inputs(ref)

        # Reconstruct and validate the exact canonical envelope header, retaining
        # the original payload bytes for both cryptographic identity checks.
        declared_payload = doc.pop("payload_sha256")
        declared_semantic = doc.pop("semantic_content_hash")
        header = HistoricalRangeArtifactEnvelopeV1.model_validate({**doc, "payload": {}})
        fields = header.model_dump(mode="json")
        fields.update(payload_sha256=declared_payload, semantic_content_hash=declared_semantic, payload=None)
        prefix, marker, suffix = canonical_json_bytes(fields).partition(b'"payload":null')
        if not marker or not raw.startswith(prefix + b'"payload":') or not raw.endswith(suffix + b"\n"):
            raise ValueError("frozen candidate envelope header differs from canonical bytes")
        payload_bytes = memoryview(raw)[len(prefix) + len(b'"payload":'):-len(suffix)-1]
        if sha256(payload_bytes).hexdigest() != ref.payload_sha256 or declared_payload != ref.payload_sha256:
            raise ValueError("frozen candidate payload SHA differs")
        fields.pop("semantic_content_hash")
        prefix, marker, suffix = canonical_json_bytes(fields).partition(b'"payload":null')
        digest = sha256(prefix + b'"payload":')
        digest.update(payload_bytes)
        digest.update(suffix)
        if (not marker or digest.hexdigest() != ref.semantic_content_hash
                or declared_semantic != ref.semantic_content_hash
                or header.artifact_kind != ref.artifact_kind
                or header.producer_contract_version != ref.producer_contract_version
                or header.payload_schema_version != ref.payload_schema_version):
            raise ValueError("frozen candidate envelope identity differs")
        included = {}
        for row in included_rows:
            fact = HistoricalRangeCandidateFactV1.model_validate(row)
            if fact.candidate_id in included:
                raise ValueError("frozen included candidate identity is duplicated")
            included[fact.candidate_id] = fact
        compact = FrozenCandidateOwnerInputs(
            range_run_id=payload["range_run_id"], day_run_id=payload["day_run_id"],
            decision_trade_date=date.fromisoformat(payload["decision_trade_date"]),
            package_id=payload["package_id"], manifest_sha256=payload["manifest_sha256"],
            code_release_hash=payload["code_release_hash"], alpha_mode=HistoricalRangeAlphaMode(payload["alpha_mode"]),
            selection_semantics_hash=payload["selection_semantics_hash"], runtime_profile_hash=payload["runtime_profile_hash"],
            candidate_input_hash=payload["candidate_input_hash"], stage_closure_hash=payload["stage_closure_hash"],
            source_read_receipt_hashes=tuple(payload["source_read_receipt_hashes"]),
            source_revision_refs=tuple(HistoricalRangeSourceRevisionRefV1.model_validate(item) for item in payload["source_revision_refs"]),
            stage_trace=stage_trace, universe_identity_hash=payload["universe_identity_hash"],
            included=included,
        )
        if (len(included) != included_count or header.range_run_id != compact.range_run_id or header.day_run_id != compact.day_run_id
                or before != self._file_stamp(path)):
            raise ValueError("frozen candidate source changed or stage identity differs")
        # Store exact header metadata, not a truncated candidate envelope.
        self._frozen_candidate_headers[ref] = (
            before, {name: getattr(header, name) for name in (
                "artifact_kind", "resolved_request_hash", "range_run_id", "day_run_id",
                "payload_schema_version", "upstream_refs",
            )}, compact.stage_trace,
        )
        return compact

    def _load_full_candidate_inputs(self, ref):
        envelope = self.load_readonly(ref)
        payload = HistoricalRangeCandidateArtifactPayloadV2.model_validate(envelope.payload)
        return FrozenCandidateOwnerInputs.from_validated_payload(payload)

    def verified_candidate_header(self, ref):
        proof = self._frozen_candidate_headers.get(ref)
        if proof is not None and self._file_stamp(self.root / ref.relative_path) != proof[0]:
            raise ValueError("sealed candidate input changed after verification")
        return proof

    def load(self, ref):
        return self.load_readonly(ref).model_copy(deep=True)

    def load_readonly(self, ref):
        if self.is_bundle_ref(ref):
            return super().load_readonly(ref)
        key = ref
        path = (self.root / ref.relative_path).resolve()
        if not path.is_relative_to(self.root):
            raise ValueError("outcome artifact escapes its registered root")
        stamp = self._file_stamp(path)
        cached = self._cache.get(key)
        if cached is not None:
            if cached[0] != stamp:
                raise ValueError("sealed outcome input changed after verification")
            self._cache.move_to_end(key)
            return cached[1]
        verified = self._verified_headers.get(key)
        if verified is None:
            envelope = super().load(ref)
        else:
            if verified[0] != stamp:
                raise ValueError("sealed outcome input changed after verification")
            # The first native load validated canonical bytes, envelope and the
            # complete ref. Even after payload eviction, reuse that proof only
            # for identical bytes; file timestamps alone never authorize this.
            raw = self._read_bytes(self.root / ref.relative_path)
            if sha256(raw).hexdigest() != ref.file_sha256:
                raise HistoricalRangeContractError(REASON_ARTIFACT_TAMPERED,
                    "artifact raw file hash differs from its exact ref")
            envelope = HistoricalRangeArtifactEnvelopeV1.model_construct(
                **verified[1], payload=json.loads(raw)["payload"])
            self._verified_headers.move_to_end(key)
        if stamp != self._file_stamp(path):
            raise ValueError("sealed outcome input changed during verification")
        envelope = envelope.model_copy(update={"payload": sealed_json_view(envelope.payload)})
        if verified is None:
            self._remember_verified_header(key, stamp, envelope)
        if stamp[0] <= self._max_bytes:
            while self._cache and (self._cached_bytes + stamp[0] > self._max_bytes or len(self._cache) >= self._max_entries):
                _, (old_stamp, _) = self._cache.popitem(last=False)
                self._cached_bytes -= old_stamp[0]
            self._cache[key] = (stamp, envelope)
            self._cached_bytes += stamp[0]
        return envelope


    @staticmethod
    def _file_stamp(path):
        stat = path.stat()
        return (stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_ino, stat.st_dev, str(path))

    def _remember_verified_header(self, key, stamp, envelope):
        size = len(canonical_json_text(envelope.model_dump(mode="json", exclude={"payload"})).encode("utf-8"))
        if size > self._max_verified_bytes:
            return
        # Header values are already typed/frozen. Do not retain the large
        # payload or create an incomplete envelope pretending to be valid.
        header = {name: getattr(envelope, name) for name in type(envelope).model_fields if name != "payload"}
        while self._verified_headers and (
            self._verified_bytes + size > self._max_verified_bytes
            or len(self._verified_headers) >= self._max_verified_entries
        ):
            _, (_, _, old_size) = self._verified_headers.popitem(last=False)
            self._verified_bytes -= old_size
        self._verified_headers[key] = (stamp, header, size)
        self._verified_bytes += size


def _command_ref_path(store, batch_id, idempotency_key):
    key = canonical_json_sha256({"batch_id": batch_id, "idempotency_key": idempotency_key})
    path = store.root / "outcome-command-refs" / f"{key}.json"
    if not path.resolve().is_relative_to(store.root):
        raise ValueError("outcome command index escapes its registered root")
    return path


def load_frozen_outcome_command(*, store, batch_id, api_request, resolved_request_hash):
    path = _command_ref_path(store, batch_id, api_request.operation_idempotency_key)
    if not path.exists():
        return None
    ref = HistoricalRangeArtifactRefV1.model_validate(json.loads(path.read_text(encoding="utf-8")))
    envelope = store.load(ref)
    payload = envelope.payload
    if envelope.resolved_request_hash != resolved_request_hash:
        raise ValueError("frozen outcome command batch request identity differs")
    if (ref.artifact_kind is not HistoricalRangeArtifactKind.REQUEST or
            payload.get("schema_version") != "advisory_frozen_outcome_command_v1" or
            payload.get("batch_id") != batch_id or
            payload.get("api_request_hash") != canonical_json_sha256(api_request.model_dump(mode="json"))):
        raise ValueError("frozen outcome command differs from exact API request")
    return payload["plan"]


def publish_frozen_outcome_command(*, store, batch_id, api_request, plan, resolved_request_hash):
    """Immutable plan before operation registration; a crash cannot rebind its data."""
    policy_refs = {canonical_json_sha256(item.policy_bundle_ref.model_dump(mode="json")): item.policy_bundle_ref for item in plan.requests}
    stored = store.publish_payload(
        artifact_kind=HistoricalRangeArtifactKind.REQUEST,
        producer_contract_version="advisory_frozen_outcome_command_v1",
        payload_schema_version="advisory_frozen_outcome_command_v1",
        resolved_request_hash=resolved_request_hash,
        payload={"schema_version": "advisory_frozen_outcome_command_v1", "batch_id": batch_id,
                 "api_request_hash": canonical_json_sha256(api_request.model_dump(mode="json")),
                 "plan": {"request_hash": plan.request_hash, "requests": [item.model_dump(mode="json") for item in plan.requests]}},
        upstream_refs=tuple(policy_refs[key] for key in sorted(policy_refs)),
    )
    path = _command_ref_path(store, batch_id, api_request.operation_idempotency_key)
    path.parent.mkdir(parents=True, exist_ok=True)
    contents = json.dumps(stored.ref.model_dump(mode="json"), sort_keys=True).encode("utf-8")
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".outcome-command-", delete=False) as stream:
            temporary = stream.name
            stream.write(contents)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if path.read_bytes() != contents:
                raise ValueError("outcome command idempotency key already has another frozen plan") from None
    finally:
        if temporary is not None:
            os.unlink(temporary)
    return stored.ref


def _compact_stage_trace(stage_trace, *, canonical_raw=False):
    """Keep the stage's exact semantic hash and only the fields used by R4."""
    compact = {"metadata": sealed_json_view(stage_trace.get("metadata", {}))}
    for name in ("alpha_raw", "hmm_adjusted", "risk_policy_adjusted", "selection_effective"):
        receipt = stage_trace[name]
        # The supplied canonical JSON was pinned by the full R3 payload hash.
        # The Phase1 serializer has the same byte ordering for canonical JSON
        # primitives. Full legacy validation uses the native Phase1 serializer.
        stage_hash = (sha256(orjson.dumps(receipt, option=orjson.OPT_SORT_KEYS)).hexdigest()
                      if canonical_raw else phase1_sha256(receipt))
        compact[name] = {
            "stage": receipt["stage"], "status": receipt["status"],
            "output_count": receipt["output_count"], "reason_codes": receipt.get("reason_codes", ()),
            "semantic_hash": stage_hash,
        }
    return sealed_json_view(compact)


@dataclass(frozen=True, slots=True)
class FrozenCandidateOwnerInputs:
    """Only the verified day context and included candidate facts used by valuation."""
    range_run_id: str
    day_run_id: str
    decision_trade_date: Any
    package_id: str
    manifest_sha256: str
    code_release_hash: str
    alpha_mode: Any
    selection_semantics_hash: str
    runtime_profile_hash: str
    candidate_input_hash: str
    stage_closure_hash: str
    source_read_receipt_hashes: tuple
    source_revision_refs: tuple
    stage_trace: dict
    universe_identity_hash: str
    included: dict

    @classmethod
    def from_validated_payload(cls, payload):
        header = {name: getattr(payload, name) for name in cls.__dataclass_fields__ if name not in {"included", "stage_trace"}}
        header["stage_trace"] = _compact_stage_trace(payload.stage_trace)
        included = {item.candidate_id: item for item in payload.candidates if item.membership_status == "INCLUDED"}
        return cls(**header, included=included)


class FrozenHistoricalRangeOutcomeInputs:
    def __init__(self, *, conn_factory, artifact_store: HistoricalRangeArtifactStore, range_run_ids: tuple[str, ...]) -> None:
        if not range_run_ids:
            raise ValueError("file outcome preparation requires explicit range run identities")
        self._metadata: dict[tuple[str, str, str, str], dict[str, Any]] = {}
        self._candidate_rows: dict[tuple[str, str], dict[str, Any]] = {}
        self._store = artifact_store
        self._candidate_payloads: dict[str, FrozenCandidateOwnerInputs] = {}
        self.benchmark_rosters = {}
        self.resolved_request_hashes = {}
        starts = []
        for run_id in range_run_ids:
            with conn_factory() as conn:
                conn.set_session(readonly=True, autocommit=False)
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute("""
                        SELECT run.frozen_program_json, run.final_receipt_ref,
                               batch.request_artifact_ref AS historical_range_request_ref,
                               batch.start_trade_date, batch.end_trade_date, batch.request_payload_sha256
                        FROM app.advisory_historical_range_run run
                        JOIN app.advisory_historical_range_batch batch ON batch.batch_id = run.batch_id
                        WHERE run.range_run_id = %s
                    """, (run_id,))
                    header = cur.fetchone()
                    if header is None:
                        raise ValueError("frozen outcome run identity is unavailable")
                    header = dict(header)
                    self.resolved_request_hashes[run_id] = header["request_payload_sha256"]
                    cur.execute("""
                        SELECT day_run_id, decision_trade_date, finished_at AS day_finished_at,
                               candidate_artifact_ref, day_receipt_ref
                        FROM app.advisory_historical_range_day_run
                        WHERE range_run_id = %s AND status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                        ORDER BY decision_trade_date, day_run_id
                    """, (run_id,))
                    days = tuple(dict(row) for row in cur.fetchall())
                    cur.execute("""
                        SELECT c.candidate_id, c.candidate_content_hash, c.artifact_ref, c.day_run_id
                        FROM app.advisory_historical_range_candidate c
                        JOIN app.advisory_historical_range_day_run d ON d.day_run_id=c.day_run_id
                        WHERE d.range_run_id=%s AND d.status IN ('COMPLETE','VALID_NO_CANDIDATE')
                          AND c.membership_status='INCLUDED'
                    """, (run_id,))
                    roster = {row["candidate_id"]: (row["candidate_content_hash"], row["artifact_ref"], row["day_run_id"])
                              for row in cur.fetchall()}
                conn.rollback()
            if not days:
                raise ValueError("frozen outcome run has no successful day artifacts")
            starts.append(header["start_trade_date"])
            for day in days:
                self._index_day(run_id, header, day, roster)
            if roster:
                raise ValueError("DB included roster has candidates absent from the frozen day artifacts")
            if header["final_receipt_ref"] is not None:
                self._put(run_id, "RANGE", run_id, HistoricalRangeArtifactRefV1.model_validate(header["final_receipt_ref"]), {
                    "symbol": None, "decision_trade_date": min(day["decision_trade_date"] for day in days),
                    "strategy_rank": None, "list_version_id": None, "episode_closed": None,
                })
        self.start_trade_date = min(starts)

    @staticmethod
    def _ref_key(ref: HistoricalRangeArtifactRefV1) -> HistoricalRangeArtifactRefV1:
        return ref

    def _put(self, run_id, kind, subject_id, ref, metadata) -> None:
        key = (run_id, kind, subject_id, self._ref_key(ref))
        if key in self._metadata and self._metadata[key] != metadata:
            raise ValueError("conflicting frozen outcome subject metadata")
        self._metadata[key] = metadata

    def _index_day(self, run_id, header, day, roster) -> None:
        ref = HistoricalRangeArtifactRefV1.model_validate(day["candidate_artifact_ref"])
        fast_load = getattr(self._store, "load_frozen_candidate_inputs", None)
        if fast_load is None:
            full = HistoricalRangeCandidateArtifactPayloadV2.model_validate(self._store.load_readonly(ref).payload)
            payload = FrozenCandidateOwnerInputs.from_validated_payload(full)
        else:
            payload = fast_load(ref)
        day_ref = HistoricalRangeArtifactRefV1.model_validate(day["day_receipt_ref"])
        receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(self._store.load_readonly(day_ref).payload)
        if (payload.range_run_id != run_id or payload.day_run_id != day["day_run_id"] or
                payload.decision_trade_date != day["decision_trade_date"] or receipt.range_run_id != run_id or
                receipt.day_run_id != day["day_run_id"] or receipt.candidate_artifact_ref != ref or day["day_finished_at"] is None):
            raise ValueError("frozen outcome run/day/candidate identity differs")
        self._candidate_payloads[ref.semantic_content_hash] = payload
        active_symbols = {item.symbol for item in receipt.items if item.action.value in {"ENTER", "HOLD"}}
        ref_payload = ref.model_dump(mode="json")
        for candidate in payload.included.values():
            if roster.pop(candidate.candidate_id, None) != (
                candidate.candidate_content_hash, ref_payload, day["day_run_id"],
            ):
                raise ValueError("exact frozen candidate differs from the committed included roster")
            key = (run_id, candidate.candidate_id)
            if key in self._candidate_rows:
                raise ValueError("duplicate candidate identity across frozen days")
            self._candidate_rows[key] = {**header, **day, "candidate_artifact_ref": ref_payload}
            self._put(run_id, "CANDIDATE", candidate.candidate_id, ref, {
                "symbol": candidate.symbol, "end_decision_trade_date": day["decision_trade_date"],
                "decision_trade_date": day["decision_trade_date"], "episode_closed": False,
                "strategy_rank": candidate.selection_effective_rank,
                "list_version_id": receipt.list_version.list_version_id if candidate.symbol in active_symbols else None,
            })
        included_symbols = {candidate.symbol for candidate in payload.included.values()}
        stage = payload.stage_trace["selection_effective"]
        if len(included_symbols) != stage["output_count"]:
            raise ValueError("benchmark effective-layer membership differs from the frozen stage count")
        if day["decision_trade_date"] in self.benchmark_rosters:
            raise ValueError("benchmark roster is ambiguous across frozen days")
        self.benchmark_rosters[day["decision_trade_date"]] = (ref, tuple(sorted(included_symbols)))
        for item in receipt.items:
            if item.action.value == "HOLD" and item.symbol not in included_symbols:
                self._put(run_id, "LIST_MEMBER", item.list_item_id, day_ref, {
                    "symbol": item.symbol, "end_decision_trade_date": day["decision_trade_date"],
                    "decision_trade_date": day["decision_trade_date"], "episode_closed": False,
                    "strategy_rank": None, "list_version_id": receipt.list_version.list_version_id,
                })
        for episode in receipt.episode_snapshots:
            self._put(run_id, "EPISODE", episode.episode_id, day_ref, {
                "symbol": episode.symbol, "end_decision_trade_date": episode.exit_decision_trade_date or episode.decision_trade_date,
                "decision_trade_date": episode.enter_decision_trade_date,
                "episode_closed": episode.recommendation_state == "EXITED", "strategy_rank": None,
                "list_version_id": episode.list_version_id,
            })
        self._put(run_id, "LIST_VERSION", receipt.list_version.list_version_id, day_ref, {
            "symbol": None, "decision_trade_date": day["decision_trade_date"], "strategy_rank": None,
            "list_version_id": receipt.list_version.list_version_id, "episode_closed": None,
        })

    def metadata(self, *, range_run_id, subject_type, subject_id, subject_ref) -> dict[str, Any]:
        key = (range_run_id, subject_type.value, subject_id, self._ref_key(subject_ref))
        if key not in self._metadata:
            raise ValueError("outcome subject does not belong to the exact frozen run/day/ref")
        return dict(self._metadata[key])

    def initial_candidate_seeds(self, request):
        from .outcome_planner import HistoricalRangeOutcomeSubjectSeedV1

        seeds = []
        by_day = {}
        for (run_id, subject_id), row in sorted(self._candidate_rows.items()):
            if run_id not in request.range_run_ids:
                continue
            day_key = row["day_run_id"]
            refs = by_day.get(day_key)
            if refs is None:
                candidate_ref = HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])
                day_ref = HistoricalRangeArtifactRefV1.model_validate(row["day_receipt_ref"])
                refs = (candidate_ref, day_ref)
                by_day[day_key] = refs
            candidate_ref, day_ref = refs
            metadata = self.metadata(range_run_id=run_id, subject_type=HistoricalRangeOutcomeSubjectType.CANDIDATE,
                                     subject_id=subject_id, subject_ref=candidate_ref)
            seeds.append(HistoricalRangeOutcomeSubjectSeedV1(
                range_run_id=run_id, subject_type=HistoricalRangeOutcomeSubjectType.CANDIDATE,
                subject_id=subject_id, subject_ref=candidate_ref, symbol=metadata["symbol"],
                decision_trade_date=metadata["decision_trade_date"], label_as_of_trade_date=request.label_as_of_trade_date,
                source_revision_refs=(candidate_ref, day_ref),
            ))
        return tuple(seeds)

    def candidate_seed_identity(self, seed):
        row = self._candidate_rows[(seed.range_run_id, seed.subject_id)]
        if row["candidate_artifact_ref"] != seed.subject_ref.model_dump(mode="json"):
            raise ValueError("frozen candidate seed does not match its exact DB ref")
        return seed.range_run_id, str(row["request_payload_sha256"]), str(row["day_run_id"])


class FileHistoricalRangeCandidateProjectionLoader(PostgresHistoricalRangeCandidateProjectionLoader):
    """Use exactly the native observation/owner projection; replace metadata IO only."""

    def __init__(self, *, inputs, artifact_store, policy_provider) -> None:
        super().__init__(conn_factory=None, artifact_store=artifact_store, policy_provider=policy_provider)
        self._inputs = inputs

    def _candidate_payload(self, candidate_ref, *, owner_only=False):
        if owner_only:
            return self._inputs._candidate_payloads[candidate_ref.semantic_content_hash]
        return super()._candidate_payload(candidate_ref, owner_only=False)

    def _candidate_matches(self, candidate_payload, candidate_id):
        if not isinstance(candidate_payload, FrozenCandidateOwnerInputs):
            return super()._candidate_matches(candidate_payload, candidate_id)
        fact = candidate_payload.included.get(candidate_id)
        return (fact,) if fact is not None else ()

    def _load_row(self, *, candidate_id, range_run_id):
        return self._inputs._candidate_rows[(range_run_id, candidate_id)]


class FileHistoricalRangeOutcomeSubjectInputProvider(PostgresHistoricalRangeOutcomeSubjectInputProvider):
    def __init__(self, *, inputs, **kwargs) -> None:
        super().__init__(conn_factory=None, **kwargs)
        self._inputs = inputs

    def _metadata(self, work_item):
        return self._inputs.metadata(range_run_id=work_item.range_run_id, subject_type=work_item.subject_type, subject_id=work_item.subject_id, subject_ref=work_item.subject_ref)


class FileHistoricalRangeSummaryContextProvider(PostgresHistoricalRangeSummaryContextProvider):
    def __init__(self, *, inputs, artifact_store, source_provider) -> None:
        super().__init__(conn_factory=None, artifact_store=artifact_store, source_provider=source_provider)
        self._inputs = inputs

    def _subject_metadata(self, fact, *, subject_ref):
        metadata = self._inputs.metadata(range_run_id=fact.range_run_id, subject_type=fact.subject_type, subject_id=fact.subject_id, subject_ref=subject_ref)
        if fact.subject_type.value != "EPISODE":
            metadata["episode_closed"] = None
        return metadata

    def _load_summary_industry_at_t(self, *, symbol, decision_trade_date):
        return self._source_provider.load_optional_industry_at_t(symbol=symbol, decision_trade_date=decision_trade_date)[0]
