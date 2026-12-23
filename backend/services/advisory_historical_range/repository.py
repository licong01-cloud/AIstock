"""PostgreSQL repository for the isolated Phase 1R persistence boundary.

The connection factory is mandatory.  This module never reads environment
database settings, never falls back to the global production pool, and never
writes ordinary Selection, Advisory, Paper, simulation, QE, or QMT tables.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from collections import OrderedDict
from copy import deepcopy
from threading import RLock
from pathlib import Path
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from io import BytesIO, StringIO
from typing import Any

import orjson
import psycopg2.extras

from backend.services.advisory_historical_range.canonical import canonical_json_sha256, canonical_json_text, canonicalize
from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
from backend.services.advisory_historical_range.outcome_ref_set import (
    iter_outcome_refs, parse_refresh_receipt, receipt_upstream_refs,
    iter_summary_outcome_refs, summary_upstream_refs,
)
from backend.services.advisory_historical_range.source_roles import select_day_source_roles
from backend.services.advisory_historical_range.models import (
    DAY_TRANSITIONS,
    DAY_ATTEMPT_RECEIPT_PAYLOAD_SCHEMA_VERSION,
    DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2,
    OPERATION_TRANSITIONS,
    PROGRAM_TRANSITIONS,
    REASON_DAY_PLAN_CONFLICT,
    REASON_IDENTITY_CONFLICT,
    REASON_IDEMPOTENCY_CONFLICT,
    REASON_OPERATION_INFLIGHT_CONFLICT,
    REASON_REPOSITORY_CONFLICT,
    REASON_ROW_VERSION_CONFLICT,
    HistoricalRangeArtifactBindingsV1,
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeArtifactEnvelopeV1,
    HistoricalRangeBatchStatus,
    HistoricalRangeBackgroundDispatchFailureV1,
    HistoricalRangeBridgeResultStatus,
    HistoricalRangeCandidateFactV1,
    HistoricalRangeContractError,
    HistoricalRangeDatePlanV1,
    HistoricalRangeHMMBindingSetV1,
    HistoricalRangeDayAttemptV1,
    HistoricalRangeDayAttemptReceiptPayloadV1,
    HistoricalRangeDayReceiptPayloadV2,
    HistoricalRangeDecisionMarkSetV1,
    HistoricalRangeClaimedDayV1,
    HistoricalRangeExecutionBatchV1,
    HistoricalRangeExecutionRunV1,
    HistoricalRangeExecutionOperationV1,
    HistoricalRangeExecutionOperationReceiptV1,
    HistoricalRangeExecutionOperationAttemptReceiptV1,
    HistoricalRangePredecessorStateV1,
    HistoricalRangeDayPlanEntryV1,
    HistoricalRangeDayStatus,
    HistoricalRangeEpisodeSnapshotFactV1,
    HistoricalRangeListItemFactV1,
    HistoricalRangeListVersionFactV1,
    HistoricalRangeOperationAttemptV1,
    HistoricalRangeOperationCancelledDayResultV1,
    HistoricalRangeOperationRequestV1,
    HistoricalRangeOperationStatus,
    HistoricalRangeOperationType,
    HistoricalRangeOutcomeArtifactV2,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeRefreshReceiptV2,
    HistoricalRangeProgramStatus,
    HistoricalRangePlanningArtifactBindingsV1,
    HistoricalRangeResolvedRequestArtifactPayloadV1,
    HistoricalRangeRunExecutionReceiptV1,
    HistoricalRangeSuccessfulDayReadbackV1,
    HistoricalRangeSourceRequirementPlanV1,
    HistoricalRangeSourceCatalogCheckpointV1,
    HistoricalRangeCatalogPhase,
    HistoricalRangeSourceRevisionCatalogV1,
    HistoricalRangeSummaryFactV1,
    HistoricalRangeSummaryArtifactV3,
    parse_summary_artifact,
    HistoricalRangeDatasetBridgeReceiptV1,
    ResolvedHistoricalRangeRequestV1,
    build_candidate_input_hash,
    build_day_input_hash,
    build_day_input_hash_v3,
    build_catalog_member_chain_hash,
    append_catalog_member_chain_hash,
    build_day_receipt_payload,
    build_day_receipt_payload_v2,
    derive_day_run_id,
    derive_list_content_hash,
    derive_prefixed_id,
    require_batch_transition,
    require_sha256,
    require_state_transition,
)


ConnFactory = Callable[[], AbstractContextManager[Any]]


@dataclass(frozen=True)
class CreatedHistoricalRangePlanningBatch:
    batch_id: str
    create_operation_id: str
    catalog_operation_id: str
    idempotent: bool


@dataclass(frozen=True)
class SealedHistoricalRangeBatch:
    batch_id: str
    canonical_batch_id: str
    range_run_ids: tuple[str, ...]
    deduplicated: bool


@dataclass(frozen=True)
class MaterializedDayPlanChunk:
    range_run_id: str
    previous_cursor_ordinal: int
    next_cursor_ordinal: int
    entries: tuple[HistoricalRangeDayPlanEntryV1, ...]
    exhausted: bool


@dataclass(frozen=True)
class DayCommitResult:
    day_run_id: str
    list_version_id: str
    day_receipt_hash: str
    idempotent: bool


@dataclass(frozen=True, slots=True)
class PreparedCandidateAppend:
    published: tuple
    metrics: dict
    copy_data: bytes
    seal: Any
    bundle_stamp: tuple
    facts: tuple
    upstream_stamps: tuple


@dataclass(frozen=True)
class HistoricalRangeSuccessfulDayAnchor:
    ordinal: int
    decision_trade_date: date
    receipt_ref: HistoricalRangeArtifactRefV1
    receipt: HistoricalRangeDayReceiptPayloadV2
    db_identity: tuple
    fact_counts: tuple[int, int, int]
    prediction_ref: dict | None


@dataclass(frozen=True)
class HistoricalRangeRunFinalizationFacts:
    run: HistoricalRangeExecutionRunV1
    resolved_request_hash: str
    total_day_count: int
    successful_days: tuple[HistoricalRangeSuccessfulDayAnchor, ...]
    blocking_day_run_id: str | None
    blocking_ordinal: int | None
    blocking_trade_date: date | None
    blocking_status: HistoricalRangeDayStatus | None
    blocking_attempt_receipt_ref: HistoricalRangeArtifactRefV1 | None
    unexecuted_day_count: int
    cancelled_from_ordinal: int | None


@dataclass(frozen=True)
class HistoricalRangeCancellationDayContext:
    batch_id: str
    range_run_id: str
    research_program_id: str
    day_run_id: str
    ordinal: int
    row_version: int
    status: HistoricalRangeDayStatus
    attempt_no: int
    worker_id: str | None
    lease_token: str | None
    fencing_token: int | None
    resolved_request_hash: str
    request_ref: HistoricalRangeArtifactRefV1
    previous_list_hash: str | None
    previous_day_receipt_ref: HistoricalRangeArtifactRefV1 | None


@dataclass(frozen=True)
class HistoricalRangeCatalogPlanningState:
    batch: dict[str, Any]
    operation: dict[str, Any]
    plan: HistoricalRangeSourceRequirementPlanV1
    checkpoint_chain: tuple[tuple[HistoricalRangeArtifactRefV1, HistoricalRangeSourceCatalogCheckpointV1], ...]
    discovered_members: dict[str, Any]
    current_phase_members: dict[str, Any]


def _catalog_operation_is_sealable(
    operation: Mapping[str, Any] | None,
    *,
    expected_catalog_generation: int,
    expected_requirement_count: int,
) -> bool:
    if operation is None:
        return False
    catalog_generation = operation.get("catalog_generation")
    resolved_count = operation.get("cumulative_resolved_count")
    unresolved_count = operation.get("cumulative_unresolved_count")
    return (
        str(operation.get("status")) == HistoricalRangeOperationStatus.COMPLETED.value
        and catalog_generation is not None
        and int(catalog_generation) == expected_catalog_generation
        and str(operation.get("catalog_phase") or "") == HistoricalRangeCatalogPhase.VERIFY.value
        and resolved_count is not None
        and int(resolved_count) == expected_requirement_count
        and unresolved_count is not None
        and int(unresolved_count) == 0
        and operation.get("latest_checkpoint_ref") is not None
    )


class PostgresHistoricalRangePreclaimFailureRepository:
    """Persist typed pre-claim failure evidence without requiring an artifact root."""

    def __init__(self, *, conn_factory: ConnFactory) -> None:
        if conn_factory is None:
            raise ValueError("conn_factory is required")
        self._conn_factory = conn_factory

    def record_retryable_failure(
        self, failure: HistoricalRangeBackgroundDispatchFailureV1
    ) -> dict[str, Any]:
        payload = failure.model_dump(mode="json")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = 'RETRYABLE_FAILED',
                        row_version = row_version + 1,
                        error_json = %s,
                        finished_at = NULL
                    WHERE operation_id = %s
                      AND batch_id = %s
                      AND status = 'QUEUED'
                    RETURNING *
                    """,
                    (
                        psycopg2.extras.Json(payload),
                        failure.operation_id,
                        failure.batch_id,
                    ),
                )
                updated = cur.fetchone()
                if updated is not None:
                    return dict(updated)
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_historical_range_operation
                    WHERE operation_id = %s
                    """,
                    (failure.operation_id,),
                )
                current = cur.fetchone()
                if current is None:
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "background operation does not exist",
                        context={"operation_id": failure.operation_id},
                    )
                if str(current["batch_id"]) != failure.batch_id:
                    raise HistoricalRangeContractError(
                        REASON_IDENTITY_CONFLICT,
                        "background operation belongs to a different batch",
                        context={
                            "operation_id": failure.operation_id,
                            "expected_batch_id": failure.batch_id,
                            "actual_batch_id": str(current["batch_id"]),
                        },
                    )
                if str(current["status"]) == HistoricalRangeOperationStatus.QUEUED.value:
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "background operation remained queued after failure recording",
                        context={"operation_id": failure.operation_id},
                    )
                return dict(current)


class PostgresHistoricalRangeRepository:
    """Durable Phase 1R repository with exact-retry conflict detection."""

    def __init__(self, *, conn_factory: ConnFactory, artifact_store: HistoricalRangeArtifactStore) -> None:
        if conn_factory is None:
            raise ValueError("conn_factory is required")
        if artifact_store is None:
            raise ValueError("artifact_store is required")
        self._conn_factory = conn_factory
        self._artifact_store = artifact_store
        self._verified_success_days: OrderedDict[str, HistoricalRangeSuccessfulDayAnchor] = OrderedDict()
        self._success_day_lock = RLock()
        self._validated_upstream_closures: OrderedDict[tuple, tuple] = getattr(
            artifact_store, "outcome_closure_cache", OrderedDict(),
        )
        self._outcome_subject_identities: OrderedDict[tuple[str, str, HistoricalRangeArtifactRefV1], tuple[str, str, str | None]] = OrderedDict()
        self._outcome_subject_identity_lock = RLock()
        self._candidate_closure_groups = OrderedDict()

    def find_existing_source_planning_batch(
        self, *, request, accept_previous_database_default: bool = False,
    ) -> CreatedHistoricalRangePlanningBatch | None:
        """Read an exact new-mode retry before any active-profile resolution."""
        accepted_hashes = {request.user_request_semantic_hash}
        if accept_previous_database_default and request.selection_input_source_mode == "FILE_THEN_DATABASE":
            accepted_hashes.add(canonical_json_sha256(
                {**request.semantic_payload(), "selection_input_source_mode": "DATABASE_ONLY"},
            ))
        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("""
                    SELECT batch.* FROM app.advisory_historical_range_request_key AS request_key
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = request_key.batch_id
                    WHERE request_key.client_idempotency_key = %s
                    """, (request.client_idempotency_key,))
                row = cur.fetchone()
                if row is None:
                    return None
                if row["user_request_semantic_hash"] not in accepted_hashes:
                    raise HistoricalRangeContractError(REASON_IDEMPOTENCY_CONFLICT,
                        "same client key has different source-mode/user semantics")
                ref = HistoricalRangeArtifactRefV1.model_validate(row["requirement_plan_ref"])
                plan = HistoricalRangeSourceRequirementPlanV1.model_validate(
                    self._artifact_store.load_planning(ref).payload)
                if plan.request.continuation != request.continuation:
                    raise HistoricalRangeContractError(REASON_IDEMPOTENCY_CONFLICT,
                        "same client key has a different continuation source")
                self._assert_planning_batch_matches(existing=dict(row), plan=plan,
                    artifacts=HistoricalRangePlanningArtifactBindingsV1(
                        requirement_plan_ref=ref, artifact_root_identity_hash=self._artifact_store.root_identity_hash))
                if (plan.request.user_request_semantic_hash != row["user_request_semantic_hash"]
                        or row["artifact_root_identity_hash"] != self._artifact_store.root_identity_hash):
                    raise HistoricalRangeContractError(REASON_IDEMPOTENCY_CONFLICT,
                        "stored source planning request/root differs from this consumer")
                from .task_input_sources import validate_program_source_plan

                for program in plan.frozen_programs:
                    if program.selection_input_source_plan is None:
                        raise HistoricalRangeContractError(REASON_IDEMPOTENCY_CONFLICT,
                            "stored source-mode task is missing its frozen source plan")
                    validate_program_source_plan(program=program, date_plan=plan.date_plan,
                                                 request=None if plan.request.continuation else plan.request)
                result = self._planning_batch_result(cur=cur, batch_id=str(row["batch_id"]), idempotent=True)
            conn.rollback()
        return result

    def create_planning_batch(
        self,
        *,
        plan: HistoricalRangeSourceRequirementPlanV1,
        artifacts: HistoricalRangePlanningArtifactBindingsV1,
    ) -> CreatedHistoricalRangePlanningBatch:
        self._validate_planning_artifact(plan=plan, artifacts=artifacts)
        create_operation = self._planning_operation_request(
            plan=plan, operation_type=HistoricalRangeOperationType.CREATE
        )
        catalog_operation = self._planning_operation_request(
            plan=plan,
            operation_type=HistoricalRangeOperationType.BUILD_SOURCE_CATALOG,
        )
        request_json = {
            "schema_version": "advisory_historical_range_planning_request_payload_v1",
            "request": plan.request.model_dump(mode="json"),
            "planning_identity_hash": plan.planning_identity_hash,
            "requirement_plan_ref": artifacts.requirement_plan_ref.model_dump(mode="json"),
            "requirement_plan_hash": plan.requirement_plan_hash,
        }
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (plan.request.client_idempotency_key,),
                )
                existing = self._find_planning_batch_by_key(
                    cur=cur,
                    client_idempotency_key=plan.request.client_idempotency_key,
                )
                if existing is not None:
                    self._assert_planning_batch_matches(existing=existing, plan=plan, artifacts=artifacts)
                    return self._planning_batch_result(cur=cur, batch_id=str(existing["batch_id"]), idempotent=True)
                cur.execute(
                    """
                    INSERT INTO app.advisory_historical_range_batch (
                        batch_id, request_id, client_idempotency_key,
                        user_request_semantic_hash, planning_identity_hash,
                        requirement_plan_ref, requirement_plan_hash, requirement_plan_artifact_hash,
                        start_trade_date, end_trade_date, calendar_id, calendar_version,
                        ordered_trade_dates_hash, selection_semantics_version,
                        selection_semantics_hash, list_semantics_version, list_semantics_hash,
                        per_program_input_warmup_ranges_hash,
                        program_count, trade_date_count, planned_day_count,
                        status, catalog_generation, catalog_phase, catalog_cursor_ordinal,
                        catalog_resolved_count, catalog_unresolved_count,
                        catalog_member_chain_hash, row_version,
                        artifact_root_identity_hash, request_payload_json
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s,
                        'PLANNING', 1, 'DISCOVER', 1, 0, 0, %s, 1, %s, %s
                    )
                    RETURNING batch_id
                    """,
                    (
                        plan.batch_id,
                        plan.request.request_id,
                        plan.request.client_idempotency_key,
                        plan.request.user_request_semantic_hash,
                        plan.planning_identity_hash,
                        psycopg2.extras.Json(artifacts.requirement_plan_ref.model_dump(mode="json")),
                        plan.requirement_plan_hash,
                        artifacts.requirement_plan_ref.semantic_content_hash,
                        plan.date_plan.start_trade_date,
                        plan.date_plan.end_trade_date,
                        plan.date_plan.calendar_id,
                        plan.date_plan.calendar_version,
                        plan.date_plan.ordered_trade_dates_hash,
                        plan.frozen_programs[0].selection_semantics_version,
                        plan.frozen_programs[0].selection_semantics_hash,
                        plan.frozen_programs[0].list_semantics_version,
                        plan.frozen_programs[0].list_semantics_hash,
                        plan.date_plan.per_program_input_warmup_ranges_hash,
                        len(plan.frozen_programs),
                        len(plan.date_plan.ordered_trade_dates),
                        len(plan.frozen_programs) * len(plan.date_plan.ordered_trade_dates),
                        canonical_json_sha256([]),
                        artifacts.artifact_root_identity_hash,
                        psycopg2.extras.Json(request_json),
                    ),
                )
                if cur.fetchone() is None:
                    raise self._repository_error(
                        "planning batch insert did not return its identity", batch_id=plan.batch_id
                    )
                cur.execute(
                    """
                    INSERT INTO app.advisory_historical_range_request_key (
                        client_idempotency_key, batch_id, request_id,
                        user_request_semantic_hash, planning_identity_hash,
                        requirement_plan_ref, requirement_plan_hash, requirement_plan_artifact_hash
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        plan.request.client_idempotency_key,
                        plan.batch_id,
                        plan.request.request_id,
                        plan.request.user_request_semantic_hash,
                        plan.planning_identity_hash,
                        psycopg2.extras.Json(artifacts.requirement_plan_ref.model_dump(mode="json")),
                        plan.requirement_plan_hash,
                        artifacts.requirement_plan_ref.semantic_content_hash,
                    ),
                )
                self._insert_operation(cur=cur, request=create_operation)
                self._complete_planning_create_operation(
                    cur=cur,
                    request=create_operation,
                    requirement_plan_ref=artifacts.requirement_plan_ref,
                )
                self._insert_operation(cur=cur, request=catalog_operation)
                return CreatedHistoricalRangePlanningBatch(
                    batch_id=plan.batch_id,
                    create_operation_id=create_operation.operation_id,
                    catalog_operation_id=catalog_operation.operation_id,
                    idempotent=False,
                )

    def load_continuation_parent(self, *, batch_id: str):
        """Return the immutable request anchors and contiguous successful prefixes."""
        from .models import HistoricalRangeInheritedPrefixV1

        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM app.advisory_historical_range_batch WHERE batch_id = %s", (batch_id,))
                batch = cur.fetchone()
                if (batch is None or batch["status"] not in {"PARTIAL", "FAILED"} or batch["finished_at"] is None
                        or int(batch["recoverable_program_count"]) != 0 or batch["request_artifact_ref"] is None):
                    raise self._repository_error("continuation requires a sealed terminal batch with unfinished days",
                                                 batch_id=batch_id)
                cur.execute(
                    """
                    SELECT run.research_program_id, array_agg(day.ordinal ORDER BY day.ordinal) AS ordinals,
                           (array_agg(day.day_receipt_hash ORDER BY day.ordinal DESC))[1] AS receipt_hash,
                           (array_agg(day.list_version_hash ORDER BY day.ordinal DESC))[1] AS list_hash,
                           run.range_run_id
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_day_run AS day ON day.range_run_id = run.range_run_id
                    WHERE run.batch_id = %s AND day.status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    GROUP BY run.range_run_id, run.research_program_id
                    """,
                    (batch_id,),
                )
                rows = cur.fetchall()
            conn.rollback()
        prefixes = {}
        for row in rows:
            count = len(row["ordinals"])
            if row["ordinals"] != list(range(1, count + 1)):
                raise self._repository_error("continuation source has a non-contiguous successful prefix",
                                             range_run_id=row["range_run_id"])
            prefixes[row["research_program_id"]] = HistoricalRangeInheritedPrefixV1(
                range_run_id=row["range_run_id"], completed_days=count,
                last_day_receipt_hash=row["receipt_hash"], last_list_hash=row["list_hash"],
            )
        return dict(batch), prefixes

    def assert_continuation_siblings_available(self, *, batch_id: str, research_program_ids: set[str]) -> None:
        """Reject overlapping new requests before starting catalog work.

        Seal-time membership and the database unique index remain authoritative
        when two distinct requests race or a successor changes concurrently.
        """
        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT research_program_id
                    FROM app.advisory_historical_range_successor
                    WHERE predecessor_batch_id = %s AND active AND research_program_id = ANY(%s)
                    ORDER BY research_program_id
                    """, (batch_id, sorted(research_program_ids)))
                conflicts = [row[0] for row in cur.fetchall()]
            conn.rollback()
        if conflicts:
            raise self._repository_error("selected continuation Programs already have a successor",
                                         batch_id=batch_id, research_program_ids=conflicts)

    def load_catalog_planning_state(self, *, operation_id: str) -> HistoricalRangeCatalogPlanningState:
        """Load the exact current-generation checkpoint chain for worker resume."""

        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_operation WHERE operation_id = %s",
                    (operation_id,),
                )
                operation_row = cur.fetchone()
                if operation_row is None:
                    raise self._repository_error("catalog operation does not exist", operation_id=operation_id)
                operation = dict(operation_row)
                if str(operation["operation_type"]) != HistoricalRangeOperationType.BUILD_SOURCE_CATALOG.value:
                    raise ValueError("load_catalog_planning_state requires BUILD_SOURCE_CATALOG")
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_batch WHERE batch_id = %s",
                    (operation["batch_id"],),
                )
                batch_row = cur.fetchone()
                if batch_row is None:
                    raise self._repository_error("catalog batch does not exist", operation_id=operation_id)
                batch = dict(batch_row)
            conn.rollback()
        plan_ref = HistoricalRangeArtifactRefV1.model_validate(batch["requirement_plan_ref"])
        plan = HistoricalRangeSourceRequirementPlanV1.model_validate(
            self._artifact_store.load_planning(plan_ref).payload
        )
        chain: list[tuple[HistoricalRangeArtifactRefV1, HistoricalRangeSourceCatalogCheckpointV1]] = []
        current_raw = operation.get("latest_checkpoint_ref")
        visited: set[str] = set()
        while current_raw is not None:
            ref = HistoricalRangeArtifactRefV1.model_validate(current_raw)
            if ref.semantic_content_hash in visited:
                raise self._repository_error("catalog checkpoint chain contains a cycle", operation_id=operation_id)
            visited.add(ref.semantic_content_hash)
            envelope = self._artifact_store.load_planning(ref)
            checkpoint = HistoricalRangeSourceCatalogCheckpointV1.model_validate(envelope.payload)
            if (
                envelope.batch_id != batch["batch_id"]
                or envelope.planning_identity_hash != batch["planning_identity_hash"]
                or checkpoint.catalog_generation != int(operation["catalog_generation"])
                or checkpoint.requirement_plan_hash != plan.requirement_plan_hash
            ):
                raise self._repository_error(
                    "catalog checkpoint chain differs from durable planning identity",
                    operation_id=operation_id,
                )
            chain.append((ref, checkpoint))
            current_raw = (
                checkpoint.previous_checkpoint_ref.model_dump(mode="json")
                if checkpoint.previous_checkpoint_ref is not None
                else None
            )
            if len(chain) > len(plan.requirements) * 2 + 2:
                raise self._repository_error(
                    "catalog checkpoint chain is longer than its plan", operation_id=operation_id
                )
        chain.reverse()
        discovered: dict[str, Any] = {}
        current_phase_members: dict[str, Any] = {}
        current_phase = HistoricalRangeCatalogPhase(str(operation["catalog_phase"]))
        for _ref, checkpoint in chain:
            for delta in checkpoint.member_delta:
                if checkpoint.phase is HistoricalRangeCatalogPhase.DISCOVER:
                    discovered[delta.member.requirement_id] = delta.member
                if checkpoint.phase is current_phase:
                    current_phase_members[delta.member.requirement_id] = delta.member
        return HistoricalRangeCatalogPlanningState(
            batch=batch,
            operation=operation,
            plan=plan,
            checkpoint_chain=tuple(chain),
            discovered_members=discovered,
            current_phase_members=current_phase_members,
        )

    def seal_planning_batch(
        self,
        *,
        batch_id: str,
        expected_row_version: int,
        plan: HistoricalRangeSourceRequirementPlanV1,
        resolved: ResolvedHistoricalRangeRequestV1,
        catalog: HistoricalRangeSourceRevisionCatalogV1,
        artifacts: HistoricalRangeArtifactBindingsV1,
    ) -> SealedHistoricalRangeBatch:
        if batch_id != plan.batch_id or batch_id != resolved.batch_id:
            raise ValueError("planning and resolved batch identities differ")
        if resolved.request != plan.request or resolved.date_plan != plan.date_plan:
            raise ValueError("resolved request/date plan differs from the frozen requirement plan")
        resolved_base_programs = tuple(item.without_resolved_hmm_binding() for item in resolved.frozen_programs)
        if resolved_base_programs != plan.frozen_programs:
            raise ValueError("resolved Program base semantics differ from the frozen requirement plan")
        if catalog.requirement_plan_hash != plan.requirement_plan_hash:
            raise ValueError("catalog requirement plan hash differs from planning request")
        self._validate_creation_artifacts(resolved=resolved, catalog=catalog, artifacts=artifacts)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                batch = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=batch_id,
                )
                self._assert_planning_batch_matches(existing=batch, plan=plan, artifacts=None)
                if (
                    str(batch["status"]) == HistoricalRangeBatchStatus.DEDUPLICATED.value
                    or batch.get("sealed_at") is not None
                ):
                    return self._exact_sealed_batch_result(
                        cur=cur,
                        batch=batch,
                        resolved=resolved,
                        catalog=catalog,
                        artifacts=artifacts,
                    )
                self._require_row_version(batch, expected_row_version, entity="batch", identity=batch_id)
                if str(batch["status"]) != HistoricalRangeBatchStatus.PLANNING.value:
                    raise self._repository_error(
                        "request seal requires PLANNING batch state",
                        batch_id=batch_id,
                        status=batch["status"],
                    )
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 1))",
                    (resolved.request_payload_sha256,),
                )
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_historical_range_operation
                    WHERE batch_id = %s AND operation_type = 'BUILD_SOURCE_CATALOG'
                    FOR UPDATE
                    """,
                    (batch_id,),
                )
                catalog_operation = cur.fetchone()
                expected_requirement_count = len(plan.requirements)
                if not _catalog_operation_is_sealable(
                    catalog_operation,
                    expected_catalog_generation=catalog.catalog_generation,
                    expected_requirement_count=expected_requirement_count,
                ):
                    raise self._repository_error(
                        "source catalog operation is not complete and sealable",
                        batch_id=batch_id,
                    )
                checkpoint_ref = HistoricalRangeArtifactRefV1.model_validate(catalog_operation["latest_checkpoint_ref"])
                checkpoint_envelope = self._artifact_store.load_planning(checkpoint_ref)
                checkpoint = HistoricalRangeSourceCatalogCheckpointV1.model_validate(checkpoint_envelope.payload)
                expected_chain_hash = build_catalog_member_chain_hash(
                    members=catalog.members,
                    ordered_requirement_ids=tuple(item.requirement_id for item in plan.requirements),
                )
                if (
                    checkpoint.catalog_generation != catalog.catalog_generation
                    or checkpoint.phase.value != "VERIFY"
                    or checkpoint.next_requirement_ordinal != expected_requirement_count + 1
                    or checkpoint.cumulative_resolved_count != expected_requirement_count
                    or checkpoint.cumulative_member_chain_hash != expected_chain_hash
                    or str(catalog_operation["cumulative_member_chain_hash"]) != expected_chain_hash
                ):
                    raise self._repository_error(
                        "source catalog checkpoint chain does not close the sealed catalog",
                        batch_id=batch_id,
                    )
                cur.execute(
                    """
                    SELECT batch_id
                    FROM app.advisory_historical_range_batch
                    WHERE request_payload_sha256 = %s
                      AND batch_id <> %s
                      AND status <> 'DEDUPLICATED'
                    FOR UPDATE
                    """,
                    (resolved.request_payload_sha256, batch_id),
                )
                canonical = cur.fetchone()
                if canonical is not None:
                    canonical_batch_id = str(canonical["batch_id"])
                    dedup_payload = {
                        "schema_version": "advisory_historical_range_dedup_receipt_v1",
                        "batch_id": batch_id,
                        "canonical_batch_id": canonical_batch_id,
                        "request_payload_sha256": resolved.request_payload_sha256,
                        "requirement_plan_hash": plan.requirement_plan_hash,
                    }
                    dedup = self._artifact_store.publish_payload(
                        artifact_kind=HistoricalRangeArtifactKind.RANGE_RECEIPT,
                        producer_contract_version="phase1r_r2b",
                        payload_schema_version="advisory_historical_range_dedup_receipt_v1",
                        resolved_request_hash=str(resolved.request_payload_sha256),
                        payload=dedup_payload,
                        upstream_refs=(artifacts.request_ref,),
                    )
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_batch
                        SET status = 'DEDUPLICATED', row_version = row_version + 1,
                            canonical_batch_id = %s,
                            deduplicated_request_payload_sha256 = %s,
                            dedup_receipt_ref = %s, dedup_receipt_hash = %s,
                            started_at = COALESCE(started_at, %s), finished_at = %s
                        WHERE batch_id = %s AND row_version = %s
                        """,
                        (
                            canonical_batch_id,
                            resolved.request_payload_sha256,
                            psycopg2.extras.Json(dedup.ref.model_dump(mode="json")),
                            dedup.ref.semantic_content_hash,
                            datetime.now(UTC),
                            datetime.now(UTC),
                            batch_id,
                            expected_row_version,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "planning batch changed before deduplication committed",
                            context={"batch_id": batch_id},
                        )
                    return SealedHistoricalRangeBatch(
                        batch_id=batch_id,
                        canonical_batch_id=canonical_batch_id,
                        range_run_ids=(),
                        deduplicated=True,
                    )
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 2))",
                    (resolved.request.user_request_semantic_hash,),
                )
                cur.execute(
                    """
                    SELECT predecessor.batch_id
                    FROM app.advisory_historical_range_batch AS predecessor
                    WHERE (predecessor.user_request_semantic_hash = %s OR predecessor.batch_id = %s)
                      AND predecessor.batch_id <> %s
                      AND predecessor.request_payload_sha256 IS NOT NULL
                      AND predecessor.request_payload_sha256 <> %s
                      AND predecessor.status <> 'DEDUPLICATED'
                      AND NOT EXISTS (
                          SELECT 1 FROM app.advisory_historical_range_successor AS successor
                          WHERE successor.predecessor_batch_id = predecessor.batch_id
                            AND successor.active AND successor.research_program_id = ANY(%s)
                      )
                      AND (%s::text IS NULL OR predecessor.batch_id = %s)
                      AND (%s::text IS NULL OR predecessor.request_payload_sha256 = %s)
                    ORDER BY predecessor.sealed_at DESC, predecessor.batch_id DESC
                    LIMIT 1
                    FOR UPDATE OF predecessor
                    """,
                    (
                        resolved.request.user_request_semantic_hash,
                        resolved.request.continuation.batch_id if resolved.request.continuation else None,
                        batch_id,
                        resolved.request_payload_sha256,
                        [program.research_program_id for program in resolved.frozen_programs],
                        resolved.request.continuation.batch_id if resolved.request.continuation else None,
                        resolved.request.continuation.batch_id if resolved.request.continuation else None,
                        resolved.request.continuation.resolved_request_hash if resolved.request.continuation else None,
                        resolved.request.continuation.resolved_request_hash if resolved.request.continuation else None,
                    ),
                )
                predecessor = cur.fetchone()
                supersedes_batch_id = str(predecessor["batch_id"]) if predecessor is not None else None
                if resolved.request.continuation and supersedes_batch_id != resolved.request.continuation.batch_id:
                    raise self._repository_error("a selected continuation Program already has a successor",
                                                 batch_id=batch_id)
                if predecessor is None and resolved.request.continuation is None:
                    cur.execute(
                        """
                        SELECT 1 FROM app.advisory_historical_range_batch
                        WHERE user_request_semantic_hash = %s AND batch_id <> %s
                          AND request_payload_sha256 IS NOT NULL AND status <> 'DEDUPLICATED'
                        LIMIT 1
                        """, (resolved.request.user_request_semantic_hash, batch_id),
                    )
                    if cur.fetchone() is not None:
                        raise self._repository_error("the equivalent request already has successor Programs",
                                                     batch_id=batch_id)
                request_json = dict(batch["request_payload_json"])
                request_json["resolved_request"] = resolved.model_dump(mode="json")
                request_json["artifact_refs"] = {
                    "request": artifacts.request_ref.model_dump(mode="json"),
                    "date_plan": artifacts.date_plan_ref.model_dump(mode="json"),
                    "frozen_programs": {
                        key: value.model_dump(mode="json")
                        for key, value in sorted(artifacts.frozen_program_refs.items())
                    },
                }
                try:
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_batch
                        SET request_payload_sha256 = %s,
                            request_artifact_ref = %s, request_artifact_hash = %s,
                            date_plan_ref = %s, date_plan_hash = %s,
                            source_revision_catalog_ref = %s, source_revision_catalog_hash = %s,
                            supersedes_batch_id = %s,
                            status = 'QUEUED', row_version = row_version + 1,
                            request_payload_json = %s, sealed_at = %s
                        WHERE batch_id = %s AND row_version = %s
                        """,
                        (
                            resolved.request_payload_sha256,
                            psycopg2.extras.Json(artifacts.request_ref.model_dump(mode="json")),
                            artifacts.request_ref.semantic_content_hash,
                            psycopg2.extras.Json(artifacts.date_plan_ref.model_dump(mode="json")),
                            artifacts.date_plan_ref.semantic_content_hash,
                            psycopg2.extras.Json(artifacts.request_ref.model_dump(mode="json")),
                            catalog.catalog_hash,
                            supersedes_batch_id,
                            psycopg2.extras.Json(request_json),
                            datetime.now(UTC),
                            batch_id,
                            expected_row_version,
                        ),
                    )
                except psycopg2.errors.UniqueViolation as exc:
                    if exc.diag.constraint_name != "uq_ahr_successor_active_program":
                        raise
                    raise self._repository_error("a selected continuation Program already has a successor",
                                                 batch_id=batch_id) from exc
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "planning batch changed before request seal committed",
                        context={"batch_id": batch_id},
                    )
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_request_key
                    SET request_payload_sha256 = %s,
                        request_artifact_ref = %s,
                        request_artifact_hash = %s
                    WHERE client_idempotency_key = %s AND batch_id = %s
                    """,
                    (
                        resolved.request_payload_sha256,
                        psycopg2.extras.Json(artifacts.request_ref.model_dump(mode="json")),
                        artifacts.request_ref.semantic_content_hash,
                        resolved.request.client_idempotency_key,
                        batch_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise self._repository_error("planning request key was not sealed", batch_id=batch_id)
                range_run_ids = self._insert_sealed_program_runs(
                    cur=cur,
                    resolved=resolved,
                    artifacts=artifacts,
                )
                self._sync_batch_aggregate(cur=cur, batch_id=batch_id)
                return SealedHistoricalRangeBatch(
                    batch_id=batch_id,
                    canonical_batch_id=batch_id,
                    range_run_ids=range_run_ids,
                    deduplicated=False,
                )

    def get_or_create_operation(
        self,
        request: HistoricalRangeOperationRequestV1,
    ) -> tuple[dict[str, Any], bool]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                if request.operation_type is HistoricalRangeOperationType.RESUME:
                    # Serialize identity admission, not execution. A lease expiry
                    # makes the SAME operation reclaimable; it does not remove
                    # the database's one-RUNNING-per-type invariant.
                    cur.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                        (f"advisory_historical_range_resume:{request.batch_id}",),
                    )
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_operation
                    WHERE batch_id = %s
                      AND operation_type = %s
                      AND operation_idempotency_key = %s
                    FOR UPDATE
                    """,
                    (
                        request.batch_id,
                        request.operation_type.value,
                        request.operation_idempotency_key,
                    ),
                )
                row = cur.fetchone()
                if row is not None:
                    self._assert_operation_matches(dict(row), request)
                    if (
                        request.operation_type is HistoricalRangeOperationType.RESUME
                        and row["status"] not in {"COMPLETED", "FAILED"}
                    ):
                        self._require_no_inflight_resume(cur=cur, request=request)
                    return dict(row), True
                if request.operation_type is HistoricalRangeOperationType.RESUME:
                    self._require_no_inflight_resume(cur=cur, request=request)
                inserted = self._insert_operation(cur=cur, request=request)
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_operation
                    WHERE batch_id = %s
                      AND operation_type = %s
                      AND operation_idempotency_key = %s
                    """,
                    (
                        request.batch_id,
                        request.operation_type.value,
                        request.operation_idempotency_key,
                    ),
                )
                created = cur.fetchone()
                if created is None:
                    raise self._repository_error("created operation was not readable")
                created_row = dict(created)
                self._assert_operation_matches(created_row, request)
                return created_row, not inserted

    @staticmethod
    def _require_no_inflight_resume(*, cur: Any, request: HistoricalRangeOperationRequestV1) -> None:
        cur.execute(
            """
            SELECT operation.*,
                   (operation.status = 'RUNNING'
                    AND operation.lease_expires_at <= clock_timestamp()) AS lease_expired
            FROM app.advisory_historical_range_operation operation
            WHERE operation.batch_id = %s AND operation.operation_type = %s
              AND operation.status IN ('QUEUED', 'RUNNING')
            ORDER BY CASE WHEN operation.status = 'RUNNING' THEN 0 ELSE 1 END,
                     operation.created_at, operation.operation_id
            LIMIT 1
            """,
            (request.batch_id, request.operation_type.value),
        )
        existing = cur.fetchone()
        if existing is None or str(existing["operation_id"]) == request.operation_id:
            return
        recovery_action = (
            "EXACT_RETRY"
            if existing["status"] == "QUEUED" or existing["lease_expired"] is True
            else "WAIT"
        )
        raise HistoricalRangeContractError(
            REASON_OPERATION_INFLIGHT_CONFLICT,
            "resume already has an unfinished operation; preserve its key and payload when retrying",
            context={
                "batch_id": request.batch_id,
                "existing_operation_id": str(existing["operation_id"]),
                "operation_idempotency_key": str(existing["operation_idempotency_key"]),
                "expected_row_version": int(existing["expected_row_version"]),
                "status": str(existing["status"]),
                "lease_expired": existing["lease_expired"],
                "recovery_action": recovery_action,
            },
        )

    def load_execution_operation(self, *, operation_id: str) -> HistoricalRangeExecutionOperationV1:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT operation.*, batch.request_payload_sha256 AS batch_resolved_request_hash,
                           (operation.lease_expires_at IS NOT NULL
                            AND operation.lease_expires_at <= clock_timestamp()) AS lease_expired
                    FROM app.advisory_historical_range_operation AS operation
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = operation.batch_id
                    WHERE operation.operation_id = %s
                    """,
                    (operation_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("execution operation does not exist", operation_id=operation_id)
        return self._execution_operation_from_row(dict(row))

    def list_operation_attempt_receipt_refs(
        self,
        *,
        operation_id: str,
    ) -> tuple[HistoricalRangeArtifactRefV1, ...]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT attempt_receipt_ref
                    FROM app.advisory_historical_range_operation_attempt
                    WHERE operation_id = %s AND attempt_receipt_ref IS NOT NULL
                    ORDER BY attempt_no
                    """,
                    (operation_id,),
                )
                return tuple(
                    HistoricalRangeArtifactRefV1.model_validate(row["attempt_receipt_ref"]) for row in cur.fetchall()
                )

    def claim_execution_operation(
        self,
        *,
        operation_id: str,
        expected_row_version: int,
        worker_id: str,
        lease_token: str,
        lease_seconds: int,
        expired_attempt: HistoricalRangeOperationAttemptV1 | None = None,
    ) -> HistoricalRangeExecutionOperationV1:
        if not 1 <= lease_seconds <= 86_400:
            raise ValueError("operation lease_seconds must be between 1 and 86400")
        worker_id = str(worker_id or "").strip()
        lease_token = str(lease_token or "").strip()
        if not worker_id or not lease_token:
            raise ValueError("execution operation claim requires worker_id and lease_token")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                operation = self._lock_row(
                    cur,
                    table="advisory_historical_range_operation",
                    key_name="operation_id",
                    key_value=operation_id,
                )
                self._require_row_version(operation, expected_row_version, entity="operation", identity=operation_id)
                if str(operation["operation_type"]) not in {
                    HistoricalRangeOperationType.RESUME.value,
                    HistoricalRangeOperationType.CANCEL.value,
                }:
                    raise ValueError("claim_execution_operation accepts only RESUME or CANCEL")
                status = HistoricalRangeOperationStatus(str(operation["status"]))
                if status is HistoricalRangeOperationStatus.RUNNING:
                    cur.execute("SELECT clock_timestamp() AS now")
                    db_now = cur.fetchone()["now"]
                    if operation["lease_expires_at"] is None or operation["lease_expires_at"] > db_now:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "execution operation is already owned by an unexpired worker",
                            context={"operation_id": operation_id},
                        )
                    self._require_expired_operation_attempt(current=operation, attempt=expired_attempt)
                    self._validate_execution_operation_attempt_receipt(
                        operation=operation,
                        attempt=expired_attempt,
                    )
                    self._insert_operation_attempt(cur=cur, attempt=expired_attempt)
                elif status not in {
                    HistoricalRangeOperationStatus.QUEUED,
                    HistoricalRangeOperationStatus.RETRYABLE_FAILED,
                    HistoricalRangeOperationStatus.WAITING_INPUT,
                }:
                    raise self._repository_error(
                        "execution operation is not claimable",
                        operation_id=operation_id,
                        status=status.value,
                    )
                elif expired_attempt is not None:
                    raise ValueError("expired_attempt is accepted only for a RUNNING takeover")
                next_attempt = int(operation["attempt_no"]) + 1
                next_fencing = int(operation["fencing_token"] or 0) + 1
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = 'RUNNING', row_version = row_version + 1,
                        attempt_no = %s, worker_id = %s, lease_token = %s,
                        lease_expires_at = clock_timestamp() + make_interval(secs => %s),
                        fencing_token = %s, result_row_version = NULL,
                        result_status = NULL, result_ref = NULL, result_hash = NULL,
                        error_json = NULL, started_at = COALESCE(started_at, clock_timestamp()),
                        finished_at = NULL
                    WHERE operation_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        next_attempt,
                        worker_id,
                        lease_token,
                        lease_seconds,
                        next_fencing,
                        operation_id,
                        expected_row_version,
                    ),
                )
                claimed = cur.fetchone()
                if claimed is None:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "execution operation changed while being claimed",
                        context={"operation_id": operation_id},
                    )
        return self.load_execution_operation(operation_id=operation_id)

    def finish_execution_operation(
        self,
        *,
        claimed_operation: HistoricalRangeExecutionOperationV1,
        receipt: HistoricalRangeExecutionOperationReceiptV1,
        receipt_ref: HistoricalRangeArtifactRefV1,
        attempt: HistoricalRangeOperationAttemptV1,
    ) -> HistoricalRangeExecutionOperationV1:
        if (
            receipt.operation_id != claimed_operation.operation_id
            or receipt.operation_type != claimed_operation.operation_type
            or receipt.operation_idempotency_key != claimed_operation.operation_idempotency_key
            or receipt.idempotency_payload_hash != claimed_operation.idempotency_payload_hash
            or receipt.starting_batch_row_version != claimed_operation.expected_row_version
            or receipt.attempt_no != claimed_operation.attempt_no
            or receipt.fencing_token != claimed_operation.fencing_token
            or attempt.operation_id != claimed_operation.operation_id
            or attempt.attempt_no != claimed_operation.attempt_no
            or attempt.fencing_token != claimed_operation.fencing_token
            or attempt.worker_id != claimed_operation.worker_id
            or attempt.lease_token != claimed_operation.lease_token
            or attempt.attempt_receipt_ref != receipt_ref
            or attempt.status != HistoricalRangeOperationStatus.COMPLETED.value
            or attempt.input_hash != claimed_operation.idempotency_payload_hash
            or attempt.result_hash != receipt_ref.semantic_content_hash
            or canonicalize(attempt.result_cursor_json) != canonicalize(receipt.stable_cursor)
            or attempt.reason_codes
            or attempt.error_json is not None
        ):
            raise ValueError("terminal execution operation receipt/attempt differs from its durable claim")
        batch = self.load_execution_batch(batch_id=claimed_operation.batch_id)
        runs = self.list_all_execution_runs(batch_id=claimed_operation.batch_id)
        actual_program_results = tuple(
            (
                run.range_run_id,
                run.research_program_id,
                run.status.value,
                run.row_version,
                run.final_receipt_ref,
            )
            for run in sorted(runs, key=lambda item: item.research_program_id)
        )
        receipt_program_results = tuple(
            (
                item.range_run_id,
                item.research_program_id,
                item.status.value,
                item.row_version,
                item.final_receipt_ref,
            )
            for item in receipt.program_results
        )
        if (
            batch.row_version != receipt.ending_batch_row_version
            or batch.status is not receipt.result_status
            or actual_program_results != receipt_program_results
            or self.load_cancelled_day_results(batch_id=claimed_operation.batch_id) != receipt.cancelled_day_results
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "execution operation receipt differs from current batch/Program results",
                context={"operation_id": claimed_operation.operation_id},
            )
        envelope = self._load_artifact(
            receipt_ref,
            expected_kind=HistoricalRangeArtifactKind.RANGE_RECEIPT,
            resolved_request_hash=claimed_operation.resolved_request_hash,
            expected_payload=receipt.model_dump(mode="json"),
        )
        upstream = (
            tuple(item.final_receipt_ref for item in receipt.program_results if item.final_receipt_ref is not None)
            + tuple(item.attempt_receipt_ref for item in receipt.cancelled_day_results)
            + receipt.prior_nonterminal_attempt_receipt_refs
        )
        expected_upstream = tuple(
            sorted(upstream, key=lambda ref: (ref.artifact_kind.value, ref.semantic_content_hash, ref.relative_path))
        )
        if tuple(envelope.upstream_refs) != expected_upstream:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "execution operation receipt upstream set differs from its typed payload",
                context={"operation_id": claimed_operation.operation_id},
            )
        self.transition_operation(
            operation_id=claimed_operation.operation_id,
            expected_row_version=claimed_operation.row_version,
            target_status=HistoricalRangeOperationStatus.COMPLETED,
            attempt_no=claimed_operation.attempt_no,
            worker_id=None,
            lease_token=None,
            lease_expires_at=None,
            fencing_token=claimed_operation.fencing_token,
            stable_keyset_cursor_json=receipt.stable_cursor,
            result_row_version=receipt.ending_batch_row_version,
            result_status=receipt.result_status.value,
            result_ref=receipt_ref,
            attempt=attempt,
        )
        return self.load_execution_operation(operation_id=claimed_operation.operation_id)

    def finish_execution_operation_failure(
        self,
        *,
        claimed_operation: HistoricalRangeExecutionOperationV1,
        attempt: HistoricalRangeOperationAttemptV1,
    ) -> HistoricalRangeExecutionOperationV1:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_operation WHERE operation_id = %s",
                    (claimed_operation.operation_id,),
                )
                current = cur.fetchone()
        if current is None:
            raise self._repository_error(
                "execution operation does not exist",
                operation_id=claimed_operation.operation_id,
            )
        self._validate_execution_operation_attempt_receipt(
            operation=dict(current),
            attempt=attempt,
        )
        self.transition_operation(
            operation_id=claimed_operation.operation_id,
            expected_row_version=claimed_operation.row_version,
            target_status=HistoricalRangeOperationStatus.RETRYABLE_FAILED,
            attempt_no=claimed_operation.attempt_no,
            worker_id=None,
            lease_token=None,
            lease_expires_at=None,
            fencing_token=claimed_operation.fencing_token,
            stable_keyset_cursor_json=claimed_operation.stable_keyset_cursor_json,
            error_json=attempt.error_json,
            attempt=attempt,
        )
        return self.load_execution_operation(operation_id=claimed_operation.operation_id)

    def heartbeat_execution_operation(
        self,
        *,
        claimed_operation: HistoricalRangeExecutionOperationV1,
        lease_seconds: int,
    ) -> HistoricalRangeExecutionOperationV1:
        if not 1 <= lease_seconds <= 86_400:
            raise ValueError("operation lease_seconds must be between 1 and 86400")
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET row_version = row_version + 1,
                        lease_expires_at = clock_timestamp() + make_interval(secs => %s)
                    WHERE operation_id = %s AND status = 'RUNNING'
                      AND row_version = %s AND attempt_no = %s
                      AND worker_id = %s AND lease_token = %s AND fencing_token = %s
                    """,
                    (
                        lease_seconds,
                        claimed_operation.operation_id,
                        claimed_operation.row_version,
                        claimed_operation.attempt_no,
                        claimed_operation.worker_id,
                        claimed_operation.lease_token,
                        claimed_operation.fencing_token,
                    ),
                )
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "execution operation heartbeat lost durable ownership",
                        context={"operation_id": claimed_operation.operation_id},
                    )
        return self.load_execution_operation(operation_id=claimed_operation.operation_id)

    def _validate_execution_operation_attempt_receipt(
        self,
        *,
        operation: Mapping[str, Any],
        attempt: HistoricalRangeOperationAttemptV1,
    ) -> None:
        if attempt.attempt_receipt_ref is None:
            raise ValueError("expired execution operation attempt requires a receipt ref")
        envelope = self._load_artifact(
            attempt.attempt_receipt_ref,
            expected_kind=HistoricalRangeArtifactKind.RANGE_RECEIPT,
            resolved_request_hash=self._get_operation_artifact_identity(str(operation["operation_id"])),
        )
        payload = HistoricalRangeExecutionOperationAttemptReceiptV1.model_validate(envelope.payload)
        if (
            payload.operation_id != operation["operation_id"]
            or payload.operation_type != operation["operation_type"]
            or payload.attempt_no != int(operation["attempt_no"])
            or payload.fencing_token != int(operation["fencing_token"])
            or payload.worker_id != operation["worker_id"]
            or payload.lease_token_hash != sha256(str(operation["lease_token"]).encode("utf-8")).hexdigest()
            or payload.status != attempt.status
            or payload.input_hash != attempt.input_hash
            or payload.starting_batch_row_version != int(operation["expected_row_version"])
            or canonicalize(payload.stable_cursor)
            != canonicalize(attempt.result_cursor_json or attempt.input_cursor_json or {})
            or payload.reason_codes != attempt.reason_codes
            or canonicalize(payload.sanitized_error) != canonicalize(attempt.error_json)
            or (payload.lease_expired_at is not None and payload.lease_expired_at != operation["lease_expires_at"])
            or attempt.result_hash != attempt.attempt_receipt_ref.semantic_content_hash
        ):
            raise ValueError("execution operation attempt receipt differs from durable ownership")
        self._require_exact_upstream_refs(envelope=envelope, expected_refs=())

    def claim_catalog_operation(
        self,
        *,
        operation_id: str,
        expected_row_version: int,
        worker_id: str,
        lease_token: str,
        lease_expires_at: datetime,
        expired_attempt: HistoricalRangeOperationAttemptV1 | None = None,
    ) -> dict[str, Any]:
        worker_id = str(worker_id or "").strip()
        lease_token = str(lease_token or "").strip()
        if not worker_id or not lease_token:
            raise ValueError("catalog claim requires worker_id and lease_token")
        if lease_expires_at.tzinfo is None or lease_expires_at <= datetime.now(UTC):
            raise ValueError("catalog lease_expires_at must be a future timezone-aware timestamp")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                operation = self._lock_row(
                    cur,
                    table="advisory_historical_range_operation",
                    key_name="operation_id",
                    key_value=operation_id,
                )
                self._require_row_version(operation, expected_row_version, entity="operation", identity=operation_id)
                if str(operation["operation_type"]) != HistoricalRangeOperationType.BUILD_SOURCE_CATALOG.value:
                    raise ValueError("claim_catalog_operation requires BUILD_SOURCE_CATALOG")
                status = HistoricalRangeOperationStatus(str(operation["status"]))
                if status not in {
                    HistoricalRangeOperationStatus.QUEUED,
                    HistoricalRangeOperationStatus.WAITING_INPUT,
                    HistoricalRangeOperationStatus.RETRYABLE_FAILED,
                    HistoricalRangeOperationStatus.RUNNING,
                }:
                    raise self._repository_error(
                        "catalog operation is not claimable",
                        operation_id=operation_id,
                        status=status.value,
                    )
                batch = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=str(operation["batch_id"]),
                )
                if status is HistoricalRangeOperationStatus.RUNNING:
                    current_lease = operation.get("lease_expires_at")
                    if current_lease is None or current_lease > datetime.now(UTC):
                        raise self._repository_error(
                            "catalog operation takeover requires an expired lease",
                            operation_id=operation_id,
                        )
                    self._require_expired_operation_attempt(current=operation, attempt=expired_attempt)
                    self._validate_planning_operation_attempt(
                        batch=batch,
                        operation=operation,
                        attempt=expired_attempt,
                    )
                    self._insert_operation_attempt(cur=cur, attempt=expired_attempt)
                    if str(batch["status"]) != HistoricalRangeBatchStatus.PLANNING.value:
                        raise self._repository_error(
                            "expired catalog operation requires PLANNING batch state",
                            operation_id=operation_id,
                            batch_status=batch["status"],
                        )
                elif expired_attempt is not None:
                    raise ValueError("expired_attempt is accepted only for a RUNNING catalog takeover")
                if status is HistoricalRangeOperationStatus.WAITING_INPUT:
                    if (
                        str(batch["status"]) != HistoricalRangeBatchStatus.WAITING_INPUT.value
                        or str(batch["waiting_stage"] or "") != "CATALOG"
                    ):
                        raise self._repository_error(
                            "waiting catalog operation does not match batch waiting state",
                            operation_id=operation_id,
                        )
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_batch
                        SET status = 'PLANNING', waiting_stage = NULL,
                            row_version = row_version + 1
                        WHERE batch_id = %s AND row_version = %s
                        """,
                        (batch["batch_id"], batch["row_version"]),
                    )
                    if cur.rowcount != 1:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "batch changed while resuming its catalog operation",
                            context={"batch_id": batch["batch_id"]},
                        )
                elif str(batch["status"]) != HistoricalRangeBatchStatus.PLANNING.value:
                    raise self._repository_error(
                        "catalog operation requires PLANNING batch state",
                        operation_id=operation_id,
                        batch_status=batch["status"],
                    )
                next_attempt = int(operation["attempt_no"]) + 1
                next_fencing = int(operation["fencing_token"] or 0) + 1
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = 'RUNNING', row_version = row_version + 1,
                        attempt_no = %s, worker_id = %s, lease_token = %s,
                        lease_expires_at = %s, fencing_token = %s,
                        result_row_version = NULL, result_status = NULL,
                        result_ref = NULL, result_hash = NULL,
                        error_json = NULL, started_at = COALESCE(started_at, %s),
                        finished_at = NULL
                    WHERE operation_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        next_attempt,
                        worker_id,
                        lease_token,
                        lease_expires_at,
                        next_fencing,
                        datetime.now(UTC),
                        operation_id,
                        expected_row_version,
                    ),
                )
                return self._return_updated(cur, entity="operation", identity=operation_id)

    def _validate_planning_operation_attempt(
        self,
        *,
        batch: dict[str, Any],
        operation: dict[str, Any],
        attempt: HistoricalRangeOperationAttemptV1,
    ) -> None:
        ref = attempt.attempt_receipt_ref
        if ref is None or attempt.result_hash != ref.semantic_content_hash:
            raise ValueError("planning operation attempt receipt/hash is incomplete")
        if ref.artifact_kind not in {
            HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN,
            HistoricalRangeArtifactKind.SOURCE_CATALOG_CHECKPOINT,
        }:
            raise ValueError("planning operation attempt must use a planning artifact receipt")
        envelope = self._artifact_store.load_planning(ref)
        if envelope.batch_id != str(batch["batch_id"]) or envelope.planning_identity_hash != str(
            batch["planning_identity_hash"]
        ):
            raise ValueError("planning operation attempt receipt belongs to another batch")
        if ref.artifact_kind is HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN:
            if canonicalize(ref.model_dump(mode="json")) != canonicalize(batch["requirement_plan_ref"]):
                raise ValueError("planning operation attempt requirement plan ref differs from the batch")
        elif envelope.catalog_generation != int(operation["catalog_generation"]):
            raise ValueError("planning operation attempt checkpoint uses another catalog generation")

    def commit_catalog_checkpoint(
        self,
        *,
        operation_id: str,
        expected_row_version: int,
        expected_fencing_token: int,
        checkpoint_ref: HistoricalRangeArtifactRefV1,
        checkpoint: HistoricalRangeSourceCatalogCheckpointV1,
        target_status: HistoricalRangeOperationStatus,
        advance_to_verify: bool = False,
        next_worker_id: str | None = None,
        next_lease_token: str | None = None,
        next_lease_expires_at: datetime | None = None,
        reason_codes: Sequence[str] = (),
        error_json: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if target_status not in {
            HistoricalRangeOperationStatus.RUNNING,
            HistoricalRangeOperationStatus.WAITING_INPUT,
            HistoricalRangeOperationStatus.COMPLETED,
        }:
            raise ValueError("catalog checkpoint target must be RUNNING, WAITING_INPUT, or COMPLETED")
        if advance_to_verify and target_status is not HistoricalRangeOperationStatus.RUNNING:
            raise ValueError("advance_to_verify requires a RUNNING rollover")
        if target_status is HistoricalRangeOperationStatus.RUNNING:
            if not str(next_worker_id or "").strip() or not str(next_lease_token or "").strip():
                raise ValueError("catalog rollover requires the next worker and lease token")
            if (
                next_lease_expires_at is None
                or next_lease_expires_at.tzinfo is None
                or next_lease_expires_at <= datetime.now(UTC)
            ):
                raise ValueError("catalog rollover requires a future timezone-aware lease")
        normalized_reason_codes = tuple(sorted(str(item or "").strip() for item in reason_codes))
        if any(not item for item in normalized_reason_codes) or len(normalized_reason_codes) != len(
            set(normalized_reason_codes)
        ):
            raise ValueError("catalog checkpoint reason_codes must be nonblank and duplicate-free")
        envelope = self._artifact_store.load_planning(checkpoint_ref)
        if (
            checkpoint_ref.artifact_kind is not HistoricalRangeArtifactKind.SOURCE_CATALOG_CHECKPOINT
            or envelope.payload != checkpoint.model_dump(mode="json")
        ):
            raise ValueError("catalog checkpoint ref does not read back the supplied checkpoint")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                operation = self._lock_row(
                    cur,
                    table="advisory_historical_range_operation",
                    key_name="operation_id",
                    key_value=operation_id,
                )
                latest_ref = operation.get("latest_checkpoint_ref")
                same_checkpoint = latest_ref is not None and canonicalize(latest_ref) == canonicalize(
                    checkpoint_ref.model_dump(mode="json")
                )
                if same_checkpoint and (
                    (target_status is HistoricalRangeOperationStatus.RUNNING and operation["status"] == "RUNNING")
                    or (
                        target_status is HistoricalRangeOperationStatus.WAITING_INPUT
                        and operation["status"] == "WAITING_INPUT"
                    )
                    or (
                        target_status is HistoricalRangeOperationStatus.COMPLETED and operation["status"] == "COMPLETED"
                    )
                ):
                    self._assert_catalog_checkpoint_exact_retry(
                        cur=cur,
                        operation=operation,
                        expected_row_version=expected_row_version,
                        expected_fencing_token=expected_fencing_token,
                        checkpoint_ref=checkpoint_ref,
                        checkpoint=checkpoint,
                        target_status=target_status,
                        advance_to_verify=advance_to_verify,
                        next_worker_id=next_worker_id,
                        next_lease_token=next_lease_token,
                        next_lease_expires_at=next_lease_expires_at,
                        reason_codes=normalized_reason_codes,
                        error_json=error_json,
                    )
                    return operation
                if (
                    str(operation["operation_type"]) != HistoricalRangeOperationType.BUILD_SOURCE_CATALOG.value
                    or str(operation["status"]) != HistoricalRangeOperationStatus.RUNNING.value
                ):
                    raise self._repository_error(
                        "catalog checkpoint commit requires RUNNING operation",
                        operation_id=operation_id,
                        status=operation["status"],
                    )
                self._require_row_version(operation, expected_row_version, entity="operation", identity=operation_id)
                if int(operation["fencing_token"] or 0) != expected_fencing_token:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "catalog operation fencing token differs from the active claim",
                        context={"operation_id": operation_id},
                    )
                batch = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=str(operation["batch_id"]),
                )
                if (
                    envelope.batch_id != str(batch["batch_id"])
                    or envelope.planning_identity_hash != str(batch["planning_identity_hash"])
                    or checkpoint.requirement_plan_hash != str(batch["requirement_plan_hash"])
                    or checkpoint.catalog_generation != int(operation["catalog_generation"])
                    or checkpoint.phase.value != str(operation["catalog_phase"])
                ):
                    raise ValueError("catalog checkpoint identity differs from the claimed operation")
                current_cursor = operation.get("stable_keyset_cursor_json") or {"next_requirement_ordinal": 1}
                if int(current_cursor.get("next_requirement_ordinal") or 0) != checkpoint.ordinal_start:
                    raise ValueError("catalog checkpoint ordinal does not match the stable operation cursor")
                expected_resolved_count = int(operation["cumulative_resolved_count"] or 0) + len(
                    checkpoint.member_delta
                )
                if checkpoint.cumulative_resolved_count != expected_resolved_count:
                    raise ValueError("catalog checkpoint cumulative resolved count does not extend operation state")
                expected_chain_hash = str(operation["cumulative_member_chain_hash"])
                for delta in checkpoint.member_delta:
                    expected_chain_hash = append_catalog_member_chain_hash(
                        previous_chain_hash=expected_chain_hash,
                        ordinal=delta.ordinal,
                        member=delta.member,
                    )
                if checkpoint.cumulative_member_chain_hash != expected_chain_hash:
                    raise ValueError("catalog checkpoint member chain does not extend operation state")
                previous_ref = operation.get("latest_checkpoint_ref")
                if previous_ref is None:
                    if checkpoint.previous_checkpoint_ref is not None:
                        raise ValueError("first catalog checkpoint cannot reference a predecessor")
                elif canonicalize(previous_ref) != canonicalize(
                    checkpoint.previous_checkpoint_ref.model_dump(mode="json")
                    if checkpoint.previous_checkpoint_ref is not None
                    else None
                ):
                    raise ValueError("catalog checkpoint predecessor differs from the durable chain head")
                if (
                    target_status is HistoricalRangeOperationStatus.WAITING_INPUT
                    and not checkpoint.unresolved_requirement_delta
                ):
                    raise ValueError("WAITING_INPUT checkpoint requires an unresolved requirement")
                if (
                    target_status is not HistoricalRangeOperationStatus.WAITING_INPUT
                    and checkpoint.unresolved_requirement_delta
                ):
                    raise ValueError("resolved catalog checkpoint cannot contain unresolved requirements")
                unresolved_reason_codes = tuple(
                    sorted(item.reason_code for item in checkpoint.unresolved_requirement_delta)
                )
                if target_status is HistoricalRangeOperationStatus.WAITING_INPUT:
                    if normalized_reason_codes != unresolved_reason_codes:
                        raise ValueError("WAITING_INPUT attempt reasons differ from unresolved checkpoint reasons")
                elif normalized_reason_codes or error_json is not None:
                    raise ValueError("successful catalog checkpoint cannot carry error evidence")
                plan_envelope = self._artifact_store.load_planning(
                    HistoricalRangeArtifactRefV1.model_validate(batch["requirement_plan_ref"])
                )
                plan = HistoricalRangeSourceRequirementPlanV1.model_validate(plan_envelope.payload)
                if advance_to_verify and checkpoint.next_requirement_ordinal != len(plan.requirements) + 1:
                    raise ValueError("DISCOVER can advance to VERIFY only after all requirements resolve")
                if target_status is HistoricalRangeOperationStatus.COMPLETED and (
                    checkpoint.phase is not HistoricalRangeCatalogPhase.VERIFY
                    or checkpoint.next_requirement_ordinal != len(plan.requirements) + 1
                    or checkpoint.cumulative_resolved_count != len(plan.requirements)
                ):
                    raise ValueError("catalog operation can complete only after the full VERIFY pass")
                now = datetime.now(UTC)
                attempt_status = (
                    HistoricalRangeOperationStatus.WAITING_INPUT.value
                    if target_status is HistoricalRangeOperationStatus.WAITING_INPUT
                    else HistoricalRangeOperationStatus.COMPLETED.value
                )
                attempt = HistoricalRangeOperationAttemptV1(
                    attempt_id=derive_prefixed_id(
                        "ahroa",
                        {
                            "operation_id": operation_id,
                            "attempt_no": operation["attempt_no"],
                            "fencing_token": expected_fencing_token,
                            "checkpoint_hash": checkpoint_ref.semantic_content_hash,
                        },
                    ),
                    operation_id=operation_id,
                    attempt_no=int(operation["attempt_no"]),
                    worker_id=str(operation["worker_id"]),
                    lease_token=str(operation["lease_token"]),
                    fencing_token=expected_fencing_token,
                    status=attempt_status,
                    input_cursor_json=current_cursor,
                    result_cursor_json={"next_requirement_ordinal": checkpoint.next_requirement_ordinal},
                    input_hash=canonical_json_sha256(
                        {
                            "planning_identity_hash": batch["planning_identity_hash"],
                            "catalog_generation": checkpoint.catalog_generation,
                            "phase": checkpoint.phase.value,
                            "ordinal_start": checkpoint.ordinal_start,
                            "previous_checkpoint_hash": checkpoint.previous_checkpoint_hash,
                        }
                    ),
                    result_hash=checkpoint_ref.semantic_content_hash,
                    attempt_receipt_ref=checkpoint_ref,
                    reason_codes=normalized_reason_codes,
                    error_json=error_json,
                    started_at=operation["updated_at"],
                    finished_at=now,
                )
                self._insert_operation_attempt(cur=cur, attempt=attempt)
                next_phase = "VERIFY" if advance_to_verify else checkpoint.phase.value
                next_cursor = 1 if advance_to_verify else checkpoint.next_requirement_ordinal
                next_resolved_count = 0 if advance_to_verify else checkpoint.cumulative_resolved_count
                next_unresolved_count = 0 if advance_to_verify else len(checkpoint.unresolved_requirement_delta)
                next_chain_hash = (
                    canonical_json_sha256([]) if advance_to_verify else checkpoint.cumulative_member_chain_hash
                )
                rollover = target_status is HistoricalRangeOperationStatus.RUNNING
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = %s, row_version = row_version + 1,
                        attempt_no = %s, worker_id = %s, lease_token = %s,
                        lease_expires_at = %s, fencing_token = %s,
                        stable_keyset_cursor_json = %s,
                        catalog_phase = %s,
                        latest_checkpoint_ref = %s, latest_checkpoint_hash = %s,
                        cumulative_resolved_count = %s,
                        cumulative_unresolved_count = %s,
                        cumulative_member_chain_hash = %s,
                        result_status = %s, result_ref = %s, result_hash = %s,
                        error_json = %s, finished_at = %s
                    WHERE operation_id = %s AND row_version = %s AND fencing_token = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        int(operation["attempt_no"]) + (1 if rollover else 0),
                        next_worker_id if rollover else None,
                        next_lease_token if rollover else None,
                        next_lease_expires_at if rollover else None,
                        expected_fencing_token + (1 if rollover else 0),
                        psycopg2.extras.Json({"next_requirement_ordinal": next_cursor}),
                        next_phase,
                        psycopg2.extras.Json(checkpoint_ref.model_dump(mode="json")),
                        checkpoint_ref.semantic_content_hash,
                        next_resolved_count,
                        next_unresolved_count,
                        next_chain_hash,
                        None if rollover else target_status.value,
                        None if rollover else psycopg2.extras.Json(checkpoint_ref.model_dump(mode="json")),
                        None if rollover else checkpoint_ref.semantic_content_hash,
                        psycopg2.extras.Json(error_json) if error_json is not None else None,
                        now if target_status is HistoricalRangeOperationStatus.COMPLETED else None,
                        operation_id,
                        expected_row_version,
                        expected_fencing_token,
                    ),
                )
                updated = self._return_updated(cur, entity="operation", identity=operation_id)
                batch_status = (
                    HistoricalRangeBatchStatus.WAITING_INPUT.value
                    if target_status is HistoricalRangeOperationStatus.WAITING_INPUT
                    else HistoricalRangeBatchStatus.PLANNING.value
                )
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_batch
                    SET status = %s, waiting_stage = %s,
                        catalog_generation = %s, catalog_phase = %s,
                        catalog_cursor_ordinal = %s,
                        catalog_resolved_count = %s,
                        catalog_unresolved_count = %s,
                        catalog_member_chain_hash = %s,
                        latest_catalog_checkpoint_ref = %s,
                        latest_catalog_checkpoint_hash = %s,
                        row_version = row_version + 1
                    WHERE batch_id = %s AND row_version = %s
                    """,
                    (
                        batch_status,
                        "CATALOG" if target_status is HistoricalRangeOperationStatus.WAITING_INPUT else None,
                        checkpoint.catalog_generation,
                        next_phase,
                        next_cursor,
                        next_resolved_count,
                        next_unresolved_count,
                        next_chain_hash,
                        psycopg2.extras.Json(checkpoint_ref.model_dump(mode="json")),
                        checkpoint_ref.semantic_content_hash,
                        batch["batch_id"],
                        batch["row_version"],
                    ),
                )
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "batch changed before catalog checkpoint committed",
                        context={"batch_id": batch["batch_id"]},
                    )
                return updated

    @staticmethod
    def _assert_catalog_checkpoint_exact_retry(
        *,
        cur: Any,
        operation: dict[str, Any],
        expected_row_version: int,
        expected_fencing_token: int,
        checkpoint_ref: HistoricalRangeArtifactRefV1,
        checkpoint: HistoricalRangeSourceCatalogCheckpointV1,
        target_status: HistoricalRangeOperationStatus,
        advance_to_verify: bool,
        next_worker_id: str | None,
        next_lease_token: str | None,
        next_lease_expires_at: datetime | None,
        reason_codes: tuple[str, ...],
        error_json: dict[str, Any] | None,
    ) -> None:
        if int(operation["row_version"]) < expected_row_version + 1:
            raise HistoricalRangeContractError(
                REASON_ROW_VERSION_CONFLICT,
                "catalog checkpoint retry does not follow the supplied row version",
                context={"operation_id": operation["operation_id"]},
            )
        cur.execute(
            """
            SELECT *
            FROM app.advisory_historical_range_operation_attempt
            WHERE operation_id = %s AND fencing_token = %s AND result_hash = %s
            """,
            (
                operation["operation_id"],
                expected_fencing_token,
                checkpoint_ref.semantic_content_hash,
            ),
        )
        attempt = cur.fetchone()
        expected_attempt_status = (
            HistoricalRangeOperationStatus.WAITING_INPUT.value
            if target_status is HistoricalRangeOperationStatus.WAITING_INPUT
            else HistoricalRangeOperationStatus.COMPLETED.value
        )
        if (
            attempt is None
            or str(attempt["status"]) != expected_attempt_status
            or canonicalize(attempt.get("attempt_receipt_ref")) != canonicalize(checkpoint_ref.model_dump(mode="json"))
            or tuple(attempt.get("reason_codes_json") or ()) != reason_codes
            or canonicalize(attempt.get("error_json")) != canonicalize(error_json)
            or canonicalize(attempt.get("result_cursor_json"))
            != canonicalize({"next_requirement_ordinal": checkpoint.next_requirement_ordinal})
        ):
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "catalog checkpoint retry differs from its committed attempt",
                context={"operation_id": operation["operation_id"]},
            )
        if target_status is HistoricalRangeOperationStatus.RUNNING:
            expected_phase = "VERIFY" if advance_to_verify else checkpoint.phase.value
            expected_cursor = 1 if advance_to_verify else checkpoint.next_requirement_ordinal
            if (
                int(operation["fencing_token"]) != expected_fencing_token + 1
                or int(operation["attempt_no"]) != int(attempt["attempt_no"]) + 1
                or str(operation["worker_id"]) != str(next_worker_id)
                or str(operation["lease_token"]) != str(next_lease_token)
                or next_lease_expires_at is None
                or operation["lease_expires_at"] != next_lease_expires_at
                or str(operation["catalog_phase"]) != expected_phase
                or int((operation.get("stable_keyset_cursor_json") or {}).get("next_requirement_ordinal") or 0)
                != expected_cursor
            ):
                raise HistoricalRangeContractError(
                    REASON_IDEMPOTENCY_CONFLICT,
                    "catalog rollover retry differs from the committed successor claim",
                    context={"operation_id": operation["operation_id"]},
                )
        elif int(operation["fencing_token"]) != expected_fencing_token:
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "catalog terminal checkpoint retry uses a different fencing token",
                context={"operation_id": operation["operation_id"]},
            )

    def restart_catalog_generation(
        self,
        *,
        operation_id: str,
        expected_row_version: int,
        expected_fencing_token: int,
        drift_receipt_ref: HistoricalRangeArtifactRefV1,
        next_worker_id: str,
        next_lease_token: str,
        next_lease_expires_at: datetime,
        error_json: dict[str, Any],
    ) -> dict[str, Any]:
        if (
            not str(next_worker_id or "").strip()
            or not str(next_lease_token or "").strip()
            or next_lease_expires_at.tzinfo is None
            or next_lease_expires_at <= datetime.now(UTC)
        ):
            raise ValueError("catalog generation restart requires a complete future successor lease")
        reason_code = "ADVISORY_HR_SOURCE_REVISION_DRIFT"
        now = datetime.now(UTC)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                operation = self._lock_row(
                    cur,
                    table="advisory_historical_range_operation",
                    key_name="operation_id",
                    key_value=operation_id,
                )
                self._require_row_version(operation, expected_row_version, entity="operation", identity=operation_id)
                if (
                    str(operation["operation_type"]) != HistoricalRangeOperationType.BUILD_SOURCE_CATALOG.value
                    or str(operation["status"]) != HistoricalRangeOperationStatus.RUNNING.value
                    or int(operation["fencing_token"] or 0) != expected_fencing_token
                    or str(operation["catalog_phase"]) != HistoricalRangeCatalogPhase.VERIFY.value
                ):
                    raise self._repository_error(
                        "catalog generation restart requires the active VERIFY claim",
                        operation_id=operation_id,
                    )
                batch = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=str(operation["batch_id"]),
                )
                if str(batch["status"]) != HistoricalRangeBatchStatus.PLANNING.value:
                    raise self._repository_error(
                        "catalog generation restart requires PLANNING batch state",
                        operation_id=operation_id,
                    )
                attempt = HistoricalRangeOperationAttemptV1(
                    attempt_id=derive_prefixed_id(
                        "ahroa",
                        {
                            "operation_id": operation_id,
                            "attempt_no": operation["attempt_no"],
                            "fencing_token": expected_fencing_token,
                            "reason_code": reason_code,
                        },
                    ),
                    operation_id=operation_id,
                    attempt_no=int(operation["attempt_no"]),
                    worker_id=str(operation["worker_id"]),
                    lease_token=str(operation["lease_token"]),
                    fencing_token=expected_fencing_token,
                    status=HistoricalRangeOperationStatus.RETRYABLE_FAILED.value,
                    input_cursor_json=operation.get("stable_keyset_cursor_json"),
                    result_cursor_json={"restart_catalog_generation": int(operation["catalog_generation"]) + 1},
                    input_hash=canonical_json_sha256(
                        {
                            "planning_identity_hash": batch["planning_identity_hash"],
                            "catalog_generation": operation["catalog_generation"],
                            "catalog_phase": operation["catalog_phase"],
                            "cursor": operation.get("stable_keyset_cursor_json"),
                        }
                    ),
                    result_hash=drift_receipt_ref.semantic_content_hash,
                    attempt_receipt_ref=drift_receipt_ref,
                    reason_codes=(reason_code,),
                    error_json=error_json,
                    started_at=operation["updated_at"],
                    finished_at=now,
                )
                self._validate_planning_operation_attempt(
                    batch=batch,
                    operation=operation,
                    attempt=attempt,
                )
                self._insert_operation_attempt(cur=cur, attempt=attempt)
                next_generation = int(operation["catalog_generation"]) + 1
                empty_chain_hash = canonical_json_sha256([])
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = 'RUNNING', row_version = row_version + 1,
                        attempt_no = attempt_no + 1, worker_id = %s, lease_token = %s,
                        lease_expires_at = %s, fencing_token = fencing_token + 1,
                        stable_keyset_cursor_json = NULL,
                        catalog_generation = %s, catalog_phase = 'DISCOVER',
                        latest_checkpoint_ref = NULL, latest_checkpoint_hash = NULL,
                        cumulative_resolved_count = 0, cumulative_unresolved_count = 0,
                        cumulative_member_chain_hash = %s,
                        result_status = NULL, result_ref = NULL, result_hash = NULL,
                        error_json = NULL, finished_at = NULL
                    WHERE operation_id = %s AND row_version = %s AND fencing_token = %s
                    RETURNING *
                    """,
                    (
                        next_worker_id,
                        next_lease_token,
                        next_lease_expires_at,
                        next_generation,
                        empty_chain_hash,
                        operation_id,
                        expected_row_version,
                        expected_fencing_token,
                    ),
                )
                updated = self._return_updated(cur, entity="operation", identity=operation_id)
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_batch
                    SET catalog_generation = %s, catalog_phase = 'DISCOVER',
                        catalog_cursor_ordinal = 1,
                        catalog_resolved_count = 0, catalog_unresolved_count = 0,
                        catalog_member_chain_hash = %s,
                        latest_catalog_checkpoint_ref = NULL,
                        latest_catalog_checkpoint_hash = NULL,
                        row_version = row_version + 1
                    WHERE batch_id = %s AND row_version = %s
                    """,
                    (next_generation, empty_chain_hash, batch["batch_id"], batch["row_version"]),
                )
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "batch changed before catalog generation restart committed",
                        context={"batch_id": batch["batch_id"]},
                    )
                return updated

    def materialize_day_plan_chunk(
        self,
        *,
        range_run_id: str,
        date_plan: HistoricalRangeDatePlanV1,
        date_plan_ref: HistoricalRangeArtifactRefV1,
        expected_cursor_ordinal: int,
        chunk_size: int = 500,
    ) -> MaterializedDayPlanChunk:
        if not 1 <= chunk_size <= 500:
            raise ValueError("chunk_size must be between 1 and 500")
        if expected_cursor_ordinal < 0:
            raise ValueError("expected_cursor_ordinal cannot be negative")
        if date_plan_ref.artifact_kind is not HistoricalRangeArtifactKind.DATE_PLAN:
            raise ValueError("date_plan_ref must reference DATE_PLAN")
        if date_plan_ref.payload_sha256 != canonical_json_sha256(date_plan.model_dump(mode="json")):
            raise HistoricalRangeContractError(
                REASON_DAY_PLAN_CONFLICT,
                "date plan object differs from the exact artifact ref payload",
                context={"range_run_id": range_run_id},
            )
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT r.*, b.trade_date_count, b.request_payload_sha256
                    FROM app.advisory_historical_range_run AS r
                    JOIN app.advisory_historical_range_batch AS b ON b.batch_id = r.batch_id
                    WHERE r.range_run_id = %s
                    FOR UPDATE OF r
                    """,
                    (range_run_id,),
                )
                run_row = cur.fetchone()
                if run_row is None:
                    raise self._repository_error("range run does not exist", range_run_id=range_run_id)
                run = dict(run_row)
                if (
                    canonicalize(run["day_plan_ref"]) != canonicalize(date_plan_ref.model_dump(mode="json"))
                    or run["day_plan_hash"] != date_plan_ref.semantic_content_hash
                    or int(run["trade_date_count"]) != len(date_plan.ordered_trade_dates)
                ):
                    raise HistoricalRangeContractError(
                        REASON_DAY_PLAN_CONFLICT,
                        "frozen date plan differs from the range run",
                        context={"range_run_id": range_run_id},
                    )
                self._load_artifact(
                    date_plan_ref,
                    expected_kind=HistoricalRangeArtifactKind.DATE_PLAN,
                    resolved_request_hash=str(run["request_payload_sha256"]),
                    expected_payload=date_plan.model_dump(mode="json"),
                )
                actual_cursor = int(run["day_plan_cursor_ordinal"])
                if actual_cursor != expected_cursor_ordinal:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "day plan cursor differs from the expected ordinal",
                        context={
                            "range_run_id": range_run_id,
                            "expected_cursor_ordinal": expected_cursor_ordinal,
                            "actual_cursor_ordinal": actual_cursor,
                        },
                    )
                stop = min(actual_cursor + chunk_size, len(date_plan.ordered_trade_dates))
                entries: list[HistoricalRangeDayPlanEntryV1] = []
                for ordinal in range(actual_cursor + 1, stop + 1):
                    trade_date = date_plan.ordered_trade_dates[ordinal - 1]
                    previous_id = (
                        derive_day_run_id(
                            range_run_id,
                            date_plan.ordered_trade_dates[ordinal - 2],
                            ordinal - 1,
                        )
                        if ordinal > 1
                        else None
                    )
                    entry = HistoricalRangeDayPlanEntryV1(
                        range_run_id=range_run_id,
                        decision_trade_date=trade_date,
                        ordinal=ordinal,
                        previous_day_run_id=previous_id,
                    )
                    cur.execute(
                        """
                        INSERT INTO app.advisory_historical_range_day_run (
                            day_run_id, range_run_id, decision_trade_date, ordinal,
                            status, row_version, attempt_no, previous_day_run_id
                        ) VALUES (%s, %s, %s, %s, 'PENDING', 1, 0, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (
                            entry.day_run_id,
                            entry.range_run_id,
                            entry.decision_trade_date,
                            entry.ordinal,
                            entry.previous_day_run_id,
                        ),
                    )
                    cur.execute(
                        """
                        SELECT day_run_id, range_run_id, decision_trade_date,
                               ordinal, previous_day_run_id
                        FROM app.advisory_historical_range_day_run
                        WHERE day_run_id = %s
                        """,
                        (entry.day_run_id,),
                    )
                    persisted = cur.fetchone()
                    if persisted is None or not self._day_plan_entry_matches(dict(persisted), entry):
                        raise HistoricalRangeContractError(
                            REASON_DAY_PLAN_CONFLICT,
                            "day plan exact retry resolved to different identity fields",
                            context={"day_run_id": entry.day_run_id},
                        )
                    entries.append(entry)
                if stop != actual_cursor:
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_run
                        SET materialized_day_count = %s,
                            day_plan_cursor_ordinal = %s,
                            row_version = row_version + 1
                        WHERE range_run_id = %s AND row_version = %s
                        """,
                        (stop, stop, range_run_id, run["row_version"]),
                    )
                    if cur.rowcount != 1:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "range run changed during day-plan materialization",
                            context={"range_run_id": range_run_id},
                        )
                return MaterializedDayPlanChunk(
                    range_run_id=range_run_id,
                    previous_cursor_ordinal=actual_cursor,
                    next_cursor_ordinal=stop,
                    entries=tuple(entries),
                    exhausted=stop == len(date_plan.ordered_trade_dates),
                )

    def load_execution_batch(self, *, batch_id: str) -> HistoricalRangeExecutionBatchV1:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT batch_id, status, row_version, request_payload_sha256,
                           request_artifact_ref, date_plan_ref, artifact_root_identity_hash
                    FROM app.advisory_historical_range_batch
                    WHERE batch_id = %s
                    """,
                    (batch_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("execution batch does not exist", batch_id=batch_id)
        payload = dict(row)
        if (
            payload["request_payload_sha256"] is None
            or payload["request_artifact_ref"] is None
            or payload["date_plan_ref"] is None
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "execution requires a sealed historical-range batch",
                context={"batch_id": batch_id, "status": payload.get("status")},
            )
        return HistoricalRangeExecutionBatchV1(
            batch_id=str(payload["batch_id"]),
            status=HistoricalRangeBatchStatus(str(payload["status"])),
            row_version=int(payload["row_version"]),
            resolved_request_hash=str(payload["request_payload_sha256"]),
            request_ref=HistoricalRangeArtifactRefV1.model_validate(payload["request_artifact_ref"]),
            date_plan_ref=HistoricalRangeArtifactRefV1.model_validate(payload["date_plan_ref"]),
            artifact_root_identity_hash=str(payload["artifact_root_identity_hash"]),
        )

    def list_execution_runs(
        self,
        *,
        batch_id: str,
        stable_after_research_program_id: str | None = None,
        limit: int = 500,
    ) -> tuple[HistoricalRangeExecutionRunV1, ...]:
        if not 1 <= limit <= 500:
            raise ValueError("limit must be between 1 and 500")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT batch_id, range_run_id, research_program_id, status, row_version,
                           materialized_day_count, day_plan_cursor_ordinal,
                           final_receipt_ref, final_receipt_hash
                    FROM app.advisory_historical_range_run
                    WHERE batch_id = %s
                      AND (%s IS NULL OR research_program_id > %s)
                    ORDER BY research_program_id, range_run_id
                    LIMIT %s
                    """,
                    (batch_id, stable_after_research_program_id, stable_after_research_program_id, limit),
                )
                rows = cur.fetchall()
        return tuple(
            HistoricalRangeExecutionRunV1(
                batch_id=str(row["batch_id"]),
                range_run_id=str(row["range_run_id"]),
                research_program_id=str(row["research_program_id"]),
                status=HistoricalRangeProgramStatus(str(row["status"])),
                row_version=int(row["row_version"]),
                materialized_day_count=int(row["materialized_day_count"]),
                day_plan_cursor_ordinal=int(row["day_plan_cursor_ordinal"]),
                final_receipt_ref=(
                    HistoricalRangeArtifactRefV1.model_validate(row["final_receipt_ref"])
                    if row["final_receipt_ref"] is not None
                    else None
                ),
                final_receipt_hash=str(row["final_receipt_hash"]) if row["final_receipt_hash"] is not None else None,
            )
            for row in rows
        )

    def list_all_execution_runs(self, *, batch_id: str) -> tuple[HistoricalRangeExecutionRunV1, ...]:
        """Read the complete Program set using the stable keyset page contract."""

        page_size = 500
        stable_after: str | None = None
        rows: list[HistoricalRangeExecutionRunV1] = []
        while True:
            page = self.list_execution_runs(
                batch_id=batch_id,
                stable_after_research_program_id=stable_after,
                limit=page_size,
            )
            if page and stable_after is not None and page[0].research_program_id <= stable_after:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "execution repository returned a non-advancing Program page",
                    context={"batch_id": batch_id, "stable_after_research_program_id": stable_after},
                )
            rows.extend(page)
            if len(page) < page_size:
                return tuple(rows)
            next_stable_after = page[-1].research_program_id
            if next_stable_after == stable_after:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "execution repository Program cursor did not advance",
                    context={"batch_id": batch_id, "stable_after_research_program_id": stable_after},
                )
            stable_after = next_stable_after

    def claim_next_day(
        self,
        *,
        batch_id: str,
        range_run_id: str,
        expected_run_row_version: int,
        worker_id: str,
        lease_token: str,
        lease_seconds: int,
    ) -> HistoricalRangeClaimedDayV1 | None:
        """Atomically assign only the earliest non-success day of one Program."""

        if expected_run_row_version < 1:
            raise ValueError("expected_run_row_version must be positive")
        if not str(worker_id or "").strip() or not str(lease_token or "").strip():
            raise ValueError("worker_id and lease_token are required")
        if not 1 <= lease_seconds <= 86_400:
            raise ValueError("lease_seconds must be between 1 and 86400")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT run.*, batch.status AS batch_status,
                           batch.request_payload_sha256, batch.request_artifact_ref,
                           batch.list_semantics_version, batch.list_semantics_hash
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    WHERE run.range_run_id = %s AND run.batch_id = %s
                    FOR UPDATE OF run, batch
                    """,
                    (range_run_id, batch_id),
                )
                run = cur.fetchone()
                if run is None:
                    raise self._repository_error(
                        "execution range run does not belong to batch",
                        batch_id=batch_id,
                        range_run_id=range_run_id,
                    )
                run_data = dict(run)
                self._require_row_version(run_data, expected_run_row_version, entity="run", identity=range_run_id)
                if str(run_data["status"]) != HistoricalRangeProgramStatus.RUNNING.value:
                    return None
                if str(run_data["batch_status"]) not in {
                    HistoricalRangeBatchStatus.RUNNING.value,
                    HistoricalRangeBatchStatus.PARTIAL.value,
                }:
                    return None
                cur.execute(
                    """
                    SELECT *
                    FROM app.advisory_historical_range_day_run
                    WHERE range_run_id = %s
                      AND status NOT IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    ORDER BY ordinal
                    LIMIT 1
                    FOR UPDATE
                    """,
                    (range_run_id,),
                )
                day_row = cur.fetchone()
                if day_row is None:
                    return None
                day_data = dict(day_row)
                day_status = HistoricalRangeDayStatus(str(day_data["status"]))
                if day_status in {
                    HistoricalRangeDayStatus.FAILED,
                    HistoricalRangeDayStatus.CANCELLED,
                    HistoricalRangeDayStatus.RUNNING,
                }:
                    return None
                if day_status not in {
                    HistoricalRangeDayStatus.PENDING,
                    HistoricalRangeDayStatus.WAITING_INPUT,
                    HistoricalRangeDayStatus.RETRYABLE_FAILED,
                    HistoricalRangeDayStatus.WAITING_PREVIOUS_DAY,
                }:
                    raise self._repository_error(
                        "next execution day has an unsupported non-success state",
                        day_run_id=str(day_data["day_run_id"]),
                        status=day_status.value,
                    )
                if day_status is not HistoricalRangeDayStatus.WAITING_PREVIOUS_DAY:
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_day_run
                        SET status = 'WAITING_PREVIOUS_DAY', row_version = row_version + 1
                        WHERE day_run_id = %s AND row_version = %s
                        RETURNING *
                        """,
                        (day_data["day_run_id"], day_data["row_version"]),
                    )
                    waiting = cur.fetchone()
                    if waiting is None:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "day changed while entering predecessor-wait state",
                            context={"day_run_id": day_data["day_run_id"]},
                        )
                    day_data = dict(waiting)
                predecessor = self._locked_predecessor_for_claim(cur=cur, day=day_data)
                fencing_token = int(day_data.get("current_fencing_token") or 0) + 1
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run
                    SET status = 'RUNNING',
                        row_version = row_version + 1,
                        attempt_no = attempt_no + 1,
                        worker_id = %s,
                        lease_token = %s,
                        lease_expires_at = clock_timestamp() + make_interval(secs => %s),
                        current_fencing_token = %s,
                        previous_day_run_hash = %s,
                        previous_list_version_id = %s,
                        previous_list_version_hash = %s,
                        reason_codes_json = '[]'::jsonb,
                        error_json = NULL,
                        started_at = COALESCE(started_at, clock_timestamp())
                    WHERE day_run_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        worker_id,
                        lease_token,
                        lease_seconds,
                        fencing_token,
                        predecessor["day_receipt_hash"],
                        predecessor["list_version_id"],
                        predecessor["list_version_hash"],
                        day_data["day_run_id"],
                        day_data["row_version"],
                    ),
                )
                claimed = cur.fetchone()
                if claimed is None:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "day changed while being claimed",
                        context={"day_run_id": day_data["day_run_id"]},
                    )
                self._sync_run_aggregate(cur=cur, range_run_id=range_run_id)
                return self._claimed_day_from_row(
                    row=dict(claimed),
                    batch_id=batch_id,
                    research_program_id=str(run_data["research_program_id"]),
                    resolved_request_hash=str(run_data["request_payload_sha256"]),
                    request_ref=HistoricalRangeArtifactRefV1.model_validate(run_data["request_artifact_ref"]),
                    list_semantics_version=str(run_data["list_semantics_version"]),
                    list_semantics_hash=str(run_data["list_semantics_hash"]),
                    predecessor=predecessor,
                )

    def heartbeat_day(
        self,
        *,
        claimed_day: HistoricalRangeClaimedDayV1,
        lease_seconds: int,
    ) -> HistoricalRangeClaimedDayV1:
        if not 1 <= lease_seconds <= 86_400:
            raise ValueError("lease_seconds must be between 1 and 86400")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run AS day
                    SET row_version = day.row_version + 1,
                        lease_expires_at = clock_timestamp() + make_interval(secs => %s)
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    WHERE day.day_run_id = %s
                      AND day.range_run_id = run.range_run_id
                      AND run.batch_id = %s
                      AND day.status = 'RUNNING'
                      AND day.row_version = %s
                      AND day.attempt_no = %s
                      AND day.worker_id = %s
                      AND day.lease_token = %s
                      AND day.current_fencing_token = %s
                    RETURNING day.*, run.research_program_id, batch.request_payload_sha256,
                              batch.request_artifact_ref, batch.list_semantics_version,
                              batch.list_semantics_hash
                    """,
                    (
                        lease_seconds,
                        claimed_day.day_run_id,
                        claimed_day.batch_id,
                        claimed_day.row_version,
                        claimed_day.attempt_no,
                        claimed_day.worker_id,
                        claimed_day.lease_token,
                        claimed_day.fencing_token,
                    ),
                )
                row = cur.fetchone()
        if row is None:
            raise HistoricalRangeContractError(
                REASON_ROW_VERSION_CONFLICT,
                "day heartbeat lost its durable worker/lease/fencing ownership",
                context={"day_run_id": claimed_day.day_run_id},
            )
        return self._claimed_day_from_row(
            row=dict(row),
            batch_id=claimed_day.batch_id,
            research_program_id=str(row["research_program_id"]),
            resolved_request_hash=str(row["request_payload_sha256"]),
            request_ref=HistoricalRangeArtifactRefV1.model_validate(row["request_artifact_ref"]),
            list_semantics_version=str(row["list_semantics_version"]),
            list_semantics_hash=str(row["list_semantics_hash"]),
            predecessor={
                "day_receipt_ref": claimed_day.previous_day_receipt_ref.model_dump(mode="json")
                if claimed_day.previous_day_receipt_ref is not None
                else None,
                "day_receipt_hash": claimed_day.previous_day_receipt_ref.semantic_content_hash
                if claimed_day.previous_day_receipt_ref is not None
                else None,
                "list_version_id": claimed_day.previous_list_version_id,
                "list_version_hash": claimed_day.previous_list_hash,
            },
        )

    def load_expired_claimable_day(
        self,
        *,
        batch_id: str,
        range_run_id: str,
    ) -> HistoricalRangeClaimedDayV1 | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.*, run.research_program_id, run.status AS run_status,
                           batch.status AS batch_status, batch.request_payload_sha256,
                           batch.request_artifact_ref, batch.list_semantics_version,
                           batch.list_semantics_hash
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run ON run.range_run_id = day.range_run_id
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    WHERE run.batch_id = %s AND run.range_run_id = %s
                      AND day.status NOT IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    ORDER BY day.ordinal
                    LIMIT 1
                    """,
                    (batch_id, range_run_id),
                )
                row = cur.fetchone()
                if row is None:
                    return None
                day = dict(row)
                if str(day["status"]) != HistoricalRangeDayStatus.RUNNING.value:
                    return None
                cur.execute("SELECT clock_timestamp() AS now")
                db_now = cur.fetchone()["now"]
                if day["lease_expires_at"] is None or day["lease_expires_at"] > db_now:
                    return None
                if str(day["run_status"]) != HistoricalRangeProgramStatus.RUNNING.value or str(
                    day["batch_status"]
                ) not in {HistoricalRangeBatchStatus.RUNNING.value, HistoricalRangeBatchStatus.PARTIAL.value}:
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "expired day belongs to a non-running Program/batch",
                        context={"day_run_id": day["day_run_id"]},
                    )
                predecessor = self._locked_predecessor_for_claim(cur=cur, day=day)
        return self._claimed_day_from_row(
            row=day,
            batch_id=batch_id,
            research_program_id=str(day["research_program_id"]),
            resolved_request_hash=str(day["request_payload_sha256"]),
            request_ref=HistoricalRangeArtifactRefV1.model_validate(day["request_artifact_ref"]),
            list_semantics_version=str(day["list_semantics_version"]),
            list_semantics_hash=str(day["list_semantics_hash"]),
            predecessor=predecessor,
        )

    def take_over_expired_day(
        self,
        *,
        expired_claim: HistoricalRangeClaimedDayV1,
        expired_attempt: HistoricalRangeDayAttemptV1,
        worker_id: str,
        lease_token: str,
        lease_seconds: int,
    ) -> HistoricalRangeClaimedDayV1:
        if not 1 <= lease_seconds <= 86_400:
            raise ValueError("lease_seconds must be between 1 and 86400")
        worker_id = str(worker_id or "").strip()
        lease_token = str(lease_token or "").strip()
        if not worker_id or not lease_token:
            raise ValueError("day takeover requires worker_id and lease_token")
        self._validate_day_attempt_artifacts(
            attempt=expired_attempt,
            range_run_id=expired_claim.range_run_id,
            resolved_request_hash=expired_claim.resolved_request_hash,
        )
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                current = self._lock_row(
                    cur,
                    table="advisory_historical_range_day_run",
                    key_name="day_run_id",
                    key_value=expired_claim.day_run_id,
                )
                if (
                    str(current["status"]) != HistoricalRangeDayStatus.RUNNING.value
                    or int(current["row_version"]) != expired_claim.row_version
                    or int(current["attempt_no"]) != expired_claim.attempt_no
                    or current["worker_id"] != expired_claim.worker_id
                    or current["lease_token"] != expired_claim.lease_token
                    or int(current["current_fencing_token"] or 0) != expired_claim.fencing_token
                ):
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "expired day ownership changed before takeover",
                        context={"day_run_id": expired_claim.day_run_id},
                    )
                cur.execute("SELECT clock_timestamp() AS now")
                db_now = cur.fetchone()["now"]
                if current["lease_expires_at"] is None or current["lease_expires_at"] > db_now:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "day takeover requires a DB-clock expired lease",
                        context={"day_run_id": expired_claim.day_run_id},
                    )
                self._require_expired_day_attempt(current=current, attempt=expired_attempt)
                self._insert_day_attempt(cur=cur, attempt=expired_attempt)
                next_attempt = int(current["attempt_no"]) + 1
                next_fencing = int(current["current_fencing_token"]) + 1
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run
                    SET row_version = row_version + 1,
                        attempt_no = %s, worker_id = %s, lease_token = %s,
                        lease_expires_at = clock_timestamp() + make_interval(secs => %s),
                        current_fencing_token = %s,
                        reason_codes_json = '[]'::jsonb, error_json = NULL
                    WHERE day_run_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        next_attempt,
                        worker_id,
                        lease_token,
                        lease_seconds,
                        next_fencing,
                        expired_claim.day_run_id,
                        expired_claim.row_version,
                    ),
                )
                claimed = cur.fetchone()
                if claimed is None:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "expired day changed during takeover",
                        context={"day_run_id": expired_claim.day_run_id},
                    )
                predecessor = self._locked_predecessor_for_claim(cur=cur, day=dict(claimed))
        return self._claimed_day_from_row(
            row=dict(claimed),
            batch_id=expired_claim.batch_id,
            research_program_id=expired_claim.research_program_id,
            resolved_request_hash=expired_claim.resolved_request_hash,
            request_ref=expired_claim.request_ref,
            list_semantics_version=expired_claim.list_semantics_version,
            list_semantics_hash=expired_claim.list_semantics_hash,
            predecessor=predecessor,
        )

    @staticmethod
    def _success_day_identity(day):
        return (
            int(day["row_version"]), int(day["ordinal"]), day["decision_trade_date"], str(day["status"]),
            str(day["day_receipt_hash"]), str(day["candidate_artifact_hash"]), str(day["list_version_id"]),
            str(day["list_version_hash"]), int(day["attempt_no"]),
        )

    @staticmethod
    def _success_day_select():
        return """
            SELECT day.day_run_id, day.ordinal, day.decision_trade_date, day.status, day.row_version,
                   day.day_receipt_hash, day.candidate_artifact_hash, day.list_version_id,
                   day.list_version_hash, day.attempt_no,
                   (SELECT count(*) FROM app.advisory_historical_range_candidate c
                    WHERE c.day_run_id = day.day_run_id) AS candidate_count,
                   (SELECT count(*) FROM app.advisory_historical_range_list_item item
                    WHERE item.list_version_id = day.list_version_id) AS item_count,
                   (SELECT count(*) FROM app.advisory_historical_range_episode_snapshot episode
                    WHERE episode.list_version_id = day.list_version_id) AS episode_count
            FROM app.advisory_historical_range_day_run day
        """

    def _remember_success_day(self, day, readback):
        anchor = HistoricalRangeSuccessfulDayAnchor(
            ordinal=readback.ordinal, decision_trade_date=readback.decision_trade_date,
            receipt_ref=readback.receipt_ref, receipt=readback.receipt.model_copy(deep=True),
            db_identity=self._success_day_identity(day),
            fact_counts=(len(readback.candidate_payload.candidates), len(readback.receipt.items),
                         len(readback.receipt.episode_snapshots)),
            prediction_ref=deepcopy(readback.candidate_payload.raw_inference_receipt.get("historical_prediction_ref")),
        )
        with self._success_day_lock:
            self._verified_success_days[str(day["day_run_id"])] = anchor
            self._verified_success_days.move_to_end(str(day["day_run_id"]))
            while len(self._verified_success_days) > 512:
                self._verified_success_days.popitem(last=False)
        return anchor

    def _success_day_anchor(self, day):
        with self._success_day_lock:
            anchor = self._verified_success_days.get(str(day["day_run_id"]))
        counts = (int(day["candidate_count"]), int(day["item_count"]), int(day["episode_count"]))
        if anchor is not None and anchor.db_identity == self._success_day_identity(day) and anchor.fact_counts == counts:
            # Exact file hashes are checked again even after a process-local full
            # readback. Immutable committed DB facts are identified by the
            # terminal row/hash anchors and their complete population counts.
            for ref in (anchor.receipt_ref, anchor.receipt.candidate_artifact_ref, anchor.receipt.decision_mark_set_ref):
                self._artifact_store.verify_ref_bytes(ref)
            return HistoricalRangeSuccessfulDayAnchor(
                anchor.ordinal, anchor.decision_trade_date, anchor.receipt_ref, anchor.receipt.model_copy(deep=True),
                anchor.db_identity, anchor.fact_counts, deepcopy(anchor.prediction_ref),
            )
        self.full_readback_successful_day(day_run_id=str(day["day_run_id"]))
        with self._success_day_lock:
            checked = self._verified_success_days[str(day["day_run_id"])]
        if checked.db_identity != self._success_day_identity(day) or checked.fact_counts != counts:
            raise HistoricalRangeContractError(REASON_REPOSITORY_CONFLICT,
                                               "successful day changed during exact readback")
        return HistoricalRangeSuccessfulDayAnchor(
            checked.ordinal, checked.decision_trade_date, checked.receipt_ref, checked.receipt.model_copy(deep=True),
            checked.db_identity, checked.fact_counts, deepcopy(checked.prediction_ref),
        )

    def load_predecessor_state(self, *, day_run_id: str) -> HistoricalRangePredecessorStateV1:
        """Load and fully verify only the immediately preceding committed day."""
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT previous_day_run_id
                    FROM app.advisory_historical_range_day_run
                    WHERE day_run_id = %s
                    """,
                    (day_run_id,),
                )
                row = cur.fetchone()
                if row is None:
                    raise self._repository_error("day run does not exist", day_run_id=day_run_id)
                predecessor_day_run_id = row["previous_day_run_id"]
                if predecessor_day_run_id is None:
                    return HistoricalRangePredecessorStateV1(day_run_id=day_run_id)
                cur.execute(self._success_day_select() + " WHERE day.day_run_id = %s", (predecessor_day_run_id,))
                predecessor_row = cur.fetchone()
        if predecessor_row is None:
            raise self._repository_error("day predecessor does not exist", day_run_id=day_run_id)
        readback = self._success_day_anchor(predecessor_row)
        active = tuple(
            item
            for item in readback.receipt.episode_snapshots
            if item.recommendation_state in {"ACTIVE", "ACTIVE_AT_RANGE_END"}
            or (item.mark_json.get("signal_tracking") or {}).get("state") in {"PAUSED", "EXIT_PENDING"}
        )
        return HistoricalRangePredecessorStateV1(
            day_run_id=day_run_id,
            list_version=readback.receipt.list_version,
            active_episodes=active,
            day_receipt_ref=readback.receipt_ref,
        )

    def full_readback_successful_day(self, *, day_run_id: str) -> HistoricalRangeSuccessfulDayReadbackV1:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.*, run.research_program_id, batch.request_payload_sha256, batch.request_artifact_ref
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run ON run.range_run_id = day.range_run_id
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    WHERE day.day_run_id = %s
                    """,
                    (day_run_id,),
                )
                day_row = cur.fetchone()
                if day_row is None:
                    raise self._repository_error("day run does not exist", day_run_id=day_run_id)
                day = dict(day_row)
                if day["status"] not in {
                    HistoricalRangeDayStatus.COMPLETE.value,
                    HistoricalRangeDayStatus.VALID_NO_CANDIDATE.value,
                }:
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "full readback requires a successful day",
                        context={"day_run_id": day_run_id, "status": day["status"]},
                    )
                if any(
                    day.get(field) is None
                    for field in (
                        "day_input_hash",
                        "candidate_artifact_ref",
                        "list_version_id",
                        "day_receipt_ref",
                    )
                ):
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "successful day has incomplete canonical refs",
                        context={"day_run_id": day_run_id},
                    )
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_list_version WHERE list_version_id = %s",
                    (day["list_version_id"],),
                )
                list_row = cur.fetchone()
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_list_item WHERE list_version_id = %s ORDER BY symbol, action",
                    (day["list_version_id"],),
                )
                item_rows = tuple(dict(item) for item in cur.fetchall())
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_episode_snapshot WHERE list_version_id = %s ORDER BY symbol, episode_id",
                    (day["list_version_id"],),
                )
                episode_rows = tuple(dict(item) for item in cur.fetchall())
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_candidate WHERE day_run_id = %s ORDER BY symbol",
                    (day_run_id,),
                )
                candidate_rows = tuple(dict(item) for item in cur.fetchall())
                cur.execute(
                    "SELECT * FROM app.advisory_historical_range_day_attempt WHERE day_run_id = %s AND attempt_no = %s",
                    (day_run_id, day["attempt_no"]),
                )
                attempt_row = cur.fetchone()
        if list_row is None or attempt_row is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "successful day lacks its canonical list or final attempt",
                context={"day_run_id": day_run_id},
            )
        list_version = self._list_version_fact_from_row(dict(list_row))
        items = tuple(self._list_item_fact_from_row(item) for item in item_rows)
        episodes = tuple(self._episode_fact_from_row(item) for item in episode_rows)
        attempt = self._day_attempt_from_row(dict(attempt_row))
        receipt_ref = HistoricalRangeArtifactRefV1.model_validate(day["day_receipt_ref"])
        candidate_ref = HistoricalRangeArtifactRefV1.model_validate(day["candidate_artifact_ref"])
        if (
            receipt_ref.semantic_content_hash != day["day_receipt_hash"]
            or candidate_ref.semantic_content_hash != day["candidate_artifact_hash"]
            or list_version.list_content_hash != day["list_version_hash"]
            or list_version.list_version_id != day["list_version_id"]
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "successful day ref/hash columns do not close their canonical facts",
                context={"day_run_id": day_run_id},
            )
        receipt_envelope = self._load_artifact(
            receipt_ref,
            expected_kind=HistoricalRangeArtifactKind.DAY_RECEIPT,
            resolved_request_hash=str(day["request_payload_sha256"]),
            range_run_id=str(day["range_run_id"]),
            day_run_id=day_run_id,
            allow_direct_predecessor_day_run_id=(
                str(day["previous_day_run_id"]) if day["previous_day_run_id"] is not None else None
            ),
            validate_recursive_upstream=False,
        )
        receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(receipt_envelope.payload)
        expected_receipt = build_day_receipt_payload_v2(
            range_run_id=str(day["range_run_id"]),
            day_run_id=day_run_id,
            terminal_status=HistoricalRangeDayStatus(str(day["status"])),
            day_input_hash=str(day["day_input_hash"]),
            candidate_artifact_ref=candidate_ref,
            decision_mark_set_ref=receipt.decision_mark_set_ref,
            previous_day_receipt_ref=receipt.previous_day_receipt_ref,
            list_version=list_version,
            items=items,
            episodes=episodes,
            reason_codes=tuple(day["reason_codes_json"] or ()),
        )
        if canonicalize(receipt.model_dump(mode="json")) != canonicalize(expected_receipt):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "successful DAY_RECEIPT differs from DB list facts",
                context={"day_run_id": day_run_id},
            )
        expected_upstream = (receipt.candidate_artifact_ref, receipt.decision_mark_set_ref) + (
            (receipt.previous_day_receipt_ref,) if receipt.previous_day_receipt_ref is not None else ()
        )
        if tuple(receipt_envelope.upstream_refs) != tuple(
            sorted(
                expected_upstream,
                key=lambda ref: (ref.artifact_kind.value, ref.semantic_content_hash, ref.relative_path),
            )
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "successful DAY_RECEIPT upstream set differs from its typed payload",
                context={"day_run_id": day_run_id},
            )
        candidate_envelope = self._load_artifact(
            receipt.candidate_artifact_ref,
            expected_kind=HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT,
            resolved_request_hash=str(day["request_payload_sha256"]),
            range_run_id=str(day["range_run_id"]),
            day_run_id=day_run_id,
        )
        candidate_payload = self._artifact_store.validated_candidate_payload(candidate_envelope, receipt.candidate_artifact_ref)
        from .continuation import INHERITED_EVIDENCE_KEY, INHERITED_PRODUCER, verify_inherited_source

        if (candidate_envelope.producer_contract_version == INHERITED_PRODUCER
                or INHERITED_EVIDENCE_KEY in candidate_payload.raw_inference_receipt):
            request = self._load_artifact(
                HistoricalRangeArtifactRefV1.model_validate(day["request_artifact_ref"]),
                expected_kind=HistoricalRangeArtifactKind.REQUEST,
                resolved_request_hash=str(day["request_payload_sha256"]),
            )
            lineage = HistoricalRangeResolvedRequestArtifactPayloadV1.model_validate(request.payload).resolved_request.continuation
            verify_inherited_source(store=self._artifact_store, lineage=lineage, candidate=candidate_payload, ordinal=int(day["ordinal"]))
        expected_candidates = tuple(sorted(candidate_payload.candidates, key=lambda item: item.symbol))
        artifact_document = receipt.candidate_artifact_ref.model_dump(mode="json")
        if len(candidate_rows) != len(expected_candidates) or any(
            any(row[field] != getattr(fact, field) for field in HistoricalRangeCandidateFactV1.model_fields)
            or row["artifact_ref"] != artifact_document
            or row["artifact_hash"] != receipt.candidate_artifact_ref.semantic_content_hash
            for row, fact in zip(candidate_rows, expected_candidates, strict=True)
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "candidate DB facts differ from the exact candidate artifact",
                context={"day_run_id": day_run_id},
            )
        mark_envelope = self._load_artifact(
            receipt.decision_mark_set_ref,
            expected_kind=HistoricalRangeArtifactKind.DECISION_MARK_SET,
            resolved_request_hash=str(day["request_payload_sha256"]),
            range_run_id=str(day["range_run_id"]),
            day_run_id=day_run_id,
            allow_direct_predecessor_day_run_id=(
                str(day["previous_day_run_id"]) if day["previous_day_run_id"] is not None else None
            ),
            validate_recursive_upstream=False,
        )
        mark_set = HistoricalRangeDecisionMarkSetV1.model_validate(mark_envelope.payload)
        if mark_set.predecessor_day_receipt_ref != receipt.previous_day_receipt_ref:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "decision mark predecessor differs from the successful day receipt",
                context={"day_run_id": day_run_id},
            )
        expected_mark_upstream = (mark_set.upstream_request_ref,) + (
            (mark_set.predecessor_day_receipt_ref,) if mark_set.predecessor_day_receipt_ref is not None else ()
        )
        if tuple(mark_envelope.upstream_refs) != tuple(
            sorted(
                expected_mark_upstream,
                key=lambda ref: (ref.artifact_kind.value, ref.semantic_content_hash, ref.relative_path),
            )
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "decision mark upstream set differs from its typed direct lineage",
                context={"day_run_id": day_run_id},
            )
        if attempt.attempt_receipt_ref != receipt_ref or attempt.status != str(day["status"]):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "successful day final attempt differs from the canonical receipt",
                context={"day_run_id": day_run_id},
            )
        readback = HistoricalRangeSuccessfulDayReadbackV1(
            ordinal=int(day["ordinal"]),
            decision_trade_date=day["decision_trade_date"],
            receipt_ref=receipt_ref,
            receipt=receipt,
            candidate_payload=candidate_payload,
            decision_mark_set=mark_set,
            attempt=attempt,
        )
        self._remember_success_day(day, readback)
        return readback

    def load_episode_entry_sequences(self, *, range_run_id: str) -> dict[str, int]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT symbol, MAX(entry_sequence) AS entry_sequence
                    FROM app.advisory_historical_range_episode_snapshot
                    WHERE range_run_id = %s
                    GROUP BY symbol
                    """,
                    (range_run_id,),
                )
                return {str(row["symbol"]): int(row["entry_sequence"]) for row in cur.fetchall()}

    def load_verified_prediction_prefix(self, *, range_run_id, candidates):
        """Use prediction references from already verified immutable completed days."""
        result = {}
        with self._success_day_lock:
            for ordinal, (day, ref) in enumerate(candidates.items(), start=1):
                day_id = derive_day_run_id(range_run_id, day, ordinal)
                anchor = self._verified_success_days.get(day_id)
                if anchor is not None and anchor.receipt.candidate_artifact_ref == ref:
                    result[day] = deepcopy(anchor.prediction_ref)
        return result

    def load_completed_candidate_prefix(
        self, *, range_run_id: str, completed_days: int,
    ) -> dict[date, HistoricalRangeArtifactRefV1]:
        """Read the exact committed prefix without re-running any of its predictions."""
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT ordinal, decision_trade_date, candidate_artifact_ref, candidate_artifact_hash
                    FROM app.advisory_historical_range_day_run
                    WHERE range_run_id = %s AND status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    ORDER BY ordinal
                    """,
                    (range_run_id,),
                )
                rows = cur.fetchall()
        if [row["ordinal"] for row in rows] != list(range(1, completed_days + 1)):
            raise self._repository_error("committed prediction prefix is not contiguous", range_run_id=range_run_id)
        result = {}
        for row in rows:
            ref = HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])
            if ref.semantic_content_hash != row["candidate_artifact_hash"]:
                raise self._repository_error("committed candidate reference hash differs", range_run_id=range_run_id)
            result[row["decision_trade_date"]] = ref
        return result

    def load_reusable_candidate_ref(self, *, day_run_id: str) -> HistoricalRangeArtifactRefV1 | None:
        """Return only the latest durable non-success attempt's exact candidate ref."""

        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.status AS day_status, attempt.candidate_artifact_ref
                    FROM app.advisory_historical_range_day_run AS day
                    LEFT JOIN LATERAL (
                        SELECT candidate_artifact_ref
                        FROM app.advisory_historical_range_day_attempt
                        WHERE day_run_id = day.day_run_id
                          AND status IN ('WAITING_INPUT', 'RETRYABLE_FAILED')
                          AND candidate_artifact_ref IS NOT NULL
                        ORDER BY attempt_no DESC
                        LIMIT 1
                    ) AS attempt ON TRUE
                    WHERE day.day_run_id = %s
                    """,
                    (day_run_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("day run does not exist", day_run_id=day_run_id)
        if str(row["day_status"]) != HistoricalRangeDayStatus.RUNNING.value:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "candidate reuse requires a currently claimed RUNNING day",
                context={"day_run_id": day_run_id, "status": row["day_status"]},
            )
        if row["candidate_artifact_ref"] is None:
            return None
        return HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])

    def load_cancellation_day_contexts(
        self,
        *,
        batch_id: str,
    ) -> tuple[HistoricalRangeCancellationDayContext, ...]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.*, run.research_program_id,
                           batch.request_payload_sha256, batch.request_artifact_ref,
                           predecessor.day_receipt_ref AS previous_day_receipt_ref,
                           predecessor.list_version_hash AS previous_list_hash
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run ON run.range_run_id = day.range_run_id
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    LEFT JOIN app.advisory_historical_range_day_run AS predecessor
                      ON predecessor.day_run_id = day.previous_day_run_id
                     AND predecessor.status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    WHERE run.batch_id = %s
                      AND day.status NOT IN ('COMPLETE', 'VALID_NO_CANDIDATE', 'FAILED', 'CANCELLED')
                    ORDER BY run.research_program_id, day.ordinal
                    """,
                    (batch_id,),
                )
                rows = tuple(dict(item) for item in cur.fetchall())
        return tuple(
            HistoricalRangeCancellationDayContext(
                batch_id=batch_id,
                range_run_id=str(row["range_run_id"]),
                research_program_id=str(row["research_program_id"]),
                day_run_id=str(row["day_run_id"]),
                ordinal=int(row["ordinal"]),
                row_version=int(row["row_version"]),
                status=HistoricalRangeDayStatus(str(row["status"])),
                attempt_no=int(row["attempt_no"]),
                worker_id=(str(row["worker_id"]) if row.get("worker_id") is not None else None),
                lease_token=(str(row["lease_token"]) if row.get("lease_token") is not None else None),
                fencing_token=(
                    int(row["current_fencing_token"]) if row.get("current_fencing_token") is not None else None
                ),
                resolved_request_hash=str(row["request_payload_sha256"]),
                request_ref=HistoricalRangeArtifactRefV1.model_validate(row["request_artifact_ref"]),
                previous_list_hash=(str(row["previous_list_hash"]) if row["previous_list_hash"] else None),
                previous_day_receipt_ref=(
                    HistoricalRangeArtifactRefV1.model_validate(row["previous_day_receipt_ref"])
                    if row["previous_day_receipt_ref"] is not None
                    else None
                ),
            )
            for row in rows
        )

    def load_cancelled_day_results(
        self,
        *,
        batch_id: str,
    ) -> tuple[HistoricalRangeOperationCancelledDayResultV1, ...]:
        """Read every materialized cancelled day and its exact terminal attempt."""

        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT run.research_program_id, day.range_run_id, day.day_run_id,
                           day.ordinal, day.row_version, day.attempt_no,
                           day.current_fencing_token, attempt.attempt_no AS receipt_attempt_no,
                           attempt.fencing_token AS receipt_fencing_token,
                           attempt.attempt_receipt_ref
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run
                      ON run.range_run_id = day.range_run_id
                    LEFT JOIN LATERAL (
                        SELECT terminal.attempt_no, terminal.fencing_token,
                               terminal.attempt_receipt_ref
                        FROM app.advisory_historical_range_day_attempt AS terminal
                        WHERE terminal.day_run_id = day.day_run_id
                          AND terminal.status = 'CANCELLED'
                        ORDER BY terminal.attempt_no DESC
                        LIMIT 1
                    ) AS attempt ON TRUE
                    WHERE run.batch_id = %s AND day.status = 'CANCELLED'
                    ORDER BY run.research_program_id, day.ordinal, day.day_run_id
                    """,
                    (batch_id,),
                )
                rows = tuple(dict(item) for item in cur.fetchall())
        results: list[HistoricalRangeOperationCancelledDayResultV1] = []
        for row in rows:
            if (
                row["attempt_receipt_ref"] is None
                or row["receipt_attempt_no"] is None
                or row["receipt_fencing_token"] is None
                or int(row["receipt_attempt_no"]) != int(row["attempt_no"])
                or int(row["receipt_fencing_token"]) != int(row["current_fencing_token"] or 0)
            ):
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "cancelled day lacks its exact terminal attempt receipt",
                    context={"batch_id": batch_id, "day_run_id": row["day_run_id"]},
                )
            results.append(
                HistoricalRangeOperationCancelledDayResultV1(
                    range_run_id=str(row["range_run_id"]),
                    research_program_id=str(row["research_program_id"]),
                    day_run_id=str(row["day_run_id"]),
                    ordinal=int(row["ordinal"]),
                    row_version=int(row["row_version"]),
                    attempt_no=int(row["attempt_no"]),
                    fencing_token=int(row["current_fencing_token"]),
                    attempt_receipt_ref=HistoricalRangeArtifactRefV1.model_validate(row["attempt_receipt_ref"]),
                )
            )
        return tuple(results)

    def cancel_execution_batch(
        self,
        *,
        batch_id: str,
        expected_batch_row_version: int,
        attempts: Mapping[str, HistoricalRangeDayAttemptV1],
    ) -> tuple[str, ...]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                batch = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=batch_id,
                )
                self._require_row_version(batch, expected_batch_row_version, entity="batch", identity=batch_id)
                if str(batch["status"]) not in {
                    HistoricalRangeBatchStatus.QUEUED.value,
                    HistoricalRangeBatchStatus.RUNNING.value,
                    HistoricalRangeBatchStatus.PARTIAL.value,
                    HistoricalRangeBatchStatus.WAITING_INPUT.value,
                }:
                    raise self._repository_error(
                        "historical execution batch is not cancellable",
                        batch_id=batch_id,
                        status=batch["status"],
                    )
                cur.execute(
                    """
                    SELECT day.*
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run ON run.range_run_id = day.range_run_id
                    WHERE run.batch_id = %s
                      AND day.status NOT IN ('COMPLETE', 'VALID_NO_CANDIDATE', 'FAILED', 'CANCELLED')
                    ORDER BY day.range_run_id, day.ordinal
                    FOR UPDATE OF day
                    """,
                    (batch_id,),
                )
                days = tuple(dict(item) for item in cur.fetchall())
                if set(attempts) != {str(item["day_run_id"]) for item in days}:
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "cancel attempt set differs from current nonterminal day set",
                        context={"batch_id": batch_id},
                    )
                touched_runs: set[str] = set()
                for day in days:
                    attempt = attempts[str(day["day_run_id"])]
                    self._validate_day_attempt_artifacts(
                        attempt=attempt,
                        range_run_id=str(day["range_run_id"]),
                        resolved_request_hash=str(batch["request_payload_sha256"]),
                    )
                    expected_attempt = (
                        int(day["attempt_no"]) if day["status"] == "RUNNING" else int(day["attempt_no"]) + 1
                    )
                    expected_fencing = (
                        int(day["current_fencing_token"])
                        if day["status"] == "RUNNING"
                        else int(day["current_fencing_token"] or 0) + 1
                    )
                    if (
                        attempt.attempt_no != expected_attempt
                        or attempt.fencing_token != expected_fencing
                        or attempt.status != HistoricalRangeDayStatus.CANCELLED.value
                    ):
                        raise ValueError("cancel attempt differs from the current day ownership/state")
                    if day["status"] == "RUNNING" and (
                        attempt.worker_id != day["worker_id"] or attempt.lease_token != day["lease_token"]
                    ):
                        raise ValueError("RUNNING day cancel attempt must fence its current worker/lease")
                    self._insert_day_attempt(cur=cur, attempt=attempt)
                    cur.execute(
                        """
                        UPDATE app.advisory_historical_range_day_run
                        SET status = 'CANCELLED', row_version = row_version + 1,
                            attempt_no = %s, current_fencing_token = %s,
                            worker_id = NULL, lease_token = NULL, lease_expires_at = NULL,
                            reason_codes_json = %s, error_json = %s,
                            started_at = COALESCE(started_at, %s), finished_at = %s
                        WHERE day_run_id = %s AND row_version = %s
                        """,
                        (
                            attempt.attempt_no,
                            attempt.fencing_token,
                            psycopg2.extras.Json(list(attempt.reason_codes)),
                            psycopg2.extras.Json(attempt.error_json),
                            attempt.started_at,
                            attempt.finished_at,
                            day["day_run_id"],
                            day["row_version"],
                        ),
                    )
                    if cur.rowcount != 1:
                        raise HistoricalRangeContractError(
                            REASON_ROW_VERSION_CONFLICT,
                            "day changed while being cancelled",
                            context={"day_run_id": day["day_run_id"]},
                        )
                    touched_runs.add(str(day["range_run_id"]))
                cur.execute(
                    "SELECT range_run_id, day_plan_cursor_ordinal FROM app.advisory_historical_range_run WHERE batch_id = %s",
                    (batch_id,),
                )
                run_rows = tuple(dict(item) for item in cur.fetchall())
                total = int(batch["trade_date_count"])
                for run in run_rows:
                    if int(run["day_plan_cursor_ordinal"]) < total:
                        cur.execute(
                            """
                            UPDATE app.advisory_historical_range_run
                            SET cancelled_from_ordinal = COALESCE(cancelled_from_ordinal, %s),
                                row_version = row_version + 1
                            WHERE range_run_id = %s
                            """,
                            (int(run["day_plan_cursor_ordinal"]) + 1, run["range_run_id"]),
                        )
                    touched_runs.add(str(run["range_run_id"]))
                for range_run_id in sorted(touched_runs):
                    self._sync_run_aggregate(cur=cur, range_run_id=range_run_id)
                aggregate = self._batch_aggregate(cur=cur, batch_id=batch_id)
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_batch
                    SET status = 'CANCELLING', waiting_stage = NULL, row_version = row_version + 1,
                        successful_day_count = %s, terminal_failed_day_count = %s,
                        completed_program_count = %s, failed_program_count = %s,
                        waiting_program_count = %s, retryable_program_count = %s,
                        partial_program_count = %s, recoverable_program_count = %s,
                        started_at = COALESCE(started_at, clock_timestamp())
                    WHERE batch_id = %s AND row_version = %s
                    """,
                    (
                        aggregate["successful_day_count"],
                        aggregate["terminal_failed_day_count"],
                        aggregate["completed_program_count"],
                        aggregate["failed_program_count"],
                        aggregate["waiting_program_count"],
                        aggregate["retryable_program_count"],
                        aggregate["partial_program_count"],
                        aggregate["recoverable_program_count"],
                        batch_id,
                        expected_batch_row_version,
                    ),
                )
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "batch changed while committing CANCELLING aggregate",
                        context={"batch_id": batch_id},
                    )
        return tuple(sorted(touched_runs))

    def load_run_finalization_facts(self, *, range_run_id: str) -> HistoricalRangeRunFinalizationFacts:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT run.batch_id, run.range_run_id, run.research_program_id,
                           run.status, run.row_version, run.materialized_day_count,
                           run.day_plan_cursor_ordinal, run.final_receipt_ref,
                           run.final_receipt_hash, run.cancelled_from_ordinal,
                           batch.request_payload_sha256,
                           batch.trade_date_count
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = run.batch_id
                    WHERE run.range_run_id = %s
                    """,
                    (range_run_id,),
                )
                run_row = cur.fetchone()
                if run_row is None:
                    raise self._repository_error("range run does not exist", range_run_id=range_run_id)
                run_data = dict(run_row)
                cur.execute(
                    self._success_day_select() + " WHERE day.range_run_id = %s ORDER BY day.ordinal",
                    (range_run_id,),
                )
                day_rows = tuple(dict(item) for item in cur.fetchall())
        run = HistoricalRangeExecutionRunV1(
            batch_id=str(run_data["batch_id"]),
            range_run_id=str(run_data["range_run_id"]),
            research_program_id=str(run_data["research_program_id"]),
            status=HistoricalRangeProgramStatus(str(run_data["status"])),
            row_version=int(run_data["row_version"]),
            materialized_day_count=int(run_data["materialized_day_count"]),
            day_plan_cursor_ordinal=int(run_data["day_plan_cursor_ordinal"]),
            final_receipt_ref=(
                HistoricalRangeArtifactRefV1.model_validate(run_data["final_receipt_ref"])
                if run_data["final_receipt_ref"] is not None
                else None
            ),
            final_receipt_hash=(str(run_data["final_receipt_hash"]) if run_data["final_receipt_hash"] else None),
        )
        successful: list[HistoricalRangeSuccessfulDayAnchor] = []
        blocking: dict[str, Any] | None = None
        success_statuses = {
            HistoricalRangeDayStatus.COMPLETE.value,
            HistoricalRangeDayStatus.VALID_NO_CANDIDATE.value,
        }
        for expected_ordinal, day in enumerate(day_rows, start=1):
            if int(day["ordinal"]) != expected_ordinal:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "materialized day ordinals are not contiguous",
                    context={"range_run_id": range_run_id},
                )
            if blocking is None and str(day["status"]) in success_statuses:
                readback = self._success_day_anchor(day)
                if successful:
                    previous = successful[-1]
                    if (
                        readback.receipt.previous_day_receipt_ref != previous.receipt_ref
                        or readback.receipt.list_version.previous_list_version_id
                        != previous.receipt.list_version.list_version_id
                        or readback.receipt.list_version.previous_list_hash
                        != previous.receipt.list_version.list_content_hash
                        or readback.receipt.list_version.previous_day_receipt_hash
                        != previous.receipt_ref.semantic_content_hash
                    ):
                        raise HistoricalRangeContractError(
                            REASON_REPOSITORY_CONFLICT,
                            "successful day receipt chain has a non-exact predecessor edge",
                            context={"range_run_id": range_run_id, "ordinal": expected_ordinal},
                        )
                elif (
                    readback.receipt.previous_day_receipt_ref is not None
                    or readback.receipt.list_version.previous_list_version_id is not None
                ):
                    raise HistoricalRangeContractError(
                        REASON_REPOSITORY_CONFLICT,
                        "first successful day unexpectedly carries predecessor state",
                        context={"range_run_id": range_run_id},
                    )
                successful.append(readback)
                continue
            if blocking is None:
                blocking = day
            elif str(day["status"]) in success_statuses:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "range run contains a successful day after a blocking ordinal",
                    context={"range_run_id": range_run_id, "ordinal": expected_ordinal},
                )
        blocking_ref: HistoricalRangeArtifactRefV1 | None = None
        blocking_status: HistoricalRangeDayStatus | None = None
        blocking_ordinal: int | None = None
        blocking_day_run_id: str | None = None
        if blocking is not None:
            blocking_day_run_id = str(blocking["day_run_id"])
            blocking_ordinal = int(blocking["ordinal"])
            blocking_status = HistoricalRangeDayStatus(str(blocking["status"]))
            with self._conn_factory() as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(
                        """
                        SELECT attempt_receipt_ref
                        FROM app.advisory_historical_range_day_attempt
                        WHERE day_run_id = %s AND status = %s
                        ORDER BY attempt_no DESC
                        LIMIT 1
                        """,
                        (blocking_day_run_id, blocking_status.value),
                    )
                    attempt_row = cur.fetchone()
            if attempt_row is not None and attempt_row["attempt_receipt_ref"] is not None:
                blocking_ref = HistoricalRangeArtifactRefV1.model_validate(attempt_row["attempt_receipt_ref"])
        executed_count = len(successful) + (
            1 if blocking_status in {HistoricalRangeDayStatus.FAILED, HistoricalRangeDayStatus.CANCELLED} else 0
        )
        total_day_count = int(run_data["trade_date_count"])
        return HistoricalRangeRunFinalizationFacts(
            run=run,
            resolved_request_hash=str(run_data["request_payload_sha256"]),
            total_day_count=total_day_count,
            successful_days=tuple(successful),
            blocking_day_run_id=blocking_day_run_id,
            blocking_ordinal=blocking_ordinal,
            blocking_trade_date=(blocking["decision_trade_date"] if blocking is not None else None),
            blocking_status=blocking_status,
            blocking_attempt_receipt_ref=blocking_ref,
            unexecuted_day_count=max(total_day_count - executed_count, 0),
            cancelled_from_ordinal=(
                int(run_data["cancelled_from_ordinal"]) if run_data["cancelled_from_ordinal"] is not None else None
            ),
        )

    def finish_failed_day(
        self,
        *,
        claimed_day: HistoricalRangeClaimedDayV1,
        target_status: HistoricalRangeDayStatus,
        attempt: HistoricalRangeDayAttemptV1,
        reason_codes: Sequence[str],
        error_json: dict[str, Any],
    ) -> dict[str, Any]:
        if target_status not in {
            HistoricalRangeDayStatus.WAITING_INPUT,
            HistoricalRangeDayStatus.RETRYABLE_FAILED,
            HistoricalRangeDayStatus.FAILED,
            HistoricalRangeDayStatus.CANCELLED,
        }:
            raise ValueError("finish_failed_day requires a non-success terminal or recoverable status")
        day_identity = self._get_day_artifact_identity(claimed_day.day_run_id)
        range_run_id = day_identity["range_run_id"]
        resolved_request_hash = claimed_day.resolved_request_hash
        if str(range_run_id) != claimed_day.range_run_id:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "claimed day range identity differs from durable state",
                context={"day_run_id": claimed_day.day_run_id},
            )
        self._validate_day_attempt_artifacts(
            attempt=attempt,
            range_run_id=claimed_day.range_run_id,
            resolved_request_hash=resolved_request_hash,
        )
        if (
            attempt.day_run_id != claimed_day.day_run_id
            or attempt.attempt_no != claimed_day.attempt_no
            or attempt.worker_id != claimed_day.worker_id
            or attempt.lease_token != claimed_day.lease_token
            or attempt.fencing_token != claimed_day.fencing_token
            or attempt.status != target_status.value
            or attempt.reason_codes != tuple(sorted(reason_codes))
            or canonicalize(attempt.error_json) != canonicalize(error_json)
        ):
            raise ValueError("failed day attempt does not close the claimed worker/fencing/error identity")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                day = self._lock_row(
                    cur,
                    table="advisory_historical_range_day_run",
                    key_name="day_run_id",
                    key_value=claimed_day.day_run_id,
                )
                self._require_row_version(day, claimed_day.row_version, entity="day", identity=claimed_day.day_run_id)
                if (
                    str(day["status"]) != HistoricalRangeDayStatus.RUNNING.value
                    or int(day.get("attempt_no") or 0) != claimed_day.attempt_no
                    or day.get("worker_id") != claimed_day.worker_id
                    or day.get("lease_token") != claimed_day.lease_token
                    or int(day.get("current_fencing_token") or 0) != claimed_day.fencing_token
                ):
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "failed day commit lost its active worker/lease/fencing ownership",
                        context={"day_run_id": claimed_day.day_run_id},
                    )
                self._insert_day_attempt(cur=cur, attempt=attempt)
                terminal = target_status in {HistoricalRangeDayStatus.FAILED, HistoricalRangeDayStatus.CANCELLED}
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run
                    SET status = %s,
                        row_version = row_version + 1,
                        worker_id = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        reason_codes_json = %s,
                        error_json = %s,
                        finished_at = CASE WHEN %s THEN clock_timestamp() ELSE NULL END
                    WHERE day_run_id = %s
                      AND row_version = %s
                      AND current_fencing_token = %s
                      AND worker_id = %s
                      AND lease_token = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        psycopg2.extras.Json(list(reason_codes)),
                        psycopg2.extras.Json(error_json),
                        terminal,
                        claimed_day.day_run_id,
                        claimed_day.row_version,
                        claimed_day.fencing_token,
                        claimed_day.worker_id,
                        claimed_day.lease_token,
                    ),
                )
                updated = cur.fetchone()
                if updated is None:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "failed day update lost its fencing ownership",
                        context={"day_run_id": claimed_day.day_run_id},
                    )
                self._sync_run_aggregate(cur=cur, range_run_id=claimed_day.range_run_id)
                self._sync_batch_aggregate(cur=cur, batch_id=claimed_day.batch_id)
                return dict(updated)

    def append_day_attempt(self, attempt: HistoricalRangeDayAttemptV1) -> bool:
        day_identity = self._get_day_artifact_identity(attempt.day_run_id)
        range_run_id = str(day_identity["range_run_id"])
        resolved_request_hash = str(day_identity["request_payload_sha256"])
        self._validate_day_attempt_artifacts(
            attempt=attempt,
            range_run_id=range_run_id,
            resolved_request_hash=resolved_request_hash,
        )
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                return self._insert_day_attempt(cur=cur, attempt=attempt)

    def append_operation_attempt(self, attempt: HistoricalRangeOperationAttemptV1) -> bool:
        resolved_request_hash = self._get_operation_artifact_identity(attempt.operation_id)
        self._validate_operation_attempt_artifacts(
            attempt=attempt,
            resolved_request_hash=resolved_request_hash,
        )
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                return self._insert_operation_attempt(cur=cur, attempt=attempt)

    def transition_batch(
        self,
        *,
        batch_id: str,
        expected_row_version: int,
        target_status: HistoricalRangeBatchStatus,
        error_json: dict[str, Any] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
    ) -> dict[str, Any]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                current = self._lock_row(
                    cur,
                    table="advisory_historical_range_batch",
                    key_name="batch_id",
                    key_value=batch_id,
                )
                self._require_row_version(current, expected_row_version, entity="batch", identity=batch_id)
                if (
                    str(current["status"]) == HistoricalRangeBatchStatus.PARTIAL.value
                    and int(current["recoverable_program_count"]) == 0
                    and current["finished_at"] is not None
                ):
                    raise self._repository_error(
                        "finished PARTIAL batch is immutable",
                        batch_id=batch_id,
                    )
                aggregate = self._batch_aggregate(cur=cur, batch_id=batch_id)
                require_batch_transition(
                    HistoricalRangeBatchStatus(str(current["status"])),
                    target_status,
                    successful_day_count=aggregate["successful_day_count"],
                    program_count=int(current["program_count"]),
                    failed_program_count=aggregate["failed_program_count"],
                    recoverable_program_count=aggregate["recoverable_program_count"],
                )
                now = datetime.now(UTC)
                started = current["started_at"] or started_at or now
                terminal = target_status in {
                    HistoricalRangeBatchStatus.COMPLETED,
                    HistoricalRangeBatchStatus.FAILED,
                    HistoricalRangeBatchStatus.CANCELLED,
                } or (
                    target_status is HistoricalRangeBatchStatus.PARTIAL and aggregate["recoverable_program_count"] == 0
                )
                finished = finished_at or now if terminal else None
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_batch
                    SET status = %s,
                        waiting_stage = %s,
                        row_version = row_version + 1,
                        successful_day_count = %s,
                        terminal_failed_day_count = %s,
                        completed_program_count = %s,
                        failed_program_count = %s,
                        waiting_program_count = %s,
                        retryable_program_count = %s,
                        partial_program_count = %s,
                        recoverable_program_count = %s,
                        error_json = %s,
                        started_at = COALESCE(started_at, %s),
                        finished_at = %s
                    WHERE batch_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        "DAY_INPUT" if target_status is HistoricalRangeBatchStatus.WAITING_INPUT else None,
                        aggregate["successful_day_count"],
                        aggregate["terminal_failed_day_count"],
                        aggregate["completed_program_count"],
                        aggregate["failed_program_count"],
                        aggregate["waiting_program_count"],
                        aggregate["retryable_program_count"],
                        aggregate["partial_program_count"],
                        aggregate["recoverable_program_count"],
                        psycopg2.extras.Json(error_json) if error_json is not None else None,
                        started,
                        finished,
                        batch_id,
                        expected_row_version,
                    ),
                )
                return self._return_updated(cur, entity="batch", identity=batch_id)

    def transition_run(
        self,
        *,
        range_run_id: str,
        expected_row_version: int,
        target_status: HistoricalRangeProgramStatus,
        resume_trade_date: date | None = None,
        cancelled_from_ordinal: int | None = None,
        final_receipt_ref: HistoricalRangeArtifactRefV1 | None = None,
        error_json: dict[str, Any] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
    ) -> dict[str, Any]:
        terminal = target_status in {
            HistoricalRangeProgramStatus.COMPLETED,
            HistoricalRangeProgramStatus.FAILED,
            HistoricalRangeProgramStatus.CANCELLED,
        } or (target_status is HistoricalRangeProgramStatus.PARTIAL and final_receipt_ref is not None)
        range_run_id_from_db, resolved_request_hash = self._get_run_artifact_identity(range_run_id)
        if terminal:
            if final_receipt_ref is None:
                raise ValueError("terminal range run requires final_receipt_ref")
            envelope = self._load_artifact(
                final_receipt_ref,
                expected_kind=HistoricalRangeArtifactKind.RANGE_RECEIPT,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id_from_db,
            )
            if (
                envelope.payload.get("range_run_id") != range_run_id
                or envelope.payload.get("status") != target_status.value
            ):
                raise ValueError("range receipt payload differs from the terminal run identity/status")
        elif final_receipt_ref is not None:
            raise ValueError("non-terminal range run cannot publish final_receipt_ref")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                current = self._lock_row(
                    cur,
                    table="advisory_historical_range_run",
                    key_name="range_run_id",
                    key_value=range_run_id,
                )
                self._require_row_version(current, expected_row_version, entity="run", identity=range_run_id)
                if (
                    str(current["status"]) == HistoricalRangeProgramStatus.PARTIAL.value
                    and current["finished_at"] is not None
                    and current["final_receipt_ref"] is not None
                ):
                    raise self._repository_error("finished PARTIAL range run is immutable", range_run_id=range_run_id)
                require_state_transition(
                    HistoricalRangeProgramStatus(str(current["status"])),
                    target_status,
                    PROGRAM_TRANSITIONS,
                    entity="Program range run",
                )
                aggregate = self._run_aggregate(cur=cur, range_run_id=range_run_id)
                if terminal and aggregate["active_nonterminal_day_count"] != 0:
                    raise self._repository_error(
                        "terminal range run still contains active non-terminal materialized days",
                        range_run_id=range_run_id,
                    )
                now = datetime.now(UTC)
                started = current["started_at"] or started_at or now
                finished = finished_at or now if terminal else None
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_run
                    SET status = %s,
                        row_version = row_version + 1,
                        completed_day_count = %s,
                        failed_day_count = %s,
                        waiting_day_count = %s,
                        retryable_day_count = %s,
                        resume_trade_date = %s,
                        cancelled_from_ordinal = COALESCE(cancelled_from_ordinal, %s),
                        final_receipt_ref = COALESCE(final_receipt_ref, %s),
                        final_receipt_hash = COALESCE(final_receipt_hash, %s),
                        error_json = %s,
                        started_at = COALESCE(started_at, %s),
                        finished_at = %s
                    WHERE range_run_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        aggregate["completed_day_count"],
                        aggregate["failed_day_count"],
                        aggregate["waiting_day_count"],
                        aggregate["retryable_day_count"],
                        resume_trade_date,
                        cancelled_from_ordinal,
                        psycopg2.extras.Json(final_receipt_ref.model_dump(mode="json"))
                        if final_receipt_ref is not None
                        else None,
                        final_receipt_ref.semantic_content_hash if final_receipt_ref is not None else None,
                        psycopg2.extras.Json(error_json) if error_json is not None else None,
                        started,
                        finished,
                        range_run_id,
                        expected_row_version,
                    ),
                )
                updated = self._return_updated(cur, entity="run", identity=range_run_id)
                self._sync_batch_aggregate(cur=cur, batch_id=str(current["batch_id"]))
                return updated

    def finish_range_run(
        self,
        *,
        range_run_id: str,
        expected_row_version: int,
        target_status: HistoricalRangeProgramStatus,
        receipt: HistoricalRangeRunExecutionReceiptV1,
        final_receipt_ref: HistoricalRangeArtifactRefV1,
    ) -> dict[str, Any]:
        if receipt.range_run_id != range_run_id or receipt.status != target_status.value:
            raise ValueError("run execution receipt differs from the requested terminal transition")
        envelope = self._load_artifact(
            final_receipt_ref,
            expected_kind=HistoricalRangeArtifactKind.RANGE_RECEIPT,
            resolved_request_hash=receipt.resolved_request_hash,
            range_run_id=range_run_id,
            expected_payload=receipt.model_dump(mode="json"),
        )
        expected_upstream = receipt.ordered_success_day_receipt_refs + (
            (receipt.blocking_attempt_receipt_ref,) if receipt.blocking_attempt_receipt_ref is not None else ()
        )
        expected_upstream = tuple(
            sorted(
                expected_upstream,
                key=lambda ref: (ref.artifact_kind.value, ref.semantic_content_hash, ref.relative_path),
            )
        )
        if tuple(envelope.upstream_refs) != expected_upstream:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "RANGE_RECEIPT upstream set differs from the typed run receipt payload",
                context={"range_run_id": range_run_id},
            )
        self._assert_upstream_snapshot_unchanged()
        return self.transition_run(
            range_run_id=range_run_id,
            expected_row_version=expected_row_version,
            target_status=target_status,
            final_receipt_ref=final_receipt_ref,
        )

    def transition_day(
        self,
        *,
        day_run_id: str,
        expected_row_version: int,
        target_status: HistoricalRangeDayStatus,
        attempt_no: int,
        worker_id: str | None = None,
        lease_token: str | None = None,
        lease_expires_at: datetime | None = None,
        fencing_token: int | None = None,
        previous_day_run_hash: str | None = None,
        previous_list_version_id: str | None = None,
        previous_list_version_hash: str | None = None,
        reason_codes: Sequence[str] = (),
        error_json: dict[str, Any] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        attempt: HistoricalRangeDayAttemptV1 | None = None,
        expired_attempt: HistoricalRangeDayAttemptV1 | None = None,
    ) -> dict[str, Any]:
        if target_status in {
            HistoricalRangeDayStatus.COMPLETE,
            HistoricalRangeDayStatus.VALID_NO_CANDIDATE,
        }:
            raise ValueError("successful day states must use commit_successful_day")
        if target_status is HistoricalRangeDayStatus.RUNNING:
            worker_id = str(worker_id or "").strip()
            lease_token = str(lease_token or "").strip()
            if not worker_id or not lease_token:
                raise ValueError("RUNNING day transition requires worker_id and lease_token")
        elif worker_id is not None or lease_token is not None:
            raise ValueError("non-running day transition cannot retain worker_id or lease_token")
        day_identity = self._get_day_artifact_identity(day_run_id)
        range_run_id = str(day_identity["range_run_id"])
        resolved_request_hash = str(day_identity["request_payload_sha256"])
        for evidence in (attempt, expired_attempt):
            if evidence is not None:
                self._validate_day_attempt_artifacts(
                    attempt=evidence,
                    range_run_id=range_run_id,
                    resolved_request_hash=resolved_request_hash,
                )
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                current = self._lock_row(
                    cur,
                    table="advisory_historical_range_day_run",
                    key_name="day_run_id",
                    key_value=day_run_id,
                )
                self._require_row_version(current, expected_row_version, entity="day", identity=day_run_id)
                current_status = HistoricalRangeDayStatus(str(current["status"]))
                if current_status is target_status:
                    self._require_running_lease_update(
                        current=current,
                        attempt_no=attempt_no,
                        fencing_token=fencing_token,
                        lease_expires_at=lease_expires_at,
                        entity="day",
                    )
                    if current_status is HistoricalRangeDayStatus.RUNNING and attempt_no == int(current["attempt_no"]):
                        if worker_id != current.get("worker_id") or lease_token != current.get("lease_token"):
                            raise ValueError("day heartbeat cannot change worker/lease identity")
                        if attempt is not None or expired_attempt is not None:
                            raise ValueError("day heartbeat cannot append an attempt receipt")
                    elif current_status is HistoricalRangeDayStatus.RUNNING:
                        self._require_expired_day_attempt(current=current, attempt=expired_attempt)
                        self._insert_day_attempt(cur=cur, attempt=expired_attempt)
                else:
                    require_state_transition(
                        current_status,
                        target_status,
                        DAY_TRANSITIONS,
                        entity="day run",
                    )
                    if current_status is HistoricalRangeDayStatus.RUNNING or target_status in {
                        HistoricalRangeDayStatus.COMPLETE,
                        HistoricalRangeDayStatus.VALID_NO_CANDIDATE,
                        HistoricalRangeDayStatus.WAITING_INPUT,
                        HistoricalRangeDayStatus.RETRYABLE_FAILED,
                        HistoricalRangeDayStatus.FAILED,
                        HistoricalRangeDayStatus.CANCELLED,
                    }:
                        self._require_final_day_attempt(
                            current=current,
                            target_status=target_status,
                            attempt_no=attempt_no,
                            fencing_token=fencing_token,
                            attempt=attempt,
                        )
                        self._insert_day_attempt(cur=cur, attempt=attempt)
                        if fencing_token is None:
                            fencing_token = attempt.fencing_token
                        if tuple(sorted(reason_codes)) != attempt.reason_codes or canonicalize(
                            error_json
                        ) != canonicalize(attempt.error_json):
                            raise ValueError("day state reason/error differs from the final attempt receipt")
                    elif attempt is not None or expired_attempt is not None:
                        raise ValueError("day transition does not accept attempt evidence")
                terminal = target_status in {
                    HistoricalRangeDayStatus.COMPLETE,
                    HistoricalRangeDayStatus.VALID_NO_CANDIDATE,
                    HistoricalRangeDayStatus.FAILED,
                    HistoricalRangeDayStatus.CANCELLED,
                }
                now = datetime.now(UTC)
                started = (
                    current["started_at"]
                    or started_at
                    or (now if target_status is HistoricalRangeDayStatus.RUNNING or terminal else None)
                )
                finished = finished_at or now if terminal else None
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run
                    SET status = %s,
                        row_version = row_version + 1,
                        attempt_no = %s,
                        worker_id = %s,
                        lease_token = %s,
                        lease_expires_at = %s,
                        current_fencing_token = COALESCE(%s, current_fencing_token),
                        previous_day_run_hash = COALESCE(previous_day_run_hash, %s),
                        previous_list_version_id = COALESCE(previous_list_version_id, %s),
                        previous_list_version_hash = COALESCE(previous_list_version_hash, %s),
                        reason_codes_json = %s,
                        error_json = %s,
                        started_at = COALESCE(started_at, %s),
                        finished_at = %s
                    WHERE day_run_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        attempt_no,
                        worker_id,
                        lease_token,
                        lease_expires_at,
                        fencing_token,
                        previous_day_run_hash,
                        previous_list_version_id,
                        previous_list_version_hash,
                        psycopg2.extras.Json(list(reason_codes)),
                        psycopg2.extras.Json(error_json) if error_json is not None else None,
                        started,
                        finished,
                        day_run_id,
                        expected_row_version,
                    ),
                )
                updated = self._return_updated(cur, entity="day", identity=day_run_id)
                self._sync_run_aggregate(cur=cur, range_run_id=str(current["range_run_id"]))
                batch_id = self._batch_id_for_run(cur=cur, range_run_id=str(current["range_run_id"]))
                self._sync_batch_aggregate(cur=cur, batch_id=batch_id)
                return updated

    def transition_operation(
        self,
        *,
        operation_id: str,
        expected_row_version: int,
        target_status: HistoricalRangeOperationStatus,
        attempt_no: int,
        worker_id: str | None = None,
        lease_token: str | None = None,
        lease_expires_at: datetime | None = None,
        fencing_token: int | None = None,
        stable_keyset_cursor_json: dict[str, Any] | None = None,
        replace_stable_keyset_cursor: bool = False,
        result_row_version: int | None = None,
        result_status: str | None = None,
        result_ref: HistoricalRangeArtifactRefV1 | None = None,
        error_json: dict[str, Any] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        attempt: HistoricalRangeOperationAttemptV1 | None = None,
        expired_attempt: HistoricalRangeOperationAttemptV1 | None = None,
        finalize_lease: Callable[[], Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        resolved_request_hash = self._get_operation_artifact_identity(operation_id)
        operation_type = self._get_operation_type(operation_id)
        for evidence in (attempt, expired_attempt):
            if evidence is not None:
                self._validate_operation_attempt_artifacts(
                    attempt=evidence,
                    resolved_request_hash=resolved_request_hash,
                    operation_type=operation_type,
                )
        terminal = target_status in {
            HistoricalRangeOperationStatus.COMPLETED,
            HistoricalRangeOperationStatus.FAILED,
        }
        publishes_receipt = terminal or target_status is HistoricalRangeOperationStatus.WAITING_INPUT
        if publishes_receipt:
            if result_ref is None:
                raise ValueError("receipt-bearing operation status requires result_ref")
            self._validate_operation_result_artifact(
                ref=result_ref,
                resolved_request_hash=resolved_request_hash,
                operation_type=operation_type,
            )
        elif result_ref is not None:
            raise ValueError("operation status cannot publish result_ref")
        if finalize_lease is not None:
            # Expensive immutable-artifact validation runs while the parent
            # heartbeat is still renewing. Stop/join only at the CAS boundary.
            claim = finalize_lease()
            if (str(claim["operation_id"]) != operation_id or int(claim["attempt_no"]) != attempt_no
                    or int(claim["fencing_token"]) != fencing_token or attempt is None
                    or claim.get("worker_id") != attempt.worker_id or claim.get("lease_token") != attempt.lease_token):
                raise ValueError("operation finalization claim identity differs")
            expected_row_version = int(claim["row_version"])
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                current = self._lock_row(
                    cur,
                    table="advisory_historical_range_operation",
                    key_name="operation_id",
                    key_value=operation_id,
                )
                self._require_row_version(current, expected_row_version, entity="operation", identity=operation_id)
                current_status = HistoricalRangeOperationStatus(str(current["status"]))
                if current_status is target_status:
                    self._require_running_lease_update(
                        current=current,
                        attempt_no=attempt_no,
                        fencing_token=fencing_token,
                        lease_expires_at=lease_expires_at,
                        entity="operation",
                    )
                    if current_status is HistoricalRangeOperationStatus.RUNNING and attempt_no == int(
                        current["attempt_no"]
                    ):
                        if worker_id != current.get("worker_id") or lease_token != current.get("lease_token"):
                            raise ValueError("operation heartbeat cannot change worker/lease identity")
                        if attempt is not None or expired_attempt is not None:
                            raise ValueError("operation heartbeat cannot append an attempt receipt")
                    elif current_status is HistoricalRangeOperationStatus.RUNNING:
                        self._require_expired_operation_attempt(current=current, attempt=expired_attempt)
                        self._insert_operation_attempt(cur=cur, attempt=expired_attempt)
                else:
                    require_state_transition(
                        current_status,
                        target_status,
                        OPERATION_TRANSITIONS,
                        entity="operation",
                    )
                    if current_status is HistoricalRangeOperationStatus.RUNNING:
                        self._require_final_operation_attempt(
                            current=current,
                            target_status=target_status,
                            attempt_no=attempt_no,
                            fencing_token=fencing_token,
                            attempt=attempt,
                        )
                        self._insert_operation_attempt(cur=cur, attempt=attempt)
                        if publishes_receipt and (
                            result_ref is None or attempt.result_hash != result_ref.semantic_content_hash
                        ):
                            raise ValueError("operation result differs from the final attempt receipt")
                        if target_status is HistoricalRangeOperationStatus.FAILED:
                            if canonicalize(error_json) != canonicalize(attempt.error_json):
                                raise ValueError("failed operation error differs from final attempt receipt")
                        elif publishes_receipt and attempt.error_json is not None:
                            raise ValueError("successful or waiting operation receipt cannot carry terminal error")
                        if not publishes_receipt and canonicalize(error_json) != canonicalize(attempt.error_json):
                            raise ValueError("operation error differs from the final attempt receipt")
                    elif attempt is not None or expired_attempt is not None:
                        raise ValueError("operation transition does not accept attempt evidence")
                now = datetime.now(UTC)
                started = (
                    current["started_at"]
                    or started_at
                    or (now if target_status is HistoricalRangeOperationStatus.RUNNING or terminal else None)
                )
                finished = finished_at or now if terminal else None
                reset_result = target_status is HistoricalRangeOperationStatus.RUNNING
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_operation
                    SET status = %s,
                        row_version = row_version + 1,
                        attempt_no = %s,
                        worker_id = %s,
                        lease_token = %s,
                        lease_expires_at = %s,
                        fencing_token = COALESCE(%s, fencing_token),
                        stable_keyset_cursor_json = CASE
                            WHEN %s THEN %s
                            ELSE COALESCE(%s, stable_keyset_cursor_json)
                        END,
                        result_row_version = CASE WHEN %s THEN NULL ELSE COALESCE(result_row_version, %s) END,
                        result_status = CASE WHEN %s THEN NULL ELSE COALESCE(result_status, %s) END,
                        result_ref = CASE WHEN %s THEN NULL ELSE COALESCE(result_ref, %s) END,
                        result_hash = CASE WHEN %s THEN NULL ELSE COALESCE(result_hash, %s) END,
                        error_json = %s,
                        started_at = COALESCE(started_at, %s),
                        finished_at = %s
                    WHERE operation_id = %s AND row_version = %s
                    RETURNING *
                    """,
                    (
                        target_status.value,
                        attempt_no,
                        worker_id,
                        lease_token,
                        lease_expires_at,
                        fencing_token,
                        replace_stable_keyset_cursor,
                        psycopg2.extras.Json(stable_keyset_cursor_json)
                        if stable_keyset_cursor_json is not None
                        else None,
                        psycopg2.extras.Json(stable_keyset_cursor_json)
                        if stable_keyset_cursor_json is not None
                        else None,
                        reset_result,
                        result_row_version,
                        reset_result,
                        result_status,
                        reset_result,
                        psycopg2.extras.Json(result_ref.model_dump(mode="json")) if result_ref is not None else None,
                        reset_result,
                        result_ref.semantic_content_hash if result_ref is not None else None,
                        psycopg2.extras.Json(error_json) if error_json is not None else None,
                        started,
                        finished,
                        operation_id,
                        expected_row_version,
                    ),
                )
                return self._return_updated(cur, entity="operation", identity=operation_id)

    def commit_successful_day(
        self,
        *,
        day_run_id: str,
        expected_row_version: int,
        expected_fencing_token: int,
        terminal_status: HistoricalRangeDayStatus,
        day_input_hash: str,
        candidate_artifact_ref: HistoricalRangeArtifactRefV1,
        decision_mark_set_ref: HistoricalRangeArtifactRefV1 | None = None,
        previous_day_receipt_ref: HistoricalRangeArtifactRefV1 | None = None,
        day_receipt_ref: HistoricalRangeArtifactRefV1,
        list_version: HistoricalRangeListVersionFactV1,
        candidates: Sequence[HistoricalRangeCandidateFactV1],
        items: Sequence[HistoricalRangeListItemFactV1],
        episodes: Sequence[HistoricalRangeEpisodeSnapshotFactV1],
        attempt: HistoricalRangeDayAttemptV1,
        reason_codes: Sequence[str] = (),
        finished_at: datetime | None = None,
    ) -> DayCommitResult:
        day_input_hash = require_sha256(day_input_hash, field_name="day_input_hash")
        if terminal_status not in {
            HistoricalRangeDayStatus.COMPLETE,
            HistoricalRangeDayStatus.VALID_NO_CANDIDATE,
        }:
            raise ValueError("terminal_status must be COMPLETE or VALID_NO_CANDIDATE")
        if candidate_artifact_ref.artifact_kind is not HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT:
            raise ValueError("candidate_artifact_ref must reference CANDIDATE_ARTIFACT")
        if day_receipt_ref.artifact_kind is not HistoricalRangeArtifactKind.DAY_RECEIPT:
            raise ValueError("day_receipt_ref must reference DAY_RECEIPT")
        if list_version.day_run_id != day_run_id:
            raise ValueError("list version belongs to a different day")
        if any(candidate.day_run_id != day_run_id for candidate in candidates):
            raise ValueError("candidate belongs to a different day")
        if any(item.list_version_id != list_version.list_version_id for item in items):
            raise ValueError("list item belongs to a different list")
        if any(episode.list_version_id != list_version.list_version_id for episode in episodes):
            raise ValueError("episode snapshot belongs to a different list")
        if len({candidate.symbol for candidate in candidates}) != len(candidates):
            raise ValueError("candidate symbols must be unique")
        if len({item.symbol for item in items}) != len(items):
            raise ValueError("list item symbols must be unique")
        expected_list_hash = derive_list_content_hash(list_version, items, episodes)
        if list_version.list_content_hash != expected_list_hash:
            raise ValueError("list_content_hash does not close list items and episode snapshots")
        included_count = sum(1 for candidate in candidates if candidate.membership_status == "INCLUDED")
        included_symbols = {candidate.symbol for candidate in candidates if candidate.membership_status == "INCLUDED"}
        watch_or_enter_symbols = {item.symbol for item in items if item.action.value in {"WATCH", "ENTER"}}
        if not watch_or_enter_symbols <= included_symbols:
            raise ValueError("WATCH/ENTER list items must originate from canonical included candidates")
        if list_version.watch_count > included_count:
            raise ValueError("watch_count cannot exceed the included candidate depth")
        if terminal_status is HistoricalRangeDayStatus.COMPLETE and included_count == 0:
            raise ValueError("COMPLETE requires at least one included candidate")
        if terminal_status is HistoricalRangeDayStatus.VALID_NO_CANDIDATE and included_count != 0:
            raise ValueError("VALID_NO_CANDIDATE cannot contain included candidates")
        finished = finished_at or datetime.now(UTC)
        day_identity = self._get_day_artifact_identity(day_run_id)
        range_run_id = str(day_identity["range_run_id"])
        resolved_request_hash = str(day_identity["request_payload_sha256"])
        candidate_envelope = self._load_artifact(
            candidate_artifact_ref,
            expected_kind=HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT,
            resolved_request_hash=resolved_request_hash,
            range_run_id=range_run_id,
            day_run_id=day_run_id,
        )
        candidate_payload = self._artifact_store.validated_candidate_payload(candidate_envelope, candidate_artifact_ref)
        if (
            candidate_payload.range_run_id != range_run_id
            or candidate_payload.day_run_id != day_run_id
            or candidate_payload.research_program_id != str(day_identity["research_program_id"])
            or candidate_payload.decision_trade_date != day_identity["decision_trade_date"]
        ):
            raise ValueError("candidate artifact day/Program identity differs from the repository day")
        if candidate_payload.source_revision_refs != candidate_envelope.source_revision_refs:
            raise ValueError("candidate artifact payload/envelope source revision refs differ")
        canonical_candidates = tuple(sorted(candidates, key=lambda item: (item.symbol, item.candidate_id)))
        if candidate_payload.candidates != canonical_candidates:
            raise ValueError("candidate artifact facts differ from the canonical day candidates")
        expected_outcome = (
            "CANDIDATES_AVAILABLE" if terminal_status is HistoricalRangeDayStatus.COMPLETE else "VALID_NO_CANDIDATE"
        )
        if candidate_payload.candidate_outcome != expected_outcome:
            raise ValueError("candidate artifact outcome differs from the successful day status")
        request_ref = HistoricalRangeArtifactRefV1.model_validate(day_identity["request_artifact_ref"])
        request_envelope = self._load_artifact(
            request_ref,
            expected_kind=HistoricalRangeArtifactKind.REQUEST,
            resolved_request_hash=resolved_request_hash,
        )
        request_payload = HistoricalRangeResolvedRequestArtifactPayloadV1.model_validate(request_envelope.payload)
        from .continuation import INHERITED_EVIDENCE_KEY, verify_inherited_source

        if request_payload.resolved_request.continuation or INHERITED_EVIDENCE_KEY in candidate_payload.raw_inference_receipt:
            verify_inherited_source(store=self._artifact_store, lineage=request_payload.resolved_request.continuation,
                                    candidate=candidate_payload, ordinal=int(day_identity["ordinal"]))
        frozen_program = next(
            (
                item
                for item in request_payload.resolved_request.frozen_programs
                if item.research_program_id == candidate_payload.research_program_id
            ),
            None,
        )
        if frozen_program is None:
            raise ValueError("candidate artifact Program is absent from the sealed request")
        frozen_identity = {
            "package_id": frozen_program.package_id,
            "package_version": frozen_program.package_version,
            "manifest_sha256": frozen_program.manifest_sha256,
            "alpha_mode": frozen_program.alpha_mode,
            "selection_semantics_hash": frozen_program.selection_semantics_hash,
            "code_release_hash": frozen_program.code_release_hash,
        }
        candidate_identity = {
            "package_id": candidate_payload.package_id,
            "package_version": candidate_payload.package_version,
            "manifest_sha256": candidate_payload.manifest_sha256,
            "alpha_mode": candidate_payload.alpha_mode,
            "selection_semantics_hash": candidate_payload.selection_semantics_hash,
            "code_release_hash": candidate_payload.code_release_hash,
        }
        if candidate_identity != frozen_identity:
            raise ValueError("candidate artifact package/code semantics differ from the frozen Program")
        catalog = request_payload.source_revision_catalog
        if candidate_payload.calendar_identity_hash != catalog.calendar_identity_hash:
            raise ValueError("candidate artifact calendar identity differs from the sealed catalog")
        component_ids = {item.component_id for item in frozen_program.admitted_package_projection.components}
        r3_evidence = decision_mark_set_ref is not None
        source_role_selection = None
        if r3_evidence:
            source_role_selection = select_day_source_roles(
                catalog=catalog,
                research_program_id=frozen_program.research_program_id,
                package_id=frozen_program.package_id,
                component_ids=component_ids,
                decision_trade_date=candidate_payload.decision_trade_date,
            )
            expected_members = source_role_selection.candidate_members
        else:
            expected_members = tuple(
                member
                for member in catalog.members
                if member.decision_trade_date in {None, candidate_payload.decision_trade_date}
                and member.package_id in {None, frozen_program.package_id}
                and member.component_id in {None, *component_ids}
            )
        expected_refs = {(str(item.revision_id), str(item.revision_hash)) for item in expected_members}
        candidate_refs = {(item.revision_id, item.revision_hash) for item in candidate_payload.source_revision_refs}
        if not expected_refs or candidate_refs != expected_refs:
            raise ValueError("candidate artifact source refs do not equal the sealed Program/day catalog members")
        mark_payload: HistoricalRangeDecisionMarkSetV1 | None = None
        if decision_mark_set_ref is not None:
            if source_role_selection is None:
                raise AssertionError("R3 mark evidence requires an exact source-role selection")
            mark_envelope = self._load_artifact(
                decision_mark_set_ref,
                expected_kind=HistoricalRangeArtifactKind.DECISION_MARK_SET,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=day_run_id,
                exact_upstream_refs=(
                    request_ref,
                    *((previous_day_receipt_ref,) if previous_day_receipt_ref is not None else ()),
                ),
                allow_direct_predecessor_day_run_id=(
                    str(day_identity.get("previous_day_run_id"))
                    if day_identity.get("previous_day_run_id") is not None
                    else None
                ),
            )
            mark_payload = HistoricalRangeDecisionMarkSetV1.model_validate(mark_envelope.payload)
            expected_mark_refs = {
                (item.revision_id, item.revision_hash) for item in source_role_selection.decision_mark_members
            }
            actual_mark_refs = {(item.revision_id, item.revision_hash) for item in mark_payload.source_revision_refs}
            if (
                mark_payload.range_run_id != range_run_id
                or mark_payload.day_run_id != day_run_id
                or mark_payload.decision_trade_date != candidate_payload.decision_trade_date
                or mark_payload.source_revision_refs != mark_envelope.source_revision_refs
                or not expected_mark_refs
                or actual_mark_refs != expected_mark_refs
                or mark_payload.upstream_request_ref != request_ref
                or mark_payload.predecessor_day_receipt_ref != previous_day_receipt_ref
            ):
                raise ValueError("decision-mark artifact does not close the exact R3 Program/day evidence")
        expected_candidate_input_hash = build_candidate_input_hash(
            range_run_id=range_run_id,
            research_program_id=candidate_payload.research_program_id,
            decision_trade_date=candidate_payload.decision_trade_date,
            frozen_program_hash=str(frozen_program.frozen_program_hash),
            runtime_profile_hash=candidate_payload.runtime_profile_hash,
            code_release_hash=frozen_program.code_release_hash,
            selection_semantics_hash=frozen_program.selection_semantics_hash,
            calendar_identity_hash=catalog.calendar_identity_hash,
            universe_identity_hash=candidate_payload.universe_identity_hash,
            source_revision_catalog_hash=str(catalog.catalog_hash),
            query_contract_hash=catalog.query_contract_hash,
        )
        if candidate_payload.candidate_input_hash != expected_candidate_input_hash:
            raise ValueError("candidate_input_hash does not close the sealed Program/day inputs")
        if r3_evidence:
            if decision_mark_set_ref.artifact_kind is not HistoricalRangeArtifactKind.DECISION_MARK_SET:
                raise ValueError("decision_mark_set_ref must reference DECISION_MARK_SET")
            predecessor_receipt_hash = (
                previous_day_receipt_ref.semantic_content_hash if previous_day_receipt_ref else None
            )
            if list_version.previous_day_receipt_hash != predecessor_receipt_hash:
                raise ValueError("R3 predecessor receipt hash must equal the exact predecessor receipt ref")
            if (previous_day_receipt_ref is None) != (list_version.previous_list_hash is None):
                raise ValueError("R3 predecessor list/receipt refs must be supplied together")
            expected_day_input_hash = build_day_input_hash_v3(
                candidate_input_hash=candidate_payload.candidate_input_hash,
                candidate_artifact_ref=candidate_artifact_ref,
                decision_mark_set_ref=decision_mark_set_ref,
                decision_mark_policy_hash=str(mark_payload.mark_policy_hash),
                previous_list_hash=list_version.previous_list_hash,
                previous_day_receipt_ref=previous_day_receipt_ref,
                list_semantics_version=str(day_identity["list_semantics_version"]),
                list_semantics_hash=str(day_identity["list_semantics_hash"]),
            )
        else:
            if previous_day_receipt_ref is not None:
                raise ValueError("legacy successful-day commit cannot supply an R3 predecessor receipt ref")
            expected_day_input_hash = build_day_input_hash(
                candidate_input_hash=candidate_payload.candidate_input_hash,
                candidate_artifact_ref=candidate_artifact_ref,
                previous_list_hash=list_version.previous_list_hash,
                previous_day_receipt_hash=list_version.previous_day_receipt_hash,
                list_semantics_hash=str(day_identity["list_semantics_hash"]),
            )
        if day_input_hash != expected_day_input_hash:
            raise ValueError("day_input_hash does not derive from the candidate artifact and list predecessor")
        if r3_evidence:
            day_receipt_payload = build_day_receipt_payload_v2(
                range_run_id=range_run_id,
                day_run_id=day_run_id,
                terminal_status=terminal_status,
                day_input_hash=day_input_hash,
                candidate_artifact_ref=candidate_artifact_ref,
                decision_mark_set_ref=decision_mark_set_ref,
                previous_day_receipt_ref=previous_day_receipt_ref,
                list_version=list_version,
                items=items,
                episodes=episodes,
                reason_codes=reason_codes,
            )
        else:
            day_receipt_payload = build_day_receipt_payload(
                range_run_id=range_run_id,
                day_run_id=day_run_id,
                terminal_status=terminal_status,
                day_input_hash=day_input_hash,
                candidate_artifact_ref=candidate_artifact_ref,
                list_version=list_version,
                items=items,
                episodes=episodes,
                reason_codes=reason_codes,
            )
        required_day_receipt_upstream = (candidate_artifact_ref,)
        if r3_evidence:
            required_day_receipt_upstream = (
                candidate_artifact_ref,
                decision_mark_set_ref,
                *((previous_day_receipt_ref,) if previous_day_receipt_ref is not None else ()),
            )
        day_receipt_envelope = self._load_artifact(
            day_receipt_ref,
            expected_kind=HistoricalRangeArtifactKind.DAY_RECEIPT,
            resolved_request_hash=resolved_request_hash,
            range_run_id=range_run_id,
            day_run_id=day_run_id,
            expected_payload=day_receipt_payload,
            required_upstream_refs=required_day_receipt_upstream,
            exact_upstream_refs=required_day_receipt_upstream if r3_evidence else None,
            allow_direct_predecessor_day_run_id=(
                str(day_identity.get("previous_day_run_id"))
                if r3_evidence and day_identity.get("previous_day_run_id") is not None
                else None
            ),
            validate_recursive_upstream=not r3_evidence,
        )
        if r3_evidence:
            parsed_receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(day_receipt_envelope.payload)
            if (
                parsed_receipt.candidate_artifact_ref != candidate_artifact_ref
                or parsed_receipt.decision_mark_set_ref != decision_mark_set_ref
                or parsed_receipt.previous_day_receipt_ref != previous_day_receipt_ref
                or parsed_receipt.day_input_hash != day_input_hash
            ):
                raise ValueError("R3 successful day receipt does not close its exact candidate/mark/predecessor edges")
        self._validate_day_attempt_artifacts(
            attempt=attempt,
            range_run_id=range_run_id,
            resolved_request_hash=resolved_request_hash,
        )
        if (
            attempt.day_run_id != day_run_id
            or attempt.attempt_no < 1
            or attempt.fencing_token != expected_fencing_token
            or attempt.status != terminal_status.value
            or attempt.input_hash != day_input_hash
            or attempt.candidate_artifact_ref != candidate_artifact_ref
            or attempt.attempt_receipt_ref != day_receipt_ref
            or attempt.reason_codes != tuple(sorted(reason_codes))
            or attempt.error_json is not None
        ):
            raise ValueError("successful day attempt does not close the canonical day facts")

        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                day = self._lock_row(
                    cur,
                    table="advisory_historical_range_day_run",
                    key_name="day_run_id",
                    key_value=day_run_id,
                )
                if str(day["status"]) in {"COMPLETE", "VALID_NO_CANDIDATE"}:
                    if (
                        str(day["status"]) == terminal_status.value
                        and canonicalize(day["candidate_artifact_ref"])
                        == canonicalize(candidate_artifact_ref.model_dump(mode="json"))
                        and day["candidate_artifact_hash"] == candidate_artifact_ref.semantic_content_hash
                        and day["day_input_hash"] == day_input_hash
                        and day["list_version_id"] == list_version.list_version_id
                        and day["list_version_hash"] == list_version.list_content_hash
                        and canonicalize(day["day_receipt_ref"])
                        == canonicalize(day_receipt_ref.model_dump(mode="json"))
                        and day["day_receipt_hash"] == day_receipt_ref.semantic_content_hash
                    ):
                        self._assert_persisted_day_commit_matches(
                            cur=cur,
                            day_run_id=day_run_id,
                            candidate_artifact_ref=candidate_artifact_ref,
                            list_version=list_version,
                            candidates=candidates,
                            items=items,
                            episodes=episodes,
                            attempt=attempt,
                        )
                        return DayCommitResult(
                            day_run_id=day_run_id,
                            list_version_id=list_version.list_version_id,
                            day_receipt_hash=day_receipt_ref.semantic_content_hash,
                            idempotent=True,
                        )
                    raise self._repository_error(
                        "successful day exact retry differs from immutable terminal facts",
                        day_run_id=day_run_id,
                    )
                self._require_row_version(day, expected_row_version, entity="day", identity=day_run_id)
                if str(day["status"]) != HistoricalRangeDayStatus.RUNNING.value:
                    raise self._repository_error(
                        "successful day commit requires RUNNING state",
                        day_run_id=day_run_id,
                        status=day["status"],
                    )
                if int(day["current_fencing_token"] or 0) != expected_fencing_token:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "day fencing token differs from the active attempt",
                        context={"day_run_id": day_run_id},
                    )
                if r3_evidence and (
                    day.get("worker_id") != attempt.worker_id or day.get("lease_token") != attempt.lease_token
                ):
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "successful day attempt worker/lease differs from the active durable claim",
                        context={"day_run_id": day_run_id},
                    )
                if attempt.attempt_no != int(day["attempt_no"]):
                    raise ValueError("successful day attempt_no differs from the active day attempt")
                account_receipt = candidate_payload.raw_inference_receipt.get("advisory_account_decision_receipt")
                if account_receipt is not None:
                    from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
                    AdvisoryAccountDecisionService().verify_receipt(account_receipt,conn=conn)
                    account_state = account_receipt.get("historical_account")
                    if account_state is not None and (
                        account_state["range_run_id"] != str(day["range_run_id"])
                        or account_state["day_run_id"] != day_run_id
                        or account_state["previous_day_receipt_sha256"] != day["previous_day_run_hash"]
                    ):
                        raise ValueError("Historical reference account differs from the locked native day/predecessor chain")
                if list_version.range_run_id != str(day["range_run_id"]):
                    raise ValueError("list version belongs to a different range run")
                if (
                    list_version.previous_list_version_id != day["previous_list_version_id"]
                    or list_version.previous_list_hash != day["previous_list_version_hash"]
                    or list_version.previous_day_receipt_hash != day["previous_day_run_hash"]
                ):
                    raise ValueError("list predecessor facts differ from the canonical day chain")
                self._insert_day_attempt(cur=cur, attempt=attempt)
                self._insert_candidates(
                    cur=cur, day_run_id=day_run_id, candidates=candidates,
                    candidate_artifact_ref=candidate_artifact_ref,
                )
                self._insert_list_version(cur=cur, fact=list_version)
                for item in items:
                    self._insert_list_item(cur=cur, fact=item)
                for episode in episodes:
                    self._insert_episode(cur=cur, fact=episode)
                cur.execute(
                    """
                    UPDATE app.advisory_historical_range_day_run
                    SET status = %s,
                        row_version = row_version + 1,
                        worker_id = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        day_input_hash = %s,
                        candidate_artifact_ref = %s,
                        candidate_artifact_hash = %s,
                        list_version_id = %s,
                        list_version_hash = %s,
                        day_receipt_ref = %s,
                        day_receipt_hash = %s,
                        reason_codes_json = %s,
                        error_json = NULL,
                        finished_at = %s
                    WHERE day_run_id = %s
                      AND row_version = %s
                      AND current_fencing_token = %s
                    """,
                    (
                        terminal_status.value,
                        day_input_hash,
                        psycopg2.extras.Json(candidate_artifact_ref.model_dump(mode="json")),
                        candidate_artifact_ref.semantic_content_hash,
                        list_version.list_version_id,
                        list_version.list_content_hash,
                        psycopg2.extras.Json(day_receipt_ref.model_dump(mode="json")),
                        day_receipt_ref.semantic_content_hash,
                        psycopg2.extras.Json(list(reason_codes)),
                        finished,
                        day_run_id,
                        expected_row_version,
                        expected_fencing_token,
                    ),
                )
                if cur.rowcount != 1:
                    raise HistoricalRangeContractError(
                        REASON_ROW_VERSION_CONFLICT,
                        "day changed before its terminal fact transaction committed",
                        context={"day_run_id": day_run_id},
                    )
                self._sync_run_aggregate(
                    cur=cur,
                    range_run_id=list_version.range_run_id,
                    first_list_hash=list_version.list_content_hash,
                    latest_list_hash=list_version.list_content_hash,
                )
                self._sync_batch_aggregate(
                    cur=cur,
                    batch_id=self._batch_id_for_run(cur=cur, range_run_id=list_version.range_run_id),
                )
                return DayCommitResult(
                    day_run_id=day_run_id,
                    list_version_id=list_version.list_version_id,
                    day_receipt_hash=day_receipt_ref.semantic_content_hash,
                    idempotent=False,
                )

    def _validate_outcome_artifact(
        self, fact: HistoricalRangeOutcomeFactV1, *,
        verified_envelope: HistoricalRangeArtifactEnvelopeV1 | None = None,
        stamp_cache=None, bundle_stamps=None, subject_identity=None,
    ) -> None:
        outcome_artifact = fact.validated_artifact
        if subject_identity is None:
            subject_identity = self._get_outcome_subject_identity(
                subject_type=fact.subject_type.value,
                subject_id=fact.subject_id,
                subject_ref=outcome_artifact.subject_ref,
            )
        range_run_id, resolved_request_hash, subject_day_run_id = subject_identity
        required_upstream: tuple[HistoricalRangeArtifactRefV1, ...] = (
            outcome_artifact.subject_ref,
            *((fact.revision_evidence_ref,) if fact.revision_evidence_ref is not None else ()),
        )
        if fact.calculation_evidence_ref is not None:
            self._load_artifact(
                fact.calculation_evidence_ref,
                expected_kind=fact.calculation_evidence_ref.artifact_kind,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=subject_day_run_id,
                allow_ancestor_identity=True,
            )
            required_upstream = (*required_upstream, fact.calculation_evidence_ref)
        outcome_envelope = self._load_artifact(
            fact.outcome_artifact_ref,
            expected_kind=HistoricalRangeArtifactKind.OUTCOME,
            resolved_request_hash=resolved_request_hash,
            range_run_id=range_run_id,
            expected_payload=fact.outcome_json,
            required_upstream_refs=required_upstream,
            exact_upstream_refs=outcome_artifact.direct_upstream_refs,
            verified_envelope=verified_envelope,
            upstream_stamp_cache=stamp_cache, upstream_bundle_stamps=bundle_stamps,
        )
        if outcome_envelope.producer_contract_version != fact.outcome_contract_version:
            raise ValueError("outcome artifact contract version differs from durable fact")
        remember = getattr(self._artifact_store, "remember_typed_root", None)
        if remember is not None:
            remember(fact.outcome_artifact_ref, outcome_envelope, bundle_stamps=bundle_stamps)

    def append_outcome(self, fact: HistoricalRangeOutcomeFactV1) -> bool:
        return self.append_outcomes((fact,))[0]

    def append_published_outcomes(self, facts, stored_batch) -> tuple[bool, ...]:
        from .outcome_fast_contract import PublishedOutcomeEnvelope, PublishedOutcomeFact

        if len(facts) != len(stored_batch):
            raise ValueError("outcome batch and publication proof counts differ")
        verified = {}
        envelopes = self._artifact_store.verify_published_outcomes(stored_batch)
        for fact, stored, envelope in zip(facts, stored_batch, envelopes, strict=True):
            if fact.outcome_artifact_ref != stored.ref:
                raise ValueError("outcome fact differs from publication proof")
            if isinstance(envelope, PublishedOutcomeEnvelope):
                envelope.verify_fact(fact)
            elif isinstance(fact, PublishedOutcomeFact):
                raise ValueError("transported outcome must accompany its sealed worker proof")
            verified[stored.ref] = envelope
        result = self._append_outcomes(facts, verified=verified)
        remember = getattr(self._artifact_store, "remember_committed_outcomes", None)
        if remember is not None:
            remember(facts, stored_batch)
        return result

    def append_outcomes(self, facts: Sequence[HistoricalRangeOutcomeFactV1]) -> tuple[bool, ...]:
        from .outcome_fast_contract import PublishedOutcomeFact

        if any(isinstance(fact, PublishedOutcomeFact) for fact in facts):
            raise ValueError("transported outcome requires its immutable publication proof")
        return self._append_outcomes(facts, verified={})

    def append_candidate_transport(self, transport):
        """Commit one complete worker-sealed initial candidate slice."""
        return self.commit_candidate_append(self.prepare_candidate_append(transport))

    def prepare_candidate_append(self, transport):
        """Validate an immutable slice before its ordered database transaction."""
        from .outcome_parallel import CandidateBatchTransport, verify_candidate_transport

        if not isinstance(transport, CandidateBatchTransport):
            raise ValueError("candidate append requires the sealed controller transport")
        published, metrics, csv, seal = verify_candidate_transport(transport)
        facts, stored = zip(*published, strict=True)
        stamp = self._artifact_store.admit_candidate_bundle(published, seal)
        verified = {item.ref: item.envelope for item in stored}
        ordered, stamps = self._validate_outcome_append(
            facts, verified=verified, admitted_bundle_stamps={seal.manifest_sha256: stamp},
        )
        return PreparedCandidateAppend(published, metrics, csv, seal, stamp, ordered, stamps)

    def commit_candidate_append(self, prepared: PreparedCandidateAppend):
        if not isinstance(prepared, PreparedCandidateAppend):
            raise ValueError("candidate commit requires a validated append slice")
        self._write_validated_outcomes(prepared.facts, bundle_verified=True, prebuilt_csv=prepared.copy_data,
                                       stamps=prepared.upstream_stamps)
        remember = getattr(self._artifact_store, "remember_committed_outcomes", None)
        if remember is not None:
            stored = tuple(item for _fact, item in prepared.published)
            remember(prepared.facts, stored, seal=prepared.seal, stamp=prepared.bundle_stamp)
        return prepared.published, prepared.metrics

    def _append_outcomes(self, facts, *, verified, prebuilt_csv=None, admitted_bundle_stamps=None) -> tuple[bool, ...]:
        """Validate one stable slice, then append it in one DB transaction."""
        ordered, stamps = self._validate_outcome_append(
            facts, verified=verified, admitted_bundle_stamps=admitted_bundle_stamps,
        )
        return self._write_validated_outcomes(ordered, bundle_verified=bool(verified),
                                              prebuilt_csv=prebuilt_csv, stamps=stamps)

    def _validate_outcome_append(self, facts, *, verified, admitted_bundle_stamps=None):
        from .outcome_fast_contract import PublishedOutcomeEnvelope
        from .models import HistoricalRangeOutcomeRevisionReason, HistoricalRangeOutcomeSubjectType

        ordered = tuple(facts)
        if not ordered:
            return (), ()
        identities = tuple((item.outcome_logical_id, item.outcome_input_hash) for item in ordered)
        if len(identities) != len(set(identities)):
            raise ValueError("outcome append slice contains duplicate exact identities")
        subject_identities = self._preload_outcome_subject_identities(ordered)
        stamp_cache = {} if verified else None
        bundle_stamps = dict(admitted_bundle_stamps or {}) if verified else None
        validated_candidate_groups = set()
        for fact in ordered:
            envelope = verified.get(fact.outcome_artifact_ref)
            artifact = fact.validated_artifact
            identity = subject_identities[(fact.subject_type.value, fact.subject_id, artifact.subject_ref)]
            if isinstance(envelope, PublishedOutcomeEnvelope):
                # The worker's exact sealed record and fact transport were
                # checked against the index above. Initial candidate outcomes
                # with identical direct refs share the same immutable upstream
                # closure; verify its scope once while checking every subject.
                if (fact.subject_type not in {HistoricalRangeOutcomeSubjectType.CANDIDATE, HistoricalRangeOutcomeSubjectType.LIST_MEMBER}
                        or fact.revision_reason is not HistoricalRangeOutcomeRevisionReason.INITIAL
                        or fact.predecessor_outcome_version_id is not None
                        or fact.calculation_evidence_ref is not None or fact.revision_evidence_ref is not None):
                    raise ValueError("candidate publication proof may only represent initial candidate facts")
                range_run_id, resolved_request_hash, subject_day = identity
                group = (range_run_id, resolved_request_hash, subject_day, artifact.subject_ref,
                         envelope.upstream_refs, artifact.direct_upstream_refs)
                cached_group = self._candidate_closure_groups.get(group)
                if cached_group is not None:
                    if group not in validated_candidate_groups:
                        stamp_cache.update(cached_group)
                        validated_candidate_groups.add(group)
                    if (envelope.resolved_request_hash != resolved_request_hash
                            or envelope.range_run_id != range_run_id or envelope.day_run_id is not None
                            or envelope.producer_contract_version != fact.outcome_contract_version
                            or envelope.payload != fact.outcome_json):
                        raise ValueError("initial outcome differs from its certified candidate closure")
                    remember = getattr(self._artifact_store, "remember_typed_root", None)
                    if remember is not None:
                        remember(fact.outcome_artifact_ref, envelope, bundle_stamps=bundle_stamps)
                    continue
                group_stamps = {}
                self._validate_outcome_artifact(fact, verified_envelope=envelope,
                                                stamp_cache=group_stamps, bundle_stamps=bundle_stamps,
                                                subject_identity=identity)
                self._candidate_closure_groups[group] = group_stamps
                if len(self._candidate_closure_groups) > 4096:
                    self._candidate_closure_groups.popitem(last=False)
                stamp_cache.update(group_stamps)
                validated_candidate_groups.add(group)
                continue
            self._validate_outcome_artifact(fact, verified_envelope=envelope,
                                            stamp_cache=stamp_cache, bundle_stamps=bundle_stamps,
                                            subject_identity=identity)
        stamps = ((*stamp_cache.values(), *(("bundle", *stamp) for stamp in bundle_stamps.values()))
                  if stamp_cache is not None else ())
        return ordered, stamps

    def _write_validated_outcomes(self, ordered, *, bundle_verified, prebuilt_csv, stamps):
        if not ordered:
            return ()
        if stamps:
            self._assert_stamps_unchanged(stamps)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                columns = """outcome_version_id, outcome_logical_id, outcome_version,
                        subject_type, subject_id, projection, evaluation_window_type,
                        horizon_trade_days, historical_range_policy_bundle_hash,
                        outcome_input_hash, revision_reason, producer_code_hash,
                        outcome_contract_version, label_policy_hash, source_revision_set_hash,
                        predecessor_outcome_version_id, predecessor_outcome_hash,
                        revision_evidence_ref, revision_evidence_hash,
                        maturity_status, label_as_of_trade_date,
                        next_refresh_trade_date, entry_execution_evidence_json,
                        exit_execution_evidence_json, benchmark_hash,
                        cost_policy_hash, corporate_action_hash,
                        calculation_evidence_ref, calculation_evidence_hash,
                        outcome_artifact_ref, outcome_artifact_hash,
                        outcome_json, outcome_content_hash"""
                if bundle_verified:
                    # Stage the exact same typed column values in the current transaction.
                    # COPY never bypasses the target table's constraints or triggers.
                    if prebuilt_csv is not None:
                        stream = BytesIO(prebuilt_csv)
                    else:
                        stream = StringIO()
                        for fact in ordered:
                            stream.write(self._outcome_copy_line(self._outcome_insert_values(fact)))
                    stream.seek(0)
                    cur.execute("SAVEPOINT ahr_outcome_copy")
                    try:
                        cur.copy_expert(f"COPY app.advisory_historical_range_outcome ({columns}) FROM STDIN WITH (FORMAT csv)", stream)
                    except psycopg2.errors.UniqueViolation:
                        # A concurrent exact append may have won the unique key.
                        # Roll back the entire COPY before the existing conflict
                        # readback path; no partially inserted fact can escape.
                        cur.execute("ROLLBACK TO SAVEPOINT ahr_outcome_copy")
                        cur.execute("RELEASE SAVEPOINT ahr_outcome_copy")
                        stream.seek(0)
                    else:
                        if cur.rowcount != len(ordered):
                            raise ValueError("outcome COPY row count differs from the validated batch")
                        cur.execute("RELEASE SAVEPOINT ahr_outcome_copy")
                        return (False,) * len(ordered)
                    cur.execute(f"""
                        CREATE TEMP TABLE ahr_outcome_append_stage ON COMMIT DROP AS
                        SELECT {columns} FROM app.advisory_historical_range_outcome WITH NO DATA
                    """)
                    cur.copy_expert("COPY ahr_outcome_append_stage FROM STDIN WITH (FORMAT csv)", stream)
                    cur.execute(f"""
                        INSERT INTO app.advisory_historical_range_outcome ({columns})
                        SELECT {columns} FROM ahr_outcome_append_stage
                        ON CONFLICT DO NOTHING RETURNING outcome_version_id
                    """)
                    inserted_rows = cur.fetchall()
                else:
                    inserted_rows = psycopg2.extras.execute_values(
                        cur, f"""
                        INSERT INTO app.advisory_historical_range_outcome ({columns}) VALUES %s
                        ON CONFLICT DO NOTHING RETURNING outcome_version_id
                        """,
                        [self._outcome_insert_values(fact) for fact in ordered],
                        page_size=min(4000, len(ordered)), fetch=True,
                    )
                inserted = {row["outcome_version_id"] for row in inserted_rows}
                # New rows have already passed database checks; only conflicting
                # identities need a readback to establish exact idempotency.
                conflicts = tuple(fact for fact in ordered if fact.outcome_version_id not in inserted)
                if not conflicts:
                    return (False,) * len(ordered)
                logical_ids, input_hashes = zip(*(
                    (fact.outcome_logical_id, fact.outcome_input_hash) for fact in conflicts
                ), strict=True)
                cur.execute("""
                    SELECT outcome.outcome_logical_id, outcome.outcome_version_id, outcome.outcome_version,
                           outcome.outcome_content_hash, outcome.outcome_input_hash, outcome.source_revision_set_hash,
                           outcome.outcome_artifact_ref, outcome.outcome_artifact_hash
                    FROM UNNEST(%s::text[], %s::text[]) AS requested(logical_id, input_hash)
                    JOIN app.advisory_historical_range_outcome outcome
                      ON outcome.outcome_logical_id = requested.logical_id
                     AND outcome.outcome_input_hash = requested.input_hash
                """, (list(logical_ids), list(input_hashes)))
                by_identity = {(row["outcome_logical_id"], row["outcome_input_hash"]): row for row in cur.fetchall()}
                for fact in conflicts:
                    self._verify_outcome_insert_readback(
                        fact, by_identity.get((fact.outcome_logical_id, fact.outcome_input_hash)),
                    )
                return tuple(fact.outcome_version_id not in inserted for fact in ordered)

    @staticmethod
    def _outcome_copy_line(values: tuple) -> str:
        # In PostgreSQL CSV, an unquoted empty field is NULL. Quote every
        # non-NULL value so empty text, commas and embedded quotes are exact.
        fields = []
        for value in values:
            if value is None:
                fields.append("")
                continue
            if isinstance(value, psycopg2.extras.Json):
                value = orjson.dumps(value.adapted).decode("utf-8")
            else:
                value = str(value)
            fields.append('"' + value.replace('"', '""') + '"')
        return ','.join(fields) + '\n'

    @staticmethod
    def _outcome_insert_values(fact: HistoricalRangeOutcomeFactV1) -> tuple:
        return (
            fact.outcome_version_id,
            fact.outcome_logical_id,
            fact.outcome_version,
            fact.subject_type.value,
            fact.subject_id,
            fact.projection.value,
            fact.evaluation_window_type.value,
            fact.horizon_trade_days,
            fact.historical_range_policy_bundle_hash,
            fact.outcome_input_hash,
            fact.revision_reason.value,
            fact.producer_code_hash,
            fact.outcome_contract_version,
            fact.historical_range_policy_bundle_hash,
            fact.source_revision_set_hash,
            fact.predecessor_outcome_version_id,
            fact.predecessor_outcome_hash,
            psycopg2.extras.Json(fact.revision_evidence_ref.model_dump(mode="json"))
            if fact.revision_evidence_ref is not None
            else None,
            fact.revision_evidence_hash,
            fact.maturity_status.value,
            fact.label_as_of_trade_date,
            fact.next_refresh_trade_date,
            psycopg2.extras.Json(fact.entry_execution_evidence_json)
            if fact.entry_execution_evidence_json is not None
            else None,
            psycopg2.extras.Json(fact.exit_execution_evidence_json)
            if fact.exit_execution_evidence_json is not None
            else None,
            fact.benchmark_hash,
            fact.cost_policy_hash,
            fact.corporate_action_hash,
            psycopg2.extras.Json(fact.calculation_evidence_ref.model_dump(mode="json"))
            if fact.calculation_evidence_ref is not None
            else None,
            fact.calculation_evidence_ref.semantic_content_hash
            if fact.calculation_evidence_ref is not None
            else None,
            psycopg2.extras.Json(fact.outcome_artifact_ref.model_dump(mode="json")),
            fact.outcome_artifact_ref.semantic_content_hash,
            psycopg2.extras.Json(HistoricalRangeArtifactStore.compact_outcome_payload(
                fact.outcome_artifact_ref, fact.outcome_json)),
            fact.outcome_content_hash,
        )

    def _verify_outcome_insert_readback(self, fact: HistoricalRangeOutcomeFactV1, row: Mapping[str, Any] | None) -> None:
        if (
            row is None
            or row["outcome_version_id"] != fact.outcome_version_id
            or int(row["outcome_version"]) != fact.outcome_version
            or row["outcome_content_hash"] != fact.outcome_content_hash
            or row["outcome_input_hash"] != fact.outcome_input_hash
            or row["source_revision_set_hash"] != fact.source_revision_set_hash
            or canonicalize(row["outcome_artifact_ref"])
            != canonicalize(fact.outcome_artifact_ref.model_dump(mode="json"))
            or row["outcome_artifact_hash"] != fact.outcome_artifact_ref.semantic_content_hash
        ):
            raise self._repository_error(
                "outcome exact retry payload conflict",
                outcome_logical_id=fact.outcome_logical_id,
                outcome_version=fact.outcome_version,
            )

    def _validate_compact_summary_outcomes(self, artifact, resolved_request_hash):
        verify_set = getattr(self._artifact_store, "verify_committed_reference_set", None)
        if verify_set is not None and verify_set(
            artifact.covered_bundle_refs, artifact.covered_outcome_merkle_sha256,
            count=artifact.covered_outcome_count, covered_hash=artifact.covered_outcome_set_hash,
            resolved_request_hash=resolved_request_hash, range_run_id=artifact.range_run_id,
        ):
            return
        verified = getattr(self._artifact_store, "verified_typed_root", None)
        remember = getattr(self._artifact_store, "remember_typed_root", None)
        bundle_stamps = {}
        for ref in iter_summary_outcome_refs(self._artifact_store, artifact):
            if verified is not None and verified(
                ref, resolved_request_hash=resolved_request_hash,
                range_run_id=artifact.range_run_id, bundle_stamps=bundle_stamps,
            ):
                continue
            envelope = self._load_artifact(
                ref, expected_kind=HistoricalRangeArtifactKind.OUTCOME,
                resolved_request_hash=resolved_request_hash, range_run_id=artifact.range_run_id,
            )
            outcome = HistoricalRangeOutcomeArtifactV2.model_validate(envelope.payload)
            self._require_exact_upstream_refs(envelope=envelope, expected_refs=outcome.direct_upstream_refs)
            if remember is not None:
                remember(ref, envelope)

    def append_summary(self, fact: HistoricalRangeSummaryFactV1) -> bool:
        range_run_id, resolved_request_hash = self._get_run_artifact_identity(fact.range_run_id)
        summary_artifact = parse_summary_artifact(fact.summary_json)
        expected_summary_upstream = summary_upstream_refs(summary_artifact)
        if isinstance(summary_artifact, HistoricalRangeSummaryArtifactV3):
            self._validate_compact_summary_outcomes(summary_artifact, resolved_request_hash)
        summary_envelope = self._load_artifact(
            fact.summary_artifact_ref,
            expected_kind=HistoricalRangeArtifactKind.SUMMARY,
            resolved_request_hash=resolved_request_hash,
            range_run_id=range_run_id,
            expected_payload=fact.summary_json,
            exact_upstream_refs=expected_summary_upstream,
        )
        remember = getattr(self._artifact_store, "remember_typed_root", None)
        if remember is not None:
            remember(fact.summary_artifact_ref, summary_envelope)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_historical_range_summary (
                        summary_id, range_run_id, summary_version,
                        covered_outcome_set_hash, summary_policy_hash,
                        summary_input_hash, recall_denominator_set_hash,
                        recall_denominator_evidence_json, producer_code_hash,
                        maturity_coverage_json, maturity_coverage_hash,
                        predecessor_summary_id,
                        predecessor_summary_hash, summary_artifact_ref,
                        summary_artifact_hash, summary_json, summary_content_hash
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (
                        fact.summary_id,
                        fact.range_run_id,
                        fact.summary_version,
                        fact.covered_outcome_set_hash,
                        fact.summary_policy_hash,
                        fact.summary_input_hash,
                        fact.recall_denominator_set_hash,
                        psycopg2.extras.Json(fact.recall_denominator_evidence_json),
                        fact.producer_code_hash,
                        psycopg2.extras.Json(fact.maturity_coverage_json),
                        fact.maturity_coverage_hash,
                        fact.predecessor_summary_id,
                        fact.predecessor_summary_hash,
                        psycopg2.extras.Json(fact.summary_artifact_ref.model_dump(mode="json")),
                        fact.summary_artifact_ref.semantic_content_hash,
                        psycopg2.extras.Json(fact.summary_json),
                        fact.summary_content_hash,
                    ),
                )
                inserted = cur.rowcount == 1
                cur.execute(
                    """
                    SELECT summary_id, summary_version, summary_content_hash,
                           summary_input_hash, summary_artifact_ref, summary_artifact_hash
                    FROM app.advisory_historical_range_summary
                    WHERE range_run_id = %s AND summary_input_hash = %s
                    """,
                    (fact.range_run_id, fact.summary_input_hash),
                )
                row = cur.fetchone()
                if (
                    row is None
                    or row["summary_id"] != fact.summary_id
                    or int(row["summary_version"]) != fact.summary_version
                    or row["summary_content_hash"] != fact.summary_content_hash
                    or row["summary_input_hash"] != fact.summary_input_hash
                    or canonicalize(row["summary_artifact_ref"])
                    != canonicalize(fact.summary_artifact_ref.model_dump(mode="json"))
                    or row["summary_artifact_hash"] != fact.summary_artifact_ref.semantic_content_hash
                ):
                    raise self._repository_error(
                        "summary exact retry payload conflict",
                        range_run_id=fact.range_run_id,
                        summary_version=fact.summary_version,
                    )
                return not inserted

    def load_latest_outcome(self, *, outcome_logical_id: str) -> HistoricalRangeOutcomeFactV1 | None:
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_outcome
                    WHERE outcome_logical_id = %s
                    ORDER BY outcome_version DESC
                    LIMIT 1
                    """,
                    (outcome_logical_id,),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._outcome_fact_from_row(row) if row is not None else None

    def load_latest_outcomes(self, outcome_logical_ids: Sequence[str]) -> dict[str, HistoricalRangeOutcomeFactV1]:
        keys = sorted(set(outcome_logical_ids))
        if not keys:
            return {}
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("""
                    SELECT DISTINCT ON (outcome_logical_id) *
                    FROM app.advisory_historical_range_outcome
                    WHERE outcome_logical_id = ANY(%s)
                    ORDER BY outcome_logical_id, outcome_version DESC
                """, (keys,))
                rows = cur.fetchall()
            conn.rollback()
        return {str(row["outcome_logical_id"]): self._outcome_fact_from_row(row) for row in rows}

    def find_outcomes_by_inputs(
        self, identities: Sequence[tuple[str, str]],
    ) -> dict[tuple[str, str], HistoricalRangeOutcomeFactV1]:
        keys = sorted(set(identities))
        if not keys:
            return {}
        for _, input_hash in keys:
            require_sha256(input_hash, field_name="outcome_input_hash")
        logical_ids, input_hashes = zip(*keys, strict=True)
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("""
                    SELECT outcome.*
                    FROM UNNEST(%s::text[], %s::text[]) AS requested(logical_id, input_hash)
                    JOIN app.advisory_historical_range_outcome outcome
                      ON outcome.outcome_logical_id = requested.logical_id
                     AND outcome.outcome_input_hash = requested.input_hash
                """, (list(logical_ids), list(input_hashes)))
                rows = cur.fetchall()
            conn.rollback()
        return {(str(row["outcome_logical_id"]), str(row["outcome_input_hash"])):
                self._outcome_fact_from_row(row) for row in rows}

    def has_candidate_outcomes(self, range_run_id: str) -> bool:
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT EXISTS (
                        SELECT 1 FROM app.advisory_historical_range_outcome outcome
                        JOIN app.advisory_historical_range_candidate candidate ON candidate.candidate_id=outcome.subject_id
                        JOIN app.advisory_historical_range_day_run day ON day.day_run_id=candidate.day_run_id
                        WHERE outcome.subject_type='CANDIDATE' AND day.range_run_id=%s
                    )
                """, (range_run_id,))
                result = bool(cur.fetchone()[0])
            conn.rollback()
        return result

    def remember_frozen_candidate_seeds(self, seeds, frozen_inputs):
        identities = tuple(((seed.subject_type.value, seed.subject_id, seed.subject_ref),
                            frozen_inputs.candidate_seed_identity(seed)) for seed in seeds)
        with self._outcome_subject_identity_lock:
            for key, identity in identities:
                self._outcome_subject_identities[key] = identity
                self._outcome_subject_identities.move_to_end(key)
            while len(self._outcome_subject_identities) > 4096:
                self._outcome_subject_identities.popitem(last=False)

    def find_outcome_by_input(
        self,
        *,
        outcome_logical_id: str,
        outcome_input_hash: str,
    ) -> HistoricalRangeOutcomeFactV1 | None:
        require_sha256(outcome_input_hash, field_name="outcome_input_hash")
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_outcome
                    WHERE outcome_logical_id = %s AND outcome_input_hash = %s
                    """,
                    (outcome_logical_id, outcome_input_hash),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._outcome_fact_from_row(row) if row is not None else None

    def list_bridge_successful_days(self, *, day_receipt_hashes: Sequence[str]) -> tuple[dict[str, Any], ...]:
        """Load exact successful-day refs and their candidate membership closure."""

        hashes = tuple(sorted({require_sha256(value, field_name="day_receipt_hash") for value in day_receipt_hashes}))
        if not hashes:
            return ()
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.range_run_id,
                           day.day_run_id,
                           day.status AS terminal_status,
                           day.day_receipt_ref,
                           day.day_receipt_hash,
                           day.candidate_artifact_ref,
                           day.candidate_artifact_hash,
                           COALESCE(
                               array_agg(candidate.candidate_id ORDER BY candidate.candidate_id)
                                   FILTER (WHERE candidate.membership_status = 'INCLUDED'),
                               ARRAY[]::text[]
                           ) AS included_candidate_ids
                    FROM app.advisory_historical_range_day_run AS day
                    LEFT JOIN app.advisory_historical_range_candidate AS candidate
                      ON candidate.day_run_id = day.day_run_id
                    WHERE day.day_receipt_hash = ANY(%s)
                      AND day.status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    GROUP BY day.range_run_id,
                             day.day_run_id,
                             day.status,
                             day.day_receipt_ref,
                             day.day_receipt_hash,
                             day.candidate_artifact_ref,
                             day.candidate_artifact_hash
                    ORDER BY day.day_receipt_hash
                    """,
                    (list(hashes),),
                )
                rows = tuple(dict(row) for row in cur.fetchall())
            conn.rollback()
        observed = tuple(str(row["day_receipt_hash"]) for row in rows)
        if observed != hashes:
            raise self._repository_error(
                "bridge successful-day set is incomplete or ambiguous",
                expected_count=len(hashes),
                observed_count=len(observed),
            )
        return rows

    def list_bridge_candidate_outcomes(
        self, *, outcome_artifact_hashes: Sequence[str]
    ) -> tuple[tuple[str, HistoricalRangeOutcomeFactV1], ...]:
        """Load the exact requested candidate outcomes with their R3 range id."""

        hashes = tuple(
            sorted({require_sha256(value, field_name="outcome_artifact_hash") for value in outcome_artifact_hashes})
        )
        if not hashes:
            return ()
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT outcome.*, day.range_run_id AS bridge_range_run_id
                    FROM app.advisory_historical_range_outcome AS outcome
                    JOIN app.advisory_historical_range_candidate AS candidate
                      ON candidate.candidate_id = outcome.subject_id
                    JOIN app.advisory_historical_range_day_run AS day
                      ON day.day_run_id = candidate.day_run_id
                    WHERE outcome.outcome_artifact_hash = ANY(%s)
                      AND outcome.subject_type = 'CANDIDATE'
                    ORDER BY outcome.outcome_artifact_hash
                    """,
                    (list(hashes),),
                )
                rows = tuple(dict(row) for row in cur.fetchall())
            conn.rollback()
        observed = tuple(str(row["outcome_artifact_hash"]) for row in rows)
        if observed != hashes:
            raise self._repository_error(
                "bridge outcome artifact set is incomplete or ambiguous",
                expected_count=len(hashes),
                observed_count=len(observed),
            )
        return tuple(
            (
                str(row["bridge_range_run_id"]),
                self._outcome_fact_from_row(row),
            )
            for row in rows
        )

    def list_due_outcomes(
        self,
        *,
        range_run_ids: Sequence[str],
        label_as_of_trade_date: date,
        after_key: tuple[str, str, int] | None,
        limit: int,
    ) -> tuple[HistoricalRangeOutcomeFactV1, ...]:
        if not range_run_ids or limit < 1:
            raise ValueError("due outcome selection requires range runs and a positive limit")
        cursor = after_key or ("", "", -1)
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    WITH scoped AS (
                        SELECT outcome.*,
                               CASE outcome.subject_type
                                   WHEN 'CANDIDATE' THEN (
                                       SELECT day.range_run_id
                                       FROM app.advisory_historical_range_candidate candidate
                                       JOIN app.advisory_historical_range_day_run day
                                         ON day.day_run_id = candidate.day_run_id
                                       WHERE candidate.candidate_id = outcome.subject_id
                                         AND candidate.artifact_ref = outcome.outcome_json->'subject_ref'
                                   )
                                   WHEN 'EPISODE' THEN (
                                       SELECT episode.range_run_id
                                       FROM app.advisory_historical_range_episode_snapshot episode
                                       JOIN app.advisory_historical_range_list_version list
                                         ON list.list_version_id = episode.list_version_id
                                       JOIN app.advisory_historical_range_day_run day
                                         ON day.day_run_id = list.day_run_id
                                       WHERE episode.episode_id = outcome.subject_id
                                         AND day.day_receipt_ref = outcome.outcome_json->'subject_ref'
                                   )
                                   WHEN 'LIST_MEMBER' THEN (
                                       SELECT list.range_run_id FROM app.advisory_historical_range_list_item item
                                       JOIN app.advisory_historical_range_list_version list ON list.list_version_id=item.list_version_id
                                       JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                                       WHERE item.list_item_id=outcome.subject_id AND item.action='HOLD'
                                         AND day.day_receipt_ref=outcome.outcome_json->'subject_ref'
                                   )
                                   WHEN 'LIST_VERSION' THEN (
                                       SELECT list.range_run_id
                                       FROM app.advisory_historical_range_list_version list
                                       JOIN app.advisory_historical_range_day_run day
                                         ON day.day_run_id = list.day_run_id
                                       WHERE list.list_version_id = outcome.subject_id
                                         AND day.day_receipt_ref = outcome.outcome_json->'subject_ref'
                                   )
                                   WHEN 'RANGE' THEN (
                                       SELECT run.range_run_id
                                       FROM app.advisory_historical_range_run run
                                       WHERE run.range_run_id = outcome.subject_id
                                         AND run.final_receipt_ref = outcome.outcome_json->'subject_ref'
                                   )
                               END AS resolved_range_run_id
                        FROM app.advisory_historical_range_outcome outcome
                    ), ranked AS (
                        SELECT scoped.*,
                               ROW_NUMBER() OVER (
                                   PARTITION BY scoped.outcome_logical_id
                                   ORDER BY scoped.outcome_version DESC
                               ) AS version_rank
                        FROM scoped
                    )
                    SELECT ranked.*
                    FROM ranked
                    WHERE ranked.version_rank = 1
                      AND ranked.resolved_range_run_id = ANY(%s)
                      AND ranked.maturity_status IN ('NOT_DUE', 'MATURING')
                      AND ranked.next_refresh_trade_date <= %s
                      AND (
                          ranked.resolved_range_run_id,
                          ranked.outcome_logical_id,
                          ranked.outcome_version
                      ) > (%s, %s, %s)
                    ORDER BY ranked.resolved_range_run_id,
                             ranked.outcome_logical_id,
                             ranked.outcome_version
                    LIMIT %s
                    """,
                    (list(range_run_ids), label_as_of_trade_date, *cursor, limit),
                )
                rows = tuple(cur.fetchall())
            conn.rollback()
        return tuple(self._outcome_fact_from_row(row) for row in rows)

    def list_outcomes_for_summary(
        self, *, range_run_id: str, label_as_of_trade_date: date,
    ) -> tuple[HistoricalRangeOutcomeFactV1, ...]:
        """Read the deterministic latest outcome version for each logical identity."""
        return tuple(sorted(self.iter_outcomes_for_summary(
            range_run_id=range_run_id, label_as_of_trade_date=label_as_of_trade_date,
        ), key=lambda fact: fact.outcome_logical_id))

    def iter_outcomes_for_summary(
        self, *, range_run_id: str, label_as_of_trade_date: date, page_size: int = 256,
        compact: bool = False,
    ):
        """One scoped latest-version query, streamed in deterministic logical-ID order."""
        if page_size < 1:
            raise ValueError("summary outcome page size must be positive")
        has_compact = getattr(self._artifact_store, "has_compact_outcomes", None)
        if compact and has_compact is not None and has_compact():
            roster = getattr(self._artifact_store, "compact_roster_digest", None)
            candidate = roster(range_run_id=range_run_id) if roster is not None else None
            if candidate is not None:
                proofs, digest = candidate
                stream = self._iter_summary_latest_rows(
                    range_run_id, label_as_of_trade_date, 1, identity_only=True, digest_only=True,
                )
                try:
                    observed = next(stream, None)
                finally:
                    stream.close()
                if (observed is not None and observed["unambiguous"]
                        and int(observed["record_count"]) == len(proofs)
                        and observed["roster_sha256"] == digest):
                    stamps = {}
                    for proof in proofs:
                        if not self._artifact_store.verified_typed_root(
                            proof.outcome_artifact_ref, range_run_id=range_run_id, bundle_stamps=stamps,
                        ):
                            raise ValueError("summary roster lacks its exact committed bundle proof")
                    for index, proof in enumerate(proofs):
                        self._artifact_store.consume_compact_outcome(proof)
                        proofs[index] = None
                        yield proof
                    return
            lookup = self._artifact_store.compact_outcome_from_identity
            proofs = []
            stamps = {}
            complete = True
            stream = self._iter_summary_latest_rows(range_run_id, label_as_of_trade_date, 2000, identity_only=True)
            try:
                for row in stream:
                    proof = lookup(row, range_run_id=range_run_id, bundle_stamps=stamps)
                    if proof is None:
                        complete = False
                        break
                    proofs.append(proof)
            finally:
                stream.close()
            if complete:
                for index, proof in enumerate(proofs):
                    self._artifact_store.consume_compact_outcome(proof)
                    proofs[index] = None
                    yield proof
                return
        bundle_stamps = {}
        lookup = getattr(self._artifact_store, "compact_outcome_from_row", None) if compact else None
        for row in self._iter_summary_latest_rows(range_run_id, label_as_of_trade_date, max(page_size, 2000) if compact else page_size):
            proof = lookup(row, range_run_id=range_run_id, bundle_stamps=bundle_stamps, consume=True) if lookup is not None else None
            yield proof if proof is not None else self._outcome_fact_from_row(row)

    def _iter_summary_latest_rows(self, range_run_id, label_as_of_trade_date, page_size, *, identity_only=False, digest_only=False):
        # The narrow path only consumes facts whose complete DB columns and
        # immutable payload were already verified by this very operation.
        selected_fields = ("outcome.outcome_logical_id, outcome.outcome_version, outcome.outcome_version_id, "
                           "outcome.outcome_content_hash, outcome.outcome_artifact_ref, outcome.outcome_artifact_hash, "
                           "outcome.subject_type, outcome.subject_id" if identity_only else "outcome.*")
        match_field = ", COUNT(*) OVER (PARTITION BY outcome.outcome_version_id) AS subject_match_count"
        latest_cte = """, latest AS (
            SELECT DISTINCT ON (outcome_logical_id) *,
                MAX(subject_match_count) OVER (PARTITION BY outcome_logical_id) AS max_subject_match_count
            FROM scoped ORDER BY outcome_logical_id, outcome_version DESC
        )"""
        final_query = "SELECT * FROM latest ORDER BY outcome_artifact_ref->>'relative_path', outcome_logical_id"
        candidate_source = """FROM app.advisory_historical_range_day_run day
                            JOIN app.advisory_historical_range_candidate candidate ON candidate.day_run_id=day.day_run_id"""
        exact_subject_match = "outcome.outcome_json->'subject_ref'=subjects.subject_ref"
        if digest_only:
            # A complete freshly appended roster consists solely of version
            # one facts. A duplicate subject match, older version or extra
            # outcome changes the counted, ordered identity stream and sends
            # the caller through the full latest-version reader.
            match_field = ""
            latest_cte = ""
            # Select only candidate subjects with outcomes before accessing their
            # wide immutable refs. The exact JSON comparison remains a join
            # filter, avoiding a hash table of over a million large JSON refs.
            candidate_source = """FROM (
                                SELECT DISTINCT subject_id FROM app.advisory_historical_range_outcome
                                WHERE subject_type='CANDIDATE'
                            ) ids
                            JOIN LATERAL (
                                SELECT candidate_id, day_run_id, artifact_ref
                                FROM app.advisory_historical_range_candidate
                                WHERE candidate_id=ids.subject_id OFFSET 0
                            ) candidate ON TRUE
                            JOIN app.advisory_historical_range_day_run day ON candidate.day_run_id=day.day_run_id"""
            exact_subject_match = "CASE WHEN outcome.outcome_json->'subject_ref'=subjects.subject_ref THEN TRUE ELSE FALSE END"
            digest_fields = (
                "outcome_logical_id", "outcome_version::text", "outcome_version_id",
                "outcome_content_hash", "outcome_artifact_hash", "subject_type", "subject_id",
                *(f"outcome_artifact_ref->>'{key}'" for key in (
                    "schema_version", "artifact_kind", "relative_path", "producer_contract_version",
                    "payload_schema_version", "semantic_content_hash", "payload_sha256", "file_sha256",
                )),
            )
            encoded = " || ".join(f"length(({field}))::text || ':' || ({field})" for field in digest_fields)
            final_query = f"""SELECT COUNT(*) AS record_count,
                BOOL_AND(outcome_version=1) AS unambiguous,
                encode(sha256(COALESCE(string_agg(sha256(convert_to(({encoded}), 'UTF8')), ''::bytea
                       ORDER BY outcome_logical_id), ''::bytea)), 'hex') AS roster_sha256
                FROM scoped"""
        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            try:
                if digest_only:
                    # Bound this one read transaction's sort/hash workspace to
                    # avoid spilling the compact roster comparison to disk.
                    with conn.cursor() as settings:
                        settings.execute("SET LOCAL work_mem = '64MB'")
                with conn.cursor(name="ahr_summary_outcomes", cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.itersize = page_size
                    cur.execute(f"""
                        WITH subjects AS (
                            SELECT 'CANDIDATE' AS subject_type, candidate.candidate_id AS subject_id, candidate.artifact_ref AS subject_ref
                            {candidate_source}
                            WHERE day.range_run_id=%s
                            UNION ALL
                            SELECT 'EPISODE', episode.episode_id, day.day_receipt_ref
                            FROM app.advisory_historical_range_episode_snapshot episode
                            JOIN app.advisory_historical_range_list_version list ON list.list_version_id=episode.list_version_id
                            JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                            WHERE episode.range_run_id=%s
                            UNION ALL
                            SELECT 'LIST_MEMBER', item.list_item_id, day.day_receipt_ref
                            FROM app.advisory_historical_range_list_item item
                            JOIN app.advisory_historical_range_list_version list ON list.list_version_id=item.list_version_id
                            JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                            WHERE list.range_run_id=%s AND item.action='HOLD'
                            UNION ALL
                            SELECT 'LIST_VERSION', list.list_version_id, day.day_receipt_ref
                            FROM app.advisory_historical_range_list_version list
                            JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                            WHERE list.range_run_id=%s
                            UNION ALL
                            SELECT 'RANGE', run.range_run_id, run.final_receipt_ref
                            FROM app.advisory_historical_range_run run WHERE run.range_run_id=%s
                        ), scoped AS (
                            SELECT {selected_fields}{match_field}
                            FROM subjects
                            JOIN app.advisory_historical_range_outcome outcome
                              ON outcome.subject_type=subjects.subject_type
                             AND outcome.subject_id=subjects.subject_id
                             AND {exact_subject_match}
                            WHERE outcome.label_as_of_trade_date IS NULL
                               OR outcome.label_as_of_trade_date <= %s
                        ){latest_cte}
                        {final_query}
                    """, (range_run_id,)*5 + (label_as_of_trade_date,))
                    for row in cur:
                        if not digest_only and int(row["max_subject_match_count"]) != 1:
                            raise ValueError("summary outcome subject ref is ambiguous")
                        yield row
            finally:
                conn.rollback()

    @staticmethod
    def _aggregate_subject_sql(subject_type, *, single=False):
        if subject_type.value == "LIST_VERSION":
            selector = "list.list_version_id" if single else "list.range_run_id"
            return f"""
                SELECT list.list_version_id AS parent_subject_id, list.active_count AS expected_count,
                       CASE WHEN candidate.candidate_id IS NOT NULL THEN candidate.candidate_id
                            WHEN item.action='HOLD' THEN item.list_item_id END AS child_subject_id,
                       CASE WHEN candidate.candidate_id IS NOT NULL THEN 'CANDIDATE'
                            WHEN item.action='HOLD' THEN 'LIST_MEMBER' END AS child_subject_type,
                       item.list_item_id AS active_item_id
                FROM app.advisory_historical_range_list_version list
                LEFT JOIN app.advisory_historical_range_list_item item
                  ON item.list_version_id=list.list_version_id AND item.action IN ('ENTER','HOLD')
                LEFT JOIN app.advisory_historical_range_candidate candidate
                  ON candidate.day_run_id=list.day_run_id AND candidate.symbol=item.symbol
                 AND candidate.membership_status='INCLUDED'
                WHERE {selector}=%s
            """
        if subject_type.value == "RANGE":
            return """
                SELECT run.range_run_id AS parent_subject_id, run.completed_day_count AS expected_count,
                       list.list_version_id AS child_subject_id, 'LIST_VERSION' AS child_subject_type,
                       list.list_version_id AS active_item_id
                FROM app.advisory_historical_range_run run
                LEFT JOIN app.advisory_historical_range_list_version list ON list.range_run_id=run.range_run_id
                WHERE run.range_run_id=%s
            """
        raise ValueError("aggregate child selection requires LIST_VERSION or RANGE subject")

    @staticmethod
    def _aggregate_member_roster(rows):
        from .outcome_source import HistoricalRangeOutcomeSourceError

        expected = {}
        active_items = {}
        child_ids = {}
        for row in rows:
            parent = row["parent_subject_id"]
            expected[parent] = int(row["expected_count"])
            members = child_ids.setdefault(parent, set())
            items = active_items.setdefault(parent, set())
            if row["active_item_id"] is None:
                continue
            if row["child_subject_id"] is None or row["active_item_id"] in items:
                raise HistoricalRangeOutcomeSourceError(
                    "ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
                    "active aggregate member lacks a unique frozen subject",
                    context={"subject_id": parent, "active_item_id": row["active_item_id"]},
                )
            items.add(row["active_item_id"])
            members.add((row["child_subject_type"], row["child_subject_id"]))
        for parent, count in expected.items():
            if len(active_items[parent]) != count or len(child_ids[parent]) != count:
                raise HistoricalRangeOutcomeSourceError(
                    "ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
                    "aggregate active count and exact child roster differ",
                    context={"subject_id": parent, "expected_count": count,
                             "matched_count": len(child_ids[parent])},
                )
        return child_ids

    @staticmethod
    def require_aggregate_children(roster, subject_id, facts):
        from .outcome_source import HistoricalRangeOutcomeSourceError

        expected = roster.get(subject_id)
        actual = {(fact.subject_type.value, fact.subject_id) for fact in facts}
        if expected is None or actual != expected or len(facts) != len(expected):
            raise HistoricalRangeOutcomeSourceError(
                "ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
                "aggregate requires exactly one outcome for every frozen member",
                context={"subject_id": subject_id, "expected_count": len(expected) if expected is not None else None,
                         "matched_count": len(actual)},
            )
        return facts

    def load_aggregate_child_groups(self, *, range_run_id, subject_type, policy_bundle_hash, label_as_of_trade_date):
        """Return the frozen child roster and committed operation-local outcomes in one snapshot."""
        lookup = getattr(self._artifact_store, "compact_outcome_from_identity", None)
        if lookup is None:
            return None
        subjects = self._aggregate_subject_sql(subject_type)
        groups = {}
        stamps = {}
        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            try:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(subjects, (range_run_id,))
                    roster = self._aggregate_member_roster(cur.fetchall())
                with conn.cursor(name="ahr_aggregate_children", cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.itersize = 1000
                    cur.execute(f"""
                        WITH subjects AS ({subjects}), latest AS (
                            SELECT DISTINCT ON (subject.parent_subject_id, outcome.outcome_logical_id)
                                subject.parent_subject_id, outcome.outcome_logical_id, outcome.outcome_version,
                                outcome.outcome_version_id, outcome.outcome_content_hash, outcome.outcome_artifact_ref,
                                outcome.outcome_artifact_hash, outcome.subject_type, outcome.subject_id,
                                outcome.projection, outcome.evaluation_window_type, outcome.horizon_trade_days
                            FROM subjects subject JOIN app.advisory_historical_range_outcome outcome
                              ON outcome.subject_id=subject.child_subject_id
                             AND outcome.subject_type=subject.child_subject_type
                            WHERE outcome.historical_range_policy_bundle_hash=%s AND outcome.label_as_of_trade_date<=%s
                            ORDER BY subject.parent_subject_id, outcome.outcome_logical_id, outcome.outcome_version DESC
                        )
                        SELECT * FROM latest ORDER BY parent_subject_id, outcome_logical_id
                    """, (range_run_id, policy_bundle_hash, label_as_of_trade_date))
                    for row in cur:
                        fact = lookup(row, range_run_id=range_run_id, bundle_stamps=stamps)
                        if fact is None:
                            return None
                        key = (row["parent_subject_id"], row["projection"], row["evaluation_window_type"], row["horizon_trade_days"])
                        groups.setdefault(key, []).append(fact)
            finally:
                conn.rollback()
        return roster, {key: tuple(facts) for key, facts in groups.items()}

    def list_child_outcomes_for_aggregate(self, *, work_item: Any) -> tuple[HistoricalRangeOutcomeFactV1, ...]:
        return self.list_child_outcomes_for_identity(
            range_run_id=work_item.range_run_id,
            subject_type=work_item.subject_type,
            subject_id=work_item.subject_id,
            projection=work_item.projection,
            evaluation_window_type=work_item.evaluation_window_type,
            horizon_trade_days=work_item.horizon_trade_days,
            policy_bundle_hash=work_item.policy_bundle_hash,
            label_as_of_trade_date=work_item.label_as_of_trade_date,
        )

    def list_child_outcomes_for_identity(
        self,
        *,
        range_run_id: str,
        subject_type: Any,
        subject_id: str,
        projection: Any,
        evaluation_window_type: Any,
        horizon_trade_days: int,
        policy_bundle_hash: str,
        label_as_of_trade_date: date,
    ) -> tuple[HistoricalRangeOutcomeFactV1, ...]:
        subjects = self._aggregate_subject_sql(subject_type, single=True)
        subject_param = subject_id if subject_type.value == "LIST_VERSION" else range_run_id
        with self._conn_factory() as conn:
            conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(subjects, (subject_param,))
                roster = self._aggregate_member_roster(cur.fetchall())
                cur.execute(
                    f"""
                    WITH child_subjects AS ({subjects}), ranked AS (
                        SELECT outcome.*, ROW_NUMBER() OVER (
                            PARTITION BY outcome.outcome_logical_id ORDER BY outcome.outcome_version DESC
                        ) AS version_rank
                        FROM app.advisory_historical_range_outcome outcome
                        JOIN child_subjects child ON child.child_subject_id=outcome.subject_id
                            AND child.child_subject_type=outcome.subject_type
                        WHERE outcome.projection=%s AND outcome.evaluation_window_type=%s
                          AND outcome.horizon_trade_days=%s AND outcome.historical_range_policy_bundle_hash=%s
                          AND outcome.label_as_of_trade_date<=%s
                    )
                    SELECT * FROM ranked WHERE version_rank=1 ORDER BY outcome_logical_id
                    """, (subject_param, projection.value, evaluation_window_type.value,
                           horizon_trade_days, policy_bundle_hash, label_as_of_trade_date),
                )
                rows = tuple(cur.fetchall())
            conn.rollback()
        facts = tuple(self._outcome_fact_from_row(row) for row in rows)
        return self.require_aggregate_children(roster, subject_id, facts)

    def list_subject_seeds(
        self,
        *,
        request: Any,
        after_key: tuple[str, str, str] | None,
        limit: int,
    ) -> tuple[Any, ...]:
        """Return immutable candidate/episode/list/range identities for R4 planning."""

        if limit < 1:
            raise ValueError("subject seed selection requires a positive limit")
        from backend.services.advisory_historical_range.outcome_planner import (
            HistoricalRangeOutcomeSubjectSeedV1,
        )

        cursor = after_key or ("", "", "")
        subject_types = tuple(item.value for item in request.requested_subject_types)
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    WITH seeds AS (
                        SELECT day.range_run_id,
                               'CANDIDATE'::TEXT AS subject_type,
                               candidate.candidate_id AS subject_id,
                               candidate.artifact_ref AS subject_ref,
                               candidate.symbol,
                               day.decision_trade_date,
                               day.day_receipt_ref AS day_ref,
                               candidate.artifact_ref AS source_ref,
                               NULL::DATE AS intended_entry_trade_date,
                               NULL::DATE AS earliest_sell_trade_date,
                               NULL::DATE AS exit_trade_date,
                               FALSE AS episode_closed,
                               day.day_run_id AS subject_day_run_id
                          FROM app.advisory_historical_range_candidate candidate
                          JOIN app.advisory_historical_range_day_run day
                            ON day.day_run_id = candidate.day_run_id
                         WHERE candidate.membership_status = 'INCLUDED'
                        UNION ALL
                        SELECT episode.range_run_id,
                               'EPISODE'::TEXT,
                               episode.episode_id,
                               day.day_receipt_ref,
                               episode.symbol,
                               episode.enter_decision_trade_date,
                               day.day_receipt_ref,
                               enter_day.day_receipt_ref,
                               NULL::DATE,
                               NULL::DATE,
                               COALESCE(episode.exit_decision_trade_date, episode.decision_trade_date),
                               (episode.recommendation_state = 'EXITED'),
                               day.day_run_id
                          FROM (
                               SELECT DISTINCT ON (range_run_id, episode_id) *
                               FROM app.advisory_historical_range_episode_snapshot
                               ORDER BY range_run_id, episode_id, decision_trade_date DESC
                          ) episode
                          JOIN app.advisory_historical_range_day_run day
                            ON day.day_run_id = (
                                SELECT list.day_run_id
                                  FROM app.advisory_historical_range_list_version list
                                 WHERE list.list_version_id = episode.list_version_id
                            )
                          JOIN app.advisory_historical_range_day_run enter_day
                            ON enter_day.range_run_id = episode.range_run_id
                           AND enter_day.decision_trade_date = episode.enter_decision_trade_date
                        UNION ALL
                        SELECT list.range_run_id, 'LIST_MEMBER'::TEXT, item.list_item_id,
                               day.day_receipt_ref, item.symbol, day.decision_trade_date,
                               day.day_receipt_ref, day.day_receipt_ref,
                               NULL::DATE, NULL::DATE, NULL::DATE, FALSE, day.day_run_id
                        FROM app.advisory_historical_range_list_item item
                        JOIN app.advisory_historical_range_list_version list ON list.list_version_id=item.list_version_id
                        JOIN app.advisory_historical_range_day_run day ON day.day_run_id=list.day_run_id
                        WHERE item.action='HOLD' AND NOT EXISTS (
                            SELECT 1 FROM app.advisory_historical_range_candidate c
                            WHERE c.day_run_id=day.day_run_id AND c.symbol=item.symbol AND c.membership_status='INCLUDED'
                        )
                        UNION ALL
                        SELECT list.range_run_id,
                               'LIST_VERSION'::TEXT,
                               list.list_version_id,
                               day.day_receipt_ref,
                               NULL::TEXT,
                               day.decision_trade_date,
                               day.day_receipt_ref,
                               day.day_receipt_ref,
                               NULL::DATE,
                               NULL::DATE,
                               NULL::DATE,
                               FALSE,
                               day.day_run_id
                          FROM app.advisory_historical_range_list_version list
                          JOIN app.advisory_historical_range_day_run day
                            ON day.day_run_id = list.day_run_id
                        UNION ALL
                        SELECT run.range_run_id,
                               'RANGE'::TEXT,
                               run.range_run_id,
                               run.final_receipt_ref,
                               NULL::TEXT,
                               (SELECT MIN(day.decision_trade_date)
                                  FROM app.advisory_historical_range_day_run day
                                 WHERE day.range_run_id = run.range_run_id),
                               run.final_receipt_ref,
                               run.final_receipt_ref,
                               NULL::DATE,
                               NULL::DATE,
                               NULL::DATE,
                               FALSE,
                               NULL::TEXT
                          FROM app.advisory_historical_range_run run
                         WHERE run.final_receipt_ref IS NOT NULL
                    ), selected AS (
                    SELECT range_run_id, subject_type, subject_id, subject_ref, symbol,
                           decision_trade_date, intended_entry_trade_date,
                           earliest_sell_trade_date, exit_trade_date, episode_closed, subject_day_run_id,
                           jsonb_build_array(source_ref, day_ref) AS source_refs
                      FROM seeds
                     WHERE range_run_id = ANY(%s)
                       AND subject_type = ANY(%s)
                       AND (range_run_id, subject_type, subject_id) >= (%s, %s, %s)
                     ORDER BY range_run_id, subject_type, subject_id
                     LIMIT %s
                    )
                    SELECT selected.*, batch.request_payload_sha256
                      FROM selected
                      JOIN app.advisory_historical_range_run run ON run.range_run_id=selected.range_run_id
                      JOIN app.advisory_historical_range_batch batch ON batch.batch_id=run.batch_id
                     ORDER BY selected.range_run_id, selected.subject_type, selected.subject_id
                    """,
                    (
                        list(request.range_run_ids) if request.range_run_ids else self._all_requested_range_runs(conn),
                        list(subject_types),
                        *cursor,
                        limit,
                    ),
                )
                rows = tuple(dict(row) for row in cur.fetchall())
            conn.rollback()
        seeds: list[Any] = []
        for row in rows:
            source_refs = tuple(
                HistoricalRangeArtifactRefV1.model_validate(item)
                for item in (row["source_refs"] or [])
                if item is not None
            )
            source_refs = tuple(
                item
                for index, item in enumerate(source_refs)
                if item.semantic_content_hash not in {other.semantic_content_hash for other in source_refs[:index]}
            )
            if row["subject_ref"] is None:
                raise self._repository_error(
                    "R4 subject is missing an exact artifact reference",
                    subject_type=row["subject_type"],
                    subject_id=row["subject_id"],
                )
            seed = HistoricalRangeOutcomeSubjectSeedV1(
                    range_run_id=str(row["range_run_id"]),
                    subject_type=str(row["subject_type"]),
                    subject_id=str(row["subject_id"]),
                    subject_ref=HistoricalRangeArtifactRefV1.model_validate(row["subject_ref"]),
                    symbol=(str(row["symbol"]).upper() if row["symbol"] else None),
                    decision_trade_date=row["decision_trade_date"],
                    label_as_of_trade_date=request.label_as_of_trade_date,
                    source_revision_refs=source_refs,
                    intended_entry_trade_date=row["intended_entry_trade_date"],
                    earliest_sell_trade_date=row["earliest_sell_trade_date"],
                    exit_trade_date=row["exit_trade_date"],
                    episode_closed=bool(row["episode_closed"]),
                )
            seeds.append(seed)
            if seed.subject_type.value in {"CANDIDATE", "LIST_MEMBER"}:
                key = (seed.subject_type.value, seed.subject_id, seed.subject_ref)
                identity = (seed.range_run_id, str(row["request_payload_sha256"]), str(row["subject_day_run_id"]))
                with self._outcome_subject_identity_lock:
                    self._outcome_subject_identities[key] = identity
                    self._outcome_subject_identities.move_to_end(key)
                    if len(self._outcome_subject_identities) > 4096:
                        self._outcome_subject_identities.popitem(last=False)
        return tuple(seeds)

    @staticmethod
    def _all_requested_range_runs(conn: Any) -> list[str]:
        with conn.cursor() as cur:
            cur.execute("SELECT range_run_id FROM app.advisory_historical_range_run ORDER BY range_run_id")
            return [str(row[0]) for row in cur.fetchall()]

    def load_latest_summary(self, *, range_run_id: str) -> HistoricalRangeSummaryFactV1 | None:
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_summary
                    WHERE range_run_id = %s
                    ORDER BY summary_version DESC
                    LIMIT 1
                    """,
                    (range_run_id,),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._summary_fact_from_row(row) if row is not None else None

    def find_summary_by_input(
        self,
        *,
        range_run_id: str,
        summary_input_hash: str,
    ) -> HistoricalRangeSummaryFactV1 | None:
        require_sha256(summary_input_hash, field_name="summary_input_hash")
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM app.advisory_historical_range_summary
                    WHERE range_run_id = %s AND summary_input_hash = %s
                    """,
                    (range_run_id, summary_input_hash),
                )
                row = cur.fetchone()
            conn.rollback()
        return self._summary_fact_from_row(row) if row is not None else None

    def load_run_resolved_request_hash(self, *, range_run_id: str) -> str:
        _resolved_run_id, request_hash = self._get_run_artifact_identity(range_run_id)
        return request_hash

    def _get_day_artifact_identity(self, day_run_id: str) -> dict[str, Any]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT day.range_run_id, day.decision_trade_date, day.previous_day_run_id, day.ordinal,
                           run.research_program_id,
                           batch.request_payload_sha256,
                           batch.request_artifact_ref,
                           batch.list_semantics_version,
                           batch.list_semantics_hash
                    FROM app.advisory_historical_range_day_run AS day
                    JOIN app.advisory_historical_range_run AS run
                      ON run.range_run_id = day.range_run_id
                    JOIN app.advisory_historical_range_batch AS batch
                      ON batch.batch_id = run.batch_id
                    WHERE day.day_run_id = %s
                    """,
                    (day_run_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("day run does not exist", day_run_id=day_run_id)
        if row["request_payload_sha256"] is None or row["request_artifact_ref"] is None:
            raise self._repository_error("day run belongs to an unsealed batch", day_run_id=day_run_id)
        return dict(row)

    def _get_run_artifact_identity(self, range_run_id: str) -> tuple[str, str]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT run.range_run_id, batch.request_payload_sha256
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_batch AS batch
                      ON batch.batch_id = run.batch_id
                    WHERE run.range_run_id = %s
                    """,
                    (range_run_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("range run does not exist", range_run_id=range_run_id)
        return str(row["range_run_id"]), str(row["request_payload_sha256"])

    def _get_operation_artifact_identity(self, operation_id: str) -> str:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT batch.request_payload_sha256
                    FROM app.advisory_historical_range_operation AS operation
                    JOIN app.advisory_historical_range_batch AS batch
                      ON batch.batch_id = operation.batch_id
                    WHERE operation.operation_id = %s
                    """,
                    (operation_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("operation does not exist", operation_id=operation_id)
        return str(row["request_payload_sha256"])

    def _get_operation_type(self, operation_id: str) -> HistoricalRangeOperationType:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT operation_type FROM app.advisory_historical_range_operation WHERE operation_id = %s",
                    (operation_id,),
                )
                row = cur.fetchone()
        if row is None:
            raise self._repository_error("operation does not exist", operation_id=operation_id)
        return HistoricalRangeOperationType(str(row["operation_type"]))

    _OUTCOME_SUBJECT_RELATIONS = {
        "CANDIDATE": (
            "app.advisory_historical_range_candidate AS subject "
            "JOIN app.advisory_historical_range_day_run AS day ON day.day_run_id = subject.day_run_id",
            "subject.candidate_id",
            "day.range_run_id",
            "day.day_run_id",
            "subject.artifact_ref",
        ),
        "EPISODE": (
            "app.advisory_historical_range_episode_snapshot AS subject "
            "JOIN app.advisory_historical_range_list_version AS list ON list.list_version_id = subject.list_version_id "
            "JOIN app.advisory_historical_range_day_run AS day ON day.day_run_id = list.day_run_id",
            "subject.episode_id",
            "day.range_run_id",
            "day.day_run_id",
            "day.day_receipt_ref",
        ),
        "LIST_MEMBER": (
            "app.advisory_historical_range_list_item AS subject "
            "JOIN app.advisory_historical_range_list_version AS list ON list.list_version_id=subject.list_version_id "
            "JOIN app.advisory_historical_range_day_run AS day ON day.day_run_id=list.day_run_id "
            "AND subject.action='HOLD' "
            "AND NOT EXISTS (SELECT 1 FROM app.advisory_historical_range_candidate c "
            "WHERE c.day_run_id=day.day_run_id AND c.symbol=subject.symbol AND c.membership_status='INCLUDED')",
            "subject.list_item_id", "day.range_run_id", "day.day_run_id", "day.day_receipt_ref",
        ),
        "LIST_VERSION": (
            "app.advisory_historical_range_list_version AS subject "
            "JOIN app.advisory_historical_range_day_run AS day ON day.day_run_id = subject.day_run_id",
            "subject.list_version_id",
            "day.range_run_id",
            "day.day_run_id",
            "day.day_receipt_ref",
        ),
        "RANGE": (
            "app.advisory_historical_range_run AS subject",
            "subject.range_run_id",
            "subject.range_run_id",
            "NULL::TEXT",
            "subject.final_receipt_ref",
        ),
    }

    def _preload_outcome_subject_identities(self, facts: Sequence[HistoricalRangeOutcomeFactV1]) -> dict:
        keys = tuple(dict.fromkeys(
            (fact.subject_type.value, fact.subject_id, fact.validated_artifact.subject_ref)
            for fact in facts
        ))
        with self._outcome_subject_identity_lock:
            snapshot = {key: self._outcome_subject_identities[key] for key in keys
                        if key in self._outcome_subject_identities}
        missing = tuple(key for key in keys if key not in snapshot)
        if not missing:
            return snapshot
        queries = []
        for subject_type, relation in self._OUTCOME_SUBJECT_RELATIONS.items():
            from_sql, key_sql, range_sql, day_sql, ref_sql = relation
            queries.append(f"""
                SELECT requested.ordinality, {range_sql} AS range_run_id, {day_sql} AS day_run_id,
                       batch.request_payload_sha256
                FROM {from_sql}
                JOIN requested ON requested.subject_type='{subject_type}'
                  AND requested.subject_id={key_sql} AND requested.subject_ref::jsonb={ref_sql}
                JOIN app.advisory_historical_range_run AS run ON run.range_run_id={range_sql}
                JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id=run.batch_id
            """)
        subject_types, subject_ids, refs = zip(*missing, strict=True)
        with self._conn_factory() as conn:
            conn.set_session(readonly=True, autocommit=False)
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("""
                    WITH requested AS (
                        SELECT * FROM UNNEST(%s::text[], %s::text[], %s::text[]) WITH ORDINALITY
                            AS keys(subject_type, subject_id, subject_ref, ordinality)
                    )
                """ + " UNION ALL ".join(queries), (
                    list(subject_types), list(subject_ids),
                    [canonical_json_text(ref.model_dump(mode="json")) for ref in refs],
                ))
                rows = cur.fetchall()
            conn.rollback()
        by_ordinal = {}
        for row in rows:
            index = int(row["ordinality"]) - 1
            if index in by_ordinal:
                raise self._repository_error(
                    "outcome subject exact ref is unavailable or ambiguous",
                    subject_type=missing[index][0], subject_id=missing[index][1],
                )
            by_ordinal[index] = (
                str(row["range_run_id"]), str(row["request_payload_sha256"]),
                str(row["day_run_id"]) if row["day_run_id"] is not None else None,
            )
        for index, key in enumerate(missing):
            if index not in by_ordinal:
                raise self._repository_error(
                    "outcome subject exact ref is unavailable or ambiguous",
                    subject_type=key[0], subject_id=key[1],
                )
        with self._outcome_subject_identity_lock:
            self._outcome_subject_identities.update((key, by_ordinal[index]) for index, key in enumerate(missing))
            while len(self._outcome_subject_identities) > 4096:
                self._outcome_subject_identities.popitem(last=False)
        # Subsequent candidate prefetch can evict the shared LRU while this
        # slice is being validated. Retain its exact subject identities locally.
        snapshot.update((key, by_ordinal[index]) for index, key in enumerate(missing))
        return snapshot

    def _get_outcome_subject_identity(
        self,
        *,
        subject_type: str,
        subject_id: str,
        subject_ref: HistoricalRangeArtifactRefV1,
    ) -> tuple[str, str, str | None]:
        cache_key = (subject_type, subject_id, subject_ref)
        with self._outcome_subject_identity_lock:
            cached = self._outcome_subject_identities.get(cache_key)
            if cached is not None:
                self._outcome_subject_identities.move_to_end(cache_key)
                return cached
        relation = self._OUTCOME_SUBJECT_RELATIONS.get(subject_type)
        if relation is None:
            raise ValueError("unsupported outcome subject_type")
        from_sql, key_sql, range_sql, day_sql, ref_sql = relation
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT {range_sql} AS range_run_id, {day_sql} AS day_run_id,
                           batch.request_payload_sha256
                    FROM {from_sql}
                    JOIN app.advisory_historical_range_run AS run
                      ON run.range_run_id = {range_sql}
                    JOIN app.advisory_historical_range_batch AS batch
                      ON batch.batch_id = run.batch_id
                    WHERE {key_sql} = %s
                      AND {ref_sql} = %s
                    """,
                    (
                        subject_id,
                        psycopg2.extras.Json(subject_ref.model_dump(mode="json")),
                    ),
                )
                rows = tuple(cur.fetchall())
        if len(rows) != 1:
            raise self._repository_error(
                "outcome subject exact ref is unavailable or ambiguous",
                subject_type=subject_type,
                subject_id=subject_id,
            )
        row = rows[0]
        result = (
            str(row["range_run_id"]),
            str(row["request_payload_sha256"]),
            (str(row["day_run_id"]) if row["day_run_id"] is not None else None),
        )
        with self._outcome_subject_identity_lock:
            self._outcome_subject_identities[cache_key] = result
            if len(self._outcome_subject_identities) > 4096:
                self._outcome_subject_identities.popitem(last=False)
        return result

    def _validate_day_attempt_artifacts(
        self,
        *,
        attempt: HistoricalRangeDayAttemptV1,
        range_run_id: str,
        resolved_request_hash: str,
    ) -> None:
        day_identity = self._get_day_artifact_identity(attempt.day_run_id)
        request_ref = HistoricalRangeArtifactRefV1.model_validate(day_identity["request_artifact_ref"])
        if attempt.candidate_artifact_ref is not None:
            self._load_artifact(
                attempt.candidate_artifact_ref,
                expected_kind=HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=attempt.day_run_id,
            )
        if attempt.attempt_receipt_ref is not None:
            receipt_header = self._artifact_store.load(attempt.attempt_receipt_ref)
            envelope = self._load_artifact(
                attempt.attempt_receipt_ref,
                expected_kind=HistoricalRangeArtifactKind.DAY_RECEIPT,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=attempt.day_run_id,
                allow_direct_predecessor_day_run_id=(
                    str(day_identity["previous_day_run_id"])
                    if day_identity.get("previous_day_run_id") is not None
                    else None
                ),
                validate_recursive_upstream=receipt_header.payload_schema_version
                not in {
                    DAY_ATTEMPT_RECEIPT_PAYLOAD_SCHEMA_VERSION,
                    DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2,
                },
            )
            if envelope.payload_schema_version == DAY_ATTEMPT_RECEIPT_PAYLOAD_SCHEMA_VERSION:
                receipt = HistoricalRangeDayAttemptReceiptPayloadV1.model_validate(envelope.payload)
                if (
                    receipt.day_run_id != attempt.day_run_id
                    or receipt.attempt_no != attempt.attempt_no
                    or receipt.fencing_token != attempt.fencing_token
                    or receipt.worker_id != attempt.worker_id
                    or receipt.lease_token_hash != sha256(attempt.lease_token.encode("utf-8")).hexdigest()
                    or receipt.status != attempt.status
                    or receipt.attempt_input_hash != attempt.input_hash
                    or receipt.candidate_artifact_ref != attempt.candidate_artifact_ref
                    or receipt.reason_codes != attempt.reason_codes
                    or canonicalize(receipt.sanitized_error) != canonicalize(attempt.error_json)
                ):
                    raise ValueError("typed day failure receipt differs from its attempt row")
                expected_upstream = (
                    (request_ref,)
                    + ((attempt.candidate_artifact_ref,) if attempt.candidate_artifact_ref is not None else ())
                    + ((receipt.decision_mark_set_ref,) if receipt.decision_mark_set_ref is not None else ())
                    + ((receipt.previous_day_receipt_ref,) if receipt.previous_day_receipt_ref is not None else ())
                )
                self._require_exact_upstream_refs(envelope=envelope, expected_refs=expected_upstream)
            elif envelope.payload_schema_version == DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2:
                receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(envelope.payload)
                if (
                    receipt.day_run_id != attempt.day_run_id
                    or receipt.terminal_status != attempt.status
                    or receipt.day_input_hash != attempt.input_hash
                    or receipt.candidate_artifact_ref != attempt.candidate_artifact_ref
                    or attempt.result_hash != attempt.attempt_receipt_ref.semantic_content_hash
                ):
                    raise ValueError("typed R3 successful day receipt differs from its attempt row")
                self._require_exact_upstream_refs(
                    envelope=envelope,
                    expected_refs=(receipt.candidate_artifact_ref, receipt.decision_mark_set_ref)
                    + ((receipt.previous_day_receipt_ref,) if receipt.previous_day_receipt_ref is not None else ()),
                )
            elif attempt.candidate_artifact_ref is not None:
                # Retained R1 receipt compatibility; R3 paths must use one of
                # the typed receipt schemas above.
                self._require_exact_upstream_refs(
                    envelope=envelope,
                    expected_refs=(attempt.candidate_artifact_ref,),
                )

    def _validate_operation_attempt_artifacts(
        self,
        *,
        attempt: HistoricalRangeOperationAttemptV1,
        resolved_request_hash: str,
        operation_type: HistoricalRangeOperationType | None = None,
    ) -> None:
        if attempt.attempt_receipt_ref is not None:
            operation_type = operation_type or self._get_operation_type(attempt.operation_id)
            expected_kind = self._operation_receipt_kind(operation_type)
            if attempt.attempt_receipt_ref.artifact_kind is not expected_kind:
                raise ValueError("operation attempt receipt kind differs from operation type")
            envelope = self._load_artifact(
                attempt.attempt_receipt_ref,
                expected_kind=expected_kind,
                resolved_request_hash=resolved_request_hash,
            )
            if operation_type in {
                HistoricalRangeOperationType.REFRESH_OUTCOMES,
                HistoricalRangeOperationType.REFRESH_OUTCOMES_RUN,
            }:
                receipt = parse_refresh_receipt(envelope.payload)
                if (
                    receipt.operation_id != attempt.operation_id
                    or receipt.request_hash != attempt.input_hash
                    or receipt.status != attempt.status
                    or canonicalize(receipt.stable_keyset_cursor) != canonicalize(attempt.result_cursor_json)
                    or receipt.reason_codes != attempt.reason_codes
                    or attempt.result_hash != attempt.attempt_receipt_ref.semantic_content_hash
                ):
                    raise ValueError("outcome refresh receipt differs from its durable attempt")
                self._require_exact_upstream_refs(
                    envelope=envelope,
                    expected_refs=receipt_upstream_refs(receipt),
                )
                verified = getattr(self._artifact_store, "verified_typed_root", None)
                remember = getattr(self._artifact_store, "remember_typed_root", None)
                bundle_stamps = {}
                verify_set = getattr(self._artifact_store, "verify_committed_reference_set", None)
                complete_set = (isinstance(receipt, HistoricalRangeOutcomeRefreshReceiptV2)
                                and verify_set is not None and verify_set(
                                    receipt.bundle_refs, receipt.outcome_set_merkle_sha256,
                                    count=receipt.processed_count, resolved_request_hash=resolved_request_hash,
                                ))
                for outcome_ref in (() if complete_set else iter_outcome_refs(self._artifact_store, receipt)):
                    if verified is not None and verified(
                        outcome_ref, resolved_request_hash=resolved_request_hash, bundle_stamps=bundle_stamps,
                    ):
                        continue
                    outcome_envelope = self._artifact_store.load_readonly(outcome_ref)
                    outcome = HistoricalRangeOutcomeArtifactV2.model_validate(outcome_envelope.payload)
                    if outcome_envelope.resolved_request_hash != resolved_request_hash:
                        raise ValueError("outcome receipt contains another request's artifact")
                    if isinstance(receipt, HistoricalRangeOutcomeRefreshReceiptV2):
                        self._load_upstream_closure(
                            envelope=outcome_envelope, resolved_request_hash=resolved_request_hash,
                            range_run_id=outcome_envelope.range_run_id, day_run_id=None,
                            visited={outcome_ref.semantic_content_hash},
                        )
                    self._require_exact_upstream_refs(
                        envelope=outcome_envelope,
                        expected_refs=outcome.direct_upstream_refs,
                    )
                    if remember is not None:
                        remember(outcome_ref, outcome_envelope)
                for summary_ref in receipt.summary_refs:
                    if verified is not None and verified(summary_ref, resolved_request_hash=resolved_request_hash):
                        continue
                    summary_envelope = self._artifact_store.load_readonly(summary_ref)
                    summary = parse_summary_artifact(summary_envelope.payload)
                    if summary_envelope.resolved_request_hash != resolved_request_hash:
                        raise ValueError("outcome receipt summary differs from its request")
                    self._require_exact_upstream_refs(
                        envelope=summary_envelope, expected_refs=summary_upstream_refs(summary),
                    )
                    if isinstance(summary, HistoricalRangeSummaryArtifactV3):
                        self._validate_compact_summary_outcomes(summary, resolved_request_hash)
                    if remember is not None:
                        remember(summary_ref, summary_envelope)
                self._assert_upstream_snapshot_unchanged()
            elif operation_type is HistoricalRangeOperationType.BUILD_DATASET_BRIDGE or (
                operation_type is HistoricalRangeOperationType.BUILD_DATASET_BRIDGE_RUN
            ):
                receipt = HistoricalRangeDatasetBridgeReceiptV1.model_validate(envelope.payload)
                expected_status = {
                    HistoricalRangeBridgeResultStatus.SEALED: (HistoricalRangeOperationStatus.COMPLETED.value),
                    HistoricalRangeBridgeResultStatus.VALID_EMPTY: (HistoricalRangeOperationStatus.COMPLETED.value),
                    HistoricalRangeBridgeResultStatus.RETRYABLE_FAILED: (
                        HistoricalRangeOperationStatus.RETRYABLE_FAILED.value
                    ),
                    HistoricalRangeBridgeResultStatus.FAILED: (HistoricalRangeOperationStatus.FAILED.value),
                }[receipt.result_status]
                if (
                    receipt.operation_id != attempt.operation_id
                    or receipt.request_hash != attempt.input_hash
                    or expected_status != attempt.status
                    or receipt.reason_codes != attempt.reason_codes
                    or attempt.result_hash != attempt.attempt_receipt_ref.semantic_content_hash
                ):
                    raise ValueError("dataset bridge receipt differs from its durable attempt")
                self._require_exact_upstream_refs(
                    envelope=envelope,
                    expected_refs=(receipt.bridge_artifact_ref,),
                )
                from backend.services.advisory_historical_range.dataset_bridge import (
                    HistoricalRangeDatasetBridgeArtifactV1,
                )

                bridge_envelope = self._artifact_store.load(receipt.bridge_artifact_ref)
                bridge = HistoricalRangeDatasetBridgeArtifactV1.model_validate(bridge_envelope.payload)
                expected_bridge_upstream = tuple(
                    (
                        *bridge.request.successful_day_refs,
                        *bridge.request.candidate_refs,
                        *bridge.request.outcome_refs,
                        *bridge.request.summary_refs,
                        *bridge.request.policy_bundle_refs,
                    )
                )
                if (
                    bridge.operation_id != receipt.operation_id
                    or bridge.request_hash != receipt.request_hash
                    or bridge.result_status is not receipt.result_status
                    or len(bridge.observations) != receipt.observation_count
                    or len(bridge.labels) != receipt.label_count
                    or len(bridge.observations) != receipt.canonical_signal_count
                    or sum(len(item.lineage_variants) for item in bridge.observations) != receipt.range_lineage_count
                    or bridge.selector_policy_hash != receipt.retrospective_selector_policy_hash
                    or bridge.build_id != receipt.dataset_build_id
                    or bridge.sealed_snapshot_id != receipt.sealed_snapshot_id
                ):
                    raise ValueError("dataset bridge artifact differs from its typed receipt")
                self._require_exact_upstream_refs(
                    envelope=bridge_envelope,
                    expected_refs=expected_bridge_upstream,
                )

    def _validate_operation_result_artifact(
        self,
        *,
        ref: HistoricalRangeArtifactRefV1,
        resolved_request_hash: str,
        operation_type: HistoricalRangeOperationType,
    ) -> None:
        self._assert_upstream_snapshot_unchanged()
        if ref.artifact_kind is not self._operation_receipt_kind(operation_type):
            raise ValueError("operation result receipt kind differs from operation type")
        envelope = self._artifact_store.load_readonly(ref)
        if envelope.resolved_request_hash != resolved_request_hash or envelope.day_run_id is not None:
            raise ValueError("operation result artifact differs from the batch operation identity")
        self._load_upstream_closure(
            envelope=envelope,
            resolved_request_hash=resolved_request_hash,
            range_run_id=envelope.range_run_id,
            day_run_id=None,
            visited={ref.semantic_content_hash},
        )
        self._assert_upstream_snapshot_unchanged()

    @staticmethod
    def _operation_receipt_kind(operation_type: HistoricalRangeOperationType) -> HistoricalRangeArtifactKind:
        if operation_type in {HistoricalRangeOperationType.RESUME, HistoricalRangeOperationType.CANCEL}:
            return HistoricalRangeArtifactKind.RANGE_RECEIPT
        if operation_type in {
            HistoricalRangeOperationType.REFRESH_OUTCOMES,
            HistoricalRangeOperationType.REFRESH_OUTCOMES_RUN,
        }:
            return HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT
        if operation_type in {
            HistoricalRangeOperationType.BUILD_DATASET_BRIDGE,
            HistoricalRangeOperationType.BUILD_DATASET_BRIDGE_RUN,
        }:
            return HistoricalRangeArtifactKind.DATASET_BRIDGE_RECEIPT
        if operation_type is HistoricalRangeOperationType.CREATE:
            return HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN
        if operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG:
            return HistoricalRangeArtifactKind.SOURCE_CATALOG_CHECKPOINT
        raise ValueError(f"unsupported operation type {operation_type.value}")

    def _insert_day_attempt(self, *, cur: Any, attempt: HistoricalRangeDayAttemptV1) -> bool:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_day_attempt (
                attempt_id, day_run_id, attempt_no, worker_id, lease_token,
                fencing_token, status, input_hash, result_hash,
                candidate_artifact_ref, candidate_artifact_hash,
                attempt_receipt_ref, attempt_receipt_hash,
                reason_codes_json, error_json, started_at, finished_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """,
            (
                attempt.attempt_id,
                attempt.day_run_id,
                attempt.attempt_no,
                attempt.worker_id,
                attempt.lease_token,
                attempt.fencing_token,
                attempt.status,
                attempt.input_hash,
                attempt.result_hash,
                psycopg2.extras.Json(attempt.candidate_artifact_ref.model_dump(mode="json"))
                if attempt.candidate_artifact_ref is not None
                else None,
                attempt.candidate_artifact_ref.semantic_content_hash
                if attempt.candidate_artifact_ref is not None
                else None,
                psycopg2.extras.Json(attempt.attempt_receipt_ref.model_dump(mode="json"))
                if attempt.attempt_receipt_ref is not None
                else None,
                attempt.attempt_receipt_ref.semantic_content_hash if attempt.attempt_receipt_ref is not None else None,
                psycopg2.extras.Json(list(attempt.reason_codes)),
                psycopg2.extras.Json(attempt.error_json) if attempt.error_json is not None else None,
                attempt.started_at,
                attempt.finished_at,
            ),
        )
        inserted = cur.rowcount == 1
        cur.execute(
            """
            SELECT attempt_id, day_run_id, attempt_no, worker_id, lease_token,
                   fencing_token, status, input_hash, result_hash,
                   candidate_artifact_ref, candidate_artifact_hash,
                   attempt_receipt_ref, attempt_receipt_hash,
                   reason_codes_json, error_json, started_at, finished_at
            FROM app.advisory_historical_range_day_attempt
            WHERE day_run_id = %s AND attempt_no = %s
            """,
            (attempt.day_run_id, attempt.attempt_no),
        )
        row = cur.fetchone()
        if row is None or self._canonical_row(dict(row)) != self._canonical_attempt(attempt):
            raise self._repository_error(
                "day attempt exact retry payload conflict",
                day_run_id=attempt.day_run_id,
                attempt_no=attempt.attempt_no,
            )
        return not inserted

    def _insert_operation_attempt(self, *, cur: Any, attempt: HistoricalRangeOperationAttemptV1) -> bool:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_operation_attempt (
                attempt_id, operation_id, attempt_no, worker_id, lease_token,
                fencing_token, status, input_cursor_json, result_cursor_json,
                input_hash, result_hash, attempt_receipt_ref,
                attempt_receipt_hash, reason_codes_json, error_json,
                started_at, finished_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """,
            (
                attempt.attempt_id,
                attempt.operation_id,
                attempt.attempt_no,
                attempt.worker_id,
                attempt.lease_token,
                attempt.fencing_token,
                attempt.status,
                psycopg2.extras.Json(attempt.input_cursor_json) if attempt.input_cursor_json is not None else None,
                psycopg2.extras.Json(attempt.result_cursor_json) if attempt.result_cursor_json is not None else None,
                attempt.input_hash,
                attempt.result_hash,
                psycopg2.extras.Json(attempt.attempt_receipt_ref.model_dump(mode="json"))
                if attempt.attempt_receipt_ref is not None
                else None,
                attempt.attempt_receipt_ref.semantic_content_hash if attempt.attempt_receipt_ref is not None else None,
                psycopg2.extras.Json(list(attempt.reason_codes)),
                psycopg2.extras.Json(attempt.error_json) if attempt.error_json is not None else None,
                attempt.started_at,
                attempt.finished_at,
            ),
        )
        inserted = cur.rowcount == 1
        cur.execute(
            """
            SELECT attempt_id, operation_id, attempt_no, worker_id,
                   lease_token, fencing_token, status, input_cursor_json,
                   result_cursor_json, input_hash, result_hash,
                   attempt_receipt_ref, attempt_receipt_hash,
                   reason_codes_json, error_json, started_at, finished_at
            FROM app.advisory_historical_range_operation_attempt
            WHERE operation_id = %s AND attempt_no = %s
            """,
            (attempt.operation_id, attempt.attempt_no),
        )
        row = cur.fetchone()
        if row is None or self._canonical_row(dict(row)) != self._canonical_operation_attempt(attempt):
            raise self._repository_error(
                "operation attempt exact retry payload conflict",
                operation_id=attempt.operation_id,
                attempt_no=attempt.attempt_no,
            )
        return not inserted

    @staticmethod
    def _require_expired_day_attempt(*, current: dict[str, Any], attempt: HistoricalRangeDayAttemptV1 | None) -> None:
        if (
            attempt is None
            or attempt.day_run_id != current["day_run_id"]
            or attempt.attempt_no != int(current["attempt_no"])
            or attempt.fencing_token != int(current["current_fencing_token"] or 0)
            or attempt.worker_id != current.get("worker_id")
            or attempt.lease_token != current.get("lease_token")
            or attempt.status != HistoricalRangeDayStatus.RETRYABLE_FAILED.value
        ):
            raise ValueError("day takeover requires the expired attempt's RETRYABLE_FAILED receipt")

    @staticmethod
    def _require_final_day_attempt(
        *,
        current: dict[str, Any],
        target_status: HistoricalRangeDayStatus,
        attempt_no: int,
        fencing_token: int | None,
        attempt: HistoricalRangeDayAttemptV1 | None,
    ) -> None:
        expected_fencing = int(current["current_fencing_token"] or fencing_token or 0)
        if (
            attempt is None
            or attempt.day_run_id != current["day_run_id"]
            or attempt.attempt_no != attempt_no
            or attempt.fencing_token != expected_fencing
            or attempt.status != target_status.value
            or (
                str(current["status"]) == HistoricalRangeDayStatus.RUNNING.value
                and (attempt.worker_id != current.get("worker_id") or attempt.lease_token != current.get("lease_token"))
            )
        ):
            raise ValueError("day transition requires the exact final attempt receipt")

    @staticmethod
    def _require_expired_operation_attempt(
        *,
        current: dict[str, Any],
        attempt: HistoricalRangeOperationAttemptV1 | None,
    ) -> None:
        if (
            attempt is None
            or attempt.operation_id != current["operation_id"]
            or attempt.attempt_no != int(current["attempt_no"])
            or attempt.fencing_token != int(current["fencing_token"] or 0)
            or attempt.worker_id != current["worker_id"]
            or attempt.lease_token != current["lease_token"]
            or attempt.status != HistoricalRangeOperationStatus.RETRYABLE_FAILED.value
        ):
            raise ValueError("operation takeover requires the expired attempt's RETRYABLE_FAILED receipt")

    @staticmethod
    def _require_final_operation_attempt(
        *,
        current: dict[str, Any],
        target_status: HistoricalRangeOperationStatus,
        attempt_no: int,
        fencing_token: int | None,
        attempt: HistoricalRangeOperationAttemptV1 | None,
    ) -> None:
        if (
            attempt is None
            or attempt.operation_id != current["operation_id"]
            or attempt.attempt_no != attempt_no
            or attempt.fencing_token != int(current["fencing_token"] or fencing_token or 0)
            or attempt.worker_id != current["worker_id"]
            or attempt.lease_token != current["lease_token"]
            or attempt.status != target_status.value
        ):
            raise ValueError("operation transition requires the exact final attempt receipt")

    @staticmethod
    def _run_aggregate(*, cur: Any, range_run_id: str) -> dict[str, int]:
        cur.execute(
            """
            SELECT COUNT(*)::INTEGER AS materialized_day_count,
                   COUNT(*) FILTER (WHERE status IN ('COMPLETE', 'VALID_NO_CANDIDATE'))::INTEGER AS completed_day_count,
                   COUNT(*) FILTER (WHERE status = 'FAILED')::INTEGER AS failed_day_count,
                   COUNT(*) FILTER (WHERE status = 'WAITING_INPUT')::INTEGER AS waiting_day_count,
                   COUNT(*) FILTER (WHERE status = 'RETRYABLE_FAILED')::INTEGER AS retryable_day_count,
                   COUNT(*) FILTER (
                       WHERE status IN ('PENDING', 'WAITING_PREVIOUS_DAY', 'RUNNING', 'WAITING_INPUT', 'RETRYABLE_FAILED')
                   )::INTEGER AS nonterminal_day_count,
                   COUNT(*) FILTER (
                       WHERE status IN ('RUNNING', 'WAITING_INPUT', 'RETRYABLE_FAILED')
                   )::INTEGER AS active_nonterminal_day_count
            FROM app.advisory_historical_range_day_run
            WHERE range_run_id = %s
            """,
            (range_run_id,),
        )
        return {key: int(value or 0) for key, value in dict(cur.fetchone()).items()}

    @staticmethod
    def _batch_aggregate(*, cur: Any, batch_id: str) -> dict[str, int]:
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE day.status IN ('COMPLETE', 'VALID_NO_CANDIDATE'))::BIGINT
                    AS successful_day_count,
                COUNT(*) FILTER (WHERE day.status = 'FAILED')::BIGINT AS terminal_failed_day_count,
                COUNT(DISTINCT run.range_run_id) FILTER (WHERE run.status = 'COMPLETED')::INTEGER
                    AS completed_program_count,
                COUNT(DISTINCT run.range_run_id) FILTER (WHERE run.status = 'FAILED')::INTEGER
                    AS failed_program_count,
                COUNT(DISTINCT run.range_run_id) FILTER (WHERE run.status = 'WAITING_INPUT')::INTEGER
                    AS waiting_program_count,
                COUNT(DISTINCT run.range_run_id) FILTER (WHERE run.status = 'RETRYABLE_FAILED')::INTEGER
                    AS retryable_program_count,
                COUNT(DISTINCT run.range_run_id) FILTER (WHERE run.status = 'PARTIAL')::INTEGER
                    AS partial_program_count,
                COUNT(DISTINCT run.range_run_id) FILTER (
                    WHERE run.status IN ('QUEUED', 'RUNNING', 'WAITING_INPUT', 'RETRYABLE_FAILED')
                       OR (run.status = 'PARTIAL' AND run.finished_at IS NULL)
                )::INTEGER AS recoverable_program_count
            FROM app.advisory_historical_range_run AS run
            LEFT JOIN app.advisory_historical_range_day_run AS day
              ON day.range_run_id = run.range_run_id
            WHERE run.batch_id = %s
            """,
            (batch_id,),
        )
        return {key: int(value or 0) for key, value in dict(cur.fetchone()).items()}

    def _sync_run_aggregate(
        self,
        *,
        cur: Any,
        range_run_id: str,
        first_list_hash: str | None = None,
        latest_list_hash: str | None = None,
    ) -> None:
        aggregate = self._run_aggregate(cur=cur, range_run_id=range_run_id)
        cur.execute(
            """
            UPDATE app.advisory_historical_range_run
            SET materialized_day_count = %s,
                day_plan_cursor_ordinal = %s,
                completed_day_count = %s,
                failed_day_count = %s,
                waiting_day_count = %s,
                retryable_day_count = %s,
                first_list_hash = COALESCE(first_list_hash, %s),
                latest_list_hash = COALESCE(%s, latest_list_hash),
                row_version = row_version + 1
            WHERE range_run_id = %s
              AND (
                  materialized_day_count, day_plan_cursor_ordinal,
                  completed_day_count, failed_day_count,
                  waiting_day_count, retryable_day_count,
                  first_list_hash, latest_list_hash
              ) IS DISTINCT FROM (
                  %s, %s, %s, %s, %s, %s,
                  COALESCE(first_list_hash, %s), COALESCE(%s, latest_list_hash)
              )
            """,
            (
                aggregate["materialized_day_count"],
                aggregate["materialized_day_count"],
                aggregate["completed_day_count"],
                aggregate["failed_day_count"],
                aggregate["waiting_day_count"],
                aggregate["retryable_day_count"],
                first_list_hash,
                latest_list_hash,
                range_run_id,
                aggregate["materialized_day_count"],
                aggregate["materialized_day_count"],
                aggregate["completed_day_count"],
                aggregate["failed_day_count"],
                aggregate["waiting_day_count"],
                aggregate["retryable_day_count"],
                first_list_hash,
                latest_list_hash,
            ),
        )

    def _sync_batch_aggregate(self, *, cur: Any, batch_id: str) -> None:
        # Serialize aggregate refreshes for runs in the same batch. Without
        # this lock, another run can commit between the aggregate SELECT and
        # UPDATE, so the batch trigger observes a newer child snapshot than
        # the values being written.
        cur.execute(
            "SELECT batch_id FROM app.advisory_historical_range_batch WHERE batch_id = %s FOR UPDATE",
            (batch_id,),
        )
        if cur.fetchone() is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "historical-range batch does not exist",
                context={"batch_id": batch_id},
            )
        aggregate = self._batch_aggregate(cur=cur, batch_id=batch_id)
        cur.execute(
            """
            UPDATE app.advisory_historical_range_batch
            SET successful_day_count = %s,
                terminal_failed_day_count = %s,
                completed_program_count = %s,
                failed_program_count = %s,
                waiting_program_count = %s,
                retryable_program_count = %s,
                partial_program_count = %s,
                recoverable_program_count = %s,
                row_version = row_version + 1
            WHERE batch_id = %s
              AND (
                  successful_day_count, terminal_failed_day_count,
                  completed_program_count, failed_program_count,
                  waiting_program_count, retryable_program_count,
                  partial_program_count, recoverable_program_count
              ) IS DISTINCT FROM (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                aggregate["successful_day_count"],
                aggregate["terminal_failed_day_count"],
                aggregate["completed_program_count"],
                aggregate["failed_program_count"],
                aggregate["waiting_program_count"],
                aggregate["retryable_program_count"],
                aggregate["partial_program_count"],
                aggregate["recoverable_program_count"],
                batch_id,
                aggregate["successful_day_count"],
                aggregate["terminal_failed_day_count"],
                aggregate["completed_program_count"],
                aggregate["failed_program_count"],
                aggregate["waiting_program_count"],
                aggregate["retryable_program_count"],
                aggregate["partial_program_count"],
                aggregate["recoverable_program_count"],
            ),
        )

    @staticmethod
    def _batch_id_for_run(*, cur: Any, range_run_id: str) -> str:
        cur.execute(
            "SELECT batch_id FROM app.advisory_historical_range_run WHERE range_run_id = %s",
            (range_run_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "range run does not exist",
                context={"range_run_id": range_run_id},
            )
        return str(row["batch_id"])

    def _assert_persisted_day_commit_matches(
        self,
        *,
        cur: Any,
        day_run_id: str,
        candidate_artifact_ref: HistoricalRangeArtifactRefV1,
        list_version: HistoricalRangeListVersionFactV1,
        candidates: Sequence[HistoricalRangeCandidateFactV1],
        items: Sequence[HistoricalRangeListItemFactV1],
        episodes: Sequence[HistoricalRangeEpisodeSnapshotFactV1],
        attempt: HistoricalRangeDayAttemptV1,
    ) -> None:
        cur.execute(
            """
            SELECT list_version_id, day_run_id, range_run_id, list_content_hash
            FROM app.advisory_historical_range_list_version
            WHERE list_version_id = %s
            """,
            (list_version.list_version_id,),
        )
        persisted_list = cur.fetchone()
        if persisted_list is None or canonicalize(dict(persisted_list)) != canonicalize(
            {
                "list_version_id": list_version.list_version_id,
                "day_run_id": list_version.day_run_id,
                "range_run_id": list_version.range_run_id,
                "list_content_hash": list_version.list_content_hash,
            }
        ):
            raise self._repository_error("successful day list readback conflict", day_run_id=day_run_id)
        cur.execute(
            """
            SELECT candidate_id, symbol, candidate_content_hash, artifact_ref, artifact_hash
            FROM app.advisory_historical_range_candidate
            WHERE day_run_id = %s
            ORDER BY symbol, candidate_id
            """,
            (day_run_id,),
        )
        expected_candidates = [
            {
                "candidate_id": item.candidate_id,
                "symbol": item.symbol,
                "candidate_content_hash": item.candidate_content_hash,
                "artifact_ref": candidate_artifact_ref.model_dump(mode="json"),
                "artifact_hash": candidate_artifact_ref.semantic_content_hash,
            }
            for item in sorted(candidates, key=lambda item: (item.symbol, item.candidate_id))
        ]
        if canonicalize([dict(row) for row in cur.fetchall()]) != canonicalize(expected_candidates):
            raise self._repository_error("successful day candidate readback conflict", day_run_id=day_run_id)
        cur.execute(
            """
            SELECT list_item_id, symbol, evidence_hash
            FROM app.advisory_historical_range_list_item
            WHERE list_version_id = %s
            ORDER BY symbol, list_item_id
            """,
            (list_version.list_version_id,),
        )
        expected_items = [
            {"list_item_id": item.list_item_id, "symbol": item.symbol, "evidence_hash": item.evidence_hash}
            for item in sorted(items, key=lambda item: (item.symbol, item.list_item_id))
        ]
        if canonicalize([dict(row) for row in cur.fetchall()]) != canonicalize(expected_items):
            raise self._repository_error("successful day list item readback conflict", day_run_id=day_run_id)
        cur.execute(
            """
            SELECT episode_snapshot_id, symbol, evidence_hash
            FROM app.advisory_historical_range_episode_snapshot
            WHERE list_version_id = %s
            ORDER BY symbol, episode_snapshot_id
            """,
            (list_version.list_version_id,),
        )
        expected_episodes = [
            {
                "episode_snapshot_id": item.episode_snapshot_id,
                "symbol": item.symbol,
                "evidence_hash": item.evidence_hash,
            }
            for item in sorted(episodes, key=lambda item: (item.symbol, item.episode_snapshot_id))
        ]
        if canonicalize([dict(row) for row in cur.fetchall()]) != canonicalize(expected_episodes):
            raise self._repository_error("successful day episode readback conflict", day_run_id=day_run_id)
        cur.execute(
            """
            SELECT attempt_id, day_run_id, attempt_no, worker_id, lease_token,
                   fencing_token, status, input_hash, result_hash,
                   candidate_artifact_ref, candidate_artifact_hash,
                   attempt_receipt_ref, attempt_receipt_hash,
                   reason_codes_json, error_json, started_at, finished_at
            FROM app.advisory_historical_range_day_attempt
            WHERE day_run_id = %s AND attempt_no = %s
            """,
            (day_run_id, attempt.attempt_no),
        )
        persisted_attempt = cur.fetchone()
        if persisted_attempt is None or self._canonical_row(dict(persisted_attempt)) != self._canonical_attempt(
            attempt
        ):
            raise self._repository_error("successful day attempt readback conflict", day_run_id=day_run_id)

    def _validate_planning_artifact(
        self,
        *,
        plan: HistoricalRangeSourceRequirementPlanV1,
        artifacts: HistoricalRangePlanningArtifactBindingsV1,
    ) -> None:
        if artifacts.artifact_root_identity_hash != self._artifact_store.root_identity_hash:
            raise ValueError("artifact_root_identity_hash differs from the configured artifact store")
        envelope = self._artifact_store.load_planning(artifacts.requirement_plan_ref)
        if (
            envelope.artifact_kind is not HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN
            or envelope.planning_identity_hash != plan.planning_identity_hash
            or envelope.batch_id != plan.batch_id
            or envelope.catalog_generation != 1
            or canonicalize(envelope.payload) != canonicalize(plan.model_dump(mode="json"))
        ):
            raise ValueError("requirement plan artifact differs from the planning request")

    @staticmethod
    def _planning_operation_request(
        *,
        plan: HistoricalRangeSourceRequirementPlanV1,
        operation_type: HistoricalRangeOperationType,
    ) -> HistoricalRangeOperationRequestV1:
        operation_key = f"{operation_type.value.lower()}:{plan.request.client_idempotency_key}"
        return HistoricalRangeOperationRequestV1(
            operation_id=derive_prefixed_id(
                "ahrop",
                {
                    "batch_id": plan.batch_id,
                    "operation_type": operation_type.value,
                    "operation_idempotency_key": operation_key,
                    "planning_identity_hash": plan.planning_identity_hash,
                },
            ),
            batch_id=plan.batch_id,
            operation_type=operation_type,
            operation_idempotency_key=operation_key,
            planning_identity_hash=plan.planning_identity_hash,
            expected_row_version=1,
        )

    @staticmethod
    def _find_planning_batch_by_key(
        *,
        cur: Any,
        client_idempotency_key: str,
    ) -> dict[str, Any] | None:
        cur.execute(
            """
            SELECT batch.*
            FROM app.advisory_historical_range_request_key AS request_key
            JOIN app.advisory_historical_range_batch AS batch
              ON batch.batch_id = request_key.batch_id
            WHERE request_key.client_idempotency_key = %s
            FOR UPDATE OF batch, request_key
            """,
            (client_idempotency_key,),
        )
        row = cur.fetchone()
        return dict(row) if row is not None else None

    @staticmethod
    def _assert_planning_batch_matches(
        *,
        existing: dict[str, Any],
        plan: HistoricalRangeSourceRequirementPlanV1,
        artifacts: HistoricalRangePlanningArtifactBindingsV1 | None,
    ) -> None:
        expected = {
            "batch_id": plan.batch_id,
            "request_id": plan.request.request_id,
            "client_idempotency_key": plan.request.client_idempotency_key,
            "user_request_semantic_hash": plan.request.user_request_semantic_hash,
            "planning_identity_hash": plan.planning_identity_hash,
            "requirement_plan_hash": plan.requirement_plan_hash,
            "start_trade_date": plan.date_plan.start_trade_date,
            "end_trade_date": plan.date_plan.end_trade_date,
            "calendar_id": plan.date_plan.calendar_id,
            "calendar_version": plan.date_plan.calendar_version,
            "ordered_trade_dates_hash": plan.date_plan.ordered_trade_dates_hash,
            "program_count": len(plan.frozen_programs),
            "trade_date_count": len(plan.date_plan.ordered_trade_dates),
            "planned_day_count": len(plan.frozen_programs) * len(plan.date_plan.ordered_trade_dates),
        }
        mismatches = {
            key: {"expected": value, "actual": existing.get(key)}
            for key, value in expected.items()
            if existing.get(key) != value
        }
        if artifacts is not None:
            expected_ref = artifacts.requirement_plan_ref.model_dump(mode="json")
            if canonicalize(existing.get("requirement_plan_ref")) != canonicalize(expected_ref):
                mismatches["requirement_plan_ref"] = {
                    "expected": expected_ref,
                    "actual": existing.get("requirement_plan_ref"),
                }
            if existing.get("requirement_plan_artifact_hash") != artifacts.requirement_plan_ref.semantic_content_hash:
                mismatches["requirement_plan_artifact_hash"] = {
                    "expected": artifacts.requirement_plan_ref.semantic_content_hash,
                    "actual": existing.get("requirement_plan_artifact_hash"),
                }
            if existing.get("artifact_root_identity_hash") != artifacts.artifact_root_identity_hash:
                mismatches["artifact_root_identity_hash"] = {
                    "expected": artifacts.artifact_root_identity_hash,
                    "actual": existing.get("artifact_root_identity_hash"),
                }
        if mismatches:
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "same client idempotency key resolved to different planning semantics",
                context={
                    "client_idempotency_key": plan.request.client_idempotency_key,
                    "existing_batch_id": existing.get("batch_id"),
                    "mismatches": mismatches,
                },
            )

    @staticmethod
    def _planning_batch_result(
        *,
        cur: Any,
        batch_id: str,
        idempotent: bool,
    ) -> CreatedHistoricalRangePlanningBatch:
        cur.execute(
            """
            SELECT operation_id, operation_type
            FROM app.advisory_historical_range_operation
            WHERE batch_id = %s AND operation_type IN ('CREATE', 'BUILD_SOURCE_CATALOG')
            """,
            (batch_id,),
        )
        operations = {str(row["operation_type"]): str(row["operation_id"]) for row in cur.fetchall()}
        if set(operations) != {"CREATE", "BUILD_SOURCE_CATALOG"}:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "planning batch does not contain its required operations",
                context={"batch_id": batch_id, "operation_types": sorted(operations)},
            )
        return CreatedHistoricalRangePlanningBatch(
            batch_id=batch_id,
            create_operation_id=operations["CREATE"],
            catalog_operation_id=operations["BUILD_SOURCE_CATALOG"],
            idempotent=idempotent,
        )

    @staticmethod
    def _exact_sealed_batch_result(
        *,
        cur: Any,
        batch: dict[str, Any],
        resolved: ResolvedHistoricalRangeRequestV1,
        catalog: HistoricalRangeSourceRevisionCatalogV1,
        artifacts: HistoricalRangeArtifactBindingsV1,
    ) -> SealedHistoricalRangeBatch:
        batch_id = str(batch["batch_id"])
        status = str(batch["status"])
        if status == HistoricalRangeBatchStatus.DEDUPLICATED.value:
            canonical_batch_id = str(batch.get("canonical_batch_id") or "")
            if (
                not canonical_batch_id
                or batch.get("deduplicated_request_payload_sha256") != resolved.request_payload_sha256
                or batch.get("request_payload_sha256") is not None
                or batch.get("sealed_at") is not None
            ):
                raise HistoricalRangeContractError(
                    REASON_IDEMPOTENCY_CONFLICT,
                    "deduplicated planning batch differs from the seal retry",
                    context={"batch_id": batch_id},
                )
            cur.execute(
                """
                SELECT request_payload_sha256, user_request_semantic_hash, status
                FROM app.advisory_historical_range_batch
                WHERE batch_id = %s
                """,
                (canonical_batch_id,),
            )
            canonical = cur.fetchone()
            if (
                canonical is None
                or canonical["request_payload_sha256"] != resolved.request_payload_sha256
                or canonical["user_request_semantic_hash"] != resolved.request.user_request_semantic_hash
                or str(canonical["status"]) == HistoricalRangeBatchStatus.DEDUPLICATED.value
            ):
                raise HistoricalRangeContractError(
                    REASON_IDEMPOTENCY_CONFLICT,
                    "deduplicated planning batch canonical target differs from the seal retry",
                    context={"batch_id": batch_id, "canonical_batch_id": canonical_batch_id},
                )
            return SealedHistoricalRangeBatch(
                batch_id=batch_id,
                canonical_batch_id=canonical_batch_id,
                range_run_ids=(),
                deduplicated=True,
            )

        expected = {
            "request_payload_sha256": resolved.request_payload_sha256,
            "request_artifact_ref": artifacts.request_ref.model_dump(mode="json"),
            "request_artifact_hash": artifacts.request_ref.semantic_content_hash,
            "date_plan_ref": artifacts.date_plan_ref.model_dump(mode="json"),
            "date_plan_hash": artifacts.date_plan_ref.semantic_content_hash,
            "source_revision_catalog_ref": artifacts.request_ref.model_dump(mode="json"),
            "source_revision_catalog_hash": catalog.catalog_hash,
        }
        mismatches = {
            key: {"expected": value, "actual": batch.get(key)}
            for key, value in expected.items()
            if canonicalize(batch.get(key)) != canonicalize(value)
        }
        if batch.get("sealed_at") is None or mismatches:
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "sealed planning batch differs from the seal retry",
                context={"batch_id": batch_id, "mismatches": mismatches},
            )
        cur.execute(
            """
            SELECT range_run_id, research_program_id
            FROM app.advisory_historical_range_run
            WHERE batch_id = %s
            ORDER BY research_program_id
            """,
            (batch_id,),
        )
        actual_runs = tuple((str(row["research_program_id"]), str(row["range_run_id"])) for row in cur.fetchall())
        expected_runs = tuple(
            (program.research_program_id, resolved.range_run_id(program.research_program_id))
            for program in resolved.frozen_programs
        )
        if actual_runs != expected_runs:
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "sealed planning batch Program runs differ from the seal retry",
                context={"batch_id": batch_id, "actual_runs": actual_runs, "expected_runs": expected_runs},
            )
        return SealedHistoricalRangeBatch(
            batch_id=batch_id,
            canonical_batch_id=batch_id,
            range_run_ids=tuple(run_id for _, run_id in actual_runs),
            deduplicated=False,
        )

    @staticmethod
    def _insert_sealed_program_runs(
        *,
        cur: Any,
        resolved: ResolvedHistoricalRangeRequestV1,
        artifacts: HistoricalRangeArtifactBindingsV1,
    ) -> tuple[str, ...]:
        range_run_ids: list[str] = []
        for frozen in resolved.frozen_programs:
            range_run_id = resolved.range_run_id(frozen.research_program_id)
            frozen_json = frozen.model_dump(mode="json")
            frozen_json["artifact_ref"] = artifacts.frozen_program_refs[frozen.research_program_id].model_dump(
                mode="json"
            )
            cur.execute(
                """
                INSERT INTO app.advisory_historical_range_run (
                    range_run_id, batch_id, research_program_id,
                    source_program_id, source_program_version,
                    source_binding_version_id, package_id, package_version,
                    manifest_sha256, alpha_mode, program_config_hash,
                    runtime_config_hash, review_policy_hash,
                    style_profile_hash, code_release_id, code_release_hash,
                    target_package_asset_root_hash,
                    input_warmup_contract_hash,
                    admitted_package_projection_hash,
                    status, row_version, day_plan_ref, day_plan_hash,
                    frozen_program_json
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, 'QUEUED', 1, %s, %s, %s
                )
                """,
                (
                    range_run_id,
                    resolved.batch_id,
                    frozen.research_program_id,
                    frozen.source_program_id,
                    frozen.source_program_version,
                    frozen.source_binding_version_id,
                    frozen.package_id,
                    frozen.package_version,
                    frozen.manifest_sha256,
                    frozen.alpha_mode.value,
                    frozen.program_config_hash,
                    frozen.runtime_config_hash,
                    frozen.review_policy_hash,
                    frozen.style_profile_hash,
                    frozen.code_release_id,
                    frozen.code_release_hash,
                    frozen.target_package_asset_root_hash,
                    frozen.input_warmup_contract_hash,
                    frozen.admitted_package_projection_hash,
                    psycopg2.extras.Json(artifacts.date_plan_ref.model_dump(mode="json")),
                    artifacts.date_plan_ref.semantic_content_hash,
                    psycopg2.extras.Json(frozen_json),
                ),
            )
            if cur.rowcount != 1:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "sealed Program run insert did not affect exactly one row",
                    context={"range_run_id": range_run_id},
                )
            range_run_ids.append(range_run_id)
        return tuple(range_run_ids)

    def _validate_creation_artifacts(
        self,
        *,
        resolved: ResolvedHistoricalRangeRequestV1,
        catalog: HistoricalRangeSourceRevisionCatalogV1,
        artifacts: HistoricalRangeArtifactBindingsV1,
    ) -> None:
        if artifacts.artifact_root_identity_hash != self._artifact_store.root_identity_hash:
            raise ValueError("artifact_root_identity_hash differs from the configured artifact store")
        request_payload = HistoricalRangeResolvedRequestArtifactPayloadV1(
            resolved_request=resolved,
            source_revision_catalog=catalog,
        )
        request_envelope = self._load_artifact(
            artifacts.request_ref,
            expected_kind=HistoricalRangeArtifactKind.REQUEST,
            resolved_request_hash=str(resolved.request_payload_sha256),
            expected_payload=request_payload.model_dump(mode="json"),
        )
        if request_envelope.source_revision_refs != catalog.source_revision_refs():
            raise ValueError("request artifact source refs differ from the sealed source catalog")
        self._load_artifact(
            artifacts.date_plan_ref,
            expected_kind=HistoricalRangeArtifactKind.DATE_PLAN,
            resolved_request_hash=str(resolved.request_payload_sha256),
            expected_payload=resolved.date_plan.model_dump(mode="json"),
        )
        expected_programs = {item.research_program_id for item in resolved.frozen_programs}
        if set(artifacts.frozen_program_refs) != expected_programs:
            raise ValueError("frozen Program artifact refs differ from resolved Programs")
        for frozen in resolved.frozen_programs:
            ref = artifacts.frozen_program_refs[frozen.research_program_id]
            self._load_artifact(
                ref,
                expected_kind=HistoricalRangeArtifactKind.FROZEN_PROGRAM,
                resolved_request_hash=str(resolved.request_payload_sha256),
                range_run_id=resolved.range_run_id(frozen.research_program_id),
                expected_payload=frozen.model_dump(mode="json"),
            )
            binding_ref = frozen.resolved_hmm_binding_set_ref
            if binding_ref is not None:
                envelope = self._artifact_store.load_planning(binding_ref)
                binding_set = HistoricalRangeHMMBindingSetV1.model_validate(envelope.payload)
                if (
                    envelope.artifact_kind is not HistoricalRangeArtifactKind.HMM_BINDING_SET
                    or binding_set.binding_set_hash != frozen.resolved_hmm_binding_set_hash
                    or binding_set.research_program_id != frozen.research_program_id
                    or binding_set.package_id != frozen.package_id
                    or binding_set.base_runtime_config_hash != frozen.runtime_config_hash
                ):
                    raise ValueError("resolved HMM binding set differs from the frozen Program")

    def _load_artifact(
        self,
        ref: HistoricalRangeArtifactRefV1,
        *,
        expected_kind: HistoricalRangeArtifactKind,
        resolved_request_hash: str,
        range_run_id: str | None = None,
        day_run_id: str | None = None,
        expected_payload: dict[str, Any] | None = None,
        required_upstream_refs: Sequence[HistoricalRangeArtifactRefV1] = (),
        exact_upstream_refs: Sequence[HistoricalRangeArtifactRefV1] | None = None,
        allow_ancestor_identity: bool = False,
        allow_direct_predecessor_day_run_id: str | None = None,
        validate_recursive_upstream: bool = True,
        verified_envelope: HistoricalRangeArtifactEnvelopeV1 | None = None,
        upstream_stamp_cache=None, upstream_bundle_stamps=None,
    ) -> HistoricalRangeArtifactEnvelopeV1:
        if ref.artifact_kind is not expected_kind:
            raise ValueError(f"artifact ref must reference {expected_kind.value}")
        envelope = verified_envelope if verified_envelope is not None else self._artifact_store.load_readonly(ref)
        if envelope.resolved_request_hash != resolved_request_hash:
            raise ValueError("artifact resolved_request_hash differs from the repository request")
        if allow_ancestor_identity:
            if envelope.range_run_id not in {None, range_run_id} or envelope.day_run_id not in {None, day_run_id}:
                raise ValueError("artifact range/day identity differs from the repository operation")
        elif envelope.range_run_id != range_run_id or envelope.day_run_id != day_run_id:
            raise ValueError("artifact range/day identity differs from the repository operation")
        if expected_payload is not None and envelope.payload != expected_payload and envelope.payload != canonicalize(expected_payload):
            raise ValueError("artifact payload differs from the canonical repository facts")
        upstream_by_identity = {
            (item.artifact_kind, item.semantic_content_hash, item.relative_path): item
            for item in envelope.upstream_refs
        }
        for required in required_upstream_refs:
            identity = (required.artifact_kind, required.semantic_content_hash, required.relative_path)
            if identity not in upstream_by_identity:
                raise ValueError("artifact upstream closure omits a required exact ref")
        if exact_upstream_refs is not None:
            expected_upstream = tuple(
                sorted(
                    (
                        (item.artifact_kind.value, item.semantic_content_hash, item.relative_path)
                        for item in exact_upstream_refs
                    ),
                )
            )
            actual_upstream = tuple(
                sorted((kind.value, semantic_hash, path) for kind, semantic_hash, path in upstream_by_identity)
            )
            if actual_upstream != expected_upstream:
                raise ValueError("artifact upstream closure does not equal the required exact ref set")
        if validate_recursive_upstream:
            self._load_upstream_closure(
                envelope=envelope,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=day_run_id,
                visited={ref.semantic_content_hash},
                allow_direct_predecessor_day_run_id=allow_direct_predecessor_day_run_id,
                stamp_cache=upstream_stamp_cache, bundle_stamps=upstream_bundle_stamps,
            )
        else:
            allowed_day_ids = {None, day_run_id, allow_direct_predecessor_day_run_id}
            for upstream_ref in envelope.upstream_refs:
                upstream = self._artifact_store.load_readonly(upstream_ref)
                if upstream.resolved_request_hash != resolved_request_hash:
                    raise ValueError("direct upstream resolved_request_hash differs from its consumer")
                if range_run_id is not None and upstream.range_run_id not in {None, range_run_id}:
                    raise ValueError("direct upstream belongs to a different range run")
                if day_run_id is not None and upstream.day_run_id not in allowed_day_ids:
                    raise ValueError("direct upstream belongs to a different day run")
        return envelope

    def _load_upstream_closure(
        self,
        *,
        envelope: HistoricalRangeArtifactEnvelopeV1,
        resolved_request_hash: str,
        range_run_id: str | None,
        day_run_id: str | None,
        visited: set[str],
        allow_direct_predecessor_day_run_id: str | None = None,
        stamp_cache=None, bundle_stamps=None,
    ) -> None:
        typed_predecessor_day_run_id: str | None = None
        if (
            envelope.artifact_kind is HistoricalRangeArtifactKind.DAY_RECEIPT
            and envelope.day_run_id is not None
        ):
            predecessor_ref: HistoricalRangeArtifactRefV1 | None = None
            if envelope.payload_schema_version == DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2:
                typed_receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(envelope.payload)
                if (
                    typed_receipt.range_run_id != envelope.range_run_id
                    or typed_receipt.day_run_id != envelope.day_run_id
                ):
                    raise ValueError("typed successful receipt has an invalid range/day identity")
                predecessor_ref = typed_receipt.previous_day_receipt_ref
            elif envelope.payload_schema_version == DAY_ATTEMPT_RECEIPT_PAYLOAD_SCHEMA_VERSION:
                attempt_receipt = HistoricalRangeDayAttemptReceiptPayloadV1.model_validate(envelope.payload)
                if attempt_receipt.day_run_id != envelope.day_run_id:
                    raise ValueError("typed attempt receipt has an invalid day identity")
                predecessor_ref = attempt_receipt.previous_day_receipt_ref
            if predecessor_ref is not None:
                if predecessor_ref not in envelope.upstream_refs:
                    raise ValueError("typed predecessor receipt must be an exact upstream")
                predecessor = self._artifact_store.load_readonly(predecessor_ref)
                if (
                    predecessor.artifact_kind is not HistoricalRangeArtifactKind.DAY_RECEIPT
                    or predecessor.resolved_request_hash != resolved_request_hash
                    or predecessor.range_run_id != envelope.range_run_id
                    or predecessor.day_run_id is None
                    or predecessor.day_run_id == envelope.day_run_id
                ):
                    raise ValueError("typed predecessor receipt has an invalid range/day identity")
                typed_predecessor_day_run_id = str(predecessor.day_run_id)
        for upstream_ref in envelope.upstream_refs:
            closure_key = (
                upstream_ref,
                resolved_request_hash,
                range_run_id,
                day_run_id,
                allow_direct_predecessor_day_run_id,
            )
            # A freshly committed range OUTCOME already passed exact payload,
            # request and full upstream-closure validation. Reuse that proof
            # at aggregate boundaries and keep its physical stamp in this closure.
            verified_root = getattr(self._artifact_store, "verified_typed_root", None)
            if (bundle_stamps is not None and verified_root is not None and day_run_id is None
                    and upstream_ref.artifact_kind is HistoricalRangeArtifactKind.OUTCOME
                    and HistoricalRangeArtifactStore.is_bundle_ref(upstream_ref)
                    and verified_root(upstream_ref, resolved_request_hash=resolved_request_hash,
                                      range_run_id=range_run_id, bundle_stamps=bundle_stamps)):
                stamp = ("bundle", *bundle_stamps[upstream_ref.file_sha256])
                if stamp_cache is not None:
                    stamp_cache[upstream_ref] = stamp
                self._remember_upstream_closure(closure_key, stamp)
                continue
            stamp = stamp_cache.get(upstream_ref) if stamp_cache is not None else None
            if stamp is None:
                stamp = self._upstream_file_stamp(upstream_ref)
                if stamp_cache is not None:
                    stamp_cache[upstream_ref] = stamp
            cached_stamp = self._validated_upstream_closures.get(closure_key)
            if cached_stamp is not None:
                if cached_stamp != stamp:
                    raise ValueError("sealed upstream artifact changed after closure verification")
                self._validated_upstream_closures.move_to_end(closure_key)
                continue
            load_header = getattr(self._artifact_store, "load_upstream_header", self._artifact_store.load_readonly)
            upstream = load_header(upstream_ref)
            if self._upstream_file_stamp(upstream_ref) != stamp:
                raise ValueError("sealed upstream artifact changed during closure verification")
            if upstream.resolved_request_hash != resolved_request_hash:
                raise ValueError("upstream artifact resolved_request_hash differs from its consumer")
            if range_run_id is not None and upstream.range_run_id not in {None, range_run_id}:
                raise ValueError("upstream artifact belongs to a different range run")
            allowed_day_ids = {None, day_run_id}
            if allow_direct_predecessor_day_run_id is not None:
                allowed_day_ids.add(allow_direct_predecessor_day_run_id)
            if day_run_id is not None and upstream.day_run_id not in allowed_day_ids:
                raise ValueError("upstream artifact belongs to a different day run")
            if upstream_ref.semantic_content_hash in visited:
                # This node was already traversed in another day context. Its
                # new incoming edge has now passed every request/range/day
                # check above. Remember it too, rather than reloading a ~30MB
                # candidate for every outcome in the final receipt.
                self._remember_upstream_closure(closure_key, stamp)
                continue
            visited.add(upstream_ref.semantic_content_hash)
            next_day_run_id = day_run_id
            next_predecessor_day_run_id = typed_predecessor_day_run_id
            if (
                upstream_ref.artifact_kind is HistoricalRangeArtifactKind.DAY_RECEIPT
                and upstream.day_run_id is not None
            ):
                range_receipt_to_day = day_run_id is None
                cross_day = day_run_id is not None and upstream.day_run_id != day_run_id
                if cross_day and upstream.payload_schema_version != DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2:
                    raise ValueError("cross-day ancestor must be a typed successful DAY_RECEIPT")
                if range_receipt_to_day or cross_day:
                    next_day_run_id = str(upstream.day_run_id)
                    if upstream.payload_schema_version == DAY_RECEIPT_PAYLOAD_SCHEMA_VERSION_V2:
                        typed_receipt = HistoricalRangeDayReceiptPayloadV2.model_validate(upstream.payload)
                        if typed_receipt.previous_day_receipt_ref is not None:
                            predecessor = self._artifact_store.load(typed_receipt.previous_day_receipt_ref)
                            if (
                                predecessor.artifact_kind is not HistoricalRangeArtifactKind.DAY_RECEIPT
                                or predecessor.range_run_id != upstream.range_run_id
                                or predecessor.day_run_id is None
                            ):
                                raise ValueError("typed predecessor receipt has an invalid range/day identity")
                            next_predecessor_day_run_id = str(predecessor.day_run_id)
                    elif upstream.payload_schema_version == DAY_ATTEMPT_RECEIPT_PAYLOAD_SCHEMA_VERSION:
                        attempt_receipt = HistoricalRangeDayAttemptReceiptPayloadV1.model_validate(upstream.payload)
                        if attempt_receipt.previous_day_receipt_ref is not None:
                            predecessor = self._artifact_store.load(attempt_receipt.previous_day_receipt_ref)
                            if (
                                predecessor.artifact_kind is not HistoricalRangeArtifactKind.DAY_RECEIPT
                                or predecessor.range_run_id != upstream.range_run_id
                                or predecessor.day_run_id is None
                            ):
                                raise ValueError("typed attempt predecessor receipt has an invalid range/day identity")
                            next_predecessor_day_run_id = str(predecessor.day_run_id)
            self._load_upstream_closure(
                envelope=upstream,
                resolved_request_hash=resolved_request_hash,
                range_run_id=range_run_id,
                day_run_id=next_day_run_id,
                visited=visited,
                allow_direct_predecessor_day_run_id=next_predecessor_day_run_id,
                stamp_cache=stamp_cache, bundle_stamps=bundle_stamps,
            )
            self._remember_upstream_closure(closure_key, stamp)

    def _upstream_file_stamp(self, ref: HistoricalRangeArtifactRefV1) -> tuple:
        if HistoricalRangeArtifactStore.is_bundle_ref(ref):
            manifest, manifest_stamp, bundle, bundle_stamp = self._artifact_store.bundle_stamp(ref)
            return ("bundle", manifest, manifest_stamp, bundle, bundle_stamp)
        path = (self._artifact_store.root / ref.relative_path).resolve(strict=True)
        if not path.is_relative_to(self._artifact_store.root):
            raise ValueError("upstream artifact escapes its registered root")
        stat = path.stat()
        return (str(path), stat.st_size, stat.st_mtime_ns, stat.st_ino)

    def _remember_upstream_closure(self, key: tuple, stamp: tuple) -> None:
        self._validated_upstream_closures[key] = stamp
        while len(self._validated_upstream_closures) > getattr(self._artifact_store, "outcome_closure_limit", 65_536):
            self._validated_upstream_closures.popitem(last=False)

    def _assert_upstream_snapshot_unchanged(self) -> None:
        # Scan small fingerprints, not giant payloads, once at finalization.
        # A cached parent must not conceal a changed descendant. Do not do
        # this O(V) scan on every one of the O(V) financial fact appends.
        self._assert_stamps_unchanged(self._validated_upstream_closures.values())

    @staticmethod
    def _assert_stamps_unchanged(stamps):
        for stamp in set(stamps):
            if stamp[0] == "bundle":
                from backend.services.historical_storage_core.bundle_cas import _stamp
                if _stamp(stamp[1]) != stamp[2] or _stamp(stamp[3]) != stamp[4]:
                    raise ValueError("sealed outcome bundle changed before finalization")
                continue
            path = Path(stamp[0])
            stat = path.stat()
            observed = (str(path.resolve(strict=True)), stat.st_size, stat.st_mtime_ns, stat.st_ino)
            if observed != stamp:
                raise ValueError("sealed upstream snapshot changed before finalization")

    @staticmethod
    def _require_exact_upstream_refs(
        *,
        envelope: HistoricalRangeArtifactEnvelopeV1,
        expected_refs: Sequence[HistoricalRangeArtifactRefV1],
    ) -> None:
        actual = tuple(
            sorted(
                (item.artifact_kind.value, item.semantic_content_hash, item.relative_path)
                for item in envelope.upstream_refs
            )
        )
        expected = tuple(
            sorted((item.artifact_kind.value, item.semantic_content_hash, item.relative_path) for item in expected_refs)
        )
        if actual != expected:
            raise ValueError("artifact upstream closure does not equal the typed receipt direct refs")

    @staticmethod
    def _insert_operation(*, cur: Any, request: HistoricalRangeOperationRequestV1) -> bool:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_operation (
                operation_id, batch_id, operation_type,
                operation_idempotency_key, request_payload_sha256,
                planning_identity_hash, expected_row_version,
                catalog_generation, catalog_phase,
                cumulative_resolved_count, cumulative_unresolved_count,
                cumulative_member_chain_hash,
                status, row_version, attempt_no
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                'QUEUED', 1, 0
            )
            ON CONFLICT DO NOTHING
            """,
            (
                request.operation_id,
                request.batch_id,
                request.operation_type.value,
                request.operation_idempotency_key,
                request.request_payload_sha256,
                request.planning_identity_hash,
                request.expected_row_version,
                1 if request.operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG else None,
                "DISCOVER" if request.operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG else None,
                0 if request.operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG else None,
                0 if request.operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG else None,
                canonical_json_sha256([])
                if request.operation_type is HistoricalRangeOperationType.BUILD_SOURCE_CATALOG
                else None,
            ),
        )
        return cur.rowcount == 1

    def _complete_planning_create_operation(
        self,
        *,
        cur: Any,
        request: HistoricalRangeOperationRequestV1,
        requirement_plan_ref: HistoricalRangeArtifactRefV1,
    ) -> None:
        now = datetime.now(UTC)
        worker_id = "phase1r-planning-create"
        lease_token = derive_prefixed_id(
            "ahrlease",
            {"operation_id": request.operation_id, "planning_identity_hash": request.planning_identity_hash},
        )
        cur.execute(
            """
            UPDATE app.advisory_historical_range_operation
            SET status = 'RUNNING', row_version = row_version + 1,
                attempt_no = 1, worker_id = %s, lease_token = %s,
                lease_expires_at = %s, fencing_token = 1,
                started_at = %s
            WHERE operation_id = %s AND row_version = 1 AND status = 'QUEUED'
            RETURNING *
            """,
            (
                worker_id,
                lease_token,
                now + timedelta(minutes=1),
                now,
                request.operation_id,
            ),
        )
        running = cur.fetchone()
        if running is None:
            raise self._repository_error(
                "CREATE operation could not enter RUNNING state",
                operation_id=request.operation_id,
            )
        attempt = HistoricalRangeOperationAttemptV1(
            attempt_id=derive_prefixed_id(
                "ahroa",
                {"operation_id": request.operation_id, "attempt_no": 1, "fencing_token": 1},
            ),
            operation_id=request.operation_id,
            attempt_no=1,
            worker_id=worker_id,
            lease_token=lease_token,
            fencing_token=1,
            status=HistoricalRangeOperationStatus.COMPLETED.value,
            input_hash=str(request.planning_identity_hash),
            result_hash=requirement_plan_ref.semantic_content_hash,
            attempt_receipt_ref=requirement_plan_ref,
            started_at=now,
            finished_at=now,
        )
        self._insert_operation_attempt(cur=cur, attempt=attempt)
        cur.execute(
            """
            UPDATE app.advisory_historical_range_operation
            SET status = 'COMPLETED', row_version = row_version + 1,
                result_status = 'PLANNING_CREATED',
                result_ref = %s, result_hash = %s,
                finished_at = %s
            WHERE operation_id = %s AND row_version = 2
              AND status = 'RUNNING' AND fencing_token = 1
            RETURNING operation_id
            """,
            (
                psycopg2.extras.Json(requirement_plan_ref.model_dump(mode="json")),
                requirement_plan_ref.semantic_content_hash,
                now,
                request.operation_id,
            ),
        )
        if cur.fetchone() is None:
            raise self._repository_error(
                "CREATE operation could not commit its planning receipt",
                operation_id=request.operation_id,
            )

    @staticmethod
    def _assert_operation_matches(
        row: dict[str, Any],
        request: HistoricalRangeOperationRequestV1,
    ) -> None:
        expected = {
            "operation_id": request.operation_id,
            "batch_id": request.batch_id,
            "operation_type": request.operation_type.value,
            "operation_idempotency_key": request.operation_idempotency_key,
            "request_payload_sha256": request.request_payload_sha256,
            "planning_identity_hash": request.planning_identity_hash,
            "expected_row_version": request.expected_row_version,
        }
        if any(row.get(key) != value for key, value in expected.items()):
            raise HistoricalRangeContractError(
                REASON_IDEMPOTENCY_CONFLICT,
                "same operation key resolved to a different payload",
                context={
                    "batch_id": request.batch_id,
                    "operation_idempotency_key": request.operation_idempotency_key,
                },
            )

    @staticmethod
    def _day_plan_entry_matches(
        row: dict[str, Any],
        entry: HistoricalRangeDayPlanEntryV1,
    ) -> bool:
        return (
            row.get("day_run_id") == entry.day_run_id
            and row.get("range_run_id") == entry.range_run_id
            and row.get("decision_trade_date") == entry.decision_trade_date
            and int(row.get("ordinal")) == entry.ordinal
            and row.get("previous_day_run_id") == entry.previous_day_run_id
        )

    @staticmethod
    def _lock_row(
        cur: Any,
        *,
        table: str,
        key_name: str,
        key_value: str,
    ) -> dict[str, Any]:
        allowed = {
            ("advisory_historical_range_batch", "batch_id"),
            ("advisory_historical_range_run", "range_run_id"),
            ("advisory_historical_range_day_run", "day_run_id"),
            ("advisory_historical_range_operation", "operation_id"),
        }
        if (table, key_name) not in allowed:
            raise ValueError("unsupported orchestration row")
        cur.execute(
            f"SELECT * FROM app.{table} WHERE {key_name} = %s FOR UPDATE",  # noqa: S608 - identifiers are allowlisted above.
            (key_value,),
        )
        row = cur.fetchone()
        if row is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "orchestration row does not exist",
                context={"entity": table, "identity": key_value},
            )
        return dict(row)

    def _locked_predecessor_for_claim(self, *, cur: Any, day: dict[str, Any]) -> dict[str, Any]:
        if int(day["ordinal"]) == 1:
            return {
                "day_receipt_ref": None,
                "day_receipt_hash": None,
                "list_version_id": None,
                "list_version_hash": None,
            }
        cur.execute(
            """
            SELECT day_run_id, range_run_id, ordinal, status,
                   day_receipt_ref, day_receipt_hash, list_version_id, list_version_hash
            FROM app.advisory_historical_range_day_run
            WHERE day_run_id = %s
            FOR KEY SHARE
            """,
            (day["previous_day_run_id"],),
        )
        predecessor = cur.fetchone()
        if predecessor is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "non-first day predecessor does not exist",
                context={"day_run_id": day["day_run_id"]},
            )
        row = dict(predecessor)
        if (
            row["range_run_id"] != day["range_run_id"]
            or int(row["ordinal"]) != int(day["ordinal"]) - 1
            or str(row["status"])
            not in {HistoricalRangeDayStatus.COMPLETE.value, HistoricalRangeDayStatus.VALID_NO_CANDIDATE.value}
            or row["day_receipt_ref"] is None
            or row["day_receipt_hash"] is None
            or row["list_version_id"] is None
            or row["list_version_hash"] is None
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "non-first day predecessor is not an exact successful list/receipt state",
                context={"day_run_id": day["day_run_id"], "previous_day_run_id": day["previous_day_run_id"]},
            )
        return row

    @staticmethod
    def _list_version_fact_from_row(row: Mapping[str, Any]) -> HistoricalRangeListVersionFactV1:
        return HistoricalRangeListVersionFactV1(
            list_version_id=str(row["list_version_id"]),
            day_run_id=str(row["day_run_id"]),
            range_run_id=str(row["range_run_id"]),
            previous_list_version_id=(
                str(row["previous_list_version_id"]) if row["previous_list_version_id"] else None
            ),
            previous_list_hash=(str(row["previous_list_hash"]) if row["previous_list_hash"] else None),
            previous_day_receipt_hash=(
                str(row["previous_day_receipt_hash"]) if row["previous_day_receipt_hash"] else None
            ),
            target_count=int(row["target_count"]),
            active_count=int(row["active_count"]),
            enter_count=int(row["enter_count"]),
            hold_count=int(row["hold_count"]),
            exit_count=int(row["exit_count"]),
            watch_count=int(row["watch_count"]),
            price_timing_policy=str(row["price_timing_policy"]),
            summary_json=dict(row["summary_json"]),
            list_content_hash=str(row["list_content_hash"]),
        )

    @staticmethod
    def _list_item_fact_from_row(row: Mapping[str, Any]) -> HistoricalRangeListItemFactV1:
        return HistoricalRangeListItemFactV1(
            list_item_id=str(row["list_item_id"]),
            list_version_id=str(row["list_version_id"]),
            symbol=str(row["symbol"]),
            action=str(row["action"]),
            rank=row["rank"],
            score=row["score"],
            reason_codes=tuple(row["reason_codes_json"]),
            episode_id=(str(row["episode_id"]) if row["episode_id"] else None),
            rule_guidance_json=dict(row["rule_guidance_json"]),
            intended_execution_trade_date=row["intended_execution_trade_date"],
            intended_execution_basis=(
                str(row["intended_execution_basis"]) if row["intended_execution_basis"] else None
            ),
            execution_status=str(row["execution_status"]),
            evidence_hash=str(row["evidence_hash"]),
        )

    @staticmethod
    def _episode_fact_from_row(row: Mapping[str, Any]) -> HistoricalRangeEpisodeSnapshotFactV1:
        return HistoricalRangeEpisodeSnapshotFactV1(
            episode_snapshot_id=str(row["episode_snapshot_id"]),
            range_run_id=str(row["range_run_id"]),
            list_version_id=str(row["list_version_id"]),
            episode_id=str(row["episode_id"]),
            symbol=str(row["symbol"]),
            decision_trade_date=row["decision_trade_date"],
            entry_sequence=int(row["entry_sequence"]),
            enter_decision_trade_date=row["enter_decision_trade_date"],
            exit_decision_trade_date=row["exit_decision_trade_date"],
            recommendation_state=str(row["recommendation_state"]),
            action=str(row["action"]),
            execution_status=str(row["execution_status"]),
            price_quality=str(row["price_quality"]),
            weak_rank_confirmation_count=int(row["weak_rank_confirmation_count"]),
            mark_json=dict(row["mark_json"]),
            evidence_hash=str(row["evidence_hash"]),
        )

    @staticmethod
    def _day_attempt_from_row(row: Mapping[str, Any]) -> HistoricalRangeDayAttemptV1:
        return HistoricalRangeDayAttemptV1(
            attempt_id=str(row["attempt_id"]),
            day_run_id=str(row["day_run_id"]),
            attempt_no=int(row["attempt_no"]),
            worker_id=str(row["worker_id"]),
            lease_token=str(row["lease_token"]),
            fencing_token=int(row["fencing_token"]),
            status=str(row["status"]),
            input_hash=str(row["input_hash"]),
            result_hash=(str(row["result_hash"]) if row["result_hash"] else None),
            candidate_artifact_ref=(
                HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])
                if row["candidate_artifact_ref"] is not None
                else None
            ),
            attempt_receipt_ref=(
                HistoricalRangeArtifactRefV1.model_validate(row["attempt_receipt_ref"])
                if row["attempt_receipt_ref"] is not None
                else None
            ),
            reason_codes=tuple(row["reason_codes_json"]),
            error_json=(dict(row["error_json"]) if row["error_json"] is not None else None),
            started_at=row["started_at"],
            finished_at=row["finished_at"],
        )

    def _outcome_fact_from_row(self, row: Mapping[str, Any]) -> HistoricalRangeOutcomeFactV1:
        ref = HistoricalRangeArtifactRefV1.model_validate(row["outcome_artifact_ref"])
        payload = self._artifact_store.restore_outcome_payload(ref, dict(row["outcome_json"]))
        return HistoricalRangeOutcomeFactV1(
            outcome_version_id=str(row["outcome_version_id"]),
            outcome_logical_id=str(row["outcome_logical_id"]),
            outcome_version=int(row["outcome_version"]),
            subject_type=str(row["subject_type"]),
            subject_id=str(row["subject_id"]),
            projection=str(row["projection"]),
            evaluation_window_type=str(row["evaluation_window_type"]),
            horizon_trade_days=int(row["horizon_trade_days"]),
            historical_range_policy_bundle_hash=str(row["historical_range_policy_bundle_hash"]),
            outcome_input_hash=str(row["outcome_input_hash"]),
            revision_reason=str(row["revision_reason"]),
            producer_code_hash=str(row["producer_code_hash"]),
            outcome_contract_version=str(row["outcome_contract_version"]),
            source_revision_set_hash=str(row["source_revision_set_hash"]),
            predecessor_outcome_version_id=row.get("predecessor_outcome_version_id"),
            predecessor_outcome_hash=row.get("predecessor_outcome_hash"),
            revision_evidence_ref=(
                HistoricalRangeArtifactRefV1.model_validate(row["revision_evidence_ref"])
                if row.get("revision_evidence_ref") is not None
                else None
            ),
            revision_evidence_hash=row.get("revision_evidence_hash"),
            maturity_status=str(row["maturity_status"]),
            label_as_of_trade_date=row.get("label_as_of_trade_date"),
            next_refresh_trade_date=row.get("next_refresh_trade_date"),
            entry_execution_evidence_json=row.get("entry_execution_evidence_json"),
            exit_execution_evidence_json=row.get("exit_execution_evidence_json"),
            benchmark_hash=row.get("benchmark_hash"),
            cost_policy_hash=row.get("cost_policy_hash"),
            corporate_action_hash=row.get("corporate_action_hash"),
            calculation_evidence_ref=(
                HistoricalRangeArtifactRefV1.model_validate(row["calculation_evidence_ref"])
                if row.get("calculation_evidence_ref") is not None
                else None
            ),
            outcome_artifact_ref=ref,
            outcome_json=payload,
            outcome_content_hash=str(row["outcome_content_hash"]),
        )

    @staticmethod
    def _summary_fact_from_row(row: Mapping[str, Any]) -> HistoricalRangeSummaryFactV1:
        return HistoricalRangeSummaryFactV1(
            summary_id=str(row["summary_id"]),
            range_run_id=str(row["range_run_id"]),
            summary_version=int(row["summary_version"]),
            covered_outcome_set_hash=str(row["covered_outcome_set_hash"]),
            summary_policy_hash=str(row["summary_policy_hash"]),
            summary_input_hash=str(row["summary_input_hash"]),
            recall_denominator_set_hash=str(row["recall_denominator_set_hash"]),
            recall_denominator_evidence_json=dict(row["recall_denominator_evidence_json"]),
            producer_code_hash=str(row["producer_code_hash"]),
            maturity_coverage_json=dict(row["maturity_coverage_json"]),
            maturity_coverage_hash=str(row["maturity_coverage_hash"]),
            predecessor_summary_id=row.get("predecessor_summary_id"),
            predecessor_summary_hash=row.get("predecessor_summary_hash"),
            summary_artifact_ref=HistoricalRangeArtifactRefV1.model_validate(row["summary_artifact_ref"]),
            summary_json=dict(row["summary_json"]),
            summary_content_hash=str(row["summary_content_hash"]),
        )

    @staticmethod
    def _execution_operation_from_row(row: Mapping[str, Any]) -> HistoricalRangeExecutionOperationV1:
        return HistoricalRangeExecutionOperationV1(
            operation_id=str(row["operation_id"]),
            batch_id=str(row["batch_id"]),
            operation_type=str(row["operation_type"]),
            operation_idempotency_key=str(row["operation_idempotency_key"]),
            idempotency_payload_hash=str(row["request_payload_sha256"]),
            resolved_request_hash=str(row["batch_resolved_request_hash"]),
            expected_row_version=int(row["expected_row_version"]),
            status=HistoricalRangeOperationStatus(str(row["status"])),
            row_version=int(row["row_version"]),
            attempt_no=int(row["attempt_no"]),
            worker_id=(str(row["worker_id"]) if row["worker_id"] is not None else None),
            lease_token=(str(row["lease_token"]) if row["lease_token"] is not None else None),
            lease_expires_at=row["lease_expires_at"],
            lease_expired=bool(row.get("lease_expired", False)),
            fencing_token=(int(row["fencing_token"]) if row["fencing_token"] is not None else None),
            stable_keyset_cursor_json=(
                dict(row["stable_keyset_cursor_json"]) if row["stable_keyset_cursor_json"] is not None else None
            ),
            result_row_version=(int(row["result_row_version"]) if row["result_row_version"] else None),
            result_status=(str(row["result_status"]) if row["result_status"] is not None else None),
            result_ref=(
                HistoricalRangeArtifactRefV1.model_validate(row["result_ref"])
                if row["result_ref"] is not None
                else None
            ),
        )

    @staticmethod
    def _claimed_day_from_row(
        *,
        row: dict[str, Any],
        batch_id: str,
        research_program_id: str,
        resolved_request_hash: str,
        request_ref: HistoricalRangeArtifactRefV1,
        list_semantics_version: str,
        list_semantics_hash: str,
        predecessor: Mapping[str, Any],
    ) -> HistoricalRangeClaimedDayV1:
        if row.get("lease_expires_at") is None or row.get("current_fencing_token") is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "claimed day has incomplete durable lease/fencing fields",
                context={"day_run_id": row.get("day_run_id")},
            )
        predecessor_ref = predecessor.get("day_receipt_ref")
        return HistoricalRangeClaimedDayV1(
            batch_id=batch_id,
            range_run_id=str(row["range_run_id"]),
            research_program_id=research_program_id,
            day_run_id=str(row["day_run_id"]),
            decision_trade_date=row["decision_trade_date"],
            ordinal=int(row["ordinal"]),
            row_version=int(row["row_version"]),
            attempt_no=int(row["attempt_no"]),
            worker_id=str(row["worker_id"]),
            lease_token=str(row["lease_token"]),
            fencing_token=int(row["current_fencing_token"]),
            lease_expires_at=row["lease_expires_at"],
            resolved_request_hash=resolved_request_hash,
            request_ref=request_ref,
            list_semantics_version=list_semantics_version,
            list_semantics_hash=list_semantics_hash,
            previous_day_run_id=(str(row["previous_day_run_id"]) if row["previous_day_run_id"] is not None else None),
            previous_day_receipt_ref=(
                HistoricalRangeArtifactRefV1.model_validate(predecessor_ref) if predecessor_ref is not None else None
            ),
            previous_list_version_id=(
                str(predecessor["list_version_id"]) if predecessor.get("list_version_id") is not None else None
            ),
            previous_list_hash=(
                str(predecessor["list_version_hash"]) if predecessor.get("list_version_hash") is not None else None
            ),
        )

    @staticmethod
    def _require_row_version(
        row: dict[str, Any],
        expected: int,
        *,
        entity: str,
        identity: str,
    ) -> None:
        actual = int(row["row_version"])
        if actual != expected:
            raise HistoricalRangeContractError(
                REASON_ROW_VERSION_CONFLICT,
                f"{entity} row_version differs from the expected value",
                context={"identity": identity, "expected": expected, "actual": actual},
            )

    @staticmethod
    def _require_running_lease_update(
        *,
        current: dict[str, Any],
        attempt_no: int,
        fencing_token: int | None,
        lease_expires_at: datetime | None,
        entity: str,
    ) -> None:
        if str(current["status"]) != "RUNNING" or lease_expires_at is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                f"same-state {entity} update is allowed only for a RUNNING lease",
            )
        current_attempt = int(current["attempt_no"])
        current_fencing_value = (
            current.get("current_fencing_token") if entity == "day" else current.get("fencing_token")
        )
        current_lease = current.get("lease_expires_at")
        if current_lease is None or current_fencing_value is None or fencing_token is None:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                f"RUNNING {entity} lease identity is incomplete",
            )
        if (
            lease_expires_at.tzinfo is None
            or lease_expires_at.utcoffset() is None
            or current_lease.tzinfo is None
            or current_lease.utcoffset() is None
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                f"RUNNING {entity} lease timestamps must be timezone-aware",
            )
        lease_expires_at = lease_expires_at.astimezone(UTC)
        current_lease = current_lease.astimezone(UTC)
        current_fencing = int(current_fencing_value)
        if attempt_no == current_attempt and fencing_token == current_fencing:
            if lease_expires_at <= current_lease:
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    f"RUNNING {entity} heartbeat must extend its lease",
                )
            return
        now = datetime.now(UTC)
        if current_lease > now or attempt_no != current_attempt + 1 or fencing_token <= current_fencing:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                f"RUNNING {entity} takeover requires an expired lease and higher attempt/fencing token",
                context={
                    "current_attempt_no": current_attempt,
                    "requested_attempt_no": attempt_no,
                    "current_fencing_token": current_fencing,
                    "requested_fencing_token": fencing_token,
                },
            )

    @staticmethod
    def _return_updated(cur: Any, *, entity: str, identity: str) -> dict[str, Any]:
        row = cur.fetchone()
        if row is None:
            raise HistoricalRangeContractError(
                REASON_ROW_VERSION_CONFLICT,
                f"{entity} changed before transition commit",
                context={"identity": identity},
            )
        return dict(row)

    @staticmethod
    def _insert_candidates(
        *,
        cur: Any,
        day_run_id: str,
        candidates: Sequence[HistoricalRangeCandidateFactV1],
        candidate_artifact_ref: HistoricalRangeArtifactRefV1,
    ) -> None:
        """Insert the exhaustive daily population and verify every immutable identity in bulk."""
        artifact = psycopg2.extras.Json(candidate_artifact_ref.model_dump(mode="json"))
        artifact_hash = candidate_artifact_ref.semantic_content_hash
        if candidates:
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO app.advisory_historical_range_candidate (
                    candidate_id, day_run_id, symbol, membership_status,
                    alpha_raw_rank, alpha_raw_score, hmm_adjusted_rank,
                    hmm_adjusted_score, risk_policy_adjusted_rank,
                    risk_policy_adjusted_score, selection_effective_rank,
                    selection_effective_score, advisory_model_rank,
                    advisory_model_score, component_lineage_json,
                    component_lineage_hash, artifact_ref, artifact_hash,
                    candidate_content_hash
                ) VALUES %s ON CONFLICT DO NOTHING
                """,
                [
                    (
                        fact.candidate_id, fact.day_run_id, fact.symbol, fact.membership_status,
                        fact.alpha_raw_rank, fact.alpha_raw_score, fact.hmm_adjusted_rank,
                        fact.hmm_adjusted_score, fact.risk_policy_adjusted_rank,
                        fact.risk_policy_adjusted_score, fact.selection_effective_rank,
                        fact.selection_effective_score, fact.advisory_model_rank,
                        fact.advisory_model_score, psycopg2.extras.Json(fact.component_lineage_json),
                        fact.component_lineage_hash, artifact, artifact_hash, fact.candidate_content_hash,
                    )
                    for fact in candidates
                ],
                page_size=500,
            )
        cur.execute(
            """
            SELECT symbol, candidate_id, candidate_content_hash,
                   (artifact_ref = %s::jsonb AND artifact_hash = %s) AS artifact_matches
            FROM app.advisory_historical_range_candidate WHERE day_run_id = %s
            """,
            (artifact, artifact_hash, day_run_id),
        )
        rows = {row["symbol"]: row for row in cur.fetchall()}
        if len(rows) != len(candidates):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT, "candidate population exact retry differs",
                context={"day_run_id": day_run_id, "stored_count": len(rows), "expected_count": len(candidates)},
            )
        for fact in candidates:
            row = rows.get(fact.symbol)
            if (row is None or row["candidate_id"] != fact.candidate_id
                    or row["candidate_content_hash"] != fact.candidate_content_hash
                    or row["artifact_matches"] is not True):
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT, "candidate exact retry payload conflict",
                    context={"day_run_id": day_run_id, "symbol": fact.symbol},
                )

    @staticmethod
    def _insert_list_version(*, cur: Any, fact: HistoricalRangeListVersionFactV1) -> None:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_list_version (
                list_version_id, day_run_id, range_run_id,
                previous_list_version_id, previous_list_hash,
                previous_day_receipt_hash, target_count, active_count,
                enter_count, hold_count, exit_count, watch_count,
                price_timing_policy, summary_json, list_content_hash
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """,
            (
                fact.list_version_id,
                fact.day_run_id,
                fact.range_run_id,
                fact.previous_list_version_id,
                fact.previous_list_hash,
                fact.previous_day_receipt_hash,
                fact.target_count,
                fact.active_count,
                fact.enter_count,
                fact.hold_count,
                fact.exit_count,
                fact.watch_count,
                fact.price_timing_policy,
                psycopg2.extras.Json(fact.summary_json),
                fact.list_content_hash,
            ),
        )
        cur.execute(
            """
            SELECT list_version_id, list_content_hash
            FROM app.advisory_historical_range_list_version
            WHERE day_run_id = %s
            """,
            (fact.day_run_id,),
        )
        row = cur.fetchone()
        if (
            row is None
            or row["list_version_id"] != fact.list_version_id
            or row["list_content_hash"] != fact.list_content_hash
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "list version exact retry payload conflict",
                context={"day_run_id": fact.day_run_id},
            )

    @staticmethod
    def _insert_list_item(*, cur: Any, fact: HistoricalRangeListItemFactV1) -> None:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_list_item (
                list_item_id, list_version_id, symbol, action, rank, score,
                reason_codes_json, episode_id, rule_guidance_json,
                intended_execution_trade_date, intended_execution_basis,
                execution_status, evidence_hash
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                fact.list_item_id,
                fact.list_version_id,
                fact.symbol,
                fact.action.value,
                fact.rank,
                fact.score,
                psycopg2.extras.Json(list(fact.reason_codes)),
                fact.episode_id,
                psycopg2.extras.Json(fact.rule_guidance_json),
                fact.intended_execution_trade_date,
                fact.intended_execution_basis,
                fact.execution_status,
                fact.evidence_hash,
            ),
        )
        cur.execute(
            """
            SELECT list_item_id, evidence_hash
            FROM app.advisory_historical_range_list_item
            WHERE list_version_id = %s AND symbol = %s
            """,
            (fact.list_version_id, fact.symbol),
        )
        row = cur.fetchone()
        if row is None or row["list_item_id"] != fact.list_item_id or row["evidence_hash"] != fact.evidence_hash:
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "list item exact retry payload conflict",
                context={"list_version_id": fact.list_version_id, "symbol": fact.symbol},
            )

    @staticmethod
    def _insert_episode(*, cur: Any, fact: HistoricalRangeEpisodeSnapshotFactV1) -> None:
        cur.execute(
            """
            INSERT INTO app.advisory_historical_range_episode_snapshot (
                episode_snapshot_id, range_run_id, list_version_id, episode_id,
                symbol, decision_trade_date, entry_sequence,
                enter_decision_trade_date, exit_decision_trade_date,
                recommendation_state, action, execution_status, price_quality,
                weak_rank_confirmation_count, mark_json, evidence_hash
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """,
            (
                fact.episode_snapshot_id,
                fact.range_run_id,
                fact.list_version_id,
                fact.episode_id,
                fact.symbol,
                fact.decision_trade_date,
                fact.entry_sequence,
                fact.enter_decision_trade_date,
                fact.exit_decision_trade_date,
                fact.recommendation_state,
                fact.action,
                fact.execution_status,
                fact.price_quality,
                fact.weak_rank_confirmation_count,
                psycopg2.extras.Json(fact.mark_json),
                fact.evidence_hash,
            ),
        )
        cur.execute(
            """
            SELECT episode_snapshot_id, evidence_hash
            FROM app.advisory_historical_range_episode_snapshot
            WHERE range_run_id = %s AND episode_id = %s AND decision_trade_date = %s
            """,
            (fact.range_run_id, fact.episode_id, fact.decision_trade_date),
        )
        row = cur.fetchone()
        if (
            row is None
            or row["episode_snapshot_id"] != fact.episode_snapshot_id
            or row["evidence_hash"] != fact.evidence_hash
        ):
            raise HistoricalRangeContractError(
                REASON_REPOSITORY_CONFLICT,
                "episode snapshot exact retry payload conflict",
                context={"range_run_id": fact.range_run_id, "episode_id": fact.episode_id},
            )

    @staticmethod
    def _canonical_row(row: dict[str, Any]) -> Any:
        return canonicalize(row)

    @staticmethod
    def _canonical_attempt(attempt: HistoricalRangeDayAttemptV1) -> Any:
        return canonicalize(
            {
                "attempt_id": attempt.attempt_id,
                "day_run_id": attempt.day_run_id,
                "attempt_no": attempt.attempt_no,
                "worker_id": attempt.worker_id,
                "lease_token": attempt.lease_token,
                "fencing_token": attempt.fencing_token,
                "status": attempt.status,
                "input_hash": attempt.input_hash,
                "result_hash": attempt.result_hash,
                "candidate_artifact_ref": attempt.candidate_artifact_ref.model_dump(mode="json")
                if attempt.candidate_artifact_ref is not None
                else None,
                "candidate_artifact_hash": attempt.candidate_artifact_ref.semantic_content_hash
                if attempt.candidate_artifact_ref is not None
                else None,
                "attempt_receipt_ref": attempt.attempt_receipt_ref.model_dump(mode="json")
                if attempt.attempt_receipt_ref is not None
                else None,
                "attempt_receipt_hash": attempt.attempt_receipt_ref.semantic_content_hash
                if attempt.attempt_receipt_ref is not None
                else None,
                "reason_codes_json": list(attempt.reason_codes),
                "error_json": attempt.error_json,
                "started_at": attempt.started_at,
                "finished_at": attempt.finished_at,
            }
        )

    @staticmethod
    def _canonical_operation_attempt(attempt: HistoricalRangeOperationAttemptV1) -> Any:
        return canonicalize(
            {
                "attempt_id": attempt.attempt_id,
                "operation_id": attempt.operation_id,
                "attempt_no": attempt.attempt_no,
                "worker_id": attempt.worker_id,
                "lease_token": attempt.lease_token,
                "fencing_token": attempt.fencing_token,
                "status": attempt.status,
                "input_cursor_json": attempt.input_cursor_json,
                "result_cursor_json": attempt.result_cursor_json,
                "input_hash": attempt.input_hash,
                "result_hash": attempt.result_hash,
                "attempt_receipt_ref": attempt.attempt_receipt_ref.model_dump(mode="json")
                if attempt.attempt_receipt_ref is not None
                else None,
                "attempt_receipt_hash": attempt.attempt_receipt_ref.semantic_content_hash
                if attempt.attempt_receipt_ref is not None
                else None,
                "reason_codes_json": list(attempt.reason_codes),
                "error_json": attempt.error_json,
                "started_at": attempt.started_at,
                "finished_at": attempt.finished_at,
            }
        )

    @staticmethod
    def _repository_error(message: str, **context: Any) -> HistoricalRangeContractError:
        return HistoricalRangeContractError(
            REASON_REPOSITORY_CONFLICT,
            message,
            context=context,
        )
