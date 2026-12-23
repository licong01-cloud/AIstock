"""Durable bounded REFRESH_OUTCOMES application service."""

from __future__ import annotations

import logging
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import Event, Lock, Thread
from typing import Any, Callable, Protocol
from uuid import uuid4

import psycopg2

from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
from backend.services.advisory_historical_range.outcome_ref_set import (
    iter_outcome_refs, make_refresh_receipt, parse_refresh_receipt, receipt_upstream_refs,
)
from .outcome_fast_contract import CompactOutcomeArtifact, CompactOutcomeEnvelope
from backend.services.advisory_historical_range.canonical import canonicalize
from backend.services.advisory_historical_range.models import (
    HistoricalRangeArtifactKind,
    HistoricalRangeArtifactEnvelopeV1,
    HistoricalRangeArtifactRefV1,
    HistoricalRangeContractError,
    HistoricalRangeOperationAttemptV1,
    HistoricalRangeOperationRequestV1,
    HistoricalRangeOperationStatus,
    HistoricalRangeOperationType,
    HistoricalRangeOutcomeFactV1,
    HistoricalRangeOutcomeRefreshReceiptV1,
    HistoricalRangeOutcomeRefreshReceiptV2,
    HistoricalRangeOutcomeRefreshRequestV1,
    HistoricalRangeOutcomeStatus,
    HistoricalRangeOutcomeWorkItemV1,
    REASON_DATABASE_CAPACITY_EXHAUSTED,
    REASON_DATABASE_UNAVAILABLE,
    REASON_OUTCOME_CALCULATION_FAILED,
    REASON_OUTCOME_SOURCE_UNAVAILABLE,
    REASON_REPOSITORY_CONFLICT,
    derive_prefixed_id,
)
from backend.services.advisory_historical_range.outcome_projection import (
    HistoricalRangeOutcomeProjectionBuilder,
    HistoricalRangeProjectionResultV1,
)
from backend.services.advisory_historical_range.outcome_planner import (
    HistoricalRangeOutcomeSliceV1,
)
from backend.services.advisory_historical_range.outcome_source import HistoricalRangeOutcomeSourceError


logger = logging.getLogger(__name__)

_FINALIZATION_HEARTBEAT_MAX_SECONDS = 60.0


class HistoricalRangeOutcomeWorkPlanner(Protocol):
    def plan_slice(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        cursor: dict[str, Any] | None,
        limit: int,
    ) -> HistoricalRangeOutcomeSliceV1: ...


class HistoricalRangeOutcomeEvaluator(Protocol):
    def evaluate(self, work_item: HistoricalRangeOutcomeWorkItemV1) -> HistoricalRangeProjectionResultV1: ...


class HistoricalRangeSummaryCoordinator(Protocol):
    def refresh(
        self, *, range_run_id: str, assert_active: Callable[[], None] | None = None,
    ) -> HistoricalRangeArtifactRefV1 | None: ...


class HistoricalRangeOutcomeRepository(Protocol):
    def get_or_create_operation(self, request: HistoricalRangeOperationRequestV1) -> tuple[dict[str, Any], bool]: ...
    def transition_operation(self, **kwargs: Any) -> dict[str, Any]: ...
    def find_outcome_by_input(
        self, *, outcome_logical_id: str, outcome_input_hash: str
    ) -> HistoricalRangeOutcomeFactV1 | None: ...
    def load_latest_outcome(self, *, outcome_logical_id: str) -> HistoricalRangeOutcomeFactV1 | None: ...
    def find_outcomes_by_inputs(
        self, identities: tuple[tuple[str, str], ...],
    ) -> dict[tuple[str, str], HistoricalRangeOutcomeFactV1]: ...
    def load_latest_outcomes(self, outcome_logical_ids: tuple[str, ...]) -> dict[str, HistoricalRangeOutcomeFactV1]: ...
    def append_outcome(self, fact: HistoricalRangeOutcomeFactV1) -> bool: ...

    def append_outcomes(self, facts: tuple[HistoricalRangeOutcomeFactV1, ...]) -> tuple[bool, ...]: ...
    def list_operation_attempt_receipt_refs(self, *, operation_id: str) -> tuple[HistoricalRangeArtifactRefV1, ...]: ...


class _OutcomeChildLease:
    """One fenced child claim, including slow success AND failure finalization.

    The worker and heartbeat serialize cursor/CAS updates. The repository stops
    this guard only after receipt/closure validation, immediately before CAS.
    """

    def __init__(self, *, repository, operation, lease_seconds):
        self._repository = repository
        self._operation = dict(operation)
        self._duration = timedelta(seconds=lease_seconds)
        self._interval = min(_FINALIZATION_HEARTBEAT_MAX_SECONDS, max(0.1, lease_seconds / 3))
        self._stop = Event()
        self._lock = Lock()
        self._error: BaseException | None = None
        self._thread = Thread(target=self._run, name=f"ahr-outcome-child-{operation['operation_id']}", daemon=True)

    def start(self):
        self._thread.start()

    def check(self):
        with self._lock:
            if self._error is not None:
                raise self._error
            if self._operation["lease_expires_at"] <= datetime.now(UTC):
                raise HistoricalRangeContractError(REASON_REPOSITORY_CONFLICT, "outcome child lease expired")

    def renew(self, *, cursor=None, update_cursor=False):
        with self._lock:
            if self._error is not None:
                raise self._error
            current = self._operation
            if current["lease_expires_at"] <= datetime.now(UTC):
                raise HistoricalRangeContractError(REASON_REPOSITORY_CONFLICT, "cannot renew an expired outcome child claim")
            self._operation = self._repository.transition_operation(
                operation_id=str(current["operation_id"]),
                expected_row_version=int(current["row_version"]),
                target_status=HistoricalRangeOperationStatus.RUNNING,
                attempt_no=int(current["attempt_no"]),
                worker_id=str(current["worker_id"]), lease_token=str(current["lease_token"]),
                lease_expires_at=max(datetime.now(UTC) + self._duration, current["lease_expires_at"] + timedelta(microseconds=1)),
                fencing_token=int(current["fencing_token"]),
                stable_keyset_cursor_json=cursor if update_cursor else current.get("stable_keyset_cursor_json"),
            )
            return dict(self._operation)

    def _run(self):
        while not self._stop.wait(self._interval):
            try:
                self.renew()
            except BaseException as exc:
                with self._lock:
                    self._error = exc
                self._stop.set()
                return

    def close(self):
        self._stop.set()
        self._thread.join()
        with self._lock:
            return dict(self._operation)

    def finish(self):
        current = self.close()
        self.check()
        return current


class HistoricalRangeOutcomeApplicationService:
    def __init__(
        self,
        *,
        repository: HistoricalRangeOutcomeRepository,
        artifact_store: HistoricalRangeArtifactStore,
        planner: HistoricalRangeOutcomeWorkPlanner,
        evaluator: HistoricalRangeOutcomeEvaluator,
        summary_coordinator: HistoricalRangeSummaryCoordinator | None = None,
        projection_builder: HistoricalRangeOutcomeProjectionBuilder | None = None,
        bundle_writes: bool = False,
    ) -> None:
        self._repository = repository
        self._artifact_store = artifact_store
        self._planner = planner
        self._evaluator = evaluator
        self._summary_coordinator = summary_coordinator
        self._projection_builder = projection_builder or HistoricalRangeOutcomeProjectionBuilder()
        self._bundle_writes = bundle_writes

    def refresh_until_stable_boundary(
        self,
        *,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        resolved_request_hash: str,
        worker_id: str,
    ) -> tuple[HistoricalRangeOutcomeRefreshReceiptV1 | HistoricalRangeOutcomeRefreshReceiptV2, HistoricalRangeArtifactRefV1]:
        if request.summary_mode == "ONLY" and self._summary_coordinator is None:
            raise ValueError("summary-only requires a real summary coordinator")
        if request.calculation_upgrade_evidence_ref is not None:
            proof = self._artifact_store.load_readonly(request.calculation_upgrade_evidence_ref)
            if (proof.resolved_request_hash != resolved_request_hash
                    or proof.payload_schema_version != "advisory_hr_list_member_calculation_upgrade_v1"
                    or len(request.range_run_ids) != 1
                    or proof.payload != {"range_run_id": request.range_run_ids[0],
                        "policy_bundle_hash": request.policy_bundle_hash,
                        "predecessor_contract_version": "advisory_phase1r_r4_outcome_v1",
                        "successor_contract_version": request.outcome_contract_version,
                        "successor_producer_code_hash": request.producer_code_hash,
                        "reason": "ADVISORY_HR_HOLD_MEMBER_AND_BENCHMARK_CORRECTION"}):
                raise ValueError("automatic calculation upgrade evidence differs from the exact refresh scope")
        operation_request = HistoricalRangeOperationRequestV1(
            operation_id=derive_prefixed_id(
                "ahrop",
                {
                    "batch_id": request.batch_id,
                    "operation_type": HistoricalRangeOperationType.REFRESH_OUTCOMES_RUN.value,
                    "idempotency_key": request.operation_idempotency_key,
                },
            ),
            batch_id=request.batch_id,
            operation_type=HistoricalRangeOperationType.REFRESH_OUTCOMES_RUN,
            operation_idempotency_key=request.operation_idempotency_key,
            request_payload_sha256=str(request.request_hash),
            expected_row_version=request.expected_batch_row_version,
        )
        operation, idempotent = self._repository.get_or_create_operation(operation_request)
        if (
            idempotent
            and operation.get("result_ref") is not None
            and str(operation.get("status"))
            in {
                HistoricalRangeOperationStatus.COMPLETED.value,
                HistoricalRangeOperationStatus.FAILED.value,
            }
        ):
            ref = HistoricalRangeArtifactRefV1.model_validate(operation["result_ref"])
            envelope = self._artifact_store.load(ref)
            receipt = parse_refresh_receipt(envelope.payload)
            if receipt.request_hash != request.request_hash:
                raise ValueError("exact retry receipt differs from refresh request")
            return receipt, ref
        outcome_refs, summary_refs, recovery_cursor = self._load_prior_attempt_outputs(
            operation_id=operation_request.operation_id,
            request=request,
            resolved_request_hash=resolved_request_hash,
        )
        operation = self._claim(
            operation=operation,
            request=request,
            resolved_request_hash=resolved_request_hash,
            worker_id=worker_id,
            recovery_cursor=recovery_cursor,
            outcome_refs=outcome_refs,
            summary_refs=summary_refs,
        )
        attempt_no = int(operation["attempt_no"])
        fencing_token = int(operation["fencing_token"])
        lease_token = str(operation["lease_token"])
        started_at = datetime.now(UTC)
        cursor = operation.get("stable_keyset_cursor_json")
        processed_count = len(outcome_refs)
        touched_runs: set[str] = (
            set(request.range_run_ids)
            if self._summary_coordinator is not None
            else set()
        )
        current_item: HistoricalRangeOutcomeWorkItemV1 | None = None
        lease = _OutcomeChildLease(repository=self._repository, operation=operation, lease_seconds=request.lease_seconds)
        lease.start()

        def remember_outcome(ref: HistoricalRangeArtifactRefV1) -> None:
            nonlocal processed_count
            identity = ref.semantic_content_hash
            if identity not in outcome_refs:
                outcome_refs[identity] = ref
                processed_count += 1

        candidate_planner = getattr(self._planner, "plan_initial_candidate_slice", None)
        candidate_submitter = getattr(self._evaluator, "submit_initial_slice", None)
        candidate_finisher = getattr(self._evaluator, "finish_initial_slice", None)
        candidate_prepare = getattr(self._repository, "prepare_candidate_append", None)
        candidate_commit = getattr(self._repository, "commit_candidate_append", None)
        split_candidate_append = callable(candidate_prepare) and callable(candidate_commit)
        parallel_possible = bool(
            self._bundle_writes and candidate_planner and candidate_submitter and candidate_finisher
            and not request.requested_outcome_logical_ids and request.correction_reason is None
            and request.summary_mode != "ONLY"
        )
        parallel_enabled = parallel_possible
        parallel_queue = deque()
        parallel_scan_cursor = cursor
        parallel_writer = None
        parallel_preparer = None
        next_preparation = None

        def queue_candidate_slice():
            nonlocal parallel_enabled, parallel_scan_cursor
            if not parallel_enabled:
                return
            lease.check()
            try:
                planned = candidate_planner(request=request, cursor=parallel_scan_cursor,
                                            limit=request.max_items_per_slice)
                if planned is None or not planned.items:
                    parallel_enabled = False
                    return
                # The initial-candidate planner verified that every logical
                # ID is new in its DB snapshot. The worker derives the source
                # input hash, and COPY enforces exact concurrent conflicts.
                future = candidate_submitter(
                    planned.items, resolved_request_hash=resolved_request_hash, request_hash=str(request.request_hash),
                    artifact_root=self._artifact_store.root,
                )
                if future is None:
                    parallel_enabled = False
                    return
                parallel_queue.append((planned, future))
                parallel_scan_cursor = planned.next_cursor
                if planned.exhausted:
                    parallel_enabled = False
            except Exception:
                # Prefetch has no database side effects. The ordinary loop
                # will encounter and classify the same source/contract error.
                logger.exception("initial candidate prefetch stopped; continuing the ordered outcome path")
                parallel_enabled = False

        def append_candidate_slice(transport):
            lease.check()
            return self._repository.append_candidate_transport(transport)

        def prepare_candidate_slice(planned, future):
            lease.check()
            transport = candidate_finisher(future, planned.items, resolved_request_hash=resolved_request_hash)
            if transport is None:
                return None
            return candidate_prepare(transport) if split_candidate_append else transport

        def commit_candidate_slice(prepared):
            lease.check()
            return candidate_commit(prepared) if split_candidate_append else append_candidate_slice(prepared)

        try:
            while request.summary_mode != "ONLY":
                lease.check()
                if parallel_enabled and not parallel_queue:
                    for _ in range(3):
                        queue_candidate_slice()
                if parallel_queue:
                    planned, future = parallel_queue.popleft()
                    current_item = planned.items[0]
                    if next_preparation is None:
                        prepared = prepare_candidate_slice(planned, future)
                    else:
                        prepared = next_preparation.result()
                        next_preparation = None
                    if prepared is not None:
                        if parallel_writer is None:
                            parallel_writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="advisory-outcome-append")
                        committed = parallel_writer.submit(commit_candidate_slice, prepared)
                        # The writer owns the current validated slice. Prepare
                        # at most one later independent candidate slice while
                        # its transaction commits; the cursor advances in order.
                        queue_candidate_slice()
                        if split_candidate_append and parallel_queue:
                            if parallel_preparer is None:
                                parallel_preparer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="advisory-outcome-prepare")
                            next_planned, next_future = parallel_queue[0]
                            next_preparation = parallel_preparer.submit(prepare_candidate_slice, next_planned, next_future)
                        published, metrics = committed.result()
                        self._evaluator.parallel_worker_metrics.append(metrics)
                        remember_compact = getattr(self._artifact_store, "remember_compact_outcome", None)
                        for fact, stored in published:
                            if remember_compact is not None:
                                remember_compact(fact)
                            remember_outcome(stored.ref)
                            touched_runs.add(stored.envelope.range_run_id)
                        del prepared, published, committed
                        cursor = planned.next_cursor
                        if planned.exhausted:
                            break
                        operation = lease.renew(cursor=cursor, update_cursor=True)
                        if not parallel_enabled and not parallel_queue:
                            self._evaluator.release_valuation_sources()
                        continue
                    parallel_enabled = False
                    parallel_queue.clear()
                    close_parallel = getattr(self._evaluator, "close_parallel", None)
                    if close_parallel is not None:
                        close_parallel()
                planned = self._planner.plan_slice(
                    request=request,
                    cursor=cursor,
                    limit=request.max_items_per_slice,
                )
                begin_evaluation = getattr(self._evaluator, "begin_slice", None)
                if begin_evaluation is not None:
                    begin_evaluation()
                identities = tuple((str(item.outcome_logical_id), str(item.outcome_input_hash)) for item in planned.items)
                exact_outcomes = self._repository.find_outcomes_by_inputs(identities)
                predecessors = self._repository.load_latest_outcomes(tuple(
                    logical_id for logical_id, input_hash in identities
                    if (logical_id, input_hash) not in exact_outcomes
                ))
                pending_outcomes: list[tuple[Any, HistoricalRangeArtifactRefV1]] = []
                pending_envelopes = []

                def flush_pending_outcomes() -> None:
                    if not pending_outcomes and not pending_envelopes:
                        return
                    lease.check()
                    if pending_envelopes:
                        stored_batch = self._artifact_store.publish_outcome_bundle(
                            tuple(item[-1] for item in pending_envelopes)
                        )
                        for offset in range(0, len(pending_envelopes), 5000):
                            prepared = pending_envelopes[offset:offset + 5000]
                            published = stored_batch[offset:offset + 5000]
                            facts = tuple(
                                self._projection_builder.build_fact_from_payload(
                                    work_item=work_item, outcome_json=stored.envelope.payload,
                                    outcome_artifact_ref=stored.ref, outcome_version=version, predecessor=predecessor,
                                    compact_artifact=compact_artifact,
                                )
                                for (work_item, version, predecessor, compact_artifact, _), stored in zip(prepared, published, strict=True)
                            )
                            self._repository.append_published_outcomes(facts, published)
                            remember_compact = getattr(self._artifact_store, "remember_compact_outcome", None)
                            for fact, stored in zip(facts, published, strict=True):
                                if remember_compact is not None:
                                    remember_compact(fact)
                                remember_outcome(stored.ref)
                        pending_envelopes.clear()
                    else:
                        self._repository.append_outcomes(tuple(fact for fact, _ in pending_outcomes))
                    for _fact, ref in pending_outcomes:
                        remember_outcome(ref)
                    pending_outcomes.clear()

                for item in planned.items:
                    lease.check()
                    current_item = item
                    touched_runs.add(item.range_run_id)
                    logical_id = str(item.outcome_logical_id)
                    existing = exact_outcomes.get((logical_id, str(item.outcome_input_hash)))
                    if existing is not None:
                        remember_outcome(existing.outcome_artifact_ref)
                        continue
                    predecessor = predecessors.get(logical_id)
                    try:
                        result = self._evaluator.evaluate(item)
                    except HistoricalRangeOutcomeSourceError:
                        flush_pending_outcomes()
                        raise
                    except HistoricalRangeContractError:
                        flush_pending_outcomes()
                        raise
                    except (
                        psycopg2.OperationalError,
                        psycopg2.InterfaceError,
                        psycopg2.errors.SerializationFailure,
                        psycopg2.errors.DeadlockDetected,
                        psycopg2.errors.LockNotAvailable,
                    ) as error:
                        logger.exception(
                            "historical_range_outcome_database_unavailable_during_evaluation "
                            "operation_id=%s range_run_id=%s subject_type=%s "
                            "subject_id=%s projection=%s horizon_trade_days=%s error_type=%s",
                            operation_request.operation_id,
                            item.range_run_id,
                            item.subject_type.value,
                            item.subject_id,
                            item.projection.value,
                            item.horizon_trade_days,
                            type(error).__name__,
                        )
                        flush_pending_outcomes()
                        raise HistoricalRangeContractError(
                            REASON_DATABASE_UNAVAILABLE,
                            "database became unavailable during outcome evaluation",
                        ) from error
                    except Exception as error:
                        logger.exception(
                            "historical_range_outcome_calculation_failed operation_id=%s range_run_id=%s subject_id=%s",
                            operation_request.operation_id,
                            item.range_run_id,
                            item.subject_id,
                        )
                        result = HistoricalRangeProjectionResultV1(
                            projection_group=item.projection,
                            evaluation_window_type=item.evaluation_window_type,
                            horizon_trade_days=item.horizon_trade_days,
                            maturity_status=HistoricalRangeOutcomeStatus.FAILED,
                            reason_codes=(REASON_OUTCOME_CALCULATION_FAILED, type(error).__name__),
                        )
                    if (
                        predecessor is not None
                        and item.revision_reason.value == "MATURITY_ADVANCE"
                        and result.maturity_status is predecessor.maturity_status
                    ):
                        remember_outcome(predecessor.outcome_artifact_ref)
                        continue
                    version = 1 if predecessor is None else predecessor.outcome_version + 1
                    artifact = self._projection_builder.build_artifact(
                        work_item=item,
                        result=result,
                        outcome_version=version,
                        predecessor=predecessor,
                    )
                    if self._bundle_writes:
                        compact_artifact = artifact if isinstance(artifact, CompactOutcomeArtifact) else None
                        if compact_artifact is not None:
                            envelope = CompactOutcomeEnvelope.create(
                                compact_artifact, producer_contract_version=item.outcome_contract_version,
                                resolved_request_hash=resolved_request_hash, range_run_id=item.range_run_id,
                            )
                            # The fact digest can stream the already published
                            # envelope's payload segment, without a second retained body.
                            compact_artifact = replace(compact_artifact, payload_bytes=envelope.payload_view())
                        else:
                            envelope = HistoricalRangeArtifactEnvelopeV1(
                                artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
                                producer_contract_version=item.outcome_contract_version,
                                payload_schema_version=artifact.schema_version,
                                resolved_request_hash=resolved_request_hash,
                                payload=canonicalize(artifact.model_dump(mode="python")),
                                range_run_id=item.range_run_id,
                                upstream_refs=artifact.direct_upstream_refs,
                            )
                        pending_envelopes.append((item, version, predecessor, compact_artifact, envelope))
                        continue
                    stored = self._artifact_store.publish_payload(
                        artifact_kind=HistoricalRangeArtifactKind.OUTCOME,
                        producer_contract_version=item.outcome_contract_version,
                        payload_schema_version=artifact.schema_version,
                        resolved_request_hash=resolved_request_hash,
                        payload=canonicalize(artifact.model_dump(mode="python")),
                        range_run_id=item.range_run_id,
                        upstream_refs=artifact.direct_upstream_refs,
                    )
                    fact = self._projection_builder.build_fact(
                        work_item=item,
                        result=result,
                        artifact=artifact,
                        outcome_artifact_ref=stored.ref,
                        outcome_version=version,
                        predecessor=predecessor,
                    )
                    pending_outcomes.append((fact, stored.ref))
                flush_pending_outcomes()
                cursor = planned.next_cursor
                if planned.exhausted:
                    break
                operation = lease.renew(cursor=cursor, update_cursor=True)
                if (parallel_possible and planned.items and not parallel_queue
                        and planned.items[-1].subject_type.value == "EPISODE"):
                    # Initial HOLD-member valuation follows the lifecycle phase.
                    # It is independent of list/range aggregate publication.
                    parallel_scan_cursor = cursor
                    parallel_enabled = True
            release_valuation = getattr(self._evaluator, "release_valuation_sources", None)
            if release_valuation is not None:
                release_valuation()
            if self._summary_coordinator is not None and request.summary_mode != "DEFER":
                for range_run_id in sorted(touched_runs):
                    lease.check()
                    ref = self._summary_coordinator.refresh(range_run_id=range_run_id, assert_active=lease.check)
                    lease.check()
                    if request.summary_mode == "ONLY" and ref is None:
                        raise ValueError("summary-only refresh produced no SUMMARY ref")
                    if ref is not None:
                        if ref.artifact_kind is not HistoricalRangeArtifactKind.SUMMARY:
                            raise ValueError("summary coordinator returned a non-SUMMARY ref")
                        summary_refs[ref.semantic_content_hash] = ref
            receipt = make_refresh_receipt(self._artifact_store, compact=self._bundle_writes,
                operation_id=operation_request.operation_id,
                request_hash=str(request.request_hash),
                status="COMPLETED",
                processed_count=processed_count,
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                summary_deferred=request.summary_mode == "DEFER",
            )
            return self._finish(
                operation=operation,
                finalize_lease=lease.finish,
                receipt=receipt,
                resolved_request_hash=resolved_request_hash,
                worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                attempt_no=attempt_no,
                started_at=started_at,
                target_status=HistoricalRangeOperationStatus.COMPLETED,
                cursor=None,
                error_json=None,
            )
        except (
            psycopg2.OperationalError,
            psycopg2.InterfaceError,
            psycopg2.errors.SerializationFailure,
            psycopg2.errors.DeadlockDetected,
            psycopg2.errors.LockNotAvailable,
        ) as error:
            logger.exception(
                "historical_range_outcome_database_unavailable operation_id=%s "
                "error_type=%s",
                operation_request.operation_id,
                type(error).__name__,
            )
            return self._retryable(
                operation=operation,
                finalize_lease=lease.finish,
                request=request,
                resolved_request_hash=resolved_request_hash,
                worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                attempt_no=attempt_no,
                started_at=started_at,
                processed_count=processed_count,
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                reason_code=REASON_DATABASE_UNAVAILABLE,
            )
        except HistoricalRangeOutcomeSourceError as error:
            receipt = make_refresh_receipt(self._artifact_store, compact=self._bundle_writes,
                operation_id=operation_request.operation_id,
                request_hash=str(request.request_hash),
                status="WAITING_INPUT",
                stable_keyset_cursor=cursor,
                processed_count=processed_count,
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                reason_codes=(error.reason_code or REASON_OUTCOME_SOURCE_UNAVAILABLE,),
            )
            return self._finish(
                operation=operation,
                finalize_lease=lease.finish,
                receipt=receipt,
                resolved_request_hash=resolved_request_hash,
                worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                attempt_no=attempt_no,
                started_at=started_at,
                target_status=HistoricalRangeOperationStatus.WAITING_INPUT,
                cursor=receipt.stable_keyset_cursor,
                error_json=None,
            )
        except HistoricalRangeContractError as error:
            if error.reason_code in {
                REASON_DATABASE_CAPACITY_EXHAUSTED,
                REASON_DATABASE_UNAVAILABLE,
            }:
                logger.exception(
                    "historical_range_outcome_database_contract_unavailable "
                    "operation_id=%s reason_code=%s error_type=%s",
                    operation_request.operation_id,
                    error.reason_code,
                    type(error).__name__,
                )
                return self._retryable(
                    operation=operation,
                    finalize_lease=lease.finish,
                    request=request,
                    resolved_request_hash=resolved_request_hash,
                    worker_id=worker_id,
                    lease_token=lease_token,
                    fencing_token=fencing_token,
                    attempt_no=attempt_no,
                    started_at=started_at,
                    processed_count=processed_count,
                    outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                    summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                    reason_code=error.reason_code,
                )
            return self._fail(
                operation=operation,
                finalize_lease=lease.finish,
                request=request,
                resolved_request_hash=resolved_request_hash,
                worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                attempt_no=attempt_no,
                started_at=started_at,
                processed_count=processed_count,
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                reason_code=error.reason_code,
                error_type=type(error).__name__,
            )
        except Exception as error:
            logger.exception(
                "historical_range_outcome_refresh_unhandled operation_id=%s "
                "range_run_id=%s subject_type=%s subject_id=%s projection=%s "
                "evaluation_window_type=%s horizon_trade_days=%s",
                operation_request.operation_id,
                current_item.range_run_id if current_item is not None else None,
                current_item.subject_type.value if current_item is not None else None,
                current_item.subject_id if current_item is not None else None,
                current_item.projection.value if current_item is not None else None,
                current_item.evaluation_window_type.value if current_item is not None else None,
                current_item.horizon_trade_days if current_item is not None else None,
            )
            return self._fail(
                operation=operation,
                finalize_lease=lease.finish,
                request=request,
                resolved_request_hash=resolved_request_hash,
                worker_id=worker_id,
                lease_token=lease_token,
                fencing_token=fencing_token,
                attempt_no=attempt_no,
                started_at=started_at,
                processed_count=processed_count,
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                reason_code=REASON_OUTCOME_CALCULATION_FAILED,
                error_type=type(error).__name__,
            )
        finally:
            if parallel_preparer is not None:
                parallel_preparer.shutdown(wait=True)
            if parallel_writer is not None:
                parallel_writer.shutdown(wait=True)
            lease.close()
            close_parallel = getattr(self._evaluator, "close_parallel", None)
            if close_parallel is not None:
                close_parallel()
            release_compact = getattr(self._artifact_store, "release_compact_outcomes", None)
            if release_compact is not None:
                release_compact()

    def _load_prior_attempt_outputs(
        self,
        *,
        operation_id: str,
        request: HistoricalRangeOutcomeRefreshRequestV1,
        resolved_request_hash: str,
    ) -> tuple[
        dict[str, HistoricalRangeArtifactRefV1],
        dict[str, HistoricalRangeArtifactRefV1],
        dict[str, Any] | None,
    ]:
        outcome_refs: dict[str, HistoricalRangeArtifactRefV1] = {}
        summary_refs: dict[str, HistoricalRangeArtifactRefV1] = {}
        recovery_cursor: dict[str, Any] | None = None
        for ref in self._repository.list_operation_attempt_receipt_refs(operation_id=operation_id):
            if ref.artifact_kind is not HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT:
                raise ValueError("outcome operation prior attempt has an invalid receipt kind")
            envelope = self._artifact_store.load(ref)
            receipt = parse_refresh_receipt(envelope.payload)
            if (
                envelope.resolved_request_hash != resolved_request_hash
                or receipt.operation_id != operation_id
                or receipt.request_hash != request.request_hash
            ):
                raise ValueError("outcome prior-attempt receipt differs from the exact request")
            for outcome_ref in iter_outcome_refs(self._artifact_store, receipt):
                outcome_refs[outcome_ref.semantic_content_hash] = outcome_ref
            for summary_ref in receipt.summary_refs:
                summary_refs[summary_ref.semantic_content_hash] = summary_ref
            recovery_cursor = receipt.stable_keyset_cursor
        return outcome_refs, summary_refs, recovery_cursor

    def _claim(
        self,
        *,
        operation: dict[str, Any],
        request: HistoricalRangeOutcomeRefreshRequestV1,
        resolved_request_hash: str,
        worker_id: str,
        recovery_cursor: dict[str, Any] | None,
        outcome_refs: dict[str, HistoricalRangeArtifactRefV1],
        summary_refs: dict[str, HistoricalRangeArtifactRefV1],
    ) -> dict[str, Any]:
        expired_attempt = None
        replace_cursor = False
        claim_cursor = operation.get("stable_keyset_cursor_json")
        if str(operation["status"]) == HistoricalRangeOperationStatus.RUNNING.value:
            lease_expires_at = operation.get("lease_expires_at")
            if lease_expires_at is None or lease_expires_at > datetime.now(UTC):
                raise HistoricalRangeContractError(
                    REASON_REPOSITORY_CONFLICT,
                    "REFRESH_OUTCOMES operation already has an active lease",
                )
            expired_receipt = make_refresh_receipt(self._artifact_store, compact=self._bundle_writes,
                operation_id=str(operation["operation_id"]),
                request_hash=str(request.request_hash),
                status="RETRYABLE_FAILED",
                stable_keyset_cursor=recovery_cursor,
                processed_count=len(outcome_refs),
                outcome_refs=tuple(outcome_refs[key] for key in sorted(outcome_refs)),
                summary_refs=tuple(summary_refs[key] for key in sorted(summary_refs)),
                reason_codes=(REASON_REPOSITORY_CONFLICT,),
            )
            expired_upstream = receipt_upstream_refs(expired_receipt)
            stored = self._artifact_store.publish_payload(
                artifact_kind=HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT,
                producer_contract_version="advisory_phase1r_r4_outcome_refresh_v1",
                payload_schema_version=expired_receipt.schema_version,
                resolved_request_hash=resolved_request_hash,
                payload=expired_receipt.model_dump(mode="json"),
                upstream_refs=expired_upstream,
            )
            expired_at = datetime.now(UTC)
            expired_attempt = HistoricalRangeOperationAttemptV1(
                attempt_id=derive_prefixed_id(
                    "ahropa",
                    {
                        "operation_id": operation["operation_id"],
                        "attempt_no": operation["attempt_no"],
                        "fencing_token": operation["fencing_token"],
                    },
                ),
                operation_id=str(operation["operation_id"]),
                attempt_no=int(operation["attempt_no"]),
                worker_id=str(operation["worker_id"]),
                lease_token=str(operation["lease_token"]),
                fencing_token=int(operation["fencing_token"]),
                status=HistoricalRangeOperationStatus.RETRYABLE_FAILED.value,
                input_cursor_json=recovery_cursor,
                result_cursor_json=recovery_cursor,
                input_hash=str(request.request_hash),
                result_hash=stored.ref.semantic_content_hash,
                attempt_receipt_ref=stored.ref,
                reason_codes=(REASON_REPOSITORY_CONFLICT,),
                error_json={
                    "reason_code": REASON_REPOSITORY_CONFLICT,
                    "error_type": "LeaseExpired",
                },
                started_at=operation.get("started_at") or expired_at,
                finished_at=expired_at,
            )
            claim_cursor = recovery_cursor
            replace_cursor = True
        return self._repository.transition_operation(
            operation_id=str(operation["operation_id"]),
            expected_row_version=int(operation["row_version"]),
            target_status=HistoricalRangeOperationStatus.RUNNING,
            attempt_no=int(operation["attempt_no"]) + 1,
            worker_id=worker_id,
            lease_token=uuid4().hex,
            lease_expires_at=datetime.now(UTC) + timedelta(seconds=request.lease_seconds),
            fencing_token=int(operation.get("fencing_token") or 0) + 1,
            stable_keyset_cursor_json=claim_cursor,
            replace_stable_keyset_cursor=replace_cursor,
            started_at=datetime.now(UTC),
            expired_attempt=expired_attempt,
        )

    def _finish(
        self,
        *,
        operation: dict[str, Any],
        receipt: HistoricalRangeOutcomeRefreshReceiptV1 | HistoricalRangeOutcomeRefreshReceiptV2,
        resolved_request_hash: str,
        worker_id: str,
        lease_token: str,
        fencing_token: int,
        attempt_no: int,
        started_at: datetime,
        target_status: HistoricalRangeOperationStatus,
        cursor: dict[str, Any] | None,
        error_json: dict[str, Any] | None,
        finalize_lease: Callable[[], dict[str, Any]] | None = None,
    ) -> tuple[HistoricalRangeOutcomeRefreshReceiptV1 | HistoricalRangeOutcomeRefreshReceiptV2, HistoricalRangeArtifactRefV1]:
        upstream = receipt_upstream_refs(receipt)
        stored = self._artifact_store.publish_payload(
            artifact_kind=HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT,
            producer_contract_version="advisory_phase1r_r4_outcome_refresh_v1",
            payload_schema_version=receipt.schema_version,
            resolved_request_hash=resolved_request_hash,
            payload=receipt.model_dump(mode="json"),
            upstream_refs=upstream,
        )
        finished_at = datetime.now(UTC)
        attempt = HistoricalRangeOperationAttemptV1(
            attempt_id=derive_prefixed_id(
                "ahropa",
                {"operation_id": receipt.operation_id, "attempt_no": attempt_no, "fencing_token": fencing_token},
            ),
            operation_id=receipt.operation_id,
            attempt_no=attempt_no,
            worker_id=worker_id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            status=target_status.value,
            input_cursor_json=operation.get("stable_keyset_cursor_json"),
            result_cursor_json=cursor,
            input_hash=receipt.request_hash,
            result_hash=stored.ref.semantic_content_hash,
            attempt_receipt_ref=stored.ref,
            reason_codes=receipt.reason_codes,
            error_json=error_json,
            started_at=started_at,
            finished_at=finished_at,
        )
        self._repository.transition_operation(
            operation_id=receipt.operation_id,
            finalize_lease=finalize_lease,
            expected_row_version=int(operation["row_version"]),
            target_status=target_status,
            attempt_no=attempt_no,
            fencing_token=fencing_token,
            stable_keyset_cursor_json=cursor,
            result_status=receipt.status,
            result_ref=stored.ref,
            error_json=error_json,
            finished_at=finished_at
            if target_status in {HistoricalRangeOperationStatus.COMPLETED, HistoricalRangeOperationStatus.FAILED}
            else None,
            attempt=attempt,
        )
        return receipt, stored.ref

    def _fail(
        self,
        *,
        operation: dict[str, Any],
        request: HistoricalRangeOutcomeRefreshRequestV1,
        resolved_request_hash: str,
        worker_id: str,
        lease_token: str,
        fencing_token: int,
        attempt_no: int,
        started_at: datetime,
        processed_count: int,
        outcome_refs: tuple[HistoricalRangeArtifactRefV1, ...],
        summary_refs: tuple[HistoricalRangeArtifactRefV1, ...],
        reason_code: str,
        error_type: str,
        finalize_lease: Callable[[], dict[str, Any]] | None = None,
    ) -> tuple[HistoricalRangeOutcomeRefreshReceiptV1 | HistoricalRangeOutcomeRefreshReceiptV2, HistoricalRangeArtifactRefV1]:
        error_json = {"reason_code": reason_code, "error_type": error_type}
        logger.error(
            "historical_range_outcome_refresh_failed operation_id=%s reason_code=%s error_type=%s",
            operation["operation_id"],
            reason_code,
            error_type,
        )
        receipt = make_refresh_receipt(self._artifact_store, compact=self._bundle_writes,
            operation_id=str(operation["operation_id"]),
            request_hash=str(request.request_hash),
            status="FAILED",
            stable_keyset_cursor=operation.get("stable_keyset_cursor_json"),
            processed_count=processed_count,
            outcome_refs=outcome_refs,
            summary_refs=summary_refs,
            reason_codes=(reason_code,),
        )
        return self._finish(
            operation=operation,
            finalize_lease=finalize_lease,
            receipt=receipt,
            resolved_request_hash=resolved_request_hash,
            worker_id=worker_id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            attempt_no=attempt_no,
            started_at=started_at,
            target_status=HistoricalRangeOperationStatus.FAILED,
            cursor=receipt.stable_keyset_cursor,
            error_json=error_json,
        )

    def _retryable(
        self,
        *,
        operation: dict[str, Any],
        request: HistoricalRangeOutcomeRefreshRequestV1,
        resolved_request_hash: str,
        worker_id: str,
        lease_token: str,
        fencing_token: int,
        attempt_no: int,
        started_at: datetime,
        processed_count: int,
        outcome_refs: tuple[HistoricalRangeArtifactRefV1, ...],
        summary_refs: tuple[HistoricalRangeArtifactRefV1, ...],
        reason_code: str,
        finalize_lease: Callable[[], dict[str, Any]] | None = None,
    ) -> tuple[HistoricalRangeOutcomeRefreshReceiptV1 | HistoricalRangeOutcomeRefreshReceiptV2, HistoricalRangeArtifactRefV1]:
        cursor = operation.get("stable_keyset_cursor_json")
        receipt = make_refresh_receipt(self._artifact_store, compact=self._bundle_writes,
            operation_id=str(operation["operation_id"]),
            request_hash=str(request.request_hash),
            status="RETRYABLE_FAILED",
            stable_keyset_cursor=cursor,
            processed_count=processed_count,
            outcome_refs=outcome_refs,
            summary_refs=summary_refs,
            reason_codes=(reason_code,),
        )
        stored = self._artifact_store.publish_payload(
            artifact_kind=HistoricalRangeArtifactKind.OUTCOME_REFRESH_RECEIPT,
            producer_contract_version="advisory_phase1r_r4_outcome_refresh_v1",
            payload_schema_version=receipt.schema_version,
            resolved_request_hash=resolved_request_hash,
            payload=receipt.model_dump(mode="json"),
            upstream_refs=receipt_upstream_refs(receipt),
        )
        finished_at = datetime.now(UTC)
        error_json = {
            "reason_code": reason_code,
            "error_type": (
                "DatabaseUnavailable" if reason_code == REASON_DATABASE_UNAVAILABLE else "RetryableCapacityError"
            ),
        }
        attempt = HistoricalRangeOperationAttemptV1(
            attempt_id=derive_prefixed_id(
                "ahropa",
                {"operation_id": receipt.operation_id, "attempt_no": attempt_no, "fencing_token": fencing_token},
            ),
            operation_id=receipt.operation_id,
            attempt_no=attempt_no,
            worker_id=worker_id,
            lease_token=lease_token,
            fencing_token=fencing_token,
            status=HistoricalRangeOperationStatus.RETRYABLE_FAILED.value,
            input_cursor_json=operation.get("stable_keyset_cursor_json"),
            result_cursor_json=cursor,
            input_hash=receipt.request_hash,
            result_hash=stored.ref.semantic_content_hash,
            attempt_receipt_ref=stored.ref,
            reason_codes=(reason_code,),
            error_json=error_json,
            started_at=started_at,
            finished_at=finished_at,
        )
        self._repository.transition_operation(
            operation_id=receipt.operation_id,
            expected_row_version=int(operation["row_version"]),
            target_status=HistoricalRangeOperationStatus.RETRYABLE_FAILED,
            attempt_no=attempt_no,
            fencing_token=fencing_token,
            stable_keyset_cursor_json=cursor,
            error_json=error_json,
            attempt=attempt,
            finalize_lease=finalize_lease,
        )
        return receipt, stored.ref
