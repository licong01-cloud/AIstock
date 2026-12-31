"""Read implementations. Resolve repository dependencies through the live facade."""

from __future__ import annotations


def _impl_find_existing_source_planning_batch(_origin, /, self, *, request, accept_previous_database_default):
    accepted_hashes = {request.user_request_semantic_hash}
    if accept_previous_database_default and request.selection_input_source_mode == "FILE_THEN_DATABASE":
        accepted_hashes.add(_origin.canonical_json_sha256(
            {**request.semantic_payload(), "selection_input_source_mode": "DATABASE_ONLY"}))
    with self._conn_factory() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT batch.* FROM app.advisory_historical_range_request_key AS request_key
                    JOIN app.advisory_historical_range_batch AS batch ON batch.batch_id = request_key.batch_id
                    WHERE request_key.client_idempotency_key = %s
                    """, (request.client_idempotency_key,))
            row = cur.fetchone()
            if row is None:
                return None
            if row["user_request_semantic_hash"] not in accepted_hashes:
                raise _origin.HistoricalRangeContractError(_origin.REASON_IDEMPOTENCY_CONFLICT,
                    "same client key has different source-mode/user semantics")
            ref = _origin.HistoricalRangeArtifactRefV1.model_validate(row["requirement_plan_ref"])
            plan = _origin.HistoricalRangeSourceRequirementPlanV1.model_validate(
                self._artifact_store.load_planning(ref).payload)
            if plan.request.continuation != request.continuation:
                raise _origin.HistoricalRangeContractError(_origin.REASON_IDEMPOTENCY_CONFLICT,
                    "same client key has a different continuation source")
            self._assert_planning_batch_matches(existing=dict(row), plan=plan,
                artifacts=_origin.HistoricalRangePlanningArtifactBindingsV1(
                    requirement_plan_ref=ref, artifact_root_identity_hash=self._artifact_store.root_identity_hash))
            if (plan.request.user_request_semantic_hash != row["user_request_semantic_hash"]
                    or row["artifact_root_identity_hash"] != self._artifact_store.root_identity_hash):
                raise _origin.HistoricalRangeContractError(_origin.REASON_IDEMPOTENCY_CONFLICT,
                    "stored source planning request/root differs from this consumer")
            from .task_input_sources import validate_program_source_plan

            for program in plan.frozen_programs:
                if program.selection_input_source_plan is None:
                    raise _origin.HistoricalRangeContractError(_origin.REASON_IDEMPOTENCY_CONFLICT,
                        "stored source-mode task is missing its frozen source plan")
                validate_program_source_plan(program=program, date_plan=plan.date_plan,
                                             request=None if plan.request.continuation else plan.request)
            result = self._planning_batch_result(cur=cur, batch_id=str(row["batch_id"]), idempotent=True)
        conn.rollback()
    return result


def _impl_load_continuation_parent(_origin, /, self, *, batch_id):
    from .models import HistoricalRangeInheritedPrefixV1

    with self._conn_factory() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM app.advisory_historical_range_batch WHERE batch_id = %s", (batch_id,))
            batch = cur.fetchone()
            if (batch is None or batch["status"] not in {"PARTIAL", "FAILED"} or batch["finished_at"] is None
                    or int(batch["recoverable_program_count"]) != 0 or batch["request_artifact_ref"] is None):
                raise self._repository_error("continuation requires a sealed terminal batch with unfinished days",
                                             batch_id=batch_id)
            cur.execute("""
                    SELECT run.research_program_id, array_agg(day.ordinal ORDER BY day.ordinal) AS ordinals,
                           (array_agg(day.day_receipt_hash ORDER BY day.ordinal DESC))[1] AS receipt_hash,
                           (array_agg(day.list_version_hash ORDER BY day.ordinal DESC))[1] AS list_hash,
                           run.range_run_id
                    FROM app.advisory_historical_range_run AS run
                    JOIN app.advisory_historical_range_day_run AS day ON day.range_run_id = run.range_run_id
                    WHERE run.batch_id = %s AND day.status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    GROUP BY run.range_run_id, run.research_program_id
                    """, (batch_id,))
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
            last_day_receipt_hash=row["receipt_hash"], last_list_hash=row["list_hash"])
    return dict(batch), prefixes


def _impl_assert_continuation_siblings_available(_origin, /, self, *, batch_id, research_program_ids):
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


def _impl_load_catalog_planning_state(_origin, /, self, *, operation_id):
    with self._conn_factory() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM app.advisory_historical_range_operation WHERE operation_id = %s",
                (operation_id,))
            operation_row = cur.fetchone()
            if operation_row is None:
                raise self._repository_error("catalog operation does not exist", operation_id=operation_id)
            operation = dict(operation_row)
            if str(operation["operation_type"]) != _origin.HistoricalRangeOperationType.BUILD_SOURCE_CATALOG.value:
                raise ValueError("load_catalog_planning_state requires BUILD_SOURCE_CATALOG")
            cur.execute("SELECT * FROM app.advisory_historical_range_batch WHERE batch_id = %s",
                (operation["batch_id"],))
            batch_row = cur.fetchone()
            if batch_row is None:
                raise self._repository_error("catalog batch does not exist", operation_id=operation_id)
            batch = dict(batch_row)
        conn.rollback()
    plan_ref = _origin.HistoricalRangeArtifactRefV1.model_validate(batch["requirement_plan_ref"])
    plan = _origin.HistoricalRangeSourceRequirementPlanV1.model_validate(
        self._artifact_store.load_planning(plan_ref).payload)
    chain: list[tuple[_origin.HistoricalRangeArtifactRefV1, _origin.HistoricalRangeSourceCatalogCheckpointV1]] = []
    current_raw = operation.get("latest_checkpoint_ref")
    visited: set[str] = set()
    while current_raw is not None:
        ref = _origin.HistoricalRangeArtifactRefV1.model_validate(current_raw)
        if ref.semantic_content_hash in visited:
            raise self._repository_error("catalog checkpoint chain contains a cycle", operation_id=operation_id)
        visited.add(ref.semantic_content_hash)
        envelope = self._artifact_store.load_planning(ref)
        checkpoint = _origin.HistoricalRangeSourceCatalogCheckpointV1.model_validate(envelope.payload)
        if (envelope.batch_id != batch["batch_id"]
            or envelope.planning_identity_hash != batch["planning_identity_hash"]
            or checkpoint.catalog_generation != int(operation["catalog_generation"])
            or checkpoint.requirement_plan_hash != plan.requirement_plan_hash):
            raise self._repository_error("catalog checkpoint chain differs from durable planning identity",
                operation_id=operation_id)
        chain.append((ref, checkpoint))
        current_raw = (checkpoint.previous_checkpoint_ref.model_dump(mode="json")
            if checkpoint.previous_checkpoint_ref is not None else None)
        if len(chain) > len(plan.requirements) * 2 + 2:
            raise self._repository_error(
                "catalog checkpoint chain is longer than its plan", operation_id=operation_id)
    chain.reverse()
    discovered: dict[str, _origin.Any] = {}
    current_phase_members: dict[str, _origin.Any] = {}
    current_phase = _origin.HistoricalRangeCatalogPhase(str(operation["catalog_phase"]))
    for _ref, checkpoint in chain:
        for delta in checkpoint.member_delta:
            if checkpoint.phase is _origin.HistoricalRangeCatalogPhase.DISCOVER:
                discovered[delta.member.requirement_id] = delta.member
            if checkpoint.phase is current_phase:
                current_phase_members[delta.member.requirement_id] = delta.member
    return _origin.HistoricalRangeCatalogPlanningState(
        batch=batch, operation=operation, plan=plan,
        checkpoint_chain=tuple(chain), discovered_members=discovered, current_phase_members=current_phase_members)


def _impl_load_execution_batch(_origin, /, self, *, batch_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT batch_id, status, row_version, request_payload_sha256,
                           request_artifact_ref, date_plan_ref, artifact_root_identity_hash
                    FROM app.advisory_historical_range_batch
                    WHERE batch_id = %s
                    """, (batch_id,))
            row = cur.fetchone()
    if row is None:
        raise self._repository_error("execution batch does not exist", batch_id=batch_id)
    payload = dict(row)
    if (payload["request_payload_sha256"] is None
        or payload["request_artifact_ref"] is None
        or payload["date_plan_ref"] is None):
        raise _origin.HistoricalRangeContractError(_origin.REASON_REPOSITORY_CONFLICT,
            "execution requires a sealed historical-range batch",
            context={"batch_id": batch_id, "status": payload.get("status")})
    return _origin.HistoricalRangeExecutionBatchV1(
        batch_id=str(payload["batch_id"]), status=_origin.HistoricalRangeBatchStatus(str(payload["status"])),
        row_version=int(payload["row_version"]), resolved_request_hash=str(payload["request_payload_sha256"]),
        request_ref=_origin.HistoricalRangeArtifactRefV1.model_validate(payload["request_artifact_ref"]),
        date_plan_ref=_origin.HistoricalRangeArtifactRefV1.model_validate(payload["date_plan_ref"]),
        artifact_root_identity_hash=str(payload["artifact_root_identity_hash"]))


def _impl_list_execution_runs(_origin, /, self, *, batch_id, stable_after_research_program_id, limit):
    if not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT batch_id, range_run_id, research_program_id, status, row_version,
                           materialized_day_count, day_plan_cursor_ordinal,
                           final_receipt_ref, final_receipt_hash
                    FROM app.advisory_historical_range_run
                    WHERE batch_id = %s
                      AND (%s IS NULL OR research_program_id > %s)
                    ORDER BY research_program_id, range_run_id
                    LIMIT %s
                    """, (batch_id, stable_after_research_program_id, stable_after_research_program_id, limit))
            rows = cur.fetchall()
    return tuple(
        _origin.HistoricalRangeExecutionRunV1(
            batch_id=str(row["batch_id"]),
            range_run_id=str(row["range_run_id"]), research_program_id=str(row["research_program_id"]),
            status=_origin.HistoricalRangeProgramStatus(str(row["status"])),
            row_version=int(row["row_version"]), materialized_day_count=int(row["materialized_day_count"]),
            day_plan_cursor_ordinal=int(row["day_plan_cursor_ordinal"]),
            final_receipt_ref=(_origin.HistoricalRangeArtifactRefV1.model_validate(row["final_receipt_ref"])
                if row["final_receipt_ref"] is not None else None),
            final_receipt_hash=str(row["final_receipt_hash"]) if row["final_receipt_hash"] is not None else None)
        for row in rows)


def _impl_list_all_execution_runs(_origin, /, self, *, batch_id):
    page_size = 500
    stable_after: str | None = None
    rows: list[_origin.HistoricalRangeExecutionRunV1] = []
    while True:
        page = self.list_execution_runs(
            batch_id=batch_id, stable_after_research_program_id=stable_after, limit=page_size)
        if page and stable_after is not None and page[0].research_program_id <= stable_after:
            raise _origin.HistoricalRangeContractError(_origin.REASON_REPOSITORY_CONFLICT,
                "execution repository returned a non-advancing Program page",
                context={"batch_id": batch_id, "stable_after_research_program_id": stable_after})
        rows.extend(page)
        if len(page) < page_size:
            return tuple(rows)
        next_stable_after = page[-1].research_program_id
        if next_stable_after == stable_after:
            raise _origin.HistoricalRangeContractError(_origin.REASON_REPOSITORY_CONFLICT,
                "execution repository Program cursor did not advance",
                context={"batch_id": batch_id, "stable_after_research_program_id": stable_after})
        stable_after = next_stable_after


def _impl_load_predecessor_state(_origin, /, self, *, day_run_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT previous_day_run_id
                    FROM app.advisory_historical_range_day_run
                    WHERE day_run_id = %s
                    """, (day_run_id,))
            row = cur.fetchone()
            if row is None:
                raise self._repository_error("day run does not exist", day_run_id=day_run_id)
            predecessor_day_run_id = row["previous_day_run_id"]
            if predecessor_day_run_id is None:
                return _origin.HistoricalRangePredecessorStateV1(day_run_id=day_run_id)
            cur.execute(self._success_day_select() + " WHERE day.day_run_id = %s", (predecessor_day_run_id,))
            predecessor_row = cur.fetchone()
    if predecessor_row is None:
        raise self._repository_error("day predecessor does not exist", day_run_id=day_run_id)
    readback = self._success_day_anchor(predecessor_row)
    active = tuple(
        item
        for item in readback.receipt.episode_snapshots
        if item.recommendation_state in {"ACTIVE", "ACTIVE_AT_RANGE_END"}
        or (item.mark_json.get("signal_tracking") or {}).get("state") in {"PAUSED", "EXIT_PENDING"})
    return _origin.HistoricalRangePredecessorStateV1(
        day_run_id=day_run_id,
        list_version=readback.receipt.list_version, active_episodes=active, day_receipt_ref=readback.receipt_ref)


def _impl_load_episode_entry_sequences(_origin, /, self, *, range_run_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT symbol, MAX(entry_sequence) AS entry_sequence
                    FROM app.advisory_historical_range_episode_snapshot
                    WHERE range_run_id = %s
                    GROUP BY symbol
                    """, (range_run_id,))
            return {str(row["symbol"]): int(row["entry_sequence"]) for row in cur.fetchall()}


def _impl_load_completed_candidate_prefix(_origin, /, self, *, range_run_id, completed_days):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT ordinal, decision_trade_date, candidate_artifact_ref, candidate_artifact_hash
                    FROM app.advisory_historical_range_day_run
                    WHERE range_run_id = %s AND status IN ('COMPLETE', 'VALID_NO_CANDIDATE')
                    ORDER BY ordinal
                    """, (range_run_id,))
            rows = cur.fetchall()
    if [row["ordinal"] for row in rows] != list(range(1, completed_days + 1)):
        raise self._repository_error("committed prediction prefix is not contiguous", range_run_id=range_run_id)
    result = {}
    for row in rows:
        ref = _origin.HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])
        if ref.semantic_content_hash != row["candidate_artifact_hash"]:
            raise self._repository_error("committed candidate reference hash differs", range_run_id=range_run_id)
        result[row["decision_trade_date"]] = ref
    return result


def _impl_load_reusable_candidate_ref(_origin, /, self, *, day_run_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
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
                    """, (day_run_id,))
            row = cur.fetchone()
    if row is None:
        raise self._repository_error("day run does not exist", day_run_id=day_run_id)
    if str(row["day_status"]) != _origin.HistoricalRangeDayStatus.RUNNING.value:
        raise _origin.HistoricalRangeContractError(_origin.REASON_REPOSITORY_CONFLICT,
            "candidate reuse requires a currently claimed RUNNING day",
            context={"day_run_id": day_run_id, "status": row["day_status"]})
    if row["candidate_artifact_ref"] is None:
        return None
    return _origin.HistoricalRangeArtifactRefV1.model_validate(row["candidate_artifact_ref"])


def _impl_load_cancellation_day_contexts(_origin, /, self, *, batch_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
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
                    """, (batch_id,))
            rows = tuple(dict(item) for item in cur.fetchall())
    return tuple(
        _origin.HistoricalRangeCancellationDayContext(
            batch_id=batch_id,
            range_run_id=str(row["range_run_id"]), research_program_id=str(row["research_program_id"]),
            day_run_id=str(row["day_run_id"]), ordinal=int(row["ordinal"]), row_version=int(row["row_version"]),
            status=_origin.HistoricalRangeDayStatus(str(row["status"])), attempt_no=int(row["attempt_no"]),
            worker_id=(str(row["worker_id"]) if row.get("worker_id") is not None else None),
            lease_token=(str(row["lease_token"]) if row.get("lease_token") is not None else None), fencing_token=(
                int(row["current_fencing_token"]) if row.get("current_fencing_token") is not None else None),
            resolved_request_hash=str(row["request_payload_sha256"]),
            request_ref=_origin.HistoricalRangeArtifactRefV1.model_validate(row["request_artifact_ref"]),
            previous_list_hash=(str(row["previous_list_hash"]) if row["previous_list_hash"] else None),
            previous_day_receipt_ref=(
                _origin.HistoricalRangeArtifactRefV1.model_validate(row["previous_day_receipt_ref"])
                if row["previous_day_receipt_ref"] is not None else None))
        for row in rows)


def _impl_load_cancelled_day_results(_origin, /, self, *, batch_id):
    with self._conn_factory() as conn:
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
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
                    """, (batch_id,))
            rows = tuple(dict(item) for item in cur.fetchall())
    results: list[_origin.HistoricalRangeOperationCancelledDayResultV1] = []
    for row in rows:
        if (row["attempt_receipt_ref"] is None
            or row["receipt_attempt_no"] is None
            or row["receipt_fencing_token"] is None
            or int(row["receipt_attempt_no"]) != int(row["attempt_no"])
            or int(row["receipt_fencing_token"]) != int(row["current_fencing_token"] or 0)):
            raise _origin.HistoricalRangeContractError(_origin.REASON_REPOSITORY_CONFLICT,
                "cancelled day lacks its exact terminal attempt receipt",
                context={"batch_id": batch_id, "day_run_id": row["day_run_id"]})
        results.append(
            _origin.HistoricalRangeOperationCancelledDayResultV1(
                range_run_id=str(row["range_run_id"]), research_program_id=str(row["research_program_id"]),
                day_run_id=str(row["day_run_id"]), ordinal=int(row["ordinal"]), row_version=int(row["row_version"]),
                attempt_no=int(row["attempt_no"]), fencing_token=int(row["current_fencing_token"]),
                attempt_receipt_ref=_origin.HistoricalRangeArtifactRefV1.model_validate(row["attempt_receipt_ref"])))
    return tuple(results)


def _impl_list_bridge_successful_days(_origin, /, self, *, day_receipt_hashes):
    hashes = tuple(sorted({_origin.require_sha256(value, field_name="day_receipt_hash") for value in day_receipt_hashes}))
    if not hashes:
        return ()
    with self._conn_factory() as conn:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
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
                    """, (list(hashes),))
            rows = tuple(dict(row) for row in cur.fetchall())
        conn.rollback()
    observed = tuple(str(row["day_receipt_hash"]) for row in rows)
    if observed != hashes:
        raise self._repository_error("bridge successful-day set is incomplete or ambiguous",
            expected_count=len(hashes), observed_count=len(observed))
    return rows


def _impl_list_bridge_candidate_outcomes(_origin, /, self, *, outcome_artifact_hashes):
    hashes = tuple(
        sorted({_origin.require_sha256(value, field_name="outcome_artifact_hash") for value in outcome_artifact_hashes})
    )
    if not hashes:
        return ()
    with self._conn_factory() as conn:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT outcome.*, day.range_run_id AS bridge_range_run_id
                    FROM app.advisory_historical_range_outcome AS outcome
                    JOIN app.advisory_historical_range_candidate AS candidate
                      ON candidate.candidate_id = outcome.subject_id
                    JOIN app.advisory_historical_range_day_run AS day
                      ON day.day_run_id = candidate.day_run_id
                    WHERE outcome.outcome_artifact_hash = ANY(%s)
                      AND outcome.subject_type = 'CANDIDATE'
                    ORDER BY outcome.outcome_artifact_hash
                    """, (list(hashes),))
            rows = tuple(dict(row) for row in cur.fetchall())
        conn.rollback()
    observed = tuple(str(row["outcome_artifact_hash"]) for row in rows)
    if observed != hashes:
        raise self._repository_error("bridge outcome artifact set is incomplete or ambiguous",
            expected_count=len(hashes), observed_count=len(observed))
    return tuple(
        (
            str(row["bridge_range_run_id"]),
            self._outcome_fact_from_row(row))
        for row in rows)


def _impl_list_due_outcomes(_origin, /, self, *, range_run_ids, label_as_of_trade_date, after_key, limit):
    if not range_run_ids or limit < 1:
        raise ValueError("due outcome selection requires range runs and a positive limit")
    cursor = after_key or ("", "", -1)
    with self._conn_factory() as conn:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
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
                    """, (list(range_run_ids), label_as_of_trade_date, *cursor, limit))
            rows = tuple(cur.fetchall())
        conn.rollback()
    return tuple(self._outcome_fact_from_row(row) for row in rows)


def _impl__iter_summary_latest_rows(
    _origin, /, self, range_run_id, label_as_of_trade_date, page_size, *, identity_only, digest_only,
):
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
            )))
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
            with conn.cursor(name="ahr_summary_outcomes", cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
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


def _impl__aggregate_subject_sql(_origin, /, subject_type, *, single):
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


def _impl__aggregate_member_roster(_origin, /, rows):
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
            raise HistoricalRangeOutcomeSourceError("ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
                "active aggregate member lacks a unique frozen subject",
                context={"subject_id": parent, "active_item_id": row["active_item_id"]})
        items.add(row["active_item_id"])
        members.add((row["child_subject_type"], row["child_subject_id"]))
    for parent, count in expected.items():
        if len(active_items[parent]) != count or len(child_ids[parent]) != count:
            raise HistoricalRangeOutcomeSourceError("ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
                "aggregate active count and exact child roster differ",
                context={"subject_id": parent, "expected_count": count,
                         "matched_count": len(child_ids[parent])})
    return child_ids


def _impl_require_aggregate_children(_origin, /, roster, subject_id, facts):
    from .outcome_source import HistoricalRangeOutcomeSourceError

    expected = roster.get(subject_id)
    actual = {(fact.subject_type.value, fact.subject_id) for fact in facts}
    if expected is None or actual != expected or len(facts) != len(expected):
        raise HistoricalRangeOutcomeSourceError("ADVISORY_HR_OUTCOME_CHILD_MEMBERSHIP_CONFLICT",
            "aggregate requires exactly one outcome for every frozen member",
            context={"subject_id": subject_id, "expected_count": len(expected) if expected is not None else None,
                     "matched_count": len(actual)})
    return facts


def _impl_load_aggregate_child_groups(
    _origin, /, self, *, range_run_id, subject_type, policy_bundle_hash, label_as_of_trade_date,
):
    lookup = getattr(self._artifact_store, "compact_outcome_from_identity", None)
    if lookup is None:
        return None
    subjects = self._aggregate_subject_sql(subject_type)
    groups = {}
    stamps = {}
    with self._conn_factory() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        try:
            with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
                cur.execute(subjects, (range_run_id,))
                roster = self._aggregate_member_roster(cur.fetchall())
            with conn.cursor(name="ahr_aggregate_children", cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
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


def _impl_list_child_outcomes_for_aggregate(_origin, /, self, *, work_item):
    return self.list_child_outcomes_for_identity(
        range_run_id=work_item.range_run_id,
        subject_type=work_item.subject_type, subject_id=work_item.subject_id, projection=work_item.projection,
        evaluation_window_type=work_item.evaluation_window_type, horizon_trade_days=work_item.horizon_trade_days,
        policy_bundle_hash=work_item.policy_bundle_hash, label_as_of_trade_date=work_item.label_as_of_trade_date)


def _impl_list_child_outcomes_for_identity(
    _origin, /, self, *, range_run_id, subject_type, subject_id, projection, evaluation_window_type,
    horizon_trade_days, policy_bundle_hash, label_as_of_trade_date,
):
    subjects = self._aggregate_subject_sql(subject_type, single=True)
    subject_param = subject_id if subject_type.value == "LIST_VERSION" else range_run_id
    with self._conn_factory() as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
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
                       horizon_trade_days, policy_bundle_hash, label_as_of_trade_date))
            rows = tuple(cur.fetchall())
        conn.rollback()
    facts = tuple(self._outcome_fact_from_row(row) for row in rows)
    return self.require_aggregate_children(roster, subject_id, facts)


def _impl_load_latest_summary(_origin, /, self, *, range_run_id):
    with self._conn_factory() as conn:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT * FROM app.advisory_historical_range_summary
                    WHERE range_run_id = %s
                    ORDER BY summary_version DESC
                    LIMIT 1
                    """, (range_run_id,))
            row = cur.fetchone()
        conn.rollback()
    return self._summary_fact_from_row(row) if row is not None else None


def _impl_find_summary_by_input(_origin, /, self, *, range_run_id, summary_input_hash):
    _origin.require_sha256(summary_input_hash, field_name="summary_input_hash")
    with self._conn_factory() as conn:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor(cursor_factory=_origin.psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                    SELECT * FROM app.advisory_historical_range_summary
                    WHERE range_run_id = %s AND summary_input_hash = %s
                    """, (range_run_id, summary_input_hash))
            row = cur.fetchone()
        conn.rollback()
    return self._summary_fact_from_row(row) if row is not None else None


def _impl_load_run_resolved_request_hash(_origin, /, self, *, range_run_id):
    _resolved_run_id, request_hash = self._get_run_artifact_identity(range_run_id)
    return request_hash


def _impl__outcome_fact_from_row(_origin, /, self, row):
    ref = _origin.HistoricalRangeArtifactRefV1.model_validate(row["outcome_artifact_ref"])
    payload = self._artifact_store.restore_outcome_payload(ref, dict(row["outcome_json"]))
    return _origin.HistoricalRangeOutcomeFactV1(
        outcome_version_id=str(row["outcome_version_id"]),
        outcome_logical_id=str(row["outcome_logical_id"]), outcome_version=int(row["outcome_version"]),
        subject_type=str(row["subject_type"]), subject_id=str(row["subject_id"]), projection=str(row["projection"]),
        evaluation_window_type=str(row["evaluation_window_type"]), horizon_trade_days=int(row["horizon_trade_days"]),
        historical_range_policy_bundle_hash=str(row["historical_range_policy_bundle_hash"]),
        outcome_input_hash=str(row["outcome_input_hash"]),
        revision_reason=str(row["revision_reason"]), producer_code_hash=str(row["producer_code_hash"]),
        outcome_contract_version=str(row["outcome_contract_version"]),
        source_revision_set_hash=str(row["source_revision_set_hash"]),
        predecessor_outcome_version_id=row.get("predecessor_outcome_version_id"),
        predecessor_outcome_hash=row.get("predecessor_outcome_hash"),
        revision_evidence_ref=(_origin.HistoricalRangeArtifactRefV1.model_validate(row["revision_evidence_ref"])
            if row.get("revision_evidence_ref") is not None else None),
        revision_evidence_hash=row.get("revision_evidence_hash"),
        maturity_status=str(row["maturity_status"]), label_as_of_trade_date=row.get("label_as_of_trade_date"),
        next_refresh_trade_date=row.get("next_refresh_trade_date"),
        entry_execution_evidence_json=row.get("entry_execution_evidence_json"),
        exit_execution_evidence_json=row.get("exit_execution_evidence_json"),
        benchmark_hash=row.get("benchmark_hash"), cost_policy_hash=row.get("cost_policy_hash"),
        corporate_action_hash=row.get("corporate_action_hash"), calculation_evidence_ref=(
            _origin.HistoricalRangeArtifactRefV1.model_validate(row["calculation_evidence_ref"])
            if row.get("calculation_evidence_ref") is not None else None),
        outcome_artifact_ref=ref, outcome_json=payload, outcome_content_hash=str(row["outcome_content_hash"]))


def _impl__summary_fact_from_row(_origin, /, row):
    return _origin.HistoricalRangeSummaryFactV1(
        summary_id=str(row["summary_id"]), range_run_id=str(row["range_run_id"]),
        summary_version=int(row["summary_version"]), covered_outcome_set_hash=str(row["covered_outcome_set_hash"]),
        summary_policy_hash=str(row["summary_policy_hash"]), summary_input_hash=str(row["summary_input_hash"]),
        recall_denominator_set_hash=str(row["recall_denominator_set_hash"]),
        recall_denominator_evidence_json=dict(row["recall_denominator_evidence_json"]),
        producer_code_hash=str(row["producer_code_hash"]),
        maturity_coverage_json=dict(row["maturity_coverage_json"]),
        maturity_coverage_hash=str(row["maturity_coverage_hash"]),
        predecessor_summary_id=row.get("predecessor_summary_id"),
        predecessor_summary_hash=row.get("predecessor_summary_hash"),
        summary_artifact_ref=_origin.HistoricalRangeArtifactRefV1.model_validate(row["summary_artifact_ref"]),
        summary_json=dict(row["summary_json"]), summary_content_hash=str(row["summary_content_hash"]),
    )
