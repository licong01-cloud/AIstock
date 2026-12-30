from __future__ import annotations

from datetime import date, datetime, time
from dataclasses import replace
from contextlib import contextmanager
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

import psycopg2.extras

from backend.db.pg_pool import get_conn
from backend.services.advisory_forward.models import (
    AdvisoryForwardModelEvaluationV1,
    AdvisoryForwardModelObservationV1,
    AdvisoryForwardModelObservationOutcomeV1,
    AdvisoryForwardRunV1,
)
from backend.services.advisory_forward.errors import (
    REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
    AdvisoryForwardActiveEpisodeStateConflictError,
    AdvisoryForwardModelEvaluationError,
)
from backend.services.advisory_forward.rank_recovery import (
    REASON_SEQUENCE_INCOMPLETE,
    check_rank_history,
    locked_selection_matches,
    rank_conflict,
    retained_input_sha256,
)
from backend.services.advisory_program import (
    ACTION_EXIT,
    PRICE_BASIS_NEXT_OPEN,
    AdvisoryProgram,
    AdvisoryRecommendationListItem,
    AdvisoryRecommendationListVersion,
    AdvisoryReviewDecision,
    AdvisoryReviewRun,
    _episode_sql_params,
    _list_item_sql_params,
    _list_version_sql_params,
    _review_run_sql_params,
    decision_to_dict,
    program_to_dict,
)
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_core.errors import InvalidStateTransitionError


RETRYABLE_MODEL_OBSERVATION_REASON_CODES = frozenset(
    {
        "ADVISORY_MODEL_FEATURE_REQUIRED_VALUE_MISSING",
        "ADVISORY_MODEL_REALTIME_DATA_UNAVAILABLE",
    }
)
LATE_PUBLICATION_REASON = "ADVISORY_FORWARD_LATE_PUBLICATION_NOT_ENTERED"
OPEN_PASSED = "SKIPPED_TARGET_OPEN_PASSED"


# The original run, daily evidence and raw score inputs must all have been
# retained on D-1. A later inference with a backdated cutoff cannot qualify.
_RANK_INPUT_SELECT = """
    SELECT f.forward_run_id, f.decision_as_of_trade_date, f.target_trade_date,
           f.program_version, f.binding_version_id,
           s.run_id AS selection_run_id, s.created_at AS run_created_at,
           s.completed_at AS run_completed_at, s.runtime_config AS retained_config,
           s.mode, s.status, s.data_source, s.package_ids, e.package_id, e.manifest_sha256,
           e.evidence_id, e.artifact_hash, e.evidence_payload_json,
           e.excluded_count, e.created_at AS evidence_created_at, to_jsonb(a) AS score_artifact
    FROM app.advisory_forward_run f
    JOIN selection.run s ON s.trade_date=f.target_trade_date
      AND s.status='SUCCEEDED' AND s.mode='single_package' AND s.data_source='DB_HISTORICAL'
      AND (s.created_at AT TIME ZONE 'Asia/Shanghai')::date=f.decision_as_of_trade_date
      AND (s.completed_at AT TIME ZONE 'Asia/Shanghai')::date=f.decision_as_of_trade_date
    JOIN selection.daily_selection_evidence e
      ON e.evidence_id=s.runtime_config->'daily_selection_evidence'->'evidence_ids_by_package'->>e.package_id
     AND e.artifact_hash=s.runtime_config->'daily_selection_evidence'->'artifact_hash_by_package'->>e.package_id
     AND s.package_ids=jsonb_build_array(e.package_id)
     AND e.target_trade_date=f.target_trade_date AND e.cutoff_date=f.decision_as_of_trade_date
     AND (e.created_at AT TIME ZONE 'Asia/Shanghai')::date=e.cutoff_date
     AND e.data_source=s.data_source AND e.source_type='live_qe_model_inference_v1'
     AND e.candidate_count=40
    JOIN strategy_pkg.selection_score_artifact a
      ON a.package_id=e.package_id AND a.manifest_sha256=e.manifest_sha256
     AND a.trade_date=e.target_trade_date AND a.data_source=e.data_source
     AND a.status='SUCCEEDED' AND a.artifact_contract_version='selection_score_artifact_v2'
     AND (a.created_at AT TIME ZONE 'Asia/Shanghai')::date=e.cutoff_date
    WHERE f.publication_status IN ('WAITING_DATA','FAILED')
      AND f.published_at IS NULL AND f.selection_run_id IS NULL
      AND f.last_error_json#>>'{context,package_id}'=e.package_id
      AND NOT EXISTS (SELECT 1 FROM app.advisory_forward_model_observation o
                      WHERE o.forward_run_id=f.forward_run_id)
      AND NOT EXISTS (
          SELECT 1 FROM selection.package_result p WHERE p.run_id=s.run_id AND (
              p.package_id<>e.package_id OR p.manifest_sha256<>e.manifest_sha256
              OR jsonb_typeof(p.component_scores)<>'object'
              OR (p.created_at AT TIME ZONE 'Asia/Shanghai')::date<>e.cutoff_date
          )
      )
      AND NOT EXISTS (
          SELECT 1 FROM selection.aggregate_result r WHERE r.run_id=s.run_id AND (
              jsonb_typeof(r.explanation)<>'object'
              OR (r.created_at AT TIME ZONE 'Asia/Shanghai')::date<>e.cutoff_date
          )
      )
      AND NOT EXISTS (
          SELECT 1 FROM selection.excluded_result x WHERE x.run_id=s.run_id AND (
              x.package_id<>e.package_id OR x.manifest_sha256<>e.manifest_sha256
              OR jsonb_typeof(x.context)<>'object'
              OR (x.created_at AT TIME ZONE 'Asia/Shanghai')::date<>e.cutoff_date
          )
      )
"""


def _rank_history(cur, epoch: tuple, *, lock: bool = False) -> list[dict]:
    cur.execute(
        """
        SELECT evaluation_id, as_of_trade_date,
               COALESCE(result_payload_json->'recovered_rank_contexts', '[]'::jsonb) AS recovered_rank_contexts
        FROM app.advisory_forward_model_evaluation
        WHERE program_id=%s AND model_descriptor_sha256=%s AND first_observation_id=%s
        ORDER BY as_of_trade_date
        """ + (" FOR UPDATE" if lock else ""),
        epoch,
    )
    return [dict(row) for row in cur.fetchall()]


def _lock_rank_inputs(cur, program_id: str, recovered: list[dict]) -> None:
    """Selection deletion does not participate in the evaluation epoch lock."""
    missing = []
    for anchor in recovered:
        cur.execute(
            _RANK_INPUT_SELECT + """
            AND f.program_id=%s AND f.forward_run_id=%s AND s.run_id=%s
            AND e.evidence_id=%s AND a.artifact_id=%s FOR SHARE OF f, s, e, a
            """,
            (program_id, anchor["forward_run_id"], anchor["selection_run_id"],
             anchor["evidence_id"], anchor["score_artifact_id"]),
        )
        row = cur.fetchone()
        if (
            not row or row["target_trade_date"].isoformat() != anchor["target_trade_date"]
            or row["decision_as_of_trade_date"].isoformat() != anchor["decision_as_of_trade_date"]
            or row["artifact_hash"] != anchor["artifact_hash"]
            or canonical_json_sha256(row["evidence_payload_json"]) != anchor["artifact_hash"]
            or retained_input_sha256(row) != anchor["input_sha256"]
        ):
            raise rank_conflict(target_trade_date=anchor["target_trade_date"])
        cur.execute(
            """SELECT symbol, rank, score, explanation AS component_scores
               FROM selection.aggregate_result WHERE run_id=%s ORDER BY rank FOR SHARE""",
            (anchor["selection_run_id"],),
        )
        aggregate = cur.fetchall()
        ranks = [{"symbol": r["symbol"].upper(), "rank": r["rank"], "score": float(r["score"])}
                 for r in aggregate]
        if canonical_json_sha256(ranks) != anchor["rank_sha256"]:
            raise rank_conflict(target_trade_date=anchor["target_trade_date"])
        cur.execute(
            """SELECT package_id, manifest_sha256, symbol, rank, score, component_scores
               FROM selection.package_result WHERE run_id=%s ORDER BY rank FOR SHARE""",
            (anchor["selection_run_id"],),
        )
        packages = cur.fetchall()
        cur.execute(
            """SELECT package_id, manifest_sha256, symbol, raw_rank, score, reason, source, context
               FROM selection.excluded_result WHERE run_id=%s ORDER BY raw_rank FOR SHARE""",
            (anchor["selection_run_id"],),
        )
        if not locked_selection_matches(row, packages, aggregate, cur.fetchall()):
            missing.append(anchor["target_trade_date"])
    if missing:
        raise AdvisoryForwardModelEvaluationError(
            "retained Selection inputs no longer prove the recovered Top40",
            reason_code=REASON_SEQUENCE_INCOMPLETE,
            context={"missing_targets": sorted(missing)},
        )


def publication_timing(published_at: datetime, target_date: date) -> dict[str, Any]:
    if published_at.tzinfo is None:
        raise ValueError("publication timestamp must be timezone-aware")
    target_open = datetime.combine(target_date, time(9, 30), ZoneInfo("Asia/Shanghai"))
    late = published_at >= target_open
    return {
        "published_at": published_at.isoformat(),
        "target_open_at": target_open.isoformat(),
        "execution_eligible": not late,
        "reason_code": LATE_PUBLICATION_REASON if late else None,
        "historical_first_availability_claimed": False,
    }


def _publication_clock(cur, target_date, *, require_before_open):
    cur.execute("SELECT clock_timestamp() AS published_at")
    published_at = cur.fetchone()["published_at"]
    timing = publication_timing(published_at, target_date)
    if require_before_open and not timing["execution_eligible"]:
        from backend.services.data_integrity.inputs import InputReadinessError
        raise InputReadinessError("目标交易日已开盘，禁止发布过期推荐", context=timing)
    return published_at, timing


def is_retryable_model_observation(observation: Mapping[str, Any]) -> bool:
    status = str(observation.get("status") or "")
    if status == "FAILED":
        return True
    return status == "UNAVAILABLE" and str(observation.get("reason_code") or "") in (
        RETRYABLE_MODEL_OBSERVATION_REASON_CODES
    )


class AdvisoryForwardPGRepository:
    def __init__(self, *, conn_factory: Any | None = None) -> None:
        self._conn_factory = conn_factory or get_conn

    @contextmanager
    def cycle_lock(self):
        """Serialize the scheduler and explicit recovery across processes."""
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(2145, 1)")
                acquired = bool(cur.fetchone()[0])
            try:
                yield acquired
            finally:
                if acquired:
                    with conn.cursor() as cur:
                        cur.execute("SELECT pg_advisory_unlock(2145, 1)")
                        if not cur.fetchone()[0]:
                            raise RuntimeError("Advisory cycle lock was lost")

    def pending_publications(self, *, before: date, program_ids: Sequence[str] | None = None):
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """SELECT f.*, EXISTS (
                           SELECT 1 FROM app.advisory_forward_run newer
                           WHERE newer.program_id=f.program_id
                             AND newer.target_trade_date>f.target_trade_date
                             AND newer.publication_status='PUBLISHED'
                       ) AS newer_published
                       FROM app.advisory_forward_run f
                       JOIN app.advisory_program p ON p.program_id=f.program_id
                       WHERE f.publication_status IN ('PENDING','WAITING_DATA','FAILED')
                         AND f.decision_as_of_trade_date < %s AND p.status='ENABLED'
                         AND (%s OR f.last_reason_code IS DISTINCT FROM %s)
                         AND (%s::text[] IS NULL OR f.program_id=ANY(%s::text[]))
                       ORDER BY f.decision_as_of_trade_date, f.program_id""",
                    (before, program_ids is not None, OPEN_PASSED, list(program_ids) if program_ids is not None else None,
                     list(program_ids) if program_ids is not None else None),
                )
                return [dict(row) for row in cur.fetchall()]

    @contextmanager
    def _publication_connection(self):
        # get_conn defaults to autocommit. Publication and its source locks must
        # share a real transaction; an injected transaction keeps its ownership.
        with self._conn_factory() as conn:
            owns_transaction = getattr(conn, "autocommit", False)
            if owns_transaction:
                conn.autocommit = False
            try:
                yield conn
                if owns_transaction:
                    conn.commit()
            except BaseException:
                if owns_transaction:
                    conn.rollback()
                raise
            finally:
                if owns_transaction:
                    conn.autocommit = True

    def publication_for_target(self, run: AdvisoryForwardRunV1) -> dict[str, Any] | None:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM app.advisory_forward_run WHERE program_id=%s AND target_trade_date=%s",
                    (run.program_id, run.target_trade_date),
                )
                row = cur.fetchone()
                return dict(row) if row else None

    def wait_for_inputs(self, run: AdvisoryForwardRunV1, *, reason_code: str, error: dict) -> dict[str, Any]:
        # The existing CHECK requires attempt_count > 0. Reserve slot one on
        # first wait, consume it on first inference, never count readiness polls.
        return self._store_run(replace(
            run, publication_status="WAITING_DATA", last_stage="INPUT_READINESS",
            last_reason_code=reason_code, last_error_json=error,
            run_payload_json={"awaiting_first_attempt": True},
        ))

    def begin_attempt(self, run: AdvisoryForwardRunV1) -> dict[str, Any]:
        return self._store_run(run)

    def _store_run(self, run: AdvisoryForwardRunV1) -> dict[str, Any]:
        # One statement even on autocommit connections. Lock the current pair
        # through registration. A config-only edit need not recreate a binding.
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO app.advisory_forward_run AS f (
                        forward_run_id, program_id, program_version, binding_version_id,
                        decision_as_of_trade_date, target_trade_date, publication_status,
                        settlement_status, last_stage, attempt_count, model_resolution_json,
                        run_payload_json, created_at, updated_at, last_reason_code, last_error_json
                    )
                    SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    FROM app.advisory_program p
                    JOIN app.advisory_strategy_binding_version b ON b.program_id=p.program_id
                    WHERE p.program_id=%s AND p.version=%s AND p.status='ENABLED'
                      AND b.binding_version_id=%s AND b.activation_status='ACTIVE'
                      AND b.effective_from_trade_date <= %s AND b.effective_to_trade_date IS NULL
                      AND EXISTS (SELECT 1 FROM market.trading_calendar WHERE is_trading AND cal_date=%s)
                      AND (SELECT MIN(cal_date) FROM market.trading_calendar
                           WHERE is_trading AND cal_date>%s)=%s
                    FOR SHARE OF p,b
                    ON CONFLICT (program_id, target_trade_date) DO UPDATE SET
                        attempt_count = CASE
                            WHEN EXCLUDED.publication_status = 'WAITING_DATA'
                                OR f.run_payload_json->>'awaiting_first_attempt' = 'true'
                            THEN f.attempt_count
                            ELSE f.attempt_count + 1
                        END,
                        run_payload_json = CASE WHEN EXCLUDED.publication_status = 'WAITING_DATA'
                            THEN f.run_payload_json ELSE f.run_payload_json - 'awaiting_first_attempt' END,
                        publication_status = EXCLUDED.publication_status,
                        last_stage = EXCLUDED.last_stage,
                        last_reason_code = EXCLUDED.last_reason_code,
                        last_error_json = EXCLUDED.last_error_json,
                        updated_at = EXCLUDED.updated_at
                    WHERE f.publication_status <> 'PUBLISHED'
                      AND f.program_version = EXCLUDED.program_version
                      AND f.binding_version_id = EXCLUDED.binding_version_id
                      AND f.decision_as_of_trade_date = EXCLUDED.decision_as_of_trade_date
                    RETURNING *
                    """,
                    (
                        run.forward_run_id,
                        run.program_id,
                        run.program_version,
                        run.binding_version_id,
                        run.decision_as_of_trade_date,
                        run.target_trade_date,
                        run.publication_status,
                        run.settlement_status,
                        run.last_stage,
                        run.attempt_count,
                        psycopg2.extras.Json(run.model_resolution_json),
                        psycopg2.extras.Json(run.run_payload_json),
                        run.created_at,
                        run.updated_at,
                        run.last_reason_code,
                        psycopg2.extras.Json(run.last_error_json) if run.last_error_json else None,
                        run.program_id, run.program_version, run.binding_version_id, run.target_trade_date,
                        run.decision_as_of_trade_date, run.decision_as_of_trade_date, run.target_trade_date,
                    ),
                )
                row = cur.fetchone()
                if row is None:
                    raise InvalidStateTransitionError("forward publication already committed or identity changed")
                return dict(row)

    def mark_failure(
        self,
        *,
        forward_run_id: str,
        stage: str,
        reason_code: str,
        error: dict[str, Any],
        waiting_data: bool,
    ) -> dict[str, Any]:
        status = "WAITING_DATA" if waiting_data else "FAILED"
        settlement_stage = stage == "TARGET_OPEN_SETTLE"
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_forward_run
                    SET publication_status = CASE
                            WHEN %s OR publication_status = 'PUBLISHED' THEN publication_status
                            ELSE %s
                        END,
                        settlement_status = CASE
                            WHEN settlement_status IN ('SETTLED','NOT_ENTERED') THEN settlement_status
                            WHEN %s AND publication_status = 'PUBLISHED' THEN %s
                            ELSE settlement_status
                        END,
                        last_stage = CASE
                            WHEN settlement_status IN ('SETTLED','NOT_ENTERED') THEN last_stage
                            WHEN NOT %s AND publication_status = 'PUBLISHED' THEN last_stage
                            ELSE %s
                        END,
                        last_reason_code = CASE
                            WHEN settlement_status IN ('SETTLED','NOT_ENTERED') THEN last_reason_code
                            WHEN NOT %s AND publication_status = 'PUBLISHED' THEN last_reason_code
                            ELSE %s
                        END,
                        last_error_json = CASE
                            WHEN settlement_status IN ('SETTLED','NOT_ENTERED') THEN last_error_json
                            WHEN NOT %s AND publication_status = 'PUBLISHED' THEN last_error_json
                            ELSE %s
                        END,
                        updated_at = NOW()
                    WHERE forward_run_id = %s
                    RETURNING *
                    """,
                    (
                        settlement_stage,
                        status,
                        settlement_stage,
                        status,
                        settlement_stage,
                        stage,
                        settlement_stage,
                        reason_code,
                        settlement_stage,
                        psycopg2.extras.Json(error),
                        forward_run_id,
                    ),
                )
                row = cur.fetchone()
        if row is None:
            raise InvalidStateTransitionError(
                "advisory forward run does not exist",
                context={"forward_run_id": forward_run_id},
            )
        return dict(row)

    def commit_publication(
        self,
        *,
        forward_run_id: str,
        expected_program_version: int,
        expected_binding_version_id: str,
        review_run: AdvisoryReviewRun,
        list_version: AdvisoryRecommendationListVersion,
        items: list[AdvisoryRecommendationListItem],
        model_resolution: dict[str, Any],
        publication_payload: dict[str, Any],
        require_before_open: bool = False,
    ) -> dict[str, Any]:
        payload_hash = canonical_json_sha256(publication_payload)
        with self._publication_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM app.advisory_forward_run WHERE forward_run_id = %s FOR UPDATE",
                    (forward_run_id,),
                )
                forward = cur.fetchone()
                if forward is None:
                    raise InvalidStateTransitionError("advisory forward run does not exist")
                if forward["publication_status"] == "PUBLISHED":
                    if forward["publication_payload_sha256"] != payload_hash:
                        raise InvalidStateTransitionError(
                            "advisory forward publication payload conflicts with the persisted fact",
                            context={"forward_run_id": forward_run_id},
                        )
                    return dict(forward)
                cur.execute(
                    "SELECT version, status FROM app.advisory_program WHERE program_id = %s FOR UPDATE",
                    (review_run.program_id,),
                )
                program_row = cur.fetchone()
                if (
                    program_row is None
                    or int(program_row["version"]) != expected_program_version
                    or program_row["status"] != "ENABLED"
                ):
                    raise InvalidStateTransitionError("advisory Program changed during forward publication")
                cur.execute(
                    """SELECT binding_version_id FROM app.advisory_strategy_binding_version
                       WHERE binding_version_id = %s AND program_id = %s
                         AND activation_status = 'ACTIVE' FOR UPDATE""",
                    (expected_binding_version_id, review_run.program_id),
                )
                if cur.fetchone() is None:
                    raise InvalidStateTransitionError("advisory binding changed during forward publication")
                bindings = (review_run.runtime_config_json.get("selection_artifact_config") or {}).get("input_readiness_by_package")
                if publication_payload.get("input_readiness"):
                    from .input_readiness import summaries
                    from backend.services.data_integrity.inputs import InputReadinessError, verify_current
                    if not bindings or summaries(bindings) != publication_payload["input_readiness"]:
                        raise InputReadinessError("publication input binding summary differs")
                    verify_current(conn, bindings, lock=True)
                policy = (publication_payload.get("program_snapshot") or {}).get("recommendation_policy_version")
                if policy == "advisory_recommendation_signal_v1":
                    from .input_readiness import verify_suspension
                    from backend.services.data_integrity.inputs import InputReadinessError
                    signal_inputs = publication_payload.get("signal_inputs")
                    decision_date = forward["decision_as_of_trade_date"]
                    if (not signal_inputs or signal_inputs != review_run.runtime_config_json.get("signal_inputs")
                            or signal_inputs != list_version.summary_json.get("signal_inputs")
                            or publication_payload.get("decision_as_of_trade_date") != str(decision_date)):
                        raise InputReadinessError("发布停牌输入或决策日不一致")
                    verify_suspension(conn, decision_date, signal_inputs.get("suspend_d"), lock=True)
                account_receipt = review_run.runtime_config_json.get("advisory_account_decision_receipt")
                if account_receipt is not None:
                    from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
                    AdvisoryAccountDecisionService().verify_receipt(account_receipt, conn=conn)
                # Decide eligibility at the actual publication transaction, not
                # at inference start: inference may cross the target open.
                published_at, timing = _publication_clock(
                    cur, forward["target_trade_date"], require_before_open=require_before_open,
                )
                late = not timing["execution_eligible"]
                stored_payload = {**publication_payload, "publication_timing": timing}
                list_version = replace(list_version, summary_json={
                    **list_version.summary_json, "publication_timing": timing,
                })
                if late:
                    review_run = replace(review_run, status="SUCCEEDED", finished_at=published_at)
                    # A late reconstruction is not a prospective model observation.
                    model_resolution = {
                        "status": "UNAVAILABLE", "reason_code": LATE_PUBLICATION_REASON,
                        "message": "late publication; no retrospective open execution or prospective model credit",
                    }
                cur.execute(
                    """
                    INSERT INTO app.advisory_review_run (
                        review_run_id, program_id, binding_version_id, trade_date, run_type,
                        status, data_source, selection_run_id, selection_run_ids,
                        runtime_config_json, started_at, finished_at, error_json, created_by,
                        run_payload_json
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,
                    _review_run_sql_params(review_run),
                )
                cur.execute(
                    """
                    INSERT INTO app.advisory_recommendation_list_version (
                        list_version_id, program_id, binding_version_id, review_run_id, trade_date,
                        previous_list_version_id, version_status, target_count, active_count,
                        entered_count, held_count, exited_count, waiting_count, changed_count,
                        turnover_rate, overlap_rate, summary_json, created_at, list_payload_json
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,
                    _list_version_sql_params(list_version),
                )
                for item in items:
                    cur.execute(
                        """
                        INSERT INTO app.advisory_recommendation_list_item (
                            list_item_id, list_version_id, program_id, binding_version_id, episode_id,
                            symbol, item_state, action, previous_action, rank, score, previous_rank,
                            previous_score, entry_price, exit_price, price_basis, effective_trade_date,
                            reason_code, operation_advice_json, component_scores_json, evidence_json,
                            created_at, item_payload_json
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        """,
                        _list_item_sql_params(item),
                    )
                cur.execute(
                    """
                    UPDATE app.advisory_forward_run
                    SET publication_status='PUBLISHED', settlement_status=%s,
                        selection_run_id=%s, review_run_id=%s, list_version_id=%s,
                        active_episode_state_hash=%s, publication_payload_sha256=%s, model_resolution_json=%s,
                        run_payload_json=%s, last_stage='AFTER_CLOSE_PUBLISH',
                        last_reason_code=%s, last_error_json=NULL,
                        published_at=%s, settled_at=%s, updated_at=NOW()
                    WHERE forward_run_id=%s
                    RETURNING *
                    """,
                    (
                        "NOT_ENTERED" if late else "NOT_DUE",
                        review_run.selection_run_id,
                        review_run.review_run_id,
                        list_version.list_version_id,
                        publication_payload["active_episode_state_hash"],
                        payload_hash,
                        psycopg2.extras.Json(model_resolution),
                        psycopg2.extras.Json(stored_payload),
                        LATE_PUBLICATION_REASON if late else None,
                        published_at,
                        published_at if late else None,
                        forward_run_id,
                    ),
                )
                committed = dict(cur.fetchone())
                # Last statement before COMMIT. Even a blocked final UPDATE
                # must roll back the entire prospective list at the open.
                if not late:
                    _publication_clock(cur, forward["target_trade_date"], require_before_open=True)
                return committed

    def save_observation(self, observation: AdvisoryForwardModelObservationV1) -> dict[str, Any]:
        payload = observation.payload()
        payload_hash = observation.payload_sha256()
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """SELECT program_id, binding_version_id, decision_as_of_trade_date,
                              target_trade_date, publication_status, model_resolution_json
                       FROM app.advisory_forward_run WHERE forward_run_id=%s FOR UPDATE""",
                    (observation.forward_run_id,),
                )
                forward = cur.fetchone()
                _validate_observation_identity(observation, forward)
                cur.execute(
                    "SELECT * FROM app.advisory_forward_model_observation WHERE forward_run_id=%s FOR UPDATE",
                    (observation.forward_run_id,),
                )
                existing = cur.fetchone()
                if existing is not None:
                    if existing["payload_sha256"] == payload_hash:
                        if is_retryable_model_observation(existing):
                            cur.execute(
                                """
                                UPDATE app.advisory_forward_model_observation
                                SET updated_at=NOW()
                                WHERE forward_run_id=%s
                                RETURNING *
                                """,
                                (observation.forward_run_id,),
                            )
                            existing = cur.fetchone()
                        _clear_observation_failure(cur, observation.forward_run_id)
                        return dict(existing)
                    if not is_retryable_model_observation(existing):
                        raise InvalidStateTransitionError(
                            "terminal forward model observation payload cannot change",
                            context={"forward_run_id": observation.forward_run_id},
                        )
                    if existing["model_descriptor_sha256"] != observation.model_descriptor_sha256:
                        raise InvalidStateTransitionError(
                            "forward model observation descriptor identity cannot change",
                            context={"forward_run_id": observation.forward_run_id},
                        )
                    cur.execute(
                        """
                        UPDATE app.advisory_forward_model_observation SET
                            status=%s, reason_code=%s, message=%s, package_id=%s,
                            manifest_sha256=%s, style_profile_id=%s, style_profile_hash=%s,
                            bundle_id=%s, outcome_bundle_id=%s, price_range_bundle_id=%s,
                            feature_schema_version=%s, candidate_count=%s, shortlist_count=%s,
                            maturity_trade_date=%s, prediction_payload_json=%s,
                            observation_payload_json=%s, payload_sha256=%s, updated_at=NOW()
                        WHERE forward_run_id=%s RETURNING *
                        """,
                        _observation_update_params(observation, payload, payload_hash),
                    )
                    saved = dict(cur.fetchone())
                    _clear_observation_failure(cur, observation.forward_run_id)
                    return saved
                cur.execute(
                    """
                    INSERT INTO app.advisory_forward_model_observation (
                        observation_id, forward_run_id, program_id, binding_version_id,
                        decision_as_of_trade_date, target_trade_date, status, reason_code, message,
                        package_id, manifest_sha256, style_profile_id, style_profile_hash,
                        model_descriptor_sha256, bundle_id, outcome_bundle_id, price_range_bundle_id,
                        feature_schema_version, candidate_count, shortlist_count, maturity_trade_date,
                        prediction_payload_json, observation_payload_json, payload_sha256,
                        created_at, updated_at
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING *
                    """,
                    _observation_insert_params(observation, payload, payload_hash),
                )
                saved = dict(cur.fetchone())
                _clear_observation_failure(cur, observation.forward_run_id)
                return saved

    def mark_observation_failure(
        self,
        *,
        forward_run_id: str,
        reason_code: str,
        error: dict[str, Any],
    ) -> dict[str, Any]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_forward_run
                    SET last_stage='MODEL_OBSERVATION', last_reason_code=%s,
                        last_error_json=%s, updated_at=NOW()
                    WHERE forward_run_id=%s AND publication_status='PUBLISHED'
                    RETURNING *
                    """,
                    (reason_code, psycopg2.extras.Json(error), forward_run_id),
                )
                row = cur.fetchone()
        if row is None:
            raise InvalidStateTransitionError(
                "published advisory forward run does not exist",
                context={"forward_run_id": forward_run_id},
            )
        return dict(row)

    def get(self, forward_run_id: str) -> dict[str, Any]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM app.advisory_forward_run WHERE forward_run_id=%s", (forward_run_id,))
                run = cur.fetchone()
                if run is None:
                    raise InvalidStateTransitionError("advisory forward run does not exist")
                cur.execute(
                    "SELECT * FROM app.advisory_forward_model_observation WHERE forward_run_id=%s",
                    (forward_run_id,),
                )
                observation = cur.fetchone()
                outcome = None
                if observation is not None:
                    cur.execute(
                        "SELECT * FROM app.advisory_forward_model_observation_outcome WHERE observation_id=%s",
                        (observation["observation_id"],),
                    )
                    outcome = cur.fetchone()
        return {
            "forward_run": dict(run),
            "model_observation": dict(observation) if observation else None,
            "model_outcome": dict(outcome) if outcome else None,
        }

    def list_runs(self, *, program_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        sql = "SELECT * FROM app.advisory_forward_run"
        params: list[Any] = []
        if program_id:
            sql += " WHERE program_id=%s"
            params.append(program_id)
        sql += " ORDER BY target_trade_date DESC, program_id LIMIT %s"
        params.append(limit)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, params)
                return [dict(row) for row in cur.fetchall()]

    def retryable_model_observations(self, *, limit: int = 1) -> list[dict[str, Any]]:
        if limit <= 0:
            raise ValueError("retryable model observation limit must be positive")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT forward_run.*
                    FROM app.advisory_forward_run AS forward_run
                    JOIN app.advisory_forward_model_observation AS observation
                      ON observation.forward_run_id = forward_run.forward_run_id
                    WHERE forward_run.publication_status = 'PUBLISHED'
                      AND observation.model_descriptor_sha256 IS NOT NULL
                      AND observation.updated_at <= NOW() - INTERVAL '5 minutes'
                      AND (
                        observation.status = 'FAILED'
                        OR (
                          observation.status = 'UNAVAILABLE'
                          AND observation.reason_code = ANY(%s)
                        )
                      )
                    ORDER BY observation.updated_at ASC, forward_run.target_trade_date ASC,
                             forward_run.program_id ASC
                    LIMIT %s
                    """,
                    (sorted(RETRYABLE_MODEL_OBSERVATION_REASON_CODES), int(limit)),
                )
                return [dict(row) for row in cur.fetchall()]

    def pending_mature_model_observations(
        self,
        *,
        on_or_before: date,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            raise ValueError("mature model observation limit must be positive")
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    WITH earliest_by_program AS (
                        SELECT DISTINCT ON (observation.program_id)
                               observation.*, forward.selection_run_id,
                               forward.review_run_id, forward.list_version_id
                        FROM app.advisory_forward_model_observation AS observation
                        JOIN app.advisory_forward_run AS forward
                          ON forward.forward_run_id = observation.forward_run_id
                        LEFT JOIN app.advisory_forward_model_observation_outcome AS outcome
                          ON outcome.observation_id = observation.observation_id
                        WHERE observation.status = 'EXPERIMENTAL_SHADOW'
                          AND observation.maturity_trade_date IS NOT NULL
                          AND observation.maturity_trade_date <= %s
                          AND observation.prediction_payload_json->>'model_role' = 'meta_label_take_skip_confidence'
                          AND observation.prediction_payload_json->>'evaluation_contract_version' = 'advisory_forward_model_evaluation_v1'
                          AND outcome.observation_id IS NULL
                        ORDER BY observation.program_id, observation.maturity_trade_date,
                                 observation.target_trade_date, observation.observation_id
                    )
                    SELECT * FROM earliest_by_program
                    ORDER BY maturity_trade_date, target_trade_date, program_id
                    LIMIT %s
                    """,
                    (on_or_before, int(limit)),
                )
                return [dict(row) for row in cur.fetchall()]

    def model_forward_timeline(
        self,
        *,
        program_id: str,
        on_or_before: date,
    ) -> list[dict[str, Any]]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT forward.forward_run_id, forward.program_id, forward.program_version,
                           forward.binding_version_id, forward.decision_as_of_trade_date,
                           forward.target_trade_date, forward.selection_run_id,
                           forward.review_run_id, forward.list_version_id,
                           observation.observation_id, observation.status,
                           observation.package_id, observation.manifest_sha256,
                           observation.maturity_trade_date,
                           observation.model_descriptor_sha256, observation.bundle_id,
                           observation.prediction_payload_json, observation.payload_sha256
                    FROM app.advisory_forward_run AS forward
                    LEFT JOIN app.advisory_forward_model_observation AS observation
                      ON observation.forward_run_id = forward.forward_run_id
                    WHERE forward.program_id=%s
                      AND forward.publication_status='PUBLISHED'
                      AND forward.target_trade_date <= %s
                    ORDER BY forward.target_trade_date, forward.forward_run_id
                    """,
                    (program_id, on_or_before),
                )
                return [dict(row) for row in cur.fetchall()]

    def model_rank_gap_candidates(
        self, *, program_id: str, program_version: int, binding_version_id: str,
        package_id: str, manifest_sha256: str, after: date, before: date,
    ) -> list[dict[str, Any]]:
        """Read archived Selection evidence for superseded, unpublished attempts only."""
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    _RANK_INPUT_SELECT + """
                      AND e.package_id=%(package)s AND e.manifest_sha256=%(manifest)s
                      AND f.program_id=%(program)s AND f.program_version=%(version)s
                      AND f.binding_version_id=%(binding)s
                      AND f.target_trade_date>%(after)s AND f.target_trade_date<%(before)s
                    ORDER BY f.target_trade_date, s.run_id
                    """,
                    {"program": program_id, "version": program_version, "binding": binding_version_id,
                     "package": package_id, "manifest": manifest_sha256, "after": after, "before": before},
                )
                return [dict(row) for row in cur.fetchall()]

    def model_outcome_observation_ids(
        self,
        *,
        observation_ids: Sequence[str],
    ) -> set[str]:
        if not observation_ids:
            return set()
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT observation_id
                    FROM app.advisory_forward_model_observation_outcome
                    WHERE observation_id = ANY(%s)
                    """,
                    (list(observation_ids),),
                )
                return {str(row[0]) for row in cur.fetchall()}

    def get_model_evaluation(
        self,
        *,
        program_id: str,
        model_descriptor_sha256: str,
        first_observation_id: str,
        as_of_trade_date: date,
        include_rank_history: bool = False,
    ) -> dict[str, Any] | None:
        """On an exact miss, optionally return only the epoch's rank anchors for replay."""
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT evaluation_id, payload_sha256
                    FROM app.advisory_forward_model_evaluation
                    WHERE program_id=%s AND model_descriptor_sha256=%s
                      AND first_observation_id=%s AND as_of_trade_date=%s
                    """,
                    (program_id, model_descriptor_sha256, first_observation_id, as_of_trade_date),
                )
                row = cur.fetchone()
                if row or not include_rank_history:
                    return dict(row) if row else None
                return {"rank_history": _rank_history(cur, (program_id, model_descriptor_sha256, first_observation_id))}

    def commit_model_evaluation(
        self,
        *,
        evaluation: AdvisoryForwardModelEvaluationV1,
        outcomes: Sequence[AdvisoryForwardModelObservationOutcomeV1],
        unresolved_observation_ids: Sequence[str],
    ) -> dict[str, Any]:
        payload_hash = evaluation.payload_sha256()
        # Keep the epoch lock, evaluation, outcomes and READY transitions atomic.
        # An autocommitted header alone would suppress every subsequent retry.
        with self._publication_connection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                epoch_lock_key = (
                    "advisory_forward_model_evaluation:"
                    f"{evaluation.program_id}:{evaluation.model_descriptor_sha256}:"
                    f"{evaluation.first_observation_id}"
                )
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (epoch_lock_key,),
                )
                cur.execute(
                    """
                    SELECT * FROM app.advisory_forward_model_evaluation
                    WHERE program_id=%s AND model_descriptor_sha256=%s
                      AND first_observation_id=%s AND as_of_trade_date=%s
                    FOR UPDATE
                    """,
                    (
                        evaluation.program_id,
                        evaluation.model_descriptor_sha256,
                        evaluation.first_observation_id,
                        evaluation.as_of_trade_date,
                    ),
                )
                existing = cur.fetchone()
                if existing is not None:
                    if existing["payload_sha256"] != payload_hash:
                        raise AdvisoryForwardModelEvaluationError(
                            "forward model evaluation payload conflicts with the persisted fact",
                            reason_code=REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
                            context={"evaluation_id": existing["evaluation_id"]},
                        )
                    return dict(existing)
                history = _rank_history(
                    cur, (evaluation.program_id, evaluation.model_descriptor_sha256, evaluation.first_observation_id),
                    lock=True,
                )
                recovered = evaluation.result_payload_json.get("recovered_rank_contexts", [])
                check_rank_history(recovered, evaluation.as_of_trade_date, history)
                if recovered and evaluation.matured_outcome_count > len(outcomes) and not history:
                    raise rank_conflict(first_observation_id=evaluation.first_observation_id)
                _lock_rank_inputs(cur, evaluation.program_id, recovered)
                cur.execute(
                    """
                    INSERT INTO app.advisory_forward_model_evaluation (
                        evaluation_id, schema_version, program_id, model_descriptor_sha256,
                        bundle_id, shadow_policy_sha256, cost_policy_sha256,
                        first_observation_id, last_due_observation_id,
                        first_target_trade_date, as_of_trade_date, last_due_maturity_trade_date,
                        observation_count, due_observation_count, matured_outcome_count,
                        observation_roster_sha256, selection_input_sha256, market_input_sha256,
                        metrics_json, result_payload_json, payload_sha256, created_at
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    RETURNING *
                    """,
                    (
                        evaluation.evaluation_id,
                        evaluation.schema_version,
                        evaluation.program_id,
                        evaluation.model_descriptor_sha256,
                        evaluation.bundle_id,
                        evaluation.shadow_policy_sha256,
                        evaluation.cost_policy_sha256,
                        evaluation.first_observation_id,
                        evaluation.last_due_observation_id,
                        evaluation.first_target_trade_date,
                        evaluation.as_of_trade_date,
                        evaluation.last_due_maturity_trade_date,
                        evaluation.observation_count,
                        evaluation.due_observation_count,
                        evaluation.matured_outcome_count,
                        evaluation.observation_roster_sha256,
                        evaluation.selection_input_sha256,
                        evaluation.market_input_sha256,
                        psycopg2.extras.Json(evaluation.metrics_json),
                        psycopg2.extras.Json(evaluation.result_payload_json),
                        payload_hash,
                        evaluation.created_at,
                    ),
                )
                saved = dict(cur.fetchone())
                for outcome in outcomes:
                    cur.execute(
                        "SELECT payload_sha256 FROM app.advisory_forward_model_observation_outcome WHERE observation_id=%s FOR UPDATE",
                        (outcome.observation_id,),
                    )
                    existing_outcome = cur.fetchone()
                    outcome_hash = outcome.payload_sha256()
                    if existing_outcome is not None:
                        if existing_outcome["payload_sha256"] != outcome_hash:
                            raise AdvisoryForwardModelEvaluationError(
                                "forward model observation outcome conflicts with the persisted fact",
                                reason_code=REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
                                context={"observation_id": outcome.observation_id},
                            )
                        continue
                    cur.execute(
                        """
                        INSERT INTO app.advisory_forward_model_observation_outcome (
                            outcome_id, schema_version, observation_id, evaluation_id,
                            program_id, model_descriptor_sha256, bundle_id,
                            target_trade_date, maturity_trade_date, status,
                            entered_episode_count, exited_episode_count,
                            completed_episode_hit_rate, mean_net_return_bps,
                            outcome_payload_json, payload_sha256, created_at
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        """,
                        (
                            outcome.outcome_id,
                            outcome.schema_version,
                            outcome.observation_id,
                            outcome.evaluation_id,
                            outcome.program_id,
                            outcome.model_descriptor_sha256,
                            outcome.bundle_id,
                            outcome.target_trade_date,
                            outcome.maturity_trade_date,
                            outcome.status,
                            outcome.entered_episode_count,
                            outcome.exited_episode_count,
                            outcome.completed_episode_hit_rate,
                            outcome.mean_net_return_bps,
                            psycopg2.extras.Json(outcome.outcome_payload_json),
                            outcome_hash,
                            outcome.created_at,
                        ),
                    )
                    cur.execute(
                        """
                        UPDATE app.advisory_forward_model_observation
                        SET evaluation_status='READY', evaluation_reason_code=NULL,
                            evaluation_error_json=NULL, evaluated_at=NOW()
                        WHERE observation_id=%s
                        """,
                        (outcome.observation_id,),
                    )
                if unresolved_observation_ids:
                    cur.execute(
                        """
                        UPDATE app.advisory_forward_model_observation
                        SET evaluation_status='WAITING_DATA',
                            evaluation_reason_code='ADVISORY_FORWARD_MODEL_EVALUATION_EPISODE_CENSORED',
                            evaluation_error_json=%s, evaluated_at=NULL
                        WHERE observation_id = ANY(%s) AND evaluation_status <> 'READY'
                        """,
                        (
                            psycopg2.extras.Json({"message": "one or more policy episodes remain active at the evaluation watermark"}),
                            list(unresolved_observation_ids),
                        ),
                    )
                return saved

    def mark_model_evaluation_failure(
        self,
        *,
        observation_id: str,
        reason_code: str,
        error: dict[str, Any],
        waiting_data: bool,
    ) -> None:
        with self._conn_factory() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE app.advisory_forward_model_observation
                    SET evaluation_status=%s, evaluation_reason_code=%s,
                        evaluation_error_json=%s, evaluated_at=NULL
                    WHERE observation_id=%s AND evaluation_status <> 'READY'
                    """,
                    (
                        "WAITING_DATA" if waiting_data else "FAILED",
                        reason_code,
                        psycopg2.extras.Json(error),
                        observation_id,
                    ),
                )

    def model_metrics(self, program_id: str, *, as_of_date: date) -> dict[str, Any]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT forward.target_trade_date, observation.observation_id,
                           observation.status, observation.model_descriptor_sha256,
                           observation.bundle_id, observation.maturity_trade_date,
                           observation.evaluation_status,
                           evaluation_reason_code, evaluation_error_json,
                           observation.prediction_payload_json->>'model_role' AS model_role,
                           observation.prediction_payload_json->>'evaluation_contract_version'
                             AS evaluation_contract_version,
                           observation.prediction_payload_json->>'shadow_policy_sha256'
                             AS shadow_policy_sha256,
                           observation.prediction_payload_json->>'cost_policy_sha256'
                             AS cost_policy_sha256,
                           observation.prediction_payload_json->>'reason_code'
                             AS prediction_reason_code
                    FROM app.advisory_forward_run AS forward
                    LEFT JOIN app.advisory_forward_model_observation AS observation
                      ON observation.forward_run_id=forward.forward_run_id
                    WHERE forward.program_id=%s AND forward.publication_status='PUBLISHED'
                    ORDER BY forward.target_trade_date, forward.forward_run_id
                    """,
                    (program_id,),
                )
                rows = [dict(row) for row in cur.fetchall()]
                epoch: list[dict[str, Any]] = []
                eligible_indexes = [index for index, row in enumerate(rows) if _model_evaluation_identity(row)]
                trailing_row = rows[-1] if rows else None
                trailing_gap = False
                if eligible_indexes:
                    latest_index = eligible_indexes[-1]
                    latest_identity = _model_evaluation_identity(rows[latest_index])
                    trailing_gap = latest_index != len(rows) - 1
                    index = latest_index
                    while index >= 0 and _model_evaluation_identity(rows[index]) == latest_identity:
                        epoch.append(rows[index])
                        index -= 1
                    epoch.reverse()
                evaluation = None
                if epoch:
                    cur.execute(
                        """
                        SELECT evaluation_id, schema_version, program_id,
                               model_descriptor_sha256, bundle_id,
                               shadow_policy_sha256, cost_policy_sha256,
                               first_observation_id, last_due_observation_id,
                               first_target_trade_date, as_of_trade_date,
                               last_due_maturity_trade_date, observation_count,
                               due_observation_count, matured_outcome_count,
                               observation_roster_sha256, selection_input_sha256,
                               market_input_sha256, metrics_json, payload_sha256,
                               created_at
                        FROM app.advisory_forward_model_evaluation
                        WHERE program_id=%s AND first_observation_id=%s
                          AND as_of_trade_date <= %s
                        ORDER BY as_of_trade_date DESC, created_at DESC LIMIT 1
                        """,
                        (program_id, epoch[0]["observation_id"], as_of_date),
                    )
                    evaluation = cur.fetchone()
        due_rows = [row for row in epoch if row.get("maturity_trade_date") and row["maturity_trade_date"] <= as_of_date]
        future_maturities = [row["maturity_trade_date"] for row in epoch if row.get("maturity_trade_date") and row["maturity_trade_date"] > as_of_date]
        failure = next(
            (
                row
                for row in due_rows
                if row.get("evaluation_status") in {"WAITING_DATA", "FAILED"}
            ),
            None,
        )
        if trailing_gap and trailing_row is not None:
            failure = trailing_row
        due_count = len(due_rows)
        if trailing_gap:
            status = "FAILED" if trailing_row and trailing_row.get("status") == "FAILED" else "WAITING_DATA"
        elif due_count == 0:
            status = "EVIDENCE_IMMATURE"
        elif failure is not None:
            status = str(failure["evaluation_status"])
        elif evaluation is not None:
            status = "READY"
        else:
            status = "WAITING_DATA"
        return {
            "schema_version": "advisory_forward_model_metrics_response_v1",
            "program_id": program_id,
            "status": status,
            "observation_count": len(epoch),
            "due_observation_count": due_count,
            "next_maturity_trade_date": min(future_maturities) if future_maturities else None,
            "epoch_first_observation_id": epoch[0]["observation_id"] if epoch else None,
            "model_descriptor_sha256": epoch[-1]["model_descriptor_sha256"] if epoch else None,
            "bundle_id": epoch[-1]["bundle_id"] if epoch else None,
            "reason_code": (
                failure.get("evaluation_reason_code")
                or failure.get("prediction_reason_code")
                if failure
                else None
            ),
            "error": dict(failure.get("evaluation_error_json") or {}) if failure else None,
            "evaluation": dict(evaluation) if evaluation else None,
        }

    def pending_settlements(self, *, on_or_before: date) -> list[dict[str, Any]]:
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT * FROM app.advisory_forward_run
                    WHERE publication_status='PUBLISHED'
                      AND settlement_status IN ('NOT_DUE','WAITING_DATA','FAILED')
                      AND target_trade_date <= %s
                    ORDER BY target_trade_date, program_id
                    """,
                    (on_or_before,),
                )
                return [dict(row) for row in cur.fetchall()]

    def commit_settlement(
        self,
        *,
        forward_run_id: str,
        expected_active_episode_state_hash: str,
        expected_program_version: int,
        expected_program_status: str,
        result: Any,
        decisions: list[AdvisoryReviewDecision],
        program: AdvisoryProgram,
        settlement_payload: dict[str, Any],
    ) -> dict[str, Any]:
        payload_hash = canonical_json_sha256(settlement_payload)
        with self._conn_factory() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM app.advisory_forward_run WHERE forward_run_id=%s FOR UPDATE", (forward_run_id,))
                forward = cur.fetchone()
                if forward is None or forward["publication_status"] != "PUBLISHED":
                    raise InvalidStateTransitionError("advisory forward run is not published")
                if forward["settlement_status"] in {"SETTLED", "NOT_ENTERED"}:
                    if forward["settlement_payload_sha256"] != payload_hash:
                        raise InvalidStateTransitionError("advisory forward settlement payload conflicts")
                    return dict(forward)
                cur.execute(
                    "SELECT version, status FROM app.advisory_program WHERE program_id=%s FOR UPDATE",
                    (program.program_id,),
                )
                program_row = cur.fetchone()
                if program_row is None:
                    raise InvalidStateTransitionError("advisory Program does not exist")
                if int(program_row["version"]) != expected_program_version:
                    raise InvalidStateTransitionError(
                        "advisory Program changed during forward settlement",
                        context={"program_id": program.program_id},
                    )
                if str(program_row["status"]) != expected_program_status:
                    raise InvalidStateTransitionError(
                        "advisory Program status changed during forward settlement",
                        context={"program_id": program.program_id},
                    )
                cur.execute(
                    """SELECT DISTINCT ON (episode_id) episode_id, episode_payload_json
                       FROM app.advisory_episode_return WHERE program_id=%s
                       ORDER BY episode_id, updated_at DESC, created_at DESC""",
                    (program.program_id,),
                )
                active_payloads = [row["episode_payload_json"] for row in cur.fetchall() if row["episode_payload_json"].get("status") == "ACTIVE"]
                if canonical_json_sha256(sorted(active_payloads, key=lambda row: row["episode_id"])) != expected_active_episode_state_hash:
                    raise AdvisoryForwardActiveEpisodeStateConflictError(
                        "active episode state changed during forward settlement",
                        context={"forward_run_id": forward_run_id},
                    )
                for episode in result.active_pool:
                    cur.execute(
                        """INSERT INTO app.advisory_episode_return (
                            episode_id, program_id, program_version, symbol, episode_status,
                            signal_date, effective_entry_date, entry_price, entry_price_basis,
                            entry_rank, entry_score, current_rank, current_score, exit_signal_date,
                            effective_exit_date, exit_price, exit_price_basis, exit_reason,
                            holding_trading_days, return_bps, is_win, win_rate_inclusion_status,
                            max_runup_bps, max_drawdown_bps, still_active_mark_price,
                            price_quality_status, weak_rank_confirm_days, source_run_id,
                            evidence_json, episode_payload_json, created_at, updated_at
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        _episode_sql_params(episode),
                    )
                for decision in decisions:
                    cur.execute(
                        """INSERT INTO app.advisory_daily_review (
                            program_id, program_version, episode_id, binding_version_id, review_run_id,
                            list_version_id, watchlist_item_id, code, trade_date, evidence_id, score,
                            rank, current_price, entry_band_json, stop_price, take_price, action,
                            reason_code, policy_sha256, guidance_status, price_basis,
                            feature_availability_ts, t1_note, layer, review_status,
                            fusion_evidence_json, decision_input_json
                        ) VALUES (%s,%s,%s,%s,%s,%s,NULL,%s,%s,NULL,%s,%s,%s,NULL,NULL,NULL,%s,%s,%s,%s,%s,%s,NULL,'advisory_program',%s,%s,%s)""",
                        _decision_sql_params(decision),
                    )
                metrics = dict(result.metrics)
                cur.execute(
                    """INSERT INTO app.advisory_program_metric_snapshot (
                        program_id, snapshot_date, enabled_since, entered_episode_count,
                        active_count, take_profit_count, stop_loss_count, win_rate,
                        avg_return_bps, median_return_bps, max_drawdown_bps,
                        avg_holding_days, last_review_status, metrics_json
                    ) VALUES (%s,CURRENT_DATE,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    _metric_sql_params(program.program_id, metrics),
                )
                cur.execute(
                    """UPDATE app.advisory_program SET status=%s, last_review_status=%s,
                       latest_review_trade_date=%s, program_payload_json=%s, updated_at=NOW()
                       WHERE program_id=%s""",
                    (
                        program.status,
                        program.last_review_status,
                        program.latest_review_trade_date,
                        psycopg2.extras.Json(program_to_dict(program)),
                        program.program_id,
                    ),
                )
                cur.execute(
                    "UPDATE app.advisory_review_run SET status=%s, finished_at=NOW() WHERE review_run_id=%s",
                    ("SUCCEEDED" if result.review_status == "SUCCEEDED" else "WAITING_DATA", forward["review_run_id"]),
                )
                settlement_status = (
                    "WAITING_DATA"
                    if result.review_status == "WAITING_DATA"
                    else "SETTLED"
                    if decisions
                    else "NOT_ENTERED"
                )
                cur.execute(
                    """UPDATE app.advisory_forward_run SET settlement_status=%s,
                       active_episode_state_hash=%s, settlement_payload_sha256=%s,
                       run_payload_json=run_payload_json || %s, last_stage='TARGET_OPEN_SETTLE',
                       last_reason_code=%s, last_error_json=NULL,
                       settled_at=CASE WHEN %s IN ('SETTLED','NOT_ENTERED') THEN NOW() ELSE NULL END,
                       updated_at=NOW()
                       WHERE forward_run_id=%s RETURNING *""",
                    (
                        settlement_status,
                        expected_active_episode_state_hash,
                        payload_hash,
                        psycopg2.extras.Json({"settlement": settlement_payload}),
                        "ADVISORY_FORWARD_TARGET_OPEN_WAITING_DATA" if settlement_status == "WAITING_DATA" else None,
                        settlement_status,
                        forward_run_id,
                    ),
                )
                return dict(cur.fetchone())


def _observation_insert_params(observation: AdvisoryForwardModelObservationV1, payload: dict[str, Any], payload_hash: str) -> tuple[Any, ...]:
    return (
        observation.observation_id, observation.forward_run_id, observation.program_id,
        observation.binding_version_id, observation.decision_as_of_trade_date,
        observation.target_trade_date, observation.status, observation.reason_code,
        observation.message, observation.package_id, observation.manifest_sha256,
        observation.style_profile_id, observation.style_profile_hash,
        observation.model_descriptor_sha256, observation.bundle_id,
        observation.outcome_bundle_id, observation.price_range_bundle_id,
        observation.feature_schema_version, observation.candidate_count,
        observation.shortlist_count, observation.maturity_trade_date,
        psycopg2.extras.Json(observation.prediction_payload_json),
        psycopg2.extras.Json(payload), payload_hash, observation.created_at, observation.updated_at,
    )


def _clear_observation_failure(cur: Any, forward_run_id: str) -> None:
    cur.execute(
        """
        UPDATE app.advisory_forward_run
        SET last_stage='MODEL_OBSERVATION',
            last_reason_code=CASE
                WHEN run_payload_json->'publication_timing'->>'execution_eligible'='false'
                THEN 'ADVISORY_FORWARD_LATE_PUBLICATION_NOT_ENTERED' ELSE NULL END,
            last_error_json=NULL, updated_at=NOW()
        WHERE forward_run_id=%s AND publication_status='PUBLISHED'
        """,
        (forward_run_id,),
    )


def _model_evaluation_identity(row: Mapping[str, Any]) -> tuple[str, str, str, str] | None:
    if (
        row.get("status") != "EXPERIMENTAL_SHADOW"
        or row.get("model_role") != "meta_label_take_skip_confidence"
        or row.get("evaluation_contract_version") != "advisory_forward_model_evaluation_v1"
    ):
        return None
    identity = (
        str(row.get("model_descriptor_sha256") or ""),
        str(row.get("bundle_id") or ""),
        str(row.get("shadow_policy_sha256") or ""),
        str(row.get("cost_policy_sha256") or ""),
    )
    return identity if all(identity) else None


def _validate_observation_identity(
    observation: AdvisoryForwardModelObservationV1,
    forward: Mapping[str, Any] | None,
) -> None:
    if forward is None or forward["publication_status"] != "PUBLISHED":
        raise InvalidStateTransitionError(
            "model observation requires a published advisory forward run",
            context={"forward_run_id": observation.forward_run_id},
        )
    expected = {
        "program_id": forward["program_id"],
        "binding_version_id": forward["binding_version_id"],
        "decision_as_of_trade_date": forward["decision_as_of_trade_date"],
        "target_trade_date": forward["target_trade_date"],
    }
    actual = {
        "program_id": observation.program_id,
        "binding_version_id": observation.binding_version_id,
        "decision_as_of_trade_date": observation.decision_as_of_trade_date,
        "target_trade_date": observation.target_trade_date,
    }
    if actual != expected:
        raise InvalidStateTransitionError(
            "model observation identity differs from its advisory forward run",
            context={"forward_run_id": observation.forward_run_id},
        )
    resolution = dict(forward.get("model_resolution_json") or {})
    if resolution.get("status") == "CONFIGURED" and (
        observation.model_descriptor_sha256 != resolution.get("descriptor_sha256")
        or observation.bundle_id != resolution.get("bundle_id")
    ):
        raise InvalidStateTransitionError(
            "model observation differs from the publication-frozen descriptor",
            context={"forward_run_id": observation.forward_run_id},
        )


def _observation_update_params(observation: AdvisoryForwardModelObservationV1, payload: dict[str, Any], payload_hash: str) -> tuple[Any, ...]:
    return (
        observation.status, observation.reason_code, observation.message, observation.package_id,
        observation.manifest_sha256, observation.style_profile_id, observation.style_profile_hash,
        observation.bundle_id, observation.outcome_bundle_id, observation.price_range_bundle_id,
        observation.feature_schema_version, observation.candidate_count, observation.shortlist_count,
        observation.maturity_trade_date, psycopg2.extras.Json(observation.prediction_payload_json),
        psycopg2.extras.Json(payload), payload_hash, observation.forward_run_id,
    )


def _decision_sql_params(decision: AdvisoryReviewDecision) -> tuple[Any, ...]:
    return (
        decision.program_id, decision.program_version, decision.episode_id,
        decision.binding_version_id, decision.review_run_id, decision.list_version_id,
        decision.symbol, decision.trade_date, decision.score, decision.rank,
        decision.exit_price if decision.action == ACTION_EXIT else decision.entry_price,
        decision.action, decision.reason_code,
        decision.evidence_json.get("review_policy_sha256") or "unknown",
        decision.evidence_json.get("guidance_status") or "rule_default",
        decision.evidence_json.get("price_basis") or PRICE_BASIS_NEXT_OPEN,
        decision.created_at, decision.review_status,
        psycopg2.extras.Json(decision.evidence_json), psycopg2.extras.Json(decision_to_dict(decision)),
    )


def _metric_sql_params(program_id: str, metrics: dict[str, Any]) -> tuple[Any, ...]:
    return (
        program_id, metrics.get("enabled_since"), metrics.get("entered_episode_count"),
        metrics.get("active_count"), metrics.get("take_profit_count"), metrics.get("stop_loss_count"),
        metrics.get("win_rate"), metrics.get("avg_return_bps"), metrics.get("median_return_bps"),
        metrics.get("max_drawdown_bps"), metrics.get("avg_holding_days"),
        metrics.get("last_review_status"), psycopg2.extras.Json(metrics),
    )
