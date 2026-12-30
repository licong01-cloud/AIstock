from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import date

import pytest

from backend.services.advisory_forward.errors import (
    REASON_MODEL_EVALUATION_IDENTITY_CONFLICT,
    AdvisoryForwardModelEvaluationError,
)
from backend.services.advisory_forward.models import (
    AdvisoryForwardModelEvaluationV1,
    AdvisoryForwardModelObservationOutcomeV1,
)
from backend.services.advisory_forward.repository import AdvisoryForwardPGRepository
from backend.services.advisory_forward.rank_recovery import REASON_SEQUENCE_INCOMPLETE, retained_input_sha256
from backend.services.data_integrity.inputs import verify_capture
from backend.services.selection_center.runtime_profile import validate_runtime_profile_binding
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.tests.advisory_model_first.test_forward_model_evaluation_recovery import (
    GAPS, MANIFEST, PACKAGE, _assert_only_september_first_missing, _first_exit_signal, _replace_gap_inputs,
    _selection, history as history,
)


class _Cursor:
    def __init__(self, state: dict) -> None:
        self.state = state
        self.row = None

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, sql: str, params=()) -> None:
        normalized = " ".join(sql.split())
        self.state.setdefault("sql", []).append(normalized)
        self.row = None
        self.rows = self.state.get("rows", [])
        if normalized.startswith("SELECT * FROM app.advisory_forward_model_evaluation"):
            self.row = self.state.get("evaluation")
        elif normalized.startswith("SELECT evaluation_id, as_of_trade_date,"):
            self.state["epoch"] = params
            self.rows = self.state.get("history", [])
        elif "FOR SHARE OF f, s, e, a" in normalized:
            self.locked = self.state["sources"][params[2]] if "sources" in self.state else self.state
            self.row = self.locked.get("source")
        elif normalized.startswith("SELECT symbol, rank, score, explanation AS component_scores"):
            self.rows = self.locked["ranks"]
        elif normalized.startswith("SELECT package_id, manifest_sha256, symbol, rank, score"):
            self.rows = self.locked["packages"]
        elif normalized.startswith("SELECT package_id, manifest_sha256, symbol, raw_rank, score"):
            self.rows = self.locked["excluded"]
        elif normalized.startswith("SELECT evaluation_id, schema_version, program_id"):
            self.row = self.state.get("metrics_evaluation")
        elif normalized.startswith("INSERT INTO app.advisory_forward_model_evaluation"):
            self.state["evaluation_insert_count"] = self.state.get("evaluation_insert_count", 0) + 1
            self.state["evaluation"] = {"evaluation_id": params[0], "payload_sha256": params[-2]}
            self.row = self.state["evaluation"]
        elif normalized.startswith("SELECT payload_sha256 FROM app.advisory_forward_model_observation_outcome"):
            payload_hash = self.state.setdefault("outcomes", {}).get(params[0])
            self.row = {"payload_sha256": payload_hash} if payload_hash else None
        elif normalized.startswith("INSERT INTO app.advisory_forward_model_observation_outcome"):
            self.state["outcome_insert_count"] = self.state.get("outcome_insert_count", 0) + 1
            self.state.setdefault("outcomes", {})[params[2]] = params[-2]

    def fetchone(self):
        return self.row

    def fetchall(self):
        return self.rows


class _Connection:
    def __init__(self, state: dict) -> None:
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def cursor(self, **_kwargs):
        return _Cursor(self.state)


def _evaluation() -> AdvisoryForwardModelEvaluationV1:
    return AdvisoryForwardModelEvaluationV1(
        evaluation_id="adveval_test",
        program_id="advp_test",
        model_descriptor_sha256="d" * 64,
        bundle_id="e" * 64,
        shadow_policy_sha256="a" * 64,
        cost_policy_sha256="b" * 64,
        first_observation_id="advobs_1",
        last_due_observation_id="advobs_1",
        first_target_trade_date=date(2026, 1, 5),
        as_of_trade_date=date(2026, 1, 7),
        last_due_maturity_trade_date=date(2026, 1, 7),
        observation_count=3,
        due_observation_count=1,
        matured_outcome_count=1,
        observation_roster_sha256="1" * 64,
        selection_input_sha256="2" * 64,
        market_input_sha256="3" * 64,
        metrics_json={"coverage": 1.0},
        result_payload_json={"daily": []},
    )


def _outcome() -> AdvisoryForwardModelObservationOutcomeV1:
    return AdvisoryForwardModelObservationOutcomeV1(
        outcome_id="advout_test",
        observation_id="advobs_1",
        evaluation_id="adveval_test",
        program_id="advp_test",
        model_descriptor_sha256="d" * 64,
        bundle_id="e" * 64,
        target_trade_date=date(2026, 1, 5),
        maturity_trade_date=date(2026, 1, 7),
        status="MATURED",
        entered_episode_count=1,
        exited_episode_count=1,
        completed_episode_hit_rate=1.0,
        mean_net_return_bps=10.0,
        outcome_payload_json={"episodes": [{"status": "EXITED"}]},
    )


def test_forward_model_evaluation_repository_is_idempotent_and_rejects_payload_drift() -> None:
    state: dict = {}
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))
    evaluation = _evaluation()
    outcome = _outcome()

    first = repository.commit_model_evaluation(
        evaluation=evaluation,
        outcomes=[outcome],
        unresolved_observation_ids=[],
    )
    second = repository.commit_model_evaluation(
        evaluation=evaluation,
        outcomes=[outcome],
        unresolved_observation_ids=[],
    )

    assert first == second
    assert state["evaluation_insert_count"] == 1
    assert state["outcome_insert_count"] == 1
    assert any("pg_advisory_xact_lock" in sql for sql in state["sql"])
    assert any("evaluation_status='READY'" in sql for sql in state["sql"])

    changed = replace(evaluation, metrics_json={"coverage": 0.5})
    with pytest.raises(AdvisoryForwardModelEvaluationError) as excinfo:
        repository.commit_model_evaluation(
            evaluation=changed,
            outcomes=[outcome],
            unresolved_observation_ids=[],
        )
    assert excinfo.value.reason_code == REASON_MODEL_EVALUATION_IDENTITY_CONFLICT


def test_partial_evaluation_rolls_back_header_and_retry_can_commit_outcome() -> None:
    state = {}

    class Transaction(_Connection):
        autocommit = True
        fail_once = True

        def rollback(self):
            assert not self.autocommit
            self.state.clear()

        def commit(self):
            assert not self.autocommit
            self.state["committed"] = True

        def cursor(self, **kwargs):
            assert not self.autocommit
            cursor = super().cursor(**kwargs)
            execute = cursor.execute

            def write(sql, params=()):
                if self.fail_once and "INSERT INTO app.advisory_forward_model_observation_outcome" in sql:
                    self.fail_once = False
                    assert self.state["evaluation"]
                    raise RuntimeError("interrupted outcome")
                execute(sql, params)

            cursor.execute = write
            return cursor

    conn = Transaction(state)
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: conn)
    params = dict(evaluation=_evaluation(), outcomes=[_outcome()], unresolved_observation_ids=[])
    with pytest.raises(RuntimeError, match="interrupted outcome"):
        repository.commit_model_evaluation(**params)
    assert conn.autocommit and not state
    repository.commit_model_evaluation(**params)
    assert conn.autocommit and state["committed"]
    assert state["evaluation_insert_count"] == state["outcome_insert_count"] == 1


def test_rank_gap_lookup_requires_unpublished_attempt_and_pinned_successful_selection():
    state = {}
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))
    assert not repository.model_rank_gap_candidates(
        program_id="program", program_version=1, binding_version_id="binding",
        package_id="pkg", manifest_sha256="a" * 64, after=date(2026, 8, 31), before=date(2026, 9, 2),
    )
    sql = state["sql"][-1]
    assert sql.startswith("SELECT") and "f.published_at IS NULL" in sql
    assert "s.status='SUCCEEDED'" in sql and "e.manifest_sha256=%(manifest)s" in sql
    assert "f.binding_version_id=%(binding)s" in sql and "f.program_version=%(version)s" in sql
    assert "e.cutoff_date=f.decision_as_of_trade_date" in sql and "s.trade_date=f.target_trade_date" in sql
    assert "f.target_trade_date>%(after)s AND f.target_trade_date<%(before)s" in sql
    assert "JOIN strategy_pkg.selection_score_artifact" in sql and "to_jsonb(a) AS score_artifact" in sql
    assert "a.manifest_sha256=e.manifest_sha256" in sql and "a.trade_date=e.target_trade_date" in sql
    for field in ("s.created_at", "s.completed_at", "e.created_at", "a.created_at"):
        assert f"({field} AT TIME ZONE 'Asia/Shanghai')::date=" in sql


def _locked_inputs(run, source):
    identity = dict(package_id=PACKAGE, manifest_sha256=MANIFEST)
    source.update(identity, mode=run.mode.value, status=run.status.value, package_ids=run.package_ids,
                  data_source=run.data_source)
    ranks = [dict(symbol=c.symbol, rank=c.rank, score=c.score) for c in run.aggregate_results]
    anchor = dict(
        forward_run_id=source["forward_run_id"], selection_run_id=run.run_id, evidence_id=source["evidence_id"],
        target_trade_date=str(run.trade_date), decision_as_of_trade_date=str(source["decision_as_of_trade_date"]),
        artifact_hash=source["artifact_hash"], input_sha256=retained_input_sha256(source),
        score_artifact_id=source["score_artifact"]["artifact_id"], rank_sha256=canonical_json_sha256(ranks),
    )
    evaluation = replace(_evaluation(), as_of_trade_date=date(2026, 10, 9),
                         result_payload_json={"recovered_rank_contexts": [anchor]})
    state = dict(
        source=source,
        ranks=[dict(r, component_scores=deepcopy(c.component_scores))
               for r, c in zip(ranks, run.aggregate_results, strict=True)],
        packages=[dict(identity, rank=c.rank, symbol=c.symbol, score=c.score, component_scores=deepcopy(c.component_scores))
                  for c in run.package_results[PACKAGE]],
        excluded=[dict(identity, raw_rank=c.rank, symbol=c.symbol, score=c.score, context=deepcopy(c.context),
                       reason=c.reason, source=c.source) for c in run.excluded_results.get(PACKAGE, [])],
    )
    return state, anchor, evaluation


def _locked_history(history):
    state, anchors = {"sources": {}}, []
    for row in history.receipts.values():
        run = history.selections[row["selection_run_id"]]
        locked, anchor, _ = _locked_inputs(run, deepcopy(row))
        state["sources"][run.run_id] = locked
        anchors.append(anchor)
    return state, anchors, AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))


@pytest.mark.parametrize(("daily", "as_of", "fault", "exit_day"), [
    (False, {}, "uninspected_tail", "2026-09-22"),
    (False, {}, None, "2026-09-01"),
    (True, {}, "uninspected_tail", "2026-09-22"),
    (True, {GAPS[0]: None}, "uninspected_tail", "2026-09-22"),
    (True, dict.fromkeys(GAPS), "uninspected_tail", "2026-09-22"),
    (True, dict.fromkeys(GAPS), None, "2026-09-01"),
    (True, {GAPS[0]: "2026-08-31"}, "restore", "2026-09-22"),
    (True, {}, "terminal", "2026-09-01"),
])
def test_retained_st_and_rolling_pit_recover_and_commit(history, daily, as_of, fault, exit_day):
    run = _replace_gap_inputs(history, daily=daily, displaced=True, fault=fault, as_of_by_day=as_of)
    _first_exit_signal(history)
    for day, row in history.receipts.items():
        parent = row["retained_config"]
        for config in (parent, parent["package_runtime_configs"][PACKAGE]):
            validate_runtime_profile_binding(config)
            if daily:
                binding = config["selection_artifact_config"]["input_readiness_by_package"][PACKAGE]
                capture = row["score_artifact"]["metadata"]["artifact_input_context"]["input_capture"]
                assert capture["pit_identity"]["mode"] == "canonical_v2_rolling_runtime"
                assert capture["pit_identity"].get("universe_as_of", "omit") == as_of.get(day, "omit")
                verify_capture(binding, capture)
    if exit_day == "2026-09-01":
        exclusion, = run.excluded_results[PACKAGE]
        assert exclusion.symbol == "000001.SZ" and exclusion.context["reason_codes"] == ["st_pit_not_eligible"]
        event = exclusion.context["source_events"][0]["known_target_events"][0]
        assert event["known_date"] == "2026-08-31" and event["action_date"] == exit_day
        assert event["event_kind"] == ("delisting_confirmed" if fault == "terminal" else "st_negative")
    else:
        assert not run.excluded_results[PACKAGE] and run.aggregate_results[0].symbol == "000001.SZ"
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"
    saved = history.repo.committed
    evaluation = saved["evaluation"]
    daily_rows = evaluation.result_payload_json["daily"]
    assert (len(daily_rows), evaluation.observation_count, len(saved["outcomes"])) == (28, 26, 7)
    assert [r["entered_count"] for r in daily_rows if date.fromisoformat(r["target_trade_date"]) in GAPS] == [0, 0]
    first = next(o for o in saved["outcomes"] if o.observation_id == "obs_2026-08-25")
    episode = next(e for e in first.outcome_payload_json["episodes"] if e["instrument"] == "000001.SZ")
    assert episode["exit_trade_date"] == exit_day
    state, _, repository = _locked_history(history)
    repository.commit_model_evaluation(**saved)
    assert sum("FOR SHARE" in sql for sql in state["sql"]) == 8
    assert state["evaluation_insert_count"] == 1 and state["outcome_insert_count"] == 7


@pytest.mark.parametrize(("daily", "as_of", "fault"), [
    (False, {}, "flip"), (True, {}, "flip"), (True, dict.fromkeys(GAPS), "flip"),
    (True, {GAPS[0]: "2026-09-01"}, "uninspected_tail"),
    (True, {GAPS[0]: "bad-date"}, "uninspected_tail"),
    (True, {GAPS[0]: None}, "frozen_null"),
    *((True, {}, fault) for fault in (
        "no_blocker", "bad_action", "no_reason", "false_reason", "false_buy", "expired_span", "late_event",
        "wrong_rule", "wrong_generation", "null_end", "null_fact", "null_data", "null_visible",
        "stale_action", "restore_only", "unknown_action",
    )),
])
def test_inconsistent_st_or_capture_fails_recovery_and_locked_commit(history, daily, as_of, fault):
    _replace_gap_inputs(history, daily=daily, displaced=True, fault=fault, as_of_by_day=as_of)
    _first_exit_signal(history)
    state, anchors, repository = _locked_history(history)
    _assert_only_september_first_missing(history)
    assert history.repo.committed is None

    # Reach the write boundary independently with all seven outcomes. Bind the
    # probe to the invalid rows' own digests so an identity mismatch cannot mask a bad decision.
    _replace_gap_inputs(history, daily=daily, displaced=True)
    _first_exit_signal(history)

    def commit(evaluation, outcomes, **kwargs):
        assert len(outcomes) == 7
        payload = dict(evaluation.result_payload_json, recovered_rank_contexts=anchors)
        return repository.commit_model_evaluation(
            evaluation=replace(evaluation, result_payload_json=payload), outcomes=outcomes, **kwargs,
        )

    history.repo.commit_model_evaluation = commit
    history.repo.failure = None
    _assert_only_september_first_missing(history)
    assert sum("FOR SHARE" in sql for sql in state["sql"]) == 8
    assert not any(sql.startswith(("INSERT", "UPDATE")) for sql in state["sql"])


@pytest.mark.parametrize("missing", [(), GAPS[:1], GAPS[1:], GAPS])
def test_service_commit_validates_both_locked_days_before_inserting(history, missing):
    _replace_gap_inputs(history, daily=True, activation=True, multi=True, displaced=True)
    state = {"sources": {}}
    for day, source in history.receipts.items():
        run = history.selections[source["selection_run_id"]]
        locked, _, _ = _locked_inputs(run, deepcopy(source))
        if day in missing:
            locked["excluded"].clear()  # disappeared after discovery, source and aggregate hashes unchanged
        state["sources"][run.run_id] = locked
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))
    history.repo.commit_model_evaluation = repository.commit_model_evaluation
    result = history.service.run_once()["results"][0]
    if missing:
        assert result["status"] == "WAITING_DATA" and result["reason_code"] == REASON_SEQUENCE_INCOMPLETE
        assert history.repo.failure["error"]["context"]["missing_targets"] == list(map(str, missing))
        assert not any(sql.startswith(("INSERT", "UPDATE")) for sql in state["sql"])
    else:
        assert result["status"] == "MODEL_EVALUATION_READY"
        assert state["evaluation_insert_count"] == 1 and state["outcome_insert_count"] == 7


@pytest.mark.parametrize("fault", [
    "erase", "overlap", "drop", "lost_exclusion", "other_exclusion", "package_drift", "aggregate_drift",
    "stale", "different_revision", "end", "bad_config",
])
def test_commit_rejects_unproven_top40_before_any_write_even_with_matching_hashes(fault):
    run, source = _selection(date(2026, 8, 31), GAPS[0], displaced=True, fault=fault, risk=fault != "drop",
                             daily=fault in ("stale", "different_revision"))
    if fault == "bad_config":
        run.runtime_config["package_runtime_configs"][PACKAGE]["hmm"] = ["bad"]
    state, _, evaluation = _locked_inputs(run, source)
    if fault == "lost_exclusion":
        state["excluded"].clear()
    elif fault == "other_exclusion":
        state["excluded"][0]["symbol"] = state["ranks"][0]["symbol"]
    elif fault == "package_drift":
        state["packages"][0]["score"] = -1.0
    elif fault == "aggregate_drift":
        state["ranks"][0]["component_scores"]["event_risk"]["can_buy"] = False
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))
    with pytest.raises(AdvisoryForwardModelEvaluationError) as exc:
        repository.commit_model_evaluation(evaluation=evaluation, outcomes=[_outcome()], unresolved_observation_ids=[])
    assert exc.value.reason_code == REASON_SEQUENCE_INCOMPLETE
    assert exc.value.context["missing_targets"] == ["2026-09-01"]
    assert not any(sql.startswith(("INSERT", "UPDATE")) for sql in state["sql"])
    for table in ("package_result", "aggregate_result", "excluded_result"):
        assert any(f"FROM selection.{table}" in sql and sql.endswith("FOR SHARE") for sql in state["sql"])


@pytest.mark.parametrize("race", [
    "same", "lost", "changed_source", "rank_changed", "prior_replaced", "prior_missing", "prior_corrupt",
    "prior_input_changed", "prior_rank_changed", "prior_extra", "older_conflict",
])
def test_commit_rechecks_frozen_overlap_and_selection_under_epoch_lock(race):
    run, source = _selection(date(2026, 8, 31), GAPS[0])
    state, anchor, evaluation = _locked_inputs(run, source)
    prior = deepcopy(anchor)
    head = dict(evaluation_id="first", as_of_trade_date=date(2026, 10, 8), recovered_rank_contexts=[prior])
    state["history"] = [head]
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))
    read = repository.get_model_evaluation(
        program_id=evaluation.program_id, model_descriptor_sha256=evaluation.model_descriptor_sha256,
        first_observation_id=evaluation.first_observation_id, as_of_trade_date=evaluation.as_of_trade_date,
        include_rank_history=True,
    )
    assert read["rank_history"] == [head]
    assert state["epoch"] == (evaluation.program_id, evaluation.model_descriptor_sha256, evaluation.first_observation_id)
    if race == "lost":
        state["source"] = None
    elif race == "changed_source":
        source["retained_config"]["top_k"] = 39
    elif race == "rank_changed":
        state["ranks"][0]["score"] = -1.0
    elif race == "prior_replaced":
        prior["selection_run_id"] = "other"
    elif race == "prior_missing":
        head["recovered_rank_contexts"] = []
    elif race == "prior_corrupt":
        head["recovered_rank_contexts"] = None
    elif race == "prior_input_changed":
        prior["input_sha256"] = "f" * 64
    elif race == "prior_rank_changed":
        prior["rank_sha256"] = "a" * 64
    elif race == "prior_extra":
        head["recovered_rank_contexts"].append(
            dict(prior, target_trade_date="2026-09-07", decision_as_of_trade_date="2026-09-04")
        )
    elif race == "older_conflict":
        state["history"].insert(0, dict(head, as_of_trade_date=date(2026, 10, 7),
                                        recovered_rank_contexts=[dict(prior, forward_run_id="different")]))
    params = dict(evaluation=evaluation, outcomes=[_outcome()], unresolved_observation_ids=[])
    if race == "same":
        repository.commit_model_evaluation(**params)
        assert state["evaluation_insert_count"] == state["outcome_insert_count"] == 1
        assert any("FOR SHARE OF f, s, e, a" in sql for sql in state["sql"])
        assert any("ORDER BY rank FOR SHARE" in sql for sql in state["sql"])
    else:
        with pytest.raises(AdvisoryForwardModelEvaluationError) as exc:
            repository.commit_model_evaluation(**params)
        assert exc.value.reason_code == REASON_MODEL_EVALUATION_IDENTITY_CONFLICT
        assert not any(sql.startswith(("INSERT", "UPDATE")) for sql in state["sql"])
    epoch_lock = next(i for i, sql in enumerate(state["sql"]) if "pg_advisory_xact_lock" in sql)
    assert any("recovered_rank_contexts" in sql and "FOR UPDATE" in sql for sql in state["sql"][epoch_lock + 1:])


def test_pending_mature_query_is_bounded_by_distinct_program() -> None:
    state: dict = {}
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))

    assert repository.pending_mature_model_observations(
        on_or_before=date(2026, 1, 7),
        limit=20,
    ) == []

    sql = state["sql"][-1]
    assert "DISTINCT ON (observation.program_id)" in sql
    assert "SELECT * FROM earliest_by_program" in sql


def test_model_metrics_projection_excludes_replay_payload() -> None:
    state: dict = {
        "rows": [
            {
                "target_trade_date": date(2026, 1, 5),
                "observation_id": "advobs_1",
                "status": "EXPERIMENTAL_SHADOW",
                "model_descriptor_sha256": "d" * 64,
                "bundle_id": "e" * 64,
                "maturity_trade_date": date(2026, 1, 7),
                "evaluation_status": "READY",
                "evaluation_reason_code": None,
                "evaluation_error_json": None,
                "model_role": "meta_label_take_skip_confidence",
                "evaluation_contract_version": "advisory_forward_model_evaluation_v1",
                "shadow_policy_sha256": "a" * 64,
                "cost_policy_sha256": "b" * 64,
                "prediction_reason_code": None,
            }
        ],
        "metrics_evaluation": {
            "evaluation_id": "adveval_test",
            "metrics_json": {"coverage": 1.0},
        },
    }
    repository = AdvisoryForwardPGRepository(conn_factory=lambda: _Connection(state))

    response = repository.model_metrics("advp_test", as_of_date=date(2026, 1, 7))

    assert response["status"] == "READY"
    evaluation_queries = [
        sql for sql in state["sql"] if "FROM app.advisory_forward_model_evaluation" in sql
    ]
    assert len(evaluation_queries) == 1
    assert "result_payload_json" not in evaluation_queries[0]
    assert "as_of_trade_date <= %s" in evaluation_queries[0]
