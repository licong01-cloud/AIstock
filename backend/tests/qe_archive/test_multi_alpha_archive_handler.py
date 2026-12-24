from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from uuid import uuid4


from backend.services.multi_alpha.durable_identity import build_execution_identity
from backend.services.multi_alpha.durable_models import (
    DurableRunSpec,
    DurableTaskSpec,
    durable_run_request_payload,
    request_hash_for,
    sha256_identity,
)
from backend.services.multi_alpha.durable_repository import (
    MultiAlphaDurableRepository,
    MultiAlphaDurableRepositoryError,
)
from backend.services.multi_alpha.durable_submission import _repository_error
from backend.services.qe_archive.archive_service import QEArchiveService
from backend.services.qe_archive.repository import QEArchiveRepository
from backend.tests.qe_archive.test_multi_alpha_result_evidence import _completed_payload

from datetime import datetime, timezone

import pytest

from backend.services.qe_archive.handlers.multi_alpha_combine_archive_handler import (
    MULTI_ALPHA_COMBINE_EVENT_TYPE,
    MULTI_ALPHA_COMBINE_SCHEMA_VERSION,
    MultiAlphaCombineArchiveHandler,
)
from backend.services.qe_archive.models import ClaimedOutboxEvent
from backend.services.qe_archive.multi_alpha_provenance import MultiAlphaProvenanceResolver
from backend.services.qe_archive.worker_service import SUPPORTED_WORKER_EVENT_TYPES, QEArchiveWorkerService


class FakeMultiAlphaArchiveRepository:
    def __init__(self) -> None:
        self.writes: list[dict] = []
        self.multi_alpha_run_ids = ["macb_1", "macb_2"]

    def fetch_archive_run_for_seed(self, seed_run_id: str):
        if seed_run_id != "qear_run_seed_a":
            return None
        return {
            "run_id": seed_run_id,
            "experiment_id": "exp_a",
            "task_id": "task_a",
            "loop_id": "Loop1",
            "loop_index": 1,
            "run_type": "evolution_loop",
            "model_type": "LGBModel",
            "model_family": "tree",
            "factor_set_hash": "hash_a",
            "factor_names": ["factor_a", "factor_b"],
            "factor_count": 2,
            "freq": "day",
            "label_horizon": 5,
            "archived_at": datetime(2026, 6, 28, tzinfo=timezone.utc),
        }

    def resolve_evolution_loop_seed(self, *, task_id: str, loop_index: int):
        if (task_id, loop_index) != ("qe_task", 2):
            return None
        return {
            "run_id": "qear_run_seed_b",
            "experiment_id": "exp_b",
            "task_id": task_id,
            "loop_id": "Loop2",
            "loop_index": loop_index,
            "run_type": "evolution_loop",
            "model_type": "LGBModel",
            "model_family": "tree",
            "factor_set_hash": "hash_a",
            "factor_names": ["factor_a", "factor_b"],
            "factor_count": 2,
            "freq": "day",
            "label_horizon": 5,
            "archived_at": datetime(2026, 6, 28, tzinfo=timezone.utc),
        }

    def fetch_multi_alpha_combine_run(self, run_id: str):
        if run_id == "missing":
            return None
        return {
            "run": {
                "id": run_id,
                "roster_hash": "roster_abc",
                "roster_json": [
                    {
                        "leg_id": "leg_a",
                        "seed_run_ids": ["qear_run_seed_a", "qe_task_L2"],
                        "metadata": {
                            "factor_names": ["factor_a", "factor_b"],
                            "factor_set_hash": "hash_a",
                            "model_type": "LGBModel",
                            "model_family": "tree",
                            "freq": "day",
                            "label_horizon": 5,
                        },
                    },
                    {"leg_id": "leg_b", "seed_run_ids": ["bad_seed"], "metadata": {}},
                ],
                "oos_start": "2026-01-01",
                "oos_end": "2026-06-01",
                "normalize_method": "zscore",
                "walk_forward_json": {"enabled": True, "window": 60},
                "baseline_leg_id": "leg_a",
                "status": "failed",
                "reason": {"logical_status": "partial_failed", "reason_code": "child_failed"},
                "created_at": datetime(2026, 6, 28, tzinfo=timezone.utc),
                "updated_at": datetime(2026, 6, 28, tzinfo=timezone.utc),
            },
            "scheme_results": [
                {
                    "weighting_scheme": "equal",
                    "weights_json": {"leg_a": 0.5, "leg_b": 0.5},
                    "per_window_weights_json": [{"apply_date": "2026-01-02", "weights": {"leg_a": 0.5, "leg_b": 0.5}}],
                    "cagr": 0.1,
                    "max_drawdown": -0.05,
                    "sharpe": 1.2,
                    "calmar": 2.0,
                    "topk_return_20": 0.03,
                    "topk_hit_rate_20": 0.55,
                    "turnover": 12.0,
                    "vs_baseline_sharpe_delta": 0.2,
                    "vs_baseline_calmar_delta": 0.4,
                    "pred_persisted": True,
                    "skipped": False,
                    "skipped_reason": None,
                },
                {
                    "weighting_scheme": "risk_parity",
                    "weights_json": {"leg_a": 0.7, "leg_b": 0.3},
                    "per_window_weights_json": [],
                    "sharpe": 0.9,
                    "calmar": 1.0,
                    "pred_persisted": False,
                    "skipped": True,
                    "skipped_reason": "noncomputable",
                },
            ],
            "loo": [
                {
                    "weighting_scheme": "equal",
                    "dropped_leg_id": "leg_b",
                    "marginal_cagr": 0.02,
                    "marginal_sharpe": 0.1,
                    "marginal_calmar": 0.2,
                }
            ],
        }

    def archive_multi_alpha_bundle(self, **kwargs):
        self.writes.append(kwargs)
        return {
            "run_id": kwargs["run_header"]["run_id"],
            "run_rows": 1,
            "leg_rows": len(kwargs["legs"]),
            "leg_source_rows": len(kwargs["leg_sources"]),
            "scheme_rows": len(kwargs["schemes"]),
            "loo_rows": len(kwargs["loo"]),
        }

    def list_multi_alpha_combine_run_ids(self, **_kwargs):
        return list(self.multi_alpha_run_ids)


@pytest.mark.parametrize(
    "case,expected_skip",
    [("negative_result", None), ("zero_result", None), ("partial_valid", None),
     ("failed_empty", "qe_lifecycle_terminal_without_result"),
     ("partial_empty", "qe_lifecycle_terminal_without_result"),
     ("unselected_attempt", "qe_lifecycle_terminal_without_result"),
     ("nonfinite", "qe_lifecycle_no_evaluable_result"),
     ("succeeded_empty", "qe_lifecycle_no_evaluable_result"),
     ("smoke", "qe_lifecycle_purpose_smoke"),
     ("skip", "policy_skip"), ("manual", "policy_manual_only")],
)
def test_automatic_delivery_preserves_valid_results_and_excludes_x(monkeypatch, case, expected_skip):
    repo = FakeMultiAlphaArchiveRepository()
    source = repo.fetch_multi_alpha_combine_run("macb_1")
    run = source["run"]
    run["backtest_config_json"] = {}
    if case not in {"partial_valid", "partial_empty"}:
        run.update(status="succeeded", reason={})
    if case == "negative_result":
        source["scheme_results"][0]["cagr"] = -0.1
    elif case in {"zero_result", "nonfinite"}:
        for key in ("cagr", "sharpe", "max_drawdown", "calmar"):
            source["scheme_results"][0][key] = 0.0 if case == "zero_result" else float("nan")
    elif case in {"partial_empty", "unselected_attempt"}:
        run.update(status="failed", reason={"logical_status": "partial_failed"})
        source["scheme_results"] = []
        if case == "unselected_attempt":
            source["children"] = [{"status": "succeeded", "selected_attempt_id": "chosen"}]
            source["attempts"] = [{"status": "succeeded", "attempt_id": "stale",
                                   "result_manifest_json": {"metrics": {"sharpe": 2.0}}}]
    elif case in {"failed_empty", "succeeded_empty"}:
        run["status"] = "failed" if case == "failed_empty" else "succeeded"
        source["scheme_results"] = [source["scheme_results"][1]]  # skipped scheme is not a result
    elif case == "smoke":
        run["backtest_config_json"] = {"_qe_run_registration": {"purpose": "smoke"}}
    elif case in {"skip", "manual"}:
        run["backtest_config_json"] = {"archive_policy": "SKIP" if case == "skip" else "MANUAL_ONLY"}
    monkeypatch.setattr(repo, "fetch_multi_alpha_combine_run", lambda _: source)
    handler = MultiAlphaCombineArchiveHandler(repository=repo)
    for dry_run in (True, False):
        report = handler.archive_run("macb_1", dry_run=dry_run, automatic=True)
        assert report.get("skipped_reason") == expected_skip
        assert report.get("written", False) == (not dry_run and expected_skip is None)
    assert len(repo.writes) == int(expected_skip is None)
    if case == "manual":
        assert handler.archive_run("macb_1")["written"] is True


def test_multi_alpha_provenance_resolves_archive_run_id_and_evolution_loop_id() -> None:
    resolver = MultiAlphaProvenanceResolver(FakeMultiAlphaArchiveRepository())  # type: ignore[arg-type]

    direct = resolver.resolve_seed("qear_run_seed_a")
    loop = resolver.resolve_seed("qe_task_L2")
    missing = resolver.resolve_seed("unknown_seed")

    assert direct.resolved is True
    assert direct.source_experiment_id == "exp_a"
    assert direct.source_loop_id == "Loop1"
    assert direct.source_run_type == "evolution_loop"
    assert loop.resolved is True
    assert loop.source_task_id == "qe_task"
    assert loop.source_loop_index == 2
    assert missing.resolved is False
    assert missing.seed_ref_kind == "unknown"
    assert missing.resolve_note


def test_multi_alpha_provenance_requires_complete_exp_loop_run_coordinates() -> None:
    class IncompleteRepository(FakeMultiAlphaArchiveRepository):
        def fetch_archive_run_for_seed(self, seed_run_id: str):
            row = super().fetch_archive_run_for_seed(seed_run_id)
            row = dict(row or {})
            row["loop_index"] = None
            return row

    resolver = MultiAlphaProvenanceResolver(IncompleteRepository())  # type: ignore[arg-type]

    result = resolver.resolve_seed("qear_run_seed_a")

    assert result.resolved is False
    assert result.seed_ref_kind == "archive_run_id"
    assert result.source_experiment_id == "exp_a"
    assert result.source_loop_id == "Loop1"
    assert "loop_index" in str(result.resolve_note)


def test_multi_alpha_provenance_records_unresolved_failure_modes() -> None:
    class FailureRepository(FakeMultiAlphaArchiveRepository):
        def fetch_archive_run_for_seed(self, seed_run_id: str):
            if seed_run_id == "qear_run_missing":
                return None
            if seed_run_id == "qear_run_bad":
                return {
                    "run_id": seed_run_id,
                    "experiment_id": "",
                    "task_id": "task_bad",
                    "loop_id": "",
                    "loop_index": "not-an-int",
                    "run_type": "",
                    "factor_names": "not-a-list",
                }
            return super().fetch_archive_run_for_seed(seed_run_id)

        def resolve_evolution_loop_seed(self, *, task_id: str, loop_index: int):
            if task_id == "qe_missing":
                return None
            if task_id == "qe_noarchive":
                return {
                    "task_id": task_id,
                    "loop_id": "Loop3",
                    "loop_index": loop_index,
                    "experiment_id": "exp_noarchive",
                    "run_id": None,
                    "run_type": None,
                }
            if task_id == "qe_incomplete":
                return {
                    "task_id": task_id,
                    "loop_id": "",
                    "loop_index": loop_index,
                    "experiment_id": None,
                    "run_id": "qear_run_incomplete",
                    "run_type": "evolution_loop",
                }
            return super().resolve_evolution_loop_seed(task_id=task_id, loop_index=loop_index)

    resolver = MultiAlphaProvenanceResolver(FailureRepository())  # type: ignore[arg-type]

    empty = resolver.resolve_seed("")
    missing_archive = resolver.resolve_seed("qear_run_missing")
    bad_archive = resolver.resolve_seed("qear_run_bad")
    missing_loop = resolver.resolve_seed("qe_missing_L3")
    no_archive = resolver.resolve_seed("qe_noarchive_L4")
    incomplete_loop = resolver.resolve_seed("qe_incomplete_L5")

    assert empty.resolved is False
    assert empty.resolve_method == "empty_seed_ref"
    assert missing_archive.resolved is False
    assert "not found" in str(missing_archive.resolve_note)
    assert bad_archive.resolved is False
    assert bad_archive.source_factor_names is None
    assert "experiment_id" in str(bad_archive.resolve_note)
    assert "loop_id" in str(bad_archive.resolve_note)
    assert "loop_index" in str(bad_archive.resolve_note)
    assert "run_type" in str(bad_archive.resolve_note)
    assert missing_loop.resolved is False
    assert "qe_evolution_loops row not found" in str(missing_loop.resolve_note)
    assert no_archive.resolved is False
    assert no_archive.source_experiment_id == "exp_noarchive"
    assert "matching qe_archive.run row is missing" in str(no_archive.resolve_note)
    assert incomplete_loop.resolved is False
    assert "experiment_id" in str(incomplete_loop.resolve_note)
    assert "loop_id" in str(incomplete_loop.resolve_note)


def test_multi_alpha_archive_handler_materializes_bundle_and_marks_incomplete_provenance() -> None:
    repo = FakeMultiAlphaArchiveRepository()
    handler = MultiAlphaCombineArchiveHandler(repository=repo, clock=lambda: datetime(2026, 6, 28, tzinfo=timezone.utc))  # type: ignore[arg-type]

    result = handler.archive_run("macb_1")

    assert result["written"] is True
    assert result["rows_upserted"] == 9
    assert result["status"] == "partial_failed"
    assert result["resolved_source_count"] == 2
    assert result["unresolved_source_count"] == 1
    assert repo.writes
    write = repo.writes[-1]
    assert write["archive_run"]["run_type"] == "multi_alpha_combine"
    assert write["archive_run"]["source_system"] == "multi_alpha"
    assert write["run_header"]["status"] == "partial_failed"
    assert write["run_header"]["reason_json"]["reason_code"] == "child_failed"
    leg_a = next(row for row in write["legs"] if row["leg_id"] == "leg_a")
    leg_b = next(row for row in write["legs"] if row["leg_id"] == "leg_b")
    assert leg_a["provenance_complete"] is True
    assert leg_a["factor_names"] == ["factor_a", "factor_b"]
    assert leg_b["provenance_complete"] is False
    unresolved = next(row for row in write["leg_sources"] if row["seed_ref"] == "bad_seed")
    assert unresolved["resolved"] is False
    assert unresolved["resolve_note"]
    scheme = next(row for row in write["schemes"] if row["weighting_scheme"] == "equal")
    assert scheme["scheme_algorithm"] == "equal"
    assert scheme["weights_json"] == {"leg_a": 0.5, "leg_b": 0.5}
    assert scheme["per_window_weights_json"][0]["weights"]["leg_a"] == 0.5
    loo = write["loo"][0]
    assert loo["marginal_sharpe"] == 0.1


def test_multi_alpha_archive_handler_dry_run_and_missing_source_are_explicit() -> None:
    repo = FakeMultiAlphaArchiveRepository()
    handler = MultiAlphaCombineArchiveHandler(repository=repo)  # type: ignore[arg-type]

    dry = handler.archive_run("macb_1", dry_run=True)
    missing = handler.archive_run("missing")

    assert dry["written"] is False
    assert not repo.writes
    assert missing["skipped_reason"] == "multi_alpha_source_run_missing"


def test_multi_alpha_archive_worker_registration_and_dispatch() -> None:
    assert MULTI_ALPHA_COMBINE_EVENT_TYPE in SUPPORTED_WORKER_EVENT_TYPES

    event = ClaimedOutboxEvent(
        event_id="evt_macb",
        event_type=MULTI_ALPHA_COMBINE_EVENT_TYPE,
        source_system="multi_alpha",
        source_id="macb_1",
        source_sub_id="macb_1",
        payload={"schema_version": MULTI_ALPHA_COMBINE_SCHEMA_VERSION, "routing_class": "archive", "run_id": "macb_1"},
    )

    class FakeWorkerRepo(FakeMultiAlphaArchiveRepository):
        def __init__(self) -> None:
            super().__init__()
            self.completed_events: list[str] = []
            self.completed_jobs: list[str] = []
            self.claim_event_types: tuple[str, ...] | None = None

        def claim_outbox_events(self, **kwargs):
            self.claim_event_types = tuple(kwargs.get("event_types") or ())
            return [event]

        def create_archive_job(self, job):
            return "job_macb"

        def complete_archive_job(self, job_id, *, run_id=None, stats=None):
            self.completed_jobs.append(job_id)

        def complete_outbox_event(self, event_id):
            self.completed_events.append(event_id)

        def fail_archive_job(self, *args, **kwargs):
            raise AssertionError("should not fail macb archive job")

        def fail_outbox_event(self, *args, **kwargs):
            raise AssertionError("should not fail macb outbox event")

    repo = FakeWorkerRepo()
    result = QEArchiveWorkerService(repository=repo, enabled=True).run_once(limit=1)  # type: ignore[arg-type]

    assert MULTI_ALPHA_COMBINE_EVENT_TYPE in (repo.claim_event_types or ())
    assert result["completed"] == 1
    assert result["failed"] == 0
    assert repo.completed_events == ["evt_macb"]
    assert repo.completed_jobs == ["job_macb"]


@pytest.mark.parametrize("case,reason", [
    ("missing", "multi_alpha_source_run_missing"),
    ("smoke", "qe_lifecycle_purpose_smoke"),
    ("manual", "policy_manual_only"),
])
def test_multi_alpha_archive_worker_missing_source_is_audited_skip(case, reason) -> None:
    event = ClaimedOutboxEvent(
        event_id="evt_missing_macb",
        event_type=MULTI_ALPHA_COMBINE_EVENT_TYPE,
        source_system="multi_alpha",
        source_id="missing",
        source_sub_id="missing",
        payload={"schema_version": MULTI_ALPHA_COMBINE_SCHEMA_VERSION, "routing_class": "archive", "run_id": "missing"},
    )

    class FakeWorkerRepo(FakeMultiAlphaArchiveRepository):
        def __init__(self) -> None:
            super().__init__()
            self.completed_events: list[str] = []
            self.completed_jobs: list[tuple[str, dict | None]] = []
            self.skipped_events: list[tuple[str, str, str]] = []

        def fetch_multi_alpha_combine_run(self, run_id):
            if case == "missing":
                return None
            source = super().fetch_multi_alpha_combine_run("macb_1")
            source["run"]["backtest_config_json"] = (
                {"_qe_run_registration": {"purpose": "smoke"}} if case == "smoke"
                else {"archive_policy": "MANUAL_ONLY"}
            )
            return source

        def claim_outbox_events(self, **kwargs):
            if kwargs.get("event_types"):
                return [event]
            return []

        def create_archive_job(self, job):
            return "job_missing_macb"

        def complete_archive_job(self, job_id, *, run_id=None, stats=None):
            assert run_id is None
            self.completed_jobs.append((job_id, dict(stats or {})))

        def complete_outbox_event(self, event_id):
            self.completed_events.append(event_id)

        def skip_outbox_event(self, event, *, reason_code, trigger_reason="realtime"):
            self.skipped_events.append((event.event_id, reason_code, trigger_reason))

        def fail_archive_job(self, *args, **kwargs):
            raise AssertionError("missing macb source should be skipped, not failed")

        def fail_outbox_event(self, *args, **kwargs):
            raise AssertionError("missing macb source should be skipped, not retried")

    repo = FakeWorkerRepo()
    result = QEArchiveWorkerService(repository=repo, enabled=True).run_once(limit=1)  # type: ignore[arg-type]

    assert result["completed"] == 0
    assert result["skipped"] == 1
    assert result["failed"] == 0
    assert repo.completed_events == []
    assert repo.skipped_events == [("evt_missing_macb", reason, "realtime")]
    assert repo.writes == []
    assert repo.completed_jobs[0][0] == "job_missing_macb"
    assert repo.completed_jobs[0][1]["terminal_outbox_status"] == "skipped"


@pytest.mark.parametrize("with_identity", [False, True])
def test_ordinary_retry_lineage_is_preserved_without_fabricating_recovery(with_identity):
    from backend.tests.qe_archive.test_multi_alpha_recovery_archive import _identity

    repo = FakeMultiAlphaArchiveRepository()
    source = repo.fetch_multi_alpha_combine_run("macb_retry")
    source["run"].update(retry_of_run_id="macb_original", recovery_kind=None,
                         recovery_scope_json={}, recovery_scope_hash=None)
    if with_identity:
        source["run"]["execution_identity_json"] = _identity()
    bundle = MultiAlphaCombineArchiveHandler(repository=repo).build_bundle(source)
    assert bundle.run_header["archive_schema_version"] == ("v2" if with_identity else "v1")
    assert bundle.run_header["retry_of_run_id"] == (None if with_identity else "macb_original")
    assert bundle.run_header["recovery_kind"] is None
    assert bundle.run_header["recovery_scope_json"] is None
    assert bundle.run_header["recovery_scope_hash"] is None
    assert bundle.run_source["metadata"]["retry_lineage"] == {
        "kind": "ordinary_retry", "retry_of_run_id": "macb_original",
    }
    assert source["run"]["retry_of_run_id"] == "macb_original"


def test_orphaned_recovery_scope_is_not_erased_as_an_ordinary_retry():
    from backend.tests.qe_archive.test_multi_alpha_recovery_archive import _identity

    repo = FakeMultiAlphaArchiveRepository()
    source = repo.fetch_multi_alpha_combine_run("macb_bad_retry")
    source["run"].update(retry_of_run_id="macb_original", recovery_kind=None,
                         recovery_scope_json={"invalid_orphan": True}, recovery_scope_hash=None,
                         execution_identity_json=_identity())
    bundle = MultiAlphaCombineArchiveHandler(repository=repo).build_bundle(source)
    assert bundle.run_header["retry_of_run_id"] == "macb_original"
    assert bundle.run_header["recovery_scope_json"] == {"invalid_orphan": True}
    assert "retry_lineage" not in bundle.run_source["metadata"]


def test_dev_existing_v2_constraint_accepts_retry_projection_and_rejects_invalid_tuples(dev_db_creds):
    import copy
    import psycopg2
    from psycopg2 import sql
    from psycopg2.extras import Json
    from backend.tests.qe_archive.test_multi_alpha_recovery_archive import _identity

    assert dev_db_creds["port"] == 5433 and "dev" in dev_db_creds["dbname"]
    repo = FakeMultiAlphaArchiveRepository()
    source = repo.fetch_multi_alpha_combine_run("macb_retry_dev")
    source["run"].update(retry_of_run_id="macb_original", recovery_kind=None,
                         recovery_scope_json={}, recovery_scope_hash=None,
                         execution_identity_json=_identity())
    header = dict(MultiAlphaCombineArchiveHandler(repository=repo).build_bundle(source).run_header)
    conn = psycopg2.connect(**dev_db_creds)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE bug2215_header (LIKE qe_archive.multi_alpha_run INCLUDING CONSTRAINTS) ON COMMIT DROP")

            def insert(row):
                keys = list(row)
                query = sql.SQL("INSERT INTO bug2215_header ({}) VALUES ({})").format(
                    sql.SQL(",").join(map(sql.Identifier, keys)),
                    sql.SQL(",").join(sql.Placeholder() for _ in keys),
                )
                cur.execute(query, [Json(row[k]) if isinstance(row[k], (dict, list)) else row[k] for k in keys])

            insert(header)
            old = copy.deepcopy(header)
            old["retry_of_run_id"] = "macb_original"
            cur.execute("SAVEPOINT invalid_plain_retry")
            with pytest.raises(psycopg2.errors.CheckViolation) as error:
                insert(old)
            assert error.value.diag.constraint_name == "ck_qear_macb_v2_recovery_tuple"
            cur.execute("ROLLBACK TO SAVEPOINT invalid_plain_retry")
            targeted = copy.deepcopy(header)
            targeted.update(retry_of_run_id="macb_original", recovery_kind="child_targeted",
                            recovery_scope_json={"frozen": True}, recovery_scope_hash="a" * 64)
            insert(targeted)
            for field in ["recovery_scope_hash", "execution_identity_hash"]:
                invalid = copy.deepcopy(targeted)
                invalid[field] = None
                cur.execute("SAVEPOINT invalid_recovery")
                with pytest.raises(psycopg2.errors.CheckViolation):
                    insert(invalid)
                cur.execute("ROLLBACK TO SAVEPOINT invalid_recovery")
    finally:
        conn.rollback()
        conn.close()


# Exercise only reservations in existing DEV. The compute dispatcher is never invoked.
def _spec(prefix, suffix, *, label=None, topk=17, factors=("factor-b", "factor-a")):
    roster = [{
        "leg_id": name, "seed_run_ids": [f"{prefix}-{name}"],
        "metadata": {"factor_names": list(factors), "model_type": "lgb-v1"},
    } for name in ("left", "right")]
    if label:
        roster[0]["metadata"]["label"] = label
    config = {"initial_cash": 200000, "topk": topk, "execution_algo": "TWAP"}
    execution = build_execution_identity(
        dataset={
            "deployment_snapshot_id": "dev",
            "dataset_manifest_sha256": "a" * 64,
            "cutoff_trade_date": "2025-01-31",
            "qlib_calendar_sha256": "b" * 64,
            "qlib_instruments_sha256": "c" * 64,
            "st_pit_snapshot_id": "dev-pit-1",
            "st_pit_manifest_sha256": "d" * 64,
            "resolved_node_id": "dev-only",
            "resolved_data_root_uri": "file:///dev-fixture",
        },
        prediction_sources=[
            {"leg_id": leg["leg_id"], "seed_run_id": leg["seed_run_ids"][0],
             "artifact_uri": "file:///dev-fixture", "artifact_sha256": sha256_identity(leg["seed_run_ids"])}
            for leg in roster
        ],
        runtime={
            "qlib_runtime_template_sha256": "e" * 64,
            "execution_environment_snapshot_id": "dev-runtime",
            "execution_environment_manifest_sha256": "f" * 64,
            "executor_file_set_sha256": "1" * 64,
            "backtest_config_sha256": sha256_identity(config),
        },
        materializer={
            "aistock_commit": "2" * 40, "planner_version": "dev",
            "combiner_file_sha256": "3" * 64, "panel_builder_file_sha256": "4" * 64,
            "materializer_file_set_sha256": "5" * 64,
        },
        business_formula={
            "formula_version": "v1", "assembler_file_sha256": "6" * 64, "delta_formula_sha256": "7" * 64,
        },
    )
    args = dict(
        roster_hash=sha256_identity(roster)[:16], roster=roster,
        oos_start="2025-01-02", oos_end="2025-01-31",
        normalize_method="rank", walk_forward={"enabled": False}, backtest_config=config,
        execution_identity=execution.payload, execution_identity_hash=execution.identity_hash,
        execution_identity_evidence={"complete": True},
    )
    return DurableRunSpec(
        run_id=f"macb_{prefix}_{suffix}", task_id=f"mact_{prefix}",
        request_hash=request_hash_for(durable_run_request_payload(**args)), **args,
    )


def test_historical_roster_overlap_does_not_block_leg_ablation(monkeypatch):
    from backend.services.multi_alpha import durable_repository as storage

    request = _spec("current", "request")
    old = _spec("current", "old")
    old.roster[1]["seed_run_ids"] = ["historical-right"]
    available = {"factors": ["factor-b", "factor-a"], "config_sha256": "a" * 64}

    def snapshots(cur, roster):
        return {seed: available for leg in roster for seed in leg["seed_run_ids"]}

    monkeypatch.setattr(storage, "_seed_configs", snapshots)
    candidate = {
        "id": "old", "roster_json": old.roster, "roster_hash": "older-roster", "archive_id": None,
        "execution_identity_json": old.execution_identity, "execution_identity_hash": old.execution_identity_hash,
        "oos_start": old.oos_start, "oos_end": old.oos_end, "normalize_method": old.normalize_method,
        "backtest_config_json": old.backtest_config, "walk_forward_json": old.walk_forward,
        "baseline_leg_id": old.baseline_leg_id, "status": "running",
    }
    candidate["execution_identity_json"]["prediction_sources"][1]["seed_run_id"] = "historical-right"
    candidate["execution_identity_hash"] = sha256_identity(candidate["execution_identity_json"])

    class Candidates:
        def execute(self, *_args):
            return None

        def fetchall(self):
            return [
                {**candidate, "id": "v1", "execution_identity_json": None},
                {**candidate, "id": "corrupt", "execution_identity_json": {"invalid": 1}},
                candidate,
            ]

    verdict = storage._check_combine_admission(Candidates(), request)
    assert verdict["state"] == "NEAR_MATCH"
    assert verdict["differences"] and verdict["reference"] == "old"
    candidate["roster_json"] = request.roster
    candidate["execution_identity_json"] = {"invalid": 1}
    assert storage._check_combine_admission(Candidates(), request)["state"] == "IDENTITY_INCOMPLETE"


def test_multi_alpha_admission_uses_real_dev_submission_transaction(dev_conn_provider):
    prefix = uuid4().hex
    first, second = _spec(prefix, "a"), _spec(prefix, "b")
    barrier = Barrier(2)

    @contextmanager
    def transaction():
        with dev_conn_provider() as conn, conn:
            assert conn.info.port == 5433 and conn.info.dbname == "aistock_dev"
            with conn.cursor() as cur:
                cur.execute("SET LOCAL lock_timeout = '5s'")
            yield conn

    repo = MultiAlphaDurableRepository(connection_provider=transaction)
    archive = QEArchiveService(repository=QEArchiveRepository(connection_provider=transaction),
                               resource_phase_service=object())
    seed_ids = [leg["seed_run_ids"][0] for leg in first.roster]

    def submit(spec):
        barrier.wait(timeout=10)
        try:
            return repo.create_run(spec)
        except MultiAlphaDurableRepositoryError as exc:
            failure = _repository_error(exc)
            assert failure.http_status_code == 409
            return failure.context["duplicate_check"]

    try:
        for seed_id in seed_ids:
            payload = _completed_payload(seed_id)
            payload["config"]["factor_list"] = ["factor-b", "factor-a"]
            archive.process_payload(payload, dry_run=False)
        repo.create_task(DurableTaskSpec(
            task_id=first.task_id, task_name=prefix, roster_hash=first.roster_hash, roster=first.roster,
            default_request={"normalize_method": "rank", "walk_forward": first.walk_forward}, source_kind="api",
        ))
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(submit, (first, second)))
        owner, follower = sorted(results, key=lambda row: "id" not in row)
        assert follower["state"] == "IN_FLIGHT_FOLLOW"
        assert follower["reference"] == owner["id"]
        assert repo.create_run(first if owner["id"] == first.run_id else second)["id"] == owner["id"]
        renamed = _spec(prefix, "renamed", label="display only")
        with pytest.raises(MultiAlphaDurableRepositoryError) as duplicate:
            repo.create_run(renamed)
        assert duplicate.value.context["duplicate_check"]["reference"] == owner["id"]
        variant = repo.create_run(_spec(prefix, "different", topk=18))
        assert variant["duplicate_check"]["state"] == "NEAR_MATCH"
        assert "backtest_config.topk" in variant["duplicate_check"]["differences"]
        with pytest.raises(MultiAlphaDurableRepositoryError) as blocked:
            repo.create_run(_spec(prefix, "empty", factors=()))
        assert blocked.value.context["duplicate_check"]["state"] == "IDENTITY_INCOMPLETE"
        with transaction() as conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM strategy_pkg.multi_alpha_combine_backtest_run WHERE task_id=%s",
                        (first.task_id,))
            assert cur.fetchone() == (2,)
    finally:
        with transaction() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM strategy_pkg.multi_alpha_combine_backtest_event WHERE run_id = ANY(%s)",
                        ([first.run_id, second.run_id, f"macb_{prefix}_different", f"macb_{prefix}_empty", f"macb_{prefix}_renamed"],))
            cur.execute("DELETE FROM strategy_pkg.multi_alpha_combine_backtest_run WHERE task_id=%s", (first.task_id,))
            cur.execute("DELETE FROM strategy_pkg.multi_alpha_combine_task WHERE task_id=%s", (first.task_id,))
            cur.execute("DELETE FROM qe_archive.run WHERE experiment_id = ANY(%s) AND source_system='qe_native_research'",
                        (seed_ids,))
