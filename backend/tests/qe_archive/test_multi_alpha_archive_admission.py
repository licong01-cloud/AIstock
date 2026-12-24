"""Exercise only reservations in existing DEV. The compute dispatcher is never invoked."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from uuid import uuid4

import pytest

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
from backend.tests.qe_archive.test_verified_archive_readback import _completed_payload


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
