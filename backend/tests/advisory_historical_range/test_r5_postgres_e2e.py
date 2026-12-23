from __future__ import annotations

import os
import asyncio
from contextlib import contextmanager
from pathlib import Path
from typing import Mapping
from uuid import uuid4

from dotenv import dotenv_values
import psycopg2
import pytest

from backend.services.advisory_historical_range.query_repository import PostgresHistoricalRangeQueryRepository


_DEV_DB_KEYS = (
    "TDX_DB_DEV_HOST",
    "TDX_DB_DEV_PORT",
    "TDX_DB_DEV_NAME",
    "TDX_DB_DEV_USER",
    "TDX_DB_DEV_PASSWORD",
)
_DEFAULT_ENV_FILE = Path("F:/Dev/AIstock/.env")


def _standard_dev_env_values() -> dict[str, str]:
    env_file = Path(os.environ.get("AISTOCK_ENV_FILE") or _DEFAULT_ENV_FILE)
    file_values = dotenv_values(env_file, interpolate=False) if env_file.is_file() else {}
    return {
        key: str(os.environ.get(key) or file_values.get(key) or "").strip()
        for key in _DEV_DB_KEYS
    }


def _validated_dev_connect_kwargs(values: Mapping[str, str]) -> dict[str, object]:
    missing = sorted(key for key in _DEV_DB_KEYS if not str(values.get(key) or "").strip())
    if missing:
        raise ValueError(f"R5 DEV PostgreSQL target lacks standard env keys: {missing}")
    host = str(values["TDX_DB_DEV_HOST"])
    port = int(str(values["TDX_DB_DEV_PORT"]))
    dbname = str(values["TDX_DB_DEV_NAME"])
    user = str(values["TDX_DB_DEV_USER"])
    if host not in {"127.0.0.1", "localhost", "::1"}:
        raise ValueError(f"R5 DEV PostgreSQL host must be loopback, got {host!r}")
    if port != 5433:
        raise ValueError(f"R5 DEV PostgreSQL port must be 5433, got {port}")
    if "dev" not in dbname.lower():
        raise ValueError(f"R5 DEV PostgreSQL database must contain 'dev', got {dbname!r}")
    return {
        "host": host,
        "port": port,
        "dbname": dbname,
        "user": user,
        "password": values["TDX_DB_DEV_PASSWORD"],
    }


def test_r5_dev_target_uses_standard_aistock_database_keys() -> None:
    values = {
        "TDX_DB_DEV_HOST": "127.0.0.1",
        "TDX_DB_DEV_PORT": "5433",
        "TDX_DB_DEV_NAME": "aistock_dev",
        "TDX_DB_DEV_USER": "tester",
        "TDX_DB_DEV_PASSWORD": "secret",
    }
    assert _validated_dev_connect_kwargs(values) == {
        "host": "127.0.0.1",
        "port": 5433,
        "dbname": "aistock_dev",
        "user": "tester",
        "password": "secret",
    }


@pytest.mark.parametrize(
    "field,value,error",
    [
        ("TDX_DB_DEV_HOST", "192.168.50.215", "loopback"),
        ("TDX_DB_DEV_PORT", "5432", "port must be 5433"),
        ("TDX_DB_DEV_NAME", "aistock", "must contain 'dev'"),
    ],
)
def test_r5_dev_target_rejects_non_dev_database_identity(field: str, value: str, error: str) -> None:
    values = {
        "TDX_DB_DEV_HOST": "127.0.0.1",
        "TDX_DB_DEV_PORT": "5433",
        "TDX_DB_DEV_NAME": "aistock_dev",
        "TDX_DB_DEV_USER": "tester",
        "TDX_DB_DEV_PASSWORD": "secret",
    }
    values[field] = value
    with pytest.raises(ValueError, match=error):
        _validated_dev_connect_kwargs(values)


_DEV_ENV_VALUES = _standard_dev_env_values()
_MISSING_DEV_DB_KEYS = tuple(key for key in _DEV_DB_KEYS if not _DEV_ENV_VALUES[key])


@pytest.mark.skipif(
    bool(_MISSING_DEV_DB_KEYS),
    reason=f"R5 DEV PostgreSQL read E2E requires standard keys: {_MISSING_DEV_DB_KEYS}",
)
def test_real_dev_postgres_batch_and_operation_projection() -> None:
    connect_kwargs = _validated_dev_connect_kwargs(_DEV_ENV_VALUES)

    def connect():
        return psycopg2.connect(
            **connect_kwargs,
            connect_timeout=5,
            application_name="advisory_phase1r_r5_read_e2e",
            options="-c default_transaction_read_only=on",
        )

    repository = PostgresHistoricalRangeQueryRepository(conn_factory=connect)
    page = repository.list_batches(limit=5)
    assert page["page"]["limit"] == 5
    assert isinstance(page["items"], list)
    if page["items"]:
        batch = repository.get_batch(str(page["items"][0]["batch_id"]))
        operations = repository.list_operations(batch_id=str(batch["batch_id"]), limit=5)
        assert isinstance(operations["items"], list)


@pytest.fixture
def waiting_cancel_dev_case(tmp_path):
    """Exercise an explicitly supplied DEV case with all SQL rolled back.

    No case is selected from another developer's queue. Frozen artifacts remain
    real; only commit ownership is deferred to the outer test transaction.
    """
    batch_id = os.environ.get('AISTOCK_ADVISORY_CANCEL_DEV_BATCH_ID')
    artifact_root = os.environ.get('AISTOCK_ADVISORY_CANCEL_DEV_ARTIFACT_ROOT')
    if not batch_id or not artifact_root or _MISSING_DEV_DB_KEYS:
        pytest.skip('explicit owned DEV waiting batch and artifact root required')
    from backend.services.advisory_historical_range.composition import (
        build_explicit_historical_range_r5_runtime_factory,
        build_historical_range_r5_application_service,
    )
    settings = dotenv_values(_DEFAULT_ENV_FILE, interpolate=False)
    conn = psycopg2.connect(**_validated_dev_connect_kwargs(_DEV_ENV_VALUES), connect_timeout=5)
    conn.set_session(isolation_level='REPEATABLE READ', autocommit=False)

    class OuterTransaction:
        autocommit = None

        def __getattr__(self, name):
            return getattr(conn, name)

        def commit(self):
            pass

        def rollback(self):
            pass

        def set_session(self, **kwargs):
            # Native query helpers open/close independent read transactions in
            # production. Here real SQL shares the outer repeatable-read DEV
            # fixture transaction so it can observe its uncommitted test rows.
            # Read-only session enforcement is not the subject of this test.
            pass

    @contextmanager
    def factory():
        yield OuterTransaction()

    try:
        with conn.cursor() as cur:
            cur.execute('SELECT current_database()')
            assert 'dev' in cur.fetchone()[0].lower()
            cur.execute('SELECT status,waiting_stage,row_version FROM app.advisory_historical_range_batch '
                        'WHERE batch_id=%s FOR UPDATE NOWAIT', (batch_id,))
            before = cur.fetchone()
            if not before or before[:2] != ('WAITING_INPUT', 'DAY_INPUT'):
                pytest.skip('provided DEV case must be waiting on a real execution input')
            cur.execute("SELECT day.day_run_id,day.day_receipt_hash FROM app.advisory_historical_range_day_run day "
                        "JOIN app.advisory_historical_range_run run USING(range_run_id) "
                        "WHERE run.batch_id=%s AND day.status IN ('COMPLETE','VALID_NO_CANDIDATE') "
                        "ORDER BY day.day_run_id", (batch_id,))
            completed = cur.fetchall()
        runtime_root = tmp_path / 'runtime'
        runtime_root.mkdir()
        runtime_factory = build_explicit_historical_range_r5_runtime_factory(
            conn_factory=factory, artifact_root=Path(artifact_root), task_runtime_root=runtime_root,
            package_asset_root=Path(settings['AISTOCK_PACKAGE_ASSET_STORE_ROOT']),
            repository_root=Path(__file__).resolve().parents[3],
            policy_component_root=tmp_path / 'policies', calculation_evidence_root=tmp_path / 'calculation',
            dataset_store_root=tmp_path / 'datasets',
        )
        service = build_historical_range_r5_application_service(
            query_runtime_factory=runtime_factory, mutation_runtime_factory=runtime_factory,
        )
        yield service, conn, batch_id, before, completed
    finally:
        conn.rollback()
        conn.close()


def test_real_dev_cancel_waiting_batch_clears_waiting_stage_and_preserves_completed_days(waiting_cancel_dev_case):
    from fastapi import BackgroundTasks
    from backend.services.advisory_historical_range.api_models import HistoricalRangeCommandRequest

    service, conn, batch_id, before, completed = waiting_cancel_dev_case
    background = BackgroundTasks()
    service.cancel_batch(batch_id, HistoricalRangeCommandRequest(
        operation_idempotency_key='dev-cancel-regression-' + uuid4().hex,
        expected_row_version=before[2],
    ), background_tasks=background)
    asyncio.run(background())
    with conn.cursor() as cur:
        cur.execute('SELECT status,waiting_stage FROM app.advisory_historical_range_batch WHERE batch_id=%s', (batch_id,))
        assert cur.fetchone() == ('CANCELLED', None)
        cur.execute("SELECT day.day_run_id,day.day_receipt_hash FROM app.advisory_historical_range_day_run day "
                    "JOIN app.advisory_historical_range_run run USING(range_run_id) "
                    "WHERE run.batch_id=%s AND day.status IN ('COMPLETE','VALID_NO_CANDIDATE') "
                    "ORDER BY day.day_run_id", (batch_id,))
        assert cur.fetchall() == completed
        cur.execute("SELECT count(*) FROM app.advisory_historical_range_day_run day "
                    "JOIN app.advisory_historical_range_run run USING(range_run_id) "
                    "WHERE run.batch_id=%s AND day.status NOT IN ('COMPLETE','VALID_NO_CANDIDATE','CANCELLED','FAILED')",
                    (batch_id,))
        assert cur.fetchone()[0] == 0


def test_real_dev_cancel_stale_batch_version_keeps_waiting_state(waiting_cancel_dev_case):
    from backend.services.advisory_historical_range.models import HistoricalRangeContractError
    from backend.services.advisory_historical_range.repository import REASON_ROW_VERSION_CONFLICT

    service, conn, batch_id, before, _ = waiting_cancel_dev_case
    repository = service._mutation_runtime_factory().repository
    with pytest.raises(HistoricalRangeContractError) as caught:
        repository.cancel_execution_batch(batch_id=batch_id, expected_batch_row_version=before[2] - 1,
                                          attempts={})
    assert caught.value.reason_code == REASON_ROW_VERSION_CONFLICT
    with conn.cursor() as cur:
        cur.execute('SELECT status,waiting_stage,row_version FROM app.advisory_historical_range_batch WHERE batch_id=%s',
                    (batch_id,))
        assert cur.fetchone() == before


@pytest.mark.skipif(
    bool(_MISSING_DEV_DB_KEYS) or os.environ.get("AISTOCK_ADVISORY_CONTINUATION_DEV") != "1",
    reason="opt in to the rollback-only two-day DEV continuation case",
)
@pytest.mark.parametrize('program_count', [1, 4])
def test_real_dev_continuation_reuses_prefix_and_only_executes_missing_date(tmp_path, program_count):
    from contextlib import closing, contextmanager
    from datetime import UTC, date, datetime
    from types import SimpleNamespace

    from psycopg2.extras import Json
    from fastapi import BackgroundTasks, Response

    from backend.routers.advisory import continue_historical_range_batch
    from backend.services.canonical_equity_pit import (
        CANONICAL_PIT_AUTHORITY_ID, CANONICAL_PIT_RULE_VERSION, CANONICAL_PIT_UNIVERSE_KEY,
        PitAuthorityStatus, PitConsumerBinding, canonical_rule_parameters_digest,
    )
    from backend.services.canonical_pit_inference_boundary import InferencePitIdentity, InferencePitMode
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.services.advisory_historical_range.api_models import HistoricalRangeCommandRequest, HistoricalRangeContinueRequest
    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256
    from backend.services.advisory_historical_range.catalog_postgres import PostgresHistoricalRangeCatalogExecutor
    from backend.services.advisory_historical_range.continuation import INHERITED_EVIDENCE_KEY
    from backend.services.advisory_historical_range.executor import (
        HistoricalRangeBatchExecutionService, HistoricalRangeDayExecutor, _decision_cutoff,
    )
    from backend.services.advisory_historical_range.models import (
        HistoricalRangeArtifactKind, HistoricalRangeContractError, HistoricalRangeSourceRequirementPlanV1,
        HistoricalRangeSourceRequirementV1, HistoricalRangeSourceRevisionRefV1,
        build_candidate_input_hash, derive_day_run_id, derive_prefixed_id,
    )
    from backend.services.advisory_historical_range.planning_service import HistoricalRangePlanningService
    from backend.services.advisory_historical_range.repository import PostgresHistoricalRangeRepository
    from backend.services.advisory_historical_range.service import HistoricalRangeApplicationService
    from backend.services.advisory_historical_range.source_roles import select_day_source_roles
    from backend.services.advisory_historical_range.task_input_sources import _days, _source_run_id, native_input_policy
    from backend.tests.advisory_historical_range.conftest import digest, research_spec, resolved_request
    from backend.tests.advisory_historical_range.test_r2b_catalog_planner import _plan, _Resolver
    from backend.tests.advisory_historical_range.test_r3_list_projection import _candidate_payload, _mark_set, _program

    dates = (date(2026, 6, 3), date(2026, 6, 4))
    fixture_id = uuid4().hex
    specs = tuple(research_spec(target_count=2, package_id=f'pkg_continuation_{fixture_id}_{i}')
                  for i in range(program_count))
    base = resolved_request(specs=specs, trade_dates=dates,
                            client_key=f"continuation-dev-{fixture_id}", request_id=f"test-{fixture_id}")
    request = type(base.request).model_validate({
        **base.request.model_dump(mode="python", exclude={"user_request_semantic_hash"}),
        "selection_input_source_mode": "DATABASE_ONLY",
    })
    pit = InferencePitIdentity(mode=InferencePitMode.ROLLING_RUNTIME, binding=PitConsumerBinding(
        authority_id=CANONICAL_PIT_AUTHORITY_ID, authority_status=PitAuthorityStatus.ACTIVE_CANONICAL,
        universe_key=CANONICAL_PIT_UNIVERSE_KEY, rule_version=CANONICAL_PIT_RULE_VERSION,
        rule_parameters_digest=canonical_rule_parameters_digest(), activation_generation=1,
        activation_envelope_digest=digest("continuation-fixture-activation"), expected_source_commit="a"*40,
        state_source_digest=digest("continuation-fixture-source"), coverage_start=dates[0], coverage_end=dates[-1],
    ))
    programs = {}
    for frozen in base.frozen_programs:
        template = _program()
        program = type(frozen).model_validate({
            **frozen.model_dump(mode="python", exclude={"frozen_program_hash"}),
            "review_policy": template.review_policy, "review_policy_hash": template.review_policy_hash,
            "list_semantics_version": template.list_semantics_version, "list_semantics_hash": template.list_semantics_hash,
        })
        days = _days(base.date_plan, program)
        plan_input = sources.build_source_plan(
            mode="DATABASE_ONLY", consumer_scope="ADVISORY", run_id=_source_run_id(request, program, base.date_plan),
            trading_calendar=sorted({row["history_start"] for row in days} | set(map(str, dates))),
            days=days, native_policy=native_input_policy(program), runtime_pit_identity=pit.as_dict(),
        )
        program = type(program).model_validate({
            **program.model_dump(mode="python", exclude={"frozen_program_hash"}), "selection_input_source_plan": plan_input,
        })
        programs[program.research_program_id] = program
    basis = _plan(1).requirements[0]
    requirements = tuple(
        HistoricalRangeSourceRequirementV1.model_validate({
            **basis.model_dump(mode="python", exclude={"parameter_template_hash", "requirement_hash"}),
            "requirement_id": f"{role}:{day}", "source_role": role, "decision_trade_date": day,
            "parameter_template": {"trade_date": str(day)},
        })
        for day in dates for role in ("pit_universe", "decision_mark_daily_market")
    )
    plan = HistoricalRangeSourceRequirementPlanV1(
        request=request, date_plan=base.date_plan, frozen_programs=tuple(programs.values()), requirements=requirements,
        query_contract_hash=digest("continuation-query-contract"), calendar_identity_hash=digest("calendar"),
        code_release_hash=program.code_release_hash,
    )
    store = HistoricalRangeArtifactStore(root=tmp_path/"continuation")
    connect_kwargs = _validated_dev_connect_kwargs(_DEV_ENV_VALUES)
    conn = psycopg2.connect(**connect_kwargs, connect_timeout=5)

    class OuterTransaction:
        def __getattr__(self, name):
            return getattr(conn, name)

        def set_session(self, **_kwargs):
            pass

        def rollback(self):
            pass

    @contextmanager
    def factory():
        yield OuterTransaction()

    class Catalog(PostgresHistoricalRangeCatalogExecutor):
        def resolve_chunk(self, **kwargs):
            return self._planner.resolve_chunk(resolver=_Resolver(), **kwargs)

    repository = PostgresHistoricalRangeRepository(conn_factory=factory, artifact_store=store)
    query = PostgresHistoricalRangeQueryRepository(conn_factory=factory)
    planning = HistoricalRangePlanningService(
        repository=repository, artifact_store=store, program_resolver=object(),
        calendar_resolver=object(), code_release_resolver=object(), requirement_planner=object(),
        catalog_executor=Catalog(conn_factory=factory),
        selection_semantics_version=program.selection_semantics_version,
        selection_semantics_hash=program.selection_semantics_hash,
    )
    candidate_calls, mark_calls = [], []
    parent_should_fail = True
    seal_only = False

    def refs(catalog, day, role, program):
        selected = select_day_source_roles(
            catalog=catalog, research_program_id=program.research_program_id, package_id=program.package_id,
            component_ids=("leg_a",), decision_trade_date=day,
        )
        members = getattr(selected, role)
        return tuple(HistoricalRangeSourceRevisionRefV1(revision_id=item.revision_id, revision_hash=item.revision_hash)
                     for item in members)

    def produce(*, request_payload, research_program_id, decision_trade_date, request_artifact_ref):
        day = decision_trade_date
        program = programs[research_program_id]
        candidate_calls.append((research_program_id, day))
        if parent_should_fail and day == dates[1]:
            raise HistoricalRangeContractError("TEST_TERMINAL_DAY", "fixture failure after a completed day")
        resolved = request_payload.resolved_request
        catalog = request_payload.source_revision_catalog
        range_run_id = derive_prefixed_id("ahrr", {
            "resolved_request_hash": resolved.request_payload_sha256, "research_program_id": research_program_id,
        })
        day_id = derive_day_run_id(range_run_id, day, dates.index(day)+1)
        old = _candidate_payload()
        candidate = type(old).model_validate({
            **old.model_dump(mode="python", exclude={"candidates", "stage_closure_hash"}),
            "range_run_id": range_run_id, "day_run_id": day_id, "decision_trade_date": day,
            "research_program_id": research_program_id, "package_id": program.package_id,
            "source_revision_refs": refs(catalog, day, "candidate_members", program),
            "candidates": [{
                **item.model_dump(mode="python", exclude={"candidate_content_hash"}),
                "day_run_id": day_id,
                "candidate_id": derive_prefixed_id("ahc", {"day_run_id": day_id, "symbol": item.symbol}),
            } for item in old.candidates],
            "candidate_input_hash": build_candidate_input_hash(
                range_run_id=range_run_id, research_program_id=research_program_id, decision_trade_date=day,
                frozen_program_hash=program.frozen_program_hash, runtime_profile_hash=old.runtime_profile_hash,
                code_release_hash=program.code_release_hash, selection_semantics_hash=program.selection_semantics_hash,
                calendar_identity_hash=catalog.calendar_identity_hash, universe_identity_hash=old.universe_identity_hash,
                source_revision_catalog_hash=catalog.catalog_hash, query_contract_hash=catalog.query_contract_hash,
            ),
        })
        saved = store.publish_payload(
            artifact_kind=HistoricalRangeArtifactKind.CANDIDATE_ARTIFACT, producer_contract_version="fixture",
            payload_schema_version=candidate.schema_version, resolved_request_hash=resolved.request_payload_sha256,
            payload=candidate.model_dump(mode="json"), range_run_id=range_run_id, day_run_id=day_id,
            source_revision_refs=candidate.source_revision_refs, upstream_refs=(request_artifact_ref,),
        )
        return SimpleNamespace(candidate_artifact_ref=saved.ref)

    def marks(**arguments):
        day = arguments["decision_trade_date"]
        program = arguments["program"]
        mark_calls.append((program.research_program_id, day))
        source_refs = refs(arguments["catalog"], day, "decision_mark_members", program)
        old = _mark_set()
        mark_set = type(old).model_validate({
            **old.model_dump(mode="python", exclude={"marks", "mark_set_hash"}),
            "range_run_id": arguments["range_run_id"], "day_run_id": arguments["day_run_id"],
            "decision_trade_date": day, "upstream_request_ref": arguments["request_ref"],
            "predecessor_day_receipt_ref": arguments["predecessor_day_receipt_ref"],
            "source_revision_refs": source_refs,
            "source_revision_set_hash": canonical_json_sha256([item.model_dump(mode="json") for item in source_refs]),
            "marks": [{**old.marks[0].model_dump(mode="python"), "source_revision_refs": source_refs,
                       "decision_trade_date": day, "fact_effective_at": _decision_cutoff(day),
                       "decision_cutoff": _decision_cutoff(day)}],
        })
        saved = store.publish_payload(
            artifact_kind=HistoricalRangeArtifactKind.DECISION_MARK_SET, producer_contract_version="fixture",
            payload_schema_version=mark_set.schema_version, resolved_request_hash=arguments["resolved_request_hash"],
            payload=mark_set.model_dump(mode="json"), range_run_id=mark_set.range_run_id, day_run_id=mark_set.day_run_id,
            source_revision_refs=source_refs, upstream_refs=tuple(ref for ref in
                (arguments["request_ref"], arguments["predecessor_day_receipt_ref"]) if ref is not None),
        )
        return SimpleNamespace(artifact_ref=saved.ref, mark_set=mark_set)

    def new_runtime():
        engine = HistoricalRangeDayExecutor(
            repository=repository, artifact_store=store,
            candidate_producer=SimpleNamespace(produce=produce, prepare_prediction_range=lambda **_: None),
            decision_mark_provider=SimpleNamespace(produce=marks),
        )
        execution = HistoricalRangeBatchExecutionService(day_executor=engine)
        if seal_only:
            # Let catalog sealing finish, leaving the genuine queued batch for cancellation.
            execution.execute_until_blocked = lambda **_: None
        return SimpleNamespace(repository=repository, planning=planning, query=query, artifact_store=store,
                               execution=execution)

    try:
        parent = planning._publish_plan(plan)
        service = HistoricalRangeApplicationService(runtime_factory=new_runtime, candidate_prefetch_per_program=1)
        starter = BackgroundTasks()
        service._dispatch_created_batch(new_runtime(), parent, starter)
        asyncio.run(starter())
        parent_before = query.get_batch(parent.batch_id)
        assert parent_before["status"] == "PARTIAL" and parent_before["continuation_available"] is True
        parent_runs = {run.research_program_id: run for run in repository.list_execution_runs(batch_id=parent.batch_id)}
        originals = {
            pid: repository.full_readback_successful_day(
                day_run_id=derive_day_run_id(run.range_run_id, dates[0], 1))
            for pid, run in parent_runs.items()
        }
        parent_should_fail = False
        successor_ids = []
        latest_runs = {}
        selected_ids = list(programs)[:3]
        if program_count > 1:
            remaining_pid = list(programs)[-1]
            # Queue an overlapping request before any successor exists. Its
            # catalog may finish after the first singleton has already sealed.
            overlap = planning.create_continuation(
                batch_id=parent.batch_id, expected_row_version=parent_before["row_version"],
                research_program_ids=(selected_ids[1], remaining_pid))
            seal_only = True
            cancelled = planning.create_continuation(
                batch_id=parent.batch_id, expected_row_version=parent_before["row_version"],
                research_program_ids=(selected_ids[0], remaining_pid))
            starter = BackgroundTasks()
            service._dispatch_created_batch(new_runtime(), cancelled, starter)
            asyncio.run(starter())
            queued = query.get_batch(cancelled.batch_id)
            assert queued["status"] == "QUEUED"
            with pytest.raises(HistoricalRangeContractError, match="successor"):
                repository.assert_continuation_siblings_available(
                    batch_id=parent.batch_id, research_program_ids={remaining_pid})
            seal_only = False
            background = BackgroundTasks()
            service.cancel_batch(cancelled.batch_id, HistoricalRangeCommandRequest(
                expected_row_version=queued["row_version"], operation_idempotency_key=f"cancel-{fixture_id}"),
                background_tasks=background)
            asyncio.run(background())
            assert query.get_batch(cancelled.batch_id)["status"] == "CANCELLED"
            repository.assert_continuation_siblings_available(
                batch_id=parent.batch_id, research_program_ids={remaining_pid})
            with conn.cursor() as cur:
                cur.execute("SELECT active FROM app.advisory_historical_range_successor WHERE successor_batch_id=%s",
                            (cancelled.batch_id,))
                assert cur.fetchall() == [(False,), (False,)]
        for index, pid in enumerate(selected_ids):
            candidate_calls.clear()
            mark_calls.clear()
            background = BackgroundTasks()
            args = HistoricalRangeContinueRequest(expected_row_version=parent_before["row_version"],
                                                  research_program_ids=(pid,) if program_count > 1 else None)
            response = continue_historical_range_batch(parent.batch_id, args, background, Response(), service)
            successor_id = response["data"]["batch"]["batch_id"]
            assert successor_id != parent.batch_id
            if program_count > 1 and index < 2:
                # Historical incident: catalog VERIFY committed, then seal failed
                # before assigning the supersedes edge. Both official recovery
                # commands must schedule the same durable completed catalog.
                original_seal = repository.seal_planning_batch

                def interrupted_seal(**_kwargs):
                    raise HistoricalRangeContractError("TEST_SEAL_INTERRUPTED", "fixture seal interruption")

                repository.seal_planning_batch = interrupted_seal
                try:
                    with pytest.raises(HistoricalRangeContractError, match="fixture seal interruption"):
                        asyncio.run(background())
                finally:
                    repository.seal_planning_batch = original_seal
                stalled = query.get_batch(successor_id)
                assert stalled["status"] == "PLANNING" and stalled["catalog_operation_status"] == "COMPLETED"
                assert stalled["planning_recoverable"] is True
                background = BackgroundTasks()
                if index == 0:
                    recovery = continue_historical_range_batch(parent.batch_id, args, background, Response(), service)
                else:
                    recovery = service.resume_batch(successor_id, HistoricalRangeCommandRequest(
                        expected_row_version=stalled["row_version"], operation_idempotency_key=f"resume-{fixture_id}"),
                        background_tasks=background)
                assert recovery["data"]["batch"]["batch_id"] == successor_id
                assert recovery["data"]["operation_id"] == stalled["catalog_operation_id"]
                assert recovery["data"]["dispatch_state"] == "SCHEDULED"
                assert recovery["data"]["exact_retry"] is True
            asyncio.run(background())
            successor = query.get_batch(successor_id)
            assert successor["status"] == "COMPLETED" and successor["supersedes_batch_id"] == parent.batch_id
            assert successor["successful_day_count"] == 2
            assert candidate_calls == mark_calls == [(pid, dates[1])]
            run, = repository.list_execution_runs(batch_id=successor_id)
            latest_runs[pid] = run.range_run_id
            inherited = repository.full_readback_successful_day(day_run_id=derive_day_run_id(run.range_run_id, dates[0], 1))
            continued = repository.full_readback_successful_day(day_run_id=derive_day_run_id(run.range_run_id, dates[1], 2))
            assert inherited.candidate_payload.raw_inference_receipt[INHERITED_EVIDENCE_KEY]["receipt"] == originals[pid].receipt_ref.model_dump(mode="json")
            assert continued.receipt.previous_day_receipt_ref == inherited.receipt_ref
            assert continued.receipt.episode_snapshots[0].episode_id == inherited.receipt.episode_snapshots[0].episode_id
            retry_background = BackgroundTasks()
            retry = continue_historical_range_batch(parent.batch_id, args, retry_background, Response(), service)
            assert retry["data"]["batch"]["batch_id"] == successor_id and retry["data"]["exact_retry"] is True
            assert not retry_background.tasks
            successor_ids.append(successor_id)
        for pid, run in parent_runs.items():
            assert repository.full_readback_successful_day(day_run_id=derive_day_run_id(run.range_run_id, dates[0], 1)) == originals[pid]
        assert query.get_batch(parent.batch_id) == parent_before
        if program_count > 1:
            from backend.services.advisory_workbench.range_comparison import RUN_SQL
            with conn.cursor() as cur:
                cur.execute("SELECT range_run_id FROM (" + RUN_SQL + ") visible WHERE batch_id=ANY(%s)",
                            ([parent.batch_id, *successor_ids],))
                assert sorted(row[0] for row in cur.fetchall()) == sorted(
                    latest_runs.get(pid, run.range_run_id) for pid, run in parent_runs.items())
            with pytest.raises(HistoricalRangeContractError, match="successor"):
                planning.create_continuation(batch_id=parent.batch_id, expected_row_version=parent_before["row_version"],
                                             research_program_ids=(selected_ids[2], remaining_pid))
            # The earlier overlapping planning request cannot bypass the
            # seal-time predicate, even after its catalog has resolved.
            captured = {}
            original_seal = repository.seal_planning_batch

            def capture_seal(**kwargs):
                captured.update(kwargs)
                return original_seal(**kwargs)

            repository.seal_planning_batch = capture_seal
            background = BackgroundTasks()
            service._dispatch_created_batch(new_runtime(), overlap, background)
            try:
                with pytest.raises(HistoricalRangeContractError, match="successor"):
                    asyncio.run(background())
            finally:
                repository.seal_planning_batch = original_seal
            assert captured["resolved"].batch_id == overlap.batch_id
            assert query.get_batch(overlap.batch_id)["sealed_at"] is None
            # Exercise the database independently of the repository predicate,
            # with the genuine resolved request and its published artifacts.
            resolved = captured["resolved"]
            artifacts = captured["artifacts"]
            catalog = captured["catalog"]
            with conn.cursor() as cur:
                cur.execute("SELECT request_payload_json FROM app.advisory_historical_range_batch WHERE batch_id=%s",
                            (overlap.batch_id,))
                request_json, = cur.fetchone()
                request_json["resolved_request"] = resolved.model_dump(mode="json")
                request_json["artifact_refs"] = {
                    "request": artifacts.request_ref.model_dump(mode="json"),
                    "date_plan": artifacts.date_plan_ref.model_dump(mode="json"),
                    "frozen_programs": {pid: ref.model_dump(mode="json")
                                        for pid, ref in artifacts.frozen_program_refs.items()},
                }
                cur.execute("SAVEPOINT overlap_seal")
                with pytest.raises(psycopg2.errors.UniqueViolation) as rejected:
                    cur.execute("""
                        UPDATE app.advisory_historical_range_batch
                        SET request_payload_sha256=%s, request_artifact_ref=%s, request_artifact_hash=%s,
                            date_plan_ref=%s, date_plan_hash=%s, source_revision_catalog_ref=%s,
                            source_revision_catalog_hash=%s, supersedes_batch_id=%s, status='QUEUED',
                            row_version=row_version+1, request_payload_json=%s, sealed_at=%s
                        WHERE batch_id=%s
                        """, (resolved.request_payload_sha256, Json(artifacts.request_ref.model_dump(mode="json")),
                              artifacts.request_ref.semantic_content_hash, Json(artifacts.date_plan_ref.model_dump(mode="json")),
                              artifacts.date_plan_ref.semantic_content_hash, Json(artifacts.request_ref.model_dump(mode="json")),
                              catalog.catalog_hash, parent.batch_id, Json(request_json), datetime.now(UTC), overlap.batch_id))
                assert rejected.value.diag.constraint_name == "uq_ahr_successor_active_program"
                cur.execute("ROLLBACK TO SAVEPOINT overlap_seal")
                cur.execute("SELECT count(*) FROM app.advisory_historical_range_successor WHERE successor_batch_id=%s",
                            (overlap.batch_id,))
                assert cur.fetchone()[0] == 0
            repository.assert_continuation_siblings_available(
                batch_id=parent.batch_id, research_program_ids={remaining_pid})
        if program_count > 1:
            successor_ids.extend((cancelled.batch_id, overlap.batch_id))
        with conn.cursor() as cur:
            cur.execute("SET CONSTRAINTS ALL IMMEDIATE")
        with closing(psycopg2.connect(**connect_kwargs, connect_timeout=5,
                                     options="-c default_transaction_read_only=on")) as independent:
            with independent.cursor() as cur:
                statement = "SELECT count(*) FROM app.advisory_historical_range_batch WHERE batch_id=ANY(%s)"
                cur.execute(statement, ([parent.batch_id, *successor_ids],))
                assert cur.fetchone()[0] == 0
                conn.rollback()
                cur.execute(statement, ([parent.batch_id, *successor_ids],))
                assert cur.fetchone()[0] == 0
    finally:
        conn.rollback()
        conn.close()

def test_subset_continuation_excludes_completed_and_unrequested_programs(tmp_path):
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
    from backend.services.advisory_historical_range.models import (
        HistoricalRangeArtifactKind, HistoricalRangeContractError, HistoricalRangeInheritedPrefixV1,
        HistoricalRangeSourceRequirementPlanV1, derive_prefixed_id,
    )
    from backend.services.advisory_historical_range.planning_service import HistoricalRangePlanningService
    from backend.tests.advisory_historical_range.conftest import digest, research_spec, resolved_request
    from backend.tests.advisory_historical_range.test_r2b_catalog_planner import _plan

    base = resolved_request(specs=tuple(research_spec(target_count=n) for n in (1, 2, 3)))
    request = type(base.request).model_validate({
        **base.request.model_dump(mode="python", exclude={"user_request_semantic_hash"}),
        "selection_input_source_mode": "DATABASE_ONLY",
    })
    programs = base.frozen_programs
    ids = [p.research_program_id for p in programs]
    common = _plan(1).requirements[0]
    requirements = [common]
    for program in programs:
        requirements.append(type(common).model_validate({
            **common.model_dump(mode="python", exclude={"parameter_template_hash", "requirement_hash"}),
            "requirement_id": f"input:{program.research_program_id}", "source_role": "selection_input_plan",
            "package_id": program.package_id, "parameter_template": {"selector": {"research_program_id": program.research_program_id}},
            "depends_on_requirement_ids": (common.requirement_id,),
        }))
    original = HistoricalRangeSourceRequirementPlanV1(
        request=request, date_plan=base.date_plan, frozen_programs=programs, requirements=tuple(requirements),
        query_contract_hash=digest("query"), calendar_identity_hash=digest("calendar"),
        code_release_hash=programs[0].code_release_hash,
    )
    store = HistoricalRangeArtifactStore(root=tmp_path / "subset")
    stored = store.publish_planning_payload(artifact_kind=HistoricalRangeArtifactKind.SOURCE_REQUIREMENT_PLAN,
        planning_identity_hash=original.planning_identity_hash, batch_id=original.batch_id, catalog_generation=1,
        producer_contract_version="fixture", payload_schema_version=original.schema_version, payload=original.model_dump(mode="json"))
    request_hash = digest("parent")
    prefixes = {
        pid: HistoricalRangeInheritedPrefixV1(range_run_id=derive_prefixed_id("ahrr", {
            "resolved_request_hash": request_hash, "research_program_id": pid}), completed_days=count,
            last_day_receipt_hash=digest("receipt"+pid), last_list_hash=digest("list"+pid))
        for pid, count in [(ids[0], len(base.date_plan.ordered_trade_dates)), (ids[1], 1)]
    }
    repo = SimpleNamespace(load_continuation_parent=lambda **_: ({"row_version": 9,
        "request_payload_sha256": request_hash, "requirement_plan_ref": stored.ref.model_dump(mode="json")}, prefixes),
        find_existing_source_planning_batch=lambda **_: None,
        assert_continuation_siblings_available=lambda **_: None)
    service = HistoricalRangePlanningService(repository=repo, artifact_store=store, program_resolver=object(),
        calendar_resolver=object(), code_release_resolver=object(), requirement_planner=object(),
        catalog_executor=object(), selection_semantics_version=programs[0].selection_semantics_version,
        selection_semantics_hash=programs[0].selection_semantics_hash)
    service._retained_request = lambda *_: SimpleNamespace(
        resolved_request=SimpleNamespace(frozen_programs=programs, date_plan=base.date_plan,
            request_payload_sha256=request_hash, continuation=None),
        source_revision_catalog=SimpleNamespace(requirement_plan_hash=original.requirement_plan_hash, catalog_generation=1),
    )
    service._publish_plan = lambda value: value
    continued = service.create_continuation(batch_id=original.batch_id, expected_row_version=9,
                                             research_program_ids=(ids[1],))
    assert [p.research_program_id for p in continued.frozen_programs] == [ids[1]]
    assert set(continued.date_plan.per_program_input_warmup_ranges) == {ids[1]}
    assert set(continued.request.continuation.prefixes) == {ids[1]}
    assert {r.requirement_id for r in continued.requirements} == {common.requirement_id, f"input:{ids[1]}"}
    with pytest.raises(HistoricalRangeContractError, match="unfinished"):
        service.create_continuation(batch_id=original.batch_id, expected_row_version=9, research_program_ids=(ids[0],))
