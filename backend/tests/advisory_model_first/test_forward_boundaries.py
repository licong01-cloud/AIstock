from __future__ import annotations

from contextlib import nullcontext

from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from backend.services.advisory_forward.service import AdvisoryForwardService
from backend.services.advisory_program import AdvisoryProgram
from backend.tests.test_daily_data_integrity_inputs import ready_example


class _Ready:
    def prepare(self, packages, decision_date):
        return {p: ready_example(p)[1] for p in packages}

    def recheck(self, bindings):
        assert bindings


def _program(program_id: str) -> AdvisoryProgram:
    return AdvisoryProgram(
        program_id=program_id,
        program_name=program_id,
        status="ENABLED",
        version=1,
        target_count=20,
        package_mode="single_package",
        package_ids=[f"pkg_{program_id}"],
        package_weights={f"pkg_{program_id}": 1.0},
        fusion_method=None,
        package_set_hash="a" * 64,
        fusion_policy_sha256=None,
        review_policy={
            "rank_enter_threshold": 20,
            "rank_exit_threshold": 40,
            "rank_exit_confirm_days": 2,
            "daily_replacement_budget": 5,
            "stop_loss_bps": 800,
            "take_profit_bps": 1800,
            "trailing_stop_bps": 700,
            "time_stop_days": 20,
            "take_profit_mode": "trailing",
        },
        review_policy_sha256="b" * 64,
        entry_price_basis="next_open_executable",
        exit_price_basis="next_open_executable",
        review_schedule={"frequency": "daily_after_close"},
    )


class _Calendar:
    def is_trading_day(self, value: date) -> bool:
        return value == date(2026, 8, 14)

    def next_trading_day(self, value: date, *, inclusive: bool = False) -> date:
        assert value == date(2026, 8, 14)
        assert not inclusive
        return date(2026, 8, 17)


class _Repository:
    def cycle_lock(self):
        return nullcontext(True)

    def pending_publications(self, **_kwargs):
        return []

    def __init__(self) -> None:
        self.run: dict[str, object] | None = None
        self.observation = None

    def pending_settlements(self, **_kwargs):
        return []

    def pending_mature_model_observations(self, **_kwargs):
        return []

    def retryable_model_observations(self, *, limit: int):
        assert limit == 1
        return []

    def list_runs(self, **_kwargs):
        return []

    def publication_for_target(self, run):
        return self.run

    def wait_for_inputs(self, run, *, reason_code, error):
        self.run = {
            **(self.run or run.__dict__), "publication_status": "WAITING_DATA",
            "last_reason_code": reason_code, "last_error_json": error,
        }
        return dict(self.run)

    def begin_attempt(self, run):
        self.run = {
            **run.__dict__,
            "forward_run_id": self.run["forward_run_id"] if self.run else run.forward_run_id,
            "publication_status": "PENDING",
            "run_payload_json": {},
            "model_resolution_json": {},
        }
        return dict(self.run)

    def commit_publication(self, **kwargs):
        self.run = {
            **self.run,
            "publication_status": "PUBLISHED",
            "settlement_status": "NOT_DUE",
            "selection_run_id": kwargs["review_run"].selection_run_id,
            "review_run_id": kwargs["review_run"].review_run_id,
            "list_version_id": kwargs["list_version"].list_version_id,
            "run_payload_json": kwargs["publication_payload"],
            "model_resolution_json": kwargs["model_resolution"],
        }
        return dict(self.run)

    def save_observation(self, observation):
        self.observation = observation
        return observation.payload()

    def mark_failure(self, **_kwargs):
        self.failure = _kwargs
        return dict(self.run or {})


class _Programs:
    def __init__(self, program: AdvisoryProgram) -> None:
        self.program = program
        self.repository = SimpleNamespace(list_versions=lambda *_args, **_kwargs: [])

    def list_programs(self, **_kwargs):
        return [self.program]

    def get_program(self, _program_id: str):
        return self.program

    def active_binding(self, _program_id: str):
        return {"binding_version_id": "advb-test", "package_ids": self.program.package_ids}

    def prepare_forward_selection(self, *_args, **_kwargs):
        binding = SimpleNamespace(binding_version_id="advb-test", package_ids=self.program.package_ids)
        def candidate(symbol: str, rank: int):
            return SimpleNamespace(
                symbol=symbol,
                rank=rank,
                score=1.0 - rank / 10,
                reference_price=None,
                previous_close=None,
                selection_entry_price=None,
                current_price=None,
                component_scores={},
                stock_name=None,
                selection_entry_price_time=None,
            )
        run = SimpleNamespace(
            run_id="sel-test",
            data_source="DB_HISTORICAL",
            trade_date=date(2026, 8, 17),
            runtime_config={},
            aggregate_results=[candidate("000001.SZ", 1), candidate("000002.SZ", 2)],
        )
        return self.program, binding, run, {"selection_artifact_config": {
            "input_readiness_by_package": _kwargs.get("input_bindings", {})}}

    def active_episode_objects(self, _program_id: str):
        return []

    def apply_universe_admission(self, candidates, *, trade_date, runtime_config):
        assert trade_date == date(2026, 8, 17)
        return candidates[:1], {
            **dict(runtime_config),
            "advisory_universe_receipt": {"output_candidate_count": 1},
        }

    def load_forward_market_marks(self, **_kwargs):
        raise AssertionError("publication must not read target-date market data")


def test_publication_does_not_read_target_market_and_model_unavailable_does_not_block_baseline() -> None:
    repository = _Repository()
    service = AdvisoryForwardService(
        repository=repository,
        program_service=_Programs(_program("advp_test")),
        model_service=SimpleNamespace(model_root=lambda: ""),
        input_readiness=_Ready(),
        calendar=_Calendar(),
        now_provider=lambda: datetime(2026, 8, 14, 16, 31, tzinfo=ZoneInfo("Asia/Shanghai")),
    )

    result = service.run_once()

    assert result["results"][0]["status"] == "PUBLISHED"
    assert result["results"][0]["model_status"] == "UNAVAILABLE"
    assert repository.observation.status == "UNAVAILABLE"
    assert [item["symbol"] for item in repository.run["run_payload_json"]["items"]] == ["000001.SZ"]


def test_one_program_failure_does_not_block_another_program() -> None:
    first = _program("advp_first")
    second = _program("advp_second")

    class _ProgramList:
        def list_programs(self, **_kwargs):
            return [first, second]

    class _Service(AdvisoryForwardService):
        def _publish(self, program_id: str, **_kwargs):
            if program_id == first.program_id:
                raise RuntimeError("first program failed")
            return {"program_id": program_id, "status": "PUBLISHED"}

    service = _Service(
        repository=SimpleNamespace(
            cycle_lock=lambda: nullcontext(True),
            pending_publications=lambda **_kwargs: [],
            pending_settlements=lambda **_kwargs: [],
            pending_mature_model_observations=lambda **_kwargs: [],
            retryable_model_observations=lambda **_kwargs: [],
            list_runs=lambda **_kwargs: [],
        ),
        program_service=_ProgramList(),
        model_service=SimpleNamespace(),
        calendar=_Calendar(),
        now_provider=lambda: datetime(2026, 8, 14, 16, 31, tzinfo=ZoneInfo("Asia/Shanghai")),
    )

    result = service.run_once()

    assert [row["status"] for row in result["results"]] == ["FAILED", "PUBLISHED"]


def test_waiting_never_calls_selection_and_revision_drift_never_publishes():
    from backend.services.data_integrity.inputs import InputReadinessError
    for after_compute in (False, True):
        calls = []
        repo = _Repository()
        def reject_commit(**_kwargs):
            raise InputReadinessError("revised during model computation")
        repo.commit_publication = reject_commit
        programs = _Programs(_program("advp_test"))
        original = programs.prepare_forward_selection
        def prepare(*args, **kwargs):
            calls.append("selection")
            return original(*args, **kwargs)
        programs.prepare_forward_selection = prepare
        class Waiting(_Ready):
            def prepare(self, *args):
                if not after_compute:
                    raise InputReadinessError("missing price partition")
                return super().prepare(*args)
            def recheck(self, bindings):
                raise AssertionError("typed publication failure must not repeat input review")
        service = AdvisoryForwardService(repository=repo, program_service=programs, input_readiness=Waiting(),
            model_service=SimpleNamespace(model_root=lambda: ""), calendar=_Calendar(),
            now_provider=lambda: datetime(2026, 8, 14, 16, 31, tzinfo=ZoneInfo("Asia/Shanghai")))
        result = service.run_once()
        assert result["results"][0]["status"] == "WAITING_DATA"
        if after_compute:
            assert repo.failure["waiting_data"] is True and repo.run["publication_status"] == "PENDING"
        else:
            assert repo.run["publication_status"] == "WAITING_DATA" and not hasattr(repo, "failure")
        assert calls == (["selection"] if after_compute else [])


def test_published_retry_keeps_original_and_does_not_require_current_data():
    from dataclasses import asdict
    program = _program("advp_test")
    repo = _Repository()
    repo.publication_for_target = lambda run: {**asdict(run), "publication_status": "PUBLISHED"}
    def forbidden(*_): raise AssertionError("published retry cannot reread data")
    service = AdvisoryForwardService(repository=repo, program_service=_Programs(program),
        input_readiness=SimpleNamespace(prepare=forbidden), model_service=SimpleNamespace())
    service._resume_published_observation = lambda persisted: {"status": "REUSED"}
    assert service._publish(program.program_id, decision_date=date(2026, 8, 14),
                            target_date=date(2026, 8, 17))["status"] == "REUSED"
