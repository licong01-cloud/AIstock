from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pytest

from backend.services.advisory_program import AdvisoryProgramService, InMemoryAdvisoryProgramRepository
from backend.services.canonical_equity_pit import (
    CANONICAL_PIT_AUTHORITY_ID,
    CANONICAL_PIT_RULE_VERSION,
    CANONICAL_PIT_UNIVERSE_KEY,
    PitAuthorityStatus,
    PitConsumerBinding,
    canonical_rule_parameters_digest,
)
from backend.services.selection_center.canonical_pit_runtime import (
    CANONICAL_PIT_RUNTIME_LEASE_KEY,
    CANONICAL_PIT_RUNTIME_PROFILE_KEY,
    CanonicalPitGenerationDriftError,
    CanonicalPitRuntimeError,
    SelectionPitRuntimeLease,
    migrate_runtime_config_to_canonical_pointer,
)
from backend.services.selection_center.models import SelectionMode, SelectionRunStatus
from backend.services.selection_center.prospective_evidence import (
    EvidenceCaptureMode,
    ProspectiveSelectionContext,
    REASON_HISTORICAL_RESEARCH_ONLY,
)
from backend.services.selection_center.repository import InMemorySelectionCenterRepository
from backend.services.selection_center.runtime_profile import (
    runtime_profile_config_sha256,
    validate_runtime_profile_binding,
)
from backend.services.selection_center.service import SelectionCenterService
from backend.services.selection_center.tradability import TradabilityFilter
from backend.services.simulation_runtime import (
    DEFAULT_DAILY_STRATEGY_PROFILE_VERSION_ID,
    InMemorySimulationRuntimeRepository,
    StrategyRuntimeReleaseService,
)
from backend.services.simulation_signal.strategy_package_selection import StrategyPackageSelectionService
from backend.services.strategy_package.live_inference import (
    AUTHORITATIVE_SELECTION_SCOPE,
    AUTHORITATIVE_SELECTION_SOURCE_TYPE,
)
from backend.services.strategy_package.manifest import freeze_manifest
from backend.services.strategy_package.models import PackageStatus
from backend.services.strategy_package.repository import InMemoryStrategyPackageRepository
from backend.services.strategy_package.runtime import StrategyPackageRuntime
from backend.services.strategy_package.selection_computation import StrategyPackageSelectionComputation
from backend.services.strategy_package.selection_artifact import (
    InMemorySelectionScoreArtifactRepository,
    SelectionScoreArtifact,
    selection_artifact_runtime_hash,
)
from backend.services.trading_core.errors import RuntimeConfigInvalidError
from backend.tests.strategy_package.test_manifest_v1 import make_manifest


class NoopRefreshAudit:
    def require_success(self, **_kwargs):
        return None


class FakeSuspendLookup:
    def get_suspended_symbols(self, symbols: list[str], trade_date: date) -> dict[str, dict]:
        return {}


class FakeCalendar:
    def ensure_trading_day(self, trade_date: date) -> None:
        return None

    def list_trading_days(self, start_date: date, end_date: date) -> list[date]:
        return [item for item in (date(2024, 1, 2), date(2024, 1, 3)) if start_date <= item <= end_date]


def _runtime_config(*, top_k: int = 2) -> dict:
    return {
        "runtime_profile": {
            "selection": {"top_k": top_k},
            "tradability": {"exclude_suspended": False},
        }
    }


def _versioned_runtime_config(*, top_k: int = 2) -> dict:
    payload = _runtime_config(top_k=top_k)
    payload["runtime_profile_binding"] = {
        "source": "selection_runtime_profile_version",
        "profile_version_id": "unit_selection_profile_v1",
        "config_sha256": runtime_profile_config_sha256(payload),
        "trade_enabled": True,
    }
    return payload


def _seed_artifact(
    artifact_repo: InMemorySelectionScoreArtifactRepository,
    manifest,
    rows: list[dict],
    *,
    trade_date: date = date(2024, 1, 2),
    runtime_config: dict | None = None,
) -> None:
    artifact_repo.save(
        SelectionScoreArtifact(
            package_id=manifest.package_id,
            manifest_sha256=manifest.manifest_sha256 or "",
            trade_date=trade_date,
            data_source="DB_HISTORICAL",
            runtime_config_hash=selection_artifact_runtime_hash(runtime_config or {}),
            scores_json=rows,
            score_count=len(rows),
            universe_count=len(rows),
            top_score_symbol=rows[0]["symbol"] if rows else None,
            metadata={
                "source_type": AUTHORITATIVE_SELECTION_SOURCE_TYPE,
                "authority_scope": AUTHORITATIVE_SELECTION_SCOPE,
                "test_seeded": True,
            },
        )
    )


def _package_with_artifact(rows: list[dict]):
    package_repo = InMemoryStrategyPackageRepository()
    artifact_repo = InMemorySelectionScoreArtifactRepository()
    manifest = freeze_manifest(
        make_manifest().model_copy(
            update={
                "package_status": PackageStatus.SELECTION_ENABLED,
                "strategy_config": {"strategy_id": "pkg_shared_selection"},
            }
        )
    )
    package_repo.save_manifest(manifest)
    _seed_artifact(artifact_repo, manifest, rows)
    runtime = StrategyPackageRuntime(artifact_repository=artifact_repo)
    return package_repo, artifact_repo, manifest, runtime


def _release_for(
    manifest,
    runtime_config: dict,
    repository: InMemorySimulationRuntimeRepository,
    *,
    release_metadata: dict | None = None,
):
    profile_hash = runtime_profile_config_sha256(runtime_config)
    return StrategyRuntimeReleaseService(repository=repository).create_release(
        package_id=manifest.package_id,
        manifest_sha256=manifest.manifest_sha256 or "",
        runtime_profile_id="unit_runtime_profile",
        runtime_profile_version_id="unit_runtime_profile_v1",
        runtime_profile_sha256=profile_hash,
        daily_strategy_profile_version_id=DEFAULT_DAILY_STRATEGY_PROFILE_VERSION_ID,
        execution_policy_version_id="unit_execution_policy_v1",
        execution_policy_sha256="unit_execution_policy_hash",
        tail_policy_version_id="unit_tail_policy_v1",
        tail_policy_sha256="unit_tail_policy_hash",
        release_metadata=release_metadata,
        created_by="unit_test",
        created_reason="shared selection evidence test",
    )


def _selection_service(
    package_repo,
    runtime,
    repository: InMemorySimulationRuntimeRepository,
    *,
    selection_computation=None,
    pit_authority_resolver=None,
) -> StrategyPackageSelectionService:
    return StrategyPackageSelectionService(
        package_repository=package_repo,
        runtime=runtime,
        tradability_filter=TradabilityFilter(FakeSuspendLookup()),
        refresh_audit=NoopRefreshAudit(),
        calendar_provider=FakeCalendar(),
        repository=repository,
        selection_computation=selection_computation,
        pit_authority_resolver=pit_authority_resolver,
    )


class RecordingSelectionComputation:
    def __init__(self) -> None:
        self.delegate = StrategyPackageSelectionComputation()
        self.calls = []

    def compute(self, **kwargs):
        self.calls.append(kwargs)
        return self.delegate.compute(**kwargs)


class StaticPitAuthorityResolver:
    def __init__(self) -> None:
        self.calls = 0

    def resolve_live_binding(self) -> PitConsumerBinding:
        self.calls += 1
        return _pit_binding(4)


def _pit_binding(generation: int) -> PitConsumerBinding:
    return PitConsumerBinding(
        authority_id=CANONICAL_PIT_AUTHORITY_ID,
        authority_status=PitAuthorityStatus.ACTIVE_CANONICAL,
        universe_key=CANONICAL_PIT_UNIVERSE_KEY,
        rule_version=CANONICAL_PIT_RULE_VERSION,
        rule_parameters_digest=canonical_rule_parameters_digest(),
        activation_generation=generation,
        activation_envelope_digest="b" * 64,
        expected_source_commit="source-commit",
        state_source_digest="a" * 64,
        coverage_start=date(2018, 8, 1),
        coverage_end=date(2026, 7, 31),
    )


class DriftingPitAuthorityResolver(StaticPitAuthorityResolver):
    def resolve_live_binding(self) -> PitConsumerBinding:
        self.calls += 1
        return _pit_binding(4 if self.calls == 1 else 5)


def _advisory_pit_clock_case():
    from backend.services.selection_center.risk_policy import StPitRiskDecisionProvider, StockRiskPolicyService
    d, t = date(2026, 11, 20), date(2026, 11, 23)
    rows = [{"symbol": "000001.SZ", "score": .9, "rank": 1, "reference_price": 10.},
            {"symbol": "000002.SZ", "score": .8, "rank": 2, "reference_price": 11.}]
    packages, artifacts, manifest, runtime = _package_with_artifact(rows)
    class Resolver(StaticPitAuthorityResolver):
        binding = replace(_pit_binding(4), coverage_end=d)
        def resolve_live_binding(self):
            self.calls += 1
            return self.binding
    resolver = Resolver()
    program = SimpleNamespace(
        package_mode="single_package", package_ids=[manifest.package_id],
        target_count=1, review_policy={"rank_exit_threshold": 1},
        recommendation_policy_version="advisory_recommendation_legacy_v1",
    )
    config = _runtime_config(top_k=1)
    config["runtime_profile"]["risk_policy"] = {"enabled": True, "providers": ["st_pit"]}
    config["selection_artifact_config"] = {"auto_generate": False}
    config = AdvisoryProgramService._with_advisory_date_context(config, target_trade_date=t, selection_as_of_trade_date=d)
    config = AdvisoryProgramService._review_runtime_config(program, config)
    _seed_artifact(artifacts, manifest, rows, trade_date=t, runtime_config=config)
    reads = []
    def spans(symbols, day, key, *, rule_version):
        reads.append(day)
        assert day == d
        return [(s, date(2018, 8, 1), d, "ipo_252td", "generation_end", rule_version, {}) for s in symbols]
    risk = StockRiskPolicyService(providers={"st_pit": StPitRiskDecisionProvider(span_loader=spans,
        target_event_loader=lambda symbols, day, target, lease: [(symbols[0], "st_negative", target,
                                                                  "market.stock_st_events", day, None, False, {})])})
    repository = InMemorySimulationRuntimeRepository()
    service = _selection_service(packages, runtime, repository, pit_authority_resolver=resolver)
    service.risk_policy_service = risk
    return SimpleNamespace(service=service, packages=packages, artifacts=artifacts, manifest=manifest, runtime=runtime,
        resolver=resolver, repository=repository, config=config, program=program, reads=reads, d=d, t=t,
        kwargs=dict(package_ids=[manifest.package_id], mode=SelectionMode.SINGLE_PACKAGE, trade_date=t,
                    data_source="DB_HISTORICAL", runtime_config=config))


def test_advisory_weekend_uses_d_pit_through_risk_and_t_evidence():
    case = _advisory_pit_clock_case()
    result = case.service.run_selection(**case.kwargs)
    assert [item.symbol for item in result.aggregate_results] == ["000002.SZ"]
    assert case.reads == [case.d]
    lease = result.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
    assert lease["coverage_end"] == "2026-11-20" and lease["activation_generation"] == 4
    evidence = result.evidence_by_package[case.manifest.package_id]
    assert evidence.target_trade_date == case.t and evidence.cutoff_date == case.d
    assert evidence.evidence_payload_json[CANONICAL_PIT_RUNTIME_LEASE_KEY] == lease
    assert result.runtime_config["advisory_date_context"]["target_trade_date"] == "2026-11-23"
    assert case.resolver.calls == 2  # Admission and the unchanged final drift guard.


def test_same_target_without_advisory_context_still_requires_t_coverage():
    case = _advisory_pit_clock_case()
    case.config.pop("advisory_date_context")
    with pytest.raises(CanonicalPitRuntimeError, match="coverage does not include"):
        case.service.run_selection(**case.kwargs)
    assert not case.reads


def test_advisory_d_not_covered_is_rejected_before_risk_or_evidence():
    case = _advisory_pit_clock_case()
    case.resolver.binding = replace(case.resolver.binding, coverage_end=date(2026, 11, 19))
    with pytest.raises(CanonicalPitRuntimeError, match="coverage does not include"):
        case.service.run_selection(**case.kwargs)
    assert not case.reads


def test_advisory_package_cannot_override_shared_observation_date():
    case = _advisory_pit_clock_case()
    override = deepcopy(case.config["advisory_date_context"])
    override["selection_as_of_trade_date"] = "2026-11-19"
    case.config[case.manifest.package_id] = {"advisory_date_context": override}
    with pytest.raises(CanonicalPitRuntimeError, match="fixed D/T"):
        case.service.run_selection(**case.kwargs)
    assert not case.reads


def test_advisory_pointer_drift_still_prevents_evidence(monkeypatch):
    case = _advisory_pit_clock_case()
    compute = case.service.selection_computation.compute
    def drift(**kwargs):
        result = compute(**kwargs)
        case.resolver.binding = replace(case.resolver.binding, activation_generation=5)
        return result
    monkeypatch.setattr(case.service.selection_computation, "compute", drift)
    monkeypatch.setattr(case.service, "_build_operational_evidence_by_package", lambda **_: pytest.fail("drift must block evidence"))
    with pytest.raises(CanonicalPitGenerationDriftError):
        case.service.run_selection(**case.kwargs)


class RollingPitAuthorityResolver(StaticPitAuthorityResolver):
    def __init__(self, *, verified=True):
        super().__init__()
        self.previous = replace(_pit_binding(4), coverage_end=date(2026, 10, 21))
        self.binding = replace(self.previous, coverage_end=date(2026, 10, 23), state_source_digest="c" * 64)
        self.verified = verified

    def resolve_live_binding(self):
        self.calls += 1
        return self.binding

    def verifies_rolling_predecessor(self, *, current, source_digest, coverage_start, coverage_end):
        return (self.verified and current == self.binding
                and (source_digest, coverage_start, coverage_end)
                == (self.previous.state_source_digest, self.previous.coverage_start, self.previous.coverage_end))


def _frozen_pit_release_case():
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    packages, artifacts, manifest, runtime = _package_with_artifact(rows)
    repository = InMemorySimulationRuntimeRepository()
    resolver = RollingPitAuthorityResolver()
    config = migrate_runtime_config_to_canonical_pointer(_runtime_config())
    config[CANONICAL_PIT_RUNTIME_LEASE_KEY] = SelectionPitRuntimeLease.from_binding(resolver.previous).as_dict()
    _seed_artifact(artifacts, manifest, rows, runtime_config=config)
    release = _release_for(manifest, config, repository, release_metadata={"selection_runtime_config": config})
    computation = RecordingSelectionComputation()
    service = _selection_service(packages, runtime, repository,
        selection_computation=computation, pit_authority_resolver=resolver)
    return SimpleNamespace(service=service, repository=repository, resolver=resolver,
        release=release, config=config, computation=computation,
        kwargs=dict(package_ids=[manifest.package_id], mode=SelectionMode.SINGLE_PACKAGE,
            trade_date=date(2024, 1, 2), data_source="DB_HISTORICAL", runtime_config={}, runtime_release=release))


def test_release_selection_inherits_verified_rolling_pit_without_rebinding():
    case = _frozen_pit_release_case()
    original = case.release.model_dump(mode="json")
    result = case.service.run_selection(**case.kwargs)
    lease = case.config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
    assert result.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY] == lease
    assert case.release.model_dump(mode="json") == original
    assert [(row.symbol, row.score) for row in result.aggregate_results] == [("000001.SZ", 0.9), ("000002.SZ", 0.8)]
    evidence = next(iter(result.evidence_by_package.values()))
    assert evidence.evidence_payload_json[CANONICAL_PIT_RUNTIME_LEASE_KEY] == lease
    assert evidence.release_hash == case.release.release_hash
    assert case.resolver.calls == 2


@pytest.mark.parametrize("fault", ["unverified_prefix", "generation", "request_lease", "request_profile", "day_outside_lease"])
def test_release_pit_inheritance_rejects_unproven_or_rebound_identity_before_compute(fault):
    case = _frozen_pit_release_case()
    if fault == "unverified_prefix":
        case.resolver.verified = False
    elif fault == "generation":
        case.resolver.binding = replace(case.resolver.binding, activation_generation=5)
    elif fault == "request_lease":
        case.kwargs["runtime_config"] = {
            CANONICAL_PIT_RUNTIME_LEASE_KEY: SelectionPitRuntimeLease.from_binding(case.resolver.binding).as_dict()}
    elif fault == "request_profile":
        case.kwargs["runtime_config"] = {"canonical_pit_authority_profile": {"authority_id": "other"}}
    else:
        case.kwargs["trade_date"] = date(2026, 10, 23)
    error = CanonicalPitGenerationDriftError if fault in {"unverified_prefix", "generation"} else RuntimeConfigInvalidError
    with pytest.raises(error):
        case.service.run_selection(**case.kwargs)
    assert not case.computation.calls


def test_release_pit_drift_during_computation_still_blocks_evidence_write(monkeypatch):
    case = _frozen_pit_release_case()
    compute = case.computation.compute

    def drift(**kwargs):
        result = compute(**kwargs)
        case.resolver.binding = replace(case.resolver.binding, activation_generation=5)
        return result

    monkeypatch.setattr(case.computation, "compute", drift)
    monkeypatch.setattr(case.service, "_build_operational_evidence_by_package",
        lambda **_: pytest.fail("evidence must not be written after PIT drift"))
    with pytest.raises(CanonicalPitGenerationDriftError):
        case.service.run_selection(**case.kwargs)


@pytest.mark.parametrize("field", [CANONICAL_PIT_RUNTIME_PROFILE_KEY, CANONICAL_PIT_RUNTIME_LEASE_KEY])
def test_package_config_cannot_replace_shared_pit_binding(field):
    case = _frozen_pit_release_case()
    package_id = case.kwargs["package_ids"][0]
    case.kwargs["runtime_config"] = {package_id: {field: None}}

    with pytest.raises(RuntimeConfigInvalidError, match="selection run's PIT binding"):
        case.service.run_selection(**case.kwargs)

    assert not case.computation.calls


def test_unbound_new_selection_does_not_inherit_an_old_lease():
    case = _frozen_pit_release_case()
    case.kwargs.update(runtime_release=None, runtime_config=case.config)
    with pytest.raises(CanonicalPitRuntimeError, match="supplied canonical PIT lease differs"):
        case.service.run_selection(**case.kwargs)
    assert not case.computation.calls


@pytest.mark.parametrize("explicit_pointer_profile", [True, False])
def test_strategy_package_selection_freezes_canonical_pit_generation_once(explicit_pointer_profile) -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo, artifact_repo, manifest, runtime = _package_with_artifact(rows)
    runtime_repo = InMemorySimulationRuntimeRepository()
    resolver = StaticPitAuthorityResolver()
    recording = RecordingSelectionComputation()
    config = _runtime_config(top_k=2)
    if explicit_pointer_profile:
        config = migrate_runtime_config_to_canonical_pointer(config)
    else:
        config["st_pit_authoritative"] = True
    _seed_artifact(artifact_repo, manifest, rows, runtime_config=config)

    result = _selection_service(
        package_repo,
        runtime,
        runtime_repo,
        selection_computation=recording,
        pit_authority_resolver=resolver,
    ).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 2),
        data_source="DB_HISTORICAL",
        runtime_config=config,
        created_by="unit_test",
    )

    assert resolver.calls == 2
    lease = result.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
    assert lease["activation_generation"] == 4
    assert lease["universe_key"] == CANONICAL_PIT_UNIVERSE_KEY
    request = recording.calls[0]["request"]
    package_profile = request.package_runtime_profiles[manifest.package_id]
    assert package_profile.risk_policy.canonical_pit_runtime_lease == lease
    evidence = result.evidence_by_package[manifest.package_id]
    assert evidence.evidence_payload_json[CANONICAL_PIT_RUNTIME_LEASE_KEY] == lease


def test_strategy_package_selection_rejects_generation_drift_before_evidence_write() -> None:
    rows = [{"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0}]
    package_repo, artifact_repo, manifest, runtime = _package_with_artifact(rows)
    runtime_repo = InMemorySimulationRuntimeRepository()
    config = migrate_runtime_config_to_canonical_pointer(_runtime_config(top_k=1))
    _seed_artifact(artifact_repo, manifest, rows, runtime_config=config)

    with pytest.raises(CanonicalPitGenerationDriftError):
        _selection_service(
            package_repo,
            runtime,
            runtime_repo,
            pit_authority_resolver=DriftingPitAuthorityResolver(),
        ).run_selection(
            package_ids=[manifest.package_id],
            mode=SelectionMode.SINGLE_PACKAGE,
            trade_date=date(2024, 1, 2),
            data_source="DB_HISTORICAL",
            runtime_config=config,
            created_by="unit_test",
        )


def test_strategy_package_selection_service_persists_release_backed_evidence() -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(rows)
    runtime_repo = InMemorySimulationRuntimeRepository()
    config = _runtime_config(top_k=2)
    release = _release_for(manifest, config, runtime_repo)

    result = _selection_service(package_repo, runtime, runtime_repo).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 2),
        data_source="DB_HISTORICAL",
        runtime_config=config,
        runtime_release=release,
        created_by="unit_test",
    )

    evidence = result.evidence_by_package[manifest.package_id]
    assert evidence.release_id == release.release_id
    assert evidence.release_hash == release.release_hash
    assert evidence.runtime_profile_version_id == release.runtime_profile_version_id
    assert evidence.runtime_profile_hash == release.runtime_profile_sha256
    assert evidence.candidate_count == 2
    assert evidence.excluded_count == 0
    assert runtime_repo.get_daily_selection_evidence(evidence.evidence_id).artifact_hash == evidence.artifact_hash
    assert (
        result.runtime_config["daily_selection_evidence"]["evidence_ids_by_package"][manifest.package_id]
        == evidence.evidence_id
    )
    assert [item.symbol for item in result.aggregate_results] == ["000001.SZ", "000002.SZ"]


def test_strategy_package_selection_service_delegates_candidate_computation_without_losing_evidence() -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(rows)
    runtime_repo = InMemorySimulationRuntimeRepository()
    recording_computation = RecordingSelectionComputation()

    result = _selection_service(
        package_repo,
        runtime,
        runtime_repo,
        selection_computation=recording_computation,
    ).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 2),
        data_source="DB_HISTORICAL",
        runtime_config=_runtime_config(top_k=2),
        created_by="unit_test",
    )

    assert len(recording_computation.calls) == 1
    call = recording_computation.calls[0]
    assert call["request"].ordered_package_ids == (manifest.package_id,)
    assert call["prepared_signals"][manifest.package_id].manifest_sha256 == manifest.manifest_sha256
    assert call["prepared_signals"][manifest.package_id].artifact_header.artifact_id
    assert [item.symbol for item in result.aggregate_results] == ["000001.SZ", "000002.SZ"]
    assert result.evidence_by_package[manifest.package_id].candidate_count == 2


def test_strategy_package_selection_service_uses_release_selection_artifact_config() -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo = InMemoryStrategyPackageRepository()
    artifact_repo = InMemorySelectionScoreArtifactRepository()
    manifest = freeze_manifest(
        make_manifest().model_copy(
            update={
                "package_status": PackageStatus.SELECTION_ENABLED,
                "strategy_config": {"strategy_id": "pkg_release_selection_config"},
            }
        )
    )
    package_repo.save_manifest(manifest)
    release_selection_config = {
        "selection_artifact_config": {
            "auto_generate": True,
            "signal_data_source": "DB_HISTORICAL",
            "pit_mode": "PREVIOUS_TRADING_DAY_CLOSE",
            "cutoff_date": "2024-01-02",
            "include_reference_price": True,
            "artifact_reuse": "same_trade_date_config_hash",
        },
        "runtime_profile": {
            "selection": {"top_k": 2},
            "tradability": {"exclude_suspended": False},
        },
    }
    _seed_artifact(
        artifact_repo,
        manifest,
        rows,
        trade_date=date(2024, 1, 3),
        runtime_config=release_selection_config,
    )
    runtime = StrategyPackageRuntime(artifact_repository=artifact_repo)
    runtime_repo = InMemorySimulationRuntimeRepository()
    release = _release_for(
        manifest,
        release_selection_config,
        runtime_repo,
        release_metadata={"selection_runtime_config": release_selection_config},
    )

    result = _selection_service(package_repo, runtime, runtime_repo).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 3),
        data_source="DB_HISTORICAL",
        runtime_config={},
        runtime_release=release,
        created_by="unit_test",
    )

    assert [item.symbol for item in result.aggregate_results] == ["000001.SZ", "000002.SZ"]
    assert result.runtime_config["selection_artifact_config"]["cutoff_date"] == "2024-01-02"
    assert selection_artifact_runtime_hash(result.runtime_config) == selection_artifact_runtime_hash(
        release_selection_config
    )
    evidence = result.evidence_by_package[manifest.package_id]
    assert evidence.release_id == release.release_id
    assert (
        evidence.evidence_payload_json["selection_artifact_config"]["artifact_reuse"] == "same_trade_date_config_hash"
    )


def test_strategy_package_selection_service_rolls_stale_release_cutoff_for_daily_pit() -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo = InMemoryStrategyPackageRepository()
    artifact_repo = InMemorySelectionScoreArtifactRepository()
    manifest = freeze_manifest(
        make_manifest().model_copy(
            update={
                "package_status": PackageStatus.SELECTION_ENABLED,
                "strategy_config": {"strategy_id": "pkg_release_rolling_cutoff"},
            }
        )
    )
    package_repo.save_manifest(manifest)
    stale_release_config = {
        "selection_artifact_config": {
            "auto_generate": True,
            "signal_data_source": "DB_HISTORICAL",
            "pit_mode": "PREVIOUS_TRADING_DAY_CLOSE",
            "cutoff_date": "2024-01-02",
            "include_reference_price": True,
            "artifact_reuse": "same_trade_date_config_hash",
        },
        "runtime_profile": {
            "selection": {"top_k": 2},
            "tradability": {"exclude_suspended": False},
        },
    }
    expected_daily_config = deepcopy(stale_release_config)
    expected_daily_config["selection_artifact_config"]["cutoff_date"] = "2024-01-03"
    _seed_artifact(
        artifact_repo,
        manifest,
        rows,
        trade_date=date(2024, 1, 4),
        runtime_config=expected_daily_config,
    )
    runtime = StrategyPackageRuntime(artifact_repository=artifact_repo)
    runtime_repo = InMemorySimulationRuntimeRepository()
    release = _release_for(
        manifest,
        stale_release_config,
        runtime_repo,
        release_metadata={"selection_runtime_config": stale_release_config},
    )

    result = _selection_service(package_repo, runtime, runtime_repo).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 4),
        data_source="DB_HISTORICAL",
        runtime_config={},
        runtime_release=release,
        created_by="unit_test",
    )

    pit_context = result.runtime_config["point_in_time_context"]
    assert result.runtime_config["selection_artifact_config"]["cutoff_date"] == "2024-01-03"
    assert pit_context["cutoff_date"] == "2024-01-03"
    assert pit_context["requested_cutoff_date"] == "2024-01-02"
    assert pit_context["cutoff_override_reason"] == "daily_previous_trading_day_resolution"
    evidence = result.evidence_by_package[manifest.package_id]
    assert evidence.cutoff_date == date(2024, 1, 3)
    assert [item.symbol for item in result.aggregate_results] == ["000001.SZ", "000002.SZ"]


@pytest.mark.parametrize(
    "bad_runtime_config",
    [
        {"broker_backend": "minqmt_sim"},
        {"broker_account_id": "qmt_account"},
        {"capital_allocation": 10_000_000},
        {"execution_policy": {"algo_code": "TWAP"}},
        {"tail_policy": {"unfilled": "cancel"}},
        {"target_positions": [{"symbol": "000001.SZ"}]},
        {"rebalance_intents": []},
        {"nested": {"order_remark_prefix": "should_not_enter_selection"}},
    ],
)
def test_strategy_package_selection_service_rejects_trading_and_broker_fields(bad_runtime_config: dict) -> None:
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(
        [{"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0}]
    )
    runtime_repo = InMemorySimulationRuntimeRepository()

    with pytest.raises(RuntimeConfigInvalidError, match="Selection-only signal generation"):
        _selection_service(package_repo, runtime, runtime_repo).run_selection(
            package_ids=[manifest.package_id],
            mode=SelectionMode.SINGLE_PACKAGE,
            trade_date=date(2024, 1, 2),
            data_source="DB_HISTORICAL",
            runtime_config=bad_runtime_config,
        )


def test_prospective_advisory_selection_rejects_non_historical_data_before_inference() -> None:
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(
        [{"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0}]
    )
    runtime_repo = InMemorySimulationRuntimeRepository()
    context = ProspectiveSelectionContext(
        capture_mode=EvidenceCaptureMode.PROSPECTIVE,
        execution_origin="ADVISORY_RUN",
    )

    with pytest.raises(RuntimeConfigInvalidError) as excinfo:
        _selection_service(package_repo, runtime, runtime_repo).run_selection(
            package_ids=[manifest.package_id],
            mode=SelectionMode.SINGLE_PACKAGE,
            trade_date=date(2024, 1, 2),
            data_source="MINIQMT_REALTIME",
            runtime_config=_runtime_config(),
            prospective_context=context,
        )

    assert excinfo.value.context["reason_code"] == REASON_HISTORICAL_RESEARCH_ONLY


def test_selection_center_uses_shared_selection_evidence_service() -> None:
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(rows)
    runtime_repo = InMemorySimulationRuntimeRepository()
    strategy_selection_service = _selection_service(package_repo, runtime, runtime_repo)
    service = SelectionCenterService(
        package_repository=package_repo,
        repository=InMemorySelectionCenterRepository(),
        runtime=runtime,
        tradability_filter=TradabilityFilter(FakeSuspendLookup()),
        refresh_audit=NoopRefreshAudit(),
        strategy_selection_service=strategy_selection_service,
    )

    run = service.run_single_package(
        package_id=manifest.package_id,
        trade_date=date(2024, 1, 2),
        data_source="DB_HISTORICAL",
        runtime_config=_versioned_runtime_config(top_k=2),
    )

    evidence_refs = run.runtime_config["daily_selection_evidence"]
    evidence_id = evidence_refs["evidence_ids_by_package"][manifest.package_id]
    assert run.status == SelectionRunStatus.SUCCEEDED
    assert runtime_repo.get_daily_selection_evidence(evidence_id).package_id == manifest.package_id
    assert evidence_refs["artifact_hash_by_package"][manifest.package_id]
    assert [item.symbol for item in run.aggregate_results] == ["000001.SZ", "000002.SZ"]


def test_advisory_and_simulation_share_package_and_global_pit():
    rows = [{"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0}]
    packages, artifacts, manifest, runtime = _package_with_artifact(rows)
    repository = InMemorySimulationRuntimeRepository()
    authority = StaticPitAuthorityResolver()
    selection = _selection_service(packages, runtime, repository, pit_authority_resolver=authority)
    center = SelectionCenterService(
        repository=InMemorySelectionCenterRepository(),
        package_repository=packages,
        strategy_selection_service=selection,
    )
    advisory = AdvisoryProgramService(repository=InMemoryAdvisoryProgramRepository(), selection_service=center)
    program = SimpleNamespace(
        package_mode="single_package", package_ids=[manifest.package_id],
        target_count=1, review_policy={"rank_exit_threshold": 1},
        recommendation_policy_version="advisory_recommendation_legacy_v1",
    )
    trade_date = date(2024, 1, 2)
    config = _runtime_config(top_k=1)
    config["selection_artifact_config"] = {"auto_generate": False, "pit_mode": "NONE", "inference_backend": "wsl"}
    _seed_artifact(artifacts, manifest, rows, runtime_config=config)

    advisory_run = advisory._selection_run_for_review(
        program=program, trade_date=trade_date, selection_run_id=None, data_source="DB_HISTORICAL", runtime_config=config,
    )
    lease = advisory_run.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY]
    simulation_config = migrate_runtime_config_to_canonical_pointer(config)
    simulation_config[CANONICAL_PIT_RUNTIME_LEASE_KEY] = lease
    release = _release_for(manifest, simulation_config, repository,
        release_metadata={"selection_runtime_config": simulation_config})
    simulation_run = selection.run_selection(
        package_ids=[manifest.package_id], mode=SelectionMode.SINGLE_PACKAGE, trade_date=trade_date,
        data_source="DB_HISTORICAL", runtime_release=release,
    )
    assert simulation_run.runtime_config[CANONICAL_PIT_RUNTIME_LEASE_KEY] == lease
    assert simulation_run.manifest_sha256_by_package == advisory_run.manifest_sha256_by_package
    assert [row.symbol for row in advisory_run.aggregate_results] == [row.symbol for row in simulation_run.aggregate_results]
    assert authority.calls == 4


def test_strategy_package_selection_refreshes_default_binding_after_pit_finalization() -> None:
    pit_config = {
        "selection_artifact_config": {
            "pit_mode": "PREVIOUS_TRADING_DAY_CLOSE",
            "cutoff_date": "2024-01-02",
        }
    }
    rows = [
        {"symbol": "000001.SZ", "score": 0.9, "rank": 1, "reference_price": 10.0},
        {"symbol": "000002.SZ", "score": 0.8, "rank": 2, "reference_price": 11.0},
    ]
    package_repo, _artifact_repo, manifest, runtime = _package_with_artifact(rows)
    _seed_artifact(_artifact_repo, manifest, rows, trade_date=date(2024, 1, 3), runtime_config=pit_config)
    runtime_repo = InMemorySimulationRuntimeRepository()

    result = _selection_service(package_repo, runtime, runtime_repo).run_selection(
        package_ids=[manifest.package_id],
        mode=SelectionMode.SINGLE_PACKAGE,
        trade_date=date(2024, 1, 3),
        data_source="DB_HISTORICAL",
        runtime_config=pit_config,
        created_by="unit_test",
    )

    binding = validate_runtime_profile_binding(result.runtime_config)
    assert result.runtime_config["selection_artifact_config"]["cutoff_date"] == "2024-01-02"
    assert result.runtime_config["point_in_time_context"]["score_trade_date"] == "2024-01-02"
    assert binding["source"] == "generated_effective_runtime_config"
    assert binding["config_sha256"] == runtime_profile_config_sha256(result.runtime_config)
    evidence = result.evidence_by_package[manifest.package_id]
    package_binding = result.runtime_config["package_runtime_configs"][manifest.package_id]["runtime_profile_binding"]
    assert evidence.runtime_profile_hash == package_binding["config_sha256"]
    assert package_binding["config_sha256"] == runtime_profile_config_sha256(
        result.runtime_config["package_runtime_configs"][manifest.package_id]
    )
