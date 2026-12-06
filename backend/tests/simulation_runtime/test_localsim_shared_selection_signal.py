from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
import hashlib
import json
from types import SimpleNamespace
from threading import RLock

import pytest

from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.selection_center.models import SelectionMode
from backend.services.selection_center.runtime_profile import parse_selection_runtime_profile
from backend.services.simulation_runtime.localsim_selection_inference import LOCALSIM_INFERENCE_SCOPE, LocalSimInferenceScope
from backend.services.simulation_runtime.localsim_selection_signal import (
    LocalSimDailyEvidenceWriter, LocalSimKernelComputation, LocalSimRawRepository, LocalSimSelectionSignalService,
    LocalSimSelectionArtifactService,
    _serialize_projection,
)
from backend.services.simulation_runtime.repository import InMemorySimulationRuntimeRepository
from backend.services.simulation_runtime.scheduler import SimulationLifecycleScheduler
from backend.services.simulation_runtime.models import SimulationBrokerBackend
from backend.services.simulation_runtime.localsim_selection_probe import _comparison
from backend.services.strategy_package.selection_computation import (
    StrategyPackageSelectionComputationRequestV1, selection_runtime_profile_sha256,
)
from backend.services.trading_core.errors import DataUnavailableError, InvalidStateTransitionError
from backend.services.simulation_signal.strategy_package_selection import StrategyPackageSelectionService
from backend.tests.advisory_historical_range.test_r2b_candidate_producer import _fixture, TRADE_DATE
from scripts.strategy_package_live_inference import _atomic_json


def _computed(tmp_path, *, run_id="localsim-independent-run", cutoff=None, unscored=False, planned=False):
    producer, _, _, program = _fixture(tmp_path / "explicit-reference-fixture")
    prepared = deepcopy(producer._signal_preparation.result)
    artifact = prepared.raw.artifact
    cutoff = cutoff or TRADE_DATE
    artifact.metadata["artifact_input_context"]["effective_trade_date"] = cutoff.isoformat()
    members = [row["symbol"] for row in artifact.scores_json]
    if unscored:
        members += ["600999.SH"]
    artifact = artifact.model_copy(update={"universe_count": len(members)})
    artifact.metadata["universe_members"] = members
    artifact = artifact.model_copy(update={"artifact_payload_sha256": None})
    scope = LocalSimInferenceScope(run_id, tmp_path / run_id, SelectionSignalDayV1(TRADE_DATE, cutoff, TRADE_DATE), {})
    scope.root.mkdir(parents=True)
    if planned:
        scope.source_plan = {"run_id": "historical-source", "plan_hash": "c" * 64}
        scope.source_plan_inputs.append({"leg_key": "one-native-seed"})
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        LocalSimRawRepository().save(artifact)
        profile = parse_selection_runtime_profile(program.runtime_config)
        request = StrategyPackageSelectionComputationRequestV1(
            trade_date=TRADE_DATE, data_source="DB_HISTORICAL", selection_mode=SelectionMode.SINGLE_PACKAGE,
            ordered_package_ids=(program.package_id,), package_runtime_profiles={program.package_id: profile},
            package_runtime_profile_hashes={program.package_id: selection_runtime_profile_sha256(profile)},
            package_top_k={program.package_id: 2},
        )
        result = LocalSimKernelComputation().compute(request=request, prepared_signals={program.package_id: prepared.prepared_signal},
                                                   providers=producer._signal_kernel._providers)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    return scope, result, program, producer


def _commit(scope, computation, program, repository):
    service = LocalSimSelectionSignalService.__new__(LocalSimSelectionSignalService)
    service.native_repository = repository
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        evidence = service._build_evidence(package_id=program.package_id, manifest_sha256=program.manifest_sha256,
                                          trade_date=TRADE_DATE, data_source="DB_HISTORICAL", runtime_config=program.runtime_config,
                                          selected=list(computation.package_results[program.package_id]),
                                          excluded=list(computation.excluded_results[program.package_id]),
                                          runtime_release=None, created_by="isolated-contract-test")
        projection = _serialize_projection({"runtime_config": program.runtime_config,
                                            "package_results": computation.package_results, "excluded_results": computation.excluded_results,
                                            "manifest_sha256_by_package": computation.manifest_sha256_by_package,
                                            "stage_trace_by_package": computation.stage_trace_by_package})
        projection.update(aggregate_results=[v.model_dump(mode="json") for v in computation.aggregate_results],
                          valid_no_candidate=computation.valid_no_candidate, no_candidate_reason=computation.no_candidate_reason)
        _atomic_json(scope.root / "projection.json", projection)
        stored = LocalSimDailyEvidenceWriter(repository).save_daily_selection_evidence(evidence)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    identity = scope.root.parent.name
    _atomic_json(scope.root.parent / "attempt.json", {"identity": identity, "consumer_scope": "LOCALSIM", "run_id": scope.run_id,
                                                     "package_ids": [program.package_id]})
    return service, stored, identity


def test_full_raw_unknown_and_native_topk_are_preserved(tmp_path):
    scope, computed, program, _ = _computed(tmp_path, unscored=True)
    assert len(scope.signal_result.raw_scores[program.package_id]) == 3
    assert len(computed.aggregate_results) == 2
    assert scope.signal_result.membership_status[program.package_id] == "COMPLETE"
    assert scope.signal_result.unscored_members[program.package_id] == ({"symbol": "600999.SH", "availability": "UNKNOWN"},)
    assert scope.artifacts[program.package_id].universe_count == 4


def test_same_input_two_localsim_runs_have_independent_envelopes(tmp_path):
    first, a, program, _ = _computed(tmp_path / "a", run_id="own-a")
    other, b, _, _ = _computed(tmp_path / "b", run_id="own-b")
    assert a.package_results == b.package_results
    assert first.signal_result.semantic_identity == other.signal_result.semantic_identity
    assert first.signal_result.storage_identity != other.signal_result.storage_identity
    first.artifacts[program.package_id].metadata["local-mutated"] = True
    assert "local-mutated" not in other.artifacts[program.package_id].metadata


def test_raw_repository_cannot_discover_another_run(tmp_path):
    scope, _, program, _ = _computed(tmp_path)
    artifact = scope.artifacts[program.package_id]
    other = replace(scope, run_id="other-run", artifacts={})
    token = LOCALSIM_INFERENCE_SCOPE.set(other)
    try:
        with pytest.raises(DataUnavailableError, match="has not computed"):
            LocalSimRawRepository().get(package_id=artifact.package_id, manifest_sha256=artifact.manifest_sha256,
                                       trade_date=artifact.trade_date, data_source=artifact.data_source,
                                       runtime_config_hash=artifact.runtime_config_hash)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_recovery_reuses_owned_full_scores_and_runs_shared_kernel_in_new_scope(tmp_path):
    scope, previous, program, producer = _computed(tmp_path, cutoff=TRADE_DATE-timedelta(days=1), unscored=True)
    repository = InMemorySimulationRuntimeRepository()
    service, evidence, _ = _commit(scope, previous, program, repository)
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256=program.manifest_sha256))
    kwargs = {"package_ids": [program.package_id], "trade_date": TRADE_DATE, "data_source": "DB_HISTORICAL",
              "runtime_config": program.runtime_config}
    artifact = service._recovery_raw(evidence, kwargs=kwargs, clocks=scope.clocks)
    assert artifact.scores_json == scope.artifacts[program.package_id].scores_json
    assert tuple(artifact.metadata["universe_members"]) == tuple(scope.artifacts[program.package_id].metadata["universe_members"])
    assert artifact.artifact_payload_sha256 == scope.artifacts[program.package_id].artifact_payload_sha256
    new = replace(scope, run_id="recovery-independent-run", root=tmp_path / "new", artifacts={program.package_id: artifact})
    new.root.mkdir()
    token = LOCALSIM_INFERENCE_SCOPE.set(new)
    try:
        with pytest.raises(DataUnavailableError):
            LocalSimRawRepository().get(package_id=artifact.package_id, manifest_sha256=artifact.manifest_sha256,
                                       trade_date=artifact.trade_date, data_source=artifact.data_source,
                                       runtime_config_hash="native-alternate-hash-probe")
        with pytest.raises(InvalidStateTransitionError, match="cannot be regenerated"):
            LocalSimSelectionArtifactService.__new__(LocalSimSelectionArtifactService).generate_from_live_inference(
                package_id=program.package_id)
        profile = parse_selection_runtime_profile(program.runtime_config)
        result = LocalSimKernelComputation().compute(
            request=StrategyPackageSelectionComputationRequestV1(
                trade_date=TRADE_DATE, data_source="DB_HISTORICAL", selection_mode=SelectionMode.SINGLE_PACKAGE,
                ordered_package_ids=(program.package_id,), package_runtime_profiles={program.package_id: profile},
                package_runtime_profile_hashes={program.package_id: selection_runtime_profile_sha256(profile)},
                package_top_k={program.package_id: 2}),
            prepared_signals={program.package_id: producer._signal_preparation.result.prepared_signal},
            providers=producer._signal_kernel._providers,
        )
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert result.package_results == previous.package_results
    assert new.signal_result.storage_identity != scope.signal_result.storage_identity
    assert new.signal_result.unscored_members == scope.signal_result.unscored_members
    with pytest.raises(InvalidStateTransitionError, match="exact native frozen"):
        service._recovery_raw(evidence, kwargs=kwargs,
                              clocks=SelectionSignalDayV1(TRADE_DATE+timedelta(days=1), TRADE_DATE, TRADE_DATE+timedelta(days=1)))


def test_native_commit_before_checkpoint_recovers_without_recomputing(tmp_path):
    scope, computed, program, _ = _computed(tmp_path, cutoff=TRADE_DATE-timedelta(days=1), unscored=True)
    repository = InMemorySimulationRuntimeRepository()
    service, evidence, identity = _commit(scope, computed, program, repository)
    recovered = service._recover(scope.root.parent, identity)
    assert recovered.aggregate_results == list(computed.aggregate_results)
    assert recovered.stage_trace_by_package == dict(computed.stage_trace_by_package)
    assert recovered.evidence_by_package[program.package_id] == evidence
    assert recovered.score_artifacts_by_package[program.package_id].scores_json == scope.artifacts[program.package_id].scores_json
    assert len(repository.daily_selection_evidences) == 1
    checkpoint = json.loads((scope.root.parent / "checkpoint.json").read_text(encoding="utf-8"))
    assert checkpoint["recovery"] == "NATIVE_EVIDENCE_READBACK"
    again = service._recover(scope.root.parent, identity)
    assert again.evidence_by_package == recovered.evidence_by_package
    assert len(repository.daily_selection_evidences) == 1


def test_pending_file_alone_does_not_claim_native_commit(tmp_path):
    scope, computed, program, _ = _computed(tmp_path)
    repository = InMemorySimulationRuntimeRepository()
    service, _, identity = _commit(scope, computed, program, repository)
    repository.daily_selection_evidences.clear()
    repository.daily_selection_hash_index.clear()
    assert service._recover(scope.root.parent, identity) is None
    assert not (scope.root.parent / "checkpoint.json").exists()


def test_recovery_rejects_changed_projection_even_with_unchanged_native_evidence(tmp_path):
    scope, computed, program, _ = _computed(tmp_path)
    repository = InMemorySimulationRuntimeRepository()
    service, _, identity = _commit(scope, computed, program, repository)
    path = scope.root / "projection.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["aggregate_results"][0]["score"] = -999
    _atomic_json(path, payload)
    with pytest.raises(ValueError, match="projection content differs"):
        service._recover(scope.root.parent, identity)
    assert not (scope.root.parent / "checkpoint.json").exists()


def test_recovery_cannot_bypass_readback_with_empty_package_population(tmp_path):
    scope, computed, program, _ = _computed(tmp_path)
    service, _, identity = _commit(scope, computed, program, InMemorySimulationRuntimeRepository())
    path = scope.root / "projection.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["package_results"] = {}
    _atomic_json(path, payload)
    with pytest.raises(ValueError, match="package population"):
        service._recover(scope.root.parent, identity)


def test_identical_seed_populations_publish_original_unscored_members(tmp_path):
    scope, _, program, _ = _computed(tmp_path, unscored=True)
    artifact = scope.artifacts[program.package_id]
    members = artifact.metadata["universe_members"]
    scope.source_universes = [{"members": members, "count": 4, "input_hash": "same-input"}] * 3
    artifact.metadata.pop("universe_members")
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        actual = LocalSimRawRepository().save(artifact)
        assert actual.metadata["universe_members"] == members
        assert scope.source_universes == []
        scope.source_universes = [{"members": members, "count": 4, "input_hash": "same-input"}] * 3
        scope.source_universes[-1] = {"members": members, "count": 4, "input_hash": "another-input"}
        with pytest.raises(ValueError, match="populations conflict"):
            LocalSimRawRepository().save(artifact)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_failed_day_preserves_prefix_and_retry_has_a_new_run(tmp_path, monkeypatch):
    service = LocalSimSelectionSignalService.__new__(LocalSimSelectionSignalService)
    service.temporary_root = tmp_path
    service.native_repository = InMemorySimulationRuntimeRepository()
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256="a" * 64))

    def fail(**_kwargs):
        from backend.services.simulation_runtime.localsim_selection_inference import own_scope
        scope = own_scope()
        scope.stage = "shared_raw_inference"
        scope.completed_prefix.append({"stage": "native_asset_addressing"})
        raise DataUnavailableError("injected native failure", context={"reason_code": "TEST_NATIVE_FAILURE", "failed_stage": "raw_inference"})

    monkeypatch.setattr(StrategyPackageSelectionService, "run_selection", lambda _self, **kwargs: fail(**kwargs))
    kwargs = dict(package_ids=["never-whitelisted"], mode=SelectionMode.SINGLE_PACKAGE,
                  trade_date=TRADE_DATE, data_source="DB_HISTORICAL", runtime_config={})
    for _ in range(2):
        with pytest.raises(DataUnavailableError, match="native failure"):
            service.run_selection(**kwargs)
    failures = [json.loads(p.read_text(encoding="utf-8")) for p in tmp_path.rglob("failure.json")]
    assert len(failures) == 2 and len({v["run_id"] for v in failures}) == 2
    assert all(v["reason_code"] == "TEST_NATIVE_FAILURE" and v["failed_stage"] == "raw_inference"
               and v["completed_prefix"] == [{"stage": "native_asset_addressing"}] for v in failures)
    assert not list(tmp_path.rglob("checkpoint.json"))


def test_public_suspension_policy_change_cannot_reuse_old_localsim_projection(tmp_path, monkeypatch):
    from backend.services.simulation_runtime import localsim_selection_signal as module

    service = LocalSimSelectionSignalService.__new__(LocalSimSelectionSignalService)
    service.temporary_root = tmp_path
    service.native_repository = InMemorySimulationRuntimeRepository()
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256="a" * 64))
    roots = []
    old_result = object()

    def recover(root, identity, **_):
        roots.append(root)
        return old_result if root == roots[0] else None

    def fresh(**_):
        raise DataUnavailableError("new independent computation required")

    service._recover = recover
    monkeypatch.setattr(StrategyPackageSelectionService, "run_selection", lambda _self, **kw: fresh(**kw))
    kwargs = dict(package_ids=["arbitrary-native-package"], mode=SelectionMode.SINGLE_PACKAGE,
                  trade_date=TRADE_DATE, data_source="DB_HISTORICAL", runtime_config={})
    assert service.run_selection(**kwargs) is old_result
    previous = module.localsim_suspension_policy_identity()
    monkeypatch.setattr(module, "localsim_suspension_policy_identity",
                        lambda: {**previous, "authority_sha256": "f" * 64})
    with pytest.raises(DataUnavailableError, match="new independent computation"):
        service.run_selection(**kwargs)
    assert roots[0] != roots[1]


@pytest.mark.parametrize("source", ["reference_prices.py", "tradability.py", "suspension_provider.py"])
def test_loaded_shared_source_change_invalidates_projection_but_later_checkout_does_not(tmp_path, monkeypatch, source):
    from backend.services.simulation_runtime import localsim_selection_signal as module

    service = LocalSimSelectionSignalService.__new__(LocalSimSelectionSignalService)
    service.temporary_root = tmp_path
    service.native_repository = InMemorySimulationRuntimeRepository()
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256="a" * 64))
    roots, cached = [], object()

    def recover(root, _identity, **_):
        roots.append(root)
        return cached if root == roots[0] else None

    def fail(*_args, **_kwargs):
        raise DataUnavailableError("fresh computation required")

    service._recover = recover
    monkeypatch.setattr(StrategyPackageSelectionService, "run_selection", fail)
    kwargs = dict(package_ids=["native-package"], mode=SelectionMode.SINGLE_PACKAGE,
                  trade_date=TRADE_DATE, data_source="DB_HISTORICAL", runtime_config={})
    assert service.run_selection(**kwargs) is cached
    # Editing the checkout cannot relabel an already running process as new code.
    monkeypatch.setattr(module.Path, "read_bytes", lambda _self: (_ for _ in ()).throw(AssertionError("late source read")))
    assert service.run_selection(**kwargs) is cached
    assert roots[0] == roots[1]
    loaded = dict(module._LOADED_SELECTION_CODE_IDENTITY)
    assert source in loaded
    loaded[source] = "f" * 64
    monkeypatch.setattr(module, "_LOADED_SELECTION_CODE_IDENTITY", loaded)
    with pytest.raises(DataUnavailableError, match="fresh computation"):
        service.run_selection(**kwargs)
    assert roots[0] != roots[2]


def test_foreign_native_evidence_and_corrupt_own_artifact_fail_loudly(tmp_path):
    scope, computed, program, _ = _computed(tmp_path)
    repository = InMemorySimulationRuntimeRepository()
    service, evidence, identity = _commit(scope, computed, program, repository)
    repository.daily_selection_evidences[evidence.evidence_id] = evidence.model_copy(update={"artifact_hash": "f" * 64})
    with pytest.raises(ValueError, match="readback"):
        service._recover(scope.root.parent, identity)
    repository.daily_selection_evidences[evidence.evidence_id] = evidence
    path = scope.root / "evidence" / (hashlib.sha256(program.package_id.encode()).hexdigest() + ".json")
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["evidence_payload_json"]["localsim_signal_run"]["raw_artifact"]["scores_json"][0]["score"] = -999
    _atomic_json(path, payload)
    with pytest.raises(ValueError, match="artifact_hash"):
        service._recover(scope.root.parent, identity)


def test_native_evidence_transaction_failure_retains_intent_not_checkpoint(tmp_path):
    scope, computed, program, _ = _computed(tmp_path)
    class FailedWriter(InMemorySimulationRuntimeRepository):
        def save_daily_selection_evidence(self, _evidence):
            raise RuntimeError("injected transaction failure")
    with pytest.raises(RuntimeError, match="transaction failure"):
        _commit(scope, computed, program, FailedWriter())
    assert (scope.root / "projection.json").is_file()
    assert len(list((scope.root / "evidence").glob("*.json"))) == 1
    assert not (scope.root.parent / "checkpoint.json").exists()


def test_native_raw_runtime_hash_is_not_polluted_by_consumer_run(tmp_path):
    a, _, program, _ = _computed(tmp_path / "a", run_id="one")
    b, _, _, _ = _computed(tmp_path / "b", run_id="two")
    assert a.artifacts[program.package_id].runtime_config_hash == b.artifacts[program.package_id].runtime_config_hash
    assert a.artifacts[program.package_id].artifact_payload_sha256 == b.artifacts[program.package_id].artifact_payload_sha256


@pytest.mark.parametrize("backend", [SimulationBrokerBackend.LOCAL_SIM, SimulationBrokerBackend.MINIQMT_SIM])
def test_scheduler_cache_is_partitioned_from_other_broker_consumers(backend):
    scheduler = SimulationLifecycleScheduler.__new__(SimulationLifecycleScheduler)
    scheduler._selection_service_injected = False
    binding = SimpleNamespace(package_id="unlisted-package", manifest_sha256="a"*64, release_id="release", release_hash="b"*64,
                              broker_backend=backend)
    key = scheduler._selection_cache_key(binding=binding, trade_date=TRADE_DATE, data_source="DB_HISTORICAL")
    assert (key[-1] == "LOCALSIM") == (backend == SimulationBrokerBackend.LOCAL_SIM)


def test_default_localsim_never_queries_global_artifact_hit():
    scheduler = SimulationLifecycleScheduler.__new__(SimulationLifecycleScheduler)
    scheduler._selection_service_injected = False
    scheduler._selection_artifact_repository = lambda: pytest.fail("foreign artifact repository was queried")
    assert scheduler._authoritative_selection_artifact_exists(binding=SimpleNamespace(broker_backend=SimulationBrokerBackend.LOCAL_SIM),
                                                              runtime_release=None, trade_date=TRADE_DATE,
                                                              data_source="DB_HISTORICAL", runtime_config={}) is False


def test_default_localsim_routes_to_own_writer_and_injected_service_stays_explicit(monkeypatch):
    calls = []
    scheduler = SimulationLifecycleScheduler.__new__(SimulationLifecycleScheduler)
    scheduler._selection_service_injected = False
    scheduler._localsim_selection_service = None
    scheduler._selection_inference_lock = RLock()
    scheduler.repository = InMemorySimulationRuntimeRepository()
    scheduler.selection_service = SimpleNamespace(run_selection=lambda **_: "explicit-existing-service")

    def factory(*, repository):
        assert repository is scheduler.repository
        return SimpleNamespace(run_selection=lambda **kwargs: calls.append(kwargs) or "own-independent-service")

    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_signal.LocalSimSelectionSignalService", factory)
    binding = SimpleNamespace(broker_backend=SimulationBrokerBackend.LOCAL_SIM, package_id="unlisted-package")
    release = SimpleNamespace(release_config_json={})
    kwargs = dict(binding=binding, runtime_release=release, trade_date=TRADE_DATE, data_source="DB_HISTORICAL",
                  runtime_config={"selection_artifact_config": {"auto_generate": True}}, created_by="contract")
    assert scheduler._run_selection_sync(**kwargs) == "own-independent-service"
    assert calls[0]["package_ids"] == ["unlisted-package"]
    assert calls[0]["runtime_release"] is release

    role_release = SimpleNamespace(release_config_json={
        "metadata": {"localsim_runtime_profile_config": {
            "runtime_variant_materialized_config": {"strategy_config": {"strategy_family": "r2719"}},
        }},
    })
    role_calls = []
    scheduler._account_decision_service = lambda: SimpleNamespace(
        run_selection=lambda **inputs: role_calls.append(inputs) or "role-account-service",
    )
    role_kwargs = {**kwargs, "runtime_release": role_release}
    assert scheduler._run_selection_sync(**role_kwargs) == "role-account-service"
    assert role_calls[0]["release"] is role_release
    assert len(calls) == 1

    scheduler._selection_service_injected = True
    assert scheduler._run_selection_sync(**kwargs) == "explicit-existing-service"
    assert scheduler._run_selection_sync(**role_kwargs) == "explicit-existing-service"
    assert len(role_calls) == 1


def test_parity_comparison_verifies_lineage_and_does_not_mask_other_stage_values(tmp_path):
    scope, computed, program, _ = _computed(tmp_path, unscored=True)
    _, evidence, _ = _commit(scope, computed, program, InMemorySimulationRuntimeRepository())
    native = scope.artifacts[program.package_id].model_dump(mode="json")
    payload = {"raw_artifact": native, "selected": [v.model_dump(mode="json") for v in computed.aggregate_results],
               "excluded": {p: [v.model_dump(mode="json") for v in rows] for p, rows in computed.excluded_results.items()},
               "evidence": evidence.model_dump(mode="json"), "stage_semantic_hashes": {program.package_id: {"alpha_raw": "original-native-hash"}},
               "status": {"valid_no_candidate": computed.valid_no_candidate, "no_candidate_reason": computed.no_candidate_reason}}
    # The IO fixture's original native alpha receipt may omit lineage fields;
    # declare the exact input relationship for this comparison-only case.
    alpha = payload["evidence"]["evidence_payload_json"]["localsim_signal_run"]["projection"]["stage_trace_by_package"][program.package_id]["alpha_raw"]
    alpha["semantic_payload"]["artifact_id"] = native["artifact_id"]
    reference = deepcopy(payload)
    reference["raw_artifact"]["artifact_id"] = "independent-reference-artifact"
    other_alpha = reference["evidence"]["evidence_payload_json"]["localsim_signal_run"]["projection"]["stage_trace_by_package"][program.package_id]["alpha_raw"]
    other_alpha["semantic_payload"]["artifact_id"] = "independent-reference-artifact"
    result = _comparison(payload, reference)
    assert all(result["checks"].values()) and result["native_alpha_storage_ids_differ"] is True
    other_alpha["status"] = "FAILED"
    assert _comparison(payload, reference)["checks"]["native_stage_values"] is False
    other_alpha["semantic_payload"]["artifact_id"] = "foreign-artifact"
    assert _comparison(payload, reference)["checks"]["native_alpha_lineage_verified"] is False

def test_planned_daily_evidence_uses_owned_compact_raw_with_exact_readback(tmp_path):
    scope, computed, program, _ = _computed(tmp_path / ("a" * 64), run_id="lsselection_" + "b" * 32)
    scope.source_plan = {"plan_hash": "c" * 64}
    scope.artifacts[program.package_id].metadata["large_diagnostic"] = "x" * (1024 * 1024)
    repository = InMemorySimulationRuntimeRepository()
    service, stored, identity = _commit(scope, computed, program, repository)
    owner = stored.model_dump(mode="json")["evidence_payload_json"]["localsim_signal_run"]
    assert "raw_artifact" not in owner
    assert len(stored.model_dump_json()) < 100_000
    path = tmp_path / owner["raw_artifact_ref"]["path"]
    assert path.stat().st_size > 1024 * 1024
    result = service._recover(scope.root.parent, identity)
    assert result.aggregate_results == list(computed.aggregate_results)
    assert result.score_artifacts_by_package[program.package_id] == scope.artifacts[program.package_id]
    with path.open("ab") as stream:
        stream.write(b" ")
    with pytest.raises(ValueError, match="committed content reference"):
        service._recover(scope.root.parent, identity)

@pytest.mark.parametrize("tamper_before_commit", [False, True])
def test_planned_inference_publishes_one_owned_raw_file(tmp_path, tamper_before_commit):
    scope, computed, program, _ = _computed(
        tmp_path / ("a" * 64), run_id="lsselection_" + "b" * 32, planned=True,
    )
    path = next((scope.root / "raw_artifacts").glob("*.json"))
    reference = scope.raw_artifact_refs[program.package_id]
    assert not (scope.root / "raw").exists()
    assert hashlib.sha256(path.read_bytes()).hexdigest() == reference["sha256"]
    repository = InMemorySimulationRuntimeRepository()
    if tamper_before_commit:
        with path.open("ab") as stream:
            stream.write(b" ")
        with pytest.raises(ValueError, match="staged raw artifact changed"):
            _commit(scope, computed, program, repository)
        assert not repository.daily_selection_evidences
    else:
        mtime = path.stat().st_mtime_ns
        service, evidence, identity = _commit(scope, computed, program, repository)
        assert evidence.evidence_payload_json["localsim_signal_run"]["raw_artifact_ref"] == reference
        assert list((scope.root / "raw_artifacts").glob("*.json")) == [path]
        assert path.stat().st_mtime_ns == mtime
        recovered = service._recover(scope.root.parent, identity)
        assert recovered.score_artifacts_by_package[program.package_id] == scope.artifacts[program.package_id]


def test_historical_native_evidence_commits_compact_ref_and_recovers_full_raw(tmp_path):
    scope, computed, program, _ = _computed(tmp_path / ("d" * 64), run_id="lsselection_" + "e" * 32, unscored=True)
    scope.source_plan = {"run_id": "historical-source", "plan_hash": "plan"}
    raw = scope.artifacts[program.package_id]
    raw.metadata["large_native_diagnostics"] = "x" * (1024 * 1024)
    repository = InMemorySimulationRuntimeRepository()
    service, evidence, identity = _commit(scope, computed, program, repository)

    owner = evidence.evidence_payload_json["localsim_signal_run"]
    assert "raw_artifact" not in owner
    assert len(evidence.model_dump_json()) < 100_000
    ref = owner["raw_artifact_ref"]
    path = tmp_path / ref["path"]
    assert path.stat().st_size == ref["bytes"] > 1024 * 1024
    restored = service._recover(scope.root.parent, identity)
    assert restored.score_artifacts_by_package[program.package_id].model_dump(mode="json") == raw.model_dump(mode="json")
    assert restored.aggregate_results == list(computed.aggregate_results)
    service.temporary_root = tmp_path
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256=program.manifest_sha256))
    replay_raw = service._recovery_raw(evidence, kwargs={
        "package_ids": [program.package_id], "trade_date": TRADE_DATE, "data_source": "DB_HISTORICAL",
        "runtime_config": program.runtime_config,
    }, clocks=scope.clocks)
    assert replay_raw.artifact_payload_sha256 == raw.artifact_payload_sha256
    assert len(repository.daily_selection_evidences) == 1

    with path.open("ab") as stream:
        stream.write(b" ")
    with pytest.raises(ValueError, match="committed content reference"):
        service._recover(scope.root.parent, identity)


def test_failed_archive_reuses_original_projection_once_without_inference(tmp_path, monkeypatch):
    from backend.services.simulation_runtime import localsim_input_source_plan as plan_api
    from backend.services.simulation_runtime.localsim_replay_recovery import localsim_evidence_resume_scope

    identity = "b" * 64
    original_run = "lsselection_" + "c" * 32
    scope, computed, program, _ = _computed(tmp_path / identity, run_id=original_run,
                                           cutoff=TRADE_DATE - timedelta(days=1))
    service, evidence, _ = _commit(scope, computed, program, InMemorySimulationRuntimeRepository())
    evidence = evidence.model_copy(update={"release_id": "release", "release_hash": "d" * 64,
                                           "cutoff_date": scope.clocks.data_cutoff})
    release = SimpleNamespace(package_id=program.package_id, manifest_sha256=program.manifest_sha256,
                              release_id=evidence.release_id, release_hash=evidence.release_hash,
                              runtime_profile_version_id=evidence.runtime_profile_version_id,
                              runtime_profile_sha256=evidence.runtime_profile_hash)
    path = scope.root / "evidence" / (hashlib.sha256(program.package_id.encode()).hexdigest() + ".json")
    _atomic_json(path, evidence.model_dump(mode="json"))
    _atomic_json(scope.root / "failure.json", {"status": "FAILED", "consumer_scope": "LOCALSIM",
        "run_id": original_run, "error_type": "ProgramLimitExceeded", "failed_stage": "native_daily_evidence_transaction",
        "clocks": scope.clocks.to_dict(), "completed_prefix": []})
    original = path.read_bytes()
    archive_ref = f"{identity}/{original_run}/{hashlib.sha256(original).hexdigest()}"
    plan = {"plan_hash": "e" * 64}
    monkeypatch.setattr(plan_api, "current_source_plan", lambda: plan)
    monkeypatch.setattr(plan_api, "day_route", lambda *_: {**scope.clocks.to_dict(), "source": "DATABASE"})
    monkeypatch.setattr(plan_api, "validate_artifact_source", lambda *args: None)
    monkeypatch.setattr(StrategyPackageSelectionService, "run_selection",
                        lambda *a, **k: pytest.fail("already finished selection ran again"))
    service.temporary_root = tmp_path
    service.native_repository = InMemorySimulationRuntimeRepository()
    service.package_repository = SimpleNamespace(get=lambda _: SimpleNamespace(manifest_sha256=program.manifest_sha256))
    receipt = {"trade_date": str(TRADE_DATE), "release_id": release.release_id,
               "native_input": {"archive_ref": archive_ref, "source_plan_hash": plan["plan_hash"],
                                "original_evidence_hash": evidence.artifact_hash}}
    kwargs = {"trade_date": TRADE_DATE, "runtime_config": program.runtime_config, "data_source": "DB_HISTORICAL",
              "mode": SelectionMode.SINGLE_PACKAGE, "runtime_release": release, "package_ids": [program.package_id]}
    with localsim_evidence_resume_scope(receipt):
        first = service.run_selection(**kwargs)
        second = service.run_selection(**kwargs)
    assert first.aggregate_results == second.aggregate_results == list(computed.aggregate_results)
    assert first.score_artifacts_by_package == second.score_artifacts_by_package == scope.artifacts
    assert first.evidence_by_package == second.evidence_by_package
    assert len(service.native_repository.daily_selection_evidences) == 1
    stored = first.evidence_by_package[program.package_id]
    owner = stored.evidence_payload_json["localsim_signal_run"]
    assert owner["original_evidence_hash"] == evidence.artifact_hash
    assert owner["reused_raw_run_id"] == original_run
    assert "raw_artifact" not in owner and path.read_bytes() == original


def test_batch_daily_evidence_requires_and_binds_full_prediction(tmp_path):
    from backend.services.advisory_historical_range.historical_predictions import (
        capture_historical_scores, stage_historical_scores,
    )

    def case(identity, run_id):
        scope, computed, program, _ = _computed(tmp_path / (identity * 64), run_id="lsselection_" + run_id * 32)
        scope.source_plan = {"run_id": "historical-source", "plan_hash": "a" * 64}
        scope.prediction_block_days = (TRADE_DATE,)
        return scope, computed, program

    missing, computed, program = case("b", "c")
    repository = InMemorySimulationRuntimeRepository()
    with pytest.raises(DataUnavailableError, match="did not capture full scores"):
        _commit(missing, computed, program, repository)
    assert not repository.daily_selection_evidences

    scope, computed, program = case("d", "e")
    artifact = scope.artifacts[program.package_id]
    scores = [(row["symbol"], row["score"]) for row in artifact.scores_json]
    scores.append(("000005.SZ", -1.0))
    with capture_historical_scores(enabled=True):
        stage_historical_scores(artifact, iter(scores))
        _, stored, _ = _commit(scope, computed, program, repository)
    ref = stored.evidence_payload_json["localsim_signal_run"]["historical_prediction_ref"]
    data = (tmp_path / ref["path"]).read_bytes()
    assert hashlib.sha256(data).hexdigest() == ref["sha256"]
    document = json.loads(data)
    assert document["scores"]["SZ000005"] == -1.0
    assert document["plan_hash"] == scope.source_plan["plan_hash"]
