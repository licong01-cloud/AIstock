"""Consumer/address contracts; numerical algorithms stay in native modules."""

from dataclasses import replace
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
from types import SimpleNamespace

import pytest

from backend.infra.wsl_qlib_runner import win_to_wsl_path
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.canonical_equity_pit import (
    CANONICAL_PIT_AUTHORITY_ID, CANONICAL_PIT_RULE_VERSION, CANONICAL_PIT_UNIVERSE_KEY,
    canonical_rule_parameters_digest,
)
from backend.services.selection_center.hmm_runtime import SectorHMMRuntime
from backend.services.simulation_runtime.localsim_selection_inference import (
    LOCALSIM_INFERENCE_SCOPE, LocalSimInferenceScope, LocalSimReferencedAssetResolver,
    LocalSimSharedInferenceProvider,
)
from backend.services.simulation_runtime.localsim_selection_signal import LocalSimReadOnlyHmmRuntime
from backend.services.strategy_package.manifest import freeze_manifest
from backend.services.strategy_package.models import FittedPreprocessorAsset, StrategyPackageCanonicalPitBindingV2
from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
from backend.services.trading_core.errors import DataUnavailableError, PackageAssetInvalidError
from backend.tests.strategy_package.test_runtime_package_assets_batch2 import _ForbiddenConn, _frozen_manifest
from scripts.strategy_package_live_inference import _atomic_json
from backend.services.simulation_runtime.localsim_selection_probe import _disk_bytes


DAY = date(2026, 1, 5)


@pytest.mark.parametrize("requested_date_matches", [True, False])
@pytest.mark.parametrize("batch_enabled", [True, False])
def test_frozen_seed_ensemble_distinguishes_decision_date_from_cutoff(monkeypatch, requested_date_matches, batch_enabled):
    from backend.services.strategy_package import multi_alpha_live
    from backend.services.strategy_package.live_inference import LiveInferenceResult
    from backend.tests.strategy_package.test_multi_alpha_live_selection import _calendar_context

    decision = date(2026, 1, 5)
    cutoff = date(2025, 12, 31)
    seeds = ("seed-1", "seed-2")
    leg = SimpleNamespace(leg_id="LSTM", seed_run_ids=seeds,
                          model_asset=SimpleNamespace(model_id="frozen"), parent_package_id="parent")
    monkeypatch.setattr(multi_alpha_live, "_seed_leg_slices", lambda _: [
        SimpleNamespace(seed_run_ids=(seed,), model_asset=SimpleNamespace(sha256=digit * 64))
        for seed, digit in zip(seeds, ("a", "b"), strict=True)
    ])

    def live_result(seed):
        return LiveInferenceResult(scores=[{"symbol": "000001.SZ", "score": float(seeds.index(seed) * 2 + 1)}],
            metadata={}, universe_count=4910, input_context={
            "requested_trade_date": str(decision if requested_date_matches else cutoff),
            "effective_trade_date": str(cutoff), "score_trade_date": str(cutoff),
            "pit_mode": "canonical_v2_rolling_runtime", "universe_input_hash": "a" * 64,
            **_calendar_context(trade_date=cutoff, window_start_date="2025-01-02", required_window=120),
        })

    def merge_seed_result(*, result, leg_slice, **_):
        seed = leg_slice.seed_run_ids[0]
        frame = multi_alpha_live.pd.DataFrame({"trade_date": [str(cutoff)], "instrument": ["000001.SZ"],
                                              "score": [result.scores[0]["score"]]})
        return multi_alpha_live.ParentLegLiveInferenceResult(
            seed_frames={seed: frame}, live_result=result, source=None, prepared=None,
        )

    def serial(**kwargs):
        assert not batch_enabled
        return merge_seed_result(result=live_result(kwargs["leg_slice"].seed_run_ids[0]), **kwargs)

    def batch(*, workspaces, trade_date, cutoff_date):
        assert batch_enabled and workspaces == {seed: seed for seed in seeds}
        assert trade_date == decision and cutoff_date == cutoff
        return {seed: live_result(seed) for seed in seeds}

    provider = SimpleNamespace(
        live_inference_provider=SimpleNamespace(can_batch_seeds=batch_enabled, run_seed_batch=batch),
        _prepare_seed_live_inference=lambda **kwargs: (None, kwargs["leg_slice"].seed_run_ids[0]),
        _seed_live_inference_result=merge_seed_result,
        _run_single_seed_live_inference=serial,
    )
    request = dict(manifest=SimpleNamespace(alpha_combination_policy=SimpleNamespace(method="frozen_weighted")),
                   leg_slice=leg, trade_date=decision, cutoff_date=cutoff, runtime_config={}, inference_backend="wsl")
    ensemble = multi_alpha_live.MultiAlphaLivePredictionProvider._run_parent_leg_live_inference
    if not requested_date_matches:
        with pytest.raises(DataUnavailableError, match="does not match the parent requested trade date"):
            ensemble(provider, **request)
        return
    result = ensemble(provider, **request)
    context = result.live_result.input_context["seed_input_context"]
    assert context["requested_trade_date"] == str(decision)
    assert context["effective_trade_date"] == context["score_trade_date"] == str(cutoff)
    assert result.live_result.scores == [{"symbol": "000001.SZ", "score": 2.0}]


def test_path_probe_timeout_is_retryable_and_does_not_expose_command(monkeypatch, tmp_path):
    from backend.services.simulation_runtime.localsim_selection_inference import probe_localsim_wsl_witness

    witness = tmp_path / "path-witness.txt"
    witness.write_text("owned-selection", encoding="utf-8")
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference._require_windows_x_root",
                        lambda value: Path(value).resolve())
    def timeout(*args, **_):
        raise subprocess.TimeoutExpired(["secret-command"], 20)

    monkeypatch.setattr(subprocess, "run", timeout)
    with pytest.raises(DataUnavailableError) as caught:
        probe_localsim_wsl_witness(distro="Ubuntu", witness=witness, run_id="owned-selection")
    assert caught.value.context["reason_code"] == "LOCALSIM_WSL_X_PATH_TIMEOUT"
    assert caught.value.context["failure_stage"] == "WSL_PATH_PROBE"
    assert "secret-command" not in str(caught.value)


def test_path_probe_checks_owned_windows_and_wsl_content(monkeypatch, tmp_path):
    from backend.services.simulation_runtime.localsim_selection_inference import probe_localsim_wsl_witness

    witness = tmp_path / "path-witness.txt"
    witness.write_text("owned-selection", encoding="utf-8")
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference._require_windows_x_root",
                        lambda value: Path(value).resolve())
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: calls.append(a) or SimpleNamespace(returncode=0, stdout="other"))
    with pytest.raises(DataUnavailableError):
        probe_localsim_wsl_witness(distro="Ubuntu", witness=witness, run_id="owned-selection")
    assert len(calls) == 1
    witness.write_text("wrong-owner", encoding="utf-8")
    with pytest.raises(DataUnavailableError):
        probe_localsim_wsl_witness(distro="Ubuntu", witness=witness, run_id="owned-selection")
    assert len(calls) == 1


def test_disk_accounting_does_not_count_hardlink_aliases_as_copies(tmp_path):
    import os
    payload = b"one-physical-input"
    source = tmp_path / "original.dat"
    source.write_bytes(payload)
    os.link(source, tmp_path / "alias.dat")
    assert _disk_bytes(tmp_path) == len(payload)


@pytest.mark.parametrize("package_id,sequence_length,factor_count", [("brand-new-lstm", 7, 2), ("another-new-tcn", 31, 1)])
def test_native_metadata_and_frozen_assets_are_consumed_in_place(tmp_path, package_id, sequence_length, factor_count):
    store = LocalPackageAssetStore(tmp_path / "formal-test-store")
    manifest = _frozen_manifest(store, model_code_files={"model.py": f"SEQUENCE_LENGTH = {sequence_length}\n".encode()})
    processor = store.put(b"fitted-training-processor", kind="preprocessor")
    model = manifest.model_asset.model_copy(update={"preprocessor_asset": FittedPreprocessorAsset(
        asset_ref=processor.uri, sha256=processor.sha256, size_bytes=processor.size_bytes)})
    evidence = {**manifest.source_evidence, "custom_params": {"sequence_length": sequence_length}}
    manifest = freeze_manifest(manifest.model_copy(update={"package_id": package_id, "factor_set": manifest.factor_set[:factor_count],
                                                         "model_asset": model, "source_evidence": evidence, "manifest_sha256": None}))
    scope = LocalSimInferenceScope("generic-native-run", tmp_path / "own-run", SelectionSignalDayV1(DAY, DAY, DAY), {})
    resolver = LocalSimReferencedAssetResolver(conn_factory=lambda: _ForbiddenConn(), asset_store=store, cache_root=scope.root / "assets")
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        source = resolver.load_source_for_strategy_package(manifest=manifest, package_id=package_id)
        workspace = resolver.prepare_workspace(package_id=package_id, manifest_sha256=manifest.manifest_sha256,
                                               source=source, path_converter=win_to_wsl_path)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert source.custom_params["sequence_length"] == sequence_length
    assert len(workspace.dynamic_factors) == factor_count
    assert (workspace.workspace_path / "model" / "model.py").read_text(encoding="utf-8") == f"SEQUENCE_LENGTH = {sequence_length}\n"
    node_manifest = json.loads(workspace.manifest_path.read_text(encoding="utf-8"))
    assert node_manifest["primary_assets"]["model_weight_relpath"] == win_to_wsl_path(str(workspace.model_params_path))
    assert workspace.model_params_path.is_relative_to(store.root)
    assert workspace.dataset_processor_path.is_relative_to(store.root)
    assert not list(scope.root.rglob("params.pkl")) and not list(scope.root.rglob("dataset"))
    assert "pit_identity" not in node_manifest


@pytest.mark.parametrize("with_panel", [False, True])
def test_native_multi_alpha_leg_preserves_model_order_and_frozen_observation_panel(tmp_path, with_panel):
    store = LocalPackageAssetStore(tmp_path / "formal-test-store")
    manifest = _frozen_manifest(store)
    model_factor, reference_factor = manifest.factor_set
    panel = {
        "schema_version": "qe_observation_panel_v2", "panel_id": "frozen-panel",
        "mode": "reference_factor_intersection", "reference_factor_names": ["factor_a", "factor_b"],
    } if with_panel else None
    scope = LocalSimInferenceScope("native-leg", tmp_path / "own-run", SelectionSignalDayV1(DAY, DAY, DAY), {})
    resolver = LocalSimReferencedAssetResolver(asset_store=store, cache_root=scope.root / "assets")
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        source = resolver.load_source_for_strategy_package_leg(
            manifest=manifest, package_id=manifest.package_id, leg_id="rolling-seed", model_asset=manifest.model_asset,
            factor_set=[model_factor], runtime_assets=None, observation_panel=panel,
            reference_factor_set=[model_factor, reference_factor] if with_panel else None,
        )
        workspace = resolver.prepare_workspace(package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256,
                                               source=source, path_converter=win_to_wsl_path)
        if with_panel:
            conflicting = model_factor.model_copy(update={"sha256": reference_factor.sha256})
            with pytest.raises(PackageAssetInvalidError, match="reference factor conflicts"):
                resolver.load_source_for_strategy_package_leg(
                    manifest=manifest, package_id=manifest.package_id, leg_id="rolling-seed",
                    model_asset=manifest.model_asset, factor_set=[model_factor], runtime_assets=None,
                    observation_panel=panel, reference_factor_set=[conflicting, reference_factor],
                )
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert source.factor_names == workspace.factor_order == ["factor_a"]
    assert workspace.model_params_path.is_relative_to(store.root)
    assert json.loads(workspace.manifest_path.read_text(encoding="utf-8")).get("observation_panel") == panel
    reference = workspace.factor_source_dir / "factor_b.py"
    assert reference.is_file() is with_panel
    assert ("factor_b.py" in workspace.factor_entry_path.read_text(encoding="utf-8")) is with_panel
    if with_panel:
        assert hashlib.sha256(reference.read_bytes()).hexdigest() == reference_factor.sha256


def test_day_scopes_materialize_distinct_small_workspaces(tmp_path):
    store = LocalPackageAssetStore(tmp_path / "formal-test-store")
    manifest = _frozen_manifest(store)
    resolver = LocalSimReferencedAssetResolver(asset_store=store, cache_root=tmp_path / "assets")
    roots = []
    for day in (DAY, DAY + timedelta(days=1)):
        scope = LocalSimInferenceScope(day.isoformat(), tmp_path / day.isoformat(), SelectionSignalDayV1(day, day, day), {})
        token = LOCALSIM_INFERENCE_SCOPE.set(scope)
        try:
            source = resolver.load_source_for_strategy_package(manifest=manifest, package_id=manifest.package_id)
            roots.append(source.asset_workspace_path)
        finally:
            LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert roots[0] != roots[1] and roots[0].parent.parent != roots[1].parent.parent


@pytest.mark.parametrize("with_runtime_lease", [False, True])
def test_training_binding_is_preserved_and_only_native_runtime_lease_binds_inference(tmp_path, with_runtime_lease):
    from backend.services.selection_center.canonical_pit_runtime import CANONICAL_PIT_POINTER_PROFILE_SCHEMA
    store = LocalPackageAssetStore(tmp_path / "formal-test-store")
    manifest = _frozen_manifest(store)
    binding = StrategyPackageCanonicalPitBindingV2(
        authority_id=CANONICAL_PIT_AUTHORITY_ID, rule_version=CANONICAL_PIT_RULE_VERSION,
        rule_parameters_digest=canonical_rule_parameters_digest(), release_id="new-release-not-an-inference-plan",
        release_cutoff=DAY, frozen_snapshot_digest="a" * 64, release_manifest_digest="b" * 64,
        qualification_method="REVALIDATED", qualification_evidence_digest="c" * 64)
    # Address-only test: upstream package validation owns v2 qualification.
    manifest = manifest.model_copy(update={"canonical_pit_binding": binding, "manifest_version": "alpha_core_v2"})
    lease = {"schema_version": "selection_canonical_pit_runtime_lease_v1", "authority_id": CANONICAL_PIT_AUTHORITY_ID,
             "authority_status": "ACTIVE_CANONICAL", "universe_key": CANONICAL_PIT_UNIVERSE_KEY,
             "rule_version": CANONICAL_PIT_RULE_VERSION, "rule_parameters_digest": canonical_rule_parameters_digest(),
             "activation_generation": 7, "activation_envelope_digest": "d" * 64, "expected_source_commit": "source-release",
             "state_source_digest": "e" * 64, "coverage_start": "2020-01-01", "coverage_end": "2026-10-14"}
    scope = LocalSimInferenceScope("native-pit-run", tmp_path / "own-run", SelectionSignalDayV1(DAY, DAY, DAY), {})
    resolver = LocalSimReferencedAssetResolver(asset_store=store, cache_root=scope.root / "assets")
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        source = resolver.load_source_for_strategy_package(manifest=manifest, package_id=manifest.package_id)
        workspace = resolver.prepare_workspace(package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256,
                                               source=source, path_converter=win_to_wsl_path,
                                               runtime_config={"canonical_pit_authority": lease, "canonical_pit_authority_profile": {
                                                   "schema_version": CANONICAL_PIT_POINTER_PROFILE_SCHEMA,
                                                   "authority_id": CANONICAL_PIT_AUTHORITY_ID,
                                               }} if with_runtime_lease else {})
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    actual = json.loads(workspace.manifest_path.read_text(encoding="utf-8"))
    assert actual["native_package_identity"]["canonical_pit_binding"] == binding.model_dump(mode="json")
    if with_runtime_lease:
        assert actual["pit_identity"]["mode"] == "canonical_v2_rolling_runtime"
        assert actual["pit_identity"]["activation_generation"] == 7
        assert actual["pit_identity"]["universe_key"] == CANONICAL_PIT_UNIVERSE_KEY
    else:
        assert "pit_identity" not in actual  # No invented frozen inference population.


def _prepare_canonical_workspace(tmp_path, *, clocks=None, alter=None):
    from backend.tests.simulation_runtime.test_localsim_native_context import _bundle, _canonical_profile, _canonical_resolver

    _repo, _native_manifest, _profile, _account, _scope, release, _binding = _bundle(
        _canonical_profile(), pit_authority_resolver=_canonical_resolver(),
    )
    config = dict(release.release_config_json["metadata"]["selection_runtime_config"])
    if alter is not None:
        alter(config)
    store = LocalPackageAssetStore(tmp_path / "formal-test-store")
    manifest = _frozen_manifest(store)
    scope = LocalSimInferenceScope("canonical-replay-day", tmp_path / "own-run", clocks or SelectionSignalDayV1(DAY, DAY, DAY), {})
    resolver = LocalSimReferencedAssetResolver(asset_store=store, cache_root=scope.root / "assets")
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        source = resolver.load_source_for_strategy_package(manifest=manifest, package_id=manifest.package_id)
        workspace = resolver.prepare_workspace(
            package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256,
            source=source, path_converter=win_to_wsl_path, runtime_config=config,
        )
        return json.loads(workspace.manifest_path.read_text(encoding="utf-8"))
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


@pytest.mark.parametrize("day,cutoff", [(date(2026, 1, 5), date(2025, 12, 31)), (date(2026, 7, 13), date(2026, 7, 10))])
def test_frozen_release_reaches_real_retrospective_pit_boundary(tmp_path, day, cutoff):
    from backend.services.canonical_pit_inference_boundary import InferencePitMode, resolve_inference_pit_identity

    payload = _prepare_canonical_workspace(tmp_path, clocks=SelectionSignalDayV1(day, cutoff, day))
    identity = resolve_inference_pit_identity(
        payload["pit_identity"], manifest=payload, version_tag="localsim", allow_active_canonical_pointer=False,
    )
    assert identity.mode is InferencePitMode.ROLLING_RUNTIME
    assert identity.binding.activation_generation == 1
    assert identity.binding.universe_key == CANONICAL_PIT_UNIVERSE_KEY
    assert identity.universe_codes == ()  # Bind each historical day's population natively, never today's member list.


def test_canonical_workspace_rejects_missing_lease_before_node_start(tmp_path):
    from backend.services.selection_center.canonical_pit_runtime import CanonicalPitRuntimeError

    with pytest.raises(CanonicalPitRuntimeError, match="lease is required"):
        _prepare_canonical_workspace(tmp_path, alter=lambda config: config.pop("canonical_pit_authority"))


@pytest.mark.parametrize("clocks", [
    SelectionSignalDayV1(DAY, date(2018, 7, 31), DAY),
    SelectionSignalDayV1(date(2026, 10, 19), date(2026, 10, 16), date(2026, 10, 20)),
])
def test_canonical_workspace_checks_all_historical_clocks(tmp_path, clocks):
    from backend.services.selection_center.canonical_pit_runtime import CanonicalPitRuntimeError

    with pytest.raises(CanonicalPitRuntimeError, match="cover"):
        _prepare_canonical_workspace(tmp_path, clocks=clocks)


def test_conflicting_explicit_inference_identity_is_not_silently_overwritten(tmp_path):
    def alter(config):
        config["selection_artifact_config"]["pit_identity"] = {
            "mode": "canonical_v2_rolling_runtime", **config["canonical_pit_authority"], "activation_generation": 2,
        }
    with pytest.raises(ValueError, match="differs from its frozen PIT lease"):
        _prepare_canonical_workspace(tmp_path, alter=alter)


def _mock_owned_node(monkeypatch, scope, *, foreign=False, failure=False, transform=None):
    commands = []

    def run(arguments, **_kwargs):
        if arguments[-2] == "cat":
            return SimpleNamespace(returncode=0, stdout=scope.run_id, stderr="")
        commands.append(arguments[-1])
        root = next((scope.root / "node").iterdir())
        output = root / "batch_dates" / DAY.isoformat() / "scores.json"
        payload = {"ok": True, "scores": [{"symbol": "000001.SZ", "score": 1.0}], "universe_count": 2,
                              "input_context": {"universe_input_hash": "c" * 64}, "source_read_receipts": [],
                              "metadata": {"consumer_scope": "ADVISORY" if foreign else "LOCALSIM", "run_id": scope.run_id,
                                           "clocks": scope.clocks.to_dict(), "binding": "b" * 64,
                                           "universe_members": ["000001.SZ", "600000.SH"]}}
        if transform is not None:
            transform(payload)
        _atomic_json(output, payload)
        item = {"output_path": win_to_wsl_path(str(output)), "sha256": hashlib.sha256(output.read_bytes()).hexdigest()}
        _atomic_json(root / "batch.json", {"consumer_scope": "LOCALSIM", "run_id": scope.run_id, "binding": "b" * 64,
                                          "status": "FAILED" if failure else "COMPLETE", "ok": not failure, "results": [item],
                                          "reason_code": "TEST_NODE_FAILURE", "failed_stage": "raw_inference"})
        return SimpleNamespace(returncode=1 if failure else 0, stdout="bounded native output", stderr="")

    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference.subprocess.run", run)
    return commands


def _provider(tmp_path, monkeypatch):
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference._require_windows_x_root",
                        lambda value: Path(value).resolve())
    scope = LocalSimInferenceScope("own-run", tmp_path / "own-run", SelectionSignalDayV1(DAY, DAY-timedelta(days=1), DAY), {})
    scope.root.mkdir()
    workspace = SimpleNamespace(workspace_path=scope.root / "workspaces" / "native",
                                manifest_path=scope.root / "workspaces" / "native" / "manifest.json")
    _atomic_json(workspace.manifest_path, {})
    provider = LocalSimSharedInferenceProvider(repo_root=tmp_path)
    monkeypatch.setattr(provider, "_build_env_exports", lambda **_: "")
    return scope, workspace, provider


def test_default_provider_exports_its_current_run_without_shared_mutation(tmp_path, monkeypatch):
    # Address validation is exercised by the real WSL probe; make the unit
    # contract portable when the test runner has no Windows X mount.
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference.windows_x_root",
                        lambda value: Path(value).resolve())
    provider = LocalSimSharedInferenceProvider(repo_root=tmp_path)
    before = os.environ.get("AISTOCK_STRATEGY_PACKAGE_RUNTIME_ROOTS")
    observed = []
    for run_id in ("first-run", "second-run"):
        scope = LocalSimInferenceScope(run_id, tmp_path / run_id, SelectionSignalDayV1(DAY, DAY, DAY), {})
        token = LOCALSIM_INFERENCE_SCOPE.set(scope)
        try:
            exports = provider._build_env_exports(historical_read_only=True)
        finally:
            LOCALSIM_INFERENCE_SCOPE.reset(token)
        values = dict(token.split("=", 1) for token in shlex.split(exports) if "=" in token)
        assert values["AISTOCK_STRATEGY_PACKAGE_RUNTIME_ROOTS"] == win_to_wsl_path(str(scope.root.resolve()))
        assert values["PGOPTIONS"] == "-c default_transaction_read_only=on"
        observed.append(values["AISTOCK_STRATEGY_PACKAGE_RUNTIME_ROOTS"])
    assert observed[0] != observed[1]
    assert provider.safe_artifact_roots == ()
    assert os.environ.get("AISTOCK_STRATEGY_PACKAGE_RUNTIME_ROOTS") == before


def test_default_provider_rejects_foreign_workspace_before_node_launch(tmp_path, monkeypatch):
    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    workspace.workspace_path = tmp_path / "other-run" / "workspace"
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference.subprocess.run",
                        lambda *_args, **_kwargs: pytest.fail("foreign workspace launched inference"))
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        with pytest.raises(ValueError, match="belong to its own run"):
            provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_shared_cli_receives_owned_scope_day_and_readonly_boundary(tmp_path, monkeypatch):
    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    commands = _mock_owned_node(monkeypatch, scope)
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        result = provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert result.universe_count == 2 and len(result.scores) == 1
    tokens = shlex.split(commands[0])
    assert tokens[tokens.index("--consumer-scope") + 1] == "LOCALSIM"
    assert tokens[tokens.index("--run-id") + 1] == "own-run"
    assert "--historical-read-only" in commands[0] and "default_transaction_read_only=on" in commands[0]
    assert scope.source_universes[0]["members"] == ["000001.SZ", "600000.SH"]
    assert scope.completed_prefix[0]["stage"] == "shared_raw_inference"


@pytest.mark.parametrize("corruption", [None, "receipt_order", "workspace"])
def test_historical_seed_batch_uses_one_node_and_requires_ordered_seed_receipts(tmp_path, monkeypatch, corruption):
    from backend.services.advisory_historical_range import input_source_plan as source_plans
    from backend.services.simulation_runtime import localsim_selection_inference as inference
    from backend.services.simulation_runtime import localsim_input_source_plan

    scope, _, provider = _provider(tmp_path, monkeypatch)
    scope.source_plan = {"run_id": "frozen-plan", "plan_hash": "a" * 64}
    monkeypatch.setattr(source_plans, "resolve_prediction_source", lambda *args: {"source": "DATABASE"})
    seeds = ("seed-1", "seed-2")
    workspaces = {}
    for seed in seeds:
        path = scope.root / "workspaces" / seed
        workspaces[seed] = SimpleNamespace(workspace_path=path, manifest_path=path / "manifest.json",
            factor_order=["a"], model_params_path=path / "model.bin", dataset_processor_path=path / "processor.pkl")
        _atomic_json(path / "manifest.json", {"canonical_pit_runtime_lease": {}, "pit_identity": {}})

    calls = []

    def run(arguments, **_):
        calls.append(arguments)
        node = next((scope.root / "node").iterdir())
        requests = json.loads((node / "plan.json").read_text(encoding="utf-8"))
        assert requests == [{**scope.clocks.to_dict(), "request_id": seed,
            "runtime_workspace": win_to_wsl_path(str(workspaces[seed].workspace_path))} for seed in seeds]
        results = []
        for i, seed in enumerate(seeds, start=1):
            output = node / "batch_dates" / str(DAY) / hashlib.sha256(seed.encode()).hexdigest() / "scores.json"
            workspace = workspaces[seeds[1] if corruption == "workspace" and i == 1 else seed]
            _atomic_json(output, {"ok": True, "scores": [{"symbol": "000001.SZ", "score": i}], "universe_count": 1,
                "input_context": {"universe_input_hash": "c" * 64}, "source_read_receipts": [],
                "metadata": {"consumer_scope": "LOCALSIM", "run_id": "frozen-plan", "binding": "b" * 64,
                             "clocks": scope.clocks.to_dict(), "request_id": seed,
                             "runtime_workspace": win_to_wsl_path(str(workspace.workspace_path))}})
            results.append({"output_path": win_to_wsl_path(str(output)), "request_id": seed,
                            "sha256": hashlib.sha256(output.read_bytes()).hexdigest()})
        _atomic_json(node / "batch.json", {"consumer_scope": "LOCALSIM", "run_id": "frozen-plan", "binding": "b" * 64,
            "status": "COMPLETE", "ok": True, "results": results[::-1] if corruption == "receipt_order" else results})
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(inference, "probe_localsim_wsl_witness", lambda **_: None)
    monkeypatch.setattr(inference.subprocess, "run", run)
    monkeypatch.setattr(inference, "_require_native_pit_receipt", lambda *_, **__: None)
    monkeypatch.setattr(localsim_input_source_plan, "validate_payload", lambda _plan, _clocks, payload:
                        {"request_id": payload["metadata"]["request_id"], "route": {"file_binding_hash": None}})
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        assert provider.can_batch_seeds
        assert not LocalSimSharedInferenceProvider(performance_reference=True, repo_root=tmp_path).can_batch_seeds
        if corruption:
            error = "path/content identity mismatch" if corruption == "receipt_order" else "different seed workspace"
            with pytest.raises(ValueError, match=error):
                provider.run_seed_batch(workspaces=workspaces, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
            assert scope.source_plan_inputs == []
        else:
            results = provider.run_seed_batch(workspaces=workspaces, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
            assert [results[seed].scores[0]["score"] for seed in seeds] == [1, 2]
            assert [row["request_id"] for row in scope.completed_prefix] == list(seeds)
            assert [row["source_plan_receipt"]["request_id"] for row in scope.source_plan_inputs] == list(seeds)
        assert len(calls) == 1
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


@pytest.mark.parametrize("case", ["reuse", "tampered_index", "changed_source", "new_release",
                                  "failed_following_day", "unavailable_following_input", "database", "explicit_pit",
                                  "database_reuse", "database_revision_change", "execution_cutover"])
def test_file_replay_prefetch_validates_each_day_and_reuses_its_own_completed_node(tmp_path, monkeypatch, case):
    from backend.services.advisory_historical_range import input_source_plan as source_plans
    from backend.services.selection_center.canonical_pit_runtime import SelectionPitRuntimeLease
    from backend.services.simulation_runtime import localsim_input_source_plan, localsim_selection_inference as inference
    from backend.tests.simulation_runtime.test_localsim_native_context import _canonical_resolver

    _, _, provider = _provider(tmp_path, monkeypatch)
    following = DAY + timedelta(days=1)
    clocks = [SelectionSignalDayV1(DAY, DAY-timedelta(days=5), DAY), SelectionSignalDayV1(following, DAY, following)]
    plan = {"run_id": "sealed-plan", "plan_hash": "a" * 64, "days": [c.to_dict() for c in clocks]}
    database = case in {"database_reuse", "database_revision_change"}
    pin = None if database else "d" * 64
    checked_components = []

    def verify_file(name):
        checked_components.append(name)
        if case == "changed_source":
            raise ValueError("frozen component changed")

    dataset = None if database else SimpleNamespace(identity=pin, root=tmp_path, assert_unchanged=lambda: None,
                              binding={"files": {"daily_pv": {}}}, file=verify_file, close=lambda: None)
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_file_inputs.current_file_dataset",
                        lambda: None if case == "execution_cutover" and inference.own_scope().clocks.decision_date == following else dataset)
    if case == "execution_cutover":
        from backend.data_service import frozen_dataset
        plan["file_source"] = {"binding": dataset.binding}
        monkeypatch.setattr(frozen_dataset, "FrozenDataset", lambda *_args, **_kw: dataset)
    monkeypatch.setattr(provider, "_database_block_revision", lambda scope:
                        "new-revision" if case == "database_revision_change" and scope.clocks.decision_date == following
                        else "original-revision")
    lease = SelectionPitRuntimeLease.from_binding(_canonical_resolver().binding).as_dict()
    lease["coverage_start"] = "2025-01-01"
    lease["coverage_end"] = "2026-10-30"
    weight = tmp_path / "fixed-model.bin"
    weight.write_bytes(b"weight")

    def scope_and_workspace(c):
        owner = "replacement-release" if case == "new_release" and c.decision_date == following else "owned-release"
        scope = LocalSimInferenceScope(c.decision_date.isoformat(), tmp_path / str(c.decision_date) / "run", c, {},
                                       source_plan=plan, file_prefetch_owner=owner,
                                       prediction_block_days=(DAY, following) if database else ())
        path = scope.root / "workspaces" / "native-seed"
        path.mkdir(parents=True)
        workspace = SimpleNamespace(workspace_path=path, manifest_path=path / "manifest.json",
            factor_order_path=path / "factor_order.json", factor_entry_path=path / "entry.py",
            factor_order=["a"], model_params_path=weight, dataset_processor_path=None)
        _atomic_json(workspace.factor_order_path, {"factor_order": ["a"]})
        workspace.factor_entry_path.write_text(f"x = {win_to_wsl_path(str(path))!r}", encoding="utf-8")
        _atomic_json(workspace.manifest_path, {
            "pit_identity": {"universe_as_of": str(c.data_cutoff)},
            "canonical_pit_runtime_lease": lease,
            "prefetch_uses_plan_pit": case != "explicit_pit",
        })
        return scope, workspace

    monkeypatch.setattr(source_plans, "resolve_day_source", lambda _plan, c: {
        "source": "DATABASE" if database or (case in {"database", "execution_cutover"} and c.decision_date == following) else "DATASET_FILES",
        "file_binding_hash": pin, "pit_policy": {"authority": "frozen"},
        "runtime_pit_identity": {"universe_as_of": str(c.data_cutoff)} if database else None,
        **({"prediction_input": {"source": "DATASET_FILES", "file_binding_hash": pin}}
           if case == "execution_cutover" and c.decision_date == following else {}),
    })
    monkeypatch.setattr(source_plans, "create_input_session",
                        lambda _plan, c, **_: SimpleNamespace(clocks=c, close=lambda: None))
    def daily_pit(session, **_):
        if case == "unavailable_following_input":
            raise source_plans.SourcePlanError("FUTURE_SOURCE_UNAVAILABLE")
        return {"universe_as_of": str(session.clocks.data_cutoff)}

    monkeypatch.setattr(source_plans, "session_pit_identity", daily_pit)
    monkeypatch.setattr(localsim_input_source_plan, "validate_payload", lambda _plan, c, payload:
                        {"cutoff": str(c.data_cutoff), "source": payload["input_context"]["frozen_file_binding_hash"],
                         "route": {"file_binding_hash": payload["input_context"]["frozen_file_binding_hash"]}})

    def check_day_pit(payload, _lease, c, *, file_binding_hash, planned_identity):
        assert file_binding_hash == pin
        assert planned_identity == {"universe_as_of": str(c.data_cutoff)}
        assert payload["input_context"]["pit_identity"] == planned_identity

    monkeypatch.setattr(inference, "_require_native_pit_receipt", check_day_pit)
    monkeypatch.setattr(inference, "probe_localsim_wsl_witness", lambda **_: None)
    calls = []

    def run(_arguments, **_):
        scope = inference.own_scope()
        node = next((scope.root / "node").iterdir())
        requests = json.loads((node / "plan.json").read_bytes())
        calls.append((node, requests))
        producer = next((scope.root / "workspaces").iterdir())
        results = []
        fail = case == "failed_following_day" and len(requests) == 2
        for req in requests[:1] if fail else requests:
            c = next(c for c in clocks if str(c.decision_date) == req["decision_date"])
            path = node / "batch_dates" / str(c.decision_date) / "scores.json"
            _atomic_json(path, {"ok": True, "scores": [{"symbol": "000001.SZ", "score": c.decision_date.day}],
                "universe_count": 1, "source_read_receipts": [],
                "input_context": {"pit_identity": req.get("pit_identity", {"universe_as_of": str(c.data_cutoff)}),
                                  "frozen_file_binding_hash": pin, "universe_input_hash": "c" * 64},
                "metadata": {"consumer_scope": "LOCALSIM", "run_id": plan["run_id"], "binding": "b" * 64,
                             "runtime_workspace": win_to_wsl_path(str(producer)), "clocks": c.to_dict()}})
            results.append({"trade_date": str(c.decision_date), "output_path": win_to_wsl_path(str(path)),
                            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        _atomic_json(node / "batch.json", {"consumer_scope": "LOCALSIM", "run_id": plan["run_id"], "binding": "b" * 64,
            "status": "FAILED" if fail else "COMPLETE", "ok": not fail, "results": results,
            **({"failed_clocks": clocks[1].to_dict(), "failed_stage": "raw_inference", "reason_code": "bad_future_input"}
               if fail else {})})
        return SimpleNamespace(returncode=int(fail), stdout="", stderr="")

    monkeypatch.setattr(inference.subprocess, "run", run)
    scopes = [scope_and_workspace(c) for c in clocks]
    first, workspace = scopes[0]
    token = LOCALSIM_INFERENCE_SCOPE.set(first)
    try:
        result = provider.run(workspace=workspace, trade_date=DAY, cutoff_date=first.clocks.data_cutoff)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert result.scores[0]["score"] == DAY.day
    assert len(first.source_plan_inputs) == 1
    if case in {"database", "explicit_pit"}:
        assert len(calls[0][1]) == 1
        return
    if case == "unavailable_following_input":
        assert len(calls[0][1]) == 1
        assert result.metadata["prefetch_following_failure"]["reason_code"] == "FUTURE_SOURCE_UNAVAILABLE"
        assert not provider._prefetched_days
        return
    assert len(calls[0][1]) == 2
    assert calls[0][1][1]["pit_identity"] == {"universe_as_of": str(DAY)}
    if case == "failed_following_day":
        assert result.metadata["prefetch_following_failure"]["reason_code"] == "bad_future_input"
    if case == "tampered_index":
        with (calls[0][0] / "batch.json").open("ab") as handle:
            handle.write(b" ")

    second, workspace = scopes[1]
    token = LOCALSIM_INFERENCE_SCOPE.set(second)
    try:
        if case == "database_revision_change":
            with pytest.raises(DataUnavailableError, match="revisions changed"):
                provider.run(workspace=workspace, trade_date=following, cutoff_date=DAY)
            assert second.source_plan_inputs == [] and len(calls) == 1
        elif case in {"tampered_index", "changed_source"}:
            expected_error = "index content changed" if case == "tampered_index" else "frozen component changed"
            with pytest.raises(ValueError, match=expected_error):
                provider.run(workspace=workspace, trade_date=following, cutoff_date=DAY)
            assert second.source_plan_inputs == [] and len(calls) == 1
        else:
            result = provider.run(workspace=workspace, trade_date=following, cutoff_date=DAY)
            assert result.scores[0]["score"] == following.day
            assert len(second.source_plan_inputs) == 1
            assert (result.metadata.get("inference_file_prefetch_hit") is True) == (case in {"reuse", "execution_cutover"})
            assert (result.metadata.get("inference_database_prefetch_hit") is True) == (case == "database_reuse")
            assert len(calls) == (1 if case in {"reuse", "database_reuse", "execution_cutover"} else 2)
        assert checked_components == (["daily_pv"] if case in {"reuse", "tampered_index", "changed_source", "execution_cutover"} else [])
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def _canonical_node_payload(payload, scope, lease, file_binding_hash=None):
    from backend.services.canonical_pit_inference_boundary import resolve_inference_pit_identity
    from backend.services.simulation_runtime.models import canonical_json_sha256

    # Actual CLI contract: PIT identity belongs to the engine input receipt,
    # and is deliberately absent from its skinny metadata projection.
    identity = resolve_inference_pit_identity(
        {"mode": "canonical_v2_rolling_runtime", **lease}, version_tag="localsim",
        allow_active_canonical_pointer=False,
    ).as_dict()
    context = payload["input_context"]
    context.update(pit_mode=identity["mode"], pit_identity=identity)
    payload["source_read_receipts"] = [{
        "source_role": "pit_universe", "dataset_id": "market.stock_universe_pit:" + identity["universe_key"],
        "partition_ref": scope.clocks.data_cutoff.isoformat(),
        "query_template_id": "StockUniversePitService.get_eligible_codes", "query_template_version": "canonical_pit_v2",
        "parameter_hash": canonical_json_sha256({"trade_date": scope.clocks.data_cutoff.isoformat(), "ensure": False,
                                                 "pit_identity": identity}),
        "row_count": payload["universe_count"], "content_hash": context["universe_input_hash"],
        "first_observed_at": "2026-10-20T04:27:48+00:00", "admissibility": "RETROSPECTIVE_DB_CONTENT_HASH",
    }]
    if file_binding_hash is not None:
        context["frozen_file_binding_hash"] = file_binding_hash
        receipt = payload["source_read_receipts"][0]
        receipt.update(dataset_id="dataset_files.day_selection_universe",
                       query_template_id="FrozenDataset.day_selection_universe",
                       query_template_version="frozen_market_dataset_files_v1",
                       parameter_hash=canonical_json_sha256({"native_parameters": receipt["parameter_hash"],
                                                            "file_binding_hash": file_binding_hash}),
                       admissibility="RETROSPECTIVE_FILE_CONTENT_HASH")


def _mock_canonical_file_input(tmp_path, monkeypatch, frozen_files):
    if not frozen_files:
        return None
    identity = "f" * 64
    dataset = SimpleNamespace(identity=identity, binding={"binding_hash": identity}, root=tmp_path / "frozen-input")
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_file_inputs.current_file_dataset", lambda: dataset)
    return identity


@pytest.mark.parametrize("frozen_files", [False, True])
def test_canonical_provider_consumes_authoritative_input_receipt_not_metadata(tmp_path, monkeypatch, frozen_files):
    from backend.services.selection_center.canonical_pit_runtime import SelectionPitRuntimeLease
    from backend.tests.simulation_runtime.test_localsim_native_context import _canonical_resolver

    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    lease = SelectionPitRuntimeLease.from_binding(_canonical_resolver().binding).as_dict()
    _atomic_json(workspace.manifest_path, {"canonical_pit_runtime_lease": lease})
    file_hash = _mock_canonical_file_input(tmp_path, monkeypatch, frozen_files)
    commands = _mock_owned_node(monkeypatch, scope, transform=lambda payload: _canonical_node_payload(payload, scope, lease, file_hash))
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        result = provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
    assert "pit_identity" not in result.metadata
    assert result.input_context["pit_identity"]["activation_generation"] == lease["activation_generation"]
    assert result.source_read_receipts[0]["row_count"] == result.universe_count
    assert scope.completed_prefix[0]["stage"] == "shared_raw_inference"
    assert ("--dataset-binding" in commands[0]) == frozen_files


@pytest.mark.parametrize("frozen_files", [False, True])
@pytest.mark.parametrize("corruption", [
    "missing_identity", "generation", "pit_mode", "missing_receipt", "duplicate_receipt",
    "receipt_dataset", "receipt_day", "receipt_parameters", "receipt_population", "receipt_count",
    "source_format", "unexpected_file_identity",
])
def test_canonical_provider_rejects_detached_or_conflicting_pit_receipt(tmp_path, monkeypatch, corruption, frozen_files):
    from copy import deepcopy
    from backend.services.selection_center.canonical_pit_runtime import SelectionPitRuntimeLease
    from backend.tests.simulation_runtime.test_localsim_native_context import _canonical_resolver

    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    lease = SelectionPitRuntimeLease.from_binding(_canonical_resolver().binding).as_dict()
    _atomic_json(workspace.manifest_path, {"canonical_pit_runtime_lease": lease})
    file_hash = _mock_canonical_file_input(tmp_path, monkeypatch, frozen_files)

    def transform(payload):
        _canonical_node_payload(payload, scope, lease, file_hash)
        # A matching non-authoritative metadata field must never rescue a
        # missing or wrong authoritative receipt.
        payload["metadata"]["pit_identity"] = deepcopy(payload["input_context"]["pit_identity"])
        if corruption == "missing_identity":
            payload["input_context"].pop("pit_identity")
        elif corruption == "generation":
            payload["input_context"]["pit_identity"]["activation_generation"] += 1
        elif corruption == "pit_mode":
            payload["input_context"]["pit_mode"] = "legacy_reproduction_only"
        elif corruption == "missing_receipt":
            payload["source_read_receipts"] = []
        elif corruption == "duplicate_receipt":
            payload["source_read_receipts"] *= 2
        elif corruption == "source_format":
            payload["source_read_receipts"][0]["dataset_id"] = (
                "market.stock_universe_pit:" + lease["universe_key"] if frozen_files else "dataset_files.day_selection_universe")
        elif corruption == "unexpected_file_identity":
            payload["input_context"]["frozen_file_binding_hash"] = "0" * 64
        else:
            field, wrong = {
                "receipt_dataset": ("dataset_id", "market.stock_universe_pit:legacy"),
                "receipt_day": ("partition_ref", DAY.isoformat()),
                "receipt_parameters": ("parameter_hash", "0" * 64),
                "receipt_population": ("content_hash", "0" * 64),
                "receipt_count": ("row_count", 3),
            }[corruption]
            payload["source_read_receipts"][0][field] = wrong

    _mock_owned_node(monkeypatch, scope, transform=transform)
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        with pytest.raises(ValueError):
            provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
        assert scope.source_universes == [] and scope.completed_prefix == []
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


@pytest.mark.parametrize("foreign,failure", [(True, False), (False, True)])
def test_foreign_or_failed_node_is_never_accepted(tmp_path, monkeypatch, foreign, failure):
    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    _mock_owned_node(monkeypatch, scope, foreign=foreign, failure=failure)
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        with pytest.raises((ValueError, DataUnavailableError)) as error:
            provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
        if failure:
            assert error.value.context["failed_stage"] == "raw_inference"
            assert len(error.value.context["completed_prefix"]) == 1
        assert scope.source_universes == []
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_timeout_cannot_expose_credential_bearing_command(tmp_path, monkeypatch):
    scope, workspace, provider = _provider(tmp_path, monkeypatch)

    def timeout(arguments, **_kwargs):
        if arguments[-2] == "cat":
            return SimpleNamespace(returncode=0, stdout=scope.run_id, stderr="")
        raise subprocess.TimeoutExpired("TDX_DB_PASSWORD=secret-test-value", 2)

    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference.subprocess.run", timeout)
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        with pytest.raises(DataUnavailableError) as error:
            provider.run(workspace=workspace, trade_date=DAY, cutoff_date=scope.clocks.data_cutoff)
        assert error.value.context["reason_code"] == "LOCALSIM_NODE_TIMEOUT"
        assert "secret-test-value" not in str(error.value)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_hmm_preserves_native_decision_label_and_cannot_generate(monkeypatch, tmp_path):
    scope = LocalSimInferenceScope("hmm-clock-run", tmp_path, SelectionSignalDayV1(DAY, DAY-timedelta(days=1), DAY), {})
    monkeypatch.setattr(SectorHMMRuntime, "adjust_candidates_with_receipt", lambda _self, **kwargs: kwargs)
    monkeypatch.setattr(SectorHMMRuntime, "_load_coefficients", lambda _self, **kwargs: kwargs)
    runtime = LocalSimReadOnlyHmmRuntime(snapshot_provider=object())
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        assert runtime.adjust_candidates_with_receipt(trade_date=DAY)["trade_date"] == DAY
        assert runtime._load_coefficients(allow_generate=True)["allow_generate"] is False
        with pytest.raises(ValueError, match="signal clocks"):
            runtime.adjust_candidates_with_receipt(trade_date=scope.clocks.data_cutoff)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)


def test_scope_clock_conflict_fails_before_node_launch(tmp_path, monkeypatch):
    scope, workspace, provider = _provider(tmp_path, monkeypatch)
    scope = replace(scope, clocks_bound=True)
    monkeypatch.setattr("backend.services.simulation_runtime.localsim_selection_inference.subprocess.run",
                        lambda *_args, **_kwargs: pytest.fail("mismatched day launched inference"))
    token = LOCALSIM_INFERENCE_SCOPE.set(scope)
    try:
        with pytest.raises(ValueError, match="different C/D/T"):
            provider.run(workspace=workspace, trade_date=DAY, cutoff_date=DAY)
    finally:
        LOCALSIM_INFERENCE_SCOPE.reset(token)
