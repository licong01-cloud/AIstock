from __future__ import annotations

import hashlib
import json
from datetime import date
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.services.dataset_release.contracts import Component, ComponentAction
from backend.services.dataset_release.cas_store import CASRef
from backend.services.dataset_release.canonical import canonical_json_bytes
import backend.services.dataset_release.monthly_build_bridge as bridge_module
from backend.services.dataset_release.monthly_build_bridge import (
    MonthlyBuildBridgeError,
    _predecessor_baseline,
    _physical_action_plan,
    _reconcile_action_plan,
    _resolve_ref,
)
from backend.services.dataset_release.decision import ActionPlan, ComponentPlan
from backend.services.dataset_release.monthly_incremental_baseline import (
    MONTHLY_INCREMENTAL_BASELINE_PATH,
    build_monthly_incremental_baseline,
)
from backend.services.dataset_release.monthly_unified import COMPONENTS
from backend.services.dataset_release.resolution_processor import (
    MonthlyResolutionProcessor,
    monthly_build_fingerprints,
)


def _actions(value: str = "COMPONENT_REBUILD") -> dict[str, str]:
    return {component: value for component in COMPONENTS}


def test_bridge_maps_eight_monthly_components_to_four_physical_rebuilds() -> None:
    plan = _physical_action_plan(_actions())

    assert {item.component for item in plan.actions} == set(Component)
    assert {item.action for item in plan.actions} == {ComponentAction.FULL_REBUILD}
    assert len(plan.digest) == 64


def test_bridge_rejects_incomplete_monthly_action_set() -> None:
    actions = _actions()
    actions.pop("sector_context")

    with pytest.raises(MonthlyBuildBridgeError, match="incomplete"):
        _physical_action_plan(actions)


def test_initial_bridge_promotes_unproven_physical_reuse_to_full_rebuild() -> None:
    actions = _actions()
    actions["day"] = "REUSE"

    physical = _physical_action_plan(actions, force_full_rebuild=True)

    assert {item.action for item in physical.actions} == {ComponentAction.FULL_REBUILD}
    assert next(
        item for item in physical.actions if item.component is Component.DAILY_BIN
    ).reason == "monthly_v2_initial_migration:day:REUSE"


def _exact_plan(action: ComponentAction) -> ActionPlan:
    return ActionPlan(
        tuple(
            ComponentPlan(
                component=component,
                partition_key="all",
                action=action,
                reason="exact evidence",
                changed_fingerprints=(),
                invalidation_edges=(),
                estimated_work={},
            )
            for component in Component
        )
    )


def test_reconcile_rejects_source_reuse_when_exact_authority_changed() -> None:
    with pytest.raises(MonthlyBuildBridgeError, match="under-declared"):
        _reconcile_action_plan(_actions("REUSE"), _exact_plan(ComponentAction.INCREMENTAL))


def test_reconcile_allows_contract_incompatibility_to_force_component_rebuild() -> None:
    reconciled = _reconcile_action_plan(
        _actions("REUSE"),
        _exact_plan(ComponentAction.FULL_REBUILD),
    )

    assert {item.action for item in reconciled.actions} == {ComponentAction.FULL_REBUILD}


def test_reconcile_honors_explicit_component_rebuild() -> None:
    reconciled = _reconcile_action_plan(
        _actions("COMPONENT_REBUILD"),
        _exact_plan(ComponentAction.SELECTIVE_REBUILD),
    )

    assert {item.action for item in reconciled.actions} == {ComponentAction.FULL_REBUILD}


def test_predecessor_baseline_requires_manifest_pinned_canonical_authority(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release_root = tmp_path / "releases"
    candidate = release_root / "v1"
    baseline_path = candidate / MONTHLY_INCREMENTAL_BASELINE_PATH
    baseline_path.parent.mkdir(parents=True)
    reference = {
        "sha256": "1" * 64,
        "size": 11,
        "relative_path": f"cas/sha256/11/{'1' * 64}",
    }
    authority = build_monthly_incremental_baseline(
        release_id="release-v1",
        release_digest="2" * 64,
        profile="qe_hmm_full_v2",
        scope="full",
        cutoff="2026-08-31",
        candidate_root_name="v1",
        component_artifact_manifest_ref=reference,
        validation_ref={**reference, "sha256": "6" * 64, "relative_path": f"cas/sha256/66/{'6' * 64}"},
        source_stage_receipt_ref={**reference, "sha256": "7" * 64, "relative_path": f"cas/sha256/77/{'7' * 64}"},
        source_bundle_sha256="8" * 64,
    )
    baseline_path.write_bytes(canonical_json_bytes(authority) + b"\n")
    manifest = {
        "schema_version": "qe_dataset_manifest_v1",
        "release_id": "release-v1",
        "cutoff_trade_date": "2026-08-31",
        "components": {
            "baseline": {
                "path": MONTHLY_INCREMENTAL_BASELINE_PATH.as_posix(),
                "sha256": hashlib.sha256(baseline_path.read_bytes()).hexdigest(),
                "size": baseline_path.stat().st_size,
            }
        },
    }
    manifest["dataset_manifest_sha256"] = hashlib.sha256(
        canonical_json_bytes(manifest)
    ).hexdigest()
    manifest_path = candidate / "qe_dataset_manifest.json"
    manifest_path.write_bytes(canonical_json_bytes(manifest) + b"\n")
    component_manifest = SimpleNamespace(
        profile="qe_hmm_full_v2",
        scope="full",
        cutoff=date(2026, 8, 31),
        candidate_identity="3" * 64,
        artifact_root="4" * 64,
        manifest_root="5" * 64,
        producer_fingerprint="9" * 64,
        artifact_fingerprint="a" * 64,
        validation_fingerprint="b" * 64,
    )
    monkeypatch.setattr(
        bridge_module,
        "load_component_artifact_manifest",
        lambda _cas, value: component_manifest if value == reference else None,
    )
    profile = SimpleNamespace(
        profile="qe_hmm_full_v2",
        candidate_root=str(release_root),
    )
    result = _predecessor_baseline(
        context_plan={
            "predecessor": {
                "candidate_root": str(candidate),
                "release_id": "release-v1",
                "cutoff": "2026-08-31",
                "dataset_manifest_sha256": manifest["dataset_manifest_sha256"],
            },
            "predecessor_manifest_ref": {
                "id": "qe_dataset_manifest.json",
                "sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
                "size": manifest_path.stat().st_size,
                "dataset_manifest_sha256": manifest["dataset_manifest_sha256"],
            },
        },
        profile=profile,
        cas=object(),
    )

    assert result is not None
    assert result.root_relative_path == "v1"
    assert result.authority["baseline_authority_sha256"] == authority[
        "baseline_authority_sha256"
    ]


def test_artifact_reference_rejects_link_in_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "nested" / "bundle.json"
    target.parent.mkdir()
    target.write_bytes(b"{}\n")
    digest = hashlib.sha256(target.read_bytes()).hexdigest()
    monkeypatch.setattr(
        bridge_module,
        "_is_link",
        lambda path: path.name == "nested",
    )

    with pytest.raises(MonthlyBuildBridgeError, match="symlink or junction"):
        _resolve_ref(
            {
                "id": "nested/bundle.json",
                "sha256": digest,
                "size": target.stat().st_size,
            },
            roots=(tmp_path,),
            label="bundle",
        )


def test_resolution_processor_uses_shared_build_fingerprints() -> None:
    profile = SimpleNamespace(
        profile="qe_hmm_full_v2",
        semantic_profile_digest="b" * 64,
        components=tuple(Component),
        qlib_toolchain=SimpleNamespace(digest="c" * 64, dump_script_sha256="d" * 64),
        moneyflow_contract={"unit": "CNY"},
        static_column_count=121,
        qlib_stock_schema_digest="e" * 64,
        index_codes=("000300.SH",),
    )
    expected = monthly_build_fingerprints(profile)
    processor = MonthlyResolutionProcessor(
        profile,
        SimpleNamespace(),
        SimpleNamespace(),
        source_authority=SimpleNamespace(),
    )
    assert set(expected) == {
        "producer_fingerprint",
        "artifact_fingerprint",
        "validation_fingerprint",
    }
    assert all(len(value) == 64 for value in expected.values())
    assert processor.producer_fingerprint == expected["producer_fingerprint"]
    assert processor.artifact_fingerprint == expected["artifact_fingerprint"]
    assert processor.validation_fingerprint == expected["validation_fingerprint"]


@pytest.mark.parametrize("source_action", ["REUSE", "INCREMENTAL"])
@pytest.mark.parametrize("source_estimate", [
    None, 0, 123, bridge_module.CANDIDATE_OUTPUT_PREDICTED_BYTES + 123,
    -1, True, 1.5, "123", "missing",
])
def test_initial_bridge_compiles_sealed_source_without_database_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_action: str,
    source_estimate: object,
) -> None:
    digest = "a" * 64
    source_stage_ref = CASRef(digest, 7, f"cas/sha256/aa/{digest}")
    bundle = {
        "schema_version": "aistock_monthly_frozen_source_bundle_v1",
        "cutoff": "2026-09-30",
        "source_content_root": "b" * 64,
        "pit_snapshot_digest": "c" * 64,
        "artifact_ready_content_root": "d" * 64,
        "artifact_ready_provenance_root": "e" * 64,
        "source_stage_receipt_ref": source_stage_ref.as_dict(),
    }
    bundle_path = tmp_path / "monthly" / "op" / "frozen-source-bundle.json"
    bundle_path.parent.mkdir(parents=True)
    bundle_path.write_bytes(canonical_json_bytes(bundle) + b"\n")
    bundle_sha = hashlib.sha256(bundle_path.read_bytes()).hexdigest()
    partition = SimpleNamespace(
        spec=SimpleNamespace(identity="trading_calendar:2026-09"),
        as_build_input=lambda: {"dataset": "trading_calendar", "partition_key": "2026-09"},
    )
    generic_ref = CASRef("f" * 64, 9, f"cas/sha256/ff/{'f' * 64}")
    frozen = SimpleNamespace(
        source_content_root=bundle["source_content_root"],
        pit_snapshot_digest=bundle["pit_snapshot_digest"],
        artifact_ready_content_root=bundle["artifact_ready_content_root"],
        artifact_ready_provenance_root=bundle["artifact_ready_provenance_root"],
        artifact_ready_contract_ref=generic_ref,
        source_manifest_ref=generic_ref,
        pit_snapshot_ref=generic_ref,
        provider_receipt_refs=(),
        artifact_ready_derived_source_receipt_refs=(),
        source_cas_usage=(
            {} if source_estimate == "missing" else {"predicted_remaining_new_bytes": source_estimate}
        ),
        partitions=(partition,),
    )
    component_refs = {component.value: generic_ref for component in Component}
    artifact_ready = SimpleNamespace(component_manifest_refs=component_refs)

    class _CAS:
        def verify(self, reference):  # type: ignore[no-untyped-def]
            assert reference == source_stage_ref
            return reference

        def get_json_bounded(self, reference, *, max_bytes):  # type: ignore[no-untyped-def]
            assert reference == generic_ref
            assert max_bytes > 0
            return {"effective_partitions": [{"partition": "full"}]}

    monkeypatch.setattr(bridge_module, "load_source_stage_receipt", lambda *args, **kwargs: frozen)
    monkeypatch.setattr(bridge_module, "load_artifact_ready_contract", lambda *args, **kwargs: artifact_ready)
    def no_baseline_gate(**kwargs):
        raise AssertionError("monthly append must not reopen historical CAS/Merkle baseline")

    monkeypatch.setattr(bridge_module, "_predecessor_baseline", no_baseline_gate)
    monkeypatch.setattr(
        bridge_module,
        "monthly_build_fingerprints",
        lambda _profile: {
            "producer_fingerprint": "1" * 64,
            "artifact_fingerprint": "2" * 64,
            "validation_fingerprint": "3" * 64,
        },
    )
    release_root = tmp_path / "releases"
    predecessor_root = release_root / "predecessor"
    predecessor_root.mkdir(parents=True)
    predecessor_manifest = {
        "schema_version": "qe_dataset_manifest_v1",
        "release_id": "qe_hmm_full_v2_20260831",
        "cutoff_trade_date": "2026-08-31",
        "components": {},
    }
    predecessor_manifest["dataset_manifest_sha256"] = hashlib.sha256(
        canonical_json_bytes(predecessor_manifest)
    ).hexdigest()
    predecessor_manifest_path = predecessor_root / "qe_dataset_manifest.json"
    predecessor_manifest_path.write_bytes(canonical_json_bytes(predecessor_manifest) + b"\n")
    predecessor_file_sha = hashlib.sha256(predecessor_manifest_path.read_bytes()).hexdigest()
    profile = SimpleNamespace(
        profile="qe_hmm_full_v2",
        semantic_profile_digest="4" * 64,
        candidate_root=str(release_root),
        candidate_root_id="controller",
        start_date=__import__("datetime").date(2018, 8, 1),
    )

    compile_build = partial(bridge_module.compile_initial_monthly_build,
        context_plan={
            "target_cutoff": "2026-09-30",
            "release_id": "qe_hmm_full_v2_20260930",
            "predecessor": {
                "dataset_manifest_sha256": predecessor_manifest[
                    "dataset_manifest_sha256"
                ],
                "candidate_root": str(predecessor_root),
                "release_id": "qe_hmm_full_v2_20260831",
                "cutoff": "2026-08-31",
            },
            "predecessor_manifest_ref": {
                "id": "qe_dataset_manifest.json",
                "sha256": predecessor_file_sha,
                "size": predecessor_manifest_path.stat().st_size,
                "dataset_manifest_sha256": predecessor_manifest[
                    "dataset_manifest_sha256"
                ],
            },
        },
        source_receipt={
            "scope": {"component_actions": _actions(source_action)},
            "input_refs": [
                {
                    "id": bundle_path.relative_to(tmp_path).as_posix(),
                    "sha256": bundle_sha,
                    "size": bundle_path.stat().st_size,
                }
            ],
        },
        profile=profile,
        cas=_CAS(),
        artifact_roots=(tmp_path,),
    )
    if source_estimate is not None and (type(source_estimate) is not int or source_estimate < 0):
        with pytest.raises(MonthlyBuildBridgeError, match="source byte estimate is invalid"):
            compile_build()
        return
    compiled = compile_build()

    assert compiled.source_bundle_sha256 == bundle_sha
    assert compiled.physical_plan["database_read_performed"] is False
    assert {
        row["action"] for row in compiled.physical_plan["actions"]
    } == {"INCREMENTAL"}
    assert compiled.physical_plan["build_inputs"]["baseline"] is None
    inputs = compiled.physical_plan["build_inputs"]
    assert inputs["source_bundle_sha256"] == bundle_sha
    assert inputs["monthly_legacy_predecessor"]["predecessor"]["candidate_root"] == str(predecessor_root)
    assert inputs["business_validation_scope"] == {
        "mode": "month_delta", "start": "2026-09-01", "end": "2026-09-30",
    }
    assert inputs["predicted_new_bytes"] == (
        bridge_module.CANDIDATE_OUTPUT_PREDICTED_BYTES if source_estimate is None else
        max(source_estimate, bridge_module.CANDIDATE_OUTPUT_PREDICTED_BYTES)
    )
    assert frozen.source_cas_usage == (
        {} if source_estimate == "missing" else {"predicted_remaining_new_bytes": source_estimate}
    )
    assert json.loads(bundle_path.read_text(encoding="utf-8")) == bundle

    if source_estimate is None and source_action == "REUSE":
        plan = compile_build.keywords["context_plan"]
        profile.minute_start_date = profile.start_date.replace(year=2024, month=1, day=2)
        plan.update(candidate_only=True, deferred_margin_cutoff="2026-09-29")
        with pytest.raises(MonthlyBuildBridgeError, match="full-history SOURCE"):
            compile_build()
        bundle["full_history_start"] = profile.start_date.isoformat()
        bundle["full_history_minute_start"] = profile.minute_start_date.isoformat()
        bundle_path.write_bytes(canonical_json_bytes(bundle) + b"\n")
        ref = compile_build.keywords["source_receipt"]["input_refs"][0]
        ref.update(size=bundle_path.stat().st_size, sha256=hashlib.sha256(bundle_path.read_bytes()).hexdigest())
        monkeypatch.setattr(bridge_module, "load_monthly_predecessor_prefix", no_baseline_gate)
        full = compile_build().physical_plan
        plan["incremental_only"] = True
        with pytest.raises(MonthlyBuildBridgeError, match="cannot feed a native month"):
            compile_build()
        assert {item["action"] for item in full["actions"]} == {"FULL_REBUILD"}
        rebuilt = full["build_inputs"]
        assert "monthly_legacy_predecessor" not in rebuilt
        _verify_full_snapshot_repricing(tmp_path, monkeypatch, full)
        assert rebuilt["baseline"] is None
        assert rebuilt["business_validation_scope"] == {
            "mode": "full", "start": "2018-08-01", "end": "2026-09-30",
        }


def _verify_full_snapshot_repricing(tmp_path, monkeypatch, physical_plan):
    import csv
    import shutil
    import struct
    from datetime import date
    from backend.services.dataset_release import build_stage as stages
    from backend.tests.dataset_release.test_monthly_legacy_build_stage import _setup

    invocation, source, pit, toolchain, provider, data, calls = _setup(tmp_path)
    invocation.plan = physical_plan
    invocation.build_inputs = physical_plan["build_inputs"]
    invocation.attempt_id = "full-price-test"
    invocation.attempt_fence = 1
    invocation.profile.profile = invocation.build_inputs["profile"]
    invocation.profile.minute_start_date = date(2024, 1, 2)
    invocation.profile.resource_policy = SimpleNamespace(minute_code_batch_size=20)
    invocation.profile.pressure_ladder.update(minute_batch=(20,))
    invocation.profile.qlib_toolchain = SimpleNamespace(build_verified=lambda _: toolchain)
    source.component_manifests = {Component.DAILY_BIN: {}, Component.DOMESTIC_INDEX_CONTEXT: {}}
    source.pit_snapshot = pit
    source.contract_ref = invocation.cas.put_json({"dataset": "daily_bin"})
    # Supply only the unrelated index dependency. Real disk merge, QFQ,
    # canonical CSV preparation and full Qlib batch selection all run.
    index = invocation.staging_root / "index_context"
    (index / "index_materialization_receipt.json").write_text("{}", encoding="utf-8")
    invocation.staging_root = tmp_path / ".staging/full.building"

    def index_dependency(*args, **kwargs):
        from backend.services.dataset_release.daily_minute_materializer import DOMESTIC_INDEX_DEFINITIONS

        invocation.profile.indices = DOMESTIC_INDEX_DEFINITIONS
        shutil.copytree(index, invocation.staging_root / "index_context")
        csv_root = invocation.staging_root / "index_context/index_csv"
        template = (index / "index_csv/000300.SH.csv").read_text(encoding="utf-8")
        for definition in DOMESTIC_INDEX_DEFINITIONS:
            (csv_root / f"{definition.daily_code}.csv").write_text(
                template.replace("000300.SH", definition.daily_code), encoding="utf-8",
            )
        return {}

    from backend.services.dataset_release import monthly_preparation_executor
    monkeypatch.setattr(monthly_preparation_executor, "reuse_private_index_dependency", index_dependency)
    monkeypatch.setattr(stages, "_existing_index_receipt", lambda *_: {})
    invocation.plan = {**physical_plan, "preparation_predecessor_profile_sha256": "1" * 64}
    august = date(2026, 8, 31)
    old = (provider / "features/000001.sz/factor.day.bin").read_bytes()
    assert struct.unpack("<ff", old)[1] == 0.5
    for dataset in ("kline_daily_raw", "stk_limit"):
        data[dataset].insert(0, {**data[dataset][0], "trade_date": august})
    result = stages._prepare(
        invocation, ledger=SimpleNamespace(chunk=lambda _: None), checkpoint=lambda: None, private_source=source,
    )
    assert [op["mode"] for op in result["qlib_dump_operations"]] == ["batched_full"]
    path = invocation.staging_root / "daily_bin/csv/000001.SZ.csv"
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [(row["date"], float(row["factor"]), float(row["close"])) for row in rows] == [
        ("2026-08-31", 0.25, 1.5), ("2026-09-01", 1.0, 6.0),
    ]
    assert all(not ranges for _, ranges, _ in calls)
    assert (provider / "features/000001.sz/factor.day.bin").read_bytes() == old


def test_incremental_guard_month_bounds_prefix_and_native_price_writers():
    from datetime import date
    from backend.services.dataset_release.monthly_incremental import require_delta, require_native_operations

    predecessor = {"dataset_manifest_sha256": "f"*64, "cutoff": "2026-11-30"}
    prefix = SimpleNamespace(cutoff=date(2026, 11, 30), manifest_sha256="f"*64)
    proof = {"predecessor_manifest_sha256": prefix.manifest_sha256, "predecessor_cutoff": "2026-11-30",
             "session_count": 2020, "revision_sha256": "c"*64, "status": "UNCHANGED"}
    baseline = {"predecessor": predecessor, "predecessor_manifest_ref": {"sha256": "a"*64}}
    plan = {**baseline, "target_cutoff": "2026-12-31", "incremental_only": True}
    bounds = {"mode": "month_delta", "start": "2026-12-01", "end": "2026-12-31"}
    inputs = {"monthly_legacy_predecessor": baseline, "business_validation_scope": bounds}
    require_delta(plan, inputs, proof, prefix)
    for override in ({"mode": "full"}, {"start": "2018-08-01"}, {"end": "2027-01-01"}):
        with pytest.raises(ValueError, match="month_delta"):
            require_delta(plan, {**inputs, "business_validation_scope": {**bounds, **override}}, proof, prefix)
    with pytest.raises(ValueError, match="month_delta"):
        require_delta(plan, {"business_validation_scope": bounds}, proof, prefix)
    with pytest.raises(ValueError, match="month_delta"):
        require_delta(plan, {**inputs, "baseline": {"rebuild": True}}, proof, prefix)
    for unknown in (None, {"status": "UNKNOWN"}, {**proof, "predecessor_manifest_sha256": "d"*64}):
        with pytest.raises(ValueError, match="UNKNOWN"):
            require_delta(plan, inputs, unknown, prefix)
    operations = [{"dataset": name, "mode": "inherited_month"} for name in ("daily_bin", "minute_bin")]
    require_native_operations(operations)
    for i in range(2):
        fallback = list(operations)
        fallback[i] = {**operations[i], "mode": "full"}
        with pytest.raises(ValueError, match="full history"):
            require_native_operations(fallback)


def test_incremental_denominator_change_only_uses_bounded_scaling():
    from backend.services.dataset_release.monthly_incremental import delta_actions

    actions = {name: "SELECTIVE_REBUILD" for name in ("day", "minute", "factor")}
    changes = [{"kind": "ADJ_DENOMINATOR_CHANGE", "dataset": "adj_factor"}]
    assert set(delta_actions(actions, changes).values()) == {"INCREMENTAL"}
    assert set(actions.values()) == {"SELECTIVE_REBUILD"}
    with pytest.raises(ValueError, match="ADJ_HISTORY_RESTATEMENT"):
        delta_actions(actions, [*changes, {"kind": "ADJ_HISTORY_RESTATEMENT"}])
