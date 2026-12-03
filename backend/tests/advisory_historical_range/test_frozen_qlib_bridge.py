from copy import deepcopy
from hashlib import sha256
import json

import pytest

from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.advisory_historical_range import frozen_qlib_bridge as bridge
from backend.services.advisory_historical_range.frozen_qlib_bridge import (
    SCHEMA, validate_panel_binding, workspace_factor_key,
)
from backend.tests.advisory_historical_range.test_input_source_plan import CALENDAR, POLICY, _clocks, _snapshot


def _binding(snapshot):
    binding = snapshot["binding"]
    return {
        "schema_version": SCHEMA,
        "file_binding_hash": binding["binding_hash"],
        "node_id": next(iter(binding["profile"]["node_bindings"])),
        "factor_panels": {
            "1" * 64: {
                "path": "AIstock_temp/candidate/combined_factors_df.parquet",
                "sha256": "2" * 64,
                "producer_sha256": "3" * 64,
                "start": CALENDAR[0],
                "end": CALENDAR[2],
            },
        },
    }


@pytest.fixture
def snapshot(tmp_path):
    _snapshot(tmp_path)
    profile_path = tmp_path / "active.json"
    profile = json.loads(profile_path.read_bytes())
    profile["node_bindings"] = {"test-node": {"candidate_root": str(tmp_path)}}
    profile_path.write_text(json.dumps(profile), encoding="utf-8")
    return sources.freeze_file_source(profile_path=profile_path)


def test_native_binding_stays_with_cutoff_on_mixed_localsim_plan(snapshot, tmp_path, monkeypatch):
    binding = _binding(snapshot)
    days = [{"decision_date": d, "data_cutoff": CALENDAR[i], "target_trade_date": d,
             "history_start": CALENDAR[0]} for i, d in enumerate(CALENDAR[1:])]
    trading_calendar = [*CALENDAR, "2026-01-23"]
    days.append({"decision_date": trading_calendar[-1], "data_cutoff": CALENDAR[-1],
                 "target_trade_date": trading_calendar[-1], "history_start": CALENDAR[0]})
    plan = sources.build_source_plan(mode="FILE_THEN_DATABASE", consumer_scope="LOCALSIM", run_id="test",
                                    days=days, trading_calendar=trading_calendar, native_policy=POLICY,
                                    file_source=snapshot, qe_native_panels=binding)
    monkeypatch.setenv("AISTOCK_FROZEN_QE_PANEL_MANIFEST", str(tmp_path / "no-manifest.json"))
    restored = sources.validate_source_plan(json.loads(json.dumps(plan)), consumer_scope="LOCALSIM", run_id="test")

    boundary = _clocks(days[-2])
    execution = sources.resolve_day_source(restored, boundary)
    prediction = sources.resolve_prediction_source(restored, boundary)
    suffix = sources.resolve_prediction_source(restored, _clocks(days[-1]))
    assert execution["source"] == "DATABASE"
    assert prediction["source"] == "DATASET_FILES"
    assert prediction["qe_native_panel_binding_hash"] == sources.digest(binding)
    assert suffix["source"] == "DATABASE"
    assert "qe_native_panel_binding_hash" not in suffix


@pytest.mark.parametrize("bad_path", ["../combined_factors_df.parquet",
                                      "AIstock_temp/../combined_factors_df.parquet",
                                      "X:/AIstock_temp/combined_factors_df.parquet"])
def test_native_binding_rejects_panel_outside_owned_artifact_root(snapshot, bad_path):
    binding = deepcopy(_binding(snapshot))
    binding["factor_panels"]["1" * 64]["path"] = bad_path
    with pytest.raises(ValueError, match="task-owned"):
        validate_panel_binding(binding, snapshot)


def test_native_factor_key_uses_the_normal_generated_entry(tmp_path):
    source = tmp_path / "reference.py"
    source.write_text("VALUE = 1\n", encoding="utf-8")
    workspace = tmp_path / "runtime"
    workspace.mkdir()
    (workspace / "manifest.json").write_text(json.dumps({
        "observation_panel": {"mode": "reference_factor_intersection", "reference_factor_names": ["reference"]},
        "primary_assets": {"factor_entry_relpath": "entry.py"},
    }), encoding="utf-8")
    (workspace / "factor_order.json").write_text(json.dumps({"dynamic_factors": ["reference"]}), encoding="utf-8")
    (workspace / "entry.py").write_text("_FACTOR_FILES = " + repr({"reference": str(source)}) +
                                      "\nraise AssertionError('must never execute')\n", encoding="utf-8")
    before = workspace_factor_key(workspace)
    source.write_text("VALUE = 2\n", encoding="utf-8")
    assert workspace_factor_key(workspace) != before

def test_release_binds_only_the_configured_package(snapshot, monkeypatch):
    binding = _binding(snapshot)
    unselected_key = "7" * 64
    binding["factor_panels"][unselected_key] = deepcopy(binding["factor_panels"]["1" * 64])
    package_sha = "8" * 64
    value = {
        "schema_version": bridge.RELEASE_SCHEMA, "panel_binding": binding,
        "packages": {"configured": {"manifest_sha256": package_sha, "factor_keys": ["1" * 64]}},
    }
    monkeypatch.setattr(bridge, "configured_panel_binding",
                        lambda file, identity: bridge._package_panel_binding(value, file, identity))
    common = dict(mode="FILE_ONLY", run_id="scope-test", file_source=snapshot, native_policy=POLICY,
                  trading_calendar=CALENDAR)
    for owner, cutoff in (("LOCALSIM", CALENDAR[0]), ("ADVISORY", CALENDAR[1])):
        days = [{"decision_date": CALENDAR[1], "data_cutoff": cutoff,
                 "target_trade_date": CALENDAR[1], "history_start": CALENDAR[0]}]
        included = sources.build_source_plan(
            **common, days=days, consumer_scope=owner, package_identity=("configured", package_sha),
        )
        assert set(included["qe_native_panels"]["factor_panels"]) == {"1" * 64}
        nonparticipant = sources.build_source_plan(
            **common, days=days, consumer_scope=owner, package_identity=("other", "9" * 64),
        )
        assert "qe_native_panels" not in nonparticipant

    with pytest.raises(ValueError, match="does not admit"):
        bridge._package_panel_binding(value, snapshot, ("configured", "3" * 64))
    value["packages"]["configured"]["factor_keys"].append("4" * 64)
    with pytest.raises(ValueError, match="missing or duplicate"):
        bridge._package_panel_binding(value, snapshot, ("configured", package_sha))


def _monthly_profile(root, *, cutoff, panel_sha, policy=POLICY):
    _snapshot(root, cutoff=cutoff, policy=policy)
    profile_path = root / "active.json"
    profile = json.loads(profile_path.read_bytes())
    profile["node_bindings"] = {"test-node": {"candidate_root": str(root)}}
    manifest_sha = profile["components"]["dataset_manifest_file_sha256"]
    derived = root / "derived"
    derived.mkdir()
    asset_path = derived / "qe-replay-panels.json"
    asset = {
        "schema_version": bridge.PUBLISHED_RELEASE_SCHEMA,
        "source_dataset_manifest_sha256": manifest_sha,
        "node_id": "test-node",
        "packages": {"configured": {"manifest_sha256": "8" * 64, "factor_keys": ["1" * 64]}},
        "factor_panels": {"1" * 64: {
            "path": f"AIstock_shared_inputs/{root.name}/combined_factors_df.parquet",
            "producer_sha256": "3" * 64, "sha256": panel_sha, "start": CALENDAR[0], "end": cutoff,
        }},
    }
    asset_path.write_text(json.dumps(asset), encoding="utf-8")
    registry_path = derived / "derived_asset_registry.json"
    registry_path.write_text(json.dumps({
        "schema_version": "aistock_dataset_derived_asset_registry_v1",
        "source_dataset_manifest_sha256": manifest_sha,
        "assets": [{"asset_id": bridge.PUBLISHED_ASSET_ID, "path": asset_path.name,
                    "schema_version": asset["schema_version"], "sha256": sha256(asset_path.read_bytes()).hexdigest(),
                    "size": asset_path.stat().st_size}],
    }), encoding="utf-8")
    profile["components"].update(
        dataset_manifest_sha256=manifest_sha, derived_asset_registry_path=str(registry_path),
        derived_asset_registry_sha256=sha256(registry_path.read_bytes()).hexdigest(),
    )
    profile_path.write_text(json.dumps(profile), encoding="utf-8")
    return profile_path, asset_path


@pytest.mark.parametrize("owner", ["ADVISORY", "LOCALSIM"])
def test_new_tasks_follow_the_published_dataset_and_exact_retry_keeps_previous_plan(tmp_path, monkeypatch, owner):
    previous, previous_asset = _monthly_profile(tmp_path / "previous", cutoff=CALENDAR[1], panel_sha="2" * 64)
    successor, _ = _monthly_profile(tmp_path / "successor", cutoff=CALENDAR[2], panel_sha="4" * 64)
    active = tmp_path / "active.json"
    monkeypatch.setenv("AISTOCK_ACTIVE_DATASET_PROFILE_PATH", str(active))
    monkeypatch.setenv("AISTOCK_FROZEN_QE_PANEL_MANIFEST", str(tmp_path / "stale-override.json"))
    days = [{"decision_date": day, "data_cutoff": CALENDAR[index] if owner == "LOCALSIM" else day,
             "target_trade_date": day, "history_start": CALENDAR[0]} for index, day in enumerate(CALENDAR[1:])]
    common = dict(mode="FILE_THEN_DATABASE", consumer_scope=owner, days=days, trading_calendar=CALENDAR,
                  native_policy=POLICY, package_identity=("configured", "8" * 64))
    active.write_bytes(previous.read_bytes())
    first = sources.build_source_plan(**common, run_id="first")
    active.write_bytes(successor.read_bytes())
    second = sources.build_source_plan(**common, run_id="second")

    assert first["first_database_day"] == CALENDAR[2]
    assert second["first_database_day"] == CALENDAR[3]
    assert first["qe_native_panels"]["factor_panels"]["1" * 64]["sha256"] == "2" * 64
    assert second["qe_native_panels"]["factor_panels"]["1" * 64]["sha256"] == "4" * 64
    if owner == "LOCALSIM":
        assert sources.resolve_prediction_source(first, _clocks(days[1]))["source"] == "DATASET_FILES"
    else:
        assert sources.resolve_prediction_source(first, _clocks(days[1]))["source"] == "DATABASE"
    # Retry uses the published reference frozen in the old plan and no longer
    # needs the registration artifact to be resolved from the active pointer.
    previous_asset.write_text("corrupt registration", encoding="utf-8")
    assert sources.validate_source_plan(first, consumer_scope=owner, run_id="first") == first
    active.write_bytes(previous.read_bytes())
    with pytest.raises(sources.SourcePlanError, match="SOURCE_QE_PANEL_RELEASE_INVALID"):
        sources.build_source_plan(**common, run_id="broken")
    active.write_bytes(successor.read_bytes())
    assert sources.build_source_plan(**common, run_id="second") == second


def test_mixed_database_suffix_does_not_resolve_an_old_panel_manifest(snapshot, monkeypatch):
    monkeypatch.setattr(bridge, "configured_panel_binding", lambda *_: pytest.fail("file panel is unused"))
    assert "qe_native_panels" not in sources.build_source_plan(
        mode="FILE_THEN_DATABASE", consumer_scope="ADVISORY", run_id="db-suffix", file_source=snapshot,
        days=[{"decision_date": CALENDAR[-1], "data_cutoff": CALENDAR[-1],
               "target_trade_date": CALENDAR[-1], "history_start": CALENDAR[0]}],
        trading_calendar=CALENDAR, native_policy=POLICY, package_identity=("configured", "8" * 64),
    )
