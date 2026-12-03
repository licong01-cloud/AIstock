from copy import deepcopy
import json

import pytest

from backend.services.advisory_historical_range import input_source_plan as sources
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
    from backend.services.advisory_historical_range import frozen_qlib_bridge as bridge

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
