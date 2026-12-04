from contextlib import ExitStack
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.services.advisory_historical_range import replay_factor_panel as panels


def test_cache_rebuild_is_scoped_to_its_frozen_data_and_package_inputs(tmp_path, monkeypatch):
    sources = {name: tmp_path / (name + ".py") for name in ("model_column", "reference")}
    for name, path in sources.items():
        path.write_text(name, encoding="utf-8")
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2026-01-19"), "SH600000"), (pd.Timestamp("2026-01-19"), "SH600001")],
        names=["datetime", "instrument"],
    )
    calls = []
    def run(_work, name, source, inputs, first, last):
        assert not inputs
        assert (first, last) == ("2026-01-19", "2026-01-20")
        assert source == name.encode()
        calls.append(name)
        return pd.Series([1.0, float("nan") if name == "reference" else 2.0], index=index, name=name)

    monkeypatch.setattr(panels, "_run_factor", run)
    monkeypatch.setattr(panels.ReplayFactorPanels, "_factor_inputs", lambda *_: ((), {}))
    root = tmp_path / "replay-owned"
    monkeypatch.setenv("FACTOR_CACHE_DIR", str(tmp_path / "unavailable-qe-cache"))
    kwargs = dict(factor_sources=sources, observation={"reference_factor_names": ["reference"]},
                  columns=("model_column",))
    dataset = SimpleNamespace(identity="1" * 64, factor_meta={"start": "2026-01-19", "end": "2026-01-20"},
                              binding={"profile": {"cutoff": "2026-01-20"}}, assert_unchanged=lambda: None)

    def read():
        with ExitStack() as stack:
            store = panels.ReplayFactorPanels(root=root, scratch=tmp_path, max_bytes=2**20, stack=stack)
            path, ref = store.open(dataset, **kwargs)
            assert path.is_relative_to(root)
            return path, ref, store.stats

    path, ref, cold = read()
    frame = pd.read_parquet(path)
    assert cold["built"] == cold["published"] == 1 and cold["hits"] == 0
    assert list(frame.columns) == [("feature", "model_column")]
    assert list(frame.index) == [index[0]]

    _, warm_ref, warm = read()
    assert warm_ref == ref and warm["hits"] == 1 and warm["built"] == 0
    path.unlink()
    _, rebuilt, after_delete = read()
    assert rebuilt == ref and after_delete["built"] == 1 and calls == ["model_column", "reference"] * 2

    dataset.identity = "2" * 64
    other_path, _, changed = read()
    assert other_path != path and changed["built"] == 1
    assert not (tmp_path / "unavailable-qe-cache").exists()


def test_replay_model_adapter_is_chosen_by_assets_without_a_package_allowlist(tmp_path, monkeypatch):
    from backend.services.advisory_historical_range import frozen_qlib_bridge as bridge

    policy = {"package_id": "new-single-alpha", "package_manifest_sha256": "a" * 64}
    output = []
    for kind in ("matched", "other"):
        workspace = tmp_path / kind
        workspace.mkdir()
        for name in ("model.pkl", "processor.pkl"):
            (workspace / name).write_text(kind, encoding="utf-8")
        (workspace / "manifest.json").write_text(json.dumps({
            "diagnostics": {**policy, "source_workspace_type": "strategy_package_asset_store"},
            "observation_panel": {"mode": "reference_factor_intersection", "schema_version": "qe_observation_panel_v1"},
            "primary_assets": {"model_weight_relpath": "model.pkl", "dataset_processor_relpath": "processor.pkl"},
        }), encoding="utf-8")
        (workspace / "factor_order.json").write_text(json.dumps(
            {"factor_order": ["factor"], "alpha158_factors": [], "dynamic_factors": ["factor"]},
        ), encoding="utf-8")
        output.append(workspace)
    monkeypatch.setattr(bridge, "_native_model_pair", lambda workspace, _: workspace.name == "matched")
    assert bridge.replay_native_workspaces(output, policy) == {tmp_path / "matched"}
    with pytest.raises(ValueError, match="formal assets"):
        bridge.replay_native_workspaces(output, {**policy, "package_manifest_sha256": "b" * 64})
