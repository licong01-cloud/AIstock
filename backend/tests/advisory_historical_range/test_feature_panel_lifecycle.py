from contextlib import ExitStack
from hashlib import sha256
import json
import multiprocessing
import os

import pandas as pd
import pytest

from backend.services.advisory_historical_range.feature_panel_lifecycle import (
    generation_lease, generation_root, inventory_panels, sweep_retired_profiles,
)
from backend.services.advisory_historical_range.feature_panel_store import (
    FeaturePanelStore, open_profile_feature_store, published_panel_bytes,
)


pytestmark = pytest.mark.skipif(os.name != "posix", reason="managed replay cache readers run in WSL")


def _publish_profile(pointer, release):
    candidate = pointer.with_suffix(".next")
    candidate.write_text(json.dumps({
        "schema_version": "aistock_active_dataset_profile_v4",
        "release_id": release,
        "components": {"dataset_manifest_file_sha256": sha256(release.encode()).hexdigest()},
    }), encoding="utf-8")
    candidate.replace(pointer)
    return sha256(pointer.read_bytes()).hexdigest()


def _use_generation(root, generation, in_use, finished):
    with generation_lease(root, generation) as acquired:
        if acquired:
            in_use.set()
            finished.wait(20)


@pytest.fixture
def scores():
    index = pd.MultiIndex.from_tuples([(pd.Timestamp("2026-11-30"), "SH600000")],
                                      names=["datetime", "instrument"])
    return pd.DataFrame({"score": [1.25]}, index=index)


def test_active_profile_switch_reclaims_only_disposable_unleased_panels(tmp_path, scores):
    pointer = tmp_path / "active.json"
    root = tmp_path / "store"
    old = _publish_profile(pointer, "previous")
    legacy = FeaturePanelStore(root=root, max_bytes=1024**2)
    assert legacy.publish("a" * 64, scores)
    raw = root / "replay-inputs-v1" / ("b" * 64) / "replay-panel.parquet"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"sealed retry evidence")

    with ExitStack() as advisory:
        first, _ = open_profile_feature_store(
            root=root, max_bytes=1024**2, profile=pointer, generation=old, stack=advisory,
        )
        assert first.publish("c" * 64, scores)
        assert first.read("a" * 64).equals(scores)  # Legacy exact-key use remains available.
        full = published_panel_bytes(root)
        legacy_at_capacity = FeaturePanelStore(root=root, max_bytes=full)
        assert not legacy_at_capacity.publish("e" * 64, scores)
        active = _publish_profile(pointer, "next")
        with ExitStack() as localsim:
            second, receipt = open_profile_feature_store(
                root=root, max_bytes=full, profile=pointer, generation=active, stack=localsim,
            )
            assert receipt["busy_generations"] == 1 and receipt["reclaimed_bytes"] == 0
            assert not second.publish("d" * 64, scores)  # Common quota includes legacy and raw.
            assert second.stats["quota_rejections"] == 1
            assert first.read("c" * 64).equals(scores)

    with ExitStack() as localsim:
        second, receipt = open_profile_feature_store(
            root=root, max_bytes=full, profile=pointer, generation=active, stack=localsim,
        )
        assert receipt["reclaimed_entries"] == 1
        assert full - published_panel_bytes(root) == receipt["reclaimed_bytes"] > 0
        assert second.publish("d" * 64, scores)
        assert second.read("d" * 64).equals(scores)
        assert second.read("c" * 64) is None
    assert raw.read_bytes() == b"sealed retry evidence"
    assert legacy.read("a" * 64).equals(scores)
    assert {row["classification"] for row in inventory_panels(root)} == {
        "legacy_unversioned", "retry_evidence_retained", "managed",
    }


def test_missing_profile_keeps_old_generation_and_preserves_unknown_entries(tmp_path, scores):
    pointer = tmp_path / "active.json"
    root = tmp_path / "store"
    old = _publish_profile(pointer, "previous")
    with ExitStack() as stack:
        first, _ = open_profile_feature_store(
            root=root, max_bytes=1024**2, profile=pointer, generation=old, stack=stack,
        )
        assert first.publish("a" * 64, scores)
        assert first.publish("b" * 64, scores)
        unexpected = first.entries / ("a" * 64) / "foreign.txt"
        unexpected.write_text("unknown owner", encoding="utf-8")
        missing_panel = first.entries / ("b" * 64) / "panel.parquet"
        missing_panel.unlink()  # Interrupted cleanup left its ownership manifest.
    active = _publish_profile(pointer, "next")
    assert sweep_retired_profiles(root, pointer, old)["state"] == "inactive_frozen_profile"
    pointer.write_text("truncated", encoding="utf-8")
    assert sweep_retired_profiles(root, pointer, active)["state"] == "maintenance_unavailable"
    assert generation_root(root, old).is_dir()
    assert _publish_profile(pointer, "next") == active
    receipt = sweep_retired_profiles(root, pointer, active)
    assert receipt["unclassified_entries"] == receipt["reclaimed_entries"] == 1
    assert not missing_panel.parent.exists()
    assert unexpected.read_text(encoding="utf-8") == "unknown owner"
    assert list(inventory_panels(root))[0]["classification"] == "unclassified"


def test_worker_in_another_process_pins_its_generation_until_it_exits(tmp_path, scores):
    pointer = tmp_path / "active.json"
    root = tmp_path / "store"
    old = _publish_profile(pointer, "previous")
    with ExitStack() as stack:
        store, _ = open_profile_feature_store(
            root=root, max_bytes=1024**2, profile=pointer, generation=old, stack=stack,
        )
        assert store.publish("a" * 64, scores)
    ctx = multiprocessing.get_context("spawn")
    in_use, finished = ctx.Event(), ctx.Event()
    worker = ctx.Process(target=_use_generation, args=(root, old, in_use, finished))
    worker.start()
    try:
        assert in_use.wait(10)
        active = _publish_profile(pointer, "next")
        assert sweep_retired_profiles(root, pointer, active)["busy_generations"] == 1
        assert generation_root(root, old).is_dir()
    finally:
        finished.set()
        worker.join(20)
    assert worker.exitcode == 0
    assert sweep_retired_profiles(root, pointer, active)["reclaimed_entries"] == 1
