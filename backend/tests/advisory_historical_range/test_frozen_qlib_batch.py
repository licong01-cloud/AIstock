from datetime import date

import pandas as pd
import pytest

from backend.data_service.frozen_dataset import file_sha256
from backend.services.advisory_historical_range.frozen_qlib_batch import (
    FrozenQlibBatch, prepare_frozen_qe_panel,
)
from backend.services.quantevolver.qe_custom_loaders import ReferencePanelAlpha158Loader


def _index(*pairs):
    return pd.MultiIndex.from_tuples(
        [(pd.Timestamp(day), symbol) for day, symbol in pairs],
        names=["datetime", "instrument"],
    )


def test_native_panel_projects_in_package_order_and_keeps_only_dated_members(tmp_path):
    pytest.importorskip("pyarrow")
    index = _index(
        ("2026-10-28", "000001.SZ"),
        ("2026-10-29", "000001.SZ"),
        ("2026-10-29", "600000.SH"),
        ("2026-10-30", "000001.SZ"),
        ("2026-11-02", "000001.SZ"),
    )
    frame = pd.DataFrame(
        [[value, value * 2] for value in range(len(index))],
        index=index, columns=pd.MultiIndex.from_product([["feature"], ["A", "B"]]),
    )
    panel = tmp_path / "combined_factors_df.parquet"
    frame.to_parquet(panel)
    batch = FrozenQlibBatch.__new__(FrozenQlibBatch)
    batch.start = pd.Timestamp(date(2026, 10, 29))
    batch.end = pd.Timestamp(date(2026, 10, 30))
    batch.pit_index = index[[1, 3]]
    batch.panel_cache, batch.pin_stamps, batch.stage_seconds = {}, {}, {}
    batch.panel_store, batch.cache_scope = None, {}
    batch.cache_stats = {"dynamic_reads": 0}
    digest = file_sha256(panel)

    result = batch._dynamic(panel, digest, ("B", "A"))

    pd.testing.assert_frame_equal(result, frame.iloc[[1, 3], [1, 0]])
    assert batch._dynamic(panel, digest, ("B", "A")) is result
    with panel.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(ValueError, match="panel changed"):
        batch._dynamic(panel, digest, ("B", "A"))


def test_qe_reference_panel_keeps_reference_index_and_rejects_missing_alpha_rows():
    index = _index(("2026-10-29", "000001.SZ"), ("2026-10-30", "600000.SH"))
    dynamic = pd.DataFrame(
        [1.0], index=index[1:],
        columns=pd.MultiIndex.from_tuples([("feature", "custom")]),
    )
    alpha = pd.DataFrame(
        2.0, index=index, columns=pd.MultiIndex.from_product([["feature"], list(range(20))]),
    )

    result = ReferencePanelAlpha158Loader.join_inference_features(dynamic, alpha)

    assert result.index.equals(dynamic.index)
    assert result.columns.equals(alpha.columns.append(dynamic.columns))
    with pytest.raises(ValueError, match="missing_reference_rows"):
        ReferencePanelAlpha158Loader.join_inference_features(dynamic, alpha.iloc[:1])


def test_qe_factor_source_drift_is_rejected_before_preparation(tmp_path):
    producer = tmp_path / "prepare_factors.py"
    producer.write_text("raise AssertionError('must not run')", encoding="utf-8")
    factor = tmp_path / "example.py"
    factor.write_text("original source", encoding="utf-8")
    original_sha = file_sha256(factor)
    factor.write_text("changed source", encoding="utf-8")
    output = tmp_path / "run"

    with pytest.raises(ValueError, match="factor source differs"):
        prepare_frozen_qe_panel(
            dataset=None, producer=producer, producer_sha256=file_sha256(producer),
            factors={"example": (factor, original_sha)}, output_directory=output,
        )

    assert not output.exists()
