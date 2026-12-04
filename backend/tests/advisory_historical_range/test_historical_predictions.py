from datetime import date
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from backend.services.advisory_historical_range.historical_predictions import (
    HistoricalScores,
    align_qe_prediction_instruments,
    capture_historical_scores,
    historical_scores,
    load_qe_prediction_range,
    publish_prediction_day,
    publish_prediction_range,
    stage_historical_scores,
)
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1


@pytest.mark.parametrize("scope", ["ADVISORY", "LOCALSIM"])
def test_native_prediction_range_round_trips_without_relabelling_score_dates(tmp_path, scope):
    dates = (date(2026, 10, 30), date(2026, 11, 2))
    cutoffs = (date(2026, 10, 29), dates[0]) if scope == "LOCALSIM" else dates
    dtype = "float32" if scope == "LOCALSIM" else "float64"
    first_score = float(np.float32(-0.12345678901234567)) if dtype == "float32" else -0.12345678901234567
    refs = []
    for decision_day, cutoff in zip(dates, cutoffs):
        artifact = SimpleNamespace(
            package_id="package", manifest_sha256="manifest", trade_date=decision_day, runtime_config_hash="config",
            source_revision_set_hash="source", artifact_input_context_hash="context", score_count=1,
            scores_json=[{"symbol": "000001.SZ", "score": 0.25}],
            metadata={"artifact_input_context": {"score_trade_date": str(cutoff)}},
        )
        request = {
            "root": tmp_path, "scope": scope, "run_id": "run", "plan_hash": "plan",
            "clocks": SelectionSignalDayV1(decision_day, cutoff, decision_day), "artifact": artifact,
            "scores": HistoricalScores((("600000.SH", first_score), ("000001.SZ", 0.25)), dtype),
        }
        ref = publish_prediction_day(**request)
        assert publish_prediction_day(**request) == ref
        refs.append(ref)

    binding = {"root": tmp_path, "scope": scope, "run_id": "run", "plan_hash": "plan",
               "package_id": "package", "manifest_sha256": "manifest", "decision_dates": dates}
    ref = publish_prediction_range(**binding, references=refs)
    request = {"root": tmp_path, "manifest_path": tmp_path / ref["path"], "expected_sha256": ref["sha256"]}
    frame = load_qe_prediction_range(**request)
    assert list(frame.index.names) == ["datetime", "instrument"]
    assert list(frame.index.get_level_values("datetime").date) == [day for day in cutoffs for _ in range(2)]
    assert list(frame.index.get_level_values("instrument")) == ["SH600000", "SZ000001"] * 2
    assert str(frame["score"].dtype) == dtype
    assert list(frame["score"]) == [first_score, 0.25] * 2
    with pytest.raises(ValueError, match="every requested day"):
        publish_prediction_range(**binding, references=refs[:-1])
    foreign = publish_prediction_range(**{**binding, "run_id": "another_run"}, references=refs)
    with pytest.raises(ValueError, match="owner/source/clock"):
        load_qe_prediction_range(root=tmp_path, manifest_path=tmp_path / foreign["path"],
                                 expected_sha256=foreign["sha256"])
    with pytest.raises(ValueError, match="manifest hash mismatch"):
        load_qe_prediction_range(**{**request, "expected_sha256": "0" * 64})
    day_path = tmp_path / Path(refs[1]["path"])
    day_path.write_bytes(day_path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="content hash mismatch"):
        load_qe_prediction_range(**request)


def test_score_capture_is_scoped_and_preserves_the_full_pre_topk_panel():
    artifact = SimpleNamespace(package_id="package", manifest_sha256="manifest", trade_date=date(2026, 4, 8),
                               runtime_config_hash="config", artifact_input_context_hash="context", score_count=1)
    rows = [("600000.SH", 0.75), ("000001.SZ", 0.25)]
    with capture_historical_scores(enabled=True):
        stage_historical_scores(artifact, iter(rows))
        assert historical_scores(artifact) == HistoricalScores(tuple(rows), "float64")
        with capture_historical_scores(enabled=False):
            assert historical_scores(artifact) is None
        assert historical_scores(artifact) == HistoricalScores(tuple(rows), "float64")
    assert historical_scores(artifact) is None


def test_qe_bridge_uses_the_provider_label_symbol_and_rejects_ambiguous_aliases():
    day = pd.Timestamp("2026-04-07")
    index_names = ["datetime", "instrument"]
    predictions = pd.DataFrame({"score": [0.75, 0.25]},
                               index=pd.MultiIndex.from_tuples([(day, "SH600000"), (day, "SZ000001")], names=index_names))
    label_index = pd.MultiIndex.from_tuples([(day, "SH600000"), (day, "000001.SZ")], names=index_names)
    aligned = align_qe_prediction_instruments(predictions, pd.DataFrame(index=label_index))
    assert list(aligned.index) == [(day, "000001.SZ"), (day, "SH600000")]
    assert list(aligned["score"]) == [0.25, 0.75]
    ambiguous = pd.MultiIndex.from_tuples([(day, "SH600000"), (day, "600000.SH")], names=index_names)
    with pytest.raises(ValueError, match="ambiguous"):
        align_qe_prediction_instruments(predictions, pd.DataFrame(index=ambiguous))
