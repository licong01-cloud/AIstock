from copy import deepcopy

import pytest

from backend.services.advisory_historical_range.input_source_plan import SourcePlanError
from backend.services.advisory_historical_range.source_evidence import compact_input_capture, read_input_capture


def test_capture_is_saved_once_and_can_be_reconstructed_and_verified(tmp_path):
    original = {"input_capture": {"ledger_available": True, "readiness_binding_sha256": "original",
                                  "partition_refs": [{"partition": "2026-11-02", "data_revision": 2}]}}
    first = deepcopy(original)
    second = deepcopy(original)
    compact_input_capture(tmp_path, first)
    compact_input_capture(tmp_path, second)
    assert first == second
    sidecar, = (tmp_path / "input-captures").iterdir()
    assert read_input_capture(tmp_path, first) == original["input_capture"]
    assert read_input_capture(tmp_path, original) == original["input_capture"]
    second["input_capture"]["readiness_binding_sha256"] = "different"
    with pytest.raises(SourcePlanError, match="SOURCE_CAPTURE_ARTIFACT_CHANGED"):
        read_input_capture(tmp_path, second)
    sidecar.write_bytes(b"damaged")
    with pytest.raises(SourcePlanError, match="SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE"):
        read_input_capture(tmp_path, first)
