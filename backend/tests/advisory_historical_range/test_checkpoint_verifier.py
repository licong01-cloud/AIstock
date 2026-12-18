from copy import deepcopy
from datetime import date
import hashlib
import json
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.inference_engine import InferenceEngine
from backend.services.advisory_historical_range import checkpoint_verifier as verifier
from backend.services.advisory_historical_range.inference_session import PORTABLE_WORKSPACE_ID
from backend.services.advisory_historical_range.input_source_plan import SourcePlanError
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from scripts import strategy_package_live_inference as native


def test_worker_entry_uses_native_output_lease_before_verification(tmp_path, monkeypatch, capsys):
    output = tmp_path / "batch.json"
    output.write_text("immutable checkpoint")
    arguments = ["checkpoint_verifier"]
    for key, value in {"runtime-workspace": str(tmp_path), "historical-plan": "plan.json", "consumer-scope": "ADVISORY",
                       "run-id": "own", "input-revision": "frozen", "temp-root": str(tmp_path),
                       "output-path": str(output), "source-plan-file": "source.json"}.items():
        arguments.extend(["--" + key, value])
    arguments.extend(["--resume", "--historical-read-only", "--portable-workspaces"])
    monkeypatch.setattr(sys, "argv", arguments)
    calls = []
    monkeypatch.setattr(verifier, "verify_complete_checkpoint", lambda args: calls.append(args) or {"new_score_commits": 0})
    with verifier.inference_output_lease(output):
        assert verifier.main() == 1
    assert not calls
    assert "already has a writer" in capsys.readouterr().err
    assert verifier.main() == 0
    assert len(calls) == 1 and output.read_text() == "immutable checkpoint"


def test_receipt_byte_budget_trims_samples_without_losing_count_or_digest():
    revisions = [{"dataset": "数据" * 500, "trade_date": f"2026-12-{i:02d}",
                  "original_revision": 1, "current_revision": 2} for i in range(1, 5)]
    expected = hashlib.sha256(json.dumps(revisions, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    line = verifier._receipt_line({"verified_equivalent_revisions": revisions.copy(),
        "verified_equivalent_revision_count": len(revisions), "verified_equivalent_revision_sha256": expected})
    assert len(line.encode("utf-8")) <= 8192
    receipt = json.loads(line.split("=", 1)[1])
    assert 0 < len(receipt["verified_equivalent_revisions"]) < len(revisions)
    assert receipt["verified_equivalent_revisions"] == revisions[:len(receipt["verified_equivalent_revisions"])]
    assert receipt["verified_equivalent_revision_count"] == len(revisions)
    assert receipt["verified_equivalent_revision_sha256"] == expected


def _capture():
    return {"schema_version": "aistock_input_capture_v1", "start": "2026-12-01", "end": "2026-12-03",
            "ledger_available": True, "snapshot_kind": "REPEATABLE_READ_READ_ONLY",
            "model_compute_in_transaction": False, "input_revision_sha256": "old-ledger",
            "partition_refs": [{"dataset": name, "trade_date": "2026-12-03", "data_revision": 1}
                               for name in (*verifier._DATABASE_PREFETCH_DATASETS, "stk_seasoned")]}


def test_unread_dataset_change_requires_exact_used_pins_and_full_original_frame_proof():
    old = _capture()
    current = deepcopy(old)
    current["partition_refs"][-1]["data_revision"] = 2
    current["input_revision_sha256"] = "new-ledger"
    engine = object.__new__(verifier.DatabaseCheckpointVerifier)
    engine._original_capture = old
    market = pd.DataFrame({"close": [10.0]})
    fundamental = pd.DataFrame({"pe": [15.0]})
    args = dict(universe=["SH600000"], pit=SimpleNamespace(as_dict=lambda: {"generation": 1}),
                start=date(2026, 12, 1), end=date(2026, 12, 3), resolution="frozen_prediction_plan_calendar")
    expected = InferenceEngine._historical_db_frame_proof(market, fundamental, old, **args)
    assert engine._historical_db_frame_proof(market, fundamental, current, **args) == expected
    assert engine._historical_db_frame_proof(market * 2, fundamental, current, **args) != expected
    assert engine._historical_db_frame_proof(market, fundamental * 2, current, **args) != expected
    assert engine._historical_db_frame_proof(market, fundamental, current, **{**args, "universe": ["SH600001"]}) != expected
    with pytest.raises(RuntimeError, match="cannot run model"):
        engine.run_inference()


@pytest.mark.parametrize("change", ["revision", "missing", "duplicate", "no_ledger", "interval"])
def test_used_partition_change_or_unprovable_capture_is_rejected(change):
    old, current = _capture(), _capture()
    if change == "revision":
        current["partition_refs"][0]["data_revision"] = 2
    elif change == "missing":
        current["partition_refs"].pop(0)
    elif change == "duplicate":
        current["partition_refs"].append(deepcopy(current["partition_refs"][0]))
    elif change == "no_ledger":
        current["ledger_available"] = False
    else:
        current["start"] = "2026-12-02"
    with pytest.raises(SourcePlanError):
        verifier._require_same_used_partitions(old, current)


@pytest.mark.parametrize("binding_mode", ["file_then_database", "database_only", "retained_release"])
@pytest.mark.parametrize("tamper", [None, "code", "score", "commit", "receipt", "foreign_run"])
def test_complete_native_retry_preserves_scores_and_checks_identity(tmp_path, monkeypatch, tamper, binding_mode):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    root = tmp_path / "checkpoint"
    root.mkdir()
    clocks = SelectionSignalDayV1(date(2026, 12, 3), date(2026, 12, 3), date(2026, 12, 3))
    row = {**clocks.to_dict(), "runtime_workspace": str(workspace)}
    plan_path = root / "plan.json"
    plan_path.write_text(json.dumps([row]))
    score = native._day_output(root / "batch_dates", clocks, None)
    native._atomic_json(score, {"ok": True, "scores": [{"instrument": "SH600000", "score": 0.1}],
        "universe_count": 1, "source_read_receipts": [], "input_context": {"source_plan_receipt": {"bound": True}},
        "metadata": {"binding": "original-code", "clocks": clocks.to_dict(), "consumer_scope": "ADVISORY",
                     "run_id": "own", "request_id": None, "workspace_content_identity": "original-model",
                     "effective_trade_date": "2026-12-03"}})
    digest = hashlib.sha256(score.read_bytes()).hexdigest()
    native._atomic_json(score.with_name("commit.json"), {"binding": "original-code", "clocks": clocks.to_dict(), "sha256": digest})
    output = root / "batch.json"
    native._atomic_json(output, {"ok": True, "status": "COMPLETE", "binding": "original-code", "consumer_scope": "ADVISORY",
        "run_id": "own" if tamper != "foreign_run" else "other", "workspace_identity_contract": PORTABLE_WORKSPACE_ID,
        "results": [{"trade_date": str(clocks.decision_date), "request_id": None, "output_path": str(score), "sha256": digest}]})
    calls = []
    monkeypatch.setattr(verifier.sources, "load_source_plan", lambda *a, **k: {
        "plan_hash": "source", "file_source": None if binding_mode == "database_only" else {"binding": {}},
    })
    monkeypatch.setattr(verifier.sources, "resolve_prediction_source", lambda *a: {"source": "DATABASE"})
    monkeypatch.setattr(verifier.sources, "input_receipt", lambda *a: {"bound": tamper != "receipt"})
    monkeypatch.setattr(native, "_portable_plan_workspaces", lambda *a: ("original-model",))
    def digest_binding(*args, **kwargs):
        bridge = kwargs["calendar_features"]
        retained = kwargs["retained_release"]
        matched = {
            "file_then_database": bridge and not retained,
            "database_only": not bridge and not retained,
            "retained_release": bridge and retained,
        }[binding_mode]
        return "original-code" if matched and tamper != "code" else "changed-code"

    monkeypatch.setattr(native, "_plan_binding", digest_binding)
    monkeypatch.setattr(verifier.sources, "create_input_session", lambda *a, **k: SimpleNamespace(
        source_plan_route={"source": "DATABASE"}, close=lambda: None))
    monkeypatch.setattr(verifier.DatabaseCheckpointVerifier, "verify_checkpoint", lambda self, **k: calls.append(k["clocks"]))
    if tamper == "score":
        score.write_text("tampered")
    if tamper == "commit":
        score.with_name("commit.json").write_text("{}")
    args = SimpleNamespace(resume=True, historical_read_only=True, portable_workspaces=True, consumer_scope="ADVISORY",
        run_id="own", input_revision="source", temp_root=str(root), output_path=str(output), source_plan_file="source.json",
        historical_plan=str(plan_path), runtime_workspace=str(workspace), dataset_root=None)
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    if tamper:
        with pytest.raises((ValueError, SourcePlanError)):
            verifier.verify_complete_checkpoint(args)
    else:
        for _ in range(2):
            result = verifier.verify_complete_checkpoint(args)
            assert result["verified_scores"] == 1 and result["new_score_commits"] == 0
        assert calls == [clocks, clocks]
    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == before


@pytest.mark.parametrize("change", ["recertified", "scope", "rule", "unvalidated", "regressed", "unknown_metadata"])
def test_used_partition_recertification_needs_full_same_contract_frame_proof(change):
    previous = _capture()
    for row in previous["partition_refs"]:
        row.update(validated_revision=1, validation_status="VALID", validation_id="original",
                   scope_version="scope", rule_version="rule", metadata={"validation": {"state": "VALID"}})
    current = deepcopy(previous)
    leaf = current["partition_refs"][0]
    leaf.update(data_revision=2, validated_revision=2, validation_id="recertified")
    if change == "scope":
        leaf["scope_version"] = "new"
    elif change == "rule":
        leaf["rule_version"] = "new"
    elif change == "unvalidated":
        leaf["validated_revision"] = 1
    elif change == "regressed":
        leaf.update(data_revision=0, validated_revision=0)
    elif change == "unknown_metadata":
        leaf["unrecognized_contract_field"] = "value"
    engine = object.__new__(verifier.DatabaseCheckpointVerifier)
    engine._original_capture = previous
    market = pd.DataFrame({"close": [10.0]})
    fundamentals = pd.DataFrame({"pe": [15.0]})
    args = dict(universe=["SH600000"], pit=SimpleNamespace(as_dict=lambda: {"generation": 1}),
                start=date(2026, 12, 1), end=date(2026, 12, 3), resolution="frozen_prediction_plan_calendar")
    if change != "recertified":
        with pytest.raises(SourcePlanError):
            engine._historical_db_frame_proof(market, fundamentals, current, **args)
    else:
        expected = InferenceEngine._historical_db_frame_proof(market, fundamentals, previous, **args)
        assert engine._historical_db_frame_proof(market, fundamentals, current, **args) == expected
        assert engine.recertified_partitions[0]["current_revision"] == 2
        assert engine._historical_db_frame_proof(market, fundamentals * 2, current, **args) != expected

def test_legacy_locator_is_explicit_runtime_configuration(monkeypatch):
    from pathlib import PurePosixPath
    from backend.services.advisory_historical_range.native_checkpoint_legacy import (
        LEGACY_RELEASE, LEGACY_ROOT_ENV, retained_code_binding,
    )
    current = PurePosixPath("/relocated-checkout")
    relative = "backend/inference_engine.py"
    monkeypatch.setenv(LEGACY_ROOT_ENV, "/original-checkout")
    assert retained_code_binding([current / relative], current) == {
        "/original-checkout/" + relative: LEGACY_RELEASE[relative],
    }
    monkeypatch.delenv(LEGACY_ROOT_ENV)
    assert retained_code_binding([current / relative], current) == {
        "/relocated-checkout/" + relative: LEGACY_RELEASE[relative],
    }
