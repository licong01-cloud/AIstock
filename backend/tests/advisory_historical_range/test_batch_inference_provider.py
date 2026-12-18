from copy import deepcopy
from datetime import date, timedelta
import hashlib
import json
import sys
from types import SimpleNamespace

import pytest

from backend.services.advisory_historical_range.batch_inference_provider import AdvisoryBatchInferenceProvider, _workspace_identity
from backend.services.trading_core.errors import DataUnavailableError
from scripts.strategy_package_live_inference import _atomic_json


def test_worker_error_keeps_exact_cause_and_feature_counts_without_shell_secrets(monkeypatch):
    from backend.services.advisory_historical_range.batch_inference_provider import _worker_failure

    monkeypatch.setenv("TDX_DB_PASSWORD", "sensitive-value")
    details = {"input_rows": 4909, "kept_rows": 0, "dropped_rows": 4909,
               "invalid_column_details": [{"column": "neg_valuation_liquidity_interaction", "invalid_count": 4909}]}
    marker = {"error_type": "ValueError", "reason_code": "ValueError",
              "message": str(("missing features sensitive-value", details)), "shell": "must-not-persist"}
    failure = _worker_failure(SimpleNamespace(stderr="shell PASSWORD=must-not-persist\nAISTOCK_LIVE_INFERENCE_ERROR=" + json.dumps(marker)))
    assert failure["feature_filter"]["kept_rows"] == 0
    assert failure["feature_filter"]["invalid_column_details"] == details["invalid_column_details"]
    assert failure["message"] == "missing features [REDACTED]"
    assert "shell" not in failure
    assert _worker_failure(SimpleNamespace(stderr="unstructured shell sensitive-value")) == {}


@pytest.mark.parametrize("failure", [None, "SOURCE_INPUT_DRIFT", "missing_receipt"])
def test_completed_db_checkpoint_uses_readonly_verifier_and_never_overwrites_index(tmp_path, monkeypatch, failure):
    from backend.services.advisory_historical_range import batch_inference_provider as adapter
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.services.advisory_historical_range.inference_session import PORTABLE_WORKSPACE_ID
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
    from backend.tests.advisory_historical_range.test_input_source_plan import POLICY

    provider, workspace, days, _ = _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(provider, "_execute", AdvisoryBatchInferenceProvider._execute.__get__(provider))
    monkeypatch.setattr(adapter, "_workspace_identity", lambda *a, **k: "frozen-model")
    plan = sources.build_source_plan(mode="DATABASE_ONLY", consumer_scope="ADVISORY", run_id="own",
        trading_calendar=["2026-06-01", *map(str, days)], native_policy=POLICY,
        days=[{**SelectionSignalDayV1(day, day, day).to_dict(), "history_start": "2026-06-01"} for day in days])
    scope = adapter._BatchScope(days=days, run_id="own", source_revision=plan["plan_hash"], source_plan=plan)
    clocks = tuple(SelectionSignalDayV1(day, day, day) for day in days)
    calls = []
    original = None

    def execute(args, **kwargs):
        nonlocal original
        calls.append(args[-1])
        output = next((provider.temporary_root / "ADVISORY").glob("*/*/plan-*.json")).with_name("batch.json")
        if len(calls) == 1:
            assert "checkpoint_verifier" not in args[-1]
            _atomic_json(output, {"ok": True, "status": "COMPLETE", "binding": "original-numerical-code",
                "consumer_scope": "ADVISORY", "run_id": "own", "workspace_identity_contract": PORTABLE_WORKSPACE_ID,
                "results": [{"trade_date": str(day), "request_id": None} for day in days]})
            original = output.read_bytes()
            return SimpleNamespace(returncode=0)
        assert "checkpoint_verifier" in args[-1] and "--resume" in args[-1]
        assert output.read_bytes() == original
        if failure == "SOURCE_INPUT_DRIFT":
            return SimpleNamespace(returncode=1, stdout="", stderr="AISTOCK_LIVE_INFERENCE_ERROR=" + json.dumps({
                "error_type": "SourcePlanError", "reason_code": failure, "failed_stage": "checkpoint_verification"}))
        digest = hashlib.sha256(adapter.Path(adapter.__file__).with_name("checkpoint_verifier.py").read_bytes()).hexdigest()
        receipt = {"verification_contract": "native_database_checkpoint_verification_v1", "verified_scores": len(days),
                   "new_score_commits": 0, "resource_loads": {}, "binding": "original-numerical-code", "verifier_sha256": digest}
        return SimpleNamespace(returncode=0, stderr="", stdout="" if failure else "AISTOCK_HISTORICAL_EXACT_RETRY=" + json.dumps(receipt))

    monkeypatch.setattr(adapter.subprocess, "run", execute)
    root, _ = provider._execute(workspace.workspace_path, clocks, scope)
    if failure:
        with pytest.raises(DataUnavailableError if failure == "SOURCE_INPUT_DRIFT" else ValueError) as rejected:
            provider._execute(workspace.workspace_path, clocks, scope)
        if failure == "SOURCE_INPUT_DRIFT":
            assert rejected.value.context["reason_code"] == failure
            assert rejected.value.context["native_failure"]["failed_stage"] == "checkpoint_verification"
    else:
        provider._execute(workspace.workspace_path, clocks, scope)
    assert (root / "batch.json").read_bytes() == original
    assert len(calls) == 2


def test_multiseed_recertification_receipt_is_bounded_and_parsed_by_provider(tmp_path, monkeypatch, capsys):
    from backend.services.advisory_historical_range import batch_inference_provider as adapter
    from backend.services.advisory_historical_range import checkpoint_verifier as verifier
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.services.advisory_historical_range.inference_session import PORTABLE_WORKSPACE_ID
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
    from backend.tests.advisory_historical_range.test_input_source_plan import POLICY
    from scripts import strategy_package_live_inference as native

    provider, workspace, days, _ = _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(provider, "_execute", AdvisoryBatchInferenceProvider._execute.__get__(provider))
    monkeypatch.setattr(adapter, "_workspace_identity", lambda *a, **k: "frozen-model")
    monkeypatch.setattr(adapter, "win_to_wsl_path", str)
    clocks = tuple(SelectionSignalDayV1(day, day, day) for day in days)
    plan = sources.build_source_plan(mode="DATABASE_ONLY", consumer_scope="ADVISORY", run_id="own",
        trading_calendar=["2026-06-01", *map(str, days)], native_policy=POLICY,
        days=[{**clock.to_dict(), "history_start": "2026-06-01"} for clock in clocks])
    scope = adapter._BatchScope(days=days, run_id="own", source_revision=plan["plan_hash"], source_plan=plan)
    seeds = {f"seed-{i}": workspace.workspace_path for i in range(10)}
    revisions = [{"dataset": "sector_data", "trade_date": str(date(2026, 4, 1) + timedelta(days=i)),
                  "original_revision": 170, "current_revision": 183} for i in range(60)]
    # Same dataset/date but a different revision pair must remain distinct.
    revisions.append({**revisions[0], "current_revision": 184})
    checked = []

    def verify(self, **kwargs):
        checked.append(kwargs["clocks"])
        self.recertified_partitions = revisions

    monkeypatch.setattr(verifier.DatabaseCheckpointVerifier, "verify_checkpoint", verify)
    monkeypatch.setattr(native, "_portable_plan_workspaces", lambda parsed: ("frozen-model",) * len(parsed))
    monkeypatch.setattr(native, "_plan_binding", lambda *a, **k: "original-code")
    monkeypatch.setattr(sources, "input_receipt", lambda *a: {"bound": True})
    monkeypatch.setattr(sources, "create_input_session", lambda source, clock, **kwargs: SimpleNamespace(
        source_plan_route=sources.resolve_prediction_source(source, clock), close=lambda: None))
    receipts = []

    def execute(args, **kwargs):
        plan_path = next((provider.temporary_root / "ADVISORY").glob("*/*/plan-*.json"))
        output = plan_path.with_name("batch.json")
        if not output.exists():
            results = []
            for clock in clocks:
                for seed in seeds:
                    path = native._day_output(output.parent / "batch_dates", clock, seed)
                    _atomic_json(path, {"ok": True, "scores": [{"instrument": "SH600000", "score": 0.1}],
                        "universe_count": 1, "source_read_receipts": [],
                        "input_context": {"source_plan_receipt": {"bound": True}},
                        "metadata": {"binding": "original-code", "clocks": clock.to_dict(),
                            "consumer_scope": "ADVISORY", "run_id": "own", "request_id": seed,
                            "workspace_content_identity": "frozen-model", "effective_trade_date": str(clock.data_cutoff)}})
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                    _atomic_json(path.with_name("commit.json"), {"binding": "original-code", "clocks": clock.to_dict(), "sha256": digest})
                    results.append({"trade_date": str(clock.decision_date), "request_id": seed,
                                    "output_path": str(path), "sha256": digest})
            _atomic_json(output, {"ok": True, "status": "COMPLETE", "binding": "original-code", "consumer_scope": "ADVISORY",
                "run_id": "own", "workspace_identity_contract": PORTABLE_WORKSPACE_ID, "results": results})
            return SimpleNamespace(returncode=0)
        assert "checkpoint_verifier" in args[-1]
        monkeypatch.setattr(sys, "argv", ["checkpoint_verifier", "--runtime-workspace", str(workspace.workspace_path),
            "--historical-plan", str(plan_path), "--consumer-scope", "ADVISORY", "--run-id", "own",
            "--input-revision", plan["plan_hash"], "--temp-root", str(output.parent), "--output-path", str(output),
            "--source-plan-file", str(output.with_name("source-plan.json")), "--resume", "--historical-read-only", "--portable-workspaces"])
        code = verifier.main()
        captured = capsys.readouterr()
        assert code == 0, captured.err
        receipts.append(captured.out.strip())
        return SimpleNamespace(returncode=code, stdout=captured.out, stderr=captured.err)

    monkeypatch.setattr(adapter.subprocess, "run", execute)
    root, _ = provider._execute(workspace.workspace_path, clocks, scope, seed_workspaces=seeds)
    original = {path: path.read_bytes() for path in root.rglob("*.json")}
    provider._execute(workspace.workspace_path, clocks, scope, seed_workspaces=seeds)
    assert len(checked) == 20
    assert {path: path.read_bytes() for path in root.rglob("*.json")} == original
    line, = receipts
    assert len(line.encode("utf-8")) <= 8192
    receipt = json.loads(line.split("=", 1)[1])
    sample = receipt["verified_equivalent_revisions"]
    assert 0 < len(sample) < len(revisions) and sample == revisions[:len(sample)]
    assert receipt["verified_equivalent_revision_count"] == len(revisions)
    assert receipt["verified_equivalent_revision_sha256"] == hashlib.sha256(
        json.dumps(revisions, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert receipt["verified_scores"] == 20 and receipt["new_score_commits"] == 0


def _fixture(tmp_path, monkeypatch):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "manifest.json").write_text('{"primary_assets":{}}', encoding="utf-8")
    (workspace / "factor_order.json").write_text("[]", encoding="utf-8")
    provider = AdvisoryBatchInferenceProvider(temporary_root=tmp_path / "bridge", repo_root=tmp_path)
    days, calls = (date(2026, 6, 2), date(2026, 6, 3)), []
    def execute(workspace, clocks, scope):
        calls.append(clocks)
        root = tmp_path / f"result-{len(calls)}"
        index = {"binding": "bound-code-input", "status": "FAILED", "reason_code": "source_unavailable", "results": []}
        day = clocks[0]
        path = root / "batch_dates" / day.decision_date.isoformat() / "scores.json"
        _atomic_json(path, {"ok": True, "scores": [], "universe_count": 100, "input_context": {}, "source_read_receipts": [],
                            "metadata": {"consumer_scope": "ADVISORY", "run_id": scope.run_id, "clocks": day.to_dict(), "binding": index["binding"]}})
        from backend.infra.wsl_qlib_runner import win_to_wsl_path
        index["results"].append({"trade_date": day.decision_date.isoformat(), "output_path": win_to_wsl_path(str(path)),
                                 "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        return root.resolve(), index
    monkeypatch.setattr(provider, "_execute", execute)
    return provider, SimpleNamespace(workspace_path=workspace), days, calls


def test_native_provider_batch_own_results_partial_failure_and_no_cross_run_reuse(tmp_path, monkeypatch):
    provider, workspace, days, calls = _fixture(tmp_path, monkeypatch)
    with provider.batch_dates(trade_dates=days, run_id="own", source_revision="frozen-catalog"):
        first = provider.run(workspace=workspace, trade_date=days[0], historical_read_only=True)
        first.metadata["clocks"]["data_cutoff"] = "tampered"
        assert provider.run(workspace=workspace, trade_date=days[0], historical_read_only=True).metadata["clocks"]["data_cutoff"] == days[0].isoformat()
        assert first.metadata["inference_batch_status"] == "FAILED" and len(calls) == 1
        with pytest.raises(DataUnavailableError) as incomplete:
            provider.run(workspace=workspace, trade_date=days[1], historical_read_only=True)
        assert incomplete.value.context["reason_code"] == "source_unavailable"
    with provider.batch_dates(trade_dates=days, run_id="another-own", source_revision="frozen-catalog"):
        provider.run(workspace=workspace, trade_date=days[0], historical_read_only=True)
    assert len(calls) == 2
    with pytest.raises(ValueError, match="production"):
        provider.run(workspace=workspace, trade_date=days[0])


def test_date_specific_frozen_members_are_not_reused_for_other_prefetched_days(tmp_path, monkeypatch):
    provider, workspace, days, calls = _fixture(tmp_path, monkeypatch)
    for day in days:
        (workspace.workspace_path / "manifest.json").write_text(json.dumps({"primary_assets": {}, "pit_identity": {
            "mode": "canonical_v2_frozen_candidate", "universe_as_of": day.isoformat(), "universe_codes": ["A"]}}), encoding="utf-8")
        with provider.batch_dates(trade_dates=days, run_id="own", source_revision="frozen-catalog"):
            result = provider.run(workspace=workspace, trade_date=day, historical_read_only=True)
            assert result.metadata["inference_batch_shape"] == "DATE_BOUND_FROZEN_PIT"
    assert len(calls) == 2 and [len(clocks) for clocks in calls] == [1, 1]
    assert [clocks[0].data_cutoff for clocks in calls] == list(days)


def test_source_plan_adapter_preserves_native_cutoffs_and_returns_content_receipt(tmp_path, monkeypatch):
    from backend.services.advisory_historical_range import input_source_plan as sources
    from backend.tests.advisory_historical_range.test_input_source_plan import POLICY, _payload
    provider, workspace, days, calls = _fixture(tmp_path, monkeypatch)
    plan = sources.build_source_plan(mode="DATABASE_ONLY", consumer_scope="ADVISORY", run_id="own",
        trading_calendar=["2026-06-01", "2026-06-02", "2026-06-03"], native_policy=POLICY,
        days=[{"decision_date": str(d), "data_cutoff": "2026-06-01" if i == 0 else "2026-06-02",
               "target_trade_date": str(d), "history_start": "2026-06-01"} for i, d in enumerate(days)])
    original = provider._execute
    def execute(workspace, clocks, scope):
        assert scope.source_plan == plan
        root, index = original(workspace, clocks, scope)
        path = root / "batch_dates" / str(clocks[0].decision_date) / "scores.json"
        payload = json.loads(path.read_bytes())
        route = sources.resolve_day_source(plan, clocks[0])
        content = _payload(route)
        content["metadata"].update(payload["metadata"])
        content["input_context"]["source_plan_receipt"] = sources.input_receipt(route, content)
        _atomic_json(path, content)
        index["results"][0]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return root, index
    monkeypatch.setattr(provider, "_execute", execute)
    with provider.batch_dates(trade_dates=days, run_id="own", source_revision=plan["plan_hash"], source_plan=plan):
        result = provider.run(workspace=workspace, trade_date=days[0], cutoff_date=date(2026, 6, 1), historical_read_only=True)
        assert result.input_context["source_plan_receipt"]["route"]["plan_hash"] == plan["plan_hash"]
        assert [v.data_cutoff for v in calls[0]] == [date(2026, 6, 1), date(2026, 6, 2)]
        with pytest.raises(ValueError, match="cutoff"):
            provider.run(workspace=workspace, trade_date=days[0], cutoff_date=days[0], historical_read_only=True)
    with pytest.raises(ValueError, match="revision"):
        with provider.batch_dates(trade_dates=days, run_id="own", source_revision="wrong", source_plan=plan):
            pytest.fail("mismatched source must not run")


def test_new_identity_and_factor_code_change_do_not_reuse_wrong_native_score(tmp_path, monkeypatch):
    _, workspace, _, _ = _fixture(tmp_path, monkeypatch)
    root = workspace.workspace_path
    factor = tmp_path / "factor.py"
    factor.write_text("value = 1", encoding="utf-8")
    entry = root / "entry.py"
    entry.write_text("# \u56e0\u5b50\n_FACTOR_FILES = " + repr({"new-factor-not-in-old-packages": str(factor)}), encoding="utf-8")
    manifest = {"primary_assets": {"factor_entry_relpath": "entry.py"}, "diagnostics": {"package_manifest_sha256": "a" * 64}}
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    first = _workspace_identity(root)
    # A relocated source with identical bytes is the SAME algorithm, not a
    # repeated expensive batch for every fresh native workspace nonce.
    other = tmp_path / "same_factor_other_path.py"
    other.write_bytes(factor.read_bytes())
    entry.write_text("# \u56e0\u5b50\n_FACTOR_FILES = " + repr({"new-factor-not-in-old-packages": str(other)}), encoding="utf-8")
    from unittest.mock import patch

    # Parsing supplies source spans; identity must survive interpreter-specific
    # differences in pretty-printing the same parsed representation.
    with patch("ast.dump", side_effect=AssertionError("AST representation is platform-specific")):
        assert _workspace_identity(root) == first
    other.write_text("value = 2", encoding="utf-8")
    assert _workspace_identity(root) != first
    changed = deepcopy(manifest)
    changed["diagnostics"]["package_manifest_sha256"] = "b" * 64
    (root / "manifest.json").write_text(json.dumps(changed), encoding="utf-8")
    assert _workspace_identity(root) != first


@pytest.mark.parametrize("wrong_workspace", [False, True])
def test_advisory_seed_roster_executes_once_and_reads_only_its_own_workspace(tmp_path, monkeypatch, wrong_workspace):
    from backend.infra.wsl_qlib_runner import win_to_wsl_path
    from backend.services.advisory_historical_range import batch_inference_provider as adapter

    provider, first, days, _ = _fixture(tmp_path, monkeypatch)
    # Restore production transport. Only the external WSL response is supplied here.
    monkeypatch.setattr(provider, "_execute", AdvisoryBatchInferenceProvider._execute.__get__(provider))
    second_path = tmp_path / "another-model"
    second_path.mkdir()
    (second_path / "manifest.json").write_bytes((first.workspace_path / "manifest.json").read_bytes())
    (second_path / "factor_order.json").write_bytes((first.workspace_path / "factor_order.json").read_bytes())
    paths = {"seed-one": first, "seed-two": SimpleNamespace(workspace_path=second_path)}
    for prepared in paths.values():
        workspace = prepared.workspace_path
        manifest_path = workspace / "manifest.json"
        manifest = json.loads(manifest_path.read_bytes())
        manifest["primary_assets"]["dataset_processor_relpath"] = "processor.pkl"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        (workspace / "processor.pkl").write_bytes(b"same frozen preprocessor")
    requests_seen = []

    def execute(args, **kwargs):
        roots = list((provider.temporary_root / "ADVISORY").glob("*/*/plan.json"))
        assert len(roots) == 1
        plan_path = roots[0]
        requests = json.loads(plan_path.read_bytes())
        requests_seen.extend(requests)
        rows = []
        for i, row in enumerate(requests):
            seed = row["request_id"]
            target = plan_path.parent / "batch_dates" / row["decision_date"] / hashlib.sha256(seed.encode()).hexdigest() / "scores.json"
            _atomic_json(target, {
                "ok": True, "scores": [{"instrument": "SH600000", "score": i}], "universe_count": 100,
                "input_context": {}, "source_read_receipts": [],
                "metadata": {"consumer_scope": "ADVISORY", "run_id": "owned",
                    "binding": "owned-source", "request_id": seed,
                    "clocks": {k: row[k] for k in ("decision_date", "data_cutoff", "target_trade_date")},
                    "runtime_workspace": (
                        requests[0]["runtime_workspace"] if i == 1 and wrong_workspace else row["runtime_workspace"]
                    )},
            })
            rows.append({"trade_date": row["decision_date"], "request_id": seed,
                         "output_path": win_to_wsl_path(str(target)), "sha256": hashlib.sha256(target.read_bytes()).hexdigest()})
        _atomic_json(plan_path.parent / "batch.json", {
            "status": "COMPLETE", "ok": True, "binding": "owned-source",
            "consumer_scope": "ADVISORY", "run_id": "owned", "results": rows,
        })
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(adapter.subprocess, "run", execute)
    with provider.batch_dates(trade_dates=days, run_id="owned", source_revision="frozen"):
        if wrong_workspace:
            with pytest.raises(ValueError, match="identity mismatch"):
                provider.run_seed_batch(workspaces=paths, trade_date=days[0])
        else:
            found = provider.run_seed_batch(workspaces=paths, trade_date=days[0])
            assert list(found) == list(paths)
            assert [found[k].scores[0]["score"] for k in paths] == [0, 1]
            assert all(value.metadata["inference_batch_shape"] == "NATIVE_SEED_BATCH" for value in found.values())
            # Native package preparation creates new workspaces for each day,
            # including an independent byte-identical processor copy.
            from shutil import copytree

            next_day = {}
            for seed, prepared in paths.items():
                copied_workspace = tmp_path / f"next-day-{seed}"
                copytree(prepared.workspace_path, copied_workspace)
                next_day[seed] = SimpleNamespace(workspace_path=copied_workspace)
            following = provider.run_seed_batch(workspaces=next_day, trade_date=days[1])
            assert [following[k].scores[0]["score"] for k in paths] == [2, 3]
            (next_day["seed-one"].workspace_path / "processor.pkl").write_bytes(b"changed frozen processor")
            assert _workspace_identity(next_day["seed-one"].workspace_path) != _workspace_identity(first.workspace_path)
    assert [row["request_id"] for row in requests_seen] == list(paths) * 2
    assert [row["decision_date"] for row in requests_seen] == [str(day) for day in days for _ in paths]


def test_resume_uses_original_native_block_for_the_remaining_dates():
    from contextlib import contextmanager

    from backend.services.advisory_historical_range.candidate_producer import HistoricalRangeCandidateProducer

    dates = tuple(date(2026, 6, day) for day in range(1, 6))
    scopes = []

    @contextmanager
    def batch_dates(*, trade_dates, **kwargs):
        scopes.append(trade_dates)
        yield

    request = SimpleNamespace(resolved_request=SimpleNamespace(date_plan=SimpleNamespace(ordered_trade_dates=dates)))
    producer = SimpleNamespace(
        _batch_inference_provider=SimpleNamespace(batch_dates=batch_dates),
        produce=lambda **kw: SimpleNamespace(candidate_artifact_ref=kw["decision_trade_date"]),
    )
    found = list(HistoricalRangeCandidateProducer._produce_prediction_blocks(
        producer, request_payload=request, research_program_id="program",
        missing_dates=dates[1:], block_size=2, request_artifact_ref=None,
        plan={"run_id": "advisory-run", "plan_hash": "frozen-plan", "routes": [
            {"decision_date": str(day), "source": "DATASET_FILES", "file_binding_hash": "frozen-files"}
            if n < 2 else {"decision_date": str(day), "source": "DATABASE"}
            for n, day in enumerate(dates)
        ]},
    ))
    assert scopes == [dates[:2], dates[2:4], dates[4:]]
    assert found == [(day, day) for day in dates[1:]]

def test_native_worker_reserves_memory_before_second_child_starts(monkeypatch):
    from threading import Event, Thread
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.batch_inference_provider import native_worker_slot

    monkeypatch.setattr("psutil.virtual_memory", lambda: SimpleNamespace(available=15 * 1024**3))
    waiting, started = Event(), Event()

    def second():
        waiting.set()
        with native_worker_slot():
            started.set()

    with native_worker_slot():
        thread = Thread(target=second)
        thread.start()
        assert waiting.wait(1)
        assert not started.wait(0.1)
    assert started.wait(1)
    thread.join()
