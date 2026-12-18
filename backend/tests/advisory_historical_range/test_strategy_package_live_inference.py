from __future__ import annotations

import json
import sys
from datetime import date

import pandas as pd
import pytest

from scripts import strategy_package_live_inference as runner


class _Engine:
    universe_count = 5000
    captured = None

    def __init__(self, **kwargs) -> None:
        self.last_inference_receipt = None

    def run_inference(self, **kwargs):  # noqa: ANN003, ANN201
        type(self).captured = kwargs
        self.last_inference_receipt = {
            "universe_count": self.universe_count,
            "source_read_receipts": [{"source_role": "pit_universe", "content_hash": "a" * 64}],
            "input_context": {"universe_input_hash": "b" * 64},
        }
        return pd.DataFrame(
            index=pd.MultiIndex.from_arrays(
                [pd.to_datetime([]), []],
                names=["datetime", "instrument"],
            ),
            columns=["score"],
        )


def test_historical_runner_uses_explicit_read_only_and_task_diagnostic_path(tmp_path, monkeypatch) -> None:  # noqa: ANN001
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    output = tmp_path / "result" / "scores.json"
    monkeypatch.setattr(runner, "InferenceEngine", _Engine)
    monkeypatch.setattr(runner, "_patch_strategy_package_data_window", lambda: None)
    monkeypatch.setattr(runner, "_configure_temporary_root", lambda value: tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "strategy_package_live_inference.py",
            "--runtime-workspace",
            str(workspace),
            "--trade-date",
            date(2026, 6, 2).isoformat(),
            "--output-path",
            str(output),
            "--historical-read-only",
        ],
    )

    assert runner.main() == 0
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["scores"] == []
    assert _Engine.captured["persist_signals"] is False
    assert _Engine.captured["universe_ensure"] is False
    assert _Engine.captured["allow_external_market_fallback"] is False
    assert _Engine.captured["use_selection_data_cache"] is False
    assert _Engine.captured["diagnostic_output_path"] == str(
        output.parent / "diagnostics" / "qe_diagnosis.txt"
    )


def test_historical_runner_rejects_empty_universe_as_valid_empty(tmp_path, monkeypatch) -> None:  # noqa: ANN001
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    output = tmp_path / "scores.json"
    monkeypatch.setattr(_Engine, "universe_count", 0)
    monkeypatch.setattr(runner, "InferenceEngine", _Engine)
    monkeypatch.setattr(runner, "_patch_strategy_package_data_window", lambda: None)
    monkeypatch.setattr(runner, "_configure_temporary_root", lambda value: tmp_path)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "strategy_package_live_inference.py",
            "--runtime-workspace",
            str(workspace),
            "--trade-date",
            "2026-06-02",
            "--output-path",
            str(output),
            "--historical-read-only",
        ],
    )

    with pytest.raises(RuntimeError, match="empty universe"):
        runner.main()


def test_current_runner_derives_diagnostic_path_from_repo_working_directory(tmp_path, monkeypatch) -> None:  # noqa: ANN001
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    output = tmp_path / "result" / "scores.json"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(runner, "InferenceEngine", _Engine)
    monkeypatch.setattr(runner, "_patch_strategy_package_data_window", lambda: None)
    monkeypatch.setattr(runner, "_configure_temporary_root", lambda value: tmp_path)
    monkeypatch.setattr(runner, "_score_rows_from_frame", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "strategy_package_live_inference.py",
            "--runtime-workspace",
            str(workspace),
            "--trade-date",
            "2026-06-02",
            "--output-path",
            str(output),
        ],
    )

    assert runner.main() == 0
    assert _Engine.captured["diagnostic_output_path"] == str(
        tmp_path / "debug_tools" / "qe_diagnosis.txt"
    )
    assert _Engine.captured["persist_signals"] is True


@pytest.mark.parametrize("historical", [False, True])
def test_bound_daily_runner_retains_pinned_database_capture(tmp_path, monkeypatch, historical):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    binding = {"data_date": "2026-10-28", "binding_sha256": "a" * 64}
    manifest = {"input_readiness": binding}
    (workspace / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    constructor = {}

    class BoundEngine(_Engine):
        def __init__(self, **kwargs):
            constructor.update(kwargs)
            super().__init__(**kwargs)

        def run_inference(self, **kwargs):
            super().run_inference(**kwargs)
            return pd.DataFrame({"score": [1.0]}, index=pd.MultiIndex.from_tuples(
                [(pd.Timestamp(kwargs["cutoff_date"]), "SH600001")], names=["datetime", "instrument"]))

    def forbidden_session(*args, **kwargs):
        pytest.fail("readiness-bound daily input must retain the engine's pinned capture")

    monkeypatch.setattr(runner, "InferenceEngine", BoundEngine)
    monkeypatch.setattr(runner, "_input_session", forbidden_session)
    monkeypatch.setattr(runner, "_configure_temporary_root", lambda value: tmp_path)
    monkeypatch.chdir(tmp_path)
    argv = ["runner", "--runtime-workspace", str(workspace), "--trade-date", "2026-10-29",
            "--cutoff-date", "2026-10-28", "--output-path", str(tmp_path / "scores.json")]
    monkeypatch.setattr(sys, "argv", argv + (["--historical-read-only"] if historical else []))
    assert runner.main() == 0
    assert constructor["input_session"] is None
    assert constructor["fundamental_reader"] is runner._strategy_package_fundamental_reader
    assert BoundEngine.captured["cutoff_date"].date() == date(2026, 10, 28)
    assert BoundEngine.captured["persist_signals"] is (not historical)
    assert BoundEngine.captured["allow_external_market_fallback"] is False
    assert json.loads((workspace / "manifest.json").read_text(encoding="utf-8")) == manifest
    monkeypatch.setattr(sys, "argv", argv + ["--historical-read-only", "--dataset-binding", "foreign.json"])
    with pytest.raises(SystemExit):
        runner.main()


def _batch_args(tmp_path, monkeypatch, plan):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "manifest.json").write_text(json.dumps({"primary_assets": {}}), encoding="utf-8")
    (workspace / "factor_order.json").write_text("[]", encoding="utf-8")
    from backend.services.advisory_historical_range.inference_inputs import InferenceInputSession
    monkeypatch.setattr(runner, "database_input_session", lambda **kwargs: InferenceInputSession(**kwargs))
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    output = tmp_path / "batch.json"
    monkeypatch.setattr(runner, "_configure_temporary_root", lambda value: tmp_path)
    monkeypatch.setattr(runner, "_patch_strategy_package_data_window", lambda: None)
    monkeypatch.setattr(sys, "argv", [
        "strategy_package_live_inference.py", "--runtime-workspace", str(workspace),
        "--historical-plan", str(plan_path), "--historical-read-only", "--temp-root", str(tmp_path),
        "--output-path", str(output), "--run-id", "test-owned-run", "--input-revision", "fixture-immutable-v1",
    ])
    return output


def test_bound_daily_static_reader_preserves_chip_gaps_and_other_slow_fields(monkeypatch):
    from backend.data_service import qe_data_service as data
    from backend.services.data_integrity.advisory_scope import verify_missing_chip_values
    index = pd.MultiIndex.from_product([pd.to_datetime(["2026-05-19", "2026-05-20"]),
                                       ["SZ000663"]], names=["datetime", "instrument"])
    frames = {
        "load_daily_basic": pd.DataFrame({"db_pe": [1., 2.]}, index=index),
        "load_bak_basic": pd.DataFrame({"bb_total_share": [100., float("nan")]}, index=index),
        "load_cyq_perf": pd.DataFrame({"cp_winner_rate": [0.4, float("nan")]}, index=index),
        "load_daily_pv": pd.DataFrame({"close": [10., 11.]}, index=index),
    }
    for name in ("load_daily_basic", "load_moneyflow", "load_bak_basic", "load_cyq_perf",
                 "load_sector_data", "load_margin_detail", "load_daily_pv"):
        monkeypatch.setattr(data, name, lambda *a, _name=name, **kw: frames.get(_name, pd.DataFrame()).copy())
    monkeypatch.setattr(data, "compute_moneyflow_derived_factors", lambda *a: pd.DataFrame())
    monkeypatch.setattr(data, "compute_daily_basic_precomputed_factors", lambda *a: pd.DataFrame())
    args = dict(universe=["000663.SZ"], start_date=date(2026, 5, 19), end_date=date(2026, 5, 20))
    raw = runner._strategy_package_fundamental_reader(**args)
    assert pd.isna(raw.loc[index[1], "cp_winner_rate"])
    assert raw.loc[index[1], "bb_total_share"] == 100.
    verify_missing_chip_values({"partition_refs": [{"fact_date": "2026-05-20",
        "consumer_projection": {"missing_as_nan": ["000663.SZ"]}}]}, raw)
    legacy = data.build_static_factors(args["universe"], args["start_date"], args["end_date"], asof_fill_slow_static=True)
    assert legacy.loc[index[1], "cp_winner_rate"] == 0.4


def test_batch_runner_reuses_one_session_and_keeps_full_daily_receipts(tmp_path, monkeypatch):
    output = _batch_args(tmp_path, monkeypatch, [
        {"trade_date": "2026-06-02", "cutoff_date": "2026-06-01"},
        {"trade_date": "2026-06-03", "cutoff_date": "2026-06-02"},
    ])
    sessions, requests = [], []

    class BatchEngine(_Engine):
        def __init__(self, *, resource_session, **kwargs):
            super().__init__()
            sessions.append(resource_session)

        def run_inference(self, **kwargs):
            super().run_inference(**kwargs)
            requests.append(kwargs)
            return pd.DataFrame({"score": [1.0, 2.0]}, index=pd.MultiIndex.from_product(
                [[pd.Timestamp(kwargs["cutoff_date"])], ["SH600001", "SZ000002"]], names=["datetime", "instrument"],
            ))

    monkeypatch.setattr(runner, "InferenceEngine", BatchEngine)
    assert runner.main() == 0
    index = json.loads(output.read_text(encoding="utf-8"))
    assert index["ok"] is True and index["status"] == "COMPLETE"
    assert len(sessions) == 1 and sessions[0].cache_bytes == 0
    assert [request["trade_date"].date().isoformat() for request in requests] == ["2026-06-02", "2026-06-03"]
    for request, result in zip(requests, index["results"], strict=True):
        assert all(request[key] is False for key in ("persist_signals", "universe_ensure", "allow_external_market_fallback", "use_selection_data_cache"))
        payload = json.loads(runner.Path(result["output_path"]).read_text(encoding="utf-8"))
        assert payload["source_read_receipts"] == [{"source_role": "pit_universe", "content_hash": "a" * 64}]
        assert payload["input_context"] == {"universe_input_hash": "b" * 64}
        assert [row["symbol"] for row in payload["scores"]] == ["SZ000002", "SH600001"]


def test_batch_failure_stops_dates_and_does_not_publish_complete(tmp_path, monkeypatch):
    output = _batch_args(tmp_path, monkeypatch, [{"trade_date": day} for day in ("2026-06-02", "2026-06-03", "2026-06-04")])
    requests = []

    class FailingEngine(_Engine):
        def __init__(self, *, resource_session, **kwargs):
            super().__init__()

        def run_inference(self, **kwargs):
            requests.append(kwargs["trade_date"].date().isoformat())
            if len(requests) == 2:
                raise ValueError("unavailable historical input")
            return super().run_inference(**kwargs)

    monkeypatch.setattr(runner, "InferenceEngine", FailingEngine)
    with pytest.raises(ValueError, match="unavailable historical input"):
        runner.main()
    index = json.loads(output.read_text(encoding="utf-8"))
    assert index["ok"] is False and index["status"] == "FAILED"
    assert len(index["results"]) == 1 and requests == ["2026-06-02", "2026-06-03"]


def test_exact_resume_handles_publish_before_commit_and_rejects_foreign_or_changed_input(tmp_path, monkeypatch):
    output = _batch_args(tmp_path, monkeypatch, [{"trade_date": "2026-06-02"}, {"trade_date": "2026-06-03"}])
    calls, written = [], []
    class Engine(_Engine):
        def run_inference(self, **kwargs):
            calls.append(kwargs["trade_date"].date())
            return super().run_inference(**kwargs)
    monkeypatch.setattr(runner, "InferenceEngine", Engine)
    native_write = runner._atomic_json
    def crash(path, payload):
        if path.name == "commit.json" and not written:
            written.append(path)
            raise OSError("publish-before-commit interruption")
        native_write(path, payload)
    monkeypatch.setattr(runner, "_atomic_json", crash)
    with pytest.raises(OSError, match="interruption"):
        runner.main()
    assert json.loads(output.read_text(encoding="utf-8"))["status"] == "FAILED"
    monkeypatch.setattr(runner, "_atomic_json", native_write)
    monkeypatch.setattr(sys, "argv", sys.argv + ["--resume"])
    assert runner.main() == 0
    assert calls == [date(2026, 6, 2), date(2026, 6, 3)]  # No duplicate model invocation/publication.
    assert runner.main() == 0 and len(calls) == 2
    original = list(sys.argv)
    monkeypatch.setattr(sys, "argv", original + ["--consumer-scope", "LOCALSIM"])
    with pytest.raises(ValueError, match="identity changed"):
        runner.main()
    # Change the source revision, not the old completed result.
    changed = original.copy()
    changed[changed.index("--input-revision") + 1] = "changed-source-v2"
    monkeypatch.setattr(sys, "argv", changed)
    with pytest.raises(ValueError, match="identity changed"):
        runner.main()




@pytest.mark.parametrize("owner", ["ADVISORY", "LOCALSIM"])
def test_planned_batch_recovers_committed_seeds_before_daily_index_update(tmp_path, monkeypatch, capsys, owner):
    from hashlib import sha256
    from backend.services.advisory_historical_range.inference_inputs import InferenceInputSession

    dates = ["2026-06-02", "2026-06-02", "2026-06-03"]
    output = _batch_args(tmp_path, monkeypatch, [
        {"trade_date": day, "request_id": f"seed-{number}"} for number, day in enumerate(dates)
    ])
    monkeypatch.setattr(sys, "argv", sys.argv + ["--source-plan-file", str(tmp_path / "source.json"),
                                                "--consumer-scope", owner])
    monkeypatch.setattr(runner.source_plans, "load_source_plan", lambda *a, **k: {
        "plan_hash": "fixture-immutable-v1", "file_source": None,
    })
    monkeypatch.setattr(runner.source_plans, "resolve_prediction_source", lambda *a: {"source": "DATABASE"})
    monkeypatch.setattr(runner.source_plans, "create_input_session",
                        lambda *a, **k: InferenceInputSession(consumer_scope=owner, run_id="test-owned-run",
                                                              source_identity="fixture-immutable-v1"))
    monkeypatch.setattr(runner, "_bind_source_receipt", lambda *a: None)
    monkeypatch.setattr(runner, "_verify_planned_retry", lambda *a: None)
    monkeypatch.setattr(runner, "InferenceEngine", _Engine)
    prepared = []

    def prepare(engine, workspace, decision, cutoff, *a, **k):
        prepared.append(decision)
        return cutoff, {"ok": True, "universe_count": 1, "input_context": {},
                        "source_read_receipts": [], "metadata": {"inference_performance": None, "effective_trade_date": cutoff}}

    class Batch:
        views = {}
        bytes = 0

        def __init__(self, scratch):
            pass

        def add(self, cutoff):
            return cutoff

        def score(self, requests, **k):
            for ordinal, cutoff in requests.items():
                index = pd.MultiIndex.from_tuples([(pd.Timestamp(cutoff), "000001.SZ")], names=["datetime", "instrument"])
                yield ordinal, pd.DataFrame({"score": [0.125]}, index=index), 0.

    monkeypatch.setattr(runner, "_run_request", prepare)
    monkeypatch.setattr(runner, "HistoricalFeatureBatch", Batch)
    original = runner._atomic_json

    def interrupt(path, payload, **kwargs):
        if path == output and len(payload["results"]) == 2:
            raise KeyboardInterrupt
        return original(path, payload, **kwargs)

    monkeypatch.setattr(runner, "_atomic_json", interrupt)
    with pytest.raises(KeyboardInterrupt):
        runner.main()
    assert not json.loads(output.read_bytes())["results"]
    committed = {p: (sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns)
                 for p in tmp_path.rglob("commit.json")}
    assert len(committed) == 2
    monkeypatch.setattr(runner, "_atomic_json", original)
    monkeypatch.setattr(sys, "argv", sys.argv + ["--resume"])
    assert runner.main() == 0
    done = json.loads(output.read_bytes())
    assert done["status"] == "COMPLETE"
    assert [r["trade_date"] for r in done["results"]] == dates
    assert prepared == [*dates, dates[-1]]
    assert all((sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns) == stamp for p, stamp in committed.items())
    sealed = output.read_bytes(), output.stat().st_mtime_ns
    assert runner.main() == 0
    assert (output.read_bytes(), output.stat().st_mtime_ns) == sealed
    assert prepared == [*dates, dates[-1]]
    result = capsys.readouterr().out.split("AISTOCK_HISTORICAL_EXACT_RETRY=")[-1]
    retry = json.loads(result)
    assert retry["verified_scores"] == 3
    assert retry["resource_loads"] == retry["new_score_commits"] == 0

    marker = next(iter(committed))
    marker.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="checkpoint commit"):
        runner.main()
    assert (output.read_bytes(), output.stat().st_mtime_ns) == sealed


def test_retained_release_rejects_truncated_complete_index_before_scoring(tmp_path, monkeypatch):
    from hashlib import sha256
    from backend.services.advisory_historical_range.inference_session import PORTABLE_WORKSPACE_ID
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1

    output = _batch_args(tmp_path, monkeypatch, [{"trade_date": day} for day in ("2026-06-02", "2026-06-03")])
    monkeypatch.setattr(sys, "argv", sys.argv + ["--source-plan-file", str(tmp_path / "source.json"),
                                                "--portable-workspaces", "--resume"])
    monkeypatch.setattr(runner.source_plans, "load_source_plan", lambda *a, **k: {
        "plan_hash": "fixture-immutable-v1", "file_source": None,
    })
    monkeypatch.setattr(runner.source_plans, "resolve_prediction_source", lambda *a: {"source": "DATABASE"})
    monkeypatch.setattr(runner, "_portable_plan_workspaces", lambda parsed: ("original-model",) * len(parsed))
    binding_attempts = []

    def binding(*args, **kwargs):
        binding_attempts.append(kwargs["retained_release"])
        return "old-v1" if kwargs["retained_release"] else "new-v2"

    monkeypatch.setattr(runner, "_plan_binding", binding)
    day = date(2026, 6, 2)
    clocks = SelectionSignalDayV1(day, day, day)
    path = runner._day_output(tmp_path / "batch_dates", clocks, None)
    runner._atomic_json(path, {"ok": True, "scores": [{"instrument": "SH600000", "score": 0.1}],
        "universe_count": 1, "source_read_receipts": [], "input_context": {},
        "metadata": {"binding": "old-v1", "clocks": clocks.to_dict(), "consumer_scope": "ADVISORY",
            "run_id": "test-owned-run", "request_id": None, "workspace_content_identity": "original-model",
            "effective_trade_date": str(day)}})
    digest = sha256(path.read_bytes()).hexdigest()
    runner._atomic_json(path.with_name("commit.json"), {"binding": "old-v1", "clocks": clocks.to_dict(), "sha256": digest})
    runner._atomic_json(output, {"ok": True, "status": "COMPLETE", "binding": "old-v1", "consumer_scope": "ADVISORY",
        "run_id": "test-owned-run", "workspace_identity_contract": PORTABLE_WORKSPACE_ID,
        "results": [{"trade_date": str(day), "request_id": None, "output_path": str(path), "sha256": digest}]})
    before = {file: file.read_bytes() for file in tmp_path.rglob("*.json")}

    def unexpected(*args, **kwargs):
        pytest.fail("truncated retained release entered the input/scoring path")

    monkeypatch.setattr(runner.source_plans, "create_input_session", unexpected)
    monkeypatch.setattr(runner, "_run_request", unexpected)
    with pytest.raises(ValueError, match="exact retry input/code/consumer/run identity changed"):
        runner.main()
    assert binding_attempts == [False]
    assert {file: file.read_bytes() for file in tmp_path.rglob("*.json")} == before


def test_score_json_hash_is_of_exact_committed_unicode_bytes(tmp_path):
    from hashlib import sha256

    payload = {"instrument": "??.SZ", "scores": [0.0, -0.0, 0.123456789]}
    path = tmp_path / "scores.json"
    digest = runner._atomic_json(path, payload, hash_bytes=True)
    assert digest == sha256(path.read_bytes()).hexdigest()
    assert path.read_bytes() == json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
    with pytest.raises(ValueError):
        runner._atomic_json(path, {"scores": [float("nan")]}, hash_bytes=True)
    assert digest == sha256(path.read_bytes()).hexdigest()


def test_atomic_output_error_does_not_leave_or_accept_temporary_success(tmp_path):
    with pytest.raises(ValueError):
        runner._atomic_json(tmp_path / "output.json", {"score": float("nan")})
    assert not (tmp_path / "output.json").exists() and not list(tmp_path.glob(".inference-*"))


def test_multi_model_same_date_has_one_engine_session_and_independent_complete_outputs(tmp_path, monkeypatch):
    output = _batch_args(tmp_path, monkeypatch, [
        {"trade_date": "2026-06-02", "request_id": "new-leg-A"},
        {"trade_date": "2026-06-02", "request_id": "new-package-B"},
        {"trade_date": "2026-06-03", "request_id": "new-leg-A"},
    ])
    engines = []
    class Engine(_Engine):
        def __init__(self, **kwargs):
            super().__init__()
            engines.append(kwargs)
    monkeypatch.setattr(runner, "InferenceEngine", Engine)
    assert runner.main() == 0 and len(engines) == 1
    index = json.loads(output.read_text(encoding="utf-8"))
    assert [row["request_id"] for row in index["results"]] == ["new-leg-A", "new-package-B", "new-leg-A"]
    assert len({row["output_path"] for row in index["results"]}) == 3
    monkeypatch.setattr(sys, "argv", sys.argv + ["--resume"])
    assert runner.main() == 0
    assert len(list((tmp_path / "batch_dates").rglob("scores.json"))) == 3


@pytest.mark.parametrize("plan", [
    [{"trade_date": "2026-06-02", "cutoff_date": "2026-06-03"}],
    [{"trade_date": "2026-06-02"}, {"trade_date": "2026-06-02"}],
    [{"trade_date": "2026-06-03"}, {"trade_date": "2026-06-02"}],
])
def test_batch_plan_preserves_cutoff_unique_dates_and_order(tmp_path, monkeypatch, plan):
    output = _batch_args(tmp_path, monkeypatch, plan)
    with pytest.raises(ValueError):
        runner.main()
    assert not output.exists()


def test_temporary_root_never_accepts_c_drive():
    with pytest.raises(ValueError, match="temporary root"):
        runner._configure_temporary_root("C:/AIstock_temp/advisory")
