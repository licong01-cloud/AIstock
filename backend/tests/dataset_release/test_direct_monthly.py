from __future__ import annotations

from contextlib import nullcontext
from datetime import date
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from scripts import update_backtest_dataset_monthly as cli
from scripts.qlib_authoritative_smoke_backtest import minute_contract_failures

from backend.services.dataset_release.direct_monthly import (
    DIRECT_BENCHMARK_CODE,
    DIRECT_BENCHMARK_FIELDS,
    DIRECT_BENCHMARK_SCHEMA,
    DIRECT_COMPONENTS,
    DIRECT_FACTOR_SCHEMA,
    DIRECT_INDEX_CODES,
    DIRECT_MONTHLY_STATE_SCHEMA,
    DIRECT_REUSABLE_COMPONENT_DIRS,
    DIRECT_REUSABLE_REPORT_FILES,
    DIRECT_SECTOR_AUTHORITY,
    DIRECT_SUSPEND_SCHEMA,
    DIRECT_SW_L1_SCHEMA,
    DIRECT_TERMINAL_STATUS,
    LEGACY_DIRECT_MONTHLY_STATE_SCHEMA,
    PRE_SW_L1_DIRECT_MONTHLY_STATE_SCHEMA,
    DirectMonthlyError,
    DirectMonthlyLayout,
    DirectMonthlyRunner,
    cleanup_terminal_candidate,
    build_suspend_d_component,
    build_sw_l1_index_component,
    compact_status,
    component_plan,
    default_candidate_path,
    discover_latest_existing_direct_candidate,
    discover_latest_validated_baseline,
    initial_state,
    hardlink_baseline_components,
    read_state,
    validate_direct_candidate_with_smoke,
    _validate_sw_l1_index_frame,
    write_state,
    _run_qlib_component,
    _date_chunks,
    _build_sector_frame_from_classification,
    _ClassificationInterval,
    _filter_frame_to_pit,
    _read_classification_intervals,
    _daily_benchmark_complete,
    _load_sw_l2_projection,
)


def _layout(tmp_path) -> DirectMonthlyLayout:
    parent = tmp_path / "candidates"
    parent.mkdir()
    baseline = parent / "20260731-qe_hmm_full_v1-full-baseline-candidate"
    baseline.mkdir()
    return DirectMonthlyLayout.create(
        candidate_parent=parent,
        candidate_root=parent / "20260831-qe_hmm_full_v2-direct-20260902-candidate",
        baseline_root=baseline,
        cutoff=date(2026, 8, 31),
    )


def test_component_plan_includes_suspend_and_sw_l1_components() -> None:
    plan = component_plan(july_minute_repaired=True)

    assert tuple(item.component for item in plan) == DIRECT_COMPONENTS
    assert {item.action for item in plan} == {"COMPONENT_REBUILD"}
    assert next(item for item in plan if item.component == "minute_bin").reason == ("july_repair_plus_august_tail")
    assert next(item for item in plan if item.component == "daily_bin").reason == (
        "canonical_v2_pool_and_target_cutoff"
    )
    assert next(item for item in plan if item.component == "suspend_d").reason == (
        "same_release_canonical_v2_suspend_history"
    )
    assert next(item for item in plan if item.component == "sw_l1_index").reason == (
        "exact_31_published_sw2021_l1_close_series"
    )


def test_layout_accepts_versioned_revision_candidate_name(tmp_path) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()

    layout = DirectMonthlyLayout.create(
        candidate_parent=parent,
        candidate_root=(
            parent / "20260831-qe_hmm_full_v2-direct-20260915-r5-candidate"
        ),
        baseline_root=None,
        cutoff=date(2026, 8, 31),
    )

    assert layout.candidate_root.name.endswith("20260915-r5-candidate")


def test_benchmark_contract_keeps_provider_catalog_separate_from_pit_pool(tmp_path) -> None:
    layout = _layout(tmp_path)
    daily = layout.components_root / "daily_bin_candidate"
    instruments = daily / "instruments"
    features = daily / "features" / DIRECT_BENCHMARK_CODE.lower()
    index_root = layout.components_root / "index_context"
    instruments.mkdir(parents=True)
    features.mkdir(parents=True)
    index_root.mkdir(parents=True)
    layout.reports_root.mkdir(parents=True)
    benchmark_line = f"{DIRECT_BENCHMARK_CODE}\t2018-08-01\t2026-08-31"
    (instruments / "all.txt").write_text(
        "000001.SZ\t2018-08-01\t2026-08-31\n" + benchmark_line + "\n",
        encoding="utf-8",
    )
    (instruments / "stock_universe.txt").write_text(
        "000001.SZ\t2018-08-01\t2020-01-01\n"
        "000001.SZ\t2020-01-02\t2026-08-31\n",
        encoding="utf-8",
    )
    (instruments / "benchmark.txt").write_text(benchmark_line + "\n", encoding="utf-8")
    (daily / "meta_export.json").write_text("{}\n", encoding="utf-8")
    (index_root / "index_daily.h5").write_bytes(b"index")
    (layout.reports_root / "daily_bin_candidate_stock_daily_all.json").write_text(
        "{}\n", encoding="utf-8"
    )
    for field in DIRECT_BENCHMARK_FIELDS:
        (features / f"{field}.day.bin").write_bytes(field.encode("ascii"))

    paths = {
        "instruments_all": instruments / "all.txt",
        "instruments_stock_universe": instruments / "stock_universe.txt",
        "instruments_benchmark": instruments / "benchmark.txt",
        "meta_export": daily / "meta_export.json",
        "source_index_daily_h5": index_root / "index_daily.h5",
        "daily_export_report": layout.reports_root / "daily_bin_candidate_stock_daily_all.json",
        **{
            f"feature_{field}": features / f"{field}.day.bin"
            for field in DIRECT_BENCHMARK_FIELDS
        },
    }
    receipt = {
        "schema_version": DIRECT_BENCHMARK_SCHEMA,
        "code": DIRECT_BENCHMARK_CODE,
        "end": "2026-08-31",
        "source_freeze": False,
        "full_history_content_hash": False,
        "sha256": {
            name: hashlib.sha256(path.read_bytes()).hexdigest()
            for name, path in paths.items()
        },
    }
    (layout.reports_root / "daily_benchmark_000300_completion.json").write_text(
        json.dumps(receipt), encoding="utf-8"
    )

    assert _daily_benchmark_complete(layout)

    (instruments / "stock_universe.txt").write_text(
        benchmark_line + "\n", encoding="utf-8"
    )
    assert not _daily_benchmark_complete(layout)


def test_terminal_successor_state_accepts_one_pinned_sector_context_extension(tmp_path) -> None:
    base = _layout(tmp_path)
    layout = DirectMonthlyLayout.create(
        candidate_parent=base.candidate_parent,
        candidate_root=(
            base.candidate_parent
            / "20260831-qe_hmm_full_v2-direct-20260920-r8-unified-candidate"
        ),
        baseline_root=base.baseline_root,
        cutoff=base.cutoff,
    )
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
    state["components"]["sector_context"] = {
        "action": "ADD_FROZEN_SHARED_SECTOR_CONTEXT",
        "status": "PASS",
        "receipt_sha256": "a" * 64,
    }
    state["components"]["sector_quote_hotfix"] = {
        "action": "SELECTIVE_REBUILD",
        "status": "PASS",
    }

    write_state(layout, state)

    observed = read_state(layout)
    assert observed is not None
    assert observed["components"]["sector_context"]["status"] == "PASS"
    assert compact_status(observed)["components"]["sector_context"] == "PASS"
    assert compact_status(observed)["components"]["sector_quote_hotfix"] == "PASS"


def test_legacy_four_component_state_resumes_only_new_components(tmp_path) -> None:
    layout = _layout(tmp_path)
    legacy = initial_state(layout)
    legacy["schema_version"] = LEGACY_DIRECT_MONTHLY_STATE_SCHEMA
    legacy["status"] = DIRECT_TERMINAL_STATUS
    legacy["components"].pop("suspend_d")
    legacy["components"].pop("sw_l1_index")
    for component in legacy["components"]:
        legacy["components"][component]["status"] = "PASS"
        legacy["components"][component]["receipt"] = {
            "status": "PASS",
            "component": component,
        }
    layout.factor_root.mkdir(parents=True)
    (layout.factor_root / "meta.json").write_text(
        json.dumps(
            {
                "schema_version": DIRECT_FACTOR_SCHEMA,
                "sector_authority": DIRECT_SECTOR_AUTHORITY,
                "end": layout.cutoff.isoformat(),
            }
        ),
        encoding="utf-8",
    )
    layout.candidate_root.mkdir(parents=True, exist_ok=True)
    layout.state_path.write_text(json.dumps(legacy), encoding="utf-8")
    observed = read_state(layout)
    assert observed is not None
    assert observed["schema_version"] == DIRECT_MONTHLY_STATE_SCHEMA
    assert observed["status"] == "PLANNING_DIRECT"
    assert observed["components"]["suspend_d"]["status"] == "PENDING"
    assert observed["components"]["sw_l1_index"]["status"] == "PENDING"
    persisted_before_run = json.loads(layout.state_path.read_text(encoding="utf-8"))
    assert persisted_before_run["schema_version"] == LEGACY_DIRECT_MONTHLY_STATE_SCHEMA
    assert "suspend_d" not in persisted_before_run["components"]

    calls: list[str] = []

    def handler(component: str):
        def run(_layout: DirectMonthlyLayout):
            calls.append(component)
            return {"status": "PASS", "component": component}

        return run

    result = DirectMonthlyRunner(
        {component: handler(component) for component in DIRECT_COMPONENTS},
        validator=lambda _layout: {"status": "PASS"},
    ).run(layout)

    assert result["status"] == DIRECT_TERMINAL_STATUS
    assert result["schema_version"] == DIRECT_MONTHLY_STATE_SCHEMA
    assert calls == ["suspend_d", "sw_l1_index"]


def test_pre_sw_l1_terminal_state_reopens_only_sw_l1(tmp_path) -> None:
    layout = _layout(tmp_path)
    legacy = initial_state(layout)
    legacy["schema_version"] = PRE_SW_L1_DIRECT_MONTHLY_STATE_SCHEMA
    legacy["status"] = DIRECT_TERMINAL_STATUS
    legacy["components"].pop("sw_l1_index")
    for record in legacy["components"].values():
        record["status"] = "PASS"
        record["receipt"] = {"status": "PASS", "component": "existing"}
    layout.candidate_root.mkdir(parents=True, exist_ok=True)
    layout.state_path.write_text(json.dumps(legacy), encoding="utf-8")

    observed = read_state(layout)

    assert observed is not None
    assert observed["schema_version"] == DIRECT_MONTHLY_STATE_SCHEMA
    assert observed["status"] == "PLANNING_DIRECT"
    assert observed["components"]["sw_l1_index"]["status"] == "PENDING"


def _sw_l1_frame(*, end: date = date(2020, 7, 31)) -> pd.DataFrame:
    dates = pd.to_datetime([date(2020, 7, 30), end])
    sectors = [f"{110000 + position * 10000:06d}" for position in range(31)]
    index = pd.MultiIndex.from_product([dates, sectors], names=["datetime", "sector_code"])
    return pd.DataFrame(
        {
            "index_code": [f"{801010 + position % 31:06d}.SI" for _day in dates for position in range(31)],
            "close": [100.0 + position for _day in dates for position in range(31)],
        },
        index=index,
    )


def test_sw_l1_component_writes_compact_31_sector_close_without_hashes(tmp_path, monkeypatch) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()
    layout = DirectMonthlyLayout.create(
        candidate_parent=parent,
        candidate_root=parent / "20200731-qe_hmm_full_v2-direct-20200801-candidate",
        baseline_root=None,
        cutoff=date(2020, 7, 31),
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_published_sw_l1_close",
        lambda _start, _end: _sw_l1_frame(),
    )

    receipt = build_sw_l1_index_component(layout)
    meta = json.loads((layout.sw_l1_root / "meta.json").read_text(encoding="utf-8"))
    readback = pd.read_hdf(layout.sw_l1_root / "sector_data.h5", key="data")

    assert receipt["status"] == "PASS"
    assert receipt["rows"] == 62
    assert meta["schema_version"] == DIRECT_SW_L1_SCHEMA
    assert meta["sector_count"] == 31
    assert meta["full_history_content_hash"] is False
    assert meta["source_freeze"] is False
    assert list(readback.columns) == ["index_code", "close"]
    assert _validate_sw_l1_index_frame(readback, cutoff=layout.cutoff)["open_days"] == 2


def test_sw_l1_component_rejects_missing_sector_and_non_finite_close() -> None:
    frame = _sw_l1_frame()
    missing = frame.loc[frame.index.get_level_values("sector_code") != "110000"]
    with pytest.raises(DirectMonthlyError, match="exactly 31"):
        _validate_sw_l1_index_frame(missing, cutoff=date(2020, 7, 31))
    invalid = frame.copy()
    invalid.iloc[0, invalid.columns.get_loc("close")] = float("nan")
    with pytest.raises(DirectMonthlyError, match="non-finite"):
        _validate_sw_l1_index_frame(invalid, cutoff=date(2020, 7, 31))


def test_hardlink_baseline_components_reuses_files_without_changing_baseline(tmp_path) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()
    baseline = parent / "20260831-qe_hmm_full_v2-direct-20260902-candidate"
    baseline.mkdir()
    (baseline / "direct_monthly_state.json").write_text(
        json.dumps({"status": DIRECT_TERMINAL_STATUS, "cutoff": "2026-08-31"}),
        encoding="utf-8",
    )
    for directory in DIRECT_REUSABLE_COMPONENT_DIRS:
        component = baseline / "components" / directory
        component.mkdir(parents=True)
        (component / "payload.bin").write_bytes(directory.encode("utf-8"))
    for filename in DIRECT_REUSABLE_REPORT_FILES:
        report = baseline / "reports" / filename
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(filename, encoding="utf-8")
    layout = DirectMonthlyLayout.create(
        candidate_parent=parent,
        candidate_root=parent / "20260831-qe_hmm_full_v2-direct-20260905-candidate",
        baseline_root=baseline,
        cutoff=date(2026, 8, 31),
    )

    result = hardlink_baseline_components(layout)

    assert result["linked_files"] == len(DIRECT_REUSABLE_COMPONENT_DIRS) + len(DIRECT_REUSABLE_REPORT_FILES)
    assert result["content_hash_performed"] is False
    for directory in DIRECT_REUSABLE_COMPONENT_DIRS:
        source = baseline / "components" / directory / "payload.bin"
        linked = layout.components_root / directory / "payload.bin"
        assert linked.read_bytes() == source.read_bytes()
        assert linked.stat().st_ino == source.stat().st_ino
    for filename in DIRECT_REUSABLE_REPORT_FILES:
        source = baseline / "reports" / filename
        linked = layout.reports_root / filename
        assert linked.read_text(encoding="utf-8") == source.read_text(encoding="utf-8")
        assert linked.stat().st_ino == source.stat().st_ino


def test_suspend_component_keeps_facts_after_buy_pit_exit_without_hashes(tmp_path, monkeypatch) -> None:
    layout = _layout(tmp_path)
    calendar = layout.components_root / "daily_bin_candidate" / "calendars" / "day.txt"
    calendar.parent.mkdir(parents=True)
    calendar.write_text("2026-08-28\n2026-08-31\n", encoding="utf-8")
    spans = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600000.SH"],
            "eligible_start": [pd.Timestamp("2018-08-01"), pd.Timestamp("2018-08-01")],
            "eligible_end": [pd.Timestamp("2026-08-31"), pd.Timestamp("2026-08-28")],
        }
    )
    source = pd.DataFrame(
        {
            "trade_date": [
                "2026-08-31",
                "2026-08-31",
                "2026-08-31",
                "2026-08-31",
            ],
            "ts_code": ["000001.SZ", "600000.SH", "430001.BJ", "000002.SZ"],
            "suspend_type": ["S", "S", "S", "R"],
            "suspend_timing": [None, None, None, None],
        }
    )

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_pit_spans",
        lambda *_args: spans,
    )
    monkeypatch.setattr("backend.db.pg_pool.get_conn", lambda: Connection())
    monkeypatch.setattr(pd, "read_sql", lambda *_args, **_kwargs: source.copy())

    receipt = build_suspend_d_component(layout)

    written = pd.read_parquet(layout.suspend_root / "suspend_d.parquet")
    meta = json.loads((layout.suspend_root / "meta.json").read_text(encoding="utf-8"))
    assert receipt["status"] == "PASS"
    assert written[["trade_date", "ts_code"]].to_dict("records") == [
        {"trade_date": pd.Timestamp("2026-08-31"), "ts_code": "000001.SZ"},
        {"trade_date": pd.Timestamp("2026-08-31"), "ts_code": "600000.SH"},
    ]
    assert meta["schema_version"] == DIRECT_SUSPEND_SCHEMA
    assert meta["end"] == "2026-08-31"
    assert meta["daily_row_counts"] == {"2026-08-28": 0, "2026-08-31": 2}
    assert meta["source_freeze"] is False
    assert meta["full_history_content_hash"] is False
    assert not any("sha256" in key for key in meta)


def test_suspend_component_rejects_empty_full_history_source(tmp_path, monkeypatch) -> None:
    layout = _layout(tmp_path)
    calendar = layout.components_root / "daily_bin_candidate" / "calendars" / "day.txt"
    calendar.parent.mkdir(parents=True)
    calendar.write_text("2026-08-31\n", encoding="utf-8")

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_pit_spans",
        lambda *_args: pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "eligible_start": [pd.Timestamp("2018-08-01")],
                "eligible_end": [pd.Timestamp("2026-08-31")],
            }
        ),
    )
    monkeypatch.setattr("backend.db.pg_pool.get_conn", lambda: Connection())
    monkeypatch.setattr(
        pd,
        "read_sql",
        lambda *_args, **_kwargs: pd.DataFrame(columns=["trade_date", "ts_code", "suspend_type", "suspend_timing"]),
    )

    with pytest.raises(DirectMonthlyError, match="source is empty"):
        build_suspend_d_component(layout)
    assert not layout.suspend_root.exists()


def test_layout_rejects_escape_existing_file_and_baseline_alias(tmp_path) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()
    baseline = parent / "20260831-qe_hmm_full_v2-direct-20260902-candidate"
    baseline.mkdir()

    with pytest.raises(DirectMonthlyError, match="direct child"):
        DirectMonthlyLayout.create(
            candidate_parent=parent,
            candidate_root=tmp_path / "20260831-qe_hmm_full_v2-direct-20260902-candidate",
            baseline_root=baseline,
            cutoff=date(2026, 8, 31),
        )
    with pytest.raises(DirectMonthlyError, match="different direct child"):
        DirectMonthlyLayout.create(
            candidate_parent=parent,
            candidate_root=baseline,
            baseline_root=baseline,
            cutoff=date(2026, 8, 31),
        )


def test_runner_revalidates_terminal_candidate_without_rebuilding(tmp_path) -> None:
    layout = _layout(tmp_path)
    calls: list[str] = []

    def handler(component: str):
        def run(_layout: DirectMonthlyLayout):
            calls.append(component)
            return {
                "status": "PASS",
                "component": component,
                "cutoff": _layout.cutoff.isoformat(),
            }

        return run

    runner = DirectMonthlyRunner(
        {component: handler(component) for component in DIRECT_COMPONENTS},
        validator=lambda _layout: {"status": "PASS"},
    )
    first = runner.run(layout)
    with pytest.raises(DirectMonthlyError, match="strict validation evidence"):
        runner.run(layout)

    assert first["status"] == DIRECT_TERMINAL_STATUS
    assert calls == list(DIRECT_COMPONENTS)
    assert all(first["components"][name]["status"] == "PASS" for name in DIRECT_COMPONENTS)
    assert compact_status(first)["source_freeze"] is False
    assert compact_status(first)["full_history_content_hash"] is False
    assert compact_status(first)["production_writes"] == 0


def test_runner_resumes_only_non_passed_component(tmp_path) -> None:
    layout = _layout(tmp_path)
    calls: list[str] = []

    def pass_handler(component: str):
        def run(_layout: DirectMonthlyLayout):
            calls.append(component)
            return {"status": "PASS", "component": component}

        return run

    failed_once = {"value": False}

    def minute(_layout: DirectMonthlyLayout):
        calls.append("minute_bin")
        if not failed_once["value"]:
            failed_once["value"] = True
            raise RuntimeError("injected interruption")
        return {"status": "PASS", "component": "minute_bin"}

    runner = DirectMonthlyRunner(
        {
            "daily_bin": pass_handler("daily_bin"),
            "minute_bin": minute,
            "factor_h5_static": pass_handler("factor_h5_static"),
            "index_context": pass_handler("index_context"),
            "suspend_d": pass_handler("suspend_d"),
            "sw_l1_index": pass_handler("sw_l1_index"),
        },
        validator=lambda _layout: {"status": "PASS"},
    )
    with pytest.raises(RuntimeError, match="injected interruption"):
        runner.run(layout)

    failed_state = read_state(layout)
    assert failed_state is not None
    assert failed_state["status"] == "FAILED"
    assert failed_state["components"]["daily_bin"]["status"] == "PASS"
    assert failed_state["components"]["minute_bin"]["status"] == "FAILED"

    resumed = runner.run(layout)

    assert resumed["status"] == DIRECT_TERMINAL_STATUS
    assert calls.count("daily_bin") == 1
    assert calls.count("minute_bin") == 2
    assert calls.count("factor_h5_static") == 1
    assert calls.count("index_context") == 1
    assert calls.count("suspend_d") == 1
    assert calls.count("sw_l1_index") == 1


def test_runner_rejects_partial_registry_and_invalid_receipt(tmp_path) -> None:
    layout = _layout(tmp_path)
    with pytest.raises(DirectMonthlyError, match="all components"):
        DirectMonthlyRunner({})

    def invalid(component: str):
        return lambda _layout: {"status": "PASS", "component": f"wrong-{component}"}

    runner = DirectMonthlyRunner(
        {component: invalid(component) for component in DIRECT_COMPONENTS},
        validator=lambda _layout: {"status": "PASS"},
    )
    with pytest.raises(DirectMonthlyError, match="receipt is invalid"):
        runner.run(layout)
    state = json.loads(layout.state_path.read_text(encoding="utf-8"))
    assert state["status"] == "FAILED"
    assert state["components"]["daily_bin"]["status"] == "FAILED"


def test_runner_persists_failed_top_level_when_validation_fails(tmp_path) -> None:
    layout = _layout(tmp_path)
    runner = DirectMonthlyRunner(
        {
            component: (lambda _layout, name=component: {"status": "PASS", "component": name})
            for component in DIRECT_COMPONENTS
        },
        validator=lambda _layout: {"status": "FAILED"},
    )

    with pytest.raises(DirectMonthlyError, match="validation receipt"):
        runner.run(layout)

    state = read_state(layout)
    assert state is not None
    assert state["status"] == "FAILED"
    assert all(state["components"][component]["status"] == "PASS" for component in DIRECT_COMPONENTS)


def test_daily_component_always_uses_structural_csv_resume(tmp_path, monkeypatch) -> None:
    layout = _layout(tmp_path)
    captured: dict[str, object] = {}

    class Completed:
        returncode = 0

    def fake_run(command, **_kwargs):
        captured["command"] = command
        calendar = layout.components_root / "daily_bin_candidate" / "calendars" / "day.txt"
        calendar.parent.mkdir(parents=True)
        calendar.write_text("2026-08-31\n", encoding="utf-8")
        return Completed()

    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly.subprocess.run",
        fake_run,
    )

    receipt = _run_qlib_component(
        layout,
        project_root=tmp_path,
        component="daily_bin",
        dataset="stock_daily",
        start=date(2018, 8, 1),
    )

    assert receipt["status"] == "PASS"
    assert "--resume-csv" in captured["command"]


def test_minute_component_uses_index_friendly_resume_without_full_history_validation(tmp_path, monkeypatch) -> None:
    layout = _layout(tmp_path)
    captured: dict[str, object] = {}

    class Completed:
        returncode = 0

    def fake_run(command, **_kwargs):
        captured["command"] = command
        calendar = layout.components_root / "minute_bin_candidate" / "calendars" / "1min.txt"
        calendar.parent.mkdir(parents=True)
        calendar.write_text("2026-08-31 15:00:00\n", encoding="utf-8")
        return Completed()

    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly.subprocess.run",
        fake_run,
    )

    receipt = _run_qlib_component(
        layout,
        project_root=tmp_path,
        component="minute_bin",
        dataset="stock_minute",
        start=date(2024, 1, 2),
    )

    command = captured["command"]
    assert receipt["status"] == "PASS"
    assert "--resume-csv" in command
    assert "--skip-validation" in command
    assert "--no-validate-values" not in command
    assert "--minute-chunked-export" not in command
    assert "--minute-code-batch-size" not in command
    assert "--minute-chunk-months" not in command


def test_existing_nonempty_candidate_without_state_is_never_adopted(tmp_path) -> None:
    layout = _layout(tmp_path)
    layout.candidate_root.mkdir()
    (layout.candidate_root / "foreign.txt").write_text("do not adopt", encoding="utf-8")
    runner = DirectMonthlyRunner(
        {
            component: (lambda _layout, name=component: {"status": "PASS", "component": name})
            for component in DIRECT_COMPONENTS
        },
        validator=lambda _layout: {"status": "PASS"},
    )

    with pytest.raises(DirectMonthlyError, match="lacks its state"):
        runner.run(layout)
    assert (layout.candidate_root / "foreign.txt").read_text(encoding="utf-8") == "do not adopt"


def test_pit_filter_is_key_preserving_and_excludes_outside_spans() -> None:
    index = pd.MultiIndex.from_tuples(
        [
            (pd.Timestamp("2026-08-03"), "000001.SZ"),
            (pd.Timestamp("2026-08-04"), "000001.SZ"),
            (pd.Timestamp("2026-08-04"), "600000.SH"),
        ],
        names=["datetime", "instrument"],
    )
    frame = pd.DataFrame({"close": [10.0, 11.0, 12.0]}, index=index)
    spans = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600000.SH"],
            "eligible_start": [pd.Timestamp("2026-08-04"), pd.Timestamp("2026-08-01")],
            "eligible_end": [pd.Timestamp("2026-08-31"), pd.Timestamp("2026-08-03")],
        }
    )

    filtered = _filter_frame_to_pit(frame, spans, date(2026, 8, 1), date(2026, 8, 31))

    assert list(filtered.index) == [(pd.Timestamp("2026-08-04"), "000001.SZ")]
    assert filtered.iloc[0]["close"] == 11.0


def test_date_chunks_are_contiguous_and_close_at_cutoff() -> None:
    chunks = list(_date_chunks(date(2026, 1, 1), date(2026, 8, 31), months=3))

    assert chunks == [
        (date(2026, 1, 1), date(2026, 3, 31)),
        (date(2026, 4, 1), date(2026, 6, 30)),
        (date(2026, 7, 1), date(2026, 8, 31)),
    ]


def test_baseline_discovery_uses_latest_earlier_validated_metadata_only(tmp_path) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()
    for end, status in (
        ("2026-06-30", "final_validation_validated"),
        ("2026-07-31", "final_validation_validated"),
        ("2026-08-31", "final_validation_validated"),
        ("2026-07-31", "failed"),
    ):
        root = parent / f"candidate-{end}-{status}"
        factor = root / "components" / "factor_h5_static_candidate"
        factor.mkdir(parents=True)
        (factor / "meta.json").write_text(json.dumps({"end": end}), encoding="utf-8")
        (root / "run_state.json").write_text(json.dumps({"status": status}), encoding="utf-8")

    selected = discover_latest_validated_baseline(parent, cutoff=date(2026, 8, 31))

    assert selected.name == "candidate-2026-07-31-final_validation_validated"
    assert (
        default_candidate_path(
            parent,
            cutoff=date(2026, 8, 31),
            observed_on=date(2026, 9, 2),
        ).name
        == "20260831-qe_hmm_full_v2-direct-20260902-candidate"
    )


def test_baseline_is_optional_for_first_direct_candidate(tmp_path) -> None:
    parent = tmp_path / "candidates"
    parent.mkdir()

    assert discover_latest_validated_baseline(parent, cutoff=date(2026, 8, 31)) is None
    layout = DirectMonthlyLayout.create(
        candidate_parent=parent,
        candidate_root=parent / "20260831-qe_hmm_full_v2-direct-20260902-candidate",
        baseline_root=None,
        cutoff=date(2026, 8, 31),
    )
    assert initial_state(layout)["baseline_root"] is None


def test_missing_legacy_baseline_does_not_hide_terminal_candidate(tmp_path) -> None:
    layout = _layout(tmp_path)
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
    write_state(layout, state)
    layout.baseline_root.rmdir()

    restored = DirectMonthlyLayout.create(
        candidate_parent=layout.candidate_parent,
        candidate_root=layout.candidate_root,
        baseline_root=layout.baseline_root,
        cutoff=layout.cutoff,
    )

    assert read_state(restored)["status"] == DIRECT_TERMINAL_STATUS
    assert (
        discover_latest_existing_direct_candidate(
            layout.candidate_parent,
            cutoff=layout.cutoff,
        )
        == layout.candidate_root
    )


def test_cleanup_terminal_candidate_removes_only_disposable_paths_and_detaches_baseline(
    tmp_path,
) -> None:
    layout = _layout(tmp_path)
    layout.work_root.mkdir(parents=True)
    (layout.work_root / "source.csv").write_text("temporary", encoding="utf-8")
    legacy_factor = layout.components_root / "factor_h5_static_candidate"
    legacy_factor.mkdir(parents=True)
    (legacy_factor / "old.h5").write_text("old", encoding="utf-8")
    layout.factor_root.mkdir(parents=True)
    (layout.factor_root / "current.h5").write_text("current", encoding="utf-8")
    daily = layout.components_root / "daily_bin_candidate"
    daily.mkdir()
    (daily / "keep.bin").write_text("keep", encoding="utf-8")
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
    state["components"]["factor_h5_static"]["receipt"] = {
        "path": str(layout.factor_root),
    }
    write_state(layout, state)

    plan = cleanup_terminal_candidate(layout, apply=False)
    assert plan["status"] == "PLAN_ONLY"
    assert plan["targets"] == [
        str(layout.work_root.relative_to(layout.candidate_root)),
        str(legacy_factor.relative_to(layout.candidate_root)),
    ]
    assert plan["baseline_detach"] is True
    assert layout.work_root.exists()

    applied = cleanup_terminal_candidate(layout, apply=True)
    assert applied["status"] == "APPLIED"
    assert not layout.work_root.exists()
    assert not legacy_factor.exists()
    assert layout.factor_root.is_dir()
    assert (daily / "keep.bin").is_file()

    layout.baseline_root.rmdir()
    detached = DirectMonthlyLayout.create(
        candidate_parent=layout.candidate_parent,
        candidate_root=layout.candidate_root,
        baseline_root=None,
        cutoff=layout.cutoff,
    )
    assert read_state(detached)["baseline_root"] is None


def test_cleanup_refuses_legacy_factor_without_active_v2_receipt(tmp_path) -> None:
    layout = _layout(tmp_path)
    legacy_factor = layout.components_root / "factor_h5_static_candidate"
    legacy_factor.mkdir(parents=True)
    layout.factor_root.mkdir(parents=True)
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
    write_state(layout, state)

    with pytest.raises(DirectMonthlyError, match="cannot prove the active v2 factor"):
        cleanup_terminal_candidate(layout, apply=True)

    assert legacy_factor.is_dir()


def test_direct_cleanup_cli_plans_then_applies_without_touching_components(
    tmp_path,
    monkeypatch,
    capsys,
) -> None:
    layout = _layout(tmp_path)
    layout.work_root.mkdir(parents=True)
    (layout.work_root / "source.csv").write_text("temporary", encoding="utf-8")
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
    write_state(layout, state)
    monkeypatch.setattr(cli, "DIRECT_CANDIDATE_PARENT", layout.candidate_parent)

    assert cli.main(["--profile", "qe_hmm_full_v2", "cleanup", "--latest"]) == 0
    planned = json.loads(capsys.readouterr().out)
    assert planned["status"] == "PLAN_ONLY"
    assert layout.work_root.is_dir()

    assert cli.main(["--profile", "qe_hmm_full_v2", "cleanup", "--latest", "--apply"]) == 0
    applied = json.loads(capsys.readouterr().out)
    assert applied["status"] == "APPLIED"
    assert not layout.work_root.exists()
    assert layout.candidate_root.is_dir()


def test_monthly_candidate_discovery_resumes_same_cutoff_across_operator_dates(tmp_path) -> None:
    layout = _layout(tmp_path)
    write_state(layout, initial_state(layout))

    selected = discover_latest_existing_direct_candidate(
        layout.candidate_parent,
        cutoff=date(2026, 8, 31),
    )

    assert selected == layout.candidate_root
    assert selected != default_candidate_path(
        layout.candidate_parent,
        cutoff=date(2026, 8, 31),
        observed_on=date(2026, 9, 3),
    )


def test_sector_projection_uses_classification_without_index_membership(monkeypatch) -> None:
    index = pd.MultiIndex.from_tuples(
        [
            (pd.Timestamp("2026-08-03"), "000001.SZ"),
            (pd.Timestamp("2026-08-04"), "000001.SZ"),
        ],
        names=["datetime", "instrument"],
    )
    daily = pd.DataFrame({"close": [10.0, 10.1]}, index=index)
    moneyflow = pd.DataFrame({"mf_net_amt": [2.0, 3.0]}, index=index)
    published = pd.DataFrame(
        {
            "datetime": pd.to_datetime(["2026-08-03", "2026-08-04"]),
            "index_l2_code": ["801780.SI", "801780.SI"],
            "open": [100.0, 101.0],
            "high": [102.0, 103.0],
            "low": [99.0, 100.0],
            "close": [101.0, 102.0],
            "pct_change": [1.0, 0.99],
            "vol": [10.0, 11.0],
            "amount": [20.0, 21.0],
            "pe": [12.0, 12.1],
            "pb": [1.2, 1.3],
            "total_mv": [1000.0, 1010.0],
        }
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_sw_daily_for_projection",
        lambda _codes, _start, _end: published,
    )

    result = _build_sector_frame_from_classification(
        daily,
        moneyflow,
        intervals_by_symbol={"000001.SZ": (_ClassificationInterval(date(2021, 8, 2), date(2027, 1, 1), "480000"),)},
        l2_projection={"480000": "801780.SI"},
        l2_code_map={"801780.SI": 42},
        start=date(2026, 8, 1),
        end=date(2026, 8, 31),
    )

    assert list(result["l2_code_id"]) == [42, 42]
    assert list(result["sw2_pct_change"]) == pytest.approx([1.0, 0.99])
    assert list(result["sw2_mf_net_amt"]) == pytest.approx([2.0, 3.0])


def test_sector_projection_accepts_exact_frozen_published_snapshot() -> None:
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2026-08-03"), "000001.SZ")],
        names=["datetime", "instrument"],
    )
    daily = pd.DataFrame({"close": [10.0]}, index=index)
    published = pd.DataFrame(
        {
            "datetime": pd.to_datetime(["2026-08-03"]),
            "index_l2_code": ["801780.SI"],
            "open": [100.0],
            "high": [102.0],
            "low": [99.0],
            "close": [101.0],
            "pct_change": [1.0],
            "vol": [10.0],
            "amount": [20.0],
            "pe": [12.0],
            "pb": [1.2],
            "total_mv": [1000.0],
        }
    )

    result = _build_sector_frame_from_classification(
        daily,
        pd.DataFrame(),
        intervals_by_symbol={
            "000001.SZ": (
                _ClassificationInterval(date(2021, 8, 2), date(2027, 1, 1), "480000"),
            )
        },
        l2_projection={"480000": "801780.SI"},
        l2_code_map={"801780.SI": 42},
        start=date(2026, 8, 1),
        end=date(2026, 8, 31),
        published_daily=published,
    )

    assert result.iloc[0]["sw2_pct_change"] == pytest.approx(1.0)


def test_l2_projection_freezes_same_snapshot_shared_code_map(monkeypatch) -> None:
    rows = pd.DataFrame(
        {
            "industry_code": [f"{100000 + index}" for index in range(131)],
            "index_code": [f"801{index:03d}.SI" for index in range(131)],
        }
    )
    code_map = {f"801{index:03d}.SI": index * 2 + 1 for index in range(131)}
    monkeypatch.setattr("backend.db.pg_pool.get_conn", lambda: nullcontext(object()))
    monkeypatch.setattr(pd, "read_sql", lambda *_args, **_kwargs: rows)
    monkeypatch.setattr(
        "backend.services.industry_code_map.load_sw_l2_code_map",
        lambda _connection: code_map,
    )

    projection, loaded_map, payload = _load_sw_l2_projection()

    assert len(projection) == 131
    assert loaded_map == code_map
    assert payload["entries"][-1] == {
        "l2_code_id": 261,
        "canonical_l2_code": "801130.SI",
    }
    assert payload["member_backed_codes"] == sorted(code_map)
    assert payload["mapping_authority"]["authority_id"].startswith("market.sw_index_classify:SW2021:L2:")


def test_classification_reader_merges_exact_identity_overlap_and_rejects_conflict(tmp_path) -> None:
    layout = _layout(tmp_path)
    root = layout.industry_authority_root
    root.mkdir(parents=True)
    rows = [
        {
            "canonical_symbol": "000001.SZ",
            "causal_use_from": "2021-08-02",
            "causal_use_to_exclusive": None,
            "eligible_from": "2018-08-01",
            "eligible_to_exclusive": "2026-09-01",
            "identity": {"l2_code": "480300"},
            "unavailable_reason": None,
        },
        {
            "canonical_symbol": "000001.SZ",
            "causal_use_from": "2022-01-01",
            "causal_use_to_exclusive": None,
            "eligible_from": "2018-08-01",
            "eligible_to_exclusive": "2026-09-01",
            "identity": {"l2_code": "480300"},
            "unavailable_reason": None,
        },
    ]
    target = root / "classification_candidate.jsonl"
    target.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    result = _read_classification_intervals(layout)

    assert result["000001.SZ"] == (_ClassificationInterval(date(2021, 8, 2), date(2026, 9, 1), "480300"),)
    rows[1]["identity"] = {"l2_code": "480200"}
    target.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    with pytest.raises(DirectMonthlyError, match="intervals overlap"):
        _read_classification_intervals(layout)


def test_sector_published_fields_do_not_depend_on_moneyflow(monkeypatch) -> None:
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2026-08-03"), "000001.SZ")],
        names=["datetime", "instrument"],
    )
    daily = pd.DataFrame({"close": [10.0]}, index=index)
    published = pd.DataFrame(
        {
            "datetime": pd.to_datetime(["2026-08-03"]),
            "index_l2_code": ["801780.SI"],
            "open": [100.0],
            "high": [102.0],
            "low": [99.0],
            "close": [101.0],
            "pct_change": [1.0],
            "vol": [10.0],
            "amount": [20.0],
            "pe": [12.0],
            "pb": [1.2],
            "total_mv": [1000.0],
        }
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_sw_daily_for_projection",
        lambda _codes, _start, _end: published,
    )

    result = _build_sector_frame_from_classification(
        daily,
        pd.DataFrame(),
        intervals_by_symbol={"000001.SZ": (_ClassificationInterval(date(2021, 8, 2), date(2027, 1, 1), "480000"),)},
        l2_projection={"480000": "801780.SI"},
        l2_code_map={"801780.SI": 42},
        start=date(2026, 8, 1),
        end=date(2026, 8, 31),
    )

    assert result.iloc[0]["sw2_pct_change"] == pytest.approx(1.0)
    assert pd.isna(result.iloc[0]["sw2_mf_net_amt"])


def test_sector_projection_preserves_classified_row_when_both_fact_sources_are_empty(
    monkeypatch,
) -> None:
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2026-08-03"), "000001.SZ")],
        names=["datetime", "instrument"],
    )
    daily = pd.DataFrame({"close": [10.0]}, index=index)
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly._load_sw_daily_for_projection",
        lambda _codes, _start, _end: pd.DataFrame(),
    )

    result = _build_sector_frame_from_classification(
        daily,
        pd.DataFrame(),
        intervals_by_symbol={"000001.SZ": (_ClassificationInterval(date(2021, 8, 2), date(2027, 1, 1), "480300"),)},
        l2_projection={"480300": "801780.SI"},
        l2_code_map={"801780.SI": 42},
        start=date(2026, 8, 1),
        end=date(2026, 8, 31),
    )

    assert len(result) == 1
    assert result.iloc[0]["l2_code_id"] == 42
    assert pd.isna(result.iloc[0]["sw2_pct_change"])
    assert pd.isna(result.iloc[0]["sw2_mf_net_amt"])


def test_resume_rebuilds_only_factor_when_factor_contract_changed(tmp_path) -> None:
    layout = _layout(tmp_path)
    state = initial_state(layout)
    state["status"] = "FAILED"
    for component in DIRECT_COMPONENTS:
        state["components"][component]["status"] = "PASS"
        state["components"][component]["receipt"] = {"status": "PASS", "component": component}
    layout.suspend_root.mkdir(parents=True)
    (layout.suspend_root / "suspend_d.parquet").write_bytes(b"present")
    (layout.suspend_root / "meta.json").write_text(
        json.dumps(
            {
                "schema_version": DIRECT_SUSPEND_SCHEMA,
                "component": "suspend_d",
                "end": layout.cutoff.isoformat(),
                "universe_key": "aistock_equity_pit_canonical_v2",
                "source_freeze": False,
                "full_history_content_hash": False,
            }
        ),
        encoding="utf-8",
    )
    layout.sw_l1_root.mkdir(parents=True)
    _sw_l1_frame(end=layout.cutoff).to_hdf(layout.sw_l1_root / "sector_data.h5", key="data", mode="w", format="table")
    (layout.sw_l1_root / "meta.json").write_text(
        json.dumps(
            {
                "schema_version": DIRECT_SW_L1_SCHEMA,
                "component": "sw_l1_index",
                "end": layout.cutoff.isoformat(),
                "sector_count": 31,
                "source_freeze": False,
                "full_history_content_hash": False,
            }
        ),
        encoding="utf-8",
    )
    write_state(layout, state)
    calls: list[str] = []

    def handler(component: str):
        def run(_layout: DirectMonthlyLayout):
            calls.append(component)
            if component == "factor_h5_static":
                _layout.factor_root.mkdir(parents=True)
                (_layout.factor_root / "meta.json").write_text(
                    json.dumps(
                        {
                            "schema_version": DIRECT_FACTOR_SCHEMA,
                            "sector_authority": DIRECT_SECTOR_AUTHORITY,
                            "end": _layout.cutoff.isoformat(),
                        }
                    ),
                    encoding="utf-8",
                )
            return {"status": "PASS", "component": component}

        return run

    result = DirectMonthlyRunner(
        {component: handler(component) for component in DIRECT_COMPONENTS},
        validator=lambda _layout: {"status": "PASS"},
    ).run(layout)

    assert result["status"] == DIRECT_TERMINAL_STATUS
    assert calls == ["factor_h5_static"]


@pytest.mark.parametrize("exit_code", [0, 1])
def test_ready_smoke_preserves_candidate_evidence(tmp_path, monkeypatch, exit_code):
    from backend.services.dataset_release import direct_monthly

    layout = _layout(tmp_path)
    layout.candidate_root.mkdir()
    state = initial_state(layout)
    state.update(status=DIRECT_TERMINAL_STATUS, validation={"status": "PASS", "receipt": "original"})
    for component in state["components"].values():
        component["status"] = "PASS"
    write_state(layout, state)
    history = layout.reports_root / "consumer_smoke"
    history.mkdir(parents=True)
    for name in ("wsl_smoke.log", "minute_nested_executor.json"):
        (history / name).write_bytes(b"historical receipt")

    def snapshot():
        return {path.relative_to(layout.candidate_root): path.read_bytes()
                for path in layout.candidate_root.rglob("*") if path.is_file()}

    before = snapshot()
    day = layout.cutoff.isoformat()
    monkeypatch.setattr(direct_monthly, "validate_direct_candidate", lambda _: {
        "status": "PASS", "source_partition_digests": {"source": "a" * 64},
        "margin_detail_through": day, "minute_240_bar_date": day,
    })
    monkeypatch.setattr(pd, "read_hdf", lambda *args, **kwargs: pd.DataFrame({
        "trade_date": [day] * len(DIRECT_INDEX_CODES), "ts_code": list(DIRECT_INDEX_CODES),
    }))
    logs = []

    def run_smoke(command, *, stdout, **kwargs):
        logs.append(Path(stdout.name))
        stdout.write("current validation")
        assert direct_monthly._windows_to_wsl(logs[-1].parent) in command[-1]
        return direct_monthly.subprocess.CompletedProcess(command, exit_code)

    monkeypatch.setattr(direct_monthly.subprocess, "run", run_smoke)
    runner = DirectMonthlyRunner(
        {name: lambda _: pytest.fail("unexpected rebuild") for name in DIRECT_COMPONENTS},
        validator=lambda current: validate_direct_candidate_with_smoke(current, project_root=tmp_path),
    )
    if exit_code:
        with pytest.raises(DirectMonthlyError, match="WSL smoke failed"):
            runner.run(layout)
    else:
        validation = runner.run(layout)["validation"]
        assert validation["status"] == "PASS"
        assert Path(validation["smoke_reports"]) == logs[0].parent
    assert logs and all(not log.is_relative_to(layout.candidate_root) for log in logs)
    assert snapshot() == before


def test_direct_consumer_smoke_uses_contract_mode_without_strategy_thresholds(tmp_path, monkeypatch) -> None:
    layout = _layout(tmp_path)
    commands: list[list[str]] = []

    class Completed:
        returncode = 0

    def fake_run(command, **_kwargs):
        commands.append(command)
        return Completed()

    index_frame = pd.DataFrame(
        {
            "trade_date": [date(2026, 8, 31)] * len(DIRECT_INDEX_CODES),
            "ts_code": list(DIRECT_INDEX_CODES),
            "close": [1.0] * len(DIRECT_INDEX_CODES),
        }
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly.validate_direct_candidate",
        lambda _layout: {"status": "PASS"},
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.direct_monthly.subprocess.run",
        fake_run,
    )
    monkeypatch.setattr(pd, "read_hdf", lambda *_args, **_kwargs: index_frame)

    result = validate_direct_candidate_with_smoke(layout, project_root=tmp_path)

    assert result["status"] == "PASS"
    assert len(commands) == 2
    qe_shell = commands[0][-1]
    minute_shell = commands[1][-1]
    assert "--contract-smoke-only" in qe_shell
    assert "--require-nonempty-source sector_data" in qe_shell
    assert "--min-feature-coverage" not in qe_shell
    assert "--contract-smoke-only" in minute_shell
    assert f"--start {layout.cutoff} --end {layout.cutoff}" in minute_shell


def test_minute_contract_smoke_requires_field_presence_and_one_complete_stock_day() -> None:
    index = pd.MultiIndex.from_product(
        [pd.date_range("2026-08-31 09:31:00", periods=240, freq="min"), ["000001.SZ"]],
        names=["datetime", "instrument"],
    )
    minute = pd.DataFrame({"close": 10.0, "factor": 1.0}, index=index)

    failures, non_null = minute_contract_failures(minute)

    assert failures == []
    assert non_null == {"close": 240, "factor": 240}
    minute["factor"] = float("nan")
    failures, _ = minute_contract_failures(minute)
    assert "minute field has no values: factor" in failures
    duplicate = pd.concat([minute.iloc[:1], minute])
    failures, _ = minute_contract_failures(duplicate)
    assert "minute provider contains duplicate datetime/instrument keys" in failures



def _december_source(monkeypatch, *, missing=None, bad_margin=False, arrived=False, invalid=None, partial=None):
    from backend.services.dataset_release import monthly_frozen_source_audit as frozen
    from backend.services.dataset_release import source_authority as source
    from backend.services.tushare_dataset_specs import MARGIN_DETAIL

    days = [date(2018, 8, 1), *(date(2026, 12, day) for day in (29, 30, 31))]
    count = MARGIN_DETAIL.min_expected_rows

    class Session:
        def __init__(self, policy):
            self.policy = policy

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def stream(self, query_id, params, *, fetch_rows):
            if query_id == "trading_dates":
                for trading_day in days:
                    if trading_day >= params["start"]:
                        yield {"trade_date": trading_day}
                return
            if query_id == "refresh_audit":
                for dataset in params["datasets"]:
                    for trading_day in days:
                        if trading_day < params["start"] or (dataset, trading_day) == missing:
                            continue
                        if dataset == "margin_detail" and trading_day == days[-1] and not arrived:
                            continue
                        yield {
                            "dataset": dataset, "trade_date": trading_day, "data_source": "physical_audit_seed",
                            "status": "success",
                            "quality_status": "invalid" if invalid == (dataset, trading_day) else "ok",
                            "expected_rows": count,
                            "row_count": count - 1 if (dataset, trading_day) == partial else count,
                            "written_rows": count, "refreshed_at": "2026-12-31T18:00:00+08:00",
                        }
                return
            if query_id in {"trading_calendar", "index_daily", "pit_spans"}:
                return
            assert query_id == "margin_detail"
            day = params["start"]
            if day == days[-1] and not arrived:
                return
            for i in range(count):
                row = dict.fromkeys(frozen._MARGIN_DETAIL_VALUES, 1)
                row.update(ts_code=f"{i:06}.SZ", trade_date=day.isoformat())
                if bad_margin and day == days[-2] and i == 0:
                    row["rzye"] = None
                yield {"row_payload": row}

    monkeypatch.setattr(source, "PostgresSourceSnapshotSession", Session)
    return days


def _december_layout(tmp_path, deferred=date(2026, 12, 30)):
    return DirectMonthlyLayout.create(
        candidate_parent=tmp_path, candidate_root=tmp_path / "20261231-qe_hmm_full_v2-direct-20270101-candidate",
        cutoff=date(2026, 12, 31), baseline_root=None, deferred_margin_cutoff=deferred,
    )


def _write_december_outputs(layout, days, *, missing=None):
    layout.factor_root.mkdir(parents=True, exist_ok=True)
    for name in ("daily_pv", "daily_basic", "moneyflow", "bak_basic", "cyq_perf", "sector_data", "margin_detail"):
        short_margin = name == "margin_detail" and layout.deferred_margin_cutoff
        selected = days[:-1] if short_margin or name == missing else days
        index = pd.MultiIndex.from_product([pd.to_datetime(selected), ["SH600000"]], names=["datetime", "instrument"])
        pd.DataFrame({"value": 1.0}, index=index).to_hdf(layout.factor_root / f"{name}.h5", key="data", format="table")
    minute = layout.components_root / "minute_bin_candidate/calendars/1min.txt"
    minute.parent.mkdir(parents=True)
    stamps = [stamp for day in days for time in ("09:31", "13:01")
              for stamp in pd.date_range(f"{day} {time}", periods=120, freq="min")]
    minute.write_text("".join(f"{stamp}\n" for stamp in stamps), encoding="utf-8")
    feature = minute.parents[1] / "features/sh600000"
    feature.mkdir(parents=True)
    for field in ("open", "high", "low", "close", "volume"):
        np.array([0] + [10] * len(stamps), dtype="<f4").tofile(feature / f"{field}.1min.bin")


def test_deferred_margin_candidate_only_local_validate(tmp_path, monkeypatch):
    from backend.services.dataset_release import direct_margin

    days = _december_source(monkeypatch)
    monkeypatch.setattr(cli, "DIRECT_CANDIDATE_PARENT", tmp_path)
    monkeypatch.setattr(cli, "resolve_previous_month_trading_cutoff", lambda _: days[-1])
    monkeypatch.setattr(
        "backend.services.trading_calendar_status.TradingCalendarStatusService.latest_trading_day_on_or_before",
        lambda _, day: days[-2],
    )
    calls = []

    def handler(component):
        def run(layout):
            calls.append(component)
            if component == "factor_h5_static":
                _write_december_outputs(layout, days)
            return {"status": "PASS", "component": component}
        return run

    monkeypatch.setattr(cli, "production_handlers", lambda **kw: {c: handler(c) for c in DIRECT_COMPONENTS})
    monkeypatch.setattr(cli, "validate_direct_candidate_with_smoke",
                        lambda layout, **kw: {"status": "PASS", **direct_margin.validate_publications(layout, days)})
    args = cli._parser().parse_args(["--profile", "qe_hmm_full_v2", "monthly", "--candidate-only",
                                     "--deferred-margin-cutoff", "2026-12-30"])
    from datetime import datetime, timezone
    result = cli._direct_monthly(args, observed_at=datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert calls == list(DIRECT_COMPONENTS)
    assert result["status"] == "LOCAL_VALIDATED"
    assert cli._direct_status()["status"] == "LOCAL_VALIDATED"
    assert result["validation"]["margin_detail_through"] == "2026-12-30"
    assert result["production_writes"] == result["production_pointer_changes"] == 0
    root = tmp_path / result["candidate_root"]
    manifest = json.loads((root / "qe_dataset_manifest.json").read_text(encoding="utf-8"))
    state = json.loads((root / "direct_monthly_state.json").read_text(encoding="utf-8"))
    assert manifest["deferred_source_dates"] == [{"dataset": "margin_detail", "trade_date": "2026-12-31",
                                                  "reason_code": "USER_DEFERRED_COLLECTION"}]
    assert manifest["stop_after"] == "LOCAL_VALIDATE"
    assert manifest["deployable"] is manifest["activatable"] is False
    for record in (state, state["validation"], manifest, result["validation"]):
        assert record["deferred_margin_cutoff"] == "2026-12-30"
    with pytest.raises(DirectMonthlyError):
        cli._direct_monthly(args, observed_at=datetime(2027, 1, 1, tzinfo=timezone.utc))


@pytest.mark.parametrize("dataset", ["margin_detail", "daily_basic", "kline_minute_raw", "cyq_perf", "bak_basic"])
def test_deferred_margin_missing_required_publication(tmp_path, monkeypatch, dataset):
    from backend.services.dataset_release.direct_margin import audit_source
    from backend.services.dataset_release.source_authority import SourceAuditIncomplete

    missing = date(2026, 12, 30 if dataset == "margin_detail" else 31)
    days = _december_source(monkeypatch, missing=(dataset, missing))
    with pytest.raises(SourceAuditIncomplete):
        audit_source(_december_layout(tmp_path), days)


def test_strict_monthly_requires_margin_target(tmp_path, monkeypatch):
    from backend.services.dataset_release.direct_margin import audit_source
    from backend.services.dataset_release.source_authority import SourceAuditIncomplete

    days = _december_source(monkeypatch)
    with pytest.raises(SourceAuditIncomplete):
        audit_source(_december_layout(tmp_path, None), days)


@pytest.mark.parametrize("option", ["bad_margin", "arrived"])
def test_deferred_margin_invalid_or_arrived(tmp_path, monkeypatch, option):
    from backend.services.dataset_release.direct_margin import audit_source

    days = _december_source(monkeypatch, **{option: True})
    with pytest.raises(ValueError, match="margin_detail"):
        audit_source(_december_layout(tmp_path), days)


@pytest.mark.parametrize("day", ["2026-12-31", "2027-01-01", "20261230", "2026-12-32", "2026-12-27", "2026-12-29"])
def test_deferred_margin_requires_previous_session(tmp_path, day):
    from backend.services.dataset_release.direct_margin import audit_source, parse_margin_cutoff

    with pytest.raises(ValueError):
        effective = parse_margin_cutoff(day, date(2026, 12, 31))
        audit_source(_december_layout(tmp_path, effective), [date(2026, 12, 30), date(2026, 12, 31)])


@pytest.mark.parametrize("missing", ["margin_detail", "daily_basic", "artifacts", "source", None])
def test_existing_ready_requires_current_strict_evidence(tmp_path, monkeypatch, missing):
    from backend.services.dataset_release.direct_margin import validate_publications
    from backend.services.dataset_release.source_authority import SourceAuditIncomplete

    days = _december_source(monkeypatch, arrived=missing != "source")
    layout = _december_layout(tmp_path, None)
    layout.candidate_root.mkdir()
    state = initial_state(layout)
    state.update(status=DIRECT_TERMINAL_STATUS, validation={"status": "PASS"})
    for record in state["components"].values():
        record["status"] = "PASS"
    write_state(layout, state)
    layout.factor_root.mkdir(parents=True, exist_ok=True)
    (layout.factor_root / "meta.json").write_text(json.dumps({"end": days[-1].isoformat()}), encoding="utf-8")
    if missing != "artifacts":
        _write_december_outputs(layout, days, missing=missing)
    runner = DirectMonthlyRunner(
        {name: lambda _: pytest.fail("unexpected rebuild") for name in DIRECT_COMPONENTS},
        validator=lambda current: {"status": "PASS", **validate_publications(current, days)},
    )
    if missing is None:
        result = runner.run(layout)
        assert result["status"] == DIRECT_TERMINAL_STATUS
        assert result["validation"]["margin_detail_through"] == days[-1].isoformat()
    else:
        with pytest.raises({"artifacts": FileNotFoundError, "source": SourceAuditIncomplete}.get(missing, ValueError)):
            runner.run(layout)


@pytest.mark.parametrize("bars", [0, 239, 240])
def test_calendar_without_usable_cutoff_bars_cannot_reach_local_validated(tmp_path, monkeypatch, bars):
    from backend.services.dataset_release.direct_margin import validate_publications

    days = _december_source(monkeypatch)
    layout = _december_layout(tmp_path)

    def build(current):
        _write_december_outputs(current, days)
        path = current.components_root / "minute_bin_candidate/features/sh600000/close.1min.bin"
        values = [0] + [10] * (240 * (len(days) - 1) + bars)
        if bars == 240:
            values[-1] = float("nan")
        np.array(values, dtype="<f4").tofile(path)
        return {"status": "PASS", "component": "factor_h5_static"}

    def handler(name):
        return lambda _: {"status": "PASS", "component": name}

    handlers = {name: handler(name) for name in DIRECT_COMPONENTS}
    handlers["factor_h5_static"] = build
    runner = DirectMonthlyRunner(handlers, validator=lambda cur: {"status": "PASS", **validate_publications(cur, days)})
    with pytest.raises(ValueError, match="240-bar"):
        runner.run(layout)
    assert read_state(layout)["status"] == "FAILED"


def test_deferred_margin_other_artifact_short(tmp_path, monkeypatch):
    from backend.services.dataset_release.direct_margin import validate_publications

    days = _december_source(monkeypatch)
    layout = _december_layout(tmp_path)
    _write_december_outputs(layout, days, missing="daily_basic")
    with pytest.raises(ValueError, match="daily_basic"):
        validate_publications(layout, days)


@pytest.mark.parametrize("args", [
    ["monthly", "--candidate-only"], ["--profile", "qe_hmm_full_v2", "monthly"],
    ["--profile", "qe_hmm_full_v2", "monthly", "--candidate-only", "--scope", "sample"],
])
def test_deferred_margin_cli_refuses_unsafe_routes(args):
    assert cli.main([*args, "--deferred-margin-cutoff", "2026-12-30"]) == 2


def test_deferred_margin_deploy_and_activation_refused(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from contextlib import nullcontext
    from backend.services.dataset_release import monthly_immutable_deploy as deploy, monthly_unified as unified
    from backend.services.dataset_release.direct_margin import margin_binding

    layout = _december_layout(tmp_path)
    root = layout.candidate_root
    root.mkdir()
    (root / "qe_dataset_manifest.json").write_text(json.dumps(margin_binding(layout)), encoding="utf-8")
    plan = {"candidate_root": str(root)}
    with pytest.raises(deploy.MonthlyImmutableDeployError, match="LOCAL_VALIDATE"):
        deploy._inventory(SimpleNamespace(plan=plan), dataset_manifest_sha256="a" * 64)
    store = SimpleNamespace(operation_root=lambda _: tmp_path, locks=tmp_path,
                            read_state=lambda _: {"status": unified.ReleaseState.READY_TO_ACTIVATE.value},
                            read_request=lambda _: {"candidate_only": False}, read_plan=lambda _: plan)
    monkeypatch.setattr(unified, "_exclusive_lock", lambda _: nullcontext())
    monkeypatch.setattr("backend.services.dataset_release.monthly_minute_adoption.guard_minute_activation",
                        lambda *_: None)
    with pytest.raises(unified.MonthlyReleaseConflict, match="LOCAL_VALIDATE"):
        unified.MonthlyReleaseService.activate(SimpleNamespace(store=store), "test", authorization_store=None,
                                               authorization_ref="unused", principal="fixture", verify_after=None)


def test_deferred_margin_invalid_refresh_and_prior_gap(tmp_path, monkeypatch):
    from backend.services.dataset_release.direct_margin import audit_source
    from backend.services.dataset_release.source_authority import SourceAuditIncomplete

    for issue in (
        {"missing": ("margin_detail", date(2018, 8, 1))},
        {"invalid": ("margin_detail", date(2026, 12, 30))},
        {"invalid": ("daily_basic", date(2026, 12, 31))},
    ):
        days = _december_source(monkeypatch, **issue)
        with pytest.raises(SourceAuditIncomplete):
            audit_source(_december_layout(tmp_path), days)


def test_deferred_margin_strict_complete_source_is_publishable(tmp_path, monkeypatch):
    from backend.services.dataset_release.direct_margin import audit_source, margin_binding, require_publishable

    days = _december_source(monkeypatch, arrived=True)
    layout = _december_layout(tmp_path, None)
    assert audit_source(layout, days)["margin_detail_through"] == "2026-12-31"
    assert margin_binding(layout) == {}
    layout.candidate_root.mkdir()
    state = initial_state(layout)
    state["status"] = DIRECT_TERMINAL_STATUS
    layout.state_path.write_text(json.dumps(state), encoding="utf-8")
    require_publishable(layout.candidate_root, ValueError)


def test_deferred_margin_state_blocks_replaced_manifest(tmp_path):
    from backend.services.dataset_release.direct_margin import require_publishable

    layout = _december_layout(tmp_path)
    layout.candidate_root.mkdir()
    layout.state_path.write_text(json.dumps(initial_state(layout)), encoding="utf-8")
    (layout.candidate_root / "qe_dataset_manifest.json").write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="LOCAL_VALIDATE"):
        require_publishable(layout.candidate_root, ValueError)
    with pytest.raises(DirectMonthlyError):
        read_state(_december_layout(tmp_path, None))


def test_deferred_margin_partial_non_margin_fails(tmp_path, monkeypatch):
    from backend.services.dataset_release.direct_margin import audit_source

    days = _december_source(monkeypatch, partial=("daily_basic", date(2026, 12, 31)))
    with pytest.raises(ValueError, match="daily_basic"):
        audit_source(_december_layout(tmp_path), days)
