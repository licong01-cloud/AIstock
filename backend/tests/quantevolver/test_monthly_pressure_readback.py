"""Tiny CPU fixtures. All telemetry is synthetic and all artifacts are private."""
import json
import sys
import time
from hashlib import sha256
from unittest.mock import MagicMock, Mock

import numpy as np
import pandas as pd
import psutil
import pytest

from backend.services.quantevolver import backtest_base_data_memory_cache as base
from backend.services.quantevolver import official_factor_batch_compute_service as batch
from backend.services.quantevolver import wsl_custom_compute as scope


G = scope.GIB


def sample(**overrides):
    fields = dict(sample_time=0, available=48 * G, swap_free=40 * G, swap_in_bytes=0,
                  swap_out_bytes=0, disk_free_bytes=50 * G, memory_full_avg10=0, io_full_avg10=0)
    return {**fields, **overrides}


def groups():
    job = {"max": 40 * G, "current": 9 * G, "swap.current": 0, "swap.max": 24 * G}
    parent = {"max": 56 * G, "current": 10 * G, "swap.current": 0, "swap.max": 32 * G}
    return job, parent


@pytest.mark.parametrize("field,value", [
    ("io_full_avg10", 20), ("memory_full_avg10", 10), ("disk_free_bytes", G), ("swap_free", G),
])
def test_pressure_stops_before_new_worker(field, value):
    job, parent = groups()
    assert scope.PressureWindow().observe(job, parent, sample(**{field: value}), 8192)["reason"]


def test_quota_growth_and_paging_are_independent():
    job, parent = groups()
    job["swap.current"] = 10 * G
    window = scope.PressureWindow()
    assert window.observe(job, parent, sample(), 8192)["reason"] is None
    assert window.observe(job, parent, sample(sample_time=2, swap_in_bytes=2 * G), 8192)["reason"] == (
        "paging_rate_exceeded")
    job["swap.current"] += 8 * G
    assert window.observe(job, parent, sample(sample_time=3, swap_in_bytes=2 * G), 8192)["reason"] == (
        "swap_growth_hard_stop_exceeded")
    job["swap.current"] = 24 * G
    assert scope.PressureWindow().observe(job, parent, sample(), 8192)["reason"] == "swap_quota_exhausted"


def panel():
    dates = pd.bdate_range("2025-01-02", periods=43)
    idx = pd.MultiIndex.from_product([dates, [f"{n:06d}.SZ" for n in range(40)]],
                                     names=["datetime", "instrument"])
    x = np.random.default_rng(72).normal(size=len(idx))
    x[::59] = np.nan
    return pd.DataFrame(dict(close=100+x, twap=101+2*x, volume=np.arange(len(x))), index=idx)


def inputs(path):
    daily = panel()
    daily.to_hdf(path / "daily_pv.h5", key="data", format="table")
    margin = daily.iloc[::2, :1].rename(columns={"close": "md_cash"})
    margin.to_hdf(path / "margin_detail.h5", key="data", format="table")
    static = pd.DataFrame({f"x{i}": daily.close + i for i in range(120)}, index=daily.index)
    static["md_cash"] = -100.
    static.to_parquet(path / "static_factors.parquet", row_group_size=117)
    return daily


def factor_data(tmp_path, segmented):
    dates = panel().index.levels[0]
    read = pd.read_hdf
    if segmented:
        def read(path):
            with pd.HDFStore(path, mode="r") as store:
                return base._decode_table(store)
    cache = base.BacktestBaseDataMemoryCache.load_once(
        tmp_path, str(dates[1].date()), str(dates[-1].date()), project_static=True, hdf_reader=read)
    columns = ["x" + str(i) for i in range(80)] + ["md_cash"]
    source = "s = pd.read_parquet('static_factors.parquet', columns=" + repr(columns) + ")"
    assert set(base.static_columns(source)) == set(columns)
    plan = base.projected_load_plan(tmp_path, column_sets=[columns])
    assert plan["static_columns"] == 81 and not plan["full_width"]
    frame = cache.get("static_factors.parquet", columns=columns)
    daily = cache.get("daily_pv.h5")
    twap = daily.twap.groupby(level=1).transform(lambda s: s.rolling(7, min_periods=3).mean())
    values = pd.DataFrame(dict(rolling=twap, pit=frame.md_cash, cross=frame.x0.rank(pct=True)), index=frame.index)
    return frame, values


@pytest.mark.parametrize("case", ["normal", "tight", "paging", "over"])
def test_matrix(case, tmp_path, monkeypatch):
    daily = inputs(tmp_path)
    job, parent = groups()
    if case == "tight":
        job["current"] = 27 * G
        parent["current"] = 28 * G
    elif case == "paging":
        job["swap.current"] = 2 * G
    elif case == "over":
        job["current"] = 28 * G
        parent["current"] = 29 * G
    records = []
    for variant in ("before", "after"):
        monkeypatch.setattr(base, "DECODE_ROWS", 113 if variant == "after" else 65536)
        started = time.perf_counter()
        frame, output = factor_data(tmp_path, variant == "after")
        if variant == "before":
            reference = (frame, output)
        else:
            for actual, expected in zip((frame, output), reference):
                pd.testing.assert_frame_equal(actual, expected, check_exact=True)
        pd.testing.assert_series_equal(frame.md_cash, daily.close.iloc[::2].unstack().reindex(
            index=daily.index.levels[0], columns=daily.index.levels[1]).shift(1).iloc[1:].stack(
                dropna=False), check_names=False, check_exact=True)
        proof = scope.budget(job, parent, 48 * G, 2, 0, 12 * G)
        gate = scope.PressureWindow()
        gate.observe(job, parent, sample(), 8192)
        paging = 2 * G if case == "paging" else 0
        data = sample(sample_time=2, swap_in_bytes=paging, swap_out_bytes=paging,
                      io_full_avg10=21 if paging else 0, memory_full_avg10=12 if paging else 0)
        measure = gate.observe(job, parent, data, 8192)
        parked = not proof["additional_workers"] or (variant == "after" and measure["reason"] is not None)
        if parked:
            assert proof["additional_workers"] == 0 or measure["reason"]
            assert not (tmp_path / variant).exists()
            resumed = scope.budget(*groups(), 48 * G, 2, 0, 12 * G)
            assert resumed["additional_workers"] and not scope.PressureWindow().observe(
                *groups(), sample(), 8192)["reason"]
        root = tmp_path / variant
        root.mkdir()
        writer = batch.OfficialFactorBatchComputeService()
        writer._generation_dir = root
        (root / "single").mkdir()
        files = []
        for name in output:
            path = writer._write_single_atomic(name, output[[name]])
            pd.testing.assert_frame_equal(pd.read_parquet(path), output[[name]].rename(columns={name: "value"}),
                                          check_exact=True)
            files.append(sha256(path.read_bytes()).hexdigest())
        checksum = sha256("".join(files).encode()).hexdigest()
        # Read the completed files back independently after the modeled gate recovers.
        for name, expected in zip(output, files):
            assert sha256((root / "single" / f"{name}.parquet").read_bytes()).hexdigest() == expected
        ram = psutil.Process().memory_info()
        assert ram.rss < G
        records.append(dict(case=case, variant=variant, node=sys.platform, parked=parked,
                            peak_process_bytes=getattr(ram, "peak_wset", ram.rss),
                            elapsed_ms=round((time.perf_counter() - started) * 1000, 2),
                            digest=checksum, model_ram_bytes=job["current"], **measure))
    assert records[0]["digest"] == records[1]["digest"]
    assert records[1]["parked"] == (case in ("paging", "over"))
    print("MATRIX", json.dumps(records))


def context(daily):
    close = daily.close.unstack()
    return dict(close_unstacked=close, fwd_ret_mats={f"{i}d": close.shift(-i) / close - 1
                                                   for i in (1, 3, 5, 10, 20)},
                data_start=str(close.index[0].date()), data_end=str(close.index[-1].date()),
                calc_batch_id="isolated", st_pit_eligible_mask=close.notna())


def run_entry(runner, payload, tmp_path, monkeypatch):
    path = tmp_path / "payload.json"
    path.write_text(json.dumps(dict(task_id="worker", **payload)))
    events = []
    monkeypatch.setattr(runner, "_emit", events.append)
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda op: None)
    monkeypatch.setattr(sys, "argv", [runner.__file__, str(path)])
    code = runner.main()
    terminal = events[-1].get("data", events[-1])
    assert code == 0 and terminal["success"], terminal.get("error", terminal)
    assert terminal["worker_task_id"] == "worker"
    return terminal


def test_three_cpu_entrypoints(monkeypatch, tmp_path):
    from backend.scripts import run_official_factor_full_compute_wsl as full
    from backend.scripts import run_official_evaluation_wsl as evaluation
    from backend.scripts import run_correlation_compute_wsl as correlation
    from backend.services.quantevolver import factor_official_evaluation_service as ev
    from backend.services.quantevolver import qe_eval_v2_metric_engine as engine
    from backend.services.quantevolver import correlation_compute_service as matrix
    from backend.services.quantevolver.factor_value_loader import FactorValueLoader
    from backend.services.quantevolver.correlation_engine import CorrelationEngine
    from backend.services.quantevolver.task_runtime_probe import CUSTOM, code_digest

    data = inputs(tmp_path)
    ctx = context(data)
    roster = [dict(id=i, factor_name=name, code_text="import pandas as pd\n"
                   "df = pd.read_hdf('daily_pv.h5')\nresult = " + expression)
              for i, (name, expression) in enumerate([("price", "df.close"), ("squared", "(df.close-100)**2")])]
    names = [r["factor_name"] for r in roster]
    start, end = ctx["data_start"], ctx["data_end"]
    root = tmp_path / "node1" / "factor_values"
    writer = batch.OfficialFactorBatchComputeService()
    writer._eligibility_service = Mock(list_eligible_factors=Mock(return_value=roster))
    writer._universe_service = Mock(metadata=Mock(return_value={}), build_eligible_index=Mock(return_value=data.index))
    writer._resolve_qlib_bin_path = lambda _: tmp_path
    writer._load_factor_ids = lambda: {r["factor_name"]: r["id"] for r in roster}
    writer._metric_writer = lambda: sink
    writer._promote_snapshot_if_ready = lambda **kw: dict(status="promoted")
    # The only persistence targets are a temporary parquet tree and an in-memory metric ledger.
    rows = []

    def save(payload, **kwargs):
        rows.extend(payload["metrics"])
        return dict(inserted=len(payload["metrics"]), skipped=0, errors=[])

    sink = Mock(_save_metrics=save)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_ROOT", root)
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_META_PATH", root / "_meta.json")
    monkeypatch.setattr(batch, "OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR", root / "checkpoints")
    monkeypatch.setattr(batch, "OfficialFactorBatchComputeService", lambda **kw: writer)
    monkeypatch.setattr(batch, "assert_wsl_runtime", lambda op: None)
    monkeypatch.setattr(batch, "_resource_snapshot", lambda **kw: batch.ResourceSnapshot(80, 50, 0, 48000, 60))
    monkeypatch.setattr(scope, "_scope", None)
    monkeypatch.setattr(scope, "last_proof", None)
    monkeypatch.setattr(batch.multiprocessing, "get_all_start_methods", lambda: ["spawn"])
    kinds = []
    monkeypatch.setattr(scope, "enter", lambda payload: kinds.append(scope.workload_kind(sys.argv[0], payload)))
    monkeypatch.setattr(engine, "prepare_shared_context", lambda **kw: ctx)
    monkeypatch.setattr(engine, "EVAL_WINDOWS", {"full": None})
    monkeypatch.setattr(engine, "REQUIRED_DAYS", {"full": 2})
    monkeypatch.setattr(batch, "get_conn", lambda: pytest.fail("external batch DB access"))
    assert set(CUSTOM) == {"official_factor_full_compute", "official_evaluation", "correlation_compute"}
    seals = {task: code_digest(task) for task in sorted(CUSTOM)}
    assert all(len(value) == 64 for value in seals.values())
    assert scope.workload_kind("run_official_factor_full_compute_wsl.py", {}) == scope.guard.OFFICIAL
    payload = dict(factor_names=names, workers=1, batch_size=1, factor_data_dir=str(tmp_path),
                   start_date=start, end_date=end, expected_factor_count=2, data_date=end.replace("-", ""))
    receipt = run_entry(full, payload, tmp_path, monkeypatch)
    assert receipt["success_count"] == 2 and {r["factor_name"] for r in rows} == set(names)
    loader = FactorValueLoader(source="single", pipeline_dir=str(root))
    readback = []
    for n, expected in zip(names, [data.close, (data.close-100)**2]):
        loaded = loader.load_single_factor(n)
        pd.testing.assert_series_equal(loaded.iloc[:, 0], expected, check_exact=True, check_names=False)
        readback.append(loaded)
    evaluator = ev.FactorOfficialEvaluationService()
    evaluator._eligibility_service = writer._eligibility_service
    evaluator._universe_service = writer._universe_service
    evaluator._universe_service.get_window_union_instruments.return_value = list(ctx["close_unstacked"])
    evaluator._get_official_factor_value_loader = lambda: loader
    evaluator._resolve_qlib_bin_path = lambda: tmp_path
    evaluator._save_metrics = save
    evaluator._save_monthly_ic = Mock()
    monkeypatch.setattr(ev, "_OFFICIAL_FACTOR_WINDOW_START", start)
    monkeypatch.setattr(ev, "_OFFICIAL_FACTOR_VALUE_CACHE_DIR", root)
    monkeypatch.setattr(ev, "assert_wsl_runtime", lambda op: None)
    monkeypatch.setattr(ev, "get_conn", MagicMock())
    monkeypatch.setattr(ev, "FactorOfficialEvaluationService", lambda: evaluator)
    initial = list(rows)
    rows.clear()
    assert run_entry(evaluation, payload, tmp_path, monkeypatch)["pipeline_summary"]["success"] == 2

    def stable(rows):
        return sorted([(r["factor_name"], r["eval_window"], r["ic_mean"], r["rank_ic_mean"]) for r in rows])
    assert stable(rows) == stable(initial)
    assert len(rows) == 2

    # Run the CPU matrix engine with the local generation and a disposable publication sink.
    def frozen_consumer(*, frozen_payload, factor_names, **kw):
        assert frozen_payload["monthly_binding"]["dataset_binding"]["node_id"] == "rdagent-node1"
        cpu = CorrelationEngine(loader, window=43, half_life=10, min_stocks=20, min_days=3,
                                hdf5_dir=str(root / "matrix"), compute_device="cpu")
        outcome = cpu.compute_full_matrix(factor_names, as_of_date=end, save_hdf5=False)
        np.save(tmp_path / "matrix.npy", outcome.matrix, allow_pickle=False)
        return dict(success=True, factors=outcome.factor_names)

    monkeypatch.setattr(matrix, "run_correlation_compute_local", frozen_consumer)
    d02 = dict(payload, monthly_binding=dict(dataset_binding=dict(node_id="rdagent-node1")), compute_device="cpu")
    assert run_entry(correlation, d02, tmp_path, monkeypatch)["factors"] == names
    result = np.load(tmp_path / "matrix.npy", allow_pickle=False)
    assert result.shape == (2, 2) and np.isfinite(result).all()
    np.testing.assert_array_equal(np.diag(result), np.ones(2))
    assert abs(result[0, 1]) < 1.0
    assert np.array_equal(result, result.T)
    assert kinds == [scope.guard.OFFICIAL, scope.guard.OFFICIAL, "cpu"]
    print("HANDLERS", json.dumps(seals), sha256(result.tobytes()).hexdigest(), len(readback))
    print("CUSTOM_CPU", sha256(result.tobytes()).hexdigest(), len(rows), len(readback))


def test_credit_excludes_shared_base_and_sibling_growth():
    job, parent = groups()
    job.update(current=17 * G, stat={"anon": 9 * G})
    parent.update(current=32 * G)
    kwargs = dict(running=1, running_peak=12 * G, resident_bytes=12 * G)
    first = scope.budget(job, parent, 48 * G, 1, 0, 12 * G, **kwargs)
    assert first["pending_running_bytes"] == 12 * G and first["additional_workers"] == 0
    paid = scope.budget(job, parent, 48 * G, 1, 0, 12 * G, private_growth=2 * G, **kwargs)
    assert paid["pending_running_bytes"] == 10 * G and paid["additional_workers"] == 1
    assert paid["net_headroom_bytes"] == first["net_headroom_bytes"]
    job.pop("stat")
    assert scope.budget(job, parent, 48 * G, 1, 0, 12 * G, private_growth=3 * G, **kwargs)[
        "pending_running_bytes"] == 12 * G


def test_job_psi_disk_and_admission_agree(tmp_path, monkeypatch):
    job, parent = groups()
    folder = tmp_path / "slice" / "job"
    folder.mkdir(parents=True)
    monkeypatch.setattr(scope, "_scope", folder)
    monkeypatch.setattr(scope, "_peak", scope.OFFICIAL_PEAK)
    monkeypatch.setattr(scope, "_pressure", None)
    monkeypatch.setattr(scope, "ROOT", tmp_path)
    monkeypatch.setattr(scope, "read_group", lambda path: job if path == folder else parent)
    monkeypatch.setattr(scope.guard, "memory_snapshot", lambda name: sample())
    monkeypatch.setattr(scope.guard.shutil, "disk_usage", lambda p: Mock(free=42 * G))
    for resource in ["memory", "io"]:
        (folder / (resource + ".pressure")).write_text("full avg10=0 avg60=0 total=0")
    assert scope.runtime_pressure(8192, folder)["reason"] is None
    (folder / "io.pressure").write_text("full avg10=20.0 avg60=0 total=0")
    assert scope.runtime_pressure(8192, folder)["reason"] == scope.guard.pressure_reason(sample(io_full_avg10=20))
    (folder / "io.pressure").write_text("full avg10=0 avg60=0 total=0")
    monkeypatch.setattr(scope.guard.shutil, "disk_usage", lambda p: Mock(free=G))
    assert scope.runtime_pressure(8192, folder)["reason"] == scope.guard.pressure_reason(sample(disk_free_bytes=G))
    (folder / "io.pressure").write_text("some avg10=0 total=0")
    with pytest.raises(RuntimeError, match="pressure"):
        scope.runtime_pressure(8192, folder)


def test_hdf_unsorted_small_blocks_and_sliced_owner(tmp_path, monkeypatch):
    monkeypatch.setattr(base, "DECODE_ROWS", 61)
    path = tmp_path / "sample.h5"
    shuffled = panel().sample(frac=1, random_state=42)
    shuffled.to_hdf(path, format="table", key="data")
    with pd.HDFStore(path, "r") as reader:
        decoded = base._decode_table(reader)
    pd.testing.assert_frame_equal(pd.read_hdf(path), decoded, check_exact=True)
    pd.testing.assert_frame_equal(pd.read_hdf(path).sort_index(), decoded.sort_index(), check_exact=True)
    mask = np.arange(len(decoded)) % 3 == 0
    excerpt = base._copy_slice_releasing_parent(decoded, mask)
    assert not np.shares_memory(decoded.close.to_numpy(copy=False), excerpt.close.to_numpy(copy=False))


def test_static_chunk_missing_integer_and_immutable_projection(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq

    size = 43 * 40
    daily = inputs(tmp_path)
    path = tmp_path / "static_factors.parquet"
    data = pa.Table.from_pandas(pd.DataFrame({"x": np.arange(size, dtype=np.int32)}, index=daily.index))
    storage = data.column("x").to_numpy()
    nulls = np.arange(size) == 259
    pq.write_table(data.set_column(0, "x", pa.array(storage, mask=nulls)), path, row_group_size=71)
    dates = daily.index.levels[0]
    cache = base.BacktestBaseDataMemoryCache.load_once(
        tmp_path, str(dates[0].date()), str(dates[-1].date()), project_static=True)
    monkeypatch.setattr(base, "DECODE_ROWS", 101)
    expected = pd.read_parquet(path)
    actual = cache.get(path)
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    actual.iloc[1, 0] = -1
    pd.testing.assert_frame_equal(cache.get(path), expected, check_exact=True)


def test_missing_or_stale_telemetry_cannot_create_slots():
    window = scope.PressureWindow()
    job, parent = groups()
    for field in ("disk_free_bytes", "swap_in_bytes", "memory_full_avg10"):
        incomplete = sample()
        incomplete.pop(field)
        with pytest.raises(KeyError):
            scope.PressureWindow().observe(job, parent, incomplete, 8192)
    window.observe(job, parent, sample(sample_time=1, swap_in_bytes=G), 8192)
    with pytest.raises(ValueError, match="clock"):
        window.observe(job, parent, sample(), 8192)
    with pytest.raises(ValueError, match="counter"):
        window.observe(job, parent, sample(sample_time=2), 8192)
    job["swap.current"] = 8 * G
    assert window.observe(job, parent, sample(sample_time=3, swap_in_bytes=G), 24576)["reason"] == (
        "swap_growth_hard_stop_exceeded")


def test_partial_pss_does_not_bypass_memory_limit(monkeypatch):
    first = batch.ResourceSnapshot(260, 10, 0, 40000, 100)
    last = batch.ResourceSnapshot(350, None, 0, 40000, None)
    calls = Mock(side_effect=[first, last])
    monkeypatch.setattr(batch, "_process_memory_snapshot", calls)
    monkeypatch.setattr(batch, "_available_memory_mb", lambda: 40000)
    combined = batch._resource_snapshot(extra_pids=[100000, 100000])
    assert calls.call_count == 2 and combined.rss_mb == 610
    assert combined.pss_mb is None and combined.uss_mb is None

def test_pressure_read_error_is_a_failed_gate(tmp_path, monkeypatch):
    worker = batch.OfficialFactorBatchComputeService()
    worker._generation_dir = tmp_path
    monkeypatch.setattr(batch, "_resource_snapshot", lambda **kw: batch.ResourceSnapshot(80, 50, 0, 48000, 60))
    monkeypatch.setattr(scope, "runtime_pressure", Mock(side_effect=FileNotFoundError("io.pressure")))
    decision = worker._check_resource_gate("during_batch", swap_baseline_mb=0, task_id="isolated")
    assert not decision.ok and decision.reason == "pressure_unavailable"
    assert "io.pressure" in decision.detail["error"]
