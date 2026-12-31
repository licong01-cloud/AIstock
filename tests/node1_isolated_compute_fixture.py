"""Fixed CPU-only worker components in a disposable Linux namespace. No scheduler or database."""
import json
import os
from pathlib import Path
import sys

import numpy as np
import pandas as pd

from backend.services.quantevolver.backtest_base_data_memory_cache import BacktestBaseDataMemoryCache
from backend.services.quantevolver.correlation_engine import CorrelationEngine
from backend.services.quantevolver.factor_official_evaluation_service import _metric_enrichment
from backend.services.quantevolver.offline_code_text_factor_executor import OfflineCodeTextFactorExecutor
from backend.services.quantevolver.official_factor_batch_compute_service import _compute_factor_with_optional_metrics
from backend.services.quantevolver.qe_eval_v2_metric_engine import _pearson_ic_from_matrices


def fixture(directory, worker):
    print(json.dumps(dict(pid=os.getpid(), attempt=worker, event="start",
                          cgroup=Path("/proc/self/cgroup").read_text().strip() if sys.platform == "linux" else None)), flush=True)
    if sys.platform == "linux":
        group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
        limits = {key: int((group / key).read_text()) for key in ("memory.max", "memory.swap.max", "memory.oom.group")}
        if limits != {"memory.max": 4 * 1024**3, "memory.swap.max": 0, "memory.oom.group": 1}:
            raise RuntimeError("fixture_scope_unverified")
        print(json.dumps(dict(event="isolation", **limits)), flush=True)
    from backend.services.quantevolver.task_runtime_probe import CUSTOM, code_digest
    print(json.dumps(dict(event="measured", handlers={name: code_digest(name) for name in CUSTOM})), flush=True)
    cache = BacktestBaseDataMemoryCache(directory, "2020-01-02", "2020-01-02")
    offline = OfflineCodeTextFactorExecutor(cache)
    frame = pd.DataFrame()
    for key, formula in (("FixtureOne", "x"), ("FixtureTwo", "(x * 7) % 43")):
        source = f"""import pandas as pd
x = pd.Series(range(40))
result = pd.DataFrame({{'datetime': '2020-01-02', 'instrument': x.astype(str), '{key}': {formula}}})
"""
        attempt = _compute_factor_with_optional_metrics(offline, key, source)
        if not attempt.success:
            raise ValueError(attempt.error)
        frame[key] = attempt.dataframe.iloc[:, 0]
    path = directory / "fixture.parquet"
    frame.to_parquet(path)
    print(json.dumps(dict(event="factors", count=len(frame.columns))), flush=True)
    data = pd.read_parquet(path)
    x = data.iloc[:, 0].to_numpy(dtype=float)[None, :]
    y = data.iloc[:, 1].to_numpy(dtype=float)[None, :]
    ic = float(_pearson_ic_from_matrices(x, y)[0])
    metric = _metric_enrichment({"ic": ic})
    if not np.isclose(ic, np.corrcoef(x[0], y[0])[0, 1]):
        raise ValueError("invalid fixture metric")
    (directory / "evaluation.json").write_text(json.dumps(dict(ic=ic, enrichment=metric), allow_nan=False))
    print(json.dumps(dict(event="metric", ic=ic)), flush=True)
    engine = CorrelationEngine(None, compute_device="cpu", hdf5_dir=str(directory))
    clipped = engine._winsorize_cross_section(data)
    cross = engine._cross_sectional_spearman_gemm(clipped)
    if not np.allclose(cross, clipped.corr(method="spearman")):
        raise ValueError("correlation mismatch")
    np.save(directory / "correlation.npy", cross, allow_pickle=False)
    print(json.dumps(dict(event="correlation", pair=float(cross[0, 1]))), flush=True)


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    if not directory.resolve().is_relative_to("/tmp") or directory.is_symlink():
        raise ValueError("validation root required")
    fixture(directory, sys.argv[2])
