import json
from unittest.mock import Mock
from uuid import uuid4

import numpy as np
import pandas as pd
import pytest

from backend.services.quantevolver import correlation_engine as ce
from backend.services.quantevolver import correlation_compute_service as svc
from backend.services.quantevolver import factor_compute_preflight as checks
from backend.services.quantevolver.correlation_chunks import device_route


def sample():
    days = pd.date_range("2025-02-03", periods=4)
    index = pd.MultiIndex.from_product([days, range(50)])
    panel = pd.DataFrame(np.random.default_rng(5).normal(size=(200, 4)), index=index, columns=list("abcd"))
    panel.iloc[0, 1] = np.nan
    loader = Mock()
    loader.get_trading_dates.return_value = days.strftime("%Y-%m-%d").tolist()
    loader.load_factor_panel.return_value = panel
    return ce.CorrelationEngine(loader, window=4, min_stocks=30, min_days=2, gpu=0)


def binding():
    return dict(release_id="R", manifest_sha256="a"*64, pit_version="P", universe_key="U",
                catalog_digest="c"*64, cache_generation=uuid4().hex, binding_digest="b"*64,
                backtest_end="2025-02-06", compute_device="cpu")


def compute(engine, root=None, identity=None, progress=None):
    return engine.compute_full_matrix(list("abcd"), as_of_date="2025-02-06", save_hdf5=False,
                                      checkpoint_root=root, frozen_identity=identity, on_progress=progress)


def publish(root, identity, result):
    identity.setdefault("chunk_identity", result.metadata["chunk_identity"])
    identity.setdefault("runtime_validation", {"gate_status": "passed"})
    folder = root / "matrices" / batch_key(identity)
    result.metadata["hdf5_path"] = str(folder / "test.h5")
    records = result.to_db_records(threshold=-1)
    return svc._persist_correlations_batch(records, identity, replace_all=True, correlation_result=result)


def batch_key(identity):
    return identity["matrix_batch"].replace("-", "")


def test_resume_and_atomic_publish(tmp_path, monkeypatch):
    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: pytest.fail("CUDA probed"))
    frozen = binding()
    root = tmp_path / frozen["binding_digest"] / frozen["cache_generation"] / "factor_values"
    reference = compute(sample())
    prior = dict(frozen, matrix_batch=str(uuid4()))
    reference.metadata["chunk_identity"] = "old"
    publish(root, prior, reference)
    pointer = root / "matrices" / (frozen["catalog_digest"] + ".json")
    before = {p: p.read_bytes() for p in pointer.parent.rglob("*") if p.is_file()}

    def interrupt(done, total):
        if done == 2:
            raise TimeoutError

    with pytest.raises(TimeoutError):
        compute(sample(), root, frozen, interrupt)
    assert len(list(root.rglob("*.npz"))) == 2
    assert all(path.read_bytes() == data for path, data in before.items())
    engine = sample()
    kernel = Mock(wraps=engine._cross_sectional_spearman_gemm)
    monkeypatch.setattr(engine, "_cross_sectional_spearman_gemm", kernel)
    resumed = compute(engine, root, frozen)
    assert kernel.call_count == resumed.metadata["recomputed_chunk_count"] == 2
    np.testing.assert_array_equal(resumed.matrix, reference.matrix)
    assert resumed.to_db_records(-1) == reference.to_db_records(-1)
    identity = dict(frozen, matrix_batch=str(uuid4()), chunk_identity=resumed.metadata["chunk_identity"])
    original = checks.write_index

    def lose_pointer(path, data):
        if path == pointer:
            raise OSError("lost pointer")
        original(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(checks, "write_index", lose_pointer)
        with pytest.raises(OSError, match="lost pointer"):
            publish(root, identity, resumed)
    assert all(path.read_bytes() == data for path, data in before.items())
    receipt = svc.recover_matrix(root, identity, list("abcd"))
    assert receipt["recomputed_chunk_count"] == 0
    with pytest.raises(ValueError, match="superseded"):
        svc.recover_matrix(root, prior, list("abcd"))
    assert json.loads(pointer.read_text())["job"] == batch_key(identity)
    monkeypatch.setattr(checks, "write_index", lambda *a: pytest.fail("ack wrote files"))
    assert svc.recover_matrix(root, identity, list("abcd"))["pair_count"] == 6
    np.testing.assert_array_equal(ce.CorrelationResult.from_hdf5(receipt["hdf5_path"]).matrix, reference.matrix)


def test_isolation_and_corruption(tmp_path):
    frozen = binding()
    compute(sample(), tmp_path, frozen)
    assert compute(sample(), tmp_path, frozen).metadata["recomputed_chunk_count"] == 0
    next(tmp_path.rglob("*.npz")).write_bytes(b"broken")
    assert compute(sample(), tmp_path, frozen).metadata["recomputed_chunk_count"] == 1
    for key in frozen:
        if key != "compute_device":
            other = dict(frozen, **{key: "rotated"})
            assert compute(sample(), tmp_path, other).metadata["recomputed_chunk_count"] == 4


def test_device_budget(monkeypatch):
    from backend.mcp.modules.factor_correlation import _body
    from backend.routers.factor_correlation import FactorCorrelationPlanRequest, request_options

    for policy in (dict(gpu=0), dict(GPU=0), dict(allow_gpu=False), dict(resources={"GPU": 0})):
        with pytest.raises(ValueError):
            device_route(dict(policy, compute_device="cuda"))
        assert device_route(policy)["compute_device"] == "cpu"
    body = _body(dict(compute_device="cuda", allow_gpu=True))
    assert request_options(FactorCorrelationPlanRequest(**body))["compute_device"] == "cuda"
    with pytest.raises(ValueError):
        device_route({"compute_device": "cuda"}, {"gpu": 0})
    assert device_route({"compute_device": "cpu", "GPU": 1})["GPU"] == 0
    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: pytest.fail("unexpected CUDA"))
    engine = ce.CorrelationEngine(None, compute_device="cpu")
    engine._cross_sectional_spearman_gemm(pd.DataFrame(np.random.default_rng(2).normal(size=(50, 2))))


def test_explicit_accelerator_metadata_and_unavailable_backend(monkeypatch):
    panel = pd.DataFrame(np.random.default_rng(13).normal(size=(50, 2)))
    engine = ce.CorrelationEngine(None, compute_device="gpu", allow_gpu=True)
    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: None)
    with pytest.raises(RuntimeError, match="CUDA"):
        engine._cross_sectional_spearman_gemm(panel)
    backend = object()
    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: backend)
    kernel = Mock(return_value=np.eye(2))
    monkeypatch.setattr(engine, "_gemm_pearson_gpu", kernel)
    engine._cross_sectional_spearman_gemm(panel)
    assert kernel.call_args.kwargs["torch_module"] is backend
    with pytest.raises(ValueError):
        ce.CorrelationEngine(None, compute_device="cuda", GPU=0)

@pytest.mark.parametrize("nested", [
    {"options": {"budget": {"gpu": 0}}},
    {"resources": {"budget": {"gpu": 0}}},
    {"payload": {"options": {"budget": {"GPU": 0}}}},
    {"resources": {"limits": [{"allow_gpu": False}]}},
    {"options": {"compute_device": "cpu"}},
])
def test_nested_cuda_conflict_at_each_boundary(nested, monkeypatch, tmp_path, capsys):
    import asyncio
    from fastapi import HTTPException
    from backend.mcp.modules.factor_correlation import _body
    from backend.routers import factor_correlation as api
    from backend.scripts import run_correlation_compute_wsl as runner
    from backend.services.dispatch_service import DispatchService
    from backend.services.quantevolver import correlation_scheduler as scheduler

    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: pytest.fail("CUDA probed"))
    monkeypatch.setattr(checks, "batch_inputs", lambda *a, **kw: pytest.fail("preflight reached"))
    monkeypatch.setattr(scheduler, "get_conn", lambda: pytest.fail("DB reached"))
    payload = dict(nested, compute_device="cuda", gpu=1, allow_gpu=True, monthly_binding={"id": 1})
    with pytest.raises(ValueError, match="CUDA|conflicting"):
        device_route(payload)
    req = api.FactorCorrelationSubmitRequest(
        compute_device="cuda", options=nested, confirm=api.SUBMIT_FACTOR_CORRELATION_CONFIRM)
    body = _body({"compute_device": "cuda", "options": nested})
    with pytest.raises(HTTPException) as mcp_error:
        api.request_options(api.FactorCorrelationPlanRequest(**body))
    assert mcp_error.value.status_code == 422
    with pytest.raises(HTTPException) as error:
        api.submit_confirmed(req)
    assert error.value.status_code == 422
    with pytest.raises(ValueError, match="CUDA|conflicting"):
        scheduler.CorrelationScheduler().submit_job(None, "correlation_full", payload)
    task = {"task_type": "correlation_compute", "payload": payload}
    with pytest.raises(ValueError, match="CUDA|conflicting"):
        asyncio.run(DispatchService._create_custom_task(Mock(), task, {}))

    path = tmp_path / "payload.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.setattr(runner.sys, "argv", ["runner", str(path)])
    monkeypatch.setattr(runner, "assert_wsl_runtime", lambda *_: None)
    monkeypatch.setattr(runner.wsl_custom_compute, "enter", lambda _: None)
    monkeypatch.setattr(svc, "run_correlation_compute_local", lambda **kw: pytest.fail("compute reached"))
    assert runner.main() == 1
    result = json.loads(capsys.readouterr().out.splitlines()[-1])["data"]
    assert result["success"] is False
    assert "CUDA" in result["error"] or "conflicting" in result["error"]


def test_nested_device_constraints_survive_normalization(monkeypatch):
    monkeypatch.setattr(ce, "_resolve_gpu_backend", lambda: pytest.fail("CUDA probed"))
    for device, count in (("cpu", 0), ("cuda", 1)):
        budget = {"GPU": count, "allow_gpu": bool(count)}
        options = {"compute_device": device, "resources": {"budget": budget}}
        payload = device_route(options, preserve_constraints=True)
        assert budget in payload["device_constraints"]
        assert device_route({"payload": payload})["compute_device"] == device
        assert payload["gpu"] == count
