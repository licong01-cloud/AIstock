"""Independent factor-correlation compute service.

This module owns the local Spearman+EWMA correlation compute path used by the
WSL custom-task runner. It intentionally does not import FastAPI routers or QE
evolution services, so factor correlation cannot break when QE router imports or
QE experiment orchestration change.
"""
from __future__ import annotations

import json
import hashlib
import sqlite3
from contextlib import closing
import logging
import numpy as np
import math
from uuid import UUID
import os
import threading
import time
import traceback
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pandas as pd

from ...db.pg_pool import get_conn
from ...data_service.moneyflow_contract import MONEYFLOW_UNIT_CONTRACT_VERSION
from ..canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY
from .correlation_engine import CorrelationEngine, CorrelationResult
from .factor_universe_mask_service import (
    OFFICIAL_FACTOR_UNIVERSE_KEY,
    FactorUniverseMaskService as FactorUniverseMaskService,
)
from .factor_eligibility_service import FactorEligibilityService
from .factor_value_loader import FactorValueLoader
from .wsl_custom_compute import capacity
from .wsl_runtime_guard import assert_wsl_runtime

logger = logging.getLogger("aistock.quantevolver.correlation_compute_service")
REPO_ROOT = Path(__file__).resolve().parents[3]
CORRELATION_FACTOR_VALUE_CACHE_DIR = REPO_ROOT / "rdagent_assets" / "factor_values"
CORRELATION_FACTOR_VALUE_CACHE_SOURCE = "offline_research_backtest_factor_values"

# 模块级缓存：避免每次请求都重新实例化
_correlation_loader: Optional[FactorValueLoader] = None
_computing_lock = threading.Lock()
_compute_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="corr-compute")
_stop_event = threading.Event()
_compute_future: Optional[Future] = None
_active_dispatch_task_id: Optional[str] = None


_MATRIX_TIMEOUT_SEC = 3600  # 60 分钟 (首次加载 448 因子 ~8min + GEMM ~1min; 后续有合并缓存 ~1min)


def get_correlation_factor_cache_dir() -> Path:
    """Return the offline research/backtest factor cache root used by correlation."""
    return CORRELATION_FACTOR_VALUE_CACHE_DIR


def _official_cache_universe_key() -> str:
    """Resolve correlation authority from the promoted official cache metadata."""

    meta_path = CORRELATION_FACTOR_VALUE_CACHE_DIR / "_meta.json"
    if not meta_path.is_file():
        return OFFICIAL_FACTOR_UNIVERSE_KEY
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    universe_key = str(meta.get("universe_key") or "")
    if universe_key == CANONICAL_PIT_UNIVERSE_KEY:
        return universe_key
    return OFFICIAL_FACTOR_UNIVERSE_KEY


def get_correlation_factor_value_pipeline():
    """Build a FactorValuePipeline bound to the offline research cache."""
    from .factor_value_pipeline import FactorValuePipeline

    return FactorValuePipeline(output_dir=str(CORRELATION_FACTOR_VALUE_CACHE_DIR))


def get_correlation_factor_value_loader(source: str = "single") -> FactorValueLoader:
    """Build a FactorValueLoader bound to the offline research cache."""
    return FactorValueLoader(source=source, pipeline_dir=str(CORRELATION_FACTOR_VALUE_CACHE_DIR))


def get_correlation_factor_cache_status() -> Dict[str, Any]:
    """Return correlation cache status without falling back to non-official caches."""
    pipeline = get_correlation_factor_value_pipeline()
    single_dir = CORRELATION_FACTOR_VALUE_CACHE_DIR / "single"
    meta_path = CORRELATION_FACTOR_VALUE_CACHE_DIR / "_meta.json"
    meta: dict[str, Any] = {}
    if meta_path.is_file():
        import json as _json

        with meta_path.open("r", encoding="utf-8") as fh:
            meta = _json.load(fh)
    factors_meta = meta.get("factors", {}) if isinstance(meta.get("factors"), dict) else {}
    disk_names = {
        item.stem
        for item in single_dir.glob("*.parquet")
        if not item.name.startswith("_")
    } if single_dir.is_dir() else set()
    meta_names = set(factors_meta.keys())
    integrity = pipeline.validate_meta_integrity()
    cached_singles = pipeline.get_cached_singles()
    total_size_mb = sum(item.get("size_mb", 0) for item in cached_singles)
    date_range = next(
        (entry.get("date_range") for entry in factors_meta.values() if entry.get("date_range")),
        None,
    )
    status = {
        "cached_count": len(cached_singles),
        "total_computable": len(pipeline.get_computable_factors()),
        "uncached_count": 0,
        "uncached_factors": [],
        "total_size_mb": round(total_size_mb, 1),
        "as_of_date": meta.get("as_of_date"),
        "generated_at": meta.get("generated_at"),
        "date_range": date_range,
    }
    status.update({
        "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
        "cache_root": str(CORRELATION_FACTOR_VALUE_CACHE_DIR),
        "single_dir": str(single_dir),
        "meta_path": str(meta_path),
        "data_source_mode": next(
            (entry.get("data_source_mode") for entry in factors_meta.values() if entry.get("data_source_mode")),
            meta.get("data_source_mode") or meta.get("data_freshness_profile"),
        ),
        "data_freshness_profile": meta.get("data_freshness_profile"),
        "moneyflow_unit_contract_version": meta.get("moneyflow_unit_contract_version"),
        "window_train_start": next(
            (entry.get("window_train_start") for entry in factors_meta.values() if entry.get("window_train_start")),
            meta.get("window_train_start"),
        ),
        "window_backtest_end": next(
            (entry.get("window_backtest_end") for entry in factors_meta.values() if entry.get("window_backtest_end")),
            meta.get("window_backtest_end"),
        ),
        "disk_factor_count": len(disk_names),
        "meta_factor_count": len(meta_names),
        "orphan_parquet_count": len(disk_names - meta_names),
        "orphan_meta_count": len(meta_names - disk_names),
        "integrity_ok": bool(integrity.get("ok")),
        "integrity": integrity,
    })
    return status


def _infer_single_factor_cache_meta(pipeline: Any, factor_name: str) -> Dict[str, Any]:
    """Infer minimal metadata from an offline single-factor parquet without writing cache files."""

    single_path = Path(str(pipeline._output_dir)) / "single" / f"{factor_name}.parquet"
    if not single_path.is_file():
        raise FileNotFoundError(f"single parquet is missing: {single_path}")
    df = pd.read_parquet(single_path, columns=[])
    if not isinstance(df.index, pd.MultiIndex):
        raise ValueError(f"single parquet must use MultiIndex(datetime, instrument): {single_path}")
    if len(df.index) == 0:
        raise ValueError(f"single parquet has no index rows: {single_path}")
    level = "datetime" if "datetime" in df.index.names else 0
    dates = pd.to_datetime(df.index.get_level_values(level), errors="coerce")
    if dates.isna().all():
        raise ValueError(f"single parquet datetime index cannot be parsed: {single_path}")
    start = dates.min().strftime("%Y-%m-%d")
    end = dates.max().strftime("%Y-%m-%d")
    return {
        "as_of_date": end,
        "date_range": f"{start}~{end}",
        "rows": int(len(df.index)),
        "inferred_from_parquet": True,
    }


class _CorrelationLogBuffer:
    """线程安全的环形日志缓冲区，跨页面导航持久化。"""

    MAX_ENTRIES = 2000

    def __init__(self):
        self._lock = threading.Lock()
        self._entries: list[dict] = []  # [{index, ts, level, msg}]
        self._next_index = 0

    def append(self, msg: str, level: str = "INFO"):
        with self._lock:
            entry = {
                "index": self._next_index,
                "ts": datetime.now().strftime("%H:%M:%S"),
                "level": level,
                "msg": msg,
            }
            self._entries.append(entry)
            self._next_index += 1
            # 超过上限时截断前半部分
            if len(self._entries) > self.MAX_ENTRIES:
                self._entries = self._entries[-self.MAX_ENTRIES:]
        _emit_correlation_event({
            "type": "log",
            "level": level,
            "msg": msg,
            "entry": entry,
        })

    def get_since(self, after_index: int = -1) -> list[dict]:
        """返回 index > after_index 的所有日志条目。"""
        with self._lock:
            if after_index < 0:
                return list(self._entries)
            return [e for e in self._entries if e["index"] > after_index]

    def clear(self):
        with self._lock:
            self._entries.clear()
            self._next_index = 0


_correlation_logs = _CorrelationLogBuffer()
_correlation_event_emitter: Optional[Callable[[Dict[str, Any]], None]] = None


def set_correlation_event_emitter(emitter: Optional[Callable[[Dict[str, Any]], None]]) -> None:
    global _correlation_event_emitter
    _correlation_event_emitter = emitter


def _emit_correlation_event(event: Dict[str, Any]) -> None:
    if _correlation_event_emitter is None:
        return
    try:
        _correlation_event_emitter(event)
    except Exception as exc:
        logger.warning(f"correlation event emit failed: {exc}")


class _CorrelationProgress:
    """线程安全的相关性计算进度追踪器。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._data = {
            "status": "idle",
            "phase": "",
            "phase_label": "",
            "total": 0,
            "done": 0,
            "percent": 0,
            "started_at": None,
            "elapsed_sec": 0,
            "mode": "",
            "error": None,
            "job_id": None,
        }
        self._start_time = None

    def _emit_snapshot(self) -> None:
        _emit_correlation_event({
            "type": "progress",
            "data": dict(self._data),
        })

    def snapshot(self) -> dict:
        with self._lock:
            if self._start_time and self._data["status"] == "computing":
                self._data["elapsed_sec"] = round(time.time() - self._start_time, 1)
            return dict(self._data)

    def sync_from_event(self, data: dict) -> None:
        with self._lock:
            self._data.update(data or {})
            status = self._data.get("status")
            elapsed = float(self._data.get("elapsed_sec") or 0)
            if status == "computing":
                self._start_time = time.time() - elapsed
            else:
                self._start_time = None

    def start(self, mode: str, total: int, job_id: str = None):
        with self._lock:
            self._start_time = time.time()
            self._data.update(
                status="computing", phase="cache_gen",
                phase_label="生成单因子缓存", total=total, done=0,
                percent=0, started_at=datetime.now().isoformat(),
                mode=mode, error=None, job_id=job_id,
            )
        self._emit_snapshot()

    def advance(self, done=None, phase=None, phase_label=None, total=None):
        with self._lock:
            if done is not None:
                self._data["done"] = done
            if phase:
                self._data["phase"] = phase
            if phase_label:
                self._data["phase_label"] = phase_label
            if total is not None:
                self._data["total"] = total
            p = self._data["phase"]
            t = max(self._data["total"], 1)
            d = self._data["done"]
            r = min(d / t, 1.0)
            if p == "cache_gen":
                self._data["percent"] = int(r * 60)
            elif p == "matrix_compute":
                self._data["percent"] = 60 + int(r * 30)
            elif p == "db_persist":
                self._data["percent"] = 90 + int(r * 10)
        self._emit_snapshot()

    def finish(self, status="success", error=None):
        with self._lock:
            self._data["status"] = status
            self._data["percent"] = 100 if status == "success" else self._data["percent"]
            self._data["error"] = error
            if self._start_time:
                self._data["elapsed_sec"] = round(time.time() - self._start_time, 1)
            self._start_time = None
        self._emit_snapshot()


_correlation_progress = _CorrelationProgress()

# 缓存 status 端点的 DB 查询结果，计算中跳过 DB 直接返回缓存
# counts_by_include_disabled: { False: {...}, True: {...} } — 按 include_disabled 查询口径分桶
_status_db_cache: Dict[str, Any] = {
    "meta": None,
    "counts_by_include_disabled": {
        False: {"db_count": 0, "uncorrelated_count": 0, "high_corr_count_07": 0, "high_corr_count_05": 0},
        True: {"db_count": 0, "uncorrelated_count": 0, "high_corr_count_07": 0, "high_corr_count_05": 0},
    },
}


def _update_job_status(job_id, status, error=None):
    """更新 ingestion_jobs 表状态。"""
    if not job_id:
        return
    with get_conn() as conn:
        with conn.cursor() as cur:
            if status == "running":
                cur.execute(
                    "UPDATE market.ingestion_jobs SET status='running', started_at=NOW() WHERE job_id=%s",
                    (str(job_id),),
                )
            else:
                cur.execute(
                    "UPDATE market.ingestion_jobs SET status=%s, finished_at=NOW() WHERE job_id=%s",
                    (status, str(job_id)),
                )
        conn.commit()


def _current_correlation_eligible_factor_ids(include_disabled: bool = False) -> List[int]:
    rows = FactorEligibilityService().list_eligible_factors(include_disabled=include_disabled)
    factor_ids = [int(row["id"]) for row in rows if row.get("id") is not None]
    if not factor_ids:
        raise RuntimeError("当前无符合相关性 official 准入规则的因子")
    return factor_ids


def _persist_target_correlations(
    *,
    target_factor_name: str,
    records: List[Dict[str, Any]],
    as_of_date: str,
    universe_metadata: Dict[str, Any],
) -> int:
    raise ValueError("partial correlation writes require a complete frozen matrix")


def _target_cache_mismatch(item: Any, binding: dict, code_hash: str | None) -> str | None:
    """Compare individual cache provenance; a promoted panel is not its authority."""
    if not isinstance(item, dict):
        return "cache_metadata_missing"
    for field in (
        "status", "as_of_date", "factor_data_dir", "moneyflow_unit_contract_version",
        "universe_key", "universe_rule_version", "universe_fingerprint_sha256", "index_policy",
    ):
        if not item.get(field):
            return f"cache_{field}_missing"
        if item[field] != binding.get(field):
            return f"cache_{field}_mismatch"
    if not code_hash or item.get("code_hash") != code_hash:
        return "cache_code_hash_mismatch"
    return None


def run_target_correlation_refresh_local(
    *,
    target_factor_name: str,
    as_of_date: str | None = None,
    job_id: str | None = None,
    data_date: str | None = None,
) -> Dict[str, Any]:
    raise ValueError("target refresh requires a complete frozen matrix dispatch")


def _reconcile_correlation_state(reset_all=False):
    raise ValueError("legacy correlation resets are disabled for immutable matrices")


def _run_correlation_compute_local(factor_names: list, as_of_date: str = None, job_id: str = None, data_date: str = None, **_kwargs):
    """统一相关性计算入口 — 同步函数，在 ThreadPoolExecutor 中执行。

    每次计算前清空所有历史相关性数据，使用离线研究/回测 single/*.parquet 缓存全量重算。
    data_date is scheduler metadata only; correlation never selects non-official caches.
    """
    assert_wsl_runtime("correlation_compute_local")
    from .factor_compute_preflight import inspect_generation, generation_root, catalog_digest
    from .monthly_factor_plan import preview, verify_worker

    payload = _kwargs.get("frozen_payload")
    if not payload:
        raise ValueError("correlation requires frozen dispatch")
    if factor_names != payload["factor_names"] or as_of_date != payload["backtest_end"]:
        raise ValueError("correlation request differs from frozen dispatch")
    if os.environ.get("AISTOCK_DATASET_BINDING_SHA256") != payload["monthly_binding"]["dataset_binding"]["binding_sha256"]:
        raise ValueError("worker environment differs from dispatch")
    # Matrix execution is serial. Native pools are pinned before importing numpy.
    capacity(1, base=4 * 1024**3)
    from .correlation_chunks import device_route
    route = device_route(payload)
    mask = verify_worker(payload)
    from .factor_identity import cache_plan
    from .factor_compute_preflight import require_cache_bytes

    plan = cache_plan(payload)
    version = UUID(payload["cache_generation"]).hex
    cache_root = generation_root(plan) / version / "factor_values"
    from .factor_compute_preflight import resolve_published_version

    pinned, receipt = resolve_published_version(plan["binding_digest"], version)
    if pinned != cache_root or receipt["backtest_end"] != plan["backtest_end"]:
        raise ValueError("unpublished matrix inputs")
    delta = inspect_generation(plan, root=cache_root)
    if payload.get("logical_binding_digest"):
        if payload["logical_roster"] != delta["logical_roster"]:
            raise ValueError("logical correlation roster changed")
        require_cache_bytes(cache_root, delta)
    if catalog_digest(delta) != payload["catalog_digest"]:
        raise ValueError("frozen correlation catalog changed")
    if (delta["pending"] or len(delta["ready"]) != len(factor_names)
            or {k: delta["definitions"][k] for k in delta["ready"]} != payload["definitions"]):
        raise ValueError("same-version correlation inputs changed")
    selected = {delta["names"][k] for k in delta["ready"]}
    if selected != set(factor_names):
        raise ValueError("catalog names differ from published cache")
    universe_metadata = mask.metadata(start_date=plan["start_date"], end_date=plan["backtest_end"])
    universe_metadata.update(binding_digest=plan["binding_digest"], cache_generation=version,
                             execution_binding_digest=payload["monthly_binding"]["binding_digest"],
                             catalog_digest=payload["catalog_digest"], matrix_batch=str(UUID(str(job_id))))
    universe_metadata.update({k: payload[k] for k in ("host_runtime_binding", "logical_binding_digest") if k in payload})
    universe_metadata.update(route)
    universe_metadata.update(preview(plan))
    sealed = recover_matrix(cache_root, universe_metadata, factor_names)
    if sealed:
        _update_job_status(job_id, "success")
        return {**preview(plan), **sealed}
    outcome = _compute_verified_matrix(
        factor_names, as_of_date, job_id, data_date, plan, cache_root, universe_metadata,
    )
    return {**preview(plan), **outcome, "cache_generation": version,
            "execution_binding_digest": payload["monthly_binding"]["binding_digest"],
            "catalog_digest": payload["catalog_digest"], "matrix_batch": str(job_id)}


def require_complete_matrix(result, requested, records, validation):
    count = len(requested)
    if (count < 2 or len(set(requested)) != count or len(result.factor_names) != count
            or set(result.factor_names) != set(requested)
            or result.matrix.shape != (count, count)
            or validation["gate_status"] != "passed"
            or len(records) != count * (count - 1) // 2
            or not np.isfinite(result.matrix).all()
            or not np.allclose(result.matrix, result.matrix.T, rtol=0, atol=1e-12)
            or not np.array_equal(result.matrix.diagonal(), np.ones(count))):
        raise ValueError("partial matrix cannot be published")


def _compute_verified_matrix(factor_names, as_of_date, job_id, data_date, plan, cache_root, universe_metadata):
    from .monthly_factor_plan import preview

    timeout_timer = None
    pipeline = None  # 提前声明，防止 finally 中 NameError
    with _computing_lock:
        try:
            _stop_event.clear()
            # 超时保护延迟到阶段2矩阵计算前启动（阶段1缓存生成有自身per-factor超时）

            _correlation_logs.clear()
            _correlation_progress.start("full", len(factor_names), str(job_id) if job_id else None)
            _update_job_status(job_id, "running")
            _correlation_logs.append(f"启动相关性计算: 因子数={len(factor_names)}, as_of_date={as_of_date or 'latest'}")

            # 汇总统计变量
            phase1_elapsed = 0.0
            phase2_elapsed = 0.0
            phase3_elapsed = 0.0

            # Only replace published DB/H5 state after successful computation.
            _correlation_logs.append("[保护] 校验与计算期间保留已发布 DB 和 HDF5 结果")
            # Invalidate process-local caches, not persistent state.
            FactorValueLoader.invalidate_single_cache()
            FactorValueLoader.invalidate_merged_cache(str(cache_root))
            _correlation_logs.append("[清空] 内存缓存已清除")

            # Phase 1: 检查独立指标缓存完整性
            # Correlation requires offline research/backtest single/ cache and reads no non-official cache.
            from .factor_value_pipeline import FactorValuePipeline
            pipeline = FactorValuePipeline(output_dir=str(cache_root))
            _correlation_logs.append(
                f"[缓存源] 使用离线研究/回测因子缓存: {cache_root}"
            )

            # Never infer missing release metadata from a physical parquet.
            integrity = pipeline.validate_meta_integrity()
            if not integrity.get("ok"):
                raise ValueError("invalid same-version cache index")

            cached_singles = pipeline.get_cached_singles()
            cached_names = {c["factor_name"] for c in cached_singles}
            missing_factors = [f for f in factor_names if f not in cached_names]

            # ── Bug D 修复: 缺少缓存的因子从计算集合排除, 而非整体失败 ──
            # 需求: "如果因子没有基于这个集成数据时间段的因子值缓存, 则不参与因子相关性计算"
            # 保护: 排除后若可计算因子 < 2 (矩阵退化), 才整体失败并给出明确原因
            if missing_factors:
                missing_sample = missing_factors[:10]
                _correlation_logs.append(
                    f"[缓存检查] 排除 {len(missing_factors)} 个无独立指标缓存的因子: "
                    f"{missing_sample}"
                    + (f"... 等 {len(missing_factors)} 个" if len(missing_factors) > 10 else ""),
                    "WARN",
                )
                if len(missing_factors) == len(factor_names):
                    _error_msg = (
                        f"全部 {len(factor_names)} 个因子均无离线研究/回测因子值缓存 (single/*.parquet)。"
                        f"请先补齐 {cache_root}，"
                        "然后再触发相关性计算。"
                    )
                    _correlation_logs.append(f"[缓存检查] {_error_msg}", "ERROR")
                    _correlation_progress.finish("failed", _error_msg)
                    _update_job_status(job_id, "failed")
                    return {
                        "success": False,
                        "status": "failed",
                        "error": _error_msg,
                        "missing_factors": missing_factors,
                        "hint": "run_official_factor_full_compute_first",
                        "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
                        "cache_root": str(cache_root),
                    }

            compute_factors = [f for f in factor_names if f in cached_names]

            if len(compute_factors) < 2:
                _error_msg = (
                    f"可计算因子不足 2 个 (总请求 {len(factor_names)}, "
                    f"缺缓存 {len(missing_factors)}, 剩余 {len(compute_factors)}), "
                    "无法构建相关性矩阵"
                )
                _correlation_logs.append(f"[缓存检查] {_error_msg}", "ERROR")
                _correlation_progress.finish("failed", _error_msg)
                _update_job_status(job_id, "failed")
                return {
                    "success": False,
                    "status": "failed",
                    "error": _error_msg,
                    "missing_factors": missing_factors,
                    "excluded_factors": missing_factors,
                }

            _correlation_logs.append(
                f"[缓存检查] {len(compute_factors)}/{len(factor_names)} 个因子进入计算 "
                f"(排除 {len(missing_factors)} 个无缓存因子)"
            )

            if not compute_factors:
                _correlation_logs.append("No computable factors; stop", "ERROR")
                logger.error("No computable factors")
                _correlation_progress.finish("failed", "No computable factors")
                _update_job_status(job_id, "failed")
                return {
                    "success": False,
                    "status": "failed",
                    "error": "No computable factors",
                }

            # Phase 1.5: as_of_date consistency check.
            _meta_path = os.path.join(pipeline._output_dir, "_meta.json")
            _meta_data: dict[str, Any] = {"factors": {}}
            if os.path.isfile(_meta_path):
                import json as _json
                with open(_meta_path, "r", encoding="utf-8") as _mf:
                    _meta_data = _json.load(_mf)
            else:
                _correlation_logs.append(
                    f"[metadata check] _meta.json is missing ({_meta_path}); "
                    "infer request-factor as_of_date/date_range from offline parquet",
                    "WARN",
                )
            _cached_moneyflow_contract = _meta_data.get("moneyflow_unit_contract_version")
            if _cached_moneyflow_contract != MONEYFLOW_UNIT_CONTRACT_VERSION:
                _error_msg = (
                    "因子缓存资金流单位契约不匹配，拒绝计算相关性: "
                    f"cached={_cached_moneyflow_contract}, expected={MONEYFLOW_UNIT_CONTRACT_VERSION}. "
                    "请先基于新 factor_data 重新计算独立因子缓存。"
                )
                _correlation_logs.append(f"[一致性校验] {_error_msg}", "ERROR")
                _correlation_progress.finish("failed", _error_msg)
                _update_job_status(job_id, "failed")
                return {
                    "success": False,
                    "status": "failed",
                    "error": _error_msg,
                    "moneyflow_unit_contract_version": _cached_moneyflow_contract,
                    "expected_moneyflow_unit_contract_version": MONEYFLOW_UNIT_CONTRACT_VERSION,
                }
            _factors_meta = _meta_data.get("factors", {})

            # Infer missing or incomplete metadata in memory only; do not write cache files.
            _runtime_inferred_meta: dict[str, dict] = {}
            _missing_meta = [
                fn
                for fn in compute_factors
                if not isinstance(_factors_meta.get(fn), dict) or not _factors_meta[fn].get("as_of_date")
            ]
            if _missing_meta:
                _correlation_logs.append(
                    f"[一致性校验] {_meta_path} 缺少 {len(_missing_meta)} 个因子记录，"
                    "将从离线 parquet 只读推断 date_range/as_of_date"
                )
                try:
                    for _fn in _missing_meta:
                        _runtime_inferred_meta[_fn] = _infer_single_factor_cache_meta(pipeline, _fn)
                except Exception as exc:
                    _error_msg = (
                        f"{len(_missing_meta)} 个因子缺少 _meta.json 记录，且无法从离线 parquet 推断元数据: {exc}. "
                        f"请先补齐离线研究/回测因子缓存元数据: {_missing_meta[:10]}"
                        + (f"... 等 {len(_missing_meta)} 个" if len(_missing_meta) > 10 else "")
                    )
                    _correlation_logs.append(f"[一致性校验] {_error_msg}", "ERROR")
                    _correlation_progress.finish("failed", _error_msg)
                    _update_job_status(job_id, "failed")
                    return {
                        "success": False,
                        "status": "failed",
                        "error": _error_msg,
                        "missing_meta_factors": _missing_meta,
                        "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
                        "cache_root": str(cache_root),
                    }

            # 全量校验 as_of_date 一致性
            _as_of_dates: dict = {}
            for _fn in compute_factors:
                _meta_entry = _factors_meta.get(_fn)
                if not isinstance(_meta_entry, dict) or not _meta_entry.get("as_of_date"):
                    _meta_entry = _runtime_inferred_meta.get(_fn, {})
                _aod = _meta_entry.get("as_of_date")
                _as_of_dates.setdefault(_aod, []).append(_fn)

            if len(_as_of_dates) > 1:
                _detail = {k: len(v) for k, v in _as_of_dates.items()}
                _error_msg = f"因子 as_of_date 不一致，无法计算相关性: {_detail}"
                _correlation_logs.append(f"[一致性校验] {_error_msg}", "ERROR")
                _correlation_progress.finish("failed", _error_msg)
                _update_job_status(job_id, "failed")
                return {
                    "success": False,
                    "status": "failed",
                    "error": _error_msg,
                    "as_of_date_distribution": _detail,
                }
            _aod_value = list(_as_of_dates.keys())[0] if _as_of_dates else "unknown"
            if as_of_date and _aod_value != "unknown" and as_of_date != _aod_value:
                _error_msg = (
                    f"调用方请求 as_of_date={as_of_date}, 但 meta 中实际快照为 {_aod_value}。"
                    "拒绝跨快照计算，请先按请求日期重算独立指标, 或移除 as_of_date 参数使用当前快照。"
                )
                _correlation_logs.append(f"[一致性校验] {_error_msg}", "ERROR")
                _correlation_progress.finish("failed", _error_msg)
                _update_job_status(job_id, "failed")
                return {
                    "success": False,
                    "status": "failed",
                    "error": _error_msg,
                    "requested_as_of_date": as_of_date,
                    "meta_as_of_date": _aod_value,
                }

            _correlation_logs.append(f"[一致性校验] 通过: 全部 {len(compute_factors)} 个因子 as_of_date={_aod_value}")

            # Phase 2: 计算相关性
            _correlation_progress.advance(phase="matrix_compute", phase_label="计算相关性矩阵", done=0, total=1)
            loader = FactorValueLoader(source="single", pipeline_dir=str(cache_root))
            job_key = UUID(str(job_id)).hex
            engine = CorrelationEngine(loader, hdf5_dir=str(cache_root / "matrices" / job_key),
                                       compute_device=universe_metadata.get("compute_device", "cpu"))
            phase2_t0 = time.time()

            # 超时保护: 仅保护阶段2矩阵计算（GEMM 应在 2 分钟内完成，30 分钟兜底）
            timeout_timer = threading.Timer(_MATRIX_TIMEOUT_SEC, _stop_event.set)
            timeout_timer.daemon = True
            timeout_timer.start()

            # ── Bug A 修复: 使用已通过 Phase 1.5 校验的 compute_factors, 而非扫盘得到的全量 ──
            # loader.get_available_factors() 会把 single/ 目录下所有文件拉进矩阵,
            # 这些因子可能没有进入 meta 一致性校验 (理论上 Phase 0 已阻断, 双保险).
            # 改用 compute_factors 保证 "参与矩阵计算的因子集 == 通过 as_of_date 校验的因子集".
            matrix_factors = list(compute_factors)
            _correlation_logs.append(
                f"[阶段2/3] 向量化矩阵计算: {len(matrix_factors)} 个因子 (来自 Phase 1.5 校验后集合)"
            )

            def _matrix_progress(done: int, total: int):
                _correlation_progress.advance(done=done, total=total)

            # Matrix input pages have yet to be loaded by the engine.
            capacity(1, base=4 * 1024**3)
            result = engine.compute_full_matrix(
                matrix_factors,
                as_of_date=as_of_date,
                save_hdf5=False,
                checkpoint_root=cache_root,
                frozen_identity={k: v for k, v in universe_metadata.items() if k != "matrix_batch"},
                on_progress=_matrix_progress,
                stop_event=_stop_event,
                expected_as_of_date=_aod_value,
                expected_universe_key=universe_metadata.get("universe_key"),
                expected_universe_rule_version=universe_metadata.get("universe_rule_version"),
                expected_universe_fingerprint_sha256=universe_metadata.get("universe_fingerprint_sha256"),
                expected_index_policy=universe_metadata.get("index_policy"),
            )
            _correlation_progress.advance(done=1)
            records = result.to_db_records(threshold=-1)
            no_valid_pair_factors = sorted(result.get_no_valid_pair_factors())
            phase2_elapsed = round(time.time() - phase2_t0, 1)
            _correlation_logs.append(
                f"阶段2完成: {len(result.factor_names)} 因子矩阵, "
                f"{len(records)} 对相关性记录, 耗时 {phase2_elapsed}s"
            )
            if no_valid_pair_factors:
                _correlation_logs.append(
                    f"[classification] excluded {len(no_valid_pair_factors)} factors with no valid "
                    f"off-diagonal correlation pairs: {no_valid_pair_factors[:10]}"
                    + (f"... total {len(no_valid_pair_factors)}" if len(no_valid_pair_factors) > 10 else ""),
                    "WARN",
                )

            result.metadata["num_pair_valid_factors"] = len(result.factor_names) - len(no_valid_pair_factors)
            result.metadata["no_valid_pair_factors"] = list(no_valid_pair_factors)

            if hasattr(result, 'high_corr_pairs'):
                high_pairs = [p for p in (result.high_corr_pairs or []) if abs(p.get('correlation', 0)) > 0.7]
                if high_pairs:
                    _correlation_logs.append(f"  发现 {len(high_pairs)} 对高相关因子 (|r|>0.7)")

            # ── 成功响应: 显式汇报成功/失败因子数 + 排除原因分类 ──
            # 排除来源两类 (互斥):
            # 1) missing_from_cache: Phase 1 缺独立指标缓存 (missing_factors)
            # 2) degenerate_nan: Phase 2 engine 仅剔除当前相关性窗口 100% NaN 的因子
            #    通过 compute_factors (Phase 1 后) - result.factor_names (Phase 2 后) 反推
            _requested_count = len(factor_names)
            _no_valid_pair_factors = sorted(set(no_valid_pair_factors))
            _no_valid_pair_set = set(_no_valid_pair_factors)
            _matrix_factor_names = set(result.factor_names)
            _success_factor_names = [name for name in result.factor_names if name not in _no_valid_pair_set]
            _success_count = len(_success_factor_names)
            _degenerate_factors = sorted(set(compute_factors) - _matrix_factor_names)
            _failed_count = len(missing_factors) + len(_degenerate_factors) + len(_no_valid_pair_factors)
            # Strong invariant: every requested factor is either pair-valid or classified as excluded.
            assert _requested_count == _success_count + _failed_count, (
                f"factor count mismatch: requested={_requested_count}, "
                f"success={_success_count}, failed={_failed_count} "
                f"(missing={len(missing_factors)}, degenerate={len(_degenerate_factors)}, "
                f"no_valid_pairs={len(_no_valid_pair_factors)})"
            )

            runtime_validation = _build_correlation_runtime_validation(
                requested_count=_requested_count, success_count=_success_count,
                failed_count=_failed_count, missing_factors=missing_factors,
                degenerate_factors=_degenerate_factors,
                no_valid_pair_factors=_no_valid_pair_factors, record_count=len(records),
                as_of_date=as_of_date, cache_root=cache_root,
                integrity=integrity, universe_metadata=universe_metadata,
            )
            # Publish only after the existing result invariants have been evaluated.
            _correlation_progress.advance(phase="db_persist", phase_label="写入数据库", done=0, total=1)
            phase3_t0 = time.time()
            require_complete_matrix(result, factor_names, records, runtime_validation)
            target = cache_root / "matrices" / job_key / f"corr_{plan['backtest_end'].replace('-', '')}.h5"
            if not records:
                raise ValueError("empty correlation records")
            result.metadata.update(preview(plan), hdf5_path=str(target),
                                   cache_generation=universe_metadata["cache_generation"],
                                   catalog_digest=universe_metadata["catalog_digest"],
                                   matrix_batch=universe_metadata["matrix_batch"])
            universe_metadata.update(chunk_identity=result.metadata["chunk_identity"],
                                     runtime_validation=runtime_validation)
            _persist_correlations_batch(
                records, universe_metadata=universe_metadata,
                replace_all=True, correlation_result=result,
            )

            _correlation_progress.advance(done=1)
            phase3_elapsed = round(time.time() - phase3_t0, 1)
            _correlation_progress.finish("success")
            _update_job_status(job_id, "success")
            total_elapsed = _correlation_progress.snapshot().get("elapsed_sec", 0)

            # --- 完整汇总日志 ---
            _correlation_logs.append("=" * 50)
            _correlation_logs.append("计算完成汇总")
            _correlation_logs.append(f"  请求因子数: {_requested_count}")
            _correlation_logs.append(f"  成功因子数: {_success_count}")
            _correlation_logs.append(
                f"  失败因子数: {_failed_count} "
                f"(缺缓存 {len(missing_factors)}, 退化NaN {len(_degenerate_factors)})"
            )
            _correlation_logs.append(f"  相关性记录: {len(records)} 对")
            _correlation_logs.append(f"  阶段耗时: 矩阵={phase2_elapsed}s | 写DB={phase3_elapsed}s")
            _correlation_logs.append(f"  总耗时: {total_elapsed}s")
            _correlation_logs.append("=" * 50)
            logger.info(
                f"相关性计算完成: requested={_requested_count}, "
                f"success={_success_count}, failed={_failed_count}, "
                f"no_valid_pairs={len(_no_valid_pair_factors)}, "
                f"records={len(records)}, elapsed={total_elapsed}s"
            )
            return {
                **preview(plan),
                "success": True,
                "status": "success",
                "requested_factor_count": _requested_count,
                "success_factor_count": _success_count,
                "failed_factor_count": _failed_count,
                "excluded_factors": {
                    "missing_from_cache": missing_factors,
                    "degenerate_nan": _degenerate_factors,
                    "no_valid_pairs": _no_valid_pair_factors,
                },
                "success_factors": _success_factor_names,
                "record_count": len(records),
                "compute_device": universe_metadata.get("compute_device", "cpu"),
                "recomputed_chunk_count": result.metadata["recomputed_chunk_count"],
                "calc_elapsed_sec": total_elapsed,
                "phase1_elapsed_sec": phase1_elapsed,
                "phase2_elapsed_sec": phase2_elapsed,
                "phase3_elapsed_sec": phase3_elapsed,
                "data_date": data_date,
                "as_of_date": as_of_date,
                "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
                "cache_root": str(cache_root),
                "runtime_validation": runtime_validation,
            }

        except Exception as e:
            was_cancelled = _stop_event.is_set()
            status = "cancelled" if was_cancelled else "failed"
            error_msg = "计算被用户取消" if was_cancelled else str(e)
            logger.error(f"相关性计算{status}: {e}", exc_info=not was_cancelled)
            _correlation_logs.append(f"计算{status}: {error_msg}", "WARN" if was_cancelled else "ERROR")
            _correlation_progress.finish(status, error_msg)
            _update_job_status(job_id, status)
            return {
                "success": False,
                "status": status,
                "error": error_msg,
                "data_date": data_date,
                "as_of_date": as_of_date,
                "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
                "cache_root": str(cache_root),
                "traceback": traceback.format_exc().splitlines()[-20:] if not was_cancelled else None,
            }
        finally:
            if timeout_timer is not None:
                timeout_timer.cancel()
            _stop_event.clear()

            # 强制内存清理：无论成功/失败/取消，都释放大对象
            try:
                FactorValueLoader.invalidate_single_cache()  # 清空类级别因子缓存
                import gc
                gc.collect()
                logger.info("已执行内存清理: _single_cache.clear() + gc.collect()")
            except Exception as e:
                logger.warning(f"内存清理异常: {e}")



# ── 相关性 DB 持久化辅助函数 ──

def _persist_correlations_batch(records, universe_metadata=None, *, replace_all=False, correlation_result=None):
    """One immutable SQLite pair table and HDF5 per job, published by a single reference."""
    from .factor_compute_preflight import write_index

    identity = universe_metadata or {}
    if not replace_all or correlation_result is None or not identity.get("binding_digest"):
        raise ValueError("generation-scoped full correlation publication required")
    target = Path(correlation_result.metadata["hdf5_path"]).resolve()
    job = target.parent
    root = job.parent.parent
    if (job.name != UUID(identity["matrix_batch"]).hex
            or root.parent.name != identity["cache_generation"]
            or root.parent.parent.name != identity["binding_digest"]):
        raise ValueError("matrix path differs from dispatch")
    from uuid import uuid4

    pointer = job.parent / (identity["catalog_digest"] + ".json")
    prior = json.loads(pointer.read_text(encoding="utf-8"))["job"] if pointer.exists() else None
    final = job
    job = job.parent / (".staging-" + uuid4().hex)
    job.mkdir(parents=True)
    target = job / target.name
    database = job / "pairs.sqlite"
    with database.open("xb"):
        pass
    names = set(correlation_result.factor_names)
    count = len(names)
    if len(records) != count * (count - 1) // 2 or not records:
        raise ValueError("incomplete pair table")
    metadata = dict(identity, previous_matrix_batch=prior, num_factors=count, pair_count=len(records),
                    matrix_sha256=hashlib.sha256(correlation_result.matrix.tobytes()).hexdigest(),
                    as_of_date=correlation_result.as_of_date, filename=target.name,
                    created_at=datetime.now().isoformat(), computation_time_sec=correlation_result.computation_time_sec,
                    num_high_corr_pairs=sum(abs(row["correlation"]) > 0.7 for row in records),
                    avg_correlation=sum(abs(row["correlation"]) for row in records) / len(records))

    metadata = json.loads(json.dumps(metadata, default=str, allow_nan=False))
    indices = {name: pos for pos, name in enumerate(correlation_result.factor_names)}

    def pairs():
        for row in records:
            a, b = sorted((row["factor_a"], row["factor_b"]))
            if (a == b or a not in names or b not in names or not math.isfinite(row["correlation"])
                    or not row["data_period"].endswith("_as_of_" + metadata["as_of_date"])):
                raise ValueError("invalid pair identity")
            if row["correlation"] != round(float(correlation_result.matrix[indices[a], indices[b]]), 6):
                raise ValueError("pair differs from matrix")
            yield a, b, row["correlation"], row["method"]

    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("CREATE TABLE pairs(factor_a TEXT, factor_b TEXT, correlation REAL NOT NULL, "
                     "method TEXT NOT NULL, PRIMARY KEY(factor_a, factor_b)) WITHOUT ROWID")
        conn.execute("CREATE TABLE metadata(payload TEXT NOT NULL)")
        conn.executemany("INSERT INTO pairs VALUES (?,?,?,?)", pairs())
        conn.execute("INSERT INTO metadata VALUES (?)", (json.dumps(metadata, default=str),))
    correlation_result.metadata.update({k: identity[k] for k in (
        "binding_digest", "cache_generation", "catalog_digest", "matrix_batch")})
    correlation_result.to_hdf5(str(target))
    check = CorrelationResult.from_hdf5(str(target))
    if (list(check.factor_names) != list(correlation_result.factor_names)
            or not np.array_equal(check.matrix, correlation_result.matrix)
            or any(check.metadata.get(k) != identity[k] for k in (
                "binding_digest", "cache_generation", "catalog_digest", "matrix_batch"))):
        raise ValueError("matrix readback mismatch")
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as conn:
        if conn.execute("SELECT count(*) FROM pairs").fetchone()[0] != metadata["pair_count"]:
            raise ValueError("pair readback mismatch")
    write_index(job / "complete.json", metadata)
    job.rename(final)
    _activate_matrix(pointer, final.name, prior, frozen=bool(identity.get("logical_binding_digest")))
    return len(records)


def _activate_matrix(pointer, version, previous, *, frozen=False):
    from .factor_compute_preflight import publication_lock, write_index
    from .factor_identity import BindingConflict

    root = pointer.parent.parent
    base = root.parent.parent
    # Serialize the final CAS with cache generation changes, including a repeated acknowledgement.
    with publication_lock(base):
        if frozen or (base / "current.json").exists():
            active = json.loads((base / "current.json").read_bytes())
            if active["version"] != root.parent.name:
                raise BindingConflict("cache_generation_mismatch")
        current = json.loads(pointer.read_text(encoding="utf-8"))["job"] if pointer.exists() else None
        if current == version:
            return
        if frozen and current:
            raise BindingConflict("matrix_already_published")
        if current != previous:
            raise ValueError("matrix superseded")
        write_index(pointer, {"job": version})


def recover_matrix(root, identity, factors):
    """Retry the same immutable job after a lost pointer write or acknowledgement."""
    version = UUID(identity["matrix_batch"]).hex
    folder = root / "matrices" / version
    if not folder.exists():
        return None
    catalog = identity["catalog_digest"]
    meta = _read_matrix(folder, identity, root, catalog, version, len(factors))
    normalized = json.loads(json.dumps(identity, default=str))
    if not meta or any(k not in meta or meta[k] != v for k, v in normalized.items()):
        raise ValueError("sealed job differs from dispatch")
    result = CorrelationResult.from_hdf5(meta["hdf5_path"])
    records = result.to_db_records(threshold=-1)
    require_complete_matrix(result, factors, records, meta["runtime_validation"])
    if (result.as_of_date != meta["as_of_date"]
            or hashlib.sha256(result.matrix.tobytes()).hexdigest() != meta["matrix_sha256"]):
        raise ValueError("sealed matrix content mismatch")
    if any(result.metadata.get(k) != meta[k] for k in (
            "binding_digest", "cache_generation", "catalog_digest", "matrix_batch", "chunk_identity")):
        raise ValueError("sealed HDF5 identity mismatch")
    with closing(sqlite3.connect((folder / "pairs.sqlite").as_uri() + "?mode=ro", uri=True)) as conn:
        for row in records:
            pair = sorted((row["factor_a"], row["factor_b"]))
            stored = conn.execute("SELECT correlation, method FROM pairs WHERE factor_a=? AND factor_b=?",
                                  pair).fetchone()
            if stored != (row["correlation"], row["method"]):
                raise ValueError("sealed pair mismatch")
    pointer = folder.parent / (catalog + ".json")
    _activate_matrix(pointer, version, meta["previous_matrix_batch"],
                     frozen=bool(identity.get("logical_binding_digest")))
    return dict(meta, success=True, status="success", record_count=len(records),
                requested_factor_count=len(factors), success_factor_count=len(factors), failed_factor_count=0,
                success_factors=factors, cache_root=str(root),
                recomputed_chunk_count=0, recovery="readback")


def matrix_snapshot(plan, delta, batch=None):
    from .factor_compute_preflight import catalog_digest

    if not delta["root"] or delta["pending"] or len(delta["ready"]) < 2:
        return None
    root = Path(delta["root"]).resolve()
    catalog = catalog_digest(delta)
    folder = root / "matrices"
    pointer = folder / (catalog + ".json")
    if not batch and not pointer.exists():
        return None
    version = UUID(batch or json.loads(pointer.read_text(encoding="utf-8"))["job"]).hex
    job = folder / version
    return _read_matrix(job, plan, root, catalog, version, len(delta["ready"]), require_active=True)


def _read_matrix(job, plan, root, catalog, version, expected_count=None, *, require_active=False):
    if not (job / "complete.json").is_file() or not (job / "pairs.sqlite").is_file():
        return None
    receipt = json.loads((job / "complete.json").read_text(encoding="utf-8"))
    if require_active and receipt.get("logical_binding_digest"):
        pointer = job.parent / (catalog + ".json")
        if not pointer.is_file() or json.loads(pointer.read_bytes())["job"] != version:
            return None
    with closing(sqlite3.connect((job / "pairs.sqlite").as_uri() + "?mode=ro", uri=True)) as conn:
        meta = json.loads(conn.execute("SELECT payload FROM metadata").fetchone()[0])
        if conn.execute("SELECT count(*) FROM pairs").fetchone()[0] != meta["pair_count"]:
            return None
    count = meta["num_factors"]
    if (meta != receipt or meta["binding_digest"] != plan["binding_digest"]
            or meta["cache_generation"] != root.parent.name or meta["catalog_digest"] != catalog
            or UUID(meta["matrix_batch"]).hex != version or meta["as_of_date"] != plan["backtest_end"]
            or (expected_count is not None and count != expected_count)
            or meta["pair_count"] != count * (count - 1) // 2
            or meta["filename"] != Path(meta["filename"]).name):
        return None
    target = job / meta["filename"]
    if not target.is_file():
        return None
    return dict(meta, hdf5_path=str(target))


def archived_matrix(binding, generation, catalog, batch):
    import re
    from .factor_compute_preflight import resolve_published_version

    root, receipt = resolve_published_version(binding, generation)
    if not re.fullmatch("[0-9a-f]{64}", catalog):
        raise ValueError("invalid catalog digest")
    version = UUID(batch).hex
    job = (root / "matrices" / version).resolve()
    return _read_matrix(job, receipt, root, catalog, version, require_active=True)


def query_pairs(metadata, where="1", params=(), *, limit=None, offset=0):
    database = Path(metadata["hdf5_path"]).parent / "pairs.sqlite"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        total = conn.execute(f"SELECT count(*) FROM pairs WHERE {where}", params).fetchone()[0]
        cursor = conn.execute(f"SELECT * FROM pairs WHERE {where} ORDER BY abs(correlation) DESC, "
                              "factor_a, factor_b LIMIT ? OFFSET ?", (*params, limit or -1, offset))
        return [dict(row, as_of_date=metadata["as_of_date"], computed_at=metadata["created_at"],
                     matrix_batch=metadata["matrix_batch"], data_window_days=252) for row in cursor], total


run_correlation_compute_local = _run_correlation_compute_local
persist_correlations_batch = _persist_correlations_batch
current_correlation_eligible_factor_ids = _current_correlation_eligible_factor_ids


update_job_status = _update_job_status
computing_lock = _computing_lock
stop_event = _stop_event
correlation_logs = _correlation_logs
correlation_progress = _correlation_progress


def get_latest_result() -> Optional[CorrelationResult]:
    from .monthly_factor_plan import current_plan
    from .factor_compute_preflight import inspect_generation
    plan = current_plan({})
    meta = matrix_snapshot(plan, inspect_generation(plan))
    return CorrelationResult.from_hdf5(meta["hdf5_path"]) if meta else None


def get_matrix_timeout_sec() -> int:
    return _MATRIX_TIMEOUT_SEC


def _build_correlation_runtime_validation(
    *,
    requested_count: int,
    success_count: int,
    failed_count: int,
    missing_factors: list[str],
    degenerate_factors: list[str],
    record_count: int,
    as_of_date: str | None,
    cache_root: Path,
    integrity: dict[str, Any],
    universe_metadata: dict[str, Any],
    no_valid_pair_factors: list[str] | None = None,
) -> dict[str, Any]:
    include_no_valid_pair_summary = no_valid_pair_factors is not None
    no_valid_pair_factors = no_valid_pair_factors or []
    checks = {
        "official_cache_only": Path(str(cache_root)).name == "factor_values",
        "factor_count_reconciled": requested_count == success_count + failed_count,
        "excluded_factors_classified": (
            failed_count == len(missing_factors) + len(degenerate_factors) + len(no_valid_pair_factors)
        ),
        "enough_success_factors": success_count >= 2,
        "records_generated": record_count >= 0,
        "cache_integrity_visible": isinstance(integrity, dict),
        "universe_metadata_present": bool(universe_metadata.get("universe_key")),
    }
    excluded_summary = {
        "missing_from_cache": len(missing_factors),
        "degenerate_nan": len(degenerate_factors),
    }
    if include_no_valid_pair_summary:
        excluded_summary["no_valid_pairs"] = len(no_valid_pair_factors)

    gate_status = "passed" if all(checks.values()) else "failed"
    return {
        "schema_version": "official_factor_correlation_runtime_validation_v1",
        "gate_status": gate_status,
        "requested_factor_count": requested_count,
        "success_factor_count": success_count,
        "failed_factor_count": failed_count,
        "record_count": record_count,
        "as_of_date": as_of_date,
        "cache_source": CORRELATION_FACTOR_VALUE_CACHE_SOURCE,
        "cache_root": str(cache_root),
        "checks": checks,
        "excluded_summary": excluded_summary,
    }
