"""Official WSL-only batch factor value + metric compute service."""
from __future__ import annotations

import gc
import hashlib
import json
import logging
import multiprocessing
import os
import queue
import shutil
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

import pandas as pd

from ...db.pg_pool import get_conn
from ...data_service.moneyflow_contract import MONEYFLOW_UNIT_CONTRACT_VERSION
from ...infra.wsl_qlib_runner import win_to_wsl_path
from . import wsl_custom_compute
from .backtest_base_data_memory_cache import BacktestBaseDataMemoryCache, projected_load_plan
from .factor_eligibility_service import FactorEligibilityService
from .factor_official_evaluation_service import CALC_ENGINE
from .factor_universe_mask_service import OFFICIAL_FACTOR_UNIVERSE_KEY, FactorUniverseMaskService
from .factor_value_loader import FactorValueLoader
from .offline_code_text_factor_executor import FactorExecutionResult
from .offline_code_text_factor_executor import OfflineCodeTextFactorExecutor
from .native_custom_host import native_cache_root
from .wsl_runtime_guard import assert_wsl_runtime

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[3]
OFFICIAL_FACTOR_CACHE_ROOT = (native_cache_root(REPO_ROOT) if REPO_ROOT.parent.name == ".aistock-monthly-tools"
                              else REPO_ROOT / "rdagent_assets" / "factor_values")
OFFICIAL_FACTOR_CACHE_SINGLE_DIR = OFFICIAL_FACTOR_CACHE_ROOT / "single"
OFFICIAL_FACTOR_CACHE_META_PATH = OFFICIAL_FACTOR_CACHE_ROOT / "_meta.json"
OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR = OFFICIAL_FACTOR_CACHE_ROOT / "checkpoints"
OFFICIAL_FACTOR_WINDOW_START = "2018-08-01"
OFFICIAL_CACHE_SCHEMA_VERSION = "official_factor_cache_v3"
OFFICIAL_CACHE_SOURCE_SYSTEM = "official_offline_backtest_factor_data"
DEFAULT_BATCH_SIZE = 16
DEFAULT_METRIC_WORKERS = 1
DEFAULT_SOFT_RSS_MB = 48 * 1024
DEFAULT_HARD_RSS_MB = 55 * 1024
DEFAULT_MIN_AVAILABLE_MB = 8 * 1024
DEFAULT_SWAP_GROWTH_HARD_STOP_MB = wsl_custom_compute.guard.SWAP_GROWTH_STOP_MB
DEFAULT_RESOURCE_POLL_SEC = 5.0
DEFAULT_RESOURCE_RECOVERY_POLLS = 3
DEFAULT_ONE_WORKER_AVAILABLE_MULTIPLIER = 5
DEFAULT_TWO_WORKER_AVAILABLE_MULTIPLIER = 8
DEFAULT_RESULT_DRAIN_CHUNK_SIZE = 4
DEFAULT_FACTOR_WORKER_ESTIMATED_MB = wsl_custom_compute.FACTOR_PEAK // 1024**2
DEFAULT_METRIC_WORKER_ESTIMATED_MB = wsl_custom_compute.METRIC_PEAK // 1024**2
DEFAULT_MAX_EFFECTIVE_WORKERS = 4
RESOURCE_GATE_FAILED = "memory_gate_failed"
FACTOR_TIMEOUT = "factor_timeout"
FactorResultHandler = Callable[[str, FactorExecutionResult], None]


class OfficialFactorComputeProgressReceipt:
    """Persist restart-safe, factor-level progress without changing the official snapshot."""

    def __init__(self, task_id: str) -> None:
        self._task_id = task_id
        self._path = OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR / f"{task_id}.progress.json"
        self._total = 0
        self._value_ready: set[str] = set()
        self._completed: dict[str, bool] = {}
        self._active: set[str] = set()
        self._status = "running"
        self._last_event = ""

    def observe(self, event: dict[str, Any]) -> None:
        event_type = str(event.get("type") or "")
        if event_type == "factor_plan_ready":
            self._total = int(event.get("eligible_count") or 0)
        elif event_type == "factor_started":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.add(name)
        elif event_type == "factor_done":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._value_ready.add(name)
        elif event_type == "factor_failed":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.discard(name)
                self._completed[name] = False
        elif event_type == "metric_done":
            name = str(event.get("factor_name") or "").strip()
            if name:
                self._active.discard(name)
                self._completed[name] = bool(event.get("ok"))
        elif event_type in {"success", "failed"}:
            self._status = "success" if event_type == "success" else "failed"
            result = event.get("result")
            if isinstance(result, dict):
                runtime_validation = result.get("runtime_validation")
                factor_results = runtime_validation.get("factor_results", []) if isinstance(runtime_validation, dict) else []
                for item in factor_results:
                    if isinstance(item, dict) and item.get("name"):
                        self._completed[str(item["name"])] = bool(item.get("success"))
        if "active_factor_names" in event:
            self._active = set(event["active_factor_names"])
        # A pre-load refusal refreshes scope without advancing the zero-output
        # checkpoint that factor_zero_base verifies before a same-batch retry.
        if event_type != "worker_admission_denied" or self._last_event != "factor_plan_ready":
            self._last_event = event_type
        self._write(self._last_event)

    def _write(self, event_type: str) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        success_count = sum(1 for ok in self._completed.values() if ok)
        failed_count = sum(1 for ok in self._completed.values() if not ok)
        payload = {
            "schema_version": "official_factor_compute_progress_v1",
            "scope": wsl_custom_compute.last_proof,
            "frozen_batch": getattr(self, "frozen_batch", None),
            "roster_digest": getattr(self, "roster_digest", None),
            "task_id": self._task_id,
            "status": self._status,
            "total_factors": self._total,
            "value_ready_count": len(self._value_ready),
            "completed_count": len(self._completed),
            "success_count": success_count,
            "failed_count": failed_count,
            "active_factor_names": sorted(self._active),
            "last_event": event_type,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        tmp = self._path.with_suffix(".progress.json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self._path)


@dataclass(frozen=True)
class ResourceSnapshot:
    rss_mb: float
    uss_mb: float | None
    swap_mb: float
    available_mb: float | None
    pss_mb: float | None = None
    process_count: int = 1
    rss_raw_mb: float | None = None


@dataclass(frozen=True)
class FactorResourceLimits:
    soft_rss_mb: int = DEFAULT_SOFT_RSS_MB
    hard_rss_mb: int = DEFAULT_HARD_RSS_MB
    min_available_mb: int = DEFAULT_MIN_AVAILABLE_MB
    swap_growth_hard_stop_mb: int = DEFAULT_SWAP_GROWTH_HARD_STOP_MB

    @classmethod
    def from_env(cls) -> "FactorResourceLimits":
        return cls(
            soft_rss_mb=wsl_custom_compute.limit_mb(
                _env_int("AISTOCK_OFFICIAL_FACTOR_SOFT_RSS_MB", DEFAULT_SOFT_RSS_MB), 0.85),
            hard_rss_mb=wsl_custom_compute.limit_mb(
                _env_int("AISTOCK_OFFICIAL_FACTOR_HARD_RSS_MB", DEFAULT_HARD_RSS_MB), 0.95),
            min_available_mb=_env_int("AISTOCK_OFFICIAL_FACTOR_MIN_AVAILABLE_MB", DEFAULT_MIN_AVAILABLE_MB),
            swap_growth_hard_stop_mb=_env_int(
                "AISTOCK_OFFICIAL_FACTOR_SWAP_GROWTH_HARD_STOP_MB",
                DEFAULT_SWAP_GROWTH_HARD_STOP_MB,
            ),
        )


@dataclass(frozen=True)
class ResourceGateDecision:
    ok: bool
    reason: str | None
    detail: dict[str, Any]


@dataclass
class BatchComputeConfig:
    factor_names: list[str] | None
    factor_data_dir: str
    start_date: str
    end_date: str
    include_disabled: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE
    workers: int = 1
    force: bool = False
    timeout_per_factor: int = 1800
    qlib_bin_path: str | None = None
    universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY
    task_id: str | None = None
    validation_mode: str | None = None
    expected_factor_count: int | None = None
    resumed_from_task_id: str | None = None
    supplemental_data_dir: str | None = None


class OfficialFactorBatchComputeService:
    """Compute official factor values from catalog code_text using backtest data only."""

    _projected_worker_bytes = None

    def __init__(self, event_emitter: Optional[Callable[[dict[str, Any]], None]] = None) -> None:
        self._eligibility_service = FactorEligibilityService()
        self._universe_service = FactorUniverseMaskService()
        self._event_emitter = event_emitter
        self._active_meta_context: dict[str, Any] | None = None
        self._generation_dir = None
        self._monthly = None
        self._metric_park = None
        self._factor_keys = {}
        self._pending_metrics = []
        self._pending_monthly_ic = {}
        self._resource_limits = FactorResourceLimits.from_env()

    @property
    def _cache_root(self):
        return getattr(self, "_generation_dir", None) or OFFICIAL_FACTOR_CACHE_ROOT

    @property
    def _meta_path(self):
        if getattr(self, "_generation_dir", None):
            return self._cache_root / "_meta.json"
        return OFFICIAL_FACTOR_CACHE_META_PATH

    def _recover_metric_publication(self, config, resume):
        from .factor_compute_preflight import (
            attempt_path, generation_root, inspect_generation, publish_generation, published_root,
            valid_metrics, write_index,
        )
        from .monthly_factor_plan import preview

        plan = self._monthly
        attempt = json.loads(attempt_path(plan, resume).read_text(encoding="utf-8"))
        if not attempt.get("publish_only"):
            return None
        names = sorted(config["factor_names"])
        if attempt["failed"] or names != attempt["publish_only"]:
            raise ValueError("publication retry differs from completed attempt")
        root = generation_root(plan) / uuid.UUID(attempt["version"]).hex / "factor_values"
        current = published_root(plan)
        if current != root and attempt["base"] != (current.parent.name if current else None):
            raise ValueError("retry base changed")
        delta = inspect_generation(plan, root=root)
        meta = json.loads((root / "_meta.json").read_text(encoding="utf-8"))
        if (meta.get("frozen_identity") != preview(plan) or meta.get("snapshot_status") != "complete"
                or delta["pending"] or not delta["ready"]
                or any(delta["definitions"][key]["digest"] != item["digest"]
                       for key, item in config["definitions"].items())
                or any(not valid_metrics(root, name, meta["factors"][name], verify_file=True) for name in names)):
            raise ValueError("publication retry metric readback failed")
        task = config["task_id"]
        if current != root:
            write_index(attempt_path(plan, task), dict(attempt, task_id=task))
            publish_generation(plan, root, current)
        return dict(preview(plan), success=True, status="success", task_id=task,
                    execution_binding_digest=config.get("monthly_binding", plan)["binding_digest"],
                    logical_binding_digest=config.get("logical_binding_digest"),
                    calc_batch_id=str(uuid.UUID(root.parent.name)),
                    cache_root=str(root), cache_generation=root.parent.name,
                    published_generation=root.parent.name, requested_factors=names,
                    retry_factor_names=[], success_count=len(names), fail_count=0,
                    total_metrics_inserted=0, recovery="publication_readback_only")

    def compute(self, config: BatchComputeConfig | dict[str, Any]) -> dict[str, Any]:
        from .factor_compute_preflight import publish_generation, stage_generation
        from .monthly_factor_plan import preview, verify_worker

        assert_wsl_runtime("official_factor_full_compute")
        if isinstance(config, dict):
            wsl_custom_compute.require_factor_cpu(config)
        if self._generation_dir:
            raise RuntimeError("compute service is scoped to a single generation")
        if isinstance(config, dict) and "monthly_binding" in config:
            from .factor_identity import cache_plan, canonical_monthly_payload

            config = canonical_monthly_payload(config)
            self._universe_service = verify_worker(config)

            self._monthly = cache_plan(config)
            if config["monthly_binding"]["dataset_binding"]["binding_sha256"] != os.environ.get(
                    "AISTOCK_DATASET_BINDING_SHA256"):
                raise ValueError("worker environment differs from frozen dispatch")
            if not config.get("factor_names"):
                raise ValueError("empty monthly delta cannot expand to all factors")
            # The dispatch ID identifies the failed row. Its worker ID indexes staging.
            resume = None
            if config.get("resumed_from_task_id"):
                resume = config.get("resume_attempt_id")
                if not resume:
                    raise ValueError("monthly retry lacks the failed worker attempt key")
            if config.get("zero_base"):
                if not resume:
                    raise ValueError("empty staging requires failed dispatch lineage")
                from .factor_zero_base import claim

                self._generation_dir, previous = claim(config)
            else:
                if resume:
                    recovered = self._recover_metric_publication(config, resume)
                    if recovered:
                        return recovered
                from .factor_compute_preflight import ComputeConflict, staging_conflict

                conflict = staging_conflict(dict(config, monthly_binding=self._monthly))
                if conflict:
                    raise ComputeConflict(conflict)
                self._generation_dir, previous = stage_generation(
                    self._monthly, resume, frozen_source=config.get("source_cache") or config.get("resume_proof"),
                    requested=config["factor_names"], source_requested=config.get("resume_requested"))
                if config.get("cache_generation") != (previous.parent.name if previous else None):
                    raise ValueError("official compute base changed during staging")
            config = {**config, "universe_key": OFFICIAL_FACTOR_UNIVERSE_KEY}
        elif isinstance(config, dict) and config.get("dataset_profile_path"):
            if not config.get("dataset_profile_sha256"):
                raise ValueError("historical output requires the frozen profile hash")
            from .monthly_factor_plan import digest
            self._generation_dir = (OFFICIAL_FACTOR_CACHE_ROOT / "historical" /
                                    digest(config["dataset_profile_sha256"]) / uuid.uuid4().hex / "factor_values")
        cfg = self._coerce_config(config)
        self._assert_official_cache_root()
        task_id = cfg.task_id or f"official_factor_full_{int(time.time() * 1000)}"
        self._progress_receipt = OfficialFactorComputeProgressReceipt(task_id)
        if self._generation_dir:
            self._progress_receipt._path = self._cache_root / "checkpoints" / f"{task_id}.progress.json"
        if self._monthly:
            from .monthly_factor_plan import digest

            self._progress_receipt.roster_digest = digest(sorted(config["factor_names"]))
        if self._monthly and (config.get("zero_base") or (
                not config.get("resumed_from_task_id") and not config.get("cache_generation"))):
            from .factor_zero_base import frozen

            self._progress_receipt.frozen_batch = frozen(config)
        started = time.time()
        start_date = _normalize_date(cfg.start_date)
        end_date = _normalize_date(cfg.end_date)
        if start_date > end_date:
            raise ValueError(f"invalid factor cache window: {start_date} > {end_date}")
        self._emit("preflight", task_id=task_id, data_start=start_date, data_end=end_date)

        eligible = self._eligibility_service.list_eligible_factors(
            factor_names=cfg.factor_names,
            include_disabled=cfg.include_disabled,
            source_mode="official_offline",
        )
        if self._monthly:
            if not cfg.factor_names or set(cfg.factor_names) != {row["factor_name"] for row in eligible}:
                raise ValueError("eligible catalog no longer matches dispatch")
            for row in eligible:
                self._factor_keys[row["factor_name"]] = str(row["id"])
                definition = config["definitions"][str(row["id"])]
                if config.get("logical_roster"):
                    expected = config["logical_roster"][str(row["id"])]
                    if expected != [row["factor_name"], hashlib.sha256(row["code_text"].encode()).hexdigest()]:
                        raise ValueError("logical factor code changed after submission")
                if definition["digest"] != _code_hash(row["code_text"]):
                    raise ValueError("catalog changed after submission")
        requested = list(cfg.factor_names or [row["factor_name"] for row in eligible])
        eligible_names = [row["factor_name"] for row in eligible]
        skipped = sorted(set(requested) - set(eligible_names)) if cfg.factor_names else []
        self._emit(
            "factor_plan_ready",
            task_id=task_id,
            requested_count=len(requested),
            eligible_count=len(eligible_names),
            skipped_count=len(skipped),
        )
        if not eligible:
            self._emit("failed", task_id=task_id, result={"success": False, "eligible_factors": []})
            return {
                "success": False,
                "status": "failed",
                "error": "no official-offline factors with catalog code_text",
                "requested_factors": requested,
                "eligible_factors": [],
                "skipped_factors": skipped,
            }

        universe_meta = self._universe_service.metadata(
            start_date=start_date,
            end_date=end_date,
            universe_key=cfg.universe_key,
            refresh_policy="coverage",
        )
        universe_meta.setdefault("universe_key", cfg.universe_key)
        universe_meta.setdefault("index_policy", "st_pit_buy_eligible_reindexed_v1")
        estimates = wsl_custom_compute.load_estimates()
        extra_inputs = {"supplemental_data_dir": cfg.supplemental_data_dir} if cfg.supplemental_data_dir else {}
        if wsl_custom_compute.official_scope():
            from .backtest_base_data_memory_cache import static_columns

            columns = [static_columns(row.get("code_text")) for row in eligible]
            plan = projected_load_plan(cfg.factor_data_dir, column_sets=columns, **extra_inputs)
            estimates, self._projected_worker_bytes = wsl_custom_compute.factor_estimates(plan)
            extra_inputs.update(project_static=True, direct_hdf=True, static_identity=plan["static_identity"])
        self._capacity(max(1, int(cfg.workers or 1)), **estimates)
        eligible_index = self._universe_service.build_eligible_index(
            start_date=start_date,
            end_date=end_date,
            universe_key=cfg.universe_key,
            **({"trading_dates": self._monthly["calendar"]} if self._monthly else {}),
        )

        resource_at_start = _resource_snapshot()
        # PIT may have consumed either job or parent headroom since the first sample.
        self._capacity(max(1, int(cfg.workers or 1)), **estimates)
        base_cache = BacktestBaseDataMemoryCache.load_once(cfg.factor_data_dir, start_date, end_date, **extra_inputs)
        base_cache_manifest = base_cache.manifest()
        if wsl_custom_compute.official_scope():
            # Sample H5 separately, before allocating the long close panel and
            # forward matrices. Do not turn a refusal into a metric error.
            self._check_loaded_base()
        resource_after_base = _resource_snapshot()
        self._emit(
            "base_cache_loaded",
            task_id=task_id,
            rss_mb=resource_after_base.rss_mb,
            pss_mb=resource_after_base.pss_mb,
            uss_mb=resource_after_base.uss_mb,
            swap_mb=resource_after_base.swap_mb,
            available_mb=resource_after_base.available_mb,
            resource_limits=asdict(self._resource_limits),
            base_cache=base_cache_manifest,
        )

        qlib_bin_path: Path | None = None
        metrics_ctx = None
        metrics_error: str | None = None
        calc_batch_id = str(uuid.UUID(self._cache_root.parent.name) if self._generation_dir else uuid.uuid4())
        try:
            from .qe_eval_v2_metric_engine import compute_single_factor_metrics, prepare_shared_context

            qlib_bin_path = self._resolve_qlib_bin_path(cfg.qlib_bin_path)
            metrics_ctx = prepare_shared_context(
                **({"cache_close_prices": False} if wsl_custom_compute.official_scope() else {}),
                **({"frozen_universe": self._universe_service} if self._monthly else {}),
                qlib_bin_path=qlib_bin_path,
                start_date=start_date,
                end_date=end_date,
                universe_key=cfg.universe_key,
            )
        except Exception as exc:
            metrics_error = f"metrics_context_failed: {type(exc).__name__}: {exc}"
            self._emit("failed", task_id=task_id, error=metrics_error)
            compute_single_factor_metrics = None  # type: ignore[assignment]
        self._active_meta_context = {
            "task_id": task_id,
            "data_start": start_date,
            "data_end": end_date,
            "factor_data_dir": str(Path(cfg.factor_data_dir).expanduser()),
            "qlib_bin_path": str(qlib_bin_path) if qlib_bin_path else None,
            "universe_meta": universe_meta,
            "base_cache_manifest": base_cache_manifest,
        }

        factor_ids = self._load_factor_ids()
        executor = OfflineCodeTextFactorExecutor(base_cache)
        (self._cache_root / "single").mkdir(parents=True, exist_ok=True)
        results: list[dict[str, Any]] = []
        db_result = {
            "inserted": 0,
            "skipped": 0,
            "errors": [],
            "save_failures": [],
            "metric_precomputed": 0,
            "metric_parent_computed": 0,
            "metric_precompute_failures": [],
            "metric_parent_compute_failures": [],
        }
        success_count = 0
        fail_count = 0
        segment_size = max(1, int(cfg.batch_size or DEFAULT_BATCH_SIZE))
        if self._monthly and wsl_custom_compute.official_scope():
            segment_size = min(segment_size, max(1, int(cfg.workers or 1)))
        batches = list(_chunks(eligible, segment_size))
        memory_samples: list[dict[str, Any]] = []
        resource_failures: list[dict[str, Any]] = []
        resource_actions: list[dict[str, Any]] = []

        for batch_index, batch in enumerate(batches, start=1):
            batch_id = f"{task_id}_b{batch_index:04d}"
            before_decision = self._check_resource_gate(
                "before_batch",
                swap_baseline_mb=resource_at_start.swap_mb,
                task_id=task_id,
                batch_id=batch_id,
                batch_index=batch_index,
            )
            if not before_decision.ok:
                resource_failures.append(before_decision.detail)
                remaining = [item for group in batches[batch_index - 1:] for item in group]
                self._append_resource_failure_results(remaining, results, before_decision)
                fail_count += len(remaining)
                break
            self._metric_park = None
            resource_before_batch = _resource_snapshot()
            requested_workers = max(1, int(cfg.workers or 1))
            try:
                parent_metric_workers = self._select_metric_workers(
                    min(len(batch), self._result_drain_chunk_size()), resource_before_batch,
                )
                effective_workers = self._select_batch_workers(min(requested_workers, len(batch)), resource_before_batch)
            except wsl_custom_compute.InsufficientHeadroom:
                if not self._monthly:
                    raise
                decision = self._headroom_decision("before_batch")
                resource_failures.append(decision.detail)
                remaining = [item for group in batches[batch_index - 1:] for item in group]
                self._append_resource_failure_results(remaining, results, decision)
                fail_count += len(remaining)
                break
            limits = getattr(self, "_resource_limits", FactorResourceLimits())
            memory_samples.append({
                "event": "batch_started",
                "batch_id": batch_id,
                "batch_index": batch_index,
                "factor_count": len(batch),
                "requested_workers": requested_workers,
                "effective_workers": effective_workers,
                "rss_mb": resource_before_batch.rss_mb,
                "swap_mb": resource_before_batch.swap_mb,
                "available_mb": resource_before_batch.available_mb,
            })
            if effective_workers < requested_workers:
                self._emit(
                    "worker_throttled",
                    task_id=task_id,
                    batch_id=batch_id,
                    batch_index=batch_index,
                    requested_workers=requested_workers,
                    effective_workers=effective_workers,
                    available_mb=resource_before_batch.available_mb,
                    min_available_mb=limits.min_available_mb,
                    reason="available_memory_headroom",
                )
            worker_metric_precompute_enabled = self._worker_metric_precompute_enabled()
            self._emit(
                "metric_compute_strategy",
                task_id=task_id,
                batch_id=batch_id,
                batch_index=batch_index,
                worker_metric_precompute_enabled=worker_metric_precompute_enabled,
                parent_metric_workers=parent_metric_workers,
            )
            self._emit(
                "batch_started",
                task_id=task_id,
                batch_id=batch_id,
                batch_index=batch_index,
                batch_count=len(batches),
                factor_count=len(batch),
                requested_workers=requested_workers,
                effective_workers=effective_workers,
                rss_mb=resource_before_batch.rss_mb,
                swap_mb=resource_before_batch.swap_mb,
                available_mb=resource_before_batch.available_mb,
            )
            pending_written_paths: list[Path] = []
            batch_resource_failure: ResourceGateDecision | None = None
            pending_success_frames: list[tuple[str, pd.DataFrame, dict[str, Any] | None, str | None]] = []
            pending_success_meta: dict[str, dict[str, Any]] = {}
            batch_resource_failure_recorded = False
            row_by_name = {str(row.get("factor_name") or "").strip(): row for row in batch}
            handled_names: set[str] = set()

            def _flush_success_frames() -> None:
                nonlocal success_count, batch_resource_failure, fail_count
                if not pending_success_frames:
                    return
                self._update_meta_atomic(
                    pending_success_meta,
                    data_start=start_date,
                    data_end=end_date,
                    factor_data_dir=str(Path(cfg.factor_data_dir).expanduser()),
                    qlib_bin_path=str(qlib_bin_path) if qlib_bin_path else None,
                    universe_meta=universe_meta,
                    base_cache_manifest=base_cache_manifest,
                )
                pending_written_paths.clear()
                drained = self._drain_success_frames(
                    pending_success_frames,
                    results,
                    db_result=db_result,
                    metrics_error=metrics_error,
                    metrics_ctx=metrics_ctx,
                    compute_single_factor_metrics=compute_single_factor_metrics,
                    calc_batch_id=calc_batch_id,
                    end_date=end_date,
                    factor_ids=factor_ids,
                    task_id=task_id,
                    batch_id=batch_id,
                )
                success_count += drained
                fail_count += len(pending_success_frames) - drained
                if self._metric_park and batch_resource_failure is None:
                    batch_resource_failure = self._metric_park
                    resource_failures.append(self._metric_park.detail)
                pending_success_frames.clear()
                pending_success_meta.clear()
                gc.collect()

            def _handle_exec_result(name: str, exec_result: FactorExecutionResult) -> None:
                nonlocal fail_count, batch_resource_failure, batch_resource_failure_recorded
                row = row_by_name.get(name)
                handled_names.add(name)
                if row is None:
                    fail_count += 1
                    results.append({
                        "name": name,
                        "success": False,
                        "error": "unexpected_execution_result",
                        "error_type": "unexpected_execution_result",
                    })
                    self._emit("factor_failed", task_id=task_id, batch_id=batch_id, factor_name=name, error="unexpected_execution_result")
                    return
                spill_error = getattr(exec_result, "worker_dataframe_spill_error", None)
                if spill_error:
                    self._emit(
                        "worker_dataframe_spill_fallback",
                        task_id=task_id,
                        batch_id=batch_id,
                        factor_name=name,
                        error=spill_error,
                    )
                if exec_result.success and exec_result.dataframe is None and getattr(exec_result, "dataframe_path", None):
                    try:
                        exec_result.dataframe = self._consume_worker_dataframe(exec_result)
                    except Exception as exc:
                        exec_result = FactorExecutionResult(
                            factor_name=name,
                            success=False,
                            elapsed_sec=exec_result.elapsed_sec,
                            error=f"{type(exc).__name__}: {exc}",
                            error_type="factor_worker_dataframe_load_failed",
                        )
                if not exec_result.success or exec_result.dataframe is None:
                    fail_count += 1
                    err = exec_result.error or "unknown"
                    resource_gate_failed = exec_result.error_type == RESOURCE_GATE_FAILED
                    if resource_gate_failed and not batch_resource_failure_recorded:
                        failure_detail = dict(getattr(self, "_last_batch_resource_failure_detail", {}) or {})
                        failure_detail.update({
                            "phase": "during_batch",
                            "task_id": task_id,
                            "batch_id": batch_id,
                            "batch_index": batch_index,
                            "reason": err.replace(f"{RESOURCE_GATE_FAILED}: ", "", 1),
                            "error_type": RESOURCE_GATE_FAILED,
                        })
                        resource_failures.append(failure_detail)
                        batch_resource_failure = ResourceGateDecision(
                            False,
                            err.replace(f"{RESOURCE_GATE_FAILED}: ", "", 1),
                            resource_failures[-1],
                        )
                        batch_resource_failure_recorded = True
                    results.append({
                        "name": name,
                        "success": False,
                        "error": err,
                        "error_type": exec_result.error_type or "unknown",
                    })
                    self._emit("factor_failed", task_id=task_id, batch_id=batch_id, factor_name=name, error=err)
                    if resource_gate_failed:
                        self._record_resource_deferred_meta(name, row.get("code_text"), err)
                    else:
                        self._record_error_meta(name, row.get("code_text"), err)
                    return
                df = exec_result.dataframe
                if not df.index.identical(eligible_index):
                    df = df.reindex(eligible_index)
                exec_result.dataframe = None
                nan_rate = float(df.iloc[:, 0].isna().mean()) if len(df) else 0.0
                source_hash = _code_hash(str(row.get("code_text") or ""))
                meta_entry = {
                    "status": "ok",
                    "computed_at": datetime.now(timezone.utc).isoformat(),
                    "rows": int(len(df)),
                    "nan_rate": nan_rate,
                    "date_range": f"{start_date}~{end_date}",
                    "as_of_date": end_date,
                    "code_hash": source_hash,
                    "source_hash_raw": source_hash,
                    "code_source": "code_text",
                    "data_source_mode": "official_offline_backtest_factor_data",
                    "factor_data_dir": str(Path(cfg.factor_data_dir).expanduser()),
                    "window_train_start": start_date,
                    "window_backtest_end": end_date,
                    "batch_id": batch_id,
                    "moneyflow_unit_contract_version": MONEYFLOW_UNIT_CONTRACT_VERSION,
                }
                if self._monthly:
                    meta_entry.update(binding_digest=self._monthly["binding_digest"], factor_id=str(row["id"]),
                                      calc_batch_id=calc_batch_id)
                    if df.iloc[:, 0].count() < 2:
                        meta_entry["classification"] = "immature"
                    elif df.iloc[:, 0].nunique() < 2:
                        meta_entry["classification"] = "constant"
                meta_entry.update(universe_meta)
                parquet_path = self._write_single_atomic(name, df)
                pending_written_paths.append(parquet_path)
                pending_success_meta[name] = meta_entry
                self._emit(
                    "factor_done",
                    task_id=task_id,
                    batch_id=batch_id,
                    factor_name=name,
                    rows=int(len(df)),
                    nan_rate=round(nan_rate, 6),
                    elapsed_sec=exec_result.elapsed_sec,
                    metric_precomputed=bool(getattr(exec_result, "official_metric_result", None) is not None),
                    metric_elapsed_sec=getattr(exec_result, "official_metric_elapsed_sec", None),
                )
                pending_success_frames.append((
                    name,
                    df,
                    getattr(exec_result, "official_metric_result", None),
                    getattr(exec_result, "official_metric_error", None),
                ))
                if len(pending_success_frames) >= self._result_drain_chunk_size():
                    _flush_success_frames()

            try:
                batch_exec = self._compute_batch_frames(
                    executor,
                    batch,
                    workers=effective_workers,
                    timeout_per_factor=cfg.timeout_per_factor,
                    task_id=task_id,
                    batch_id=batch_id,
                    swap_baseline_mb=resource_at_start.swap_mb,
                    result_handler=_handle_exec_result,
                    metrics_ctx=metrics_ctx if worker_metric_precompute_enabled else None,
                    compute_single_factor_metrics=(
                        compute_single_factor_metrics if worker_metric_precompute_enabled else None
                    ),
                    eligible_index=eligible_index,
                )
                resource_actions.extend(getattr(self, "_last_batch_resource_actions", []))
                for row in batch:
                    name = str(row.get("factor_name") or "").strip()
                    if name in handled_names:
                        continue
                    _handle_exec_result(
                        name,
                        batch_exec.get(name)
                        or FactorExecutionResult(
                            factor_name=name,
                            success=False,
                            error="missing_execution_result",
                            error_type="missing_execution_result",
                        ),
                    )
                _flush_success_frames()
            except Exception:
                for path in pending_written_paths:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError as unlink_exc:
                        self._emit(
                            "cleanup_warning",
                            task_id=task_id,
                            batch_id=batch_id,
                            path=str(path),
                            error=str(unlink_exc),
                        )
                pending_success_frames.clear()
                pending_success_meta.clear()
                FactorValueLoader.invalidate_single_cache()
                self._clear_metric_reader_caches(task_id=task_id)
                self._active_meta_context = None
                gc.collect()
                raise

            FactorValueLoader.invalidate_single_cache()
            gc.collect()
            resource_after_release = _resource_snapshot()
            single_cache_entries = len(getattr(FactorValueLoader, "_single_cache", {}))
            memory_samples.append({
                "event": "batch_released",
                "batch_id": batch_id,
                "batch_index": batch_index,
                "rss_mb": resource_after_release.rss_mb,
                "swap_mb": resource_after_release.swap_mb,
                "available_mb": resource_after_release.available_mb,
                "single_cache_entries": single_cache_entries,
            })
            self._emit(
                "batch_released",
                task_id=task_id,
                batch_id=batch_id,
                rss_mb=resource_after_release.rss_mb,
                swap_mb=resource_after_release.swap_mb,
                available_mb=resource_after_release.available_mb,
                single_cache_entries=single_cache_entries,
            )
            if batch_resource_failure is not None:
                remaining = [item for group in batches[batch_index:] for item in group]
                self._append_resource_failure_results(remaining, results, batch_resource_failure)
                fail_count += len(remaining)
                self._emit(
                    "resource_gate_abort",
                    task_id=task_id,
                    batch_id=batch_id,
                    batch_index=batch_index,
                    remaining_factor_count=len(remaining),
                    reason=batch_resource_failure.reason,
                )
                break
            after_decision = self._check_resource_gate(
                "after_batch",
                swap_baseline_mb=resource_at_start.swap_mb,
                task_id=task_id,
                batch_id=batch_id,
                batch_index=batch_index,
            )
            if not after_decision.ok:
                resource_failures.append(after_decision.detail)
                remaining = [item for group in batches[batch_index:] for item in group]
                self._append_resource_failure_results(remaining, results, after_decision)
                fail_count += len(remaining)
                break

        if metrics_ctx is not None:
            del metrics_ctx
        self._clear_metric_reader_caches(task_id=task_id)
        del executor, base_cache
        self._active_meta_context = None
        gc.collect()
        overall_success = success_count > 0 and fail_count == 0 and not db_result.get("save_failures") and not metrics_error
        if self._monthly and (skipped or success_count != len(requested)):
            overall_success = False
        summary = {
            "total": len(results),
            "success": success_count,
            "failed": fail_count,
            "success_rate": f"{(success_count / len(results) * 100):.1f}%" if results else "0.0%",
            "factor_results": results,
            "output_path": str((self._cache_root / "single")),
            "total_elapsed_sec": round(time.time() - started, 1),
            "batch_count": len(batches),
        }
        runtime_validation = self._build_runtime_validation_report(
            cfg=cfg,
            task_id=task_id,
            requested=requested,
            eligible_names=eligible_names,
            skipped=skipped,
            results=results,
            success_count=success_count,
            fail_count=fail_count,
            db_result=db_result,
            metrics_error=metrics_error,
            batch_count=len(batches),
            memory_samples=memory_samples,
            resource_failures=resource_failures,
            resource_actions=resource_actions,
            universe_meta=universe_meta,
            start_date=start_date,
            end_date=end_date,
        )
        retry_factor_names = self._retry_factor_names(results, db_result)
        if self._generation_dir and runtime_validation["gate_status"] != "passed":
            overall_success = False
        if self._monthly:
            from .factor_compute_preflight import stage_metrics

            successful_metrics = {row["factor_name"] for row in self._pending_metrics}
            deferred = {item["name"] for item in results if item.get("error_type") == RESOURCE_GATE_FAILED}
            for row in eligible:
                if row["factor_name"] in deferred:
                    # Already classified by the gate. Preserve any earlier sealed value.
                    continue
                if row["factor_name"] not in successful_metrics:
                    self._record_error_meta(row["factor_name"], row["code_text"], "metric or cache failure")
            legacy_retry = config.get("zero_base") and not config.get("logical_binding_digest")
            inserted, failures = stage_metrics(self._monthly, self._cache_root, requested,
                                               self._pending_metrics, calc_batch_id, task_id,
                                               legacy_rows=eligible if legacy_retry else None,
                                               identity={k: config[k] for k in (
                                                   "logical_binding_digest", "host_runtime_binding",
                                                   "logical_roster") if k in config})
            db_result["staged_rows"] = inserted
            retry_factor_names = sorted(set(retry_factor_names + failures))
            if failures:
                db_result["save_failures"] = sorted(set(db_result["save_failures"] + failures))
                db_result["errors"].append(f"incomplete metric windows: {failures[:10]}")
                runtime_validation["checks"]["metrics_write_ok"] = False
                runtime_validation["gate_status"] = "failed"
                overall_success = False
        elif self._generation_dir:
            from .factor_compute_preflight import write_index
            write_index(self._cache_root / "historical_metrics.json",
                        json.loads(json.dumps(dict(metrics=self._pending_metrics,
                                                   monthly_ic=self._pending_monthly_ic,
                                                   calc_batch_id=calc_batch_id), default=str)))
        snapshot_promotion = self._promote_snapshot_if_ready(
            overall_success=overall_success,
            cfg=cfg,
            eligible_names=eligible_names,
            start_date=start_date,
            end_date=end_date,
            universe_meta=universe_meta,
            base_cache_manifest=base_cache_manifest,
            qlib_bin_path=qlib_bin_path,
        )
        if self._monthly:
            if overall_success and snapshot_promotion["status"] == "promoted":
                from .factor_compute_preflight import attempt_path, write_index

                if config.get("source_cache"):
                    cache_plan(config)
                marker = attempt_path(self._monthly, task_id)
                attempt = json.loads(marker.read_text(encoding="utf-8"))
                attempt["publish_only"] = sorted(requested)
                attempt["publication_meta_sha256"] = digest(self._load_meta())
                write_index(marker, attempt)
                try:
                    publish_generation(self._monthly, self._cache_root, previous)
                except (OSError, ValueError) as exc:
                    snapshot_promotion = dict(status="not_promoted", reason=str(exc))
                    retry_factor_names = sorted(set(requested))
            if snapshot_promotion["status"] != "promoted":
                overall_success = False
                retry_factor_names = sorted(set(retry_factor_names) | (
                    set(snapshot_promotion.get("pending", [])) & set(requested)))
        checkpoint = self._write_checkpoint_atomic(
            task_id=task_id,
            status="success" if overall_success else "failed",
            cfg=cfg,
            requested=requested,
            eligible_names=eligible_names,
            results=results,
            retry_factor_names=retry_factor_names,
            db_result=db_result,
            runtime_validation=runtime_validation,
            snapshot_promotion=snapshot_promotion,
            start_date=start_date,
            end_date=end_date,
        )
        result = {
            "success": overall_success,
            "parked": checkpoint["parked"],
            "status": "success" if overall_success else "failed",
            "task_id": task_id,
            "requested_factors": requested,
            "eligible_factors": eligible_names,
            "skipped_factors": skipped,
            "pipeline_version": OFFICIAL_CACHE_SCHEMA_VERSION,
            "code_source": "code_text",
            "cache_source": OFFICIAL_CACHE_SOURCE_SYSTEM,
            "cache_root": str(self._cache_root),
            "single_dir": str((self._cache_root / "single")),
            "data_start": start_date,
            "data_end": end_date,
            "snapshot_date": end_date,
            "as_of_date": end_date,
            "universe_metadata": universe_meta,
            "pipeline_summary": summary,
            "db_result": db_result,
            "success_count": success_count,
            "fail_count": fail_count,
            "total_metrics_inserted": db_result["inserted"],
            "total_metrics_skipped": db_result["skipped"],
            "runtime_validation": runtime_validation,
            "retry_factor_names": retry_factor_names,
            "checkpoint": checkpoint,
            "snapshot_promotion": snapshot_promotion,
        }
        if self._monthly:
            result.update({k: config[k] for k in ("host_runtime_binding", "logical_binding_digest") if k in config})
            result.update(preview(self._monthly), calc_batch_id=calc_batch_id,
                          execution_binding_digest=config["monthly_binding"]["binding_digest"],
                          cache_generation=self._cache_root.parent.name)
            if overall_success:
                result["published_generation"] = self._cache_root.parent.name
            else:
                result.update(success=False, status="failed", error=snapshot_promotion.get("reason"))
        if metrics_error or db_result.get("errors") or fail_count:
            result["error"] = " | ".join([x for x in [metrics_error, "; ".join(db_result.get("errors", [])[:5])] if x]) or f"failed factors={fail_count}"
        self._emit("success" if overall_success else "failed", task_id=task_id, result=result)
        return result

    def _coerce_config(self, raw: BatchComputeConfig | dict[str, Any]) -> BatchComputeConfig:
        if isinstance(raw, BatchComputeConfig):
            return raw
        data = dict(raw or {})
        if not (data.get("end_date") or data.get("window_backtest_end") or data.get("data_date")):
            raise ValueError("worker requires a frozen backtest_end")
        return BatchComputeConfig(
            factor_names=list(data.get("factor_names") or []) or None,
            factor_data_dir=str(data.get("factor_data_dir") or ""),
            start_date=str(data.get("start_date") or data.get("window_train_start") or OFFICIAL_FACTOR_WINDOW_START),
            end_date=str(data.get("end_date") or data.get("window_backtest_end") or data.get("data_date") or ""),
            include_disabled=bool(data.get("include_disabled", False)),
            batch_size=int(data.get("batch_size") or DEFAULT_BATCH_SIZE),
            workers=int(data.get("workers") or data.get("max_workers") or 1),
            force=bool(data.get("force", False)),
            timeout_per_factor=int(data.get("timeout_per_factor") or 1800),
            qlib_bin_path=data.get("qlib_bin_path"),
            universe_key=str(data.get("universe_key") or OFFICIAL_FACTOR_UNIVERSE_KEY),
            task_id=data.get("task_id"),
            validation_mode=(str(data.get("validation_mode")).strip() or None) if data.get("validation_mode") is not None else None,
            expected_factor_count=(
                int(data.get("expected_factor_count"))
                if data.get("expected_factor_count") is not None
                else None
            ),
            resumed_from_task_id=(str(data.get("resumed_from_task_id")).strip() or None)
            if data.get("resumed_from_task_id") is not None
            else None,
            supplemental_data_dir=str(data["supplemental_data_dir"]) if data.get("supplemental_data_dir") else None,
        )

    def _check_loaded_base(self):
        # WSL reports returned decode buffers to Windows asynchronously. Admit
        # only on a fresh successful sample, never by crediting reclaimable RAM.
        peak = wsl_custom_compute.factor_worker_peak(self._projected_worker_bytes)
        for delay in (0, 2, 4, 8, 12):
            if delay:
                time.sleep(delay)
            try:
                return self._capacity(1, base=wsl_custom_compute.CONTEXT_RESERVE, peak=peak)
            except wsl_custom_compute.InsufficientHeadroom:
                proof = wsl_custom_compute.last_proof or {}
                if (delay == 12 or proof.get("windows_error") != "windows_projected_headroom_insufficient"
                        or not proof.get("sampled_additional_workers")):
                    raise

    def _headroom_decision(self, phase):
        proof = wsl_custom_compute.last_proof or {}
        reason = ((proof.get("pressure") or {}).get("reason")
                  or proof.get("windows_error") or "insufficient_headroom")
        return ResourceGateDecision(False, reason, dict(phase=phase, reason=reason, scope=proof))

    def _capacity(self, requested, **estimates):
        try:
            if self._projected_worker_bytes is not None:
                estimates["check_host"] = True
            limits = getattr(self, "_resource_limits", FactorResourceLimits())
            return wsl_custom_compute.capacity(
                requested, growth_limit_mb=limits.swap_growth_hard_stop_mb, **estimates)
        except wsl_custom_compute.InsufficientHeadroom:
            self._emit("worker_admission_denied", running_workers=estimates.get("running", 0))
            raise

    def _worker_limit(self, requested, snapshot, *, metric=False, running=0, resident_bytes=None):
        # Only called after load_once has returned. Current usage includes the resident base.
        if wsl_custom_compute.official_scope():
            factor_peak = wsl_custom_compute.factor_worker_peak(self._projected_worker_bytes or 0) // 1024**2
        else:
            factor_peak = max(1, _env_int(wsl_custom_compute.FACTOR_WORKER_ENV, DEFAULT_FACTOR_WORKER_ESTIMATED_MB))
        if metric:
            maximum = _env_int("AISTOCK_OFFICIAL_FACTOR_METRIC_WORKERS", DEFAULT_METRIC_WORKERS)
            peak = _env_int("AISTOCK_OFFICIAL_FACTOR_METRIC_ESTIMATED_WORKER_MB", DEFAULT_METRIC_WORKER_ESTIMATED_MB)
            if wsl_custom_compute.official_scope():
                peak = max(peak, DEFAULT_METRIC_WORKER_ESTIMATED_MB)
            # Result draining can start a metric wave while sibling factors still run.
            running = len(getattr(self, "_running_factors", {}))
        else:
            maximum = _env_int("AISTOCK_OFFICIAL_FACTOR_MAX_EFFECTIVE_WORKERS", DEFAULT_MAX_EFFECTIVE_WORKERS)
            peak = factor_peak
        peak = max(1, peak)
        limit = max(1, min(int(requested or 1), maximum))
        if snapshot.available_mb is not None:
            limits = getattr(self, "_resource_limits", FactorResourceLimits())
            reserve = max(1, int(limits.min_available_mb or DEFAULT_MIN_AVAILABLE_MB))
            limit = min(limit, max(1, int((snapshot.available_mb - reserve) // peak)))
        # Only live anonymous growth above the full inherited anonymous footprint
        # may reduce the outstanding worker estimate. Missing procfs samples earn zero.
        live = getattr(self, "_running_factors", {})
        paid = 0
        if running and resident_bytes is not None and len(live) == running and wsl_custom_compute.official_scope():
            for state in live.values():
                inherited = state.get("fork_anon_mb")
                if inherited and state["process"].is_alive():
                    growth = max(0, _proc_status_mb(state["pid"], "RssAnon") - inherited - 1)
                    paid += min(factor_peak, int(growth)) * 1024**2
        return self._capacity(limit, peak=peak * 1024**2, running=running, private_growth=paid,
                              resident_bytes=resident_bytes, running_peak=factor_peak * 1024**2)

    def _select_batch_workers(self, requested_workers: int, snapshot: ResourceSnapshot) -> int:
        return self._worker_limit(requested_workers, snapshot)

    def _select_metric_workers(self, requested_workers: int, snapshot: ResourceSnapshot | None = None) -> int:
        return self._worker_limit(requested_workers, snapshot or _resource_snapshot(fast=True), metric=True)

    def _worker_metric_precompute_enabled(self) -> bool:
        raw = str(os.getenv("AISTOCK_OFFICIAL_FACTOR_WORKER_METRIC_PRECOMPUTE", "")).strip().lower()
        return raw in {"1", "true", "yes", "on"}

    def _result_drain_chunk_size(self) -> int:
        if wsl_custom_compute.official_scope():
            return 1
        return max(1, _env_int("AISTOCK_OFFICIAL_FACTOR_RESULT_DRAIN_CHUNK_SIZE", DEFAULT_RESULT_DRAIN_CHUNK_SIZE))

    def _drain_success_frames(
        self,
        frames: list[tuple[str, pd.DataFrame, dict[str, Any] | None, str | None]],
        results: list[dict[str, Any]],
        *,
        db_result: dict[str, Any],
        metrics_error: str | None,
        metrics_ctx: Any,
        compute_single_factor_metrics: Any,
        calc_batch_id: str,
        end_date: str,
        factor_ids: dict[str, int],
        task_id: str,
        batch_id: str,
    ) -> int:
        parent_metric_results = self._compute_parent_metrics_for_frames(
            frames,
            metrics_error=metrics_error,
            metrics_ctx=metrics_ctx,
            compute_single_factor_metrics=compute_single_factor_metrics,
            db_result=db_result,
            batch_id=batch_id,
        )
        success_delta = 0
        for frame_index, frame in enumerate(frames):
            if len(frame) == 2:
                name, df = frame  # type: ignore[misc]
                metric_result = None
                metric_precompute_error = None
            else:
                name, df, metric_result, metric_precompute_error = frame
            if metric_precompute_error:
                db_result["metric_precompute_failures"].append(f"{name}: {metric_precompute_error}")
                self._emit(
                    "metric_precompute_fallback",
                    factor_name=name,
                    batch_id=batch_id,
                    error=metric_precompute_error,
                )
            if metric_result is not None:
                db_result["metric_precomputed"] += 1
            metric_ok = False
            metric_error: str | None = None
            if getattr(self, "_metric_park", None) and metric_result is None and name not in parent_metric_results:
                results.append(dict(name=name, success=False, error_type=RESOURCE_GATE_FAILED,
                                    error=self._metric_park.reason, resource_gate=self._metric_park.detail))
                frames[frame_index] = (name, pd.DataFrame(), None, None)
                del frame, df
                continue
            if metric_result is None and (metrics_error or metrics_ctx is None or compute_single_factor_metrics is None):
                metric_error = metrics_error or "metrics context missing"
                db_result["errors"].append(f"{name}: {metrics_error or 'metrics context missing'}")
                db_result["save_failures"].append(name)
            else:
                try:
                    if metric_result is None:
                        metric_result = parent_metric_results.get(name)
                    if metric_result is None:
                        metric_error = "metrics_parent_missing"
                        if name not in set(db_result.get("save_failures") or []):
                            db_result["errors"].append(f"{name}: metrics_parent_missing")
                            db_result["save_failures"].append(name)
                    else:
                        metrics_by_window = metric_result.get("metrics", {}) if isinstance(metric_result, dict) else {}
                        flat_metrics = []
                        for window_name, window_metrics in metrics_by_window.items():
                            rec = dict(window_metrics)
                            rec["factor_name"] = name
                            rec["eval_window"] = window_name
                            flat_metrics.append(rec)
                        if flat_metrics:
                            if self._generation_dir:
                                self._pending_metrics.extend(flat_metrics)
                                metric_ok = True
                                save_result = {"inserted": 0, "skipped": 0, "errors": []}
                            else:
                                save_result = self._metric_writer()._save_metrics(
                                    {"metrics": flat_metrics, "calc_batch_id": calc_batch_id},
                                    snapshot_date=end_date,
                                    factor_ids=factor_ids,
                                )
                            db_result["inserted"] += int(save_result.get("inserted") or 0)
                            db_result["skipped"] += int(save_result.get("skipped") or 0)
                            if save_result.get("errors"):
                                db_result["errors"].extend(save_result["errors"])
                                metric_error = "; ".join(str(item) for item in save_result["errors"][:3])
                            else:
                                metric_ok = True
                            full_metrics = metrics_by_window.get("full", {})
                            monthly_series = full_metrics.get("monthly_ic_series")
                            if monthly_series and self._generation_dir:
                                self._pending_monthly_ic[name] = monthly_series
                            if monthly_series and not self._generation_dir:
                                self._metric_writer()._save_monthly_ic(name, end_date, monthly_series)
                        else:
                            metric_error = "metrics_empty"
                            db_result["errors"].append(f"{name}: metrics_empty")
                except Exception as exc:
                    metric_error = f"{type(exc).__name__}: {exc}"
                    db_result["errors"].append(f"{name}: {type(exc).__name__}: {exc}")
                    db_result["save_failures"].append(name)

            self._emit(
                "metric_done",
                task_id=task_id,
                batch_id=batch_id,
                factor_name=name,
                ok=metric_ok,
                error=metric_error,
            )

            results.append({
                "name": name,
                "success": True,
                "rows": int(len(df)),
                "nan_rate": round(float(df.iloc[:, 0].isna().mean()) if len(df) else 0.0, 6),
                "batch_id": batch_id,
                "error": None,
            })
            success_delta += 1
            frames[frame_index] = (name, pd.DataFrame(), None, None)
            del frame, df, metric_result
        return success_delta

    def _compute_parent_metrics_for_frames(
        self,
        frames: list[tuple[str, pd.DataFrame, dict[str, Any] | None, str | None]],
        *,
        metrics_error: str | None,
        metrics_ctx: Any,
        compute_single_factor_metrics: Any,
        db_result: dict[str, Any],
        batch_id: str,
    ) -> dict[str, dict[str, Any]]:
        if metrics_error or metrics_ctx is None or compute_single_factor_metrics is None:
            return {}

        missing: list[tuple[str, pd.DataFrame]] = []
        for frame in frames:
            if len(frame) == 2:
                name, df = frame  # type: ignore[misc]
                metric_result = None
            else:
                name, df, metric_result, _metric_precompute_error = frame
            if metric_result is None:
                missing.append((name, df))
        if not missing:
            return {}

        def _compute_one(item):
            name, df = item
            try:
                return name, compute_single_factor_metrics(name, df.rename(columns={"value": name}), metrics_ctx), None
            except Exception as exc:
                return name, None, f"{name}: {type(exc).__name__}: {exc}"

        computed: dict[str, dict[str, Any]] = {}
        # Bound each wave. Never queue the rest of the batch against a stale sample.
        offset = 0
        while offset < len(missing):
            try:
                width = self._select_metric_workers(len(missing) - offset)
            except wsl_custom_compute.InsufficientHeadroom:
                # Leave uncomputed metrics in the retry set. Never launch an unbudgeted wave.
                if not getattr(self, "_monthly", None):
                    raise
                self._metric_park = self._headroom_decision("metric_wave")
                break
            wave = missing[offset:offset + width]
            self._emit("metric_parent_compute_started", batch_id=batch_id,
                       factor_count=len(wave), metric_workers=width)
            if width == 1:
                outcomes = [_compute_one(wave[0])]
            else:
                with ThreadPoolExecutor(max_workers=width, thread_name_prefix="official-metric") as pool:
                    outcomes = list(pool.map(_compute_one, wave))
            for name, metric_result, error in outcomes:
                if error:
                    db_result["errors"].append(error)
                    db_result["save_failures"].append(name)
                    db_result["metric_parent_compute_failures"].append(error)
                    self._emit("metric_parent_compute_failed", batch_id=batch_id, factor_name=name, error=error)
                else:
                    computed[name] = metric_result
                    db_result["metric_parent_computed"] += 1
            offset += width
        return computed

    def _compute_batch_frames(
        self,
        executor: OfflineCodeTextFactorExecutor,
        batch: list[dict[str, Any]],
        *,
        workers: int,
        timeout_per_factor: int = 1800,
        task_id: str | None = None,
        batch_id: str | None = None,
        swap_baseline_mb: float | None = None,
        result_handler: FactorResultHandler | None = None,
        metrics_ctx: Any | None = None,
        compute_single_factor_metrics: Any | None = None,
        eligible_index: pd.Index | pd.MultiIndex | None = None,
    ) -> dict[str, Any]:
        max_workers = max(1, min(int(workers or 1), len(batch) or 1))
        timeout_sec = max(1, int(timeout_per_factor or 1800))
        baseline_mb = _resource_snapshot().swap_mb if swap_baseline_mb is None else swap_baseline_mb
        if os.name != "nt" and "fork" in multiprocessing.get_all_start_methods():
            if not self._worker_metric_precompute_enabled():
                metrics_ctx = None
                compute_single_factor_metrics = None
            return self._compute_batch_frames_with_process_timeouts(
                executor,
                batch,
                max_workers=max_workers,
                timeout_sec=timeout_sec,
                task_id=task_id,
                batch_id=batch_id,
                swap_baseline_mb=baseline_mb,
                result_handler=result_handler,
                metrics_ctx=metrics_ctx,
                compute_single_factor_metrics=compute_single_factor_metrics,
                eligible_index=eligible_index,
            )
        if max_workers <= 1:
            results = executor.compute_batch(batch)
            if result_handler is not None:
                for name, result in list(results.items()):
                    result_handler(name, result)
                return {}
            return results

        results: dict[str, Any] = {}
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="official-factor") as pool:
            futures = {
                pool.submit(
                    _compute_factor_with_optional_metrics,
                    executor,
                    str(item.get("factor_name") or "").strip(),
                    str(item.get("code_text") or ""),
                    metrics_ctx,
                    compute_single_factor_metrics,
                    eligible_index,
                ): str(item.get("factor_name") or "").strip() or "<missing>"
                for item in batch
            }
            for future in as_completed(futures):
                name = futures[future]
                try:
                    result = future.result()
                except Exception as exc:  # defensive; compute_factor normally captures errors
                    from .offline_code_text_factor_executor import FactorExecutionResult

                    result = FactorExecutionResult(
                        factor_name=name,
                        success=False,
                        error=f"{type(exc).__name__}: {exc}",
                        error_type=type(exc).__name__,
                    )
                if result_handler is not None:
                    result_handler(name, result)
                else:
                    results[name] = result
        return results

    def _compute_batch_frames_with_process_timeouts(
        self,
        executor: OfflineCodeTextFactorExecutor,
        batch: list[dict[str, Any]],
        *,
        max_workers: int,
        timeout_sec: int,
        task_id: str | None,
        batch_id: str | None,
        swap_baseline_mb: float,
        result_handler: FactorResultHandler | None = None,
        metrics_ctx: Any | None = None,
        compute_single_factor_metrics: Any | None = None,
        eligible_index: pd.Index | pd.MultiIndex | None = None,
    ) -> dict[str, FactorExecutionResult]:
        ctx = multiprocessing.get_context("fork")
        result_queue = ctx.Queue()
        worker_frame_dir = self._create_worker_frame_dir(task_id=task_id, batch_id=batch_id)
        pending = list(batch)
        running: dict[str, dict[str, Any]] = {}
        resident_bytes = None
        results: dict[str, FactorExecutionResult] = {}
        completed_names: set[str] = set()
        last_resource_gate_check = 0.0
        queue_safe_to_drain = True
        effective_max_workers = max(1, int(max_workers or 1))
        recoverable_pressure_polls = 0
        max_recovery_polls = max(
            1,
            _env_int("AISTOCK_OFFICIAL_FACTOR_RESOURCE_RECOVERY_POLLS", DEFAULT_RESOURCE_RECOVERY_POLLS),
        )
        self._last_batch_resource_actions = []
        self._last_batch_resource_failure_detail = None

        def _store_or_handle_result(name: str, result: FactorExecutionResult) -> None:
            if name in completed_names:
                return
            if result_handler is not None:
                result_handler(name, result)
            else:
                results[name] = result
            completed_names.add(name)

        self._running_factors = running
        try:
            while pending or running:
                while pending and len(running) < effective_max_workers:
                    if getattr(self, "_metric_park", None):
                        for row in pending:
                            name = row["factor_name"]
                            _store_or_handle_result(name, self._resource_failure_result(name, self._metric_park))
                        pending.clear()
                        break
                    launch_limit = effective_max_workers
                    if wsl_custom_compute.last_proof is not None:
                        # Recheck every fork, including replacements within the same batch.
                        try:
                            slots = self._worker_limit(
                                min(len(pending), effective_max_workers - len(running)), _resource_snapshot(fast=True),
                                running=len(running), resident_bytes=resident_bytes,
                            )
                        except wsl_custom_compute.InsufficientHeadroom:
                            proof = wsl_custom_compute.last_proof
                            if getattr(self, "_monthly", None) and (
                                    not running or (proof.get("pressure") or {}).get("reason")):
                                gate = self._headroom_decision("before_fork")
                                self._last_batch_resource_failure_detail = gate.detail
                                for row in pending:
                                    name = row["factor_name"]
                                    _store_or_handle_result(name, self._resource_failure_result(name, gate))
                                pending.clear()
                                break
                            if not running or proof["net_headroom_bytes"] < proof["pending_running_bytes"]:
                                raise
                            # Drain admitted workers and recheck before the next launch.
                            break
                        proof = wsl_custom_compute.last_proof
                        if not running:
                            resident_bytes = proof["job"]["current"]
                        elif resident_bytes is not None:
                            # Growth beyond existing peaks cannot prepay the next fork.
                            resident_bytes = max(resident_bytes, proof["job"]["current"]
                                                 - len(running) * proof["running_worker_peak_bytes"])
                        launch_limit = len(running) + slots
                    item = pending.pop(0)
                    name = str(item.get("factor_name") or "").strip() or "<missing>"
                    code_text = str(item.get("code_text") or "")
                    if not code_text.strip():
                        result = FactorExecutionResult(
                            factor_name=name,
                            success=False,
                            error="missing_code_text",
                            error_type="missing_code_text",
                        )
                        _store_or_handle_result(name, result)
                        continue
                    proc = ctx.Process(
                        target=_factor_process_worker,
                        args=(
                            result_queue,
                            executor,
                            name,
                            code_text,
                            metrics_ctx,
                            compute_single_factor_metrics,
                            eligible_index,
                            str(worker_frame_dir) if worker_frame_dir else None,
                        ),
                        name=f"official-factor-{name[:32]}",
                    )
                    inherited = _proc_status_mb(os.getpid(), "RssAnon") if wsl_custom_compute.official_scope() else None
                    proc.start()
                    running[name] = {
                        "fork_anon_mb": inherited,
                        "process": proc,
                        "started": time.monotonic(),
                        "pid": proc.pid,
                    }
                    self._emit(
                        "factor_started",
                        task_id=task_id,
                        batch_id=batch_id,
                        factor_name=name,
                        pid=proc.pid,
                        effective_workers=launch_limit,
                        running_workers=len(running),
                        timeout_sec=timeout_sec,
                    )

                before_drain = len(running)
                before_results = len(completed_names)
                self._drain_factor_results(
                    result_queue,
                    running,
                    results,
                    completed_names=completed_names,
                    result_handler=result_handler,
                )
                now = time.monotonic()
                for name, state in list(running.items()):
                    proc = state["process"]
                    elapsed = now - float(state["started"])
                    if not proc.is_alive():
                        proc.join(timeout=0.1)
                        self._drain_factor_results(
                            result_queue,
                            running,
                            results,
                            completed_names=completed_names,
                            result_handler=result_handler,
                        )
                        running.pop(name, None)
                        if name not in completed_names:
                            result = FactorExecutionResult(
                                factor_name=name,
                                success=False,
                                elapsed_sec=round(elapsed, 3),
                                error="factor process exited without returning a result",
                                error_type="factor_process_no_result",
                            )
                            _store_or_handle_result(name, result)
                        continue
                    if elapsed <= timeout_sec:
                        continue
                    self._terminate_factor_process(proc)
                    if proc.is_alive():
                        proc.join(timeout=5)
                    if proc.is_alive():
                        proc.kill()
                        proc.join(timeout=5)
                    result = FactorExecutionResult(
                        factor_name=name,
                        success=False,
                        elapsed_sec=round(elapsed, 3),
                        error=f"factor execution exceeded timeout_per_factor={timeout_sec}s",
                        error_type=FACTOR_TIMEOUT,
                    )
                    running.pop(name, None)
                    _store_or_handle_result(name, result)
                    self._emit(
                        "factor_timeout",
                        task_id=task_id,
                        batch_id=batch_id,
                        factor_name=name,
                        pid=state.get("pid"),
                        elapsed_sec=round(elapsed, 3),
                        timeout_sec=timeout_sec,
                    )

                if len(running) != before_drain or len(completed_names) != before_results:
                    # A finished worker's pages and parent-side result buffers
                    # cannot offset the remaining workers' future allocations.
                    resident_bytes = None
                    proof = wsl_custom_compute.last_proof
                    if proof is not None and proof["running_workers"] != len(running):
                        self._emit("factor_workers_released", task_id=task_id, batch_id=batch_id,
                                   running_workers=len(running))

                if running and now - last_resource_gate_check >= DEFAULT_RESOURCE_POLL_SEC:
                    last_resource_gate_check = now
                    gate = self._check_resource_gate(
                        "during_batch",
                        swap_baseline_mb=swap_baseline_mb,
                        task_id=task_id or "official_factor_batch",
                        batch_id=batch_id,
                        extra_pids=[state["pid"] for state in running.values() if state.get("pid")],
                    )
                    if not gate.ok:
                        action = {
                            **dict(gate.detail),
                            "requested_workers": int(max_workers or 1),
                            "effective_workers_before": effective_max_workers,
                        }
                        if gate.reason == "available_memory_below_minimum":
                            if effective_max_workers > 1:
                                effective_max_workers -= 1
                                action.update({
                                    "action": "reduce_factor_concurrency",
                                    "effective_workers_after": effective_max_workers,
                                })
                                self._last_batch_resource_actions.append(action)
                                self._emit("resource_concurrency_reduced", **action)
                                continue
                            recoverable_pressure_polls += 1
                            action.update({
                                "action": "wait_for_memory_recovery",
                                "effective_workers_after": effective_max_workers,
                                "recovery_poll": recoverable_pressure_polls,
                                "max_recovery_polls": max_recovery_polls,
                            })
                            self._last_batch_resource_actions.append(action)
                            self._emit("resource_recovery_wait", **action)
                            if recoverable_pressure_polls < max_recovery_polls:
                                continue
                        self._last_batch_resource_failure_detail = dict(gate.detail)
                        self._last_batch_resource_failure_detail["recovery_actions"] = list(
                            self._last_batch_resource_actions
                        )
                        queue_safe_to_drain = False
                        self._terminate_running_factors(running)
                        now = time.monotonic()
                        for name, state in list(running.items()):
                            elapsed = now - float(state.get("started") or now)
                            result = self._resource_failure_result(name, gate, elapsed_sec=elapsed)
                            _store_or_handle_result(name, result)
                        running.clear()
                        for item in pending:
                            name = str(item.get("factor_name") or "").strip() or "<missing>"
                            result = self._resource_failure_result(name, gate)
                            _store_or_handle_result(name, result)
                        pending.clear()
                        break
                    recoverable_pressure_polls = 0

                if pending or running:
                    time.sleep(0.2)

            if queue_safe_to_drain:
                self._drain_factor_results(
                    result_queue,
                    running,
                    results,
                    completed_names=completed_names,
                    result_handler=result_handler,
                )
        finally:
            del self._running_factors
            self._terminate_running_factors(running)
            try:
                if not queue_safe_to_drain and hasattr(result_queue, "cancel_join_thread"):
                    result_queue.cancel_join_thread()
                result_queue.close()
                result_queue.join_thread()
            except (OSError, ValueError, AssertionError) as exc:
                logger.error("factor result queue cleanup failed: error=%s", exc, exc_info=True)
            if worker_frame_dir is not None:
                shutil.rmtree(worker_frame_dir, ignore_errors=True)
        return results

    def _drain_factor_results(
        self,
        result_queue: multiprocessing.Queue,
        running: dict[str, dict[str, Any]],
        results: dict[str, FactorExecutionResult],
        *,
        completed_names: set[str],
        result_handler: FactorResultHandler | None = None,
    ) -> None:
        while True:
            try:
                name, result = result_queue.get_nowait()
            except (queue.Empty, EOFError, OSError, ValueError):
                return
            scoped = wsl_custom_compute.last_proof is not None
            if scoped and name in running:
                # A queued result alone does not prove the child has exited.
                proc = running[name]["process"]
                proc.join(timeout=1)
                if not proc.is_alive():
                    running.pop(name)
            if name not in completed_names:
                if not isinstance(result, FactorExecutionResult):
                    result = FactorExecutionResult(
                        factor_name=name,
                        success=False,
                        error=f"unexpected factor worker result type: {type(result).__name__}",
                        error_type="factor_worker_result_invalid",
                    )
                elif (
                    result_handler is None
                    and result.success
                    and result.dataframe is None
                    and getattr(result, "dataframe_path", None)
                ):
                    try:
                        result.dataframe = self._consume_worker_dataframe(result)
                    except Exception as exc:
                        result = FactorExecutionResult(
                            factor_name=name,
                            success=False,
                            elapsed_sec=result.elapsed_sec,
                            error=f"{type(exc).__name__}: {exc}",
                            error_type="factor_worker_dataframe_load_failed",
                        )
                if result_handler is not None:
                    result_handler(name, result)
                else:
                    results[name] = result
                completed_names.add(name)
            if not scoped:
                state = running.pop(name, None)
                if state is not None:
                    state["process"].join(timeout=1)

    def _terminate_running_factors(self, running: dict[str, dict[str, Any]]) -> None:
        for state in list(running.values()):
            proc = state.get("process")
            if proc is None:
                continue
            try:
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=5)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=5)
            except (OSError, ValueError, AssertionError) as exc:
                logger.error(
                    "factor process cleanup failed: pid=%s error=%s",
                    getattr(proc, "pid", None),
                    exc,
                    exc_info=True,
                )
                continue

    def _terminate_factor_process(self, proc: multiprocessing.Process) -> None:
        try:
            import signal

            os.kill(int(proc.pid), signal.SIGKILL)
        except (OSError, ValueError, AssertionError) as kill_exc:
            try:
                proc.terminate()
            except (OSError, ValueError, AssertionError) as terminate_exc:
                logger.error(
                    "factor process termination failed: pid=%s kill_error=%s terminate_error=%s",
                    getattr(proc, "pid", None),
                    kill_exc,
                    terminate_exc,
                    exc_info=True,
                )

    def _resource_failure_result(
        self,
        factor_name: str,
        decision: ResourceGateDecision,
        *,
        elapsed_sec: float = 0.0,
    ) -> FactorExecutionResult:
        reason = decision.reason or RESOURCE_GATE_FAILED
        return FactorExecutionResult(
            factor_name=factor_name,
            success=False,
            elapsed_sec=round(elapsed_sec, 3),
            error=f"{RESOURCE_GATE_FAILED}: {reason}",
            error_type=RESOURCE_GATE_FAILED,
        )

    def _check_resource_gate(
        self,
        phase: str,
        *,
        swap_baseline_mb: float,
        task_id: str,
        batch_id: str | None = None,
        batch_index: int | None = None,
        extra_pids: Iterable[int] | None = None,
    ) -> ResourceGateDecision:
        snapshot = _resource_snapshot(extra_pids=extra_pids)
        limits = getattr(self, "_resource_limits", FactorResourceLimits())
        swap_growth_mb = max(0.0, snapshot.swap_mb - swap_baseline_mb)
        detail = {
            "phase": phase,
            "task_id": task_id,
            "batch_id": batch_id,
            "batch_index": batch_index,
            "rss_mb": snapshot.rss_mb,
            "uss_mb": snapshot.uss_mb,
            "swap_mb": snapshot.swap_mb,
            "swap_growth_mb": round(swap_growth_mb, 2),
            "available_mb": snapshot.available_mb,
            "pss_mb": snapshot.pss_mb,
            "process_count": snapshot.process_count,
            "rss_raw_mb": snapshot.rss_raw_mb,
            "limits": asdict(limits),
        }
        try:
            pressure = wsl_custom_compute.runtime_pressure(limits.swap_growth_hard_stop_mb, self._cache_root)
        except (OSError, KeyError, RuntimeError, ValueError) as exc:
            # A disappeared cgroup or invalid PSI must close admission without
            # discarding factors whose values and metrics are already durable.
            detail.update(reason="pressure_unavailable", error=f"{type(exc).__name__}: {exc}")
            self._emit("resource_gate_failed", **detail)
            return ResourceGateDecision(False, detail["reason"], detail)
        if pressure:
            detail["pressure"] = pressure
            detail["swap_accounting"] = "job_cgroup"
            detail["swap_growth_mb"] = pressure["swap_growth_bytes"] / 1024**2
            self._emit("pressure_sample", task_id=task_id, batch_id=batch_id, phase=phase, pressure=pressure)
        memory_for_gate_mb = snapshot.pss_mb or snapshot.uss_mb or snapshot.rss_mb
        reason: str | None = None
        if memory_for_gate_mb >= limits.hard_rss_mb:
            reason = "hard_rss_limit_exceeded"
        elif pressure and pressure["reason"]:
            reason = pressure["reason"]
        elif snapshot.available_mb is not None and snapshot.available_mb < limits.min_available_mb:
            reason = "available_memory_below_minimum"
        elif not pressure and swap_growth_mb >= limits.swap_growth_hard_stop_mb:
            reason = "swap_growth_hard_stop_exceeded"

        if reason:
            detail["reason"] = reason
            self._emit("resource_gate_failed", **detail)
            return ResourceGateDecision(False, reason, detail)

        if memory_for_gate_mb >= limits.soft_rss_mb:
            warning = dict(detail)
            warning["reason"] = "soft_rss_limit_exceeded"
            self._emit("resource_gate_warning", **warning)
        return ResourceGateDecision(True, None, detail)

    def _append_resource_failure_results(
        self,
        factors: list[dict[str, Any]],
        results: list[dict[str, Any]],
        decision: ResourceGateDecision,
    ) -> None:
        reason = decision.reason or RESOURCE_GATE_FAILED
        for item in factors:
            results.append({
                "name": str(item.get("factor_name") or "").strip() or "<missing>",
                "success": False,
                "error": f"{RESOURCE_GATE_FAILED}: {reason}",
                "error_type": RESOURCE_GATE_FAILED,
                "resource_gate": decision.detail,
            })

    def _resolve_qlib_bin_path(self, qlib_bin_path: str | None) -> Path | None:
        candidates = [qlib_bin_path, os.getenv("QLIB_BIN_PATH"), str(REPO_ROOT / "qlib_bin" / "qlib_bin_20260311")]
        for item in candidates:
            if not item:
                continue
            p = Path(win_to_wsl_path(str(item)) if os.name != "nt" else str(item))
            if p.exists():
                return p
        return None

    def _load_factor_ids(self) -> dict[str, int]:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT factor_name, id FROM aistock_factor_catalog")
                return {str(row[0]): int(row[1]) for row in cur.fetchall()}

    def _write_single_atomic(self, factor_name: str, df: pd.DataFrame) -> Path:
        path = (self._cache_root / "single") / f"{factor_name}.parquet"
        tmp = path.with_suffix(path.suffix + f".{uuid.uuid4().hex}.tmp")
        df.rename(columns={df.columns[0]: "value"}).to_parquet(tmp, engine="pyarrow", compression="snappy")
        tmp.replace(path)
        return path

    def _update_meta_atomic(
        self,
        factor_entries: dict[str, dict[str, Any]],
        *,
        data_start: str,
        data_end: str,
        factor_data_dir: str,
        qlib_bin_path: str | None,
        universe_meta: dict[str, Any],
        base_cache_manifest: dict[str, Any],
        task_id: str | None = None,
        promote_snapshot: bool = False,
    ) -> None:
        meta = self._load_meta()
        meta.setdefault("factors", {}).update(factor_entries)
        if promote_snapshot:
            meta.update({
                "schema_version": OFFICIAL_CACHE_SCHEMA_VERSION,
                "source_system": OFFICIAL_CACHE_SOURCE_SYSTEM,
                "as_of_date": data_end,
                "data_start": data_start,
                "data_end": data_end,
                "factor_data_dir": factor_data_dir,
                "qlib_bin_path": qlib_bin_path,
                "base_data_cache_policy": base_cache_manifest.get("base_data_cache_policy", "load_once_readonly"),
                "data_source_mode": "official_offline_backtest_factor_data",
                "data_freshness_profile": "qe_backtest_coverage",
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "window_train_start": data_start,
                "window_backtest_end": data_end,
                "base_data_manifest": base_cache_manifest,
                "moneyflow_unit_contract_version": MONEYFLOW_UNIT_CONTRACT_VERSION,
                "snapshot_status": "complete",
                "snapshot_task_id": task_id,
            })
            meta.update(universe_meta)
            meta.pop("pending_snapshot", None)
        else:
            meta["pending_snapshot"] = {
                "task_id": task_id,
                "target_start": data_start,
                "target_end": data_end,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "status": "in_progress",
            }
        tmp = self._meta_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
        tmp.replace(self._meta_path)

    def _load_meta(self) -> dict[str, Any]:
        if self._meta_path.exists():
            return json.loads(self._meta_path.read_text(encoding="utf-8"))
        return {"factors": {}}

    @staticmethod
    def _retry_factor_names(results: list[dict[str, Any]], db_result: dict[str, Any]) -> list[str]:
        names = [
            str(item.get("name") or "").strip()
            for item in results
            if not item.get("success") and str(item.get("name") or "").strip()
        ]
        names.extend(str(name).strip() for name in db_result.get("save_failures") or [] if str(name).strip())
        return list(dict.fromkeys(names))

    def _write_checkpoint_atomic(
        self,
        *,
        task_id: str,
        status: str,
        cfg: BatchComputeConfig,
        requested: list[str],
        eligible_names: list[str],
        results: list[dict[str, Any]],
        retry_factor_names: list[str],
        db_result: dict[str, Any],
        runtime_validation: dict[str, Any],
        snapshot_promotion: dict[str, Any],
        start_date: str,
        end_date: str,
    ) -> dict[str, Any]:
        checkpoint_dir = (self._cache_root / "checkpoints" if getattr(self, "_generation_dir", None)
                          else OFFICIAL_FACTOR_CACHE_CHECKPOINT_DIR)
        checkpoint_dir.mkdir(parents=True, exist_ok=True)
        checkpoint_path = checkpoint_dir / f"{task_id}.json"
        completed = [
            str(item.get("name") or "").strip()
            for item in results
            if item.get("success") and str(item.get("name") or "").strip() not in set(retry_factor_names)
        ]
        failed = [item for item in results if not item.get("success")]
        payload = {
            "schema_version": "official_factor_compute_checkpoint_v1",
            "task_id": task_id,
            "status": status,
            "parked": bool(getattr(self, "_monthly", None) and retry_factor_names
                           and runtime_validation.get("resource_failures")),
            "resumed_from_task_id": cfg.resumed_from_task_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "window_train_start": start_date,
            "window_backtest_end": end_date,
            "factor_data_dir": str(Path(cfg.factor_data_dir).expanduser()),
            "qlib_bin_path": cfg.qlib_bin_path,
            "include_disabled": cfg.include_disabled,
            "requested_factor_names": requested,
            "eligible_factor_names": eligible_names,
            "completed_factor_names": completed,
            "retry_factor_names": retry_factor_names,
            "failed_factors": failed,
            "db_result": db_result,
            "resource_failures": runtime_validation.get("resource_failures") or [],
            "resource_actions": runtime_validation.get("resource_actions") or [],
            "snapshot_promotion": snapshot_promotion,
        }
        tmp = checkpoint_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        tmp.replace(checkpoint_path)
        return {
            "path": str(checkpoint_path),
            "parked": payload["parked"],
            "status": status,
            "retry_factor_count": len(retry_factor_names),
            "resumed_from_task_id": cfg.resumed_from_task_id,
        }

    def _promote_snapshot_if_ready(
        self,
        *,
        overall_success: bool,
        cfg: BatchComputeConfig,
        eligible_names: list[str],
        start_date: str,
        end_date: str,
        universe_meta: dict[str, Any],
        base_cache_manifest: dict[str, Any],
        qlib_bin_path: Path | None,
    ) -> dict[str, Any]:
        if getattr(self, "_generation_dir", None) and not self._monthly:
            return {"status": "isolated_history"}
        if not overall_success:
            return {"status": "not_promoted", "reason": "task_not_successful"}
        all_eligible = self._eligibility_service.list_eligible_factors(
            factor_names=None,
            include_disabled=False,
            source_mode="official_offline",
        )
        if self._monthly:
            from .factor_compute_preflight import inspect_generation

            catalog = inspect_generation(self._monthly, root=self._cache_root, rows=all_eligible)
            if not self._load_meta().get("metric_contract"):
                raise ValueError("missing metric readback contract")
            if catalog["pending"] or not catalog["ready"]:
                return {"status": "not_promoted", "reason": "catalog_delta_pending",
                        "pending": catalog["pending"]}
            # The dispatch/attempt receipt covers the submitted subset. Consumers of a
            # promoted cache need the identity of the entire validated enabled catalog.
            if catalog["logical_roster"] and self._load_meta().get("logical_binding_digest"):
                from .factor_identity import batch_identity, verify_metric_contract

                published = batch_identity(self._monthly, catalog["logical_roster"])
                universe_meta = dict(universe_meta, logical_binding_digest=published["logical_binding_digest"],
                                     logical_roster=published["logical_roster"])
                verify_metric_contract(self._monthly, {**self._load_meta(), **universe_meta})
        if not all_eligible:
            return {"status": "not_promoted", "reason": "no_official_eligible_factors"}
        meta = self._load_meta()
        factors = meta.get("factors") if isinstance(meta.get("factors"), dict) else {}
        missing_cache: list[str] = []
        for row in all_eligible:
            name = str(row.get("factor_name") or "").strip()
            entry = factors.get(name) if name else None
            if (
                not isinstance(entry, dict)
                or entry.get("status") != "ok"
                or str(entry.get("window_train_start") or "") != start_date
                or str(entry.get("window_backtest_end") or entry.get("as_of_date") or "") != end_date
                or str(entry.get("code_hash") or "") != _code_hash(str(row.get("code_text") or ""))
                or not ((self._cache_root / "single") / f"{name}.parquet").exists()
            ):
                missing_cache.append(name)
        metric_counts: dict[str, int] = {}
        names = [str(row.get("factor_name") or "").strip() for row in all_eligible]
        if self._monthly:
            from .factor_compute_preflight import valid_metrics
            missing_metrics = [name for name in names
                               if not valid_metrics(self._cache_root, name, factors.get(name, {}), verify_file=True)]
        else:
            with get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT factor_name, COUNT(DISTINCT eval_window)
                        FROM aistock_factor_metrics
                        WHERE snapshot_date = %s
                          AND factor_name = ANY(%s)
                          AND calc_engine = %s
                        GROUP BY factor_name
                        """,
                        (end_date, names, CALC_ENGINE),
                    )
                    metric_counts = {str(name): int(count) for name, count in cur.fetchall()}
            missing_metrics = [name for name in names if metric_counts.get(name, 0) < 5]
        if missing_cache or missing_metrics:
            return {
                "status": "not_promoted",
                "reason": "global_snapshot_incomplete",
                "eligible_factor_count": len(names),
                "missing_cache_count": len(missing_cache),
                "missing_cache_sample": missing_cache[:20],
                "missing_metric_count": len(missing_metrics),
                "missing_metric_sample": missing_metrics[:20],
            }
        self._update_meta_atomic(
            {},
            data_start=start_date,
            data_end=end_date,
            factor_data_dir=str(Path(cfg.factor_data_dir).expanduser()),
            qlib_bin_path=str(qlib_bin_path) if qlib_bin_path else None,
            universe_meta=universe_meta,
            base_cache_manifest=base_cache_manifest,
            task_id=cfg.task_id,
            promote_snapshot=True,
        )
        return {
            "status": "promoted",
            "eligible_factor_count": len(names),
            "snapshot_date": end_date,
        }

    def _record_error_meta(self, factor_name: str, code_text: str | None, error: str) -> None:
        entry = {
            "status": "error",
            "computed_at": datetime.now(timezone.utc).isoformat(),
            "error": str(error)[:500],
            "code_source": "code_text",
            "source_hash_raw": _code_hash(str(code_text or "")),
            "code_hash": _code_hash(str(code_text or "")),
        }
        if getattr(self, "_monthly", None):
            entry.update(binding_digest=self._monthly["binding_digest"], factor_id=self._factor_keys[factor_name],
                         moneyflow_unit_contract_version=MONEYFLOW_UNIT_CONTRACT_VERSION)
        if self._active_meta_context:
            self._update_meta_atomic({factor_name: entry}, **self._active_meta_context)
            return
        meta = self._load_meta()
        meta.setdefault("factors", {})[factor_name] = entry
        tmp = self._meta_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
        tmp.replace(self._meta_path)

    def _create_worker_frame_dir(self, *, task_id: str | None, batch_id: str | None) -> Path | None:
        configured = os.getenv("AISTOCK_OFFICIAL_FACTOR_WORKER_TMP_DIR")
        try:
            root = Path(configured).expanduser() if configured else Path(tempfile.gettempdir()) / "aistock_official_factor_frames"
            root.mkdir(parents=True, exist_ok=True)
            prefix = _safe_worker_tmp_prefix(task_id=task_id, batch_id=batch_id)
            return Path(tempfile.mkdtemp(prefix=prefix, dir=root))
        except Exception as exc:  # noqa: BLE001 - fall back to Queue transfer rather than failing compute.
            self._emit(
                "worker_frame_dir_unavailable",
                task_id=task_id,
                batch_id=batch_id,
                error=f"{type(exc).__name__}: {exc}",
            )
            return None

    def _consume_worker_dataframe(self, exec_result: FactorExecutionResult) -> pd.DataFrame:
        frame_path_raw = getattr(exec_result, "dataframe_path", None)
        if not frame_path_raw:
            raise ValueError("worker result did not include dataframe_path")
        frame_path = Path(str(frame_path_raw))
        try:
            return pd.read_parquet(frame_path)
        finally:
            try:
                frame_path.unlink(missing_ok=True)
            except OSError:
                pass

    def _record_resource_deferred_meta(self, factor_name: str, code_text: str | None, error: str) -> None:
        """Resource gates are run-level deferrals, not factor correctness failures."""
        try:
            meta = self._load_meta()
            entry = (meta.get("factors") or {}).get(factor_name)
            previous_status = entry.get("status") if isinstance(entry, dict) else None
        except Exception:
            previous_status = None
        self._emit(
            "resource_deferred_meta_preserved",
            factor_name=factor_name,
            previous_status=previous_status,
            error=str(error)[:500],
            code_hash=_code_hash(str(code_text or "")),
        )

    def _clear_metric_reader_caches(self, *, task_id: str) -> None:
        try:
            from .qe_eval_v2_qlib_reader import clear_close_cache

            clear_close_cache()
            self._emit("metric_reader_cache_cleared", task_id=task_id, cache="close_prices")
        except Exception as exc:  # noqa: BLE001 - cache cleanup must not mask compute results.
            self._emit(
                "metric_reader_cache_clear_failed",
                task_id=task_id,
                cache="close_prices",
                error=f"{type(exc).__name__}: {exc}",
            )

    def _metric_writer(self):
        from .factor_official_evaluation_service import FactorOfficialEvaluationService

        if not hasattr(self, "_metric_writer_instance"):
            self._metric_writer_instance = FactorOfficialEvaluationService.__new__(FactorOfficialEvaluationService)
        return self._metric_writer_instance

    def _build_runtime_validation_report(
        self,
        *,
        cfg: BatchComputeConfig,
        task_id: str,
        requested: list[str],
        eligible_names: list[str],
        skipped: list[str],
        results: list[dict[str, Any]],
        success_count: int,
        fail_count: int,
        db_result: dict[str, Any],
        metrics_error: str | None,
        batch_count: int,
        memory_samples: list[dict[str, Any]],
        resource_failures: list[dict[str, Any]],
        resource_actions: list[dict[str, Any]],
        universe_meta: dict[str, Any],
        start_date: str,
        end_date: str,
    ) -> dict[str, Any]:
        """Build a portable evidence block for WSL smoke/batch/full gates."""

        mode = _resolve_validation_mode(cfg.validation_mode, requested, cfg.factor_names)
        expected_factor_count = cfg.expected_factor_count
        factor_failures = [item for item in results if not item.get("success")]
        failure_summary: dict[str, int] = {}
        for item in factor_failures:
            reason = str(item.get("error_type") or item.get("error") or "unknown")
            failure_summary[reason] = failure_summary.get(reason, 0) + 1

        checks = {
            "wsl_runtime_entered": True,
            "official_cache_only": self._cache_root.name == "factor_values",
            "code_text_source": True,
            "requested_count_classified": len(requested) == success_count + fail_count + len(skipped),
            "expected_factor_count_met": (
                True
                if expected_factor_count is None
                else len(eligible_names) == int(expected_factor_count)
            ),
            "cache_rows_written_for_successes": success_count > 0,
            "metrics_context_ok": metrics_error is None,
            "metrics_write_ok": not db_result.get("save_failures"),
            "batch_release_observed": any(item.get("event") == "batch_released" for item in memory_samples),
            "timeout_gate_available": cfg.timeout_per_factor > 0,
            "resource_gate_available": True,
            "resource_gate_ok": not resource_failures,
            "single_cache_released": all(
                int(item.get("single_cache_entries", 0) or 0) == 0
                for item in memory_samples
                if item.get("event") == "batch_released"
            ),
            "universe_metadata_present": bool(universe_meta.get("universe_key")) and bool(universe_meta.get("index_policy")),
            "window_declared": bool(start_date and end_date),
            "failures_classified": fail_count == 0 or bool(failure_summary),
        }
        gate_status = "passed" if all(checks.values()) and fail_count == 0 else "failed"
        effective_worker_values = sorted({
            int(item.get("effective_workers", 0) or 0)
            for item in memory_samples
            if item.get("event") == "batch_started"
        })
        requested_worker_values = sorted({
            int(item.get("requested_workers", 0) or 0)
            for item in memory_samples
            if item.get("event") == "batch_started"
        })

        return {
            "schema_version": "official_factor_runtime_validation_v1",
            "task_id": task_id,
            "mode": mode,
            "gate_status": gate_status,
            "cache_root": str(self._cache_root),
            "single_dir": str((self._cache_root / "single")),
            "cache_source": OFFICIAL_CACHE_SOURCE_SYSTEM,
            "code_source": "code_text",
            "data_start": start_date,
            "data_end": end_date,
            "requested_factor_count": len(requested),
            "eligible_factor_count": len(eligible_names),
            "expected_factor_count": expected_factor_count,
            "success_factor_count": success_count,
            "failed_factor_count": fail_count,
            "skipped_factor_count": len(skipped),
            "batch_count": batch_count,
            "timeout_per_factor_sec": cfg.timeout_per_factor,
            "optimization_profile": {
                "schema_version": "official_factor_performance_profile_v1",
                "requested_worker_values": requested_worker_values,
                "effective_worker_values": effective_worker_values,
                "max_effective_workers": max(effective_worker_values) if effective_worker_values else 0,
                "metric_precomputed": int(db_result.get("metric_precomputed") or 0),
                "metric_parent_computed": int(db_result.get("metric_parent_computed") or 0),
                "metric_precompute_failures": list(db_result.get("metric_precompute_failures") or [])[-12:],
                "metric_parent_compute_failures": list(db_result.get("metric_parent_compute_failures") or [])[-12:],
                "worker_metric_precompute_enabled": self._worker_metric_precompute_enabled(),
                "parent_metric_workers": _env_int("AISTOCK_OFFICIAL_FACTOR_METRIC_WORKERS", DEFAULT_METRIC_WORKERS),
                "worker_estimated_mb": _env_int(
                    "AISTOCK_OFFICIAL_FACTOR_ESTIMATED_WORKER_MB",
                    DEFAULT_FACTOR_WORKER_ESTIMATED_MB,
                ),
                "metric_worker_estimated_mb": _env_int(
                    "AISTOCK_OFFICIAL_FACTOR_METRIC_ESTIMATED_WORKER_MB",
                    DEFAULT_METRIC_WORKER_ESTIMATED_MB,
                ),
            },
            "resource_limits": asdict(getattr(self, "_resource_limits", FactorResourceLimits())),
            "resource_failures": resource_failures[-12:],
            "resource_actions": resource_actions[-24:],
            "checks": checks,
            "failure_summary": failure_summary,
            "failed_factors": [
                {
                    "name": item.get("name"),
                    "error_type": item.get("error_type") or "unknown",
                    "error": item.get("error"),
                }
                for item in factor_failures
            ],
            "memory_samples": memory_samples[-12:],
            "next_gates": {
                "correlation_full": "run_correlation_compute_wsl_against_same_official_cache",
                "qe_subwindow_cache_hit": "FactorValueLoader.validate_official_cache_window_hit",
            },
        }

    def _assert_official_cache_root(self) -> None:
        if self._cache_root.name != "factor_values":
            raise RuntimeError("official factor full compute must use the factor_values cache root")

    def _emit(self, event_type: str, **payload: Any) -> None:
        event = {"type": event_type, "ts": datetime.now(timezone.utc).isoformat(), **payload}
        running = getattr(self, "_running_factors", None)
        if running is not None and wsl_custom_compute.last_proof is not None:
            wsl_custom_compute.record_running(len(running))
            event["active_factor_names"] = sorted(running)
        progress_receipt = getattr(self, "_progress_receipt", None)
        if progress_receipt is not None:
            try:
                progress_receipt.observe(event)
            except Exception as exc:  # progress must not alter factor compute semantics
                logger.warning("official factor progress receipt write failed: %s", exc)
        emitter = getattr(self, "_event_emitter", None)
        if emitter is not None:
            emitter(event)


def _normalize_date(value: str) -> str:
    raw = str(value or "").strip()
    if len(raw) == 8 and raw.isdigit():
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
    return raw


def _chunks(items: list[dict[str, Any]], size: int) -> Iterable[list[dict[str, Any]]]:
    for idx in range(0, len(items), size):
        yield items[idx: idx + size]


def _resolve_validation_mode(
    requested_mode: str | None,
    requested: list[str],
    factor_names: list[str] | None,
) -> str:
    if requested_mode:
        return requested_mode
    if factor_names is None:
        return "full_enabled"
    if len(requested) <= 2:
        return "smoke_2"
    if len(requested) <= 16:
        return "batch_16"
    return "custom_subset"


def _code_hash(code_text: str) -> str:
    return hashlib.sha256(code_text.encode("utf-8")).hexdigest()[:16]


def _factor_process_worker(
    result_queue: multiprocessing.Queue,
    executor: OfflineCodeTextFactorExecutor,
    factor_name: str,
    code_text: str,
    metrics_ctx: Any | None = None,
    compute_single_factor_metrics: Any | None = None,
    eligible_index: pd.Index | pd.MultiIndex | None = None,
    worker_frame_dir: str | None = None,
) -> None:
    try:
        result = _compute_factor_with_optional_metrics(
            executor,
            factor_name,
            code_text,
            metrics_ctx,
            compute_single_factor_metrics,
            eligible_index,
        )
        _spill_worker_dataframe(result, factor_name, worker_frame_dir)
    except Exception as exc:
        result = FactorExecutionResult(
            factor_name=factor_name,
            success=False,
            error=f"{type(exc).__name__}: {exc}",
            error_type=type(exc).__name__,
        )
    try:
        result_queue.put((factor_name, result))
    except Exception:
        # The parent process will classify a missing queue result as no-result.
        pass


def _compute_factor_with_optional_metrics(
    executor: OfflineCodeTextFactorExecutor,
    factor_name: str,
    code_text: str,
    metrics_ctx: Any | None = None,
    compute_single_factor_metrics: Any | None = None,
    eligible_index: pd.Index | pd.MultiIndex | None = None,
) -> FactorExecutionResult:
    result = executor.compute_factor(factor_name, code_text)
    if not result.success or result.dataframe is None:
        return result
    if metrics_ctx is None or compute_single_factor_metrics is None:
        return result
    try:
        metric_t0 = time.time()
        df = result.dataframe
        if eligible_index is not None and not df.index.identical(eligible_index):
            df = df.reindex(eligible_index)
        metric_df = df.rename(columns={df.columns[0]: factor_name})
        metric_result = compute_single_factor_metrics(factor_name, metric_df, metrics_ctx)
        setattr(result, "official_metric_result", metric_result)
        setattr(result, "official_metric_elapsed_sec", round(time.time() - metric_t0, 3))
    except Exception as exc:  # noqa: BLE001 - parent records an explicit fallback event.
        setattr(result, "official_metric_error", f"{type(exc).__name__}: {exc}")
    return result


def _spill_worker_dataframe(
    result: FactorExecutionResult,
    factor_name: str,
    worker_frame_dir: str | None,
) -> None:
    if worker_frame_dir is None or not result.success or result.dataframe is None:
        return
    try:
        frame_dir = Path(worker_frame_dir)
        frame_dir.mkdir(parents=True, exist_ok=True)
        path = frame_dir / f"{_safe_filename_part(factor_name)}.{uuid.uuid4().hex}.parquet"
        result.dataframe.to_parquet(path, engine="pyarrow", compression="snappy")
        setattr(result, "dataframe_path", str(path))
        setattr(result, "dataframe_rows", int(len(result.dataframe)))
        result.dataframe = None
    except Exception as exc:  # noqa: BLE001 - parent can still receive the in-memory result.
        setattr(result, "worker_dataframe_spill_error", f"{type(exc).__name__}: {exc}")


def _safe_worker_tmp_prefix(*, task_id: str | None, batch_id: str | None) -> str:
    raw = "_".join(str(part) for part in (task_id, batch_id) if part) or "official_factor"
    return f"{_safe_filename_part(raw)[:80]}_"


def _safe_filename_part(value: str) -> str:
    safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in str(value))
    return safe.strip("._-") or "factor"


def _resource_snapshot(extra_pids: Iterable[int] | None = None, *, fast: bool = False) -> ResourceSnapshot:
    pids = [os.getpid(), *[int(pid) for pid in (extra_pids or []) if int(pid) > 0]]
    total_rss = 0.0
    total_uss = 0.0
    total_swap = 0.0
    total_pss = 0.0
    pss_count = 0
    uss_count = 0
    process_count = 0
    for pid in dict.fromkeys(pids):
        snap = _process_memory_snapshot(pid, fast=fast)
        if snap is None:
            continue
        process_count += 1
        total_rss += snap.rss_mb
        total_swap += snap.swap_mb
        if snap.uss_mb is not None:
            uss_count += 1
            total_uss += snap.uss_mb
        if snap.pss_mb is not None:
            pss_count += 1
            total_pss += snap.pss_mb
    # A partial sum would omit whole processes from the hard stop.
    saw_pss = pss_count == process_count and process_count > 0
    saw_uss = uss_count == process_count and process_count > 0
    available_mb = _available_memory_mb()
    return ResourceSnapshot(
        rss_mb=round(total_pss if saw_pss else total_rss, 2),
        uss_mb=round(total_uss, 2) if saw_uss else None,
        swap_mb=round(total_swap, 2),
        available_mb=available_mb,
        pss_mb=round(total_pss, 2) if saw_pss else None,
        process_count=max(1, process_count),
        rss_raw_mb=round(total_rss, 2),
    )


def _process_memory_snapshot(pid: int, *, fast: bool = False) -> ResourceSnapshot | None:
    try:
        import psutil

        proc = psutil.Process(pid)
        rss_mb = proc.memory_info().rss / 1024 / 1024
        full = None
        if not fast:
            try:
                full = proc.memory_full_info()
            except Exception:
                full = None
        uss_mb = getattr(full, "uss", None)
        swap_mb = getattr(full, "swap", None)
        if wsl_custom_compute.official_scope():
            # VmSwap counts shared entries in each fork. Keep it as diagnostic
            # fallback only. The job gate uses the single cgroup charge.
            swap_pss = _proc_smaps_rollup_mb(pid, "SwapPss")
            if swap_pss is not None:
                swap_mb = swap_pss * 1024**2
        pss_mb = getattr(full, "pss", None)
        return ResourceSnapshot(
            rss_mb=round(rss_mb, 2),
            uss_mb=round(uss_mb / 1024 / 1024, 2) if uss_mb is not None else None,
            swap_mb=round(swap_mb / 1024 / 1024, 2) if swap_mb is not None else _proc_status_mb(pid, "VmSwap"),
            available_mb=None,
            pss_mb=round(pss_mb / 1024 / 1024, 2) if pss_mb is not None else None,
            process_count=1,
            rss_raw_mb=round(rss_mb, 2),
        )
    except Exception:
        if pid != os.getpid() and not Path(f"/proc/{pid}/status").exists():
            return None
        rss_mb = _proc_status_mb(pid, "VmRSS")
        if rss_mb <= 0 and pid != os.getpid():
            return None
        return ResourceSnapshot(
            rss_mb=rss_mb,
            uss_mb=None,
            swap_mb=_proc_status_mb(pid, "VmSwap"),
            available_mb=None,
            pss_mb=_proc_smaps_rollup_mb(pid, "Pss"),
            process_count=1,
            rss_raw_mb=rss_mb,
        )


def _proc_status_mb(pid: int, field: str) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.startswith(f"{field}:"):
                continue
            parts = line.split()
            if len(parts) >= 2:
                return round(float(parts[1]) / 1024, 2)
    except (OSError, ValueError) as exc:
        logger.warning(
            "process status memory readback unavailable: pid=%s field=%s error=%s",
            pid,
            field,
            exc,
        )
        return 0.0
    logger.warning("process status memory field missing: pid=%s field=%s", pid, field)
    return 0.0


def _proc_smaps_rollup_mb(pid: int, field: str) -> float | None:
    try:
        for line in Path(f"/proc/{pid}/smaps_rollup").read_text(encoding="utf-8", errors="ignore").splitlines():
            if not line.startswith(f"{field}:"):
                continue
            parts = line.split()
            if len(parts) >= 2:
                return round(float(parts[1]) / 1024, 2)
    except (OSError, ValueError) as exc:
        logger.warning(
            "process smaps memory readback unavailable: pid=%s field=%s error=%s",
            pid,
            field,
            exc,
        )
        return None
    logger.warning("process smaps memory field missing: pid=%s field=%s", pid, field)
    return None


def _available_memory_mb() -> float | None:
    try:
        import psutil

        return round(psutil.virtual_memory().available / 1024 / 1024, 2)
    except (ImportError, OSError) as exc:
        logger.warning("psutil available-memory readback unavailable: error=%s", exc)
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("MemAvailable:"):
                return round(float(line.split()[1]) / 1024, 2)
    except (OSError, ValueError) as exc:
        logger.warning("procfs available-memory readback unavailable: error=%s", exc)
        return None
    logger.warning("procfs MemAvailable field missing")
    return None


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return int(default)
    try:
        return int(str(raw).strip())
    except ValueError:
        return int(default)


def _rss_mb() -> float:
    try:
        import psutil

        return round(psutil.Process(os.getpid()).memory_info().rss / 1024 / 1024, 2)
    except Exception:
        try:
            import resource

            return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2)
        except Exception:
            return 0.0
