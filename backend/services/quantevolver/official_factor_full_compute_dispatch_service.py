"""Dispatch-only control plane for official full factor compute."""
from __future__ import annotations

import asyncio
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

from ..canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY
from ..dataset_release.active_task_binding import (
    freeze_explicit_dataset_task_binding,
    frozen_dataset_environment,
)
from ..dispatch_service import DispatchService
from .factor_universe_mask_service import OFFICIAL_FACTOR_UNIVERSE_KEY
from .official_factor_batch_compute_service import OFFICIAL_FACTOR_WINDOW_START

_DEFAULT_DISPATCH_NODE_ID = os.getenv("AISTOCK_DEFAULT_GPU_NODE_ID", "wsl2-5080")


class OfficialFactorFullComputeDispatchService:
    """Submit official factor full-compute jobs to WSL/compute nodes only."""

    def __init__(self, dispatch_service: DispatchService | None = None) -> None:
        self._dispatch_service = dispatch_service or DispatchService()

    def submit(
        self,
        *,
        factor_names: Optional[List[str]],
        factor_data_dir: str | None,
        start_date: str | None = None,
        end_date: str | None = None,
        include_disabled: bool = False,
        batch_size: int = 16,
        workers: int = 1,
        timeout_per_factor: int = 1800,
        force: bool = False,
        qlib_bin_path: str | None = None,
        universe_key: str = OFFICIAL_FACTOR_UNIVERSE_KEY,
        node_id: str | None = None,
        task_id: str | None = None,
        resumed_from_task_id: str | None = None,
        dataset_profile_path: str | None = None,
        expected_profile_sha256: str | None = None,
        resume_payload: dict | None = None,
        binding_digest: str | None = None,
        release_id: str | None = None,
    ) -> Dict[str, Any]:
        effective_node_id = node_id or _DEFAULT_DISPATCH_NODE_ID
        monthly = {}
        frozen_binding = None
        if resumed_from_task_id and not dataset_profile_path:
            from .monthly_factor_plan import verify_worker, preview

            verify_worker(resume_payload)
            plan = resume_payload["monthly_binding"]
            frozen_binding = plan["dataset_binding"]
            pinned = frozen_binding.get("node_id")
            if pinned and node_id and node_id != pinned:
                raise ValueError("retry node differs from frozen task")
            effective_node_id = pinned or effective_node_id
            if not factor_names or not set(factor_names) <= set(resume_payload["factor_names"]):
                raise ValueError("retry subset differs from frozen task")
            monthly = dict(**preview(plan), monthly_binding=plan, definitions=resume_payload["definitions"])
            from .factor_identity import BINDING_FIELDS
            for key in ("catalog_digest", "cache_generation", *BINDING_FIELDS):
                if key in resume_payload:
                    monthly[key] = resume_payload[key]
            universe_key = plan["universe_key"]
        elif not dataset_profile_path:
            from .factor_compute_preflight import batch_inputs

            monthly = batch_inputs(dict(node_id=node_id, factor_names=factor_names, force=force,
                                        binding_digest=binding_digest, release_id=release_id,
                                        start_date=start_date, end_date=end_date,
                                        factor_data_dir=factor_data_dir or None, qlib_bin_path=qlib_bin_path or None,
                                        universe_key=None if universe_key == OFFICIAL_FACTOR_UNIVERSE_KEY else universe_key))
            frozen_binding = monthly["monthly_binding"]["dataset_binding"]
            effective_node_id = frozen_binding.get("node_id") or effective_node_id
            factor_names = monthly["factor_names"]
            from .factor_compute_preflight import active_compute

            if not factor_names:
                return {"ok": True, "status": "already_current", "payload": monthly}
            existing = active_compute(monthly["monthly_binding"], monthly)
            if existing:
                return {"ok": False, **existing, "payload": monthly, "pending": factor_names}
            start_date, end_date = monthly["start_date"], monthly["backtest_end"]
            factor_data_dir, qlib_bin_path = monthly["factor_data_dir"], monthly["qlib_bin_path"]
            universe_key = monthly["universe_key"]
        else:
            start_date = start_date or OFFICIAL_FACTOR_WINDOW_START
        if dataset_profile_path:
            universe_key = CANONICAL_PIT_UNIVERSE_KEY
            frozen_binding = freeze_explicit_dataset_task_binding(
                profile_path=dataset_profile_path,
                consumer_id="factor_research",
                node_id=effective_node_id,
            )
            if (
                expected_profile_sha256
                and frozen_binding["profile_sha256"] != expected_profile_sha256
            ):
                raise ValueError("explicit dataset profile SHA256 differs from the expected identity")
            if end_date != frozen_binding["cutoff"]:
                raise ValueError(
                    "official factor full compute end_date must equal the explicit profile cutoff"
                )
            dataset_env = frozen_dataset_environment(frozen_binding)
            expected_factor_dir = dataset_env["RDAGENT_FACTOR_DATA_WSL"]
            expected_qlib_path = dataset_env["QE_QLIB_DATA_PATH"]
            if factor_data_dir and factor_data_dir != expected_factor_dir:
                raise ValueError("factor_data_dir differs from the explicit dataset profile")
            if qlib_bin_path and qlib_bin_path != expected_qlib_path:
                raise ValueError("qlib_bin_path differs from the explicit dataset profile")
            factor_data_dir = expected_factor_dir
            qlib_bin_path = expected_qlib_path
        if not factor_data_dir:
            raise ValueError("factor_data_dir is required for official_factor_full_compute")
        payload = {
            **monthly,
            "task_id": task_id,
            "factor_names": factor_names or [],
            "factor_data_dir": factor_data_dir,
            "start_date": start_date,
            "end_date": end_date,
            "window_train_start": start_date,
            "window_backtest_end": end_date,
            "include_disabled": include_disabled,
            "batch_size": batch_size,
            "workers": workers,
            "timeout_per_factor": timeout_per_factor,
            "force": force,
            "resumed_from_task_id": resumed_from_task_id,
            "qlib_bin_path": qlib_bin_path,
            "universe_key": universe_key,
            "cache_source": "official_offline_backtest_factor_data",
            "code_source": "code_text",
            "dataset_profile_path": dataset_profile_path,
            "dataset_profile_sha256": (
                frozen_binding.get("profile_sha256") if frozen_binding else None
            ),
        }
        if resumed_from_task_id and payload.get("logical_roster") and not payload.get("source_cache"):
            from .factor_compute_preflight import attempt_path
            from .factor_identity import indexed_retry

            worker = resume_payload["task_id"]
            # No index is allowed only after dispatch proves the empty-attempt chain.
            if attempt_path(plan, worker).is_file():
                payload["resume_proof"] = indexed_retry(payload, worker)
        dispatch_request = {
            "task_id": task_id,
            "task_name": f"official_factor_full_compute_{end_date}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            "task_type": "official_factor_full_compute",
            "node_id": effective_node_id,
            "payload": payload,
            "all_duration": "72:00:00",
        }
        if frozen_binding is not None:
            dispatch_request["dataset_binding"] = frozen_binding
        if dataset_profile_path:
            dispatch_request["_verified_profile"] = (dataset_profile_path, frozen_binding)
        created = asyncio.run(self._dispatch_service.create_and_submit_task(dispatch_request))
        return {
            "ok": created.get("status") != "failed",
            "status": created.get("status", "queued"),
            "task_id": created.get("task_id"),
            "dispatch_task_id": created.get("task_id"),
            "remote_task_id": created.get("remote_task_id"),
            "node_id": effective_node_id,
            "payload": payload,
            "cache_source": "official_offline_backtest_factor_data",
            "cache_root": "rdagent_assets/factor_values",
        }
