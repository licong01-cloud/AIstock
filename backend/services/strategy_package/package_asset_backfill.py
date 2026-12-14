"""Backfill package-owned runtime assets for existing StrategyPackages."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import tempfile
from copy import deepcopy
from dataclasses import dataclass, field, replace
from numbers import Integral
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from backend.services.trading_core.errors import (
    DataUnavailableError,
    InvalidStateTransitionError,
    StrategyPackageValidationError,
    TradingCoreError,
)

from .manifest import freeze_manifest
from .frozen_runtime_self_check import (
    FrozenRuntimeSelfCheckResult,
    FrozenRuntimeSelfCheckService,
    attach_runtime_asset_admission,
    runtime_asset_admission_status,
)
from .live_inference import _single_model_asset_for_runtime, win_to_wsl_path
from .models import AlphaMode, FactorAsset, ModelAsset, StrategyPackageComponentRecord, StrategyPackageManifest
from .package_asset import StrategyPackageAssetRecord, StrategyPackageAssetType
from .package_asset_freeze import (
    PackageAssetFreezeResult,
    PackageAssetFreezeService,
    manifest_has_frozen_runtime_assets,
    pickled_model_code_references_from_params_bytes,
)
from .repository import StrategyPackageRecord, StrategyPackageRepository, manifest_asset_keys, manifest_asset_ledger_covers
from .runtime_schema import load_conf_yaml_bytes


STATUS_SKIPPED_ALREADY_FROZEN = "skipped_already_frozen"
STATUS_PLANNED_FREEZE = "planned_freeze"
STATUS_APPLIED = "applied"
STATUS_UNRECOVERABLE = "unrecoverable"

REASON_MANIFEST_DRIFT = "strategy_package_manifest_hash_drift"
REASON_COMPONENTS_MISSING = "strategy_package_asset_backfill_components_missing"
REASON_CHILD_UNRECOVERABLE = "strategy_package_asset_backfill_child_unrecoverable"
REASON_COMPONENT_LOOKUP_FAILED = "strategy_package_asset_backfill_component_lookup_failed"
REASON_COMPONENT_CYCLE = "strategy_package_asset_backfill_component_cycle"
REASON_PARENT_EVIDENCE_MISSING = "strategy_package_asset_backfill_parent_evidence_missing"
REASON_CHILD_FACTOR_CONFLICT = "strategy_package_asset_backfill_child_factor_conflict"
REASON_CHILD_MODEL_CONFLICT = "strategy_package_asset_backfill_child_model_conflict"
REASON_UNEXPECTED = "strategy_package_asset_backfill_unexpected_error"


@dataclass(frozen=True)
class PackageAssetBackfillItem:
    package_id: str
    package_name: str | None
    alpha_mode: str | None
    old_manifest_sha256: str | None
    status: str
    reason_code: str | None = None
    context: dict[str, Any] = field(default_factory=dict)
    new_manifest_sha256: str | None = None
    asset_count: int = 0
    frozen_manifest: StrategyPackageManifest | None = field(default=None, repr=False)
    assets: list[StrategyPackageAssetRecord] = field(default_factory=list, repr=False)

    def to_report(self) -> dict[str, Any]:
        payload = {
            "package_id": self.package_id,
            "package_name": self.package_name,
            "alpha_mode": self.alpha_mode,
            "old_manifest_sha256": self.old_manifest_sha256,
            "new_manifest_sha256": self.new_manifest_sha256,
            "status": self.status,
            "asset_count": self.asset_count,
        }
        if self.reason_code:
            payload["reason_code"] = self.reason_code
        if self.context:
            payload["context"] = self.context
        return payload


@dataclass(frozen=True)
class PackageAssetBackfillPlan:
    items: list[PackageAssetBackfillItem]
    mode: str = "dry_run"

    def to_report(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for item in self.items:
            counts[item.status] = counts.get(item.status, 0) + 1
        total_assets = sum(item.asset_count for item in self.items if item.status in {STATUS_PLANNED_FREEZE, STATUS_APPLIED})
        failures = [item.to_report() for item in self.items if item.status == STATUS_UNRECOVERABLE]
        resolvable = len([item for item in self.items if item.status != STATUS_UNRECOVERABLE])
        return {
            "mode": self.mode,
            "total_scanned": len(self.items),
            "counts": counts,
            "asset_count": total_assets,
            "source_resolution": {
                "resolved_count": resolvable,
                "unrecoverable_count": len(failures),
                "resolution_rate": (resolvable / len(self.items)) if self.items else 1.0,
            },
            "items": [item.to_report() for item in self.items],
            "unrecoverable": failures,
        }


class PackageAssetBackfillService:
    """Plan and apply frozen-runtime-asset backfills without silent skips."""

    def __init__(
        self,
        *,
        repository: StrategyPackageRepository | Any | None = None,
        asset_freezer: PackageAssetFreezeService | None = None,
        frozen_runtime_self_check: FrozenRuntimeSelfCheckService | Any | None = None,
    ) -> None:
        self.repository = repository or StrategyPackageRepository()
        self.asset_freezer = asset_freezer or PackageAssetFreezeService()
        self.frozen_runtime_self_check = (
            frozen_runtime_self_check
            or getattr(self.asset_freezer, "frozen_runtime_self_check", None)
            or FrozenRuntimeSelfCheckService(asset_store=getattr(self.asset_freezer, "asset_store", None))
        )

    def build_plan(
        self,
        *,
        limit: int = 500,
        package_ids: Iterable[str] | None = None,
        package_id_prefix: str | None = None,
    ) -> PackageAssetBackfillPlan:
        if limit <= 0:
            raise StrategyPackageValidationError(
                "limit must be positive",
                context={"reason_code": "strategy_package_asset_backfill_limit_invalid", "limit": limit},
            )
        requested_ids = {str(item).strip() for item in package_ids or [] if str(item).strip()}
        prefix = str(package_id_prefix or "").strip() or None
        ordered: list[PackageAssetBackfillItem] = []
        memo: dict[str, PackageAssetBackfillItem] = {}

        for drift in self._manifest_drift_items(limit=limit):
            if requested_ids and drift.package_id not in requested_ids:
                continue
            if prefix and not drift.package_id.startswith(prefix):
                continue
            memo[drift.package_id] = drift
            ordered.append(drift)

        if requested_ids:
            for package_id in sorted(requested_ids):
                if package_id in memo:
                    continue
                if prefix and not package_id.startswith(prefix):
                    continue
                try:
                    record = self.repository.get(package_id)
                except Exception as exc:  # noqa: BLE001 - requested ids must produce explicit item-level context.
                    reason_code = (
                        "strategy_package_asset_backfill_requested_package_missing"
                        if isinstance(exc, DataUnavailableError)
                        else _reason_code(exc, default="strategy_package_asset_backfill_requested_package_failed")
                    )
                    item = PackageAssetBackfillItem(
                        package_id=package_id,
                        package_name=None,
                        alpha_mode=None,
                        old_manifest_sha256=None,
                        status=STATUS_UNRECOVERABLE,
                        reason_code=reason_code,
                        context=_error_context(exc, package_id=package_id),
                    )
                    memo[package_id] = item
                    ordered.append(item)
                    continue
                self._plan_record(record, memo=memo, ordered=ordered, stack=())
            return PackageAssetBackfillPlan(items=ordered, mode="dry_run")

        records = self._records_to_scan(limit=limit)
        for record in records:
            if record.package_id in memo:
                continue
            if prefix and not record.package_id.startswith(prefix):
                continue
            self._plan_record(record, memo=memo, ordered=ordered, stack=())
        return PackageAssetBackfillPlan(items=ordered, mode="dry_run")

    def apply_plan(
        self,
        plan: PackageAssetBackfillPlan,
        *,
        operator: str,
    ) -> PackageAssetBackfillPlan:
        applied_items: list[PackageAssetBackfillItem] = []
        blocked_after_failure = False
        for item in plan.items:
            if item.status != STATUS_PLANNED_FREEZE:
                applied_items.append(item)
                continue
            if blocked_after_failure:
                applied_items.append(
                    replace(
                        item,
                        status=STATUS_UNRECOVERABLE,
                        reason_code="strategy_package_asset_backfill_apply_blocked_after_failure",
                        context={
                            "package_id": item.package_id,
                            "message": "apply stopped after an earlier package failed; rerun from a fresh dry-run plan",
                        },
                    )
                )
                continue
            if item.frozen_manifest is None or not item.assets:
                applied_items.append(
                    replace(
                        item,
                        status=STATUS_UNRECOVERABLE,
                        reason_code="strategy_package_asset_backfill_plan_incomplete",
                        context={"package_id": item.package_id, "asset_count": len(item.assets)},
                    )
                )
                blocked_after_failure = True
                continue
            try:
                updated = self.repository.backfill_frozen_manifest_assets(
                    item.package_id,
                    frozen_manifest=item.frozen_manifest,
                    assets=item.assets,
                    operator=operator,
                    expected_old_manifest_sha256=str(item.old_manifest_sha256 or ""),
                )
            except Exception as exc:  # noqa: BLE001 - per-item failures must be reported, not swallowed.
                applied_items.append(
                    replace(
                        item,
                        status=STATUS_UNRECOVERABLE,
                        reason_code=_reason_code(exc, default="strategy_package_asset_backfill_apply_failed"),
                        context=_error_context(exc, package_id=item.package_id),
                    )
                )
                blocked_after_failure = True
                continue
            applied_items.append(
                replace(
                    item,
                    status=STATUS_APPLIED,
                    new_manifest_sha256=updated.manifest_sha256,
                    reason_code=None,
                    context={"operator": operator, "asset_count": item.asset_count},
                    frozen_manifest=updated.current_manifest(),
                )
            )
        return PackageAssetBackfillPlan(items=applied_items, mode="apply")

    def _records_to_scan(
        self,
        *,
        limit: int,
    ) -> list[StrategyPackageRecord]:
        return list(self.repository.list(limit=limit))

    def _manifest_drift_items(self, *, limit: int) -> list[PackageAssetBackfillItem]:
        if not hasattr(self.repository, "validate_manifest_integrity"):
            return []
        try:
            report = self.repository.validate_manifest_integrity(limit=limit)
        except Exception:
            raise
        items: list[PackageAssetBackfillItem] = []
        for drift in report.get("drifted") or []:
            package_id = str(drift.get("package_id") or "").strip()
            if not package_id:
                continue
            items.append(
                PackageAssetBackfillItem(
                    package_id=package_id,
                    package_name=drift.get("package_name"),
                    alpha_mode=None,
                    old_manifest_sha256=drift.get("stored_sha256"),
                    new_manifest_sha256=drift.get("computed_sha256"),
                    status=STATUS_UNRECOVERABLE,
                    reason_code=REASON_MANIFEST_DRIFT,
                    context={"drift": _jsonable(drift)},
                )
            )
        return items

    def _plan_record(
        self,
        record: StrategyPackageRecord,
        *,
        memo: dict[str, PackageAssetBackfillItem],
        ordered: list[PackageAssetBackfillItem],
        stack: tuple[str, ...],
    ) -> PackageAssetBackfillItem:
        if record.package_id in memo:
            return memo[record.package_id]
        if record.package_id in stack:
            item = self._unrecoverable_item(
                record,
                reason_code=REASON_COMPONENT_CYCLE,
                context={"component_stack": [*stack, record.package_id]},
            )
            memo[record.package_id] = item
            ordered.append(item)
            return item

        item = self._plan_record_uncached(record, memo=memo, ordered=ordered, stack=stack)
        memo[record.package_id] = item
        ordered.append(item)
        return item

    def _plan_record_uncached(
        self,
        record: StrategyPackageRecord,
        *,
        memo: dict[str, PackageAssetBackfillItem],
        ordered: list[PackageAssetBackfillItem],
        stack: tuple[str, ...],
    ) -> PackageAssetBackfillItem:
        manifest = record.current_manifest()
        if record.alpha_mode == AlphaMode.MULTI_ALPHA and _has_multi_alpha_evidence(manifest):
            try:
                components = list(self.repository.list_components(record.package_id))
            except Exception as exc:
                return self._unrecoverable_item(
                    record,
                    reason_code=_reason_code(exc, default=REASON_COMPONENT_LOOKUP_FAILED),
                    context=_error_context(exc, package_id=record.package_id),
                )
            if components:
                return self._plan_multi_alpha_parent(
                    record,
                    components=components,
                    memo=memo,
                    ordered=ordered,
                    stack=stack,
                )
            if not manifest_has_frozen_runtime_assets(manifest):
                return self._unrecoverable_item(
                    record,
                    reason_code=REASON_COMPONENTS_MISSING,
                    context={
                        "package_id": record.package_id,
                        "alpha_mode": record.alpha_mode.value,
                        "message": "multi-alpha parent has no component edges to derive frozen child assets",
                    },
                )
        return self._plan_freeze(record, desired_manifest=manifest)

    def _plan_multi_alpha_parent(
        self,
        record: StrategyPackageRecord,
        *,
        components: Sequence[StrategyPackageComponentRecord],
        memo: dict[str, PackageAssetBackfillItem],
        ordered: list[PackageAssetBackfillItem],
        stack: tuple[str, ...],
    ) -> PackageAssetBackfillItem:
        child_manifests: dict[str, StrategyPackageManifest] = {}
        child_failures: list[dict[str, Any]] = []
        for component in components:
            try:
                child = self.repository.get(component.child_package_id)
            except Exception as exc:
                child_failures.append(
                    {
                        "child_package_id": component.child_package_id,
                        "reason_code": _reason_code(exc, default="strategy_package_asset_backfill_child_missing"),
                        "context": _error_context(exc, package_id=component.child_package_id),
                    }
                )
                continue
            child_item = self._plan_record(child, memo=memo, ordered=ordered, stack=(*stack, record.package_id))
            if child_item.status == STATUS_UNRECOVERABLE or child_item.frozen_manifest is None:
                child_failures.append(
                    {
                        "child_package_id": child.package_id,
                        "reason_code": child_item.reason_code,
                        "context": child_item.context,
                    }
                )
                continue
            child_manifests[child.package_id] = child_item.frozen_manifest
        if child_failures:
            return self._unrecoverable_item(
                record,
                reason_code=REASON_CHILD_UNRECOVERABLE,
                context={"child_failures": child_failures},
            )

        try:
            desired = self._desired_parent_manifest(record.current_manifest(), components, child_manifests)
        except Exception as exc:
            return self._unrecoverable_item(
                record,
                reason_code=_reason_code(exc, default=REASON_PARENT_EVIDENCE_MISSING),
                context=_error_context(exc, package_id=record.package_id),
            )
        return self._plan_freeze(record, desired_manifest=desired)

    def _desired_parent_manifest(
        self,
        manifest: StrategyPackageManifest,
        components: Sequence[StrategyPackageComponentRecord],
        child_manifests: Mapping[str, StrategyPackageManifest],
    ) -> StrategyPackageManifest:
        ordered_children = [child_manifests[component.child_package_id] for component in components]
        child_sha_by_id = {
            component.child_package_id: child_manifests[component.child_package_id].manifest_sha256
            for component in components
        }
        source_evidence = _patch_multi_alpha_child_shas(
            manifest,
            child_sha_by_id=child_sha_by_id,
            component_child_ids=[component.child_package_id for component in components],
        )
        return manifest.model_copy(
            update={
                "factor_set": _merge_factor_assets(ordered_children, parent_package_id=manifest.package_id),
                "model_asset": _merge_model_assets(ordered_children, parent_package_id=manifest.package_id),
                "source_evidence": source_evidence,
                "manifest_sha256": None,
            }
        )

    def _plan_freeze(
        self,
        record: StrategyPackageRecord,
        *,
        desired_manifest: StrategyPackageManifest,
    ) -> PackageAssetBackfillItem:
        desired = desired_manifest.model_copy(update={"manifest_sha256": None, "package_status": record.package_status})
        try:
            evidence = (desired.source_evidence or {}).get("multi_alpha") or {}
            multi_seed = any(len(leg.get("seed_run_ids") or []) > 1 for leg in evidence.get("legs", []) if isinstance(leg, Mapping))
            if desired.alpha_mode == AlphaMode.MULTI_ALPHA and multi_seed and manifest_has_frozen_runtime_assets(desired):
                from .multi_alpha_live import _multi_alpha_evidence, _parent_leg_runtime_slices

                _parent_leg_runtime_slices(desired, evidence=_multi_alpha_evidence(desired), package_id=record.package_id)
            frozen_candidate = freeze_manifest(desired)
            admission_passed, _admission_context = runtime_asset_admission_status(frozen_candidate)
            reusable_assets = None
            if (
                manifest_has_frozen_runtime_assets(frozen_candidate)
                and frozen_candidate.manifest_sha256 == record.manifest_sha256
            ):
                rows = self.repository.list_package_assets(record.package_id)
                if manifest_asset_ledger_covers(frozen_candidate, rows) and not self._manifest_missing_pickled_model_code_assets(frozen_candidate):
                    required = manifest_asset_keys(frozen_candidate)
                    reusable_assets = [row for row in rows if (row.asset_type, row.asset_ref, row.asset_sha256) in required]
            if reusable_assets and admission_passed:
                return PackageAssetBackfillItem(
                    package_id=record.package_id,
                    package_name=record.package_name,
                    alpha_mode=record.alpha_mode.value,
                    old_manifest_sha256=record.manifest_sha256,
                    new_manifest_sha256=record.manifest_sha256,
                    status=STATUS_SKIPPED_ALREADY_FROZEN,
                    asset_count=len(_manifest_asset_keys(frozen_candidate)),
                    frozen_manifest=frozen_candidate,
                )
            legacy_single = (
                bool(reusable_assets) and frozen_candidate.alpha_mode == AlphaMode.SINGLE_ALPHA
                and "runtime_asset_admission" not in frozen_candidate.source_evidence
            )
            if legacy_single:
                frozen_assets = self._legacy_single_assets(frozen_candidate, reusable_assets)
            else:
                frozen_assets = self.asset_freezer.freeze_manifest_assets(desired)
            self_check_result = self.frozen_runtime_self_check.assert_manifest_self_contained(frozen_assets.manifest)
            if legacy_single:
                self_check_result = self._verify_legacy_width(frozen_assets.manifest, self_check_result)
            admitted_manifest = attach_runtime_asset_admission(frozen_assets.manifest, self_check_result)
            if (
                admitted_manifest.manifest_sha256 == record.manifest_sha256
                and self._ledger_covers(admitted_manifest)
            ):
                return PackageAssetBackfillItem(
                    package_id=record.package_id,
                    package_name=record.package_name,
                    alpha_mode=record.alpha_mode.value,
                    old_manifest_sha256=record.manifest_sha256,
                    new_manifest_sha256=record.manifest_sha256,
                    status=STATUS_SKIPPED_ALREADY_FROZEN,
                    asset_count=len(frozen_assets.assets),
                    frozen_manifest=admitted_manifest,
                    assets=frozen_assets.assets,
                )
        except Exception as exc:  # noqa: BLE001 - per-package source failures are part of the report.
            return self._unrecoverable_item(
                record,
                reason_code=_reason_code(exc),
                context=_error_context(exc, package_id=record.package_id),
            )

        return PackageAssetBackfillItem(
            package_id=record.package_id,
            package_name=record.package_name,
            alpha_mode=record.alpha_mode.value,
            old_manifest_sha256=record.manifest_sha256,
            new_manifest_sha256=admitted_manifest.manifest_sha256,
            status=STATUS_PLANNED_FREEZE,
            asset_count=len(frozen_assets.assets),
            frozen_manifest=admitted_manifest,
            assets=frozen_assets.assets,
            context={
                "old_manifest_sha256": record.manifest_sha256,
                "new_manifest_sha256": admitted_manifest.manifest_sha256,
                "asset_refs": _asset_key_payload(frozen_assets.assets),
                "model_code_repair": _model_code_repair_payload(desired, admitted_manifest),
            },
        )

    def _legacy_single_assets(
        self, manifest: StrategyPackageManifest, assets: list[StrategyPackageAssetRecord],
    ) -> PackageAssetFreezeResult:
        model = _single_model_asset_for_runtime(manifest)
        if model.preprocessor_asset is not None:
            # The protected dataset will be materialized and probed with its model.
            return PackageAssetFreezeResult(manifest, assets)

        # The current workspace config can request normal fitted-asset recovery.
        # It cannot establish that the original training used raw features.
        try:
            source = self.asset_freezer._conf_yaml_bytes(manifest)
        except DataUnavailableError as exc:
            if exc.context.get("reason_code") != "strategy_package_conf_yaml_missing":
                raise
            processors = None
        else:
            processors = load_conf_yaml_bytes(source.data, source_uri=source.source_uri)
            for key in ("task", "dataset", "kwargs", "handler", "kwargs", "infer_processors"):
                processors = processors.get(key) if isinstance(processors, Mapping) else None

        if isinstance(processors, list) and processors:
            recovered = self.asset_freezer.freeze_manifest_assets(manifest)
            recovered_model = _single_model_asset_for_runtime(recovered.manifest)
            if recovered_model.preprocessor_asset is None or recovered_model.sha256 != model.sha256:
                raise StrategyPackageValidationError(
                    "original fitted dataset is missing for the frozen model",
                    context={"reason_code": "strategy_package_preprocessor_missing"},
                )
            return recovered

        # The recorder reader matches the SHA of params.pkl before it returns the
        # sibling training dataset. Missing or conflicting evidence fails closed.
        source = self.asset_freezer.source.fitted_preprocessor_bytes(
            manifest, model_weight_sha256=str(model.sha256),
        )
        with tempfile.TemporaryDirectory(prefix="sp_legacy_training_") as root:
            dataset_path = Path(root) / "dataset"
            dataset_path.write_bytes(source.data)
            no_preprocessing = self._inspect_legacy_asset(dataset_path, _recorder_uses_raw_features)
        if no_preprocessing is not True:
            raise StrategyPackageValidationError(
                "the original training dataset does not prove raw-feature inference",
                context={"reason_code": "strategy_package_preprocessor_contract_unknown"},
            )
        return PackageAssetFreezeResult(manifest, assets)

    def _verify_legacy_width(
        self, manifest: StrategyPackageManifest, result: FrozenRuntimeSelfCheckResult,
    ) -> FrozenRuntimeSelfCheckResult:
        width = result.model_expected_features
        if width == 0 or result.model_kind in {"lgb", "pytorch"}:
            # Resolve the same protected bytes. The normal probe can report zero
            # for sklearn and does not compare wrapper and predictor metadata.
            resolver = self.frozen_runtime_self_check.runtime_asset_resolver
            source = resolver.load_frozen_source_for_strategy_package(manifest=manifest, package_id=manifest.package_id)
            prepared = resolver.prepare_workspace(
                package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256, source=source,
            )
            contract = self._inspect_legacy_asset(
                prepared.model_params_path, _predictor_widths, backend=result.model_probe_backend,
            )
            width = contract["loader_width"] or contract["predictor_width"]
            if contract["model_kind"] != result.model_kind or (
                width and any(
                    declared is not None and declared != width
                    for declared in (result.model_expected_features or None,
                                     contract["predictor_width"], contract["wrapper_width"])
                )
            ):
                raise StrategyPackageValidationError(
                    "frozen model and actual predictor report conflicting input widths",
                    context={"reason_code": "strategy_package_frozen_self_check_feature_count_mismatch",
                             "model_kind": result.model_kind, "model_expected_features": width,
                             "predictor_width": contract["predictor_width"], "wrapper_width": contract["wrapper_width"],
                             "factor_order_count": result.factor_order_count},
                )
        if isinstance(width, bool) or not isinstance(width, Integral) or width <= 0:
            raise StrategyPackageValidationError(
                "frozen model has no verifiable input width",
                context={"reason_code": "strategy_package_frozen_self_check_feature_count_unknown"},
            )
        delta = int(width) - result.factor_order_count
        if delta:
            raise StrategyPackageValidationError(
                "frozen model input width differs from the prepared feature order",
                context={"reason_code": "strategy_package_frozen_self_check_feature_count_mismatch",
                         "model_expected_features": int(width), "factor_order_count": result.factor_order_count,
                         "feature_count_delta": delta},
            )
        return replace(result, model_expected_features=int(width), feature_count_delta=delta)

    def _inspect_legacy_asset(
        self, path: Path, probe: Callable[[Path], Any], *, backend: str | None = None,
    ) -> Any:
        checker = self.frozen_runtime_self_check
        backend = backend or checker.model_probe_backend
        if backend != "wsl" and not (backend == "auto" and os.name == "nt"):
            return probe(path)

        runner = checker.wsl_model_probe
        with tempfile.TemporaryDirectory(prefix="sp_legacy_probe_") as root:
            output = Path(root) / "result.json"
            program = (
                f"from backend.services.strategy_package.package_asset_backfill import {probe.__name__}; "
                "import json, sys; from pathlib import Path; "
                f"Path(sys.argv[2]).write_text(json.dumps({probe.__name__}(Path(sys.argv[1]))), encoding='utf-8')"
            )
            command = (
                f"source {runner.conda_sh} && conda activate {shlex.quote(runner.conda_env)} && "
                f"cd {shlex.quote(win_to_wsl_path(str(runner.repo_root)))} && "
                "CUDA_VISIBLE_DEVICES= OMP_NUM_THREADS=2 PYTHONDONTWRITEBYTECODE=1 python "
                + shlex.join(["-c", program, win_to_wsl_path(str(path)), win_to_wsl_path(str(output))])
            )
            completed = subprocess.run(
                ["wsl", "-d", runner.distro, "bash", "-lc", command],
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=runner.timeout_seconds, check=False,
            )
            if completed.returncode != 0 or not output.is_file():
                raise DataUnavailableError(
                    "WSL legacy StrategyPackage evidence probe failed",
                    context={"reason_code": "strategy_package_frozen_self_check_model_probe_failed",
                             "probe": probe.__name__, "returncode": completed.returncode,
                             "stderr_tail": completed.stderr[-2000:]},
                )
            return json.loads(output.read_text(encoding="utf-8"))

    def _manifest_missing_pickled_model_code_assets(self, manifest: StrategyPackageManifest) -> bool:
        model_asset = manifest.model_asset if isinstance(manifest.model_asset, list) else [manifest.model_asset]
        for model in model_asset:
            if model is None or model.model_code_assets or model.model_code_required:
                continue
            if not model.asset_ref:
                continue
            try:
                payload = self.asset_freezer.asset_store.get(model.asset_ref)
            except Exception as exc:
                if isinstance(exc, TradingCoreError):
                    return True
                raise
            if pickled_model_code_references_from_params_bytes(payload):
                return True
        return False

    def _ledger_covers(self, manifest: StrategyPackageManifest) -> bool:
        from .repository import manifest_asset_ledger_covers

        return manifest_asset_ledger_covers(manifest, self.repository.list_package_assets(manifest.package_id))

    @staticmethod
    def _unrecoverable_item(
        record: StrategyPackageRecord,
        *,
        reason_code: str,
        context: dict[str, Any],
    ) -> PackageAssetBackfillItem:
        legs = (record.manifest.source_evidence.get("multi_alpha") or {}).get("legs", [])
        if legs and any(len(leg.get("seed_run_ids", [])) > 1 and not leg.get("seed_assets") for leg in legs):
            context = {**context, "asset_recovery": {
                "mode": "new_version_original_seed_assets_only",
                "command": "scripts/recover_multi_alpha_seed_assets.py",
                "documentation": "docs/operations/strategy_package_seed_asset_recovery_20261023.md",
                "in_place_backfill_allowed": False,
                "execution_retirement_checks_unchanged": True,
            }}
        return PackageAssetBackfillItem(
            package_id=record.package_id,
            package_name=record.package_name,
            alpha_mode=record.alpha_mode.value,
            old_manifest_sha256=record.manifest_sha256,
            new_manifest_sha256=None,
            status=STATUS_UNRECOVERABLE,
            reason_code=reason_code,
            context=context,
            frozen_manifest=None,
        )


def _recorder_uses_raw_features(dataset_path: Path) -> bool:
    from backend.inference_engine import _load_admitted_strategy_package_pickle

    dataset = _load_admitted_strategy_package_pickle(dataset_path)
    handler = getattr(dataset, "handler", None)
    processors = getattr(handler, "infer_processors", None)
    return (
        isinstance(processors, (list, tuple))
        and len(processors) == 0
        and not getattr(handler, "shared_processors", ())
        and getattr(dataset, "step_len", 1) == 1
    )


def _predictor_widths(model_path: Path) -> dict[str, Any]:
    from backend.inference_engine import load_model_from_pkl

    model, kind, inner, loader_width = load_model_from_pkl(model_path)
    predictor = model if kind == "qlib_generic" else inner
    predict = predictor if kind == "pytorch" else getattr(predictor, "predict", None)
    if not callable(predict):
        loader_width, predictor = None, None

    def reported_width(value: Any) -> int | None:
        if isinstance(value, Integral) and not isinstance(value, bool) and value > 0:
            return int(value)
        return None

    return {
        "model_kind": kind,
        "loader_width": reported_width(loader_width),
        "predictor_width": reported_width(getattr(predictor, "n_features_in_", None)),
        "wrapper_width": reported_width(getattr(model, "n_features_in_", None)) if predictor is not model else None,
    }


def _manifest_asset_keys(
    manifest: StrategyPackageManifest,
) -> set[tuple[StrategyPackageAssetType, str, str | None]]:
    return set(manifest_asset_keys(manifest))


def _merge_factor_assets(
    manifests: Sequence[StrategyPackageManifest],
    *,
    parent_package_id: str,
) -> list[FactorAsset]:
    merged: dict[str, FactorAsset] = {}
    for manifest in manifests:
        for factor in manifest.factor_set:
            existing = merged.get(factor.factor_id)
            if existing and _asset_identity(existing) != _asset_identity(factor):
                raise StrategyPackageValidationError(
                    "multi-alpha child factor assets conflict during backfill",
                    context={
                        "reason_code": REASON_CHILD_FACTOR_CONFLICT,
                        "parent_package_id": parent_package_id,
                        "factor_id": factor.factor_id,
                        "existing": _asset_identity(existing),
                        "incoming": _asset_identity(factor),
                    },
                )
            merged.setdefault(factor.factor_id, factor)
    return [merged[key] for key in sorted(merged)]


def _merge_model_assets(
    manifests: Sequence[StrategyPackageManifest],
    *,
    parent_package_id: str,
) -> list[ModelAsset]:
    merged: dict[str, ModelAsset] = {}
    for manifest in manifests:
        assets = manifest.model_asset if isinstance(manifest.model_asset, list) else [manifest.model_asset]
        for asset in assets:
            existing = merged.get(asset.model_id)
            if existing and _asset_identity(existing) != _asset_identity(asset):
                raise StrategyPackageValidationError(
                    "multi-alpha child model assets conflict during backfill",
                    context={
                        "reason_code": REASON_CHILD_MODEL_CONFLICT,
                        "parent_package_id": parent_package_id,
                        "model_id": asset.model_id,
                        "existing": _asset_identity(existing),
                        "incoming": _asset_identity(asset),
                    },
                )
            merged.setdefault(asset.model_id, asset)
    return [merged[key] for key in sorted(merged)]


def _patch_multi_alpha_child_shas(
    manifest: StrategyPackageManifest,
    *,
    child_sha_by_id: Mapping[str, str | None],
    component_child_ids: Sequence[str],
) -> dict[str, Any]:
    evidence = deepcopy(manifest.source_evidence or {})
    multi_alpha = evidence.get("multi_alpha")
    if not isinstance(multi_alpha, dict):
        raise StrategyPackageValidationError(
            "multi-alpha parent source_evidence.multi_alpha is required for backfill",
            context={"reason_code": REASON_PARENT_EVIDENCE_MISSING, "package_id": manifest.package_id},
        )
    legs = multi_alpha.get("legs")
    if not isinstance(legs, list):
        raise StrategyPackageValidationError(
            "multi-alpha parent source_evidence.multi_alpha.legs is required for backfill",
            context={"reason_code": REASON_PARENT_EVIDENCE_MISSING, "package_id": manifest.package_id},
        )
    seen: set[str] = set()
    for leg in legs:
        if not isinstance(leg, dict):
            continue
        child_package_id = str(leg.get("child_package_id") or "").strip()
        if child_package_id in child_sha_by_id:
            new_sha = child_sha_by_id[child_package_id]
            if not new_sha:
                raise StrategyPackageValidationError(
                    "multi-alpha child manifest sha is unavailable during backfill",
                    context={
                        "reason_code": REASON_PARENT_EVIDENCE_MISSING,
                        "package_id": manifest.package_id,
                        "child_package_id": child_package_id,
                    },
                )
            leg["child_manifest_sha256"] = new_sha
            seen.add(child_package_id)
    missing = sorted(set(component_child_ids).difference(seen))
    if missing:
        raise StrategyPackageValidationError(
            "multi-alpha parent evidence is missing component child entries",
            context={
                "reason_code": REASON_PARENT_EVIDENCE_MISSING,
                "package_id": manifest.package_id,
                "missing_child_package_ids": missing,
            },
        )
    evidence["multi_alpha"] = multi_alpha
    return evidence


def _has_multi_alpha_evidence(manifest: StrategyPackageManifest) -> bool:
    evidence = manifest.source_evidence or {}
    multi_alpha = evidence.get("multi_alpha") if isinstance(evidence, Mapping) else None
    if not isinstance(multi_alpha, Mapping):
        return False
    return isinstance(multi_alpha.get("legs"), list)


def _asset_identity(asset: Any) -> dict[str, Any]:
    return {
        "asset_ref": getattr(asset, "asset_ref", None),
        "sha256": getattr(asset, "sha256", None),
        "size_bytes": getattr(asset, "size_bytes", None),
        "source_uri": getattr(asset, "source_uri", None),
    }


def _asset_key_payload(assets: Sequence[StrategyPackageAssetRecord]) -> list[dict[str, str | None]]:
    return [
        {
            "asset_type": asset.asset_type.value,
            "asset_ref": asset.asset_ref,
            "asset_sha256": asset.asset_sha256,
        }
        for asset in assets
    ]


def _model_code_repair_payload(
    old_manifest: StrategyPackageManifest,
    new_manifest: StrategyPackageManifest,
) -> dict[str, Any]:
    old_by_id = {model.model_id: model for model in _model_assets(old_manifest)}
    additions: list[dict[str, Any]] = []
    for model in _model_assets(new_manifest):
        old_paths = {asset.relative_path for asset in old_by_id.get(model.model_id, model).model_code_assets}
        for asset in model.model_code_assets:
            if asset.relative_path not in old_paths:
                additions.append(
                    {
                        "model_id": model.model_id,
                        "module_name": asset.module_name,
                        "relative_path": asset.relative_path,
                        "asset_ref": asset.asset_ref,
                        "sha256": asset.sha256,
                        "source_uri": asset.source_uri,
                    }
                )
    return {
        "model_code_asset_count_before": sum(len(model.model_code_assets) for model in _model_assets(old_manifest)),
        "model_code_asset_count_after": sum(len(model.model_code_assets) for model in _model_assets(new_manifest)),
        "model_code_assets_to_add": additions,
        "model_code_asset_count_to_add": len(additions),
        "model_code_required_after": any(model.model_code_required for model in _model_assets(new_manifest)),
    }


def _model_assets(manifest: StrategyPackageManifest) -> list[ModelAsset]:
    model_asset = manifest.model_asset if isinstance(manifest.model_asset, list) else [manifest.model_asset]
    return [model for model in model_asset if model is not None]


def _reason_code(exc: BaseException, *, default: str = REASON_UNEXPECTED) -> str:
    context = getattr(exc, "context", None)
    if isinstance(context, Mapping) and str(context.get("reason_code") or "").strip():
        return str(context["reason_code"])
    if isinstance(exc, DataUnavailableError):
        return "strategy_package_asset_backfill_source_missing"
    if isinstance(exc, InvalidStateTransitionError):
        return "strategy_package_asset_backfill_invalid_state"
    if isinstance(exc, StrategyPackageValidationError):
        return "strategy_package_asset_backfill_validation_failed"
    return default


def _error_context(exc: BaseException, *, package_id: str) -> dict[str, Any]:
    context = getattr(exc, "context", None)
    return {
        "package_id": package_id,
        "error_type": type(exc).__name__,
        "error": str(exc),
        "context": _jsonable(context if isinstance(context, Mapping) else {}),
        "error_code": getattr(exc, "error_code", TradingCoreError.error_code),
    }


def _jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    if hasattr(value, "value"):
        return value.value
    return value
