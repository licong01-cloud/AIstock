"""Official code-owned adapters for monthly release stages after SOURCE.

The adapters deliberately separate data-plane execution from evidence
construction.  Executors perform the bounded build/readback operation and
return typed results; this module derives every monthly receipt field from
files and prior stage identities.  API, CLI and operation state therefore
cannot submit a PASS string, an executable command, or a claimed hash.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Mapping, Protocol, Sequence

from .canonical import canonical_json_bytes, ensure_sha256
from .monthly_file_identity import file_sha256
from .monthly_registry import OfficialMonthlyProducerRegistry
from .monthly_source_producer import AuditedMonthlySourceProducer
from .monthly_stage_adapter import MonthlyStageArtifact, MonthlyStageResult
from .monthly_unified import (
    COMPONENTS,
    CONSUMER_READBACK_SCHEMA,
    CONSUMER_VALIDATION_BINDING_SCHEMA,
    NODE_REGISTRATION_SCHEMA,
    RELEASE_CLOSURE_SCHEMA,
    REQUIRED_CONSUMERS,
    REQUIRED_NODES,
    TELEMETRY_COUNT_FIELDS,
)
from .profile_contract import ACTIVE_PROFILE_V4_CONSUMER_REQUIREMENTS
from .monthly_worker import ProducerContext


DERIVED_ASSET_REGISTRY_SCHEMA = "aistock_dataset_derived_asset_registry_v1"
OFFICIAL_ADAPTER_VERSION = "1"


class OfficialMonthlyAdapterError(RuntimeError):
    """A code-owned executor returned incomplete or inconsistent evidence."""


def _contract_digest(stage: str) -> str:
    return hashlib.sha256(
        canonical_json_bytes(
            {
                "schema_version": "aistock_monthly_official_stage_contract_v1",
                "stage": stage,
                "adapter_version": OFFICIAL_ADAPTER_VERSION,
                "evidence_mode": "typed_files_and_readback",
            }
        )
    ).hexdigest()


def _is_link(path: Path) -> bool:
    return path.is_symlink() or bool(getattr(path, "is_junction", lambda: False)())


def _plain_file(path: Path, *, label: str) -> Path:
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise OfficialMonthlyAdapterError(f"{label} is unavailable") from exc
    if _is_link(path) or not resolved.is_file():
        raise OfficialMonthlyAdapterError(f"{label} must be a regular non-link file")
    return resolved


def _artifact(roots: Path | Sequence[Path], path: Path, *, label: str) -> MonthlyStageArtifact:
    registered = (roots,) if isinstance(roots, Path) else tuple(roots)
    resolved_roots = tuple(root.resolve(strict=True) for root in registered)
    if not resolved_roots or len(set(resolved_roots)) != len(resolved_roots):
        raise OfficialMonthlyAdapterError("registered artifact roots are empty or duplicated")
    resolved = _plain_file(path, label=label)
    matches = [root for root in resolved_roots if resolved.is_relative_to(root)]
    if len(matches) != 1:
        raise OfficialMonthlyAdapterError(f"{label} must resolve under exactly one registered artifact root")
    relative = resolved.relative_to(matches[0]).as_posix()
    return MonthlyStageArtifact(relative, resolved)


def _sha256(path: Path) -> str:
    return file_sha256(path)


def _content_ref(roots: Path | Sequence[Path], path: Path, *, label: str) -> dict[str, Any]:
    item = _artifact(roots, path, label=label)
    return {
        "id": item.artifact_id,
        "sha256": _sha256(item.path),
        "size": item.path.stat().st_size,
    }


def _read_canonical_object(path: Path, *, label: str) -> Mapping[str, Any]:
    resolved = _plain_file(path, label=label)
    try:
        raw = resolved.read_bytes()
        value = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OfficialMonthlyAdapterError(f"{label} is not readable JSON") from exc
    if not isinstance(value, Mapping) or raw != canonical_json_bytes(value) + b"\n":
        raise OfficialMonthlyAdapterError(f"{label} must be canonical JSON")
    return value


def _dataset_manifest_identity(value: Mapping[str, Any]) -> str:
    unsigned = dict(value)
    unsigned.pop("dataset_manifest_sha256", None)
    return hashlib.sha256(canonical_json_bytes(unsigned)).hexdigest()


def _validate_dataset_manifest(
    path: Path,
    value: Mapping[str, Any],
    *,
    context: ProducerContext,
    component_artifacts: Sequence[Path],
) -> str:
    if value.get("schema_version") != "qe_dataset_manifest_v1":
        raise OfficialMonthlyAdapterError("dataset manifest schema differs")
    identity = str(value.get("dataset_manifest_sha256") or "")
    ensure_sha256(identity, field="dataset_manifest_sha256")
    if _dataset_manifest_identity(value) != identity:
        raise OfficialMonthlyAdapterError("dataset manifest canonical identity differs")
    if (
        value.get("release_id") != context.plan.get("release_id")
        or value.get("cutoff_trade_date") != context.plan.get("target_cutoff")
        or value.get("revision") != context.plan.get("revision")
    ):
        raise OfficialMonthlyAdapterError("dataset manifest release identity differs")
    components = value.get("components")
    if not isinstance(components, Mapping) or not components:
        raise OfficialMonthlyAdapterError("dataset manifest component inventory is empty")
    candidate_root = path.parent.resolve(strict=True)
    declared: dict[Path, tuple[str, int]] = {}
    for name, raw in components.items():
        if not isinstance(name, str) or not name or not isinstance(raw, Mapping):
            raise OfficialMonthlyAdapterError("dataset manifest component entry is invalid")
        if not {"path", "sha256", "size"}.issubset(raw):
            raise OfficialMonthlyAdapterError(f"dataset manifest component fields differ: {name}")
        relative = Path(str(raw.get("path") or ""))
        if relative.is_absolute() or not relative.parts or ".." in relative.parts:
            raise OfficialMonthlyAdapterError(f"dataset manifest component path is invalid: {name}")
        component_path = _plain_file(candidate_root / relative, label=f"manifest component {name}")
        if not component_path.is_relative_to(candidate_root) or component_path in declared:
            raise OfficialMonthlyAdapterError("dataset manifest component paths are ambiguous")
        digest = ensure_sha256(str(raw.get("sha256") or ""), field=f"components.{name}.sha256")
        size = raw.get("size")
        if type(size) is not int or size < 0:
            raise OfficialMonthlyAdapterError(f"dataset manifest component size is invalid: {name}")
        if component_path.stat().st_size != size or _sha256(component_path) != digest:
            raise OfficialMonthlyAdapterError(f"dataset manifest component bytes differ: {name}")
        declared[component_path] = (digest, size)
    returned = tuple(_plain_file(item, label="build component artifact") for item in component_artifacts)
    if len(set(returned)) != len(returned) or set(returned) != set(declared):
        raise OfficialMonthlyAdapterError("build component artifact set differs from dataset manifest")
    return identity


def _require_manifest_bound_json(
    path: Path,
    *,
    label: str,
    dataset_manifest_sha256: str,
    schema_version: str | None = None,
    require_pass: bool = False,
) -> Mapping[str, Any]:
    value = _read_canonical_object(path, label=label)
    if schema_version is not None and value.get("schema_version") != schema_version:
        raise OfficialMonthlyAdapterError(f"{label} schema differs")
    bound = value.get("dataset_manifest_sha256", value.get("source_dataset_manifest_sha256"))
    if bound != dataset_manifest_sha256:
        raise OfficialMonthlyAdapterError(f"{label} dataset manifest identity differs")
    if require_pass and value.get("status") != "PASS":
        raise OfficialMonthlyAdapterError(f"{label} did not report PASS")
    return value


def _write_canonical_exclusive(
    path: Path,
    value: Mapping[str, Any],
    *,
    accept_identical: bool = False,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = canonical_json_bytes(value) + b"\n"
    try:
        with path.open("xb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError as exc:
        if accept_identical:
            try:
                if path.read_bytes() == payload:
                    return path
            except OSError:
                pass
        raise OfficialMonthlyAdapterError("official stage evidence already exists") from exc
    return path


def _stage_root(artifact_root: Path, context: ProducerContext) -> Path:
    root = artifact_root / "monthly" / context.operation_id / context.stage.lower() / f"attempt-{context.attempt}"
    root.mkdir(parents=True, exist_ok=False)
    return root


def _candidate_root(context: ProducerContext) -> Path:
    raw = context.plan.get("candidate_root")
    path = Path(str(raw or ""))
    if not path.is_absolute():
        raise OfficialMonthlyAdapterError("monthly candidate root must be absolute")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise OfficialMonthlyAdapterError("monthly candidate root is unavailable") from exc
    if _is_link(path) or not resolved.is_dir():
        raise OfficialMonthlyAdapterError("monthly candidate root must be a plain directory")
    return resolved


def _candidate_file(root: Path, path: Path, *, label: str) -> Path:
    requested = Path(os.path.abspath(os.fspath(path)))
    try:
        relative = requested.relative_to(root)
    except ValueError as exc:
        raise OfficialMonthlyAdapterError(f"{label} escapes the monthly candidate") from exc
    current = root
    for part in relative.parts:
        current /= part
        if _is_link(current):
            raise OfficialMonthlyAdapterError(f"{label} path chain must not be linked")
    resolved = _plain_file(requested, label=label)
    if not resolved.is_relative_to(root):
        raise OfficialMonthlyAdapterError(f"{label} escapes the monthly candidate")
    return resolved


def _prior_scope(context: ProducerContext, stage: str) -> Mapping[str, Any]:
    receipt = context.prior_receipts.get(stage)
    scope = receipt.get("scope") if isinstance(receipt, Mapping) else None
    if not isinstance(scope, Mapping):
        raise OfficialMonthlyAdapterError(f"{context.stage} requires the {stage} receipt")
    return scope


def _manifest_identity(context: ProducerContext) -> str:
    scope = _prior_scope(context, "BUILD")
    value = str(scope.get("dataset_manifest_sha256") or "")
    ensure_sha256(value, field="dataset_manifest_sha256")
    return value


def _adapter_roots(adapter: Any) -> tuple[Path, ...]:
    return (adapter.artifact_root, *adapter.additional_artifact_roots)


@dataclass(frozen=True, slots=True)
class StageWorkload:
    source_rows_read: int = 0
    computed_rows: int = 0
    bytes_transferred: int = 0

    def __post_init__(self) -> None:
        values = (self.source_rows_read, self.computed_rows, self.bytes_transferred)
        if any(type(value) is not int or value < 0 for value in values):
            raise ValueError("stage workload counts must be non-negative integers")


def _counts(
    *,
    started: float,
    outputs: Sequence[MonthlyStageArtifact],
    inputs: Sequence[MonthlyStageArtifact],
    workload: StageWorkload,
) -> dict[str, int]:
    values = {
        "unexplained_gap_count": 0,
        "source_rows_read": workload.source_rows_read,
        "computed_rows": workload.computed_rows,
        "files_written": len(outputs),
        "bytes_written": sum(item.path.stat().st_size for item in outputs),
        "bytes_transferred": workload.bytes_transferred,
        "bytes_hashed": sum(item.path.stat().st_size for item in (*inputs, *outputs)),
        "elapsed_ms": max(0, int((time.monotonic() - started) * 1000)),
    }
    if set(values) != set(TELEMETRY_COUNT_FIELDS):  # pragma: no cover - contract sentinel
        raise OfficialMonthlyAdapterError("official telemetry contract drifted")
    return values


@dataclass(frozen=True, slots=True)
class BuildExecution:
    manifest_path: Path
    component_artifacts: tuple[Path, ...]
    input_artifacts: tuple[Path, ...] = ()
    workload: StageWorkload = StageWorkload()


class MonthlyBuildExecutor(Protocol):
    def execute(self, context: ProducerContext, *, component_actions: Mapping[str, str]) -> BuildExecution: ...


def validate_build_execution(
    result: BuildExecution,
    *,
    context: ProducerContext,
) -> str:
    """Validate BUILD bytes before an executor makes a candidate visible."""

    manifest = _read_canonical_object(result.manifest_path, label="dataset manifest")
    identity = _validate_dataset_manifest(
        result.manifest_path,
        manifest,
        context=context,
        component_artifacts=result.component_artifacts,
    )
    output_paths = (result.manifest_path, *result.component_artifacts)
    if len({path.resolve(strict=True) for path in output_paths}) != len(output_paths):
        raise OfficialMonthlyAdapterError("build output files are duplicated")
    return identity


@dataclass(frozen=True, slots=True)
class OfficialBuildAdapter:
    artifact_root: Path
    executor: MonthlyBuildExecutor
    additional_artifact_roots: tuple[Path, ...] = ()
    stage: str = "BUILD"
    adapter_id: str = "aistock.monthly.build.official"
    adapter_version: str = OFFICIAL_ADAPTER_VERSION
    contract_sha256: str = _contract_digest("BUILD")

    def execute(self, context: ProducerContext) -> MonthlyStageResult:
        started = time.monotonic()
        source_scope = _prior_scope(context, "SOURCE")
        actions = source_scope.get("component_actions")
        if not isinstance(actions, Mapping) or set(actions) != set(COMPONENTS):
            raise OfficialMonthlyAdapterError("SOURCE did not freeze every component action")
        result = self.executor.execute(
            context,
            component_actions={str(key): str(value) for key, value in actions.items()},
        )
        identity = validate_build_execution(result, context=context)
        output_paths = (result.manifest_path, *result.component_artifacts)
        inputs = tuple(_artifact(_adapter_roots(self), path, label="build input") for path in result.input_artifacts)
        outputs = tuple(_artifact(_adapter_roots(self), path, label="build output") for path in output_paths)
        predecessor = context.plan.get("predecessor")
        if not isinstance(predecessor, Mapping):
            raise OfficialMonthlyAdapterError("build predecessor is unavailable")
        return MonthlyStageResult(
            scope={
                "dataset_manifest_sha256": identity,
                "dataset_manifest_ref": _content_ref(
                    _adapter_roots(self), result.manifest_path, label="dataset manifest"
                ),
                "predecessor_manifest_sha256": predecessor.get("dataset_manifest_sha256"),
                "component_actions": dict(actions),
            },
            input_artifacts=inputs,
            output_artifacts=outputs,
            counts=_counts(started=started, outputs=outputs, inputs=inputs, workload=result.workload),
        )


@dataclass(frozen=True, slots=True)
class DerivedAsset:
    asset_id: str
    path: Path
    schema_version: str

    def __post_init__(self) -> None:
        if not self.asset_id.strip() or not self.schema_version.strip():
            raise ValueError("derived asset identity is incomplete")


@dataclass(frozen=True, slots=True)
class DeriveExecution:
    assets: tuple[DerivedAsset, ...]
    input_artifacts: tuple[Path, ...] = ()
    workload: StageWorkload = StageWorkload()


class MonthlyDeriveExecutor(Protocol):
    def execute(self, context: ProducerContext, *, dataset_manifest_sha256: str) -> DeriveExecution: ...


@dataclass(frozen=True, slots=True)
class OfficialDeriveAdapter:
    artifact_root: Path
    executor: MonthlyDeriveExecutor
    additional_artifact_roots: tuple[Path, ...] = ()
    stage: str = "DERIVE"
    adapter_id: str = "aistock.monthly.derive.official"
    adapter_version: str = OFFICIAL_ADAPTER_VERSION
    contract_sha256: str = _contract_digest("DERIVE")

    def __post_init__(self) -> None:
        identity_reader = getattr(self.executor, "contract_identity", None)
        if callable(identity_reader):
            identity = identity_reader()
            if not isinstance(identity, Mapping):
                raise ValueError("DERIVE executor contract identity must be an object")
            object.__setattr__(
                self,
                "contract_sha256",
                hashlib.sha256(
                    canonical_json_bytes(
                        {
                            "adapter_contract_sha256": _contract_digest("DERIVE"),
                            "executor": dict(identity),
                        }
                    )
                ).hexdigest(),
            )

    def execute(self, context: ProducerContext) -> MonthlyStageResult:
        started = time.monotonic()
        manifest_sha = _manifest_identity(context)
        result = self.executor.execute(context, dataset_manifest_sha256=manifest_sha)
        if not result.assets or len({item.asset_id for item in result.assets}) != len(result.assets):
            raise OfficialMonthlyAdapterError("derived assets must be non-empty and uniquely named")
        inputs = tuple(_artifact(_adapter_roots(self), path, label="derive input") for path in result.input_artifacts)
        asset_artifacts = tuple(
            _artifact(_adapter_roots(self), item.path, label="derived asset") for item in result.assets
        )
        candidate_root = _candidate_root(context)
        derived_root = candidate_root / "derived"
        if derived_root.exists() and (_is_link(derived_root) or not derived_root.is_dir()):
            raise OfficialMonthlyAdapterError("candidate derived root is linked or invalid")
        derived_root.mkdir(parents=False, exist_ok=True)
        resolved_derived_root = derived_root.resolve(strict=True)
        for item in result.assets:
            asset_path = _candidate_file(
                candidate_root,
                item.path,
                label=f"derived asset {item.asset_id}",
            )
            if not asset_path.is_relative_to(resolved_derived_root):
                raise OfficialMonthlyAdapterError(f"derived asset must be candidate-local: {item.asset_id}")
            _require_manifest_bound_json(
                item.path,
                label=f"derived asset {item.asset_id}",
                dataset_manifest_sha256=manifest_sha,
                schema_version=item.schema_version,
            )
        rows = []
        for item, artifact in zip(result.assets, asset_artifacts, strict=True):
            ref = _content_ref(_adapter_roots(self), artifact.path, label="derived asset")
            rows.append(
                {
                    "asset_id": item.asset_id,
                    "path": artifact.path.relative_to(resolved_derived_root).as_posix(),
                    "sha256": ref["sha256"],
                    "size": ref["size"],
                    "schema_version": item.schema_version,
                }
            )
        registry_path = _write_canonical_exclusive(
            derived_root / "derived_asset_registry.json",
            {
                "schema_version": DERIVED_ASSET_REGISTRY_SCHEMA,
                "source_dataset_manifest_sha256": manifest_sha,
                "assets": rows,
            },
            accept_identical=True,
        )
        registry_artifact = _artifact(_adapter_roots(self), registry_path, label="derived registry")
        outputs = (*asset_artifacts, registry_artifact)
        asset_refs = [_content_ref(_adapter_roots(self), item.path, label="derived asset") for item in result.assets]
        registry_ref = _content_ref(_adapter_roots(self), registry_path, label="derived registry")
        return MonthlyStageResult(
            scope={
                "dataset_manifest_sha256": manifest_sha,
                "source_dataset_manifest_sha256": manifest_sha,
                "hmm_fit_count": 0,
                "training_started": False,
                "derived_assets": asset_refs,
                "derived_asset_registry_ref": registry_ref,
                "derived_asset_registry_sha256": registry_ref["sha256"],
            },
            input_artifacts=inputs,
            output_artifacts=outputs,
            counts=_counts(started=started, outputs=outputs, inputs=inputs, workload=result.workload),
        )


@dataclass(frozen=True, slots=True)
class LocalValidationExecution:
    pool_gap_counts: Mapping[str, int]
    dataset_identity_complete: bool
    consumer_contracts: tuple[Path, ...]
    source_readiness: tuple[Path, ...]
    component_validations: tuple[Path, ...]
    lineage_path: Path
    input_artifacts: tuple[Path, ...] = ()
    workload: StageWorkload = StageWorkload()


class MonthlyLocalValidationExecutor(Protocol):
    def execute(self, context: ProducerContext, *, dataset_manifest_sha256: str) -> LocalValidationExecution: ...


class MonthlyProfileCandidateBuilder(Protocol):
    def execute(
        self,
        context: ProducerContext,
        *,
        release_closure_path: Path,
        derived_asset_registry_path: Path,
    ) -> Path: ...


@dataclass(frozen=True, slots=True)
class OfficialLocalValidateAdapter:
    artifact_root: Path
    executor: MonthlyLocalValidationExecutor
    profile_builder: MonthlyProfileCandidateBuilder
    additional_artifact_roots: tuple[Path, ...] = ()
    stage: str = "LOCAL_VALIDATE"
    adapter_id: str = "aistock.monthly.local_validate.official"
    adapter_version: str = OFFICIAL_ADAPTER_VERSION
    contract_sha256: str = _contract_digest("LOCAL_VALIDATE")

    def execute(self, context: ProducerContext) -> MonthlyStageResult:
        started = time.monotonic()
        manifest_sha = _manifest_identity(context)
        result = self.executor.execute(context, dataset_manifest_sha256=manifest_sha)
        pool_names = {"stock_universe", "csi300", "csi500", "csi1000", "star50", "star100"}
        if set(result.pool_gap_counts) != pool_names or any(
            type(value) is not int or value != 0 for value in result.pool_gap_counts.values()
        ):
            raise OfficialMonthlyAdapterError("local validation did not close all six pools")
        if result.dataset_identity_complete is not True:
            raise OfficialMonthlyAdapterError("local dataset identity is incomplete")
        build_scope = _prior_scope(context, "BUILD")
        derive_scope = _prior_scope(context, "DERIVE")
        if not isinstance(build_scope.get("dataset_manifest_ref"), Mapping) or not isinstance(
            derive_scope.get("derived_assets"), list
        ):
            raise OfficialMonthlyAdapterError("local validation inputs are incomplete")

        for path in result.consumer_contracts:
            _require_manifest_bound_json(
                path,
                label="consumer contract",
                dataset_manifest_sha256=manifest_sha,
            )
        for path in (*result.source_readiness, *result.component_validations):
            _require_manifest_bound_json(
                path,
                label="local validation evidence",
                dataset_manifest_sha256=manifest_sha,
                require_pass=True,
            )
        _require_manifest_bound_json(
            result.lineage_path,
            label="release lineage",
            dataset_manifest_sha256=manifest_sha,
        )

        candidate_root = _candidate_root(context)
        provenance_root = candidate_root / "provenance"
        if _is_link(provenance_root) or not provenance_root.is_dir():
            raise OfficialMonthlyAdapterError("candidate provenance root is unavailable")

        def candidate_ref(
            path: Path,
            *,
            label: str,
            require_provenance: bool = False,
        ) -> dict[str, Any]:
            resolved = _candidate_file(candidate_root, path, label=label)
            if require_provenance and not resolved.is_relative_to(provenance_root):
                raise OfficialMonthlyAdapterError(f"{label} must be candidate-local provenance")
            return {
                "id": resolved.relative_to(candidate_root).as_posix(),
                "sha256": _sha256(resolved),
                "size": resolved.stat().st_size,
            }

        def refs(paths: Sequence[Path], label: str) -> list[dict[str, Any]]:
            if not paths:
                raise OfficialMonthlyAdapterError(f"{label} evidence is empty")
            return [
                candidate_ref(path, label=label, require_provenance=True)
                for path in paths
            ]

        manifest_path = candidate_root / "qe_dataset_manifest.json"
        manifest_ref = candidate_ref(manifest_path, label="dataset manifest")
        build_manifest_ref = _prior_scope(context, "BUILD").get("dataset_manifest_ref")
        if not isinstance(build_manifest_ref, Mapping) or any(
            manifest_ref[field] != build_manifest_ref.get(field)
            for field in ("sha256", "size")
        ):
            raise OfficialMonthlyAdapterError("release closure manifest bytes differ from BUILD")
        derive_scope = _prior_scope(context, "DERIVE")
        registry_scope_ref = derive_scope.get("derived_asset_registry_ref")
        derived_scope_refs = derive_scope.get("derived_assets")
        if not isinstance(registry_scope_ref, Mapping) or not isinstance(
            derived_scope_refs, list
        ):
            raise OfficialMonthlyAdapterError("release closure derived identity is incomplete")
        registry_path = candidate_root / "derived" / "derived_asset_registry.json"
        registry_ref = candidate_ref(registry_path, label="derived asset registry")
        if any(
            registry_ref[field] != registry_scope_ref.get(field)
            for field in ("sha256", "size")
        ):
            raise OfficialMonthlyAdapterError("release closure derived registry differs")
        registry = _read_canonical_object(registry_path, label="derived asset registry")
        registry_assets = registry.get("assets")
        if not isinstance(registry_assets, list) or len(registry_assets) != len(
            derived_scope_refs
        ):
            raise OfficialMonthlyAdapterError("release closure derived assets differ")
        derived_refs: list[dict[str, Any]] = [registry_ref]
        unmatched = [dict(item) for item in derived_scope_refs if isinstance(item, Mapping)]
        for raw in registry_assets:
            if not isinstance(raw, Mapping):
                raise OfficialMonthlyAdapterError("release closure derived asset is invalid")
            relative = Path(str(raw.get("path") or ""))
            if relative.is_absolute() or not relative.parts or ".." in relative.parts:
                raise OfficialMonthlyAdapterError("release closure derived path is invalid")
            asset_ref = candidate_ref(
                registry_path.parent / relative,
                label="derived asset",
            )
            matches = [
                item
                for item in unmatched
                if item.get("sha256") == asset_ref["sha256"]
                and item.get("size") == asset_ref["size"]
            ]
            if len(matches) != 1:
                raise OfficialMonthlyAdapterError("release closure derived asset bytes differ")
            unmatched.remove(matches[0])
            derived_refs.append(asset_ref)
        if unmatched:
            raise OfficialMonthlyAdapterError("release closure derived outputs are incomplete")

        from .monthly_incremental import policy_fields
        policy = policy_fields(context.plan)
        if policy:
            sealed = _read_canonical_object(manifest_path, label="local candidate manifest")
            if any(sealed.get(key) != value for key, value in policy.items()):
                raise OfficialMonthlyAdapterError("candidate manifest publication restrictions differ")
        closure: dict[str, Any] = {
            "schema_version": RELEASE_CLOSURE_SCHEMA,
            "dataset_manifest_ref": manifest_ref,
            "derived_asset_refs": derived_refs,
            "consumer_contract_refs": refs(result.consumer_contracts, "consumer contract"),
            "source_readiness_refs": refs(result.source_readiness, "source readiness"),
            "component_validation_refs": refs(result.component_validations, "component validation"),
            "lineage_ref": candidate_ref(
                result.lineage_path,
                label="release lineage",
                require_provenance=True,
            ),
        }
        if policy:
            closure["local_validation_policy"] = policy
        closure["canonical_sha256"] = hashlib.sha256(canonical_json_bytes(closure)).hexdigest()
        closure_path = _write_canonical_exclusive(
            candidate_root / "release_closure_receipt.json",
            closure,
            accept_identical=True,
        )
        # Profile construction performs publication checks. A sealed local
        # candidate has no activation profile and no node registration.
        profile_outputs = ()
        if not policy:
            profile_path = self.profile_builder.execute(
                context,
                release_closure_path=closure_path,
                derived_asset_registry_path=registry_path,
            )
            planned_profile_path = Path(str(context.plan.get("profile_candidate") or ""))
            if (
                not planned_profile_path.is_absolute()
                or _plain_file(profile_path, label="profile candidate")
                != planned_profile_path.resolve(strict=True)
            ):
                raise OfficialMonthlyAdapterError("profile candidate path differs from release plan")
            profile_outputs = (profile_path,)
        inputs = tuple(
            _artifact(_adapter_roots(self), path, label="local validation input") for path in result.input_artifacts
        )
        output_paths = (
            *result.consumer_contracts,
            *result.source_readiness,
            *result.component_validations,
            result.lineage_path,
            closure_path,
            *profile_outputs,
        )
        outputs = tuple(_artifact(_adapter_roots(self), path, label="local validation output") for path in output_paths)
        closure_ref = _content_ref(_adapter_roots(self), closure_path, label="release closure")
        publication = policy or {
            "profile_candidate_ref": _content_ref(_adapter_roots(self), profile_path, label="profile candidate")
        }
        return MonthlyStageResult(
            scope={
                "dataset_manifest_sha256": manifest_sha,
                "pool_gap_counts": dict(result.pool_gap_counts),
                "dataset_identity_complete": True,
                "release_closure": closure,
                "release_closure_ref": closure_ref,
                "release_closure_file_sha256": closure_ref["sha256"],
                **publication,
            },
            input_artifacts=inputs,
            output_artifacts=outputs,
            counts=_counts(started=started, outputs=outputs, inputs=inputs, workload=result.workload),
        )


@dataclass(frozen=True, slots=True)
class NodeDeployment:
    node_id: str
    candidate_root: str
    manifest_sha256: str
    relative_files: tuple[Path, ...]
    deployment_receipt: Path
    runtime_registration: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class DeployExecution:
    nodes: tuple[NodeDeployment, ...]
    input_artifacts: tuple[Path, ...] = ()
    workload: StageWorkload = StageWorkload()


class MonthlyDeployExecutor(Protocol):
    def execute(self, context: ProducerContext, *, dataset_manifest_sha256: str) -> DeployExecution: ...


@dataclass(frozen=True, slots=True)
class OfficialDeployAdapter:
    artifact_root: Path
    executor: MonthlyDeployExecutor
    additional_artifact_roots: tuple[Path, ...] = ()
    stage: str = "DEPLOY"
    adapter_id: str = "aistock.monthly.deploy.official"
    adapter_version: str = OFFICIAL_ADAPTER_VERSION
    contract_sha256: str = _contract_digest("DEPLOY")

    def execute(self, context: ProducerContext) -> MonthlyStageResult:
        started = time.monotonic()
        manifest_sha = _manifest_identity(context)
        result = self.executor.execute(context, dataset_manifest_sha256=manifest_sha)
        by_node = {item.node_id: item for item in result.nodes}
        if len(by_node) != len(result.nodes) or set(by_node) != set(REQUIRED_NODES):
            raise OfficialMonthlyAdapterError("deployment did not cover the exact node registry")
        if {item.manifest_sha256 for item in result.nodes} != {manifest_sha}:
            raise OfficialMonthlyAdapterError("deployment node manifest identities differ")
        local_scope = _prior_scope(context, "LOCAL_VALIDATE")
        closure_ref = local_scope.get("release_closure_ref")
        build_scope = _prior_scope(context, "BUILD")
        manifest_ref = build_scope.get("dataset_manifest_ref")
        if not isinstance(closure_ref, Mapping) or not isinstance(manifest_ref, Mapping):
            raise OfficialMonthlyAdapterError("deployment input identities are incomplete")
        root = _stage_root(self.artifact_root, context)
        registrations: dict[str, Mapping[str, Any]] = {}
        registration_paths: list[Path] = []
        for node_id in REQUIRED_NODES:
            item = by_node[node_id]
            _require_manifest_bound_json(
                item.deployment_receipt,
                label=f"{node_id} deployment receipt",
                dataset_manifest_sha256=manifest_sha,
                require_pass=True,
            )
            file_refs = [
                _content_ref(_adapter_roots(self), path, label=f"{node_id} deployed file")
                for path in item.relative_files
            ]
            if not file_refs:
                raise OfficialMonthlyAdapterError(f"{node_id} deployment file set is empty")
            receipt_ref = _content_ref(
                _adapter_roots(self),
                item.deployment_receipt,
                label=f"{node_id} deployment receipt",
            )
            registration = {
                "schema_version": NODE_REGISTRATION_SCHEMA,
                "node_id": node_id,
                "release_id": context.plan.get("release_id"),
                "dataset_manifest_ref": dict(manifest_ref),
                "closure_ref": dict(closure_ref),
                "candidate_root": item.candidate_root,
                "relative_file_refs": file_refs,
                "deployment_receipt_ref": receipt_ref,
                "runtime_registration": dict(item.runtime_registration),
            }
            path = _write_canonical_exclusive(root / f"{node_id}-registration.json", registration)
            registrations[node_id] = registration
            registration_paths.append(path)
        inputs = tuple(
            _artifact(_adapter_roots(self), path, label="deployment input") for path in result.input_artifacts
        )
        output_paths = (
            *(item.deployment_receipt for item in result.nodes),
            *registration_paths,
        )
        outputs = tuple(_artifact(_adapter_roots(self), path, label="deployment output") for path in output_paths)
        return MonthlyStageResult(
            scope={
                "dataset_manifest_sha256": manifest_sha,
                "nodes": list(REQUIRED_NODES),
                "node_manifest_sha256": {node: manifest_sha for node in REQUIRED_NODES},
                "node_registrations": registrations,
                "node_registration_refs": {
                    node: _content_ref(
                        _adapter_roots(self),
                        registration_paths[index],
                        label=f"{node} node registration",
                    )
                    for index, node in enumerate(REQUIRED_NODES)
                },
            },
            input_artifacts=inputs,
            output_artifacts=outputs,
            counts=_counts(started=started, outputs=outputs, inputs=inputs, workload=result.workload),
        )


@dataclass(frozen=True, slots=True)
class ConsumerReadback:
    consumer_id: str
    node_id: str
    binding_path: Path
    required_window: Mapping[str, Any]
    resolved_component_paths: tuple[Path, ...]
    derived_asset_paths: tuple[Path, ...]
    coverage_counts: Mapping[str, int]
    adapter_version: str
    result_path: Path


@dataclass(frozen=True, slots=True)
class ConsumerValidationExecution:
    readbacks: tuple[ConsumerReadback, ...]
    input_artifacts: tuple[Path, ...] = ()
    workload: StageWorkload = StageWorkload()


class MonthlyConsumerValidationExecutor(Protocol):
    def execute(self, context: ProducerContext, *, dataset_manifest_sha256: str) -> ConsumerValidationExecution: ...


@dataclass(frozen=True, slots=True)
class OfficialConsumerValidateAdapter:
    artifact_root: Path
    executor: MonthlyConsumerValidationExecutor
    additional_artifact_roots: tuple[Path, ...] = ()
    stage: str = "CONSUMER_VALIDATE"
    adapter_id: str = "aistock.monthly.consumer_validate.official"
    adapter_version: str = OFFICIAL_ADAPTER_VERSION
    contract_sha256: str = _contract_digest("CONSUMER_VALIDATE")

    def execute(self, context: ProducerContext) -> MonthlyStageResult:
        started = time.monotonic()
        manifest_sha = _manifest_identity(context)
        result = self.executor.execute(context, dataset_manifest_sha256=manifest_sha)
        by_name = {item.consumer_id: item for item in result.readbacks}
        if len(by_name) != len(result.readbacks) or set(by_name) != set(REQUIRED_CONSUMERS):
            raise OfficialMonthlyAdapterError("consumer validation coverage differs")
        root = _stage_root(self.artifact_root, context)
        readbacks: dict[str, Mapping[str, Any]] = {}
        readback_paths: list[Path] = []
        ref_cache: dict[Path, dict[str, Any]] = {}

        def cached_ref(path: Path, *, label: str) -> dict[str, Any]:
            resolved = _plain_file(path, label=label)
            cached = ref_cache.get(resolved)
            if cached is None:
                cached = _content_ref(_adapter_roots(self), resolved, label=label)
                ref_cache[resolved] = cached
            return dict(cached)

        for name in REQUIRED_CONSUMERS:
            item = by_name[name]
            if item.node_id not in REQUIRED_NODES or not item.adapter_version.strip():
                raise OfficialMonthlyAdapterError(f"consumer identity is incomplete: {name}")
            if any(type(value) is not int or value < 0 for value in item.coverage_counts.values()):
                raise OfficialMonthlyAdapterError(f"consumer coverage counts are invalid: {name}")
            if item.coverage_counts.get("unresolved_count") != 0:
                raise OfficialMonthlyAdapterError(f"consumer unresolved coverage is not closed: {name}")
            _require_manifest_bound_json(
                item.binding_path,
                label=f"{name} binding",
                dataset_manifest_sha256=manifest_sha,
            )
            binding_value = _read_canonical_object(
                item.binding_path,
                label=f"{name} binding",
            )
            expected_component_refs = binding_value.get("resolved_component_refs")
            expected_derived_refs = binding_value.get("derived_asset_refs")
            if (
                binding_value.get("schema_version")
                != CONSUMER_VALIDATION_BINDING_SCHEMA
                or not isinstance(expected_component_refs, list)
                or not isinstance(expected_derived_refs, list)
                or any(
                    not isinstance(ref, Mapping)
                    or not {"sha256", "size"}.issubset(ref)
                    for ref in (*expected_component_refs, *expected_derived_refs)
                )
            ):
                raise OfficialMonthlyAdapterError(
                    f"consumer binding file pins differ: {name}"
                )
            _require_manifest_bound_json(
                item.result_path,
                label=f"{name} result",
                dataset_manifest_sha256=manifest_sha,
                require_pass=True,
            )
            readback = {
                "schema_version": CONSUMER_READBACK_SCHEMA,
                "consumer_id": name,
                "node_id": item.node_id,
                "binding_ref": cached_ref(item.binding_path, label=f"{name} binding"),
                "required_window": dict(item.required_window),
                "resolved_component_refs": [
                    cached_ref(path, label=f"{name} component")
                    for path in item.resolved_component_paths
                ],
                "derived_asset_refs": [
                    cached_ref(path, label=f"{name} derived asset")
                    for path in item.derived_asset_paths
                ],
                "coverage_counts": dict(item.coverage_counts),
                "command_or_adapter_version": item.adapter_version,
                "result_ref": cached_ref(item.result_path, label=f"{name} result"),
                "side_effect_flags": {
                    "outcomes_read": False,
                    "training_started": False,
                    "experiment_started": False,
                    "runtime_action_performed": False,
                },
                "dataset_manifest_sha256": manifest_sha,
            }
            expects_derived = (
                "derived_assets"
                in ACTIVE_PROFILE_V4_CONSUMER_REQUIREMENTS[name]
            )
            if not readback["resolved_component_refs"] or (
                expects_derived != bool(readback["derived_asset_refs"])
            ):
                raise OfficialMonthlyAdapterError(f"consumer resolved file set is empty: {name}")
            for expected, actual in (
                (expected_component_refs, readback["resolved_component_refs"]),
                (expected_derived_refs, readback["derived_asset_refs"]),
            ):
                if len(expected) != len(actual) or any(
                    reference.get("sha256") != observed.get("sha256")
                    or reference.get("size") != observed.get("size")
                    for reference, observed in zip(expected, actual, strict=True)
                ):
                    raise OfficialMonthlyAdapterError(
                        f"consumer resolved bytes differ after probe: {name}"
                    )
            path = _write_canonical_exclusive(root / f"{name}-readback.json", readback)
            readbacks[name] = readback
            readback_paths.append(path)
        inputs = tuple(
            _artifact(_adapter_roots(self), path, label="consumer validation input") for path in result.input_artifacts
        )
        outputs = tuple(_artifact(_adapter_roots(self), path, label="consumer readback") for path in readback_paths)
        return MonthlyStageResult(
            scope={
                "dataset_manifest_sha256": manifest_sha,
                "consumers": list(REQUIRED_CONSUMERS),
                "consumer_readbacks": readbacks,
                "consumer_readback_refs": {
                    name: _content_ref(
                        _adapter_roots(self),
                        readback_paths[index],
                        label=f"{name} consumer readback",
                    )
                    for index, name in enumerate(REQUIRED_CONSUMERS)
                },
                "outcomes_read": False,
                "training_started": False,
                "experiment_started": False,
                "runtime_action_performed": False,
            },
            input_artifacts=inputs,
            output_artifacts=outputs,
            counts=_counts(started=started, outputs=outputs, inputs=inputs, workload=result.workload),
        )


def build_official_monthly_registry(
    *,
    source: AuditedMonthlySourceProducer,
    build: OfficialBuildAdapter,
    derive: OfficialDeriveAdapter,
    local_validate: OfficialLocalValidateAdapter,
    deploy: OfficialDeployAdapter,
    consumer_validate: OfficialConsumerValidateAdapter,
) -> OfficialMonthlyProducerRegistry:
    """Compose the exact production stage set without configurable commands."""

    from .monthly_stage_adapter import CodeOwnedMonthlyStageProducer

    if not isinstance(source, AuditedMonthlySourceProducer):
        raise OfficialMonthlyAdapterError("official SOURCE must use the audited snapshot producer")

    return OfficialMonthlyProducerRegistry(
        source=source,
        build=CodeOwnedMonthlyStageProducer(build),
        derive=CodeOwnedMonthlyStageProducer(derive),
        local_validate=CodeOwnedMonthlyStageProducer(local_validate),
        deploy=CodeOwnedMonthlyStageProducer(deploy),
        consumer_validate=CodeOwnedMonthlyStageProducer(consumer_validate),
    )


__all__: Sequence[str] = (
    "BuildExecution",
    "ConsumerReadback",
    "ConsumerValidationExecution",
    "DeployExecution",
    "DerivedAsset",
    "DeriveExecution",
    "LocalValidationExecution",
    "MonthlyBuildExecutor",
    "MonthlyConsumerValidationExecutor",
    "MonthlyDeployExecutor",
    "MonthlyDeriveExecutor",
    "MonthlyLocalValidationExecutor",
    "MonthlyProfileCandidateBuilder",
    "NodeDeployment",
    "OfficialBuildAdapter",
    "OfficialConsumerValidateAdapter",
    "OfficialDeployAdapter",
    "OfficialDeriveAdapter",
    "OfficialLocalValidateAdapter",
    "OfficialMonthlyAdapterError",
    "StageWorkload",
    "build_official_monthly_registry",
    "validate_build_execution",
)
