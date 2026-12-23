"""Server-resolved product authorities for successor LocalSIM commands."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Mapping, Protocol
from pydantic import ValidationError

from backend.services.hmm_training_service import HMMTrainingService
from backend.services.selection_center.canonical_pit_runtime import migrate_runtime_config_to_canonical_pointer
from backend.services.strategy_package.account_decision_contract import uses_account_decision
from backend.services.strategy_package.execution_policy import (
    ExecutionPolicyValidationStatus,
    LOCALSIM_TWAP_ONLY_POLICY_VERSION_ID,
    ValidatedExecutionPolicy,
    local_sim_twap_only_policy_snapshot,
)
from backend.services.strategy_package.models import PackageStatus
from backend.services.strategy_package.repository import StrategyPackageRepository
from backend.services.strategy_package.runtime_variant import (
    RuntimeVariantKind, RuntimeVariantValidationStatus, build_runtime_variant,
)
from backend.services.strategy_package.service import StrategyPackageService
from backend.services.trading_core.errors import RuntimeConfigInvalidError

from backend.services.selection_center.runtime_profile import (
    SelectionRuntimeProfile, parse_selection_runtime_profile, selection_controls_view,
)

from .localsim_native_context import fee_model_from_localsim_profile, selection_config_from_localsim_profile
from .localsim_runtime_profile import (
    LocalSimRuntimeProfileConfigRequestV1,
    LocalSimRuntimeProfileConfigV1,
    LocalSimRuntimeProfileStatus,
    LocalSimRuntimeProfileValidationStatus,
    LocalSimRuntimeProfileV1,
    LocalSimRuntimeProfileVersionV1,
)
from .localsim_runtime_profile_repository import LocalSimRuntimeProfileRepositoryProtocol
from .models import canonical_json_sha256


LOCALSIM_ADMISSION_RECEIPT_SCHEMA = "localsim_package_admission_receipt_v1"
LOCALSIM_TAIL_POLICY_SCHEMA = "localsim_tail_policy_v1"
_HMM_READY_STATUSES = frozenset({"completed", "success", "succeeded", "ready"})
_RUNTIME_VARIANT_ALLOWED_KEYS = frozenset({"strategy_config", "portfolio_policy", "notes"})


class HMMSnapshotAuthorityProtocol(Protocol):
    def get_snapshot(self, snapshot_id: str) -> Mapping[str, Any] | None: ...

    def get_config(self, config_id: str) -> Mapping[str, Any] | None: ...


@dataclass(frozen=True)
class LocalSimPlatformTwapPolicy:
    policy_id: str
    policy_sha256: str
    policy_json: dict[str, Any]


@dataclass(frozen=True)
class LocalSimResolvedProductAuthorityV1:
    package_id: str
    manifest_sha256: str
    admission_receipt_id: str
    admission_receipt_hash: str
    admission_receipt_payload: dict[str, Any]
    runtime_profile: LocalSimRuntimeProfileV1
    runtime_profile_version: LocalSimRuntimeProfileVersionV1
    execution_policy: ValidatedExecutionPolicy | LocalSimPlatformTwapPolicy
    tail_policy_version_id: str
    tail_policy_sha256: str
    tail_policy_json: dict[str, Any]

    def release_validation_evidence(self) -> dict[str, Any]:
        policy = self.execution_policy
        policy_evidence = {"policy_id": policy.policy_id, "policy_sha256": policy.policy_sha256}
        if isinstance(policy, LocalSimPlatformTwapPolicy):
            policy_evidence.update(validation_status="RUNTIME_MODE_POLICY", source="localsim_twap_only_policy")
        else:
            policy_evidence.update(
                validation_status=policy.validation_status.value, source_backtest_id=policy.source_backtest_id,
                source_backtest_status=policy.source_backtest_status,
            )
        return {
            "schema_version": "localsim_product_authority_evidence_v1",
            "admission_receipt": {
                "receipt_id": self.admission_receipt_id,
                "receipt_hash": self.admission_receipt_hash,
                "payload": self.admission_receipt_payload,
            },
            "runtime_profile": {
                "profile_id": self.runtime_profile.profile_id,
                "profile_hash": self.runtime_profile.profile_hash,
                "profile_version_id": self.runtime_profile_version.profile_version_id,
                "profile_version_hash": self.runtime_profile_version.profile_version_hash,
                "config_sha256": self.runtime_profile_version.config_sha256,
                "validation_evidence": self.runtime_profile_version.validation_evidence,
            },
            "execution_policy": policy_evidence,
            "tail_policy": {
                "policy_version_id": self.tail_policy_version_id,
                "policy_sha256": self.tail_policy_sha256,
                "policy_json": self.tail_policy_json,
            },
        }


class LocalSimProductAuthority:
    """Resolve every non-user product identity from durable repositories."""

    def __init__(
        self,
        *,
        profile_repository: LocalSimRuntimeProfileRepositoryProtocol,
        package_repository: Any | None = None,
        package_service: Any | None = None,
        hmm_authority: HMMSnapshotAuthorityProtocol | None = None,
    ) -> None:
        self.package_repository = package_repository or StrategyPackageRepository()
        self.package_service = package_service or StrategyPackageService(repository=self.package_repository)
        self.profile_repository = profile_repository
        self.hmm_authority = hmm_authority or HMMTrainingService()

    def require_package_identity(self, *, package_id: str, manifest_sha256: str) -> None:
        record = self._package_record(package_id)
        if record.manifest_sha256 != manifest_sha256:
            self._fail(
                "LocalSIM package manifest identity drifted",
                "LOCALSIM_PACKAGE_MANIFEST_MISMATCH",
                package_id=package_id,
                requested_manifest_sha256=manifest_sha256,
                current_manifest_sha256=record.manifest_sha256,
            )
        self._require_package_admission(record)

    def resolve_current_manifest_sha256(self, package_id: str) -> str:
        record = self._package_record(package_id)
        self._require_package_admission(record)
        return str(record.manifest_sha256)

    def selection_controls(self, package_id: str, profile_version_id: str | None) -> dict[str, Any]:
        record = self._package_record(package_id)
        locked = uses_account_decision(record.current_manifest())
        profile = SelectionRuntimeProfile()
        result_identity = None
        if profile_version_id is not None:
            version = self.profile_repository.get_version(profile_version_id)
            if (version.package_id, version.manifest_sha256) != (record.package_id, record.manifest_sha256):
                self._fail("rule version belongs to a different package", "LOCALSIM_RUNTIME_PROFILE_PACKAGE_MISMATCH")
            config = LocalSimRuntimeProfileConfigV1.model_validate(version.config_json)
            # Account-only limits are outside the shared selection schema.
            config = config.model_copy(update={"risk_policy": {
                key: value for key, value in config.risk_policy.items() if key != "max_position_weight"
            }})
            profile = parse_selection_runtime_profile(selection_config_from_localsim_profile(
                config, manifest_sha256=version.manifest_sha256,
            ))
            result_identity = version.config_sha256
        result = selection_controls_view(profile, role_locked=locked, historical_adapter_missing=True)
        result["profile_version_id"] = profile_version_id
        result["profile_sha256"] = result_identity
        return result

    def require_new_release_hmm_admission(
        self, profile_version_id: str, *, historical: bool = False, explicit_plan: bool = False,
    ) -> None:
        version = self.profile_repository.get_version(profile_version_id)
        config = LocalSimRuntimeProfileConfigV1.model_validate(version.config_json)
        if config.hmm.enabled and not (historical and explicit_plan and config.hmm.frozen_versions):
            self._fail(
                "this HMM-enabled rule version lacks admission for a new release",
                "FROZEN_DATASET_HMM_INPUT_UNCOVERED" if historical else "HMM_DAILY_ADMISSION_NOT_AVAILABLE",
                profile_version_id=profile_version_id,
            )

    def validate_and_materialize_config(
        self,
        *,
        package_id: str,
        manifest_sha256: str,
        config: LocalSimRuntimeProfileConfigRequestV1,
    ) -> tuple[LocalSimRuntimeProfileConfigV1, dict[str, Any]]:
        self.require_package_identity(package_id=package_id, manifest_sha256=manifest_sha256)
        controls = config.selection_controls
        if config.hmm.frozen_versions and uses_account_decision(self._package_record(package_id).current_manifest()):
            self._fail("selection controls are locked by the account role contract", "SELECTION_ACCOUNT_ROLE_CONTRACT")
        if controls is not None:
            if config.canonical_pit_authority_profile is None:
                config = LocalSimRuntimeProfileConfigRequestV1.model_validate(
                    migrate_runtime_config_to_canonical_pointer(config.model_dump(mode="json")),
                )
            if uses_account_decision(self._package_record(package_id).current_manifest()):
                self._fail("selection controls are locked by the account role contract", "SELECTION_ACCOUNT_ROLE_CONTRACT")
            controls.require_known_industries()
            controls.require_known_manual_symbols()
            if controls.disable_hmm and config.hmm.enabled:
                config = config.model_copy(update={"hmm": type(config.hmm)(enabled=False)})
            if config.hmm.enabled and not config.hmm.frozen_versions:
                self._fail("new HMM-enabled rules lack daily admission", "HMM_DAILY_ADMISSION_NOT_AVAILABLE")
        hmm_evidence = self._resolve_hmm(config)
        variant_config, variant_evidence = self._resolve_runtime_variant(
            package_id=package_id,
            manifest_sha256=manifest_sha256,
            config=config,
        )
        materialized = config.materialize(runtime_variant_materialized_config=variant_config)
        if controls is not None:
            fee_model_from_localsim_profile(materialized)
            selection_config_from_localsim_profile(materialized, manifest_sha256=manifest_sha256)
        evidence = {
            "schema_version": "localsim_runtime_profile_validation_evidence_v1",
            "package_id": package_id,
            "manifest_sha256": manifest_sha256,
            "hmm_reference": hmm_evidence,
            "runtime_variant": variant_evidence,
            "materialized_config_sha256": canonical_json_sha256(materialized.model_dump(mode="json")),
        }
        return materialized, evidence

    def resolve_replay_preparation(self, *, package_id: str, created_by: str) -> LocalSimResolvedProductAuthorityV1:
        record = self._package_record(package_id)
        receipt = self._admission_receipt(record)
        versions = []
        for profile in self.profile_repository.list_profiles(package_id=package_id, limit=200):
            if profile.status is not LocalSimRuntimeProfileStatus.ACTIVE or profile.manifest_sha256 != record.manifest_sha256:
                continue
            version = next((item for item in self.profile_repository.list_versions(profile_id=profile.profile_id, limit=200)
                            if item.validation_status is LocalSimRuntimeProfileValidationStatus.VALIDATED
                            and item.config_json.get("canonical_pit_authority_profile")), None)
            if version is not None:
                versions.append(version)
        defaults = [item for item in versions
                    if item.config_json.get("metadata", {}).get("default_for_new_replays") is True]
        candidates = defaults or versions[:1]
        if not defaults:
            manifest = record.current_manifest()
            config = manifest.source_evidence.get("localsim_default_profile")
            if config is None and not candidates and uses_account_decision(manifest):
                config = self._verified_account_role_profile(manifest, created_by=created_by)
            if config is not None:
                candidates = [self._materialize_published_profile(record, config, created_by=created_by)]
        if len(candidates) != 1:
            self._fail(
                "LocalSIM preparation requires one published default runtime profile",
                "LOCALSIM_REPLAY_DEFAULT_PROFILE_UNRESOLVED",
                package_id=package_id, profile_version_ids=[item.profile_version_id for item in candidates],
            )
        profile = candidates[0]
        self.require_new_release_hmm_admission(profile.profile_version_id, historical=True)
        fee_model_from_localsim_profile(LocalSimRuntimeProfileConfigV1.model_validate(profile.config_json))
        return self._resolve_product(
            record=record, receipt=receipt, runtime_profile_version_id=profile.profile_version_id,
            execution_policy_version_id=LOCALSIM_TWAP_ONLY_POLICY_VERSION_ID,
        )

    def _materialize_published_profile(self, record, config, *, created_by):
        from .localsim_runtime_profile_service import LocalSimRuntimeProfileService

        service = LocalSimRuntimeProfileService(repository=self.profile_repository, authority=self)
        if not isinstance(config, Mapping):
            self._fail("Published LocalSIM runtime profile must be an object",
                       "LOCALSIM_REPLAY_DEFAULT_PROFILE_INVALID", package_id=record.package_id)
        try:
            requested = LocalSimRuntimeProfileConfigRequestV1.model_validate(
                migrate_runtime_config_to_canonical_pointer(config)
            )
        except ValidationError as exc:
            raise RuntimeConfigInvalidError(
                "Published LocalSIM runtime profile is malformed",
                context={"reason_code": "LOCALSIM_REPLAY_DEFAULT_PROFILE_INVALID", "package_id": record.package_id},
            ) from exc
        requested = requested.model_copy(update={"metadata": {**requested.metadata, "default_for_new_replays": True}})
        fee_model_from_localsim_profile(requested)
        profile = service.create_profile(
            package_id=record.package_id, manifest_sha256=record.manifest_sha256,
            profile_name="策略包默认回放配置", created_by=created_by,
        )
        _, version = service.create_version(
            profile_id=profile.profile_id, expected_profile_version=profile.version,
            config_json=requested.model_dump(mode="json"), created_by=created_by,
        )
        return version

    def _verified_account_role_profile(self, manifest, *, created_by):
        from backend.services.strategy_package.r2719_release import load_signed
        from backend.services.strategy_package.r2719_replay import AUDIT

        clock = "PAY_DATE_BEFORE_ORDERS"
        native = manifest.source_evidence.get("r2719") or {}
        account = native.get("accounts", {}).get(clock)
        if not isinstance(account, Mapping):
            self._fail("Account decision package requires the verified pre-order dividend clock",
                       "LOCALSIM_REPLAY_DEFAULT_PROFILE_UNRESOLVED", package_id=manifest.package_id)
        original = account["original_profile"]
        audit_ref = account["tapes"][AUDIT]
        store = self.package_service.frozen_runtime_self_check.runtime_asset_resolver.asset_store
        audit = json.loads(load_signed(store, audit_ref))
        if audit.get("status") != "PASS_NATIVE_SCENARIO_ACCOUNT":
            self._fail("Account decision source audit has not passed", "LOCALSIM_REPLAY_DEFAULT_PROFILE_INVALID",
                       package_id=manifest.package_id)
        config = {key: original[key] for key in ("strategy_config", "portfolio_policy")}
        strategy = config["strategy_config"]
        if strategy["dividend_settlement"] != clock:
            self._fail("Account decision strategy clock conflicts with its source",
                       "LOCALSIM_REPLAY_DEFAULT_PROFILE_INVALID", package_id=manifest.package_id)
        exchange = original["execution_policy"]["exchange"]
        requested = LocalSimRuntimeProfileConfigRequestV1(
            daily_strategy={"strategy_id": "score_weighted_topk_dropout_v2",
                            "strategy_version": manifest.package_version, "top_k": config["portfolio_policy"]["topk"]},
            hmm={"enabled": False},
            risk_policy={"enabled": strategy["params"]["risk_policy_enabled"]},
            fee_policy={key: exchange[key] for key in ("open_cost", "close_cost", "min_cost")},
        )
        fee_model_from_localsim_profile(requested)
        variant = self.package_repository.save_runtime_variant(build_runtime_variant(
            manifest, variant_name="LocalSIM 分角色默认配置", variant_kind=RuntimeVariantKind.COMBINED,
            variant_config=config, validation_status=RuntimeVariantValidationStatus.VALIDATION_PASSED,
            validation_evidence={
                "scope": "verified_account_profile_projection", "source_profile_sha256": canonical_json_sha256(original),
                "source_audit_sha256": audit_ref["sha256"], "dividend_settlement": clock,
            },
            created_by=created_by,
        ))
        return {**requested.model_dump(mode="json"), "runtime_variant_id": variant.variant_id,
                "runtime_variant_hash": variant.variant_hash}

    def resolve_product(
        self,
        *,
        package_id: str,
        runtime_profile_version_id: str,
        execution_policy_version_id: str | None = None,
        planned_historical: bool = False,
    ) -> LocalSimResolvedProductAuthorityV1:
        # A new product resolves the current TWAP policy. Continuation callers supply
        # the already sealed execution-policy identity of the previous release.
        if execution_policy_version_id is None:
            self.require_new_release_hmm_admission(
                runtime_profile_version_id, historical=planned_historical, explicit_plan=planned_historical,
            )
            execution_policy_version_id = LOCALSIM_TWAP_ONLY_POLICY_VERSION_ID
        record = self._package_record(package_id)
        return self._resolve_product(
            record=record, receipt=self._admission_receipt(record),
            runtime_profile_version_id=runtime_profile_version_id,
            execution_policy_version_id=execution_policy_version_id,
        )

    def _resolve_product(self, *, record, receipt, runtime_profile_version_id, execution_policy_version_id):
        admission_receipt_id, admission_hash, admission_payload = receipt
        profile_version = self.profile_repository.get_version(runtime_profile_version_id)
        profile = self.profile_repository.get_profile(profile_version.profile_id)
        if profile.status is not LocalSimRuntimeProfileStatus.ACTIVE:
            self._fail("LocalSIM runtime profile is retired", "LOCALSIM_RUNTIME_PROFILE_RETIRED")
        if profile_version.validation_status is not LocalSimRuntimeProfileValidationStatus.VALIDATED:
            self._fail("LocalSIM runtime profile version is not validated", "LOCALSIM_RUNTIME_PROFILE_NOT_VALIDATED")
        expected = (record.package_id, record.manifest_sha256)
        if (profile.package_id, profile.manifest_sha256) != expected or (
            profile_version.package_id,
            profile_version.manifest_sha256,
        ) != expected:
            self._fail(
                "LocalSIM runtime profile is not bound to the requested package identity",
                "LOCALSIM_RUNTIME_PROFILE_PACKAGE_MISMATCH",
            )

        policy = self._resolve_execution_policy(record, execution_policy_version_id)
        tail_json = _tail_policy_snapshot(policy.policy_json)
        tail_hash = canonical_json_sha256(tail_json)
        return LocalSimResolvedProductAuthorityV1(
            package_id=record.package_id,
            manifest_sha256=record.manifest_sha256,
            admission_receipt_id=admission_receipt_id,
            admission_receipt_hash=admission_hash,
            admission_receipt_payload=admission_payload,
            runtime_profile=profile,
            runtime_profile_version=profile_version,
            execution_policy=policy,
            tail_policy_version_id=f"lstail_{tail_hash[:16]}",
            tail_policy_sha256=tail_hash,
            tail_policy_json=tail_json,
        )

    def _resolve_execution_policy(self, record, execution_policy_version_id):
        if execution_policy_version_id == LOCALSIM_TWAP_ONLY_POLICY_VERSION_ID:
            snapshot = local_sim_twap_only_policy_snapshot()
            return LocalSimPlatformTwapPolicy(snapshot["policy_version_id"], snapshot["policy_sha256"], snapshot["policy_json"])
        package_id = record.package_id
        policy = self.package_repository.get_execution_policy(package_id, execution_policy_version_id)
        if policy.package_id != package_id or policy.manifest_sha256 != record.manifest_sha256:
            self._fail(
                "LocalSIM execution policy is not bound to the requested package identity",
                "LOCALSIM_EXECUTION_POLICY_PACKAGE_MISMATCH",
            )
        if policy.validation_status is not ExecutionPolicyValidationStatus.BACKTEST_VALIDATED:
            self._fail("LocalSIM execution policy is not validated", "LOCALSIM_EXECUTION_POLICY_NOT_VALIDATED")
        if str(policy.algo_code or "").strip().upper() != "TWAP":
            self._fail(
                "LocalSIM effective execution policy must be TWAP",
                "LOCALSIM_TWAP_ONLY_POLICY_REQUIRED",
                execution_policy_version_id=execution_policy_version_id,
                algo_code=policy.algo_code,
            )
        return policy

    def _package_record(self, package_id: str) -> Any:
        record = self.package_repository.get(package_id)
        if record.package_status is PackageStatus.RETIRED:
            self._fail("retired StrategyPackage cannot create a LocalSIM product", "LOCALSIM_PACKAGE_RETIRED")
        return record

    def _require_package_admission(self, record: Any) -> dict[str, Any]:
        admission = self.package_service.paper_simulation_admission(record.package_id, governance_limit=0, consumer="localsim")
        if admission.get("manifest_sha256") != record.manifest_sha256:
            self._fail("StrategyPackage admission manifest drifted", "LOCALSIM_PACKAGE_ADMISSION_DRIFT")
        if not admission.get("paper_simulation_allowed"):
            self._fail(
                "StrategyPackage is not eligible for LocalSIM",
                "LOCALSIM_PACKAGE_ADMISSION_BLOCKED",
                blockers=list(admission.get("blockers") or []),
            )
        return admission

    def _admission_receipt(self, record: Any) -> tuple[str, str, dict[str, Any]]:
        admission = self._require_package_admission(record)
        events = self.package_repository.list_status_events(record.package_id, limit=200)
        matching = [event for event in events if event.to_status is record.package_status]
        if not matching:
            self._fail(
                "StrategyPackage current status has no durable status event",
                "LOCALSIM_PACKAGE_STATUS_EVENT_MISSING",
            )
        status_event = matching[-1]
        event_context = dict(status_event.context)
        rollback = event_context.pop("rollback_restore", None)
        if rollback is not None:
            # The package status event owns the old manifest. The runtime release binds its identity.
            event_context["rollback_restore_sha256"] = canonical_json_sha256(rollback)
        asset = dict(admission.get("asset_eligibility") or {})
        checks = []
        for check in asset.get("checks") or []:
            name = check.get("name")
            context = dict(check.get("context") or {})
            # Multi-alpha diagnostics identify which backend was checked.
            # The release must not carry a broker binding under that key.
            if str(name or "").startswith("multi_alpha_") and context.get("broker_backend") == "local_sim":
                context["checked_broker_backend"] = context.pop("broker_backend")
            checks.append(
                {
                    "name": name,
                    "status": check.get("status"),
                    "severity": check.get("severity"),
                    "context": context,
                }
            )
        payload = {
            "schema_version": LOCALSIM_ADMISSION_RECEIPT_SCHEMA,
            "package_id": record.package_id,
            "manifest_sha256": record.manifest_sha256,
            "package_status": record.package_status.value,
            "status_event": {
                "from_status": status_event.from_status.value if status_event.from_status else None,
                "to_status": status_event.to_status.value,
                "reason": status_event.reason,
                "context": event_context,
                "created_at": _iso_utc(status_event.created_at),
            },
            "asset_eligibility": {
                "manifest_sha256": asset.get("manifest_sha256"),
                "alpha_core_sha256": asset.get("alpha_core_sha256"),
                "eligible": bool(asset.get("eligible")),
                "status": asset.get("status"),
                "blockers": sorted(str(item) for item in asset.get("blockers") or []),
                "checks": checks,
            },
        }
        digest = canonical_json_sha256(payload)
        return f"lsadm_{digest[:16]}", digest, payload

    def _resolve_hmm(self, config: LocalSimRuntimeProfileConfigRequestV1) -> dict[str, Any]:
        if not config.hmm.enabled:
            return {"enabled": False, "reference_sha256": canonical_json_sha256({"enabled": False})}
        snapshot_id = str(config.hmm.snapshot_id)
        if config.hmm.model_version != snapshot_id:
            self._fail(
                "HMM model_version must identify the exact immutable snapshot",
                "LOCALSIM_HMM_MODEL_VERSION_MISMATCH",
            )
        snapshot = self.hmm_authority.get_snapshot(snapshot_id)
        if snapshot is None:
            self._fail("HMM snapshot does not exist", "LOCALSIM_HMM_SNAPSHOT_MISSING", snapshot_id=snapshot_id)
        status = str(snapshot.get("status") or "").strip().casefold()
        if status not in _HMM_READY_STATUSES:
            self._fail(
                "HMM snapshot is not ready",
                "LOCALSIM_HMM_SNAPSHOT_NOT_READY",
                snapshot_id=snapshot_id,
                snapshot_status=snapshot.get("status"),
            )
        config_id = str(snapshot.get("config_id") or "").strip()
        hmm_config = self.hmm_authority.get_config(config_id) if config_id else None
        if hmm_config is None:
            self._fail("HMM snapshot config does not exist", "LOCALSIM_HMM_CONFIG_MISSING", config_id=config_id)
        config_json = hmm_config.get("config_json") or {}
        presets = config_json.get("signal_presets") if isinstance(config_json, Mapping) else None
        preset = str(config.hmm.preset)
        if isinstance(presets, Mapping) and presets and preset not in presets:
            self._fail(
                "HMM preset does not exist in the snapshot config",
                "LOCALSIM_HMM_PRESET_MISSING",
                preset=preset,
            )
        reference = {
            "enabled": True,
            "snapshot_id": snapshot_id,
            "model_version": snapshot_id,
            "preset": preset,
            "config_id": config_id,
            "snapshot_status": snapshot.get("status"),
            "trained_at": _json_time(snapshot.get("trained_at")),
            "sector_count": snapshot.get("sector_count"),
            "metrics_sha256": canonical_json_sha256(snapshot.get("metrics_json") or {}),
            "config_sha256": canonical_json_sha256(config_json),
        }
        return {**reference, "reference_sha256": canonical_json_sha256(reference)}

    def _resolve_runtime_variant(
        self,
        *,
        package_id: str,
        manifest_sha256: str,
        config: LocalSimRuntimeProfileConfigRequestV1,
    ) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        if config.runtime_variant_id is None:
            return None, {"present": False}
        variant = self.package_repository.get_runtime_variant(package_id, config.runtime_variant_id)
        if variant.package_id != package_id or variant.manifest_sha256 != manifest_sha256:
            self._fail("runtime variant package identity mismatch", "LOCALSIM_RUNTIME_VARIANT_PACKAGE_MISMATCH")
        if variant.validation_status is not RuntimeVariantValidationStatus.VALIDATION_PASSED:
            self._fail("runtime variant is not validated", "LOCALSIM_RUNTIME_VARIANT_NOT_VALIDATED")
        if variant.variant_hash != config.runtime_variant_hash:
            self._fail("runtime variant hash drifted", "LOCALSIM_RUNTIME_VARIANT_HASH_MISMATCH")
        unknown = sorted(set(variant.variant_config).difference(_RUNTIME_VARIANT_ALLOWED_KEYS))
        if unknown:
            self._fail(
                "runtime variant contains fields outside LocalSIM profile authority",
                "LOCALSIM_RUNTIME_VARIANT_FIELDS_FORBIDDEN",
                forbidden_fields=unknown,
            )
        materialized = dict(variant.variant_config)
        return materialized, {
            "present": True,
            "variant_id": variant.variant_id,
            "variant_hash": variant.variant_hash,
            "validation_status": variant.validation_status.value,
            "validation_evidence_sha256": canonical_json_sha256(variant.validation_evidence),
            "materialized_config_sha256": canonical_json_sha256(materialized),
        }

    @staticmethod
    def _fail(message: str, reason_code: str, **context: Any) -> None:
        raise RuntimeConfigInvalidError(message, context={"reason_code": reason_code, **context})


def _tail_policy_snapshot(policy_json: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": LOCALSIM_TAIL_POLICY_SCHEMA,
        "algo_code": "TWAP",
        "unfilled_handler": policy_json.get("unfilled_handler") or "default_fail_fast",
        "unfilled_handler_params": dict(policy_json.get("unfilled_handler_params") or {}),
        "fallback_policy": dict(policy_json.get("fallback_policy") or {}),
    }


def _iso_utc(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise RuntimeConfigInvalidError(
            "StrategyPackage status event timestamp is not timezone-aware",
            context={"reason_code": "LOCALSIM_PACKAGE_STATUS_EVENT_TIME_INVALID"},
        )
    return value.astimezone(UTC).isoformat()


def _json_time(value: Any) -> Any:
    if isinstance(value, datetime):
        return _iso_utc(value)
    return value
