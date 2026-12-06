"""Registration and historical readback for the exact verified R2719 source."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

from backend.services.trading_core.errors import DataUnavailableError, InvalidStateTransitionError, PackageAssetInvalidError

from .frozen_runtime_self_check import runtime_asset_admission_status, runtime_asset_closure_sha256
from .manifest import freeze_manifest
from .models import (
    AlphaCombinationPolicy,
    AlphaComponent,
    AlphaMode,
    BacktestSummary,
    FactorAsset,
    ModelAsset,
    RuntimeAssetManifest,
    SourceType,
    StrategyPackageManifest,
    StrategyPackageSource,
)
from .package_asset import StrategyPackageAssetRecord, StrategyPackageAssetType
from .package_asset_store import PackageAssetStore
from .r2719_policy import R2719_COMBINATION, R2719_ROLES as ROLES
from .r2719_replay import DATASET_MANIFEST, PARENTS, RECORDERS, TAPE_NAMES, original_signal_day, read_account_day, validate_account_tapes
from .runtime_variant import RuntimeVariantKind, build_runtime_variant, canonical_json_sha256
from .validators import StrategyPackageValidator


RELEASE_SHA256 = "db312fff3648e819243e59b5cefe1be2f994b8009cbfdf6874f969244c3338fd"
GRAPH_INDUSTRY_VOCABULARY_SHA256 = "4af4546227e659d1912743607503adf11b3f1a4dbf02a9529cb04ee985893bb7"


@dataclass(frozen=True)
class R2719Release:
    manifest: StrategyPackageManifest
    assets: tuple[StrategyPackageAssetRecord, ...]
    original_profiles: Mapping[str, dict[str, Any]]


def load_signed(store: PackageAssetStore, pointer: Mapping[str, Any]) -> bytes:
    blob = store.get(pointer["asset_ref"])
    if len(blob) != pointer["size_bytes"] or hashlib.sha256(blob).hexdigest() != pointer["sha256"]:
        raise PackageAssetInvalidError("R2719 content does not match its frozen identity", context={"asset_ref": pointer["asset_ref"]})
    return blob


def _tapes(store: PackageAssetStore, account: Mapping[str, Any]) -> dict[str, bytes]:
    if set(account["tapes"]) != set(TAPE_NAMES):
        raise PackageAssetInvalidError("R2719 lacks the complete original account tapes")
    return {name: load_signed(store, account["tapes"][name]) for name in TAPE_NAMES}


def _core_records(manifest: StrategyPackageManifest, store: PackageAssetStore) -> tuple[StrategyPackageAssetRecord, ...]:
    typed_assets = [(StrategyPackageAssetType.FACTOR_CODE, factor) for factor in manifest.factor_set]
    for model in manifest.model_asset:
        if {item.module_name for item in model.model_code_assets} != {
            "qe_custom_loaders", "model" if model.model_type == "LSTM" else "r2195_gat_source",
        } or model.preprocessor_asset is None:
            raise PackageAssetInvalidError("R2719 each frozen model needs original source and fitted processor")
        typed_assets.extend((
            (StrategyPackageAssetType.MODEL_WEIGHT, model),
            (StrategyPackageAssetType.PREPROCESSOR, model.preprocessor_asset),
        ))
        typed_assets.extend((StrategyPackageAssetType.MODEL_CODE, code) for code in model.model_code_assets)
    if manifest.runtime_assets and manifest.runtime_assets.alpha158.enabled:
        typed_assets.append((StrategyPackageAssetType.FACTOR_SCHEMA, manifest.runtime_assets.alpha158))
    rows = {}
    for kind, asset in typed_assets:
        if not (asset.asset_ref and asset.sha256 and asset.size_bytes):
            raise PackageAssetInvalidError("R2719 package asset is incomplete", context={"type": kind.value})
        store.verify(asset.asset_ref, sha256=asset.sha256, size_bytes=asset.size_bytes)
        rows[kind, asset.asset_ref] = StrategyPackageAssetRecord(
            package_id=manifest.package_id, asset_type=kind, asset_ref=asset.asset_ref,
            asset_sha256=asset.sha256, asset_size_bytes=asset.size_bytes, source_uri=asset.source_uri,
        )
    return tuple(rows.values())


def prepare_release(bundle: Mapping[str, Any], *, store: PackageAssetStore) -> R2719Release:
    """Build a deterministic alpha core from an operator-published native bundle."""
    seal = canonical_json_sha256(bundle)
    if seal != RELEASE_SHA256:
        raise PackageAssetInvalidError("R2719 bundle differs from the verified release", context={"bundle_sha256": seal})
    if bundle["dataset_manifest"] != DATASET_MANIFEST or set(bundle["accounts"]) != set(RECORDERS):
        raise PackageAssetInvalidError("R2719 bundle must bind the original 772 release and both dividend clocks")
    if set(bundle["roles"]) != set(ROLES):
        raise PackageAssetInvalidError("R2719 requires both LSTM roles and each of its three original graph roles")
    factors = [FactorAsset.model_validate(row) for row in bundle["factors"]]
    models, alpha = [], []
    role_map = {}
    for role in ROLES:
        entry = bundle["roles"][role]
        model = ModelAsset.model_validate(entry["model_asset"])
        if model.model_id != role or len(entry["feature_order"]) != (43 if role.endswith(("2026", "2024")) else 14):
            raise PackageAssetInvalidError("R2719 frozen model role or feature width is incorrect", context={"role": role})
        if not set(entry["factor_ids"]) <= {factor.factor_id for factor in factors}:
            raise PackageAssetInvalidError("R2719 model references unknown factors", context={"role": role})
        models.append(model)
        alpha.append(AlphaComponent(
            alpha_id=role, alpha_name=role, component_weight=1.0, model_id=role, model_ref=model.asset_ref,
            factor_ids=entry["factor_ids"], holding_period=f"H{entry['label_horizon']}", rebalance_frequency="1day",
            score_direction="higher_better", score_normalization="original_native_scores",
        ))
        role_map[role] = {key: value for key, value in entry.items() if key != "model_asset"}

    clocks = {}
    for clock, account in bundle["accounts"].items():
        counts = validate_account_tapes(_tapes(store, account), clock=clock, recorder=account["recorder"])
        clocks[clock] = {**account, "validated_counts": counts}
    source_id = f"qe_r2719_verified_{seal[:24]}"
    manifest = freeze_manifest(StrategyPackageManifest(
        package_id=f"pkg_r2719_{seal[:24]}", package_name="旧 #9 R2719", package_version="1.0.0",
        source=StrategyPackageSource(source_type=SourceType.VERIFIED_QE_REPLAY, source_id=source_id,
                                     created_at=datetime(2026, 12, 2, tzinfo=timezone.utc)),
        alpha_mode=AlphaMode.MULTI_ALPHA, alpha_components=alpha,
        alpha_combination_policy=AlphaCombinationPolicy(method=R2719_COMBINATION, conflict_resolution="account_order"),
        factor_set=factors, model_asset=models, runtime_assets=RuntimeAssetManifest.model_validate(bundle["runtime_assets"]),
        backtest_summary=BacktestSummary(n_trading_days=196, raw_metrics={
            clock: item["economic_segments"] for clock, item in clocks.items()
        }),
        source_evidence={"r2719": {"bundle_sha256": seal, "roles": role_map, "accounts": clocks,
                                   "dataset_manifest_sha256": DATASET_MANIFEST, "native_program": bundle["native_program"]}},
    ))
    StrategyPackageValidator().validate_manifest(manifest)
    for pointer in bundle["native_program"].values():
        store.verify(pointer["asset_ref"], sha256=pointer["sha256"], size_bytes=pointer["size_bytes"])
    graph_vocab = Path(__file__).with_name("r2719_graph_industry_vocabulary.json")
    data = json.loads(graph_vocab.read_bytes())
    encoded = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    blob = store.put(encoded, kind="graph_industry_vocabulary", sha256=GRAPH_INDUSTRY_VOCABULARY_SHA256)
    pointer = {"asset_ref": blob.uri, "sha256": blob.sha256, "size_bytes": blob.size_bytes}
    manifest = freeze_manifest(manifest.model_copy(update={
        "manifest_sha256": None,
        "source_evidence": {
            **manifest.source_evidence, "account_decision_input_assets": {"graph_industry_vocabulary": pointer},
        },
    }))
    profiles = {clock: account["original_profile"] for clock, account in clocks.items()}
    return R2719Release(manifest, _core_records(manifest, store), profiles)


def register_release(
    release: R2719Release,
    repository,
    *,
    admit_assets: Callable[[StrategyPackageManifest], StrategyPackageManifest],
    created_by: str,
):
    source = release.manifest.source
    assets = list(release.assets)
    record = repository.find_by_source_version(
        source_type=source.source_type.value, source_id=source.source_id, loop_id=source.loop_id,
        package_version=release.manifest.package_version,
    )
    if record is None:
        admitted = admit_assets(release.manifest)
        record = repository.save_manifest_with_assets(admitted, assets)
    manifest = record.current_manifest()
    input_assets = release.manifest.source_evidence["account_decision_input_assets"]
    existing_input_assets = manifest.source_evidence.get("account_decision_input_assets")
    if existing_input_assets is None:
        manifest = freeze_manifest(manifest.model_copy(update={
            "manifest_sha256": None,
            "source_evidence": {**manifest.source_evidence, "account_decision_input_assets": input_assets},
        }))
    if (manifest.source_evidence.get("r2719") != release.manifest.source_evidence["r2719"]
            or runtime_asset_closure_sha256(manifest) != runtime_asset_closure_sha256(release.manifest)):
        raise PackageAssetInvalidError("Existing package source differs from the verified R2719 bundle")
    if not runtime_asset_admission_status(manifest)[0]:
        # Releases registered before role-aware admission keep their package/source identity.
        admitted = admit_assets(manifest)
        try:
            record = repository.backfill_frozen_manifest_assets(
                manifest.package_id, frozen_manifest=admitted, assets=assets,
                operator=created_by, expected_old_manifest_sha256=record.manifest_sha256,
            )
        except InvalidStateTransitionError as exc:
            if exc.context.get("reason_code") != "strategy_package_asset_backfill_cas_mismatch":
                raise
            record = repository.get(manifest.package_id)
            if record.manifest_sha256 != admitted.manifest_sha256:
                raise
        manifest = record.current_manifest()
    evidence = manifest.source_evidence["r2719"]
    evidence_pointers = dict(evidence["native_program"])
    evidence_pointers.update(input_assets)
    for clock, account in evidence["accounts"].items():
        evidence_pointers[f"{clock}/validation"] = account["original_validation"]
        evidence_pointers.update({f"{clock}/{name}": pointer for name, pointer in account["tapes"].items()})
    written = set()
    for name, pointer in evidence_pointers.items():
        if pointer["asset_ref"] in written:
            continue
        _register_evidence(repository, package_id=manifest.package_id, name=name, pointer=pointer)
        written.add(pointer["asset_ref"])
    variants = {}
    for clock, config in release.original_profiles.items():
        variant = build_runtime_variant(manifest, variant_name=f"R2719 {clock}", variant_kind=RuntimeVariantKind.COMBINED,
                                        variant_config=config, created_by=created_by)
        variants[clock] = repository.save_runtime_variant(variant)
    return record, variants


def _register_evidence(repository, *, package_id: str, name: str, pointer: Mapping[str, Any]):
    repository.save_package_asset(StrategyPackageAssetRecord(
        package_id=package_id, asset_type=StrategyPackageAssetType.PROTECTED_LEDGER_EVIDENCE,
        asset_ref=pointer["asset_ref"], asset_sha256=pointer["sha256"], asset_size_bytes=pointer["size_bytes"],
        metadata={"native_r2719_evidence": name},
    ))


def read_original_day(manifest: StrategyPackageManifest, store: PackageAssetStore, *, clock: str, day: date):
    evidence = manifest.source_evidence.get("r2719")
    if manifest.source.source_type != SourceType.VERIFIED_QE_REPLAY or not evidence or clock not in RECORDERS:
        raise DataUnavailableError("Package has no original R2719 account for this clock", context={"clock": clock})
    account = evidence["accounts"][clock]
    return {"package_id": manifest.package_id, "source_id": manifest.source.source_id, "manifest_sha256": manifest.manifest_sha256,
            "dataset_manifest": DATASET_MANIFEST,
            **read_account_day(_tapes(store, account), clock=clock, recorder=account["recorder"], day=day)}


def read_original_clock(manifest: StrategyPackageManifest, store: PackageAssetStore, *, clock: str, trade_date: date) -> date:
    evidence = manifest.source_evidence.get("r2719")
    if manifest.source.source_type != SourceType.VERIFIED_QE_REPLAY or not evidence or clock not in RECORDERS:
        raise DataUnavailableError("Package has no verified R2719 signal clock", context={"clock": clock})
    tape = load_signed(store, evidence["accounts"][clock]["tapes"][PARENTS])
    return original_signal_day(tape, trade_date=trade_date)
