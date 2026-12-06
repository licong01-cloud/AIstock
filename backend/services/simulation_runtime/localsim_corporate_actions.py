"""Freeze company-action inputs once when a LocalSIM replay is prepared."""

from __future__ import annotations

import re
from contextlib import closing
from copy import deepcopy
from datetime import date

from backend.data_service.frozen_dataset import (
    FrozenDataset,
    FrozenDatasetError,
    digest,
    extend_corporate_action_binding,
)
from backend.services.dataset_release.canonical import canonical_json_bytes
from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
from backend.services.trading_core.corporate_action_source import (
    ASSET_ID,
    SUPPLEMENT_KEY,
    build_distribution_asset,
    frozen_distribution_index,
    read_distribution_rows,
)

_A_SHARE = re.compile(r"(?:6\d{5}\.SH|[03]\d{5}\.SZ|[489]\d{5}\.BJ)")


def bind_corporate_actions(
    binding: dict, *, start: date, run_id: str, consumer_scope: str = "LOCALSIM",
) -> dict:
    """Prefer the published component. Prepare a sealed sidecar for older releases."""
    profile = binding["profile"]
    cutoff = date.fromisoformat(profile["cutoff"])
    if start > cutoff:
        return binding

    bound = extend_corporate_action_binding(binding, allow_unpublished=True)
    with closing(FrozenDataset(bound, consumer_scope=consumer_scope, run_id=run_id)) as dataset:
        if ASSET_ID in bound["files"] or SUPPLEMENT_KEY in bound:
            (first, last, _, _), _ = frozen_distribution_index(dataset)
            if first <= start and cutoff <= last:
                return bound
            raise FrozenDatasetError("corporate distribution source does not cover the frozen market dates",
                                     component=ASSET_ID, start=str(start), cutoff=str(cutoff))

        catalog = "minute_provider_catalog"
        codes = {
            code
            for line in dataset.file(catalog).read_text(encoding="utf-8-sig").splitlines()
            if line.strip() and _A_SHARE.fullmatch(code := line.split()[0])
        }
        if not codes:
            raise FrozenDatasetError("frozen security catalog is empty", component=ASSET_ID)
        try:
            rows = read_distribution_rows(start, cutoff, codes)
            asset = build_distribution_asset(
                manifest_sha256=profile["components"]["dataset_manifest_sha256"],
                start=start, end=cutoff, rows=rows,
            )
        except ValueError as exc:
            raise FrozenDatasetError("LocalSIM corporate distribution source could not be sealed",
                                     component=ASSET_ID, detail=str(exc)) from exc
        asset["security_catalog_sha256"] = bound["files"][catalog]["sha256"]
        dataset.assert_unchanged()

    blob = LocalPackageAssetStore().put(canonical_json_bytes(asset), kind=ASSET_ID)
    updated = deepcopy({key: value for key, value in bound.items() if key != "binding_hash"})
    updated[SUPPLEMENT_KEY] = {
        "uri": blob.uri,
        "sha256": blob.sha256,
        "size": blob.size_bytes,
        "coverage": [str(start), str(cutoff)],
        "security_catalog_sha256": asset["security_catalog_sha256"],
    }
    return {**updated, "binding_hash": digest(updated)}
