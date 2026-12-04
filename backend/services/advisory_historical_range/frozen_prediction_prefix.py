"""Frozen QE prefix used with post-release database model inputs."""
from __future__ import annotations

from datetime import date
import hashlib
import json
import os
from pathlib import Path

import pandas as pd

from backend.data_service.frozen_dataset import inside
from backend.infra.wsl_qlib_runner import win_to_wsl_path
from backend.services.dataset_release.canonical_stock_transformer import qfq_denominator_authority_from_mapping
from backend.services.dataset_release.cas_store import CASRef
from backend.services.dataset_release.profile import load_dataset_profile

from .input_source_plan import SourcePlanError

PRICE_FIELDS = ("open", "high", "low", "close", "volume", "amount", "factor")


def _read_sealed_json(root: Path, reference):
    ref = CASRef.from_value(reference)
    canonical = CASRef.from_value(ref.sha256).relative_path
    if ref.relative_path != canonical or not 0 < ref.size <= 32 * 1024**2:
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_REFERENCE_INVALID", owner="Data")
    with inside(root, canonical).open("rb") as stream:
        data = stream.read(ref.size + 1)
    if len(data) != ref.size or hashlib.sha256(data).hexdigest() != ref.sha256:
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_MISMATCH", owner="Data")
    return json.loads(data)


def _release_price_basis(dataset, cutoff: date):
    manifest = json.loads(dataset.file("manifest").read_bytes())
    source = manifest.get("source_contract") or {}
    pin = manifest["components"].get("reports__monthly_candidate_build_evidence.json")
    if not pin or str(cutoff) != manifest.get("cutoff_trade_date") or not source.get("artifact_ready_content_root"):
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_UNAVAILABLE", owner="Data", cutoff=str(cutoff))
    report_bytes = inside(dataset.root, pin["path"]).read_bytes()
    if hashlib.sha256(report_bytes).hexdigest() != pin["sha256"]:
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_MISMATCH", owner="Data", cutoff=str(cutoff))
    report = json.loads(report_bytes)
    config = Path(__file__).resolve().parents[3] / "configs/datasets/qe_backtest_monthly_v1.yaml"
    control_root = str(load_dataset_profile(config).control_root)
    control = Path(control_root if os.name == "nt" else win_to_wsl_path(control_root))
    sealed = _read_sealed_json(control, report["source_stage_receipt_ref"])
    contract = _read_sealed_json(control, sealed["artifact_ready_contract_ref"])
    if (sealed.get("official_cutoff") != str(cutoff) or contract.get("cutoff") != str(cutoff)
            or any(contract.get(key) != source.get(key)
                   for key in ("source_content_root", "artifact_ready_content_root", "pit_snapshot_digest"))):
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_MISMATCH", owner="Data", cutoff=str(cutoff))
    authority = qfq_denominator_authority_from_mapping(
        _read_sealed_json(control, contract["qfq_denominator_authority_ref"]), expected_cutoff=cutoff,
        expected_pit_spans_sha256=source["pit_snapshot_digest"],
    )
    if authority.digest != contract.get("qfq_denominator_authority_digest"):
        raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_MISMATCH", owner="Data", cutoff=str(cutoff))
    return pd.Series(dict(authority.values), dtype="float64"), authority.digest


class FrozenPredictionPrefix:
    def __init__(self, dataset, cutoff: date, suffix_start: date):
        if suffix_start <= cutoff:
            raise SourcePlanError("SOURCE_PREDICTION_SUFFIX_BOUNDARY_INVALID", owner="Data")
        self.dataset = dataset
        self.cutoff = cutoff
        self.suffix_start = suffix_start
        self.denominators, self.basis_sha256 = _release_price_basis(dataset, cutoff)
        self._columns: dict[str, list[str]] = {}

    def columns(self, component):
        if component not in self._columns:
            with pd.HDFStore(self.dataset.file(component), mode="r") as store:
                self._columns[component] = list(store.get_storer("data").non_index_axes[0][1])
        return self._columns[component]

    def fields(self, component, members, start, end):
        return self.dataset.h5(component, members, start, end, self.columns(component))

    def prices(self, members, start, end):
        frame = self.dataset.h5("daily_pv", members, start, end, list(PRICE_FIELDS))
        return self.validate_prices(frame)

    def validate_prices(self, frame):
        if not frame.empty:
            factors = frame["factor"]
            if ((factors <= 0) & factors.notna()).any() or not set(
                frame.index.get_level_values("instrument")
            ).issubset(self.denominators.index):
                raise SourcePlanError("SOURCE_FROZEN_PRICE_BASIS_MISMATCH", owner="Data")
        return frame

    def receipt(self):
        self.dataset.assert_unchanged()
        return {"file_binding_hash": self.dataset.identity, "file_cutoff": str(self.cutoff),
                "database_earliest_date": str(self.suffix_start), "qfq_basis_sha256": self.basis_sha256}

    def split(self, prefix_reader, suffix_reader, members, start, end):
        frames = []
        if start <= self.cutoff:
            frames.append(prefix_reader(members, start, min(end, self.cutoff)))
        if end >= self.suffix_start:
            frames.append(suffix_reader(members, max(start, self.suffix_start), end))
        nonempty = [frame for frame in frames if not frame.empty]
        return pd.concat(nonempty, copy=False) if len(nonempty) > 1 else (nonempty or frames)[0]
