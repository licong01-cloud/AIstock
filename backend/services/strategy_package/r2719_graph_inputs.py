"""Role input preparation for R2719's graph and industry breadth comparison."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
import json
from math import isfinite
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd

from backend.data_service.frozen_dataset import FrozenDataset
from backend.services.dataset_release.shared_sector_context import load_release_sw_l2_code_map
from backend.services.trading_core.errors import DataUnavailableError, PackageAssetInvalidError

from .account_decision_contract import account_decision_roles
from .models import StrategyPackageManifest
from .package_asset_store import PackageAssetStore
from .r2719_policy import GraphPair


@dataclass(frozen=True)
class GraphIndustryVocabulary:
    model_sha256: str
    missing_id: int
    canonical_to_embedding: Mapping[str, int]

    def __post_init__(self) -> None:
        codes = dict(self.canonical_to_embedding)
        if (
            not codes or len(self.model_sha256) != 64
            or any(c not in "0123456789abcdef" for c in self.model_sha256)
            or type(self.missing_id) is not int or self.missing_id <= 0
            or any(not code or type(index) is not int or not 0 <= index < self.missing_id
                   for code, index in codes.items())
            or len(set(codes.values())) != len(codes)
        ):
            raise DataUnavailableError("R2719 requires a validated fitted industry vocabulary")
        object.__setattr__(self, "canonical_to_embedding", MappingProxyType(codes))

    def project(self, codes: Sequence[str | None], *, model_sha256: str) -> np.ndarray:
        if model_sha256 != self.model_sha256:
            raise DataUnavailableError("R2719 industry vocabulary belongs to a different model state")
        try:
            return np.fromiter(
                (self.missing_id if code is None else self.canonical_to_embedding[code] for code in codes),
                dtype=np.int64, count=len(codes),
            )
        except KeyError as exc:
            raise DataUnavailableError("R2719 encountered an industry outside the fitted model vocabulary",
                                       context={"canonical_l2_code": exc.args[0]}) from exc


def read_graph_industry_vocabularies(
    manifest: StrategyPackageManifest, store: PackageAssetStore,
) -> dict[str, GraphIndustryVocabulary]:
    from .r2719_release import load_signed

    pointer = (manifest.source_evidence.get("account_decision_input_assets") or {}).get("graph_industry_vocabulary")
    if not isinstance(pointer, dict):
        raise PackageAssetInvalidError("Account decision package is missing its fitted graph industry vocabulary")
    expected_models = {role.component_id: role.model.sha256 for role in account_decision_roles(manifest)
                       if role.model.model_type == "GAT"}
    try:
        data = json.loads(load_signed(store, pointer))
        if (data["schema_version"] != "account_decision_graph_industry_vocab_v1"
                or data["model_states"] != expected_models
                or data["training_dataset_sha256"] != manifest.source_evidence["r2719"]["dataset_manifest_sha256"]):
            raise ValueError("Vocabulary provenance differs from the package's fitted graph models")
        return {role: GraphIndustryVocabulary(sha, data["missing_id"], data["canonical_to_embedding"])
                for role, sha in expected_models.items()}
    except (TypeError, ValueError, KeyError, DataUnavailableError) as exc:
        raise PackageAssetInvalidError("Account decision graph industry vocabulary is invalid",
                                       context={"package_id": manifest.package_id}) from exc


@dataclass(frozen=True)
class IndustryPeer:
    sector: str | None
    eligible: bool
    amount_cny: float | None
    signed_amount_cny: float | None

    def __post_init__(self) -> None:
        amount, signed = self.amount_cny, self.signed_amount_cny
        if (amount is None) != (signed is None) or (
            amount is not None and (not isfinite(amount) or not isfinite(signed) or amount < 0 or abs(signed) > amount)
        ):
            raise DataUnavailableError("Industry breadth requires consistent amount observations")


@dataclass(frozen=True)
class _SectorTotal:
    eligible: int = 0
    observed: int = 0
    amount: float = 0.0
    signed_amount: float = 0.0


class FiveDayIndustryBreadth:
    """Prepare shared totals before accounts choose individual sell pairs."""

    def __init__(self, days: Sequence[Mapping[str, IndustryPeer]]) -> None:
        if len(days) != 5:
            raise DataUnavailableError("Industry breadth requires five completed trading-day inputs")
        self.days = tuple(dict(day) for day in days)
        totals = []
        for peers in self.days:
            daily: dict[str, _SectorTotal] = {}
            for peer in peers.values():
                if peer.sector is None:
                    continue
                prior = daily.get(peer.sector, _SectorTotal())
                daily[peer.sector] = _SectorTotal(
                    prior.eligible + int(peer.eligible), prior.observed + int(peer.amount_cny is not None),
                    prior.amount + (peer.amount_cny or 0.0), prior.signed_amount + (peer.signed_amount_cny or 0.0),
                )
            totals.append(daily)
        self.totals = tuple(totals)

    def signal_day_sectors(self, symbols: Sequence[str]) -> tuple[str | None, ...]:
        peers = self.days[-1]
        return tuple(peers[symbol].sector if symbol in peers else None for symbol in symbols)

    def compare(self, pair: tuple[str, str]) -> tuple[float, float] | None:
        left, right = (self.days[-1].get(symbol) for symbol in pair)
        if left is None or right is None or left.sector is None or right.sector is None or left.sector == right.sector:
            return None
        a, b = (self._breadth(sector, pair) for sector in (left.sector, right.sector))
        return (a, b) if a is not None and b is not None else None

    def _breadth(self, sector: str, pair: tuple[str, str]) -> float | None:
        amount = signed = 0.0
        for day, total in zip(self.days, self.totals, strict=True):
            counts = total.get(sector, _SectorTotal())
            excluded = [day[symbol] for symbol in pair if symbol in day and day[symbol].sector == sector]
            observations = [peer for peer in excluded if peer.amount_cny is not None]
            observed = counts.observed - len(observations)
            eligible = counts.eligible - sum(peer.eligible for peer in excluded)
            if observed < 10 or eligible <= 0 or observed / eligible < 0.8:
                return None
            amount += counts.amount - sum(peer.amount_cny for peer in observations)
            signed += counts.signed_amount - sum(peer.signed_amount_cny for peer in observations)
        return signed / amount if amount > 0 else None


def frozen_industry_breadth(dataset: FrozenDataset, signal_date: date) -> FiveDayIndustryBreadth:
    """Build native breadth from one published price window and one industry span read."""
    dataset.require_day(signal_date)
    last_index = dataset.calendar.index(signal_date)
    if last_index < 5:
        raise DataUnavailableError("R2719 breadth requires the five sessions and their lagged close")
    dates = dataset.calendar[last_index - 5:last_index + 1]
    members = {day: set(dataset.members(day)) for day in dates[1:]}
    universe = sorted(set().union(*members.values()))
    prices = dataset.h5("daily_pv", universe, dates[0], signal_date, ["close", "amount"])
    spans = pd.read_parquet(
        dataset.file("sector_membership_spans"),
        columns=["instrument", "l2_code_id", "start_date", "end_date"],
    )
    code_map = load_release_sw_l2_code_map(dataset.file("sector_code_map")).id_to_code
    spans = spans.assign(start_date=pd.to_datetime(spans.start_date).dt.date,
                         end_date=pd.to_datetime(spans.end_date).dt.date)
    days = []
    for previous, day in zip(dates[:-1], dates[1:], strict=True):
        covering = spans.loc[(spans.start_date <= day) & (day <= spans.end_date)]
        ids_by_symbol = covering.set_index("instrument").l2_code_id
        if not ids_by_symbol.index.is_unique:
            raise DataUnavailableError("R2719 breadth encountered overlapping published industry spans",
                                       context={"signal_date": day.isoformat()})
        known = ids_by_symbol.dropna().loc[lambda ids: ids >= 0].astype(int)
        if not set(known.unique()) <= code_map.keys():
            raise DataUnavailableError("R2719 breadth encountered industry IDs outside the published code map")
        sector_by_symbol = known.map(code_map).to_dict()
        try:
            prev_price = prices.loc[pd.Timestamp(previous)]["close"]
            current_price = prices.loc[pd.Timestamp(day)]
        except KeyError as exc:
            raise DataUnavailableError("R2719 breadth is missing a published daily price partition",
                                       context={"signal_date": day.isoformat()}) from exc
        peers = {symbol: IndustryPeer(sector, False, None, None) for symbol, sector in sector_by_symbol.items()}
        for symbol in sorted(members[day]):
            sector = sector_by_symbol.get(symbol)
            if sector is None:
                peers[symbol] = IndustryPeer(None, True, None, None)
                continue
            row = current_price.loc[symbol] if symbol in current_price.index else None
            close = float(row.close) if row is not None else float("nan")
            amount = float(row.amount) if row is not None else float("nan")
            prior = float(prev_price.get(symbol, float("nan")))
            if min(close, amount, prior) > 0 and np.isfinite((close, amount, prior)).all():
                peers[symbol] = IndustryPeer(sector, True, amount, float(np.sign(close - prior) * amount))
            else:
                peers[symbol] = IndustryPeer(sector, True, None, None)
        days.append(peers)
    dataset.assert_unchanged()
    return FiveDayIndustryBreadth(days)


@dataclass(frozen=True)
class GraphSeedInput:
    seed_id: str
    model: Any
    sequences: np.ndarray
    model_sha256: str
    vocabulary: GraphIndustryVocabulary


def graph_day_residuals(
    symbols: Sequence[str], seeds: Sequence[GraphSeedInput], breadth: FiveDayIndustryBreadth,
) -> dict[str, tuple[float, float, float]]:
    """Score each seed's same-date graph once, sharing the encoder with its self-loop branch."""
    import torch

    if (not symbols or len(set(symbols)) != len(symbols) or len(seeds) != 3
            or len({seed.seed_id for seed in seeds if seed.seed_id}) != 3):
        raise DataUnavailableError("R2719 requires a unique same-date universe and all three GAT seeds")
    canonical_sectors = breadth.signal_day_sectors(symbols)
    columns = []
    with torch.inference_mode():
        for seed in seeds:
            model = seed.model
            if (model.training or seed.sequences.ndim != 3 or len(seed.sequences) != len(symbols)
                    or not np.isfinite(seed.sequences).all()):
                raise DataUnavailableError("R2719 GAT sequences and industry identities are inconsistent")
            industry_ids = seed.vocabulary.project(canonical_sectors, model_sha256=seed.model_sha256)
            device = next(model.parameters()).device
            values = torch.as_tensor(seed.sequences, device=device, dtype=torch.float32)
            industries = torch.as_tensor(industry_ids, device=device, dtype=torch.long)
            encoded, _ = model.rnn(values)
            hidden = model._with_industry_embedding(encoded[:, -1, :], industries)
            graph = model.aggregate_attention(hidden, industry_ids=industries) + hidden
            full = model.fc_out(model.leaky_relu(model.fc(graph))).reshape(-1)
            self_loop = model.fc_out(model.leaky_relu(model.fc(hidden + hidden))).reshape(-1)
            residuals = (full - self_loop).cpu().numpy()
            if residuals.shape != (len(symbols),) or not np.isfinite(residuals).all():
                raise DataUnavailableError("R2719 graph produced an invalid residual")
            columns.append(residuals)
    return {symbol: (float(a), float(b), float(c))
            for symbol, a, b, c in zip(symbols, *columns, strict=True)}


def graph_pair(
    *,
    pair: tuple[str, str],
    residuals: Mapping[str, tuple[float, float, float]],
    breadth: FiveDayIndustryBreadth,
) -> GraphPair | None:
    """Apply the native unknown graph-key branch to a prepared same-date view."""
    if pair[0] not in residuals or pair[1] not in residuals:
        return None
    a, b = (residuals[symbol] for symbol in pair)
    return GraphPair(((a[0], b[0]), (a[1], b[1]), (a[2], b[2])), breadth.compare(pair))
