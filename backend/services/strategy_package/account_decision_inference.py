"""Portable feature and score production for the account-decision strategy roles."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import numpy as np
import pandas as pd
import yaml

from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.advisory_historical_range.alpha158_batch import Alpha158BatchEvaluator, supports_batch
from backend.services.advisory_historical_range.frozen_qlib_batch import FrozenQlibBatch
from backend.services.advisory_historical_range.frozen_prediction_prefix import PRICE_FIELDS
from backend.services.advisory_historical_range.inference_inputs import frame_identity
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.trading_core.errors import DataUnavailableError

from .account_decision_contract import AccountDecisionRole, account_decision_roles
from .account_decision_input_identity import KEY as DATABASE_INPUT_IDENTITY, build_database_input_identity
from .account_decision_features import assemble_account_role_panel, build_account_dynamic_panel
from .account_decision_model_probe import load_account_role
from .account_decision_sequences import prepare_account_sequences, predict_account_lstm_roles
from .frozen_runtime_self_check import require_runtime_asset_admission
from .models import StrategyPackageManifest
from .package_asset_store import PackageAssetStore
from .r2719_graph_inputs import (
    FiveDayIndustryBreadth, GraphSeedInput, IndustryPeer, frozen_industry_breadth,
    graph_day_residuals, graph_pair, read_graph_industry_vocabularies,
)
from .r2719_release import load_signed
from .runtime_schema import find_alpha158_node

DB_CACHE_LIMIT = 3 * 1024**3
ROLE_INPUT_UNIT_RECEIPTS = "role_input_units"
_R2719_LSTM_MONEY_FLOW_COLUMNS = (
    "LargeOrder_Cost_Interaction",
    "ChipWinnerRateEliteBuyIntensity",
    "dynamic_flow_volatility_sentiment",
)
_R2719_FROZEN_LSTM_WEIGHTS = {
    "main_lstm_2026": "6aa7da5a9fdd034ea73c130544393650f13708b7de0f134752126a2c13720799",
    "last_buy_lstm_2024": "964d9791eaaccad1d10517f64023a6821c2e4ad08bf5b2fed7d96c97e8280365",
}
_R2719_FROZEN_LSTM_PROCESSOR = "5c00df17dbb5bee001e687fd6517358756162fde3e064cc0f5cd91aadcf010a9"


@dataclass(frozen=True)
class AccountRoleFrames:
    roles: dict[str, pd.DataFrame]
    context: dict[str, Any]
    breadth: FiveDayIndustryBreadth | None


def _role_input_unit_contracts(roles: tuple[AccountDecisionRole, ...]) -> dict[str, dict]:
    """Resolve training units by exact frozen asset, within the hashed inference source."""
    contracts = {}
    for role in roles:
        weight = _R2719_FROZEN_LSTM_WEIGHTS.get(role.component_id)
        if weight is None or role.model.sha256 != weight:
            continue
        processor = role.model.preprocessor_asset
        if (
            processor is None or processor.sha256 != _R2719_FROZEN_LSTM_PROCESSOR
            or not set(_R2719_LSTM_MONEY_FLOW_COLUMNS) <= set(role.factor_order)
        ):
            raise DataUnavailableError("Frozen R2719 LSTM does not match its input unit contract",
                                       context={"role": role.component_id, "reason_code": "R2719_INPUT_UNIT_CONTRACT"})
        contracts[role.component_id] = {
            "schema": "r2719_frozen_lstm_input_units_v1",
            "weight_sha256": weight,
            "processor_sha256": processor.sha256,
            "columns": list(_R2719_LSTM_MONEY_FLOW_COLUMNS),
            "divisor": 10000,
        }
    return contracts


def _apply_role_input_units(roles, raw_by_order):
    contracts = _role_input_unit_contracts(roles)
    panels, receipts, converted_by_rule = {}, {}, {}
    for role in roles:
        role_id = role.component_id
        raw = raw_by_order[role.factor_order]
        contract = contracts.get(role_id)
        if contract is None:
            panels[role_id] = raw
            continue
        columns = contract["columns"]
        key = (role.factor_order, tuple(columns), contract["divisor"])
        if key not in converted_by_rule:
            original = raw.loc[:, columns]
            converted = original.div(contract["divisor"])
            converted_by_rule[key] = (
                raw.assign(**converted), frame_identity(original), frame_identity(converted),
            )
        panels[role_id], original_sha, converted_sha = converted_by_rule[key]
        receipts[role_id] = {"contract": contract, "raw_sha256": original_sha, "converted_sha256": converted_sha}
    return panels, receipts


def _verify_processor_input_units(frames, groups):
    receipts = frames.context.get(ROLE_INPUT_UNIT_RECEIPTS, {})
    for role, contract in _role_input_unit_contracts(groups).items():
        receipt = receipts.get(role, {})
        if receipt.get("contract") != contract:
            raise DataUnavailableError("R2719 processor lacks its input unit receipt",
                                       context={"role": role, "reason_code": "R2719_INPUT_UNIT_RECEIPT"})
        if frame_identity(frames.roles[role].loc[:, contract["columns"]]) != receipt["converted_sha256"]:
            raise DataUnavailableError("R2719 processor received a different input conversion",
                                       context={"role": role, "reason_code": "R2719_INPUT_UNIT_VALUES"})


def _pit_index(members: dict[date, list[str]], first: date, last: date) -> pd.MultiIndex:
    entries = [(pd.Timestamp(day), stock) for day, universe in members.items() if first <= day <= last
               for stock in universe]
    if not entries:
        raise DataUnavailableError("Account decision has no published PIT members in its model window")
    return pd.MultiIndex.from_tuples(entries, names=["datetime", "instrument"])


def _database_members(session, identity, dates):
    from backend.db.pg_pool import get_conn
    from backend.services.canonical_pit_inference_boundary import resolve_inference_pit_identity
    from backend.services.stock_universe_pit_service import StockUniversePitService

    pit = resolve_inference_pit_identity(identity, version_tag="account_decision",
                                         allow_active_canonical_pointer=False).binding
    prefix = session.frozen_prediction_prefix
    days = [day for day in dates if prefix is None or day > prefix.cutoff]
    members = {day: prefix.dataset.members(day) for day in dates if prefix is not None and day <= prefix.cutoff}
    if days:
        eligible = StockUniversePitService().get_eligible_codes(
            trade_date=days[-1], universe_key=pit.universe_key, ensure=False,
            authority_binding=pit, consumer="inference_engine",
        )
        if pit.coverage_start is None or pit.coverage_start > days[0]:
            raise DataUnavailableError("Account decision database PIT window exceeds the active authority")
        with get_conn() as conn, conn.cursor() as cursor:
            cursor.execute(
                """SELECT ts_code, eligible_start, eligible_end
                   FROM market.stock_universe_pit_spans
                   WHERE universe_key=%s AND eligible_start<=%s AND eligible_end>=%s
                   ORDER BY ts_code, eligible_start""",
                (pit.universe_key, days[-1], days[0]),
            )
            spans = cursor.fetchall()
        for day in days:
            members[day] = sorted({str(code) for code, start, end in spans if start <= day <= end})
        if members[days[-1]] != eligible or any(not members[day] for day in days):
            raise DataUnavailableError("Account decision PIT spans do not match the active signal-day membership")
    return members


def _database_breadth(price, static, code_map, members, sessions):
    values = price.loc[:, ["close", "amount"]]
    lookup = {number: code for code, number in code_map.items()}
    sectors = static["l2_code_id"].dropna().astype(int)
    days = []
    for old, day in zip(sessions[:-1], sessions[1:], strict=True):
        prior = values.loc[pd.Timestamp(old)]["close"]
        now = values.loc[pd.Timestamp(day)]
        sector = sectors.loc[pd.Timestamp(day)].map(lookup)
        scope = set(members[day])
        peers = {symbol: IndustryPeer(code, False, None, None) for symbol, code in sector.dropna().items()}
        for symbol in scope:
            industry = sector.get(symbol)
            industry = None if pd.isna(industry) else industry
            close = now["close"].get(symbol)
            amount = now["amount"].get(symbol)
            before = prior.get(symbol)
            if all(value is not None and np.isfinite(value) and value > 0 for value in (close, before, amount)):
                peers[symbol] = IndustryPeer(industry, True, float(amount), float(np.sign(close - before) * amount))
            else:
                peers[symbol] = IndustryPeer(industry, True, None, None)
        days.append(peers)
    return FiveDayIndustryBreadth(days)


def _restore_database_industry_codes(static, session, scope, start, end, code_map):
    """Resolve missing left-join keys from the dated sector membership authority."""
    from backend.data_service.qe_data_service import project_sector_membership
    from backend.services.dataset_release.shared_sector_context import load_release_sw_l2_code_map

    if "l2_code_id" not in static:
        static = static.assign(l2_code_id=np.nan)
    codes = static["l2_code_id"].copy()
    prefix = session.frozen_prediction_prefix
    dates = codes.index.get_level_values("datetime")
    if prefix is not None:
        prefix_rows = dates <= pd.Timestamp(prefix.cutoff)
        unreconciled = codes.isna() & prefix_rows
        if unreconciled.any():
            covered = prefix.dataset.static_factors(scope, start, min(end, prefix.cutoff), columns=["l2_code_id"])
            codes.loc[unreconciled] = covered["l2_code_id"].reindex(codes.index[unreconciled])
        if prefix_rows.any():
            old_map = load_release_sw_l2_code_map(prefix.dataset.file("sector_code_map")).id_to_code
            mapping = {number: code_map.get(code) for number, code in old_map.items()}
            mapping[-1] = -1
            codes.loc[prefix_rows] = codes.loc[prefix_rows].map(mapping)
    missing = codes.isna()
    if prefix is not None:
        missing &= dates > pd.Timestamp(prefix.cutoff)
    if missing.any():
        suffix_start = max(start, prefix.suffix_start) if prefix is not None else start
        projected = project_sector_membership(codes.loc[missing].to_frame(), scope, suffix_start, end)
        codes.loc[missing] = projected["l2_code_id"].reindex(codes.index[missing])
    if (not np.isfinite(codes).all() or not codes.eq(np.floor(codes)).all() or (codes < -1).any()):
        raise DataUnavailableError("Account decision lacks an authoritative industry identity for some source rows")
    return static.assign(l2_code_id=codes.astype("int32"))


def _database_role_frames(session, scope, start, end):
    from backend.data_service.qe_data_service import LIVE_ASOF_STATIC_PREFIXES, _asof_fill_static_prefixes_to_target_index

    prices = session.model_price_reader(scope, start, end)
    prefix = session.frozen_prediction_prefix
    suffix_start = max(start, prefix.suffix_start) if prefix is not None else start
    suffix = session.static_builder(scope, suffix_start, end, asof_fill_slow_static=False, price_history=prices)
    suffix_index = prices.index[prices.index.get_level_values("datetime") >= pd.Timestamp(suffix_start)]
    frozen = prefix.dataset.static_factors(scope, start, prefix.cutoff) if prefix is not None and start <= prefix.cutoff else None
    static = pd.concat([frozen, suffix], copy=False).sort_index() if frozen is not None else suffix
    # Stock-specific observations may carry forward. Sector-wide quotes and
    # flows must stay paired with their own dated industry classification.
    slow_stock_prefixes = tuple(value for value in LIVE_ASOF_STATIC_PREFIXES if value != "sw2_")
    filled = _asof_fill_static_prefixes_to_target_index(static, suffix_index, prefixes=slow_stock_prefixes)
    return prices, pd.concat([frozen, filled], copy=False).sort_index() if frozen is not None else filled


def prepare_role_frames(
    *, manifest: StrategyPackageManifest, store: PackageAssetStore, plan: dict, clocks: tuple[SelectionSignalDayV1, ...],
    workspace: Path, graph_day: date | None = None, root_override=None,
) -> AccountRoleFrames:
    """Build one union factor window over a frozen source block or a pinned DB cutoff."""
    from backend.db.pg_pool import capture_read_snapshot, get_conn
    from backend.services.industry_code_map import load_sw_l2_code_map

    if (not clocks or any(x.target_trade_date < x.data_cutoff for x in clocks)
            or list(clocks) != sorted(set(clocks), key=lambda x: x.data_cutoff)
            or graph_day is not None and (len(clocks) != 1 or graph_day != clocks[0].data_cutoff)):
        raise DataUnavailableError("Account decision requires ordered, causal signal cutoffs")
    require_runtime_asset_admission(manifest)
    groups = tuple(role for role in account_decision_roles(manifest)
                   if role.model.model_type == ("GAT" if graph_day is not None else "LSTM"))
    ids = {item for group in groups for item in group.factor_ids}
    active_factors = [asset for asset in manifest.factor_set if asset.factor_id in ids]
    first, last = clocks[0].data_cutoff, clocks[-1].data_cutoff
    earliest_route, latest_route = (sources.resolve_prediction_source(plan, value) for value in (clocks[0], clocks[-1]))
    if earliest_route["source"] != latest_route["source"] or (latest_route["source"] == "DATABASE" and len(clocks) != 1):
        raise DataUnavailableError("Account decision requires file prediction blocks or a single database cutoff")
    history_start = date.fromisoformat(earliest_route["history_start"])
    dates = tuple(date.fromisoformat(day) for day in plan["trading_calendar"] if str(history_start) <= day <= str(last))
    windows = manifest.source_evidence["runtime_asset_admission"]["self_check_summary"]["account_decision_windows"]
    warmup = max(windows[role.component_id] for role in groups)
    if first not in dates or dates.index(first) < warmup:
        raise DataUnavailableError("Account decision source plan does not cover the fitted temporal warmup")
    context_start = dates[dates.index(first) - warmup]
    alpha_asset = manifest.runtime_assets.alpha158
    alpha_spec = None
    if graph_day is None:
        node = find_alpha158_node(yaml.safe_load(load_signed(store, alpha_asset.model_dump(mode="json"))))
        if node is None:
            raise DataUnavailableError("Account decision requires the admitted native Alpha158 expressions")
        alpha_spec = tuple(tuple(x) for x in node["kwargs"]["config"]["feature"])
    session = sources.create_input_session(plan, clocks[-1], consumer_scope=plan["consumer_scope"],
                                           run_id=plan["run_id"], max_bytes=DB_CACHE_LIMIT, root_override=root_override)
    try:
        alpha, breadth = None, None
        database_revision = market_hash = static_hash = database_identity = None
        if latest_route["source"] == "DATASET_FILES":
            file = session.file_dataset
            members = {day: file.members(day) for day in dates}
            # Frozen QE factors are computed on the published observation
            # domain before the model loader applies its dated PIT pool.
            # A union of requested PIT dates changes earlier cross-sectional
            # ranks when a later date admits another already-priced stock.
            # H5 is a pointwise frozen projection: a block may load its declared
            # union warmup without borrowing another day's model-view lease.
            price = file.h5("daily_pv", None, history_start, last, list(PRICE_FIELDS))
            if price.empty:
                raise DataUnavailableError("Account decision has an empty frozen observation domain")
            scope = sorted(set(price.index.get_level_values("instrument")))
            static = file.static_factors(scope, history_start, last)
            if graph_day is not None:
                breadth = frozen_industry_breadth(file, graph_day)
        else:
            with capture_read_snapshot(), session.capture(history_start, last) as capture:
                members = _database_members(session, sources.session_pit_identity(
                    session, request_identity=None, manifest_identity=None,
                ), dates)
                scope = sorted(set().union(*members.values()))
                price, static = _database_role_frames(session, scope, history_start, last)
                market_hash, static_hash = frame_identity(price), frame_identity(static)
                database_revision = sources.digest({
                    "declared_revision": capture.get("input_revision_sha256") if capture else None,
                    "prices": market_hash, "static": static_hash,
                    "universe": [members[day] for day in dates],
                })
                database_identity = build_database_input_identity(
                    capture=capture,
                    routes_sha256=sources.digest([sources.resolve_prediction_source(plan, value) for value in clocks]),
                    market_sha256=market_hash, static_sha256=static_hash, members=members,
                )
                if graph_day is not None:
                    with get_conn() as conn:
                        code_map = load_sw_l2_code_map(conn)
                    static = _restore_database_industry_codes(static, session, scope, history_start, last, code_map)
                    breadth = _database_breadth(price, static, code_map, members, dates[-6:])
        if alpha_spec is not None:
            if session.file_dataset is not None:
                qlib = FrozenQlibBatch(session.file_dataset, start=context_start, end=last)
                alpha = qlib._alpha(alpha_spec)["feature"]
            else:
                if not supports_batch(price, alpha_spec[1]):
                    raise DataUnavailableError("Database Alpha158 cannot present the package's declared feature cohort")
                alpha = Alpha158BatchEvaluator(price, calendar=dates).for_dates(
                    [pd.Timestamp(day) for day in dates if day >= context_start], alpha_spec[1],
                )
        raw = build_account_dynamic_panel(
            assets=active_factors, store=store, price=price, static=static,
            first=pd.Timestamp(context_start), last=pd.Timestamp(last), workspace=workspace,
        )
        pit = _pit_index(members, context_start, last)
        native = "DynamicFactorsOnlyLoader" if graph_day is not None else "NestedDataLoader"
        raw_by_order = {order: assemble_account_role_panel(
            dynamic=raw, alpha=alpha, factor_order=order, native_loader=native, pit_index=pit,
        ) for order in {role.factor_order for role in groups}}
        role_frames, input_units = _apply_role_input_units(groups, raw_by_order)
        return AccountRoleFrames(role_frames, {
            "source": latest_route["source"], "file_binding_hash": latest_route.get("file_binding_hash"),
            "source_routes_sha256": sources.digest([sources.resolve_prediction_source(plan, value) for value in clocks]),
            "market_sha256": market_hash or frame_identity(price), "static_sha256": static_hash or frame_identity(static),
            "database_revision": database_revision,
            **({DATABASE_INPUT_IDENTITY: database_identity} if database_identity is not None else {}),
            **({ROLE_INPUT_UNIT_RECEIPTS: input_units} if input_units else {}),
            "source_members": {str(day): members[day] for day in {value.data_cutoff for value in clocks}},
            "phase": "graph" if graph_day is not None else "lstm",
        }, breadth)
    finally:
        session.close()


def score_account_role_frames(
    *, manifest: StrategyPackageManifest, store: PackageAssetStore, frames: AccountRoleFrames, workspace: Path,
    first: date, last: date, graph_candidates: tuple[str, str] | None = None,
):
    """Use one sampler for each distinct processor and feature order."""
    samplers, models = {}, {}
    groups = tuple(role for role in account_decision_roles(manifest) if role.component_id in frames.roles)
    _verify_processor_input_units(frames, groups)
    with TemporaryDirectory(dir=workspace) as root:
        for role in groups:
            directory = Path(root) / role.component_id
            directory.mkdir()
            asset = role.model
            for name, ref in (("params.pkl", asset), ("dataset", asset.preprocessor_asset),
                              *((code.relative_path, code) for code in asset.model_code_assets)):
                (directory / name).write_bytes(load_signed(store, ref.model_dump(mode="json")))
            model, fitted, step = load_account_role(directory, {"role": role.component_id, "kind": asset.model_type,
                "shape": role.model_shape, "feature_order": list(role.factor_order)})
            key = (asset.preprocessor_asset.sha256, id(frames.roles[role.component_id]), step)
            if key not in samplers:
                samplers[key] = prepare_account_sequences(frames.roles[role.component_id], feature_order=role.factor_order,
                                                           fitted_dataset=fitted, first=first, last=last)
            models[role.component_id] = (model, samplers[key])
        if graph_candidates is not None:
            vocab = read_graph_industry_vocabularies(manifest, store)
            inputs = []
            stocks = None
            sequence_cache = {}
            for role in groups:
                model, sampler = models[role.component_id]
                index = sampler.get_index()
                symbols = tuple(index.get_level_values("instrument"))
                if stocks is None:
                    stocks = symbols
                    if not set(graph_candidates) <= set(stocks):
                        return None
                if stocks != symbols:
                    raise DataUnavailableError("GAT roles disagree on the complete scored industry cohort")
                if id(sampler) not in sequence_cache:
                    sequence_cache[id(sampler)] = sampler[np.arange(len(index))]
                inputs.append(GraphSeedInput(role.component_id, model, sequence_cache[id(sampler)],
                                             role.model.sha256, vocab[role.component_id]))
            residuals = graph_day_residuals(stocks, inputs, frames.breadth)
            return graph_pair(pair=graph_candidates, residuals=residuals, breadth=frames.breadth)
        results = []
        for sampler in samplers.values():
            results.append(predict_account_lstm_roles(sampler, {name: model for name, (model, own) in models.items()
                                                                if own is sampler}))
        return pd.concat(results, axis=1).sort_index()
