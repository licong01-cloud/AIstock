"""Shared source adapter for physical-share account clearing."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from contextlib import nullcontext
from datetime import date
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Iterable

from backend.data_service.frozen_dataset import FrozenDataset, FrozenDatasetError, inside
from backend.db.pg_pool import capture_read_snapshot
from backend.services.simulation_data.daily_context import canonical_json_sha256
from backend.services.trading_core.corporate_actions import DistributionTerms

ASSET_ID = "raw_share_corporate_actions"
SCHEMA = "aistock_raw_share_corporate_actions_v1"
SUPPLEMENT_KEY = "localsim_corporate_distribution_asset_v1"
SOURCE_COLUMNS = (
    "ts_code", "end_date", "ann_date", "imp_ann_date", "ex_date", "stk_div",
    "stk_bo_rate", "stk_co_rate", "cash_div", "cash_div_tax", "record_date", "pay_date",
    "div_listdate", "base_date", "base_share",
)


def read_distribution_rows(start: date, end: date, symbols: Iterable[str], *, connection=None) -> list[dict]:
    codes = sorted(set(symbols))
    if not codes:
        return []
    with (nullcontext(connection) if connection is not None else capture_read_snapshot()) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT ts_code, end_date, ann_date, imp_ann_date, ex_date, stk_div,
                   stk_bo_rate, stk_co_rate, cash_div, cash_div_tax, record_date,
                   pay_date, div_listdate, base_date, base_share
              FROM market.dividend
             WHERE trim(div_proc) = %s AND ts_code = ANY(%s)
               AND (record_date BETWEEN %s AND %s
                    OR (record_date IS NULL AND ex_date BETWEEN %s AND %s))
            """,
            ("实施", codes, start, end, start, end),
        )
        return [
            {key: str(value) if value is not None else None for key, value in zip(SOURCE_COLUMNS, row)}
            for row in cur.fetchall()
        ]


def normalize_distributions(rows: Iterable[dict]) -> tuple[DistributionTerms, ...]:
    groups = defaultdict(list)
    for row in rows:
        if not row["record_date"] or not row["end_date"] and not row["base_date"]:
            raise ValueError(f"distribution record date or fiscal identity unavailable for {row['ts_code']}")
        groups[row["ts_code"], row["record_date"], row["ex_date"]].append(row)

    actions = []
    for (symbol, record_day, ex_day), event_rows in sorted(groups.items()):
        fiscal = defaultdict(list)
        for row in event_rows:
            fiscal_id = row["end_date"]
            if fiscal_id is None:
                matches = {item["end_date"] for item in event_rows if item["end_date"] is not None
                           and item["base_date"] == row["base_date"]}
                if len(matches) > 1:
                    raise ValueError(f"ambiguous distribution fiscal period for {symbol} on {record_day}")
                fiscal_id = next(iter(matches), "base:" + row["base_date"])
            fiscal[fiscal_id].append(row)
        for fiscal_id, revisions in sorted(fiscal.items()):
            economics = set()
            for row in revisions:
                stock_rate = Decimal(row["stk_div"] or "0")
                cash_rate = Decimal(row["cash_div"] or "0")
                pre_tax = Decimal(row["cash_div_tax"] or "0")
                if (min(stock_rate, cash_rate, pre_tax) < 0
                        or stock_rate != Decimal(row["stk_bo_rate"] or "0") + Decimal(row["stk_co_rate"] or "0")
                        or (cash_rate and row["cash_div_tax"] is None)
                        or (pre_tax and row["cash_div"] is None)):
                    raise ValueError(f"unverified distribution amounts for {symbol} on {record_day}")
                economics.add((stock_rate, cash_rate, pre_tax, row["pay_date"], row["div_listdate"]))
            known = [row["imp_ann_date"] for row in revisions if row["imp_ann_date"]]
            if len(economics) != 1 or not known:
                raise ValueError(f"conflicting or undated distribution terms for {symbol} on {record_day}")
            stock, cash, _, pay_date, list_date = economics.pop()
            if not (cash or stock):
                continue
            source_sha = canonical_json_sha256(sorted(revisions, key=canonical_json_sha256))
            terms = {
                "symbol": symbol, "record_date": record_day, "ex_date": ex_day, "known_at": min(known),
                "cash_yuan_per_record_share": str(cash), "stock_per_record_share": str(stock),
                "cash_pay_date": pay_date if cash else None, "stock_list_date": list_date if stock else None,
            }
            actions.append(DistributionTerms.model_validate({
                **terms, "terms_sha256": canonical_json_sha256({**terms, "fiscal_id": fiscal_id}),
                "source_rows_sha256": source_sha,
            }))
    return tuple(actions)


def build_distribution_asset(*, manifest_sha256: str, start: date, end: date, rows: list[dict]) -> dict:
    if start > end:
        raise ValueError("distribution source rows outside the declared record-date interval")
    raw_events = defaultdict(list)
    for row in rows:
        raw_events[row["ts_code"], row["record_date"], row["ex_date"]].append(row)
    actions, unresolved = [], []
    for (symbol, record_day, ex_day), event_rows in raw_events.items():
        try:
            actions.extend(normalize_distributions(event_rows))
        except ValueError as exc:
            unresolved.append({
                "symbol": symbol,
                "start": record_day or start.isoformat(),
                "end": record_day or ex_day or end.isoformat(),
                "source_rows_sha256": canonical_json_sha256(sorted(event_rows, key=canonical_json_sha256)),
                "reason": str(exc),
            })
    if any(not start <= item.record_date <= end for item in actions):
        raise ValueError("distribution source rows outside the declared record-date interval")
    return {
        "schema_version": SCHEMA, "source_dataset_manifest_sha256": manifest_sha256,
        "record_date_start": start.isoformat(), "record_date_end": end.isoformat(),
        "source": "market.dividend", "source_row_count": len(rows),
        "source_rows_sha256": canonical_json_sha256(sorted(rows, key=canonical_json_sha256)),
        "actions": [item.model_dump(mode="json") for item in sorted(
            actions, key=lambda item: (item.record_date, item.symbol, item.ex_date, item.terms_sha256),
        )],
        "unresolved": sorted(unresolved, key=canonical_json_sha256),
    }


@lru_cache(maxsize=4)
def _asset_index(path: Path, sha256: str, manifest_sha256: str, identity: tuple[int, ...]):
    content = path.read_bytes()
    if len(content) != identity[0] or hashlib.sha256(content).hexdigest() != sha256:
        raise ValueError("distribution component bytes differ from release pin")
    return _parse_asset_index(content, manifest_sha256)


def _parse_asset_index(content: bytes, manifest_sha256: str):
    body = json.loads(content)
    if body.get("schema_version") != SCHEMA or body.get("source_dataset_manifest_sha256") != manifest_sha256:
        raise ValueError("distribution component belongs to a different dataset release")
    start = date.fromisoformat(body["record_date_start"])
    end = date.fromisoformat(body["record_date_end"])
    grouped = defaultdict(list)
    for item in body["actions"]:
        term = DistributionTerms.model_validate(item)
        if not start <= term.record_date <= end:
            raise ValueError("distribution component contains a record date outside its coverage")
        grouped[term.record_date].append(term)
    unresolved = defaultdict(list)
    for item in body["unresolved"]:
        unresolved[item["symbol"]].append((date.fromisoformat(item["start"]), date.fromisoformat(item["end"])))
    return start, end, dict(grouped), dict(unresolved)


@lru_cache(maxsize=4)
def _supplement_index(store_root: Path, uri: str, sha256: str, size: int, manifest_sha256: str, catalog_sha256: str):
    from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore

    content = LocalPackageAssetStore(store_root).get(uri)
    if len(content) != size or hashlib.sha256(content).hexdigest() != sha256:
        raise ValueError("distribution supplement bytes differ from the replay pin")
    if json.loads(content).get("security_catalog_sha256") != catalog_sha256:
        raise ValueError("distribution supplement equity catalog differs from the replay pin")
    return _parse_asset_index(content, manifest_sha256)


def frozen_distribution_index(dataset: FrozenDataset):
    pin = dataset.binding["files"].get(ASSET_ID)
    manifest = dataset.binding["profile"]["components"]["dataset_manifest_sha256"]
    if pin is None:
        ref = dataset.binding.get(SUPPLEMENT_KEY)
        if ref is None or dataset.consumer_scope not in {"LOCALSIM", "ADVISORY"}:
            raise FrozenDatasetError("frozen corporate distribution component missing", component=ASSET_ID)
        from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore

        catalog_sha256 = dataset.binding["files"]["minute_provider_catalog"]["sha256"]
        if ref["security_catalog_sha256"] != catalog_sha256:
            raise FrozenDatasetError("distribution supplement is bound to a different security catalog", component=ASSET_ID)
        index = _supplement_index(
            LocalPackageAssetStore().root, ref["uri"], ref["sha256"], ref["size"], manifest, catalog_sha256,
        )
        if [str(v) for v in index[:2]] != ref["coverage"]:
            raise FrozenDatasetError("distribution supplement coverage differs", component=ASSET_ID)
        return index, ref["sha256"]
    path = inside(dataset.root, pin["path"])

    def identity():
        stat = path.stat()
        return stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_dev, stat.st_ino

    before = identity()
    if before[0] != pin["size"]:
        raise FrozenDatasetError("frozen corporate distribution size differs", component=ASSET_ID)
    index = _asset_index(path, pin["sha256"], manifest, before)
    if identity() != before:
        raise FrozenDatasetError("frozen corporate distribution changed during read", component=ASSET_ID)
    return index, pin["sha256"]


def load_record_distributions(
    *,
    trade_date: date,
    held_symbols: Iterable[str],
    dataset: FrozenDataset | None,
) -> tuple[tuple[DistributionTerms, ...], str]:
    symbols = frozenset(held_symbols)
    if dataset is None:
        rows = read_distribution_rows(trade_date, trade_date, symbols)
        return normalize_distributions(rows), canonical_json_sha256({
            "source": "market.dividend", "record_date": trade_date.isoformat(),
            "holdings": sorted(symbols), "rows": sorted(rows, key=canonical_json_sha256),
        })
    (start, end, index, unresolved), pin = frozen_distribution_index(dataset)
    if not start <= trade_date <= end:
        raise ValueError("record date is outside the frozen corporate distribution component")
    if any(lo <= trade_date <= hi for symbol in symbols for lo, hi in unresolved.get(symbol, ())):
        raise ValueError("frozen record-date terms unresolved for a holding")
    return tuple(item for item in index.get(trade_date, ()) if item.symbol in symbols), pin
