"""Immutable, same-date PE/PS repair using the shared daily_basic facts."""
from __future__ import annotations

from datetime import date
import hashlib
import json
from pathlib import Path
import shutil

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .canonical import canonical_json_bytes
from .monthly_late_publication import file_pin
from .monthly_repair_inputs import apply_daily_basic_null_repairs

COLUMNS = {"pe": "db_pe", "ps": "db_ps"}
FILES = ("daily_basic.h5", "static_factors.parquet")
PREFIXES = ("factor_bundle/", "components/factor_h5_static_candidate_v2/")
SCHEMA = "aistock_monthly_daily_basic_valuation_amendment_v1"
READBACK_SCHEMA = "aistock_monthly_daily_basic_valuation_readback_v1"
REPORT = "reports/daily-basic-valuation-amendment.json"
FACTS = "reports/daily-basic-valuation-source.parquet"


def _read_facts(source: Path, trade_date: str) -> pd.DataFrame:
    facts = pd.read_parquet(source)
    if (set(facts.columns) != {"ts_code", "trade_date", *COLUMNS}
            or facts.empty or facts["ts_code"].duplicated().any()
            or not facts["ts_code"].str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)").fillna(False).all()
            or not pd.to_datetime(facts["trade_date"]).eq(pd.Timestamp(trade_date)).all()):
        raise ValueError("daily_basic valuation source key/schema differs")
    facts = facts.set_index("ts_code")[list(COLUMNS)].apply(pd.to_numeric, errors="raise")
    if np.isinf(facts.to_numpy(dtype=float)).any() or not facts.notna().any().all():
        raise ValueError("daily_basic valuation source has an unavailable or infinite field")
    return facts


def _expected_partition(before: pd.DataFrame, facts: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    if before.empty or before.index.has_duplicates or list(before.index.names) != ["datetime", "instrument"]:
        raise ValueError("daily_basic valuation target date keys differ")
    wanted = before.copy()
    fills = {}
    symbols = before.index.get_level_values("instrument")
    for raw, column in COLUMNS.items():
        existing = before[column].to_numpy()
        source = facts[raw].reindex(symbols).to_numpy(dtype=existing.dtype)
        if np.isinf(existing).any() or np.isinf(source).any():
            raise ValueError("daily_basic valuation exceeds storage precision")
        fill = np.isnan(existing) & np.isfinite(source)
        wanted.loc[fill, column] = source[fill]
        fills[column] = {
            "before": int(np.isfinite(existing).sum()),
            "filled": int(fill.sum()),
            "after": int(np.isfinite(wanted[column]).sum()),
        }
    return wanted, {"rows": len(before), "fields": fills}


def _partition(path: Path, trade_date: str) -> tuple[pd.DataFrame, int]:
    if path.suffix == ".h5":
        with pd.HDFStore(path, mode="r") as store:
            return store.select("data", where=f"datetime == {trade_date!r}"), int(store.get_storer("data").nrows)
    with pq.ParquetFile(path) as reader:
        count = reader.metadata.num_rows
    return pd.read_parquet(path, filters=[("datetime", "==", pd.Timestamp(trade_date))]), count


def readback_valuation_files(before_root: Path, after_root: Path, *, source: Path, trade_date: str) -> dict:
    facts = _read_facts(source, trade_date)
    result = {}
    for name in FILES:
        before, before_count = _partition(before_root / name, trade_date)
        observed, after_count = _partition(after_root / name, trade_date)
        expected, stats = _expected_partition(before, facts)
        if before_count != after_count:
            raise ValueError("daily_basic valuation repair changed file population")
        pd.testing.assert_frame_equal(observed, expected, check_exact=True)
        result[name] = {**stats, "file_rows": after_count}
    return result


def repair_valuation_files(before: Path, output: Path, *, source: Path, source_sha256: str, trade_date: str) -> dict:
    if file_pin(source)["sha256"] != source_sha256:
        raise ValueError("pinned daily_basic valuation facts changed")
    facts = _read_facts(source, trade_date)
    predecessor_pins = {name: file_pin(before / name) for name in FILES}
    output.mkdir(exist_ok=False)
    shutil.copyfile(before / FILES[0], output / FILES[0])
    apply_daily_basic_null_repairs(output / FILES[0], entries=[{
        "source_path": str(source), "provider_sha256": source_sha256,
        "trade_date": trade_date, "fields": list(COLUMNS.values()),
    }])
    day = pd.Timestamp(trade_date)
    with pq.ParquetFile(before / FILES[1]) as reader, pq.ParquetWriter(
        output / FILES[1], reader.schema_arrow, compression="zstd",
    ) as writer:
        for index in range(reader.num_row_groups):
            table = reader.read_row_group(index)
            mask = np.asarray(table["datetime"].to_pandas() == day)
            if mask.any():
                symbols = np.asarray(table["instrument"].to_pylist(), dtype=object)[mask]
                for raw, column in COLUMNS.items():
                    position = table.schema.get_field_index(column)
                    field = table.schema.field(position)
                    values = table[column].to_numpy(zero_copy_only=False).copy()
                    original = values[mask]
                    provider = facts[raw].reindex(symbols).to_numpy(dtype=original.dtype)
                    use = np.isnan(original) & np.isfinite(provider)
                    if use.any():
                        original[use] = provider[use]
                        values[mask] = original
                        table = table.set_column(position, field, pa.array(values, type=field.type, from_pandas=True))
            writer.write_table(table)
    result = readback_valuation_files(before, output, source=source, trade_date=trade_date)
    if any(file_pin(before / name) != pin for name, pin in predecessor_pins.items()):
        raise ValueError("frozen valuation predecessor changed during repair")
    if file_pin(source)["sha256"] != source_sha256:
        raise ValueError("pinned daily_basic valuation facts changed during repair")
    if not all(value["filled"] for stats in result.values() for value in stats["fields"].values()):
        raise ValueError("daily_basic valuation amendment must repair both columns in both files")
    return result


def validate_valuation_adoption(*, predecessor_root, predecessor_profile, candidate, profile, manifest,
                                evidence, required_nodes):
    old_path = predecessor_root / "qe_dataset_manifest.json"
    old = json.loads(old_path.read_bytes())
    repair, readback = evidence[SCHEMA], evidence[READBACK_SCHEMA]
    trade_date = repair["trade_date"]
    predecessor = old["dataset_manifest_sha256"]
    target = manifest["dataset_manifest_sha256"]
    if (file_pin(old_path)["sha256"] != predecessor_profile["components"]["dataset_manifest_file_sha256"]
            or repair["predecessor_manifest_sha256"] != predecessor
            or predecessor_profile["components"]["dataset_manifest_sha256"] != predecessor
            or manifest["cutoff_trade_date"] != old["cutoff_trade_date"]
            or not date.fromisoformat(trade_date) <= date.fromisoformat(manifest["cutoff_trade_date"])):
        raise ValueError("valuation amendment predecessor or trade date differs")
    for item in (old, manifest):
        unsigned = {key: value for key, value in item.items() if key != "dataset_manifest_sha256"}
        if hashlib.sha256(canonical_json_bytes(unsigned)).hexdigest() != item["dataset_manifest_sha256"]:
            raise ValueError("valuation amendment canonical manifest differs")
    mutable_manifest = {"revision", "components", "dataset_manifest_sha256", "source_contract",
                        "deployment_content_sha256", "deployment_snapshot_id"}
    if ({key: value for key, value in old.items() if key not in mutable_manifest}
            != {key: value for key, value in manifest.items() if key not in mutable_manifest}):
        raise ValueError("valuation amendment changed unrelated manifest fields")
    source_contract = dict(manifest["source_contract"])
    if (source_contract.pop("daily_basic_valuation_amendment", None) != {
            "predecessor_manifest_sha256": predecessor, "trade_date": trade_date,
            "receipt_sha256": file_pin(candidate / REPORT)["sha256"]}
            or source_contract != old["source_contract"]):
        raise ValueError("valuation amendment source lineage differs")
    relocated = {"generation", "controller_paths", "node_bindings", "components"}
    if ({key: value for key, value in profile.items() if key not in relocated}
            != {key: value for key, value in predecessor_profile.items() if key not in relocated}):
        raise ValueError("valuation amendment changed unrelated profile semantics")
    derived_refs = {
        "derived_asset_registry_path": "derived/derived_asset_registry.json",
        "release_closure_path": "release_closure_receipt.json",
    }
    for key, relative in derived_refs.items():
        if (Path(profile["components"][key]) != candidate / relative
                or Path(predecessor_profile["components"][key]) != predecessor_root / relative):
            raise ValueError("valuation amendment relocated an unexpected derived path")
    eligible_pins = {"dataset_manifest_sha256", "dataset_manifest_file_sha256", "factor_meta_sha256",
                     "derived_asset_registry_sha256", "release_closure_sha256", *derived_refs}
    if (profile["components"].keys() != predecessor_profile["components"].keys()
            or any(profile["components"][k] != v for k, v in predecessor_profile["components"].items()
                   if k not in eligible_pins)):
        raise ValueError("valuation amendment changed unrelated profile pins")
    touched = {prefix + name for prefix in PREFIXES for name in FILES} | {
        PREFIXES[1] + "meta.json", "reports/monthly_consumer_layout_receipt.json",
    }
    before = {pin["path"]: pin for pin in old["components"].values()}
    after = {pin["path"]: pin for pin in manifest["components"].values()}
    if (len(before) != len(old["components"]) or len(after) != len(manifest["components"])
            or after.keys() != before.keys() | {REPORT, FACTS}
            or not touched <= before.keys()
            or any(after[path] != value for path, value in before.items() if path not in touched)):
        raise ValueError("valuation amendment changed unrelated component pins")
    for relative in touched | {REPORT, FACTS}:
        if file_pin(candidate / relative) != {key: after[relative][key] for key in ("sha256", "size")}:
            raise ValueError("valuation amendment changed bytes differ from manifest")
    if (json.loads((candidate / REPORT).read_bytes()) != repair or file_pin(candidate / FACTS) != repair["source"]
            or set(repair["files"]) != set(FILES)):
        raise ValueError("valuation amendment evidence differs from manifest")
    for prefix in PREFIXES:
        if any(repair["files"][name] != {key: after[prefix + name][key] for key in ("sha256", "size")}
               for name in FILES):
            raise ValueError("valuation amendment layout aliases differ")
    stats = readback_valuation_files(predecessor_root / PREFIXES[0], candidate / PREFIXES[0],
                                    source=candidate / FACTS, trade_date=trade_date)
    if stats != repair["field_readback"] or any(
        value["filled"] <= 0 for item in stats.values() for value in item["fields"].values()
    ):
        raise ValueError("valuation amendment readback differs or leaves a field unfilled")
    for proof in (repair, readback):
        if any(proof.get(flag) is not False for flag in ("database_write", "active_profile_write", "runtime_action")):
            raise ValueError("valuation amendment proof crossed a production boundary")
    if (readback["status"] != "PASS" or readback["dataset_manifest_sha256"] != target
            or set(readback["nodes"]) != set(required_nodes)):
        raise ValueError("valuation amendment node proof is incomplete")
    manifest_file = file_pin(candidate / "qe_dataset_manifest.json")["sha256"]
    for node in readback["nodes"].values():
        if (node.get("status") != "PASS" or node.get("dataset_identity_complete") is not True
                or node.get("dataset_manifest_sha256") != target or node.get("dataset_manifest_file_sha256") != manifest_file
                or node.get("field_readback") != stats or node.get("component_hashes") != repair["files"]):
            raise ValueError("valuation amendment node readback differs")
