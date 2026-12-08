"""Adopt a source-verified correction of existing Qlib minute facts."""

from __future__ import annotations

import hashlib
import math
import re
import struct
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import parse_qs, urlsplit

from .canonical import canonical_json_bytes, digest_named_fields
from .monthly_late_publication import file_pin
from .monthly_minute_adoption import pins, read, require

SCHEMA = "aistock_monthly_minute_fact_amendment_v1"
READBACK = "aistock_monthly_minute_fact_readback_v1"
SCHEMAS = {SCHEMA, READBACK}
REPORT = "reports/minute-fact-repair/amendment.json"
LAYOUT = "reports/monthly_consumer_layout_receipt.json"
PROOF = "provenance/minute-fact-node-readback.json"
PREFIX = "reports/minute-fact-repair/"
LAYOUTS = ("components/minute_bin_candidate", "minute_bin/qlib")
SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ)")
WITNESS_NAME = re.compile(r"[A-Za-z0-9_.-]+\.json")
F32 = struct.Struct("<f")
UNKNOWN_VOLUME_WITNESS = "tdx_observed_trade_unknown_shares"
TDX_AMENDMENTS = {"tdx_minute_wire_amount", UNKNOWN_VOLUME_WITNESS}


def fact_evidence_root(repair):
    if repair.get("scope") != UNKNOWN_VOLUME_WITNESS:
        return PREFIX
    digest = repair["patch_sha256"]
    require(re.fullmatch(r"[a-f0-9]{64}", digest), "invalid unknown-volume patch identity")
    return f"{PREFIX}unknown-volume-{digest[:16]}/"


def fact_report_path(repair):
    return fact_evidence_root(repair) + "amendment.json"


def _digest(value):
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def _pinned(root, path, manifest_pins):
    expected = manifest_pins[path]
    require(file_pin(root / path) == {"sha256": expected["sha256"], "size": expected["size"]}, f"pin differs: {path}")
    return root / path


def _verify_witness(payload, authority, key, original, amount, shares):
    symbol, minute = key
    prices = ("open", "high", "low", "close")
    if authority["format"] in TDX_AMENDMENTS:
        uri = urlsplit(authority["endpoint"])
        query = parse_qs(uri.query)
        require(uri.scheme == "http" and uri.hostname in {"localhost", "127.0.0.1"}
                and uri.path == "/api/kline-all/tdx" and query.get("type") == ["minute1"]
                and query.get("code") == [symbol[-2:].lower() + symbol[:6]], "TDX witness security or frequency differs")
        require(payload["code"] == 0 and payload["data"]["meta"]["source"] == "tdx", "invalid TDX witness")
        stamp = minute.replace(tzinfo=timezone(timedelta(hours=8)))
        rows = [row for row in payload["data"]["list"] if datetime.fromisoformat(row["Time"]) == stamp]
        require(len(rows) == 1, "TDX witness has no unique target minute")
        row = rows[0]
        wire = row["AmountWire"]
        require(type(wire) is int and 0 < wire < 0x7F800000 and row["VolumeWire"] == 0
                and row.get("VolumeShares") is None and row["Amount"] == amount
                and all(row[field.capitalize()] == original[field + "_li"] for field in prices)
                and int(F32.unpack(struct.pack("<I", wire))[0] * 1000) == amount, "TDX wire amount or volume differs")
        return
    require(payload["params"]["ts_code"] == symbol and payload["params"]["freq"] == "1min",
            "exact-share witness security or frequency differs")
    rows = [row for row in payload["rows"] if row["ts_code"] == symbol
            and datetime.fromisoformat(row["trade_time"]) == minute]
    require(len(rows) == 1 and Decimal(str(rows[0]["amount"])) * 1000 == amount
            and Decimal(str(rows[0]["vol"])) == shares
            and all(Decimal(str(rows[0][field])) * 1000 == original[field + "_li"] for field in prices),
            "exact-share witness values differ")


def _verify_trade_tick(payload, key, original):
    # TDX history timestamps are minute buckets. The target's end label
    # corresponds to the previous clock minute in the history response.
    _, minute = key
    bucket = minute.replace(tzinfo=timezone(timedelta(hours=8))) - timedelta(minutes=1)
    require(payload["code"] == 0, "TDX trade history capture failed")
    require(any(datetime.fromisoformat(row["Time"]) == bucket
                and row["Volume"] == 0 and row["Price"] == original["close_li"]
                for row in payload["data"]["List"]), "no matching trade in TDX history")


def _source_keys(candidate, after, repair, predecessor):
    prefix = fact_evidence_root(repair)
    plan_path = _pinned(candidate, prefix + "source-plan-reused-wire-v2.json", after)
    production_path = _pinned(candidate, prefix + "production-readback-v2.json", after)
    patch_path = _pinned(candidate, prefix + "patch.json", after)
    preview = read(_pinned(candidate, prefix + "readback.json", after))
    plan, production, patch = (read(path) for path in (plan_path, production_path, patch_path))
    require(
        plan.get("schema_version") == "aistock_exact_minute_fact_repair_v1"
        and patch.get("schema_version") == "aistock_private_november_minute_patch_v1"
        and production.get("status") == preview.get("status") == "PASS"
        and production.get("target") == "aistock.market.kline_minute_raw"
        and production.get("plan_sha256") == patch.get("source_plan_sha256") == file_pin(plan_path)["sha256"]
        and patch.get("source_production_readback_sha256") == file_pin(production_path)["sha256"]
        and preview.get("patch_sha256") == repair.get("patch_sha256") == file_pin(patch_path)["sha256"]
        and plan.get("active_manifest_sha256") == production.get("active_manifest_sha256")
        == patch.get("base_manifest_sha256") == predecessor["dataset_manifest_sha256"]
        and production.get("active_profile_sha256") == patch.get("base_active_profile_sha256")
        == repair["predecessor_profile_sha256"],
        "minute fact source identities differ",
    )

    def minute_key(symbol, value):
        stamp = datetime.fromisoformat(value)
        require(SYMBOL.fullmatch(symbol) and stamp.second == stamp.microsecond == 0, "invalid minute fact key")
        return symbol, stamp

    def source_key(symbol, value):
        symbol, stamp = minute_key(symbol, value)
        require(stamp.utcoffset() == timedelta(hours=8), "minute fact source timezone differs")
        return symbol, stamp.replace(tzinfo=None)

    upstream = {source_key(item["before"]["ts_code"], item["before"]["trade_time"]): item for item in plan["facts"]}
    applied = {source_key(item["ts_code"], item["minute_end"]): item for item in production["facts"]}
    keys = {minute_key(item["symbol"], item["minute"]): item for item in patch["keys"]}
    count = repair["verified_stock_minutes"]
    require(
        type(count) is int and count > 0
        and len(upstream) == len(plan["facts"]) == len(applied) == len(production["facts"])
        == len(keys) == len(patch["keys"]) == production["rows_verified"] == preview["verified_minutes"] == count
        and keys.keys() == applied.keys() == upstream.keys(),
        "minute fact keys differ",
    )
    witnesses = set()
    unknown_only = repair.get("scope") == UNKNOWN_VOLUME_WITNESS
    if unknown_only:
        require(production.get("mode") == "READ_ONLY_UNKNOWN_MINUTE_VOLUME", "missing read-only share fact receipt")
    for key, row in keys.items():
        original = upstream[key]["before"]
        authority = upstream[key]["authority"]
        fact = applied[key]
        amount, shares = fact["after_amount_li"], fact["after_volume_shares"]
        require(
            type(amount) is int and amount > 0
            and original["amount_li"] == fact["before_amount_li"]
            and original["volume_hand"] == 0
            and original["volume_shares"] is fact["before_volume_shares"] is None
            and row["raw_volume_shares"] == shares
            and WITNESS_NAME.fullmatch(authority["file"]),
            "minute fact readback differs from scoped source",
        )
        witness = prefix + authority["file"]
        witness_path = _pinned(candidate, witness, after)
        require(file_pin(witness_path) == {"sha256": authority["sha256"], "size": authority["bytes"]}, "vendor witness differs")
        witnesses.add(witness)
        if unknown_only:
            require(authority["format"] == UNKNOWN_VOLUME_WITNESS and amount == original["amount_li"]
                    and shares is None and fact["volume_shares_sha256"] is None
                    and fact["volume_shares_source"] is None, "unknown share correction exceeds volume scope")
            tick_ref = authority["trade_history"]
            require(WITNESS_NAME.fullmatch(tick_ref["file"]), "invalid trade history filename")
            tick_path = prefix + tick_ref["file"]
            tick_file = _pinned(candidate, tick_path, after)
            require(file_pin(tick_file) == {"sha256": tick_ref["sha256"], "size": tick_ref["bytes"]},
                    "TDX trade history witness differs")
            _verify_trade_tick(read(tick_file), key, original)
            witnesses.add(tick_path)
        elif authority["format"] == "tdx_minute_wire_amount":
            require(amount != original["amount_li"] and shares is None
                    and fact["volume_shares_sha256"] is None, "invalid TDX amount correction")
        else:
            require(authority["format"] == "tushare_stk_mins_exact_shares"
                    and type(shares) is int and 0 < shares < 100 and amount == original["amount_li"]
                    and fact["volume_shares_source"] == "tushare_stk_mins"
                    and fact["volume_shares_sha256"] == authority["sha256"], "invalid exact-share correction")
        _verify_witness(read(witness_path), authority, key, original, amount, shares)
    return keys, applied, witnesses


def _offset(raw, index):
    start = F32.unpack_from(raw)[0]
    require(math.isfinite(start) and start >= 0 and start.is_integer(), "invalid minute bin header")
    offset = 4 * (index - int(start) + 1)
    require(4 <= offset <= len(raw) - 4 and len(raw) % 4 == 0, "minute is outside bin coverage")
    return offset


def _verify_layout(base, candidate, before, after, layout, keys, applied):
    calendar_path = f"{layout}/calendars/1min.txt"
    calendar = _pinned(base, calendar_path, before).read_text(encoding="utf-8").splitlines()
    _pinned(candidate, calendar_path, after)
    indexes = {datetime.fromisoformat(stamp): index for index, stamp in enumerate(calendar)}
    require(len(indexes) == len(calendar), "minute calendar repeated timestamps")
    by_symbol = defaultdict(list)
    for symbol, stamp in keys:
        by_symbol[symbol].append(stamp)
    changed = set()
    for symbol, stamps in by_symbol.items():
        prefix = f"{layout}/features/{symbol.lower()}/"
        factor_path = prefix + "factor.1min.bin"
        factor_raw = _pinned(base, factor_path, before).read_bytes()
        _pinned(candidate, factor_path, after)
        expected_files = {}
        for field in ("amount", "volume"):
            path = prefix + f"{field}.1min.bin"
            expected_files[field] = bytearray(_pinned(base, path, before).read_bytes())
        for stamp in stamps:
            row, fact = keys[symbol, stamp], applied[symbol, stamp]
            index = indexes[stamp]
            factor = F32.unpack_from(factor_raw, _offset(factor_raw, index))[0]
            require(math.isfinite(factor) and factor > 0
                    and factor == row["before"]["factor"] == row["after"]["factor"], "minute adjustment factor differs")
            require(row["before"]["amount"] == F32.unpack(F32.pack(fact["before_amount_li"] / 1000))[0]
                    and row["before"]["volume"] == 0, "frozen minute does not match the source preimage")
            shares = fact["after_volume_shares"]
            values = {"amount": fact["after_amount_li"] / 1000, "volume": math.nan if shares is None else shares / factor}
            for field, value in values.items():
                raw = expected_files[field]
                offset = _offset(raw, index)
                old = F32.unpack_from(raw, offset)[0]
                new = F32.pack(value)
                require(old == row["before"][field], "predecessor minute value differs")
                expected = None if math.isnan(value) else F32.unpack(new)[0]
                require(expected == row["after"][field], "corrected minute value differs from source")
                if raw[offset:offset + 4] != new:
                    raw[offset:offset + 4] = new
                    changed.add(prefix + f"{field}.1min.bin")
        for field, expected in expected_files.items():
            path = prefix + f"{field}.1min.bin"
            require(_pinned(candidate, path, after).read_bytes() == expected, f"unexpected minute bytes: {path}")
    return changed


def validate_minute_fact_files(*, predecessor_root, candidate, manifest, repair):
    """Reconstruct each permitted byte change from the minute calendar and source facts."""
    old = read(predecessor_root / "qe_dataset_manifest.json")
    before, after = pins(old), pins(manifest)
    require(
        file_pin(predecessor_root / "qe_dataset_manifest.json")["sha256"] == repair["predecessor_manifest_file_sha256"]
        and old["dataset_manifest_sha256"] == repair["predecessor_manifest_sha256"]
        and old["revision"] != manifest["revision"],
        "minute fact predecessor differs",
    )
    excluded = {"revision", "components", "dataset_manifest_sha256", "source_contract", "deployment_content_sha256", "deployment_snapshot_id"}
    require({k: v for k, v in old.items() if k not in excluded} == {k: v for k, v in manifest.items() if k not in excluded},
            "minute fact manifest semantics differ")
    source = dict(manifest["source_contract"])
    prefix = fact_evidence_root(repair)
    report = fact_report_path(repair)
    amendment_key = "minute_fact_correction" if prefix == PREFIX else "minute_unknown_volume_correction"
    amendment = source.pop(amendment_key)
    prior_source = dict(old["source_contract"])
    if prefix != PREFIX:
        prior_source.pop(amendment_key, None)
    require(source == prior_source and amendment == {
        "predecessor_manifest_sha256": repair["predecessor_manifest_sha256"],
        "predecessor_manifest_file_sha256": repair["predecessor_manifest_file_sha256"],
        "patch_sha256": repair["patch_sha256"],
        "verified_stock_minutes": repair["verified_stock_minutes"],
        "amendment_sha256": file_pin(_pinned(candidate, report, after))["sha256"],
    }, "minute fact amendment is not bound to the manifest")
    require(read(candidate / report) == repair, "minute fact amendment bytes differ")
    require(manifest["deployment_content_sha256"] == _digest(manifest["components"])
            and manifest["deployment_snapshot_id"] == manifest["release_id"] + "_" + manifest["deployment_content_sha256"][:16],
            "minute fact deployment identity differs")
    keys, applied, witnesses = _source_keys(candidate, after, repair, old)
    added = witnesses | {report, *(prefix + name for name in (
        "patch.json", "readback.json", "production-readback-v2.json", "source-plan-reused-wire-v2.json"))}
    require(set(after) == set(before) | added, "minute fact component paths differ")
    actual = {path for path, pin in before.items() if after[path] != pin}
    changed = set()
    for layout in LAYOUTS:
        changed.update(_verify_layout(predecessor_root, candidate, before, after, layout, keys, applied))
    require(bool(changed) and actual == changed | {LAYOUT}, "minute fact component changes exceed exact scope")
    from .monthly_consumer_layout import CONSUMER_LAYOUT_RECEIPT_SCHEMA
    from .monthly_local_validation import _content_summary

    expected_layout = read(_pinned(predecessor_root, LAYOUT, before))
    expected_layout["components"]["minute"] = _content_summary(after, prefix=LAYOUTS[0] + "/")
    expected_layout.pop("consumer_layout_digest")
    expected_layout["consumer_layout_digest"] = digest_named_fields(CONSUMER_LAYOUT_RECEIPT_SCHEMA, expected_layout)
    require(read(_pinned(candidate, LAYOUT, after)) == expected_layout, "minute fact consumer layout differs")
    return changed


def _rebind(value, old_root, new_root):
    if isinstance(value, dict):
        return {key: _rebind(item, old_root, new_root) for key, item in value.items()}
    if isinstance(value, list):
        return [_rebind(item, old_root, new_root) for item in value]
    return value.replace(str(old_root), str(new_root)) if isinstance(value, str) else value


def validate_minute_fact_adoption(
    *, predecessor_root, predecessor_profile, predecessor_profile_sha256, candidate, profile,
    manifest, evidence, required_nodes,
):
    require(SCHEMAS.issubset(evidence), "minute fact typed proof incomplete")
    repair, proof = evidence[SCHEMA], evidence[READBACK]
    require(
        repair["predecessor_profile_sha256"] == predecessor_profile_sha256
        and repair["predecessor_manifest_file_sha256"] == predecessor_profile["components"]["dataset_manifest_file_sha256"]
        and repair["predecessor_manifest_sha256"] == predecessor_profile["components"]["dataset_manifest_sha256"],
        "minute fact active predecessor differs",
    )
    changed = validate_minute_fact_files(predecessor_root=predecessor_root, candidate=candidate, manifest=manifest, repair=repair)
    allowed = {"dataset_manifest_sha256", "dataset_manifest_file_sha256", "release_closure_path",
               "release_closure_sha256", "derived_asset_registry_path", "derived_asset_registry_sha256"}
    excluded = {"generation", "controller_paths", "node_bindings", "components"}
    require({k: v for k, v in profile.items() if k not in excluded}
            == {k: v for k, v in predecessor_profile.items() if k not in excluded}
            and profile["generation"] != predecessor_profile["generation"], "minute fact profile policy differs")
    require(set(profile["components"]) == set(predecessor_profile["components"])
            and all(profile["components"][k] == v for k, v in predecessor_profile["components"].items() if k not in allowed),
            "minute fact unrelated profile pins differ")
    require(profile["controller_paths"] == _rebind(predecessor_profile["controller_paths"], predecessor_root, candidate),
            "minute fact controller path mapping differs")
    require(set(profile["node_bindings"]) == set(predecessor_profile["node_bindings"]), "minute fact profile node set differs")
    for node, binding in predecessor_profile["node_bindings"].items():
        require(profile["node_bindings"][node] == _rebind(binding, binding["candidate_root"],
                profile["node_bindings"][node]["candidate_root"]), "minute fact node path mapping differs")
    manifest_file = file_pin(candidate / "qe_dataset_manifest.json")["sha256"]
    require(read(candidate / PROOF) == proof and proof["status"] == "PASS"
            and proof["dataset_manifest_sha256"] == manifest["dataset_manifest_sha256"]
            and proof["patch_sha256"] == repair["patch_sha256"]
            and set(proof["nodes"]) == set(required_nodes), "minute fact node receipt incomplete")
    roots = {"controller": str(candidate), **{n: v["candidate_root"] for n, v in profile["node_bindings"].items()}}
    digests = set()
    for name, node in proof["nodes"].items():
        require(
            node["status"] == "PASS" and node["dataset_identity_complete"] is True and node["root"] == roots[name]
            and node["dataset_manifest_sha256"] == manifest["dataset_manifest_sha256"]
            and node["dataset_manifest_file_sha256"] == manifest_file
            and node["changed_binary_paths_verified"] == len(changed)
            and set(node["layouts"]) == set(LAYOUTS), "minute fact node identity differs",
        )
        for layout in node["layouts"].values():
            require(layout["verified_minutes"] == repair["verified_stock_minutes"]
                    and re.fullmatch(r"[a-f0-9]{64}", layout["values_sha256"]), "minute fact node minute proof differs")
            digests.add(layout["values_sha256"])
    require(len(digests) == 1, "minute fact node values disagree")

