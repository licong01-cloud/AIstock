"""Verify and apply exact-key, source-pinned corrections to minute facts."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import struct
import sys
from zoneinfo import ZoneInfo

from psycopg2 import sql
from psycopg2.extras import RealDictCursor, execute_values

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from backend.services.dataset_release.canonical import canonical_json_bytes  # noqa: E402
from scripts.backfill_raw_volume_precision import connect  # noqa: E402


SCHEMA = "aistock_exact_minute_fact_repair_v1"
SHANGHAI = ZoneInfo("Asia/Shanghai")
PRICES = ("open_li", "high_li", "low_li", "close_li")
PRECISION = ("volume_shares", "volume_shares_source", "volume_shares_sha256")
COLUMNS = ("ts_code", "trade_time", "freq", "adjust_type", "source", *PRICES,
           "volume_hand", "amount_li", *PRECISION)
CHANGED_FIELDS = ("amount_li", *PRECISION)
LIVE_TABLE = sql.Identifier("market", "kline_minute_raw")
DEV_TABLE = sql.Identifier("pg_temp", "aistock_minute_fact_repair")
KEY = re.compile(r"\d{6}\.(?:SH|SZ)\Z")


@dataclass(frozen=True)
class Repair:
    before: dict
    after: dict

    @property
    def key(self):
        return self.before["ts_code"], self.before["trade_time"]


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _timestamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() != timedelta(hours=8) or stamp.second or stamp.microsecond:
        raise ValueError("expected Shanghai minute end")
    if not (time(9, 32) <= stamp.time() <= time(11, 30) or time(13, 1) <= stamp.time() <= time(14, 57)):
        raise ValueError("minute is outside scoped ordinary continuous auction")
    return stamp.astimezone(SHANGHAI)


def _old_tdx_amount_li(wire):
    """Replay only the defective negative-exponent branch fixed in BUG-1789."""
    exponent = (wire >> 24) * 2 - 127
    high_byte = (wire >> 16) & 255
    if exponent >= 7 or not 0 < high_byte <= 128:
        raise ValueError("wire amount is outside the legacy decoder defect")
    low_bytes = wire & 65535
    scale = 2 if high_byte & 128 else 1
    return int((2.0**exponent + 2.0**(7-exponent) * high_byte
                + scale * low_bytes * 2.0**(exponent-23)) * 1000)


def _source_file(root, ref):
    name = ref["file"]
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+\.json", name):
        raise ValueError("evidence filename is not a local JSON artifact")
    path = root / name
    if path.resolve(strict=True) != path:
        raise ValueError("evidence path is not plain")
    raw = path.read_bytes()
    if _sha(raw) != ref["sha256"] or len(raw) != ref["bytes"]:
        raise ValueError("evidence bytes differ from the pinned source")
    return json.loads(raw)


def _tdx_changes(payload, before, endpoint):
    from urllib.parse import parse_qs, urlsplit

    symbol = before["ts_code"]
    uri = urlsplit(endpoint)
    request = parse_qs(uri.query)
    if (uri.scheme != "http" or uri.hostname not in ("localhost", "127.0.0.1")
            or uri.path != "/api/kline-all/tdx" or request.get("type") != ["minute1"]
            or request.get("code") != [symbol[-2:].lower() + symbol[:6]]):
        raise ValueError("wrong TDX evidence endpoint or security")
    if payload["code"] != 0 or payload["data"]["meta"]["source"] != "tdx":
        raise ValueError("missing TDX minute response")
    rows = [row for row in payload["data"]["list"]
            if datetime.fromisoformat(row["Time"]) == before["trade_time"]]
    if len(rows) != 1:
        raise ValueError("TDX evidence lacks the unique minute key")
    row = rows[0]
    if any(row[field[:-3].capitalize()] != before[field] for field in PRICES):
        raise ValueError("TDX evidence prices differ")
    wire = row["AmountWire"]
    if (not isinstance(wire, int) or not 0 < wire < 0x7F800000 or row["VolumeWire"] != 0
            or row["Volume"] != before["volume_hand"] or row.get("VolumeShares") is not None):
        raise ValueError("TDX evidence volume basis differs")
    amount = int(struct.unpack("<f", struct.pack("<I", wire))[0] * 1000)
    if (amount <= 0 or amount != row["Amount"] or amount == before["amount_li"]
            or _old_tdx_amount_li(wire) != before["amount_li"]):
        raise ValueError("TDX evidence does not reproduce the legacy amount error")
    return {"amount_li": amount}


def _tushare_changes(payload, before, pin):
    code, stamp = before["ts_code"], before["trade_time"]
    if payload["params"].get("ts_code") != code or payload["params"].get("freq") != "1min":
        raise ValueError("wrong Tushare request security or frequency")
    exact_time = stamp.replace(tzinfo=None).isoformat(sep=" ")
    rows = [row for row in payload["rows"]
            if row["ts_code"] == code and row["trade_time"] == exact_time]
    if len(rows) != 1:
        raise ValueError("Tushare evidence lacks the unique minute key")
    row = rows[0]
    if any(Decimal(str(row[field[:-3]])) * 1000 != before[field] for field in (*PRICES, "amount_li")):
        raise ValueError("Tushare evidence price or amount differs")
    shares = Decimal(str(row["vol"]))
    if not shares.is_finite() or shares != shares.to_integral_value() or not 0 < shares < 100:
        raise ValueError("Tushare evidence is not exact sub-hand volume")
    return {"volume_shares": int(shares), "volume_shares_source": "tushare_stk_mins",
            "volume_shares_sha256": pin}


def load_plan(path):
    path = path.resolve(strict=True)
    raw = path.read_bytes()
    manifest = json.loads(raw)
    if manifest.get("schema_version") != SCHEMA or not manifest["facts"]:
        raise ValueError("minute fact plan is missing")
    repairs = {}
    for fact in manifest["facts"]:
        before, ref = fact["before"].copy(), fact["authority"]
        if (set(before) != set(COLUMNS) or not KEY.fullmatch(before["ts_code"])
                or before["freq"] != "1m" or before["adjust_type"] != "none"
                or before["source"] != "tdx_api" or before["volume_hand"] != 0
                or any(before[f] is not None for f in PRECISION)
                or any(type(before[f]) is not int or before[f] <= 0 for f in (*PRICES, "amount_li"))):
            raise ValueError("expected a complete positive-amount, zero-hand TDX source row")
        before["trade_time"] = _timestamp(before["trade_time"])
        evidence = _source_file(path.parent, ref)
        evidence_format = ref["format"]
        if evidence_format == "tdx_minute_wire_amount":
            changes = _tdx_changes(evidence, before, ref["endpoint"])
        elif evidence_format == "tushare_stk_mins_exact_shares":
            changes = _tushare_changes(evidence, before, ref["sha256"])
        else:
            raise ValueError("unsupported authority format")
        repair = Repair(before, before | changes)
        if repair.key in repairs:
            raise ValueError("duplicate minute repair key")
        repairs[repair.key] = repair
    return _sha(raw), tuple(repairs[key] for key in sorted(repairs))


def _read(cur, table, repair):
    cur.execute(sql.SQL("SELECT {} FROM {} WHERE ts_code=%s AND trade_time=%s AND freq='1m' "
                        "AND adjust_type='none'").format(sql.SQL(",").join(map(sql.Identifier, COLUMNS)), table),
                repair.key)
    rows = cur.fetchall()
    if len(rows) != 1:
        raise ValueError(f"expected one raw row at {repair.key}")
    return dict(rows[0])


def _apply(cur, table, repair):
    change = [f for f in CHANGED_FIELDS if repair.before[f] != repair.after[f]]
    updated = sql.SQL(",").join(sql.SQL("{}=%s").format(sql.Identifier(f)) for f in change)
    compare = sql.SQL(" AND ").join(sql.SQL("{} IS NOT DISTINCT FROM %s").format(sql.Identifier(f))
                                   for f in COLUMNS if f not in ("ts_code", "trade_time"))
    cur.execute(sql.SQL("UPDATE {} SET {} WHERE ts_code=%s AND trade_time=%s AND {}").format(table, updated, compare),
                [repair.after[f] for f in change] + list(repair.key)
                + [repair.before[f] for f in COLUMNS if f not in ("ts_code", "trade_time")])
    if cur.rowcount != 1:
        raise ValueError(f"minute fact update failed compare-and-set at {repair.key}")


def reconcile(conn, table, repairs, *, apply, readback_only=False):
    changed = []
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SET LOCAL statement_timeout='30s'")
        cur.execute("SET LOCAL lock_timeout='5s'")
        pending = []
        for repair in repairs:
            row = _read(cur, table, repair)
            if row == repair.before and not readback_only:
                pending.append(repair)
            elif row != repair.after:
                raise ValueError(f"minute fact drift at {repair.key}")
        if apply:
            for repair in pending:
                _apply(cur, table, repair)
                changed.append(repair.key[1].astimezone(SHANGHAI).date())
            for repair in repairs:
                if _read(cur, table, repair) != repair.after:
                    raise ValueError(f"minute fact readback drift at {repair.key}")
    return len(pending), changed


def validate_dev(dotenv, repairs):
    # Use the installed DEV schema without touching DEV or production business rows.
    with connect("dev", dotenv) as conn:
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TEMP TABLE aistock_minute_fact_repair "
                            "(LIKE market.kline_minute_raw INCLUDING DEFAULTS INCLUDING CONSTRAINTS) ON COMMIT DROP")
                execute_values(cur, sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
                    DEV_TABLE, sql.SQL(",").join(map(sql.Identifier, COLUMNS))),
                    [tuple(repair.before[f] for f in COLUMNS) for repair in repairs])
            count, changed = reconcile(conn, DEV_TABLE, repairs, apply=True)
            replay, _ = reconcile(conn, DEV_TABLE, repairs, apply=True)
            if count != len(repairs) or not changed or replay != 0:
                raise ValueError("DEV day-bounded repair or idempotence readback differs")
        finally:
            conn.rollback()
    with connect("dev", dotenv) as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('pg_temp.aistock_minute_fact_repair') IS NULL")
        if cur.fetchone() != (True,):
            raise ValueError("DEV fixture rollback was not verified")
    return {"validated_rows": count, "idempotent_readback": True, "dev_fixture_rolled_back": True}


def apply_production(dotenv, pin, repairs, dev_receipt, authorized_pin):
    # Authorization is scoped to the exact evidence plan reviewed in DEV.
    operator_pin = _sha(Path(__file__).read_bytes())
    receipt = json.loads(dev_receipt.read_bytes())
    if (authorized_pin != pin or receipt.get("manifest_sha256") != pin
            or receipt.get("operator_sha256") != operator_pin or receipt.get("mode") != "validate-dev"
            or receipt.get("status") != "PASS" or receipt.get("validated_rows") != len(repairs)
            or receipt.get("idempotent_readback") is not True or receipt.get("dev_fixture_rolled_back") is not True):
        raise ValueError("production plan does not match the authorized DEV-validated operator and evidence")
    from backend.services.data_integrity.repository import mark_changed

    with connect("production", dotenv) as conn:
        conn.set_session(isolation_level="REPEATABLE READ")
        count, changed = reconcile(conn, LIVE_TABLE, repairs, apply=True)
        revisions = mark_changed(conn, "kline_minute_raw", changed,
                                 reason="source_minute_fact_correction", source="pinned_minute_fact_repair")
    with connect("production", dotenv) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        reconcile(conn, LIVE_TABLE, repairs, apply=False, readback_only=True)
    return {"production_write": bool(count), "changed_rows": count, "fresh_connection_readback": True,
            "integrity_revisions": {day.isoformat(): rev for day, rev in revisions.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--dotenv", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--mode", choices=("validate-dev", "production-dry-run", "apply-production"), required=True)
    parser.add_argument("--dev-receipt", type=Path)
    parser.add_argument("--authorized-plan-sha256")
    args = parser.parse_args()
    if args.receipt.exists():
        raise FileExistsError(args.receipt)
    pin, repairs = load_plan(args.plan)
    if args.mode == "validate-dev":
        result = validate_dev(args.dotenv, repairs)
    elif args.mode == "apply-production":
        if args.dev_receipt is None or args.authorized_plan_sha256 is None:
            parser.error("apply-production requires the exact DEV receipt and authorized plan SHA-256")
        result = apply_production(args.dotenv, pin, repairs, args.dev_receipt, args.authorized_plan_sha256)
    else:
        with connect("production", args.dotenv) as conn:
            conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
            pending, _ = reconcile(conn, LIVE_TABLE, repairs, apply=False)
        result = {"production_pending_rows": pending, "production_write": False}
    payload = {"schema_version": SCHEMA, "status": "PASS", "mode": args.mode, "manifest_sha256": pin,
               "operator_sha256": _sha(Path(__file__).read_bytes()), "target_rows": len(repairs),
               "amount_corrections": sum(r.before["amount_li"] != r.after["amount_li"] for r in repairs),
               "share_corrections": sum(r.before["volume_shares"] != r.after["volume_shares"] for r in repairs),
               "observed_at": datetime.now(timezone.utc).isoformat(), **result}
    raw = canonical_json_bytes(payload) + b"\n"
    with args.receipt.open("xb") as handle:
        handle.write(raw)
    print(json.dumps({**payload, "receipt": str(args.receipt), "receipt_sha256": _sha(raw)}))


if __name__ == "__main__":
    main()
