"""Append-only SW source facts; the legacy table is a non-destructive projection.

Observation time is NOT historical knowledge time. SW2014 and SW2021 recovery
intervals live in version-qualified tables, never in the SW2021 compatibility
projection. Provider omissions are not removal events.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime

import psycopg2.extras as pgx


def _json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Unsupported source value: {type(value).__name__}")


def canonical_bytes(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=_json_default
    ).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def source_fact(source_id, taxonomy_version, row, request):
    payload = json.loads(
        canonical_bytes({"source_id": source_id, "taxonomy_version": taxonomy_version, "row": row, "request": request})
    )
    return {
        "fact_sha256": digest(payload),
        "source_id": source_id,
        "taxonomy_version": taxonomy_version,
        "source_sha256": digest(payload["row"]),
        "payload": payload,
    }


def _day(value):
    if isinstance(value, datetime):
        raise ValueError("Industry dates must not include a timestamp")
    if isinstance(value, date):
        return value
    value = str(value)
    return date.fromisoformat(value) if "-" in value else datetime.strptime(value, "%Y%m%d").date()


def _key(row):
    return row["l2_code"], row["ts_code"], _day(row["in_date"])


def prepare_member_refresh(existing, incoming, code):
    """Validate a full Y+N refresh without inferring an end from absent rows.

    Dated membership out_date is inclusive, as in the shared PIT SQL readers.
    No returned/retained interval may overlap, including a same-day handoff.
    """
    from .data_integrity.stock_scope import filter_stock_rows

    # The collector already applies this supported-market contract to incoming
    # rows. Compare like with like; retained BSE/B-share history is not a
    # provider omission and is never deleted or assigned an inferred end date.
    existing = filter_stock_rows(existing)
    incoming = filter_stock_rows(incoming)
    selected = {}
    for row in incoming:
        if row.get("l2_code") != code:
            raise ValueError("SW membership industry identity differs from requested code")
        # index_member_all retains historical Shanghai T identifiers, e.g.
        # T00018.SH. These are provider identities, never canonical aliases or
        # additions to a strategy universe. Preserve the original spelling.
        symbol = row.get("ts_code")
        if not isinstance(symbol, str) or not re.fullmatch(r"(?:\d{6}[.](?:SH|SZ|BJ)|T\d{5}[.]SH)", symbol):
            raise ValueError(f"SW membership source security identity is invalid: {row.get('ts_code')!r}")
        for field in ("l1_code", "l2_code", "l3_code"):
            if not re.fullmatch(r"\d{6}[.]SI", row.get(field) or ""):
                raise ValueError("SW membership hierarchy identity is incomplete")
        start = _day(row.get("in_date"))
        end = _day(row["out_date"]) if row.get("out_date") else None
        flag = row.get("is_new")
        if flag not in {"Y", "N"} or (flag == "Y") != (end is None) or (end and end < start):
            raise ValueError("SW membership dates/current flag are inconsistent")
        key = _key(row)
        if key in selected and canonical_bytes(selected[key]) != canonical_bytes(row):
            raise ValueError("SW provider returned conflicting revisions for one identity")
        selected[key] = dict(row)
    for old in existing:
        if not old.get("out_date") and _key(old) not in selected:
            raise ValueError(f"SW unexplained active member omission: {old['ts_code']}/{code}")
        candidate = selected.get(_key(old))
        if old.get("out_date") and candidate is not None and not candidate.get("out_date"):
            raise ValueError("SW ended history cannot be reopened by a daily refresh")
    merged = {_key(row): row for row in existing}
    merged.update(selected)
    by_symbol = {}
    for row in merged.values():
        by_symbol.setdefault(row["ts_code"], []).append(row)
    for rows in by_symbol.values():
        rows.sort(key=lambda r: _day(r["in_date"]))
        for previous, current in zip(rows, rows[1:]):
            if not previous.get("out_date") or _day(previous["out_date"]) >= _day(current["in_date"]):
                raise ValueError("SW membership interval overlap after refresh")
    return list(selected.values())


def append_source_facts(conn, facts):
    if not facts:
        return
    with conn.cursor() as cur:
        pgx.execute_values(
            cur,
            """INSERT INTO market.sw_industry_source_fact_v1
            (fact_sha256,source_id,taxonomy_version,source_sha256,payload)
            VALUES %s ON CONFLICT (fact_sha256) DO NOTHING""",
            [
                (
                    r["fact_sha256"],
                    r["source_id"],
                    r["taxonomy_version"],
                    r["source_sha256"],
                    pgx.Json(r["payload"], dumps=lambda v: canonical_bytes(v).decode("utf-8")),
                )
                for r in facts
            ],
            page_size=1000,
        )


# The official component record and its body SHA pin the observed SW2021
# handoff for 688691.SH. Only the exact two witnessed Tushare rows are eligible.
_SW_HANDOFF_SYMBOL = "688691.SH"
_SW_HANDOFF_L2 = "801081.SI"
_SW_HANDOFF_OLD_IN = date(2024, 3, 22)
_SW_HANDOFF_OLD_OUT = date(2026, 9, 24)
_SW_HANDOFF_NEW_IN = date(2026, 9, 28)
_SW_HANDOFF_RAW_OLD_SHA = "f13f32ee4a3df22f8f41eb690400e3df1f118f76e9750bd3df7ed0f63b93fde6"
_SW_HANDOFF_RAW_NEW_SHA = "04015e1d2d3c57b41bc080df25f9a7f09e6f4003a99ef0024936f9fa2b4e7ab5"
_SW_HANDOFF_RESOLVED_NEW_SHA = "7dad24e02cddd66033df1e2148bc4ca56cbe475335edb5f4df035ecc670678ad"


def _resolve_observed_handoff(rows, code):
    if code != _SW_HANDOFF_L2:
        return rows, []
    hashes = {digest(row) for row in rows if row.get("ts_code") == _SW_HANDOFF_SYMBOL}
    if hashes != {_SW_HANDOFF_RAW_OLD_SHA, _SW_HANDOFF_RAW_NEW_SHA}:
        return rows, []

    official = source_fact(
        "swsresearch:index_component_stocks",
        "SW2021",
        {"stockcode": "688691", "beginningdate": "2026-09-28T08:00:00+08:00"},
        {
            "index_code": "850814",
            "url": "https://www.swsresearch.com/institute-sw/api/index_publish/details/component_stocks/"
                   "?swindexcode=850814&page=1&page_size=200",
            "http_body_sha256": "bd0069db0e6b2fda71c4ac6131ef73354e60bddec0dc2edd60e2e6986cf92cad",
        },
    )
    normalized = [
        dict(row, in_date=_SW_HANDOFF_NEW_IN.strftime("%Y%m%d"))
        if row.get("ts_code") == _SW_HANDOFF_SYMBOL and row.get("is_new") == "Y" else row
        for row in rows
    ]
    resolved = next(row for row in normalized if row["ts_code"] == _SW_HANDOFF_SYMBOL and row["is_new"] == "Y")
    correction = source_fact(
        "swsresearch:sw_member_handoff_resolution",
        "SW2021",
        resolved,
        {"official_fact_sha256": official["fact_sha256"], "tushare_row_sha256": sorted(hashes)},
    )
    return normalized, [official, correction]


def _sector_revision_rows(cur, old, accepted, code):
    if code != _SW_HANDOFF_L2:
        return accepted
    prior = [row for row in old if row["ts_code"] == _SW_HANDOFF_SYMBOL]
    if (
        len(prior) != 1 or prior[0]["out_date"] is not None
        or (prior[0]["l1_code"], prior[0]["l3_code"]) != ("801080.SI", "850816.SI")
        or _day(prior[0]["in_date"]) != _SW_HANDOFF_OLD_IN
    ):
        return accepted
    projected = {digest(row) for row in accepted if row["ts_code"] == _SW_HANDOFF_SYMBOL}
    if projected != {_SW_HANDOFF_RAW_OLD_SHA, _SW_HANDOFF_RESOLVED_NEW_SHA}:
        return accepted

    cur.execute(
        """SELECT COUNT(*) = 3 AND COUNT(*) FILTER (WHERE is_trading IS FALSE) = 3
                  AND NOT EXISTS (
                      SELECT 1 FROM market.sw_index_member
                      WHERE ts_code = %s AND l2_code <> %s AND (out_date IS NULL OR out_date >= %s)
                  )
           FROM market.trading_calendar WHERE cal_date > %s AND cal_date < %s""",
        (_SW_HANDOFF_SYMBOL, code, _SW_HANDOFF_NEW_IN, _SW_HANDOFF_OLD_OUT, _SW_HANDOFF_NEW_IN),
    )
    row = cur.fetchone()
    if row and row[0] is True:
        # Both intervals use the same L2 and only exchange closure dates separate them.
        return [row for row in accepted if row["ts_code"] != _SW_HANDOFF_SYMBOL]
    return accepted


def store_member_refresh(conn, rows, write_projection):
    """One local atomic transaction: source append then non-destructive upsert.

    A table lock serializes writers across industries: a stock can move between
    different L2s. Network fetches have already completed outside this transaction.
    No implicit schema creation or fallback if the operator migration is absent.
    Return the committed projection rows for the revision-bound provider scan.
    """
    from .data_integrity.stock_scope import filter_stock_rows

    rows = filter_stock_rows(rows)
    if not rows:
        return 0, []
    codes = {row.get("l2_code") for row in rows}
    if len(codes) != 1:
        raise ValueError("SW refresh requires exactly one requested L2")
    code = next(iter(codes))
    if not conn.autocommit:
        raise ValueError("SW refresh requires a standalone transaction")
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("LOCK TABLE market.sw_index_member IN SHARE ROW EXCLUSIVE MODE")
            cur.execute("SELECT * FROM market.sw_index_member WHERE l2_code=%s FOR UPDATE", (code,))
            columns = [col.name for col in cur.description]
            old = [dict(zip(columns, row)) for row in cur.fetchall()]
        normalized, resolution_facts = _resolve_observed_handoff(rows, code)
        accepted = prepare_member_refresh(old, normalized, code)
        raw_facts = [
            source_fact("tushare:index_member_all", "SW2021", r, {"l2_code": code, "is_new": r["is_new"]})
            for r in rows
        ]
        append_source_facts(conn, raw_facts + resolution_facts)
        count = write_projection(accepted)
        from .sector_data_repair import mark_membership_revision

        with conn.cursor() as cur:
            revised = _sector_revision_rows(cur, old, accepted, code)
        mark_membership_revision(conn, old, revised)
        conn.commit()
        return count, accepted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True
