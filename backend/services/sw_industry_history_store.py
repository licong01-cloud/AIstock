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
from typing import Any, Mapping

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


def _select_incoming_rows(incoming, code):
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
    return selected


def _confirmed_delist_date(
    delisted_stocks: Mapping[str, Mapping[str, Any]] | None,
    symbol: str,
    check_date: date,
) -> date | None:
    if not delisted_stocks:
        return None
    info = delisted_stocks.get(symbol)
    if not isinstance(info, Mapping) or info.get("list_status") != "D":
        return None
    raw_delist = info.get("delist_date")
    if not raw_delist:
        return None
    delist_day = _day(raw_delist)
    return delist_day if delist_day < check_date else None


def plan_member_refresh(
    existing,
    incoming,
    code,
    *,
    delisted_stocks: Mapping[str, Mapping[str, Any]] | None = None,
    as_of_date: date | str | None = None,
):
    """Validate a full Y+N refresh without inferring an end from absent rows.

    Dated membership out_date is inclusive, as in the shared PIT SQL readers.
    No returned/retained interval may overlap, including a same-day handoff.
    An omitted active row is retained unchanged only when authoritative
    stock_basic facts confirm list_status='D' and delist_date < as_of_date.
    """
    from .data_integrity.catalog import CN
    from .data_integrity.stock_scope import filter_stock_rows

    # The collector already applies this supported-market contract to incoming
    # rows. Compare like with like; retained BSE/B-share history is not a
    # provider omission and is never deleted or assigned an inferred end date.
    existing = filter_stock_rows(existing)
    incoming = filter_stock_rows(incoming)
    selected = _select_incoming_rows(incoming, code)
    check_date = _day(as_of_date) if as_of_date is not None else datetime.now(CN).date()
    retained_omissions = []
    for old in existing:
        if not old.get("out_date") and _key(old) not in selected:
            delist_day = _confirmed_delist_date(delisted_stocks, old["ts_code"], check_date)
            if delist_day is None:
                raise ValueError(f"SW unexplained active member omission: {old['ts_code']}/{code}")
            retained_omissions.append(
                {
                    "l1_code": old.get("l1_code"),
                    "l2_code": old.get("l2_code"),
                    "l3_code": old.get("l3_code"),
                    "ts_code": old["ts_code"],
                    "in_date": _day(old["in_date"]).isoformat(),
                    "out_date": None,
                    "is_new": old.get("is_new"),
                    "list_status": "D",
                    "delist_date": delist_day.isoformat(),
                }
            )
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
    retained_omissions.sort(key=lambda r: (r["l2_code"], r["ts_code"], r["in_date"]))
    return list(selected.values()), retained_omissions


def prepare_member_refresh(existing, incoming, code):
    accepted, _ = plan_member_refresh(existing, incoming, code)
    return accepted


def _load_confirmed_delisted_stocks(cur, symbols, check_date: date) -> dict[str, dict[str, Any]]:
    if not symbols:
        return {}
    cur.execute(
        """SELECT ts_code, list_status, delist_date
           FROM market.stock_basic
           WHERE ts_code = ANY(%s)
             AND list_status = 'D'
             AND delist_date IS NOT NULL
             AND delist_date < %s""",
        (list(symbols), check_date),
    )
    return {
        ts_code: {"list_status": list_status, "delist_date": delist_date}
        for ts_code, list_status, delist_date in cur.fetchall()
    }


def _omitted_delisted_retention_facts(retained, code):
    facts = []
    for item in retained:
        facts.append(
            source_fact(
                "aistock:omitted_delisted_active_retained",
                "SW2021",
                {
                    "l1_code": item["l1_code"],
                    "l2_code": item["l2_code"],
                    "l3_code": item["l3_code"],
                    "ts_code": item["ts_code"],
                    "in_date": item["in_date"],
                    "out_date": None,
                    "is_new": item["is_new"],
                },
                {
                    "event": "omitted_delisted_active_retained",
                    "l2_code": code,
                    "ts_code": item["ts_code"],
                    "list_status": item["list_status"],
                    "delist_date": item["delist_date"],
                    "authority": "market.stock_basic",
                    "action": "retain_existing_projection_row",
                },
            )
        )
    return facts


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


def store_member_refresh(
    conn,
    rows,
    write_projection,
    *,
    l2_code: str | None = None,
    as_of_date: date | str | None = None,
    retained_omissions: list[dict[str, Any]] | None = None,
):
    """One local atomic transaction: source append then non-destructive upsert.

    A table lock serializes writers across industries: a stock can move between
    different L2s. Network fetches have already completed outside this transaction.
    No implicit schema creation or fallback if the operator migration is absent.
    Return the committed projection rows for the revision-bound provider scan.
    """
    from .data_integrity.catalog import CN
    from .data_integrity.stock_scope import filter_stock_rows

    raw_codes = {row.get("l2_code") for row in rows if isinstance(row, Mapping)}
    rows = filter_stock_rows(rows)
    codes = {row.get("l2_code") for row in rows} or raw_codes
    if l2_code is not None:
        if codes and codes != {l2_code}:
            raise ValueError("SW refresh requires exactly one requested L2")
        code = l2_code
    elif not codes:
        return 0, []
    elif len(codes) != 1:
        raise ValueError("SW refresh requires exactly one requested L2")
    else:
        code = next(iter(codes))
    if not conn.autocommit:
        raise ValueError("SW refresh requires a standalone transaction")
    check_date = _day(as_of_date) if as_of_date is not None else datetime.now(CN).date()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("LOCK TABLE market.sw_index_member IN SHARE ROW EXCLUSIVE MODE")
            cur.execute("SELECT * FROM market.sw_index_member WHERE l2_code=%s FOR UPDATE", (code,))
            columns = [col.name for col in cur.description]
            old = [dict(zip(columns, row)) for row in cur.fetchall()]
        normalized, resolution_facts = _resolve_observed_handoff(rows, code)
        selected = _select_incoming_rows(filter_stock_rows(normalized), code)
        old_scoped = filter_stock_rows(old)
        omitted_codes = sorted({
            row["ts_code"]
            for row in old_scoped
            if not row.get("out_date") and _key(row) not in selected
        })
        delisted_stocks = {}
        if omitted_codes:
            with conn.cursor() as cur:
                delisted_stocks = _load_confirmed_delisted_stocks(cur, omitted_codes, check_date)
        accepted, retained = plan_member_refresh(
            old,
            normalized,
            code,
            delisted_stocks=delisted_stocks,
            as_of_date=check_date,
        )
        if not accepted and old_scoped and len(retained) < len(old_scoped):
            raise RuntimeError("SW history refresh returned no rows; local facts preserved")
        raw_facts = [
            source_fact("tushare:index_member_all", "SW2021", r, {"l2_code": code, "is_new": r["is_new"]})
            for r in rows
        ]
        retention_facts = _omitted_delisted_retention_facts(retained, code)
        append_source_facts(conn, raw_facts + resolution_facts + retention_facts)
        count = write_projection(accepted) if accepted else 0
        from .sector_data_repair import mark_membership_revision

        with conn.cursor() as cur:
            revised = _sector_revision_rows(cur, old, accepted, code)
        mark_membership_revision(conn, old, revised)
        conn.commit()
        if retained_omissions is not None and retained:
            retained_omissions.extend(retained)
        return count, accepted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True
