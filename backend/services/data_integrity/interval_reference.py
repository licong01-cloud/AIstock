"""Window-level proof for mutable interval references, independent of daily snapshots."""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import defaultdict
from datetime import date, datetime
from itertools import groupby
from operator import itemgetter

from backend.services.industry_code_map import UNKNOWN_L2_CODE_ID, build_sw_l2_code_map, encode_l2_codes
from backend.services.sector_data_repair import SW2021_QUOTE_START

from .catalog import CN, INTERVAL_REFERENCES
from .contracts import digest
from .stock_scope import stock_scope_sql
from .sw_reference_source import CLASSIFY, MEMBER, ReferenceGap, member_identity, read_source
from .validation import rows

POLICY = "tushare_sw2021_effective_intervals_v1"


def _mask(dates, start, end):
    left = bisect_left(dates, start)
    right = len(dates) if end is None else bisect_right(dates, end)
    return (1 << right) - (1 << left) if right > left else 0


def _days(dates, mask):
    while mask:
        bit = mask & -mask
        yield dates[bit.bit_length() - 1]
        mask ^= bit


def _visibility(row):
    for field in ("first_visible_at", "first_visible_date", "available_at", "revision_visible_at"):
        value = row.get(field)
        if value is None:
            continue
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00")) if len(value) > 10 else date.fromisoformat(value)
        if isinstance(value, datetime):
            if value.tzinfo is None:
                raise ValueError("ambiguous reference timestamp")
            value = value.astimezone(CN).date()
        yield value


def _coverage_inputs(conn, dates, pit, members):
    # Match load_sector_data: the decision pool reads all its sector rows.
    # Independently reconstruct the sector producer's dated denominator so
    # deleting a sector row cannot shrink the set requiring membership.
    pool = sorted(members) if members is not None else None
    spans = rows(conn, """SELECT ts_code,eligible_start,eligible_end
        FROM market.stock_universe_pit_spans WHERE universe_key=%s AND rule_version=%s
        AND eligible_start<=%s AND eligible_end>=%s
        AND (%s::text[] IS NULL OR ts_code=ANY(%s))""",
        (pit["universe_key"], pit["rule_version"], dates[-1], dates[0], pool, pool))
    actual = rows(conn, """SELECT ts_code,array_agg(trade_date-%s::date) AS offsets
        FROM market.sector_data WHERE trade_date BETWEEN %s AND %s
        AND (%s::text[] IS NULL OR ts_code=ANY(%s))""" + stock_scope_sql() + " GROUP BY ts_code",
        (dates[0], dates[0], dates[-1], pool, pool))
    history = rows(conn, """SELECT ts_code,published_l2_code,effective_from,effective_to,
        payload->>'l1_code' AS parent FROM market.sw_industry_classification_history_v1
        WHERE taxonomy_version='SW2021' AND effective_from<=%s AND effective_to>=%s
        AND (%s::text[] IS NULL OR ts_code=ANY(%s))""", (dates[-1], dates[0], pool, pool))
    return spans, actual, history


def _scope(dates, spans, actual, members):
    expected, consumed = defaultdict(int), {}
    for span in spans:
        expected[span["ts_code"]] |= _mask(dates, span["eligible_start"], span["eligible_end"])
    if members is not None and {s for s, mask in expected.items() if mask >> (len(dates)-1)} != set(members):
        raise ReferenceGap(MEMBER, dates[-1], "decision_pit_pool_changed")
    bits = {(d-dates[0]).days: 1 << i for i, d in enumerate(dates)}
    for item in actual:
        code = item["ts_code"]
        offsets = item["offsets"]
        if len(set(offsets)) != len(offsets) or not bits.keys() >= set(offsets):
            raise ReferenceGap(MEMBER, dates[-1], "sector_input_date_mismatch", ts_code=code)
        consumed[code] = sum(bits[offset] for offset in offsets)
    # Membership can predate the taxonomy. Only the dated consumer inputs
    # determine whether we would be backcasting SW2021 into SW2014.
    if dates[0] < SW2021_QUOTE_START:
        first = min(((next(_days(dates, mask)), code) for code, mask in consumed.items() if mask), default=None)
        if first and first[0] < SW2021_QUOTE_START:
            raise ReferenceGap(MEMBER, first[0], "before_taxonomy_effective_date", ts_code=first[1],
                               taxonomy_version="SW2021", effective_from=str(SW2021_QUOTE_START))
    missing = [{"ts_code": code, "fact_date": str(d)} for code, mask in sorted(expected.items())
               for d in _days(dates, mask & ~consumed.get(code, 0))]
    if missing:
        raise ReferenceGap(MEMBER, missing[0]["fact_date"], "sector_input_missing",
                           ts_code=missing[0]["ts_code"], gaps=missing)
    if not expected or not consumed:
        raise ReferenceGap(MEMBER, dates[-1], "empty_sector_input_scope")
    return consumed


def _asof_memberships(dates, consumed, intervals):
    """Match the reader's backward as-of selection, including its expired pre-window anchor."""
    ordered = sorted(intervals, key=itemgetter("ts_code", "in_date"))
    for symbol, group in groupby(ordered, key=itemgetter("ts_code")):
        rows_for_symbol = [r for r in group if r["in_date"] <= dates[-1]]
        targets = consumed.get(symbol, 0)
        for i, row in enumerate(rows_for_symbol):
            start, end = row["in_date"], row["out_date"]
            newer = 0
            if i + 1 < len(rows_for_symbol):
                following = rows_for_symbol[i + 1]
                change = following["in_date"]
                newer = _mask(dates, change, None)
                # Check closed calendar intervals before projecting onto trading
                # days. A weekend-only revision can shadow Monday's assignment.
                if end is None or end >= change:
                    affected = next(_days(dates, targets & newer or newer))
                    raise ReferenceGap(MEMBER, affected, "overlapping_membership", ts_code=symbol,
                                       l2_code=following["l2_code"], in_date=str(change),
                                       previous_l2_code=row["l2_code"], previous_in_date=str(start),
                                       previous_out_date=str(end) if end else None)
            # All targets in [start, next start) choose this row, even if it
            # has expired. Never fall back to an earlier, still-open row.
            selected = targets & _mask(dates, start, None) & ~newer
            if end is not None:
                selected &= (1 << bisect_right(dates, end)) - 1
            if selected:
                yield row, selected


def verify_window(dates, classes, source, spans, actual, history, members):
    proof, class_keys, keys, intervals, observed = source
    consumed = _scope(dates, spans, actual, members)
    mapping = {r["index_code"]: r for r in classes if (r["index_code"],) in class_keys}
    encoder = build_sw_l2_code_map(r["index_code"] for r in classes if r["level"] == "L2")
    recovered = defaultdict(list)
    for h in history:
        recovered[h["ts_code"]].append(h)
    covered = defaultdict(int)
    assignments = []
    for row, used in _asof_memberships(dates, consumed, intervals):
        symbol, code = row["ts_code"], row["l2_code"]
        start, end = row["in_date"], row["out_date"]
        detail = {"ts_code": symbol, "l2_code": code, "in_date": str(start), "out_date": str(end) if end else None}
        covered[symbol] |= used
        first = next(_days(dates, used))
        if (code, symbol, str(start)) not in keys:
            raise ReferenceGap(MEMBER, first, "consumed_membership_not_scanned", **detail)
        hierarchy = [mapping.get(row[level]) for level in ("l1_code", "l2_code", "l3_code")]
        if (any(not c or c["level"] != level or not c["industry_code"]
                for c, level in zip(hierarchy, ("L1", "L2", "L3")))
                or hierarchy[1]["parent_code"] != hierarchy[0]["industry_code"]
                or hierarchy[2]["parent_code"] != hierarchy[1]["industry_code"]):
            raise ReferenceGap(CLASSIFY, first, "taxonomy_path_not_closed", **detail,
                               l1_code=row["l1_code"], l3_code=row["l3_code"])
        if encode_l2_codes([code], encoder)[0] == UNKNOWN_L2_CODE_ID:
            raise ReferenceGap(CLASSIFY, first, "unmapped_l2_code", **detail)
        witness = observed[member_identity(row)]
        for item in (row, witness["payload"]["row"], *hierarchy):
            if any(visible > first for visible in _visibility(item)):
                raise ReferenceGap(MEMBER, first, "future_reference_visibility", **detail)
        for h in recovered[symbol]:
            shared = used & _mask(dates, h["effective_from"], h["effective_to"])
            if shared and (h["published_l2_code"] != code or h["parent"] != hierarchy[0]["industry_code"]):
                raise ReferenceGap(MEMBER, next(_days(dates, shared)), "sector_history_conflict",
                                   historical_l2_code=h["published_l2_code"], **detail)
        assignments.append((symbol, code, used))
    missing = [{"ts_code": symbol, "fact_date": str(d)}
               for symbol, mask in sorted(consumed.items()) for d in _days(dates, mask & ~covered[symbol])]
    if missing:
        raise ReferenceGap(MEMBER, missing[0]["fact_date"], "no_effective_membership",
                           ts_code=missing[0]["ts_code"], gaps=missing)
    union = 0
    for mask in consumed.values():
        union |= mask
    if union != (1 << len(dates)) - 1:
        gap = next(_days(dates, ((1 << len(dates)) - 1) ^ union))
        raise ReferenceGap(MEMBER, gap, "no_sector_rows_on_trading_day")
    # No observation time is backdated to in_date. This is the effective
    # history as verified at decision, not a reconstructed historical vintage.
    return {"policy": POLICY, "taxonomy_version": "SW2021", "sources": proof,
            "first_visible_at": None, "historical_first_availability_claimed": False,
            "revision_policy": "DECISION_SOURCE_NOT_HISTORICAL_VINTAGE",
            "dates_sha256": digest(dates), "taxonomy_sha256": digest(mapping),
            "assignment_sha256": digest(sorted(assignments)), "symbols": len(consumed),
            "stock_dates": sum(m.bit_count() for m in consumed.values()), "trading_days": len(dates)}


def evaluate(conn, dates, pit, pins, members=None, *, lock=False):
    try:
        if not pit.get("coverage_start") or date.fromisoformat(str(pit["coverage_start"])) > dates[0]:
            raise ReferenceGap(MEMBER, dates[0], "history_outside_pit_coverage")
        if not pit.get("coverage_end") or date.fromisoformat(str(pit["coverage_end"])) < dates[-1]:
            raise ReferenceGap(MEMBER, dates[-1], "decision_outside_pit_coverage")
        classes, source = read_source(conn, dates[-1], pins, lock=lock)
        return verify_window(dates, classes, source, *_coverage_inputs(conn, dates, pit, members), members), []
    except ReferenceGap as exc:
        return None, [exc.blocker]
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        return None, [ReferenceGap(MEMBER, dates[-1], "malformed_interval_evidence",
                                   error_type=type(exc).__name__).blocker]


def check_proof(proof, refs, dates):
    """Only the exact dated decision pair can anchor historical references."""
    # A complete proof covers at least one consumed stock on every requested
    # day. Reject pre-boundary proofs created before the version check, too.
    if not isinstance(proof, dict) or not dates or str(dates[0]) < str(SW2021_QUOTE_START):
        return False
    sources = proof.get("sources") or {}
    anchors = {r["dataset"]: r for r in refs if r["fact_date"] == str(dates[-1])}
    if (not isinstance(sources, dict) or set(sources) != INTERVAL_REFERENCES
            or not INTERVAL_REFERENCES <= anchors.keys()
            or not all(isinstance(item, dict) for item in sources.values())):
        return False
    counts = sources[MEMBER].get("is_new") or {}
    return (proof.get("policy") == POLICY and proof.get("taxonomy_version") == "SW2021"
            and proof.get("dates_sha256") == digest(dates) and proof.get("trading_days") == len(dates)
            and type(proof.get("stock_dates")) is int and proof["stock_dates"] >= len(dates)
            and proof.get("assignment_sha256") and proof.get("taxonomy_sha256")
            and sources[CLASSIFY].get("api") == "index_classify" and sources[MEMBER].get("api") == "index_member_all"
            and isinstance(counts, dict) and set(counts) == {"Y", "N"}
            and all(type(n) is int and n > 0 for n in counts.values())
            and sum(counts.values()) == sources[MEMBER].get("written_rows") and sources[MEMBER].get("facts_sha256")
            and all(sources[name].get("job_id") and sources[name].get("validation_id")
                    and sources[name]["validation_id"] == anchors[name].get("validation_id")
                    and sources[name].get("data_revision") == anchors[name].get("data_revision")
                    and sources[name].get("scan_sha256") for name in INTERVAL_REFERENCES))
