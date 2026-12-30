"""Read the native Tushare full-sync evidence in the consumer's snapshot."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time

from backend.services.sw_industry_history_store import _resolve_observed_handoff, digest as fact_digest
from backend.services.tushare_dataset_specs import SW_INDEX_CLASSIFY, SW_INDEX_MEMBER

from .catalog import CN, RULE_VERSION, SCOPE_VERSION
from .contracts import digest, effective_partition
from .provider import verify_scan
from .stock_scope import filter_stock_rows
from .validation import rows

CLASSIFY = SW_INDEX_CLASSIFY.name
MEMBER = SW_INDEX_MEMBER.name
SOURCE = "tushare:index_member_all"
OFFICIAL = "swsresearch:index_component_stocks"
RESOLUTION = "swsresearch:sw_member_handoff_resolution"


class ReferenceGap(ValueError):
    def __init__(self, dataset, day, reason, **details):
        self.blocker = {"dataset": dataset, "fact_date": str(day), "state": "UNVERIFIED",
                        "reason": reason, **details}
        super().__init__(reason)


def _scan(spec, day, pin, audit, job, actual, parameters, batches):
    dataset = spec.name
    current = effective_partition(pin, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
    if (current["state"] != "VALID" or current.get("dataset") != dataset
            or str(current.get("trade_date")) != str(day)):
        raise ReferenceGap(dataset, day, "decision_partition_not_valid")
    if not actual:
        raise ReferenceGap(dataset, day, "empty_physical_reference")
    metadata = audit.get("metadata") or {}
    scan = metadata.get("provider_scan") or {}
    checks = ((pin.get("metadata") or {}).get("validation") or {}).get("checks") or {}
    if (audit.get("data_source") != "tushare" or audit.get("status") != "success"
            or metadata.get("mode") != spec.query_mode.value or metadata.get("audit_from_target_table")
            or type(metadata.get("integrity_observed_revision")) is not int
            or audit.get("quality_status") != "ok" or audit.get("trade_date") != day
            or metadata.get("integrity_observed_revision") != pin["data_revision"]
            or checks.get("provider") != "tushare" or not checks.get("scan_sha256")
            or checks["scan_sha256"] != scan.get("scan_sha256")
            or scan.get("query_mode") != spec.query_mode.value or scan.get("parameters") != parameters
            or any("pagination_complete" in item and item["pagination_complete"] is not True
                   for item in (scan, metadata))):
        raise ReferenceGap(dataset, day, "decision_source_scan_unbound_or_incomplete")
    try:
        missing, invalid = verify_scan(spec, scan, actual)
    except (KeyError, ValueError, TypeError) as exc:
        raise ReferenceGap(dataset, day, "invalid_provider_scan") from exc
    if missing or invalid:
        raise ReferenceGap(dataset, day, "missing_or_invalid_physical_keys",
                           keys=missing + invalid)
    keys = {tuple(entry["key"]) for entry in scan["entries"]}
    count = len(keys)
    if (not count or len(scan["entries"]) != count or len(actual) != checks.get("physical_rows")
            or len({tuple(r[k] for k in spec.primary_keys) for r in actual}) != len(actual)):
        raise ReferenceGap(dataset, day, "physical_or_scan_count_mismatch",
                           actual=len(actual), expected=checks.get("physical_rows"))
    # Latest attempt, never the last *successful* attempt. The native BY_CODE
    # producer merges scans only after both paginated requests for each L2
    # return normally and their accepted projections have been written.
    summary = job.get("summary") or {}
    stats = summary.get("stats") or {}
    stamps = (job.get("created_at"), audit.get("refreshed_at"), job.get("finished_at"))
    if (not all(isinstance(t, datetime) and t.tzinfo and t.astimezone(CN).date() == day for t in stamps)
            or not stamps[0] <= stamps[1] <= stamps[2]
            or not audit.get("job_id") or job.get("status") != "success"
            or not str(job.get("job_id")) == str(audit["job_id"]) == str(stats.get("job_id"))
            or not summary.get("dataset") == stats.get("dataset") == dataset
            or summary.get("end_date") != str(day) or summary.get("error") or stats.get("error")
            or stats.get("mode") not in {"init", "sync"} or stats.get("mode") != summary.get("mode")
            or not all(type(stats.get(k)) is int for k in
                       ("total_batches", "success_batches", "failed_batches", "inserted_rows"))
            or not batches or stats.get("total_batches") != batches
            or stats.get("success_batches") != batches or stats.get("failed_batches") != 0
            or not audit.get("row_count") == audit.get("written_rows") == stats.get("inserted_rows") == count):
        raise ReferenceGap(dataset, day, "latest_full_sync_unproven", job_id=str(job.get("job_id")))
    return keys, {"job_id": str(job["job_id"]), "finished_at": stamps[2].astimezone(CN).isoformat(),
                  "api": spec.tushare_api, "query_mode": spec.query_mode.value,
                  "scan_sha256": scan["scan_sha256"], "validation_id": pin["validation_id"],
                  "data_revision": pin["data_revision"], "batches": batches, "written_rows": count}


def member_identity(row):
    def iso(value):
        return str(value).replace("-", "") if value else None

    return (row["ts_code"], row["l1_code"], row["l2_code"], row["l3_code"],
            iso(row["in_date"]), iso(row["out_date"]), row["is_new"])


def _verify_handoff(fact, raw, official, day):
    request, row = fact["payload"]["request"], fact["payload"]["row"]
    reference = request.get("official_fact_sha256")
    detail = dict(ts_code=row["ts_code"], l2_code=row["l2_code"], in_date=row["in_date"],
                  official_fact_sha256=reference)
    component = official.get(reference)
    if not component:
        raise ReferenceGap(MEMBER, day, "handoff_official_fact_unproven", **detail)
    parents = [raw.get(key) for key in request.get("tushare_row_sha256", [])]
    if len(parents) != 2 or not all(parents):
        raise ReferenceGap(MEMBER, day, "handoff_tushare_parents_unproven", **detail)
    if any(p["observed_at"] > fact["observed_at"] for p in (*parents, component)):
        raise ReferenceGap(MEMBER, day, "handoff_observed_before_parent", **detail)
    # Replay the producer's pure, pinned correction on the untouched Y/N
    # rows. Both persisted facts must match, including the official L3,
    # component date, body hash and the exact corrected Y row.
    originals = [p["payload"]["row"] for p in parents]
    _, expected = _resolve_observed_handoff(originals, row["l2_code"])
    if (len(expected) != 2 or component["fact_sha256"] != expected[0]["fact_sha256"]
            or fact["fact_sha256"] != expected[1]["fact_sha256"]):
        raise ReferenceGap(MEMBER, day, "handoff_producer_mismatch", **detail)


def _observations(facts, finished):
    # observed_at records local acquisition of a version, never first public
    # visibility. A later observation cannot witness a decision-day scan.
    raw, official = {}, {}
    resolved = []
    for fact in facts:
        payload = fact["payload"]
        source = fact["source_id"]
        row, request = payload["row"], payload["request"]
        if fact["observed_at"] > finished:
            continue
        if (fact["taxonomy_version"] != "SW2021" or payload["taxonomy_version"] != "SW2021"
                or source != payload["source_id"] or fact["fact_sha256"] != fact_digest(payload)
                or fact["source_sha256"] != fact_digest(row)):
            if source == RESOLUTION:
                raise ReferenceGap(MEMBER, finished.astimezone(CN).date(), "handoff_fact_unproven",
                                   ts_code=row["ts_code"], l2_code=row["l2_code"])
            continue
        if source == SOURCE and request == {"l2_code": row["l2_code"], "is_new": row["is_new"]}:
            raw[fact["source_sha256"]] = fact
        elif source == OFFICIAL:
            official[fact["fact_sha256"]] = fact
        elif source == RESOLUTION:
            resolved.append(fact)
    result = {}
    for fact in resolved:
        _verify_handoff(fact, raw, official, finished.astimezone(CN).date())
        result[member_identity(fact["payload"]["row"])] = fact
    for fact in raw.values():
        key = member_identity(fact["payload"]["row"])
        if key not in result or result[key]["observed_at"] < fact["observed_at"]:
            result[key] = fact
    # A historical Y observation cannot corroborate the current projection
    # once an N or another revision of the same primary key has superseded it.
    latest = {}
    for identity, fact in result.items():
        primary = identity[0], identity[2], identity[4]
        previous = latest.get(primary)
        if not previous or previous[0] < fact["observed_at"]:
            latest[primary] = (fact["observed_at"], identity)
        elif previous[0] == fact["observed_at"]:
            latest[primary] = (previous[0], None)
    return {key: result[key] for _, key in latest.values() if key is not None}


def verify_source(day, pins, audits, jobs, classes, members, facts):
    if any(row.get("src") != "SW2021" for row in classes):
        raise ReferenceGap(CLASSIFY, day, "taxonomy_version_mismatch",
                           codes=[r["index_code"] for r in classes if r.get("src") != "SW2021"])
    class_keys, taxonomy = _scan(SW_INDEX_CLASSIFY, day, pins.get(CLASSIFY), audits.get(CLASSIFY, {}),
                                 jobs.get(CLASSIFY, {}), classes, [{}], 1)
    l2 = sorted(row["index_code"] for row in classes if row["level"] == "L2")
    if not l2 or any((code,) not in class_keys for code in l2):
        raise ReferenceGap(CLASSIFY, day, "unverified_l2_encoder", codes=sorted(set(l2) - {k[0] for k in class_keys}))
    members = filter_stock_rows(members)
    keys, membership = _scan(SW_INDEX_MEMBER, day, pins.get(MEMBER), audits.get(MEMBER, {}),
        jobs.get(MEMBER, {}), members, {"requested_codes": l2, "skip_date_params": True}, len(l2))
    observed = _observations(facts, jobs[MEMBER]["finished_at"])
    flags = Counter()
    evidence, observation_times = [], []
    retained = audits[MEMBER]["metadata"].get("omitted_delisted_active_retained", {}).get("items", [])
    omissions = {(item["l2_code"], item["ts_code"], item["in_date"]) for item in retained
                 if item.get("list_status") == "D" and item.get("delist_date") and item["delist_date"] <= str(day)}
    for row in members:
        key = (row["l2_code"], row["ts_code"], str(row["in_date"]))
        if not row["in_date"] or (row["out_date"] and row["out_date"] < row["in_date"]) or (
                row["is_new"] != ("N" if row["out_date"] else "Y")):
            raise ReferenceGap(MEMBER, row["in_date"] or day, "invalid_effective_interval",
                               ts_code=row["ts_code"], l2_code=row["l2_code"], out_date=str(row["out_date"]))
        if key not in keys:
            if key in omissions and row["is_new"] == "Y":
                continue  # Still forbidden inside actual consumed dates.
            raise ReferenceGap(MEMBER, day, "unscanned_membership", ts_code=row["ts_code"],
                               l2_code=row["l2_code"], in_date=str(row["in_date"]))
        witness = observed.get(member_identity(row))
        if not witness:
            raise ReferenceGap(MEMBER, day, "sw2021_source_fact_unproven", ts_code=row["ts_code"],
                               l2_code=row["l2_code"], in_date=str(row["in_date"]), is_new=row["is_new"])
        flags[row["is_new"]] += 1
        evidence.append(witness["fact_sha256"])
        observation_times.append(witness["observed_at"].astimezone(CN).isoformat())
    if set(flags) != {"Y", "N"} or sum(flags.values()) != len(keys):
        raise ReferenceGap(MEMBER, day, "full_current_and_ended_scan_unproven", flags=dict(flags))
    proof = {CLASSIFY: taxonomy, MEMBER: {**membership, "is_new": dict(flags),
             "local_observation_range": [min(observation_times), max(observation_times)],
             "facts_sha256": digest(sorted(evidence))}}
    return proof, class_keys, keys, members, observed


def read_source(conn, day: date, pins, *, lock=False):
    names = [CLASSIFY, MEMBER]
    audits = rows(conn, """SELECT * FROM market.dataset_date_refresh_audit
        WHERE dataset=ANY(%s) AND data_source='tushare' AND trade_date=%s ORDER BY dataset"""
        + (" FOR SHARE" if lock else ""), (names, day))
    jobs = rows(conn, """SELECT DISTINCT ON (summary->>'dataset') job_id,status,summary,created_at,finished_at
        FROM market.ingestion_jobs WHERE summary->>'dataset'=ANY(%s) AND created_at >= %s
        ORDER BY summary->>'dataset',created_at DESC,job_id DESC""",
        (names, datetime.combine(day, time.min, CN)))
    classes = rows(conn, "SELECT * FROM market.sw_index_classify ORDER BY index_code")
    members = rows(conn, "SELECT * FROM market.sw_index_member ORDER BY ts_code,in_date,l2_code")
    facts = rows(conn, """SELECT * FROM market.sw_industry_source_fact_v1
        WHERE taxonomy_version='SW2021' AND source_id=ANY(%s)""", ([SOURCE, RESOLUTION, OFFICIAL],))
    return classes, verify_source(day, pins, {a["dataset"]: a for a in audits},
        {j["summary"]["dataset"]: j for j in jobs}, classes, members, facts)
