"""Daily ledger consumption for new forward publications; never starts collection."""
from datetime import date

from psycopg2.extras import RealDictCursor

from backend.services.data_integrity.catalog import INTERVAL_REFERENCES, RULE_VERSION, SCOPE_VERSION, canonical_dataset
from backend.services.data_integrity.contracts import aggregate_day, effective_partition
from backend.services.data_integrity.inputs import InputReadinessError, ready_binding, verify_current
from backend.services.data_integrity.service import DailyIntegrityService


def _suspension_pin(row, decision_date):
    effective = effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
    context = {"dataset": "suspend_d", "fact_date": str(decision_date)}
    if (effective["state"] != "VALID" or effective.get("dataset") != "suspend_d"
            or effective.get("trade_date") != decision_date):
        raise InputReadinessError("决策日停牌分区未通过校验", context=context)
    return {**context, **{key: effective[key] for key in (
        "data_revision", "validated_revision", "validation_id", "scope_version", "rule_version")}}


def verify_suspension(conn, decision_date, expected, *, lock=False):
    """Require the same certified event scan for market reads and publication."""
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT dataset,trade_date,data_revision,validated_revision,
                              validation_status,validation_id,scope_version,rule_version
                       FROM market.dataset_date_refresh_audit
                       WHERE data_source='canonical_db' AND dataset='suspend_d' AND trade_date=%s"""
                    + (" FOR SHARE" if lock else ""), (decision_date,))
        current = _suspension_pin(cur.fetchone(), decision_date)
    if current != expected:
        raise InputReadinessError("决策日停牌分区已修订",
                                  context={"dataset": "suspend_d", "fact_date": str(decision_date)})


def _require_daily_sync(daily, decision_date):
    """A late-session obligation can become overdue before the target open."""
    if (daily.get("fact_date") != str(decision_date) or daily.get("is_trading") is not True
            or daily.get("future") is not False or type(daily.get("same_day_complete")) is not bool
            or type(daily.get("all_sync_complete")) is not bool):
        raise InputReadinessError("决策日完整性未知")
    obligations = daily["obligations"]
    partitions = daily["partitions"]
    lags = {o["dataset"]: o["lag_trading_days"] for o in obligations}
    if (not lags or len(lags) != len(obligations) or len(lags) != len(partitions)
            or set(lags) != {p["dataset"] for p in partitions}
            or any(type(lag) is not int or lag < 0 for lag in lags.values())
            or 0 not in lags.values()):
        raise InputReadinessError("决策日同步目录与分区不匹配")
    blockers = []
    for item in partitions:
        if item["fact_date"] != str(decision_date):
            raise InputReadinessError("同步分区日期与决策日不符")
        if lags[item["dataset"]] > 0:
            continue  # Still mandatory below if the package consumes it.
        if (item.get("source_complete") is not True or item.get("current") is not True
                or item.get("state") not in {"VALID", "NOT_APPLICABLE"}):
            blockers.append({"dataset": item["dataset"], "state": item.get("state"),
                             "due_at": item["due_at"].isoformat() if item.get("due_at") else None})
    if blockers:
        raise InputReadinessError("决策日数据尚未同步或校验完成",
                                  context={"state": daily["state"], "blockers": blockers})
    # COMPLETE has same_day_complete=False. The latter only describes the
    # IN_PROGRESS case where every unfinished later session is still NOT_DUE.
    summary = aggregate_day(partitions, trading_day=True)
    pending = [p for p in partitions if p.get("source_complete") is not True]
    later_only = bool(pending) and all(p["state"] == "NOT_DUE" and p["due_at"] is not None
                                       and p["due_at"].date() > decision_date for p in pending)
    if (any(daily.get(key) != value for key, value in summary.items())
            or daily["same_day_complete"] != (summary["state"] == "IN_PROGRESS" and later_only)):
        raise InputReadinessError("决策日完整性汇总与分区不一致")


def _package_binding(result, package_id, decision_date):
    if (result.get("state") != "READY" or result.get("consumer_ready") is not True
            or result.get("prediction_ready") is not True or result.get("blockers") != []):
        raise InputReadinessError("策略包依赖尚未就绪", context={key: result.get(key) for key in
            ("state", "consumer_ready", "prediction_ready", "blockers", "reason", "reason_code")})
    if (result.get("consumer") != "ADVISORY" or result.get("binding_id") != package_id
            or result.get("data_date") != str(decision_date) or result.get("fact_date") != str(decision_date)):
        raise InputReadinessError("策略包就绪凭证身份或决策日不符")
    binding = ready_binding(result)
    datasets = set(binding["dependencies"]["datasets"])
    refs = result["partition_refs"]
    days = {date.fromisoformat(ref["fact_date"]) for ref in refs}
    if INTERVAL_REFERENCES.intersection(datasets):
        from backend.services.data_integrity.interval_reference import check_proof
        if not check_proof(result.get("interval_reference"), refs, sorted(days)):
            raise InputReadinessError("区间参考数据未绑定决策日同步与历史覆盖凭证")

    def certified(ref):
        if ref["dataset"] not in datasets:
            return False
        if ref["dataset"] in INTERVAL_REFERENCES and ref["fact_date"] < str(decision_date):
            projection = ref.get("consumer_projection")
            proof = result["interval_reference"]
            if projection == {"policy": proof["policy"], "scope_sha256": proof["assignment_sha256"]}:
                return True
        return (type(ref.get("data_revision")) is int and ref["data_revision"] >= 0
                and bool(ref.get("validation_id")))

    if (len(days) != binding["dependencies"]["window_trading_days"] or max(days) != decision_date
            or len(refs) != len(days) * len(datasets)
            or len({(ref["dataset"], ref["fact_date"]) for ref in refs}) != len(refs)
            or not all(map(certified, refs))):
        raise InputReadinessError("策略包输入分区或校验凭证不完整")
    return binding


def _wait_probe(result, package_id, daily):
    """Keep just one independently blocking, dated partition as a negative hint."""
    if (result.get("state") != "WAITING" or not result.get("blockers")
            or result.get("binding_id") != package_id or result.get("consumer") != "ADVISORY"
            or result.get("data_date") != daily["fact_date"] or not result.get("manifest_sha256")):
        return None
    gap = result["blockers"][0]
    deps = result["dependencies"]
    if (gap["dataset"] in INTERVAL_REFERENCES or gap["dataset"] not in deps["datasets"]
            or gap["state"] not in {"UNVERIFIED", "ERROR", "INCOMPLETE"}
            or gap["fact_date"] > daily["fact_date"]):
        return None
    return {"package_id": package_id, "manifest_sha256": result["manifest_sha256"],
            "window": deps["window_trading_days"], "catalogue_id": daily["catalogue_id"],
            "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION,
            "dataset": canonical_dataset(gap["dataset"]), "fact_date": gap["fact_date"], "state": gap["state"]}


def _still_blocked(conn, daily, probe):
    from backend.services.data_integrity.advisory_scope import STOCK_DATASETS

    if (probe["dataset"] in INTERVAL_REFERENCES
            or probe.get("catalogue_id") != daily["catalogue_id"] or probe.get("scope_version") != SCOPE_VERSION
            or probe.get("rule_version") != RULE_VERSION
            # An incomplete stock partition may now be admissible for a changed PIT pool.
            or (probe["state"] == "INCOMPLETE" and probe["dataset"] in STOCK_DATASETS)):
        return False
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT a.dataset,a.trade_date,a.data_revision,a.validated_revision,
                              a.validation_status,a.validation_id,a.scope_version,a.rule_version,
                              a.metadata->'validation'->'checks'->>'coverage_basis' AS coverage_basis
                       FROM strategy_pkg.package p
                       LEFT JOIN market.dataset_date_refresh_audit a
                         ON a.data_source='canonical_db' AND a.dataset=%s AND a.trade_date=%s
                       WHERE p.package_id=%s AND p.manifest_sha256=%s AND p.package_status<>'RETIRED'
                         AND %s::date IN (SELECT cal_date FROM market.trading_calendar
                                          WHERE is_trading AND cal_date<=%s ORDER BY cal_date DESC LIMIT %s)""",
                    (probe["dataset"], probe["fact_date"], probe["package_id"], probe["manifest_sha256"],
                     probe["fact_date"], daily["fact_date"], probe["window"]))
        row = cur.fetchone()
    if row is None:
        return False
    row["metadata"] = {"validation": {"checks": {"coverage_basis": row.get("coverage_basis")}}}
    current = effective_partition(row, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)
    return not current["source_complete"] and current["state"] == probe["state"]


class AdvisoryInputReadiness:
    def __init__(self, service=None):
        self.service = service or DailyIntegrityService()

    def prepare(self, package_ids, decision_date, *, signal_inputs=None, previous_wait=None):
        if not package_ids or len(set(package_ids)) != len(package_ids):
            raise InputReadinessError("forward package identities must be nonempty and unique")
        context = {"decision_date": str(decision_date), "package_ids": list(package_ids)}
        bindings, blocked = {}, []
        try:
            with self.service.advisory_snapshot(decision_date) as (daily, read_package, conn):
                _require_daily_sync(daily, decision_date)
                previous = (previous_wait or {}).get("context") or {}
                probe = previous.get("wait_probe")
                if (probe and previous.get("decision_date") == context["decision_date"]
                        and previous.get("package_ids") == context["package_ids"]
                        and probe["package_id"] in package_ids and _still_blocked(conn, daily, probe)):
                    raise InputReadinessError(previous_wait["message"], context=previous)
                if signal_inputs is not None:
                    row = next((p for p in daily["partitions"] if p["dataset"] == "suspend_d"), None)
                    signal_inputs["suspend_d"] = _suspension_pin(row, decision_date)
                for package_id in package_ids:
                    try:
                        result = read_package(package_id)
                        if "wait_probe" not in context and (probe := _wait_probe(result, package_id, daily)):
                            context["wait_probe"] = probe
                        bindings[package_id] = _package_binding(result, package_id, decision_date)
                    except InputReadinessError as exc:
                        blocked.append({"package_id": package_id, "message": str(exc), **exc.context})
                    except Exception as exc:
                        blocked.append({"package_id": package_id, "error_type": type(exc).__name__})
        except InputReadinessError as exc:
            raise InputReadinessError(str(exc), context={**context, **exc.context}) from exc
        except Exception as exc:
            raise InputReadinessError("决策日完整性读取失败",
                                      context={**context, "error_type": type(exc).__name__}) from exc
        if blocked:
            raise InputReadinessError("策略包依赖未就绪或读取失败", context={**context, "packages": blocked})
        return bindings

    def recheck(self, bindings):
        with self.service.repository.transaction(readonly=True) as conn:
            verify_current(conn, bindings)


def summaries(bindings):
    return {p: {"binding_sha256": b["binding_sha256"], "input_binding_sha256": b["input_binding_sha256"],
        "manifest_sha256": b["manifest_sha256"], "data_date": b["data_date"],
        "window_trading_days": b["dependencies"]["window_trading_days"],
        "partition_count": len(b["partition_refs"]), "historical_first_availability_claimed": False}
        for p, b in bindings.items()}
