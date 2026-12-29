"""Daily ledger consumption for new forward publications; never starts collection."""
from datetime import date

from backend.services.data_integrity.contracts import aggregate_day
from backend.services.data_integrity.inputs import InputReadinessError, ready_binding, verify_current
from backend.services.data_integrity.service import DailyIntegrityService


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
    if (len(days) != binding["dependencies"]["window_trading_days"] or max(days) != decision_date
            or len(refs) != len(days) * len(datasets)
            or len({(ref["dataset"], ref["fact_date"]) for ref in refs}) != len(refs)
            or any(ref["dataset"] not in datasets or type(ref.get("data_revision")) is not int
                   or ref["data_revision"] < 0 or not ref.get("validation_id") for ref in refs)):
        raise InputReadinessError("策略包输入分区或校验凭证不完整")
    return binding


class AdvisoryInputReadiness:
    def __init__(self, service=None):
        self.service = service or DailyIntegrityService()

    def prepare(self, package_ids, decision_date):
        if not package_ids or len(set(package_ids)) != len(package_ids):
            raise InputReadinessError("forward package identities must be nonempty and unique")
        context = {"decision_date": str(decision_date), "package_ids": list(package_ids)}
        bindings, blocked = {}, []
        try:
            with self.service.advisory_snapshot(decision_date) as (daily, read_package):
                _require_daily_sync(daily, decision_date)
                for package_id in package_ids:
                    try:
                        bindings[package_id] = _package_binding(read_package(package_id), package_id, decision_date)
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
