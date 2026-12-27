"""Pure validation of resolved monthly factor inputs."""
import hashlib
import json
from datetime import date


def resolve_monthly_plan(node_id, params, *, read_verified_pit):
    """Read the active profile once, including when activation races the preview."""
    from ..dataset_release.active_task_binding import freeze_active_dataset_task_binding
    from .qe_active_dataset_profile import (
        _calendar_dates,
        load_active_qe_profile,
        resolve_active_dataset_consumer_binding,
    )

    profile = load_active_qe_profile()
    if profile is None:
        raise ValueError("active profile unavailable")
    envelope = freeze_active_dataset_task_binding(
        consumer_id="factor_research",
        node_id=node_id,
        resolver=lambda **scope: resolve_active_dataset_consumer_binding(profile=profile, **scope),
    )
    calendar = _calendar_dates(profile)
    end = profile.defaults["backtest_end"]
    if date.fromisoformat(end) not in calendar:
        raise ValueError("backtest_end absent from release calendar")
    pit = read_verified_pit(envelope["binding"])
    snapshot = dict(
        release_id=envelope["release_id"],
        manifest_sha256=envelope["dataset_manifest_sha256"],
        pit_version=pit["pit_version"],
        universe_key=pit["universe_key"],
        rule_digest=pit["rule_digest"],
        calendar_start=calendar[0].isoformat(),
        calendar_end=calendar[-1].isoformat(),
        backtest_end=end,
        start_date=profile.defaults["train_start"],
    )
    return {**monthly_plan(snapshot, params), "dataset_binding": envelope}


def monthly_plan(snapshot, params):
    identity = {}
    for key in ("release_id", "manifest_sha256", "pit_version", "universe_key",
                "rule_digest", "calendar_start", "calendar_end", "backtest_end", "start_date"):
        value = snapshot.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(key)
        identity[key] = value
    first, start, end, last = (
        date.fromisoformat(identity[key]) for key in
        ("calendar_start", "start_date", "backtest_end", "calendar_end")
    )
    if not first <= start <= end <= last:
        raise ValueError("outside release calendar")
    if identity["universe_key"].lower().startswith("filtered_pool_"):
        raise ValueError("static pool")
    identity["execution"] = "TWAP"
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    identity["binding_digest"] = hashlib.sha256(encoded).hexdigest()
    identity["source"] = "factor_research"
    for key in ("target_end", "end_date", "as_of_date", "data_date", "window_backtest_end"):
        identity[key] = identity["backtest_end"]
    for key, expected in identity.items():
        if key in params and params[key] is not None and params[key] != expected:
            raise ValueError(f"refresh preview: {key}")
    return identity


def cache_delta(plan, definitions, records, moneyflow):
    groups = {key: [] for key in ("disabled", "constant", "immature", "missing", "failed", "ready")}
    for factor_id, definition in definitions.items():
        state = definition["state"]
        if state in ("disabled", "constant", "immature"):
            groups[state].append(factor_id)
            continue
        if state != "enabled":
            raise ValueError(state)
        record = records.get(factor_id, {})
        if (not definition.get("digest") or not moneyflow
                or record.get("binding_digest") != plan["binding_digest"]
                or record.get("moneyflow") != moneyflow
                or record.get("definition_digest") != definition["digest"]):
            groups["missing"].append(factor_id)
        elif record.get("status") != "SUCCESS":
            groups["failed"].append(factor_id)
        else:
            groups["ready"].append(factor_id)
    return groups
