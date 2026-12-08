"""Advisory clocks over the shared, current canonical database input authority."""

from backend.db.pg_pool import capture_read_snapshot
from backend.services.advisory_historical_range import input_source_plan as sources
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.trading_core.errors import DataUnavailableError


def historical_account_calendar(*, date_plan, program, snapshot, mode):
    """Seal the actual warmup calendar, not only the requested output dates."""
    windows = date_plan.per_program_input_warmup_ranges[program.research_program_id]
    first = min(window.window_start_trade_date for component in windows.components for window in component.day_windows)
    last = date_plan.ordered_trade_dates[-1]
    if mode == "FILE_ONLY":
        calendar = [day for day in snapshot["calendar"] if str(first) <= day <= str(last)]
    else:
        with capture_read_snapshot() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT cal_date FROM market.trading_calendar
                           WHERE is_trading AND cal_date BETWEEN %s AND %s ORDER BY cal_date""",
                (first, last),
            )
            calendar = [str(row[0]) for row in cur.fetchall()]
    if not calendar or calendar[0] != str(first) or calendar[-1] != str(last):
        raise DataUnavailableError(
            "Advisory role history has an incomplete warmup trading calendar",
            context={"reason_code": "ADVISORY_ACCOUNT_CALENDAR_UNAVAILABLE"},
        )
    return calendar


def live_source_plan(*, manifest, clocks, config):
    from backend.services.canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY, CANONICAL_PIT_RULE_VERSION
    from backend.services.strategy_package.account_decision_contract import account_decision_roles
    from backend.services.strategy_package.advisory_input_projection import (
        get_strategy_package_inference_required_window,
    )
    from backend.services.strategy_package.frozen_runtime_self_check import require_runtime_asset_admission

    require_runtime_asset_admission(manifest)
    windows = manifest.source_evidence["runtime_asset_admission"]["self_check_summary"]["account_decision_windows"]
    roles = account_decision_roles(manifest)
    needed = (
        max(
            get_strategy_package_inference_required_window(list(role.factor_order)) + windows[role.component_id] - 1
            for role in roles
        )
        + 5
    )
    with capture_read_snapshot() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT cal_date FROM market.trading_calendar WHERE is_trading AND cal_date<=%s
                       ORDER BY cal_date DESC LIMIT %s""",
            (clocks.data_cutoff, needed + 1),
        )
        calendar = sorted(row[0] for row in cur.fetchall())
        # Future session identity is calendar metadata, not prediction input.
        # Shared plans need all three clocks while market reads stay at cutoff.
        cur.execute(
            """SELECT cal_date FROM market.trading_calendar WHERE is_trading
                       AND cal_date>%s AND cal_date<=%s ORDER BY cal_date""",
            (clocks.data_cutoff, clocks.target_trade_date),
        )
        following = [row[0] for row in cur.fetchall()]
    if len(calendar) != needed + 1 or calendar[-1] != clocks.data_cutoff:
        raise DataUnavailableError(
            "Advisory role window exceeds the authoritative trading calendar",
            context={"reason_code": "ADVISORY_ACCOUNT_CALENDAR_UNAVAILABLE"},
        )
    calendar += following
    if (clocks.decision_date not in calendar or clocks.target_trade_date not in calendar
            or next((day for day in calendar if day > clocks.decision_date), None) != clocks.target_trade_date):
        raise DataUnavailableError(
            "Advisory role target is not the next authoritative trading session",
            context={"reason_code": "ADVISORY_ACCOUNT_CALENDAR_UNAVAILABLE"},
        )
    policy = {
        "policy_hash": canonical_json_sha256(
            {"manifest": manifest.manifest_sha256, "windows": windows, "config": config}
        ),
        "universe_key": CANONICAL_PIT_UNIVERSE_KEY,
        "rule_version": CANONICAL_PIT_RULE_VERSION,
        "reader_contract": sources.READER_CONTRACT,
        "required_components": ["daily", "factor", "pit", "sector"],
        "pit_binding_policy": "advisory_global_pit_v1",
    }
    run_id = (
        "advroles_"
        + canonical_json_sha256({"manifest": manifest.manifest_sha256, "clock": clocks.to_dict(), "policy": policy})[
            :32
        ]
    )
    return sources.build_source_plan(
        mode="DATABASE_ONLY",
        consumer_scope="ADVISORY",
        run_id=run_id,
        days=[{**clocks.to_dict(), "history_start": str(calendar[0])}],
        trading_calendar=[str(day) for day in calendar],
        native_policy=policy,
        package_identity=(manifest.package_id, manifest.manifest_sha256),
    )
