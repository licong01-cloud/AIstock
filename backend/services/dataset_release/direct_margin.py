"""Source and release boundaries for isolated direct monthly candidates."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
import json
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .direct_monthly import DirectMonthlyLayout


def _meta_reaches_cutoff(path: Path, cutoff: date) -> bool:
    if not path.is_file():
        return False
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return value.get("end") == cutoff.isoformat()


def _calendar_reaches_cutoff(path: Path, cutoff: date) -> bool:
    if not path.is_file():
        return False
    try:
        lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    except (OSError, UnicodeDecodeError):
        return False
    return bool(lines) and lines[-1][:10] == cutoff.isoformat()


def parse_margin_cutoff(value: str | None, target: date) -> date | None:
    if value is None:
        return None
    day = date.fromisoformat(value)
    if day.isoformat() != value or day >= target:
        raise ValueError("deferred margin cutoff must be YYYY-MM-DD before the target")
    return day


def margin_binding(layout: DirectMonthlyLayout) -> dict:
    if layout.deferred_margin_cutoff is None:
        return {}
    from .monthly_repair_inputs import deferred_margin_authority

    if type(layout.deferred_margin_cutoff) is not date or layout.deferred_margin_cutoff >= layout.cutoff:
        raise ValueError("deferred margin cutoff must precede target")
    payload = {
        "deferred_source_dates": [{
            "dataset": "margin_detail",
            "trade_date": layout.cutoff.isoformat(),
            "reason_code": "USER_DEFERRED_COLLECTION",
        }],
        "target_cutoff": layout.cutoff.isoformat(),
        "deferred_dataset": "margin_detail",
        "deferred_margin_cutoff": layout.deferred_margin_cutoff.isoformat(),
        "candidate_only": True,
        "stop_after": "LOCAL_VALIDATE",
        "deployable": False,
        "activatable": False,
        "deployment_count": 0,
        "activation_count": 0,
    }
    authority = deferred_margin_authority(payload, target_cutoff=layout.cutoff)
    return {**payload, "deferred_margin_authority_sha256": authority}


def _audit_margin_days(session, ledger, days, deferred, fetch_rows):
    from backend.services.tushare_dataset_specs import MARGIN_DETAIL
    from .monthly_frozen_source_audit import GateCounter, audit_margin_publication

    month_start = days[-1].replace(day=1)

    for day in days:
        rows = []
        for item in session.stream("margin_detail", {"start": day, "end": day}, fetch_rows=fetch_rows):
            payload = item.get("row_payload", item)
            row = json.loads(payload) if isinstance(payload, str) else payload
            if str(row.get("trade_date")) != day.isoformat() or not row.get("ts_code"):
                raise ValueError(f"invalid margin_detail key at {day}")
            rows.append(row)
        declarations = ledger.rows.get(("margin_detail", day), ())
        if day == deferred:
            if rows or any(row.get("status") == "success" for row in declarations):
                raise ValueError("margin_detail already published or partial, deferral refused")
            continue
        receipt = {
            "eligible_sources": ledger.eligible_sources,
            "eligible_quality_statuses": ledger.eligible_quality_statuses,
            "rows": [{"dataset": "margin_detail", "trade_date": day.isoformat(),
                      "sources": declarations}],
        }
        gate = GateCounter("financial_moneyflow")
        audit_margin_publication(day=day, rows=rows, receipt=receipt, gate=gate,
                                 minimum_rows=MARGIN_DETAIL.min_expected_rows if day >= month_start else 0)
        if gate.status != "PASS":
            raise ValueError(f"incomplete or invalid margin_detail publication at {day}")


def _require_target_publication(ledger, dataset: str, target: date) -> None:
    rows = ledger.rows.get((dataset, target), ())
    if (dataset, target) in (ledger.consumer_partition_projections or {}):
        return  # The same-snapshot consumer proof was verified by partition_digest.
    canonical = [row for row in rows if row.get("data_source") == "canonical_db"]
    for row in canonical or rows:
        if not canonical and (
            row.get("data_source") not in ledger.eligible_sources[dataset]
            or row.get("quality_status") not in ledger.eligible_quality_statuses[dataset]
            or row.get("status") != "success" or row.get("error_present") is not False
        ):
            continue
        if row.get("quality_status") == "empty_valid":
            continue
        expected = row.get("expected_rows")
        observed = row.get("row_count")
        if type(observed) is int and observed > 0 and (expected is None or observed >= expected):
            return
    raise ValueError(f"{dataset} publication incomplete at {target}")


def audit_source(layout: DirectMonthlyLayout, days: list[date]) -> dict:
    """Audit the direct rebuild against provider facts in one read-only SOURCE transaction."""
    from .monthly_source_progress import MonthlyObservedSourceAuthority
    from .profile import load_dataset_profile
    from .source_authority import MonthlySourceAuthority, PostgresSourceSnapshotSession

    target = layout.cutoff
    effective = layout.deferred_margin_cutoff or target
    if not days or days[-1] != target or (layout.deferred_margin_cutoff and days[-2:] != [effective, target]):
        raise ValueError("margin cutoff must be the immediately preceding trading day")
    profile = load_dataset_profile(Path(__file__).resolve().parents[3] / "configs/datasets/qe_backtest_monthly_v2.yaml")
    # Refresh proofs use the snapshot reader only. The CAS-backed freezer never runs.
    authority = MonthlyObservedSourceAuthority(profile, cas=None, progress=lambda _: None,
                                               month_start=target.replace(day=1))
    with PostgresSourceSnapshotSession(profile.resource_policy) as session:
        ledger = authority._freeze_refresh_audit(session, cutoff=target, checkpoint=lambda: None)
        if not ledger.trading_dates or tuple(day for day in days if day >= target.replace(day=1)) != ledger.trading_dates:
            raise ValueError("candidate calendar differs from official target month")
        digests = {}
        for query in authority._database_query_specs():
            if query.date_expression is None:
                continue
            dataset = str(query.audit_dataset)
            if dataset in digests:
                continue
            end = effective if dataset == "margin_detail" else target
            if end < ledger.trading_dates[0]:
                continue  # A first-session deferral is still covered by the historical ledger below.
            digests[dataset] = ledger.partition_digest(dataset, ledger.trading_dates[0], end)
            # Empty days are meaningful for event streams such as suspend_d only.
            if dataset not in {"suspend_d", "margin_detail"}:
                _require_target_publication(ledger, dataset, target)
        history = MonthlySourceAuthority(profile, cas=None)._freeze_refresh_audit(
            session, cutoff=target, checkpoint=lambda: None,
        )
        if [day for day in history.trading_dates if day >= profile.start_date] != days:
            raise ValueError("direct calendar differs from official source history")
        digests["margin_detail"] = history.partition_digest("margin_detail", days[0], effective)
        _audit_margin_days(session, history, days, target if layout.deferred_margin_cutoff else None,
                           profile.resource_policy.validation_read_chunk_rows)
    return {"source_partition_digests": digests, "margin_detail_through": effective.isoformat()}


def validate_publications(layout: DirectMonthlyLayout, days: list[date]) -> dict:
    import pandas as pd

    receipt = audit_source(layout, days)
    month = {day for day in days if day >= layout.cutoff.replace(day=1)}
    for name in ("daily_pv", "daily_basic", "moneyflow", "bak_basic", "cyq_perf", "sector_data", "margin_detail"):
        expected = layout.cutoff
        if name == "margin_detail" and layout.deferred_margin_cutoff:
            expected = layout.deferred_margin_cutoff
        with pd.HDFStore(layout.factor_root / f"{name}.h5", mode="r") as store:
            table = store.get_storer("data").table
            observed = set()
            for start in range(0, table.nrows, 250_000):
                dates = pd.to_datetime(table.read(start, start + 250_000, field="datetime"), unit="ns")
                observed.update(dates.normalize().unique().date)
        required = {day for day in days if day <= expected} if name == "margin_detail" else month
        if not required.issubset(observed) or not observed or max(observed) != expected:
            raise ValueError(f"{name} publication coverage differs through {expected}")
    _require_minute_session(layout.components_root / "minute_bin_candidate", month, layout.cutoff)
    return {**receipt, **margin_binding(layout), "minute_240_bar_date": layout.cutoff.isoformat()}


def _require_minute_session(root: Path, month: set[date], cutoff: date) -> None:
    """Read only the cutoff slice of Qlib features, accounting for each file's start index."""
    import numpy as np

    calendar = root / "calendars/1min.txt"
    with calendar.open(encoding="utf-8") as handle:
        stamps = [line.strip() for line in handle if line.strip()]
    if not month.issubset({date.fromisoformat(line[:10]) for line in stamps}):
        raise ValueError("minute calendar misses required sessions")
    if any(previous >= current for previous, current in zip(stamps, stamps[1:])):
        raise ValueError("minute calendar is duplicated or out of order")
    if sum(line[:10] == cutoff.isoformat() for line in stamps) != 240:
        raise ValueError("minute calendar requires 240 distinct cutoff bars")
    start = len(stamps) - 240
    if stamps[start][:10] != cutoff.isoformat():
        raise ValueError("minute calendar extends past cutoff")

    def complete(path: Path) -> bool:
        if not path.is_file() or path.is_symlink():
            return False
        with path.open("rb") as handle:
            header = np.fromfile(handle, dtype="<f4", count=1)
            if not header.size or not np.isfinite(header[0]) or not 0 <= header[0] <= start:
                return False
            offset = int(header[0])
            if offset != header[0]:
                return False
            handle.seek(4 * (1 + start - offset))
            bars = np.fromfile(handle, dtype="<f4", count=240)
        if bars.size != 240 or not np.isfinite(bars).all():
            return False
        return bool((bars >= 0).all() if path.name.startswith("volume.") else (bars > 0).all())

    for instrument in (root / "features").glob("*"):
        if instrument.is_dir() and not instrument.is_symlink() and all(
            complete(instrument / f"{field}.1min.bin") for field in ("close", "open", "high", "low", "volume")
        ):
            return
    raise ValueError(f"minute features lack a complete 240-bar stock day at {cutoff}")


def revalidate_ready(layout: DirectMonthlyLayout, validator) -> dict:
    from .direct_monthly import DirectMonthlyError

    require_publishable(layout.candidate_root, DirectMonthlyError)
    reports = tempfile.mkdtemp(prefix=f".{layout.candidate_root.name}.recheck-", dir=layout.candidate_parent)
    receipt = dict(validator(replace(layout, smoke_reports_root=Path(reports))))
    target = layout.cutoff.isoformat()
    if (
        receipt.get("status") != "PASS" or not receipt.get("source_partition_digests")
        or receipt.get("margin_detail_through") != target or receipt.get("minute_240_bar_date") != target
    ):
        raise DirectMonthlyError("existing candidate lacks strict validation evidence")
    return receipt


def require_publishable(root: Path, error: type[Exception], *, manifest=None) -> None:
    """Block an unresolved candidate even if a later step has replaced its manifest."""
    records = {"qe_dataset_manifest.json": manifest} if manifest is not None else {}
    factor = "components/factor_h5_static_candidate_v2/meta.json"
    for name in ("direct_monthly_state.json", "qe_dataset_manifest.json", factor):
        if manifest is not None and name == "qe_dataset_manifest.json":
            continue
        path = root / name
        try:
            if path.is_symlink():
                raise error(f"linked publication evidence: {name}")
            records[name] = json.loads(path.read_bytes())
        except FileNotFoundError:
            if name == factor and path.parent.exists():
                raise error("missing factor publication evidence") from None
            continue
        except (ValueError, OSError) as exc:
            raise error(f"unreadable publication evidence: {name}") from exc
    for record in records.values():
        if not isinstance(record, dict) or not record:
            raise error("invalid candidate publication evidence")
        pending = [record]
        while pending:
            value = pending.pop()
            if isinstance(value, list):
                pending.extend(value)
                continue
            if not isinstance(value, dict):
                continue
            if (
                value.get("deferred_source_dates") or value.get("deferred_margin_cutoff") is not None
                or value.get("deferred_margin_authority_sha256") is not None
                or any(key in value and value[key] is not True for key in ("deployable", "activatable"))
                or value.get("stop_after") == "LOCAL_VALIDATE"
                or value.get("deferred_dataset") or value.get("status") in ("LOCAL_VALIDATE", "LOCAL_VALIDATED")
                or "USER_DEFERRED_COLLECTION" in value.values()
            ):
                raise error("USER_DEFERRED_COLLECTION is restricted to LOCAL_VALIDATE")
            pending.extend(value.values())
    state = records.get("direct_monthly_state.json")
    if state is not None and state.get("status") != "CANDIDATE_READY":
        raise error("direct monthly candidate is not ready for publication")
    root_manifest = records.get("qe_dataset_manifest.json")
    if root_manifest and not (root_manifest.get("release_id") or root_manifest.get("dataset_manifest_sha256")):
        raise error("missing root publication identity")
    if not (state or root_manifest):
        raise error("missing root publication evidence")
