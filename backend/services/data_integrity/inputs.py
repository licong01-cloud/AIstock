"""Capture revision references and actual inputs in the SAME short snapshot."""
from contextlib import contextmanager
from datetime import date
import json

from psycopg2.extras import RealDictCursor

from backend.db.pg_pool import capture_read_snapshot
from .catalog import INTERVAL_REFERENCES
from .contracts import digest
from .repository import schema_installed
from backend.services.trading_core.errors import DataUnavailableError


class InputReadinessError(DataUnavailableError):
    error_code = "ADVISORY_INPUT_NOT_READY"


def require_advisory_assets(package_id, record, *, manifest=None):
    """Use asset admission, never the legacy research lifecycle, for Advisory."""
    from types import SimpleNamespace
    from backend.services.strategy_package.asset_eligibility import StrategyPackageAssetEligibilityService
    from backend.services.strategy_package.models import StrategyPackageManifest

    if manifest is None:
        manifest = StrategyPackageManifest.model_validate(record["manifest_json"])
    StrategyPackageAssetEligibilityService().require_eligible(SimpleNamespace(
        package_id=package_id, manifest_sha256=record["manifest_sha256"],
        package_status=record["package_status"], manifest=manifest,
    ))
    return manifest


def ready_binding(readiness):
    """Bind resolved content once; producer quality is diagnostic, not a token."""
    required = ("binding_id", "manifest_sha256", "data_date", "dependencies", "partition_refs", "global_pit")
    if (not isinstance(readiness, dict) or any(not readiness.get(key) for key in required)
            or not readiness["dependencies"].get("datasets")):
        raise InputReadinessError("策略包、输入窗口或 PIT 身份无法绑定")
    body = {key: readiness[key] for key in required}
    if readiness.get("consumer") == "ADVISORY":
        body["consumer"] = "ADVISORY"
    if "input_scope" in readiness:
        body["input_scope"] = readiness["input_scope"]
    if "interval_reference" in readiness:
        body["interval_reference"] = readiness["interval_reference"]
    body = json.loads(json.dumps(body, default=str))
    body["partition_refs"] = [{**{key: ref.get(key) for key in ("dataset", "fact_date", "data_revision")},
        **({"consumer_projection": {key: ref["consumer_projection"][key]
            for key in ("policy", "scope_sha256", "missing_as_nan") if key in ref["consumer_projection"]}}
           if ref.get("consumer_projection") is not None else {})} for ref in body["partition_refs"]]
    body["input_binding_sha256"] = digest({k:v for k,v in body.items() if k != "input_binding_sha256"})
    return {**body, "binding_sha256": digest(body)}


def check_binding(binding):
    if (not isinstance(binding, dict) or not binding.get("binding_sha256")
            or digest({k: v for k, v in binding.items() if k != "binding_sha256"}) != binding["binding_sha256"]):
        raise InputReadinessError("冻结输入绑定身份不符")


def verify_partition_refs(expected, actual, *, input_scope=None):
    """Check frozen content identity only, never producer acceptance metadata.

    Missing historical ledger rows remain untracked, not a fabricated VALID.
    A known newer content revision must not silently replace a frozen input.
    """
    rows = {(r["dataset"], str(r.get("trade_date", r.get("fact_date")))): r for r in (actual or [])}
    if len(rows) != len(actual or []):
        raise InputReadinessError("输入分区证明重复")
    for ref in expected:
        row = rows.get((ref["dataset"], ref["fact_date"]))
        revision = row.get("data_revision") if row else None
        expected_revision = ref.get("data_revision")
        if revision is not None and revision != expected_revision and not (expected_revision is None and revision == 0):
            raise InputReadinessError("冻结输入内容已修订", context={"dataset": ref["dataset"], "fact_date": ref["fact_date"]})


def _verify_interval_anchors(binding, actual):
    if not INTERVAL_REFERENCES.intersection(binding["dependencies"]["datasets"]):
        return
    from .interval_reference import check_proof
    from .catalog import RULE_VERSION, SCOPE_VERSION
    from .contracts import effective_partition
    end = binding["data_date"]
    dates = sorted({ref["fact_date"] for ref in binding["partition_refs"]})
    anchors = [{**r, "fact_date": str(r.get("trade_date", r.get("fact_date")))} for r in actual or ()
               if r["dataset"] in INTERVAL_REFERENCES and str(r.get("trade_date", r.get("fact_date"))) == end]
    if (not dates or dates[-1] != end or not check_proof(binding.get("interval_reference"), anchors, dates)
            or any(effective_partition(r, scope_version=SCOPE_VERSION, rule_version=RULE_VERSION)["state"] != "VALID"
                   for r in anchors)):
        raise InputReadinessError("区间参考数据决策日校验凭证已失效")


def verify_capture(binding, capture):
    check_binding(binding)
    dates = [r["fact_date"] for r in binding["partition_refs"]]
    if (not isinstance(capture, dict)
            or capture.get("start") != min(dates) or capture.get("end") != binding["data_date"]
            or capture.get("snapshot_kind") != "REPEATABLE_READ_READ_ONLY"
            or capture.get("external_fallback_allowed") is not False):
        raise InputReadinessError("实际读取窗口或数据库快照与就绪绑定不符")
    verify_partition_refs(binding["partition_refs"], capture.get("partition_refs"), input_scope=binding.get("input_scope"))
    _verify_interval_anchors(binding, capture.get("partition_refs"))
    if binding.get("input_scope") is not None and (
            capture.get("universe_sha256") != binding["input_scope"].get("universe_sha256")):
        raise InputReadinessError("实际读取股票范围与荐股 PIT 输入范围不符")
    actual_pit = capture.get("pit_identity") or {}
    if any(actual_pit.get(k) != v for k, v in binding["global_pit"].items() if k != "reproduction_mode"):
        raise InputReadinessError("实际输入 PIT 身份与就绪绑定不符")


def verify_current(conn, bindings, *, lock=False):
    """Recheck on caller's short transaction, never during model computation."""
    from dataclasses import asdict
    from backend.services.canonical_equity_pit import CanonicalPitAuthorityResolver, CanonicalPitContractError, CANONICAL_PIT_AUTHORITY_ID
    from backend.services.selection_center.canonical_pit_runtime import (
        CANONICAL_PIT_RUNTIME_LEASE_SCHEMA,
        CanonicalPitRuntimeError,
        CanonicalPitGenerationDriftError,
        SelectionPitRuntimeLease,
        require_compatible_canonical_pit_binding,
    )
    if lock:
        with conn.cursor() as cur:
            cur.execute("""SELECT p.authority_id FROM market.stock_universe_pit_authority_pointer p
                JOIN market.stock_universe_pit_authority_versions v ON v.authority_id=p.authority_id
                  AND v.rule_version=p.current_rule_version AND v.rolling_key=p.current_rolling_key
                JOIN market.stock_universe_pit_state s ON s.universe_key=p.current_rolling_key
                WHERE p.authority_id=%s FOR SHARE OF p,v,s""", (CANONICAL_PIT_AUTHORITY_ID,))
            if cur.fetchone() is None:
                raise InputReadinessError("发布时 PIT authority 不可用")
    @contextmanager
    def borrowed():
        yield conn
    resolver = CanonicalPitAuthorityResolver(borrowed)
    try:
        current_binding = resolver.resolve_live_binding()
        pit = json.loads(json.dumps(asdict(current_binding), default=str))
    except CanonicalPitContractError as exc:
        raise InputReadinessError("发布时 PIT authority 已不可用") from exc
    for package_id, binding in bindings.items():
        check_binding(binding)
        if package_id != binding["binding_id"]:
            raise InputReadinessError("策略包或 PIT 绑定已改变")
        pinned = dict(binding["global_pit"])
        if "schema_version" in pinned:
            raise InputReadinessError("PIT 消费绑定格式不受支持")
        # Consumer-only identities must remain exact. The shared runtime rule
        # handles the live authority/activation and proven historical prefix.
        for key in ("snapshot_digest", "cutoff", "release_id", "reproduction_mode"):
            if key not in pinned or pinned.pop(key) != pit[key]:
                raise InputReadinessError("PIT 消费绑定已改变")
        try:
            lease = SelectionPitRuntimeLease.from_mapping({
                **pinned, "schema_version": CANONICAL_PIT_RUNTIME_LEASE_SCHEMA,
            })
            require_compatible_canonical_pit_binding(
                lease, current_binding=current_binding, authority_resolver=resolver,
            ).require_trade_date(date.fromisoformat(binding["data_date"]))
        except (CanonicalPitRuntimeError, CanonicalPitGenerationDriftError) as exc:
            raise InputReadinessError("发布时 PIT 绑定已改变或无法证明兼容") from exc
        advisory = binding.get("consumer") == "ADVISORY"
        with conn.cursor() as cur:
            cur.execute("SELECT manifest_sha256,package_status" + (",manifest_json" if advisory else "") +
                        " FROM strategy_pkg.package WHERE package_id=%s" +
                        (" FOR SHARE" if lock else ""), (package_id,))
            row = cur.fetchone()
        if (not row or row[0] != binding["manifest_sha256"] or row[1] == "RETIRED"
                or (not advisory and row[1] == "DRAFT")):
            raise InputReadinessError("策略包冻结版本或准入状态已改变")
        if advisory:
            from backend.services.trading_core.errors import TradingCoreError
            try:
                require_advisory_assets(package_id, {
                    "manifest_sha256": row[0], "package_status": row[1], "manifest_json": row[2],
                })
            except (ValueError, TradingCoreError) as exc:
                raise InputReadinessError("Advisory package asset admission changed") from exc
        refs = binding["partition_refs"]
        actual = partition_pins(conn, date.fromisoformat(min(r["fact_date"] for r in refs)),
            date.fromisoformat(binding["data_date"]), list(binding["dependencies"]["datasets"]), lock=lock)
        scope = binding.get("input_scope")
        verify_partition_refs(refs, actual, input_scope=scope)
        _verify_interval_anchors(binding, actual)
        members = None
        if scope is not None:
            from .advisory_scope import resolve_scope
            current_scope, members = resolve_scope(conn, pit, date.fromisoformat(binding["data_date"]))
            if current_scope != scope:
                raise InputReadinessError("荐股 PIT 输入范围已改变")
        if INTERVAL_REFERENCES.intersection(binding["dependencies"]["datasets"]):
            from .interval_reference import evaluate
            dates = sorted({date.fromisoformat(ref["fact_date"]) for ref in refs})
            pins = {r["dataset"]: r for r in actual if str(r["trade_date"]) == binding["data_date"]}
            proof, gaps = evaluate(conn, dates, pit, pins, members, lock=lock)
            if gaps or proof != binding["interval_reference"]:
                raise InputReadinessError("区间参考数据来源或历史覆盖已改变", context={"blockers": gaps})


def partition_pins(conn, start: date, end: date, datasets=None, *, lock=False):
    if not schema_installed(conn):
        return None  # legacy input remains explicitly not ledger-certified
    datasets = list(datasets) if datasets is not None else None
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""SELECT dataset,trade_date,data_revision,validated_revision,
            validation_status,validation_id,scope_version,rule_version,
            jsonb_build_object('validation',metadata->'validation') AS metadata
            FROM market.dataset_date_refresh_audit WHERE data_source='canonical_db'
              AND trade_date BETWEEN %s AND %s
              AND (%s::text[] IS NULL OR dataset=ANY(%s::text[]))
            ORDER BY dataset,trade_date""" + (" FOR SHARE" if lock else ""), (start, end, datasets, datasets))
        return [{**dict(row), "trade_date": row["trade_date"].isoformat()} for row in cur.fetchall()]


@contextmanager
def capture_inputs(start: date, end: date, *, datasets=None):
    """Callers consume/copy frames inside, then compute only AFTER this closes."""
    if start > end:
        raise ValueError("invalid source capture interval")
    with capture_read_snapshot() as conn:
        pins = partition_pins(conn, start, end, datasets)
        # A token is not certification: unknown/missing validations stay unknown.
        receipt = {"schema_version": "aistock_input_capture_v1", "start": str(start), "end": str(end),
                   "partition_refs": pins, "ledger_available": pins is not None,
                   "snapshot_kind": "REPEATABLE_READ_READ_ONLY", "model_compute_in_transaction": False}
        receipt["input_revision_sha256"] = digest(receipt)
        yield receipt
