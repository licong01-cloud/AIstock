from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta

import pandas as pd
import psycopg2
import pytest
import ast
from pathlib import Path

from backend.services.advisory_historical_range.inference_inputs import InferenceInputSession
from backend.services.data_integrity.release import pin_payload, release_day
from backend.services.data_integrity.writes import fact_day
from backend.data_service.qe_data_service import _asof_l2_codes
from backend.services.advisory_forward.input_readiness import _package_binding, _still_blocked
from backend.services.data_integrity import interval_reference as window
from backend.services.data_integrity import sw_reference_source as source
from backend.services.data_integrity.catalog import CN, RULE_VERSION, SCOPE_VERSION
from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
from backend.services.data_integrity.contracts import digest
from backend.services.data_integrity.inputs import InputReadinessError, verify_capture
from backend.services.data_integrity.provider import provider_scan
from backend.services.industry_code_map import build_sw_l2_code_map, encode_l2_codes
from backend.services.sw_industry_history_store import _resolve_observed_handoff, source_fact
from backend.services.tushare_dataset_specs import SW_INDEX_CLASSIFY, SW_INDEX_MEMBER


@pytest.mark.parametrize('relative', (
    'simulation_data/daily_context_provider.py', 'paper_trading_v2/readiness.py',
    'paper_trading_v2/day_runner.py', 'paper_trading_v2/live_session.py',
    'selection_center/service.py', 'simulation_signal/strategy_package_selection.py',
    'hmm_data_source/daily_input.py', 'hmm_risk/risk_l2_database_inference.py',
    'advisory_program.py', 'advisory_forward/service.py',
))
def test_consumer_does_not_require_source_acceptance(relative):
    root = Path(__file__).resolve().parents[2]
    tree = ast.parse((root/'backend/services'/relative).read_text(encoding='utf-8-sig'))
    calls = [n.lineno for n in ast.walk(tree) if isinstance(n, ast.Call)
             and ((isinstance(n.func, ast.Attribute) and n.func.attr == 'require_success')
                  or (isinstance(n.func, ast.Name) and n.func.id == 'require_success'))]
    assert not calls, f'{relative}: consumer audit gates remain at {calls}'


def _content_reference():
    return dict(dataset='suspend_d', fact_date='2026-10-09', data_revision=0,
                validation_id='old-verdict', scope_version='old-scope', rule_version='old-rule')


@pytest.mark.parametrize('actual', [[], [dict(dataset='suspend_d', trade_date='2026-10-09',
    data_revision=0, validation_status='UNVERIFIED', validation_id=None)],
    [dict(dataset='suspend_d', trade_date='2026-10-09', data_revision=0,
          validation_status='VALID', validation_id='new-verdict', scope_version='new-scope', rule_version='new-rule')]])
def test_quality_ledger_absence_or_revalidation_is_not_changed_content(actual):
    from backend.services.data_integrity.inputs import verify_partition_refs
    verify_partition_refs([_content_reference()], actual)


def test_real_content_revision_conflict_is_still_an_identity_error():
    from backend.services.data_integrity.inputs import InputReadinessError, verify_partition_refs
    with pytest.raises(InputReadinessError):
        verify_partition_refs([_content_reference()], [dict(dataset='suspend_d', trade_date='2026-10-09', data_revision=1)])


def test_duplicate_content_reference_is_still_invalid():
    from backend.services.data_integrity.inputs import InputReadinessError, verify_partition_refs
    row = dict(dataset='suspend_d', trade_date='2026-10-09', data_revision=0)
    with pytest.raises(InputReadinessError):
        verify_partition_refs([_content_reference()], [row, row])


def _quality_waiting_binding():
    return dict(prediction_ready=False, state='WAITING', binding_id='pkg',
        manifest_sha256='a'*64, data_date='2026-10-09', global_pit={'authority_id':'global'},
        dependencies={'datasets':['suspend_d'], 'window_trading_days':1},
        input_binding_sha256='b'*64, partition_refs=[_content_reference()],
        blockers=[{'dataset':'suspend_d','state':'UNVERIFIED'}])


def test_quality_waiting_does_not_prevent_resolved_task_input_binding():
    from backend.services.data_integrity.contracts import digest
    from backend.services.data_integrity.inputs import ready_binding
    result = ready_binding(_quality_waiting_binding())
    assert result['binding_id'] == 'pkg'
    assert result['partition_refs'] == [{'dataset':'suspend_d','fact_date':'2026-10-09','data_revision':0}]
    assert digest({k:v for k,v in result.items() if k!='binding_sha256'}) == result['binding_sha256']


def test_quality_waiting_with_unresolved_package_or_pit_is_not_a_valid_binding():
    from backend.services.data_integrity.inputs import InputReadinessError, ready_binding
    with pytest.raises(InputReadinessError):
        ready_binding(dict(prediction_ready=False, state='UNKNOWN', binding_id='pkg', partition_refs=[]))


def test_revalidation_does_not_change_task_content_identity():
    from backend.services.data_integrity.inputs import ready_binding
    readiness = _quality_waiting_binding()
    original = ready_binding(readiness)
    readiness.update(prediction_ready=True, state='READY', input_binding_sha256='changed-quality-digest')
    readiness['partition_refs'][0].update(validation_id='revalidated', rule_version='new-rule')
    assert ready_binding(readiness) == original


def test_producer_validation_is_retained():
    from backend.services.data_integrity.contracts import effective_partition
    assert not effective_partition({'dataset':'suspend_d','data_revision':0},
        scope_version='scope', rule_version='rule')['source_complete']
    tree = ast.parse((Path(__file__).resolve().parents[2]/'backend/services/stock_universe_pit_service.py').read_text(encoding='utf-8-sig'))
    assert any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
               and n.func.attr == 'require_success' for n in ast.walk(tree))


def scoped_missing_example(dataset="bak_basic", missing="002731.SZ", members=("000001.SZ",)):
    from backend.services.data_integrity.advisory_scope import scope_identity
    from backend.services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
    from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
    day = date(2026, 10, 29)
    validation = {"state": "INCOMPLETE", "checks": {"coverage_basis": "independent_dated_traded_stock_keys"},
        "counts": [{"unit": "security_date", "expected": 3, "valid": 2, "legal_na": 0,
                    "missing": 1, "invalid": 0, "unverified": 0}],
        "gaps": [{"classification": "MISSING", "symbols": [missing]}]}
    row = {"dataset": dataset, "trade_date": str(day), "data_revision": 3, "validated_revision": 3,
           "validation_status": "INCOMPLETE", "validation_id": "audited-gap-v3",
           "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION, "metadata": {"validation": validation}}
    scope = scope_identity(members, day)
    deps = ConsumerDependencies((dataset,), ("cp_winner_rate",), 1, "dependency")
    def project():
        return project_readiness(deps, [day], {(day, dataset): row}, pit_binding={"universe_key": "canonical"},
                                 input_scope=scope, members=set(members))
    return row, scope, project


def test_advisory_outside_decision_pit_does_not_green_source_or_other_consumers():
    from copy import deepcopy
    from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
    row, scope, project = scoped_missing_example()
    before = deepcopy(row)
    result = project()
    assert result["prediction_ready"] is True and row == before
    assert result["partition_refs"][0]["consumer_projection"]["outside_scope"] == [
        {"symbol": "002731.SZ", "classification": "MISSING"}]
    day = date.fromisoformat(row["trade_date"])
    ordinary = project_readiness(ConsumerDependencies(("bak_basic",), (), 1, "dep"), [day],
        {(day, "bak_basic"): row}, pit_binding={"universe_key": "canonical"})
    assert ordinary["prediction_ready"] is False
    assert result["input_scope"] == scope


def test_restored_decision_member_keeps_its_full_historical_input_obligation():
    # Eligibility on the fact date must never remove history actually consumed
    # by a member that is eligible again on the prediction decision date.
    _, _, project = scoped_missing_example(members=("002731.SZ",))
    assert project()["prediction_ready"] is False


@pytest.mark.parametrize("damage", ["dirty", "old_rule", "unknown", "error", "truncated", "duplicate",
                                   "unverified", "wrong_basis", "no_metadata", "aggregate"])
def test_advisory_scope_never_exempts_unproven_or_aggregate_source(damage):
    row, _, project = scoped_missing_example()
    validation = row["metadata"]["validation"]
    if damage == "dirty":
        row["validated_revision"] = 2
    if damage == "old_rule":
        row["rule_version"] = "old"
    if damage == "unknown":
        row["validation_status"] = "UNVERIFIED"
    if damage == "error":
        row["validation_status"] = "ERROR"
    if damage == "truncated":
        validation["gaps"] = []
    if damage == "duplicate":
        validation["gaps"] *= 2
    if damage == "unverified":
        validation["counts"][0].update(valid=1, unverified=1)
    if damage == "wrong_basis":
        validation["checks"] = {}
    if damage == "no_metadata":
        row["metadata"] = {}
    if damage == "aggregate":
        validation["counts"] *= 2
    assert project()["prediction_ready"] is False


def test_validated_chip_gap_is_visible_missing_input_but_invalid_chip_still_blocks():
    row, _, project = scoped_missing_example("cyq_perf", "000001.SZ")
    result = project()
    proof = result["partition_refs"][0]["consumer_projection"]
    assert result["prediction_ready"] and proof["missing_as_nan"] == ["000001.SZ"]
    assert proof["source_state"] == "INCOMPLETE" and not proof["outside_scope"]
    row["metadata"]["validation"]["gaps"][0]["classification"] = "INVALID"
    row["metadata"]["validation"]["counts"][0].update(missing=0, invalid=1)
    assert not project()["prediction_ready"]


@pytest.mark.parametrize("damage", [None, "universe", "revision", "validation", "source_gap"])
def test_projected_capture_binds_scope_and_exact_missing_evidence(damage):
    from backend.services.data_integrity.inputs import InputReadinessError, ready_binding, verify_capture
    row, scope, project = scoped_missing_example("cyq_perf", "000001.SZ")
    ready = project()
    ready.update(binding_id="pkg", manifest_sha256="a"*64, data_date=row["trade_date"])
    binding = ready_binding(ready)
    capture = {"start": row["trade_date"], "end": row["trade_date"], "ledger_available": True,
               "partition_refs": [row], "snapshot_kind": "REPEATABLE_READ_READ_ONLY",
               "external_fallback_allowed": False, "pit_identity": ready["global_pit"],
               "universe_sha256": scope["universe_sha256"]}
    if damage == "universe":
        capture["universe_sha256"] = "wrong"
    if damage == "revision":
        row.update(data_revision=4, validated_revision=4)
    if damage == "validation":
        row["validation_id"] = "new"
    if damage == "source_gap":
        row["metadata"]["validation"]["gaps"][0]["symbols"] = ["000002.SZ"]
    if damage in {"universe", "revision"}:
        with pytest.raises(InputReadinessError):
            verify_capture(binding, capture)
    else:
        verify_capture(binding, capture)


@pytest.mark.parametrize("value", [float("nan"), 0.0, 12.0])
def test_missing_chip_raw_input_is_never_filled(value):
    from backend.services.data_integrity.advisory_scope import verify_missing_chip_values
    _, _, project = scoped_missing_example("cyq_perf", "000001.SZ")
    raw = pd.DataFrame({"cp_winner_rate": [value], "cp_weight_avg": [value]},
        index=pd.MultiIndex.from_tuples([(pd.Timestamp("2026-10-29"), "SZ000001")],
                                       names=["datetime", "instrument"]))
    if pd.isna(value):
        verify_missing_chip_values(project(), raw)
        assert raw.isna().all().all()
    else:
        with pytest.raises(ValueError, match="filled or omitted"):
            verify_missing_chip_values(project(), raw)


def test_scoped_gaps_use_shared_dated_source_aliases(monkeypatch):
    from types import SimpleNamespace
    from backend.data_service import security_source_identity as identity
    row, _, project = scoped_missing_example(missing="000999.SZ")
    alias = SimpleNamespace(source_dataset="market.bak_basic", source_ts_code="000999.SZ",
        canonical_ts_code="000001.SZ", effective_start=date(2026, 1, 1), effective_end=date(2026, 12, 31))
    monkeypatch.setattr(identity, "load_default_security_source_identity_manifest", lambda: SimpleNamespace(rows=[alias]))
    assert not project()["prediction_ready"]  # alias belongs to an actual member
    alias.effective_end = date(2026, 10, 28)
    assert project()["prediction_ready"]  # expired alias cannot rewrite identity


@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("advisory_status", [None, "DRAFT", "RETIRED", "INVALID_ASSETS"])
def test_publish_recheck_independently_recomputes_scope(monkeypatch, changed, advisory_status):
    from dataclasses import asdict, replace
    import json
    from backend.services import canonical_equity_pit as pit_module
    from backend.services.data_integrity import advisory_scope, inputs
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding
    row, scope, project = scoped_missing_example()
    ready = project()
    ready.update(binding_id="pkg", manifest_sha256="a"*64, data_date=row["trade_date"])
    pit = replace(_binding(generation=1, active=True), coverage_end=date.fromisoformat(row["trade_date"]))
    ready["global_pit"] = json.loads(json.dumps(asdict(pit), default=str))
    if advisory_status:
        ready["consumer"] = "ADVISORY"
    binding = inputs.ready_binding(ready)
    statements, admissions = [], []

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, query, *_): statements.append(query)
        def fetchone(self):
            if "stock_universe_pit_authority_pointer" in statements[-1]:
                return ("authority",)
            return ("a"*64, "DRAFT" if advisory_status == "INVALID_ASSETS" else advisory_status, {}) if advisory_status else ("a"*64, "ACTIVE")

    class Connection:
        def cursor(self): return Cursor()

    monkeypatch.setattr(pit_module.CanonicalPitAuthorityResolver, "resolve_live_binding", lambda _: pit)
    monkeypatch.setattr(inputs, "partition_pins", lambda *a, **kw: [row])
    def require_assets(package_id, record):
        admissions.append((package_id, record))
        if advisory_status == "INVALID_ASSETS":
            raise ValueError("asset admission failed")
    monkeypatch.setattr(inputs, "require_advisory_assets", require_assets)
    # Bind actual PIT scope identity, not a producer quality projection.
    monkeypatch.setattr(advisory_scope, "resolve_scope", lambda *a: (
        {**scope, "universe_sha256": "changed"} if changed else scope, {"000001.SZ"}))
    if advisory_status in {"RETIRED", "INVALID_ASSETS"}:
        with pytest.raises(inputs.InputReadinessError):
            inputs.verify_current(Connection(), {"pkg": binding}, lock=True)
    elif changed:
        with pytest.raises(inputs.InputReadinessError, match="输入范围"):
            inputs.verify_current(Connection(), {"pkg": binding})
    else:
        inputs.verify_current(Connection(), {"pkg": binding})
    if advisory_status == "DRAFT":
        assert admissions[0][0] == "pkg"
        assert admissions[0][1]["manifest_sha256"] == "a"*64


def test_partition_capture_keeps_validation_and_adapts_dataset_sequence(monkeypatch):
    from backend.services.data_integrity import inputs
    row, _, _ = scoped_missing_example()
    row["trade_date"] = date.fromisoformat(row["trade_date"])
    seen = []

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, query, params): seen.append((query, params))
        def fetchall(self): return [row]

    class Connection:
        def cursor(self, **_): return Cursor()

    monkeypatch.setattr(inputs, "schema_installed", lambda _: True)
    actual = inputs.partition_pins(Connection(), row["trade_date"], row["trade_date"], ("bak_basic",))
    assert "metadata->'validation'" in seen[0][0]
    assert seen[0][1][-1] == ["bak_basic"]
    assert actual[0]["metadata"] == row["metadata"]


def frame(days):
    return pd.DataFrame({"close": list(range(1, len(days)+1))},
        index=pd.MultiIndex.from_product([pd.to_datetime(days), ["000001.SZ"]], names=["datetime", "instrument"]))


def pin(day, revision=1):
    return {"dataset": "kline_daily_raw", "trade_date": day, "data_revision": revision}


def test_capture_reuses_prefix_but_not_a_revised_old_date():
    session = InferenceInputSession(consumer_scope="ADVISORY", run_id="test", source_identity="db", max_bytes=10000)
    current = [pin("2026-09-01"), pin("2026-09-02")]

    @contextmanager
    def capture(start, end):
        yield {"partition_refs": list(current)}

    session.capture_factory = capture
    calls = []

    def read(codes, start, end):
        calls.append((start, end))
        return frame(pd.date_range(start, end).date)

    def capture_read(end):
        with session.capture(date(2026, 9, 1), end):
            return session.read(dataset="market.kline_daily_raw", members=["000001.SZ"],
                start=date(2026, 9, 1), end=end, loader=read)

    capture_read(date(2026, 9, 2))
    current.append(pin("2026-09-03"))
    capture_read(date(2026, 9, 3))
    assert calls == [(date(2026, 9, 1), date(2026, 9, 2)), (date(2026, 9, 3), date(2026, 9, 3))]
    current[1] = pin("2026-09-02", 2)
    capture_read(date(2026, 9, 3))
    assert calls[-1] == (date(2026, 9, 2), date(2026, 9, 3))
    assert session.retained_bytes > 0


def test_failed_capture_does_not_reuse_partial_input():
    session = InferenceInputSession(consumer_scope="LOCALSIM", run_id="test", source_identity="db", max_bytes=10000)
    with pytest.raises(RuntimeError):
        with session.capture(date(2026, 9, 1), date(2026, 9, 1)):
            session.read(dataset="price", members=["000001.SZ"], start=date(2026, 9, 1),
                end=date(2026, 9, 1), loader=lambda *_: frame(["2026-09-01"]))
            raise RuntimeError("failure after one reader")
    assert session.retained_bytes == 0


def test_release_inclusion_is_not_inferred_from_cutoff_or_source_green():
    reference = {"dataset": "daily_basic", "fact_date": "2026-09-01", "data_revision": 2,
                 "validation_id": "v", "scope_version": "s", "rule_version": "r"}
    day = {"fact_date": "2026-09-01", "partitions": [reference], "all_sync_complete": True}
    assert release_day(day, cutoff=date(2026, 9, 30), pins=None, identity={})["release_contains_revision"] is None
    assert release_day(day, cutoff=date(2026, 9, 30), pins=[reference], identity={})["release_contains_revision"] is True
    assert release_day(day, cutoff=date(2026, 9, 30), pins=[{**reference, "data_revision": 1}], identity={})["release_contains_revision"] is False
    with_event = {**day, "partitions": [reference, {**reference, "dataset": "anns_metadata"}]}
    # Unknown/unexported event pins do not conceal a proven stale daily_basic.
    assert release_day(with_event, cutoff=date(2026, 9, 30), pins=[{**reference, "data_revision": 1}], identity={})["release_contains_revision"] is False
    assert release_day(day, cutoff=date(2026, 8, 31), pins=None, identity={})["release_coverage_state"] == "OUTSIDE_CUTOFF"
    assert pin_payload([reference], source_bundle_sha256="a"*64)["partition_refs"] == [reference]
    with pytest.raises(ValueError, match="duplicate"):
        pin_payload([reference, reference], source_bundle_sha256="a"*64)


@pytest.mark.parametrize("value", ["2026-09-01", "20260901", "2026-09-01T09:31:00+08:00"])
def test_writer_normalizes_actual_fact_day(value):
    assert fact_day(value) == date(2026, 9, 1)


def test_monthly_provider_green_cannot_override_dirty_canonical_revision():
    from backend.services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
    from backend.services.dataset_release.source_authority import SourceAuditIncomplete, SourceRefreshAuditLedger
    canonical = {"data_source": "canonical_db", "status": "success", "quality_status": "ok",
        "error_present": False, "audit_payload_sha256": "c"*64, "integrity_revision": {
            "data_revision": 2, "validated_revision": 1, "validation_status": "VALID", "validation_id": "v1",
            "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION}}
    provider = {"data_source": "tushare", "status": "success", "quality_status": "ok",
                "error_present": False, "audit_payload_sha256": "b"*64}
    day = date(2026, 9, 1)
    ledger = SourceRefreshAuditLedger({("daily_basic", day): (provider, canonical)}, (day,),
        {"daily_basic": ("tushare",)}, {"daily_basic": ("ok",)})
    with pytest.raises(SourceAuditIncomplete, match="successful authority"):
        ledger.partition_digest("daily_basic", day, day)
    canonical["integrity_revision"]["validated_revision"] = 2
    assert len(ledger.partition_digest("daily_basic", day, day)) == 64
    pins = ledger.as_receipt(profile="shared", cutoff=day)["integrity_revision_pins"]
    assert pins[0]["data_revision"] == 2 and pins[0]["fact_date"] == str(day)


def test_newly_tracked_old_partition_cannot_reuse_untracked_cached_values():
    session = InferenceInputSession(consumer_scope="LOCALSIM", run_id="test", source_identity="db", max_bytes=10000)
    day = date(2026, 9, 1)
    session.read(dataset="market.kline_daily_raw", members=["000001.SZ"], start=day, end=day, loader=lambda *_: frame([day]))
    assert session.retained_bytes
    session._reconcile_revisions([pin(str(day))], day, day)
    assert not session.retained_bytes


def test_optional_monthly_worker_configuration_failure_does_not_abort_api_startup(tmp_path):
    from backend.services.dataset_release.monthly_worker_supervisor import start_monthly_worker_nonfatal

    def invalid(**_kwargs):
        raise ValueError("invalid producer configuration")
    supervisor, status = start_monthly_worker_nonfatal(project_root=tmp_path, factory=invalid)
    assert supervisor is None and status["status"] == "ERROR"
    assert status["reason_code"] == "MONTHLY_WORKER_STARTUP_FAILED"


@pytest.mark.parametrize("dynamic", [False, True])
def test_dependencies_use_frozen_factor_bytes_and_actual_window(tmp_path, dynamic):
    from backend.services.data_integrity.consumers import DependencyUnknown, package_dependencies
    from backend.services.strategy_package.models import AlphaMode, FactorAsset
    from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
    from backend.tests.strategy_package.test_advisory_input_projection import _manifest, _component, _runtime

    store = LocalPackageAssetStore(tmp_path / "assets")
    code = b"raise RuntimeError('must never execute')\ndef compute(data):\n    return data['db_volume_ratio']\n"
    if dynamic:
        code += b"def hidden_field(df, field):\n    return df[field]\n"
    blob = store.put(code, kind="factor_code")
    manifest = _manifest(alpha_mode=AlphaMode.SINGLE_ALPHA, components=[_component("single", ["factor_a"])],
        factors=[FactorAsset(factor_id="factor_a", factor_name="Momentum_120D", asset_ref=blob.uri, sha256=blob.sha256)],
        runtime_assets=_runtime())
    manifest.model_asset[0].model_type = "LGBModel"
    if dynamic:
        with pytest.raises(DependencyUnknown, match="deterministically"):
            package_dependencies(manifest, store)
        return
    result = package_dependencies(manifest, store)
    assert "daily_basic" in result.datasets and "margin_detail" not in result.datasets
    assert result.window_trading_days >= 125
    manifest.model_asset[0].model_type = "GeneralPTNN"
    with pytest.raises(DependencyUnknown, match="sequence window"):
        package_dependencies(manifest, store)


def ready_example(package="pkg_test"):
    from backend.services.data_integrity.consumers import ConsumerDependencies, project_readiness
    from backend.services.data_integrity.catalog import RULE_VERSION, SCOPE_VERSION
    from backend.services.data_integrity.inputs import ready_binding
    days = [date(2026, 8, 13), date(2026, 8, 14)]
    rows = {(d, "kline_daily_raw"): {"dataset": "kline_daily_raw", "trade_date": str(d),
        "data_revision": 2, "validated_revision": 2, "validation_status": "VALID", "validation_id": str(d),
        "scope_version": SCOPE_VERSION, "rule_version": RULE_VERSION} for d in days}
    ready = project_readiness(ConsumerDependencies(("kline_daily_raw",), ("close",), 2, "dependency"), days,
        rows, pit_binding={"universe_key": "canonical", "rule_version": "v2"})
    ready.update(binding_id=package, manifest_sha256="a"*64, data_date=str(days[-1]), all_sync_complete=False)
    binding = ready_binding(ready)
    capture = dict(start=str(days[0]), end=str(days[-1]), ledger_available=True, partition_refs=list(rows.values()),
        snapshot_kind="REPEATABLE_READ_READ_ONLY", external_fallback_allowed=False,
        pit_identity=ready["global_pit"], readiness_binding_sha256=binding["binding_sha256"])
    return ready, binding, capture


def test_binding_ignores_global_completion_and_clock_but_changes_artifact_key_on_revision():
    from copy import deepcopy
    from backend.services.data_integrity.inputs import ready_binding, verify_capture
    from backend.services.strategy_package.selection_artifact import selection_artifact_runtime_hash_v2
    ready, binding, capture = ready_example()
    verify_capture(binding, capture)
    assert ready_binding({**ready, "as_of": "another observation", "all_sync_complete": True}) == binding
    changed = deepcopy(ready)
    changed["partition_refs"][0]["data_revision"] += 1
    second = ready_binding(changed)
    def key(b): return selection_artifact_runtime_hash_v2({"selection_artifact_config": {"input_readiness_by_package": {"pkg_test": b}}})
    assert key(binding) != key(second)


@pytest.mark.parametrize("kind", ["missing", "dirty", "revision", "validation", "scope", "fallback", "window", "pit", "untracked"])
def test_actual_capture_rejects_source_drift(kind):
    from backend.services.data_integrity.inputs import InputReadinessError, verify_capture
    _, binding, capture = ready_example()
    if kind == "missing":
        capture["partition_refs"].pop()
    if kind == "dirty":
        capture["partition_refs"][0]["validated_revision"] = 1
    if kind == "revision":
        capture["partition_refs"][0].update(data_revision=3, validated_revision=3)
    if kind == "validation":
        capture["partition_refs"][0]["validation_status"] = "ERROR"
    if kind == "scope":
        capture["partition_refs"][0]["scope_version"] = "foreign"
    if kind == "fallback":
        capture["external_fallback_allowed"] = True
    if kind == "window":
        capture["start"] = "2026-08-14"
    if kind == "pit":
        capture["pit_identity"] = {"universe_key": "legacy"}
    if kind == "untracked":
        capture["ledger_available"] = False
    if kind in {"revision", "fallback", "window", "pit"}:
        with pytest.raises(InputReadinessError):
            verify_capture(binding, capture)
    else:
        # Ledger absence/quality changes do not alter the captured fact bytes.
        verify_capture(binding, capture)


def test_static_alias_join_and_chained_window_without_executing_code():
    from backend.services.data_integrity.dependency_source import factor_fields, factor_window, field_sources
    source = '''
raise RuntimeError("no execution")
a = pd.read_hdf("daily_pv.h5", key="data")
b = pd.read_parquet("static_factors.parquet", columns=["db_volume_ratio"])
joined = a.join(b)
c = joined["close"].rolling(250).max().shift(3)
result = c.rolling(20).mean() / joined["db_volume_ratio"]
'''
    assert factor_fields(source, field_sources()) == {"close", "db_volume_ratio"}
    assert factor_window(source) == 272


@pytest.mark.parametrize("expression", ["df[field]", "getattr(df, field)", "df.loc[:, field]", "df.values", 'df.eval("hidden_field + close")'])
def test_partial_known_source_cannot_conceal_dynamic_dependency(expression):
    from backend.services.data_integrity.dependency_source import DependencyUnknown, factor_fields, field_sources
    with pytest.raises(DependencyUnknown):
        factor_fields(f'df = pd.read_hdf("daily_pv.h5")\nx = df["close"]\ny = {expression}', field_sources())


def test_dynamic_file_root_cannot_be_certified_from_its_basename():
    from backend.services.data_integrity.dependency_source import DependencyUnknown, factor_fields, field_sources
    with pytest.raises(DependencyUnknown, match="input file"):
        factor_fields('df = pd.read_hdf(external_root / "daily_pv.h5")\nx = df["close"]', field_sources())
    assert factor_fields('from pathlib import Path\nDATA_DIR = Path(__file__).resolve().parent.parent\n'
                         'df = pd.read_hdf(DATA_DIR / "daily_pv.h5")\nx = df["close"]', field_sources()) == {"close"}


def test_dynamic_window_reassignment_cannot_reuse_an_old_literal():
    from backend.services.data_integrity.dependency_source import DependencyUnknown, factor_window
    with pytest.raises(DependencyUnknown, match="dynamic"):
        factor_window('window = 20\nwindow = choose_window()\nresult = data["close"].rolling(window).mean()')


def _dataset_pickle(length=20, *, extra=b"", root="TSDatasetH"):
    import pickle
    return (b"\x80\x02cqlib.data.dataset\n" + root.encode() + b"\n)\x81}(X\x08\x00\x00\x00step_len" +
            pickle.dumps(length, protocol=2)[2:-1] + extra + b"ub.")


def test_inert_metadata_never_calls_pickle_globals(monkeypatch):
    import builtins
    import pickle
    from backend.services.data_integrity.frozen_metadata import dataset_sequence_length
    monkeypatch.setattr(pickle, "loads", lambda *_: pytest.fail("unpickler invoked"))
    monkeypatch.setattr(builtins, "eval", lambda *_: pytest.fail("pickle callback invoked"))
    extra = b"X\x06\x00\x00\x00opaque" + b"cbuiltins\neval\nX\x03\x00\x00\x001/0\x85R"
    assert dataset_sequence_length(_dataset_pickle(extra=extra)) == 20


@pytest.mark.parametrize("raw", [_dataset_pickle(0), _dataset_pickle(True), _dataset_pickle(-1),
    _dataset_pickle(root="OtherDataset"), _dataset_pickle()+b"extra",
    b"\x80\x02cqlib.data.dataset\nTSDatasetH\n)\x81}b."])
def test_inert_metadata_rejects_ambiguous_or_unbound_length(raw):
    from backend.services.data_integrity.frozen_metadata import dataset_sequence_length
    with pytest.raises(ValueError):
        dataset_sequence_length(raw)


@pytest.mark.parametrize("consumer,status,eligible,accepted", [
    ("ADVISORY", "DRAFT", True, True), ("advisory", "DRAFT", True, True),
    ("ADVISORY", "DRAFT", False, False), ("ADVISORY", "RETIRED", True, False),
    ("LOCALSIM", "DRAFT", True, False),
])
def test_advisory_readiness_uses_shared_assets_without_lifecycle_mutation(monkeypatch, consumer, status, eligible, accepted):
    from dataclasses import replace
    from types import SimpleNamespace
    from backend.services import canonical_equity_pit as pit_module
    from backend.services.data_integrity import advisory_scope, consumers, service as module
    from backend.services.strategy_package.asset_eligibility import StrategyPackageAssetEligibilityService
    from backend.services.strategy_package.models import StrategyPackageManifest
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding

    day = date(2026, 10, 28)
    manifest = SimpleNamespace(package_id="pkg", manifest_sha256="a"*64)
    record = {"manifest_json": {}, "manifest_sha256": "a"*64, "package_status": status}
    statements, checked = [], []

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def execute(self, query, *_): statements.append(query)
        def fetchone(self): return record
        def fetchall(self): return [(day,)]

    class Repository:
        @contextmanager
        def transaction(self, *, readonly):
            assert readonly
            yield SimpleNamespace(cursor=lambda **_: Cursor())

    def require(_self, value):
        checked.append(value)
        assert value.manifest is manifest and value.package_status == status
        if not eligible:
            raise ValueError("canonical assets invalid")
    monkeypatch.setattr(StrategyPackageManifest, "model_validate", lambda *_: manifest)
    monkeypatch.setattr(StrategyPackageAssetEligibilityService, "require_eligible", require)
    monkeypatch.setattr(consumers, "package_dependencies", lambda *_: consumers.ConsumerDependencies(
        ("kline_daily_raw",), ("close",), 1, "dep"))
    monkeypatch.setattr(module, "schema_installed", lambda _: False)
    monkeypatch.setattr(pit_module.CanonicalPitAuthorityResolver, "resolve_live_binding",
                        lambda _: replace(_binding(generation=1, active=True), coverage_end=day))
    monkeypatch.setattr(advisory_scope, "resolve_scope", lambda *_: ({"scope": "exact"}, {"000001.SZ"}))
    result = module.DailyIntegrityService(Repository()).readiness(
        data_date=day.isoformat(), consumer=consumer, binding_id="pkg")
    assert bool(result.get("dependencies")) == accepted
    assert bool(checked) == (consumer.upper() == "ADVISORY" and status != "RETIRED")
    assert record["package_status"] == status
    assert all(query.lstrip().upper().startswith("SELECT") for query in statements)
    if accepted:
        from backend.services.data_integrity.inputs import ready_binding
        assert ready_binding(result)["consumer"] == "ADVISORY"
        assert not result["prediction_ready"]  # no fabricated producer acceptance


def test_industry_category_dependency_comes_from_shared_dated_producer():
    from backend.services.data_integrity.dependency_source import field_sources
    assert field_sources()["l2_code_id"] == {"sw_index_member", "sw_index_classify"}


def test_literal_field_loops_and_helper_calls_are_resolved_without_execution():
    from backend.services.data_integrity.dependency_source import factor_fields
    source = '''
def panel(frame, column):
    return frame.loc[frame[column].notna(), ["l2_code_id", column]]
def compute_factor(data):
    for column in ("sw2_amount", "sw2_close"):
        data[column] = data[column].astype(float)
    first = panel(data, "sw2_amount")
    second = panel(data, "sw2_close")
    raise AssertionError("static inspection must not execute")
'''
    assert factor_fields(source, {name: set() for name in ["l2_code_id", "sw2_amount", "sw2_close"]}) == {
        "l2_code_id", "sw2_amount", "sw2_close"}


@pytest.mark.parametrize("statement", [
    'for column in external_columns:\n        data[column] = data[column]',
    'for column in ("close",):\n        column = external_column\n        data[column] = data[column]',
    'result = panel(data, external_column)',
    'alias = panel\n    result = alias(data, "close")',
])
def test_dynamic_field_specialization_stays_unknown(statement):
    from backend.services.data_integrity.dependency_source import factor_fields
    source = ('def panel(frame, column):\n    return frame[column]\n'
              'def compute_factor(data):\n    ' + statement + '\n')
    with pytest.raises(ValueError):
        factor_fields(source, {"close": set()})


def test_nested_literal_field_loops_keep_complete_dependencies_and_bound_growth():
    from backend.services.data_integrity.dependency_source import factor_fields
    source = '''
def compute_factor(data):
    for first in ("open", "close"):
        for second in ("low", "high"):
            value = data[first] + data[second]
'''
    assert factor_fields(source, {name: set() for name in ["open", "close", "low", "high"]}) == {
        "open", "close", "low", "high"}
    source = 'def compute_factor(data):\n'
    for depth in range(10):
        source += '    '*(depth+1) + f'for key{depth} in ("open", "close", "high", "low"):\n'
    source += '    '*11 + 'value = data[key9]\n'
    with pytest.raises(ValueError, match="budget"):
        factor_fields(source, {"open": set(), "close": set(), "high": set(), "low": set()})


# Mutable interval references. No provider or PostgreSQL calls.
DAYS = [date(2026, 8, 12), date(2026, 8, 13), date(2026, 8, 14)]
FIRST, SWITCH, DAY = DAYS
TIME = datetime(2026, 8, 14, 18, tzinfo=CN)
STOCK = "000001.SZ"
C, M = source.CLASSIFY, source.MEMBER
PIT = {"universe_key": "canonical", "rule_version": "v2", "coverage_start": FIRST, "coverage_end": DAY}


@pytest.fixture
def no_postgres(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected PostgreSQL connection")

    monkeypatch.setattr(psycopg2, "connect", forbidden)
    monkeypatch.setattr(psycopg2, "_connect", forbidden)


def _fact(row, stamp=TIME):
    return {**source_fact(source.SOURCE, "SW2021", row,
                         {"l2_code": row["l2_code"], "is_new": row["is_new"]}), "observed_at": stamp}


class Evidence:
    def __init__(self):
        self.classes = [dict(index_code=code, level=level, industry_code=industry, parent_code=parent, src="SW2021")
                        for code, level, industry, parent in [
                            ("801010.SI", "L1", "110000", "0"),
                            ("801011.SI", "L2", "110100", "110000"), ("801012.SI", "L2", "110200", "110000"),
                            ("850101.SI", "L3", "110101", "110100"), ("850201.SI", "L3", "110201", "110200")]]
        self.members = [
            dict(ts_code=STOCK, l1_code="801010.SI", l2_code="801011.SI", l3_code="850101.SI",
                 is_new="N", in_date=FIRST, out_date=FIRST),
            dict(ts_code=STOCK, l1_code="801010.SI", l2_code="801012.SI", l3_code="850201.SI",
                 is_new="Y", in_date=SWITCH, out_date=None)]
        self.set_window(DAYS, {STOCK: FIRST})
        self.history = []
        self.jobs, self.audits, self.pins = {}, {}, {}
        self.refresh()

    def set_window(self, dates, starts):
        self.dates = dates
        self.spans = [dict(ts_code=s, eligible_start=start, eligible_end=dates[-1]) for s, start in starts.items()]
        self.actual = [dict(ts_code=s, offsets=[(d - dates[0]).days for d in dates if d >= start])
                       for s, start in starts.items()]

    def refresh(self):
        day = self.dates[-1]
        stamp = datetime.combine(day, TIME.timetz())
        self.facts = [_fact(row, stamp) for row in self.members]
        codes = sorted(r["index_code"] for r in self.classes if r["level"] == "L2")
        for spec, data, parameters, batches in [
            (SW_INDEX_CLASSIFY, self.classes, [{}], 1),
            (SW_INDEX_MEMBER, self.members, {"requested_codes": codes, "skip_date_params": True}, len(codes)),
        ]:
            name = spec.name
            scan = provider_scan(spec, data, parameters=parameters)
            stats = dict(dataset=name, job_id=name, mode="init", inserted_rows=len(data),
                         success_batches=batches, total_batches=batches, failed_batches=0)
            self.jobs[name] = dict(job_id=name, created_at=stamp, finished_at=stamp, status="success",
                                   summary=dict(dataset=name, mode="init", end_date=str(day), stats=stats))
            self.audits[name] = dict(dataset=name, job_id=name, data_source="tushare", trade_date=day,
                status="success", quality_status="ok", row_count=len(data), written_rows=len(data), refreshed_at=stamp,
                metadata=dict(mode=spec.query_mode.value, provider_scan=scan, integrity_observed_revision=1))
            self.pins[name] = dict(dataset=name, trade_date=day, validation_status="VALID", validation_id="v-"+name,
                data_revision=1, validated_revision=1, rule_version=RULE_VERSION, scope_version=SCOPE_VERSION,
                metadata={"validation": {"checks": {"provider": "tushare", "scan_sha256": scan["scan_sha256"],
                                                    "physical_rows": len(data)}}})

    def read(self, conn, sql, params=()):
        assert conn is self and sql.startswith("SELECT") and sql.count("%s") == len(params)
        if "market.sw_industry_source_fact_v1" in sql:
            return [fact for fact in self.facts if fact["source_id"] in params[0]]
        for table, data in [
            ("dataset_date_refresh_audit", list(self.audits.values())), ("ingestion_jobs", list(self.jobs.values())),
            ("sw_index_classify", self.classes), ("sw_index_member", self.members),
            ("sector_data", self.actual),
            ("sw_industry_classification_history_v1", self.history),
            ("stock_universe_pit_spans", self.spans),
        ]:
            if "market." + table in sql:
                return data
        raise AssertionError(sql)

    def project(self):
        first, day = self.dates[0], self.dates[-1]
        pit = dict(PIT, coverage_start=first, coverage_end=day)
        interval = window.evaluate(self, self.dates, pit, self.pins, {s["ts_code"] for s in self.spans})
        ledger = {(day, name): row for name, row in self.pins.items()}
        if first < day:
            ledger[first, M] = dict(self.pins[M], trade_date=first, validation_status="UNVERIFIED",
                                    metadata={"validation": {"reason": "historical_reference_snapshot_not_retained"}})
        deps = ConsumerDependencies((C, M), ("l2_code_id",), len(self.dates), "example")
        result = project_readiness(deps, self.dates, ledger, pit_binding=pit, interval_result=interval)
        return dict(result, consumer="ADVISORY", binding_id="any-package", manifest_sha256="a"*64,
                    fact_date=str(day), data_date=str(day))


@pytest.fixture
def evidence(monkeypatch, no_postgres):
    data = Evidence()
    monkeypatch.setattr(window, "rows", data.read)
    monkeypatch.setattr(source, "rows", data.read)
    return data


def test_exact_interval_projection_preserves_unknown_ledger_and_binds_real_reader(evidence):
    result = evidence.project()
    assert result["state"] == "READY" and result["blockers"] == []
    assert result["partition_refs"][0]["validation_id"] is None
    assert result["partition_refs"][0]["data_revision"] is None
    assert not result["historical_first_availability_claimed"]
    proof = result["interval_reference"]
    assert proof["first_visible_at"] is None and proof["stock_dates"] == 3
    codes = _asof_l2_codes(pd.Series(DAYS), pd.Series([STOCK]*3), pd.DataFrame(evidence.members))
    assert codes == ["801011.SI", "801012.SI", "801012.SI"]
    assert proof["assignment_sha256"] == digest([(STOCK, codes[0], 1), (STOCK, codes[1], 6)])
    binding = _package_binding(result, "any-package", DAY)
    assert binding == _package_binding(evidence.project(), "any-package", DAY)
    capture = dict(start=str(FIRST), end=str(DAY), partition_refs=list(evidence.pins.values()),
                   pit_identity={**PIT, "coverage_start": str(FIRST), "coverage_end": str(DAY)},
                   snapshot_kind="REPEATABLE_READ_READ_ONLY", external_fallback_allowed=False)
    verify_capture(binding, capture)
    evidence.pins[M]["validation_status"] = "UNVERIFIED"
    with pytest.raises(InputReadinessError):
        verify_capture(binding, capture)
    assert not _still_blocked(None, {}, {"dataset": M})
    assert not _still_blocked(None, {}, {"dataset": C})


def _blocked(evidence, reason, symbol, day):
    result = evidence.project()
    assert result["state"] == "WAITING" and "interval_reference" not in result
    gap = result["blockers"][0]
    assert (gap["reason"], gap["ts_code"], gap["fact_date"]) == (reason, symbol, str(day))
    with pytest.raises(InputReadinessError):
        _package_binding(result, "any-package", evidence.dates[-1])
    return gap


@pytest.mark.parametrize("same_l2", [False, True])
@pytest.mark.parametrize("targets,y_start,n_start,n_end,affected", [
    ((13, 14, 17), 12, 15, 16, 17),  # Only the weekend is nested.
    ((12, 13, 14), 7, 8, 9, 12),     # The expired anchor wins before the window.
    ((13, 14, 17), 14, 13, 14, 14),  # Both endpoints are inclusive.
])
def test_calendar_overlap_blocks_reader_shadow(evidence, targets, y_start, n_start, n_end, affected, same_l2):
    days = [DAY.replace(day=d) for d in targets]
    evidence.set_window(days, {STOCK: days[0]})
    ended, current = evidence.members
    ended.update(in_date=DAY.replace(day=n_start), out_date=DAY.replace(day=n_end))
    current.update(in_date=DAY.replace(day=y_start))
    if same_l2:
        ended.update(l2_code=current["l2_code"], l3_code=current["l3_code"])
    evidence.refresh()
    if y_start < n_start:
        codes = _asof_l2_codes(pd.Series(days), pd.Series([STOCK] * len(days)), pd.DataFrame(evidence.members))
        encoded = encode_l2_codes(codes, build_sw_l2_code_map([current["l2_code"]]))
        index = targets.index(affected)
        assert codes[index] is None and encoded[index] == -1
    _blocked(evidence, "overlapping_membership", STOCK, DAY.replace(day=affected))


def test_asof_expired_anchor_does_not_cover_first_day(evidence):
    evidence.members[0].update(in_date=FIRST.replace(day=7), out_date=FIRST.replace(day=9))
    evidence.refresh()
    _blocked(evidence, "no_effective_membership", STOCK, FIRST)


def test_asof_rejects_tied_starts_even_before_the_window(evidence):
    for row in evidence.members:
        row["in_date"] = FIRST.replace(day=7)
    evidence.members[0]["out_date"] = FIRST.replace(day=9)
    evidence.refresh()
    _blocked(evidence, "overlapping_membership", STOCK, FIRST)


def test_asof_closed_handoff_across_weekend(evidence):
    days = [SWITCH, DAY, DAY.replace(day=17)]
    evidence.set_window(days, {STOCK: SWITCH})
    evidence.members[0].update(in_date=SWITCH, out_date=DAY)
    evidence.members[1].update(in_date=days[-1])
    evidence.refresh()
    codes = _asof_l2_codes(pd.Series(days), pd.Series([STOCK] * 3), pd.DataFrame(evidence.members))
    assert codes == ["801011.SI", "801011.SI", "801012.SI"]
    result = evidence.project()
    assert result["state"] == "READY" and result["blockers"] == []
    assert result["interval_reference"]["assignment_sha256"] == digest([(STOCK, codes[0], 3), (STOCK, codes[2], 4)])


def test_asof_encoder_must_recognize_consumed_code(evidence):
    evidence.members[1]["l2_code"] = evidence.classes[2]["index_code"] = " "
    evidence.refresh()
    _blocked(evidence, "unmapped_l2_code", STOCK, SWITCH)


@pytest.mark.parametrize("days,multiple", [
    ((29,), False), ((29, 30), False), ((29, 30), True), ((30,), False), ((30,), True),
])
def test_sw2021_boundary_uses_consumption_not_member_start(evidence, days, multiple):
    dates = [date(2021, 7, d) for d in days]
    start = date(1991, 4, 3)
    ended, active = evidence.members
    ended.update(in_date=date(1990, 1, 1), out_date=start - timedelta(days=1))
    active.update(in_date=start)
    starts = {STOCK: dates[-1] if multiple else dates[0]}
    if multiple:
        evidence.members.append(dict(active, ts_code="000002.SZ"))
        starts["000002.SZ"] = dates[0]
    evidence.set_window(dates, starts)
    evidence.refresh()
    if days[0] == 29:
        gap = _blocked(evidence, "before_taxonomy_effective_date", "000002.SZ" if multiple else STOCK, dates[0])
        assert gap["taxonomy_version"] == "SW2021" and gap["effective_from"] == "2021-07-30"
    else:
        result = evidence.project()
        assert result["state"] == "READY" and result["blockers"] == []
        assert result["interval_reference"]["stock_dates"] == len(starts)
        _package_binding(result, "any-package", dates[-1])


def test_sw2021_rejects_pre_boundary_proof_at_binding(evidence):
    result = evidence.project()
    legacy_dates = [date(2021, 7, 29), SWITCH, DAY]
    for ref in result["partition_refs"]:
        if ref["fact_date"] == str(FIRST):
            ref["fact_date"] = str(legacy_dates[0])
    result["interval_reference"]["dates_sha256"] = digest(legacy_dates)
    with pytest.raises(InputReadinessError):
        _package_binding(result, "any-package", DAY)


@pytest.fixture
def handoff(evidence):
    from backend.tests.test_sw_industry_history_store import observed_handoff

    raw = observed_handoff()
    accepted, facts = _resolve_observed_handoff(raw, "801081.SI")
    days = [date(2026, 9, 24), date(2026, 9, 28)]
    evidence.set_window(days, {"688691.SH": days[0]})
    evidence.classes = [dict(index_code=code, level=level, industry_code=industry, parent_code=parent, src="SW2021")
                        for code, level, industry, parent in [
                            ("801080.SI", "L1", "270000", "0"), ("801081.SI", "L2", "270100", "270000"),
                            ("850816.SI", "L3", "270106", "270100"), ("850814.SI", "L3", "270104", "270100")]]
    evidence.members = [dict(r, in_date=date.fromisoformat(r["in_date"]),
                             out_date=date.fromisoformat(r["out_date"]) if r["out_date"] else None) for r in accepted]
    evidence.refresh()
    stamp = evidence.jobs[M]["finished_at"] - timedelta(hours=1)
    evidence.facts = [dict(f, observed_at=stamp) for f in [*map(_fact, raw), *facts]]
    return evidence


def test_verified_handoff_uses_persisted_official_fact(handoff):
    assert handoff.facts[2]["fact_sha256"] == "89f5b44df48c8233a9e66eb9b7b10f8779f7f76d69f47cce90664063ac4ddb5e"
    result = handoff.project()
    assert result["state"] == "READY" and result["blockers"] == []
    assert result["interval_reference"]["assignment_sha256"] == digest([
        ("688691.SH", "801081.SI", 1), ("688691.SH", "801081.SI", 2)])
    _package_binding(result, "any-package", handoff.dates[-1])


@pytest.mark.parametrize("damage,reason", [
    ("missing", "handoff_official_fact_unproven"), ("zero", "handoff_official_fact_unproven"),
    ("digest", "handoff_official_fact_unproven"), ("row_digest", "handoff_official_fact_unproven"),
    ("stockcode", "handoff_producer_mismatch"), ("beginningdate", "handoff_producer_mismatch"),
    ("index_code", "handoff_producer_mismatch"), ("http_body_sha256", "handoff_producer_mismatch"),
    ("manual_date", "handoff_producer_mismatch"), ("original_y", "handoff_producer_mismatch"),
    ("missing_y", "handoff_tushare_parents_unproven"), ("missing_n", "handoff_tushare_parents_unproven"),
    ("parent_digest", "handoff_tushare_parents_unproven"), ("duplicate_y", "handoff_producer_mismatch"),
    ("resolution_digest", "handoff_fact_unproven"), ("early", "handoff_observed_before_parent"),
    ("late_y", "handoff_observed_before_parent"), ("late_n", "handoff_observed_before_parent"),
    ("late_official", "handoff_observed_before_parent"),
])
def test_handoff_requires_exact_parents_and_observation_order(handoff, damage, reason):
    ended, active, official, correction = handoff.facts
    request = correction["payload"]["request"]
    if damage == "missing":
        handoff.facts.remove(official)
    elif damage == "zero":
        request["official_fact_sha256"] = "0" * 64
    elif damage == "digest":
        official["payload"]["request"]["index_code"] = "850816"
    elif damage == "row_digest":
        official["source_sha256"] = "0" * 64
    elif damage in {"stockcode", "beginningdate", "index_code", "http_body_sha256"}:
        if damage in {"stockcode", "beginningdate"}:
            official["payload"]["row"][damage] = "688690" if damage == "stockcode" else "2026-09-29T08:00:00+08:00"
        else:
            official["payload"]["request"][damage] = "850816" if damage == "index_code" else "1" * 64
        official.update(source_fact(**official["payload"]))
        request["official_fact_sha256"] = official["fact_sha256"]
    elif damage == "manual_date":
        correction["payload"]["row"]["in_date"] = "20260927"
        handoff.members[1]["in_date"] = date(2026, 9, 27)
        facts = handoff.facts
        handoff.refresh()
        handoff.facts = facts
    elif damage == "original_y":
        active["payload"]["row"]["in_date"] = "20260925"
        active.update(source_fact(**active["payload"]))
        request["tushare_row_sha256"] = sorted([active["source_sha256"], ended["source_sha256"]])
    elif damage in {"missing_y", "missing_n"}:
        handoff.facts.remove(active if damage == "missing_y" else ended)
    elif damage == "parent_digest":
        active["fact_sha256"] = "0" * 64
    elif damage == "duplicate_y":
        request["tushare_row_sha256"] = [active["source_sha256"]] * 2
    elif damage == "early":
        correction["observed_at"] -= timedelta(days=2)
    elif damage.startswith("late_"):
        parent = {"late_y": active, "late_n": ended, "late_official": official}[damage]
        parent["observed_at"] += timedelta(microseconds=1)
    # Re-sign mutations so only checking the resolution's own hash cannot pass.
    correction.update(source_fact(**correction["payload"]))
    if damage == "resolution_digest":
        correction["fact_sha256"] = "0" * 64
    _blocked(handoff, reason, "688691.SH", handoff.dates[-1])


@pytest.mark.parametrize("dataset", [C, M])
@pytest.mark.parametrize("damage,reason", [
    ("stale", "decision_partition_not_valid"), ("unverified", "decision_partition_not_valid"),
    ("failed", "latest_full_sync_unproven"), ("latest", "latest_full_sync_unproven"),
    ("stale_job", "latest_full_sync_unproven"), ("partial", "latest_full_sync_unproven"),
    ("write_count", "latest_full_sync_unproven"), ("truncated", "decision_source_scan_unbound_or_incomplete"),
    ("bad_hash", "invalid_provider_scan"), ("incomplete", "invalid_provider_scan"),
    ("different_provider", "decision_source_scan_unbound_or_incomplete"),
    ("empty", "empty_physical_reference"),
])
def test_decision_gate_and_full_acquisition(evidence, dataset, damage, reason):
    job = evidence.jobs[dataset]
    audit = evidence.audits[dataset]
    scan = audit["metadata"]["provider_scan"]
    if damage == "stale":
        evidence.pins[dataset]["data_revision"] += 1
    elif damage == "unverified":
        evidence.pins[dataset]["validation_status"] = "UNVERIFIED"
    elif damage == "failed":
        job["status"] = "failed"
    elif damage == "latest":
        job["job_id"] = "another"
    elif damage == "stale_job":
        job["created_at"] -= timedelta(days=1)
    elif damage == "partial":
        job["summary"]["stats"]["success_batches"] -= 1
    elif damage == "write_count":
        audit["written_rows"] -= 1
    elif damage == "truncated":
        audit["metadata"]["pagination_complete"] = False
    elif damage == "bad_hash":
        scan["entries"].pop()
    elif damage == "incomplete":
        scan["complete"] = False
    elif damage == "different_provider":
        audit["data_source"] = "seed"
    else:
        (evidence.classes if dataset == C else evidence.members).clear()
    result = evidence.project()
    assert result["state"] == "WAITING" and result["blockers"][0]["reason"] == reason
    assert result["blockers"][0]["dataset"] == dataset
    with pytest.raises(InputReadinessError):
        _package_binding(result, "any-package", DAY)


@pytest.mark.parametrize("damage,reason", [
    ("only_y", "full_current_and_ended_scan_unproven"), ("missing_n", "sw2021_source_fact_unproven"),
    ("wrong_version", "taxonomy_version_mismatch"), ("mapping", "taxonomy_path_not_closed"),
    ("missing_l3", "taxonomy_path_not_closed"), ("partial_l2", "decision_source_scan_unbound_or_incomplete"),
    ("overlap", "overlapping_membership"), ("reversed", "invalid_effective_interval"),
    ("visible", "future_reference_visibility"), ("revision", "future_reference_visibility"),
    ("observed", "sw2021_source_fact_unproven"), ("future_start", "no_effective_membership"),
    ("gap", "no_effective_membership"), ("physical", "missing_or_invalid_physical_keys"),
    ("sector_gap", "sector_input_missing"), ("history", "sector_history_conflict"),
])
def test_never_backfill_or_hide_ambiguity(evidence, damage, reason):
    if damage == "only_y":
        evidence.members.pop(0)
    elif damage == "wrong_version":
        evidence.classes[0]["src"] = "SW2014"
    elif damage == "mapping":
        evidence.classes[3]["parent_code"] = "110200"
    elif damage == "missing_l3":
        evidence.classes.pop()
    elif damage == "overlap":
        evidence.members[0]["out_date"] = SWITCH
    elif damage == "reversed":
        evidence.members[0]["out_date"] = FIRST - timedelta(days=1)
    elif damage == "visible":
        evidence.members[0]["first_visible_at"] = TIME
    elif damage == "revision":
        evidence.classes[0]["revision_visible_at"] = TIME
    elif damage == "future_start":
        evidence.members[1]["in_date"] = DAY + timedelta(days=1)
    elif damage == "gap":
        evidence.members[1]["in_date"] = DAY
    elif damage == "sector_gap":
        evidence.actual[0]["offsets"].remove(1)
    elif damage == "history":
        evidence.history.append(dict(ts_code=STOCK, published_l2_code="801011.SI",
                                     parent="110000", effective_from=FIRST, effective_to=DAY))
    evidence.refresh()
    if damage == "missing_n":
        evidence.facts.pop(0)
    elif damage == "partial_l2":
        evidence.audits[M]["metadata"]["provider_scan"]["parameters"]["requested_codes"].pop()
    elif damage == "observed":
        evidence.facts[0]["observed_at"] += timedelta(days=1)
    elif damage == "physical":
        evidence.members.pop(0)
    result = evidence.project()
    gap = result["blockers"][0]
    assert result["state"] == "WAITING" and gap["reason"] == reason
    if damage in ("overlap", "future_start", "gap", "sector_gap", "history"):
        assert gap["ts_code"] == STOCK and gap["fact_date"] == str(SWITCH)


def test_binding_rejects_missing_or_relabelled_coverage(evidence):
    ready = evidence.project()
    for key in ("dates_sha256", "assignment_sha256", "sources"):
        altered = deepcopy(ready)
        altered["interval_reference"][key] = None
        with pytest.raises(InputReadinessError):
            _package_binding(altered, "any-package", DAY)


def test_later_revision_of_same_primary_key_invalidates_old_y_fact(evidence):
    evidence.facts[1]["observed_at"] -= timedelta(hours=1)
    evidence.facts.append(_fact(dict(evidence.members[1], is_new="N", out_date=SWITCH)))
    assert evidence.project()["blockers"][0]["reason"] == "sw2021_source_fact_unproven"


def test_interval_proof_cannot_replace_real_historical_failure_or_another_dataset(evidence):
    ledger = {(DAY, name): row for name, row in evidence.pins.items()}
    ledger[FIRST, C] = dict(evidence.pins[C], trade_date=FIRST, validation_status="ERROR")
    proof = window.evaluate(evidence, DAYS, PIT, evidence.pins, {STOCK})
    result = project_readiness(ConsumerDependencies((C, M, "stock_basic"), (), 3, "deps"),
                               DAYS, ledger, pit_binding=PIT, interval_result=proof)
    assert result["state"] == "WAITING"
    assert [(b["dataset"], b["state"]) for b in result["blockers"]] == [
        (C, "ERROR"), ("stock_basic", "UNVERIFIED"), ("stock_basic", "UNVERIFIED"), ("stock_basic", "UNVERIFIED")]


def test_publish_recomputes_physical_coverage_even_with_same_audit_revision(evidence, monkeypatch):
    from dataclasses import asdict, replace
    from unittest.mock import MagicMock

    from backend.services import canonical_equity_pit as pit
    from backend.services.data_integrity import inputs
    from backend.tests.selection_center.test_canonical_pit_runtime import _binding

    current = replace(_binding(generation=1, active=True), coverage_start=FIRST, coverage_end=DAY)
    monkeypatch.setattr(pit.CanonicalPitAuthorityResolver, "resolve_live_binding", lambda _: current)
    monkeypatch.setattr(inputs, "partition_pins", lambda *_a, **_kw: list(evidence.pins.values()))
    monkeypatch.setattr(inputs, "require_advisory_assets", lambda *_: None)
    evidence.cursor = MagicMock()
    evidence.cursor.return_value.__enter__.return_value.fetchone.return_value = ("a"*64, "ACTIVE", {})
    ready = dict(evidence.project(), global_pit=asdict(current))
    bindings = {"any-package": _package_binding(ready, "any-package", DAY)}
    inputs.verify_current(evidence, bindings, lock=True)
    evidence.actual[0]["offsets"].remove(1)
    with pytest.raises(InputReadinessError) as err:
        inputs.verify_current(evidence, bindings, lock=True)
    assert err.value.context["blockers"][0]["reason"] == "sector_input_missing"


@pytest.mark.parametrize("dataset", ["adj_factor", "kline_daily_raw", "daily_basic", "cyq_perf", "suspend_d", "sector_data"])
def test_unrelated_forward_is_idempotent(dataset, monkeypatch, no_postgres):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from backend.services.advisory_forward.input_readiness import AdvisoryInputReadiness
    from backend.services.advisory_forward.service import AdvisoryForwardService
    from backend.tests.advisory_model_first.test_forward_boundaries import _Calendar, _Programs, _Repository, _program
    from backend.tests.advisory_model_first.test_forward_daily_sync_gate import Ledger, PACKAGE, PAST, TARGET, _row

    monkeypatch.setattr(window, "read_source", lambda *_: pytest.fail("unrelated SW query"))
    ledger, repo = Ledger(), _Repository()
    ledger.datasets[PACKAGE] = (dataset,)
    ledger.rows[PAST, dataset] = _row(dataset, PAST)
    repo.commit_publication = Mock(wraps=repo.commit_publication)
    repo.get = lambda _: {"forward_run": repo.run, "model_observation": {"status": "UNAVAILABLE"}}
    service = AdvisoryForwardService(repository=repo, program_service=_Programs(_program("plan")),
        input_readiness=AdvisoryInputReadiness(ledger), model_service=SimpleNamespace(model_root=lambda: ""),
        calendar=_Calendar(), now_provider=lambda: ledger.now)
    for status in ("PUBLISHED", "IDEMPOTENT_REPLAY"):
        assert service._publish("plan", decision_date=DAY, target_date=TARGET)["status"] == status
    assert ledger.reads == [PACKAGE]
    repo.commit_publication.assert_called_once()
