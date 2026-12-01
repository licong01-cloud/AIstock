from __future__ import annotations

from datetime import date
import hashlib
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.data_service.security_source_identity import DEFAULT_MANIFEST_PATH
from backend.data_service.suspension_day_authority import digest, load_authority
from backend.services.dataset_release.canonical import canonical_json_bytes
from backend.services.dataset_release.monthly_late_publication import file_pin
from backend.services.dataset_release.monthly_suspension_adoption import (
    META, PARQUET, REPORT, SOURCE, SCHEMA, READBACK, amend_suspension_component,
    correction_values, validate_suspension_adoption,
)
from backend.services.dataset_release.canonical import digest_named_fields
from backend.services.dataset_release.cas_store import CASStore
from backend.services.dataset_release.control_store import ControlStore
from backend.services.dataset_release.monthly_build_bridge import CompiledMonthlyBuild
from backend.services.dataset_release.monthly_shared_components import (
    FrozenMonthlySharedComponentBuilder,
    MonthlySharedComponentsError,
    _build_sector_membership,
    _build_historical_sector_membership,
    _index_pool_intervals,
    _pit_intervals,
    _append_sector_month_sidecars,
    _native_sector_summary,
    _build_suspend,
)
from backend.services.dataset_release.monthly_worker import ProducerContext
from backend.services.dataset_release.factor_materializer import FACTOR_H5_DATASETS
from backend.services.dataset_release.index_contract import DOMESTIC_INDEX_DEFINITIONS
from backend.services.dataset_release.pit import freeze_pit_snapshot
from backend.services.dataset_release.sector_enrichment import FrozenSectorEnricher
from backend.services.dataset_release.shared_sector_context import (
    SECTOR_QUOTE_AVAILABILITY_SCHEMA,
    build_release_sw_l2_code_map_payload, validate_release_sw_l2_code_map,
)
from backend.services.dataset_release.monthly_sector_quote_facts import (
    QUOTE_FACTS_PATH, QUOTE_FACTS_SCHEMA, SectorQuoteFactsError,
    build_sector_quote_facts,
)


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json_bytes(value) + b"\n")


def signed_manifest(value):
    value.pop("dataset_manifest_sha256", None)
    value["dataset_manifest_sha256"] = hashlib.sha256(canonical_json_bytes(value)).hexdigest()
    return value


def test_suspension_adoption_route_marks_only_suspension_changed_and_is_idempotent(tmp_path, monkeypatch):
    from backend.tests.dataset_release.test_monthly_unified_v2 import Pipeline, _adoptable_successor, _service
    from backend.services.dataset_release import monthly_suspension_adoption

    service = _service(tmp_path, Pipeline())
    args = _adoptable_successor(tmp_path, service)
    before = service.active_profile.read_bytes()
    seen = []
    monkeypatch.setattr(monthly_suspension_adoption, "validate_suspension_adoption", lambda **kw: seen.append(kw))
    args["evidence_refs"] = []
    for name, schema in (("repair", SCHEMA), ("readback", READBACK)):
        relative = "reports/suspension-" + name + ".json"
        path = args["candidate_root"] / relative
        write(path, {"schema_version": schema, "status": "PASS"})
        args["evidence_refs"].append({"relative_path": relative, "sha256": file_pin(path)["sha256"], "schema_version": schema})
    result = service.adopt_existing_successor(**args)
    assert result["status"] == "READY_TO_ACTIVATE" and len(seen) == 1
    actions = service.store.read_plan(result["operation_id"])["actions"]
    assert actions["suspend"] == "SELECTIVE_REBUILD"
    assert set(v for k, v in actions.items() if k != "suspend") == {"REUSE"}
    assert service.adopt_existing_successor(**args)["operation_id"] == result["operation_id"]
    assert service.active_profile.read_bytes() == before


@pytest.fixture
def correction(tmp_path, request):
    old, new = tmp_path / "old", tmp_path / "new"
    raw = [{"ts_code": "603056.SH", "trade_date": "2026-01-09", "suspend_type": "S", "suspend_timing": "13:00-9:30"}]
    frame = pd.DataFrame(raw).assign(trade_date=lambda f: pd.to_datetime(f.trade_date))
    (old / Path(PARQUET).parent).mkdir(parents=True)
    frame.to_parquet(old / PARQUET, index=False)
    empty = {**load_authority(), "entries": []}
    meta = {"start": "2018-08-01", "end": "2026-09-30", "row_count": 1,
        "daily_row_counts": {"2026-01-09": 1, "2026-07-06": 0}, "suspension_day_authority": empty,
        "raw_provider_events": raw, "raw_provider_events_sha256": digest(raw), "day_resolutions": []}
    write(old / META, meta)
    cal = "components/daily_bin_candidate/calendars/day.txt"
    (old / cal).parent.mkdir(parents=True)
    (old / cal).write_text("2026-01-09\n2026-07-06\n", encoding="utf-8")
    pins = {p: {"path": p, **file_pin(old / p)} for p in (PARQUET, META, cal)}
    manifest = signed_manifest({"components": pins, "cutoff_trade_date": "2026-09-30", "release_id": "release",
        "revision": "base", "source_contract": {"original": True}})
    if getattr(request, "param", False):
        for relative in (SOURCE, REPORT):
            write(old / relative, {"previous": True})
            pins[relative] = {"path": relative, **file_pin(old / relative)}
        manifest["source_contract"]["suspension_amendment"] = {
            "predecessor_manifest_sha256": "f" * 64, "receipt_sha256": pins[REPORT]["sha256"]}
        signed_manifest(manifest)
    write(old / "qe_dataset_manifest.json", manifest)
    source = {"captured_at": "2026-10-24T03:00:00+08:00", "authority": load_authority(),
        "authority_sha256": digest(load_authority()), "raw_provider_events": raw, "database_write": False}
    report = amend_suspension_component(predecessor_root=old, output_root=new, source=source,
        calendar=[date(2026, 1, 9), date(2026, 7, 6)], predecessor_manifest_sha256=manifest["dataset_manifest_sha256"])
    (new / cal).parent.mkdir(parents=True)
    (new / cal).write_bytes((old / cal).read_bytes())
    import copy
    successor = copy.deepcopy(manifest)
    successor["revision"] = "correction"
    successor["components"].update({p: {"path": p, **file_pin(new / p)} for p in (PARQUET, META, SOURCE, REPORT)})
    successor["source_contract"]["suspension_amendment"] = {
        "predecessor_manifest_sha256": manifest["dataset_manifest_sha256"], "receipt_sha256": file_pin(new / REPORT)["sha256"]}
    signed_manifest(successor)
    write(new / "qe_dataset_manifest.json", successor)
    profile = {"generation": "base", "cutoff": "2026-09-30", "policy": "unchanged",
        "controller_paths": {"candidate_root": str(old), "data": str(old / "unchanged")},
        "node_bindings": {"wsl2-5080": {"candidate_root": "/old", "data": "/old/unchanged"}},
        "components": {"dataset_manifest_sha256": manifest["dataset_manifest_sha256"],
            "dataset_manifest_file_sha256": file_pin(old / "qe_dataset_manifest.json")["sha256"],
            "other": "same", "suspend_pins": {"parquet_sha256": pins[PARQUET]["sha256"], "metadata_sha256": pins[META]["sha256"]}}}
    target_profile = copy.deepcopy(profile)
    target_profile["generation"] = "correction"
    target_profile["controller_paths"] = {"candidate_root": str(new), "data": str(new / "unchanged")}
    target_profile["node_bindings"] = {"wsl2-5080": {"candidate_root": "/new", "data": "/new/unchanged"}}
    target_profile["components"].update(dataset_manifest_sha256=successor["dataset_manifest_sha256"],
        dataset_manifest_file_sha256=file_pin(new / "qe_dataset_manifest.json")["sha256"],
        suspend_pins={"parquet_sha256": file_pin(new / PARQUET)["sha256"], "metadata_sha256": file_pin(new / META)["sha256"]})
    proof = {"schema_version": READBACK, "status": "PASS", "dataset_manifest_sha256": successor["dataset_manifest_sha256"],
        "nodes": {node: {"status": "PASS", "dataset_identity_complete": True, "manifest": successor["dataset_manifest_sha256"],
            "manifest_file_sha256": file_pin(new / "qe_dataset_manifest.json")["sha256"], "files": report["files"],
            "checked_keys": report["affected_keys"], "unresolved": 0} for node in ("controller", "wsl2-5080", "rdagent-node1")},
        "database_write": False, "active_profile_write": False, "runtime_action": False, "price_export_performed": False}
    return dict(predecessor_root=old, predecessor_profile=profile, candidate=new, profile=target_profile, manifest=successor,
        evidence={SCHEMA: report, READBACK: proof}, required_nodes=("controller", "wsl2-5080", "rdagent-node1"))


@pytest.mark.parametrize("correction", [True], indirect=True)
def test_suspension_amendment_can_follow_an_immutable_suspension_amendment(correction):
    before = (correction["predecessor_root"] / "qe_dataset_manifest.json").read_bytes()
    validate_suspension_adoption(**correction)
    assert (correction["predecessor_root"] / "qe_dataset_manifest.json").read_bytes() == before


@pytest.mark.parametrize("corruption", [None, "source", "bytes", "unrelated", "profile", "node", "missing_node", "policy", "proof_keys", "controller_path", "node_path"])
def test_suspension_only_adoption_keeps_exact_source_and_unrelated_components(correction, corruption):
    args = correction
    if corruption == "source":
        value = json.loads((args["candidate"] / SOURCE).read_bytes())
        value["raw_provider_events"][0]["suspend_timing"] = "12:30-9:30"
        write(args["candidate"] / SOURCE, value)
    elif corruption == "bytes":
        (args["candidate"] / PARQUET).write_bytes(b"bad")
    elif corruption == "unrelated":
        args["manifest"]["components"]["components/daily_bin_candidate/calendars/day.txt"]["sha256"] = "c" * 64
        signed_manifest(args["manifest"])
    elif corruption == "profile":
        args["profile"]["components"]["other"] = "changed"
    elif corruption == "node":
        args["evidence"][READBACK]["nodes"]["wsl2-5080"]["unresolved"] = 1
    elif corruption == "missing_node":
        args["evidence"][READBACK]["nodes"].pop("rdagent-node1")
    elif corruption == "policy":
        args["profile"]["policy"] = "other"
    elif corruption == "proof_keys":
        args["evidence"][READBACK]["nodes"]["controller"]["checked_keys"] = []
    elif corruption == "controller_path":
        args["profile"]["controller_paths"]["data"] = "another release"
    elif corruption == "node_path":
        args["profile"]["node_bindings"]["wsl2-5080"]["data"] = "/old/unchanged"
    if corruption is not None:
        with pytest.raises((ValueError, AssertionError)):
            validate_suspension_adoption(**args)
        return
    validate_suspension_adoption(**args)
    frame = pd.read_parquet(args["candidate"] / PARQUET)
    assert set(frame.ts_code) == {"603056.SH", "002731.SZ"}
    assert frame[frame.ts_code.eq("603056.SH")].iloc[0].suspend_timing == "13:00-9:30"
    with pytest.raises(FileExistsError):
        amend_suspension_component(predecessor_root=args["predecessor_root"], output_root=args["candidate"],
            source={}, calendar=[], predecessor_manifest_sha256="a" * 64)


@pytest.mark.parametrize("timing", ["13:00-9:30", "09:30-09:30"])
def test_unknown_stock_clock_is_not_exempted_by_another_stock_disclosure(correction, timing):
    old = correction["predecessor_root"]
    source = json.loads((correction["candidate"] / SOURCE).read_bytes())
    source["raw_provider_events"] = [{"ts_code": "000001.SZ", "trade_date": "2026-01-09", "suspend_type": "S", "suspend_timing": timing}]
    with pytest.raises(ValueError, match="unresolved"):
        correction_values(pd.read_parquet(old / PARQUET), json.loads((old / META).read_bytes()),
            source=source, calendar=[date(2026, 1, 9)], predecessor_manifest_sha256="a" * 64)


def _snapshot():  # type: ignore[no-untyped-def]
    return freeze_pit_snapshot(
        [
            {
                "ts_code": "000001.SZ",
                "eligible_start": "2024-07-01",
                "eligible_end": "2024-07-05",
                "entry_reason": None,
                "exit_reason": None,
            }
        ],
        universe_key="aistock_equity_pit_canonical_v2",
        rule_version="fixture",
        scope_start=date(2024, 7, 1),
        cutoff=date(2024, 7, 5),
        state_identity="fixture",
        source_fingerprint_sha256="a" * 64,
        parameter_hash="b" * 64,
    )


def test_native_builder_reads_full_market_inventory_above_small_control_cap(tmp_path, monkeypatch):
    from backend.services.dataset_release import monthly_shared_components as module
    from backend.services.dataset_release import monthly_build_bridge

    cas = CASStore(ControlStore.initialize(tmp_path / "control").root)
    cutoff = date(2026, 9, 30)
    source_sha, predecessor_sha = "a" * 64, "b" * 64
    files = {f"minute_bin/qlib/features/SH{i:06d}/close.1min.bin": {
        "sha256": "c" * 64, "size": 123456789, "signature": [1, i, 123456789, 1791900000000000000],
    } for i in range(100_000)}
    authority = {"schema_version": "aistock_monthly_native_component_authority_v1",
        "validation_scope": "month_delta", "cutoff": cutoff.isoformat(), "release_id": "september",
        "source_bundle_sha256": source_sha, "predecessor_manifest_sha256": predecessor_sha,
        "verified_output_files": files}
    reference = cas.put_json(authority)
    assert reference.size > 16 * 1024 * 1024
    monkeypatch.setattr(module, "load_source_stage_receipt",
        lambda *args, **kwargs: SimpleNamespace(artifact_ready_contract_ref={"frozen": True}))
    monkeypatch.setattr(monthly_build_bridge, "load_monthly_predecessor_prefix",
        lambda **kwargs: SimpleNamespace(manifest_sha256=predecessor_sha))
    def reached_files(*args, **kwargs):
        raise RuntimeError("verified authority reached physical files")
    monkeypatch.setattr(module, "_plain_existing_file", reached_files)
    profile = SimpleNamespace(start_date=date(2018, 8, 1), profile="fixture")
    context = SimpleNamespace(stage="BUILD", plan={"target_cutoff": cutoff.isoformat(), "release_id": "september"})
    compiled = SimpleNamespace(source_stage_receipt_ref=reference, source_bundle_sha256=source_sha,
        physical_plan={"build_inputs": {"monthly_legacy_predecessor": {"frozen": True}}})
    builder = FrozenMonthlySharedComponentBuilder(profile, cas, date(2024, 7, 1))
    with pytest.raises(RuntimeError, match="reached physical files"):
        builder.execute(context=context, staging_root=tmp_path, compiled=compiled,
            validation_result={"validation_scope": "month_delta", "validation_ref": reference.as_dict(),
                "component_artifact_manifest_ref": reference.as_dict(), "verified_output_files": files})


@pytest.mark.parametrize("outside_selection", [False, True])
@pytest.mark.parametrize("symbol,day,verified", [
    ("603616.SH", date(2026, 1, 22), True),
    ("000001.SZ", date(2026, 9, 1), False),
])
def test_suspend_export_resolves_only_disclosure_backed_mixed_events(tmp_path, symbol, day, verified, outside_selection):
    import json
    from backend.services.dataset_release.monthly_shared_components import MonthlySharedComponentsError
    kwargs = dict(root=tmp_path, rows=[dict(ts_code=symbol, trade_date=day, suspend_type=kind,
                  suspend_timing=None) for kind in ("S", "R")], pit_rows=[] if outside_selection else [(symbol, day, day)],
                  calendar=(day,), profile=SimpleNamespace(start_date=day, universe_key="pit"), cutoff=day)
    if not verified:
        with pytest.raises(MonthlySharedComponentsError, match="unresolved suspension"):
            _build_suspend(**kwargs)
        assert not (tmp_path / "components").exists()
        return
    parquet, meta, keys, _count = _build_suspend(**kwargs)
    frame = pd.read_parquet(parquet)
    evidence = json.loads(meta.read_text(encoding="utf-8"))
    assert len(frame) == 1 and keys == {(symbol, day)}
    assert frame["suspend_timing"].isna().all()
    assert len(evidence["raw_provider_events"]) == 2
    assert evidence["day_resolutions"][0]["basis"] == "OFFICIAL_DISCLOSURE"
    assert evidence["historical_publication_time_proven"] is False


@pytest.mark.parametrize("kind,expected", [("S", 1), ("R", 0)])
def test_suspension_facts_are_not_selection_eligibility(tmp_path, kind, expected):
    day, symbol = date(2026, 9, 30), "000698.SZ"
    parquet, metadata, keys, count = _build_suspend(
        root=tmp_path, rows=[dict(ts_code=symbol, trade_date=day, suspend_type=kind, suspend_timing=None)],
        pit_rows=[], calendar=(day,), profile=SimpleNamespace(start_date=day, universe_key="pit"), cutoff=day)
    assert len(pd.read_parquet(parquet)) == len(keys) == expected
    assert count == 1
    assert json.loads(metadata.read_bytes())["fact_population_contract"] == "all_frozen_shsz_suspension_facts_v1"


@pytest.mark.parametrize("timing", ["9:34-9:44", "13:13-13:23,13:23-13:33"])
def test_suspend_export_preserves_explicit_intraday_ranges_with_resume(tmp_path, timing):
    day, symbol = date(2026, 9, 30), "000001.SZ"
    rows = [dict(ts_code=symbol, trade_date=day, suspend_type="S", suspend_timing=timing),
            dict(ts_code=symbol, trade_date=day, suspend_type="R", suspend_timing=None)]
    parquet, meta, keys, count = _build_suspend(
        root=tmp_path, rows=rows, pit_rows=[(symbol, day, day)], calendar=(day,),
        profile=SimpleNamespace(start_date=day, universe_key="pit"), cutoff=day)
    frame, evidence = pd.read_parquet(parquet), json.loads(meta.read_bytes())
    assert count == 2 and keys == {(symbol, day)} and len(frame) == 1
    assert frame.iloc[0]["suspend_timing"] == timing
    assert len(evidence["raw_provider_events"]) == 2
    assert evidence["day_resolutions"][0]["state"] == "INTRADAY_SUSPENDED"


@pytest.mark.parametrize("corruption", [None, "source", "cutoff", "predecessor", "operation", "binding", "authority", "conflict"])
def test_sealed_suspension_supplement_is_explicit_bound_and_never_runtime_fallback(tmp_path, corruption):
    from backend.data_service.suspension_day_authority import load_authority, SCHEMA, POLICY
    from backend.services.dataset_release.monthly_unified import _canonical_payload, _write_exclusive
    from backend.services.dataset_release.monthly_suspension_repair import BINDING, SCHEMA as BINDING_SCHEMA, build_authority
    cas = CASStore(ControlStore.initialize(tmp_path / "control").root)
    snapshot = SimpleNamespace(source_manifest_ref=cas.put_json({}))
    day, symbol = date(2026, 9, 15), "601238.SH"
    empty = {"schema_version": SCHEMA, "policy": POLICY, "entries": []}
    authority, provenance = build_authority(cas, snapshot, plan={}, operation_id="test", source_bundle_sha256="a" * 64)
    assert authority == empty and provenance is None  # no checkout fallback
    kwargs = dict(rows=[dict(ts_code=symbol, trade_date=day, suspend_type=k, suspend_timing=None) for k in ("S", "R")],
        pit_rows=[(symbol, day, day)], calendar=(day,), profile=SimpleNamespace(start_date=day, universe_key="pit"), cutoff=day)
    with pytest.raises(MonthlySharedComponentsError, match="unresolved suspension"):
        _build_suspend(root=tmp_path / "before", suspension_authority=authority, **kwargs)
    approved = load_authority()
    binding = {"schema_version": BINDING_SCHEMA, "operation_id": "test", "source_bundle_sha256": "a" * 64,
        "target_cutoff": "2026-09-30", "predecessor_manifest_sha256": "b" * 64,
        "authority_ref": cas.put_json(approved).as_dict()}
    binding_path = tmp_path / "binding.json"
    _write_exclusive(binding_path, binding)
    plan = {BINDING: binding, BINDING + "_ref": {"sha256": hashlib.sha256(binding_path.read_bytes()).hexdigest()},
        "target_cutoff": "2026-09-30", "predecessor": {"dataset_manifest_sha256": "b" * 64}}
    if corruption == "source":
        binding["source_bundle_sha256"] = "c" * 64
    elif corruption == "cutoff":
        binding["target_cutoff"] = "2026-10-31"
    elif corruption == "predecessor":
        binding["predecessor_manifest_sha256"] = "c" * 64
    elif corruption == "operation":
        binding["operation_id"] = "another-operation"
    elif corruption == "binding":
        plan[BINDING + "_ref"]["sha256"] = "c" * 64
    elif corruption == "authority":
        binding["authority_ref"]["sha256"] = "c" * 64
    elif corruption == "conflict":
        original = json.loads(json.dumps(approved))
        original["entries"] = [r for r in original["entries"] if r["ts_code"] == symbol]
        original["entries"][0]["announcement_id"] += "-other"
        snapshot.source_manifest_ref = cas.put_json({"suspension_day_authority": original})
    if corruption != "binding":
        plan[BINDING + "_ref"]["sha256"] = hashlib.sha256(_canonical_payload(binding)).hexdigest()
    if corruption is not None:
        with pytest.raises((ValueError, RuntimeError), match="suspension|CAS|blob"):
            build_authority(cas, snapshot, plan=plan, operation_id="test", source_bundle_sha256="a" * 64)
        return
    authority, provenance = build_authority(cas, snapshot, plan=plan, operation_id="test", source_bundle_sha256="a" * 64)
    assert authority["entries"] == [r for r in approved["entries"] if r["trade_date"] <= "2026-09-30"]
    parquet, meta, keys, _ = _build_suspend(root=tmp_path / "after", suspension_authority=authority,
        suspension_binding=provenance, **kwargs)
    assert keys == {(symbol, day)} and len(pd.read_parquet(parquet)) == 1
    readback = json.loads(meta.read_bytes())
    assert readback["suspension_authority_binding"] == provenance
    assert readback["day_resolutions"][0]["basis"] == "OFFICIAL_DISCLOSURE"
    assert cas.get_json_bounded(snapshot.source_manifest_ref, max_bytes=1024) == {}


@pytest.mark.parametrize("previous_cutoff,day", [
    (date(2026, 8, 31), date(2026, 9, 1)),
    (date(2026, 10, 30), date(2026, 11, 2)),
])
def test_native_suspend_keeps_pinned_prefix_and_checks_only_new_month(tmp_path, previous_cutoff, day):
    import json

    old_root = tmp_path / "predecessor"
    old_root.mkdir()
    old = pd.DataFrame([{"trade_date": pd.Timestamp(previous_cutoff), "ts_code": "000005.SZ",
                         "suspend_type": "S", "suspend_timing": None}])
    old.to_parquet(old_root / "suspend.parquet", index=False)
    (old_root / "meta.json").write_text(json.dumps({"end": previous_cutoff.isoformat(), "row_count": 1,
        "daily_row_counts": {previous_cutoff.isoformat(): 1}}), encoding="utf-8")
    def pin(name):
        path = old_root / name
        return {"path": name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "size": path.stat().st_size}
    prefix = SimpleNamespace(root=old_root, cutoff=previous_cutoff, manifest_sha256="a" * 64,
        manifest={"components": {"suspend_data": pin("suspend.parquet"), "suspend_meta": pin("meta.json")}})
    new_root = tmp_path / "successor"
    new_root.mkdir()
    parquet, meta, keys, count = _build_suspend(root=new_root, rows=[{
        "trade_date": day, "ts_code": "000001.SZ", "suspend_type": "S", "suspend_timing": None,
    }], pit_rows=[("000001.SZ", day, day)], calendar=(previous_cutoff, day),
        profile=SimpleNamespace(start_date=date(2018, 8, 1), universe_key="pit"), cutoff=day, prefix=prefix)
    actual = pd.read_parquet(parquet)
    pd.testing.assert_frame_equal(actual.iloc[:1].reset_index(drop=True), old)
    assert keys == {("000001.SZ", day)}
    assert count == 1
    readback = json.loads(meta.read_text(encoding="utf-8"))
    assert readback["validation_scope"] == "month_delta"
    assert readback["historical_values_validated"] == 0
    assert readback["row_count"] == 2
    assert readback["daily_row_counts"] == {previous_cutoff.isoformat(): 1, day.isoformat(): 1}
    assert hashlib.sha256((old_root / "suspend.parquet").read_bytes()).hexdigest() == prefix.manifest["components"]["suspend_data"]["sha256"]


@pytest.mark.parametrize("kind,expected", [("S", 1), ("R", 0), ("mixed", None)])
def test_suspend_month_materializes_missing_historical_facts_outside_buy_pit(tmp_path, kind, expected):
    old_root = tmp_path / "august"
    old_root.mkdir()
    old = pd.DataFrame([{"trade_date": pd.Timestamp("2026-05-08"), "ts_code": "000005.SZ",
                         "suspend_type": "S", "suspend_timing": None}])
    old.to_parquet(old_root / "suspend.parquet", index=False)
    (old_root / "meta.json").write_text(json.dumps({"end": "2026-08-31", "row_count": 1,
        "daily_row_counts": {"2026-05-08": 1, "2026-08-31": 0}}), encoding="utf-8")
    def pin(name):
        path = old_root / name
        return {"path": name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "size": path.stat().st_size}
    prefix = SimpleNamespace(root=old_root, cutoff=date(2026, 8, 31), manifest_sha256="a" * 64,
        manifest={"components": {"suspend_data": pin("suspend.parquet"), "suspend_meta": pin("meta.json")}})
    day = date(2026, 5, 8)
    symbol = "000005.SZ" if kind == "R" else "601010.SH"
    rows = [dict(ts_code=symbol, trade_date=day, suspend_type=k, suspend_timing=None)
            for k in (("S", "R") if kind == "mixed" else (kind,))]
    kwargs = dict(root=tmp_path / "september", rows=rows, pit_rows=[],
        calendar=(day, date(2026, 8, 31), date(2026, 9, 1)),
        profile=SimpleNamespace(start_date=date(2018, 8, 1), universe_key="pit"),
        cutoff=date(2026, 9, 1), prefix=prefix)
    if expected is None:
        with pytest.raises(MonthlySharedComponentsError, match="unresolved suspension"):
            _build_suspend(**kwargs)
        assert not (kwargs["root"] / "components").exists()
        return
    parquet, meta, _keys, count = _build_suspend(**kwargs)
    frame = pd.read_parquet(parquet)
    assert len(frame[frame.ts_code.eq(symbol)]) == expected
    assert count == 1
    readback = json.loads(meta.read_bytes())
    assert readback["raw_provider_events"] == [dict(r, trade_date=day.isoformat()) for r in rows]
    assert readback["daily_row_counts"][day.isoformat()] == len(frame)
    assert hashlib.sha256((old_root / "suspend.parquet").read_bytes()).hexdigest() == prefix.manifest["components"]["suspend_data"]["sha256"]


def test_suspend_prefix_retains_raw_lineage_and_reprojects_reviewed_history_only(tmp_path):
    from backend.data_service.suspension_day_authority import load_authority, digest

    old_root = tmp_path / "august"
    old_root.mkdir()
    raw = [{"trade_date": "2026-01-09", "ts_code": "603056.SH", "suspend_type": "S",
            "suspend_timing": "13:00-9:30"},
           {"trade_date": "2026-08-31", "ts_code": "000005.SZ", "suspend_type": "S", "suspend_timing": None}]
    old = pd.DataFrame(raw).assign(trade_date=lambda f: pd.to_datetime(f.trade_date))
    old.to_parquet(old_root / "suspend.parquet", index=False)
    approved = load_authority()
    empty = {**approved, "entries": []}
    old_meta = {"end": "2026-08-31", "row_count": 2,
        "daily_row_counts": {"2026-01-09": 1, "2026-07-06": 0, "2026-08-31": 1},
        "suspension_day_authority": empty, "suspension_day_authority_sha256": digest(empty),
        "raw_provider_events": raw, "raw_provider_events_sha256": digest(raw),
        "day_resolutions": [{"ts_code": "000005.SZ", "trade_date": "2026-08-31", "state": "FULL_DAY_SUSPENDED"}]}
    (old_root / "meta.json").write_text(json.dumps(old_meta), encoding="utf-8")
    def pin(name):
        path = old_root / name
        return {"path": name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "size": path.stat().st_size}
    prefix = SimpleNamespace(root=old_root, cutoff=date(2026, 8, 31), manifest_sha256="a" * 64,
        manifest={"components": {"suspend_data": pin("suspend.parquet"), "suspend_meta": pin("meta.json")}})
    root = tmp_path / "september"
    root.mkdir()
    calendar = tuple(date.fromisoformat(d) for d in ("2026-01-09", "2026-07-06", "2026-08-31", "2026-09-01"))
    parquet, meta, _keys, _ = _build_suspend(root=root, rows=[], pit_rows=[], calendar=calendar,
        profile=SimpleNamespace(start_date=calendar[0], universe_key="pit"), cutoff=date(2026, 9, 1),
        prefix=prefix, suspension_authority=approved)
    frame = pd.read_parquet(parquet)
    readback = json.loads(meta.read_bytes())
    assert len(frame[(frame.ts_code == "002731.SZ") & frame.trade_date.eq(pd.Timestamp("2026-07-06"))]) == 1
    assert frame[frame.ts_code.eq("603056.SH")].iloc[0].suspend_timing == "13:00-9:30"
    assert readback["raw_provider_events"] == raw
    states = {(r["ts_code"], r["trade_date"]): r["state"] for r in readback["day_resolutions"]}
    assert states[("603056.SH", "2026-01-09")] == "INTRADAY_SUSPENDED"
    assert states[("000005.SZ", "2026-08-31")] == "FULL_DAY_SUSPENDED"
    assert readback["daily_row_counts"]["2026-07-06"] == 1
    assert readback["historical_values_validated"] == 0
    assert readback["historical_authority_reprojected_keys"] == [
        {"ts_code": "002731.SZ", "trade_date": "2026-07-06"},
        {"ts_code": "603056.SH", "trade_date": "2026-01-09"}]
    pd.testing.assert_frame_equal(frame[frame.ts_code.eq("000005.SZ")].reset_index(drop=True), old.iloc[1:].reset_index(drop=True))


def test_sector_month_reads_only_physical_tail(tmp_path, monkeypatch):
    from backend.services.dataset_release.monthly_preparation_shared import summarize_sector_context

    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2024-08-30"), "000001.SZ"), (pd.Timestamp("2024-09-02"), "000001.SZ")],
        names=["datetime", "instrument"],
    )
    path = tmp_path / "sector.h5"
    pd.DataFrame({"l2_code_id": [-1, 0], "sw2_pct_change": [float("inf"), 1.0],
                  "sw2_vol": [float("inf"), 2.0], "sw2_amount": [float("inf"), 3.0]}, index=index).to_hdf(
        path, "data", format="table", data_columns=["datetime", "instrument"])
    selected = []
    original = pd.HDFStore.select

    def bounded(store, key, **kwargs):
        selected.append(kwargs)
        assert kwargs.get("start") == 1 and kwargs.get("stop") == 2
        return original(store, key, **kwargs)

    monkeypatch.setattr(pd.HDFStore, "select", bounded)
    day = date(2024, 9, 2)
    member, market, counts = summarize_sector_context(
        sector_h5=path, profile=SimpleNamespace(start_date=date(2018, 8, 1)),
        enricher=SimpleNamespace(), code_map=SimpleNamespace(id_to_code={0: "801011.SI"}),
        quote=SimpleNamespace(entries={"801011.SI": ((day, day),)}),
        calendar=(date(2024, 8, 30), day), pit_rows=(("000001.SZ", day, day),),
        start=day, cutoff=day, bound=1, checkpoint=lambda: None,
        market_start=day, source_start_row=1, source_month_rows=1,
    )
    assert selected and market.sw_daily_total_vol.tolist() == [2.0]
    assert len(member) == 1 and counts["frozen_stock_trading_day_count"] == 1


def test_sector_month_inherits_prefix_and_keeps_boundary_transition():
    old = pd.DataFrame([
        ["000001.SZ", date(2024, 7, 1), date(2024, 8, 30), 0],
        ["000002.SZ", date(2024, 7, 1), date(2024, 8, 30), 0],
    ], columns=["instrument", "start_date", "end_date", "l2_code_id"])
    new = pd.DataFrame([
        ["000001.SZ", date(2024, 9, 2), date(2024, 9, 3), 0],
        ["000002.SZ", date(2024, 9, 2), date(2024, 9, 3), 1],
    ], columns=old.columns)
    prior = pd.DataFrame({"trade_date": [date(2024, 8, 30)], "sw_daily_total_vol": [5.0]})
    delta = pd.DataFrame({"trade_date": [date(2024, 9, 2), date(2024, 9, 3)], "sw_daily_total_vol": [6.0, 7.0]})
    merged, market = _append_sector_month_sidecars(
        old_membership=old, old_market=prior, new_membership=new, new_market=delta,
        calendar=tuple(prior.trade_date) + tuple(delta.trade_date), predecessor_cutoff=date(2024, 8, 30),
        cutoff=date(2024, 9, 3),
    )
    assert merged[merged.instrument == "000001.SZ"].end_date.tolist() == [date(2024, 9, 3)]
    assert merged[merged.instrument == "000002.SZ"].l2_code_id.tolist() == [0, 1]
    assert market.sw_daily_total_vol.tolist() == [5.0, 6.0, 7.0]
    assert old.end_date.tolist() == [date(2024, 8, 30)] * 2
    with pytest.raises(MonthlySharedComponentsError, match="last trading day"):
        _append_sector_month_sidecars(
            old_membership=old, old_market=prior, new_membership=new, new_market=delta,
            calendar=tuple(prior.trade_date) + tuple(delta.trade_date), predecessor_cutoff=date(2024, 8, 31),
            cutoff=date(2024, 9, 3),
        )
    with pytest.raises(MonthlySharedComponentsError, match="month calendar"):
        _append_sector_month_sidecars(
            old_membership=old, old_market=prior, new_membership=new, new_market=delta.iloc[:1],
            calendar=tuple(prior.trade_date) + tuple(delta.trade_date), predecessor_cutoff=date(2024, 8, 30),
            cutoff=date(2024, 9, 3),
        )


def test_native_sector_summary_uses_pinned_metadata_and_real_month_rows(tmp_path, monkeypatch):
    from backend.services.dataset_release.shared_sector_context import (
        build_release_sw_l2_code_map_payload, validate_release_sw_l2_code_map,
    )
    from backend.services.dataset_release.monthly_legacy_prefix import _signature
    from backend.services.dataset_release.canonical import canonical_json_bytes

    predecessor = tmp_path / "old"
    predecessor.mkdir()
    payload = build_release_sw_l2_code_map_payload(
        code_to_id={f"801{number:03d}.SI": number for number in range(131)},
        member_backed_codes=tuple(f"801{number:03d}.SI" for number in range(131)),
        authority_id="fixture", authority_sha256="a" * 64,
    )
    calendar = (date(2024, 8, 30), date(2024, 9, 2))
    old_member = pd.DataFrame([["000001.SZ", calendar[0], calendar[0], 0]],
                             columns=["instrument", "start_date", "end_date", "l2_code_id"])
    old_market = pd.DataFrame({"trade_date": [calendar[0]], "sw_daily_total_vol": [4.0]})
    old_member.to_parquet(predecessor / "member.parquet", index=False)
    old_market.to_parquet(predecessor / "market.parquet", index=False)
    (predecessor / "map.json").write_bytes(canonical_json_bytes(payload) + b"\n")
    pins = {}
    for name, filename in (("sector_membership_spans", "member.parquet"), ("market_context", "market.parquet"),
                           ("sector_code_map", "map.json")):
        path = predecessor / filename
        pins[name] = {"path": filename, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "size": path.stat().st_size}
    pins["sector_data"] = {"row_count": 1}
    prefix = SimpleNamespace(root=predecessor, manifest={"components": pins}, cutoff=calendar[0],
                             manifest_sha256="b" * 64)
    data = tmp_path / "sector.h5"
    index = pd.MultiIndex.from_tuples([(pd.Timestamp(day), "000001.SZ") for day in calendar],
                                     names=["datetime", "instrument"])
    pd.DataFrame({"l2_code_id": [0, 0], "sw2_pct_change": [float("inf"), 0.1],
                  "sw2_vol": [float("inf"), 5.0], "sw2_amount": [float("inf"), 9.0]}, index=index).to_hdf(
        data, "data", format="table", data_columns=["datetime", "instrument"])
    authority = {"verified_output_files": {"factor_bundle/sector_data.h5": {
        "signature": list(_signature(data)), "size": data.stat().st_size,
        "sha256": hashlib.sha256(data.read_bytes()).hexdigest()}},
        "physical_month_ranges": {"sector_data": {"start_row": 1, "row_count": 1}}}
    arguments = dict(prefix=prefix, sector_h5=data, physical_authority=authority,
        profile=SimpleNamespace(start_date=calendar[0], resource_policy=SimpleNamespace(validation_read_chunk_rows=1)),
        enricher=SimpleNamespace(), code_map=validate_release_sw_l2_code_map(payload),
        quote=SimpleNamespace(entries={"801000.SI": ((calendar[0], calendar[-1]),)}), calendar=calendar,
        pit_rows=(("000001.SZ", calendar[0], calendar[-1]),), cutoff=calendar[-1])
    member, market, counts = _native_sector_summary(**arguments)
    assert member.end_date.tolist() == [calendar[-1]]
    assert market.sw_daily_total_vol.tolist() == [4.0, 5.0]
    assert counts["historical_sector_values_read"] == 0 and counts["validation_scope"] == "month_delta"
    codes = {f"801{number:03d}.SI": number for number in range(131)}
    codes["801000.SI"], codes["801001.SI"] = 1, 0
    drifted = build_release_sw_l2_code_map_payload(
        code_to_id=codes, member_backed_codes=tuple(sorted(codes)), authority_id="new", authority_sha256="c" * 64)
    # An independently valid reordered mapping must still be rejected before
    # reading sector history; changing code IDs is not a monthly append.
    with pytest.raises(MonthlySharedComponentsError, match="mapping differs"):
        _native_sector_summary(**{**arguments, "code_map": validate_release_sw_l2_code_map(drifted)})
    pins["sector_data"]["row_count"] = 2
    with pytest.raises(MonthlySharedComponentsError, match="inherited row count"):
        _native_sector_summary(**arguments)


@pytest.mark.parametrize("unexpected_quote", [False, True])
def test_sector_month_keeps_stopped_quote_na_without_losing_membership(tmp_path, unexpected_quote):
    from backend.services.dataset_release.monthly_preparation_shared import summarize_sector_context
    from backend.services.dataset_release.monthly_component_preparation import ComponentPreparationError
    day = date(2024, 9, 2)
    index = pd.MultiIndex.from_tuples([(pd.Timestamp(day), symbol) for symbol in ("000001.SZ", "000002.SZ")],
                                     names=["datetime", "instrument"])
    value = 0.0 if unexpected_quote else float("nan")
    source = pd.DataFrame({"l2_code_id": [0, 1], "sw2_pct_change": [value, 1.0],
                           "sw2_vol": [value, 2.0], "sw2_amount": [value, 3.0],
                           "sw2_mf_net_amt": [100.0, 200.0]}, index=index)
    path = tmp_path / "sector.h5"
    source.to_hdf(path, "data", format="table", data_columns=["datetime", "instrument"])
    before = path.read_bytes()
    arguments = dict(sector_h5=path, profile=SimpleNamespace(start_date=day), enricher=SimpleNamespace(),
        code_map=SimpleNamespace(id_to_code={0: "801019.SI", 1: "801011.SI"}),
        quote=SimpleNamespace(entries={"801019.SI": (), "801011.SI": ((day, day),)}),
        calendar=(day,), pit_rows=tuple((symbol, day, day) for symbol in ("000001.SZ", "000002.SZ")),
        start=day, cutoff=day, bound=1, checkpoint=lambda: None, market_start=day,
        source_start_row=0, source_month_rows=2)
    if unexpected_quote:
        with pytest.raises(ComponentPreparationError, match="stopped sector"):
            summarize_sector_context(**arguments)
    else:
        member, market, counts = summarize_sector_context(**arguments)
        assert member.instrument.tolist() == ["000001.SZ", "000002.SZ"]
        assert market.sw_daily_total_vol.tolist() == [2.0] and counts["quote_gap_count"] == 0
    assert path.read_bytes() == before


def test_index_pool_sidecars_intersect_membership_with_frozen_pit() -> None:
    calendar = tuple(date(2024, 7, day) for day in range(1, 6))
    pit = _pit_intervals(_snapshot(), calendar)
    rows = []
    definitions = {
        "csi300": ("000300.SH", "CSI"),
        "csi500": ("000905.SH", "CSI"),
        "csi1000": ("000852.SH", "CSI"),
        "star50": ("000688.SH", "SSE"),
        "star100": ("000698.SH", "SSE"),
    }
    for pool_id, (index_code, provider) in definitions.items():
        rows.append(
            {
                "pool_id": pool_id,
                "index_code": index_code,
                "ts_code": "000001.SZ",
                "effective_from": "2024-06-01",
                "effective_to_exclusive": "2024-07-04",
                "source_provider": provider,
                "source_reference": "fixture",
                "updated_at": "2026-09-22T00:00:00+08:00",
            }
        )

    result = _index_pool_intervals(
        membership_rows=rows,
        pit_rows=pit,
        calendar=calendar,
        cutoff=date(2024, 7, 5),
    )

    assert result["csi300"] == (
        ("000001.SZ", date(2024, 7, 1), date(2024, 7, 3)),
    )
    assert set(result) == set(definitions)


def test_sector_membership_fails_closed_on_unknown_active_stock_date() -> None:
    calendar = (date(2024, 7, 1), date(2024, 7, 2))
    enricher = FrozenSectorEnricher.build(
        [{"index_code": "801011.SI", "level": "L2"}],
        [],
    )

    with pytest.raises(MonthlySharedComponentsError, match="cannot resolve"):
        _build_sector_membership(
            enricher=enricher,
            pit_rows=(("000001.SZ", calendar[0], calendar[-1]),),
            calendar=calendar,
            start=calendar[0],
            end=calendar[-1],
        )


def test_sector_membership_compresses_causal_code_transitions() -> None:
    calendar = tuple(date(2024, 7, day) for day in range(1, 6))
    enricher = FrozenSectorEnricher.build(
        [
            {"index_code": "801011.SI", "level": "L2"},
            {"index_code": "801012.SI", "level": "L2"},
        ],
        [
            {
                "ts_code": "000001.SZ",
                "in_date": "2024-07-01",
                "out_date": "2024-07-02",
                "l2_code": "801011.SI",
            },
            {
                "ts_code": "000001.SZ",
                "in_date": "2024-07-03",
                "out_date": None,
                "l2_code": "801012.SI",
            },
        ],
    )

    frame, resolved, frozen_days, gap_fill_days = _build_sector_membership(
        enricher=enricher,
        pit_rows=(("000001.SZ", calendar[0], calendar[-1]),),
        calendar=calendar,
        start=calendar[0],
        end=calendar[-1],
    )

    assert resolved == 5
    assert frozen_days == 0
    assert gap_fill_days == 5
    assert frame.to_dict("records") == [
        {
            "instrument": "000001.SZ",
            "start_date": date(2024, 7, 1),
            "end_date": date(2024, 7, 2),
            "l2_code_id": 0,
        },
        {
            "instrument": "000001.SZ",
            "start_date": date(2024, 7, 3),
            "end_date": date(2024, 7, 5),
            "l2_code_id": 1,
        },
    ]


@pytest.mark.parametrize("current_id", [0, 131, 132, 133])
def test_history_membership_resolves_sparse_current_ids_without_densifying(current_id):
    from backend.services.dataset_release.monthly_industry_history import IndustryHistoryProjection

    codes = [f"801{index:03d}.SI" for index in range(131)]
    ids = {**dict(zip(codes, range(131))), codes[0]: current_id}
    current_map = build_release_sw_l2_code_map_payload(
        code_to_id=ids, member_backed_codes=tuple(ids),
        authority_id="fixture", authority_sha256="a" * 64,
    )
    history = IndustryHistoryProjection.build(
        [{"canonical_symbol": "000001.SZ", "taxonomy_version": version,
          "published_l2_code": code, "effective_from": start, "effective_to": end,
          "known_from": None, "knowledge_time_quality": "FIRST_PUBLICATION_UNVERIFIED",
          "source_sha256": "a" * 64, "source_row_sha256": "b" * 64}
         for version, code, start, end in (
             ("SW2014", "801999.SI", "2018-08-01", "2021-07-29"),
             ("SW2021", codes[0], "2024-07-01", "2024-07-03"),
         )], current_map=current_map, authority_sha256="a" * 64,
    )
    before = history.sha256
    source_enricher = FrozenSectorEnricher.build(
        [{"index_code": code, "level": "L2"} for code in codes],
        [{"ts_code": "000001.SZ", "in_date": "2024-07-01", "out_date": None, "l2_code": codes[1]}],
    )
    enricher = FrozenSectorEnricher(ids, source_enricher.memberships)
    args = dict(history=history, enricher=enricher)
    days = (date(2024, 7, 1), date(2024, 7, 2), date(2024, 7, 3))
    frame, count, _, _ = _build_historical_sector_membership(
        **args, pit_rows=[("000001.SZ", days[0], days[-1])], calendar=days, start=days[0], end=days[-1],
    )
    assert count == 3 and frame["l2_code_id"].tolist() == [current_id]
    assert history.sha256 == before and dict(enricher.code_map) == ids
    tail = date(2024, 7, 4)
    tail_frame, _, _, _ = _build_historical_sector_membership(
        **args, pit_rows=[("000001.SZ", tail, tail)], calendar=[tail], start=tail, end=tail,
    )
    assert tail_frame["l2_code_id"].tolist() == [ids[codes[1]]]
    old = date(2018, 8, 1)
    with pytest.raises(MonthlySharedComponentsError, match="outside.*code map"):
        _build_historical_sector_membership(
            **args, pit_rows=[("000001.SZ", old, old)], calendar=[old], start=old, end=old,
        )
    with pytest.raises(MonthlySharedComponentsError, match="cannot resolve"):
        _build_historical_sector_membership(
            **args, pit_rows=[("000002.SZ", days[0], days[-1])], calendar=days, start=days[0], end=days[-1],
        )


def test_shared_builder_seals_all_sidecars_from_one_frozen_source(
    tmp_path: Path, monkeypatch
) -> None:
    cutoff = date(2024, 7, 5)
    staging = tmp_path / "release" / ".staging" / "candidate"
    calendar_path = staging / "daily_bin/qlib/calendars/day.txt"
    instruments_path = staging / "daily_bin/qlib/instruments/all.txt"
    calendar_path.parent.mkdir(parents=True)
    instruments_path.parent.mkdir(parents=True)
    calendar_path.write_text(
        "2024-07-01\n2024-07-02\n2024-07-03\n2024-07-04\n2024-07-05\n",
        encoding="utf-8",
    )
    instruments_path.write_text(
        "SZ000001\t2024-07-01\t2024-07-05\n", encoding="utf-8"
    )
    (calendar_path.parent.parent / "features" / "sz000001").mkdir(parents=True)
    (calendar_path.parent.parent / "features" / "sz000001" / "close.day.bin").write_bytes(
        b"daily"
    )
    (instruments_path.parent / "index.txt").write_text(
        "".join(
            f"{item.daily_code}\t{item.required_from.isoformat()}\t{cutoff.isoformat()}\n"
            for item in DOMESTIC_INDEX_DEFINITIONS
        ),
        encoding="utf-8",
    )
    minute_root = staging / "minute_bin/qlib"
    (minute_root / "calendars").mkdir(parents=True)
    (minute_root / "instruments").mkdir()
    (minute_root / "features" / "sz000001").mkdir(parents=True)
    (minute_root / "calendars" / "1min.txt").write_text(
        "2024-07-01\n2024-07-02\n2024-07-03\n2024-07-04\n2024-07-05\n",
        encoding="utf-8",
    )
    (minute_root / "instruments" / "all.txt").write_text(
        "SZ000001\t2024-07-01\t2024-07-05\n", encoding="utf-8"
    )
    (minute_root / "features" / "sz000001" / "close.1min.bin").write_bytes(
        b"minute"
    )
    factor_root = staging / "factor_bundle"
    factor_root.mkdir(parents=True)
    index = pd.MultiIndex.from_product(
        [pd.to_datetime([f"2024-07-0{day}" for day in range(1, 6)]), ["000001.SZ"]],
        names=["datetime", "instrument"],
    )
    pd.DataFrame(
        {
            "l2_code_id": [0] * 5,
            "sw2_pct_change": [0.1] * 5,
            "sw2_vol": [100.0] * 5,
            "sw2_amount": [1000.0] * 5,
            "sw2_mf_net_amt": [10.0] * 5,
            "sw2_mf_buy_elg_amt": [20.0] * 5,
            "sw2_mf_sell_elg_amt": [30.0] * 5,
        },
        index=index,
    ).to_hdf(factor_root / "sector_data.h5", key="data", format="table")
    for dataset in FACTOR_H5_DATASETS:
        path = factor_root / f"{dataset}.h5"
        if not path.exists():
            path.write_bytes(dataset.encode("ascii"))
    (factor_root / "static_factors.parquet").write_bytes(b"static")
    (factor_root / "security_source_identity.json").write_bytes(
        DEFAULT_MANIFEST_PATH.read_bytes()
    )
    (factor_root / "moneyflow_alias_coverage_v1.json").write_text(
        '{"schema_version":"qe_moneyflow_alias_coverage_receipt_v1","status":"PASS"}\n',
        encoding="utf-8",
    )
    index_root = staging / "index_context"
    index_root.mkdir()
    (index_root / "index_daily.h5").write_bytes(b"index")

    snapshot = _snapshot()
    frozen = SimpleNamespace(
        source_content_root="a" * 64,
        artifact_ready_content_root="b" * 64,
        artifact_ready_contract_ref=SimpleNamespace(),
        pit_snapshot=snapshot,
        pit_snapshot_digest=snapshot.spans_sha256,
    )
    monkeypatch.setattr(
        "backend.services.dataset_release.monthly_shared_components.load_source_stage_receipt",
        lambda *_args, **_kwargs: frozen,
    )
    codes = [f"801{index:03d}.SI" for index in range(131)]
    source = {
        "index_membership_pit": [
            {
                "pool_id": pool_id,
                "index_code": index_code,
                "ts_code": "000001.SZ",
                "effective_from": "2024-07-01",
                "effective_to_exclusive": None,
                "source_provider": provider,
                "source_reference": "fixture",
                "updated_at": "2026-09-22T00:00:00+08:00",
            }
            for pool_id, index_code, provider in (
                ("csi300", "000300.SH", "CSI"),
                ("csi500", "000905.SH", "CSI"),
                ("csi1000", "000852.SH", "CSI"),
                ("star50", "000688.SH", "SSE"),
                ("star100", "000698.SH", "SSE"),
            )
        ],
        "suspend_d": [],
        "sw_index_classify": [
            {"index_code": code, "level": "L2"} for code in codes
        ],
        "sw_index_member": [
            {
                "ts_code": "000001.SZ",
                "in_date": "2024-07-01",
                "out_date": None,
                "l2_code": codes[0],
            }
        ],
    }
    monkeypatch.setattr(
        "backend.services.dataset_release.monthly_shared_components._source_rows",
        lambda _cas, _frozen, dataset: tuple(source[dataset]),
    )

    def quote_payload(*, code_map, required_start, cutoff, **_kwargs):  # type: ignore[no-untyped-def]
        entries = [
            {
                "canonical_l2_code": code,
                "availability_spans": [
                    {
                        "start_date": required_start.isoformat(),
                        "end_date": cutoff.isoformat(),
                    }
                ],
            }
            for code in sorted(code_map.code_to_id)
        ]
        authority = dict(code_map.mapping_authority)
        return {
            "schema_version": SECTOR_QUOTE_AVAILABILITY_SCHEMA,
            "mapping_authority": authority,
            "entries": entries,
            "quote_availability_digest": digest_named_fields(
                SECTOR_QUOTE_AVAILABILITY_SCHEMA,
                {"mapping_authority": authority, "entries": entries},
            ),
        }

    monkeypatch.setattr(
        "backend.services.dataset_release.monthly_shared_components.build_quote_availability_payload",
        quote_payload,
    )
    control = ControlStore.initialize(tmp_path / "control")
    cas = CASStore(control.root)
    source_ref = cas.put_json({"source": "fixture"})
    frozen.source_manifest_ref = source_ref
    bundle = tmp_path / "bundle.json"
    bundle.write_text("{}\n", encoding="utf-8")
    compiled = CompiledMonthlyBuild(
        source_bundle_path=bundle,
        source_bundle_sha256=hashlib.sha256(bundle.read_bytes()).hexdigest(),
        source_stage_receipt_ref=source_ref,
        monthly_actions={},
        physical_plan={},
    )
    context = ProducerContext(
        stage="BUILD",
        operation_id="dmr_" + "1" * 32,
        attempt=1,
        request={},
        plan={
            "target_cutoff": cutoff.isoformat(),
            "release_id": "qe_hmm_full_v2_20240705",
        },
        prior_receipts={},
    )
    profile = SimpleNamespace(
        profile="fixture",
        start_date=date(2024, 7, 1),
        resource_policy=SimpleNamespace(validation_read_chunk_rows=2),
        universe_key="aistock_equity_pit_canonical_v2",
    )

    monkeypatch.setattr(
        "backend.services.dataset_release.monthly_shared_components._read_sector_frame",
        lambda *_args: pytest.fail("whole-history stock-sector DataFrame must not be used"),
    )
    result = FrozenMonthlySharedComponentBuilder(
        profile=profile,  # type: ignore[arg-type]
        cas=cas,
        sector_membership_start=date(2024, 7, 1),
    ).execute(
        context=context,
        staging_root=staging,
        compiled=compiled,
        validation_result={
            "validation_ref": source_ref.as_dict(),
            "component_artifact_manifest_ref": source_ref.as_dict(),
        },
    )

    assert result.source_contract["database_fallback"] is False
    assert result.source_contract["provider_fallback_after_source_seal"] is False
    assert result.st_pit_manifest["cutoff_trade_date"] == cutoff.isoformat()
    assert set(result.st_pit_manifest["index_membership_sidecars"]) == {
        "stock_universe",
        "csi300",
        "csi500",
        "csi1000",
        "star50",
        "star100",
    }
    assert all(path.is_file() for path in result.required_files)
    import json

    sector_receipt = json.loads((staging / "components/sector_context_candidate_v1/component_receipt.json").read_bytes())
    facts = sector_receipt["sector_quote_facts"]
    facts_path = staging / "components/sector_context_candidate_v1" / facts["path"]
    assert facts_path in result.required_files
    assert facts["source_sha256"] == sector_receipt["sector_data"]["sha256"]
    assert facts["mapping_authority"] == sector_receipt["sector_code_map"]["authority"]
    assert facts["classification_table_preserved"] is True
    assert facts["sha256"] == hashlib.sha256(facts_path.read_bytes()).hexdigest()
    assert len(pd.read_hdf(facts_path, "data")) == 5
    assert (
        staging
        / "components/sector_context_candidate_v1/sector_membership_spans.parquet"
    ).is_file()

    # Builder-integration boundary: use independently copied, actually hashed
    # fixture outputs. Strict full-SOURCE lookup/receipt rejection/recovery is
    # tested separately with the real typed reader, not faked by this lookup.
    from backend.services.dataset_release.monthly_preparation_executor import VerifiedPreparationCheckpoint
    from backend.services.dataset_release.monthly_component_preparation import _file_ref
    from backend.services.dataset_release import monthly_preparation_shared as private

    catalog = staging.parent.parent
    profile.candidate_root = catalog
    definitions = {
        "stock_pools": {path.name: path for path in (staging / "stock_pools").glob("*.txt")
                        if path.name != "benchmark.txt"},
        "benchmark": {"benchmark.txt": staging / "stock_pools/benchmark.txt"},
        "suspend": {f"components/suspend_d_daily_candidate_v2/{name}":
                    staging / f"components/suspend_d_daily_candidate_v2/{name}"
                    for name in ("suspend_d.parquet", "meta.json")},
        "sector_context": {name: staging / f"components/sector_context_candidate_v1/{name}"
                           for name in ("market_context.parquet", "sector_membership_spans.parquet")},
    }
    proofs = {}
    for domain, files in definitions.items():
        prior = catalog / ".staging" / "unit-prepared-fixture" / domain
        for relative, original in files.items():
            target = prior / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(original, target)
        proofs[domain] = VerifiedPreparationCheckpoint(
            {"component_root": prior.relative_to(catalog).as_posix()},
            {"output_refs": [_file_ref(prior, relative) for relative in files]},
        )
    monkeypatch.setattr(private, "recover_prepared_shared_components", lambda **_kwargs: proofs)
    successor = catalog / ".staging" / "adoption-fixture"
    successor.mkdir()
    for name in ("daily_bin", "minute_bin", "factor_bundle", "index_context"):
        if (staging / name).is_dir():
            shutil.copytree(staging / name, successor / name)
    adopted = FrozenMonthlySharedComponentBuilder(profile, cas, date(2024, 7, 1)).execute(
        context=context, staging_root=successor, compiled=compiled,
        validation_result={"validation_ref": source_ref.as_dict(),
                           "component_artifact_manifest_ref": source_ref.as_dict()},
    )
    assert all(path.is_file() for path in adopted.required_files)
    for domain, files in definitions.items():
        for relative, original in files.items():
            target = (successor / "stock_pools" / relative if domain in {"stock_pools", "benchmark"}
                      else successor / relative if domain == "suspend"
                      else successor / "components/sector_context_candidate_v1" / relative)
            assert target.read_bytes() == original.read_bytes()
            assert target.stat().st_ino != (catalog / proofs[domain].record["component_root"] / relative).stat().st_ino
    assert not list(successor.rglob("prepared-component.json"))


METRICS = ("sw2_pct_change", "sw2_vol", "sw2_amount", "sw2_mf_net_amt",
           "sw2_mf_buy_elg_amt", "sw2_mf_sell_elg_amt")


def _map():
    payload = build_release_sw_l2_code_map_payload(
        code_to_id={f"801{n:03d}.SI": n for n in range(131)},
        member_backed_codes=tuple(f"801{n:03d}.SI" for n in range(131)),
        authority_id="frozen-test-source", authority_sha256="a" * 64,
    )
    return payload, validate_release_sw_l2_code_map(payload)


def _pin(path):
    stat = path.stat()
    return {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "size": stat.st_size,
            "signature": [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]}


def _source(path, rows):
    frame = pd.DataFrame(rows, columns=("datetime", "instrument", "l2_code_id", *METRICS))
    frame["datetime"] = pd.to_datetime(frame["datetime"])
    frame = frame.set_index(["datetime", "instrument"])
    frame.to_hdf(path, key="data", format="table", data_columns=["datetime", "instrument"])
    return frame


def _build(source, target, **kwargs):
    return build_sector_quote_facts(
        source_path=source, target_path=target, source_pin=_pin(source),
        code_map=_map()[1], cutoff=date(2026, 9, 30), chunk_rows=1, **kwargs,
    )


def _quote_stage_control(tmp_path, monkeypatch):
    from backend.services.dataset_release import monthly_sector_quote_facts
    from backend.tests.dataset_release.test_monthly_unified_v2 import Pipeline, _request, _service

    release_root = tmp_path / "release"
    release_root.mkdir()
    service = _service(release_root, Pipeline())
    operation = service.submit(_request())["operation_id"]
    service.store.update_state(operation, attempt=1, current_stage="BUILD", status="BUILDING")
    clock = [0.0]
    monkeypatch.setattr(monthly_sector_quote_facts.time, "monotonic", lambda: clock[0])
    checkpoint, progress = service._stage_control(operation, attempt=1, stage="BUILD")

    def slow_chunk():
        clock[0] += 16
        checkpoint()

    return slow_chunk, progress, lambda: service.status(operation)


def test_bootstrap_separates_real_classification_from_shared_quote_facts(tmp_path, monkeypatch):
    from backend.services.dataset_release.monthly_unified import MonthlyReleaseError

    source = tmp_path / "sector_data.h5"
    nan = float("nan")
    _source(source, [
        ["2021-06-02", "000001.SZ", 156, nan, nan, nan, nan, nan, nan],
        ["2021-07-30", "000001.SZ", 0, 1., 2., 3., 4., 5., 6.],
        ["2021-07-30", "000002.SZ", 0, 1., 2., 3., 4., 5., 6.],
        ["2026-09-01", "000001.SZ", 1, nan, nan, nan, 7., 8., 9.],
        ["2026-09-01", "000002.SZ", 2, nan, nan, nan, nan, nan, nan],
    ])
    before = _pin(source)
    target = tmp_path / "sector_quote_facts.h5"
    checkpoint, progress, state = _quote_stage_control(tmp_path, monkeypatch)
    receipt = _build(source, target, checkpoint=checkpoint, progress=progress)
    actual = pd.read_hdf(target, "data")
    assert actual.l2_code_id.tolist() == [0, 1]
    assert actual.index.get_level_values("instrument").tolist() == ["801000.SI", "801001.SI"]
    assert actual.iloc[1][list(METRICS[:3])].isna().all()
    assert actual.iloc[1][list(METRICS[3:])].tolist() == [7., 8., 9.]
    assert _pin(source) == before
    assert receipt["schema_version"] == QUOTE_FACTS_SCHEMA
    assert receipt["classification_only_rows"] == 1
    assert receipt["row_count"] == 2
    assert receipt["source_sha256"] == before["sha256"]
    assert receipt["sha256"] == _pin(target)["sha256"]
    assert receipt["mapping_authority"] == dict(_map()[1].mapping_authority)
    assert receipt["historical_business_audit_performed"] is False
    observation = state()["stage_progress"]
    assert observation["phase"] == "BUILD_SHARED_SECTOR_QUOTE_FACTS"
    assert observation["dataset"] == "sector_quote_facts"
    assert observation["physical_rows_read"] == receipt["source_rows_read"] == 4
    assert state()["status"] == "BUILDING"
    assert not any(state()["checkpoints"].values())
    with pytest.raises(MonthlyReleaseError, match="stage progress fields differ"):
        progress({"source_rows_read": 4})
    with pytest.raises(SectorQuoteFactsError, match="exists"):
        _build(source, target)


@pytest.mark.parametrize("change,message", [(99., "contradict"), (float("inf"), "finite")])
def test_cross_chunk_conflicting_or_infinite_fact_never_succeeds(tmp_path, change, message):
    source = tmp_path / "sector.h5"
    _source(source, [["2026-09-01", "000001.SZ", 0, 1., 2., 3., 4., 5., 6.],
                     ["2026-09-01", "000002.SZ", 0, change, 2., 3., 4., 5., 6.]])
    with pytest.raises(SectorQuoteFactsError, match=message):
        _build(source, tmp_path / "quotes.h5")


def test_unknown_id_with_real_values_is_not_silently_filtered(tmp_path):
    source = tmp_path / "sector.h5"
    _source(source, [["2026-09-01", "000001.SZ", 156, 1., 2., 3., 4., 5., 6.]])
    with pytest.raises(SectorQuoteFactsError, match="unknown"):
        _build(source, tmp_path / "quotes.h5")


def test_following_month_inherits_small_pinned_facts_and_reads_only_delta(tmp_path, monkeypatch):
    prior = tmp_path / "august"
    (prior / Path(QUOTE_FACTS_PATH).parent).mkdir(parents=True)
    old_source = tmp_path / "old.h5"
    _source(old_source, [["2026-08-31", "000001.SZ", 0, 1., 2., 3., 4., 5., 6.]])
    old_facts = prior / QUOTE_FACTS_PATH
    _build(old_source, old_facts)
    map_path = old_facts.parent / "sector_code_map.json"
    map_path.write_text(json.dumps(_map()[0]), encoding="utf-8")
    components = {"sector_quote_facts": {"path": QUOTE_FACTS_PATH, **_pin(old_facts)},
                  "sector_code_map": {"path": map_path.relative_to(prior).as_posix(), **_pin(map_path)}}
    prefix = SimpleNamespace(root=prior, cutoff=date(2026, 8, 31),
                             manifest={"components": {pin["path"].replace("/", "__"): pin for pin in components.values()}},
                             manifest_sha256="b" * 64)
    source = tmp_path / "new.h5"
    _source(source, [["2026-08-31", "000001.SZ", 999, float("inf"), 2., 3., 4., 5., 6.],
                     ["2026-09-01", "000001.SZ", 0, 7., 8., 9., 10., 11., 12.]])
    original = pd.HDFStore.select
    selected = []

    def bounded(store, key, **kwargs):
        if Path(store.filename) == source:
            assert kwargs["start"] == 1 and kwargs["stop"] == 2
            selected.append(kwargs)
        return original(store, key, **kwargs)

    monkeypatch.setattr(pd.HDFStore, "select", bounded)
    target = tmp_path / "new_quotes.h5"
    checkpoint, progress, state = _quote_stage_control(tmp_path, monkeypatch)
    receipt = _build(source, target, prefix=prefix, month_range={"start_row": 1, "row_count": 1},
                     checkpoint=checkpoint, progress=progress)
    actual = pd.read_hdf(target, "data")
    assert actual.sw2_pct_change.tolist() == [1., 7.]
    assert selected and receipt["validation_scope"] == "month_delta"
    assert receipt["source_rows_read"] == 1
    assert receipt["inherited_row_count"] == 1
    assert state()["stage_progress"]["dataset"] == "sector_quote_facts"
    assert state()["stage_progress"]["physical_rows_read"] == 1
    assert receipt["predecessor_manifest_sha256"] == prefix.manifest_sha256
    assert _pin(old_facts)["sha256"] == components["sector_quote_facts"]["sha256"]
    old_facts.write_bytes(b"drift")
    with pytest.raises(SectorQuoteFactsError, match="pin"):
        _build(source, tmp_path / "drifted.h5", prefix=prefix,
               month_range={"start_row": 1, "row_count": 1})


def test_source_signature_drift_is_rejected_before_projection(tmp_path):
    source = tmp_path / "source.h5"
    _source(source, [["2026-09-01", "000001.SZ", 0, 1., 2., 3., 4., 5., 6.]])
    pin = _pin(source)
    pin["signature"][-1] -= 1
    with pytest.raises(SectorQuoteFactsError, match="source pin"):
        build_sector_quote_facts(source_path=source, target_path=tmp_path / "out.h5",
            source_pin=pin, code_map=_map()[1], cutoff=date(2026, 9, 30), chunk_rows=1)


def test_shared_projection_works_with_unchanged_formal_file_only_reader(tmp_path):
    from backend.tests.hmm_data_source.test_precompute_hmm_coefficients import _write_frozen_input_fixture
    from scripts.precompute_hmm_coefficients import load_frozen_coefficient_inputs

    bundle = _write_frozen_input_fixture(tmp_path, sector_id=0, code_map_entries=_map()[0]["entries"])
    root = Path(bundle["dataset_root"])
    source = root / "sector_data.h5"
    old = pd.read_hdf(source, "data")
    classification = old.iloc[:1].copy()
    classification.index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp("2021-06-02"), "000001.SZ")], names=old.index.names)
    classification["l2_code_id"] = 156
    classification[list(METRICS)] = float("nan")
    pd.concat([classification, old]).to_hdf(source, "data", mode="w", format="table", data_columns=True)
    before = _pin(source)
    bundle["files"]["sector_data_h5"]["sha256"] = before["sha256"]
    with pytest.raises(ValueError, match="unmapped l2_code_id"):
        load_frozen_coefficient_inputs(bundle, history_start=date(2021, 6, 2),
            test_start=date(2026, 6, 1), backtest_end=date(2026, 6, 3))
    output = root / "sector_quote_facts.h5"
    code_map = validate_release_sw_l2_code_map(json.loads((root / "sector_code_map.json").read_bytes()), require_member_backed=False)
    receipt = build_sector_quote_facts(source_path=source, target_path=output, source_pin=before,
        code_map=code_map, cutoff=date(2026, 6, 3), chunk_rows=2)
    bundle["files"]["sector_data_h5"] = {"relative_path": output.name, "sha256": receipt["sha256"]}
    result = load_frozen_coefficient_inputs(bundle, history_start=date(2021, 6, 2),
        test_start=date(2026, 6, 1), backtest_end=date(2026, 6, 3))
    assert len(result["sector_data"]["801000.SI"]) == 3
    assert result["stock_sector_maps_by_date"]["2026-06-01"] == {"000001.SZ": "801000.SI"}
    assert _pin(source) == before


def test_quote_projection_preserves_cancellation_and_observes_source_mutation(tmp_path):
    import os

    source = tmp_path / "source.h5"
    _source(source, [["2026-09-01", "000001.SZ", 0, 1., 2., 3., 4., 5., 6.]])

    def changed():
        current = source.stat()
        os.utime(source, ns=(current.st_atime_ns, current.st_mtime_ns + 1_000_000_000))

    with pytest.raises(SectorQuoteFactsError, match="source changed"):
        _build(source, tmp_path / "mutation.h5", checkpoint=changed)
    assert not (tmp_path / "mutation.h5").exists()

    def cancelled():
        raise InterruptedError("operation cancelled")

    with pytest.raises(InterruptedError, match="cancelled"):
        _build(source, tmp_path / "cancel.h5", checkpoint=cancelled)
    assert not (tmp_path / "cancel.h5").exists()
