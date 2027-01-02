from __future__ import annotations

from datetime import date
from dataclasses import replace
import errno
import hashlib
import importlib
import json
import os
from pathlib import Path
from struct import pack
from typing import Any, Mapping
from types import SimpleNamespace

import numpy as np
import pytest

from backend.services.dataset_release import monthly_unified as monthly_subject
from backend.services.dataset_release.canonical import canonical_json_bytes, digest_named_fields
from backend.services.dataset_release.monthly_consumer_layout import CONSUMER_LAYOUT_RECEIPT_SCHEMA
from backend.services.dataset_release.monthly_local_validation import _content_summary
from backend.services.dataset_release.monthly_minute_fact_adoption import (
    LAYOUT, LAYOUTS, PREFIX, PROOF, READBACK, REPORT, SCHEMA,
    validate_minute_fact_adoption, validate_minute_fact_files,
)

from backend.services.dataset_release.monthly_unified import (
    AUTHORIZATION_SCHEMA,
    CONSUMER_READBACK_SCHEMA,
    RELEASE_CLOSURE_SCHEMA,
    ActionAuthorizationStore,
    ActiveProfileSnapshot,
    MonthlyReleaseError,
    MonthlyOperationStore,
    MonthlyReleaseAuthorizationError,
    MonthlyReleaseConflict,
    MonthlyReleaseRequest,
    MonthlyReleaseRequestInvalid,
    MonthlyReleaseService,
    MonthlyReleaseSourceBlocked,
    REQUIRED_CONSUMERS,
    REQUIRED_NODES,
    SOURCE_GATES,
    STAGES,
    TELEMETRY_COUNT_FIELDS,
    build_stage_receipt,
)
from backend.services.dataset_release.monthly_worker import MonthlyReleaseWorker
from backend.services.dataset_release.monthly_ready_correction import seed_completed_exports
from backend.services.dataset_release.monthly_build_resume import MonthlyBuildResume, retained_staging_root
from backend.tests.dataset_release.test_monthly_mature_build_runner import _cas, _native_month_fixture, _Finalizer
from backend.services.canonical_equity_pit import (
    CANONICAL_PIT_AUTHORITY_ID, CANONICAL_PIT_UNIVERSE_KEY, CANONICAL_PIT_RULE_VERSION,
    PitAuthorityStatus, PitConsumerBinding, canonical_rule_parameters_digest,
)


HEX = "a" * 64


def _pit_pins() -> dict[str, Any]:
    return {name: {"universe_key": CANONICAL_PIT_UNIVERSE_KEY,
                   "rule_version": CANONICAL_PIT_RULE_VERSION}
            for name in ("day_pins", "minute_pins")}


def _runtime_pit(**overrides) -> PitConsumerBinding:
    values = dict(authority_id=CANONICAL_PIT_AUTHORITY_ID,
                  authority_status=PitAuthorityStatus.ACTIVE_CANONICAL,
                  universe_key=CANONICAL_PIT_UNIVERSE_KEY, rule_version=CANONICAL_PIT_RULE_VERSION,
                  rule_parameters_digest=canonical_rule_parameters_digest(),
                  activation_generation=1, activation_envelope_digest="a" * 64,
                  expected_source_commit="source-commit", state_source_digest="b" * 64,
                  coverage_start=date(2018, 8, 1), coverage_end=date(2026, 9, 30))
    values.update(overrides)
    return PitConsumerBinding(**values)


def _canonical(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json_bytes(value) + b"\n")


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _active(path: Path, *, cutoff: str = "2026-08-31") -> None:
    baseline = path.parent / "baseline"
    baseline.mkdir(exist_ok=True)
    manifest = baseline / "qe_dataset_manifest.json"
    _canonical(manifest, {"dataset_manifest_sha256": HEX})
    _canonical(
        path,
        {
            "schema_version": "aistock_active_dataset_profile_v3",
            "generation": "20260920-v14-unified",
            "release_id": "qe_hmm_full_v2_20260831",
            "cutoff": cutoff,
            "controller_paths": {"candidate_root": str(baseline)},
            "components": {
                **_pit_pins(),
                "dataset_manifest_sha256": HEX,
                "dataset_manifest_file_sha256": _sha(manifest),
            },
        },
    )


def test_active_profile_rejects_linked_candidate_ancestor(tmp_path: Path) -> None:
    real_parent = tmp_path / "real"
    real_parent.mkdir()
    active = real_parent / "active.json"
    _active(active)
    linked_parent = tmp_path / "linked"
    try:
        linked_parent.symlink_to(real_parent, target_is_directory=True)
    except OSError:
        pytest.skip("filesystem does not allow directory symlinks")
    with pytest.raises(MonthlyReleaseError, match="link or junction"):
        ActiveProfileSnapshot.read(linked_parent / "active.json")


def test_active_profile_checks_every_existing_path_segment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    active = tmp_path / "plain" / "active.json"
    active.parent.mkdir()
    _active(active)
    blocked = active.parent
    original = monthly_subject._is_link_or_junction
    monkeypatch.setattr(
        monthly_subject,
        "_is_link_or_junction",
        lambda path: path == blocked or original(path),
    )
    with pytest.raises(MonthlyReleaseError, match="link or junction"):
        ActiveProfileSnapshot.read(active)


class Pipeline:
    def __init__(
        self,
        *,
        manifest: str = "b" * 64,
        fail_once_at: str | None = None,
        corrupt_profile_at_close: bool = False,
    ) -> None:
        self.manifest = manifest
        self.fail_once_at = fail_once_at
        self.corrupt_profile_at_close = corrupt_profile_at_close
        self.calls: list[str] = []

    def run_stage(
        self,
        *,
        stage: str,
        operation_id: str,
        attempt: int,
        request: Mapping[str, Any],
        plan: Mapping[str, Any],
        prior_receipts: Mapping[str, Mapping[str, Any]],
    ) -> Mapping[str, Any]:
        del request, prior_receipts
        self.calls.append(stage)
        if stage == self.fail_once_at:
            self.fail_once_at = None
            raise RuntimeError("planned interruption")
        if stage == "BUILD":
            from backend.services.dataset_release.monthly_incremental import policy_fields
            body = {}
            if plan.get("candidate_only"):
                body = {**policy_fields(plan), "release_id": plan["release_id"], "cutoff_trade_date": plan["target_cutoff"]}
                self.manifest = hashlib.sha256(canonical_json_bytes(body)).hexdigest()
            _canonical(Path(str(plan["candidate_root"])) / "qe_dataset_manifest.json",
                       {**body, "dataset_manifest_sha256": self.manifest})
            _canonical(
                Path(str(plan["profile_candidate"])),
                {
                    "schema_version": "aistock_active_dataset_profile_v4",
                    "generation": plan["generation"],
                    "release_id": plan["release_id"],
                    "cutoff": plan["target_cutoff"],
                    "components": {
                        **_pit_pins(),
                        "dataset_manifest_sha256": self.manifest,
                        "release_closure_sha256": HEX,
                        "derived_asset_registry_sha256": HEX,
                    },
                },
            )
        ref = {"id": f"receipts/{stage.lower()}.json", "sha256": HEX, "size": 1}
        output_refs = [ref]
        scope: dict[str, Any] = {"dataset_manifest_sha256": self.manifest}
        if stage == "SOURCE":
            scope = {
                "gates": list(SOURCE_GATES),
                "change_count": 1,
                "source_as_of": "2026-10-01T00:00:00+00:00",
                "snapshot_group_id": "pg-exported-snapshot-test",
                "consistent_input_set_complete": True,
                "snapshot_identity_refs": [ref],
                "repair_overlap_check_refs": [ref],
                "change_scope_refs": [ref],
                "source_gate_refs": [ref],
                "producer_contract_refs": [ref],
                "component_actions": {
                    "day": "INCREMENTAL",
                    "minute": "REUSE",
                    "factor": "REUSE",
                    "index": "REUSE",
                    "suspend": "REUSE",
                    "benchmark": "REUSE",
                    "stock_pools": "REUSE",
                    "sector_context": "REUSE",
                },
            }
        elif stage == "BUILD":
            scope["dataset_manifest_ref"] = ref
        elif stage == "DERIVE":
            scope.update(
                {
                    "derived_assets": [ref],
                    "derived_asset_registry_sha256": HEX,
                    "source_dataset_manifest_sha256": self.manifest,
                    "hmm_fit_count": 0,
                    "training_started": False,
                }
            )
        elif stage == "LOCAL_VALIDATE":
            closure = {
                "schema_version": RELEASE_CLOSURE_SCHEMA,
                "dataset_manifest_ref": ref,
                "derived_asset_refs": [ref],
                "consumer_contract_refs": [ref],
                "source_readiness_refs": [ref],
                "component_validation_refs": [ref],
                "lineage_ref": ref,
            }
            closure["canonical_sha256"] = hashlib.sha256(
                canonical_json_bytes(closure)
            ).hexdigest()
            scope.update(
                {
                    "pool_gap_counts": {
                        name: 0
                        for name in (
                            "stock_universe",
                            "csi300",
                            "csi500",
                            "csi1000",
                            "star50",
                            "star100",
                        )
                    },
                    "dataset_identity_complete": True,
                    "release_closure": closure,
                    "release_closure_ref": ref,
                }
            )
        elif stage == "DEPLOY":
            scope.update(
                {
                    "nodes": list(REQUIRED_NODES),
                    "node_manifest_sha256": {
                        node: self.manifest for node in REQUIRED_NODES
                    },
                    "node_registration_refs": {node: ref for node in REQUIRED_NODES},
                }
            )
        elif stage == "CONSUMER_VALIDATE":
            readback = {
                "schema_version": CONSUMER_READBACK_SCHEMA,
                "dataset_manifest_sha256": self.manifest,
            }
            scope.update(
                {
                    "consumers": list(REQUIRED_CONSUMERS),
                    "consumer_readbacks": {
                        name: {**readback, "consumer_id": name}
                        for name in REQUIRED_CONSUMERS
                    },
                    "consumer_readback_refs": {
                        name: ref for name in REQUIRED_CONSUMERS
                    },
                }
            )
            if self.corrupt_profile_at_close:
                Path(str(plan["profile_candidate"])).write_text("{}\n", encoding="utf-8")
        if stage == "LOCAL_VALIDATE" and plan.get("candidate_only"):
            from backend.services.dataset_release.monthly_incremental import policy_fields
            scope.update(policy_fields(plan))
        return build_stage_receipt(
            operation_id=operation_id,
            attempt_id=f"{operation_id}:{attempt}",
            stage=stage,
            producer_id=f"test.{stage.lower()}",
            producer_version="1",
            scope=scope,
            input_refs=[],
            output_refs=output_refs,
            counts={field: 0 for field in TELEMETRY_COUNT_FIELDS},
            started_at="2026-09-21T00:00:00+00:00",
            finished_at="2026-09-21T00:00:01+00:00",
        )


def _service(tmp_path: Path, pipeline: Pipeline) -> MonthlyReleaseService:
    active = tmp_path / "active.json"
    _active(active)
    store = MonthlyOperationStore((tmp_path / "state").absolute())
    return MonthlyReleaseService(
        store,
        active_profile=active,
        pipeline=pipeline,
        candidate_root_factory=lambda request: (
            tmp_path / f"candidate-{request.target_cutoff:%Y%m%d}"
        ).absolute(),
        profile_candidate_factory=lambda request: (
            tmp_path / f"profile-{request.target_cutoff:%Y%m%d}.json"
        ).absolute(),
        node_root_factory=lambda request: {
            "wsl2-5080": f"/data/{request.target_cutoff:%Y%m%d}",
            "rdagent-node1": f"/node/{request.target_cutoff:%Y%m%d}",
        },
        generation_factory=lambda request: f"{request.target_cutoff:%Y%m%d}-v2",
        revision_factory=lambda request: f"{request.target_cutoff:%Y%m%d}-unified",
        allowed_cutoff_resolver=lambda: date(2026, 9, 30),
        pit_authority_resolver=_runtime_pit,
    )


def _request(*, key: str = "monthly-202609") -> MonthlyReleaseRequest:
    return MonthlyReleaseRequest(
        target_cutoff=date(2026, 9, 30),
        product_profile="qe_hmm_full_v2",
        idempotency_key=key,
    )


def test_status_reads_checkpoint_presence_without_parsing_or_hashing(tmp_path, monkeypatch):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    state_before = service.store.read_state(operation)
    checkpoint = service.store.operation_root(operation) / "checkpoints" / "build.json"
    checkpoint.parent.mkdir(exist_ok=True)
    checkpoint.write_text("large receipt contents are not needed by status", encoding="utf-8")

    def forbidden(*args, **kwargs):
        pytest.fail("status must not load or hash checkpoint contents")

    monkeypatch.setattr(service.store, "read_checkpoint", forbidden)
    monkeypatch.setattr(monthly_subject, "_file_sha256", forbidden)
    result = service.status(operation)
    assert result == {
        **state_before,
        "checkpoints": {stage: stage == "BUILD" for stage in STAGES},
        "checkpoint_details_verified": False,
    }


def test_status_presence_does_not_accept_corrupt_checkpoint_for_resume(tmp_path):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    checkpoint = service.store.operation_root(operation) / "checkpoints" / "build.json"
    checkpoint.parent.mkdir(exist_ok=True)
    checkpoint.write_text("{}", encoding="utf-8")
    assert service.status(operation)["checkpoints"]["BUILD"] is True
    with pytest.raises(MonthlyReleaseError, match="checkpoint schema differs"):
        service.store.read_checkpoint(operation, "BUILD")


@pytest.mark.parametrize("non_regular", ["directory", "link"])
def test_status_rejects_non_regular_checkpoint_paths(tmp_path, monkeypatch, non_regular):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    checkpoint = service.store.operation_root(operation) / "checkpoints" / "build.json"
    checkpoint.parent.mkdir(exist_ok=True)
    if non_regular == "directory":
        checkpoint.mkdir()
    else:
        checkpoint.write_text("{}", encoding="utf-8")
        # Exercise the link/reparse guard without requiring Windows symlink privileges.
        original = monthly_subject._is_link_or_junction
        monkeypatch.setattr(
            monthly_subject, "_is_link_or_junction",
            lambda path: path == checkpoint or original(path),
        )
    with pytest.raises(MonthlyReleaseError, match="regular|link or junction"):
        service.status(operation)


@pytest.mark.parametrize(
    "planned,observed,ready",
    [
        ("2026-10-10T00:40:27.465665+00:00", "2026-10-10T08:40:27.465665+08:00", True),
        ("2026-10-10T00:40:27.465665Z", "2026-10-10T00:40:27.465665+00:00", True),
        ("2026-10-10T00:40:27.465665+00:00", "2026-10-10T08:40:27.465666+08:00", False),
        ("2026-10-10T00:40:27+00:00", "2026-10-10T00:40:27+08:00", False),
        ("2026-10-10T00:40:27", "2026-10-10T00:40:27", False),
        ("invalid", "invalid", False),
        ("", "", False),
    ],
)
def test_ready_source_as_of_compares_aware_instants(tmp_path, planned, observed, ready):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    assert service.run(operation)["status"] == "READY_TO_ACTIVATE"
    plan = service.store.read_plan(operation)
    plan["source_as_of"] = planned
    receipts = {stage: service.store.read_checkpoint(operation, stage) for stage in STAGES}
    receipts["SOURCE"]["scope"]["source_as_of"] = observed
    active_before = service.active_profile.read_bytes()
    if ready:
        result = service._close_ready(
            operation, request=service.store.read_request(operation), plan=plan, receipts=receipts
        )
        assert result["status"] == "READY_TO_ACTIVATE"
        assert result["source_as_of"] == observed
    else:
        with pytest.raises(monthly_subject.MonthlyReleaseNotReady, match="source_as_of"):
            service._close_ready(
                operation, request=service.store.read_request(operation), plan=plan, receipts=receipts
            )
    assert service.active_profile.read_bytes() == active_before


def test_timezone_closure_resume_reuses_every_completed_stage(tmp_path, monkeypatch):
    class OffsetSource(Pipeline):
        def run_stage(self, **kwargs):
            receipt = dict(super().run_stage(**kwargs))
            if kwargs["stage"] == "SOURCE":
                receipt["scope"]["source_as_of"] = "2026-10-01T08:00:00+08:00"
                receipt["canonical_sha256"] = monthly_subject._digest(
                    {key: value for key, value in receipt.items() if key != "canonical_sha256"}
                )
            return receipt

    pipeline = OffsetSource()
    service = _service(tmp_path, pipeline)
    operation = service.submit(_request())["operation_id"]
    close_ready = service._close_ready

    def interrupted_closure(*args, **kwargs):
        raise RuntimeError("closure interrupted after all stages")

    monkeypatch.setattr(service, "_close_ready", interrupted_closure)
    assert service.run(operation)["status"] == "FAILED"
    checkpoints = {stage: service.store.read_checkpoint(operation, stage) for stage in STAGES}
    monkeypatch.setattr(service, "_close_ready", close_ready)
    service.resume(operation)
    assert service.run(operation)["status"] == "READY_TO_ACTIVATE"
    assert pipeline.calls == list(STAGES)
    assert {stage: service.store.read_checkpoint(operation, stage) for stage in STAGES} == checkpoints


@pytest.mark.parametrize("supplement_name", ["monthly_industry_history", "monthly_prev_close_repairs", "monthly_suspension_authority"])
@pytest.mark.parametrize("drift", [None, "base_plan", "binding", "source_receipt"])
def test_history_supplement_keeps_sealed_source_across_producer_upgrade(tmp_path, drift, supplement_name):
    from backend.services.dataset_release.monthly_unified import _digest
    pipeline = Pipeline(fail_once_at="BUILD")
    producer = {"version": "old"}
    pipeline.stage_identity = lambda stage: _digest({"stage": stage, "version": producer["version"]})
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "FAILED"
    source = service.store.read_checkpoint(operation_id, "SOURCE")
    plan = service.store.read_plan(operation_id)
    binding = {"base_plan_digest": _digest(plan), "source_receipt_canonical_sha256": source["canonical_sha256"]}
    reference = {"sha256": hashlib.sha256(canonical_json_bytes(binding) + b"\n").hexdigest()}
    proposed = {**plan, supplement_name: binding, supplement_name + "_ref": reference}
    if drift == "base_plan":
        proposed["generation"] = "different"
    elif drift == "binding":
        binding["source_receipt_canonical_sha256"] = "a" * 64
    elif drift == "source_receipt":
        binding["source_receipt_canonical_sha256"] = "a" * 64
        reference["sha256"] = hashlib.sha256(canonical_json_bytes(binding) + b"\n").hexdigest()
    service.store.replace_plan(operation_id, proposed)
    producer["version"] = "new"
    service.resume(operation_id)
    if drift is None:
        assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
        assert pipeline.calls.count("SOURCE") == 1
    else:
        with pytest.raises(MonthlyReleaseConflict):
            service.run(operation_id)
        assert pipeline.calls.count("SOURCE") == 1


@pytest.mark.parametrize("case", ["ok", "source_unsealed", "active_drift", "read_failure"])
def test_history_binding_uses_readonly_snapshot_and_never_changes_source(tmp_path, monkeypatch, case):
    from types import SimpleNamespace
    from backend.services.dataset_release import monthly_industry_history as history_module, monthly_industry_facts as facts_module
    from backend.services.dataset_release import monthly_legacy_prefix, monthly_sector_mapping

    class SourcePipeline(Pipeline):
        def run_stage(self, **kwargs):
            value = dict(super().run_stage(**kwargs))
            if kwargs["stage"] == "SOURCE":
                value["input_refs"] = [{"id": "source-inputs/attempt-1/frozen-source-bundle.json", "sha256": HEX, "size": 1}]
                value["canonical_sha256"] = monthly_subject._digest({key: item for key, item in value.items() if key != "canonical_sha256"})
            return value

    service = _service(tmp_path, SourcePipeline(fail_once_at="SOURCE" if case == "source_unsealed" else "BUILD"))
    operation = service.submit(_request())["operation_id"]
    assert service.run(operation)["status"] == "FAILED"
    source_before = service.store.read_checkpoint(operation, "SOURCE")
    calls = []
    class Connection:
        def set_session(self, **kwargs):
            calls.append(kwargs)
        def rollback(self):
            calls.append("rollback")
        def close(self):
            calls.append("close")
    def capture(connection, **kwargs):
        assert isinstance(connection, Connection)
        if case == "read_failure":
            raise ValueError("authority is unavailable")
        payload = {"existing_authority": True}
        return SimpleNamespace(payload=payload, sha256=monthly_subject._digest(payload))
    monkeypatch.setattr(history_module, "capture_industry_history", capture)
    monkeypatch.setattr(history_module.IndustryHistoryProjection, "read", lambda value: SimpleNamespace(payload=value, sha256=monthly_subject._digest(value)))
    monkeypatch.setattr(facts_module, "capture_industry_quote_source", lambda *args, **kwargs: {"frozen_quotes": True, "partitions": []})
    monkeypatch.setattr(monthly_legacy_prefix, "load_legacy_prefix", lambda *args, **kwargs: object())
    monkeypatch.setattr(monthly_sector_mapping, "load_predecessor_sector_mapping", lambda prefix: {"code_map": {}})
    if case == "active_drift":
        service.active_profile.write_bytes(service.active_profile.read_bytes() + b" ")
    if case == "source_unsealed":
        with pytest.raises(MonthlyReleaseConflict):
            service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection, quote_cas=object())
        assert not calls
    elif case == "read_failure":
        with pytest.raises(ValueError, match="authority is unavailable"):
            service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection, quote_cas=object())
        assert calls[-2:] == ["rollback", "close"]
    else:
        value = service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection, quote_cas=object())
        assert calls == [{"readonly": True, "isolation_level": "REPEATABLE READ", "autocommit": False}, "rollback", "close"]
        assert service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection, quote_cas=object()) == value
        assert len(calls) == 3
        binding = service.store.read_plan(operation)["monthly_industry_history"]
        assert binding["database_write"] is False and binding["activation_authorized"] is False
        # Existing September history binding stays immutable when independent
        # quote facts are added later. The sealed price SOURCE is never rerun.
        retained_plan = service.store.read_plan(operation)
        history_ref = retained_plan["monthly_industry_history_ref"]
        service.store.replace_plan(operation, {key: item for key, item in retained_plan.items()
            if key not in {"monthly_industry_quote_source", "monthly_industry_quote_source_ref"}})
        service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection, quote_cas=object())
        after = service.store.read_plan(operation)
        assert after["monthly_industry_history"] == binding
        assert after["monthly_industry_history_ref"] == history_ref
        assert after["monthly_industry_quote_source"]["source_bundle_sha256"] == HEX
        old_quote_ref = after["monthly_industry_quote_source_ref"]
        old_bytes = (service.store.operation_root(operation) / old_quote_ref["id"]).read_bytes()
        monkeypatch.setattr(facts_module, "capture_industry_quote_source", lambda *args, **kwargs: {
            "frozen_quotes": True, "partitions": [],
            "quote_fact_audit": {"partitions": [], "repaired_key_count": 0, "unresolved_key_count": 0}})
        refreshed = service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection,
            quote_cas=object(), quote_provider=object(), refresh_quotes=True)
        final = service.store.read_plan(operation)
        assert refreshed["status"] == "REFRESHED"
        assert final["monthly_industry_history_ref"] == history_ref
        assert final["monthly_industry_quote_source"]["supersedes_quote_binding_ref"] == old_quote_ref
        assert (service.store.operation_root(operation) / old_quote_ref["id"]).read_bytes() == old_bytes
        retry = service.bind_industry_history(operation, principal="dataset-operator:test", connection_factory=Connection,
            quote_cas=object(), quote_provider=object(), refresh_quotes=True)
        assert retry["status"] == "UNCHANGED" and retry["quote_source_ref"] == refreshed["quote_source_ref"]
        assert service.store.read_plan(operation) == final
    assert service.store.read_checkpoint(operation, "SOURCE") == source_before


@pytest.mark.parametrize("sealed", [False, True])
@pytest.mark.parametrize("kind", ["prev_close", "suspension", "minute"])
def test_prev_close_binding_retains_source_and_is_idempotent(tmp_path, monkeypatch, sealed, kind):
    from backend.services.dataset_release import monthly_prev_close_repair as correction
    if kind == "suspension":
        from backend.services.dataset_release import monthly_suspension_repair as correction
    elif kind == "minute":
        from backend.services.dataset_release import monthly_minute_repair as correction
    class SourcePipeline(Pipeline):
        def run_stage(self, **kwargs):
            value = dict(super().run_stage(**kwargs))
            if kwargs["stage"] == "SOURCE":
                value["input_refs"] = [{"id": "source-inputs/frozen-source-bundle.json", "sha256": HEX, "size": 1}]
                value["canonical_sha256"] = monthly_subject._digest({k: v for k, v in value.items() if k != "canonical_sha256"})
            return value
    service = _service(tmp_path, SourcePipeline(fail_once_at="BUILD" if sealed else "SOURCE"))
    operation = service.submit(_request())["operation_id"]
    service.run(operation)
    before = service.store.read_checkpoint(operation, "SOURCE")
    calls = []
    def capture(inputs=None, **kwargs):
        calls.append(inputs)
        if kind == "suspension":
            from backend.data_service.suspension_day_authority import load_authority
            return load_authority()
        return {"schema_version": correction.SCHEMA, "facts": []}
    method = {"prev_close": "capture_approved_corrections", "suspension": "capture_approved_authority",
              "minute": "capture_database_minutes"}[kind]
    monkeypatch.setattr(correction, method, capture)
    cas = type("CAS", (), {"put_json": lambda self, value: type("Ref", (), {"as_dict": lambda self: {"sha256": HEX, "size": 1, "relative_path": "fact"}})()})()
    if kind == "suspension":
        from backend.services.dataset_release.cas_store import CASStore
        from backend.services.dataset_release.control_store import ControlStore
        cas = CASStore(ControlStore.initialize(tmp_path / "suspension-control").root)
    def bind():
        if kind == "suspension":
            return service.bind_suspension_authority(operation, principal="operator:test", cas=cas)
        if kind == "minute":
            return service.bind_minute_repairs(operation, inputs={"exact": True}, principal="operator:test",
                                               cas=cas, connection_factory=lambda: None)
        return service.bind_prev_close_repairs(operation, inputs={"exact": True}, principal="operator:test", cas=cas)
    if not sealed:
        with pytest.raises(MonthlyReleaseConflict):
            bind()
        assert calls == []
        return
    # Preparation retains its sealed SOURCE even when another release is active.
    active_bytes = service.active_profile.read_bytes() + b" "
    service.active_profile.write_bytes(active_bytes)
    result = bind()
    assert result["status"] == "BOUND" and len(calls) == 1
    assert bind() == result
    assert len(calls) == 1 and service.store.read_checkpoint(operation, "SOURCE") == before
    if kind == "prev_close":
        with pytest.raises(MonthlyReleaseConflict, match="binding changed"):
            service.bind_prev_close_repairs(operation, inputs={"exact": False}, principal="operator:test", cas=cas)
    else:
        plan = service.store.read_plan(operation)
        assert plan[correction.BINDING]["database_write"] is False
        assert plan[correction.BINDING]["activation_authorized"] is False
        assert service.status(operation)["status"] == "FAILED"
        if kind == "suspension":
            from types import SimpleNamespace
            authority, provenance = correction.build_authority(
                cas, SimpleNamespace(source_manifest_ref=cas.put_json({})),
                plan=plan, operation_id=operation, source_bundle_sha256=HEX)
            from backend.data_service.suspension_day_authority import load_authority
            # Explicitly reviewed historical entries must survive a monthly
            # binding; only entries beyond the release cutoff are excluded.
            assert authority["entries"] == [row for row in load_authority()["entries"]
                if row["trade_date"] <= "2026-09-30"]
            assert provenance["source_bundle_sha256"] == HEX
        path = service.store.operation_root(operation) / plan[correction.BINDING + "_ref"]["id"]
        path.write_bytes(path.read_bytes() + b" ")
        with pytest.raises(MonthlyReleaseConflict, match="binding changed"):
            bind()
        path.write_bytes(monthly_subject._canonical_payload(plan[correction.BINDING]))
        # Real orchestration resume must adopt the unchanged sealed SOURCE,
        # not merely prove that the binding endpoint returned BOUND.
        service.resume(operation)
        service.run(operation)
        assert service.status(operation)["status"] == "READY_TO_ACTIVATE"
        assert service.store.read_checkpoint(operation, "SOURCE") == before
    assert service.active_profile.read_bytes() == active_bytes


def _adoptable_successor(
    tmp_path: Path, service: MonthlyReleaseService
) -> dict[str, Any]:
    release_root = tmp_path / "releases"
    profile_root = tmp_path / "profiles"
    release_root.mkdir()
    profile_root.mkdir()
    candidate = release_root / "v15-candidate"
    reports = candidate / "reports"
    reports.mkdir(parents=True)
    manifest_identity = "b" * 64
    manifest = candidate / "qe_dataset_manifest.json"
    _canonical(
        manifest,
        {
            "dataset_manifest_sha256": manifest_identity,
            "cutoff_trade_date": "2026-08-31",
            "release_id": "qe_hmm_full_v2_20260831",
            "revision": "20260928-r8-unified-moneyflow1",
        },
    )
    alias = reports / "moneyflow_alias_coverage_v1.json"
    _canonical(
        alias,
        {
            "schema_version": "qe_moneyflow_alias_coverage_receipt_v1",
            "status": "PASS",
            "expected": 120,
            "resolved": 120,
            "provider_absence": 0,
            "unknown": 0,
            "nonfinite": 0,
            "mismatched": 0,
            "database_write": False,
        },
    )
    hmm = reports / "hmm_l2_file_preflight_moneyflow1.json"
    _canonical(
        hmm,
        {
            "schema_version": "hmm_risk_rotation_l2_input_bundle_v1",
            "status": "PASS",
            "identity": {"manifest_sha256": manifest_identity},
        },
    )
    profile = profile_root / "profile-v15.json"
    _canonical(
        profile,
        {
            "schema_version": "aistock_active_dataset_profile_v3",
            "generation": "20260928-v15-unified-moneyflow1",
            "release_id": "qe_hmm_full_v2_20260831",
            "cutoff": "2026-08-31",
            "controller_paths": {"candidate_root": str(candidate.absolute())},
            "node_bindings": {
                "wsl2-5080": {"candidate_root": "/mnt/releases/v15-candidate"},
                "rdagent-node1": {"candidate_root": "/home/releases/v15-candidate"},
            },
            "components": {
                **_pit_pins(),
                "dataset_manifest_sha256": manifest_identity,
                "dataset_manifest_file_sha256": _sha(manifest),
            },
        },
    )
    return {
        "idempotency_key": "adopt-v15",
        "product_profile": "qe_hmm_full_v2",
        "target_cutoff": date(2026, 8, 31),
        "candidate_root": candidate.absolute(),
        "profile_candidate": profile.absolute(),
        "predecessor_profile_sha256": _sha(service.active_profile),
        "target_profile_sha256": _sha(profile),
        "dataset_manifest_sha256": manifest_identity,
        "dataset_manifest_file_sha256": _sha(manifest),
        "node_manifest_file_sha256": {
            node: _sha(manifest) for node in REQUIRED_NODES
        },
        "evidence_refs": [
            {
                "relative_path": "reports/moneyflow_alias_coverage_v1.json",
                "sha256": _sha(alias),
                "schema_version": "qe_moneyflow_alias_coverage_receipt_v1",
            },
            {
                "relative_path": "reports/hmm_l2_file_preflight_moneyflow1.json",
                "sha256": _sha(hmm),
                "schema_version": "hmm_risk_rotation_l2_input_bundle_v1",
            },
        ],
        "controller_release_root": release_root.absolute(),
        "profile_candidate_root": profile_root.absolute(),
        "expected_node_roots": {
            "wsl2-5080": "/mnt/releases/v15-candidate",
            "rdagent-node1": "/home/releases/v15-candidate",
        },
        "principal": "dataset-operator:test",
    }


def test_existing_successor_adoption_issues_exact_authorization_and_activates(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path, Pipeline())
    _active(service.active_profile, cutoff="2026-07-31")
    service.allowed_cutoff_resolver = lambda: date(2026, 8, 31)
    local = service.submit(replace(_request(), target_cutoff=date(2026, 8, 31), candidate_only=True))
    assert service.run(local["operation_id"])["status"] == "LOCAL_VALIDATED"
    _active(service.active_profile)
    values = _adoptable_successor(tmp_path, service)
    adopted = service.adopt_existing_successor(**values)
    repeated = service.adopt_existing_successor(**values)
    assert adopted["status"] == "READY_TO_ACTIVATE"
    assert repeated["operation_id"] == adopted["operation_id"]
    assert _sha(Path(values["profile_candidate"])) == values["target_profile_sha256"]

    authorization = service.issue_action_authorization(
        adopted["operation_id"],
        authorization_store=ActionAuthorizationStore((tmp_path / "authorizations").absolute()),
        action="ACTIVATE",
        principal="dataset-operator:test",
    )
    activated = service.activate(
        adopted["operation_id"],
        authorization_store=ActionAuthorizationStore((tmp_path / "authorizations").absolute()),
        authorization_ref=authorization["authorization_id"],
        principal="dataset-operator:test",
        verify_after=lambda ready: {
            "status": "PASS",
            "dataset_manifest_sha256": ready["dataset_manifest_sha256"],
        },
    )
    assert activated["status"] == "ACTIVATED_VERIFIED"
    assert _sha(service.active_profile) == values["target_profile_sha256"]


def test_existing_successor_adoption_rejects_drift_and_incomplete_evidence(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path, Pipeline())
    values = _adoptable_successor(tmp_path, service)
    values["node_manifest_file_sha256"] = {
        **values["node_manifest_file_sha256"],
        "rdagent-node1": "c" * 64,
    }
    with pytest.raises(MonthlyReleaseConflict, match="node manifest"):
        service.adopt_existing_successor(**values)

    values["node_manifest_file_sha256"] = {
        node: values["dataset_manifest_file_sha256"] for node in REQUIRED_NODES
    }
    values["evidence_refs"] = values["evidence_refs"][:1]
    with pytest.raises(monthly_subject.MonthlyReleaseNotReady, match="required release gates"):
        service.adopt_existing_successor(**values)


def _quote_only_successor(tmp_path: Path, service: MonthlyReleaseService) -> dict[str, Any]:
    values = _adoptable_successor(tmp_path, service)
    baseline = Path(ActiveProfileSnapshot.read(service.active_profile).candidate_root)
    candidate = values['candidate_root']
    provider = 'components/minute_bin_candidate'
    mutable = {'minute_provider_catalog', 'minute_meta_export'}
    symbols = ['000698.SZ', '002305.SZ', '002496.SZ']
    stamps = [f'2026-01-05 09:{minute}:00' for minute in range(31, 36)] + ['2026-08-31 15:00:00']
    (baseline / provider / 'calendars').mkdir(parents=True)
    (baseline / provider / 'instruments').mkdir()
    (baseline / provider / 'calendars/1min.txt').write_text('\n'.join(stamps) + '\n', encoding='utf-8')
    (baseline / provider / 'instruments/all.txt').write_text('\n'.join(f'{s}\t2025-01-01\t2025-12-31' for s in symbols) + '\n', encoding='utf-8')
    _canonical(baseline / provider / 'meta_export.json', {'cutoff': '2026-08-31'})
    for symbol in symbols:
        directory = baseline / provider / 'features' / symbol.lower()
        directory.mkdir(parents=True)
        (directory / 'close.1min.bin').write_bytes(np.array([0, 1, 2, 3, 4, 5, 6], dtype='<f4').tobytes())
    pool = baseline / 'stock_pools/stock_universe.txt'
    pool.parent.mkdir()
    pool.write_text('\n'.join(f'{s}\t2025-01-01\t2025-12-31' for s in symbols) + '\n', encoding='utf-8')
    pins = {key: {'path': path, 'sha256': _sha(baseline / path), 'size': (baseline / path).stat().st_size}
            for key, path in {'minute_provider_catalog': provider + '/instruments/all.txt',
                              'minute_meta_export': provider + '/meta_export.json',
                              'minute_calendar': provider + '/calendars/1min.txt',
                              'stock_universe': 'stock_pools/stock_universe.txt'}.items()}
    old = {'release_id': 'qe_hmm_full_v2_20260831', 'cutoff_trade_date': '2026-08-31',
           'deployment_snapshot_id': 'old', 'components': pins}
    old['dataset_manifest_sha256'] = monthly_subject._digest(old)
    _canonical(baseline / 'qe_dataset_manifest.json', old)
    active = json.loads(service.active_profile.read_text(encoding='utf-8'))
    active['components'].update(dataset_manifest_sha256=old['dataset_manifest_sha256'],
                                dataset_manifest_file_sha256=_sha(baseline / 'qe_dataset_manifest.json'))
    active['components']['minute_pins'].update(
        instruments_sha256=pins['minute_provider_catalog']['sha256'],
        meta_export_sha256=pins['minute_meta_export']['sha256'])
    active['node_bindings'] = {'wsl2-5080': {'candidate_root': '/mnt/releases/baseline'},
                              'rdagent-node1': {'candidate_root': '/home/releases/baseline'}}
    _canonical(service.active_profile, active)
    for path in baseline.rglob('*'):
        if path.is_file() and path.name != 'qe_dataset_manifest.json':
            target = candidate / path.relative_to(baseline)
            target.parent.mkdir(parents=True, exist_ok=True)
            os.link(path, target)
    catalog = candidate / provider / 'instruments/all.txt'
    catalog.unlink()
    catalog.write_bytes(('\n'.join(f'{s}\t{stamps[0]}\t{stamps[-1]}' for s in sorted(symbols)) + '\n').encode('utf-8'))
    metadata = candidate / provider / 'meta_export.json'
    metadata.unlink()
    _canonical(metadata, {'cutoff': '2026-08-31', 'mode': 'physical_quote_catalog_v1'})
    report = {'schema_version': 'aistock_minute_quote_catalog_repair_v1', 'cutoff': '2026-08-31',
              'predecessor_manifest_identity': old['dataset_manifest_sha256'],
              'price_write': False, 'stock_pool_write': False, 'database_write': False,
              'active_profile_write': False, 'runtime_action': False,
              'catalog': {'sha256': _sha(catalog)}}
    _canonical(candidate / 'reports/minute_quote_catalog_repair.json', report)
    new_pins = {key: ({'path': pin['path'], 'sha256': _sha(candidate / pin['path']),
                      'size': (candidate / pin['path']).stat().st_size} if key in mutable else pin)
                for key, pin in pins.items()}
    report_path = candidate / 'reports/minute_quote_catalog_repair.json'
    new_pins['minute_quote_catalog_repair'] = {'path': 'reports/minute_quote_catalog_repair.json',
                                             'sha256': _sha(report_path), 'size': report_path.stat().st_size}
    new = {**old, 'components': new_pins, 'deployment_snapshot_id': 'new'}
    new.pop('dataset_manifest_sha256')
    new['dataset_manifest_sha256'] = monthly_subject._digest(new)
    _canonical(candidate / 'qe_dataset_manifest.json', new)
    target = json.loads(values['profile_candidate'].read_text(encoding='utf-8'))
    _canonical(values['profile_candidate'], {**active, **{k: target[k] for k in ['generation', 'controller_paths', 'node_bindings']},
        'components': {**active['components'], 'minute_pins': {**active['components']['minute_pins'],
                       'instruments_sha256': new_pins['minute_provider_catalog']['sha256'],
                       'meta_export_sha256': new_pins['minute_meta_export']['sha256']},
                       'dataset_manifest_sha256': new['dataset_manifest_sha256'],
                       'dataset_manifest_file_sha256': _sha(candidate / 'qe_dataset_manifest.json')}})
    readback = {'schema_version': 'aistock_minute_quote_catalog_readback_v1', 'status': 'PASS',
                'dataset_manifest_sha256': new['dataset_manifest_sha256'],
                'manifest_file_sha256': _sha(candidate / 'qe_dataset_manifest.json'),
                'minute_catalog_sha256': _sha(catalog), 'nodes': {},
                'quote_sample_start': stamps[0], 'quote_sample_end': stamps[4],
                'database_write': False, 'runtime_action': False, 'training_experiment': False}
    for node in REQUIRED_NODES:
        readback['nodes'][node] = {'status': 'PASS', 'dataset_identity_complete': True,
            'manifest_identity': new['dataset_manifest_sha256'],
            'manifest_file_sha256': readback['manifest_file_sha256'],
            'component_hashes': {'minute_provider_catalog': _sha(catalog)},
            'catalog_quotes': {s: {'rows': 5, 'close': [1, 2, 3, 4, 5]} for s in symbols},
            'PIT_buy_excluded_samples': symbols}
    readback_path = candidate / 'reports/minute_quote_catalog_readback.json'
    _canonical(readback_path, readback)
    return {**values, 'predecessor_profile_sha256': _sha(service.active_profile),
            'target_profile_sha256': _sha(values['profile_candidate']),
            'dataset_manifest_sha256': new['dataset_manifest_sha256'],
            'dataset_manifest_file_sha256': readback['manifest_file_sha256'],
            'node_manifest_file_sha256': {n: readback['manifest_file_sha256'] for n in REQUIRED_NODES},
            'evidence_refs': [{'relative_path': p.relative_to(candidate).as_posix(), 'sha256': _sha(p),
                               'schema_version': schema} for p, schema in [(report_path, report['schema_version']), (readback_path, readback['schema_version'])]]}


def test_quote_only_successor_uses_typed_quote_evidence_without_rebinding_hmm(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    values = _quote_only_successor(tmp_path, service)
    before = service.active_profile.read_bytes()
    adopted = service.adopt_existing_successor(**values)
    assert adopted['status'] == 'READY_TO_ACTIVATE'
    assert service.active_profile.read_bytes() == before
    assert service.adopt_existing_successor(**values)['operation_id'] == adopted['operation_id']


@pytest.mark.parametrize('case', ['unrelated_pin', 'nonfinite_quote', 'missing_node', 'false_eligibility', 'lineage', 'missing_readback'])
def test_quote_only_successor_rejects_incomplete_or_changed_proofs(tmp_path: Path, case: str) -> None:
    service = _service(tmp_path, Pipeline())
    values = _quote_only_successor(tmp_path, service)
    candidate = values['candidate_root']
    proof_path = candidate / 'reports/minute_quote_catalog_readback.json'
    if case in {'nonfinite_quote', 'missing_node', 'false_eligibility'}:
        proof = json.loads(proof_path.read_text(encoding='utf-8'))
        if case == 'missing_node':
            del proof['nodes']['rdagent-node1']
        elif case == 'false_eligibility':
            proof['nodes']['rdagent-node1']['PIT_buy_excluded_samples'] = []
        else:
            proof['nodes']['rdagent-node1']['catalog_quotes']['000698.SZ']['close'][0] = None
        _canonical(proof_path, proof)
        values['evidence_refs'][1]['sha256'] = _sha(proof_path)
    elif case == 'missing_readback':
        values['evidence_refs'] = values['evidence_refs'][:1]
    elif case == 'lineage':
        report_path = candidate / 'reports/minute_quote_catalog_repair.json'
        report = json.loads(report_path.read_text(encoding='utf-8'))
        report['predecessor_manifest_identity'] = 'e' * 64
        _canonical(report_path, report)
        values['evidence_refs'][0]['sha256'] = _sha(report_path)
    else:
        manifest_path = candidate / 'qe_dataset_manifest.json'
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        manifest['components']['minute_calendar']['sha256'] = 'e' * 64
        manifest.pop('dataset_manifest_sha256')
        manifest['dataset_manifest_sha256'] = monthly_subject._digest(manifest)
        _canonical(manifest_path, manifest)
        profile = json.loads(values['profile_candidate'].read_text(encoding='utf-8'))
        profile['components']['dataset_manifest_sha256'] = manifest['dataset_manifest_sha256']
        profile['components']['dataset_manifest_file_sha256'] = _sha(manifest_path)
        _canonical(values['profile_candidate'], profile)
        values.update(target_profile_sha256=_sha(values['profile_candidate']),
                      dataset_manifest_sha256=manifest['dataset_manifest_sha256'],
                      dataset_manifest_file_sha256=_sha(manifest_path),
                      node_manifest_file_sha256={node: _sha(manifest_path) for node in REQUIRED_NODES})
    with pytest.raises(monthly_subject.MonthlyReleaseNotReady, match='quote-only adoption proof'):
        service.adopt_existing_successor(**values)


@pytest.mark.parametrize('status,exact,allowed', [('ACTIVATED_VERIFIED', True, True), ('READY_TO_ACTIVATE', True, False), ('ACTIVATED_VERIFIED', False, False)])
def test_quote_only_same_cutoff_requires_exact_activated_predecessor(tmp_path: Path, status: str, exact: bool, allowed: bool) -> None:
    service = _service(tmp_path, Pipeline())
    values = _quote_only_successor(tmp_path, service)
    operation = 'dmr_' + '1' * 32
    root = service.store.operation_root(operation)
    _canonical(root / 'request.json', {'operation_id': operation, 'product_profile': values['product_profile'],
               'target_cutoff': values['target_cutoff'].isoformat(), 'idempotency_key': 'old-adoption',
               'target_profile_sha256': values['predecessor_profile_sha256'] if exact else 'e' * 64})
    _canonical(root / 'state.json', {'status': status, 'operation_id': operation})
    if allowed:
        assert service.adopt_existing_successor(**values)['status'] == 'READY_TO_ACTIVATE'
    else:
        with pytest.raises(MonthlyReleaseConflict, match='another operation'):
            service.adopt_existing_successor(**values)


def _authorization(
    path: Path,
    *,
    authorization_id: str,
    operation_id: str,
    action: str,
    principal: str,
    cutoff: str,
    predecessor: str,
    target: str,
) -> None:
    value = {
        "schema_version": AUTHORIZATION_SCHEMA,
        "authorization_id": authorization_id,
        "operation_id": operation_id,
        "action": action,
        "principal": principal,
        "target_cutoff": cutoff,
        "predecessor_profile_sha256": predecessor,
        "target_profile_sha256": target,
        "status": "APPROVED",
        "approved_at": "2026-09-21T00:00:00+00:00",
    }
    value["canonical_sha256"] = hashlib.sha256(canonical_json_bytes(value)).hexdigest()
    _canonical(path, value)


def test_request_is_idempotent_even_after_active_profile_advances(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    first = service.submit(_request())
    _active(service.active_profile, cutoff="2026-09-30")
    second = service.submit(_request())
    assert second["operation_id"] == first["operation_id"]


def test_submit_freezes_predecessor_profile_before_active_advances(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    original = service.active_profile.read_bytes()
    state = service.submit(_request())
    plan = service.store.read_plan(state["operation_id"])
    frozen = Path(plan["predecessor"]["profile_path"])
    assert frozen != service.active_profile
    assert frozen.parent == service.store.operation_root(state["operation_id"])
    _active(service.active_profile, cutoff="2026-09-30")
    assert frozen.read_bytes() == original
    assert _sha(frozen) == plan["predecessor_profile_ref"]["sha256"]
    assert service.submit(_request())["operation_id"] == state["operation_id"]


def test_submit_rejects_profile_change_between_snapshot_and_freeze(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = _service(tmp_path, Pipeline())
    create = service.store.create

    def raced_create(**kwargs):
        _active(service.active_profile, cutoff="2026-09-30")
        return create(**kwargs)

    monkeypatch.setattr(service.store, "create", raced_create)
    with pytest.raises(MonthlyReleaseError, match="predecessor profile bytes differ"):
        service.submit(_request())
    assert not list(service.store.operations.glob("*/plan.json"))


def test_same_idempotency_key_rejects_different_request(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    service.submit(_request())
    changed = MonthlyReleaseRequest(
        target_cutoff=date(2026, 10, 30),
        product_profile="qe_hmm_full_v2",
        idempotency_key="monthly-202609",
    )
    with pytest.raises(MonthlyReleaseConflict, match="idempotency"):
        service.submit(changed)


def test_unclosed_or_nonofficial_month_cutoff_is_rejected_before_state_write(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    service.allowed_cutoff_resolver = lambda: date(2026, 9, 29)
    with pytest.raises(MonthlyReleaseRequestInvalid, match="official last trading day"):
        service.submit(_request())
    assert not service.store.operations.exists()


def test_one_product_has_one_operation_and_one_target_cutoff(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    first = service.submit(_request())
    with pytest.raises(MonthlyReleaseConflict, match="target cutoff"):
        service.submit(_request(key="different-key"))
    service.allowed_cutoff_resolver = lambda: date(2026, 10, 30)
    with pytest.raises(MonthlyReleaseConflict, match="another monthly operation"):
        service.submit(
            MonthlyReleaseRequest(
                target_cutoff=date(2026, 10, 30),
                product_profile="qe_hmm_full_v2",
                idempotency_key="october-key",
            )
        )
    assert service.status(first["operation_id"])["status"] == "PLANNED"


def test_resume_reuses_completed_stage_checkpoints(tmp_path: Path) -> None:
    pipeline = Pipeline(fail_once_at="LOCAL_VALIDATE")
    service = _service(tmp_path, pipeline)
    state = service.submit(_request())
    operation_id = state["operation_id"]
    assert service.run(operation_id)["status"] == "FAILED"
    assert pipeline.calls == ["SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE"]
    service.resume(operation_id)
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    assert pipeline.calls.count("SOURCE") == 1
    assert pipeline.calls.count("BUILD") == 1
    assert pipeline.calls.count("DERIVE") == 1
    assert pipeline.calls.count("LOCAL_VALIDATE") == 2


@pytest.mark.parametrize("retained_valid", [True, "raises", "rejects"])
def test_resume_keeps_sealed_derivation_when_default_producer_changes(tmp_path, retained_valid):
    pipeline = Pipeline(fail_once_at="CONSUMER_VALIDATE")
    version = {"DERIVE": "old"}
    pipeline.stage_identity = lambda stage: hashlib.sha256(
        f"{stage}:{version.get(stage, 'stable')}".encode()
    ).hexdigest()
    verified = []

    def validate(stage, receipt):
        verified.append(stage)
        if stage == "DERIVE":
            if retained_valid == "raises":
                raise MonthlyReleaseError("retained DERIVE artifact bytes differ")
            if retained_valid == "rejects":
                return False
        return True

    pipeline.checkpoint_is_valid = validate
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "FAILED"
    checkpoint = service.store.operation_root(operation_id) / "checkpoints/derive.json"
    before = checkpoint.read_bytes()
    version["DERIVE"] = "new"
    service.resume(operation_id)
    if retained_valid is True:
        assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    else:
        with pytest.raises(MonthlyReleaseError, match="retained DERIVE"):
            service.run(operation_id)
    assert "DERIVE" in verified
    assert pipeline.calls.count("DERIVE") == 1
    assert checkpoint.read_bytes() == before


def test_cancel_is_observed_at_stage_boundary(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    service.cancel(operation_id)
    assert service.run(operation_id)["status"] == "CANCELLED"


@pytest.mark.parametrize("when", ["inside", "after"])
def test_source_controlled_cancel_never_seals_checkpoint(tmp_path, when):
    class Controlled(Pipeline):
        def run_stage_with_control(self, *, checkpoint, progress, **kwargs):
            checkpoint()
            progress({"phase": "PRIVATE_SOURCE", "rows_validated": 100, "partitions_sealed": 1})
            service.cancel(kwargs["operation_id"])
            if when == "inside":
                checkpoint()
            return super().run_stage(**kwargs)

    pipeline = Controlled()
    service = _service(tmp_path, pipeline)
    operation = service.submit(_request())["operation_id"]
    result = service.run(operation)
    assert result["status"] == "CANCELLED"
    assert result["last_error"] is None
    assert not any(service.status(operation)["checkpoints"].values())
    assert not (service.store.operation_root(operation) / "receipts" / "ready.json").exists()
    assert pipeline.calls == ([] if when == "inside" else ["SOURCE"])


def test_source_progress_is_throttled_attempt_bound_and_not_readiness(tmp_path, monkeypatch):
    from backend.services.dataset_release.monthly_unified import MonthlyReleaseConflict

    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    service.store.update_state(operation, attempt=1, current_stage="SOURCE", status="CHECKING_SOURCE")
    clock = [0.0]
    monkeypatch.setattr(monthly_subject.time, "monotonic", lambda: clock[0])
    checkpoint, progress = service._stage_control(operation, attempt=1, stage="SOURCE")
    progress({"phase": "PRIVATE_SOURCE", "rows_validated": 100})
    first = service.status(operation)["stage_progress"]
    assert first["rows_validated"] == 100
    assert first["total_rows"] is None
    assert first["total_partitions"] is None
    assert first["elapsed_seconds"] == 0
    assert first["rows_validated_per_second"] is None
    for value in range(101, 110):
        clock[0] += 1
        progress({"rows_validated": value})
    assert service.status(operation)["stage_progress"] == first
    clock[0] = 16
    checkpoint()
    observed = service.status(operation)["stage_progress"]
    assert observed["rows_validated"] == 109
    assert observed["elapsed_seconds"] == 16
    assert observed["rows_validated_per_second"] == 109 / 16
    assert observed["rows_sealed_per_second"] is None
    assert not any(service.status(operation)["checkpoints"].values())
    service.store.update_state(operation, attempt=2)
    with pytest.raises(MonthlyReleaseConflict, match="stage control identity"):
        checkpoint()


@pytest.mark.parametrize("payload", [{"rows_validated": -1}, {"rows_validated": True}, {"outcomes_read": True},
    {"completed_instruments": -1}, {"instrument_count": True}, {"instruments_per_second": float("nan")},
    {"elapsed_seconds": float("inf")}, {"elapsed_seconds": True}])
def test_source_progress_rejects_invalid_observation(tmp_path, payload):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    service.store.update_state(operation, attempt=1, current_stage="SOURCE", status="CHECKING_SOURCE")
    _, progress = service._stage_control(operation, attempt=1, stage="SOURCE")
    with pytest.raises(MonthlyReleaseError, match="progress"):
        progress(payload)


def test_build_progress_accepts_real_component_events_without_readiness(tmp_path):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    service.store.update_state(operation, attempt=1, current_stage="BUILD", status="BUILDING")
    _, progress = service._stage_control(operation, attempt=1, stage="BUILD")
    events = [
        {"phase": "BUILD_NATIVE_QLIB_APPEND", "dataset": "daily_bin", "instrument_count": 4927},
        {"phase": "BUILD_NATIVE_QLIB_APPEND", "frequency": "day", "completed_instruments": 4927,
         "total_instruments": 4927, "completed_feature_files": 59124, "elapsed_seconds": 2.0,
         "instruments_per_second": 2463.5},
        {"phase": "BUILD_NATIVE_QLIB_APPEND_DONE", "dataset": "daily_bin", "instrument_count": 4927},
    ]
    for event in events:
        progress(event)
    state = service.status(operation)
    assert state["stage_progress"]["completed_feature_files"] == 59124
    assert state["stage_progress"]["component_elapsed_seconds"] == 2.0
    progress({"phase": "BUILD_NATIVE_QLIB_APPEND", "dataset": "minute_bin", "instrument_count": 4915})
    assert service.status(operation)["stage_progress"]["completed_instruments"] is None
    progress({"phase": "FACTOR_MONTH_APPEND", "dataset": "daily_pv", "inherited_rows_serialized": 0,
              "inherited_bytes_copied": 123, "month_rows_written": 103128})
    progress({"phase": "FACTOR_ROLLING_SEED", "dataset": "moneyflow", "physical_rows_read": 19,
              "indexed_tail_requests": 1})
    assert service.status(operation)["stage_progress"]["month_rows_written"] is None
    assert service.status(operation)["status"] == "BUILDING"
    assert not any(service.status(operation)["checkpoints"].values())


def test_registered_source_control_is_wired_through_real_service(tmp_path):
    from types import SimpleNamespace
    from backend.services.dataset_release.monthly_worker import RegisteredMonthlyPipeline

    def produce(context):
        context.progress({"phase": "PRIVATE_SOURCE", "rows_validated": 1000})
        service.cancel(context.operation_id)
        context.checkpoint()
        pytest.fail("cancelled source must not return evidence")

    pipeline = RegisteredMonthlyPipeline(
        {stage: SimpleNamespace(produce=produce, producer_id="fixture", producer_version="1") for stage in STAGES},
        artifact_roots=(tmp_path,),
    )
    service = _service(tmp_path, pipeline)
    operation = service.submit(_request())["operation_id"]
    assert service.run(operation)["status"] == "CANCELLED"
    assert not any(service.status(operation)["checkpoints"].values())


def test_cancel_race_before_checkpoint_publication_is_not_success(tmp_path, monkeypatch):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())["operation_id"]
    original = service.store.write_checkpoint

    def cancel_before_write(*args, **kwargs):
        service.cancel(operation)
        return original(*args, **kwargs)

    monkeypatch.setattr(service.store, "write_checkpoint", cancel_before_write)
    assert service.run(operation)["status"] == "CANCELLED"
    assert not any(service.status(operation)["checkpoints"].values())


def test_busy_writer_preserves_operation_and_releases_only_owned_lock(tmp_path: Path) -> None:
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]
    before = service.status(operation_id)
    lock = service.store.operation_root(operation_id) / ".writer.lock"
    with monthly_subject._exclusive_lock(lock):
        for _ in range(2):
            with pytest.raises(MonthlyReleaseError) as raised:
                service.run(operation_id)
            assert raised.value.code == "MONTHLY_RELEASE_BUSY"
            assert raised.value.retryable is True
            assert service.status(operation_id) == before
            assert pipeline.calls == []
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    assert pipeline.calls == list(STAGES)


@pytest.mark.parametrize("error_number", [errno.EIO, errno.EBADF])
def test_writer_io_failure_is_not_busy_and_never_unlocks_unowned_handle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error_number: int
) -> None:
    module_name, method = ("msvcrt", "locking") if monthly_subject.os.name == "nt" else ("fcntl", "flock")
    module = importlib.import_module(module_name)
    attempts = []
    failure = OSError(error_number, "real writer I/O failure")

    def fail(*args: Any) -> None:
        attempts.append(args)
        raise failure

    monkeypatch.setattr(module, method, fail)
    with pytest.raises(OSError) as raised:
        with monthly_subject._exclusive_lock(tmp_path / "writer.lock", blocking=False):
            pytest.fail("unowned lock entered")
    assert raised.value is failure
    assert len(attempts) == 1


def test_writer_open_permission_failure_is_not_busy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lock = tmp_path / "writer.lock"
    original_open = Path.open
    failure = PermissionError(errno.EACCES, "writer file access denied")

    def open_path(path: Path, *args: Any, **kwargs: Any):
        if path == lock:
            raise failure
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_path)
    with pytest.raises(PermissionError) as raised:
        with monthly_subject._exclusive_lock(lock, blocking=False):
            pytest.fail("inaccessible writer entered")
    assert raised.value is failure


def test_source_blocked_waits_for_explicit_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]
    producer = pipeline.run_stage

    def blocked(**kwargs: Any) -> Mapping[str, Any]:
        pipeline.calls.append(str(kwargs["stage"]))
        raise MonthlyReleaseSourceBlocked("PIT cutoff is stale", context={"reason_code": "BLOCKED_PIT_STATE_NOT_READY"})

    monkeypatch.setattr(pipeline, "run_stage", blocked)
    worker = MonthlyReleaseWorker(service)
    first = worker.run_once()
    assert first is not None and first["status"] == "SOURCE_BLOCKED"
    for _ in range(10):
        assert worker.run_once() is None
    assert service.run(operation_id) == first  # A stale queue observation cannot bypass resume.
    assert pipeline.calls == ["SOURCE"]
    assert service.store.pending_operation_ids() == ()
    service.allowed_cutoff_resolver = lambda: date(2026, 10, 30)
    with pytest.raises(MonthlyReleaseConflict, match="another monthly operation"):
        service.submit(MonthlyReleaseRequest(date(2026, 10, 30), "qe_hmm_full_v2", "october"))
    monkeypatch.setattr(pipeline, "run_stage", producer)
    assert service.resume(operation_id)["status"] == "PLANNED"
    assert service.store.pending_operation_ids() == (operation_id,)
    final = worker.run_once()
    assert final is not None and final["status"] == "READY_TO_ACTIVATE"
    assert final["attempt"] == first["attempt"] + 1
    assert pipeline.calls.count("SOURCE") == 2


@pytest.mark.parametrize("cancel_during_failure", [False, True])
def test_blocked_cancel_finishes_without_another_source_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_during_failure: bool
) -> None:
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]

    def blocked(**kwargs: Any) -> Mapping[str, Any]:
        pipeline.calls.append(str(kwargs["stage"]))
        if cancel_during_failure:
            service.cancel(operation_id)
        raise MonthlyReleaseSourceBlocked("source unavailable")

    monkeypatch.setattr(pipeline, "run_stage", blocked)
    worker = MonthlyReleaseWorker(service)
    first = worker.run_once()
    assert first is not None and first["status"] == "SOURCE_BLOCKED"
    if cancel_during_failure:
        assert worker.run_once()["status"] == "CANCELLED"
    else:
        assert service.cancel(operation_id)["status"] == "CANCELLED"
    assert worker.run_once() is None
    assert service.status(operation_id)["attempt"] == first["attempt"]
    assert pipeline.calls == ["SOURCE"]
    assert service.resume(operation_id)["status"] == "PLANNED"


def _activate_ready(service: MonthlyReleaseService, operation_id: str, *, verify_after=None):
    plan = service.store.read_plan(operation_id)
    auth_root = service.store.root / "authorizations"
    auth_root.mkdir(exist_ok=True)
    authorization_id = "dsauth_" + "e" * 32
    auth_path = auth_root / f"{authorization_id}.json"
    if not auth_path.exists():
        _authorization(auth_path, authorization_id=authorization_id, operation_id=operation_id,
                       action="ACTIVATE", principal="operator", cutoff=plan["target_cutoff"],
                       predecessor=plan["predecessor"]["profile_sha256"],
                       target=_sha(Path(plan["profile_candidate"])))
    return service.activate(operation_id, authorization_store=ActionAuthorizationStore(auth_root),
                            authorization_ref=authorization_id, principal="operator",
                            verify_after=verify_after or (lambda ready: {
                                "status": "PASS", "dataset_manifest_sha256": ready["dataset_manifest_sha256"]}))


@pytest.mark.parametrize("overrides", [
    {"rule_version": "legacy"}, {"activation_generation": 0},
    {"coverage_end": date(2026, 8, 31)},
])
def test_activation_rejects_mixed_runtime_pit_before_profile_cas(tmp_path: Path, overrides) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    before = service.active_profile.read_bytes()
    service.pit_authority_resolver = lambda: _runtime_pit(**overrides)
    with pytest.raises(MonthlyReleaseError, match="PIT"):
        _activate_ready(service, operation_id)
    assert service.active_profile.read_bytes() == before
    assert service.store.read_state(operation_id)["status"] == "READY_TO_ACTIVATE"


@pytest.mark.parametrize("evidence", [
    "direct_monthly_state.json", "qe_dataset_manifest.json", "components/factor_h5_static_candidate_v2/meta.json",
])
def test_activation_rechecks_deferred_evidence_after_staging(tmp_path, monkeypatch, evidence):
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    candidate = Path(service.store.read_plan(operation_id)["candidate_root"])
    before = service.active_profile.read_bytes()
    original_hash = monthly_subject._file_sha256
    original_replace = monthly_subject.os.replace
    replacements = []

    def inject_after_hash(path):
        digest = original_hash(path)
        if path.name.startswith(f".{service.active_profile.name}.") and path.suffix == ".tmp":
            _canonical(candidate / evidence, {"status": "LOCAL_VALIDATED", "activatable": False})
        return digest

    def record_replace(source, target):
        if Path(target) == service.active_profile:
            replacements.append(source)
        return original_replace(source, target)

    monkeypatch.setattr(monthly_subject, "_file_sha256", inject_after_hash)
    monkeypatch.setattr(monthly_subject.os, "replace", record_replace)
    with pytest.raises(MonthlyReleaseConflict, match="LOCAL_VALIDATE"):
        _activate_ready(service, operation_id)
    assert replacements == []
    assert service.active_profile.read_bytes() == before


def test_activation_readback_detects_policy_generation_drift(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"

    def drift(ready):
        service.pit_authority_resolver = lambda: _runtime_pit(activation_generation=2)
        return {"status": "PASS", "dataset_manifest_sha256": ready["dataset_manifest_sha256"]}

    assert _activate_ready(service, operation_id, verify_after=drift)["status"] == "ACTIVATED_VERIFY_FAILED"
    service.pit_authority_resolver = _runtime_pit
    assert _activate_ready(service, operation_id)["status"] == "ACTIVATED_VERIFIED"
    receipt = json.loads((service.store.operation_root(operation_id) / "receipts/activation.json").read_text())
    assert receipt["apply_state"] == "ALREADY_APPLIED"
    assert receipt["runtime_pit_policy"]["activation_generation"] == 1


def test_activation_allows_same_policy_watermark_extension(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"

    def advance(ready):
        service.pit_authority_resolver = lambda: _runtime_pit(
            coverage_end=date(2026, 10, 19), state_source_digest="c" * 64)
        return {"status": "PASS", "dataset_manifest_sha256": ready["dataset_manifest_sha256"]}

    assert _activate_ready(service, operation_id, verify_after=advance)["status"] == "ACTIVATED_VERIFIED"


def test_activation_requires_exact_authorization_and_supports_safe_rollback(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    auth_root = (tmp_path / "authorizations").absolute()
    auth_root.mkdir()
    auth_store = ActionAuthorizationStore(auth_root)
    with pytest.raises(MonthlyReleaseAuthorizationError):
        service.activate(
            operation_id,
            authorization_store=auth_store,
            authorization_ref="anything",
            principal="operator",
            verify_after=lambda ready: {},
        )

    plan = service.store.read_plan(operation_id)
    candidate_profile = Path(plan["profile_candidate"])
    activate_id = "dsauth_" + "1" * 32
    _authorization(
        auth_root / f"{activate_id}.json",
        authorization_id=activate_id,
        operation_id=operation_id,
        action="ACTIVATE",
        principal="operator",
        cutoff=plan["target_cutoff"],
        predecessor=plan["predecessor"]["profile_sha256"],
        target=_sha(candidate_profile),
    )
    activated = service.activate(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=activate_id,
        principal="operator",
        verify_after=lambda ready: {
            "status": "PASS",
            "dataset_manifest_sha256": ready["dataset_manifest_sha256"],
        },
    )
    assert activated["status"] == "ACTIVATED_VERIFIED"

    rollback_id = "dsauth_" + "2" * 32
    previous = service.store.operation_root(operation_id) / "receipts" / "previous-profile.json"
    _authorization(
        auth_root / f"{rollback_id}.json",
        authorization_id=rollback_id,
        operation_id=operation_id,
        action="ROLLBACK",
        principal="operator",
        cutoff=plan["target_cutoff"],
        predecessor=_sha(service.active_profile),
        target=_sha(previous),
    )
    receipt = service.rollback(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=rollback_id,
        principal="operator",
        verify_after=lambda predecessor: {"profile_sha256": _sha(service.active_profile)},
    )
    assert receipt["referenced_releases_deleted"] is False
    assert _sha(service.active_profile) == plan["predecessor"]["profile_sha256"]


def test_activation_rejects_profile_mutation_after_ready(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    plan = service.store.read_plan(operation_id)
    Path(plan["profile_candidate"]).write_text("{}\n", encoding="utf-8")
    auth_root = (tmp_path / "authorizations").absolute()
    auth_root.mkdir()
    with pytest.raises(MonthlyReleaseConflict, match="changed after the READY"):
        service.activate(
            operation_id,
            authorization_store=ActionAuthorizationStore(auth_root),
            authorization_ref="dsauth_" + "1" * 32,
            principal="operator",
            verify_after=lambda ready: ready,
        )


def test_activation_readback_failure_retries_without_second_profile_switch(
    tmp_path: Path,
) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    plan = service.store.read_plan(operation_id)
    auth_root = (tmp_path / "authorizations").absolute()
    auth_root.mkdir()
    auth_store = ActionAuthorizationStore(auth_root)
    authorization_id = "dsauth_" + "6" * 32
    candidate_sha = _sha(Path(plan["profile_candidate"]))
    _authorization(
        auth_root / f"{authorization_id}.json",
        authorization_id=authorization_id,
        operation_id=operation_id,
        action="ACTIVATE",
        principal="operator",
        cutoff=plan["target_cutoff"],
        predecessor=plan["predecessor"]["profile_sha256"],
        target=candidate_sha,
    )

    failed = service.activate(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=authorization_id,
        principal="operator",
        verify_after=lambda _ready: {"status": "FAIL"},
    )
    assert failed["status"] == "ACTIVATED_VERIFY_FAILED"
    assert _sha(service.active_profile) == candidate_sha

    recovered = service.activate(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=authorization_id,
        principal="operator",
        verify_after=lambda ready: {
            "status": "PASS",
            "dataset_manifest_sha256": ready["dataset_manifest_sha256"],
        },
    )
    activation = json.loads(
        (
            service.store.operation_root(operation_id)
            / "receipts"
            / "activation.json"
        ).read_text(encoding="utf-8")
    )
    assert recovered["status"] == "ACTIVATED_VERIFIED"
    assert activation["apply_state"] == "ALREADY_APPLIED"
    assert activation["readback_state"] == "PASS"
    assert _sha(service.active_profile) == candidate_sha


def test_rollback_readback_failure_is_durable_and_retryable(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    plan = service.store.read_plan(operation_id)
    auth_root = (tmp_path / "authorizations").absolute()
    auth_root.mkdir()
    auth_store = ActionAuthorizationStore(auth_root)
    activate_id = "dsauth_" + "3" * 32
    _authorization(
        auth_root / f"{activate_id}.json",
        authorization_id=activate_id,
        operation_id=operation_id,
        action="ACTIVATE",
        principal="operator",
        cutoff=plan["target_cutoff"],
        predecessor=plan["predecessor"]["profile_sha256"],
        target=_sha(Path(plan["profile_candidate"])),
    )
    service.activate(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=activate_id,
        principal="operator",
        verify_after=lambda ready: {
            "status": "PASS",
            "dataset_manifest_sha256": ready["dataset_manifest_sha256"],
        },
    )
    previous = service.store.operation_root(operation_id) / "receipts" / "previous-profile.json"
    rollback_id = "dsauth_" + "4" * 32
    _authorization(
        auth_root / f"{rollback_id}.json",
        authorization_id=rollback_id,
        operation_id=operation_id,
        action="ROLLBACK",
        principal="operator",
        cutoff=plan["target_cutoff"],
        predecessor=_sha(service.active_profile),
        target=_sha(previous),
    )
    failed = service.rollback(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=rollback_id,
        principal="operator",
        verify_after=lambda _predecessor: {"profile_sha256": "0" * 64},
    )
    assert failed["status"] == "ROLLBACK_VERIFY_FAILED"
    assert _sha(service.active_profile) == _sha(previous)

    receipt = service.rollback(
        operation_id,
        authorization_store=auth_store,
        authorization_ref=rollback_id,
        principal="operator",
        verify_after=lambda _predecessor: {"profile_sha256": _sha(service.active_profile)},
    )
    assert receipt["apply_state"] == "ALREADY_APPLIED"
    assert receipt["readback_state"] == "PASS"
    assert service.status(operation_id)["status"] == "ROLLBACK_VERIFIED"


def test_worker_recovers_ready_auto_activation_after_stage_process_exit(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    authorization_id = "dsauth_" + "5" * 32
    request = MonthlyReleaseRequest(
        target_cutoff=date(2026, 9, 30),
        product_profile="qe_hmm_full_v2",
        idempotency_key="monthly-auto-202609",
        activation_mode="activate_when_ready",
        activation_authorization_ref=authorization_id,
    )
    operation_id = service.submit(request, principal="dataset-operator:test")["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    assert operation_id in service.store.pending_operation_ids()
    plan = service.store.read_plan(operation_id)
    auth_root = (tmp_path / "authorizations").absolute()
    auth_root.mkdir()
    _authorization(
        auth_root / f"{authorization_id}.json",
        authorization_id=authorization_id,
        operation_id=operation_id,
        action="ACTIVATE",
        principal="dataset-operator:test",
        cutoff=plan["target_cutoff"],
        predecessor=plan["predecessor"]["profile_sha256"],
        target=_sha(Path(plan["profile_candidate"])),
    )
    result = MonthlyReleaseWorker(
        service,
        authorization_store=ActionAuthorizationStore(auth_root),
        activation_verifier=lambda ready: {
            "status": "PASS",
            "dataset_manifest_sha256": ready["dataset_manifest_sha256"],
        },
    ).run_once()
    assert result is not None
    assert result["status"] == "ACTIVATED_VERIFIED"


def test_complete_run_has_all_six_durable_stage_receipts(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline())
    operation_id = service.submit(_request())["operation_id"]
    assert service.run(operation_id)["status"] == "READY_TO_ACTIVATE"
    assert all(service.store.read_checkpoint(operation_id, stage) for stage in STAGES)

    ready = json.loads(
        (
            service.store.operation_root(operation_id) / "receipts" / "ready.json"
        ).read_text(encoding="utf-8")
    )
    assert set(ready["telemetry"]) == set(STAGES)
    assert ready["database_write_performed"] is False
    assert ready["production_ddl_performed"] is False
    assert ready["production_dml_performed"] is False
    assert ready["candidate_write_performed"] is True
    assert ready["candidate_deployed"] is True
    assert ready["training_or_experiment"] is False
    assert ready["runtime_action_performed"] is False
    assert ready["active_profile_write"] is False


def test_checkpoint_binds_explicit_registered_producer_digest(tmp_path: Path) -> None:
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    operation_id = service.submit(_request())["operation_id"]
    request = service.store.read_request(operation_id)
    plan = service.store.read_plan(operation_id)
    producer_digest = "c" * 64
    receipt = pipeline.run_stage(
        stage="SOURCE",
        operation_id=operation_id,
        attempt=1,
        request=request,
        plan=plan,
        prior_receipts={},
    )
    service.store.write_checkpoint(
        operation_id,
        stage="SOURCE",
        attempt=1,
        receipt=receipt,
        request_digest=request["semantic_digest"],
        plan_digest="d" * 64,
        input_set_digest="e" * 64,
        producer_digest=producer_digest,
    )
    assert service.store.read_checkpoint(
        operation_id,
        "SOURCE",
        producer_digest=producer_digest,
    ) is not None
    assert service.store.read_checkpoint(
        operation_id,
        "SOURCE",
        producer_digest="f" * 64,
    ) is None


def test_release_closure_failure_is_durable_instead_of_crashing_worker(tmp_path: Path) -> None:
    service = _service(tmp_path, Pipeline(corrupt_profile_at_close=True))
    operation_id = service.submit(_request())["operation_id"]
    state = service.run(operation_id)
    assert state["status"] == "FAILED"
    assert state["current_stage"] == "RELEASE_CLOSURE"
    assert state["last_error"]["code"] == "MONTHLY_RELEASE_NOT_READY"


def test_ready_correction_retains_source_and_does_not_reuse_ready(tmp_path: Path):
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    operation = service.submit(_request())['operation_id']
    assert service.run(operation)['status'] == 'READY_TO_ACTIVATE'
    root = service.store.operation_root(operation)
    source = (root / 'checkpoints/source.json').read_bytes()
    active = service.active_profile.read_bytes()
    original_plan = service.store.read_plan(operation)
    target = Path(original_plan['candidate_root'])
    baseline_manifest = json.dumps({'dataset_manifest_sha256': pipeline.manifest})
    (target / 'qe_dataset_manifest.json').write_text(baseline_manifest, encoding='utf-8')

    result = service.prepare_ready_correction(operation, principal='data-owner')

    assert result['status'] == 'CORRECTION_PREPARED'
    plan = service.store.read_plan(operation)
    assert plan['candidate_root'] != original_plan['candidate_root']
    assert service.active_profile.read_bytes() == active
    assert (root / 'checkpoints/source.json').read_bytes() == source
    assert service.store.read_state(operation)['status'] == 'FAILED'
    assert service.store.read_checkpoint(operation, 'BUILD') is None
    assert (target / 'qe_dataset_manifest.json').read_text() == baseline_manifest
    assert service.prepare_ready_correction(operation, principal='data-owner') == result
    service.resume(operation)
    pipeline.calls.clear()
    assert service.run(operation)['status'] == 'READY_TO_ACTIVATE'
    assert pipeline.calls == ['BUILD', 'DERIVE', 'LOCAL_VALIDATE', 'DEPLOY', 'CONSUMER_VALIDATE']
    assert (root / 'checkpoints/source.json').read_bytes() == source


def test_ready_correction_rejects_non_ready_without_mutation(tmp_path: Path):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())['operation_id']
    before = service.store.read_plan(operation)
    with pytest.raises(MonthlyReleaseConflict):
        service.prepare_ready_correction(operation, principal='data-owner')
    assert service.store.read_plan(operation) == before


def test_correction_rejects_different_completed_manifest_without_retiring_evidence(tmp_path):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())['operation_id']
    service.run(operation)
    plan = service.store.read_plan(operation)
    target = Path(plan['candidate_root'])
    (target / 'qe_dataset_manifest.json').write_text(json.dumps({'dataset_manifest_sha256': 'f' * 64}))
    with pytest.raises(MonthlyReleaseConflict, match='completed BUILD'):
        service.prepare_ready_correction(operation, principal='operator')
    assert service.store.read_plan(operation) == plan
    assert service.store.read_checkpoint(operation, 'BUILD') is not None
    assert service.store.read_state(operation)['status'] == 'READY_TO_ACTIVATE'


@pytest.mark.parametrize('crash', [False, True])
def test_completed_exports_seed_is_private_metadata_and_reuses_all_writers(tmp_path, monkeypatch, crash):
    release = tmp_path / 'releases'
    base = release / 'old'
    base.mkdir(parents=True)
    for name in ('daily_bin', 'minute_bin', 'factor_bundle'):
        (base / name).mkdir()
        (base / name / 'data.bin').write_bytes(b'unchanged-market-data')
        (base / name / 'meta_export.json').write_text('{}')
    cas = _cas(tmp_path)
    refs = {name: cas.put_json({'stage': name, 'status': 'PASS'}).as_dict()
            for name in ('prepare', 'qlib_dump_daily', 'qlib_dump_minute', 'finalize_bins')}
    operation_id = 'dmr_' + '1' * 32
    (base / 'reports').mkdir()
    evidence = base / 'reports/monthly_candidate_build_evidence.json'
    evidence.write_text(json.dumps({'operation_id': operation_id, 'source_bundle_sha256': 'a' * 64,
                                   'stage_refs': refs}))
    manifest = base / 'qe_dataset_manifest.json'
    manifest.write_text(json.dumps({'components': {'build': {'path': 'reports/monthly_candidate_build_evidence.json',
        'sha256': hashlib.sha256(evidence.read_bytes()).hexdigest(), 'size': evidence.stat().st_size}}}))
    plan = {'candidate_root': str(release / 'corrected'), 'release_id': 'shared', 'target_cutoff': '2026-09-30',
            'predecessor': {}, 'monthly_ready_correction': {'base_plan': {'candidate_root': str(base)},
            'base_manifest_ref': {'sha256': hashlib.sha256(manifest.read_bytes()).hexdigest()}}}
    context = SimpleNamespace(operation_id=operation_id, attempt=3, plan=plan,
                              checkpoint=lambda: None, progress=lambda _: None)
    compiled = SimpleNamespace(source_bundle_sha256='a' * 64, physical_plan={'action_plan_digest': 'b' * 64})
    staging = release / '.staging' / f'.corrected.{operation_id}.attempt-3.building'

    if crash:
        original_link = os.link
        calls = []
        def interrupted_link(source, target):
            if calls:
                raise OSError('injected seed interruption')
            calls.append(str(source))
            original_link(source, target)
        monkeypatch.setattr(os, 'link', interrupted_link)
        with pytest.raises(OSError, match='injected seed'):
            seed_completed_exports(context=context, staging_root=staging, compiled=compiled, cas=cas)
        monkeypatch.setattr(os, 'link', original_link)
        context.attempt = 4
    default = staging.with_name(staging.name.replace('attempt-3', f'attempt-{context.attempt}'))
    assert seed_completed_exports(context=context, staging_root=default, compiled=compiled, cas=cas)
    assert retained_staging_root(context, compiled, release, staging) == staging
    resume = MonthlyBuildResume(context=context, compiled=compiled, release_root=release,
                                staging_root=staging, cas=cas)
    assert set(resume.record['steps']) == {'prepare', 'qlib_dump_daily', 'qlib_dump_minute', 'finalize-bins'}
    assert os.path.samefile(base / 'minute_bin/data.bin', staging / 'minute_bin/data.bin')
    assert not os.path.samefile(base / 'minute_bin/meta_export.json', staging / 'minute_bin/meta_export.json')
    replacement = staging / 'replacement.bin'
    replacement.write_bytes(b'exact-repair')
    os.replace(replacement, staging / 'minute_bin/data.bin')
    assert (base / 'minute_bin/data.bin').read_bytes() == b'unchanged-market-data'


def test_preparation_can_recover_after_plan_commit_interruption(tmp_path, monkeypatch):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())['operation_id']
    service.run(operation)
    target = Path(service.store.read_plan(operation)['candidate_root'])
    (target / 'qe_dataset_manifest.json').write_text(json.dumps({'dataset_manifest_sha256': service.pipeline.manifest}))
    original = service.store.replace_plan

    def interrupted(*args, **kwargs):
        original(*args, **kwargs)
        raise OSError('interrupted after durable plan')

    monkeypatch.setattr(service.store, 'replace_plan', interrupted)
    with pytest.raises(OSError):
        service.prepare_ready_correction(operation, principal='data-owner')
    monkeypatch.setattr(service.store, 'replace_plan', original)
    result = service.prepare_ready_correction(operation, principal='data-owner')
    assert service.store.read_state(operation)['status'] == 'FAILED'
    assert service.store.read_plan(operation)['candidate_root'] == result['candidate_root']
    assert service.store.read_checkpoint(operation, 'BUILD') is None


def test_correction_cas_and_rollback_use_current_active_not_physical_parent(tmp_path):
    service = _service(tmp_path, Pipeline())
    operation = service.submit(_request())['operation_id']
    service.run(operation)
    base = service.store.read_plan(operation)
    target = Path(base['candidate_root'])
    (target / 'qe_dataset_manifest.json').write_text(json.dumps({'dataset_manifest_sha256': service.pipeline.manifest}))
    # An independently published August repair advanced the default meanwhile.
    current = json.loads(service.active_profile.read_bytes())
    current['generation'] = 'august-repaired'
    service.active_profile.write_text(json.dumps(current))
    previous = service.active_profile.read_bytes()
    service.prepare_ready_correction(operation, principal='operator')
    plan = service.store.read_plan(operation)
    assert plan['predecessor'] == base['predecessor']
    assert plan['activation_predecessor']['profile_sha256'] == hashlib.sha256(previous).hexdigest()
    service.resume(operation)
    service.run(operation)
    auth_root = tmp_path / 'auth'
    auth_root.mkdir()
    store = ActionAuthorizationStore(auth_root)
    authorization = service.issue_action_authorization(operation, authorization_store=store,
                                                       action='ACTIVATE', principal='operator')
    issued = json.loads((auth_root / (authorization['authorization_id'] + '.json')).read_bytes())
    assert issued['predecessor_profile_sha256'] == _sha(service.active_profile)
    result = service.activate(operation, authorization_store=store,
        authorization_ref=authorization['authorization_id'], principal='operator',
        verify_after=lambda ready: {'status': 'PASS', 'dataset_manifest_sha256': ready['dataset_manifest_sha256']})
    assert result['status'] == 'ACTIVATED_VERIFIED'
    rollback_id = 'dsauth_' + '2' * 32
    _authorization(auth_root / f'{rollback_id}.json', authorization_id=rollback_id, operation_id=operation,
        action='ROLLBACK', principal='operator', cutoff=plan['target_cutoff'],
        predecessor=_sha(service.active_profile), target=hashlib.sha256(previous).hexdigest())
    service.rollback(operation, authorization_store=store, authorization_ref=rollback_id,
        principal='operator', verify_after=lambda _: {'profile_sha256': _sha(service.active_profile)})
    assert service.active_profile.read_bytes() == previous


def test_ready_correction_reuses_native_bins_but_repeats_consumer_validation(tmp_path, monkeypatch):
    from backend.services.dataset_release import monthly_mature_build_runner as subject
    runner, context, initial, compiled, operation, _, _ = _native_month_fixture(tmp_path)
    captured = {}
    class Finalizer(_Finalizer):
        def execute(self, **kwargs):
            captured.update(kwargs['stage_refs'])
            return super().execute(**kwargs)
    runner = replace(runner, finalizer=Finalizer())
    def first(invocation):
        value = {'schema_version': 'dataset_release_build_stage_result_v1', 'stage': invocation.stage, 'status': 'PASS'}
        if invocation.stage == 'prepare':
            value['qlib_dump_operations'] = [operation]
        return value
    monkeypatch.setattr(subject, 'run_build_stage', first)
    runner.execute(context=context, staging_root=initial, compiled=compiled)
    base = tmp_path / 'complete'
    initial.rename(base)
    (base / 'reports').mkdir()
    evidence = base / 'reports/monthly_candidate_build_evidence.json'
    evidence.write_text(json.dumps({'operation_id': context.operation_id, 'source_bundle_sha256': compiled.source_bundle_sha256,
                                   'stage_refs': {name: ref.as_dict() for name, ref in captured.items()}}))
    manifest = base / 'qe_dataset_manifest.json'
    manifest.write_text(json.dumps({'components': {'evidence': {'path': 'reports/monthly_candidate_build_evidence.json',
        'size': evidence.stat().st_size, 'sha256': _sha(evidence)}}}))
    corrected = replace(context, attempt=3, plan={**context.plan, 'candidate_root': str(tmp_path / 'corrected'),
        'monthly_ready_correction': {'base_plan': {'candidate_root': str(base)}, 'base_manifest_ref': {'sha256': _sha(manifest)}}})
    staging = tmp_path / '.staging' / f'.corrected.{context.operation_id}.attempt-3.building'
    seed_completed_exports(context=corrected, staging_root=staging, compiled=compiled, cas=runner.cas)
    calls = []
    def validate(invocation):
        calls.append(invocation.stage)
        assert invocation.stage == 'validate'
        return {'schema_version': 'dataset_release_build_stage_result_v1', 'stage': 'validate', 'status': 'PASS'}
    monkeypatch.setattr(subject, 'run_build_stage', validate)
    monkeypatch.setattr(subject.MatureMonthlyPhysicalBuildRunner, '_append_inherited_month',
                        lambda *a, **k: pytest.fail('completed native BIN was re-exported'))
    before = (base / 'daily_bin/qlib/features/000001.sz/close.day.bin').read_bytes()
    runner.execute(context=corrected, staging_root=staging, compiled=compiled)
    assert calls == ['validate']
    assert (staging / 'daily_bin/qlib/features/000001.sz/close.day.bin').read_bytes() == before
    assert (base / 'daily_bin/qlib/features/000001.sz/close.day.bin').read_bytes() == before


def test_minute_correction_extends_only_exact_ready_base(tmp_path):
    from backend.tests.dataset_release.test_monthly_build_resume import prepared, facts, CODE, DAY
    from backend.services.dataset_release import monthly_minute_repair as subject
    from backend.services.dataset_release.monthly_build_resume import MonthlyBuildResumeError, _atomic
    import numpy as np
    resume, finalized, original = prepared(tmp_path)
    provider = resume.root / 'minute_bin/qlib'
    first_rows = facts()
    next_day = '2026-08-19' if DAY != '2026-08-19' else '2026-08-20'
    second_rows = [{**r, 'trade_time': next_day + r['trade_time'][10:]} for r in first_rows]
    (provider / 'calendars/1min.txt').write_text('\n'.join(r['trade_time'] for r in first_rows + second_rows) + '\n')
    daily = resume.root / 'daily_bin/qlib'
    (daily / 'calendars/day.txt').write_text(DAY + '\n' + next_day + '\n')
    for field in subject.QLIB_STOCK_FIELDS:
        np.array([0, *([np.nan] * 480)], dtype='<f4').tofile(provider / f'features/{CODE.lower()}/{field}.1min.bin')
    first = subject.apply_minute_corrections(resume, finalized=finalized, cas=resume.cas, plan=original)
    authority = {'schema_version': subject.SCHEMA, 'facts': second_rows, 'row_count': 240, 'stock_dates': 1}
    binding = {**original[subject.BINDING], 'authority_ref': resume.cas.put_json(authority).as_dict()}
    plan = {**original, subject.BINDING: binding}
    with pytest.raises(MonthlyBuildResumeError, match='completed base'):
        subject.apply_minute_corrections(resume, finalized=first, cas=resume.cas, plan=plan)
    plan['monthly_ready_correction'] = {'base_plan': original}
    second = subject.apply_minute_corrections(resume, finalized=first, cas=resume.cas, plan=plan)
    materialized = resume.cas.get_json(resume.cas.get_json(second['finalize_receipt_ref'])['minute_receipt_ref'])
    assert materialized['minute_correction']['previous_correction_ref']
    assert len(subject.correction_pins(materialized, provider=provider, cas=resume.cas)) == 12
    assert np.isfinite(np.fromfile(provider / f'features/{CODE.lower()}/close.1min.bin', dtype='<f4')).all()
    _atomic(resume.path, resume.record)
    assert subject.apply_minute_corrections(resume, finalized=second, cas=resume.cas, plan=plan) == second


def test_prepare_correction_route_uses_shared_operator_identity(tmp_path):
    from backend.tests.routers.test_monthly_dataset_releases import _client
    from backend.routers import monthly_dataset_releases as api
    client, _, app = _client(tmp_path)
    calls = []
    def prepare(operation, *, principal):
        calls.append((operation, principal))
        return {'status': 'CORRECTION_PREPARED', 'activation_authorized': False}
    app.dependency_overrides[api.get_monthly_release_service] = lambda: SimpleNamespace(prepare_ready_correction=prepare)
    response = client.post('/api/v1/qlib/monthly-releases/dmr_' + '1' * 32 + '/prepare-correction', json={})
    assert response.status_code == 200
    assert calls == [('dmr_' + '1' * 32, 'dataset-operator:test')]
    assert response.json()['data']['activation_authorized'] is False


def test_ready_correction_never_inherits_old_automatic_activation(tmp_path):
    service = _service(tmp_path, Pipeline())
    request = replace(_request(), activation_mode='activate_when_ready', activation_authorization_ref='dsauth_' + '1' * 32)
    operation = service.submit(request)['operation_id']
    service.run(operation)
    target = Path(service.store.read_plan(operation)['candidate_root'])
    (target / 'qe_dataset_manifest.json').write_text(json.dumps({'dataset_manifest_sha256': service.pipeline.manifest}))
    active = service.active_profile.read_bytes()
    service.prepare_ready_correction(operation, principal='operator')
    service.resume(operation)
    result = MonthlyReleaseWorker(service).run_once()
    assert result['status'] == 'READY_TO_ACTIVATE'
    assert result['last_error'] is None
    assert service.active_profile.read_bytes() == active
    assert operation not in service.store.pending_operation_ids()


def _fact_digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _write_minute_fact_test_file(root, name, content):
    payload = content if isinstance(content, bytes) else canonical_json_bytes(content)
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return {"path": name, "sha256": _fact_digest(payload), "size": len(payload)}


def _fact_test_manifest(root, files, revision, source):
    value = dict(release_id="qe_hmm_full_v2_20261130", cutoff_trade_date="2026-11-30", revision=revision,
                 components=files, source_contract=source)
    value["deployment_content_sha256"] = _fact_digest(canonical_json_bytes(files))
    value["deployment_snapshot_id"] = value["release_id"] + "_" + value["deployment_content_sha256"][:16]
    value["dataset_manifest_sha256"] = _fact_digest(canonical_json_bytes(value))
    return value, _write_minute_fact_test_file(root, "qe_dataset_manifest.json", value)


@pytest.fixture
def amendment(tmp_path):
    base, target = tmp_path / "base", tmp_path / "target"
    code = "688651.SH"
    minute = "2026-07-21 14:40:00"
    base_files, new_files = {}, {}
    for layout in LAYOUTS:
        for relative, old, new in (
            ("calendars/1min.txt", b"2026-07-21 14:39:00\n2026-07-21 14:40:00\n", b"2026-07-21 14:39:00\n2026-07-21 14:40:00\n"),
            ("features/688651.sh/factor.1min.bin", pack("<fff", 0, 2, 2), pack("<fff", 0, 2, 2)),
            ("features/688651.sh/amount.1min.bin", pack("<fff", 0, 810, 80), pack("<fff", 0, 810, 80)),
            ("features/688651.sh/volume.1min.bin", pack("<fff", 0, 200, 0), pack("<fff", 0, 200, 2)),
        ):
            path = layout + "/" + relative
            base_files[path] = _write_minute_fact_test_file(base, path, old)
            new_files[path] = _write_minute_fact_test_file(target, path, new)
    before_layout = {"components": {"minute": _content_summary(base_files, prefix=LAYOUTS[0] + "/")}}
    before_layout["consumer_layout_digest"] = digest_named_fields(CONSUMER_LAYOUT_RECEIPT_SCHEMA, before_layout)
    base_files[LAYOUT] = _write_minute_fact_test_file(base, LAYOUT, before_layout)
    old, old_pin = _fact_test_manifest(base, base_files, "predecessor", {})
    profile_sha = "a" * 64
    witness_name = "provider-exact-shares.json"
    witness = _write_minute_fact_test_file(target, PREFIX + witness_name, {"params": {"ts_code": code, "freq": "1min"},
                    "rows": [{"ts_code": code, "trade_time": minute, "vol": 4, "amount": 80,
                              "open": 20, "high": 20, "low": 20, "close": 20}]})
    new_files[witness["path"]] = witness
    plan = _write_minute_fact_test_file(target, PREFIX + "source-plan-reused-wire-v2.json", {
        "schema_version": "aistock_exact_minute_fact_repair_v1", "active_manifest_sha256": old["dataset_manifest_sha256"],
        "facts": [{"before": {"ts_code": code, "trade_time": minute + "+08:00", "amount_li": 80000,
                              "volume_hand": 0, "volume_shares": None,
                              "open_li": 20000, "high_li": 20000, "low_li": 20000, "close_li": 20000},
                   "authority": {"file": witness_name, "sha256": witness["sha256"], "bytes": witness["size"],
                                 "format": "tushare_stk_mins_exact_shares"}}],
    })
    new_files[plan["path"]] = plan
    prod = _write_minute_fact_test_file(target, PREFIX + "production-readback-v2.json", {
        "status": "PASS", "target": "aistock.market.kline_minute_raw", "plan_sha256": plan["sha256"],
        "active_manifest_sha256": old["dataset_manifest_sha256"], "active_profile_sha256": profile_sha, "rows_verified": 1,
        "facts": [{"ts_code": code, "minute_end": minute + "+08:00", "before_amount_li": 80000, "after_amount_li": 80000,
                   "before_volume_shares": None, "after_volume_shares": 4, "volume_shares_source": "tushare_stk_mins",
                   "volume_shares_sha256": witness["sha256"]}],
    })
    new_files[prod["path"]] = prod
    patch = _write_minute_fact_test_file(target, PREFIX + "patch.json", {
        "schema_version": "aistock_private_november_minute_patch_v1", "base_manifest_sha256": old["dataset_manifest_sha256"],
        "base_active_profile_sha256": profile_sha, "source_production_readback_sha256": prod["sha256"],
        "source_plan_sha256": plan["sha256"], "keys": [{"symbol": code, "minute": minute, "raw_volume_shares": 4,
            "before": {"amount": 80, "volume": 0, "factor": 2}, "after": {"amount": 80, "volume": 2, "factor": 2}}],
    })
    new_files[patch["path"]] = patch
    preview = _write_minute_fact_test_file(target, PREFIX + "readback.json", {"status": "PASS", "patch_sha256": patch["sha256"], "verified_minutes": 1})
    new_files[preview["path"]] = preview
    repair = {"schema_version": SCHEMA, "predecessor_manifest_sha256": old["dataset_manifest_sha256"],
              "predecessor_manifest_file_sha256": old_pin["sha256"], "predecessor_profile_sha256": profile_sha,
              "patch_sha256": patch["sha256"], "verified_stock_minutes": 1}
    new_files[REPORT] = _write_minute_fact_test_file(target, REPORT, repair)
    after_layout = {"components": {"minute": _content_summary(new_files, prefix=LAYOUTS[0] + "/")}}
    after_layout["consumer_layout_digest"] = digest_named_fields(CONSUMER_LAYOUT_RECEIPT_SCHEMA, after_layout)
    new_files[LAYOUT] = _write_minute_fact_test_file(target, LAYOUT, after_layout)
    source = {"minute_fact_correction": {k: repair[k] for k in (
        "predecessor_manifest_sha256", "predecessor_manifest_file_sha256", "patch_sha256", "verified_stock_minutes")}}
    source["minute_fact_correction"]["amendment_sha256"] = new_files[REPORT]["sha256"]
    successor, new_pin = _fact_test_manifest(target, new_files, "successor", source)
    old_profile = dict(generation="before", components={"dataset_manifest_sha256": old["dataset_manifest_sha256"],
                         "dataset_manifest_file_sha256": old_pin["sha256"]},
                       controller_paths={"candidate_root": str(base)}, node_bindings={})
    new_profile = dict(generation="after", components={"dataset_manifest_sha256": successor["dataset_manifest_sha256"],
                         "dataset_manifest_file_sha256": new_pin["sha256"]},
                       controller_paths={"candidate_root": str(target)}, node_bindings={})
    proof = {"schema_version": READBACK, "status": "PASS", "patch_sha256": patch["sha256"],
             "dataset_manifest_sha256": successor["dataset_manifest_sha256"], "nodes": {"controller": {
                 "status": "PASS", "dataset_identity_complete": True, "root": str(target),
                 "dataset_manifest_sha256": successor["dataset_manifest_sha256"],
                 "dataset_manifest_file_sha256": new_pin["sha256"], "changed_binary_paths_verified": 2,
                 "layouts": {name: {"verified_minutes": 1, "values_sha256": "b"*64} for name in LAYOUTS}}}}
    _write_minute_fact_test_file(target, PROOF, proof)
    return {"predecessor_root": base, "predecessor_profile": old_profile, "predecessor_profile_sha256": profile_sha,
            "candidate": target, "profile": new_profile, "manifest": successor, "evidence": {SCHEMA: repair, READBACK: proof},
            "required_nodes": ("controller",)}


def test_exact_finite_volume_replacement(amendment):
    validate_minute_fact_adoption(**amendment)


def test_rejects_unapproved_neighbor_even_when_manifest_matches(amendment):
    base, target = amendment["predecessor_root"], amendment["candidate"]
    successor = amendment["manifest"]
    path = LAYOUTS[0] + "/features/688651.sh/volume.1min.bin"
    successor["components"][path] = _write_minute_fact_test_file(target, path, pack("<fff", 0, 999, 2))
    successor, _ = _fact_test_manifest(target, successor["components"], "successor", successor["source_contract"])
    with pytest.raises(ValueError, match="unexpected minute bytes"):
        validate_minute_fact_files(predecessor_root=base, candidate=target, manifest=successor,
                                   repair=amendment["evidence"][SCHEMA])


def test_rejects_node_receipt_for_other_root(amendment):
    proof = amendment["evidence"][READBACK]
    proof["nodes"]["controller"]["root"] = "somewhere else"
    _write_minute_fact_test_file(amendment["candidate"], PROOF, proof)
    with pytest.raises(ValueError, match="node identity differs"):
        validate_minute_fact_adoption(**amendment)


def test_rejects_vendor_witness_drift(amendment):
    _write_minute_fact_test_file(amendment["candidate"], PREFIX + "provider-exact-shares.json", {"vol": 5})
    with pytest.raises(ValueError, match="pin differs"):
        validate_minute_fact_adoption(**amendment)


def test_unknown_share_trade_history_uses_previous_clock_minute():
    from datetime import datetime
    from backend.services.dataset_release.monthly_minute_fact_adoption import _verify_trade_tick

    key = ("688680.SH", datetime(2026, 10, 8, 14, 36))
    original = {"close_li": 38090}
    row = {"Time": "2026-10-08T14:35:00+08:00", "Price": 38090, "Volume": 0}
    _verify_trade_tick({"code": 0, "data": {"List": [row]}}, key, original)
    with pytest.raises(ValueError, match="no matching trade"):
        _verify_trade_tick(
            {"code": 0, "data": {"List": [{**row, "Time": "2026-10-08T14:36:00+08:00"}]}},
            key, original,
        )


def test_daily_basic_valuation_only_fills_frozen_null_cells(tmp_path):
    import pandas as pd

    from backend.services.dataset_release.monthly_daily_basic_valuation import (
        FILES, readback_valuation_files, repair_valuation_files,
    )
    from backend.services.dataset_release.monthly_late_publication import file_pin

    day = "2026-08-28"
    index = pd.MultiIndex.from_tuples(
        [(pd.Timestamp(day), code) for code in ("000001.SZ", "000002.SZ", "000003.SZ")]
        + [(pd.Timestamp("2026-08-31"), "000002.SZ")],
        names=["datetime", "instrument"],
    )
    frame = pd.DataFrame({"db_pe": [20, np.nan, np.nan, np.nan], "db_ps": [2, np.nan, np.nan, 3],
                          "db_turnover_rate": [7, 8, 9, 10]}, dtype="float32", index=index)
    old = tmp_path / "old"
    old.mkdir()
    frame.to_hdf(old / FILES[0], key="data", format="table", data_columns=["datetime", "instrument"])
    frame.to_parquet(old / FILES[1])
    before = {name: file_pin(old / name) for name in FILES}
    facts = tmp_path / "facts.parquet"
    pd.DataFrame({"ts_code": ["000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ"],
                  "trade_date": ["20260828"] * 4, "pe": [100, 40, np.nan, 60],
                  "ps": [9, 4, np.nan, 6]}).to_parquet(facts, index=False)
    target = tmp_path / "successor"
    observed = repair_valuation_files(old, target, source=facts, source_sha256=file_pin(facts)["sha256"], trade_date=day)
    for name in FILES:
        assert observed[name]["fields"] == {
            "db_pe": {"before": 1, "filled": 1, "after": 2},
            "db_ps": {"before": 1, "filled": 1, "after": 2},
        }
        assert file_pin(old / name) == before[name]
    expected = frame.copy()
    expected.iloc[1, :2] = [40, 4]
    pd.testing.assert_frame_equal(pd.read_parquet(target / FILES[1]), expected, check_exact=True)
    pd.testing.assert_frame_equal(pd.read_hdf(target / FILES[0], "data"), expected, check_exact=True)
    assert readback_valuation_files(old, target, source=facts, trade_date=day) == observed
    with pytest.raises(ValueError, match="pinned daily_basic valuation facts"):
        repair_valuation_files(old, tmp_path / "rejected", source=facts, source_sha256="0" * 64, trade_date=day)
    changed = expected.copy()
    changed.iloc[0, 0] = 100
    changed.to_parquet(target / FILES[1])
    with pytest.raises(AssertionError):
        readback_valuation_files(old, target, source=facts, trade_date=day)


def test_daily_basic_valuation_audit_flags_only_a_whole_column_outage():
    from backend.services.dataset_release.monthly_frozen_source_audit import (
        GateCounter, _audit_daily_basic_valuation_availability,
    )

    normal_day = date(2026, 8, 27)
    gap_day = date(2026, 8, 28)
    no_valuation_panel = date(2026, 8, 31)
    issues = []
    gate = GateCounter("daily_basic_required_fields", emit=issues.append)
    _audit_daily_basic_valuation_availability(
        {normal_day: {"pe", "pe_ttm", "ps", "ps_ttm"},
         gap_day: {"pe_ttm", "ps_ttm"}, no_valuation_panel: set()}, gate,
    )
    assert gate.status == "BLOCKED"
    assert gate.invalid_count == 1
    assert issues == [{"gate": "daily_basic_required_fields", "dataset": "daily_basic", "symbol": "MARKET",
                       "trade_date": gap_day.isoformat(), "reason": "valuation_partition_field_unavailable",
                       "details": {"missing_fields": ["pe", "ps"]}}]

@pytest.mark.parametrize("incremental,deferred", [(True, False), (True, True), (False, True)])
def test_local_candidate_atomic_submission_and_worker_terminal(tmp_path, monkeypatch, incremental, deferred):
    from backend.services.dataset_release.monthly_repair_inputs import deferred_margin_authority
    from backend.services.trading_calendar_status import TradingCalendarStatusService

    cutoff = date(2026, 12, 31)
    prior = date(2026, 12, 30)
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    service.allowed_cutoff_resolver = lambda: cutoff
    _active(service.active_profile, cutoff="2026-11-30")
    profile = json.loads(service.active_profile.read_bytes())
    manifest = tmp_path / "baseline/qe_dataset_manifest.json"
    identity = "f003224d7c3c69d9f054f04788968740c498ee001d92313ddb1b177b83e7e295"
    _canonical(manifest, {"dataset_manifest_sha256": identity})
    profile["components"].update(dataset_manifest_sha256=identity, dataset_manifest_file_sha256=_sha(manifest))
    _canonical(service.active_profile, profile)
    active = service.active_profile.read_bytes()
    monkeypatch.setattr(TradingCalendarStatusService, "latest_trading_day_on_or_before", lambda self, day: prior)
    request = replace(_request(), target_cutoff=cutoff, candidate_only=True, incremental_only=incremental,
                      deferred_margin_cutoff=prior if deferred else None)
    with pytest.raises(ValueError):
        replace(request, candidate_only=False, deferred_margin_cutoff=prior)
    with pytest.raises(ValueError):
        replace(request, activation_mode="activate_when_ready", activation_authorization_ref="dsauth_" + "0"*32)
    with pytest.raises(MonthlyReleaseRequestInvalid, match="official"):
        service.submit(replace(request, deferred_margin_cutoff=date(2026, 12, 29)))
    manifest_bytes = manifest.read_bytes()
    operation = service.submit(request)["operation_id"]
    assert service.submit(request)["operation_id"] == operation
    stored = service.store.read_request(operation)
    semantic = request.payload()
    semantic.pop("idempotency_key")
    semantic["frozen_predecessor"] = stored["frozen_predecessor"]
    assert stored["semantic_digest"] == hashlib.sha256(canonical_json_bytes(semantic)).hexdigest()
    assert stored["semantic_digest"] != request.semantic_digest
    with pytest.raises(MonthlyReleaseConflict, match="idempotency"):
        service.submit(replace(request, deferred_margin_cutoff=None if deferred else prior))
    plan = service.store.read_plan(operation)
    inputs = plan.get("monthly_repair_inputs")
    if deferred:
        assert inputs["deferred_source_dates"] == [{"dataset": "margin_detail", "trade_date": "2026-12-31",
                                                    "reason_code": "USER_DEFERRED_COLLECTION"}]
        binding = service.store.operation_root(operation) / plan["monthly_repair_inputs_ref"]["id"]
        assert json.loads(binding.read_bytes())["inputs"] == inputs
        assert _sha(binding) == plan["monthly_repair_inputs_ref"]["sha256"]
    else:
        assert inputs is None
    with pytest.raises(MonthlyReleaseConflict):
        service.bind_repair_inputs(operation, inputs={}, principal="operator")
    worker = MonthlyReleaseWorker(service)
    state = worker.run_once()
    assert state["status"] == "LOCAL_VALIDATED", state.get("last_error")
    assert service.store.read_checkpoint(operation, "CONSUMER_VALIDATE") is None
    if incremental:
        assert state["delta_start"] == "2026-12-01" and state["delta_end"] == "2026-12-31"
        assert state["business_validation_scope"] == "month_delta" and state["full_history_price_export"] is False
    else:
        assert "incremental_only" not in plan and "delta_start" not in state
        assert state["full_history_price_export"] is True
        assert state["business_validation_scope"] == "full"
    assert state["deployment_count"] == state["activation_count"] == 0
    assert worker.run_once() is None
    assert service.run(operation) == state
    assert pipeline.calls == ["SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE"]
    assert service.store.read_checkpoint(operation, "DEPLOY") is None
    receipt = service.store.read_checkpoint(operation, "LOCAL_VALIDATE")
    assert receipt["canonical_sha256"] == state["local_receipt_sha256"]
    assert receipt["scope"]["deployable"] is receipt["scope"]["activatable"] is False
    with pytest.raises(MonthlyReleaseConflict):
        monthly_subject.require_publishable(Path(plan["candidate_root"]), MonthlyReleaseConflict)
    if deferred:
        assert receipt["scope"]["deferred_margin_authority_sha256"] == deferred_margin_authority(
            inputs, target_cutoff=cutoff)
        assert receipt["scope"]["deferred_margin_cutoff"] == "2026-12-30"
    with pytest.raises(MonthlyReleaseConflict):
        service.resume(operation)
    with pytest.raises(monthly_subject.MonthlyReleaseNotReady):
        service.activate(operation, authorization_store=None, authorization_ref="", principal="test",
                         verify_after=lambda _: pytest.fail("activation"))
    assert service.active_profile.read_bytes() == active
    assert manifest.read_bytes() == manifest_bytes
    assert service.store.read_state(operation)["status"] == "LOCAL_VALIDATED"

def test_local_interruption_revalidates_manifest_before_terminal_closure(tmp_path):
    class TamperPipeline(Pipeline):
        def run_stage(self, **kwargs):
            receipt = super().run_stage(**kwargs)
            if kwargs["stage"] == "LOCAL_VALIDATE":
                path = Path(kwargs["plan"]["candidate_root"]) / "qe_dataset_manifest.json"
                value = json.loads(path.read_bytes())
                _canonical(path, {**value, "deployable": True})
            return receipt

    pipeline = TamperPipeline()
    service = _service(tmp_path, pipeline)
    operation = service.submit(replace(_request(), candidate_only=True))["operation_id"]
    state = service.run(operation)
    assert state["status"] == "FAILED" and "publication" in state["last_error"]["message"]
    assert "DEPLOY" not in pipeline.calls

def test_terminal_candidate_keeps_private_identity_for_subsequent_strict_full_margin(tmp_path, monkeypatch):
    from backend.services.dataset_release.monthly_runtime import MonthlyRuntimeSettings
    from backend.services.trading_calendar_status import TradingCalendarStatusService

    settings = MonthlyRuntimeSettings(
        state_root=tmp_path / "state", active_profile=tmp_path / "active.json",
        controller_release_root=tmp_path / "candidates", profile_candidate_root=tmp_path / "profiles",
        artifact_root=tmp_path / "artifacts", wsl_release_root="/test", node1_release_root="/other",
        authorization_root=tmp_path / "authorization")
    _active(settings.active_profile)
    service = settings.service(pipeline=Pipeline(), cutoff_resolver=lambda: date(2026, 9, 30))
    monkeypatch.setattr(TradingCalendarStatusService, "latest_trading_day_on_or_before",
                        lambda self, day: date(2026, 9, 29))
    request = replace(_request(), candidate_only=True, incremental_only=True,
                      deferred_margin_cutoff=date(2026, 9, 29))
    first = service.submit(request)["operation_id"]
    assert service.run(first)["status"] == "LOCAL_VALIDATED"
    path = Path(service.store.read_plan(first)["candidate_root"]) / "qe_dataset_manifest.json"
    original = path.read_bytes()
    second = service.submit(replace(request, deferred_margin_cutoff=None, idempotency_key="strict"))["operation_id"]
    assert service.run(second)["status"] == "LOCAL_VALIDATED"
    assert service.store.read_plan(first)["candidate_root"] != service.store.read_plan(second)["candidate_root"]
    assert service.store.read_plan(first)["profile_candidate"] != service.store.read_plan(second)["profile_candidate"]
    assert "deferred_source_dates" not in service.store.read_state(second)
    assert path.read_bytes() == original
    assert settings.candidate_name(request) != settings.candidate_name(replace(request, idempotency_key="retry"))


def test_audited_incremental_predecessor_cannot_be_silently_replaced(tmp_path):
    service = _service(tmp_path, Pipeline())
    _active(service.active_profile, cutoff="2026-11-30")
    service.allowed_cutoff_resolver = lambda: date(2026, 12, 31)
    with pytest.raises(MonthlyReleaseConflict, match="audited"):
        service.submit(replace(_request(), target_cutoff=date(2026, 12, 31), incremental_only=True))
    assert not service.store.operations.exists()


@pytest.mark.parametrize("reason", ["UNKNOWN", "partial", "complete", "cancel", "full"])
def test_strict_replacement_serializes_and_preserves_blocked_evidence(tmp_path, monkeypatch, reason):
    from concurrent.futures import ThreadPoolExecutor
    from backend.services.dataset_release.monthly_incremental import reject_arrived_margin, verify_revisions
    from backend.services.trading_calendar_status import TradingCalendarStatusService

    monkeypatch.setattr(TradingCalendarStatusService, "latest_trading_day_on_or_before", lambda *_: date(2026, 9, 29))
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    request = replace(_request(), candidate_only=True, incremental_only=True, deferred_margin_cutoff=date(2026, 9, 29))
    old = service.submit(request)["operation_id"]
    root = service.store.operation_root(old)
    evidence = {p: p.read_bytes() for p in root.rglob("*.json") if p.name != "state.json"}

    def blocked(**kwargs):
        if reason in {"UNKNOWN", "full"}:
            verify_revisions(["2026-08-31"], [], [])
        reject_arrived_margin(kwargs["plan"], {"deferred_trade_date": None})

    monkeypatch.setattr(pipeline, "run_stage", blocked)
    state = service.run(old)
    assert state["status"] == "SOURCE_BLOCKED"
    if reason == "full":
        evidence = {p: p.read_bytes() for p in root.rglob("*.json")}
    if reason == "cancel":
        assert service.cancel(old)["status"] == "CANCELLED"

    full = replace(request, incremental_only=False, idempotency_key="full")
    with pytest.raises(MonthlyReleaseConflict):
        service.submit(replace(request, idempotency_key="same-mode"))
    if reason not in {"UNKNOWN", "full"}:
        with pytest.raises(MonthlyReleaseConflict):
            service.submit(full)

    def submit(key):
        try:
            successor = full if reason == "full" else replace(request, deferred_margin_cutoff=None)
            return service.submit(replace(successor, idempotency_key=key))["operation_id"]
        except MonthlyReleaseConflict:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        winners = list(filter(None, pool.map(submit, ["strict-one", "strict-two"])))
    assert len(winners) == 1
    assert service.store.pending_operation_ids() == tuple(winners)
    if reason == "full":
        import hashlib
        pins = {name: hashlib.sha256(evidence[root / name]).hexdigest() for name in ("state.json", "request.json")}
        assert service.submit(request) == state
        assert service.run(old) == service.cancel(old) == state
        assert state["status"] == "SOURCE_BLOCKED" and state["current_stage"] == "SOURCE"
        with pytest.raises(MonthlyReleaseConflict, match="superseded"):
            service.resume(old)
        with pytest.raises(MonthlyReleaseConflict):
            service.submit(replace(full, idempotency_key="competitor"))
        successor_plan = service.store.read_plan(winners[0])
        assert successor_plan["supersedes_blocked_source"] == {
            "operation_id": old, "state_sha256": pins["state.json"], "request_sha256": pins["request.json"],
        }
        service.store.update_state(winners[0], status="SOURCE_BLOCKED", current_stage="SOURCE")
        with pytest.raises(MonthlyReleaseConflict, match="cannot chain"):
            service.submit(replace(request, incremental_only=False, deferred_margin_cutoff=None, idempotency_key="chain"))
        assert service.store.read_state(old) == state
        assert {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in pins} == pins
        assert {p: p.read_bytes() for p in root.rglob("*.json")} == evidence
        return
    assert service.submit(request)["superseded_by"] == winners[0]
    with pytest.raises(MonthlyReleaseConflict, match="superseded"):
        service.resume(old)
    assert service.run(old)["status"] == "CANCELLED"
    assert service.store.read_state(old)["last_error"] == state["last_error"]
    assert service.store.read_state(old)["superseded_status"] == ("CANCELLED" if reason == "cancel" else "SOURCE_BLOCKED")
    assert all(path.read_bytes() == raw for path, raw in evidence.items())


@pytest.mark.parametrize("resume", [False, True])
def test_same_month_coherent_predecessor_swap_rejected_before_source(tmp_path, resume):
    from backend.services.dataset_release.monthly_incremental import predecessor_fields

    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    op = service.submit(replace(_request(), candidate_only=True, incremental_only=True))["operation_id"]
    root = service.store.operation_root(op)
    original = {p: p.read_bytes() for p in (root / "request.json", root / "predecessor-profile.json")}
    if resume:
        service.store.update_state(op, status="SOURCE_BLOCKED")
    other = tmp_path / "other"
    other.mkdir()
    profile = other / "active.json"
    _active(profile)
    manifest = other / "baseline/qe_dataset_manifest.json"
    _canonical(manifest, {"dataset_manifest_sha256": "e" * 64})
    value = json.loads(profile.read_bytes())
    value["components"].update(dataset_manifest_sha256="e" * 64, dataset_manifest_file_sha256=_sha(manifest))
    _canonical(profile, value)
    plan = service.store.read_plan(op)
    plan.update(predecessor_fields(ActiveProfileSnapshot.read(profile), profile))
    service.store.replace_plan(op, plan)
    state = service.resume(op) if resume else MonthlyReleaseWorker(service).run_once()
    assert state["status"] == "FAILED" and "predecessor" in state["last_error"]["message"]
    assert not pipeline.calls and not service.store.pending_operation_ids()
    assert all(p.read_bytes() == raw for p, raw in original.items())


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("refresh", [False, True])
def test_joint_restriction_loss_cannot_expand_stages(tmp_path, resume, refresh):
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    op = service.submit(replace(_request(), candidate_only=True, incremental_only=True))["operation_id"]
    root = service.store.operation_root(op)
    if resume:
        service.store.update_state(op, status="SOURCE_BLOCKED")
    request = service.store.read_request(op)
    plan = service.store.read_plan(op)
    for key in ("candidate_only", "incremental_only"):
        del request[key], plan[key]
    del request["frozen_predecessor"]
    plan["predecessor"]["dataset_manifest_sha256"] = "d" * 64
    _canonical(root / "request.json", request)
    if refresh:
        service.store.replace_plan(op, plan)
    else:
        _canonical(root / "plan.json", plan)
    state = service.resume(op) if resume else MonthlyReleaseWorker(service).run_once()
    assert state["request_digest"] == request["semantic_digest"]
    assert state["status"] == "FAILED" and state["policy_failure"]
    assert "request digest" in state["last_error"]["message"]
    assert not pipeline.calls and not service.store.pending_operation_ids()
    with pytest.raises(MonthlyReleaseConflict, match="invalid monthly binding"):
        service.resume(op)


@pytest.mark.parametrize("file,method,tamper", [
    ("predecessor-profile.json", "read_bytes", False),
    ("request.json", "read_text", False),
    ("plan.json", "read_text", False),
    ("predecessor-profile.json", "read_bytes", True),
    ("predecessor-profile.json", "stat", False),
    ("qe_dataset_manifest.json", "stat", False),
])
def test_transient_policy_read_waits_for_verified_resume(tmp_path, monkeypatch, file, method, tamper):
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    op = service.submit(replace(_request(), candidate_only=True, incremental_only=True))["operation_id"]
    root = service.store.operation_root(op)
    original = {p: p.read_bytes() for p in root.rglob("*.json") if p.name != "state.json"}
    reader = getattr(Path, method)
    target = root / file
    if file == "qe_dataset_manifest.json":
        target = ActiveProfileSnapshot.read(root / "predecessor-profile.json").dataset_manifest_path
    injected = []

    def glitch(path, *args, **kwargs):
        if path == target and not injected:
            injected.append(path)
            if method == "stat":
                error = PermissionError(errno.EACCES, "device not ready")
                error.winerror = 21
                raise error
            raise OSError(errno.EIO, "temporary read failure")
        return reader(path, *args, **kwargs)

    worker = MonthlyReleaseWorker(service)
    with monkeypatch.context() as patch:
        patch.setattr(Path, method, glitch)
        state = worker.run_once()
    assert injected == [target]
    if method == "stat":
        assert state["last_error"]["type"] == "PermissionError"
        assert state["last_error"]["exception_chain"][0]["errno"] == errno.EACCES
    assert state["status"] == "FAILED" and not state["policy_failure"]
    assert state["last_error"]["code"] == "MONTHLY_POLICY_READ_ERROR"
    assert worker.run_once() is None and service.run(op) == state and not pipeline.calls
    assert all(p.read_bytes() == raw for p, raw in original.items())
    if tamper:
        service.store.replace_plan(op, {**service.store.read_plan(op), "candidate_only": False})
        failed = service.resume(op)
        assert failed["policy_failure"] and failed["last_error"]["code"] == "MONTHLY_POLICY_INVALID"
        assert failed["last_policy_read_error"] == state["last_error"]
        with pytest.raises(MonthlyReleaseConflict, match="invalid monthly binding"):
            service.resume(op)
        assert worker.run_once() is None and not pipeline.calls
        return
    assert service.resume(op)["status"] == "PLANNED"
    recovered = worker.run_once()
    assert recovered["status"] == "LOCAL_VALIDATED" and pipeline.calls.count("SOURCE") == 1
    assert recovered["last_policy_read_error"] == state["last_error"]
    assert all(p.read_bytes() == raw for p, raw in original.items() if p.name != "plan.json")


@pytest.mark.parametrize("file", ["predecessor-profile.json", "qe_dataset_manifest.json"])
def test_missing_frozen_input_is_permanent(tmp_path, file):
    service = _service(tmp_path, Pipeline())
    op = service.submit(replace(_request(), candidate_only=True, incremental_only=True))["operation_id"]
    profile = service.store.operation_root(op) / "predecessor-profile.json"
    target = profile if file == profile.name else ActiveProfileSnapshot.read(profile).dataset_manifest_path
    target.unlink()
    failed = MonthlyReleaseWorker(service).run_once()
    assert failed["policy_failure"] and failed["last_error"]["code"] == "MONTHLY_POLICY_INVALID"
    with pytest.raises(MonthlyReleaseConflict, match="invalid monthly binding"):
        service.resume(op)
    assert not service.pipeline.calls


@pytest.mark.parametrize("boundary", ["request.json", "plan.json", "before_state", "state.json",
                                      "replacement.json", "committed", "retired", "before_publish", "published"])
def test_replacement_commit_recovers_at_each_boundary(tmp_path, monkeypatch, boundary):
    from concurrent.futures import ThreadPoolExecutor

    service = _service(tmp_path, Pipeline())
    request = replace(_request(), candidate_only=True, incremental_only=True)
    old = service.submit(request)["operation_id"]
    store = service.store
    root = store.operation_root(old)
    store.update_state(old, status="SOURCE_BLOCKED")
    evidence = {p: p.read_bytes() for p in root.rglob("*.json") if p.name != "state.json"}
    strict = replace(request, idempotency_key="replacement")
    write, swap, rename = monthly_subject._write_exclusive, monthly_subject._replace_json, Path.rename

    def interrupt(step):
        if boundary == step:
            raise OSError("injected interruption")

    def create(path, payload):
        if path.name == "state.json":
            interrupt("before_state")
        write(path, payload)
        interrupt(path.name)

    def replace_json(path, payload):
        swap(path, payload)
        if path == root / "state.json" and payload.get("superseded_by"):
            interrupt("retired")
        interrupt(path.name)

    def publish(path, destination):
        if destination.name == "committed":
            rename(path, destination)
            interrupt("committed")
            return
        interrupt("before_publish")
        rename(path, destination)
        interrupt("published")

    with monkeypatch.context() as patch:
        patch.setattr(monthly_subject, "_write_exclusive", create)
        patch.setattr(monthly_subject, "_replace_json", replace_json)
        patch.setattr(Path, "rename", publish)
        with pytest.raises(OSError, match="injected"):
            service.submit(strict)
    if boundary in {"request.json", "plan.json", "before_state", "state.json", "replacement.json"}:
        assert store.pending_operation_ids() == ()
        assert service.resume(old)["status"] == "PLANNED"
        store.update_state(old, status="SOURCE_BLOCKED")
    elif boundary == "committed":
        with pytest.raises(MonthlyReleaseConflict, match="superseded"):
            service.resume(old)
    elif boundary != "retired":
        assert len(store.pending_operation_ids()) == 1
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(service.submit, [strict, strict])
    successor = first["operation_id"]
    assert successor == second["operation_id"] == store.read_state(old)["superseded_by"]
    assert store.pending_operation_ids() == (successor,)
    with pytest.raises(MonthlyReleaseConflict, match="superseded"):
        service.resume(old)
    with pytest.raises(MonthlyReleaseConflict, match="target cutoff"):
        service.submit(replace(strict, idempotency_key="competitor"))
    assert all(path.read_bytes() == raw for path, raw in evidence.items())
    assert MonthlyReleaseWorker(service).run_once()["status"] == "LOCAL_VALIDATED"
    service.allowed_cutoff_resolver = lambda: date(2026, 10, 30)
    later = replace(_request(key="later"), target_cutoff=date(2026, 10, 30))
    assert service.submit(later)["status"] == "PLANNED"


def test_stale_worker_after_replacement_commit(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    service = _service(tmp_path, Pipeline())
    store = service.store
    request = replace(_request(), candidate_only=True, incremental_only=True)
    old = service.submit(request)["operation_id"]
    root = store.operation_root(old)
    strict = replace(request, idempotency_key="replacement")
    scanned, proceed = Event(), Event()
    scan, rename, read = store.pending_operation_ids, Path.rename, Path.read_bytes
    read_request = store.read_request
    attempts = []

    def pause_after_scan():
        ids = scan()
        scanned.set()
        assert proceed.wait(15)
        return ids

    def crash_after_commit(path, destination):
        rename(path, destination)
        if destination.name == "committed":
            raise OSError("crash after commit")

    def transient(path):
        if path == root / "predecessor-profile.json" and not attempts:
            attempts.append(path)
            raise OSError(errno.EIO, "temporary read failure")
        return read(path)

    def check_request(operation_id):
        assert operation_id != old, "stale worker reopened the cancelled request"
        return read_request(operation_id)

    with ThreadPoolExecutor(max_workers=1) as pool, monkeypatch.context() as patch:
        patch.setattr(store, "pending_operation_ids", pause_after_scan)
        stale = pool.submit(MonthlyReleaseWorker(service).run_once)
        try:
            assert scanned.wait(15)
            patch.setattr(store, "pending_operation_ids", scan)
            service.cancel(old)
            cancelled = MonthlyReleaseWorker(service).run_once()
            assert cancelled["status"] == "CANCELLED"
            evidence = {p: p.read_bytes() for p in root.rglob("*.json") if p.name != "state.json"}
            patch.setattr(Path, "rename", crash_after_commit)
            with pytest.raises(OSError, match="crash after commit"):
                service.submit(strict)
            patch.setattr(Path, "read_bytes", transient)
            patch.setattr(store, "read_request", check_request)
        finally:
            proceed.set()
        assert stale.result(timeout=15) == cancelled
        assert not attempts and not service.pipeline.calls
    assert store.read_state(old) == cancelled
    successor, = scan()
    assert service.submit(strict)["operation_id"] == store.read_state(old)["superseded_by"] == successor
    assert service.run(old)["status"] == "CANCELLED"
    with pytest.raises(MonthlyReleaseConflict, match="superseded"):
        service.resume(old)
    with pytest.raises(MonthlyReleaseConflict, match="target cutoff"):
        service.submit(replace(strict, idempotency_key="competitor"))
    assert scan() == (successor,) and not service.pipeline.calls
    assert all(path.read_bytes() == raw for path, raw in evidence.items())
    assert MonthlyReleaseWorker(service).run_once()["status"] == "LOCAL_VALIDATED"


def test_conflicting_replacement_only_blocks_its_product(tmp_path, monkeypatch):
    service = _service(tmp_path, Pipeline())
    store = service.store
    request = replace(_request(), candidate_only=True, incremental_only=True)
    old = service.submit(request)["operation_id"]
    store.update_state(old, status="CANCELLED")
    service.allowed_cutoff_resolver = lambda: date(2026, 10, 30)
    other = service.submit(replace(request, product_profile="other_product", target_cutoff=date(2026, 10, 30),
                                   incremental_only=False))["operation_id"]
    service.allowed_cutoff_resolver = lambda: request.target_cutoff
    strict = replace(request, idempotency_key="replacement")
    rename = Path.rename

    def conflict(path, destination):
        rename(path, destination)
        if destination.name == "committed":
            store.update_state(old, status="PLANNED")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rename", conflict)
        with pytest.raises(MonthlyReleaseConflict, match="no longer eligible"):
            service.submit(strict)
    with pytest.raises(monthly_subject.MonthlyReleaseBusy):
        service.run(old)
    assert store.pending_operation_ids() == (other,)
    assert MonthlyReleaseWorker(service).run_once()["operation_id"] == other
    assert store.read_state(old)["status"] == "PLANNED"
    with pytest.raises(MonthlyReleaseConflict, match="no longer eligible"):
        service.submit(strict)


def test_ordinary_cancellation_retains_exclusive_cutoff(tmp_path):
    service = _service(tmp_path, Pipeline())
    op = service.submit(_request())["operation_id"]
    service.cancel(op)
    assert service.run(op)["status"] == "CANCELLED"
    with pytest.raises(MonthlyReleaseConflict, match="target cutoff"):
        service.submit(replace(_request(key="other"), candidate_only=True))
    assert service.resume(op)["status"] == "PLANNED"


def test_invalid_binding_fails_once_and_worker_continues(tmp_path):
    pipeline = Pipeline()
    service = _service(tmp_path, pipeline)
    op = service.submit(replace(_request(), candidate_only=True))["operation_id"]
    root = service.store.operation_root(op)
    _canonical(root / "plan.json", {**service.store.read_plan(op), "candidate_only": False})
    worker = MonthlyReleaseWorker(service)
    state = worker.run_once()
    assert state["status"] == "FAILED" and state["last_error"]["code"] == "MONTHLY_POLICY_INVALID"
    assert "plan digest" in state["last_error"]["message"] and pipeline.calls == []
    assert worker.run_once() is None and service.run(op) == state
    service.allowed_cutoff_resolver = lambda: date(2026, 10, 30)
    next_op = service.submit(replace(_request(key="next"), target_cutoff=date(2026, 10, 30)))["operation_id"]
    assert worker.run_once()["operation_id"] == next_op
    assert pipeline.calls[0] == "SOURCE"


@pytest.mark.parametrize("restricted", [False, True])
def test_v21_source_checkpoint_recovery_only_for_ordinary_request(tmp_path, restricted):
    from backend.services.dataset_release.monthly_postgres_source import PostgresMonthlySourceAdapter
    from backend.services.dataset_release.monthly_source_producer import AuditedMonthlySourceProducer
    from backend.services.dataset_release.monthly_worker import RegisteredMonthlyPipeline

    root = SimpleNamespace(root=tmp_path)
    adapter = PostgresMonthlySourceAdapter(SimpleNamespace(profile="fixture", semantic_profile_digest=HEX),
                                           root, tmp_path, root, adapter_version="21")
    producer = AuditedMonthlySourceProducer("source", "1", tmp_path, lambda: None, adapter)
    pipeline = Pipeline(fail_once_at="BUILD")
    pipeline.producers = {"SOURCE": producer}
    pipeline.stage_identity = lambda stage: (
        RegisteredMonthlyPipeline.stage_identity(pipeline, stage) if stage == "SOURCE" else HEX
    )
    verified = []
    pipeline.checkpoint_is_valid = lambda stage, receipt: verified.append(stage) is None
    service = _service(tmp_path, pipeline)
    request = replace(_request(), candidate_only=restricted, incremental_only=restricted)
    op = service.submit(request)["operation_id"]
    if not restricted:
        assert service.store.read_request(op)["semantic_digest"] == request.semantic_digest
    assert service.run(op)["status"] == "FAILED"
    checkpoint = service.store.operation_root(op) / "checkpoints/source.json"
    sealed = checkpoint.read_bytes()
    adapter.adapter_version = "22"
    if restricted:
        from backend.services.dataset_release.monthly_incremental import verify_revisions
        original = pipeline.run_stage

        def require_proof(**kwargs):
            if kwargs["stage"] == "SOURCE":
                verify_revisions(["2026-08-31"], [], [])
            return original(**kwargs)

        pipeline.run_stage = require_proof
    service.resume(op)
    state = service.run(op)
    if restricted:
        assert "SOURCE" not in verified
        assert state["status"] == "SOURCE_BLOCKED" and "UNKNOWN" in state["last_error"]["message"]
    else:
        assert state["status"] == "READY_TO_ACTIVATE", state.get("last_error")
        assert pipeline.calls.count("SOURCE") == 1 and "SOURCE" in verified
    assert checkpoint.read_bytes() == sealed
