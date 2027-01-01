from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import hashlib
from types import SimpleNamespace
from typing import Any, Mapping

import pytest

from backend.services.dataset_release.monthly_unified import (
    COMPONENTS,
    CONSUMER_READBACK_SCHEMA,
    NODE_REGISTRATION_SCHEMA,
    RELEASE_CLOSURE_SCHEMA,
    REQUIRED_CONSUMERS,
    REQUIRED_NODES,
    SOURCE_GATES,
    TELEMETRY_COUNT_FIELDS,
    MonthlyReleaseBusy,
    MonthlyReleaseError,
    MonthlyReleaseSourceBlocked,
    classify_component_actions,
)
from backend.services.dataset_release.canonical import canonical_json_bytes
from backend.services.dataset_release.monthly_worker import (
    PRODUCER_EVIDENCE_SCHEMA,
    MonthlyProducerError,
    MonthlyReleaseWorker,
    ProducerContext,
    RegisteredMonthlyPipeline,
    SubprocessStageProducer,
)
from backend.services.dataset_release.profile_contract import (
    ACTIVE_PROFILE_V4_CONSUMER_REQUIREMENTS,
)


SHA = "a" * 64
MANIFEST = "b" * 64


def test_build_resume_verifies_manifest_anchor_not_bulk_bytes(tmp_path, monkeypatch):
    producer = SimpleNamespace(produce=lambda context: None)
    pipeline = RegisteredMonthlyPipeline({stage: producer for stage in
        ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,))
    manifest = tmp_path / "candidate" / "qe_dataset_manifest.json"
    manifest.parent.mkdir()
    manifest.write_bytes(b"manifest\n")
    anchor = {"id": "candidate/qe_dataset_manifest.json", "sha256": hashlib.sha256(manifest.read_bytes()).hexdigest(),
              "size": manifest.stat().st_size}
    bulk = manifest.parent / "large.bin"
    bulk.write_bytes(b"exported")
    receipt = {"scope": {"dataset_manifest_ref": anchor}, "input_refs": [], "output_refs": [anchor,
        {"id": "candidate/large.bin", "sha256": hashlib.sha256(bulk.read_bytes()).hexdigest(), "size": 8}]}
    real_hash = hashlib.sha256
    reads = []
    def hashed(path):
        reads.append(path)
        assert path != bulk, "resume must not repeat the full BUILD content audit"
        return real_hash(path.read_bytes()).hexdigest()
    monkeypatch.setattr("backend.services.dataset_release.monthly_worker._file_sha256", hashed)
    assert pipeline.checkpoint_is_valid("BUILD", receipt)
    assert reads == [manifest]
    manifest.write_bytes(b"changed!\n")
    with pytest.raises(MonthlyProducerError, match="retained"):
        pipeline.checkpoint_is_valid("BUILD", receipt)


@pytest.mark.parametrize("failure", ["missing", "outside", "unlisted"])
def test_build_resume_bad_anchor_stops_without_invalidating_exports(tmp_path, failure):
    producer = SimpleNamespace(produce=lambda context: pytest.fail("completed exports must not run"))
    pipeline = RegisteredMonthlyPipeline({stage: producer for stage in
        ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,))
    anchor = {"id": "missing.json" if failure == "missing" else "../outside.json",
              "sha256": "a" * 64, "size": 1}
    receipt = {"scope": {"dataset_manifest_ref": anchor}, "input_refs": [],
               "output_refs": [] if failure == "unlisted" else [anchor]}
    with pytest.raises(MonthlyProducerError, match="retained"):
        pipeline.checkpoint_is_valid("BUILD", receipt)


def test_local_resume_checks_outputs_without_rereading_upstream_inventory(tmp_path, monkeypatch):
    producer = SimpleNamespace(produce=lambda context: None)
    pipeline = RegisteredMonthlyPipeline({stage: producer for stage in
        ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,))
    profile = tmp_path / "profile.json"
    profile.write_bytes(b"{}\n")
    ref = {"id": profile.name, "sha256": hashlib.sha256(profile.read_bytes()).hexdigest(), "size": 3}
    calls = []
    monkeypatch.setattr("backend.services.dataset_release.monthly_worker._file_sha256",
                        lambda path: calls.append(path) or ref["sha256"])
    assert pipeline.checkpoint_is_valid("LOCAL_VALIDATE", {
        "input_refs": [{"id": "large.bin", "sha256": "b" * 64, "size": 10**9}], "output_refs": [ref],
    })
    assert calls == [profile]


@pytest.mark.parametrize("group", ["input_refs", "output_refs"])
@pytest.mark.parametrize("failure", [None, "missing", "changed"])
def test_derive_resume_verifies_frozen_artifacts_without_regeneration(tmp_path, group, failure):
    producer = SimpleNamespace(produce=lambda context: pytest.fail("sealed DERIVE must not rerun"))
    pipeline = RegisteredMonthlyPipeline(
        {stage: producer for stage in ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,),
    )
    artifact = tmp_path / "sealed.json"
    artifact.write_bytes(b"sealed\n")
    ref = {"id": artifact.name, "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest(), "size": 7}
    receipt = {"input_refs": [], "output_refs": [], group: [ref]}
    if failure == "missing":
        artifact.unlink()
    elif failure == "changed":
        artifact.write_bytes(b"drift!\n")
    if failure is None:
        assert pipeline.checkpoint_is_valid("DERIVE", receipt)
    else:
        with pytest.raises(MonthlyProducerError, match="retained"):
            pipeline.checkpoint_is_valid("DERIVE", receipt)


def test_registered_pipeline_delivers_stage_control_and_checks_before_validation(tmp_path):
    events = []

    def checkpoint():
        events.append("checkpoint")

    def progress(value):
        events.append(dict(value))

    def produce(context):
        context.progress({"phase": "RAW_SOURCE"})
        context.checkpoint()
        return {}  # Deliberately invalid evidence; control must run before validation.

    producer = SimpleNamespace(produce=produce)
    pipeline = RegisteredMonthlyPipeline(
        {name: producer for name in ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,),
    )
    with pytest.raises(MonthlyProducerError, match="evidence fields"):
        pipeline.run_stage_with_control(
            stage="SOURCE", operation_id="dmr_" + "1" * 32, attempt=1,
            request={}, plan={}, prior_receipts={}, checkpoint=checkpoint, progress=progress,
        )
    assert events == ["checkpoint", {"phase": "RAW_SOURCE"}, "checkpoint", "checkpoint"]


@pytest.mark.parametrize("cancel_at", [1, 2])
def test_registered_pipeline_does_not_swallow_stage_control_interruption(tmp_path, cancel_at):
    calls = []
    checks = 0

    def checkpoint():
        nonlocal checks
        checks += 1
        if checks == cancel_at:
            raise RuntimeError("controlled cancellation")

    def produce(context):
        calls.append(context.stage)
        return {}

    pipeline = RegisteredMonthlyPipeline(
        {name: SimpleNamespace(produce=produce) for name in
         ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")},
        artifact_roots=(tmp_path,),
    )
    with pytest.raises(RuntimeError, match="controlled cancellation"):
        pipeline.run_stage_with_control(
            stage="SOURCE", operation_id="dmr_" + "1" * 32, attempt=1,
            request={}, plan={}, prior_receipts={}, checkpoint=checkpoint, progress=lambda _value: None,
        )
    assert calls == ([] if cancel_at == 1 else ["SOURCE"])


@pytest.mark.parametrize("queue,busy,expected,calls_expected", [
    ((), set(), None, []),
    (("busy",), {"busy"}, None, ["busy"]),
    (("busy", "ready"), {"busy"}, "ready", ["busy", "ready"]),
    (("ready", "busy"), {"busy"}, "ready", ["ready"]),
])
def test_worker_skips_only_typed_busy_and_processes_at_most_one(
    queue: tuple[str, ...], busy: set[str], expected: str | None, calls_expected: list[str]
) -> None:
    calls = []
    requests = []

    def run(operation_id: str):
        calls.append(operation_id)
        if operation_id in busy:
            raise MonthlyReleaseBusy("owned by another worker")
        return {"status": "READY_TO_ACTIVATE", "operation_id": operation_id}

    def read_request(operation_id: str):
        assert operation_id not in busy
        requests.append(operation_id)
        return {"activation_mode": "prepare_only"}

    store = SimpleNamespace(pending_operation_ids=lambda: queue, read_request=read_request)
    result = MonthlyReleaseWorker(SimpleNamespace(store=store, run=run)).run_once()
    assert result == (None if expected is None else {"status": "READY_TO_ACTIVATE", "operation_id": expected})
    assert calls == calls_expected
    assert requests == ([] if expected is None else [expected])


def test_worker_continues_same_operation_after_busy_owner_releases() -> None:
    busy = True
    attempts = 0

    def run(operation_id: str):
        nonlocal attempts
        if busy:
            raise MonthlyReleaseBusy("owned by another worker")
        attempts += 1
        return {"status": "READY_TO_ACTIVATE", "operation_id": operation_id, "attempt": attempts}

    store = SimpleNamespace(pending_operation_ids=lambda: ("same",),
                            read_request=lambda operation_id: {"activation_mode": "prepare_only"})
    worker = MonthlyReleaseWorker(SimpleNamespace(store=store, run=run))
    assert worker.run_once() is None
    assert worker.run_once() is None
    assert attempts == 0
    busy = False
    assert worker.run_once() == {"status": "READY_TO_ACTIVATE", "operation_id": "same", "attempt": 1}


@pytest.mark.parametrize("failure", [
    MonthlyReleaseSourceBlocked("source incomplete"),
    MonthlyReleaseError("invalid operation"),
    PermissionError("real file permission failure"),
])
def test_worker_never_swallows_real_source_or_filesystem_errors(failure: Exception) -> None:
    def run(operation_id: str):
        raise failure

    store = SimpleNamespace(pending_operation_ids=lambda: ("broken",))
    with pytest.raises(type(failure)) as raised:
        MonthlyReleaseWorker(SimpleNamespace(store=store, run=run)).run_once()
    assert raised.value is failure


@dataclass
class Producer:
    stage: str
    artifact: Path
    mutate: Any = None
    producer_id: str = "test.producer"
    producer_version: str = "1"

    def produce(self, context: ProducerContext) -> Mapping[str, Any]:
        output_artifacts: list[dict[str, str]] = []

        def write(name: str, value: Mapping[str, Any]) -> dict[str, Any]:
            path = self.artifact.parent / name
            path.write_bytes(canonical_json_bytes(value) + b"\n")
            output_artifacts.append({"id": path.name, "path": str(path)})
            return {
                "id": path.name,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "size": path.stat().st_size,
            }

        ref = write(f"{self.stage.lower()}-evidence.json", {"stage": self.stage})
        change = {
            "dataset": "kline_daily_raw",
            "fields": ["open", "close"],
            "instruments": ["000001.SZ"],
            "start": "2026-09-01",
            "end": "2026-09-30",
            "kind": "TAIL_APPEND",
            "source_receipt_sha256": SHA,
        }
        from backend.services.dataset_release.monthly_unified import SourceChange
        from datetime import date

        parsed = SourceChange(
            dataset=change["dataset"],
            fields=tuple(change["fields"]),
            instruments=tuple(change["instruments"]),
            start=date.fromisoformat(change["start"]),
            end=date.fromisoformat(change["end"]),
            kind=change["kind"],
            source_receipt_sha256=SHA,
        )
        scope: dict[str, Any] = {"dataset_manifest_sha256": MANIFEST}
        if self.stage == "SOURCE":
            actions = classify_component_actions([parsed])
            snapshot_ref = write(
                "source-snapshot.json",
                {
                    "schema_version": "aistock_monthly_source_snapshot_identity_v1",
                    "snapshot_group_id": "pg-exported-snapshot-test",
                    "snapshot_id": "1-ABC-1",
                    "source_as_of": "2026-10-01T00:00:00+00:00",
                    "repair_watermark": "repair-10",
                },
            )
            repair_ref = write(
                "source-repair-overlap.json",
                {
                    "schema_version": "aistock_monthly_repair_overlap_check_v1",
                    "snapshot_group_id": "pg-exported-snapshot-test",
                    "initial_repair_watermark": "repair-10",
                    "overlapping_repair_ids": [],
                    "status": "PASS",
                },
            )
            change_ref = write(
                "source-changes.json",
                {
                    "schema_version": "aistock_monthly_source_change_scope_v1",
                    "changes": [change],
                    "component_actions": actions,
                },
            )
            gate_refs = [
                (
                    lambda expectation_ref, readback_ref: write(
                        f"source-gate-{gate}.json",
                        {
                            "schema_version": "aistock_monthly_source_gate_v2",
                            "gate_id": gate,
                            "snapshot_group_id": "pg-exported-snapshot-test",
                            "expectation_contract_ref": expectation_ref["id"],
                            "readback_ref": readback_ref["id"],
                            "expected_count": 1,
                            "observed_count": 1,
                            "explained_missing_count": 0,
                            "unexplained_missing_count": 0,
                            "duplicate_count": 0,
                            "invalid_value_count": 0,
                            "status": "PASS",
                            "exception_refs": [],
                        },
                    )
                )(
                    write(f"source-contract-{gate}.json", {"gate": gate, "kind": "expectation"}),
                    write(f"source-readback-{gate}.json", {"gate": gate, "kind": "readback"}),
                )
                for gate in SOURCE_GATES
            ]
            contract_ref = write(
                "source-producer-contract.json",
                {
                    "schema_version": "aistock_monthly_source_producer_contract_v1",
                    "producer_id": self.producer_id,
                    "producer_version": self.producer_version,
                    "contract_sha256": SHA,
                },
            )
            scope = {
                "gates": list(SOURCE_GATES),
                "changes": [change],
                "component_actions": actions,
                "database_read_performed": True,
                "database_write_performed": False,
                "repair_receipts": [],
                "source_as_of": "2026-10-01T00:00:00+00:00",
                "snapshot_group_id": "pg-exported-snapshot-test",
                "consistent_input_set_complete": True,
                "snapshot_identity_refs": [snapshot_ref],
                "repair_overlap_check_refs": [repair_ref],
                "change_scope_refs": [change_ref],
                "source_gate_refs": gate_refs,
                "producer_contract_refs": [contract_ref],
            }
        elif self.stage == "BUILD":
            ref = write("qe_dataset_manifest.json", {"dataset_manifest_sha256": MANIFEST})
            scope.update(
                {
                    "predecessor_manifest_sha256": SHA,
                    "component_actions": {component: "REUSE" for component in COMPONENTS},
                    "dataset_manifest_ref": ref,
                }
            )
        elif self.stage == "DERIVE":
            asset_ref = write("hmm-coefficients.json", {"schema_version": "hmm-test-v1"})
            registry_ref = write(
                "derived-assets.json",
                {
                    "schema_version": "aistock_dataset_derived_asset_registry_v1",
                    "source_dataset_manifest_sha256": MANIFEST,
                    "assets": [
                        {
                            "asset_id": "hmm",
                            "path": asset_ref["id"],
                            "sha256": asset_ref["sha256"],
                            "size": asset_ref["size"],
                            "schema_version": "hmm-test-v1",
                        }
                    ],
                },
            )
            scope.update(
                {
                    "hmm_fit_count": 0,
                    "training_started": False,
                    "derived_assets": [asset_ref],
                    "source_dataset_manifest_sha256": MANIFEST,
                    "derived_asset_registry_ref": registry_ref,
                    "derived_asset_registry_sha256": registry_ref["sha256"],
                }
            )
        elif self.stage == "LOCAL_VALIDATE":
            closure = {
                "schema_version": RELEASE_CLOSURE_SCHEMA,
                "dataset_manifest_ref": ref,
                "derived_asset_refs": [ref],
                "consumer_contract_refs": [ref],
                "source_readiness_refs": [ref],
                "component_validation_refs": [ref],
                "lineage_ref": ref,
            }
            closure["canonical_sha256"] = hashlib.sha256(canonical_json_bytes(closure)).hexdigest()
            ref = write("release-closure.json", closure)
            scope.update(
                {
                    "pool_gap_counts": {
                        name: 0 for name in ("stock_universe", "csi300", "csi500", "csi1000", "star50", "star100")
                    },
                    "dataset_identity_complete": True,
                    "release_closure": closure,
                    "release_closure_ref": ref,
                    "release_closure_file_sha256": ref["sha256"],
                }
            )
        elif self.stage == "DEPLOY":
            registrations = {
                node: {
                    "schema_version": NODE_REGISTRATION_SCHEMA,
                    "node_id": node,
                    "release_id": "qe_hmm_full_v2_20260930",
                    "dataset_manifest_ref": ref,
                    "closure_ref": ref,
                    "candidate_root": f"/releases/{node}",
                    "relative_file_refs": [ref],
                    "deployment_receipt_ref": ref,
                    "runtime_registration": {
                        "relative_path": f".aistock-release-registry/{MANIFEST}.json",
                        "sha256": MANIFEST,
                        "size": 1,
                        "registration_sha256": MANIFEST,
                    },
                }
                for node in REQUIRED_NODES
            }
            registration_refs = {
                node: write(f"node-{node}.json", registration) for node, registration in registrations.items()
            }
            scope.update(
                {
                    "nodes": list(REQUIRED_NODES),
                    "node_manifest_sha256": {node: MANIFEST for node in REQUIRED_NODES},
                    "node_registrations": registrations,
                    "node_registration_refs": registration_refs,
                }
            )
        elif self.stage == "CONSUMER_VALIDATE":
            readbacks = {
                name: {
                    "schema_version": CONSUMER_READBACK_SCHEMA,
                    "consumer_id": name,
                    "node_id": "controller",
                    "binding_ref": ref,
                    "required_window": {"start": "2018-08-01", "end": "2026-09-30"},
                    "resolved_component_refs": [ref],
                    "derived_asset_refs": (
                        [ref]
                        if "derived_assets"
                        in ACTIVE_PROFILE_V4_CONSUMER_REQUIREMENTS[name]
                        else []
                    ),
                    "coverage_counts": {"unresolved": 0},
                    "command_or_adapter_version": "test-v1",
                    "result_ref": ref,
                    "side_effect_flags": {
                        "outcomes_read": False,
                        "training_started": False,
                        "experiment_started": False,
                        "runtime_action_performed": False,
                    },
                    "dataset_manifest_sha256": MANIFEST,
                }
                for name in REQUIRED_CONSUMERS
            }
            readback_refs = {name: write(f"consumer-{name}.json", readback) for name, readback in readbacks.items()}
            scope.update(
                {
                    "consumers": list(REQUIRED_CONSUMERS),
                    "consumer_readbacks": readbacks,
                    "consumer_readback_refs": readback_refs,
                    "outcomes_read": False,
                    "training_started": False,
                    "experiment_started": False,
                    "runtime_action_performed": False,
                }
            )
        if self.mutate is not None:
            self.mutate(scope)
        return {
            "schema_version": PRODUCER_EVIDENCE_SCHEMA,
            "scope": scope,
            "input_artifacts": [],
            "output_artifacts": output_artifacts,
            "counts": {field: 0 for field in TELEMETRY_COUNT_FIELDS},
            "errors": [],
        }


def _pipeline(tmp_path: Path, *, stage: str = "SOURCE", mutate: Any = None) -> RegisteredMonthlyPipeline:
    artifact = tmp_path / "artifact.json"
    artifact.write_text("{}\n", encoding="utf-8")
    producers = {
        name: Producer(name, artifact, mutate if name == stage else None)
        for name in ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")
    }
    return RegisteredMonthlyPipeline(producers, artifact_roots=(tmp_path,))


def _run(pipeline: RegisteredMonthlyPipeline, stage: str) -> Mapping[str, Any]:
    return pipeline.run_stage(
        stage=stage,
        operation_id="dmr_" + "1" * 32,
        attempt=1,
        request={},
        plan={
            "release_id": "qe_hmm_full_v2_20260930",
            "predecessor": {"dataset_manifest_sha256": SHA},
        },
        prior_receipts={},
    )


def test_pipeline_computes_hashes_from_registered_artifacts(tmp_path: Path) -> None:
    receipt = _run(_pipeline(tmp_path), "SOURCE")
    assert receipt["status"] == "PASS"
    artifact = tmp_path / receipt["output_refs"][0]["id"]
    assert receipt["output_refs"][0]["size"] == artifact.stat().st_size
    assert receipt["output_refs"][0]["sha256"] != SHA


@pytest.mark.parametrize("mutation", [None, "time", "snapshot", "isolation", "performed", "integer", "missing", "unknown"])
def test_source_asof_consistency_proof_is_exact_and_legacy_proofs_remain_supported(tmp_path, mutation):
    from backend.services.dataset_release.canonical import canonical_json_bytes

    def replace_proof(scope):
        proof = {
            "schema_version": "aistock_monthly_source_asof_consistency_v1",
            "snapshot_group_id": scope["snapshot_group_id"],
            "source_as_of": scope["source_as_of"],
            "isolation_level": "REPEATABLE READ READ ONLY",
            "post_snapshot_writer_check_performed": False,
            "status": "PASS",
        }
        if mutation == "time":
            proof["source_as_of"] = "2026-10-02T00:00:00+00:00"
        elif mutation == "snapshot":
            proof["snapshot_group_id"] = "another-snapshot"
        elif mutation == "isolation":
            proof["isolation_level"] = "READ COMMITTED"
        elif mutation == "performed":
            proof["post_snapshot_writer_check_performed"] = True
        elif mutation == "integer":
            proof["post_snapshot_writer_check_performed"] = 0
        elif mutation == "missing":
            proof.pop("post_snapshot_writer_check_performed")
        elif mutation == "unknown":
            proof["skip_missing"] = True
        reference = scope["repair_overlap_check_refs"][0]
        path = tmp_path / reference["id"]
        data = canonical_json_bytes(proof) + b"\n"
        path.write_bytes(data)
        reference.update(sha256=hashlib.sha256(data).hexdigest(), size=len(data))

    if mutation is None:
        assert _run(_pipeline(tmp_path, mutate=replace_proof), "SOURCE")["status"] == "PASS"
    else:
        with pytest.raises(MonthlyProducerError, match="source repair overlap artifact differs"):
            _run(_pipeline(tmp_path, mutate=replace_proof), "SOURCE")


def test_pipeline_rejects_caller_style_pass_without_full_scope(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path, mutate=lambda scope: scope.clear())
    with pytest.raises(MonthlyProducerError, match="gates and changes"):
        _run(pipeline, "SOURCE")


def test_pipeline_rejects_uncomputed_component_action(tmp_path: Path) -> None:
    pipeline = _pipeline(
        tmp_path,
        mutate=lambda scope: scope["component_actions"].update({"day": "REUSE"}),
    )
    with pytest.raises(MonthlyProducerError, match="change scope artifact differs"):
        _run(pipeline, "SOURCE")


def test_pipeline_rejects_scope_reference_not_pinned_by_output_bytes(tmp_path: Path) -> None:
    def mutate(scope: dict[str, Any]) -> None:
        scope["change_scope_refs"][0]["sha256"] = SHA

    with pytest.raises(MonthlyProducerError, match="not pinned by the producer output bytes"):
        _run(_pipeline(tmp_path, mutate=mutate), "SOURCE")


def test_consumer_requires_exact_manifest_readback_for_every_consumer(tmp_path: Path) -> None:
    def mutate(scope: dict[str, Any]) -> None:
        scope["consumer_readbacks"]["qe_p11"]["dataset_manifest_sha256"] = SHA

    with pytest.raises(MonthlyProducerError, match="consumer identity differs"):
        _run(_pipeline(tmp_path, stage="CONSUMER_VALIDATE", mutate=mutate), "CONSUMER_VALIDATE")


def test_consumer_rejects_readback_not_equal_to_pinned_artifact(tmp_path: Path) -> None:
    def mutate(scope: dict[str, Any]) -> None:
        scope["consumer_readbacks"]["qe_p11"]["coverage_counts"] = {"unresolved": 1}

    with pytest.raises(MonthlyProducerError, match="artifact content differs"):
        _run(_pipeline(tmp_path, stage="CONSUMER_VALIDATE", mutate=mutate), "CONSUMER_VALIDATE")


def test_deployment_requires_identical_three_node_manifest(tmp_path: Path) -> None:
    def mutate(scope: dict[str, Any]) -> None:
        scope["node_manifest_sha256"]["rdagent-node1"] = SHA

    with pytest.raises(MonthlyProducerError, match="node manifest"):
        _run(_pipeline(tmp_path, stage="DEPLOY", mutate=mutate), "DEPLOY")


def test_subprocess_producer_digest_changes_when_registered_script_bytes_change(
    tmp_path: Path,
) -> None:
    executable = tmp_path / "python.exe"
    executable.write_bytes(b"interpreter")
    script = tmp_path / "producer.py"
    script.write_text("print('one')\n", encoding="utf-8")

    def pipeline() -> RegisteredMonthlyPipeline:
        producer = SubprocessStageProducer(
            producer_id="official.monthly",
            producer_version="1",
            command=(str(executable), str(script), "--context", "{context}"),
            operation_state_root=tmp_path,
            project_root=tmp_path,
        )
        return RegisteredMonthlyPipeline(
            {
                stage: producer
                for stage in ("SOURCE", "BUILD", "DERIVE", "LOCAL_VALIDATE", "DEPLOY", "CONSUMER_VALIDATE")
            },
            artifact_roots=(tmp_path,),
        )

    before = pipeline().stage_identity("SOURCE")
    script.write_text("print('two')\n", encoding="utf-8")
    after = pipeline().stage_identity("SOURCE")
    assert before != after

def test_worker_requires_sealed_local_publication_flags_before_derivation(tmp_path):
    pipeline = _pipeline(tmp_path)
    with pytest.raises(MonthlyProducerError, match="publication policy"):
        pipeline.run_stage(
            stage="BUILD", operation_id="dmr_" + "1"*32, attempt=1,
            request={"candidate_only": True},
            plan={"candidate_only": True, "predecessor": {"dataset_manifest_sha256": SHA}},
            prior_receipts={"SOURCE": {"scope": {"component_actions": {key: "REUSE" for key in COMPONENTS}}}},
        )
