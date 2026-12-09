"""Read-only verification of complete native DATABASE checkpoints.

Scoring keeps its original closed code binding. This separate verifier may
ignore revisions of datasets the bound native model never reads, but must
reproduce its entire raw-frame proof and every used partition version.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import sys
from time import perf_counter

from backend.inference_engine import InferenceEngine
from . import input_source_plan as sources
from .inference_inputs import _DATABASE_PREFETCH_DATASETS
from .inference_session import PORTABLE_WORKSPACE_ID, inference_output_lease
from .selection_signal_kernel import SelectionSignalDayV1
from .source_evidence import read_input_capture

CONTRACT = "native_database_checkpoint_verification_v1"


def _require_same_used_partitions(previous, current):
    if not isinstance(previous, dict) or not isinstance(current, dict):
        raise sources.SourcePlanError("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", owner="Data")
    for key in ("schema_version", "start", "end", "ledger_available", "snapshot_kind", "model_compute_in_transaction"):
        if previous.get(key) != current.get(key):
            raise sources.SourcePlanError("SOURCE_INPUT_DRIFT", owner="Data", component="capture_contract")
    required = set(_DATABASE_PREFETCH_DATASETS)

    def pins(capture):
        rows = capture.get("partition_refs")
        if capture.get("ledger_available") is not True or not isinstance(rows, list):
            raise sources.SourcePlanError("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", owner="Data")
        selected = {}
        for row in rows:
            if not isinstance(row, dict):
                raise sources.SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID", owner="Data")
            if row.get("dataset") not in required:
                continue
            key = row["dataset"], row.get("trade_date")
            if key in selected or not isinstance(key[1], str):
                raise sources.SourcePlanError("SOURCE_CAPTURE_REFERENCE_INVALID", owner="Data")
            selected[key] = row
        if {key[0] for key in selected} != required:
            raise sources.SourcePlanError("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", owner="Data")
        return selected

    if pins(previous) != pins(current):
        raise sources.SourcePlanError("SOURCE_INPUT_DRIFT", owner="Data", component="model_partition_versions")


class DatabaseCheckpointVerifier(InferenceEngine):
    """Reuse native reads/proofs; this engine cannot run model inference."""

    def run_inference(self, *args, **kwargs):
        raise RuntimeError("checkpoint verification cannot run model inference")

    def verify_checkpoint(self, *, node_root, **kwargs):
        self._original_capture = read_input_capture(node_root, kwargs["previous"]["input_context"])
        return super().verify_historical_db_frames(**kwargs)

    def _historical_db_frame_proof(self, history, fundamental, capture, **kwargs):
        _require_same_used_partitions(self._original_capture, capture)
        # All used versions must be exact. Only then may the ORIGINAL ledger
        # digest be used to reproduce the original proof of complete numerical
        # frames, universe, PIT, window and resolution. No scores are computed.
        return super()._historical_db_frame_proof(
            history, fundamental,
            {**capture, "input_revision_sha256": self._original_capture["input_revision_sha256"]},
            **kwargs,
        )


def verify_complete_checkpoint(args):
    from scripts import strategy_package_live_inference as native

    os.environ.setdefault("AISTOCK_INFERENCE_NATURAL_DAY_MULTIPLIER", "1.8")
    os.environ.setdefault("AISTOCK_INFERENCE_NATURAL_DAY_BUFFER", "20")
    verifier_digest = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if not args.resume or not args.historical_read_only or not args.portable_workspaces or args.consumer_scope != "ADVISORY":
        raise ValueError("checkpoint verifier requires an own read-only portable Advisory exact retry")
    root = Path(args.temp_root).resolve(strict=True)
    output = Path(args.output_path).resolve(strict=True)
    if not output.is_relative_to(root):
        raise ValueError("checkpoint escaped its task root")
    source = sources.load_source_plan(args.source_plan_file, consumer_scope=args.consumer_scope, run_id=args.run_id)
    if source["plan_hash"] != args.input_revision:
        raise ValueError("checkpoint input revision differs from its source plan")
    plan = json.loads(Path(args.historical_plan).read_bytes())
    if not isinstance(plan, list) or not plan:
        raise ValueError("checkpoint requires a nonempty native clock plan")
    parsed = []
    for row in plan:
        if not isinstance(row, dict) or set(row) - {
            "decision_date", "data_cutoff", "target_trade_date", "runtime_workspace", "pit_identity", "request_id",
        }:
            raise ValueError("checkpoint clock plan has unsupported fields")
        clocks = SelectionSignalDayV1(*(date.fromisoformat(row[key]) for key in (
            "decision_date", "data_cutoff", "target_trade_date")))
        if sources.resolve_prediction_source(source, clocks)["source"] != "DATABASE":
            raise ValueError("separate verifier supports only complete database checkpoints")
        request_id = row.get("request_id")
        if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
            raise ValueError("checkpoint model request identity is invalid")
        parsed.append((clocks, Path(row.get("runtime_workspace", args.runtime_workspace)).resolve(strict=True),
                       row.get("pit_identity"), request_id))
    pairs = [(clocks.decision_date, request_id) for clocks, _, _, request_id in parsed]
    if (len(set(pairs)) != len(pairs) or pairs != sorted(pairs, key=lambda pair: pair[0])
            or any(request_id is None and sum(day == other for other, _ in pairs) > 1 for day, request_id in pairs)):
        raise ValueError("checkpoint clocks are duplicated or out of order")
    identities = native._portable_plan_workspaces(parsed)

    def binding():
        return native._plan_binding(plan, parsed, args.consumer_scope, args.run_id, args.input_revision, False,
                                    workspace_identities=native._portable_plan_workspaces(parsed))

    expected_binding = binding()
    before = output.read_bytes()
    index = json.loads(before)
    if (index.get("ok") is not True or index.get("status") != "COMPLETE"
            or index.get("binding") != expected_binding or index.get("consumer_scope") != args.consumer_scope
            or index.get("run_id") != args.run_id or index.get("workspace_identity_contract") != PORTABLE_WORKSPACE_ID
            or not isinstance(index.get("results"), list) or len(index["results"]) != len(parsed)):
        raise ValueError("exact retry checkpoint/code/consumer/run identity changed")
    results_root = (output.parent / (output.stem + "_dates")).resolve()
    verified = []
    with ExitStack() as stack:
        inputs = None
        engine = DatabaseCheckpointVerifier(required_window_resolver=native._strategy_package_required_window)
        for ordinal, (clocks, workspace, pit_identity, request_id) in enumerate(parsed):
            item = index["results"][ordinal]
            path = Path(item["output_path"]).resolve(strict=True)
            if (not path.is_relative_to(results_root) or path != native._day_output(results_root, clocks, request_id)
                    or item.get("trade_date") != str(clocks.decision_date) or item.get("request_id") != request_id
                    or hashlib.sha256(path.read_bytes()).hexdigest() != item.get("sha256")
                    or json.loads(path.with_name("commit.json").read_bytes()) != {
                        "binding": expected_binding, "clocks": clocks.to_dict(), "sha256": item["sha256"]}):
                raise ValueError("checkpoint score path/content/commit identity changed")
            native._verify_owned_day(path, clocks=clocks, binding=expected_binding, consumer_scope=args.consumer_scope,
                                     run_id=args.run_id, request_id=request_id, workspace_identity=identities[ordinal])
            previous = json.loads(path.read_bytes())
            route = sources.resolve_prediction_source(source, clocks)
            if previous["input_context"].get("source_plan_receipt") != sources.input_receipt(route, previous):
                raise sources.SourcePlanError("SOURCE_CHECKPOINT_RECEIPT_MISMATCH")
            if inputs is None or inputs.source_plan_route != route:
                if inputs is not None:
                    inputs.close()
                inputs = sources.create_input_session(source, clocks, consumer_scope=args.consumer_scope,
                                                     run_id=args.run_id, max_bytes=128 * 1024**2,
                                                     root_override=args.dataset_root)
                stack.callback(inputs.close)
                engine.input_session = inputs
            engine.verify_checkpoint(node_root=output.parent, workspace=workspace,
                                     pit_identity=pit_identity, clocks=clocks, previous=previous)
            verified.append((path, item["sha256"]))
        if (output.read_bytes() != before or expected_binding != binding()
                or hashlib.sha256(Path(__file__).read_bytes()).hexdigest() != verifier_digest
                or any(hashlib.sha256(path.read_bytes()).hexdigest() != digest for path, digest in verified)):
            raise ValueError("checkpoint/code changed during exact retry")
    return {"verification_contract": CONTRACT, "verified_scores": len(verified), "resource_loads": {},
            "new_score_commits": 0, "binding": expected_binding,
            "verifier_sha256": verifier_digest}


def main():
    parser = argparse.ArgumentParser()
    for name in ("runtime-workspace", "historical-plan", "consumer-scope", "run-id", "input-revision",
                 "temp-root", "output-path", "source-plan-file"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--dataset-root")
    for flag in ("resume", "historical-read-only", "portable-workspaces"):
        parser.add_argument("--" + flag, action="store_true")
    args = parser.parse_args()
    started = perf_counter()
    try:
        # Share the native runner's OS lease. A concurrent writer must fail
        # before any checkpoint/input read, including across worker restarts.
        with inference_output_lease(Path(args.output_path)):
            result = verify_complete_checkpoint(args)
        result["seconds"] = perf_counter() - started
        print("AISTOCK_HISTORICAL_EXACT_RETRY=" + json.dumps(result))
        return 0
    except Exception as exc:
        from .batch_inference_provider import sanitized_native_failure

        failure = sanitized_native_failure({"error_type": type(exc).__name__,
            "reason_code": getattr(exc, "reason_code", None), "message": str(exc),
            "failed_stage": "checkpoint_verification"})
        print("AISTOCK_LIVE_INFERENCE_ERROR=" + json.dumps(failure), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
