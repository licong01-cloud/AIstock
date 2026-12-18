"""Process-isolated candidate preparation for independent frozen date blocks.

Only the ordered Advisory day executor can write list/account facts. A block
child reads the same sealed request and publishes candidate CAS artifacts.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import date
import json
import os
from pathlib import Path
import subprocess
import sys

from .batch_inference_provider import native_worker_slot
from .models import HistoricalRangeArtifactRefV1, HistoricalRangeContractError

_RECEIPT = "AISTOCK_ADVISORY_CANDIDATE_BLOCK="


class CandidateBlockProcessRunner:
    def __init__(self, *, conn_factory, artifact_root, runtime_root, package_root, repository_root,
                 bridge_root, source_cache_root):
        self.conn_factory = conn_factory
        self.artifact_root = Path(artifact_root).resolve()
        self.runtime_root = Path(runtime_root).resolve()
        self.package_root = Path(package_root).resolve()
        self.repository_root = Path(repository_root).resolve()
        self.bridge_root = Path(bridge_root).resolve()
        self.source_cache_root = Path(source_cache_root).resolve()

    def produce(self, *, request_ref, request_payload, research_program_id, block, wanted):
        from .feature_panel_lifecycle import cache_profile_arguments

        # Bind the child to the actual controller connection target. Transfer
        # credentials only in the child environment, never the wire document.
        with self.conn_factory() as conn:
            info = conn.info
            target = {"host": info.host, "port": str(info.port), "dbname": info.dbname, "user": info.user}
            password = info.password
        env = os.environ.copy()
        env.update(TDX_DB_HOST=target["host"], TDX_DB_PORT=target["port"],
                   TDX_DB_NAME=target["dbname"], TDX_DB_USER=target["user"],
                   TDX_DB_PASSWORD=password or env.get("TDX_DB_PASSWORD", ""),
                   PGOPTIONS="-c default_transaction_read_only=on", PYTHONIOENCODING="utf-8",
                   PYTHONDONTWRITEBYTECODE="1")
        spec = {
            "request_ref": request_ref.model_dump(mode="json"),
            "resolved_request_hash": request_payload.resolved_request.request_payload_sha256,
            "program_id": research_program_id, "block": list(map(str, block)), "wanted": list(map(str, wanted)),
            "artifact_root": str(self.artifact_root), "runtime_root": str(self.runtime_root),
            "package_root": str(self.package_root), "repository_root": str(self.repository_root),
            "bridge_root": str(self.bridge_root), "source_cache_root": str(self.source_cache_root),
            "target": target, "feature_cache_args": cache_profile_arguments(),
        }
        try:
            with native_worker_slot():
                completed = subprocess.run(
                    [sys.executable, "-B", "-m", "backend.services.advisory_historical_range.candidate_block_worker"],
                    input=json.dumps(spec), cwd=self.repository_root, env=env, capture_output=True,
                    encoding="utf-8", errors="replace", text=True, timeout=7200,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                )
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("isolated Advisory candidate block timed out") from exc
        receipts = [json.loads(line[len(_RECEIPT):]) for line in completed.stdout.splitlines()
                    if line.startswith(_RECEIPT)]
        if len(receipts) != 1:
            raise RuntimeError("isolated Advisory candidate block returned no unique receipt")
        receipt = receipts[0]
        results = receipt.get("results", [])
        if ([row.get("trade_date") for row in results] != list(map(str, wanted[:len(results)]))
                or receipt.get("resolved_request_hash") != spec["resolved_request_hash"]
                or receipt.get("program_id") != research_program_id):
            raise ValueError("isolated Advisory candidate block receipt differs from the frozen request")
        for row in results:
            ref = HistoricalRangeArtifactRefV1.model_validate(row["candidate_ref"])
            if ref.artifact_kind.value != "CANDIDATE_ARTIFACT":
                raise ValueError("isolated Advisory candidate block returned a different artifact kind")
            yield date.fromisoformat(row["trade_date"]), ref
        if completed.returncode or receipt.get("status") != "COMPLETE":
            from .executor import HistoricalRangeDayWaitingInput
            from backend.services.trading_core.errors import ArtifactGenerationFailedError

            reasons = tuple(receipt.get("reason_codes") or ("ADVISORY_HR_CANDIDATE_CHILD_FAILED",))
            context = {"error_type": receipt.get("error_type"), "failed_date": receipt.get("failed_date"),
                       "reason_code": reasons[0]}
            if receipt.get("status") == "WAITING_INPUT":
                raise HistoricalRangeDayWaitingInput(reasons[0], "isolated candidate input unavailable",
                                                     reason_codes=reasons)
            if receipt.get("status") == "FAILED":
                raise HistoricalRangeContractError(reasons[0], "isolated candidate contract failed", context=context)
            raise ArtifactGenerationFailedError("isolated candidate computation failed", context=context)
        if len(results) != len(wanted):
            raise ValueError("isolated Advisory candidate block omitted a requested day")


def main() -> int:
    from backend.db.pg_pool import get_conn
    from backend.services.strategy_package.selection_computation import parse_selection_runtime_profile_for_computation
    from .artifact_store import HistoricalRangeArtifactStore
    from .composition import build_historical_range_candidate_producer
    from .executor import _classify_failure
    from .models import HistoricalRangeAlphaMode, HistoricalRangeResolvedRequestArtifactPayloadV1
    from . import feature_panel_lifecycle

    spec = json.load(sys.stdin)
    receipt = {"resolved_request_hash": spec["resolved_request_hash"], "program_id": spec["program_id"], "results": []}
    day = None
    try:
        @contextmanager
        def readonly():
            with get_conn(autocommit=True, manage_transaction=False) as conn:
                info = conn.info
                actual = {"host": info.host, "port": str(info.port), "dbname": info.dbname, "user": info.user}
                if actual != spec["target"]:
                    raise ValueError("isolated worker database identity differs from controller")
                conn.set_session(readonly=True, autocommit=False)
                try:
                    yield conn
                finally:
                    conn.rollback()

        root = Path(spec["artifact_root"])
        store = HistoricalRangeArtifactStore(root=root)
        request_ref = HistoricalRangeArtifactRefV1.model_validate(spec["request_ref"])
        envelope = store.load_readonly(request_ref)
        request = HistoricalRangeResolvedRequestArtifactPayloadV1.model_validate(envelope.payload)
        if request.resolved_request.request_payload_sha256 != spec["resolved_request_hash"]:
            raise ValueError("isolated candidate request hash differs from its sealed artifact")
        program = next(item for item in request.resolved_request.frozen_programs
                       if item.research_program_id == spec["program_id"])
        if (program.alpha_mode is not HistoricalRangeAlphaMode.SINGLE_ALPHA
                or parse_selection_runtime_profile_for_computation(program.runtime_config).hmm.enabled
                or program.resolved_hmm_binding_set_ref is not None
                or getattr(program.admitted_package_projection, "account_decision_method", None)):
            raise ValueError("isolated candidate block cannot change HMM or ordered account context")
        plan = program.selection_input_source_plan
        if plan is None:
            raise ValueError("isolated candidate block requires a frozen input plan")
        block = tuple(date.fromisoformat(value) for value in spec["block"])
        wanted = tuple(date.fromisoformat(value) for value in spec["wanted"])
        if tuple(sorted(set(block))) != block or tuple(sorted(set(wanted))) != wanted or not set(wanted) <= set(block):
            raise ValueError("isolated candidate block has invalid dates")
        producer = build_historical_range_candidate_producer(
            conn_factory=readonly, candidate_artifact_root=root, task_runtime_root=Path(spec["runtime_root"]),
            package_asset_root=Path(spec["package_root"]), repository_root=Path(spec["repository_root"]),
            hmm_snapshot_provider=None, enable_candidate_processes=False,
        )
        bridge = producer._batch_inference_provider
        bridge.temporary_root = Path(spec["bridge_root"]).resolve()
        producer._source_verifier._source_cache_root = Path(spec["source_cache_root"]).resolve()
        feature_panel_lifecycle.cache_profile_arguments = lambda: list(spec["feature_cache_args"])
        with bridge.batch_dates(trade_dates=block, run_id=plan["run_id"], source_revision=plan["plan_hash"],
                                source_plan=plan):
            for day in wanted:
                produced = producer.produce(request_payload=request, research_program_id=program.research_program_id,
                                            decision_trade_date=day, request_artifact_ref=request_ref)
                receipt["results"].append({"trade_date": str(day),
                                           "candidate_ref": produced.candidate_artifact_ref.model_dump(mode="json")})
        receipt["status"] = "COMPLETE"
    except Exception as exc:
        status, reasons = _classify_failure(exc)
        receipt.update(status=status.value, reason_codes=reasons, error_type=type(exc).__name__,
                       failed_date=str(day) if day is not None else None)
    print(_RECEIPT + json.dumps(receipt, ensure_ascii=False), flush=True)
    return 0 if receipt["status"] == "COMPLETE" else 1


if __name__ == "__main__":
    raise SystemExit(main())
