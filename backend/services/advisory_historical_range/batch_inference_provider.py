"""Advisory-owned, read-only native-provider adapter to the shared node runner.

No selection, fusion, HMM, persistence or account algorithm is duplicated.
Native package preparation still dispatches single/multi-alpha legs. Only this
consumer's bounded prefetch uses one node session per frozen leg/date block.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import date
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import uuid
from threading import Condition
from typing import Any

from backend.infra.wsl_qlib_runner import win_to_wsl_path
from backend.services.strategy_package.live_inference import LiveInferenceResult, WslStrategyPackageInferenceProvider
from backend.services.trading_core.errors import DataUnavailableError
from backend.services.canonical_pit_inference_boundary import (
    manifest_inference_pit_identity,
    resolve_inference_pit_identity,
)

from .inference_session import (
    PORTABLE_WORKSPACE_ID,
    portable_workspace_identity as _workspace_identity,
    read_historical_node_score,
)
from .selection_signal_kernel import SelectionSignalDayV1
from . import input_source_plan as source_plans


# Native children share the Windows/WSL host across Programs and requests.
# Allow a serial worker on a smaller host; admit parallel workers only with
# observed physical headroom. The real SingleAlpha benchmark peaked <10 GiB
# per process. Waiting here never changes any task, service, or committed day.
_NATIVE_WORKER_CONDITION = Condition()
_NATIVE_WORKERS = 0
_NATIVE_WORKER_CAPACITY = 1


@contextmanager
def native_worker_slot():
    import psutil

    global _NATIVE_WORKERS, _NATIVE_WORKER_CAPACITY
    with _NATIVE_WORKER_CONDITION:
        def can_start():
            return _NATIVE_WORKERS == 0 or (_NATIVE_WORKERS < _NATIVE_WORKER_CAPACITY
                and psutil.virtual_memory().available >= 12 * 1024**3)
        _NATIVE_WORKER_CONDITION.wait_for(can_start, timeout=None)
        if _NATIVE_WORKERS == 0:
            # Reserve the measured per-worker memory before children reach
            # their RSS peaks; observation alone would permit overbooking while
            # several children are still starting.
            available = psutil.virtual_memory().available
            _NATIVE_WORKER_CAPACITY = max(1, min(source_plans.PORTABLE_DYNAMIC_PARALLEL_BLOCKS,
                                                  (available - 3 * 1024**3) // 10_000_000_000))
        _NATIVE_WORKERS += 1
    try:
        yield
    finally:
        with _NATIVE_WORKER_CONDITION:
            _NATIVE_WORKERS -= 1
            _NATIVE_WORKER_CONDITION.notify_all()


def sanitized_native_failure(value: Any) -> dict[str, Any]:
    """Keep bounded worker diagnostics, never its shell, environment or traceback."""
    if not isinstance(value, dict):
        return {}
    result = {}
    for key in ("error_type", "reason_code", "failed_stage"):
        item = value.get(key)
        if isinstance(item, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", item):
            result[key] = item
    clocks = value.get("failed_clocks")
    if isinstance(clocks, dict):
        try:
            result["failed_clocks"] = {key: date.fromisoformat(clocks[key]).isoformat()
                                      for key in ("decision_date", "data_cutoff", "target_trade_date")}
        except (KeyError, TypeError, ValueError):
            pass
    message = value.get("message")
    details = value.get("feature_filter")
    if isinstance(message, str) and len(message) <= 32768:
        # The existing CLI serializes ValueError(message, receipt) as a tuple.
        # Extract the typed receipt without persisting arbitrary exception args.
        if message.startswith("("):
            try:
                args = ast.literal_eval(message)
                if isinstance(args, tuple) and len(args) == 2 and isinstance(args[0], str):
                    message, details = args
            except (ValueError, SyntaxError, RecursionError):
                pass
        for key, secret in os.environ.items():
            if any(part in key.upper() for part in ("PASSWORD", "TOKEN", "SECRET", "API_KEY", "WEBHOOK", "DSN")) and secret:
                message = message.replace(secret, "[REDACTED]")
        message = re.sub(r"(?i)(?:[a-z][a-z0-9+.-]*://)[^\s\"']+", "[REDACTED_URI]", message)
        message = re.sub(r"(?i)\b(password|token|secret|api_key|authorization)\s*[:=]\s*[^\s,;]+",
                         r"\1=[REDACTED]", message)
        result["message"] = message[:1500]
    if isinstance(details, dict):
        feature_filter = {key: item for key in ("input_rows", "kept_rows", "dropped_rows", "invalid_cell_count")
                          if type(item := details.get(key)) is int and 0 <= item <= 10**12}
        columns = details.get("invalid_column_details")
        if isinstance(columns, list):
            feature_filter["invalid_column_details"] = [
                {"column": item["column"], "invalid_count": item["invalid_count"]}
                for item in columns[:200] if isinstance(item, dict)
                and isinstance(item.get("column"), str)
                and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,199}", item["column"])
                and type(item.get("invalid_count")) is int and 0 <= item["invalid_count"] <= 10**12
            ]
        if feature_filter:
            result["feature_filter"] = feature_filter
    return result


def _worker_failure(completed: Any) -> dict[str, Any]:
    marker = "AISTOCK_LIVE_INFERENCE_ERROR="
    # Only the structured marker belongs to this protocol. Shell stderr can
    # contain connection credentials and is deliberately never copied.
    for line in reversed((getattr(completed, "stderr", "") or "").splitlines()):
        if line.startswith(marker) and len(line) <= 65536:
            try:
                return sanitized_native_failure(json.loads(line[len(marker):]))
            except (ValueError, TypeError):
                continue
    return {}


@dataclass
class _BatchScope:
    days: tuple[date, ...]
    run_id: str
    source_revision: str
    executions: dict[str, tuple[Path, dict[str, Any]]] = field(default_factory=dict)
    source_plan: dict[str, Any] | None = None
    seed_executions: dict[str, tuple[Path, dict[str, Any], dict[str, Path]]] = field(default_factory=dict)
    file_pit_by_day: dict[date, dict] = field(default_factory=dict)


class AdvisoryBatchInferenceProvider(WslStrategyPackageInferenceProvider):
    can_batch_seeds = True

    def __init__(self, *, temporary_root: Path, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.temporary_root = temporary_root.resolve()
        if self.temporary_root.drive.upper() != "X:":
            raise ValueError("Advisory node bridge temporary root must resolve to Windows X")
        self._scope: ContextVar[_BatchScope | None] = ContextVar(f"advisory_batch_{id(self)}", default=None)

    @property
    def can_batch_historical_package(self) -> bool:
        scope = self._scope.get()
        return scope is not None and scope.source_plan is not None

    @contextmanager
    def batch_dates(self, *, trade_dates: tuple[date, ...], run_id: str, source_revision: str,
                    source_plan: dict[str, Any] | None = None):
        if not trade_dates or any(left >= right for left, right in zip(trade_dates, trade_dates[1:])):
            raise ValueError("batch provider requires the exact increasing native date plan")
        if not run_id or not source_revision:
            raise ValueError("batch scope requires its own native run/source revision")
        if source_plan is not None:
            source_plan = source_plans.validate_source_plan(source_plan, consumer_scope="ADVISORY", run_id=run_id)
            if (source_plan["plan_hash"] != source_revision
                    or not set(map(str, trade_dates)).issubset(row["decision_date"] for row in source_plan["days"])):
                raise ValueError("batch source plan differs from native run/revision/date block")
            current = self._scope.get()
            if current is not None:
                if (current.source_plan != source_plan or current.run_id != run_id
                        or current.source_revision != source_revision or not set(trade_dates).issubset(current.days)):
                    raise ValueError("nested source scope differs from this consumer's active plan")
                yield
                return
        token = self._scope.set(_BatchScope(trade_dates, run_id, source_revision, source_plan=source_plan))
        try:
            yield
        finally:
            self._scope.reset(token)  # No other consumer's task or process is controlled.

    def run(self, *, workspace: Any, trade_date: date, cutoff_date: date | None = None,
            historical_read_only: bool = False) -> LiveInferenceResult:
        if not historical_read_only:
            raise ValueError("Advisory historical bridge does not publish production signals")
        scope = self._scope.get()
        if scope is None:
            scope = _BatchScope((trade_date,), uuid.uuid4().hex, "standalone_read")
        if trade_date not in scope.days:
            raise ValueError("native provider requested a day outside its own batch scope")
        # The existing historical native preparation maps C=D. Other clocks
        # remain explicit standalone requests; never silently change them.
        cutoff = cutoff_date or trade_date
        if scope.source_plan is None and len(scope.days) > 1 and cutoff != trade_date:
            raise ValueError("native multi-day preparation requires its declared C=D mapping")
        declared = self._declared_clocks(scope)
        if declared is not None and declared[trade_date].data_cutoff != cutoff:
            raise ValueError("native cutoff differs from frozen source plan")
        manifest = json.loads((workspace.workspace_path / "manifest.json").read_text(encoding="utf-8"))
        pit = manifest_inference_pit_identity(manifest)
        date_bound = bool(pit and pit.get("universe_codes"))
        # An actual frozen member list belongs to its own as-of day. Never
        # apply it to the other days of a prefetch block or invent their PIT
        # receipts. Those native workspaces are consumed independently until
        # their owner supplies one explicit PIT identity per plan item.
        days = (trade_date,) if date_bound else scope.days
        workspace_identity = _workspace_identity(workspace.workspace_path)
        identity = workspace_identity
        if scope.source_plan is not None:
            identity += ":" + scope.source_plan["plan_hash"]
        if date_bound or len(scope.days) == 1:
            identity += ":" + trade_date.isoformat() + ":" + cutoff.isoformat()
        if identity not in scope.executions:
            clocks = tuple(declared[day] if declared is not None else
                           SelectionSignalDayV1(day, day if len(days) > 1 else cutoff, day) for day in days)
            scope.executions[identity] = self._execute(workspace.workspace_path, clocks, scope)
        root, index = scope.executions[identity]
        requested_clock = declared[trade_date] if declared is not None else SelectionSignalDayV1(trade_date, cutoff, trade_date)
        return self._read_result(
            root=root, index=index, scope=scope, clocks=requested_clock,
            shape="DATE_BOUND_FROZEN_PIT" if date_bound else "NATIVE_DATE_BLOCK",
            workspace_identity=workspace_identity,
        )

    def run_seed_batch(
        self,
        *,
        workspaces: Mapping[str, Any],
        trade_date: date,
        cutoff_date: date | None = None,
    ) -> dict[str, LiveInferenceResult]:
        """Run all frozen seeds for one day in the shared native WSL session."""
        if not workspaces or any(not isinstance(seed, str) or not seed.strip() for seed in workspaces):
            raise ValueError("historical seed batch requires an explicit nonempty seed roster")
        scope = self._scope.get() or _BatchScope((trade_date,), uuid.uuid4().hex, "standalone_read")
        if trade_date not in scope.days:
            raise ValueError("native seed batch requested a day outside its own batch scope")
        cutoff = cutoff_date or trade_date
        declared = self._declared_clocks(scope)
        clocks = declared[trade_date] if declared is not None else SelectionSignalDayV1(trade_date, cutoff, trade_date)
        if clocks.data_cutoff != cutoff:
            raise ValueError("native cutoff differs from frozen source plan")
        paths = {seed: prepared.workspace_path.resolve() for seed, prepared in workspaces.items()}
        pits = [manifest_inference_pit_identity(json.loads((path / "manifest.json").read_bytes()))
                for path in paths.values()]
        date_bound = any(pit and pit.get("universe_codes") for pit in pits)
        file_pits = self._file_seed_batch_pits(scope, current=clocks, requested=pits, declared=declared) if date_bound else {}
        days = (trade_date,) if (date_bound and not file_pits) or (declared is None and cutoff != trade_date) else scope.days
        requests = tuple(
            declared[day] if declared is not None else SelectionSignalDayV1(day, cutoff if day == trade_date else day, day)
            for day in days
        )
        workspace_identities = {
            seed: _workspace_identity(path, omit_bound_day_pit=bool(file_pits)) for seed, path in paths.items()
        }
        identity = hashlib.sha256(json.dumps(
            [list(workspace_identities.items()), [day.to_dict() for day in requests]],
            sort_keys=True,
        ).encode()).hexdigest()
        if identity not in scope.seed_executions:
            root, index = self._execute(next(iter(paths.values())), requests, scope, seed_workspaces=paths,
                                        **({"pit_by_day": file_pits} if file_pits else {}))
            scope.seed_executions[identity] = root, index, paths
        root, index, producer_paths = scope.seed_executions[identity]
        return {
            seed: self._read_result(
                root=root, index=index, scope=scope, clocks=clocks,
                shape="NATIVE_SEED_BATCH", seed=seed, workspace=path,
                workspace_identity=workspace_identities[seed],
            )
            for seed, path in producer_paths.items()
        }

    @staticmethod
    def _file_seed_batch_pits(scope, *, current, requested, declared) -> dict[date, dict]:
        from backend.data_service.frozen_dataset import FrozenDatasetError

        if scope.source_plan is None or declared is None or len(scope.days) <= 1:
            return {}
        if not all(pit and pit.get("universe_codes") for pit in requested):
            return {}
        with ExitStack() as owned:
            dataset = None
            for day in scope.days:
                if day in scope.file_pit_by_day:
                    continue
                route = source_plans.resolve_prediction_source(scope.source_plan, declared[day])
                if route["source"] != "DATASET_FILES" or route.get("pit_policy") is None:
                    return {}
                root = scope.source_plan["file_source"]["binding"]["profile"]["controller_paths"]["candidate_root"]
                try:
                    if route.get("qe_native_panel_binding_hash") and dataset is None:
                        session = source_plans.create_input_session(
                            scope.source_plan, declared[day], consumer_scope="ADVISORY",
                            run_id=scope.run_id, max_bytes=0, root_override=root,
                        )
                        owned.callback(session.close)
                        dataset = session.file_dataset
                    scope.file_pit_by_day[day] = source_plans.frozen_file_pit_for_day(
                        scope.source_plan, declared[day], consumer_scope="ADVISORY", root_override=root,
                        **({"file_dataset": dataset} if dataset is not None else {}),
                    )
                except (source_plans.SourcePlanError, FrozenDatasetError):
                    return {}  # Let the ordered native request surface the affected day and reason.
        actual = resolve_inference_pit_identity(scope.file_pit_by_day[current.decision_date], version_tag="historical")
        if any(resolve_inference_pit_identity(pit, version_tag="historical") != actual for pit in requested):
            return {}
        return scope.file_pit_by_day

    @staticmethod
    def _declared_clocks(scope: _BatchScope) -> dict[date, SelectionSignalDayV1] | None:
        if scope.source_plan is None:
            return None
        return {date.fromisoformat(row["decision_date"]): SelectionSignalDayV1(*(
            date.fromisoformat(row[key]) for key in ("decision_date", "data_cutoff", "target_trade_date")))
            for row in scope.source_plan["days"]}

    def _read_result(
        self,
        *,
        root: Path,
        index: dict[str, Any],
        scope: _BatchScope,
        clocks: SelectionSignalDayV1,
        shape: str,
        seed: str | None = None,
        workspace: Path | None = None,
        workspace_identity: str | None = None,
    ) -> LiveInferenceResult:
        trade_date = clocks.decision_date
        matching = [row for row in index.get("results", [])
                    if row.get("trade_date") == str(trade_date) and row.get("request_id") == seed]
        if len(matching) > 1:
            raise ValueError("own batch returned two results for the same date and seed")
        item = matching[0] if matching else None
        if item is None:
            raise DataUnavailableError("own native inference batch did not complete the requested day", context={
                "reason_code": index.get("reason_code", "advisory_batch_day_incomplete"),
                "failed_stage": index.get("failed_stage"), "failed_clocks": index.get("failed_clocks"),
                "batch_status": index.get("status"), "trade_date": trade_date.isoformat(),
                "own_batch_index": str(root / "batch.json"),
                **({"native_failure": index["native_failure"]} if index.get("native_failure") else {}),
                **({"source_gap_receipt": index["source_gap_receipt"]} if "source_gap_receipt" in index else {}),
            })
        is_portable = index.get("workspace_identity_contract") == PORTABLE_WORKSPACE_ID
        payload = read_historical_node_score(
            root=root, index=index, item=item, consumer_scope="ADVISORY", run_id=scope.run_id,
            clocks=clocks.to_dict(), seed=seed,
            expected_workspace=win_to_wsl_path(str(workspace)) if workspace is not None and not is_portable else None,
            expected_workspace_identity=workspace_identity if is_portable else None,
        )
        metadata = payload["metadata"]
        if scope.source_plan is not None:
            route = source_plans.resolve_prediction_source(scope.source_plan, clocks)
            if payload["input_context"].get("source_plan_receipt") != source_plans.input_receipt(route, payload):
                raise ValueError("own batch daily source plan/content receipt mismatch")
        metadata = deepcopy(metadata)
        if scope.source_plan is not None:
            # The native artifact's v2 context is intentionally normalized by
            # its owner. Preserve the original receipt in provider metadata;
            # do not extend/overwrite that other module's closed v2 hash.
            metadata["selection_native_input_context"] = deepcopy(payload["input_context"])
        metadata.update(inference_backend="wsl", wsl_distro=self.distro, wsl_conda_env=self.conda_env,
                        inference_batch_status=index["status"], inference_batch_index=str(root / "batch.json"),
                        inference_batch_shape=shape)
        return LiveInferenceResult(scores=payload["scores"], metadata=metadata, universe_count=payload["universe_count"],
                                   source_read_receipts=payload["source_read_receipts"], input_context=payload["input_context"])

    def _execute(
        self,
        workspace: Path,
        clocks: tuple[SelectionSignalDayV1, ...],
        scope: _BatchScope,
        *,
        seed_workspaces: Mapping[str, Path] | None = None,
        pit_by_day: Mapping[date, dict] | None = None,
    ) -> tuple[Path, dict[str, Any]]:
        from scripts.strategy_package_live_inference import _atomic_json

        requested_days = [day.to_dict() for day in clocks]
        if seed_workspaces is not None:
            requested_days = [
                {**day, "request_id": seed, "runtime_workspace": win_to_wsl_path(str(path)),
                 **({"pit_identity": pit_by_day[date.fromisoformat(day["decision_date"])]} if pit_by_day else {})}
                for day in requested_days for seed, path in seed_workspaces.items()
            ]
        if scope.source_plan is not None:
            portable_days = [{key: value for key, value in row.items() if key != "runtime_workspace"}
                             for row in requested_days]
            workspaces = seed_workspaces if seed_workspaces is not None else {None: workspace}
            identity = [PORTABLE_WORKSPACE_ID, scope.source_plan["plan_hash"], portable_days,
                        [(seed, _workspace_identity(path, omit_bound_day_pit=bool(pit_by_day)))
                         for seed, path in workspaces.items()]]
            execution_key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        else:
            execution_key = uuid.uuid4().hex
        root = (self.temporary_root / "ADVISORY" / hashlib.sha256(scope.run_id.encode()).hexdigest() / execution_key).resolve()
        if not root.is_relative_to(self.temporary_root):
            raise ValueError("batch node output escaped its owned X root")
        root.mkdir(parents=True, exist_ok=scope.source_plan is not None)
        plan_path, output = root / "plan.json", root / "batch.json"
        if scope.source_plan is not None:
            # Each launcher binds its own local paths. The worker binds the same
            # logical requests and asset bytes across launches.
            locators = [win_to_wsl_path(str(workspace)), requested_days]
            locator_id = hashlib.sha256(json.dumps(locators, sort_keys=True).encode()).hexdigest()
            plan_path = root / f"plan-{locator_id}.json"
        if plan_path.exists():
            if json.loads(plan_path.read_bytes()) != requested_days:
                raise ValueError("saved native dates differ from frozen task source plan")
        else:
            _atomic_json(plan_path, requested_days)
        arguments = ["scripts/strategy_package_live_inference.py", "--runtime-workspace", win_to_wsl_path(str(workspace)),
                     "--historical-plan", win_to_wsl_path(str(plan_path)), "--historical-read-only",
                     "--consumer-scope", "ADVISORY", "--run-id", scope.run_id, "--input-revision", scope.source_revision,
                     "--temp-root", win_to_wsl_path(str(root)), "--output-path", win_to_wsl_path(str(output))]
        verification_only = False
        if scope.source_plan is not None:
            source_path = root / "source-plan.json"
            if source_path.exists():
                if json.loads(source_path.read_bytes()) != scope.source_plan:
                    raise ValueError("saved native source plan drifted; original inputs are not overwritten")
            else:
                _atomic_json(source_path, scope.source_plan)
            arguments.extend(["--source-plan-file", win_to_wsl_path(str(source_path)), "--portable-workspaces"])
            if output.exists() or (root / "batch_dates").exists():
                arguments.append("--resume")  # Native runner validates real DB inputs and complete own commits.
            if scope.source_plan["file_source"] is not None:
                source_root = scope.source_plan["file_source"]["binding"]["profile"]["controller_paths"]["candidate_root"]
                arguments.extend(["--dataset-root", win_to_wsl_path(source_root)])
            if output.is_file():
                previous = json.loads(output.read_bytes())
                if (previous.get("status") == "COMPLETE" and previous.get("ok") is True
                        and all(source_plans.resolve_prediction_source(scope.source_plan, day)["source"] == "DATABASE"
                                for day in clocks)):
                    # This verifier never scores models or changes the old index.
                    # The original numerical code binding is still checked exact.
                    arguments = ["-m", "backend.services.advisory_historical_range.checkpoint_verifier", *arguments[1:]]
                    verification_only = True
        if not verification_only and (scope.source_plan or {}).get("file_source") is not None:
            from .feature_panel_lifecycle import cache_profile_arguments

            arguments.extend(cache_profile_arguments())
        command = (f"source {self.conda_sh} && conda activate {self.conda_env} && cd {self._quote(win_to_wsl_path(str(self.repo_root)))} && "
                   + self._build_env_exports(historical_read_only=True) + " python " + " ".join(self._quote(arg) for arg in arguments))
        previous_index_stamp = output.stat().st_mtime_ns if output.exists() else None
        try:
            with native_worker_slot():
                completed = subprocess.run(["wsl", "-d", self.distro, "bash", "-lc", command], capture_output=True,
                                           text=True, encoding="utf-8", errors="replace", check=False,
                                           timeout=self.timeout_seconds,
                                           creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        except subprocess.TimeoutExpired:
            raise DataUnavailableError("own historical inference batch timed out", context={
                "reason_code": "advisory_batch_timeout", "run_id": scope.run_id,
                "timeout_seconds": self.timeout_seconds,
            }) from None
        failure = _worker_failure(completed) if completed.returncode else {}
        # Do not expose a shell command or environment containing credentials.
        if not output.is_file():
            raise DataUnavailableError("own node inference wrote no batch index", context={
                "reason_code": "advisory_batch_index_missing", "returncode": completed.returncode, "own_output": str(output),
                **({"native_failure": failure} if failure else {}),
            })
        if completed.returncode != 0 and previous_index_stamp == output.stat().st_mtime_ns:
            raise DataUnavailableError("native worker rejected exact checkpoint reuse", context={
                "reason_code": failure.get("reason_code", "advisory_batch_retry_rejected"), "run_id": scope.run_id,
                "returncode": completed.returncode, "own_output": str(output),
                **({"native_failure": failure} if failure else {}),
            })
        index = json.loads(output.read_text(encoding="utf-8"))
        if verification_only and completed.returncode == 0:
            marker = "AISTOCK_HISTORICAL_EXACT_RETRY="
            receipts = [json.loads(line[len(marker):]) for line in (getattr(completed, "stdout", "") or "").splitlines()
                        if line.startswith(marker) and len(line.encode("utf-8")) <= 8192]
            expected_verifier = hashlib.sha256(Path(__file__).with_name("checkpoint_verifier.py").read_bytes()).hexdigest()
            if (len(receipts) != 1 or not isinstance(receipts[0], dict)
                    or receipts[0].get("verification_contract") != "native_database_checkpoint_verification_v1"
                    or receipts[0].get("binding") != index.get("binding")
                    or receipts[0].get("verified_scores") != len(requested_days)
                    or receipts[0].get("new_score_commits") != 0
                    or receipts[0].get("resource_loads") != {}
                    or receipts[0].get("verifier_sha256") != expected_verifier):
                raise ValueError("native checkpoint verifier did not return its bound read-only receipt")
        if (index.get("consumer_scope") != "ADVISORY" or index.get("run_id") != scope.run_id
                or index.get("status") not in {"COMPLETE", "FAILED"} or not isinstance(index.get("results"), list)
                or not index.get("binding") or (scope.source_plan is not None
                    and index.get("workspace_identity_contract") != PORTABLE_WORKSPACE_ID)):
            raise ValueError("node batch index identity/status is invalid")
        expected = [(row["decision_date"], row.get("request_id")) for row in requested_days]
        indexed = [(row.get("trade_date"), row.get("request_id")) for row in index["results"]]
        if indexed != expected[:len(indexed)]:
            raise ValueError("node batch results are not an ordered prefix of the requested dates and seeds")
        if index["status"] == "COMPLETE" and (
            completed.returncode != 0 or index.get("ok") is not True or indexed != expected
        ):
            raise ValueError("node batch claims complete without all dates and successful exit")
        if index["status"] == "FAILED":
            failure.update({key: index[key] for key in ("failed_stage", "failed_clocks") if key in index})
            index["native_failure"] = sanitized_native_failure(failure)
        return root, index
