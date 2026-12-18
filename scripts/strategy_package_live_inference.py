"""Run StrategyPackage live/latest-data inference and emit ranked scores.

This script is intentionally small so the Windows FastAPI backend can delegate
Qlib-dependent inference to the existing WSL conda environment. It does not read
QE backtest ``pred.pkl`` artifacts.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import tempfile
import time
import hashlib
import uuid
from contextlib import ExitStack
from collections import Counter
from datetime import date, datetime
from importlib.metadata import PackageNotFoundError, version
from itertools import groupby
from pathlib import Path
from typing import Any

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import backend.inference_engine as inference_engine_module  # noqa: E402
from backend.inference_engine import InferenceEngine, PreparedModelInput  # noqa: E402
from backend.services.advisory_historical_range.factor_input_materialization import FactorInputSession  # noqa: E402
from backend.services.advisory_historical_range.inference_session import (  # noqa: E402
    InferenceResourceSession, PORTABLE_WORKSPACE_ID, frozen_code_identity,
    inference_output_lease, portable_workspace_identity,
)
from backend.services.advisory_historical_range.inference_inputs import database_input_session, file_input_session  # noqa: E402
from backend.services.advisory_historical_range import input_source_plan as source_plans  # noqa: E402
from backend.services.advisory_historical_range.feature_panel_store import (  # noqa: E402
    FeaturePanelStore, open_profile_feature_store,
)
from backend.services.advisory_historical_range.inference_features import InferenceFeatureSession  # noqa: E402
from backend.services.advisory_historical_range.historical_feature_batch import HistoricalFeatureBatch  # noqa: E402
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1  # noqa: E402
from backend.services.strategy_package.advisory_input_projection import (  # noqa: E402
    get_strategy_package_inference_required_window,
)


def _score_rows_from_frame(
    df_scores: pd.DataFrame,
    expected_date,
    *,
    allow_empty: bool = False,
) -> list[dict[str, Any]]:
    if df_scores is None or df_scores.empty:
        if allow_empty:
            return []
        raise ValueError(f"live inference produced no score rows for {expected_date}")
    if isinstance(df_scores, pd.Series):
        df_scores = df_scores.to_frame(name="score")
    if "score" not in df_scores.columns:
        if len(df_scores.columns) == 1:
            df_scores = df_scores.rename(columns={df_scores.columns[0]: "score"})
        else:
            raise ValueError(f"score column missing from inference output: {list(df_scores.columns)}")
    if not isinstance(df_scores.index, pd.MultiIndex):
        raise ValueError(f"inference output index must be MultiIndex, got {type(df_scores.index).__name__}")
    if "datetime" not in df_scores.index.names or "instrument" not in df_scores.index.names:
        raise ValueError(f"inference output index names must include datetime/instrument: {df_scores.index.names}")
    actual_dates = sorted(set(pd.to_datetime(df_scores.index.get_level_values("datetime")).date))
    if actual_dates != [expected_date]:
        raise ValueError(
            "live inference did not score requested trade_date exactly: "
            f"expected={expected_date}, actual={actual_dates}"
        )
    day = df_scores.reset_index()
    day["symbol"] = day["instrument"].astype(str)
    if day["symbol"].duplicated().any():
        raise ValueError("live inference output contains duplicate candidate identities")
    day["score"] = pd.to_numeric(day["score"], errors="coerce")
    if not day["score"].map(lambda value: pd.notna(value) and math.isfinite(float(value))).all():
        raise ValueError("live inference output contains invalid scores")
    day = day.sort_values(["score", "symbol"], ascending=[False, True]).reset_index(drop=True)
    return [
        {"symbol": str(item.symbol), "score": float(item.score), "rank": int(rank)}
        for rank, item in enumerate(day.itertuples(index=False), start=1)
    ]


def _parse_date(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d")


def _strategy_package_required_window(factor_order: list[str] | None = None) -> int:
    return get_strategy_package_inference_required_window(factor_order or [])


def _patch_strategy_package_data_window() -> None:
    """Use full DB-backed feature data for StrategyPackage live inference.

    The legacy shared inference path caps some static data reads for UI latency.
    StrategyPackage authoritative inference must honor long-window factors such
    as 250-day turnover percentile, so the WSL runner patches only this process.
    """

    from backend.data_service import qe_data_service
    from backend.data_service import timescaledb_adapter

    def fetch_static(universe, start_date, end_date, max_natural_days: int | None = 180):
        # The inference engine already resolved the authoritative trading-day
        # window. Keep the shared adapter signature without truncating it again.
        return qe_data_service.build_static_factors(
            universe,
            start_date,
            end_date,
            asof_fill_slow_static=True,
        )

    inference_engine_module.get_required_data_window = _strategy_package_required_window
    timescaledb_adapter.fetch_fundamental_data_ts = fetch_static


def main() -> int:
    parser = argparse.ArgumentParser(description="StrategyPackage live inference runner")
    parser.add_argument("--runtime-workspace", required=True)
    dates = parser.add_mutually_exclusive_group(required=True)
    dates.add_argument("--trade-date")
    dates.add_argument("--historical-plan", help="JSON list of trade_date/cutoff_date requests for one frozen workspace")
    parser.add_argument("--cutoff-date")
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--historical-read-only", action="store_true")
    parser.add_argument("--temp-root", help="Task-owned X-drive temporary root; required for a historical plan")
    parser.add_argument("--resource-cache-mib", type=int, default=512)
    parser.add_argument("--data-cache-mib", type=int, default=2048)
    parser.add_argument("--feature-cache-mib", type=int, default=512)
    parser.add_argument("--feature-store-root", type=Path, help="Shared frozen feature panel root on X")
    parser.add_argument("--feature-store-profile", type=Path, help="Active profile locator for disposable cache maintenance")
    parser.add_argument("--feature-store-mib", type=int, default=32 * 1024,
                        help="Disk budget for frozen feature panels, zero disables persistence")
    parser.add_argument("--consumer-scope", choices=("ADVISORY", "LOCALSIM"), default="ADVISORY")
    parser.add_argument("--run-id", help="This consumer's independent run identity")
    parser.add_argument("--input-revision", help="Read-only source/revision identity; not a package approval")
    parser.add_argument("--dataset-binding", help="Frozen file binding JSON, registered by this consumer")
    parser.add_argument("--source-plan-file", help="This consumer/run's frozen shared source plan; never resolve active profile on retry")
    parser.add_argument("--dataset-root", help="Verified node locator for the same frozen release, without copying assets")
    parser.add_argument("--resume", action="store_true", help="Resume this same consumer/run's exact input and code only")
    parser.add_argument("--portable-workspaces", action="store_true",
                        help="Bind a frozen Advisory plan to prepared workspace content across launches")
    parser.add_argument("--performance-reference", action="store_true", help="Isolated read-only comparison with the pre-optimization algorithms")
    args = parser.parse_args()

    runtime_workspace = Path(args.runtime_workspace)
    if not runtime_workspace.exists():
        raise FileNotFoundError(f"runtime workspace does not exist: {runtime_workspace}")
    os.environ["AISTOCK_STRICT_INFERENCE"] = "1"
    os.environ.setdefault("AISTOCK_INFERENCE_NATURAL_DAY_MULTIPLIER", "1.8")
    os.environ.setdefault("AISTOCK_INFERENCE_NATURAL_DAY_BUFFER", "20")
    if args.performance_reference and not args.historical_read_only:
        parser.error("--performance-reference is read-only and cannot publish business signals")
    if args.dataset_binding and not args.historical_read_only:
        parser.error("--dataset-binding is an explicit historical read-only input")
    if args.source_plan_file and (not args.historical_plan or not args.historical_read_only
                                 or not args.run_id or args.dataset_binding):
        parser.error("--source-plan-file requires a read-only historical plan and run-id, without dataset-binding")
    if args.dataset_root and not (args.dataset_binding or args.source_plan_file):
        parser.error("--dataset-root requires --dataset-binding or --source-plan-file")
    default_temp = ((Path("X:/AIstock_temp") if os.name == "nt" else Path("/mnt/x/AIstock_temp"))
                    / "advisory_inference" / args.consumer_scope / (args.run_id or uuid.uuid4().hex))
    temporary_root = _configure_temporary_root(args.temp_root or str(default_temp))
    if args.historical_plan:
        if not args.historical_read_only or args.cutoff_date or not args.temp_root:
            parser.error("--historical-plan requires --historical-read-only and --temp-root, without --cutoff-date")
        if min(args.resource_cache_mib, args.data_cache_mib, args.feature_cache_mib, args.feature_store_mib) < 0:
            parser.error("inference cache budgets must be non-negative")
        if args.resume and (not args.run_id or not args.input_revision):
            parser.error("exact resume requires its own --run-id and the caller's immutable --input-revision")
        return _run_historical_plan(args, runtime_workspace)
    if args.resume:
        parser.error("--resume applies only to an explicit historical plan")
    manifest_path = runtime_workspace / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
    bound_daily_input = manifest.get("input_readiness") is not None
    if bound_daily_input and args.dataset_binding:
        parser.error("bound daily inputs cannot be replaced by a historical file dataset")
    with ExitStack() as stack:
        # A readiness-bound daily request uses the engine's pinned DB capture.
        # Historical sessions have a separate capture contract and must not
        # replace or bypass its exact date, dataset and revision verification.
        inputs = None
        if not bound_daily_input:
            inputs = _input_session(args, run_id=args.run_id or uuid.uuid4().hex,
                                    source_identity=args.input_revision or "standalone_read", max_bytes=0)
            stack.callback(inputs.close)
        engine = InferenceEngine(temp_root=temporary_root, performance_reference=args.performance_reference,
                                 required_window_resolver=_strategy_package_required_window, input_session=inputs,
                                 fundamental_reader=_strategy_package_fundamental_reader if bound_daily_input else None)
        output_path = Path(args.output_path)
        with inference_output_lease(output_path):
            payload = _run_request(engine, runtime_workspace, args.trade_date, args.cutoff_date, args.historical_read_only, output_path)
            _atomic_json(output_path, payload)
    return 0


def _strategy_package_fundamental_reader(*, universe, start_date, end_date):
    from backend.data_service import qe_data_service
    # Readiness-bound Advisory accepts audited chip gaps as NaN. Preserve all
    # other established slow-field handling; never forward-fill chip values.
    return qe_data_service.build_static_factors(
        universe, start_date, end_date, asof_fill_slow_static=True,
        asof_fill_prefixes=tuple(p for p in qe_data_service.LIVE_ASOF_STATIC_PREFIXES if p != "cp_"),
    )


def _run_request(
    engine: InferenceEngine, runtime_workspace: Path, trade_date: str, cutoff_date: str | None,
    historical_read_only: bool, output_path: Path,
    pit_identity: dict[str, Any] | None = None,
    *, prepare_model_input: bool = False,
) -> dict[str, Any] | tuple[PreparedModelInput, dict[str, Any]]:
    trade_dt = _parse_date(trade_date)
    cutoff_dt = _parse_date(cutoff_date) if cutoff_date else None
    expected_date = (cutoff_dt or trade_dt).date()
    diagnostic_path = (
        output_path.parent / "diagnostics" / "qe_diagnosis.txt"
        if historical_read_only
        else Path.cwd() / "debug_tools" / "qe_diagnosis.txt"
    )
    diagnostic_path.parent.mkdir(parents=True, exist_ok=True)
    inference_arguments = dict(
        strategy_id="",
        version_tag="strategy_package_live",
        trade_date=trade_dt,
        cutoff_date=cutoff_dt,
        experiment_id="strategy_package_live",
        workspace_path=str(runtime_workspace),
        persist_signals=not historical_read_only,
        universe_ensure=not historical_read_only,
        receipt_admissibility=(
            ("RETROSPECTIVE_FILE_CONTENT_HASH" if getattr(getattr(engine, "input_session", None), "file_dataset", None) is not None
             else "RETROSPECTIVE_DB_CONTENT_HASH")
            if historical_read_only
            else "PROSPECTIVE_FIRST_OBSERVED"
        ),
        allow_external_market_fallback=False,
        use_selection_data_cache=False,
        diagnostic_output_path=str(diagnostic_path),
    )
    if pit_identity is not None:
        inference_arguments["pit_identity"] = pit_identity
    if prepare_model_input:
        inference_arguments["prepare_model_input"] = True
    result = engine.run_inference(**inference_arguments)
    expected_type = PreparedModelInput if prepare_model_input else pd.DataFrame
    if not isinstance(result, expected_type):
        raise TypeError(f"InferenceEngine returned {type(result).__name__}, expected {expected_type.__name__}")
    execution_receipt = engine.last_inference_receipt
    if not isinstance(execution_receipt, dict):
        raise RuntimeError("live inference did not produce a source/universe execution receipt")
    universe_count = execution_receipt.get("universe_count")
    source_read_receipts = execution_receipt.get("source_read_receipts")
    input_context = execution_receipt.get("input_context")
    if isinstance(universe_count, bool) or not isinstance(universe_count, int) or universe_count < 0:
        raise RuntimeError("live inference execution receipt has no valid universe_count")
    if historical_read_only and universe_count == 0:
        raise RuntimeError("historical inference cannot prove an empty candidate result with an empty universe")
    if not isinstance(source_read_receipts, list) or not all(isinstance(item, dict) for item in source_read_receipts):
        raise RuntimeError("live inference execution receipt has no valid source_read_receipts")
    if not isinstance(input_context, dict):
        raise RuntimeError("live inference execution receipt has no valid input_context")
    payload: dict[str, Any] = {
        "ok": True,
        "universe_count": universe_count,
        "source_read_receipts": source_read_receipts,
        "input_context": input_context,
        "metadata": {
            "runtime_workspace": str(runtime_workspace),
            "trade_date": trade_dt.date().isoformat(),
            "cutoff_date": cutoff_dt.date().isoformat() if cutoff_dt else None,
            "effective_trade_date": expected_date.isoformat(),
            "strict_feature_filter": getattr(engine, "last_strict_feature_filter", None),
            "inference_performance": getattr(engine, "last_inference_performance", None),
            "universe_members": execution_receipt.get("universe_members"),
            "unscored_members": execution_receipt.get("unscored_members"),
        },
    }
    if prepare_model_input:
        if execution_receipt.get("database_source_frames_sha256"):
            payload["metadata"]["database_source_frames_sha256"] = execution_receipt["database_source_frames_sha256"]
        return result, payload
    scores = _score_rows_from_frame(result, expected_date, allow_empty=historical_read_only)
    payload["scores"] = scores
    payload["metadata"]["score_count"] = len(scores)
    return payload


def _configure_temporary_root(value: str) -> Path:
    root = Path(value).expanduser().resolve()
    on_x = root.drive.upper() == "X:" if os.name == "nt" else root.is_relative_to(Path("/mnt/x"))
    if not on_x:
        raise ValueError("inference temporary root must resolve to X: or /mnt/x, never the default/C drive")
    if os.name != "nt" and not Path("/mnt/x").is_mount():
        raise FileNotFoundError("X drive is not mounted at /mnt/x; default temporary storage is forbidden")
    root.mkdir(parents=True, exist_ok=True)
    for key in ("TEMP", "TMP", "TMPDIR"):
        os.environ[key] = str(root)
    for key, directory in {
        "XDG_CACHE_HOME": "xdg", "TORCH_HOME": "torch", "TRITON_CACHE_DIR": "triton",
        "NUMBA_CACHE_DIR": "numba", "CUDA_CACHE_PATH": "cuda", "MPLCONFIGDIR": "matplotlib",
    }.items():
        cache = (root / "library_cache" / directory).resolve()
        if not cache.is_relative_to(root):
            raise ValueError("inference library cache cannot escape its X-drive task root")
        cache.mkdir(parents=True, exist_ok=True)
        os.environ[key] = str(cache)
    tempfile.tempdir = str(root)  # Libraries may already have resolved the previous default.
    return root


def _atomic_json(path: Path, payload: dict[str, Any], *, hash_bytes: bool = False) -> str | None:
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = None
    data = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8") if hash_bytes else None
    mode = {"mode": "wb"} if data is not None else {"mode": "w", "encoding": "utf-8"}
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".inference-", delete=False, **mode) as stream:
            staged = Path(stream.name)
            if data is not None:
                stream.write(data)
            else:
                json.dump(payload, stream, ensure_ascii=False, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staged, path)
        return hashlib.sha256(data).hexdigest() if data is not None else None
    finally:
        if staged is not None and staged.exists():
            staged.unlink()  # Exact file created by this call, never recursive.


def _run_historical_plan(args: argparse.Namespace, runtime_workspace: Path) -> int:
    root = Path(args.temp_root).resolve()
    output = Path(args.output_path).resolve()
    if not output.is_relative_to(root):
        raise ValueError("historical plan output must be within its task-owned X temporary root")
    with inference_output_lease(output):
        return _run_owned_historical_plan(args, runtime_workspace)


def _file_binding(args):
    value = getattr(args, "dataset_binding", None)
    if not value:
        return None
    path = Path(value)
    if path.stat().st_size > 2 * 1024**2:
        raise ValueError("frozen dataset binding exceeds metadata budget")
    binding = json.loads(path.read_text(encoding="utf-8"))
    if args.input_revision and args.input_revision != binding.get("binding_hash"):
        raise ValueError("input revision differs from the registered file binding")
    return binding


def _input_session(args, *, run_id, source_identity, max_bytes):
    binding = _file_binding(args)
    if binding is not None:
        return file_input_session(consumer_scope=args.consumer_scope, run_id=run_id, binding=binding,
                                  root_override=getattr(args, "dataset_root", None), max_bytes=max_bytes)
    return database_input_session(consumer_scope=args.consumer_scope, run_id=run_id,
                                  source_identity=source_identity, max_bytes=max_bytes)


def _uses_frozen_feature_store(*, source_plan, binding_value, native_workspaces=(),
                               store_mib=32 * 1024, reference=False):
    return not reference and (store_mib > 0 or bool(native_workspaces)) and (
        binding_value is not None or (source_plan is not None and source_plan.get("file_source") is not None)
    )


def _run_owned_historical_plan(args: argparse.Namespace, runtime_workspace: Path) -> int:
    plan = json.loads(Path(args.historical_plan).read_text(encoding="utf-8"))
    if not isinstance(plan, list) or not plan:
        raise ValueError("historical plan must be a non-empty JSON list")
    parsed = []
    for request in plan:
        allowed = {"trade_date", "cutoff_date", "decision_date", "data_cutoff", "target_trade_date", "runtime_workspace", "pit_identity", "request_id"}
        if not isinstance(request, dict) or set(request) - allowed:
            raise ValueError("historical plan has unsupported fields")
        legacy = "trade_date" in request
        if (legacy and ({"decision_date", "data_cutoff"} & set(request))) or (not legacy and "cutoff_date" in request):
            raise ValueError("historical plan cannot mix legacy and explicit clocks")
        if request.get("pit_identity") is not None and not isinstance(request["pit_identity"], dict):
            raise ValueError("historical plan PIT identity must be an object")
        decision = _parse_date(request["trade_date"] if legacy else request["decision_date"]).date()
        cutoff = _parse_date(request.get("cutoff_date", request["trade_date"]) if legacy else request["data_cutoff"]).date()
        target = _parse_date(request.get("target_trade_date", decision.isoformat())).date()
        clocks = SelectionSignalDayV1(decision, cutoff, target)
        workspace = Path(request.get("runtime_workspace", runtime_workspace)).resolve(strict=True)
        request_id = request.get("request_id")
        if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
            raise ValueError("explicit model request identity must be a nonempty string")
        parsed.append((clocks, workspace, request.get("pit_identity"), request_id))
    identities = [(item[0].decision_date, item[3]) for item in parsed]
    if (len(identities) != len(set(identities))
            or any(left[0].decision_date > right[0].decision_date for left, right in zip(parsed, parsed[1:]))):
        raise ValueError("historical plan must preserve increasing dates and unique model request identities")
    duplicate_days = {day for day, count in Counter(day for day, _ in identities).items() if count > 1}
    if any(day in duplicate_days and request_id is None for day, request_id in identities):
        raise ValueError("multiple models on one date require explicit request identities")
    output = Path(args.output_path).resolve()
    root = Path(args.temp_root).resolve()
    if not output.is_relative_to(root):
        raise ValueError("historical plan output must be within its task-owned X temporary root")
    results_root = (output.parent / (output.stem + "_dates")).resolve()
    if not results_root.is_relative_to(root):
        raise ValueError("daily output cannot escape its own task root")
    if not args.resume and (output.exists() or results_root.exists()):
        raise FileExistsError("historical output already exists; use a new task output without overwriting an old run")
    run_id = args.run_id or uuid.uuid4().hex
    source_revision = args.input_revision or f"run_snapshot:{args.consumer_scope}:{run_id}"
    binding_value = _file_binding(args)
    if binding_value is not None:
        source_revision = binding_value["binding_hash"]
    source_plan = None
    if getattr(args, "source_plan_file", None):
        source_plan = source_plans.load_source_plan(args.source_plan_file, consumer_scope=args.consumer_scope, run_id=run_id)
        if args.input_revision and args.input_revision != source_plan["plan_hash"]:
            raise ValueError("input revision differs from the frozen source plan")
        # Native date-bound workspaces may execute one explicit sub-block.
        # This index covers exactly that requested block, not the whole task.
        for clocks in dict.fromkeys(item[0] for item in parsed):
            source_plans.resolve_prediction_source(source_plan, clocks)
        source_revision = source_plan["plan_hash"]
    portable = getattr(args, "portable_workspaces", False)
    legacy_native = bool(source_plan and source_plan.get("qe_native_panels"))
    replay_policy = source_plan.get("replay_panel_policy") if source_plan else None
    if legacy_native and args.performance_reference:
        raise ValueError("reference inference requires its original source plan")
    if portable and (source_plan is None or args.consumer_scope != "ADVISORY" or args.performance_reference):
        raise ValueError("portable workspaces require an optimized frozen Advisory source plan")
    workspace_identities = _portable_plan_workspaces(parsed) if portable else (None,) * len(parsed)
    file_days = ({clocks for clocks in dict.fromkeys(row[0] for row in parsed)
                  if source_plans.resolve_prediction_source(source_plan, clocks)["source"] == "DATASET_FILES"}
                 if legacy_native or replay_policy else set())
    file_workspaces = {workspace for clocks, workspace, _, _ in parsed if clocks in file_days}
    native_workspaces = file_workspaces if legacy_native else set()
    if replay_policy and file_workspaces and not args.performance_reference:
        from backend.services.advisory_historical_range.frozen_qlib_bridge import replay_native_workspaces
        native_workspaces = replay_native_workspaces(file_workspaces, replay_policy)
    native_qe = legacy_native or bool(native_workspaces)
    calendar_features = bool(file_workspaces - native_workspaces) and not args.performance_reference
    store_mib = getattr(args, "feature_store_mib", 32 * 1024)
    use_file_cache = _uses_frozen_feature_store(
        source_plan=source_plan, binding_value=binding_value, native_workspaces=native_workspaces,
        store_mib=store_mib, reference=args.performance_reference,
    )

    retained_release = False
    include_bridge = calendar_features or use_file_cache

    def plan_binding(identities=None):
        # Pin the bridge for non-projecting readers of the same Alpha158 panels too.
        return _plan_binding(plan, parsed, args.consumer_scope, run_id, source_revision, args.performance_reference,
                             workspace_identities=identities if portable else None, native_workspaces=native_workspaces,
                             calendar_features=include_bridge, retained_release=retained_release)

    def verify_plan_binding():
        identities = _portable_plan_workspaces(parsed) if portable else None
        return binding == plan_binding(identities)

    binding = plan_binding(workspace_identities)
    started = time.perf_counter()
    index: dict[str, Any] = {"ok": False, "status": "RUNNING", "execution_mode": "historical_resource_session",
                           "consumer_scope": args.consumer_scope, "run_id": run_id, "binding": binding, "results": []}
    if portable:
        index["workspace_identity_contract"] = PORTABLE_WORKSPACE_ID
    completed_retry = False
    if args.resume:
        previous = json.loads(output.read_text(encoding="utf-8"))
        # Only a fully published portable checkpoint can use the exact
        # retained release. A partial index cannot mix old and new scoring
        # implementations under its already committed digest.
        if (portable and source_plan is not None and previous.get("ok") is True
                and previous.get("status") == "COMPLETE" and previous.get("binding") != binding
                and isinstance(previous.get("results"), list) and len(previous["results"]) == len(parsed)):
            retained_release = True
            compatibility_binding = plan_binding(workspace_identities)
            if compatibility_binding == previous.get("binding"):
                binding = compatibility_binding
            else:
                retained_release = False
        if (previous.get("binding") != binding or previous.get("consumer_scope") != args.consumer_scope
                or previous.get("run_id") != run_id
                or previous.get("workspace_identity_contract") != index.get("workspace_identity_contract")):
            raise ValueError("exact retry input/code/consumer/run identity changed")
        previous_results = previous.get("results")
        if not isinstance(previous_results, list) or len(previous_results) > len(parsed):
            raise ValueError("own-run checkpoint is not the requested date prefix")
        completed_retry = (source_plan is not None and previous.get("ok") is True
                           and previous.get("status") == "COMPLETE" and len(previous_results) == len(parsed))
        if retained_release and not completed_retry:
            raise ValueError("retained release requires a complete read-only checkpoint")
        for ordinal, item in enumerate(previous_results):
            clocks = parsed[ordinal][0]
            request_id = parsed[ordinal][3]
            expected_path = _day_output(results_root, clocks, request_id)
            day_path = Path(item["output_path"]).resolve(strict=True)
            if (day_path != expected_path or item["trade_date"] != clocks.decision_date.isoformat()
                    or item.get("request_id") != request_id or not day_path.is_relative_to(results_root)
                    or hashlib.sha256(day_path.read_bytes()).hexdigest() != item["sha256"]):
                raise ValueError("own-run checkpoint path/content identity mismatch")
            if portable or completed_retry:
                marker = json.loads(day_path.with_name("commit.json").read_bytes())
                expected_marker = {"binding": binding, "clocks": clocks.to_dict(), "sha256": item["sha256"]}
                if marker != expected_marker:
                    raise ValueError("own-run checkpoint commit differs from the indexed score")
            _verify_owned_day(day_path, clocks=clocks, binding=binding, consumer_scope=args.consumer_scope,
                              run_id=run_id, request_id=request_id, workspace_identity=workspace_identities[ordinal])
        index["results"] = previous_results
    if len(index["results"]) > len(parsed):
        raise ValueError("own-run checkpoint exceeds the complete requested date plan")
    stack = ExitStack()
    clocks = parsed[0][0]
    request_id = parsed[0][3]
    stage = "session_initialization"
    try:
        session = InferenceResourceSession(max_bytes=args.resource_cache_mib * 1024 * 1024)
        stack.callback(session.close)
        inputs = None
        input_budget = 0 if args.performance_reference else args.data_cache_mib * 1024**2
        if source_plan is None:
            inputs = _input_session(args, run_id=run_id, source_identity=source_revision, max_bytes=input_budget)
            stack.callback(inputs.close)
        panel_store = None
        if use_file_cache:
            x_drive = (Path("X:/") if os.name == "nt" else Path("/mnt/x")).resolve()
            store_root = (getattr(args, "feature_store_root", None)
                          or x_drive / "AIstock_temp" / "historical_feature_panels_v1").resolve()
            if not store_root.is_relative_to(x_drive) or store_root == x_drive:
                raise ValueError("shared frozen feature panels must be stored within X")
            if store_mib > 0:
                cache_binding = ((source_plan or {}).get("file_source") or {}).get("binding") or binding_value or {}
                cache_profile = getattr(args, "feature_store_profile", None)
                if cache_profile and not completed_retry and cache_binding.get("profile_sha256"):
                    panel_store, cache_maintenance = open_profile_feature_store(
                        root=store_root, max_bytes=store_mib * 1024**2, profile=cache_profile,
                        generation=cache_binding["profile_sha256"], stack=stack,
                    )
                    index["shared_feature_cache"] = {"maintenance": cache_maintenance, "publication": panel_store.stats}
                else:
                    panel_store = FeaturePanelStore(root=store_root, max_bytes=store_mib * 1024**2,
                                                    read_only=completed_retry)
        native_bridge = None
        native_inputs = None
        native_requests = {}
        if native_qe:
            from backend.services.advisory_historical_range.frozen_qlib_bridge import FrozenQlibBridge
            replay_panels = None
            if replay_policy:
                from backend.services.advisory_historical_range.replay_factor_panel import ReplayFactorPanels
                replay_panels = ReplayFactorPanels(root=store_root, scratch=root, max_bytes=store_mib * 1024**2, stack=stack)
            native_bridge = FrozenQlibBridge(source_plan, panel_store, replay_panels)
        feature_type = InferenceFeatureSession
        if calendar_features or panel_store is not None:
            from backend.services.advisory_historical_range.frozen_qlib_bridge import (
                FrozenCalendarFeatureSession, FrozenPanelFeatureSession,
            )
            feature_type = FrozenCalendarFeatureSession if calendar_features else FrozenPanelFeatureSession
        features = feature_type(
            max_bytes=0 if args.performance_reference else args.feature_cache_mib * 1024**2,
            panel_store=panel_store,
            keep_rolling_rows=(source_plan is not None and source_plan["file_source"] is not None
                               and not args.performance_reference),
        )
        stack.callback(features.close)
        # The reference keeps the original calculations, not an unsafe
        # duplicate-file layout. Both arms write a legal physical view once.
        materializations = FactorInputSession(root=root, compress_hdf=not args.performance_reference)
        stack.callback(materializations.close)
        engine = InferenceEngine(resource_session=session, input_session=inputs, feature_session=features,
                                 materialization_session=materializations,
                                 performance_reference=args.performance_reference, temp_root=root,
                                 required_window_resolver=_strategy_package_required_window)
        feature_batch = None
        historical_requests = {}
        pending = {}
        if source_plan is not None and not args.performance_reference:
            scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="feature-batch-", dir=root)))
            feature_batch = HistoricalFeatureBatch(scratch)
            index["execution_mode"] = "historical_feature_then_score"
        primed_file_range = False
        def verify_planned_retry(workspace, clocks, pit_identity, path, route):
            if clocks in file_days and workspace in native_workspaces:
                _verify_planned_retry(engine, workspace, clocks, pit_identity, path, route, root, output.parent,
                                      native_bridge=native_bridge, native_inputs=native_inputs)
            else:
                _verify_planned_retry(engine, workspace, clocks, pit_identity, path, route, root, output.parent)

        stage = "checkpoint_publication"
        if not completed_retry:
            _atomic_json(output, index)
        for ordinal, (clocks, workspace, pit_identity, request_id) in enumerate(parsed):
            stage = "checkpoint_verification"
            day_output = _day_output(results_root, clocks, request_id)
            if not day_output.is_relative_to(results_root):
                raise ValueError("daily artifact path escaped its own run")
            route = None
            if source_plan is not None:
                stage = "source_plan_session"
                route = source_plans.resolve_prediction_source(source_plan, clocks)
                if clocks in file_days and workspace in native_workspaces:
                    if native_inputs is None:
                        from backend.services.advisory_historical_range.frozen_qlib_bridge import registered_provider_root
                        file_root = registered_provider_root(source_plan, getattr(args, "dataset_root", None))
                        native_inputs = source_plans.create_input_session(
                            source_plan, clocks, consumer_scope=args.consumer_scope, run_id=run_id,
                            max_bytes=0, root_override=file_root,
                        )
                        stack.callback(native_inputs.close)
                else:
                    previous_route = getattr(inputs, "source_plan_route", None)
                    if (inputs is None or previous_route["source"] != route["source"]
                            or previous_route.get("frozen_prefix_cutoff") != route.get("frozen_prefix_cutoff")
                            or (route["source"] == "DATABASE" and previous_route != route
                                and (args.performance_reference or getattr(inputs, "database_calendar", None) is None))):
                        if inputs is not None:
                            inputs.close()
                        inputs = source_plans.create_input_session(
                            source_plan, clocks, consumer_scope=args.consumer_scope, run_id=run_id,
                            max_bytes=input_budget, root_override=getattr(args, "dataset_root", None))
                        stack.callback(inputs.close)
                        install = getattr(inputs, "install_frozen_partitions", None)
                        if install is not None and panel_store is not None:
                            install(source_plan, panel_store)
                        plan_database_reads = getattr(inputs, "plan_database_reads", None)
                        if route.get("frozen_prefix_cutoff") and not args.performance_reference and callable(plan_database_reads):
                            remaining = (source_plans.resolve_prediction_source(source_plan, item)
                                         for item in dict.fromkeys(row[0] for row in parsed[ordinal:]))
                            cutoffs = []
                            for candidate_route in remaining:
                                if (candidate_route["source"] != "DATABASE"
                                        or candidate_route.get("frozen_prefix_cutoff") != route["frozen_prefix_cutoff"]):
                                    break
                                cutoffs.append(date.fromisoformat(candidate_route["data_cutoff"]))
                            plan_database_reads(tuple(cutoffs))
                    inputs.source_plan_route = route
                    engine.input_session = inputs
            if ordinal < len(index["results"]):
                if index["results"][ordinal]["trade_date"] != clocks.decision_date.isoformat():
                    raise ValueError("own-run checkpoint dates are not the planned prefix")
                if route is not None:
                    verify_planned_retry(workspace, clocks, pit_identity, day_output, route)
                continue
            commit = day_output.with_name("commit.json")
            if day_output.exists() or commit.exists():
                if ordinal != len(index["results"]):
                    raise ValueError("unindexed daily artifact is outside the continuous checkpoint prefix")
                # Recover a publish-before-index crash only from this run's
                # exact content-bound commit, never from arbitrary file presence.
                _verify_owned_day(day_output, clocks=clocks, binding=binding, consumer_scope=args.consumer_scope,
                                  run_id=run_id, request_id=request_id, workspace_identity=workspace_identities[ordinal])
                if route is not None:
                    verify_planned_retry(workspace, clocks, pit_identity, day_output, route)
                day_hash = hashlib.sha256(day_output.read_bytes()).hexdigest()
                marker = json.loads(commit.read_text(encoding="utf-8")) if commit.exists() else None
                if marker is not None and (marker.get("binding") != binding or marker.get("clocks") != clocks.to_dict() or marker.get("sha256") != day_hash):
                    raise ValueError("uncommitted or conflicting daily artifact")
                if marker is None:
                    _atomic_json(commit, {"binding": binding, "clocks": clocks.to_dict(), "sha256": day_hash})
            else:
                if clocks in file_days and workspace in native_workspaces:
                    native_requests[ordinal] = (clocks, workspace, pit_identity, route)
                    pending[ordinal] = (clocks, request_id, route, day_output, None)
                    index["execution_mode"] = "historical_frozen_qlib_then_score"
                    continue
                if feature_batch is not None:
                    stage = "feature_materialization"
                    prime = getattr(inputs, "prime_model_range", None)
                    if prime is not None and route["source"] == "DATASET_FILES" and not primed_file_range:
                        file_routes = []
                        for later in dict.fromkeys(item[0] for item in parsed[ordinal:]):
                            planned_route = source_plans.resolve_prediction_source(source_plan, later)
                            if planned_route["source"] != "DATASET_FILES":
                                break
                            file_routes.append(planned_route)
                        if len(file_routes) > 1:
                            stage = "frozen_feature_interval_read"
                            prime(file_routes)
                        primed_file_range = True
                        stage = "feature_materialization"
                    prepared, payload = _run_request(
                        engine, workspace, clocks.decision_date.isoformat(), clocks.data_cutoff.isoformat(),
                        True, day_output, pit_identity=pit_identity, prepare_model_input=True,
                    )
                    historical_requests[ordinal] = feature_batch.add(prepared)
                    pending[ordinal] = (clocks, request_id, route, day_output, payload)
                    del prepared
                    continue
                stage = "raw_inference"
                payload = _run_request(
                    engine, workspace, clocks.decision_date.isoformat(), clocks.data_cutoff.isoformat(),
                    True, day_output, pit_identity=pit_identity,
                )
                if route is not None:
                    _bind_source_receipt(payload, route, output.parent)
                payload["metadata"].update(consumer_scope=args.consumer_scope, run_id=run_id, clocks=clocks.to_dict(), binding=binding, request_id=request_id)
                stage = "daily_publication"
                _atomic_json(day_output, payload)
                _atomic_json(commit, {"binding": binding, "clocks": clocks.to_dict(), "sha256": hashlib.sha256(day_output.read_bytes()).hexdigest()})
            index["results"].append({"trade_date": clocks.decision_date.isoformat(), "output_path": str(day_output),
                                     "sha256": hashlib.sha256(day_output.read_bytes()).hexdigest(), "request_id": request_id})
            _atomic_json(output, index)
        if native_inputs is not None:
            native_bridge.finish_retry(native_inputs.file_dataset)
        if completed_retry:
            if not verify_plan_binding():
                raise ValueError("inference code or assets changed during exact retry")
            print("AISTOCK_HISTORICAL_EXACT_RETRY=" + json.dumps({
                "verified_scores": len(parsed), "resource_loads": session.loads,
                "new_score_commits": 0, "seconds": time.perf_counter() - started,
            }))
            return 0
        if pending:
            stage = "historical_model_scoring"
            if not verify_plan_binding():
                raise ValueError("inference code or assets changed during feature materialization")
            index["prepared_features"] = {"requests": len(pending), "unique_panels": len(feature_batch.views),
                                          "bytes": feature_batch.bytes}
            _atomic_json(output, index)
            scored_paths = {}
            score_write_seconds = 0.0
            def score_pending():
                for ordinal, frame, seconds in feature_batch.score(historical_requests, resources=session, temp_root=root):
                    yield ordinal, frame, pending[ordinal][4], seconds
                if native_requests:
                    for ordinal, frame, payload in native_bridge.score(native_requests, native_inputs.file_dataset):
                        yield ordinal, frame, payload, 0.0
                    index["native_qe_performance"] = native_bridge.stats

            for ordinal, frame, payload, scoring_seconds in score_pending():
                clocks, request_id, route, _, _ = pending[ordinal]
                if ordinal in scored_paths:
                    raise ValueError("historical scorer returned a duplicate request")
                payload["scores"] = _score_rows_from_frame(frame, clocks.data_cutoff, allow_empty=True)
                performance = payload["metadata"].get("inference_performance")
                if performance is not None:
                    performance["stage_seconds"]["model_forward_score_frame"] = scoring_seconds
                    performance["total_seconds"] += scoring_seconds
                payload["metadata"].update(
                    score_count=len(payload["scores"]), consumer_scope=args.consumer_scope, run_id=run_id,
                    clocks=clocks.to_dict(), binding=binding, request_id=request_id,
                )
                if portable:
                    payload["metadata"]["workspace_content_identity"] = workspace_identities[ordinal]
                _bind_source_receipt(payload, route, output.parent)
                scored_path = scratch / (str(ordinal) + ".json")
                started_write = time.perf_counter()
                day_hash = _atomic_json(scored_path, payload, hash_bytes=True)
                score_write_seconds += time.perf_counter() - started_write
                scored_paths[ordinal] = (scored_path, day_hash)
            if scored_paths.keys() != pending.keys():
                raise ValueError("historical scorer did not complete the prepared batch")
            if not verify_plan_binding():
                raise ValueError("inference code or assets changed during model scoring")
            stage = "daily_publication"
            started_publish = time.perf_counter()
            index_writes = 0
            for _, group in groupby(pending.items(), key=lambda item: item[1][0].decision_date):
                for ordinal, (clocks, request_id, _, path, _) in group:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    scored_path, day_hash = scored_paths[ordinal]
                    os.replace(scored_path, path)
                    _atomic_json(path.with_name("commit.json"), {
                        "binding": binding, "clocks": clocks.to_dict(), "sha256": day_hash,
                    })
                    index["results"].append({"trade_date": clocks.decision_date.isoformat(), "output_path": str(path),
                                             "sha256": day_hash, "request_id": request_id})
                _atomic_json(output, index)
                index_writes += 1
            index["publication_performance"] = {
                "scored_artifacts": len(scored_paths), "score_write_seconds": score_write_seconds,
                "published_day_indexes": index_writes,
                "daily_publication_seconds": time.perf_counter() - started_publish,
            }
        if not verify_plan_binding():
            raise ValueError("inference code or assets changed during the batch")
        if calendar_features:
            index["alpha158_calendar_reuse"] = {
                "projected_instrument_days": features.reused_instrument_days,
                "evaluated_instrument_days": features.evaluated_instrument_days,
                "whole_day_hits": features.rolling_hits,
                "retained_proof_bytes": features.rolling_projection_bytes,
            }
        index.update(ok=True, status="COMPLETE", total_seconds=time.perf_counter() - started,
                     resource_loads=session.loads, resource_hits=session.hits, resource_retained_bytes=session.cache_bytes)
        _atomic_json(output, index)
    except Exception as exc:
        index.update(status="FAILED", error_type=type(exc).__name__, reason_code=getattr(exc, "reason_code", type(exc).__name__),
                     failed_stage=stage, failed_clocks=clocks.to_dict(), failed_request_id=request_id)
        if source_plan is not None:
            index["source_gap_receipt"] = source_plans.gap_receipt(
                exc, stage=stage, clocks=clocks, plan_hash=source_plan["plan_hash"])
        try:
            if not completed_retry or not (portable or native_qe):
                _atomic_json(output, index)
        except OSError:
            pass  # Preserve the original failure; never report a success.
        raise
    finally:
        stack.close()
    return 0


def _day_output(root: Path, clocks: SelectionSignalDayV1, request_id: str | None) -> Path:
    from backend.services.advisory_historical_range.inference_session import historical_score_path

    return historical_score_path(root, trade_date=clocks.decision_date.isoformat(), seed=request_id)


def _bind_source_receipt(payload, route, node_root=None):
    if node_root is not None:
        from backend.services.advisory_historical_range.source_evidence import compact_input_capture
        compact_input_capture(node_root, payload["input_context"])
    payload["input_context"]["source_plan_receipt"] = source_plans.input_receipt(route, payload)


def _verify_planned_retry(engine, workspace, clocks, pit_identity, day_output, route, root, node_root=None,
                          *, native_bridge=None, native_inputs=None):
    from backend.services.advisory_historical_range.source_evidence import read_input_capture
    previous = json.loads(day_output.read_bytes())
    capture = read_input_capture(node_root or root, previous["input_context"])
    receipt = previous.get("input_context", {}).get("source_plan_receipt")
    if receipt is None or receipt != source_plans.input_receipt(route, previous):
        raise source_plans.SourcePlanError("SOURCE_CHECKPOINT_RECEIPT_MISMATCH")
    if native_bridge is not None:
        native_bridge.verify_retry(native_inputs.file_dataset, workspace, route, previous)
        return
    if route["source"] == "DATASET_FILES":
        for key in engine.input_session.file_dataset.binding["files"]:
            engine.input_session.file_dataset.file(key)
        engine.input_session.file_dataset.assert_unchanged()
        return
    if previous["metadata"].get("database_source_frames_sha256"):
        engine.verify_historical_db_frames(workspace=workspace, pit_identity=pit_identity, clocks=clocks, previous=previous)
        return
    # Earlier outputs without the native raw frame proof retain their original
    # verification contract and a separate diagnostics location.
    check_path = root / "source-retry-checks" / uuid.uuid4().hex / "scores.json"
    current = _run_request(engine, workspace, str(clocks.decision_date), str(clocks.data_cutoff),
                           True, check_path, pit_identity=pit_identity)
    _bind_source_receipt(current, route, node_root if capture and
                         previous["input_context"]["input_capture"].get("partition_refs_artifact") else None)
    source_plans.verify_retry_inputs(previous, current)


def _verify_owned_day(path: Path, *, clocks: SelectionSignalDayV1, binding: str, consumer_scope: str,
                      run_id: str, request_id: str | None, workspace_identity: str | None = None) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    metadata = payload.get("metadata", {})
    count = payload.get("universe_count")
    if (payload.get("ok") is not True or not isinstance(payload.get("scores"), list)
            or isinstance(count, bool) or not isinstance(count, int) or count <= 0
            or not isinstance(payload.get("input_context"), dict) or not isinstance(payload.get("source_read_receipts"), list)
            or metadata.get("binding") != binding or metadata.get("clocks") != clocks.to_dict()
            or metadata.get("consumer_scope") != consumer_scope or metadata.get("run_id") != run_id
            or metadata.get("request_id") != request_id
            or (workspace_identity is not None and metadata.get("workspace_content_identity") != workspace_identity)
            or metadata.get("effective_trade_date") != clocks.data_cutoff.isoformat()):
        raise ValueError("daily artifact is not a complete result from this same consumer/run/clock/input")


def _portable_plan_workspaces(parsed):
    identities = {}
    for _, workspace, pit_identity, _ in parsed:
        key = workspace, pit_identity is not None
        if key not in identities:
            identities[key] = portable_workspace_identity(workspace, omit_bound_day_pit=key[1])
    return tuple(identities[(workspace, pit_identity is not None)] for _, workspace, pit_identity, _ in parsed)


def _plan_binding(plan, parsed, consumer_scope, run_id, source_revision, reference, *, workspace_identities=None,
                  native_workspaces=(), calendar_features=False, retained_release=False):
    files = [Path(__file__), Path(inference_engine_module.__file__)]
    files.append(REPO_ROOT / "backend/services/strategy_package/live_inference.py")
    files.extend(REPO_ROOT / "backend/data_service" / name for name in (
        "frozen_dataset.py", "qe_data_service.py", "moneyflow_contract.py", "preprocessor.py",
    ))
    leaf = REPO_ROOT / "backend/services/advisory_historical_range"
    files += [leaf / (name + ".py") for name in (
        "alpha158_batch", "inference_session", "inference_inputs", "inference_features", "selection_signal_kernel",
        "factor_input_materialization", "input_source_plan", "feature_panel_store", "feature_panel_lifecycle", "historical_feature_batch",
        "frozen_prediction_prefix", "source_evidence", "quarterly_factor_history")]
    if not retained_release:
        files.append(leaf / "causal_factor_tail.py")
    assets = {}
    if calendar_features:
        files.append(leaf / "frozen_qlib_bridge.py")
    if native_workspaces:
        from backend.services.advisory_historical_range.frozen_qlib_batch import native_workspace_conf

        files += [leaf / "frozen_qlib_bridge.py", leaf / "frozen_qlib_batch.py", leaf / "replay_factor_panel.py",
                  REPO_ROOT / "backend/services/quantevolver/qe_custom_loaders.py",
                  REPO_ROOT / "backend/services/strategy_package/runtime_schema.py"]
        native_conf = {}
        for _, workspace, _, _ in parsed:
            if workspace not in native_workspaces or workspace in native_conf:
                continue
            order = json.loads((workspace / "factor_order.json").read_bytes())
            manifest = json.loads((workspace / "manifest.json").read_bytes())
            native_conf[workspace] = (hashlib.sha256(native_workspace_conf(workspace, manifest).read_bytes()).hexdigest()
                                      if order["alpha158_factors"] else None)
        assets["native_alpha158_configs"] = [native_conf.get(workspace) for _, workspace, _, _ in parsed]
    if workspace_identities is not None:
        plan = {"workspace_identity_contract": PORTABLE_WORKSPACE_ID, "requests": [
            (clocks.to_dict(), request_id, pit_identity, identity)
            for (clocks, _, pit_identity, request_id), identity in zip(parsed, workspace_identities)
        ]}
    for workspace in dict.fromkeys(item[1] for item in parsed if workspace_identities is None):
        manifest = json.loads((workspace / "manifest.json").read_text(encoding="utf-8"))
        assets[str(workspace) + "/frozen_code"] = frozen_code_identity(workspace)
        files.extend([workspace / "manifest.json", workspace / "factor_order.json"])
        # Small frozen model code is part of numerical identity. Blobs stay in
        # place; their admitted hashes remain in the native manifest/receipts.
        files.extend(path for path in (workspace / "model").rglob("*.py") if path.is_file())
        primary = manifest["primary_assets"]
        for name in ("model_weight_relpath", "dataset_processor_relpath", "dataset_relpath"):
            if primary.get(name):
                path = (workspace / primary[name]).resolve(strict=True)
                stat = path.stat()
                assets[str(path)] = [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]
        if primary.get("factor_entry_relpath"):
            path = workspace / primary["factor_entry_relpath"]
            files.append(path)
            import ast
            for node in ast.parse(path.read_text(encoding="utf-8")).body:
                if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "_FACTOR_FILES" for target in node.targets):
                    files.extend(Path(value) for value in ast.literal_eval(node.value).values())
    environment = {}
    for package in ("numpy", "pandas", "torch", "pyqlib", "lightgbm", "tables", "scipy", "pyarrow"):
        try:
            environment[package] = version(package)
        except PackageNotFoundError:
            environment[package] = None
    if retained_release:
        if reference or workspace_identities is None:
            raise ValueError("retained native release requires portable Advisory checkpoints")
        from backend.services.advisory_historical_range.native_checkpoint_legacy import retained_code_binding

        code = retained_code_binding(files, REPO_ROOT)
    elif workspace_identities is not None:
        # Portable runs already bind the normalized generated wrapper and
        # package-owned assets. Publication/cache lifecycle files cannot
        # change that numerical model or the C-bounded source proof.
        orchestration = {
            "scripts/strategy_package_live_inference.py",
            "backend/services/strategy_package/live_inference.py",
            "backend/services/advisory_historical_range/feature_panel_store.py",
            "backend/services/advisory_historical_range/feature_panel_lifecycle.py",
        }
        code = {
            path.relative_to(REPO_ROOT).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in set(files) if path.relative_to(REPO_ROOT).as_posix() not in orchestration
        }
    else:
        code = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in set(files)}
    identity = {"plan": plan, "consumer": consumer_scope, "run": run_id, "source": source_revision, "reference": reference,
                "code": code, "assets": assets,
                "python": sys.version, "environment": environment, "window": _strategy_package_required_window([]),
                "window_config": {key: os.getenv(key) for key in ("AISTOCK_INFERENCE_NATURAL_DAY_MULTIPLIER", "AISTOCK_INFERENCE_NATURAL_DAY_BUFFER", "AISTOCK_STRICT_INFERENCE")}}
    if workspace_identities is not None and not retained_release:
        identity["binding_contract"] = "native_historical_numerical_binding_v2"
    return hashlib.sha256(json.dumps(identity, sort_keys=True, default=str).encode()).hexdigest()


def _extract_malformed_ts_code_samples(text: str, limit: int = 10) -> list[str]:
    pattern = re.compile(r"\b\d{6}\.[A-Z]{1,4}\d{4}-\d{2}-\d{2}T[^\s,;\"'\]\)}]+")
    samples: list[str] = []
    seen: set[str] = set()
    for match in pattern.finditer(text or ""):
        value = match.group(0)
        if value not in seen:
            samples.append(value)
            seen.add(value)
        if len(samples) >= limit:
            break
    return samples


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        diagnostic = {
            "ok": False,
            "error_type": type(exc).__name__,
            "reason_code": getattr(exc, "reason_code", type(exc).__name__),
            "message": str(exc),
            "malformed_ts_code_samples": _extract_malformed_ts_code_samples(str(exc)),
        }
        print("AISTOCK_LIVE_INFERENCE_ERROR=" + json.dumps(diagnostic, ensure_ascii=False), file=sys.stderr)
        raise
