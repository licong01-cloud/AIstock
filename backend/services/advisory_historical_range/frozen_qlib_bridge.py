"""Admitted QE panel inputs and owner-scoped historical score publication."""
from __future__ import annotations

from collections import defaultdict
from copy import copy
from datetime import datetime, timezone
from functools import cached_property
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
from types import SimpleNamespace

import numpy as np
import pandas as pd

from backend.data_service.frozen_dataset import digest, file_sha256, inside, stamp
from backend.services.canonical_pit_inference_boundary import (
    manifest_inference_pit_identity, resolve_inference_pit_identity,
)
from backend.services.strategy_package.advisory_input_projection import get_strategy_package_inference_required_window
from backend.services.strategy_package.runtime_schema import find_alpha158_node, load_conf_yaml_file

from . import input_source_plan as sources
from .alpha158_batch import Alpha158BatchEvaluator
from .frozen_qlib_batch import FrozenQlibBatch, native_workspace_conf
from .inference_features import InferenceFeatureSession
from .inference_inputs import frame_identity
from .inference_session import frozen_code_identity, generated_factor_sources


SCHEMA = "frozen_qe_panel_inputs_v1"
MODE = "frozen_qlib_range_v1"
PANEL_ROLE = "qe_factor_panel"
_HASH = re.compile(r"[0-9a-f]{64}")


def validate_panel_binding(value: dict, file_source: dict) -> str:
    """Validate an explicit, server-admitted panel roster without opening artifacts."""
    file_binding = file_source["binding"]
    if (not isinstance(value, dict)
            or set(value) != {"schema_version", "file_binding_hash", "node_id", "factor_panels"}
            or value["schema_version"] != SCHEMA or value["file_binding_hash"] != file_binding["binding_hash"]
            or value["node_id"] not in file_binding["profile"]["node_bindings"]):
        raise ValueError("QE native panel binding differs from the source plan release")
    records = value["factor_panels"]
    if not isinstance(records, dict) or not records:
        raise ValueError("QE native source plan requires admitted factor panels")
    for key, record in records.items():
        if (not isinstance(key, str) or not _HASH.fullmatch(key) or not isinstance(record, dict)
                or set(record) != {"path", "sha256", "producer_sha256", "start", "end"}
                or not re.fullmatch(r"[0-9a-f]{64}", str(record["sha256"]))
                or not re.fullmatch(r"[0-9a-f]{64}", str(record["producer_sha256"]))):
            raise ValueError("QE native factor panel has invalid content identity")
        location = PurePosixPath(record["path"])
        if (location.is_absolute() or ".." in location.parts or "\\" in record["path"]
                or ":" in record["path"] or location.name != "combined_factors_df.parquet"
                or location.parts[:1] not in {("AIstock_temp",), ("AIstock_shared_inputs",)}):
            raise ValueError("QE factor panel must be task-owned and addressed on X")
        first, last = sources._day(record["start"]), sources._day(record["end"])
        if first > last or str(last) > file_binding["profile"]["cutoff"]:
            raise ValueError("QE native factor panel coverage is outside the release")
    return digest(value)


def workspace_factor_key(workspace: Path) -> str:
    """Bind the raw factor panel to the admitted scripts and observation contract."""
    observation, paths, _ = _workspace_factor_sources(workspace)
    return digest({"observation": observation, "factors": {k: file_sha256(v) for k, v in paths.items()}})


def _workspace_factor_sources(workspace: Path):
    manifest = json.loads((workspace / "manifest.json").read_bytes())
    observation = manifest.get("observation_panel")
    if not isinstance(observation, dict) or observation.get("mode") != "reference_factor_intersection":
        raise ValueError("QE native inference requires a reference-factor observation panel")
    order = json.loads((workspace / "factor_order.json").read_bytes())
    names = set(order["dynamic_factors"]) | set(observation["reference_factor_names"])
    entry = manifest["primary_assets"].get("factor_entry_relpath")
    paths = (generated_factor_sources(workspace, workspace / entry) if entry
             else {p.stem: p for p in (workspace / "factors").glob("*.py")})
    if not names or names != paths.keys():
        raise ValueError("Frozen factor scripts differ from their QE panel identity")
    return observation, paths, tuple(order["dynamic_factors"])


def replay_native_workspaces(workspaces, policy):
    """Select by the package's actual model/processor pair, including new package IDs."""
    admitted = set()
    pairs = {}
    for workspace in workspaces:
        manifest = json.loads((workspace / "manifest.json").read_bytes())
        provenance = manifest.get("diagnostics") or {}
        if (provenance.get("source_workspace_type") != "strategy_package_asset_store"
                or provenance.get("package_id") != policy["package_id"]
                or provenance.get("package_manifest_sha256") != policy["package_manifest_sha256"]):
            raise ValueError("historical replay requires the formal assets of its admitted package manifest")
        order = json.loads((workspace / "factor_order.json").read_bytes())
        observation = manifest.get("observation_panel") or {}
        primary = manifest["primary_assets"]
        if (observation.get("mode") != "reference_factor_intersection"
                or observation.get("schema_version") != ("qe_observation_panel_v2" if order["alpha158_factors"]
                                                          else "qe_observation_panel_v1")
                or order["factor_order"] != order["alpha158_factors"] + order["dynamic_factors"]
                or not order["dynamic_factors"] or not primary.get("dataset_processor_relpath")):
            continue
        assets = tuple(workspace / primary[k] for k in ("model_weight_relpath", "dataset_processor_relpath"))
        key = (tuple(file_sha256(path) for path in assets), frozen_code_identity(workspace))
        if key not in pairs:
            pairs[key] = _native_model_pair(workspace, assets)
        if pairs[key]:
            admitted.add(workspace)
    return admitted


def _native_model_pair(workspace, assets):
    from qlib.contrib.model.gbdt import LGBModel
    from qlib.contrib.model.pytorch_general_nn import GeneralPTNN
    from qlib.data.dataset import DatasetH, TSDatasetH
    from qlib.data.dataset.handler import DataHandlerLP
    from backend.inference_engine import _load_admitted_strategy_package_pickle
    from .inference_session import frozen_model_code_environment

    with frozen_model_code_environment(workspace):
        model, processor = map(_load_admitted_strategy_package_pickle, assets)
        return (type(getattr(processor, "handler", None)) is DataHandlerLP and
                (isinstance(model, LGBModel) and type(processor) is DatasetH or
                 isinstance(model, GeneralPTNN) and type(processor) is TSDatasetH))


def registered_provider_root(plan, controller_root=None):
    profile = plan["file_source"]["binding"]["profile"]
    if "qe_native_panels" in plan:
        return Path(profile["node_bindings"][plan["qe_native_panels"]["node_id"]]["candidate_root"])
    if os.name != "nt":
        replica = profile.get("node_bindings", {}).get("wsl2-5080", {}).get("candidate_root")
        if replica:
            path = Path(replica)
            if path.is_absolute() and path.is_dir():
                return path
    return controller_root


def verify_prefetched_panel_generation(plan, dataset):
    """Pin the control-side files actually used by the native prediction worker."""
    volume = Path("X:/" if os.name == "nt" else "/mnt/x").resolve()
    identities = []
    for item in plan["qe_native_panels"]["factor_panels"].values():
        path = inside(volume, item["path"])
        before = stamp(path)
        if file_sha256(path) != item["sha256"] or stamp(path) != before:
            raise ValueError("QE native prefetched factor panel changed")
        identities.append((path, before))
    dataset.assert_unchanged()
    return tuple(identities)


class FrozenPanelFeatureSession(InferenceFeatureSession):
    """Share corrected Alpha158 panels without reading pre-fix projections."""

    def evaluate_alpha158_panel(self, *, history, dates, columns, calculate, history_identity=None):
        # The base environment does not include this bridge. Version only
        # Alpha158, including readers with rolling projections disabled.
        identity = history_identity or frame_identity(history)
        return super().evaluate_alpha158_panel(
            history=history, dates=dates, columns=columns, calculate=calculate,
            history_identity="calendar-precision-v2:" + identity,
        )


class FrozenCalendarFeatureSession(FrozenPanelFeatureSession):
    """Reuse proven Alpha158 rows when the next PIT universe gains or loses members.

    Only the dense, calendar-aligned evaluator is separable by instrument here.
    All dynamic factors, sparse histories and cross-sectional processing keep
    their existing population and computation path.
    """

    _calendar_tail = None
    reused_instrument_days = 0
    evaluated_instrument_days = 0

    def bind_source(self, scope, *, frozen_feature_scope=None):
        with self._lock:
            if self.source_scope != scope:
                self._calendar_tail = None
            super().bind_source(scope, frozen_feature_scope=frozen_feature_scope)

    def close(self):
        with self._lock:
            self._calendar_tail = None
            super().close()

    @staticmethod
    def _basis(evaluator, dates, columns):
        # The longest admitted expression reads 60 bars plus its predecessor.
        # Bind the actual intermediate arrays too: even identically named
        # instruments can have different floating-point input bytes.
        calendar = evaluator._calendar
        start = max(0, calendar.get_loc(dates[0]) - 60)
        stop = calendar.get_loc(dates[-1]) + 1
        history = evaluator._history
        arrays = [history[name].to_numpy() for name in ("open", "high", "low", "close")]
        arrays.extend((evaluator._volume, evaluator._volume_log, evaluator._volume_log_return,
                       evaluator._close_return, evaluator._weighted_move))
        key = (tuple(dates), tuple(columns), tuple(calendar[start:stop]), tuple(a.dtype.str for a in arrays))
        width = len(evaluator._instruments)
        views = [a.reshape(-1, width)[start:stop].T for a in arrays]
        return key, {symbol: sha256(b"".join(v[i].tobytes() for v in views)).digest()
                     for i, symbol in enumerate(evaluator._instruments)}

    @staticmethod
    def _projectable_keys(evaluator, keys, columns):
        # _basis binds the input dtypes. OHLC operations are elementwise,
        # ROC has a common calendar length, and correlations/regressions
        # use double precision. Decline unproven input precisions.
        dtypes = [evaluator._history[name].dtype for name in ("open", "high", "low", "close")]
        if any(dtype not in (np.float32, np.float64) for dtype in (*dtypes, evaluator._volume.dtype)):
            return {}
        # These reductions mix native scalars and Python NaN when a member
        # has <2 finite observations. Pandas may then promote the whole
        # Series *before* division. Require native scalars across the full
        # pool for both windows, which also covers any changed-only subset.
        width = len(evaluator._instruments)
        checks = [(raw.reshape(-1, width), window) for name, raw, window in (
            ("STD5", evaluator._close, 5), ("VSTD5", evaluator._volume, 5),
            ("WVMA5", evaluator._weighted_move, 5), ("WVMA60", evaluator._weighted_move, 60),
        ) if name in columns and raw.dtype != np.float64]
        if not checks:
            return keys
        safe = {}
        for day, key in keys.items():
            end = evaluator._calendar.get_loc(day) + 1
            if all((np.isfinite(raw[max(0, end - window):end]).sum(axis=0) >= 2).all()
                   for raw, window in checks):
                safe[day] = key
        return safe

    @staticmethod
    def _changed_view(evaluator, changed, dates):
        # Keep the original aligned arrays and their positional indices. The
        # view limits the evaluator's instrument loop and day-local OHLC reads,
        # never re-fits or re-creates a return series on a different population.
        view = copy(evaluator)
        view._groups = {s: pos for s, pos in evaluator._groups.items() if s in changed}
        positions = evaluator._instruments.get_indexer(list(view._groups))
        days = evaluator._calendar.get_indexer(dates)
        rows = days[:, None] * len(evaluator._instruments) + positions
        view._history = evaluator._history.iloc[rows.ravel()]
        return view

    def evaluate_alpha158_rows(self, evaluator, dates, columns, *, history_identity_for, project_population=False):
        with self._lock:
            if (type(evaluator) is not Alpha158BatchEvaluator or evaluator._calendar is None
                    or len(dates) < 2 or not self._rolling_budget):
                if self._calendar_tail is not None:
                    self._calendar_tail = None
                    self.rolling_projection_bytes = 0
                return super().evaluate_alpha158_rows(
                    evaluator, dates, columns, history_identity_for=history_identity_for,
                    project_population=project_population,
                )
            previous = self._calendar_tail
            self._calendar_tail = self._alpha_projection = None
            self.rolling_projection_bytes = 0
            reuse = set()
            if previous is not None and previous[0][0] == tuple(dates[:-1]):
                key, current = self._basis(evaluator, dates[:-1], columns)
                if key == previous[0]:
                    reuse = {s for s, digest_ in current.items() if previous[1].get(s) == digest_}
            members = set(evaluator._groups)
            changed = members - reuse
            delta = self._changed_view(evaluator, changed, dates[:-1]) if changed and reuse else None
            keys = {day: evaluator.daily_identity(day, columns) for day in dates}
            projectable = self._projectable_keys(evaluator, keys, columns)
            rows = []
            for day in dates:
                def project(day=day):
                    if not reuse or day not in projectable or day not in previous[2]:
                        return None
                    saved = self._rolling_entries.get(previous[2][day])
                    if saved is None:
                        return None
                    old = saved[0]
                    kept = old.loc[old.index.get_level_values("instrument").isin(reuse)]
                    if len(kept) != len(reuse):
                        return None
                    if delta is not None:
                        addition = delta.for_dates([day], columns)
                        if not addition.dtypes.equals(kept.dtypes):
                            return None
                        kept = pd.concat([kept, addition]).sort_index()
                    self.reused_instrument_days += len(reuse)
                    self.evaluated_instrument_days += len(changed)
                    return kept

                def calculate(day=day):
                    self.evaluated_instrument_days += len(members)
                    return evaluator.for_dates([day], columns)

                rows.append(self.evaluate_rolling_row(identity=keys[day], calculate=calculate, project=project))

            if not projectable:
                return pd.concat(rows)
            # Retain one compact proof only, charged to the existing rolling
            # row budget. Score frames stay in the original bounded LRU.
            size = 256 * len(members) + sum(len(key) + 512 for key in keys.values())
            # A full LRU must not crowd out the proof for the next session.
            # Retain the just-read window and evict only older row identities.
            if size + self.rolling_bytes > self._rolling_budget:
                active = set(keys.values())
                window_bytes = sum(entry[1] for key, entry in self._rolling_entries.items() if key in active)
                if size + window_bytes <= self._rolling_budget:
                    for key in list(self._rolling_entries):
                        if key not in active:
                            self.rolling_bytes -= self._rolling_entries.pop(key)[1]
                            if size + self.rolling_bytes <= self._rolling_budget:
                                break
            if size + self.rolling_bytes <= self._rolling_budget:
                self._calendar_tail = (*self._basis(evaluator, dates[1:], columns), projectable)
                self.rolling_projection_bytes = size
            return pd.concat(rows)


class FrozenQlibBridge:
    """Shared score generation controlled by an existing historical worker."""

    def __init__(self, plan, panel_store, replay_panels=None):
        self.plan = plan
        self.binding = plan.get("qe_native_panels")
        self.replay_panels = replay_panels
        self.panel_store = panel_store
        self.volume = Path("X:/" if os.name == "nt" else "/mnt/x").resolve()
        self.groups = {}
        self.pins = {}
        self.retry_alpha_dates = set()
        self.stats = {}

    @cached_property
    def _score_runtime(self):
        import torch

        service = Path(__file__).resolve().parents[1]
        runtime = [Path(__file__), Path(__file__).with_name("frozen_qlib_batch.py"),
                   Path(__file__).with_name("inference_session.py"), service.parent / "inference_engine.py",
                   service / "quantevolver/qe_custom_loaders.py",
                   service / "strategy_package/runtime_schema.py"]
        devices = []
        for index in range(torch.cuda.device_count()):
            properties = torch.cuda.get_device_properties(index)
            devices.append([properties.name, properties.major, properties.minor, properties.total_memory,
                            str(getattr(properties, "uuid", None))])
        return {
            "python": platform.python_version(), "machine": platform.machine(),
            "torch_cpu": torch.backends.cpu.get_cpu_capability(),
            "versions": {name: version(name) for name in ("numpy", "pandas", "pyqlib", "lightgbm", "torch")},
            "gpu": [torch.version.cuda, torch.backends.cudnn.version(), devices],
            "threads": [torch.get_num_threads(), torch.get_num_interop_threads()],
            "numerics": [torch.get_float32_matmul_precision(), torch.backends.cudnn.allow_tf32],
            "environment": {name: os.getenv(name) for name in ("CUBLAS_WORKSPACE_CONFIG", "CUDA_VISIBLE_DEVICES",
                                                              "OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS")},
            "code": {path.name: file_sha256(path) for path in runtime},
        }

    def _pin(self, path):
        before = stamp(path)
        saved = self.pins.get(path)
        if saved is None:
            value = file_sha256(path)
            if stamp(path) != before:
                raise ValueError(f"QE source artifact changed while reading {path.name}")
            self.pins[path] = (before, value)
            return value
        if saved[0] != before:
            raise ValueError(f"QE source artifact changed after validation {path.name}")
        return saved[1]

    def _workspace(self, workspace, dataset=None):
        if workspace not in self.groups:
            factor_key = workspace_factor_key(workspace)
            if self.binding is not None:
                ref = self.binding["factor_panels"].get(factor_key)
                if ref is None:
                    raise ValueError("Admitted QE factor panel is missing for this package")
                panel = inside(self.volume, ref["path"])
            else:
                observation, paths, columns = _workspace_factor_sources(workspace)
                panel, ref = self.replay_panels.open(dataset, factor_sources=paths,
                                                     observation=observation, columns=columns)
            manifest = json.loads((workspace / "manifest.json").read_bytes())
            order_path = workspace / "factor_order.json"
            order = json.loads(order_path.read_bytes())
            alpha = order["alpha158_factors"]
            primary = manifest["primary_assets"]
            assets = ["model_weight_relpath", "dataset_processor_relpath"]
            matrix = [self._pin(workspace / primary[k]) for k in assets]
            conf = native_workspace_conf(workspace, manifest) if alpha else None
            alpha_schema = None
            if conf is not None:
                self._pin(conf)
                alpha_schema = find_alpha158_node(load_conf_yaml_file(conf, purpose="frozen range identity"))
                if alpha_schema is None:
                    raise ValueError("QE Alpha158 loader is absent from the packaged configuration")
            self._pin(order_path)
            code = {path.relative_to(workspace).as_posix(): self._pin(path)
                    for path in (workspace / "model").rglob("*.py")}
            key = digest([factor_key, matrix, [order[v] for v in ("factor_order", "dynamic_factors", "alpha158_factors")],
                          alpha_schema, code])
            self.groups[workspace] = (key, panel, ref, bool(alpha), manifest)
        return self.groups[workspace]

    def _verify_files(self, dataset, panel, ref, alpha, start, end):
        if self._pin(panel) != ref["sha256"]:
            raise ValueError("QE factor panel bytes differ from the admitted artifact")
        if ref["start"] > str(start) or ref["end"] < str(end):
            raise ValueError("Admitted QE factor panel does not cover the requested inference interval")
        if alpha:
            days = dataset.calendar[dataset._day_positions[start]:dataset._day_positions[end] + 1]
            self.retry_alpha_dates.update(days)

    def verify_retry(self, dataset, workspace, route, saved):
        _, panel, ref, alpha, _ = self._workspace(workspace, dataset)
        observed = saved["input_context"]["qe_native_input"]
        first = sources._day(observed["first_sequence_date"])
        end = sources._day(route["data_cutoff"])
        self._verify_files(dataset, panel, ref, alpha, first, end)
        if (observed["panel_sha256"] != ref["sha256"] or observed["producer_sha256"] != ref["producer_sha256"]
                or observed["binding_hash"] != _panel_route_identity(route)):
            raise ValueError("QE native checkpoint differs from the admitted source generation")

    def finish_retry(self, dataset):
        if self.retry_alpha_dates:
            names = set().union(*(dataset.members(day) for day in self.retry_alpha_dates))
            dataset.verify_qlib_daily_features(names)
        dataset.assert_unchanged()

    def score(self, requests, dataset):
        """Score each model identity once per cutoff interval, then project its dates."""
        groups = defaultdict(list)
        for ordinal, (clocks, workspace, _, _) in requests.items():
            groups[self._workspace(workspace, dataset)[0]].append(ordinal)
        start_at = min(request[0].data_cutoff for request in requests.values())
        end_at = max(request[0].data_cutoff for request in requests.values())
        left = dataset._day_positions[start_at]
        sequence_by_group = {key: self._sequence_length(requests[g[0]][1])
                             for key, g in groups.items()}
        left -= max(sequence_by_group.values())
        if left < 0:
            raise ValueError("QE native inference has insufficient frozen calendar warmup")
        start = dataset.calendar[left]
        batch = FrozenQlibBatch(dataset, start=start, end=end_at, panel_store=self.panel_store)
        batch.cache_stats.update(score_store_hits=0, score_store_commits=0)
        observed_at = datetime.now(timezone.utc).isoformat()
        verified_score_cache_bins = False
        for key, ordinals in groups.items():
            workspace = requests[ordinals[0]][1]
            _, panel, ref, alpha, _ = self._workspace(workspace)
            if ref["start"] > str(start) or ref["end"] < str(end_at):
                raise ValueError("Admitted QE factor panel does not cover candidate interval")
            requested_days = [requests[o][0].data_cutoff for o in ordinals]
            first, last = min(requested_days), max(requested_days)
            step = sequence_by_group[key]
            score_key = None
            hit = None
            if self.panel_store is not None:
                score_key = digest(["qe_native_seed_scores_v1", batch.cache_scope, self._score_runtime,
                                    key, ref["sha256"], ref["producer_sha256"], step, str(first), str(last)])
                hit = self.panel_store.read(score_key)
            if hit is not None:
                order = json.loads((workspace / "factor_order.json").read_bytes())
                raw = batch._dynamic(panel, ref["sha256"], tuple(order["dynamic_factors"]))
                if alpha and not verified_score_cache_bins:
                    dataset.verify_qlib_daily_features(set().union(*batch.members_by_date.values()))
                    verified_score_cache_bins = True
                if (list(hit.columns) != ["score"] or hit["score"].dtype.kind != "f"
                        or not hit.index.equals(raw.loc[pd.Timestamp(first):pd.Timestamp(last)].index)
                        or not np.isfinite(hit["score"].to_numpy()).all()):
                    raise ValueError("Shared QE seed scores differ from the frozen observation interval")
                scores = hit["score"]
                batch.cache_stats["score_store_hits"] += 1
            else:
                evidence = []
                scores = batch.predict(
                    workspace=workspace, panel=panel, panel_sha256=ref["sha256"], first=first, last=last,
                    observe_features=lambda raw, observed_step: evidence.append((raw, observed_step)),
                )
                raw, observed_step = evidence[0]
                if step != observed_step:
                    raise ValueError("QE native model warmup differs from the bound processor")
                if score_key is not None and self.panel_store.publish(score_key, scores.to_frame(name="score")):
                    batch.cache_stats["score_store_commits"] += 1
            for ordinal in ordinals:
                clocks, workspace, pit_identity, route = requests[ordinal]
                period = scores.loc[[str(clocks.data_cutoff)]]
                yield ordinal, period, self._payload(
                    dataset, workspace, clocks, pit_identity, route, ref=ref, alpha=alpha,
                    raw=raw, score=period, step=step, observed_at=observed_at,
                    members=batch.members_by_date[pd.Timestamp(clocks.data_cutoff)],
                )
        dataset.assert_unchanged()
        self.stats = {**batch.cache_stats, "stage_seconds": batch.stage_seconds}
        if self.replay_panels is not None:
            self.stats["replay_panel_preparation"] = self.replay_panels.stats

    def _sequence_length(self, workspace):
        from backend.inference_engine import _saved_qe_step_len
        from .inference_session import frozen_model_code_environment

        primary = self._workspace(workspace)[4]["primary_assets"]
        with frozen_model_code_environment(workspace):
            return _saved_qe_step_len(workspace, primary)

    def _payload(self, dataset, workspace, clocks, pit_identity, route, *, ref, alpha, raw, score, step,
                 observed_at, members):
        manifest = self._workspace(workspace)[4]
        supplied = sources.session_pit_identity(
            SimpleNamespace(file_dataset=dataset, source_plan_route=route),
            request_identity=pit_identity, manifest_identity=manifest_inference_pit_identity(manifest),
            frozen_members=members,
        )
        identity = resolve_inference_pit_identity(supplied, version_tag="historical")
        cutoff, decision = clocks.data_cutoff, clocks.decision_date
        if identity.universe_codes is not None and tuple(members) != identity.universe_codes:
            raise ValueError("QE native score PIT members differ from the admitted consumer population")
        scored = set(score.index.get_level_values("instrument"))
        if not scored.issubset(members):
            raise ValueError("QE native score contains excluded PIT members")

        order = json.loads((workspace / "factor_order.json").read_bytes())["factor_order"]
        required = get_strategy_package_inference_required_window(order) + step - 1
        index = dataset._day_positions[cutoff]
        window_index = index - required - 4
        if window_index < 0:
            raise ValueError("QE native batch lacks the consumer's declared trading calendar coverage")
        start = dataset.calendar[window_index]
        sources.validate_native_window(route, start=start, cutoff=cutoff, decision=decision, pit_binding=identity.binding)
        sequence_start = dataset.calendar[index - step + 1]
        source = "FROZEN_DATASET_FILES"
        calendar_id = "dataset_files.day_calendar"
        calendar_identity = digest({"dataset_id": calendar_id, "effective_trade_date": str(cutoff),
                                    "calendar_version": dataset.identity, "calendar_source": source})
        window = {"window_start_date": str(start), "required_window": required, "window_resolution": "frozen_file_calendar"}
        window_hash = digest({"calendar_identity_hash": calendar_identity, **window})
        universe_hash = digest(members)
        native = {"binding_hash": _panel_route_identity(route), "panel_sha256": ref["sha256"],
                  "producer_sha256": ref["producer_sha256"], "first_sequence_date": str(sequence_start),
                  "last_score_date": str(cutoff), "source": MODE}
        context = {
            "requested_trade_date": str(decision), "effective_trade_date": str(cutoff), "score_trade_date": str(cutoff),
            "pit_mode": identity.receipt_mode, "pit_identity": identity.as_dict(),
            "calendar_version": dataset.identity, "calendar_identity_hash": calendar_identity,
            "calendar_hash": window_hash, "calendar_source": source, "window_lineage_hash": window_hash,
            "universe_input_hash": universe_hash, "frozen_file_binding_hash": dataset.identity,
            "qe_native_input": native, **window,
        }

        def receipt(role, locator, reader, partition, rows, content, parameters, version):
            return {"source_role": role, "dataset_id": locator, "partition_ref": partition,
                    "query_template_id": reader, "query_template_version": version, "row_count": int(rows),
                    "content_hash": content, "parameter_hash": digest(parameters), "first_observed_at": observed_at,
                    "admissibility": "RETROSPECTIVE_FILE_CONTENT_HASH"}

        day = str(cutoff)
        window_ref = f"{start}:{cutoff}"
        range_ref = f"{sequence_start}:{cutoff}"
        legacy_reader = "frozen_market_dataset_files_v1"
        pit_parameters = digest({"trade_date": day, "ensure": False, "pit_identity": identity.as_dict()})
        source_reads = [
            receipt("pit_universe", "dataset_files.day_selection_universe", "FrozenDataset.day_selection_universe",
                    day, len(members), universe_hash, {"native_parameters": pit_parameters,
                                                       "file_binding_hash": dataset.identity}, legacy_reader),
            receipt("trading_calendar", calendar_id, "FrozenDataset.day_calendar", window_ref,
                    2, window_hash, window, legacy_reader),
            receipt(PANEL_ROLE, "dataset_files.qe_factor_panel", "FrozenQlibBatch.factor_panel", range_ref,
                    len(raw.loc[pd.Timestamp(sequence_start):pd.Timestamp(cutoff)]), ref["sha256"], native, MODE),
        ]
        if alpha:
            daily_source_hash = dataset.binding["files"]["manifest"]["sha256"]
            source_reads.append(receipt("alpha158_price_history", "dataset_files.day_model_bins",
                "FrozenQlibBatch.Alpha158DL", range_ref, len(score), daily_source_hash,
                {"universe": universe_hash, "file_binding_hash": dataset.identity}, MODE))
        return {"ok": True, "universe_count": len(members), "input_context": context, "source_read_receipts": source_reads,
                "metadata": {"runtime_workspace": str(workspace), "trade_date": str(decision), "cutoff_date": day,
                             "effective_trade_date": day, "universe_members": members,
                             "unscored_members": [{"symbol": code, "availability": "UNKNOWN"}
                                                  for code in members if code not in scored]}}


def _panel_route_identity(route):
    return route.get("qe_native_panel_binding_hash") or route["replay_panel_binding_hash"]
