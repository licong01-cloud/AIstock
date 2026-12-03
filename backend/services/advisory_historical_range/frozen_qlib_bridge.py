"""Admitted QE panel inputs and owner-scoped historical score publication."""
from __future__ import annotations

from collections import defaultdict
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
from .frozen_qlib_batch import FrozenQlibBatch, native_workspace_conf
from .inference_session import generated_factor_sources


SCHEMA = "frozen_qe_panel_inputs_v1"
RELEASE_SCHEMA = "frozen_qe_panel_release_v1"
PUBLISHED_RELEASE_SCHEMA = "frozen_qe_panel_release_v2"
PUBLISHED_ASSET_ID = "qe-historical-replay-panels"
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


def configured_panel_binding(file_source, package_identity):
    """Select the admitted panels for a new task's exact package version."""
    if file_source is None or package_identity is None:
        return None
    try:
        published = _published_panel_release(file_source)
        if published is not None:
            return _package_panel_binding(published, file_source, package_identity)
        # Pre-registry releases can still use an explicitly admitted legacy manifest.
        location = os.getenv("AISTOCK_FROZEN_QE_PANEL_MANIFEST")
        if not location:
            return None
        volume = Path("X:/" if os.name == "nt" else "/mnt/x").resolve()
        path = Path(location).resolve(strict=True)
        if not any(path.is_relative_to(volume / name) for name in ("AIstock_temp", "AIstock_shared_inputs")):
            raise ValueError("QE native panel manifest must be in an owned X artifact root")
        return _package_panel_binding(json.loads(path.read_bytes()), file_source, package_identity)
    except (KeyError, OSError, TypeError, ValueError) as exc:
        raise sources.SourcePlanError("SOURCE_QE_PANEL_RELEASE_INVALID", owner="Data", detail=str(exc)) from exc


def _published_panel_release(file_source):
    binding = file_source["binding"]
    profile = binding["profile"]
    components = profile.get("components", {})
    locator = components.get("derived_asset_registry_path")
    if locator is None and "derived_asset_registry_sha256" not in components:
        return None
    root = Path(profile["controller_paths"]["candidate_root"]).resolve(strict=True)
    registry_path = Path(locator).resolve(strict=True)
    if not registry_path.is_relative_to(root):
        raise ValueError("derived asset registry is outside the active dataset release")
    manifest_sha = components["dataset_manifest_sha256"]
    registry = _read_release_json(registry_path, components["derived_asset_registry_sha256"])
    if (registry["schema_version"] != "aistock_dataset_derived_asset_registry_v1"
            or registry["source_dataset_manifest_sha256"] != manifest_sha
            or not isinstance(registry["assets"], list)):
        raise ValueError("derived asset registry differs from the active dataset release")
    assets = [asset for asset in registry["assets"] if asset["asset_id"] == PUBLISHED_ASSET_ID]
    if not assets:
        return None
    if len(assets) != 1 or assets[0]["schema_version"] != PUBLISHED_RELEASE_SCHEMA:
        raise ValueError("active dataset has an ambiguous or unsupported QE panel registration")
    asset = assets[0]
    value = _read_release_json(inside(registry_path.parent, asset["path"]), asset["sha256"])
    if (set(value) != {"schema_version", "source_dataset_manifest_sha256", "node_id", "packages", "factor_panels"}
            or value["schema_version"] != PUBLISHED_RELEASE_SCHEMA
            or value["source_dataset_manifest_sha256"] != manifest_sha):
        raise ValueError("QE panel manifest differs from the active dataset release")
    # The final profile contains the registry hash. Bind to that profile only
    # after publication to avoid making the manifest depend on its own hash.
    return {"schema_version": RELEASE_SCHEMA, "packages": value["packages"], "panel_binding": {
        "schema_version": SCHEMA, "file_binding_hash": binding["binding_hash"],
        "node_id": value["node_id"], "factor_panels": value["factor_panels"],
    }}


def _read_release_json(path: Path, expected_sha: str) -> dict:
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != expected_sha:
        raise ValueError(f"published artifact digest differs: {path.name}")
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise ValueError(f"published artifact must be a JSON object: {path.name}")
    return value


def _package_panel_binding(value, file_source, package_identity):
    if (not isinstance(value, dict) or set(value) != {"schema_version", "packages", "panel_binding"}
            or value["schema_version"] != RELEASE_SCHEMA or not isinstance(value["packages"], dict)):
        raise ValueError("QE native release manifest requires a package roster")
    package_id, manifest_sha256 = package_identity
    if package_id not in value["packages"]:
        return None
    record = value["packages"][package_id]
    if (not isinstance(record, dict) or set(record) != {"manifest_sha256", "factor_keys"}
            or record["manifest_sha256"] != manifest_sha256 or not _HASH.fullmatch(manifest_sha256)):
        raise ValueError("QE native release does not admit this package manifest")
    binding = value["panel_binding"]
    validate_panel_binding(binding, file_source)
    keys = record["factor_keys"]
    if (not isinstance(keys, list) or not keys or any(not isinstance(key, str) for key in keys)
            or len(keys) != len(set(keys)) or not set(keys).issubset(binding["factor_panels"])):
        raise ValueError("QE native release has missing or duplicate panels for this package")
    return {**binding, "factor_panels": {key: binding["factor_panels"][key] for key in keys}}


def workspace_factor_key(workspace: Path) -> str:
    """Bind the raw factor panel to the admitted scripts and observation contract."""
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
    return digest({"observation": observation, "factors": {k: file_sha256(v) for k, v in paths.items()}})


def registered_provider_root(plan):
    profile = plan["file_source"]["binding"]["profile"]
    return Path(profile["node_bindings"][plan["qe_native_panels"]["node_id"]]["candidate_root"])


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


class FrozenQlibBridge:
    """Shared score generation controlled by an existing historical worker."""

    def __init__(self, plan, panel_store):
        self.plan = plan
        self.binding = plan["qe_native_panels"]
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

    def _workspace(self, workspace):
        if workspace not in self.groups:
            factor_key = workspace_factor_key(workspace)
            ref = self.binding["factor_panels"].get(factor_key)
            if ref is None:
                raise ValueError("Admitted QE factor panel is missing for this package")
            panel = inside(self.volume, ref["path"])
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
        _, panel, ref, alpha, _ = self._workspace(workspace)
        observed = saved["input_context"]["qe_native_input"]
        first = sources._day(observed["first_sequence_date"])
        end = sources._day(route["data_cutoff"])
        self._verify_files(dataset, panel, ref, alpha, first, end)
        if (observed["panel_sha256"] != ref["sha256"] or observed["producer_sha256"] != ref["producer_sha256"]
                or observed["binding_hash"] != route["qe_native_panel_binding_hash"]):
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
            groups[self._workspace(workspace)[0]].append(ordinal)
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
        native = {"binding_hash": route["qe_native_panel_binding_hash"], "panel_sha256": ref["sha256"],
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
