"""Range inference with QE's fitted Qlib assets and a frozen factor panel.

Run in the historical WSL worker. Qlib's provider is process-global.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd

from .feature_panel_store import FeaturePanelStore

from backend.data_service.frozen_dataset import H5_FILES, FrozenDataset, digest, file_sha256, stamp
from backend.services.quantevolver.qe_custom_loaders import DynamicFactorsOnlyLoader, ReferencePanelAlpha158Loader
from backend.services.strategy_package.runtime_schema import ALPHA158_LOADER_CLASS, find_alpha158_node, load_conf_yaml_file

from .inference_session import frozen_model_code_environment


def native_workspace_conf(workspace: Path, manifest: dict) -> Path:
    local = workspace / "conf.yaml"
    if local.is_file():
        return local
    from backend.infra.wsl_qlib_runner import win_to_wsl_path

    source = manifest["diagnostics"]["source_workspace_path"]
    return Path(source if os.name == "nt" else win_to_wsl_path(source)) / "conf.yaml"


def prepare_frozen_qe_panel(
    *,
    dataset: FrozenDataset,
    producer: Path,
    producer_sha256: str,
    factors: dict[str, tuple[Path, str]],
    output_directory: Path,
) -> tuple[Path, str]:
    """Run an admitted QE prepare_factors.py against this exact file release.

    The caller admits the producer and factor sources from the strategy package.
    All generated files and the factor process working directory belong to this run.
    """
    if producer.name != "prepare_factors.py":
        raise ValueError("expected a QE factor-panel producer")
    if not factors or any(not name or Path(name).name != name or path.name != name + ".py"
                          for name, (path, _) in factors.items()):
        raise ValueError("invalid QE factor source names")
    payload = producer.read_bytes()
    if sha256(payload).hexdigest() != producer_sha256:
        raise ValueError("QE factor producer differs from the admitted content")
    factor_payloads = {}
    for name, (path, expected) in factors.items():
        code = path.read_bytes()
        if sha256(code).hexdigest() != expected:
            raise ValueError(f"QE factor source differs from the admitted content: {name}")
        factor_payloads[name] = code

    factor_meta = dataset.file("factor_meta")
    factor_root = factor_meta.parent
    # Validate all producer inputs before the child can read them.
    for name in (*H5_FILES, "static_factors"):
        if dataset.file(name).parent != factor_root:
            raise ValueError("QE factor inputs do not share the pinned release directory")

    output_directory.mkdir(parents=True, exist_ok=False)
    factor_directory = output_directory / "factors"
    factor_directory.mkdir()
    entry = output_directory / producer.name
    entry.write_bytes(payload)
    for name, code in factor_payloads.items():
        (factor_directory / (name + ".py")).write_bytes(code)

    # Analysis uses no database and does not publish to the official cache.
    env = {name: os.environ[name] for name in ("PATH", "CONDA_PREFIX", "LD_LIBRARY_PATH") if name in os.environ}
    env.update(
        RDAGENT_FACTOR_DATA_DIR=str(factor_root), FACTOR_CACHE_DIR="", PYTHONDONTWRITEBYTECODE="1",
    )
    with (output_directory / "prepare_factors.log").open("xb") as stream:
        subprocess.run([sys.executable, "-B", str(entry)], cwd=output_directory, env=env,
                       check=True, stdout=stream, stderr=subprocess.STDOUT)

    panel = output_directory / "combined_factors_df.parquet"
    dataset.assert_unchanged()
    return panel, file_sha256(panel)


class FrozenQlibBatch:
    """Load the source panel and Alpha158 once per input identity and range."""

    def __init__(self, dataset: FrozenDataset, *, start: date, end: date, kernels: int = 8,
                 panel_store: FeaturePanelStore | None = None):
        import qlib

        dataset.require_day(start)
        dataset.require_day(end)
        if start > end:
            raise ValueError("invalid frozen Qlib feature interval")
        self.dataset = dataset
        self.start, self.end = pd.Timestamp(start), pd.Timestamp(end)
        self.panel_store = panel_store
        self.panel_cache = {}
        self.joined_cache = {}
        self.cache_stats = {"dynamic_reads": 0, "alpha_evaluations": 0, "dynamic_store_hits": 0,
                            "alpha_store_hits": 0, "predictions": 0}
        self.cache_scope = {"schema": "qe_native_raw_frame_v1", "release": dataset.identity,
                            "start": str(start), "end": str(end),
                            "versions": {name: version(name) for name in ("numpy", "pandas", "pyqlib")}}
        self.alpha_cache = {}
        self.pin_stamps = {}
        self.stage_seconds = {}
        self.market = dataset.file("day_selection_universe").stem
        self.provider_root = dataset.file("day_meta_export").parent
        qlib.init(
            provider_uri=str(self.provider_root),
            region="cn",
            kernels=kernels,
            expression_cache=None,
            dataset_cache=None,
        )
        self.members_by_date = {
            pd.Timestamp(day): dataset.members(day) for day in dataset.calendar if start <= day <= end
        }
        self.pit_index = pd.MultiIndex.from_tuples(
            [(day, code) for day, codes in self.members_by_date.items() for code in codes],
            names=["datetime", "instrument"],
        )

    def _record(self, stage: str, started: float) -> None:
        self.stage_seconds[stage] = self.stage_seconds.get(stage, 0.0) + perf_counter() - started

    def _verify_panel(self, panel: Path, sha256: str) -> None:
        before = stamp(panel)
        previous = self.pin_stamps.get(panel)
        if previous is None:
            if file_sha256(panel) != sha256 or stamp(panel) != before:
                raise ValueError("QE factor panel differs from the admitted content")
            self.pin_stamps[panel] = (sha256, before)
        elif previous != (sha256, before):
            raise ValueError("QE factor panel changed during range inference")

    def _read_shared(self, kind: str, identity) -> tuple[str, pd.DataFrame | None]:
        key = digest({**self.cache_scope, "kind": kind, "identity": identity})
        frame = self.panel_store.read(key) if self.panel_store is not None else None
        if frame is not None:
            frame.columns = pd.MultiIndex.from_product([["feature"], frame.columns])
            self.cache_stats[kind + "_store_hits"] += 1
        return key, frame

    def _publish_shared(self, key: str, frame: pd.DataFrame) -> None:
        if self.panel_store is not None:
            self.panel_store.publish(key, frame["feature"])

    def _dynamic(self, panel: Path, sha256: str, names: tuple[str, ...]) -> pd.DataFrame:
        self._verify_panel(panel, sha256)
        key = sha256, names
        if key not in self.panel_cache:
            started = perf_counter()
            cache_key, frame = self._read_shared("dynamic", key)
            if frame is None:
                columns = [str(("feature", name)) for name in names]
                frame = pd.read_parquet(panel, columns=[*columns, "datetime", "instrument"], filters=[
                    ("datetime", ">=", self.start), ("datetime", "<=", self.end),
                ])
                frame = DynamicFactorsOnlyLoader._ensure_datetime_instrument_index(frame)
                frame = DynamicFactorsOnlyLoader._ensure_feature_columns(frame)
                self.cache_stats["dynamic_reads"] += 1
                # The producer has already applied the reference-factor observation mask.
                frame = frame.loc[frame.index.isin(self.pit_index)]
                self._verify_panel(panel, sha256)
                self._publish_shared(cache_key, frame)
            if (frame.empty or not frame.index.is_unique or not frame.index.is_monotonic_increasing
                    or tuple(frame.columns) != tuple(("feature", name) for name in names)):
                raise ValueError("QE factor panel has an incompatible interval or feature schema")
            self._verify_panel(panel, sha256)
            self.panel_cache[key] = frame
            self._record("dynamic_panel_read_projection", started)
        return self.panel_cache[key]

    def _alpha(self, specification: tuple[tuple[str, ...], tuple[str, ...]]) -> pd.DataFrame:
        from qlib.config import C
        from qlib.contrib.data.loader import Alpha158DL
        from qlib.data import D

        if Path(C.dpm.get_data_uri("day")).resolve() != self.provider_root:
            raise ValueError("Qlib provider differs from the bound frozen release")
        if specification not in self.alpha_cache:
            started = perf_counter()
            expressions, names = specification
            self.dataset.verify_qlib_daily_features(set().union(*self.members_by_date.values()))
            self._record("native_daily_bin_verification", started)
            started = perf_counter()
            cache_key, frame = self._read_shared("alpha", specification)
            if frame is None:
                loader = Alpha158DL(config={"feature": (expressions, names)})
                frame = loader.load_group_df(D.instruments(self.market), list(expressions), list(names),
                                             start_time=self.start, end_time=self.end, gp_name="feature")
                frame = DynamicFactorsOnlyLoader._ensure_datetime_instrument_index(frame)
                frame.columns = pd.MultiIndex.from_product([["feature"], frame.columns])
                self.cache_stats["alpha_evaluations"] += 1
                self.dataset.assert_unchanged()
                self._publish_shared(cache_key, frame)
            if (frame.empty or not frame.index.is_unique or tuple(frame["feature"].columns) != names):
                raise ValueError("QE Alpha158 returned an incompatible interval or feature schema")
            self.alpha_cache[specification] = frame
            self._record("native_alpha158", started)
        return self.alpha_cache[specification]

    def predict(
        self,
        *,
        workspace: Path,
        panel: Path,
        panel_sha256: str,
        first: date,
        last: date,
        observe_features=None,
    ) -> pd.Series:
        """Predict a contiguous range of cutoff dates with the package's native model."""
        from qlib.contrib.model.gbdt import LGBModel
        from qlib.contrib.model.pytorch_general_nn import GeneralPTNN
        from qlib.data.dataset import DatasetH, TSDatasetH
        from qlib.data.dataset.handler import DataHandlerLP
        from qlib.data.dataset.loader import StaticDataLoader
        from backend.inference_engine import _load_admitted_strategy_package_pickle, _saved_qe_feature_order

        self.dataset.require_day(first)
        self.dataset.require_day(last)
        first, last = pd.Timestamp(first), pd.Timestamp(last)
        if not self.start <= first <= last <= self.end:
            raise ValueError("requested QE score dates fall outside the bound panel")
        manifest = json.loads((workspace / "manifest.json").read_bytes())
        order = json.loads((workspace / "factor_order.json").read_bytes())
        observation = manifest.get("observation_panel", {})
        alpha_names = tuple(order["alpha158_factors"])
        dynamic_names = tuple(order["dynamic_factors"])
        expected_schema = "qe_observation_panel_v2" if alpha_names else "qe_observation_panel_v1"
        if (observation.get("schema_version") != expected_schema
                or observation.get("mode") != "reference_factor_intersection"
                or tuple(order["factor_order"]) != alpha_names + dynamic_names
                or len(set(order["factor_order"])) != len(order["factor_order"])):
            raise ValueError("unsupported QE package feature or observation schema")

        dynamic = self._dynamic(panel, panel_sha256, dynamic_names)
        if alpha_names:
            conf = native_workspace_conf(workspace, manifest)
            loader = find_alpha158_node(load_conf_yaml_file(conf, purpose="frozen range inference"))
            if loader is None or loader["class"] != ALPHA158_LOADER_CLASS:
                raise ValueError("QE Alpha158 loader is absent from the packaged configuration")
            expressions, names = loader["kwargs"]["config"]["feature"]
            if tuple(names) != alpha_names:
                raise ValueError("QE Alpha158 formulas differ from the packaged feature order")
            alpha_spec = tuple(expressions), alpha_names
            joined_key = panel_sha256, dynamic_names, alpha_spec
            if joined_key not in self.joined_cache:
                alpha = self._alpha(alpha_spec)
                self.joined_cache[joined_key] = ReferencePanelAlpha158Loader.join_inference_features(dynamic, alpha)
            feature = self.joined_cache[joined_key]
        else:
            feature = dynamic

        started = perf_counter()
        with frozen_model_code_environment(workspace):
            assets = manifest["primary_assets"]
            model = _load_admitted_strategy_package_pickle(workspace / assets["model_weight_relpath"])
            saved_dataset = _load_admitted_strategy_package_pickle(workspace / assets["dataset_processor_relpath"])
            saved = saved_dataset.handler
            labels = isinstance(model, GeneralPTNN)
            if ((labels and type(saved_dataset) is not TSDatasetH)
                    or (not labels and (not isinstance(model, LGBModel) or type(saved_dataset) is not DatasetH))
                    or type(saved) is not DataHandlerLP):
                raise ValueError("unsupported frozen QE model and dataset pairing")
            fitted_order = _saved_qe_feature_order([*saved.shared_processors, *saved.infer_processors])
            if fitted_order is not None:
                fitted_columns = [("feature", name) for name in fitted_order]
                if set(fitted_columns) != set(feature.columns):
                    raise ValueError("QE fitted feature schema differs from the frozen panel")
                feature = feature.loc[:, fitted_columns]
            if labels:
                context = feature.index.get_level_values("datetime").unique()
                if (context < first).sum() < saved_dataset.step_len - 1:
                    raise ValueError("QE sequence panel is shorter than the fitted model warmup")
                # GeneralPTNN.predict slices off the last channel before forward.
                # Keep its required layout with unavailable labels and do not load future prices.
                feature = feature.copy()
                feature[("label", "LABEL0")] = np.float32(np.nan)
                # Storage is deserialized on CPU; restore the model's recorded
                # numerical backend before invoking its native predict method.
                import torch

                torch.backends.cudnn.deterministic = True
                torch.backends.cudnn.benchmark = False
                model.dnn_model.to(model.device)
            handler = DataHandlerLP(
                data_loader=StaticDataLoader(config=feature),
                shared_processors=saved.shared_processors,
                infer_processors=saved.infer_processors,
                learn_processors=[],
                process_type=saved.process_type,
                init_data=False,
            )
            handler.setup_data(init_type=DataHandlerLP.IT_LS)
            segments = {"test": (first, last)}
            dataset = (
                TSDatasetH(handler=handler, segments=segments, step_len=saved_dataset.step_len)
                if labels else DatasetH(handler=handler, segments=segments)
            )
            self._record("fitted_handler_setup", started)
            started = perf_counter()
            scores = model.predict(dataset)
            self._record("native_model_predict", started)
            self.cache_stats["predictions"] += 1
        if observe_features is not None:
            observe_features(dynamic, int(saved_dataset.step_len) if labels else 1)
        expected = feature.loc[first:last].index
        if not isinstance(scores, pd.Series) or scores.empty or not scores.index.is_unique:
            raise ValueError("QE returned an empty or non-unique score index")
        scores = scores.sort_index()
        if not scores.index.equals(expected):
            raise ValueError(
                "QE score index differs from its frozen observation index "
                f"(expected={len(expected)}, actual={len(scores)}, "
                f"missing={len(expected.difference(scores.index))}, unexpected={len(scores.index.difference(expected))})"
            )
        invalid = int((~np.isfinite(scores.to_numpy())).sum())
        if invalid:
            raise ValueError(f"QE produced {invalid} non-finite scores in the frozen interval")
        self._verify_panel(panel, panel_sha256)
        self.dataset.assert_unchanged()
        return scores
