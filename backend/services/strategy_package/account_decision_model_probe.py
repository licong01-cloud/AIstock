"""Strict native state-dict probe for packaged account decision roles."""

from __future__ import annotations

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from typing import Any
import pickle
import sys


def _load_module(path: Path, name: str):
    spec = spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ValueError(f"Account decision model code cannot be loaded: {path.name}")
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_account_role(directory: Path, record: dict[str, Any], *, device: str = "cpu"):
    """Load a role from its already verified package workspace."""
    import torch

    role = record["role"]
    _load_module(directory / "qe_custom_loaders.py", "qe_custom_loaders")
    if record["kind"] == "LSTM":
        model_module = _load_module(directory / "model.py", role)
        model_class = model_module.model_cls
    elif record["kind"] == "GAT":
        model_module = _load_module(directory / "r2195_gat_source.py", role)
        model_class = model_module.EfficientGATModel
    else:
        raise ValueError(f"Unknown account decision model kind for {role}")
    model = model_class(**record["shape"])
    state = torch.load(directory / "params.pkl", map_location="cpu", weights_only=True)
    model.load_state_dict(state, strict=True)
    model.to(device).eval()

    with (directory / "dataset").open("rb") as stream:
        fitted = pickle.load(stream)
    step_len = int(getattr(fitted, "step_len", 0))
    if not hasattr(fitted, "handler") or step_len < 1:
        raise ValueError(f"Fitted sequence length is unavailable for {role}")
    feature_data = getattr(fitted.handler, "_infer", None)
    if feature_data is not None:
        columns = [name for section, name in feature_data.columns if section == "feature"]
        if columns != record["feature_order"]:
            raise ValueError(f"Fitted feature order differs from the account decision contract for {role}")
    return model, fitted, step_len


def probe_account_decision_models(root: Path, roles: list[dict[str, Any]]) -> dict[str, Any]:
    import torch

    torch.set_num_threads(1)
    output = {}
    for record in roles:
        role = record["role"]
        _, _, step_len = load_account_role(root / role, record)
        output[role] = {
            "model_kind": record["kind"].lower(),
            "model_expected_features": len(record["feature_order"]),
            "step_len": step_len,
        }
    return output
