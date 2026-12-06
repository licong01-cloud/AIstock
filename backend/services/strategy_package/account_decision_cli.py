"""Run an admitted role-separated account prediction on an owned WSL workspace."""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import date
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import torch

from backend.services.advisory_historical_range.inference_session import inference_temporary_environment
from backend.services.advisory_historical_range.frozen_qlib_bridge import registered_provider_root
from backend.services.advisory_historical_range.input_source_plan import digest
from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
from backend.services.strategy_package.account_decision_inference import prepare_role_frames, score_account_role_frames
from backend.services.strategy_package.manifest import compute_manifest_sha256
from backend.services.strategy_package.models import StrategyPackageManifest
from backend.services.strategy_package.package_asset_store import LocalPackageAssetStore
from backend.services.trading_core.errors import TradingCoreError


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request", required=True, type=Path)
    parser.add_argument("--result", required=True, type=Path)
    args = parser.parse_args()
    request = json.loads(args.request.read_bytes())
    request_hash = request.pop("request_sha256")
    if digest(request) != request_hash:
        raise ValueError("Account inference request SHA256 changed")
    manifest = StrategyPackageManifest.model_validate(request["manifest"])
    if compute_manifest_sha256(manifest) != manifest.manifest_sha256:
        raise ValueError("Account inference manifest SHA256 changed")
    clocks = tuple(SelectionSignalDayV1(*(date.fromisoformat(row[key]) for key in
                    ("decision_date", "data_cutoff", "target_trade_date"))) for row in request["clocks"])
    pair = tuple(request["graph_pair"]) if request["graph_pair"] is not None else None
    if pair is not None and (len(pair) != 2 or pair[0] == pair[1] or len(clocks) != 1):
        raise ValueError("Account inference graph request requires one dated sell pair")
    torch.set_num_threads(4)
    torch.backends.cudnn.deterministic = True
    torch.backends.cudnn.benchmark = False
    store = LocalPackageAssetStore(request["asset_root"])
    first, last = clocks[0].data_cutoff, clocks[-1].data_cutoff
    try:
        with inference_temporary_environment(args.result.parent), TemporaryDirectory() as own_root:
            root = Path(own_root)
            plan = request["source_plan"]
            data_root = (registered_provider_root(plan, request["dataset_root"])
                         if plan.get("file_source") is not None else None)
            features = prepare_role_frames(
                manifest=manifest, store=store, plan=plan, clocks=clocks,
                workspace=root, graph_day=first if pair is not None else None, root_override=data_root,
            )
            scores = score_account_role_frames(
                manifest=manifest, store=store, frames=features, workspace=root, first=first, last=last,
                graph_candidates=pair,
            )
            payload = {"request_sha256": request_hash, "receipt": features.context}
            if pair is None:
                days = {}
                for clock in clocks:
                    values = scores.loc[pd.Timestamp(clock.data_cutoff)]
                    days[str(clock.decision_date)] = {name: values[name].to_dict() for name in values.columns}
                payload["days"] = days
            else:
                payload["pair"] = list(pair)
                payload["graph"] = asdict(scores) if scores is not None else None
    except TradingCoreError as exc:
        payload = {"request_sha256": request_hash, "error": exc.error_code,
                   "reason_code": exc.context.get("reason_code")}
    target = args.result.with_suffix(".tmp")
    serialized = {**payload, "result_sha256": digest(payload)}
    target.write_text(json.dumps(serialized, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    target.replace(args.result)
    return int("error" in payload)


if __name__ == "__main__":
    raise SystemExit(main())
