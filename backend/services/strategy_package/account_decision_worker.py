"""Run the shared role worker with the existing read-only WSL inference configuration."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
from uuid import uuid4

from backend.infra.wsl_qlib_runner import win_to_wsl_path
from backend.data_service.frozen_dataset import file_sha256
from backend.services.advisory_historical_range.input_source_plan import digest
from backend.services.advisory_historical_range.inference_session import inference_output_lease
from backend.services.trading_core.errors import DataUnavailableError

from .live_inference import WslStrategyPackageInferenceProvider
from .package_asset_store import LocalPackageAssetStore


class AccountDecisionWorker(WslStrategyPackageInferenceProvider):
    def __init__(self, *, temporary_root: Path, asset_store: LocalPackageAssetStore | None = None, **kwargs):
        super().__init__(**kwargs)
        self.temporary_root = temporary_root.resolve()
        self.asset_store = asset_store or LocalPackageAssetStore()
        if self.temporary_root.drive.upper() != "X:":
            raise ValueError("Account decision worker requires an owned mounted X directory")
        package_sources = Path(__file__).resolve().parent
        self._code_sha256 = digest({name: file_sha256(path) for name, path in {
            "worker": Path(self.repo_root) / "backend/services/strategy_package/account_decision_cli.py",
            **{name: package_sources / f"{name}.py" for name in (
                "account_decision_worker", "account_decision_inference", "account_decision_features",
                "account_decision_sequences", "account_decision_model_probe", "r2719_graph_inputs",
                "account_decision_input_identity",
            )},
        }.items()})

    @staticmethod
    def _read_output(path, identity):
        if not path.is_file():
            return {}
        data = json.loads(path.read_bytes())
        expected = data.pop("result_sha256", None)
        if data.get("request_sha256") != identity or digest(data) != expected:
            raise DataUnavailableError("Native account inference receipt identity changed",
                                       context={"request_sha256": identity})
        return data

    def run_roles(self, *, manifest, plan, clocks, graph_pair=None):
        from backend.services.advisory_historical_range.input_source_plan import resolve_prediction_source

        file_source = plan.get("file_source")
        request = {
            "manifest": manifest.model_dump(mode="json"), "source_plan": plan,
            "producer_sha256": self._code_sha256,
            "clocks": [clock.to_dict() for clock in clocks], "graph_pair": list(graph_pair) if graph_pair is not None else None,
            "asset_root": win_to_wsl_path(str(self.asset_store.root)),
            "dataset_root": win_to_wsl_path(file_source["binding"]["profile"]["controller_paths"]["candidate_root"])
            if file_source is not None else None,
        }
        identity = digest(request)
        request["request_sha256"] = identity
        is_frozen = all(resolve_prediction_source(plan, clock)["source"] == "DATASET_FILES" for clock in clocks)
        # Completed file outputs belong to their immutable producer. DB retries
        # use the already persisted day and plan or read a fresh transaction.
        root = self.temporary_root / (identity if is_frozen else f"{identity}-{uuid4().hex}")
        root.mkdir(parents=True, exist_ok=True)
        output = root / "result.json"
        with inference_output_lease(output):
            if is_frozen and output.exists():
                result = self._read_output(output, identity)
                if result.get("request_sha256") == identity and "error" not in result:
                    return result
            input_path = root / "request.json"
            pending = root / "request.tmp"
            pending.write_text(json.dumps(request, ensure_ascii=False, allow_nan=False), encoding="utf-8")
            pending.replace(input_path)
            args = ["-m", "backend.services.strategy_package.account_decision_cli", "--request", win_to_wsl_path(str(input_path)),
                    "--result", win_to_wsl_path(str(output))]
            command = (f"source {self.conda_sh} && conda activate {self._quote(self.conda_env)} && "
                       f"cd {self._quote(win_to_wsl_path(str(self.repo_root)))} && "
                       + self._build_env_exports(historical_read_only=True)
                       + " PGOPTIONS='-c default_transaction_read_only=on' PYTHONDONTWRITEBYTECODE=1 python "
                       + " ".join(self._quote(arg) for arg in args))
            try:
                completed = subprocess.run(
                    ["wsl", "-d", self.distro, "bash", "-lc", command],
                    capture_output=True, text=True, encoding="utf-8", errors="replace", check=False,
                    timeout=self.timeout_seconds, creationflags=subprocess.CREATE_NO_WINDOW,
                )
            except subprocess.TimeoutExpired:
                raise DataUnavailableError("Native account inference exceeded the WSL timeout",
                                           context={"request_sha256": identity}) from None
            log = completed.stdout + "\n" + completed.stderr
            for name, value in os.environ.items():
                if value and any(mark in name.upper() for mark in ("PASSWORD", "TOKEN", "SECRET", "API_KEY")):
                    log = log.replace(value, "[REDACTED]")
            (root / "execution.log").write_text(log, encoding="utf-8")
            result = self._read_output(output, identity)
            if completed.returncode != 0 or result.get("request_sha256") != identity or "error" in result:
                raise DataUnavailableError("Native account inference did not produce a verified result",
                    context={"request_sha256": identity, "returncode": completed.returncode,
                             "reason_code": result.get("reason_code") or "ACCOUNT_ROLE_INFERENCE_FAILED"})
            return result
