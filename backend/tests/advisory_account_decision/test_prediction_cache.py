from datetime import date
import json
from types import SimpleNamespace

import pytest

from backend.services.advisory_account_decision.prediction_cache import AdvisoryRolePredictionCache
from backend.services.trading_core.errors import DataUnavailableError


def test_sealed_role_block_survives_worker_reconstruction_without_model_calls(tmp_path):
    calls = []

    class Service:
        worker = SimpleNamespace(_code_sha256="1" * 64)

        def prepare(self, **kwargs):
            calls.append(kwargs)
            return {"days": {"2026-01-05": {"main": {"600000.SH": 0.123456789}}}}

        def _verify_input_receipt(self, result, plan, clocks, *, phase):
            assert result["days"] and phase == "lstm"

    manifest = SimpleNamespace(manifest_sha256="2" * 64)
    plan = {"plan_hash": "3" * 64, "days": [{"decision_date": "2026-01-05", "data_cutoff": "2026-01-05", "target_trade_date": "2026-01-05"}]}
    kwargs = {"manifest": manifest, "plan": plan, "dates": (date(2026, 1, 5),)}
    first, receipt = AdvisoryRolePredictionCache(root=tmp_path, service=Service()).block(**kwargs)
    again, restored = AdvisoryRolePredictionCache(root=tmp_path, service=Service()).block(**kwargs)
    assert again == first and not receipt["reused"] and restored["reused"] and len(calls) == 1
    from pathlib import Path

    path = Path(receipt["path"])
    body = json.loads(path.read_bytes())
    body["result"]["days"]["2026-01-05"]["main"]["600000.SH"] += 0.01
    path.write_text(json.dumps(body), encoding="utf-8")
    with pytest.raises(DataUnavailableError, match="changed after sealing"):
        AdvisoryRolePredictionCache(root=tmp_path, service=Service()).block(**kwargs)
    assert len(calls) == 1
