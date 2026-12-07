"""Zero-model-call regression against the sealed real February 5 role outputs."""
import json
from datetime import date
from pathlib import Path

import pytest

from backend.services.advisory_account_decision.signal import select_signals
from backend.services.advisory_account_decision.transition import planned_symbols
from backend.services.strategy_package.r2719_policy import GraphPair

ROOT = Path("F:/Dev/AIstock_artifacts/advisory_phase1r_prod_validation_20260723/r3-multiday-prod-v2/cas/candidate-artifacts")
BEFORE = ROOT / "1e7ff559cf010f0eea3005bf00761b94ad11f903655595858dc7f317a274ae97.json"
FAILED = ROOT / "27dcaaffe4fbab02f837057f11e68ff2a9398a25ce2a1d01533d36e89623449a.json"


@pytest.mark.skipif(not FAILED.is_file() or not BEFORE.is_file(), reason="sealed real R2719 receipts are external evidence")
def test_real_feb5_uses_ten_prior_recommendations_not_eleven_reference_holdings():
    old = json.loads(BEFORE.read_text(encoding="utf-8"))["payload"]["raw_inference_receipt"]["advisory_account_decision_receipt"]
    payload = json.loads(FAILED.read_text(encoding="utf-8"))["payload"]
    original = payload["raw_inference_receipt"]["advisory_account_decision_receipt"]
    assert original["receipt_sha256"] == "0134c3f6f29a33bcded346cc26a50b24f37b5d2a76809a186e90cf2a7e677d6d"
    previous = planned_symbols(old)
    assert len(previous) == 10 and len(original["snapshot"]["holdings"]) == 11
    assert len(planned_symbols(original)) == 12
    scores = {f["symbol"]: float(f["alpha_raw_score"]) for f in payload["candidates"]}
    last = {f["symbol"]: float(f["component_lineage_json"]["last_buy_lstm_2024"])
            for f in payload["candidates"] if f["component_lineage_json"].get("last_buy_lstm_2024") is not None}

    def graph(pair):
        assert list(pair) == original["graph_lookup"]["pair"], "a different pair requires fresh graph evidence"
        value = original["graph_lookup"]["graph"]
        return GraphPair(tuple(tuple(float(v) for v in row) for row in value["residuals"]), None)

    params = {"topk": 10, "max_n_drop": 5, "min_n_drop": 0, "enable_dynamic_ndrop": True,
              "threshold_method": "adaptive", "min_improvement": 0.01,
              "threshold_floor": 0.005, "adaptive_multiplier": 0.5}
    selected = select_signals(scores=scores, last_buy_scores=last, previous_symbols=previous,
        blocked_symbols=set(original["snapshot"]["sell_blocked"]),
        signal_date=date(2026, 2, 5), params=params, graph_pair=graph)
    assert len(selected.selected_symbols) == 10
    assert "300828.SZ" not in selected.selected_symbols
    assert selected.orders == ()
