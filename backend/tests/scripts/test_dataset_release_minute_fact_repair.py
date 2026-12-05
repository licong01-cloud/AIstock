import hashlib
import json
from types import SimpleNamespace

import pytest

from scripts import dataset_release_minute_fact_repair as operator


def _plan(tmp_path, authority="tdx_minute_wire_amount"):
    before = {
        "trade_time": "2026-07-08T10:57:00+08:00", "ts_code": "688496.SH", "freq": "1m",
        "adjust_type": "none", "source": "tdx_api", "volume_hand": 0,
        "amount_li": 32768500, "open_li": 870, "high_li": 870, "low_li": 870, "close_li": 870,
        "volume_shares": None, "volume_shares_source": None, "volume_shares_sha256": None,
    }
    provider = {"code": 0, "data": {"meta": {"source": "tdx"}, "list": [{
        "Time": before["trade_time"], "Open": 870, "High": 870, "Low": 870, "Close": 870,
        "Amount": 1000, "AmountWire": 1065353216, "Volume": 0, "VolumeWire": 0,
    }]}}
    if authority == "tushare_stk_mins_exact_shares":
        before.update(open_li=20000, high_li=20000, low_li=20000, close_li=20000, amount_li=80000)
        provider = {"params": {"ts_code": "688496.SH", "freq": "1min"}, "rows": [{
            "ts_code": "688496.SH", "trade_time": "2026-07-08 10:57:00", "open": 20,
            "high": 20, "low": 20, "close": 20, "amount": 80, "vol": 4,
        }]}
    raw = json.dumps(provider).encode()
    (tmp_path / "provider.json").write_bytes(raw)
    ref = {"file": "provider.json", "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
           "format": authority, "endpoint": "http://localhost:19080/api/kline-all/tdx?code=sh688496&type=minute1"}
    path = tmp_path / "plan.json"
    path.write_text(json.dumps({"schema_version": operator.SCHEMA, "facts": [{"before": before, "authority": ref}]}))
    return path


def test_old_wire_amount_residual_is_replaced_without_inventing_share_count(tmp_path):
    _, (repair,) = operator.load_plan(_plan(tmp_path))
    assert repair.before["amount_li"] == 32768500
    assert repair.after == repair.before | {"amount_li": 1000}


def test_tushare_source_pins_exact_shares_and_keeps_legacy_hand_and_amount(tmp_path):
    _, (repair,) = operator.load_plan(_plan(tmp_path, "tushare_stk_mins_exact_shares"))
    assert repair.after == repair.before | {
        "volume_shares": 4,
        "volume_shares_source": "tushare_stk_mins",
        "volume_shares_sha256": hashlib.sha256((tmp_path / "provider.json").read_bytes()).hexdigest(),
    }


def test_pin_mismatch_and_authorization_mismatch_stop_before_database(tmp_path, monkeypatch):
    plan = _plan(tmp_path)
    pin, repairs = operator.load_plan(plan)
    (tmp_path / "provider.json").write_text("{}")
    with pytest.raises(ValueError, match="pinned source"):
        operator.load_plan(plan)
    monkeypatch.setattr(operator, "connect", lambda *_: pytest.fail("database must not be contacted"))
    with pytest.raises(ValueError, match="authorized"):
        operator.apply_production(None, pin, repairs, SimpleNamespace(read_bytes=lambda: b"{}"), "0" * 64)
