"""Content-verified configuration cache contracts (native same-stem discovery)."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import hashlib
from pathlib import Path

from backend.services.advisory_model_first.economic_sector_configuration_cache_v1 import SectorConfigurationCache


def test_concurrent_reads_build_one_verified_configuration_and_revalidate_content():
    loads, checks = [], []
    value = SimpleNamespace(verify_unchanged=lambda: checks.append(1))
    cache = SectorConfigurationCache(loader=lambda path: loads.append(path) or value)
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert all(x is value for x in pool.map(cache, ["F:/verified.json"] * 16))
    assert len(loads) == 1 and len(checks) == 15


def test_changed_content_reloads_and_corruption_cannot_return_stale_configuration():
    good = SimpleNamespace(verify_unchanged=lambda: None)
    calls = []

    def load(path):
        calls.append(path)
        if len(calls) > 1:
            raise ValueError("pinned source is corrupt")
        return good

    cache = SectorConfigurationCache(loader=load)
    cache("F:/verified.json")
    good.verify_unchanged = lambda: (_ for _ in ()).throw(ValueError("changed"))
    with pytest.raises(ValueError, match="corrupt"):
        cache("F:/verified.json")
    with pytest.raises(ValueError, match="corrupt"):
        cache("F:/verified.json")
    assert len(calls) == 3


def test_configuration_rechecks_authority_file_bytes_even_with_same_size(monkeypatch):
    from backend.services.advisory_model_first import economic_sector_daily_service_v1 as m
    from backend.services.advisory_model_first.errors import AdvisoryModelFirstError
    body = [b"original"]
    monkeypatch.setattr(m, "_read_file", lambda path, maximum: body[0])
    bundle = SimpleNamespace(verify_unchanged=lambda: None, source_pins=())
    config = m.SectorDailyConfigurationV1(bundle, {}, {}, {}, {}, None, "LIVE_DB", None, "a" * 64, (),
        ((Path("F:/authority/classification.jsonl"), hashlib.sha256(body[0]).hexdigest(), len(body[0])),))
    config.verify_unchanged()
    body[0] = b"modified"
    with pytest.raises(AdvisoryModelFirstError, match="changed"):
        config.verify_unchanged()
