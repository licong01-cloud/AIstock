"""Automatic publication changes, immutable operation identities and truthful UNKNOWN."""
from datetime import date
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace as NS

import pandas as pd
import pytest

from backend.services.advisory_model_first import active_dataset_inputs_v1 as m
from backend.services.advisory_model_first.errors import AdvisoryModelFirstError
from backend.services.dataset_release.shared_sector_context import build_release_sw_l2_code_map_payload
from backend.services.strategy_package.runtime_variant import canonical_json_sha256 as sha


def publication(root, *, known_from=None):
    from backend.tests.data_service.test_frozen_dataset import make_monthly_dataset
    root.mkdir(exist_ok=True)
    profile_path = make_monthly_dataset(root)
    profile = json.loads(profile_path.read_bytes())
    component = root / "components/sector_context_candidate_v1"
    codes = [f"{801000 + i}.SI" for i in range(132) if i != 11]
    code_to_id = {code: i + 2 for i, code in enumerate(codes[:130])}
    code_to_id["801011.SI"] = 1
    mapping = build_release_sw_l2_code_map_payload(code_to_id=code_to_id,
        member_backed_codes=sorted(code_to_id), authority_id="published-test", authority_sha256="a" * 64)
    (component / "sector_code_map.json").write_text(json.dumps(mapping))
    history = dict(effective_intervals=[dict(canonical_symbol="000001.SZ", published_l2_code="801011.SI",
        taxonomy_version="SW2021", effective_from="2026-01-19", effective_to="2026-01-21",
        known_from=known_from, knowledge_time_quality="VERIFIED" if known_from else "FIRST_PUBLICATION_UNVERIFIED")])
    history_path = component / "industry_l2_history_authority.json"
    history_path.write_text(json.dumps(history))
    (component / "component_receipt.json").write_text(json.dumps(dict(industry_history=dict(
        path=history_path.name, sha256=hashlib.sha256(history_path.read_bytes()).hexdigest()))))
    manifest_path = root / "qe_dataset_manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    for path in component.iterdir():
        if path.is_file():
            relative = path.relative_to(root).as_posix()
            key = next((k for k, v in manifest["components"].items() if v["path"] == relative), relative.replace("/", "__"))
            manifest["components"][key] = dict(path=relative, sha256=hashlib.sha256(path.read_bytes()).hexdigest(), size=path.stat().st_size)
    manifest_path.write_text(json.dumps(manifest))
    profile["components"]["dataset_manifest_file_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    profile["components"]["dataset_manifest_sha256"] = sha(manifest)
    profile["components"]["sector_context_pins"]["code_map_sha256"] = hashlib.sha256((component / "sector_code_map.json").read_bytes()).hexdigest()
    profile["components"]["sector_context_pins"].update(receipt_file="component_receipt.json",
        receipt_sha256=hashlib.sha256((component / "component_receipt.json").read_bytes()).hexdigest())
    profile["node_bindings"] = {"wsl2-5080": {"candidate_root": "/published/" + root.name}}
    profile_path.write_text(json.dumps(profile))
    return profile_path


@pytest.fixture
def active(monkeypatch, tmp_path):
    pointer = tmp_path / "global.json"
    monkeypatch.setenv(m.PROFILE_ENV, str(pointer))
    monkeypatch.setattr(m, "_CACHED", None)

    def shared_loader():
        raw = json.loads(pointer.read_bytes())
        return NS(raw=raw, profile_path=pointer, profile_sha256=hashlib.sha256(pointer.read_bytes()).hexdigest(),
            generation=raw["generation"], release_id=raw["release_id"], cutoff=date.fromisoformat(raw["cutoff"]),
            controller_candidate_root=Path(raw["controller_paths"]["candidate_root"]))
    monkeypatch.setattr(m, "load_active_qe_profile", shared_loader)
    from backend.services.quantevolver import qe_active_dataset_profile as shared
    monkeypatch.setattr(shared, "load_active_qe_profile", shared_loader)
    return pointer


def test_publication_switch_is_automatic_and_operation_cannot_silently_rebind(active, tmp_path):
    first = publication(tmp_path / "first")
    second = publication(tmp_path / "second")
    active.write_bytes(first.read_bytes())
    original = m.load_active_dataset_inputs_v1()
    assert m.load_active_dataset_inputs_v1() is original
    active.write_bytes(second.read_bytes())
    with pytest.raises(AdvisoryModelFirstError, match="producer pin"):
        original.verify_unchanged()
    successor = m.load_active_dataset_inputs_v1()
    assert successor.identity != original.identity
    assert successor.profile.controller_candidate_root == tmp_path / "second"
    assert original.profile.controller_candidate_root == tmp_path / "first"


@pytest.mark.parametrize("clock,reason", [(None, "classification_knowledge_time_unverified"),
    ("2026-01-22", "classification_knowledge_time_unverified"), ("2026-01-19", None)])
def test_global_classification_never_invents_historical_knowledge(active, tmp_path, clock, reason):
    active.write_bytes(publication(tmp_path / "release", known_from=clock).read_bytes())
    released = m.load_active_dataset_inputs_v1()
    code, known, actual = released.classification("000001.SZ", date(2026, 1, 20))
    assert actual == reason
    assert (code, known) == ((None, None) if reason else ("801011.SI", date(2026, 1, 19)))
    assert released.classification("000001.SZ", date(2026, 1, 22)) == (None, None, "classification_authority_unavailable")


def test_same_publication_content_mutation_cannot_be_reloaded_as_success(active, tmp_path):
    active.write_bytes(publication(tmp_path / "release").read_bytes())
    released = m.load_active_dataset_inputs_v1()
    path = released.profile.controller_candidate_root / "components/sector_context_candidate_v1/sector_code_map.json"
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(AdvisoryModelFirstError, match="producer pin"):
        m.load_active_dataset_inputs_v1()


def test_no_global_publication_has_no_private_fallback(monkeypatch):
    monkeypatch.delenv(m.PROFILE_ENV, raising=False)
    with pytest.raises(AdvisoryModelFirstError, match="shared active dataset"):
        m.load_active_dataset_inputs_v1()


def test_minute_registration_uses_published_node_root_and_follows_next_release(active, tmp_path):
    first, second = publication(tmp_path / "first"), publication(tmp_path / "second")
    active.write_bytes(first.read_bytes())
    original = m.freeze_global_minute_source_v1()
    active.write_bytes(second.read_bytes())
    successor = m.freeze_global_minute_source_v1()
    assert original["provider_uri"] == "/published/first/components/minute_bin_candidate"
    assert successor["provider_uri"] == "/published/second/components/minute_bin_candidate"
    assert original["dataset_binding"] != successor["dataset_binding"]


def test_minute_provider_layout_is_owned_by_the_shared_node_resolver(active, tmp_path, monkeypatch):
    active.write_bytes(publication(tmp_path / "release").read_bytes())
    released = m.load_active_dataset_inputs_v1()
    monkeypatch.setattr(m, "resolve_active_dataset_node_binding", lambda **_: dict(
        profile_sha256=released.profile.profile_sha256, release_id=released.profile.release_id,
        qlib_minute_path="/published/new-layout/minute"))
    source = m.freeze_global_minute_source_v1()
    assert source["provider_uri"] == "/published/new-layout/minute"
    assert source["dataset_binding"]["minute_provider_uri"] == source["provider_uri"]


def test_published_classification_preserves_original_roster_and_unknown(active, tmp_path):
    from backend.services.advisory_model_first.economic_sector_classification_source_v1 import EconomicSectorClassificationSourceV1
    active.write_bytes(publication(tmp_path / "release").read_bytes())
    released = m.load_active_dataset_inputs_v1()
    source = EconomicSectorClassificationSourceV1(active_dataset=released, index_to_industry={"801011.SI": "110101"})
    candidates = pd.DataFrame([dict(decision_as_of_trade_date=pd.Timestamp("2026-01-20"),
        target_trade_date=pd.Timestamp("2026-01-21"), instrument="000001.SZ")])
    frame, receipt = source.load_day(candidates=candidates)
    assert frame.classification_l2_code.isna().all() and frame.classification_known_from.isna().all()
    assert receipt["unknown"] == [{"instrument": "000001.SZ", "reason_code": "classification_knowledge_time_unverified"}]
    assert receipt["source_dataset"]["profile_sha256"] == released.profile.profile_sha256
    assert receipt["native_capture"] is False


def test_M1_legacy_data_paths_are_unused_and_unchanged_config_follows_publication(active, tmp_path, monkeypatch):
    from backend.services.advisory_model_first import economic_sector_daily_service_v1 as daily
    from backend.services.advisory_model_first.economic_sector_configuration_cache_v1 import SectorConfigurationCache
    first, second = publication(tmp_path / "first"), publication(tmp_path / "second")
    active.write_bytes(first.read_bytes())
    assets = tmp_path / "model"
    assets.mkdir()

    def reference(path, role):
        return dict(artifact_uri=str(path), role=role, sha256=hashlib.sha256(path.read_bytes()).hexdigest(), size_bytes=path.stat().st_size)
    identity = assets / "identity.json"
    identity.write_text(json.dumps(dict(recipe=dict(roles={"lstm": "a", "fund": "b"}, terminal_weights={"a": .6, "b": .4}))))
    manifest = assets / "manifest.json"
    manifest.write_text(json.dumps(dict(files={"identity.json": reference(identity, "identity")})))
    rows = [dict(industry_code=str(110000+i), index_code=f"{801000+i}.SI", level="L2", src="SW2021") for i in range(134)]
    structural = assets / "structural.json"
    structural.write_text(json.dumps(dict(schema_version="advisory_sw2021_structural_crosswalk_v1", taxonomy_version="SW2021",
        stability_basis="SAME_SW2021_STANDARD_EXPLICIT_CODE_PAIRS", source_table="market.sw_index_classify",
        official_url="https://tushare.pro/document/2?doc_id=181", captured_at="2026-01-01", historical_capture_proven=False,
        rows=rows, official_pairs=rows)))
    feature_ref, structural_ref = reference(manifest, "features"), reference(structural, "sector_structural_crosswalk")
    bundle = NS(plan=NS(feature_manifest_ref=NS(artifact_uri=str(manifest), model_dump=lambda: feature_ref),
        crosswalk_ref=NS(model_dump=lambda: structural_ref)), source_pins=(), verify_unchanged=lambda: None)
    monkeypatch.setattr(daily, "load_sector_research_bundle_v1", lambda **_: bundle)
    config = dict.fromkeys(daily.CONFIG_KEYS, "/private/MUST_NOT_BE_READ")
    config.update(schema_version="economic_sector_daily_config_v1", model_family=daily.FAMILY)
    config_path = assets / "model-config.json"
    config_path.write_text(json.dumps(config))
    original_bytes = config_path.read_bytes()
    cache = SectorConfigurationCache(loader=daily.load_sector_daily_configuration_v1)
    original = cache(config_path)
    assert original.active_dataset.profile.controller_candidate_root == tmp_path / "first"
    assert original.price_context_mode == "CANONICAL_HISTORICAL" and original.pit_universe_key == "TEST_PIT"
    active.write_bytes(second.read_bytes())
    successor = cache(config_path)
    assert successor.active_dataset.profile.controller_candidate_root == tmp_path / "second"
    assert successor.source_identity != original.source_identity
    assert config_path.read_bytes() == original_bytes


def test_observation_window_preserves_the_registered_protocol_identity():
    from backend.services.advisory_model_first.lstm_observation_policy_v1 import RULE, observation_window
    assert sha(RULE) == "355d15e4eb6f7cb64563c01a105000a019b0e1fe0c63268978b3c1f5b01eb890"
    assert observation_window() == dict(first_decision_date=RULE["first_d"], last_decision_date=RULE["last_d"])
