"""Phase 2 frozen selection controls and daily execution admission."""
from datetime import date

import pytest

from backend.services.selection_center.runtime_profile import (
    SelectionControlsInput,
    parse_selection_runtime_profile,
)
from backend.services.trading_core.errors import HMMRuntimeUnavailableError, RuntimeConfigInvalidError

DAY = date(2025, 12, 2)
ENTRY = {
    "symbol": "000001.SZ",
    "effective_from": "2025-12-01",
    "effective_to": "2025-12-03",
    "reason": "manual risk review",
}


def test_manual_buy_blacklist_is_dated_canonical_and_hash_stable():
    profile = parse_selection_runtime_profile({"runtime_profile": {
        "manual_buy_blacklist": [{**ENTRY, "symbol": "000001.sz"}, ENTRY],
        "st_force_exit": False,
    }})
    assert profile.model_dump(mode="json")["manual_buy_blacklist"] == [ENTRY]
    assert profile.manual_buy_blocks(DAY) == {"000001.SZ": ENTRY}
    assert not profile.manual_buy_blocks(date(2025, 11, 30))
    assert not profile.manual_buy_blocks(date(2025, 12, 3))
    old = parse_selection_runtime_profile({})
    assert "manual_buy_blacklist" not in old.model_dump(mode="json")
    assert "st_force_exit" not in old.model_dump(mode="json")


@pytest.mark.parametrize("symbol", ["000001", "000001.SH", "000001.*", "SH600001"])
def test_manual_buy_blacklist_rejects_noncanonical_security_id(symbol):
    with pytest.raises(RuntimeConfigInvalidError):
        parse_selection_runtime_profile({"runtime_profile": {
            "manual_buy_blacklist": [{**ENTRY, "symbol": symbol}],
        }})


def test_manual_buy_blacklist_rejects_overlapping_conflicting_reason():
    with pytest.raises(RuntimeConfigInvalidError):
        parse_selection_runtime_profile({"runtime_profile": {
            "manual_buy_blacklist": [ENTRY, {**ENTRY, "reason": "conflicting"}],
        }})


def test_st_force_exit_is_independent_of_supplemental_block_buy():
    controls = SelectionControlsInput(industry_blacklist=[], st_block_buy=False, st_force_exit=True)
    risk = controls.selection_risk()
    assert risk["enabled"] is True
    assert risk["hard_actions"] == ["force_exit"]
    disabled = SelectionControlsInput(industry_blacklist=[], st_block_buy=True, st_force_exit=False)
    assert disabled.selection_risk()["hard_actions"] == ["block_buy"]


def test_manual_buy_cap_preserves_natural_sell_and_existing_quantity():
    from types import SimpleNamespace
    from backend.services.selection_center.models import TargetPosition
    from backend.services.simulation_runtime.localsim_position_controls import cap_manual_buy_targets

    profile = parse_selection_runtime_profile({"runtime_profile": {
        "manual_buy_blacklist": [ENTRY, {**ENTRY, "symbol": "000002.SZ"}, {**ENTRY, "symbol": "000003.SZ"}],
    }})
    targets = [
        TargetPosition(symbol=symbol, target_quantity=quantity, reference_price=10, rank=rank, score=1, reason="strategy")
        for rank, (symbol, quantity) in enumerate(
            [("000001.SZ", 200), ("000002.SZ", 100), ("000003.SZ", 100)], start=1,
        )
    ]
    positions = {
        "000001.SZ": SimpleNamespace(quantity=100),
        "000002.SZ": SimpleNamespace(quantity=200),
    }
    effective, receipts = cap_manual_buy_targets(targets, positions, profile.manual_buy_blocks(DAY))
    assert {row.symbol: row.target_quantity for row in effective} == {
        "000001.SZ": 100, "000002.SZ": 100, "000003.SZ": 0,
    }
    assert {receipt["symbol"] for receipt in receipts} == {"000001.SZ", "000003.SZ"}
    assert effective[1].reason == "strategy"
    assert targets[0].target_quantity == 200


def test_frozen_hmm_pit_checks_distinct_clocks_and_missing_day():
    from backend.services.selection_center.hmm_overlay_contract import validate_frozen_hmm_pit
    from backend.services.trading_core.errors import HMMRuntimeUnavailableError

    fields = {
        "effective_trade_date": "2025-12-02",
        "as_of_trade_date": "2025-12-01",
        "training_information_cutoff": "2025-11-30",
        "available_at": "2025-12-01T18:00:00+08:00",
        "parameter_available_at": "2025-12-01T18:00:00+08:00",
        "coefficient_trade_date": "2025-12-02",
    }
    payload = {
        "daily_coefficients": {"2025-12-02": {"801125.SI": 1.1}},
        "input_data_max_dates_by_date": {"2025-12-02": {
            "sector_data": "2025-12-01", "index_daily": "2025-12-01",
            "sw_daily": "2025-12-01", "sw_index_member_effective_as_of": "2025-12-01",
        }},
    }
    kwargs = {"cutoff": date(2025, 12, 1), "decision_date": DAY, "target_date": DAY}
    assert validate_frozen_hmm_pit(payload, fields, **kwargs)["coefficient_trade_date"] == "2025-12-02"
    for updates in (
        {"training_information_cutoff": "2026-05-19"},
        {"available_at": "2025-12-03T00:00:00+08:00"},
        {"parameter_available_at": None},
        {"as_of_trade_date": "2025-12-02"},
        {"effective_trade_date": "2025-12-03"},
        {"coefficient_trade_date": "2025-12-01"},
    ):
        with pytest.raises(HMMRuntimeUnavailableError) as caught:
            validate_frozen_hmm_pit(payload, {**fields, **updates}, **kwargs)
        assert caught.value.context["reason_code"] == "HMM_FROZEN_PIT_UNAVAILABLE"


def test_frozen_hmm_consumes_exact_registered_coefficients_and_keeps_raw_scores(tmp_path):
    import hashlib
    import json
    from backend.services.selection_center.hmm_runtime import FrozenSectorHMMRuntime, _read_coefficient_artifact
    from backend.services.selection_center.models import SelectionCandidate
    from backend.services.selection_center.runtime_profile import FrozenHMMVersionRef, RuntimeHMMProfile
    from backend.services.trading_core.errors import HMMRuntimeUnavailableError

    model = tmp_path / "model.json"
    model.write_bytes(b'{"frozen_test_model":true}')
    model_hash = hashlib.sha256(model.read_bytes()).hexdigest()
    payload = {
        "model_sha256": model_hash, "preset_key": "preset_A",
        "daily_coefficients": {"2025-12-02": {"801125.SI": 0.5, "801181.SI": 2.0}},
        "stock_sector_map_by_date": {"2025-12-02": {"000001.SZ": "801125.SI", "000002.SZ": "801181.SI"}},
        "input_data_max_dates_by_date": {"2025-12-02": {
            "sector_data": "2025-12-01", "index_daily": "2025-12-01",
            "sw_daily": "2025-12-01", "sw_index_member_effective_as_of": "2025-12-02",
        }},
    }
    path = tmp_path / "coefficients.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    artifact = _read_coefficient_artifact(path, package_id="package")
    version = FrozenHMMVersionRef(
        source="DATASET_FILES", snapshot_id="snapshot-1", asset_id="hmm-preset-A",
        model_sha256=model_hash, coefficient_sha256=artifact.sha256,
        effective_from="2025-12-02", effective_to="2025-12-02",
    )
    snapshot = {"snapshot_id": "snapshot-1", "status": "ready", "config_id": "config-1",
                "model_path": str(model), "trained_at": "2025-12-01T17:00:00+08:00"}
    timing = {"coefficient_trade_date": "2025-12-02", "as_of_trade_date": "2025-12-01",
              "effective_trade_date": "2025-12-02", "training_information_cutoff": "2025-11-28",
              "available_at": "2025-12-01T18:00:00+08:00", "parameter_available_at": "2025-12-01T18:00:00+08:00",
              "membership_observed_date": "2025-12-01"}
    runtime = FrozenSectorHMMRuntime(artifact=artifact, snapshot=snapshot,
                                     registration={}, version=version, timing=timing)
    rows = [SelectionCandidate(symbol="000001.SZ", rank=1, score=2),
            SelectionCandidate(symbol="000002.SZ", rank=2, score=1)]
    kwargs = dict(profile=RuntimeHMMProfile(enabled=True, model_snapshot_id="snapshot-1", signal_preset="preset_A"),
                  cutoff=date(2025, 12, 1), decision_date=DAY, target_date=DAY,
                  package_id="package", manifest_sha256="a" * 64)
    adjusted = runtime.adjust_frozen_candidates(candidates=rows, **kwargs)
    assert [(row.symbol, row.rank, row.score) for row in adjusted.candidates] == [
        ("000002.SZ", 1, 2.0), ("000001.SZ", 2, 1.0),
    ]
    assert [(row.rank, row.score) for row in rows] == [(1, 2), (2, 1)]
    assert adjusted.hmm_metadata["as_of_trade_date"] == "2025-12-01"
    assert adjusted.hmm_metadata["coefficient_trade_date"] == "2025-12-02"
    assert adjusted.receipt.semantic_payload["frozen_pit_admission"]["coefficient_sha256"] == artifact.sha256
    empty = runtime.adjust_frozen_candidates(candidates=[], **kwargs)
    assert empty.hmm_metadata["frozen_pit_admission"]["status"] == "ADMITTED"
    invalid = FrozenSectorHMMRuntime(artifact=artifact, snapshot=snapshot, registration={}, version=version,
                                     timing={**timing, "training_information_cutoff": "2026-05-19"})
    with pytest.raises(HMMRuntimeUnavailableError):
        invalid.adjust_frozen_candidates(candidates=[], **kwargs)


def test_st_force_exit_requires_explicit_known_event_and_keeps_partial_quantity():
    from types import SimpleNamespace
    from backend.tests.selection_center.test_risk_policy import _advisory_risk_profile
    from backend.services.selection_center.risk_policy import (
        RiskDecision, StockRiskPolicyService, confirmed_st_exit_decisions,
    )
    from backend.services.simulation_runtime.decision import RebalanceIntentService
    from backend.services.simulation_runtime.localsim_position_controls import st_exit_execution_receipt
    from backend.services.trading_core.errors import DataUnavailableError
    from backend.services.trading_core.models import OrderSide, PositionLot

    cutoff, target_day = date(2026, 11, 20), date(2026, 11, 23)
    symbols = ["000001.SZ", "000002.SZ"]
    profile = _advisory_risk_profile()
    eligible = SimpleNamespace(evaluate=lambda **_: {
        symbols[0]: RiskDecision(symbol=symbols[0], reason_codes=["st_pit_not_eligible"]),
        symbols[1]: RiskDecision(symbol=symbols[1]),
    })
    known = (symbols[0], "st_negative", target_day, "market.stock_st_events", cutoff, None, False, {})
    late = (symbols[1], "st_negative", target_day, "market.stock_st_events", target_day, None, False, {})
    decisions = confirmed_st_exit_decisions(
        symbols=symbols, cutoff_date=cutoff, trade_date=target_day, profile=profile,
        event_loader=lambda: [known, late], eligibility_provider=eligible,
    )
    assert set(decisions) == {symbols[0]}
    with pytest.raises(DataUnavailableError, match="explicit event"):
        confirmed_st_exit_decisions(
            symbols=symbols, cutoff_date=cutoff, trade_date=target_day, profile=profile,
            event_loader=lambda: [late], eligibility_provider=eligible,
        )
    holdings = {symbols[0]: PositionLot(portfolio_id="portfolio", symbol=symbols[0], quantity=300,
                                       available_quantity=100, avg_cost=10, trade_date=target_day)}
    forced = StockRiskPolicyService().forced_exit_targets(
        decisions=decisions, current_positions=holdings, trade_date=target_day,
        package_id="package", manifest_sha256="a" * 64, existing_target_symbols=set(),
    )
    assert forced[0].target_quantity == 0
    plan = RebalanceIntentService().build_order_intents(
        package_id="package", portfolio_id="portfolio", strategy_id="strategy",
        trade_date=target_day, current_positions=holdings, target_positions=forced,
        current_prices={symbols[0]: 10},
    )
    assert plan.order_intents[0].side is OrderSide.SELL
    assert plan.order_intents[0].quantity == 100
    assert plan.trading_rule_decisions[0].reason_code == "TPLUS1_AVAILABLE_PARTIAL"
    result = st_exit_execution_receipt(
        {"st_force_exit_targets": [{"symbol": symbols[0], "current_quantity": 300, "intent_quantity": 100}]},
        [SimpleNamespace(symbol=symbols[0], side=OrderSide.SELL, filled_quantity=60, order_id="order",
                         status=SimpleNamespace(value="PARTIAL_FILLED"))],
        economic_receipt_id="durable-receipt", terminal=True,
    )
    assert result["targets"][0]["filled_quantity"] == 60
    assert result["targets"][0]["remaining_exit_quantity"] == 240
    assert result["targets"][0]["execution_status"] == "UNFILLED_REMAINDER"


def test_st_exit_consumes_canonical_snapshot_and_terminal_rows_without_lookahead():
    from backend.tests.selection_center.test_risk_policy import _advisory_risk_profile
    from backend.services.selection_center.risk_policy import confirmed_st_exit_decisions
    from backend.services.trading_core.errors import DataUnavailableError

    cutoff, target_day = date(2026, 11, 20), date(2026, 11, 23)
    earlier = date(2026, 11, 19)
    symbols = [f"00000{i}.SZ" for i in range(1, 8)]
    # Match the actual EventRow producer: stock_st snapshots and stock_basic
    # terminal events have an effective date but no announcement date.
    rows = [
        (symbols[0], "st_negative", cutoff, "market.stock_st", None, cutoff, False, {}),
        (symbols[1], "st_negative", target_day, "market.stock_st", None, target_day, False, {}),
        (symbols[2], "st_negative", earlier, "market.stock_st", None, earlier, False, {}),
        (symbols[2], "st_restore", cutoff, "market.stock_st", None, cutoff, False, {}),
        (symbols[3], "delisted", cutoff, "market.stock_basic", None, cutoff, True, {"list_status": "D"}),
        (symbols[4], "paused_listing", cutoff, "market.stock_basic", None, cutoff, True, {"list_status": "P"}),
        (symbols[5], "st_negative", earlier, "market.stock_st_initial", None, earlier, False, {}),
        (symbols[5], "delisting_confirmed", target_day, "market.stock_st_events", cutoff, None, True, {}),
        (symbols[6], "st_negative", target_day, "market.stock_st_events", cutoff, None, False, {}),
    ]

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def cursor(self):
            return self

        def execute(self, query, params):
            if "stock_universe_pit_spans" in query:
                self.rows = [(symbol, earlier, cutoff, "ipo_252td", "generation_end", params[-1], {})
                             for symbol in (symbols[1], symbols[2], symbols[6])]
                return
            assert "source_effective_date" in query and "source_pub_date" in query
            if "action_date>%s" in query:
                self.rows = [row for row in rows if row[0] in params[2] and cutoff < row[2] <= target_day]
            else:
                assert all(kind in query for kind in ("delisted", "paused_listing", "delist_event", "delisting_confirmed"))
                self.rows = [row for row in rows if row[0] in params[2] and row[2] <= target_day]

        def fetchall(self):
            return self.rows

    kwargs = dict(symbols=symbols, cutoff_date=cutoff, trade_date=target_day,
                  profile=_advisory_risk_profile(), conn_factory=Cursor)
    decisions = confirmed_st_exit_decisions(**kwargs)
    assert set(decisions) == {symbols[0], symbols[6]}
    assert decisions[symbols[0]].source_events[0]["known_date"] == cutoff.isoformat()
    assert decisions[symbols[0]].source_events[0]["source"] == "market.stock_st"

    # An ineligible security with no visible reason must still fail closed.
    with pytest.raises(DataUnavailableError, match="explicit event"):
        confirmed_st_exit_decisions(**{**kwargs, "symbols": ["000008.SZ"]})
    rows.append((symbols[0], "st_restore", target_day, "market.stock_st", None, None, False, {}))
    with pytest.raises(DataUnavailableError, match="event evidence is unavailable"):
        confirmed_st_exit_decisions(**kwargs)


def test_manual_controls_roundtrip_frozen_localsim_profile(monkeypatch):
    from backend.services.simulation_data.daily_context_provider import DbEquityInstrumentMetadataProvider
    from backend.services.simulation_runtime.localsim_native_context import selection_config_from_localsim_profile
    from backend.tests.simulation_runtime.test_selection_controls_phase1 import _request, ORDINARY, MANIFEST, PackageReader, PackageService
    from backend.services.simulation_runtime.localsim_product_authority import LocalSimProductAuthority
    from types import SimpleNamespace

    monkeypatch.setattr(DbEquityInstrumentMetadataProvider, "get_equity_metadata", lambda self, symbol, day:
                        SimpleNamespace(symbol=symbol, exchange="SZSE", product_type="EQUITY"))
    authority = LocalSimProductAuthority(
        profile_repository=SimpleNamespace(), package_repository=PackageReader(), package_service=PackageService(),
    )
    old = _request().materialize(runtime_variant_materialized_config=None)
    original = old.model_dump_json()
    version, _ = authority.validate_and_materialize_config(
        package_id=ORDINARY, manifest_sha256=MANIFEST,
        config=_request(controls={"industry_blacklist": [], "st_block_buy": False,
                                  "st_force_exit": True, "manual_buy_blacklist": [ENTRY]}),
    )
    assert old.model_dump_json() == original
    assert version.model_dump(mode="json")["manual_buy_blacklist"] == [ENTRY]
    runtime = parse_selection_runtime_profile(selection_config_from_localsim_profile(version))
    assert runtime.manual_buy_blocks(DAY) == {"000001.SZ": ENTRY}
    assert runtime.st_force_exit is True and runtime.risk_policy.hard_actions == ["force_exit"]
    assert version.risk_policy["max_position_weight"] == 0.17


def test_shared_historical_kernel_accepts_separate_coefficient_and_observation_dates():
    """A04 integration regression: the public kernel must understand the Phase 2 receipt."""
    from types import SimpleNamespace
    from backend.services.advisory_historical_range.selection_signal_kernel import (
        SelectionSignalDayV1, _prepared_clock_evidence,
    )

    prepared = SimpleNamespace(
        raw=SimpleNamespace(artifact=SimpleNamespace(scores_json=[])),
        prepared_signal=SimpleNamespace(
            alpha_raw_candidates=[object()],
            hmm_metadata={
                "as_of_trade_date": "2025-12-01", "effective_trade_date": "2025-12-02",
                "coefficient_trade_date": "2025-12-02", "training_information_cutoff": "2025-11-28",
                "snapshot_trained_at": "2025-12-01T17:00:00+08:00",
                "available_at": "2025-12-01T18:00:00+08:00",
                "input_data_max_dates": {"sector_data": "2025-12-01", "index_daily": "2025-12-01",
                                         "sw_daily": "2025-12-01", "sw_index_member_effective_as_of": "2025-12-02"},
                "frozen_pit_admission": {
                    "status": "ADMITTED", "cutoff": "2025-12-01", "decision_date": "2025-12-02",
                    "target_date": "2025-12-02", "as_of_trade_date": "2025-12-01",
                    "effective_trade_date": "2025-12-02", "coefficient_trade_date": "2025-12-02",
                    "membership_observed_date": "2025-12-01", "training_information_cutoff": "2025-11-28",
                    "available_at": "2025-12-01T18:00:00+08:00", "parameter_available_at": "2025-12-01T18:00:00+08:00",
                },
            },
        ),
    )
    prepared.prepared_signal.hmm_metadata["frozen_pit_admission"]["input_data_max_dates"] = dict(
        prepared.prepared_signal.hmm_metadata["input_data_max_dates"]
    )
    evidence = _prepared_clock_evidence(prepared, SelectionSignalDayV1(DAY, date(2025, 12, 1), DAY), hmm_enabled=True)
    assert evidence["hmm"]["as_of_trade_date"] == "2025-12-01"
    assert evidence["hmm"]["coefficient_trade_date"] == "2025-12-02"
    prepared.prepared_signal.alpha_raw_candidates = []
    assert _prepared_clock_evidence(prepared, SelectionSignalDayV1(DAY, date(2025, 12, 1), DAY),
                                    hmm_enabled=True)["hmm"]["status"] == "NOT_APPLICABLE"
    prepared.prepared_signal.hmm_metadata["frozen_pit_admission"]["membership_observed_date"] = "2025-12-02"
    with pytest.raises(HMMRuntimeUnavailableError):
        _prepared_clock_evidence(prepared, SelectionSignalDayV1(DAY, date(2025, 12, 1), DAY), hmm_enabled=True)


def test_manual_buy_replacement_uses_native_strategy_budget_and_preserves_held_rank():
    from backend.services.strategy_package.runtime import TargetPositionEngine
    from backend.services.selection_center.models import SignalSnapshot, SelectionCandidate
    from backend.tests.strategy_package.test_score_weighted_capacity_contract import _paper_manifest
    from backend.services.trading_core.models import PositionLot

    manifest = _paper_manifest(strategy_id="score_weighted_topk_v2", custom_params={"topk": 1,
        "max_weight": 1.0, "max_position_ratio": 1.0, "max_single_order_value": 100000.0})
    rows = [SelectionCandidate(symbol="000001.SZ", rank=1, score=2, reference_price=10,
                               component_scores={"manual_buy_selection_limit": 1}),
            SelectionCandidate(symbol="000002.SZ", rank=2, score=1, reference_price=10,
                               component_scores={"manual_buy_selection_limit": 1})]
    snapshot = SignalSnapshot(package_id=manifest.package_id, manifest_sha256=manifest.manifest_sha256,
                              trade_date=DAY, data_source="DB_HISTORICAL", candidates=rows,
                              runtime_config={"runtime_profile": {"manual_buy_blacklist": [ENTRY]}})
    engine = TargetPositionEngine()
    targets = engine.build_targets(snapshot=snapshot, total_equity=100000, top_k=1, manifest=manifest)
    assert [target.symbol for target in targets] == ["000002.SZ"]
    assert targets[0].metadata["manual_buy_replacement"]["blocked_symbol"] == "000001.SZ"
    holding = PositionLot(portfolio_id="portfolio", symbol="000001.SZ", quantity=100, available_quantity=100,
                          avg_cost=10, trade_date=date(2025, 12, 1))
    retained = engine.build_targets(snapshot=snapshot, total_equity=100000, top_k=1, manifest=manifest,
                                    current_positions={holding.symbol: holding}, current_prices={holding.symbol: 10})
    assert [(target.symbol, target.target_quantity) for target in retained] == [(holding.symbol, 100)]
    assert engine.build_targets(snapshot=snapshot.model_copy(update={"candidates": rows[:1]}), total_equity=100000,
                                top_k=1, manifest=manifest) == []


def test_frozen_hmm_routes_file_and_database_versions_with_exact_assets(tmp_path):
    import hashlib
    import json
    from backend.data_service.frozen_dataset import freeze_dataset_binding
    from backend.services.dataset_release.monthly_hmm_derive import SHARED_HMM_COEFFICIENT_SCHEMA
    from backend.services.advisory_historical_range.selection_signal_kernel import SelectionSignalDayV1
    from backend.services.selection_center.models import SelectionCandidate
    from backend.services.selection_center.runtime_profile import FrozenHMMVersionRef, RuntimeHMMProfile
    from backend.services.simulation_data.frozen_file_adapters import pin_frozen_hmm_versions
    from backend.services.simulation_runtime.localsim_file_inputs import localsim_file_inputs
    from backend.services.simulation_runtime.localsim_selection_inference import LOCALSIM_INFERENCE_SCOPE, LocalSimInferenceScope
    from backend.services.simulation_runtime.localsim_selection_signal import (
        HMM_DATABASE_PINS_KEY, LocalSimReadOnlyHmmRuntime, pin_database_hmm_version,
    )
    from backend.services.simulation_runtime.models import canonical_json_sha256
    from backend.tests.data_service.test_frozen_dataset import make_dataset, DAYS

    def sha(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    root = tmp_path / "dataset"
    profile_path = make_dataset(root)
    profile_json = json.loads(profile_path.read_bytes())
    manifest_sha = sha(root / "qe_dataset_manifest.json")
    profile_json["components"]["dataset_manifest_sha256"] = manifest_sha
    derived = root / "derived"
    derived.mkdir()
    snapshots, windows, versions = {}, [], []
    for source, day, cutoff in (("DATASET_FILES", DAYS[1], DAYS[0]), ("DB_HISTORICAL", DAYS[2], DAYS[1])):
        snapshot_id = f"snapshot-{source}"
        directory = derived if source == "DATASET_FILES" else tmp_path
        model = directory / f"{snapshot_id}-model.json"
        model.write_text("{}", encoding="utf-8")
        trained_at = f"{cutoff}T16:00:00+08:00"
        available_at = f"{cutoff}T18:00:00+08:00"
        snapshots[snapshot_id] = {"snapshot_id": snapshot_id, "config_id": "config", "status": "ready",
                                  "model_path": str(model), "trained_at": trained_at,
                                  "training_information_cutoff": str(cutoff), "available_at": available_at}
        timing = {"coefficient_trade_date": str(day), "effective_trade_date": str(day),
                  "as_of_trade_date": str(cutoff), "membership_observed_date": str(cutoff),
                  "parameter_available_at": available_at}
        payload = {"schema_version": SHARED_HMM_COEFFICIENT_SCHEMA, "model_sha256": sha(model),
                   "snapshot_id": snapshot_id, "preset_key": "preset_A",
                   "dataset_manifest_sha256": manifest_sha,
                   "source_mode": "qe_frozen_file" if source == "DATASET_FILES" else "database_daily",
                   "daily_coefficients": {str(day): {"801125.SI": 2.0}},
                   "stock_sector_map_by_date": {str(day): {"000001.SZ": "801125.SI"}},
                   "pit_day_evidence_by_date": {str(day): timing},
                   "input_data_max_dates_by_date": {str(day): {"sector_data": str(cutoff), "index_daily": str(cutoff),
                       "sw_daily": str(cutoff), "sw_index_member_effective_as_of": str(day)}}}
        asset_path = directory / f"{snapshot_id}-coefficients.json"
        asset_path.write_text(json.dumps(payload), encoding="utf-8")
        version = FrozenHMMVersionRef(source=source, snapshot_id=snapshot_id, asset_id=asset_path.name,
                                      model_sha256=sha(model), coefficient_sha256=sha(asset_path),
                                      effective_from=str(day), effective_to=str(day))
        versions.append(version)
        if source == "DATASET_FILES":
            registry = {"schema_version": "aistock_dataset_derived_asset_registry_v1",
                        "source_dataset_manifest_sha256": manifest_sha,
                        "assets": [{"asset_id": version.asset_id, "schema_version": SHARED_HMM_COEFFICIENT_SCHEMA,
                                    "path": asset_path.name, "sha256": sha(asset_path), "size": asset_path.stat().st_size}]}
            registry_path = derived / "derived_asset_registry.json"
            registry_path.write_text(json.dumps(registry), encoding="utf-8")
            profile_json["components"]["derived_asset_registry_sha256"] = sha(registry_path)
        else:
            windows.append({"coefficient_filename": asset_path.name, "snapshot_id": snapshot_id,
                            "coefficient_sha256": sha(asset_path), "preset": "preset_A"})
    profile_path.write_text(json.dumps(profile_json), encoding="utf-8")
    binding = pin_frozen_hmm_versions(freeze_dataset_binding(profile_path), versions=versions[:1], snapshot_lookup=snapshots.get)

    class ReadOnlyProvider:
        def get_snapshot(self, snapshot_id):
            return snapshots[snapshot_id]

        def get_config(self, _config_id):
            return {"config_json": {"coefficient_windows": windows}}

    runtime = LocalSimReadOnlyHmmRuntime(ReadOnlyProvider())
    database_pin = pin_database_hmm_version(ReadOnlyProvider(), versions[1], "preset_A")
    pinned_plan = {HMM_DATABASE_PINS_KEY: {canonical_json_sha256(versions[1].model_dump(mode="json")): database_pin}}
    snapshots[versions[1].snapshot_id]["available_at"] = "2027-01-01T00:00:00+08:00"
    profile = RuntimeHMMProfile(enabled=True, signal_preset="preset_A", frozen_versions=versions)
    rows = [SelectionCandidate(symbol="000001.SZ", rank=1, score=3)]

    def consume(day, cutoff):
        scope = LocalSimInferenceScope("scope", tmp_path, SelectionSignalDayV1(day, cutoff, day), {}, source_plan=pinned_plan)
        token = LOCALSIM_INFERENCE_SCOPE.set(scope)
        try:
            return runtime.adjust_candidates_with_receipt(candidates=rows, trade_date=day, profile=profile,
                                                           package_id="package", manifest_sha256="a" * 64)
        finally:
            LOCALSIM_INFERENCE_SCOPE.reset(token)

    with localsim_file_inputs(binding, run_id="file"):
        file_result = consume(DAYS[1], DAYS[0])
        assert file_result.hmm_metadata["frozen_pit_admission"]["source"] == "DATASET_FILES"
        with pytest.raises(HMMRuntimeUnavailableError, match="no unique registered version"):
            consume(DAYS[0], DAYS[0].replace(day=18))
    database_result = consume(DAYS[2], DAYS[1])
    assert database_result.hmm_metadata["frozen_pit_admission"]["source"] == "DB_HISTORICAL"
    assert database_result.candidates[0].score == file_result.candidates[0].score == 6
    assert rows[0].score == 3


def test_st_exit_readback_rebuilds_actual_partial_fill_from_economic_generation():
    from backend.services.simulation_execution.localsim.models import LocalSimEconomicReceiptV1, LocalSimProjectionOutboxV1
    from backend.services.simulation_execution.localsim.persistence import local_sim_hashed_fact_map
    from backend.services.simulation_runtime.localsim_position_controls import read_committed_st_exit_execution
    from backend.services.trading_core.errors import DataUnavailableError
    from backend.services.trading_core.models import Order, OrderSide, OrderStatus, OrderType

    order = Order(order_id="order", intent_id="intent", portfolio_id="account", package_id="package",
                  symbol="000001.SZ", side=OrderSide.SELL, quantity=100, order_type=OrderType.MARKET,
                  status=OrderStatus.PARTIALLY_FILLED, filled_quantity=60, avg_fill_price=10)
    receipt = LocalSimEconomicReceiptV1(run_id="run", binding_id="binding", trade_date=DAY, plan_id="plan",
        generation=1, economic_facts={"order_hashes": local_sim_hashed_fact_map((order,), identity_field="order_id", fact_type="order")})
    outbox = LocalSimProjectionOutboxV1(receipt_id=receipt.receipt_id, run_id="run", plan_id="plan", generation=1,
        economic_hash=receipt.economic_hash, projection_payload={"local_sim_persistence": {"terminal": True}})
    # The optional display field may be absent after a projection/process interruption.
    payload = {"position_controls": {"st_force_exit_targets": [{"symbol": order.symbol, "current_quantity": 300,
                "intent_quantity": 100, "unemitted_quantity": 200}]},
               "local_sim_economic_receipts_v1": {receipt.receipt_id: receipt.model_dump(mode="json")},
               "local_sim_projection_outbox_v1": outbox.model_dump(mode="json")}
    view = read_committed_st_exit_execution(payload, [order])
    assert view["economic_receipt_id"] == receipt.receipt_id
    assert view["targets"][0]["filled_quantity"] == 60
    assert view["targets"][0]["remaining_exit_quantity"] == 240
    assert view["targets"][0]["execution_status"] == "UNFILLED_REMAINDER"
    with pytest.raises(DataUnavailableError, match="committed generation"):
        read_committed_st_exit_execution(payload, [order.model_copy(update={"filled_quantity": 100})])
