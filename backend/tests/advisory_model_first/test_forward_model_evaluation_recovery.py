"""Historical gaps use real Selection inputs, never synthetic forward observations."""

from copy import deepcopy
from dataclasses import replace
from datetime import UTC, date, datetime, time, timedelta
from types import SimpleNamespace

import pandas as pd
import psycopg2
import pytest

from backend.services.advisory_forward.evaluation import REASON_MARKET_UNAVAILABLE, REASON_SEQUENCE_INCOMPLETE
from backend.services.advisory_forward.errors import REASON_MODEL_EVALUATION_IDENTITY_CONFLICT
from backend.services.advisory_forward.input_readiness import _package_binding
from backend.services.advisory_forward.service import AdvisoryForwardService
from backend.services.canonical_equity_pit import (
    CANONICAL_PIT_AUTHORITY_ID,
    CANONICAL_PIT_RULE_VERSION,
    CANONICAL_PIT_UNIVERSE_KEY,
    PitAuthorityStatus,
    PitConsumerBinding,
    canonical_rule_parameters_digest,
)
from backend.services.canonical_pit_inference_boundary import resolve_inference_pit_identity
from backend.services.data_integrity.advisory_scope import scope_identity
from backend.services.data_integrity.contracts import digest as input_digest
from backend.services.data_integrity.inputs import verify_capture
from backend.services.selection_center.canonical_pit_runtime import (
    CANONICAL_PIT_RUNTIME_LEASE_KEY,
    SelectionPitRuntimeLease,
    migrate_runtime_config_to_canonical_pointer,
)
from backend.services.selection_center.models import SelectionCandidate, SelectionRun
from backend.services.selection_center.risk_policy import StPitRiskDecisionProvider, StockRiskPolicyService
from backend.services.selection_center.runtime_profile import (
    attach_activation_runtime_profile_binding,
    attach_default_runtime_profile_binding,
    normalize_selection_runtime_config,
    parse_selection_runtime_profile,
    runtime_profile_config_sha256,
    validate_runtime_profile_binding,
)
from backend.services.selection_center.tradability import TradabilityFilter
from backend.services.simulation_signal.strategy_package_selection import StrategyPackageSelectionService
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
from backend.services.strategy_package.selection_artifact import (
    SelectionScoreArtifact,
    StrategyPackageSelectionArtifactRepository,
    StrategyPackageSelectionArtifactService,
    build_selection_artifact_v2_provenance,
    selection_artifact_runtime_hash_v2,
)
from backend.tests.advisory_model_first.test_forward_model_evaluation import (
    POLICY,
    PROGRAM_ID,
    _EvaluationRepository,
    _market,
    _observations,
    _selection_runs,
)


GAPS = (date(2026, 9, 1), date(2026, 9, 7))
PACKAGE = "pkg_archived"
MANIFEST = "a" * 64
IDENTITY = dict(
    program_id=PROGRAM_ID,
    program_version=1,
    binding_version_id="binding_1",
    package_id=PACKAGE,
    manifest_sha256=MANIFEST,
)


def _live_pit(decision):
    binding = PitConsumerBinding(
        authority_id=CANONICAL_PIT_AUTHORITY_ID, authority_status=PitAuthorityStatus.ACTIVE_CANONICAL,
        universe_key=CANONICAL_PIT_UNIVERSE_KEY, rule_version=CANONICAL_PIT_RULE_VERSION,
        rule_parameters_digest=canonical_rule_parameters_digest(), activation_generation=1,
        activation_envelope_digest="a" * 64, expected_source_commit="b" * 40, state_source_digest="c" * 64,
        coverage_start=date(2026, 8, 1), coverage_end=decision,
    )
    return resolve_inference_pit_identity(None, version_tag="live", live_binding=binding)


def _daily_binding(decision, members=None):
    day = str(decision)
    pit = {"universe_key": "canonical", "rule_version": "v2"}
    if members:
        pit = SelectionPitRuntimeLease.from_binding(_live_pit(decision).binding).as_dict()
        del pit["schema_version"]
    return _package_binding(dict(
        state="READY", consumer_ready=True, prediction_ready=True, blockers=[], consumer="ADVISORY",
        binding_id=PACKAGE, manifest_sha256=MANIFEST, data_date=day, fact_date=day,
        dependencies=dict(datasets=["kline_daily_raw"], window_trading_days=1),
        partition_refs=[dict(dataset="kline_daily_raw", fact_date=day, data_revision=1, validation_id="v1")],
        global_pit=pit, **({"input_scope": scope_identity(members, decision)} if members else {}),
    ), PACKAGE, decision)


def _capture(decision, binding, fault, as_of="omit"):
    day = str(decision)
    ref = dict(dataset="kline_daily_raw", fact_date=day, data_revision=1)
    capture = dict(schema_version="aistock_input_capture_v1", start=day, end=day, partition_refs=[ref],
                   ledger_available=True, snapshot_kind="REPEATABLE_READ_READ_ONLY", model_compute_in_transaction=False)
    if fault == "trade_only":
        ref["trade_date"] = ref.pop("fact_date")
    if fault == "duplicate_ref":
        capture["partition_refs"].append(deepcopy(ref))
    if fault == "wrong_revision_type":
        ref["data_revision"] = True
    if fault == "different_revision":
        ref["data_revision"] = 2
    if fault == "missing_ref":
        capture["partition_refs"] = []
    future = "2026-09-01"
    if fault in ("end", "start"):
        capture[fault] = future
    elif fault == "null_end":
        capture["end"] = None
    elif fault == "null_fact":
        ref["fact_date"] = None
    elif fault in ("fact_date", "trade_date", "as_of"):
        ref[fault] = future
    elif fault == "clock":
        ref["metadata"] = {"validation": {"available_at": "2026-08-31T16:00:00Z"}}
    capture["input_revision_sha256"] = input_digest(capture)
    capture.update(external_fallback_allowed=False, pit_identity={"universe_key": "canonical", "rule_version": "v2"})
    if binding:
        capture["readiness_binding_sha256"] = binding["binding_sha256"]
        if "input_scope" in binding:
            identity = _live_pit(decision).as_dict()
            assert "universe_as_of" in identity and identity["universe_as_of"] is None
            if as_of == "omit":
                del identity["universe_as_of"]
            elif as_of is not None:
                identity["universe_as_of"] = as_of
            if fault == "frozen_null":
                identity["mode"] = "canonical_v2_frozen_candidate"
            capture.update(pit_identity=identity, universe_sha256=binding["input_scope"]["universe_sha256"])
    if fault == "revision_digest":
        capture["input_revision_sha256"] = "a" * 64
    elif fault == "wrong_digest":
        capture["readiness_binding_sha256"] = "0" * 64
    elif fault == "pit":
        capture["pit_identity"]["universe_key"] = "another"
    elif binding and not fault:
        verify_capture(binding, capture)
    return capture


def _score_artifact(run, decision, candidates, *, multi=False, fault=None, raw_scores=None, as_of="omit"):
    # Use the producer's actual input-context, source revision and v2 header hashes.
    members = [c.symbol for c in candidates]
    inputs = {
        "pit_universe": members, "trading_calendar": [str(decision), str(run.trade_date)],
        "market_history": [[c.symbol, c.score] for c in candidates],
        "fundamental_moneyflow": [[c.symbol, c.rank] for c in candidates],
    }
    reads = [dict(source_role=role, dataset_id=role, row_count=len(data), partition_ref=str(decision),
                  first_observed_at=run.created_at, content_hash=canonical_json_sha256(data))
             for role, data in inputs.items()]
    clock = dict(
        requested_trade_date=str(run.trade_date), effective_trade_date=str(decision),
        score_trade_date=str(decision), pit_mode="PREVIOUS_TRADING_DAY_CLOSE",
        calendar_version="market.trading_calendar.v1", calendar_source="market.trading_calendar",
        calendar_hash=canonical_json_sha256(inputs["trading_calendar"]), universe_input_hash=canonical_json_sha256(members),
    )
    config = deepcopy(run.runtime_config["selection_artifact_config"])
    binding = config.get("input_readiness_by_package", {}).get(PACKAGE)
    if binding or fault in ("end", "start", "fact_date", "trade_date", "as_of", "clock", "trade_only"):
        clock["input_capture"] = _capture(decision, binding, fault, as_of)
    components = {}
    source_type = "live_qe_model_inference_v1"
    if multi:
        source_type = "live_multi_alpha_inference_v1"
        config.update(multi_alpha_final_topk=40, multi_alpha_provider_version="multi_alpha_live_selection_provider_v3")
        clock["per_leg_window_lineage"] = {
            leg: dict(window_start_date=str(decision), required_window=1, window_resolution="calendar",
                      window_lineage_hash=clock["calendar_hash"]) for leg in ("a1", "a2")
        }
        reads = [dict(r, leg_id=leg) for leg in clock["per_leg_window_lineage"] for r in reads]
        if fault in ("leg_capture", "leg_changed", "leg_missing"):
            capture = clock.pop("input_capture")
            legs = {leg: {"input_context": dict(**clock, **window, input_capture=deepcopy(capture))}
                    for leg, window in clock["per_leg_window_lineage"].items()}
            if fault == "leg_changed":
                legs["a2"]["input_context"]["input_capture"] = _capture(decision, binding, "different_revision")
            if fault == "leg_missing":
                del legs["a2"]["input_context"]["input_capture"]
            components = {"component_artifacts": legs}
    reads.append(dict(source_role="reference_price", dataset_id="market.kline_daily_raw", row_count=len(members),
                      content_hash=canonical_json_sha256(members), first_observed_at=run.created_at,
                      partition_ref=str(decision)))
    if fault == "missing_leg_read":
        reads = [r for r in reads if r.get("leg_id") != "a2" or r["source_role"] != "market_history"]
    if fault == "future_partition":
        reads[1]["partition_ref"] = f"{decision}:{run.trade_date}"
    if fault == "wrong_members":
        reads[0]["content_hash"] = canonical_json_sha256(members[:-1])
    scores = raw_scores or [dict(symbol=c.symbol, rank=c.rank, score=c.score) for c in candidates]
    if fault == "different_scores":
        scores[0]["score"] += 0.01
    if multi:
        leg_ids = list(clock["per_leg_window_lineage"])
        combined = canonical_json_sha256(scores[:-1] if fault == "wrong_combined" else scores)
        combined_proof = dict(
            combined_score_artifact_sha256=combined, weights=dict.fromkeys(leg_ids, 0.5),
            component_score_artifact_sha256={leg: canonical_json_sha256([leg, scores]) for leg in leg_ids},
        )
        parity = dict(parent_package_id=PACKAGE, parent_manifest_sha256=MANIFEST, leg_ids=leg_ids, **combined_proof)
        components.update(multi_alpha_parent_parity=parity, multi_alpha_parent_parity_hash=canonical_json_sha256(parity),
                          **combined_proof)
    provenance = build_selection_artifact_v2_provenance(
        result=SimpleNamespace(universe_count=len(scores), scores=scores, input_context=clock, source_read_receipts=reads),
        requested_trade_date=run.trade_date, cutoff_date=decision, include_reference_price=True,
        asset_closure=[{"manifest_sha256": MANIFEST}], asset_closure_status="COMPLETE", asset_reason_codes=[],
        provider_semantics={"provider_semantics_id": "strategy_package_live_inference_v2"},
    )
    artifact = SelectionScoreArtifact(
        artifact_id=f"ssa_{run.trade_date}", package_id=PACKAGE, manifest_sha256=MANIFEST,
        trade_date=run.trade_date, data_source=run.data_source, created_at=run.created_at + timedelta(seconds=1),
        runtime_config_hash=selection_artifact_runtime_hash_v2({"selection_artifact_config": config}),
        scores_json=scores, score_count=len(scores), universe_count=len(scores), top_score_symbol=members[0],
        artifact_contract_version="selection_score_artifact_v2",
        artifact_input_context_hash=provenance.artifact_input_context_hash,
        source_revision_set_hash=provenance.source_revision_set_hash, asset_closure_hash=provenance.asset_closure_hash,
        metadata=dict(
            source_type=source_type, authority_scope="authoritative_selection",
            provider_version=config.get("multi_alpha_provider_version", "v2"),
            candidate_outcome="CANDIDATES_PRESENT", provider_semantics_id=provenance.provider_semantics_id,
            provider_semantics_hash=provenance.provider_semantics_hash, artifact_input_context=provenance.artifact_input_context,
            source_read_receipts=provenance.source_read_receipts, **components,
        ),
    )
    return StrategyPackageSelectionArtifactRepository._with_digest(artifact).model_dump(mode="json")


def _st_decisions(config, pool, target, blocked, visible, fault):
    def spans(symbols, day, key, *, rule_version):
        return [(s, date(2026, 8, 1), day, "ipo_252td", "generation_end", rule_version, {}) for s in symbols]

    def events(symbols, day, trade_date, lease):
        if target not in GAPS or fault in ("uninspected_tail", "flip", "expired_span", "false_reason"):
            return []
        kinds = {
            "restore": ["st_negative", "st_restore"],
            "terminal": ["delisting_confirmed", "st_restore"],
        }.get(fault, ["st_negative"])
        return [(blocked, k, trade_date, "market.stock_st_events", day, None, k == "delisting_confirmed", {})
                for k in kinds]

    decisions = StPitRiskDecisionProvider(span_loader=spans, target_event_loader=events).evaluate(
        symbols=[c.symbol for c in pool], trade_date=target, profile=parse_selection_runtime_profile(config).risk_policy,
    )
    original = decisions[blocked]
    source = original.source_events[0]
    if visible:
        source["visible_trade_date"] = visible
    if fault == "flip":
        assert original.can_buy and not original.reason_codes and not source["known_target_events"]
        assert (source["eligible_start"], source["eligible_end"]) == ("2026-08-01", "2026-08-31")
        decisions[blocked] = original.model_copy(update={"can_buy": False})
    elif fault == "expired_span":
        source["eligible_end"] = "2026-08-28"
    elif fault == "false_reason":
        original.reason_codes = ["st_pit_not_eligible"]
    elif fault == "no_blocker":
        source["known_target_events"] = []
    elif fault == "bad_action":
        source["action"] = ["force_exit"]
    elif fault == "no_reason":
        original.reason_codes = []
    elif fault == "null_visible":
        source["visible_trade_date"] = None
    elif fault == "wrong_generation":
        source["activation_generation"] += 1
    elif fault == "late_event":
        source["known_target_events"][0]["known_date"] = str(target)
    elif fault == "stale_action":
        source["known_target_events"][0]["action_date"] = source["visible_trade_date"]
    elif fault == "restore_only":
        source["known_target_events"][0]["event_kind"] = "st_restore"
    elif fault == "unknown_action":
        source["known_target_events"][0]["event_kind"] = "unknown"
    elif fault == "wrong_rule":
        source["known_target_events"][0]["rule_version"] = "wrong"
    elif fault == "false_buy":
        original.can_buy = True
    return decisions


def _selection(decision, target, *, displaced=False, visible=None, multi=False, fault=None,
               daily=False, activation=False, risk=True, as_of_by_day=None):
    candidates = [SelectionCandidate(**vars(c)) for c in _selection_runs()["selection_0"].aggregate_results]
    if target in GAPS:
        tail_score = candidates[-1].score if fault == "tied" else 0.5
        candidates.append(SelectionCandidate(symbol="000099.SZ", rank=41, score=tail_score))
    now = datetime.combine(decision, time(9, 10), tzinfo=UTC)
    cutoff, day = decision.isoformat(), target.isoformat()
    pit = dict(
        pit_mode="PREVIOUS_TRADING_DAY_CLOSE",
        calendar_source="market.trading_calendar",
        trade_date=day,
        effective_trade_date=day,
        requested_trade_date=day,
        cutoff_date=cutoff,
        score_trade_date=cutoff,
        reference_price_trade_date=cutoff,
    )
    settings = normalize_selection_runtime_config(dict(
        runtime_profile={"selection": {"top_k": 40}, "risk_policy": {"enabled": risk},
                         "tradability": {"exclude_suspended": risk}},
        selection_artifact_config=dict(
            cutoff_date=cutoff, fixed_cutoff=True, cutoff_policy="FIXED_CUTOFF", pit_mode=pit["pit_mode"]
        ),
    ))
    if risk:
        settings = migrate_runtime_config_to_canonical_pointer(settings)
        settings[CANONICAL_PIT_RUNTIME_LEASE_KEY] = SelectionPitRuntimeLease.from_binding(
            _live_pit(decision).binding
        ).as_dict()
        settings["selection_price_mode"] = "DAILY_DB_ONLY"
    if daily:
        binding_day = date(2026, 8, 28) if fault == "stale" else decision
        binding = _daily_binding(binding_day, [c.symbol for c in candidates] if risk else None)
        if fault == "null_data":
            binding["data_date"] = None
        settings["selection_artifact_config"]["input_readiness_by_package"] = {PACKAGE: binding}
    if activation:
        snapshot = dict(profile_version_id="profile1", activation_id="active1",
                        config_sha256=runtime_profile_config_sha256(settings))
        settings["runtime_profile_activation"] = snapshot
        settings = attach_activation_runtime_profile_binding(settings, activation=snapshot)
    else:
        settings = attach_default_runtime_profile_binding(settings)
    validate_runtime_profile_binding(settings)
    config = dict(
        **settings,
        point_in_time_context=pit,
        st_pit_authoritative=True,
        advisory_date_context={"target_trade_date": day, "selection_as_of_trade_date": cutoff},
    )
    blocked = "000001.SZ" if displaced else "000040.SZ"
    raw_scores = None
    pool = candidates
    if target in GAPS:
        producer = StrategyPackageSelectionArtifactService()
        producer._load_reference_prices = lambda symbols, _: dict.fromkeys(symbols, 10.0)
        raw_scores = producer._scores_from_live_result(
            [dict(symbol=c.symbol, rank=c.rank, score=c.score) for c in candidates],
            package_id=PACKAGE, manifest_sha256=MANIFEST, trade_date=decision, topk=40,
            include_reference_price=True, universe_count=len(candidates),
        )
        pool = [SelectionCandidate(**item) for item in raw_scores]
    decisions = _st_decisions(config, pool, target, blocked, visible, fault) if risk else {}
    if fault == "drop":
        pool = pool[1:]
    params = dict(trade_date=target, package_id=PACKAGE, manifest_sha256=MANIFEST, top_k=40)
    selected, excluded = StockRiskPolicyService().apply_to_candidates(
        candidates=pool, decisions=decisions, **params,
    )
    tradability = TradabilityFilter(suspend_provider=SimpleNamespace(get_suspended_symbols=lambda *_: {}))
    selected = list(tradability.filter_candidates_with_receipt(candidates=selected, enabled=risk, **params).candidates)
    if fault == "erase":
        excluded = []
    elif fault == "overlap":
        excluded[0].symbol = selected[0].symbol
    elif fault == "extra_overlap":
        excluded.append(excluded[0].model_copy(update={"symbol": selected[0].symbol}))
    elif fault == "duplicate":
        excluded.append(deepcopy(excluded[0]))
    elif fault == "unknown_reason":
        excluded[0].reason = "made_up"
    elif fault == "wrong_rank":
        excluded[0].rank += 1
    elif fault == "unverified_adjustment":
        selected[0].component_scores["event_risk"]["score_delta"] = 1.0
        selected[0].score += 1.0
    run = SelectionRun(
        run_id=f"selection_{target}", trade_date=target, data_source="DB_HISTORICAL", mode="single_package",
        status="SUCCEEDED", package_ids=[PACKAGE], manifest_sha256_by_package={PACKAGE: MANIFEST},
        package_results={PACKAGE: selected}, aggregate_results=deepcopy(selected), excluded_results={PACKAGE: excluded},
        created_at=now, completed_at=now + timedelta(seconds=3),
    )
    if target not in GAPS:
        run.runtime_config = dict(**config, top_k=40, package_runtime_configs={PACKAGE: deepcopy(config)})
        return SelectionRun.model_validate_json(run.model_dump_json()), None
    evidence = StrategyPackageSelectionService()._build_evidence(
        package_id=PACKAGE, manifest_sha256=MANIFEST, trade_date=target, data_source=run.data_source,
        runtime_config=config, selected=selected, excluded=excluded, runtime_release=None, created_by="selection_center",
    )
    digest, evidence_id = evidence.artifact_hash, evidence.evidence_id
    run.runtime_config = dict(
        **config,
        top_k=40,
        package_runtime_configs={PACKAGE: deepcopy(config)},
        daily_selection_evidence={
            "evidence_ids_by_package": {PACKAGE: evidence_id},
            "artifact_hash_by_package": {PACKAGE: digest},
        },
    )
    run = SelectionRun.model_validate_json(run.model_dump_json())
    return run, dict(
        program_version=IDENTITY["program_version"], binding_version_id=IDENTITY["binding_version_id"],
        forward_run_id=f"attempt_{day}",
        selection_run_id=run.run_id,
        decision_as_of_trade_date=decision,
        target_trade_date=target,
        evidence_id=evidence_id,
        artifact_hash=digest,
        evidence_payload_json=evidence.model_dump(mode="json")["evidence_payload_json"],
        excluded_count=evidence.excluded_count, evidence_created_at=now + timedelta(seconds=2),
        retained_config=run.runtime_config, run_created_at=run.created_at, run_completed_at=run.completed_at,
        score_artifact=_score_artifact(run, decision, candidates, multi=multi, fault=fault, raw_scores=raw_scores,
                                       as_of=(as_of_by_day or {}).get(target, "omit")),
    )


@pytest.fixture
def history():
    holidays = ["2026-09-25", *[f"2026-10-0{d}" for d in range(1, 8)]]
    days = pd.bdate_range("2026-08-24", "2026-11-06").difference(pd.to_datetime(holidays))
    calendar = days[days <= "2026-10-09"]
    repo = _EvaluationRepository()
    repo.rows = []
    selections, receipts = {}, {}
    policy = {**POLICY, "time_stop_days": 20, "rank_exit_confirm_days": 2}
    template = _observations()[0]
    prediction = {
        **template["prediction_payload_json"],
        "selection_runtime_semantics_hash": "c" * 64,
        "shadow_policy": policy,
        "shadow_policy_sha256": canonical_json_sha256(policy),
    }
    for i, day in enumerate(calendar[1:], start=1):
        target, decision = day.date(), days[i - 1].date()
        run, receipt = _selection(decision, target)
        selections[run.run_id] = run
        if target in GAPS:
            receipts[target] = receipt
            continue
        repo.rows.append(
            {
                **template,
                **IDENTITY,
                "observation_id": f"obs_{target}",
                "forward_run_id": f"pub_{target}",
                "decision_as_of_trade_date": decision,
                "target_trade_date": target,
                "selection_run_id": run.run_id,
                "maturity_trade_date": days[i + 20].date(),
                "prediction_payload_json": prediction,
                "payload_sha256": canonical_json_sha256({"prediction": prediction, "target": str(target)}),
            }
        )
    assert len(repo.rows) == 26 and repo.rows[0]["maturity_trade_date"] == date(2026, 9, 22)
    source = _market()
    base = source.daily.xs(source.trading_calendar[1]).copy()
    base.loc["000099.SZ"] = base.iloc[-1]
    daily = pd.concat(
        [base.assign(open=base.open + i / 100) for i in range(len(calendar) - 1)],
        keys=calendar[1:],
        names=["datetime", "instrument"],
    )
    benchmark = pd.DataFrame({"datetime": calendar[1:], "instrument": "000300.SH", "open": 100.0})
    market = replace(
        source, trading_calendar=calendar, daily=daily, benchmark_daily=benchmark.set_index(["datetime", "instrument"])
    )
    calls = []

    def candidates(**kwargs):
        assert {k: kwargs[k] for k in IDENTITY} == IDENTITY
        calls.append((kwargs["after"], kwargs["before"]))
        return [r for r in receipts.values() if kwargs["after"] < r["target_trade_date"] < kwargs["before"]]

    repo.model_rank_gap_candidates = candidates
    repo.get_model_evaluation = lambda **kw: (
        {"evaluation_id": repo.committed["evaluation"].evaluation_id} if repo.committed else None
    )
    selection = SimpleNamespace(get_run=selections.__getitem__)
    service = AdvisoryForwardService(
        repository=repo,
        program_service=SimpleNamespace(selection_service=selection),
        evaluation_market_source=SimpleNamespace(load=lambda **kw: market),
        calendar=SimpleNamespace(is_trading_day=lambda _: True),
        now_provider=lambda: datetime(2026, 12, 30, 2, tzinfo=UTC),
    )
    return SimpleNamespace(
        service=service, repo=repo, calls=calls, market=market, selections=selections, receipts=receipts
    )


def test_aug25_refresh_recovers_both_rank_days_without_publishing_or_adding_entries(history):
    repo = history.repo
    saved = history.receipts.copy()
    history.receipts.clear()
    failed = history.service.run_once()["results"][0]
    assert failed["status"] == "WAITING_DATA" and failed["reason_code"] == REASON_SEQUENCE_INCOMPLETE
    assert repo.failure["error"]["context"]["missing_targets"] == [str(d) for d in GAPS]
    assert repo.committed is None
    history.receipts.update(saved)
    requested = {}

    def load(**kwargs):
        requested.update(kwargs)
        return history.market

    history.service.evaluation_market_source.load = load
    result = history.service.run_once()["results"][0]
    assert result["status"] == "MODEL_EVALUATION_READY"
    assert requested["start_trade_date"] == date(2026, 8, 25)
    assert requested["end_trade_date"] == date(2026, 10, 9)
    assert "000099.SZ" in requested["symbols"]
    evaluation = repo.committed["evaluation"]
    assert evaluation.observation_count == 26 and evaluation.due_observation_count == 7
    assert any(o.observation_id == "obs_2026-08-25" and o.status == "MATURED" for o in repo.committed["outcomes"])
    payload = evaluation.result_payload_json
    daily = {r["target_trade_date"]: r for r in payload["daily"]}
    assert len(daily) == 28
    assert [r["artifact_hash"] for r in payload["recovered_rank_contexts"]] == [saved[d]["artifact_hash"] for d in GAPS]
    for target in GAPS:
        assert daily[str(target)]["entered_count"] == 0
        assert daily[str(target)]["held_count"] == 5
        assert daily[str(target)]["gross_return_bps"] > 0
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_IDEMPOTENT_REPLAY"
    assert len(history.calls) == 4 and repo.committed["evaluation"] is evaluation


def _first_exit_signal(history):
    # The holding left the Top40 on 08-31. The recovered 09-01 ranking
    # supplies the second confirmation required by the frozen policy.
    prior = next(r for r in history.repo.rows if r["target_trade_date"] == date(2026, 8, 31))
    history.selections[prior["selection_run_id"]].aggregate_results[0].symbol = "000099.SZ"
    prediction = deepcopy(prior["prediction_payload_json"])
    prediction["candidates"][0]["symbol"] = "000099.SZ"
    prior.update(prediction_payload_json=prediction, payload_sha256=canonical_json_sha256(prediction))


def test_recovered_rank_confirms_an_exit_but_cannot_replace_the_position(history):
    _first_exit_signal(history)
    run, row = _selection(date(2026, 8, 31), GAPS[0], displaced=True)
    history.selections[run.run_id] = run
    history.receipts[GAPS[0]] = row
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"
    payload = history.repo.committed["evaluation"].result_payload_json
    day = next(r for r in payload["daily"] if r["target_trade_date"] == "2026-09-01")
    assert day["exited_count"] == 1 and day["entered_count"] == 0 and day["cash_slot_count"] == 1
    assert any(r["instrument"] == "000001.SZ" and r["exit_trade_date"] == "2026-09-01" for r in payload["episodes"])


@pytest.mark.parametrize(
    "fault", ["unavailable", "failed", "manifest", "cutoff", "hash", "rank", "binding", "semantics"]
)
def test_aug25_no_partial_evaluation_on_missing_or_untrusted_selection(history, fault):
    row = history.receipts[GAPS[1]]
    run = history.selections[row["selection_run_id"]]
    if fault == "unavailable":
        del history.receipts[GAPS[1]]
    elif fault == "failed":
        run.status = "FAILED"
    elif fault == "manifest":
        run.manifest_sha256_by_package[PACKAGE] = "b" * 64
    elif fault == "cutoff":
        run.runtime_config["point_in_time_context"]["score_trade_date"] = "2026-09-07"
    elif fault == "hash":
        row["evidence_payload_json"]["selected_candidates"][0]["score"] = 1000
    elif fault == "rank":
        run.aggregate_results[0].score = 1000
    elif fault == "binding":
        next(r for r in history.repo.rows if r["target_trade_date"] == date(2026, 9, 8))["binding_version_id"] = "other"
    elif fault == "semantics":
        right = next(r for r in history.repo.rows if r["target_trade_date"] == date(2026, 9, 8))
        right["prediction_payload_json"] = {
            **right["prediction_payload_json"],
            "selection_runtime_semantics_hash": "d" * 64,
        }
    result = history.service.run_once()["results"][0]
    assert result["reason_code"] == REASON_SEQUENCE_INCOMPLETE and result["failure_recorded"]
    assert history.repo.failure["error"]["context"]["missing_targets"] == ["2026-09-07"]
    assert history.repo.committed is None


@pytest.mark.parametrize("conflict", [False, True])
def test_aug25_retry_deduplicates_only_identical_rank_evidence(history, conflict):
    other = deepcopy(history.receipts[GAPS[0]])
    run = deepcopy(history.selections[other["selection_run_id"]])
    if conflict:
        run, other = _selection(date(2026, 8, 31), GAPS[0], displaced=True)
    run.run_id = other["selection_run_id"] = "another_selection"
    history.selections[run.run_id] = run
    history.receipts["duplicate"] = other
    result = history.service.run_once()["results"][0]
    if conflict:
        assert result["reason_code"] == REASON_SEQUENCE_INCOMPLETE and history.repo.committed is None
    else:
        assert result["status"] == "MODEL_EVALUATION_READY"
        assert len(history.repo.committed["evaluation"].result_payload_json["recovered_rank_contexts"]) == 2


def test_aug25_market_gap_still_blocks_recovered_rank_day(history):
    incomplete = history.market.daily.drop(index=(pd.Timestamp(GAPS[0]), "000099.SZ"))
    history.service.evaluation_market_source.load = lambda **kw: replace(history.market, daily=incomplete)
    result = history.service.run_once()["results"][0]
    assert result["status"] == "WAITING_DATA" and result["reason_code"] == REASON_MARKET_UNAVAILABLE
    assert history.repo.failure["error"]["context"]["missing_rows"] == [
        {"trade_date": "2026-09-01", "symbol": "000099.SZ"}
    ]
    assert history.repo.committed is None


def _assert_only_september_first_missing(history):
    prior = history.repo.committed
    result = history.service.run_once()["results"][0]
    assert result["status"] == "WAITING_DATA" and result["reason_code"] == REASON_SEQUENCE_INCOMPLETE
    assert history.repo.failure["error"]["context"]["missing_targets"] == ["2026-09-01"]
    assert history.repo.committed is prior


def _replace_gap_inputs(history, *, fault=None, **options):
    for day in GAPS:
        decision = history.receipts[day]["decision_as_of_trade_date"]
        prior = next(row for row in history.repo.rows if row["target_trade_date"] == decision)
        published, _ = _selection(prior["decision_as_of_trade_date"], decision, **options)
        history.selections[published.run_id] = published
        run, row = _selection(decision, day, fault=fault if day == GAPS[0] else None, **options)
        history.selections[run.run_id] = run
        history.receipts[day] = row
    return history.selections[history.receipts[GAPS[0]]["selection_run_id"]]


@pytest.mark.parametrize("multi", [False, True])
@pytest.mark.parametrize("risk", [False, True])
@pytest.mark.parametrize("activation", [False, True])
def test_daily_inputs_bound_at_both_levels_recover_only_ranks(history, multi, risk, activation):
    _replace_gap_inputs(history, multi=multi, risk=risk, daily=True, activation=activation)
    _first_exit_signal(history)
    for day, row in history.receipts.items():
        parent = row["retained_config"]
        for config in (parent, parent["package_runtime_configs"][PACKAGE]):
            validate_runtime_profile_binding(config)
            binding = config["selection_artifact_config"]["input_readiness_by_package"][PACKAGE]
            assert binding["data_date"] == str(row["decision_as_of_trade_date"])
            verify_capture(binding, row["score_artifact"]["metadata"]["artifact_input_context"]["input_capture"])
        if not risk:
            assert row["excluded_count"] == 0 and row["score_artifact"]["score_count"] == 41
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"
    saved = history.repo.committed
    payload = saved["evaluation"].result_payload_json
    assert saved["evaluation"].observation_count == len(history.repo.rows) == 26
    assert len(saved["outcomes"]) == 7 and len(payload["daily"]) == 28
    assert [r["entered_count"] for r in payload["daily"] if date.fromisoformat(r["target_trade_date"]) in GAPS] == [0, 0]
    assert next(r for r in payload["episodes"] if r["instrument"] == "000001.SZ")["exit_trade_date"] == "2026-09-22"


@pytest.mark.parametrize(("fault", "risk"), [
    ("erase", True), ("overlap", True), ("extra_overlap", True), ("duplicate", True), ("wrong_rank", True),
    ("unknown_reason", True), ("drop", False), ("drop", True), ("tied", False), ("unverified_adjustment", False),
])
@pytest.mark.parametrize("multi", [False, True])
def test_unproven_top40_displacement_cannot_confirm_exit(history, fault, risk, multi):
    _replace_gap_inputs(history, fault=fault, risk=risk, multi=multi, displaced=True)
    _first_exit_signal(history)
    row = history.receipts[GAPS[0]]
    assert canonical_json_sha256(row["evidence_payload_json"]) == row["artifact_hash"]
    assert len(row["evidence_payload_json"]["selected_candidates"]) == 40
    _assert_only_september_first_missing(history)


def test_risk_enabled_does_not_require_exclusions_below_the_cut(history):
    run = _replace_gap_inputs(history, fault="uninspected_tail")
    assert not run.excluded_results[PACKAGE]
    assert history.receipts[GAPS[0]]["score_artifact"]["score_count"] == 41
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"


@pytest.mark.parametrize("fault", ["end", "start", "fact_date", "trade_date", "as_of", "clock"])
def test_legacy_capture_cannot_hide_future_partitions(history, fault):
    _replace_gap_inputs(history, fault=fault)
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize("fault", [
    "stale", "missing_ref", "duplicate_ref", "different_revision", "wrong_revision_type",
    "revision_digest", "wrong_digest", "pit", "leg_changed", "leg_missing",
])
def test_capture_must_match_dated_input_identity(history, fault):
    _replace_gap_inputs(history, daily=True, multi=fault.startswith("leg_"), fault=fault)
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize(("daily", "fault"), [(False, "trade_only"), (True, "trade_only"), (True, "leg_capture")])
def test_producer_partition_dates_and_per_leg_captures_are_supported(history, daily, fault):
    _replace_gap_inputs(history, daily=daily, multi=fault == "leg_capture", fault=fault)
    assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"
    assert len(history.repo.committed["outcomes"]) == 7


def test_mutation_after_recovery_is_rejected_before_replay(history):
    def load(**kwargs):
        history.selections[history.receipts[GAPS[0]]["selection_run_id"]].aggregate_results[0].score += 1
        return history.market

    history.service.evaluation_market_source.load = load
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize(("field", "value"), [
    ("runtime_profile_activation", ["bad"]), ("runtime_profile_activation", "bad"),
    ("runtime_profile_activation.config_sha256", ["bad"]), ("runtime_profile_activation.profile_version_id", "other"),
    ("runtime_profile_binding.config_sha256", ["bad"]), ("hmm", ["bad"]), ("risk_policy", "bad"),
    ("tradability", []), ("selection", "bad"), ("daily_strategy_params", []),
    ("metadata", "bad"), ("model", []), ("risk_policy.score_overlay", ["bad"]),
])
@pytest.mark.parametrize("child", [False, True])
def test_persisted_config_shapes_are_validated_before_normalization(history, child, field, value):
    run = _replace_gap_inputs(history, activation=field.startswith("runtime_profile_activation"))
    config = run.runtime_config["package_runtime_configs"][PACKAGE] if child else run.runtime_config
    path = field.split(".")
    for key in path[:-1]:
        config = config.setdefault(key, {})
    config[path[-1]] = value
    history.selections[run.run_id] = SelectionRun.model_validate_json(run.model_dump_json())
    _assert_only_september_first_missing(history)


def test_late_st_exclusion_rejected_even_with_original_receipts_and_valid_dse_hash(history):
    _first_exit_signal(history)
    run, row = _selection(date(2026, 8, 31), GAPS[0], displaced=True, visible="2026-09-01")
    exclusion = row["evidence_payload_json"]["excluded_candidates"][0]
    assert exclusion["symbol"] == "000001.SZ" and exclusion["reason"] == "risk_policy_block_buy"
    assert exclusion["context"]["source_events"][0]["visible_trade_date"] == "2026-09-01"
    assert canonical_json_sha256(row["evidence_payload_json"]) == row["artifact_hash"]
    history.selections[run.run_id] = run
    history.receipts[GAPS[0]] = row
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize("fault", [
    None, "missing_leg_read", "future_partition", "wrong_members", "different_scores", "wrong_combined",
])
def test_multi_alpha_rechecks_input_versions_even_when_all_artifact_hashes_are_valid(history, fault):
    for day in GAPS:
        run, row = _selection(history.receipts[day]["decision_as_of_trade_date"], day,
                              multi=True, fault=fault if day == GAPS[0] else None)
        history.selections[run.run_id] = run
        history.receipts[day] = row
    if fault is None:
        assert history.service.run_once()["results"][0]["status"] == "MODEL_EVALUATION_READY"
        assert len(history.repo.committed["outcomes"]) == 7
    else:
        _assert_only_september_first_missing(history)


@pytest.mark.parametrize("fault", [
    "missing_inputs", "late_run", "late_evidence", "revision", "universe", "feature_time",
    "excluded_effective", "selected_risk", "eligibility_time", "unknown_visibility", "bad_event",
])
def test_pit_proof_or_visibility_failure_preserves_the_gap(history, fault):
    row = history.receipts[GAPS[0]]
    run = history.selections[row["selection_run_id"]]
    payload = row["evidence_payload_json"]
    source = row["score_artifact"]["metadata"]
    if fault == "missing_inputs":
        del row["score_artifact"]
    elif fault == "late_run":
        row["run_completed_at"] = run.completed_at = datetime(2026, 12, 30, 10, 5, tzinfo=UTC)
    elif fault == "late_evidence":
        row["evidence_created_at"] = datetime(2026, 8, 31, 16, tzinfo=UTC)
    elif fault == "revision":
        source["source_read_receipts"][0]["content_hash"] = "b" * 64
    elif fault == "universe":
        source["artifact_input_context"]["universe_input_hash"] = "a" * 64
    elif fault == "feature_time":
        read = next(r for r in source["source_read_receipts"] if r["source_role"] == "market_history")
        read["first_observed_at"] = "2026-08-31T16:00:00Z"  # 09-01 Shanghai; excluded from revision hash
    else:
        events = run.excluded_results[PACKAGE][0].context["source_events"]
        if fault == "excluded_effective":
            events[0]["effective_date"] = "2026-09-01"
        elif fault == "selected_risk":
            run.package_results[PACKAGE][-1].component_scores["event_risk"]["source_events"][0].update(
                risk_observed_at="2026-09-01T00:00:01+08:00",
            )
            run.aggregate_results[-1] = deepcopy(run.package_results[PACKAGE][-1])
        elif fault == "eligibility_time":
            events[0]["metadata"] = {"eligibility": {"available_at": "2026-09-01T00:00:00+08:00"}}
        elif fault == "unknown_visibility":
            del events[0]["visible_trade_date"]
        elif fault == "bad_event":
            events.append("bad")
        payload["excluded_candidates"] = [x.model_dump(mode="json") for x in run.excluded_results[PACKAGE]]
        payload["selected_candidates"] = [x.model_dump(mode="json") for x in run.package_results[PACKAGE]]
        refs = run.runtime_config["daily_selection_evidence"]
        refs["artifact_hash_by_package"][PACKAGE] = row["artifact_hash"] = canonical_json_sha256(payload)
        refs["evidence_ids_by_package"][PACKAGE] = row["evidence_id"] = "dse_" + row["artifact_hash"][:16]
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize(("path", "bad"), [
    (("package_runtime_configs",), ["bad"]),
    (("runtime_profile_binding",), ["bad"]),
    (("package_runtime_configs", PACKAGE), "bad"),
    (("package_runtime_configs", PACKAGE, "runtime_profile_binding"), ["bad"]),
    (("package_runtime_configs", PACKAGE, "selection_artifact_config"), "bad"),
    (("package_runtime_configs", PACKAGE, "qe_backtest_runtime_contract"), [1]),
    (("daily_selection_evidence",), "bad"),
    (("daily_selection_evidence", "artifact_hash_by_package"), ["bad"]),
    (("daily_selection_evidence", "evidence_ids_by_package"), False),
])
def test_invalid_nested_config_keeps_precise_missing_day(history, path, bad):
    row = history.receipts[GAPS[0]]
    run = history.selections[row["selection_run_id"]]
    parent = run.runtime_config
    for key in path[:-1]:
        parent = parent[key]
    parent[path[-1]] = bad
    history.selections[run.run_id] = SelectionRun.model_validate_json(run.model_dump_json())
    _assert_only_september_first_missing(history)


@pytest.mark.parametrize("error", [OSError, psycopg2.OperationalError])
def test_candidate_io_failure_is_not_a_missing_day(history, error):
    def read(run_id):
        if run_id == history.receipts[GAPS[0]]["selection_run_id"]:
            raise error("selection storage unavailable")
        return history.selections[run_id]

    history.service.program_service.selection_service.get_run = read
    result = history.service.run_once()["results"][0]
    assert result["status"] == "FAILED" and result["reason_code"] == "ADVISORY_FORWARD_MODEL_EVALUATION_FAILED"
    assert history.repo.failure["error"]["message"] == "selection storage unavailable"
    assert history.repo.committed is None


@pytest.mark.parametrize("change", ["same", "duplicate", "replaced", "new_run", "lost", "unverifiable"])
def test_watermark_advance_pins_first_adopted_gap_and_keeps_old_exit(history, change):
    _first_exit_signal(history)
    repo, market = history.repo, history.market
    final_day = repo.rows.pop()
    history.service.evaluation_market_source.load = lambda **kw: replace(
        market, trading_calendar=market.trading_calendar[:-1],
        daily=market.daily.loc[:'2026-10-08'], benchmark_daily=market.benchmark_daily.loc[:'2026-10-08'],
    )
    first = history.service.run_once()["results"][0]
    assert first["status"] == "MODEL_EVALUATION_READY" and first["as_of_trade_date"] == "2026-10-08"
    previous = repo.committed
    head = previous["evaluation"]
    saved = {o.observation_id: o for o in previous["outcomes"]}
    assert len(saved) == 6
    old = saved["obs_2026-08-25"]
    old_hash = old.payload_sha256()
    position = next(e for e in old.outcome_payload_json["episodes"] if e["instrument"] == "000001.SZ")
    assert position["exit_trade_date"] == "2026-09-22"
    anchors = deepcopy(head.result_payload_json["recovered_rank_contexts"])
    assert all(len(a["rank_sha256"]) == len(a["input_sha256"]) == 64 for a in anchors)
    if change == "unverifiable":
        del anchors[0]["rank_sha256"]
    repo.get_model_evaluation = lambda **kw: (
        {"evaluation_id": head.evaluation_id} if kw["as_of_trade_date"] == head.as_of_trade_date else
        {"rank_history": [dict(evaluation_id=head.evaluation_id, as_of_trade_date=head.as_of_trade_date,
                               recovered_rank_contexts=anchors)]}
    )
    repo.model_outcome_observation_ids = lambda **kw: set(saved)
    if change == "lost":
        del history.receipts[GAPS[0]]
    if change in {"replaced", "new_run", "duplicate"}:
        run, row = _selection(date(2026, 8, 31), GAPS[0], displaced=change == "replaced")
        run.run_id = row["selection_run_id"] = "earlier_sorted_retry"
        history.selections[run.run_id] = run
        if change == "duplicate":
            history.receipts["original"] = history.receipts[GAPS[0]]
        history.receipts[GAPS[0]] = row
    calls = len(history.calls)
    retry = history.service.run_once()["results"][0]
    assert retry["status"] == "MODEL_EVALUATION_IDEMPOTENT_REPLAY" and retry["evaluation_id"] == head.evaluation_id
    assert len(history.calls) == calls and repo.committed is previous
    repo.rows.append(final_day)
    history.service.evaluation_market_source.load = lambda **kw: market
    if change == "lost":
        _assert_only_september_first_missing(history)
    else:
        result = history.service.run_once()["results"][0]
        if change in {"same", "duplicate"}:
            assert result["status"] == "MODEL_EVALUATION_READY" and result["as_of_trade_date"] == "2026-10-09"
            current = repo.committed["evaluation"]
            assert current.matured_outcome_count == 7 and len(repo.committed["outcomes"]) == 1
            assert repo.committed["outcomes"][0].observation_id not in saved
            assert current.result_payload_json["recovered_rank_contexts"] == anchors
            assert position in current.result_payload_json["episodes"]
        else:
            assert result["status"] == "FAILED" and result["reason_code"] == REASON_MODEL_EVALUATION_IDENTITY_CONFLICT
            assert repo.committed is previous
    assert old.payload_sha256() == old_hash
