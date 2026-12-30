"""Historical gaps use real Selection inputs, never synthetic forward observations."""

from copy import deepcopy
from dataclasses import replace
from datetime import UTC, date, datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from backend.services.advisory_forward.evaluation import REASON_MARKET_UNAVAILABLE, REASON_SEQUENCE_INCOMPLETE
from backend.services.advisory_forward.service import AdvisoryForwardService
from backend.services.strategy_package.runtime_variant import canonical_json_sha256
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


def _selection(decision, target, *, displaced=False):
    run = _selection_runs()["selection_0"]
    run.run_id = f"selection_{target}"
    run.trade_date = target
    run.data_source = "DB_HISTORICAL"
    run.package_ids = [PACKAGE]
    run.manifest_sha256_by_package = {PACKAGE: MANIFEST}
    if target in GAPS:
        run.aggregate_results[-1].symbol = "000099.SZ"
        if displaced:
            run.aggregate_results[0].symbol = "000040.SZ"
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
    settings = dict(
        runtime_profile={"selection": {"top_k": 40}},
        selection_artifact_config=dict(
            cutoff_date=cutoff, fixed_cutoff=True, cutoff_policy="FIXED_CUTOFF", pit_mode=pit["pit_mode"]
        ),
    )
    profile_hash = canonical_json_sha256(settings)
    binding = {"config_sha256": profile_hash}
    config = dict(
        **settings,
        point_in_time_context=pit,
        st_pit_authoritative=True,
        runtime_profile_binding=binding,
        advisory_date_context={"target_trade_date": day, "selection_as_of_trade_date": cutoff},
    )
    payload = dict(
        **settings,
        schema_version="daily_selection_evidence_v1",
        package_id=PACKAGE,
        manifest_sha256=MANIFEST,
        data_source=run.data_source,
        source_type="live_qe_model_inference_v1",
        runtime_profile_hash=profile_hash,
        runtime_profile_binding=binding,
        point_in_time_context=pit,
        target_trade_date=day,
        cutoff_date=cutoff,
        selected_candidates=[vars(item).copy() for item in run.aggregate_results],
    )
    digest = canonical_json_sha256(payload)
    evidence_id = f"dse_{digest[:16]}"
    run.runtime_config = dict(
        **config,
        top_k=40,
        package_runtime_configs={PACKAGE: deepcopy(config)},
        daily_selection_evidence={
            "evidence_ids_by_package": {PACKAGE: evidence_id},
            "artifact_hash_by_package": {PACKAGE: digest},
        },
    )
    return run, dict(
        forward_run_id=f"attempt_{day}",
        selection_run_id=run.run_id,
        decision_as_of_trade_date=decision,
        target_trade_date=target,
        evidence_id=evidence_id,
        artifact_hash=digest,
        evidence_payload_json=deepcopy(payload),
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


def test_recovered_rank_confirms_an_exit_but_cannot_replace_the_position(history):
    # The holding left the Top40 on 08-31. The recovered 09-01 ranking
    # supplies the second confirmation required by the frozen policy.
    prior = next(r for r in history.repo.rows if r["target_trade_date"] == date(2026, 8, 31))
    history.selections[prior["selection_run_id"]].aggregate_results[0].symbol = "000099.SZ"
    prediction = deepcopy(prior["prediction_payload_json"])
    prediction["candidates"][0]["symbol"] = "000099.SZ"
    prior.update(prediction_payload_json=prediction, payload_sha256=canonical_json_sha256(prediction))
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
    run.run_id = other["selection_run_id"] = "another_selection"
    if conflict:
        run.aggregate_results[0].score = 2.0
        other["evidence_payload_json"]["selected_candidates"][0]["score"] = 2.0
        digest = canonical_json_sha256(other["evidence_payload_json"])
        refs = run.runtime_config["daily_selection_evidence"]
        refs["artifact_hash_by_package"][PACKAGE] = other["artifact_hash"] = digest
        refs["evidence_ids_by_package"][PACKAGE] = other["evidence_id"] = f"dse_{digest[:16]}"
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
