"""Publication entry and isolated DEV persistence of signal membership.

The DEV case writes only two small derived lists and rolls back its outer
transaction. It imports no production market data and sends no notification.
"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, timedelta
import json
import os
from pathlib import Path
from uuid import uuid4

import pytest

from backend.services.advisory_forward.service import _build_publication_list
from backend.services.advisory_program import (
    AdvisoryCandidate, AdvisoryMarketMark, AdvisoryProgram, AdvisoryReviewRun, _binding_from_program,
)
from backend.services.advisory_workbench.projection import daily_projection
from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY


def program(identity="unit_signal"):
    return AdvisoryProgram(program_id="advp_" + identity, program_name="BUG-2308 isolated acceptance",
        status="ENABLED", target_count=20, package_mode="single_package", package_ids=["pkg_test_signal"],
        package_weights={"pkg_test_signal": 1.0}, fusion_method=None, package_set_hash="1" * 64,
        fusion_policy_sha256=None, review_policy=dict(stop_loss_bps=800, time_stop_days=20,
            take_profit_bps=1800, take_profit_mode="trailing", trailing_stop_bps=700,
            rank_exit_threshold=40, rank_enter_threshold=20, rank_exit_confirm_days=2, daily_replacement_budget=5),
        review_policy_sha256="2" * 64, entry_price_basis="next_open_executable",
        exit_price_basis="next_open_executable", review_schedule={"frequency": "daily_after_close"},
        recommendation_policy_version=SIGNAL_RECOMMENDATION_POLICY)


def publication(p, *, decision, target, binding="advb_unit", previous=None, previous_items=(), paused=()):
    scores = [AdvisoryCandidate(symbol=f"{i:06d}.SZ", rank=i, score=1 / i) for i in range(1, 31)]
    marks = {c.symbol: AdvisoryMarketMark(symbol=c.symbol, trade_date=decision, signal_close=10,
                mark_price=10, next_open_executable=10, suspended=i in paused)
             for i, c in enumerate(scores, 1)}
    return _build_publication_list(program=p, binding_version_id=binding, review_run_id="review_" + p.program_id + str(target),
        target_trade_date=target, decision_as_of_trade_date=decision, selection_run_id="selection_" + p.program_id + str(target),
        candidates=scores, active_episodes=[], previous_list=previous, previous_items=list(previous_items),
        signal_market=marks)


def test_native_publication_keeps_twenty_members_and_six_paused_followups():
    p = program()
    before, rows = publication(p, decision=date(2026, 2, 4), target=date(2026, 2, 5))
    after, items = publication(p, decision=date(2026, 2, 5), target=date(2026, 2, 6),
                               previous=before, previous_items=rows, paused=range(1, 7))
    projected, summary = daily_projection([i.__dict__ for i in items], [i.__dict__ for i in rows], prior_known=True)
    assert after.active_count == summary["in_scope"] == 20
    assert summary["outside_pending"] == 6
    assert summary["unknown"] == 0
    assert after.summary_json["paused_tracking_count"] == 6
    assert after.summary_json["replacement_budget_used"] == 0
    assert sum(r["membership"] == "IN_SCOPE" and r["change"] == "NEW" for r in projected) == 6
    retry, retried = publication(p, decision=date(2026, 2, 5), target=date(2026, 2, 6),
                               previous=before, previous_items=rows, paused=range(1, 7))
    assert retry.list_version_id == after.list_version_id
    assert retry.summary_json == after.summary_json
    assert [i.list_item_id for i in retried] == [i.list_item_id for i in items]
    assert all(i.episode_id is None for i in items)  # No nonexistent account-history links.


def test_existing_live_program_uses_signal_rules_but_frozen_old_publication_keeps_legacy():
    from backend.services.advisory_forward.service import _frozen_program
    from backend.services.advisory_program import _program_from_row, program_to_dict
    old_payload = program_to_dict(program())
    old_payload.pop("recommendation_policy_version")
    live = _program_from_row({"program_payload_json": old_payload})
    assert live.recommendation_policy_version == SIGNAL_RECOMMENDATION_POLICY
    frozen = _frozen_program(live, old_payload)
    assert frozen.recommendation_policy_version == "advisory_recommendation_legacy_v1"


def test_missing_market_evidence_cannot_publish_an_empty_success():
    from backend.services.trading_core.errors import DataUnavailableError
    with pytest.raises(DataUnavailableError):
        _build_publication_list(program=program(), binding_version_id="b", review_run_id="r",
            target_trade_date=date(2026, 6, 4), decision_as_of_trade_date=date(2026, 6, 3),
            selection_run_id="s", candidates=[AdvisoryCandidate("000001.SZ", 1, score=1)],
            active_episodes=[], previous_list=None, previous_items=[], signal_market={})


def test_pending_reference_settlement_does_not_block_signal_publication():
    from datetime import datetime
    from types import SimpleNamespace
    from zoneinfo import ZoneInfo
    from backend.services.advisory_forward.service import AdvisoryForwardService

    p = program()
    runtime = object.__new__(AdvisoryForwardService)
    runtime.now_provider = lambda: datetime(2026, 6, 3, 17, tzinfo=ZoneInfo("Asia/Shanghai"))
    runtime.repository = SimpleNamespace(pending_settlements=lambda **kwargs: [dict(program_id=p.program_id)])
    runtime.program_service = SimpleNamespace(list_programs=lambda **kwargs: [p])
    runtime.calendar = SimpleNamespace(next_trading_day=lambda day, **kwargs: day + timedelta(days=1))
    runtime._settle = lambda row: {"status": "WAITING_DATA"}
    runtime._recover_pending_publications = lambda *args, **kwargs: None
    runtime._evaluate_mature_model_observations = lambda *args, **kwargs: None
    runtime._retry_one_model_observation = lambda *args, **kwargs: None
    runtime._publication_due = lambda now: True
    for name in ("_entry_price_after_baseline", "_entry_value_after_baseline", "_lstm_shadow_after_baseline",
                 "_sector_price_after_baseline"):
        setattr(runtime, name, lambda: {})
    sent = []
    runtime._publish = lambda *args, **kwargs: sent.append(args) or {"status": "PUBLISHED"}
    runtime._run_once()
    assert len(sent) == 1
    p = replace(p, recommendation_policy_version="advisory_recommendation_legacy_v1")
    sent.clear()
    runtime._run_once()
    assert sent == []


@pytest.mark.skipif(os.getenv("AISTOCK_ADVISORY_SIGNAL_DEV_VALIDATE") != "1",
                    reason="explicit isolated existing DEV transaction required")
def test_real_dev_two_publications_readback_exact_retry_and_rollback():
    import psycopg2
    from dotenv import dotenv_values
    from backend.services.advisory_forward.models import AdvisoryForwardRunV1
    from backend.services.advisory_forward.repository import AdvisoryForwardPGRepository
    from backend.services.advisory_program import AdvisoryProgramPGRepository

    values = dotenv_values("F:/Dev/AIstock/.env", interpolate=False)
    config = {k: values["TDX_DB_DEV_" + v] for k, v in
              [("host", "HOST"), ("port", "PORT"), ("dbname", "NAME"), ("user", "USER"), ("password", "PASSWORD")]}
    assert config["host"] in {"localhost", "127.0.0.1"} and int(config["port"]) == 5433
    assert "dev" in config["dbname"].lower()
    conn = psycopg2.connect(**config, connect_timeout=5)
    conn.autocommit = False
    p = program(uuid4().hex)
    binding = _binding_from_program(p, effective_from_trade_date=date.today())

    class OuterTransaction:
        def __getattr__(self, name):
            return getattr(conn, name)

        def commit(self):
            pass

        def rollback(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    @contextmanager
    def factory():
        yield OuterTransaction()

    repo = AdvisoryProgramPGRepository(conn_factory=factory)
    forward = AdvisoryForwardPGRepository(conn_factory=factory)
    saved = []
    try:
        repo.create_program_with_binding(p, binding)
        previous, previous_items = None, []
        for ordinal in range(2):
            decision = date.today() + timedelta(days=ordinal)
            target = decision + timedelta(days=1)
            version, items = publication(p, decision=decision, target=target, binding=binding.binding_version_id,
                previous=previous, previous_items=previous_items, paused=range(1, 7) if ordinal else ())
            run = AdvisoryReviewRun(version.review_run_id, p.program_id, binding.binding_version_id,
                                    target, "RUN", "SUCCEEDED", "db",
                                    selection_run_id=version.summary_json["selection_run_id"])
            attempt = forward.begin_attempt(AdvisoryForwardRunV1(p.program_id, p.version,
                binding.binding_version_id, decision, target))
            from backend.services.advisory_forward.service import _active_episode_state_hash
            payload = {"program_id": p.program_id, "list_version_id": version.list_version_id,
                       "active_episode_state_hash": _active_episode_state_hash([]),
                       "signal_state": version.summary_json["signal_state"], "acceptance": "BUG-2308 DEV ONLY"}
            args = dict(forward_run_id=attempt["forward_run_id"], expected_program_version=p.version,
                expected_binding_version_id=binding.binding_version_id, review_run=run, list_version=version,
                items=items, model_resolution={}, publication_payload=payload)
            committed = forward.commit_publication(**args)
            retry = forward.commit_publication(**args)
            assert committed["list_version_id"] == retry["list_version_id"] == version.list_version_id
            previous = repo.get_list_version(version.list_version_id)
            previous_items = repo.list_version_items(version.list_version_id)
            assert previous.active_count == 20
            assert previous.summary_json["signal_state"] == version.summary_json["signal_state"]
            assert len({i.list_item_id for i in previous_items}) == len(items)
            saved.append(dict(list_id=version.list_version_id, count=len(items), active=previous.active_count,
                              paused=version.summary_json["paused_tracking_count"]))
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM app.advisory_recommendation_list_version WHERE program_id=%s", (p.program_id,))
            assert cur.fetchone()[0] == 2
    finally:
        conn.rollback()
        conn.close()
    with psycopg2.connect(**config) as check, check.cursor() as cur:
        cur.execute("SELECT count(*) FROM app.advisory_program WHERE program_id=%s", (p.program_id,))
        assert cur.fetchone()[0] == 0
    output = os.getenv("AISTOCK_ADVISORY_SIGNAL_DEV_RECEIPT")
    if output:
        receipt = {"schema_version": "advisory_signal_dev_roundtrip_v1", "status": "PASS", "program_id": p.program_id,
                   "target": {k: config[k] for k in ("host", "port", "dbname")}, "lists": saved,
                   "exact_retry_duplicate_lists": 0, "model_calls": 0, "physical_commits": 0,
                   "independent_rollback_readback": "PASS", "source": str(Path(__file__).resolve())}
        with Path(output).open("x", encoding="utf-8") as stream:
            json.dump(receipt, stream, ensure_ascii=False, indent=2)
