from datetime import date
from decimal import Decimal
from enum import Enum
from types import SimpleNamespace as NS

import pytest

from backend.services.advisory_list_transition import AdvisoryTransitionEpisodeV1, SIGNAL_RECOMMENDATION_POLICY
from backend.services.advisory_program import AdvisoryProgram, AdvisoryProgramService, _binding_from_program
from backend.services.advisory_signal_policy import previous_signal_episodes
from backend.services.advisory_historical_range import live_handoff as handoff


class Action(Enum):
    HOLD = 'HOLD'
    WATCH = 'WATCH'


@pytest.fixture
def case(monkeypatch):
    service = AdvisoryProgramService(repository=object(), selection_service=object(),
        calendar_provider=object(), symbol_name_resolver=object(), universe_resolver=object())
    cfg = service._validated_config(program_name='test', package_mode='single_package',
        package_ids=['pkg'], target_count=10, package_weights=None, review_policy=None,
        entry_price_basis='next_open_executable', exit_price_basis='next_open_executable', review_schedule=None)
    program = AdvisoryProgram(program_id='p', status='ENABLED',
        recommendation_policy_version=SIGNAL_RECOMMENDATION_POLICY, **cfg)
    binding = _binding_from_program(program, effective_from_trade_date=date(2026, 12, 7))
    episodes = [AdvisoryTransitionEpisodeV1(episode_id='old-' + symbol, symbol=symbol,
        entry_signal_date=date(2026, 9, 1), effective_entry_date=date(2026, 9, 1),
        entry_price=21, entry_rank=1, current_rank=rank, current_score=score,
        holding_trading_days=days, weak_rank_confirm_days=1, return_bps=None,
        evidence={'advisory_signal_tracking': {'state': state, 'consecutive_days': days}})
        for symbol, rank, score, days, state in [('A', 1, 0.75, 31, 'ACTIVE'),
            ('B', 23, None, 44, 'PAUSED'), ('C', None, None, 28, 'EXIT_PENDING')]]
    snapshots = [NS(core=e, symbol=e.symbol, recommendation_state='ACTIVE',
        enter_decision_trade_date=e.entry_signal_date,
        mark_json={'signal_tracking': e.evidence['advisory_signal_tracking'],
            'current_adjustment_factor': '2', 'recommendation_anchor': '21'}) for e in episodes]
    items = [NS(symbol=e.symbol, rank=e.current_rank,
        score=Decimal(str(e.current_score)) if e.current_score is not None else None,
        action=Action.HOLD if e.symbol == 'A' else Action.WATCH,
        reason_codes=('HOLD' if e.symbol == 'A' else 'RECOMMENDATION_PAUSED',)) for e in episodes]
    receipt = NS(range_run_id='run', day_run_id='day', terminal_status='COMPLETE',
        episode_snapshots=snapshots, items=items,
        list_version=NS(target_count=10, active_count=1, list_version_id='old-list', list_content_hash='a' * 64))
    readback = NS(receipt=receipt, decision_trade_date=date(2026, 12, 4),
        receipt_ref=NS(semantic_content_hash='b' * 64,
            model_dump=lambda **_: {'semantic_content_hash': 'b' * 64}))
    frozen = NS(selection_input_source_plan={'days': [{'decision_date': '2026-12-04'}]},
        program_config={'recommendation_policy_version': SIGNAL_RECOMMENDATION_POLICY},
        package_id='pkg', manifest_sha256='c' * 64, frozen_program_hash='d' * 64)
    monkeypatch.setattr(handoff, '_core_episode', lambda e: e.core)
    return readback, frozen, program, binding, episodes


def test_native_live_reader_restores_all_historical_states_and_counters(case):
    readback, frozen, program, binding, original = case
    version, items, review, payload = handoff.publication(readback, frozen, program, binding)
    restored = previous_signal_episodes(version, items, [])
    assert [(e.symbol, e.entry_signal_date, e.holding_trading_days, e.current_rank, e.current_score,
        e.entry_price, e.return_bps, e.evidence['advisory_signal_tracking']) for e in restored] == [
        (e.symbol, e.entry_signal_date, e.holding_trading_days, e.current_rank, e.current_score,
         e.entry_price / 2, e.return_bps, e.evidence['advisory_signal_tracking']) for e in original]
    assert version.active_count == 1 and version.waiting_count == 2
    assert version.trade_date == date(2026, 12, 7)
    assert payload['decision_as_of_trade_date'] == '2026-12-04'
    assert payload['target_trade_date'] == '2026-12-07'
    assert [i.item_state for i in items] == ['ACTIVE', 'WAITING', 'WAITING']
    assert [i.rank for i in items] == [1, 23, None]
    assert [i.score for i in items] == [0.75, None, None]
    assert all(i.entry_price is None and i.exit_price is None for i in items)
    assert review.data_source == 'HISTORICAL_STATE_HANDOFF'
    assert payload['historical_handoff']['reference_execution_status'] == 'UNKNOWN_NOT_BROKER_EXECUTION'


@pytest.mark.parametrize('change', ['date', 'count', 'policy', 'membership', 'duplicate'])
def test_handoff_rejects_incompatible_or_incomplete_source(case, change):
    r, f, p, b, _ = case
    if change == 'date':
        r.decision_trade_date = date(2026, 12, 3)
    elif change == 'count':
        r.receipt.list_version.target_count = 20
    elif change == 'policy':
        f.program_config['recommendation_policy_version'] = 'legacy'
    elif change == 'membership':
        r.receipt.list_version.active_count = 2
    else:
        r.receipt.episode_snapshots.append(r.receipt.episode_snapshots[0])
    with pytest.raises(ValueError):
        handoff.publication(r, f, p, b)


def test_handoff_baseline_identifiers_are_deterministic(case):
    r, f, p, b, _ = case
    first = handoff.publication(r, f, p, b)
    second = handoff.publication(r, f, p, b)
    assert first[0].list_version_id == second[0].list_version_id
    assert first[0].summary_json == second[0].summary_json
