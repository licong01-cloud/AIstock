from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from backend.services.advisory_historical_range.canonical import canonical_json_sha256 as sha
from backend.services.advisory_workbench.recommendations import segments, value_segment
from backend.tests.advisory_historical_range.test_live_handoff import case  # noqa: F401


def sample():
    prefix = {'schema_version': 'advisory_historical_recommendation_prefix_v1',
        'start_date': '2026-09-01', 'consecutive_days': 32, 'normalized_anchor': '20',
        'source_factor': '2', 'source_cutoff': '2026-12-04', 'source_receipt_hash': 'a' * 64}
    inherited = {'A': prefix}
    versions = [dict(list_version_id='first', program_id='p', binding_version_id='b',
        trade_date='2026-12-07', version_status='PUBLISHED', previous_list_version_id=None,
        historical_prefixes=inherited, historical_prefixes_sha256=sha(inherited)),
        dict(list_version_id='next', program_id='p', binding_version_id='b',
        trade_date='2026-12-08', version_status='PUBLISHED', previous_list_version_id='first')]
    items = [dict(list_version_id=v['list_version_id'], program_id='p', binding_version_id='b',
        symbol='A', action='HOLD', item_state='ACTIVE') for v in versions]
    calendar = [dict(cal_date='2026-12-07', is_trading=True), dict(cal_date='2026-12-08', is_trading=True)]
    return versions, items, calendar


def test_historical_tenure_is_added_without_loading_historical_lists():
    versions, items, calendar = sample()
    result = segments('p', 'next', versions, items, calendar, ['A'])['A']
    assert result['state'] == 'KNOWN'
    assert result['start_date'] == '2026-09-01'
    assert result['consecutive_days'] == 33


@pytest.mark.parametrize('price,factor', [(11, 2), (5.5, 4)])
def test_adjusted_return_survives_split_and_matches_original_historical_basis(price, factor):
    versions, items, calendar = sample()
    segment = segments('p', 'next', versions, items, calendar, ['A'])['A']
    value = value_segment(segment, {'trade_date': '2026-12-07', 'price': price}, {},
        datetime(2026, 12, 8, 8, 30, tzinfo=ZoneInfo('Asia/Shanghai')),
        adjustments={('A', '2026-12-07'): factor, ('A', '2026-09-01'): 2})
    assert value['consecutive_days'] == 33
    assert value['return_bps'] == pytest.approx(1000)
    assert value['base_price'] == pytest.approx(10)  # Original anchor price, not rebased after a split.
    assert value['reason_code'] is None


def test_missing_adjustment_stays_unknown():
    versions, items, calendar = sample()
    segment = segments('p', 'next', versions, items, calendar, ['A'])['A']
    value = value_segment(segment, {'trade_date': '2026-12-07', 'price': 11}, {},
        datetime(2026, 12, 8, 8, 30, tzinfo=ZoneInfo('Asia/Shanghai')))
    assert value['return_bps'] is None
    assert value['reason_code'] == 'HISTORICAL_ADJUSTMENT_UNKNOWN'


def test_changed_historical_prefix_hash_is_rejected():
    versions, items, calendar = sample()
    versions[0]['historical_prefixes']['A']['consecutive_days'] = 300
    result = segments('p', 'next', versions, items, calendar, ['A'])['A']
    assert result['state'] == 'UNKNOWN'
    assert result['reason_code'] == 'HISTORICAL_PREFIX_INVALID'


def test_normal_live_lists_keep_the_existing_open_price_semantics():
    versions, items, calendar = sample()
    versions[0].pop('historical_prefixes')
    versions[0].pop('historical_prefixes_sha256')
    result = segments('p', 'next', versions, items, calendar, ['A'])['A']
    assert result['start_date'] == '2026-12-07' and result['consecutive_days'] == 2
    assert 'historical_reference' not in result
    value = value_segment(result, {'trade_date': '2026-12-07', 'price': 11},
        {('A', '2026-12-07'): {'open_price': 10}},
        datetime(2026, 12, 8, 8, 30, tzinfo=ZoneInfo('Asia/Shanghai')))
    assert value['return_bps'] == pytest.approx(1000)
    assert value['price_basis'] == 'RAW_CNY'


def test_live_core_entry_price_is_rebased_without_changing_the_source_reference(request):
    from backend.services.advisory_historical_range import live_handoff
    r, f, p, b, original = request.getfixturevalue('case')
    version, _, _, _ = live_handoff.publication(r, f, p, b)
    state = version.summary_json['signal_state']['episodes'][0]
    assert float(state['entry_price']) == pytest.approx(10.5)
    assert original[0].entry_price == 21
    assert version.summary_json['historical_recommendation_prefixes']['A']['normalized_anchor'] == '21'


def test_only_verified_handoff_can_link_to_forward_changes():
    from backend.services.advisory_workbench.history import linked_signal_sources
    versions, _, _ = sample()
    versions[0]['source'] = 'UNKNOWN'
    versions[1]['source'] = 'FORWARD'
    assert linked_signal_sources(*versions)
    versions[0]['historical_prefixes']['A']['consecutive_days'] = 300
    assert not linked_signal_sources(*versions)
