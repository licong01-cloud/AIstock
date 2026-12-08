from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from backend.services.advisory_workbench.projection import daily_projection
from backend.services.advisory_workbench.recommendations import segments, value_segment
from backend.tests.advisory_historical_range.test_handoff_reference import sample
from backend.tests.advisory_model_first.test_advisory_feishu_sheets import payload
from backend.services.advisory_forward.notification_details import workbook_tables


def test_known_historical_observation_does_not_poison_active_changes_or_new_streak():
    versions, items, calendar = sample()
    prior_watch = dict(items[0], symbol='B', action='WATCH', item_state='WATCH', reason_code='ACCOUNT_NO_BUY_PLAN')
    entered = dict(items[1], symbol='B', action='ENTER', item_state='ACTIVE', reason_code='ACCOUNT_BUY_PLAN')
    rows, summary = daily_projection([items[1], entered], [items[0], prior_watch], prior_known=True)
    assert summary['comparison_known'] and summary['new'] == summary['continuing'] == 1
    assert {row['symbol']: row['change'] for row in rows} == {'A': 'CONTINUING', 'B': 'NEW'}
    segment = segments('p', 'next', versions, [*items, prior_watch, entered], calendar, ['B'])['B']
    assert segment['state'] == 'KNOWN' and segment['consecutive_days'] == 1
    assert segment['start_date'] == '2026-12-08'


def test_historical_base_is_known_without_current_factor_and_return_is_dated():
    versions, items, calendar = sample()
    segment = segments('p', 'next', versions, items, calendar, ['A'])['A']
    result = value_segment(segment, {'trade_date': '2026-12-08', 'price': 30}, {},
        datetime(2026, 12, 8, 12, tzinfo=ZoneInfo('Asia/Shanghai')),
        adjustments={('A', '2026-09-01'): 2}, verified_close=dict(
            trade_date='2026-12-07', close_price=11, adjustment_factor=2))
    assert result['base_price'] == 10
    assert result['return_bps'] == pytest.approx(1000)
    assert result['valuation_date'] == '2026-12-07'
    assert result['reason_code'] == 'REFERENCE_AT_LAST_VERIFIED_CLOSE'
    assert result['return_bps'] != (30/10-1)*10000  # No mixing today's price with yesterday's factor.


@pytest.mark.parametrize('point', [None, dict(trade_date='2026-12-09', close_price=11, adjustment_factor=2),
    dict(trade_date='2026-08-31', close_price=11, adjustment_factor=2),
    dict(trade_date='2026-12-07', close_price=11, adjustment_factor=None)])
def test_unproven_or_future_adjusted_mark_never_becomes_a_return(point):
    versions, items, calendar = sample()
    segment = segments('p', 'next', versions, items, calendar, ['A'])['A']
    result = value_segment(segment, {'trade_date': '2026-12-08', 'price': 30}, {},
        datetime(2026, 12, 8, 12, tzinfo=ZoneInfo('Asia/Shanghai')),
        adjustments={('A', '2026-09-01'): 2}, verified_close=point)
    assert result['base_price'] == 10 and result['return_bps'] is None
    assert result['reason_code'] == 'HISTORICAL_ADJUSTMENT_UNKNOWN'


def test_every_visible_table_hides_internal_versions_but_receipt_keeps_them():
    data = payload()
    tables = workbook_tables(data['detail_snapshot'])
    for _, cells in tables:
        assert all('名单版本' not in row and '绑定版本' not in row for row in cells)
    assert len(tables[-1][1][0]) == 17
    assert data['detail_snapshot']['programs'][0]['list_version_id'] == 'l1'


def test_historical_first_effective_day_uses_complete_official_weekend_calendar():
    from backend.services.advisory_historical_range.canonical import canonical_json_sha256
    versions, items, calendar = sample()
    prefix = versions[0]['historical_prefixes']['A']
    prefix['start_date'] = '2026-12-04'
    versions[0]['historical_prefixes_sha256'] = canonical_json_sha256(versions[0]['historical_prefixes'])
    calendar = [dict(cal_date=f'2026-12-{d:02}', is_trading=d not in {5, 6}) for d in range(4, 9)]
    result = segments('p', 'next', versions, items, calendar, ['A'])['A']
    assert result['start_date'] == '2026-12-04'  # Frozen price anchor is unchanged.
    assert result['first_effective_date'] == '2026-12-07'


def test_mobile_stale_valuation_is_explicit_and_correctable_for_the_whole_group():
    from backend.services.advisory_forward.notification_details import fingerprint
    from backend.services.advisory_forward.notification_presentation import mobile_card
    data = payload()
    row = data['detail_snapshot']['programs'][0]['cells'][2]
    row[11], row[13], row[15] = '+2.00%', '2026-11-20', '2026-11-19'
    snapshot = data['detail_snapshot']
    snapshot['sha256'] = fingerprint({k:v for k,v in snapshot.items() if k != 'sha256'})
    card = mobile_card(data, 'https://my.feishu.cn/sheets/doc1')
    assert card['config']['update_multi'] is True
    table = next(e for e in card['elements'] if e['tag'] == 'table')
    assert table['rows'][0]['v'].endswith('\n截至11-19')


def test_observation_candidates_are_not_quoted_or_exported_as_recommendations():
    from backend.tests.advisory_model_first.test_advisory_feishu_sheets import History, Returns, NOW, TARGET, ROSTER
    from backend.services.advisory_forward.notification_details import DetailSnapshotBuilder
    class WithObservation(History):
        def detail(self, *args, **kwargs):
            result = super().detail(*args, **kwargs)
            result['items'][0].update(membership='OBSERVATION', change='UNKNOWN')
            return result
    returns = Returns()
    snap = DetailSnapshotBuilder(WithObservation(), returns, lambda rows: rows).build(NOW, TARGET, ROSTER)
    assert len(snap['programs'][0]['cells']) == 3
    assert '000000.SZ' not in returns.batches[0]
