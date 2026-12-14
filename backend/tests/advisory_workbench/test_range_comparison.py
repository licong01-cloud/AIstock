from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from backend.services.advisory_workbench.projection import WorkbenchError
from backend.services.advisory_workbench.range_comparison import build_report, selection


def run(rid, **overrides):
    return dict(dict(range_run_id=rid, package_id=rid, source_program_id=None,
                     research_program_id='research-' + rid, source_binding_version_id=None,
                     dataset_sha256='s', ordered_trade_dates_hash='grid', list_semantics_hash='list',
                     selection_semantics_hash='selection', start_trade_date=date(2026, 1, 9),
                     end_trade_date=date(2026, 1, 12), trade_date_count=2, completed_day_count=1), **overrides)


@pytest.mark.parametrize('override', [dict(dataset_sha256=None), dict(dataset_sha256='different'),
                                     dict(ordered_trade_dates_hash='different'), dict(list_semantics_hash='old'),
                                     dict(package_id='a')])
def test_rejects_incompatible_or_duplicate_runs(override):
    with pytest.raises(WorkbenchError):
        selection([run('a'), run('b', **override)], ['a', 'b'])


def report(*, bad_count=False, missing_quote=False):
    runs = [run('a', completed_day_count=2), run('b')]
    friday = runs[0]['start_trade_date']
    dates = [friday + timedelta(days=i) for i in range(12)]
    calendar = [dict(cal_date=d, is_trading=d.weekday() < 5) for d in dates]
    lists = [dict(range_run_id=rid, decision_trade_date=dates[n], list_version_id=rid + str(n),
                  entered_count=1, held_count=0, active_count=2 if bad_count else 1)
             for rid, n in [('a', 0), ('a', 3), ('b', 0)]]
    items = [dict(list_version_id=v['list_version_id'], symbol=v['range_run_id'], action='ENTER') for v in lists]
    repo = SimpleNamespace(calendar=lambda start, end: calendar,
                           rows=lambda sql, args: items if 'list_item' in sql else lists)

    def load(**kw):
        assert ('a', str(friday)) not in kw['observations']
        assert ('a', str(dates[3])) in kw['observations']
        prices = [dict(symbol=s, trade_date=d, open_li=10000, close_li=11000 if d == dates[7] else 10000,
                       low_li=9000, high_li=12000, adj_factor=1, up_limit=12, down_limit=8)
                  for s in ('a', 'b') for d in dates if not (missing_quote and s == 'b' and d == dates[7])]
        return dict(calendar=calendar, prices=prices, suspended=set(),
                    benchmark=[dict(trade_date=d, open=100, close=101) for d in dates])

    return build_report(repo, SimpleNamespace(load=load), runs, dates[-1])


def test_partial_run_compares_only_shared_day_from_next_session_open():
    result = report()
    assert result['common_days'] == 1
    full, partial = result['items']
    assert [r['own']['net']['sample_count'] for r in (full, partial)] == [2, 1]
    expected = (1.1 * (1 - .000595) / (1 + .000095) - 1) * 10000
    for row in result['items']:
        assert row['common']['net']['avg_return_bps'] == pytest.approx(expected)
        assert row['common']['excess']['avg_return_bps'] == pytest.approx(expected - 100)


def test_missing_quote_preserves_unknown_and_excludes_common_date():
    result = report(missing_quote=True)
    assert result['common_days'] == 0
    assert result['items'][1]['own']['net']['avg_return_bps'] is None
    assert result['items'][1]['own']['status_counts'] == {'UNKNOWN': 1}


def test_short_list_fails_checked_header_count():
    with pytest.raises(WorkbenchError, match='计数'):
        report(bad_count=True)
