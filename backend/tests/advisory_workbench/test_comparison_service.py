from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, datetime
from threading import Event, Lock

import pytest

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_workbench import comparison_service, stitched_comparison
from backend.services.advisory_workbench.comparison_cache import ComparisonCache
from backend.services.advisory_workbench.comparison_service import ComparisonService
from backend.services.advisory_workbench.comparison_tracking import tracking_metrics
from backend.services.advisory_workbench.comparison_market import Market
from backend.services.advisory_workbench.projection import WorkbenchError
from backend.services.advisory_workbench.quotes import CN
from backend.tests.advisory_workbench.test_comparison_metrics import build_market, items, version


class Repo:
    def __init__(self):
        self.versions = [version(pid='p'), version(pid='q')]

    @contextmanager
    def transaction(self):
        yield self

    def programs(self, _):
        return [dict(program_id=p, program_name=p) for p in ('p', 'q')]

    def active_bindings(self, ids):
        return [dict(program_id=p, binding_version_id='b', package_ids=[]) for p in ids]

    def calendar(self, *_):
        return build_market()['calendar']

    def versions_many(self, ids, start, end):
        return [v for v in self.versions if v['program_id'] in ids and str(start) <= v['trade_date'] <= str(end)]

    def items_many(self, ids):
        return [r for v in self.versions if v['list_version_id'] in ids for r in items(v)]

    def rows(self, sql, params):
        assert 'latest.effective_entry_date BETWEEN %s AND %s' in sql and len(params) == 4
        return []


class Reader:
    def load(self, **kwargs):
        assert kwargs['end'] == kwargs['cutoff']
        raw = build_market()
        raw['prices'] = [r for r in raw['prices'] if r['trade_date'] <= kwargs['cutoff']]
        raw['benchmark'] = [r for r in raw['benchmark'] if r['trade_date'] <= kwargs['cutoff']]
        return raw


def service(repo=None):
    return ComparisonService(repo or Repo(), Reader(), ComparisonCache(),
                             lambda: datetime(2026, 10, 12, 16, tzinfo=CN))


ARGS = dict(period='CUSTOM', start='2026-10-01', end='2026-10-05', buy_bps=0, sell_bps=0)


def test_common_dates_original_published_holds_and_lazy_curve_share_identity():
    svc = service()
    result = svc.get(**ARGS)
    assert result['common_count'] == 1
    assert 'series' not in result
    assert all(r['fixed_5td']['net']['avg_return_bps'] == pytest.approx(1000) for r in result['items'])
    assert all(r['coverage']['original_slots'] == 2 for r in result['items'])
    curve = svc.get(series=True, **ARGS)
    assert curve['source_version'] == result['source_version']
    assert curve['series'][0]['nav'][0][1] == 1


@pytest.mark.parametrize('source', ['FORWARD', 'REPLAY', 'ALL'])
@pytest.mark.parametrize('sample', ['OWN', 'COMMON'])
def test_multi_binding_report_matches_original_scans_with_blocked_holds(monkeypatch, source, sample):
    class MixedRepo(Repo):
        def __init__(self):
            self.versions = [dict(version(pid=pid), binding_version_id=bid, source=kind,
                                  list_version_id=f'{pid}-{bid}-{kind}')
                             for pid, bid, kind in [('q', 'b', 'FORWARD'), ('p', 'b', 'FORWARD'),
                                                    ('p', 'old', 'REPLAY'), ('q', 'b', 'UNKNOWN')]]

        def items_many(self, ids):
            return [dict(row, binding_version_id=v['binding_version_id'])
                    for v in self.versions if v['list_version_id'] in ids for row in items(v)]

        def rows(self, sql, params):
            return [dict(program_id=pid, binding_version_id=bid, source=kind, symbol='A',
                         effective_entry_date='2026-10-01', episode_status='ACTIVE')
                    for pid, bid, kind in [('q', None, 'UNKNOWN'), ('p', 'old', 'REPLAY'),
                                           ('p', 'b', 'FORWARD'), ('p', 'old', 'UNKNOWN')]]

    class BlockedReader(Reader):
        def load(self, **kwargs):
            raw = super().load(**kwargs)
            raw['suspended'].add(('A', date(2026, 10, 1)))
            first_b = next(r for r in raw['prices'] if r['symbol'] == 'B' and str(r['trade_date']) == '2026-10-01')
            first_b.update(open_li=12000, low_li=12000)
            return raw

    svc = service(MixedRepo())
    svc.market_reader = BlockedReader()
    filters = dict(ARGS, now=svc.clock(), binding='ALL', source=source, sample=sample)
    actual = svc.build(**filters)
    keys = [('p', 'b'), ('p', 'old'), ('q', 'b')]
    assert [(r['program_id'], r['binding_version_id']) for r in actual['items']] == keys
    assert [r['coverage']['unverified_origin_episode_count'] for r in actual['items']] == [1, 1, 1]
    if source == 'FORWARD':
        assert actual['items'][0]['coverage']['cash_slots'] == 2
        assert actual['items'][1]['portfolio']['status'] == 'NOT_EVALUATED'
        assert actual['items'][2]['portfolio']['reason'] == 'PUBLICATION_SOURCE_UNKNOWN'

    def scan_versions(rows):
        return {(p, b): [r for r in rows if r['program_id'] == p and r['binding_version_id'] == b] for p, b in keys}

    def scan_tracking(rows, selected):
        entered = {(p, b): [r for r in rows if r['program_id'] == p and r.get('binding_version_id') == b
                            and (selected == 'ALL' or r['source'] == selected)] for p, b in keys}
        unverified = {p: sum(r['program_id'] == p and (not r.get('binding_version_id') or r['source'] == 'UNKNOWN')
                             for r in rows) for p in ('p', 'q')}
        return entered, unverified

    monkeypatch.setattr(comparison_service, '_publications_by_arm', scan_versions)
    monkeypatch.setattr(comparison_service, '_tracking_by_arm', scan_tracking)
    assert actual == svc.build(**filters)


@pytest.mark.parametrize('period,start,published', [('5', '2026-10-08', 2), ('10', '2026-10-01', 3)])
def test_short_periods_count_market_sessions_and_keep_unmatured_targets(period, start, published):
    class WeekdayRepo(Repo):
        def calendar(self, *_):
            return [dict(r, is_trading=r['cal_date'].weekday() < 5) for r in build_market(24)['calendar']]

    class WeekdayReader:
        def load(self, **kw):
            raw = build_market(24)
            raw['calendar'] = kw['calendar']
            raw['prices'] = [r for r in raw['prices'] if r['trade_date'] <= kw['cutoff']]
            raw['benchmark'] = [r for r in raw['benchmark'] if r['trade_date'] <= kw['cutoff']]
            return raw

    repo = WeekdayRepo()
    repo.versions = [version(day=day, pid=pid) for day in ('2026-10-01', '2026-10-08', '2026-10-14') for pid in ('p', 'q')]
    svc = ComparisonService(repo, WeekdayReader(), ComparisonCache(),
        lambda: datetime(2026, 10, 14, 16, tzinfo=CN))
    summary = svc.get(period=period)
    assert summary['range'] == dict(start=start, end='2026-10-14', period=period)
    for row in summary['items']:
        assert row['coverage']['published_count'] == published
        assert row['coverage']['mature_count'] == published - 1
        assert row['coverage']['status_counts']['IMMATURE'] == 1
    assert svc.get(period=period, series=True)['source_version'] == summary['source_version']


@pytest.mark.parametrize('period', ['5', '10', '20', '60', 'CUSTOM'])
def test_stitched_seven_packages_use_one_cohort_per_target_and_report_real_gaps(monkeypatch, period):
    fixture = build_market(84)
    days = [str(row['cal_date']) for row in fixture['calendar'][:80]]
    ids = [f'p{i}' for i in range(7)]
    first_indices = dict(zip(ids, [25, 30, 32, 45, 55, 60, 78], strict=True))
    cut = days[-1]
    # Native overlap for each plan is intentional. One gap after activation
    # stays missing although a historical list also exists for that date.
    gap = days[74]
    handoff_day = days[73]

    class StitchRepo(Repo):
        def __init__(self):
            self.versions = [
                version(day, pid) for pid in ids for day in days[first_indices[pid]:]
                if (pid, day) != (ids[0], gap)
            ]
            self.legacy = version(days[21], ids[0])
            self.legacy.update(list_version_id='legacy', source='REPLAY')
            self.versions.append(self.legacy)
            prefixes = {'evidence': 'verified immutable list chain'}
            self.versions.append(dict(version(handoff_day, ids[-1]), source='UNKNOWN',
                version_status='PUBLISHED', declared_data_source='HISTORICAL_STATE_HANDOFF',
                historical_prefixes=prefixes, historical_prefixes_sha256=canonical_json_sha256(prefixes)))

        def programs(self, _):
            return [dict(program_id=pid, program_name=pid) for pid in ids]

        def calendar(self, *_):
            return fixture['calendar']

        def first_forward_dates(self, _):
            return {pid: days[idx] for pid, idx in first_indices.items()}

        def rows(self, sql, params):
            if sql == stitched_comparison.LIST_SQL:
                return [
                    dict(range_run_id=pid, decision_trade_date=day, list_version_id=f'{pid}-archive-{day}',
                         active_count=2, entered_count=0, held_count=2, list_content_hash='archive-hash')
                    for pid in params[0] for day in days[:-1]
                ]
            if sql == stitched_comparison.ACTIVITY_ITEMS_SQL:
                return [dict(list_version_id=lid, symbol=symbol, action='HOLD', rank=i)
                        for lid in params[0] for i, symbol in enumerate(('A', 'B'), 1)]
            return super().rows(sql, params)

    monkeypatch.setattr(comparison_service, 'eligible_runs', lambda *_: {
        pid: [dict(range_run_id=pid, completed_day_count=len(days) - 1,
                   source_plan={'routes': [dict(decision_date=day) for day in days[:-1]]})]
        for pid in ids
    })
    reader = type('FixtureReader', (), {'load': lambda self, **kw: fixture})()
    svc = ComparisonService(StitchRepo(), reader, ComparisonCache(),
                            lambda: datetime.combine(date.fromisoformat(cut), datetime.min.time(), tzinfo=CN).replace(hour=16))
    custom = dict(start=days[20], end=cut) if period == 'CUSTOM' else {}
    reports = svc.get(period=period, source='STITCHED', **custom)
    forward = svc.get(period=period, source='FORWARD', **custom)
    series = svc.get(period=period, source='STITCHED', series=True, **custom)
    assert forward['status'] == 'NO_COMPARABLE_SAMPLE'
    assert reports['status'] == 'READY'
    expected_days = [d for d in days if reports['range']['start'] <= d <= cut]
    assert reports['common_dates'] == [d for d in expected_days if d <= days[-5] and d != gap]
    assert reports['common_count'] == len(reports['common_dates'])
    assert series['source_version'] == reports['source_version']
    assert series['common_dates'] == reports['common_dates']
    for row in reports['items']:
        idx = first_indices[row['program_id']]
        coverage = row['coverage']
        n_hist = sum(day < days[idx] for day in expected_days)
        assert coverage['source_counts'] == {
            'HISTORICAL_RANGE': n_hist,
            'FORWARD': len(expected_days) - n_hist - int(row['program_id'] == ids[0] and gap in expected_days),
        }
        assert coverage['compared_count'] == reports['common_count']
        assert coverage['historical_run_ids'] == ([row['program_id']] if n_hist else [])
    assert reports['items'][0]['coverage']['missing_publication_dates'] == ([gap] if gap in expected_days else [])
    if gap in expected_days:
        assert reports['items'][0]['portfolio']['unknown_from'] == gap
        assert reports['items'][0]['portfolio']['reason'] == 'PUBLICATION_MISSING_IN_SCOPE'
    if handoff_day in expected_days:
        assert handoff_day in reports['common_dates']
        assert reports['items'][-1]['portfolio']['status'] == 'READY'
        assert reports['items'][-1]['coverage']['source_excluded_date_count'] == 0
    assert reports['common_excluded_arm_count'] == 0


@pytest.mark.parametrize('problem', ['tampered_hash', 'ordinary_unknown', 'duplicate_header'])
def test_unverified_handoff_cannot_be_replaced_by_an_archive(problem):
    prefixes = {'evidence': 'verified immutable list chain'}
    header = dict(version(), version_status='PUBLISHED', source='UNKNOWN',
                  declared_data_source='HISTORICAL_STATE_HANDOFF', historical_prefixes=prefixes,
                  historical_prefixes_sha256=canonical_json_sha256(prefixes))
    headers = [header]
    if problem == 'tampered_hash':
        header['historical_prefixes_sha256'] = 'tampered'
    elif problem == 'ordinary_unknown':
        header['declared_data_source'] = None
    else:
        headers.append(dict(header, list_version_id='other-header'))
    historical = dict(version(), list_version_id='archive-version', source='HISTORICAL_RANGE')
    assert stitched_comparison.resolve_handoff_collisions(headers, [historical]) == (headers, [])


def test_stitched_portfolio_keeps_the_first_exit_failure_across_later_gaps():
    class ExitFailureReader(Reader):
        def load(self, **kwargs):
            raw = super().load(**kwargs)
            row = next(r for r in raw['prices'] if r['symbol'] == 'A' and str(r['trade_date']) == '2026-10-05')
            row['down_limit'] = 11
            return raw

    repo = Repo()
    repo.versions = [version(f'2026-10-0{day}', pid) for day in range(1, 6) for pid in ('p', 'q')]
    repo.versions.append(dict(version('2026-10-07'), source='UNKNOWN'))
    svc = ComparisonService(repo, ExitFailureReader(), ComparisonCache(),
                            lambda: datetime(2026, 10, 12, 16, tzinfo=CN))
    result = svc.get(**{**ARGS, 'end': '2026-10-08'}, source='STITCHED')
    assert result['items'][0]['portfolio']['reason'] == 'EXIT_NOT_EXECUTABLE'
    assert result['items'][0]['portfolio']['unknown_from'] == '2026-10-05'
    assert result['items'][0]['benchmark_portfolio']['reason'] == 'PUBLICATION_MISSING_IN_SCOPE'
    assert result['items'][0]['benchmark_portfolio']['unknown_from'] == '2026-10-06'


def test_empty_common_never_ranks_different_periods_and_own_is_explicit():
    repo = Repo()
    repo.versions[1]['trade_date'] = '2026-10-02'
    svc = service(repo)
    result = svc.get(**ARGS)
    assert result['status'] == 'NO_COMPARABLE_SAMPLE'
    assert all(r['fixed_5td']['net']['avg_return_bps'] is None for r in result['items'])
    own = svc.get(**ARGS, sample='OWN')
    assert own['filters']['sample'] == 'OWN' and own['items'][0]['coverage']['compared_count'] == 1


def test_same_day_duplicate_versions_are_conflicts_not_overwritten():
    repo = Repo()
    repo.versions.append({**repo.versions[0], 'list_version_id': 'duplicate'})
    result = service(repo).get(**ARGS, sample='OWN')
    assert result['items'][0]['coverage']['status_counts'] == {'DUPLICATE_PUBLICATION': 2}
    assert result['items'][0]['fixed_5td']['net']['avg_return_bps'] is None
    assert result['items'][0]['portfolio']['status'] == 'UNKNOWN'


def test_selected_end_prevents_maturity_lookahead_and_future_tracking():
    result = service().get(**{**ARGS, 'end': '2026-10-04'})
    assert result['items'][0]['coverage']['status_counts'] == {'IMMATURE': 1}
    assert result['items'][0]['fixed_5td']['net']['sample_count'] == 0
    assert result['range']['end'] == '2026-10-04'
    with pytest.raises(WorkbenchError, match='开始和结束'):
        service().get(period='CUSTOM')


def test_tracking_exit_open_limit_down_is_not_a_fill_or_zero_return():
    raw = build_market()
    raw['prices'][4].update(open_li=8000, down_limit=8)
    row = dict(symbol='A', effective_entry_date='2026-10-01', effective_exit_date='2026-10-05',
               episode_status='EXITED', entry_price_basis='next_open_executable', exit_price_basis='next_open_executable')
    result = tracking_metrics([row], Market(raw), '2026-10-01', '2026-10-05', dict(buy_cost_bps=0, sell_cost_bps=0))
    assert result['gross']['sample_count'] == 0 and result['pending_exit_count'] == 1
    invalid = dict(row, effective_entry_date='2026-10-05', effective_exit_date='2026-10-03')
    result = tracking_metrics([invalid], Market(raw), '2026-10-01', '2026-10-05', dict(buy_cost_bps=0, sell_cost_bps=0))
    assert result['gross']['sample_count'] == 0 and result['floating_gross']['sample_count'] == 0
    assert result['missing_mark_count'] == 1


def test_cache_singleflight_ttl_force_refresh_and_capacity():
    now = [0]
    cache = ComparisonCache(ttl=10, capacity=2, clock=lambda: now[0])
    entered, release, lock = Event(), Event(), Lock()
    count = [0]

    def build():
        with lock:
            count[0] += 1
        entered.set()
        assert release.wait(2)
        return count[0]

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(cache.get, 'x', build) for _ in range(6)]
        assert entered.wait(2)
        release.set()
        assert [f.result() for f in futures] == [1] * 6
    assert cache.get('x', build) == 1
    assert cache.get('x', build, force=True) == 2
    now[0] = 11
    assert cache.get('x', build) == 3
    cache.get('y', lambda: 4)
    cache.get('z', lambda: 5)
    assert len(cache.values) == 2 and 'x' not in cache.values


def test_curve_downsampling_keeps_extrema_and_unknown_boundary():
    rows = [dict(date=str(i), nav=1.0) for i in range(4000)]
    rows[750]['nav'] = 2
    rows[751]['nav'] = .5
    for row in rows[3000:]:
        row['nav'] = None
    result = ComparisonService.downsample(rows)
    assert len(result) <= 800
    assert ['750', 2] in result and ['751', .5] in result and ['3000', None] in result


def test_refresh_observes_price_revision_without_max_date_change():
    class Revised(Reader):
        close = 11000

        def load(self, **kwargs):
            raw = super().load(**kwargs)
            for row in raw['prices']:
                if str(row['trade_date']) == '2026-10-05':
                    row['close_li'] = self.close
            return raw
    reader = Revised()
    svc = service()
    svc.market_reader = reader
    old = svc.get(**ARGS)
    reader.close = 10000
    assert svc.get(**ARGS)['source_version'] == old['source_version']
    new = svc.get(force_refresh=True, **ARGS)
    assert new['source_version'] != old['source_version']
    assert new['items'][0]['fixed_5td']['net']['avg_return_bps'] == 0


def test_tracking_preserves_raw_price_basis_separate_from_fixed_adjusted_basis():
    raw = build_market()
    for row in raw['prices']:
        if str(row['trade_date']) == '2026-10-05':
            row.update(close_li=5000, adj_factor=2, down_limit=4, low_li=4500)
    row = dict(symbol='A', effective_entry_date='2026-10-01', effective_exit_date='2026-10-05',
               episode_status='EXITED', entry_price_basis='next_open_executable', exit_price_basis='next_close')
    result = tracking_metrics([row], Market(raw), '2026-10-01', '2026-10-05', dict(buy_cost_bps=0, sell_cost_bps=0))
    assert result['gross']['avg_return_bps'] == -5000


def test_no_publication_in_selected_source_is_not_zero_return_and_is_not_a_missing_publication():
    repo = Repo()
    repo.versions[0]['source'] = 'REPLAY'
    result = service(repo).get(**ARGS, source='STITCHED')
    p = result['items'][0]
    assert p['coverage']['source_excluded_date_count'] == 1
    assert p['coverage']['missing_publication_count'] == 4
    assert p['portfolio']['status'] == 'NOT_EVALUATED' and p['portfolio']['total_return_bps'] is None
    assert p['portfolio']['reason'] == 'NO_PUBLICATIONS_IN_SCOPE'
    assert p['portfolio']['unknown_from'] is None
    assert p['benchmark_portfolio']['unknown_from'] is None


def test_unknown_publication_source_cannot_hide_duplicate_identity_or_be_cash():
    repo = Repo()
    repo.versions.append(dict(repo.versions[0], list_version_id='unknown', source='UNKNOWN'))
    p = service(repo).get(**ARGS, sample='OWN')['items'][0]
    assert p['coverage']['status_counts'] == {'PUBLICATION_SOURCE_UNKNOWN': 1}
    assert p['fixed_5td']['net']['avg_return_bps'] is None
    assert p['portfolio']['status'] == 'UNKNOWN' and p['portfolio']['total_return_bps'] is None
