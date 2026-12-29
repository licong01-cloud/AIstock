from datetime import date, timedelta
from math import sqrt
from statistics import correlation, mean, stdev
from unittest.mock import Mock

import pytest

from backend.services.advisory_historical_range.program_performance import cost_contract
from backend.services.advisory_workbench.comparison_market import Market
from backend.services.advisory_workbench.comparison_portfolio import reference_portfolio
from backend.services.advisory_workbench.range_portfolio_comparison import (
    benchmark_nav, common_window, correlation_matrix, list_driven_reference_nav, portfolio_metrics,
    reference_observations,
)


def market_fixture(count=5, *, suspended=(), overrides=None):
    beginning = date(2026, 1, 5)
    calendar = []
    days = []
    while len(days) < count:
        day = beginning + timedelta(days=len(calendar))
        calendar.append({'cal_date': day, 'is_trading': day.weekday() < 5})
        if day.weekday() < 5:
            days.append(day.isoformat())
    overrides = overrides or {}
    prices = []
    for symbol in ('A', 'B', 'C'):
        for day in days:
            if (symbol, day) in suspended:
                continue
            prices.append(dict(symbol=symbol, trade_date=day, open_li=100000, close_li=100000,
                               low_li=99000, high_li=101000, adj_factor=1, up_limit=110, down_limit=90))
            prices[-1].update(overrides.get((symbol, day), {}))
    index = [dict(trade_date=day, open=100, close=100 + i) for i, day in enumerate(days)]
    return Market(dict(calendar=calendar, prices=prices, suspended=suspended, benchmark=index)), days


def lists(days, actions):
    versions, items = [], {}
    for day, roster in zip(days, actions, strict=True):
        versions.append(dict(list_version_id=day, trade_date=day, program_id='P', binding_version_id='B',
                             active_count=sum(action != 'EXIT' for _, action in roster),
                             entered_count=sum(action == 'ENTER' for _, action in roster),
                             held_count=sum(action == 'HOLD' for _, action in roster),
                             exit_count=sum(action == 'EXIT' for _, action in roster), waiting_count=0))
        items[day] = [dict(list_version_id=day, symbol=symbol, action=action, reason_codes_json=[],
                           item_state='EXITED' if action == 'EXIT' else 'ACTIVE',
                           program_id='P', binding_version_id='B') for symbol, action in roster]
    return versions, items


def test_list_driven_cash_cost_hold_and_deferred_exit():
    _, days = market_fixture()
    market, _ = market_fixture(suspended={('A', days[2])}, overrides={
        ('B', days[0]): dict(open_li=110000, close_li=110000, low_li=110000, high_li=110000),
        ('A', days[1]): dict(close_li=110000),
        ('A', days[3]): dict(open_li=90000, close_li=90000, low_li=90000, high_li=90000),
    })
    versions, items = lists(days, [[('A', 'ENTER'), ('B', 'ENTER')], [('A', 'HOLD'), ('B', 'HOLD')],
                                   [('A', 'EXIT'), ('B', 'HOLD'), ('C', 'ENTER')],
                                   [('B', 'HOLD'), ('C', 'HOLD')], [('B', 'HOLD'), ('C', 'HOLD')]])
    cost = cost_contract(10, 20)
    report = list_driven_reference_nav(versions, items, market, days, cost)
    assert report['status'] == 'READY'
    first, hold, suspended, locked, sold = report['series']
    a_units = .5 / (100 * 1.001)
    assert first['nav'] == pytest.approx(.5 + a_units * 100)
    assert first['cash'] == pytest.approx(.5)
    assert hold['fees'] == first['fees'] and hold['turnover'] == 0
    assert hold['nav'] == pytest.approx(.5 + a_units * 110)
    assert suspended['invested'] == pytest.approx(a_units * 110 + a_units * 100)
    assert locked['invested'] == pytest.approx(a_units * 90 + a_units * 100)
    assert locked['turnover'] == 0
    assert sold['cash'] == pytest.approx(a_units * 100 * .998)
    assert sold['invested'] == pytest.approx(a_units * 100)
    assert sold['fees'] == pytest.approx(2 * a_units * 100 * .001 + a_units * 100 * .002)
    assert report['diagnostics']['CASH_LIMIT_UP'] == 1
    assert report['diagnostics']['EXIT_DEFERRED'] == 2
    assert report['holding_days'] == [5, 3]


def test_window_boundary_holds_are_seeded_once_and_missing_exit_is_unknown():
    market, days = market_fixture(count=2)
    versions, items = lists(days, [[('A', 'HOLD')], [('A', 'HOLD')]])
    report = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert report['series'][0]['fees'] > 0
    assert report['series'][1]['fees'] == report['series'][0]['fees']
    items[days[1]] = []
    versions[1].update(active_count=0, held_count=0)
    result = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert result['status'] == 'UNKNOWN' and result['series'][1]['nav'] is None


def test_non_suspended_missing_price_is_not_carried_and_pending_exit_observations_extend():
    market, days = market_fixture(count=3)
    versions, items = lists(days, [[('A', 'ENTER')], [('A', 'EXIT')], []])
    keys = reference_observations(versions, [row for rows in items.values() for row in rows], days)
    assert keys == {('A', day) for day in days}
    market.prices.pop(('A', days[1]))
    result = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert result['status'] == 'UNKNOWN'
    assert result['reason'] == 'PRICE_OR_ADJUSTMENT_MISSING'
    assert [point['nav'] for point in result['series'][1:]] == [None, None]


def test_rounding_residual_does_not_open_a_holding_without_cash():
    _, days = market_fixture(count=3)
    market, _ = market_fixture(count=3, suspended={('A', days[1])})
    for day in days:
        market.prices['D', day] = {**market.prices['C', day], 'symbol': 'D'}
    versions, items = lists(days, [[('A', 'ENTER'), ('B', 'ENTER'), ('C', 'ENTER')],
                                   [('A', 'EXIT'), ('B', 'HOLD'), ('C', 'HOLD'), ('D', 'ENTER')],
                                   [('B', 'HOLD'), ('C', 'HOLD'), ('D', 'HOLD')]])
    report = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert report['series'][0]['cash'] == 0
    assert report['series'][1]['turnover'] == 0
    assert report['diagnostics']['NO_CASH_BUDGET'] == 1
    assert report['holding_days'] == [3, 3, 3]


@pytest.mark.parametrize('still_suspended', [True, False])
def test_reentry_cancels_deferred_exit_before_sale_and_excludes_existing_cash_slot(still_suspended):
    _, days = market_fixture(count=4)
    suspended = {('A', days[1])}
    if still_suspended:
        suspended.add(('A', days[2]))
    market, _ = market_fixture(count=4, suspended=suspended, overrides={
        ('B', days[0]): dict(open_li=110000, close_li=110000, low_li=110000, high_li=110000),
    })
    versions, items = lists(days, [[('A', 'ENTER'), ('B', 'ENTER')], [('A', 'EXIT'), ('B', 'EXIT')],
                                   [('A', 'ENTER'), ('C', 'ENTER')], [('A', 'HOLD'), ('C', 'HOLD')]])
    result = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert result['status'] == 'READY'
    first, paused, reentered, held = result['series']
    assert paused['fees'] == first['fees'] and paused['turnover'] == 0
    original_units = .5 / (100 * 1.001)
    assert reentered['cash'] == 0
    assert reentered['invested'] == pytest.approx(2 * original_units * 100)
    assert reentered['fees'] == pytest.approx(2 * original_units * 100 * .001)
    assert reentered['turnover'] == pytest.approx(original_units * 100 / paused['nav'])
    assert held['fees'] == reentered['fees'] and held['turnover'] == 0
    assert held['invested'] == reentered['invested']
    assert result['diagnostics']['ENTRY_ALREADY_LOCKED'] == 1
    assert result['holding_days'] == [4, 2]


@pytest.mark.parametrize('resume_reason', ['RESUMED_NOT_SELECTED', 'RESUMED_EXIT_SIGNAL'])
def test_resumed_exit_closes_deferred_position_and_allows_pre_window_exit(resume_reason):
    _, days = market_fixture(count=3)
    market, _ = market_fixture(count=3, suspended={('A', days[1])})
    versions, items = lists(days, [[('A', 'ENTER')], [('A', 'EXIT')], [('A', 'EXIT')]])
    items[days[1]][0]['reason_codes_json'] = ['RECOMMENDATION_PAUSED']
    items[days[2]][0]['reason_codes_json'] = [resume_reason]
    result = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert result['status'] == 'READY'
    assert result['series'][1]['invested'] == result['series'][0]['invested']
    assert result['series'][2]['invested'] == 0
    assert result['series'][2]['cash'] == pytest.approx(.998 / 1.001)
    assert result['holding_days'] == [3]

    # The pause may precede the window. A legitimate repeated EXIT has no
    # account position to sell when the window begins flat.
    sliced, sliced_rows = lists(days[1:], [[], [('A', 'EXIT')]])
    sliced_rows[days[2]][0]['reason_codes_json'] = [resume_reason]
    flat = list_driven_reference_nav(sliced, sliced_rows, market, days[1:], cost_contract(10, 20))
    assert flat['status'] == 'READY'
    assert [point['nav'] for point in flat['series']] == [1, 1]
    assert flat['holding_days'] == []

    sliced_rows[days[2]][0]['reason_codes_json'] = []
    invalid = list_driven_reference_nav(sliced, sliced_rows, market, days[1:], cost_contract(10, 20))
    assert invalid['status'] == 'UNKNOWN' and invalid['reason'] == 'LIST_TRANSITION_UNKNOWN'


def test_resume_reason_cannot_replace_required_exit_from_active_roster():
    market, days = market_fixture(count=2)
    versions, items = lists(days, [[('A', 'ENTER')], [('A', 'EXIT')]])
    items[days[1]][0]['reason_codes_json'] = ['RESUMED_NOT_SELECTED']
    result = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    assert result['status'] == 'UNKNOWN' and result['reason'] == 'LIST_TRANSITION_UNKNOWN'


def test_common_calendar_60_120_all_and_synchronized_benchmark():
    market, days = market_fixture(count=140)
    for window, expected in [('ALL', days[2:]), ('120', days[-120:]), ('60', days[-60:])]:
        selected, reason = common_window([days, days[2:]], market, days[-1], window)
        assert reason is None and selected == expected
        benchmark = benchmark_nav(market, selected)
        assert [row['date'] for row in benchmark['series']] == expected
        assert benchmark['series'][0]['nav'] == pytest.approx((100 + days.index(expected[0])) / 100)
    selected, reason = common_window([days, days[:50] + days[51:]], market, days[-1], 'ALL')
    assert not selected and reason == 'COMMON_CALENDAR_GAP'


def test_five_tranche_defers_locked_maturity_and_retains_capital():
    _, days = market_fixture(count=6)
    market, _ = market_fixture(count=6, suspended={('A', days[4])})
    versions, items = lists(days[:1], [[('A', 'ENTER')]])
    report = reference_portfolio(versions, items, market, days[0], days[-1], cost_contract(10, 20),
                                 defer_blocked_exits=True)
    assert report['status'] == 'READY'
    assert report['series'][4]['invested'] > 0
    assert report['series'][5]['invested'] == 0
    assert report['holding_days'] == [6]


def test_metrics_from_daily_nav_and_zero_variance():
    days = ['2026-01-29', '2026-01-30', '2026-02-02', '2026-02-03']
    def series(values, *, cash=.1, turnovers=(.5, 0, .2, 0)):
        return [dict(date=day, nav=nav, cash=cash * nav, turnover=turnover, fees=i * .0001)
                for i, (day, nav, turnover) in enumerate(zip(days, values, turnovers, strict=True))]
    nav = [1.1, .99, 1.0, 1.2]
    base = [1.01, 1.02, 1.03, 1.04]
    metrics = portfolio_metrics(series(nav), series(base), holding_days=[2, 4], diagnostics={})
    assert metrics['cumulative_return'] == pytest.approx(.2)
    assert metrics['annualized_return'] == pytest.approx(1.2 ** (242 / 4) - 1)
    assert metrics['benchmark_cumulative_return'] == pytest.approx(.04)
    assert metrics['cumulative_excess_return'] == pytest.approx(1.2 / 1.04 - 1)
    assert metrics['max_drawdown'] == pytest.approx(-.1)
    assert metrics['max_drawdown_duration'] == 2
    assert metrics['excess_max_drawdown'] == pytest.approx((.99 / 1.02) / (1.1 / 1.01) - 1)
    assert metrics['calmar'] == pytest.approx(metrics['annualized_return'] / .1)
    daily = [1.1 - 1, .99 / 1.1 - 1, 1 / .99 - 1, 1.2 / 1 - 1]
    benchmark_daily = [1.01 - 1, 1.02 / 1.01 - 1, 1.03 / 1.02 - 1, 1.04 / 1.03 - 1]
    active = [r - b for r, b in zip(daily, benchmark_daily, strict=True)]
    assert metrics['annualized_volatility'] == pytest.approx(stdev(daily) * sqrt(242))
    assert metrics['sharpe'] == pytest.approx(mean(daily) / stdev(daily) * sqrt(242))
    assert metrics['information_ratio'] == pytest.approx(mean(active) / stdev(active) * sqrt(242))
    assert metrics['mean_daily_turnover'] == pytest.approx(.175)
    assert metrics['cumulative_cost_bps'] == pytest.approx(3)
    assert metrics['cash_fraction'] == pytest.approx(.1)
    assert metrics['mean_holding_days'] == 3
    assert metrics['monthly_win_rate'] == .5
    assert (metrics['monthly_win_count'], metrics['month_count']) == (1, 2)
    assert metrics['worst_month_return'] == pytest.approx(-.01)
    assert metrics['worst_week_return'] == pytest.approx(-.01)
    flat = portfolio_metrics(series([1, 1, 1, 1], cash=1, turnovers=(0, 0, 0, 0)),
                             series([1, 1, 1, 1]), holding_days=[], diagnostics={})
    assert flat['sharpe'] is None and flat['calmar'] is None and flat['information_ratio'] is None
    assert flat['annualized_return'] == 0 and flat['cash_fraction'] == 1
    assert flat['mean_holding_days'] is None
    matrix = correlation_matrix({'a': series(nav), 'b': series(nav), 'cash': series([1, 1, 1, 1])})
    assert matrix['values'][0][1] == pytest.approx(1)
    assert matrix['values'][0][2] is None
    assert correlation_matrix({'a': series(nav)})['values'] == [[1.0]]


def test_pairwise_correlations_match_original_scan_and_compute_one_deviation_per_complete_run(monkeypatch):
    from backend.services.advisory_workbench import range_portfolio_comparison as comparison

    navs = {'r1': [1, 1.1, .98, 1.2], 'cash': [1] * 4, 'r2': [1.02, 1.04, 1.1, 1.09],
            'gap': [1, None, 1, 1], 'tiny': [1, 1, 1 + 1e-14, 1]}
    series = {rid: [dict(date=str(i), nav=v) for i, v in enumerate(values)] for rid, values in navs.items()}
    returns = [[v / prev - 1 for v, prev in zip(values, [1, *values[:-1]], strict=True)]
               if None not in values else None for values in navs.values()]
    expected = [[correlation(a, b) if a and b and stdev(a) > 1e-12 and stdev(b) > 1e-12 else None
                 for b in returns] for a in returns]
    deviation = Mock(wraps=stdev)
    monkeypatch.setattr(comparison, 'stdev', deviation)
    assert correlation_matrix(series) == {'run_ids': list(navs), 'values': expected}
    assert deviation.call_count == len(navs) - 1


def test_benchmark_gap_does_not_invent_relative_metrics_or_correlation():
    market, days = market_fixture(count=3)
    versions, items = lists(days, [[('A', 'ENTER')], [('A', 'HOLD')], [('A', 'HOLD')]])
    portfolio = list_driven_reference_nav(versions, items, market, days, cost_contract(10, 20))
    market.index.pop(days[1])
    benchmark = benchmark_nav(market, days)
    metrics = portfolio_metrics(portfolio['series'], benchmark['series'], holding_days=portfolio['holding_days'],
                                diagnostics=portfolio['diagnostics'])
    assert benchmark['status'] == 'UNKNOWN'
    assert metrics['cumulative_return'] is not None
    assert metrics['cumulative_excess_return'] is None and metrics['monthly_win_rate'] is None
    assert correlation_matrix({'a': portfolio['series'], 'benchmark': benchmark['series']})['values'][0][1] is None
