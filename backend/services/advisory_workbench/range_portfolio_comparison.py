"""Read-only reference NAVs on a common frozen historical-range calendar."""
from collections import Counter, defaultdict
from datetime import date
from math import isfinite, sqrt
from statistics import correlation, mean, stdev

from .comparison_market import positive
from .comparison_metrics import list_identity_valid
from .comparison_portfolio import reference_portfolio, valuation_mark


LIST_DRIVEN = 'LIST_DRIVEN_REFERENCE_NAV'
FIVE_TRANCHES = 'FINITE_CAPITAL_5_TRANCHES_REFERENCE_NOT_ACCOUNT'
ANNUAL_SESSIONS = 242
RESUMED_EXIT_REASONS = {'RESUMED_NOT_SELECTED', 'RESUMED_EXIT_SIGNAL'}


def common_window(publications, market, cutoff, window):
    """Use only common target sessions, rejecting gaps instead of compressing time."""
    if window not in {'ALL', '60', '120'}:
        raise ValueError('invalid reference window')
    common = set.intersection(*(set(days) for days in publications)) if publications else set()
    selected = [day for day in market.days if day in common and day <= cutoff]
    if window != 'ALL':
        selected = selected[-int(window):]
    if not selected:
        return [], 'NO_COMMON_PUBLICATIONS'
    if (not market.covers(selected[0], selected[-1])
            or selected != market.days[market.positions[selected[0]]:market.positions[selected[-1]] + 1]):
        return [], 'COMMON_CALENDAR_GAP'
    return selected, None


def reference_observations(versions, members, days):
    """Read potential holdings through the end, including indefinitely deferred exits."""
    if not days:
        return set()
    indexes = {day: i for i, day in enumerate(days)}
    first = {}
    by_version = {version['list_version_id']: str(version['trade_date']) for version in versions}
    for row in members:
        index = indexes.get(by_version[row['list_version_id']])
        if index is not None and row['action'] in {'ENTER', 'HOLD'}:
            symbol = row['symbol']
            first[symbol] = min(index, first.get(symbol, index))
    return {(symbol, day) for symbol, index in first.items() for day in days[index:]}


def _unavailable_point(day, reason):
    return dict(date=day, nav=None, cash=None, invested=None, fees=None, turnover=None,
                daily_return=None, drawdown_bps=None, reason=reason)


def list_driven_reference_nav(versions, items, market, days, cost):
    by_date = defaultdict(list)
    for version in versions:
        by_date[str(version['trade_date'])].append(version)
    cash, nav, fees, peak = 1.0, 1.0, 0.0, 1.0
    positions, pending_exits, previous_active = {}, set(), None
    series, holding_days, diagnostics = [], [], Counter()
    reason = None
    buy_fee, sell_fee = cost['buy_cost_bps'] / 10000, cost['sell_cost_bps'] / 10000
    for day in days:
        if reason is not None:
            series.append(_unavailable_point(day, reason))
            continue
        published = by_date[day]
        if len(published) != 1:
            reason = 'DUPLICATE_PUBLICATION' if published else 'PUBLICATION_MISSING_IN_SCOPE'
            series.append(_unavailable_point(day, reason))
            continue
        version = published[0]
        roster = items.get(version['list_version_id'], [])
        actions = {action: {row['symbol'] for row in roster if row['action'] == action}
                   for action in ('ENTER', 'HOLD', 'EXIT')}
        active = actions['ENTER'] | actions['HOLD']
        # A paused symbol was already removed from the active roster. The
        # frozen upstream lifecycle may publish a second EXIT on resumption;
        # it is a valid exit instruction but not a new active-roster removal.
        resumed_exits = {row['symbol'] for row in roster if row['action'] == 'EXIT'
                         and isinstance(row.get('reason_codes_json'), (list, tuple))
                         and any(isinstance(code, str) and code in RESUMED_EXIT_REASONS for code in row['reason_codes_json'])}
        if (not list_identity_valid(version, roster) or sum(map(len, actions.values())) != len(roster)
                or len(active) != version['active_count']
                or len(actions['ENTER']) != version['entered_count']
                or len(actions['HOLD']) != version['held_count']
                or len(actions['EXIT']) != version['exit_count']):
            reason = 'LIST_IDENTITY_UNKNOWN'
        elif previous_active is not None and (actions['HOLD'] != previous_active & active
                                               or actions['ENTER'] != active - previous_active
                                               or actions['EXIT'] - resumed_exits != previous_active - active
                                               or resumed_exits & (previous_active | active)):
            reason = 'LIST_TRANSITION_UNKNOWN'
        if reason is not None:
            series.append(_unavailable_point(day, reason))
            continue

        # The window starts flat. Seed the first frozen HOLD roster at the same
        # next-open price as ENTER, then hold existing units without further fees.
        entries = active if previous_active is None else actions['ENTER']
        previous_active = active
        pending_exits.update(actions['EXIT'] & positions.keys())
        # A newly active symbol replaces its earlier pending exit. It remains
        # the same held position even if it becomes sellable at today's open.
        pending_exits.difference_update(active)
        reentered = entries & positions.keys()
        if reentered:
            diagnostics['ENTRY_ALREADY_LOCKED'] += len(reentered)
        entries = entries - reentered
        traded = 0.0
        for symbol in sorted(pending_exits):
            price, state = market.price(symbol, day, 'open', execution=True, side='SELL')
            if state in {'SUSPENDED', 'EXIT_NOT_EXECUTABLE'}:
                diagnostics['EXIT_DEFERRED'] += 1
                continue
            if not price:
                reason = state
                break
            position = positions.pop(symbol)
            amount = position['units'] * price
            cash += amount * (1 - sell_fee)
            fees += amount * sell_fee
            traded += amount
            pending_exits.remove(symbol)
            holding_days.append(market.positions[day] - market.positions[position['entered']] + 1)

        # Equal cash budgets are fixed before attempting orders. Failed slots
        # remain cash, and a HOLD after a failed ENTER is never an extra buy.
        budget = cash / len(entries) if entries else 0.0
        filled = 0
        for symbol in sorted(entries) if reason is None else ():
            diagnostics['BUY_ATTEMPTS'] += 1
            if budget <= 0:
                diagnostics['NO_CASH_BUDGET'] += 1
                continue
            price, state = market.price(symbol, day, 'open', execution=True)
            if state.startswith('CASH_'):
                diagnostics[state] += 1
                continue
            if not price:
                reason = state
                break
            units = budget / (price * (1 + buy_fee))
            positions[symbol] = dict(units=units, entered=day, mark=price)
            filled += 1
            fees += units * price * buy_fee
            traded += units * price
        if entries:
            # Apply the executed fraction of the original cash once. Repeated
            # subtraction could leave a positive rounding residual and create
            # a fictitious dust holding when every available slot was spent.
            cash *= (len(entries) - filled) / len(entries)

        invested = 0.0
        for symbol, position in positions.items() if reason is None else ():
            price, state = valuation_mark(market, symbol, day, position['mark'])
            if not price:
                reason = state
                break
            position['mark'] = price
            invested += position['units'] * price
        if reason is not None:
            series.append(_unavailable_point(day, reason))
            continue
        # Floating point subtraction may leave sub-ulp residuals at zero.
        if cash < -1e-12:
            raise ValueError('reference portfolio exceeded available cash')
        cash = max(0.0, cash)
        previous_nav, nav = nav, cash + invested
        peak = max(peak, nav)
        series.append(dict(date=day, nav=nav, cash=cash, invested=invested, fees=fees,
                           turnover=traded / previous_nav, daily_return=nav / previous_nav - 1,
                           drawdown_bps=(nav / peak - 1) * 10000, reason=None))

    ready = bool(series) and reason is None
    if ready:
        holding_days.extend(market.positions[days[-1]] - market.positions[p['entered']] + 1
                            for p in positions.values())
    return dict(basis=LIST_DRIVEN, status='READY' if ready else 'UNKNOWN',
                reason=reason or (None if series else 'NO_COMMON_PUBLICATIONS'), series=series,
                diagnostics=dict(diagnostics), holding_days=holding_days if ready else [])


def benchmark_nav(market, days):
    series, peak, previous = [], 1.0, 1.0
    start_price, _ = market.price('__HS300__', days[0], 'open') if days else (None, None)
    reason = None if start_price else 'BENCHMARK_OPEN_MISSING'
    for day in days:
        close, _ = market.price('__HS300__', day)
        if not close:
            reason = reason or 'BENCHMARK_CLOSE_MISSING'
        if reason:
            series.append(_unavailable_point(day, reason))
            continue
        nav = close / start_price
        peak = max(peak, nav)
        series.append(dict(date=day, nav=nav, cash=0.0, invested=nav, fees=0.0, turnover=0.0,
                           daily_return=nav / previous - 1, drawdown_bps=(nav / peak - 1) * 10000, reason=None))
        previous = nav
    return dict(basis='HS300_GROSS_INDEX_REFERENCE', status='READY' if series and not reason else 'UNKNOWN',
                reason=reason if days else 'NO_COMMON_PUBLICATIONS', series=series)


def _nav_values(series):
    values = [positive(point['nav']) for point in series]
    return values if values and all(value is not None for value in values) else None


def _daily_returns(values):
    return [value / previous - 1 for value, previous in zip(values, [1.0, *values[:-1]], strict=True)]


def _drawdown(values):
    peak, maximum, duration, current = 1.0, 0.0, 0, 0
    for value in values:
        peak = max(peak, value)
        maximum = min(maximum, value / peak - 1)
        current = current + 1 if value < peak else 0
        duration = max(duration, current)
    return maximum, duration


def _ratio(returns):
    volatility = stdev(returns) if len(returns) > 1 else None
    return mean(returns) * sqrt(ANNUAL_SESSIONS) / volatility if volatility and volatility > 1e-12 else None


def _period_returns(days, values, *, monthly):
    result, previous, base, previous_value = {}, None, 1.0, 1.0
    for day, value in zip(days, values, strict=True):
        parsed = date.fromisoformat(day)
        key = (parsed.year, parsed.month) if monthly else tuple(parsed.isocalendar()[:2])
        if key != previous:
            base = previous_value
        result[key] = value / base - 1
        previous, previous_value = key, value
    return result


def portfolio_metrics(series, benchmark, *, holding_days, diagnostics):
    """Return fractions (except named bps, days and ratios); missing NAV stays unknown."""
    values, base = _nav_values(series), _nav_values(benchmark)
    days = [point['date'] for point in series]
    if days != [point['date'] for point in benchmark]:
        raise ValueError('reference and benchmark session sequences differ')
    result = dict.fromkeys(('cumulative_return', 'annualized_return', 'benchmark_cumulative_return',
                            'cumulative_excess_return', 'max_drawdown', 'max_drawdown_duration',
                            'excess_max_drawdown', 'annualized_volatility', 'sharpe', 'calmar',
                            'information_ratio', 'mean_daily_turnover', 'cumulative_cost_bps',
                            'cash_fraction', 'blocked_buy_fraction', 'mean_holding_days', 'monthly_win_rate',
                            'monthly_win_count', 'month_count',
                            'worst_month_return', 'worst_week_return'))
    if base is not None:
        result['benchmark_cumulative_return'] = base[-1] - 1
    if values is None:
        return result
    returns = _daily_returns(values)
    mdd, duration = _drawdown(values)
    try:
        annualized = values[-1] ** (ANNUAL_SESSIONS / len(values)) - 1
    except OverflowError:
        annualized = None
    if annualized is not None and not isfinite(annualized):
        annualized = None
    monthly = _period_returns(days, values, monthly=True)
    weekly = _period_returns(days, values, monthly=False)
    attempts = diagnostics.get('BUY_ATTEMPTS', 0)
    blocked = sum(diagnostics.get(key, 0) for key in ('CASH_LIMIT_UP', 'CASH_SUSPENDED'))
    result.update(cumulative_return=values[-1] - 1, annualized_return=annualized,
                  max_drawdown=mdd, max_drawdown_duration=duration,
                  annualized_volatility=stdev(returns) * sqrt(ANNUAL_SESSIONS) if len(returns) > 1 else None,
                  sharpe=_ratio(returns), calmar=annualized / -mdd if mdd and annualized is not None else None,
                  mean_daily_turnover=mean(point['turnover'] for point in series),
                  cumulative_cost_bps=series[-1]['fees'] * 10000,
                  cash_fraction=mean(point['cash'] / value for point, value in zip(series, values, strict=True)),
                  blocked_buy_fraction=blocked / attempts if attempts else None,
                  mean_holding_days=mean(holding_days) if holding_days else None,
                  worst_month_return=min(monthly.values()), worst_week_return=min(weekly.values()))
    if base is not None:
        relative = [value / benchmark_value for value, benchmark_value in zip(values, base, strict=True)]
        benchmark_monthly = _period_returns(days, base, monthly=True)
        won = sum(monthly[month] > benchmark_monthly[month] for month in monthly)
        result.update(cumulative_excess_return=relative[-1] - 1, excess_max_drawdown=_drawdown(relative)[0],
                      information_ratio=_ratio([r - b for r, b in zip(returns, _daily_returns(base), strict=True)]),
                      monthly_win_rate=won / len(monthly), monthly_win_count=won, month_count=len(monthly))
    return result


def correlation_matrix(series_by_run):
    ids = list(series_by_run)
    daily = {}
    expected = [point['date'] for point in series_by_run[ids[0]]] if ids else []
    for run_id, series in series_by_run.items():
        if [point['date'] for point in series] != expected:
            raise ValueError('correlation session sequences differ')
        values = _nav_values(series)
        daily[run_id] = _daily_returns(values) if values is not None else None
    variable = {rid for rid, values in daily.items()
                if values and len(values) > 1 and stdev(values) > 1e-12}
    row_values = []
    for left in ids:
        row = []
        for right in ids:
            row.append(correlation(daily[left], daily[right]) if left in variable and right in variable else None)
        row_values.append(row)
    return dict(run_ids=ids, values=row_values)


def compare_reference_portfolios(versions_by_run, items, market, days, cost, window, reason):
    benchmark = benchmark_nav(market, days)
    portfolios = {}
    day_set = set(days)
    for run_id, versions in versions_by_run.items():
        scoped = [version for version in versions if version['trade_date'] in day_set]
        if days:
            primary = list_driven_reference_nav(scoped, items, market, days, cost)
            auxiliary = reference_portfolio(scoped, items, market, days[0], days[-1], cost,
                                            defer_blocked_exits=True)
        else:
            primary = dict(basis=LIST_DRIVEN, status='UNKNOWN', reason=reason, series=[], diagnostics={}, holding_days=[])
            auxiliary = {**primary, 'basis': FIVE_TRANCHES}
        portfolios[run_id] = {}
        for view in (primary, auxiliary):
            metrics = portfolio_metrics(view['series'], benchmark['series'], holding_days=view['holding_days'],
                                        diagnostics=view['diagnostics'])
            portfolios[run_id][view['basis']] = dict(basis=view['basis'], status=view['status'], reason=view['reason'],
                                                    series=view['series'], metrics=metrics, diagnostics=view['diagnostics'])
    return dict(window=window, window_trade_days=len(days), start_date=days[0] if days else None,
                end_date=days[-1] if days else None, trading_dates=days, initial_nav=1.0,
                basis='STANDARDIZED_REFERENCE_PORTFOLIO_NOT_ACCOUNT', reason=reason,
                execution=dict(entry_price_basis='NEXT_OPEN_EXECUTABLE_ADJUSTED',
                               list_exit_price_basis='NEXT_OPEN_EXECUTABLE_ADJUSTED',
                               tranche_exit_price_basis='FIFTH_SESSION_CLOSE_EXECUTABLE_ADJUSTED', slippage_bps=0.0),
                small_sample_warning=bool(days) and len(days) <= 120, annualization_sessions=ANNUAL_SESSIONS,
                benchmark=benchmark, portfolios=portfolios,
                correlations={basis: correlation_matrix({rid: views[basis]['series'] for rid, views in portfolios.items()})
                              for basis in (LIST_DRIVEN, FIVE_TRANCHES)})
