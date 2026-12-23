"""Compare immutable range lists using the workbench's fixed five-session cohort."""
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime

from backend.data_service import frozen_dataset
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.input_source_plan import validate_source_plan
from backend.services.advisory_historical_range.models import require_sha256
from backend.services.advisory_historical_range.pit_comparison_identity import ComparisonPitWindow
from backend.services.advisory_historical_range.program_performance import cost_contract, reporting_cutoff
from backend.services.canonical_equity_pit import CANONICAL_PIT_UNIVERSE_KEY
from .comparison_market import ComparisonMarketReader, Market, observation_keys
from .comparison_metrics import cohort, summarize
from .projection import WorkbenchError, identity
from .quotes import CN
from .repository import ReadRepository
from .range_portfolio_comparison import common_window, compare_reference_portfolios, reference_observations


RUN_SQL = """SELECT r.range_run_id,r.batch_id,r.package_id,r.package_version,r.manifest_sha256,
    r.research_program_id,r.source_program_id,r.source_binding_version_id,
    coalesce(p.program_name,r.package_id) AS name,r.status,r.completed_day_count,
    b.start_trade_date,b.end_trade_date,b.trade_date_count,b.ordered_trade_dates_hash,
    b.selection_semantics_hash,b.list_semantics_hash,
    r.frozen_program_json->'selection_input_source_plan' AS source_plan,
    r.frozen_program_json#>>'{selection_input_source_plan,file_source,binding,profile,components,dataset_manifest_sha256}'
        AS dataset_sha256,
    EXISTS (SELECT 1 FROM app.advisory_historical_range_summary s WHERE s.range_run_id=r.range_run_id)
        AS has_archived_summary
    FROM app.advisory_historical_range_run r JOIN app.advisory_historical_range_batch b USING(batch_id)
    LEFT JOIN app.advisory_program p ON p.program_id=r.source_program_id
    WHERE r.completed_day_count>0 AND b.status <> 'CANCELLED' AND b.canonical_batch_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM app.advisory_historical_range_batch replacement
                      JOIN app.advisory_historical_range_run replacement_run ON replacement_run.batch_id=replacement.batch_id
                      WHERE replacement.supersedes_batch_id=b.batch_id AND replacement.status <> 'CANCELLED'
                        AND replacement.canonical_batch_id IS NULL
                        AND replacement_run.research_program_id=r.research_program_id)"""

LIST_SQL = """SELECT d.decision_trade_date,l.range_run_id,l.list_version_id,l.list_content_hash,
    l.active_count,l.enter_count AS entered_count,l.hold_count AS held_count,l.exit_count
    FROM app.advisory_historical_range_day_run d JOIN app.advisory_historical_range_list_version l
      ON l.day_run_id=d.day_run_id AND l.range_run_id=d.range_run_id AND l.list_version_id=d.list_version_id
      AND l.list_content_hash=d.list_version_hash
    WHERE d.range_run_id=ANY(%s) AND d.status IN ('COMPLETE','VALID_NO_CANDIDATE')
    ORDER BY d.range_run_id,d.ordinal"""


def _matches_grid(run, dates):
    return (bool(dates) and len(dates) == run['trade_date_count']
            and dates[0] == str(run['start_trade_date']) and dates[-1] == str(run['end_trade_date'])
            and canonical_json_sha256(dates) == run['ordered_trade_dates_hash'])


def _source_identity(run, *, pit_window=None):
    """Verify each frozen plan, comparing data inputs independently of model and warmup."""
    saved = run['source_plan']
    if not isinstance(saved, dict) or not saved.get('run_id'):
        return None
    plan = validate_source_plan(saved, consumer_scope='ADVISORY', run_id=saved['run_id'])
    if not _matches_grid(run, [row['decision_date'] for row in plan['routes']]):
        return None
    binding = plan['file_source']['binding']
    dataset = binding['profile']['components']['dataset_manifest_sha256']
    if (require_sha256(dataset, field_name='dataset_manifest_sha256') != run['dataset_sha256']
            or binding['schema_version'] != frozen_dataset.SCHEMA
            or frozen_dataset.digest({k: v for k, v in binding.items() if k != 'binding_hash'}) != binding['binding_hash']):
        return None
    membership = require_sha256(binding['files']['day_selection_universe']['sha256'], field_name='file_pit')
    policy = plan['native_policy']
    coverage = plan['component_coverage']
    # An optional model-specific component matters when it changes an effective cutoff.
    file_end = min(end for _, end in coverage.values())
    prediction_end = min(bounds[1] for k, bounds in coverage.items() if k not in {'minute', 'suspend'})
    routes = []
    uses_db = False
    db_cutoffs = []
    for row in plan['routes']:
        prediction = row.get('prediction_input', row)
        uses_db |= 'DATABASE' in (row['source'], prediction['source'])
        if 'DATABASE' in (row['source'], prediction['source']):
            db_cutoffs.append(row['data_cutoff'])
        routes.append((row['decision_date'], row['data_cutoff'], row['target_trade_date'], row['source'],
                       prediction['source'], prediction.get('frozen_prefix_cutoff'), prediction.get('database_suffix_start')))
    # Only canonical DB routes have a verified runtime identity in validate_source_plan.
    if uses_db and policy['universe_key'] != CANONICAL_PIT_UNIVERSE_KEY:
        return None
    pit_identity = plan['runtime_pit_identity'] if uses_db else None
    if uses_db and pit_window is not None:
        # A prior-session data cutoff is also part of the effective PIT scope.
        start = min(date.fromisoformat(str(run['start_trade_date'])), *(date.fromisoformat(day) for day in db_cutoffs))
        end = date.fromisoformat(str(run['end_trade_date']))
        pit_identity = pit_window.identity(pit_identity, start, end)
        if pit_identity is None:
            return None
    return (plan['mode'], policy['universe_key'], policy['rule_version'], membership,
            file_end, prediction_end, routes, pit_identity)


def group_key(run, *, pit_window=None):
    keys = ('dataset_sha256', 'ordered_trade_dates_hash', 'list_semantics_hash', 'selection_semantics_hash',
            'start_trade_date', 'end_trade_date', 'trade_date_count')
    if not all(run.get(k) for k in keys):
        return None
    try:
        source = _source_identity(run, pit_window=pit_window)
    except (KeyError, TypeError, ValueError, AttributeError, StopIteration):
        # Keep unverifiable archives visible, but never group them together.
        return None
    return identity(([run[k] for k in keys], source)) if source else None


def _public_run(run):
    return {key: value for key, value in run.items() if key != 'source_plan'}


def selection(runs, requested, *, pit_window=None):
    if not runs or len(runs) != len(requested) or {r['range_run_id'] for r in runs} != set(requested):
        raise WorkbenchError('RANGE_RUN_UNAVAILABLE', '所选回放运行不存在或已被替代。')
    groups = {group_key(r, pit_window=pit_window) for r in runs}
    if None in groups or len(groups) != 1:
        raise WorkbenchError('RANGE_SOURCE_MISMATCH', '比较需要相同的数据版本、交易日历及名单规则。')
    if len({r['package_id'] for r in runs}) != len(runs):
        raise WorkbenchError('RANGE_PACKAGE_DUPLICATE', '同一策略包请选择一次回放。')


def build_report(repo, reader, runs, cutoff, window_days='ALL'):
    runs_by_id = {r['range_run_id']: r for r in runs}
    first = runs[0]
    calendar = repo.calendar(first['start_trade_date'], first['end_trade_date'])
    calendar_by_day = Market(dict(calendar=calendar, prices=[], suspended=[], benchmark=[]))
    days = calendar_by_day.days
    start, end = str(first['start_trade_date']), str(first['end_trade_date'])
    # Extra sessions after the frozen grid are only for entry and maturity.
    interval = [day for day in days if start <= day <= end]
    if not calendar_by_day.covers(start, end) or not _matches_grid(first, interval):
        raise WorkbenchError('RANGE_CALENDAR_MISMATCH', '当前交易日历与回放冻结日期不一致，无法计算收益。', 503)
    versions = repo.rows(LIST_SQL, (list(runs_by_id),))
    by_list = {v['list_version_id']: v for v in versions}
    members = repo.rows("""SELECT list_version_id,symbol,action,reason_codes_json FROM app.advisory_historical_range_list_item
        WHERE list_version_id=ANY(%s) AND action IN ('ENTER','HOLD','EXIT') ORDER BY list_version_id,symbol""",
                        (list(by_list),))
    grouped = defaultdict(list)
    for version in versions:
        decision = str(version['decision_trade_date'])
        if not start <= decision <= end or decision not in calendar_by_day.positions:
            raise WorkbenchError('RANGE_CALENDAR_MISMATCH', '名单决策日不在回放冻结交易日历内。', 503)
        idx = bisect_right(days, decision)
        target = days[idx] if idx < len(days) else None
        if not target or not calendar_by_day.covers(decision, target):
            target = None
        run = runs_by_id[version['range_run_id']]
        version.update(trade_date=target, program_id=run['research_program_id'] or run['source_program_id'],
                       binding_version_id=run['source_binding_version_id'], source='HISTORICAL_RANGE',
                       waiting_count=0)
    for item in members:
        version = by_list[item['list_version_id']]
        item.update(program_id=version['program_id'], binding_version_id=version['binding_version_id'],
                    item_state='EXITED' if item['action'] == 'EXIT' else 'ACTIVE')
        grouped[item['list_version_id']].append(item)
    last = min(cutoff.isoformat(), days[-1]) if days else cutoff.isoformat()
    versions_by_run = {rid: [] for rid in runs_by_id}
    for version in versions:
        roster = grouped[version['list_version_id']]
        if (sum(i['action'] != 'EXIT' for i in roster) != version['active_count']
                or sum(i['action'] == 'ENTER' for i in roster) != version['entered_count']
                or sum(i['action'] == 'HOLD' for i in roster) != version['held_count']
                or sum(i['action'] == 'EXIT' for i in roster) != version['exit_count']
                or len({i['symbol'] for i in roster}) != len(roster)):
            raise WorkbenchError('RANGE_LIST_COUNTS_MISMATCH', '名单条目与冻结名单计数不一致。', 503)
        versions_by_run[version['range_run_id']].append(version)
    reference_days, reference_reason = common_window(
        [[v['trade_date'] for v in values if v['trade_date'] is not None] for values in versions_by_run.values()],
        calendar_by_day, last, window_days)
    observations = set(observation_keys(versions, members, [], calendar, last))
    observations.update(reference_observations(versions, members, reference_days))
    market = Market(reader.load(symbols=[], start=first['start_trade_date'].isoformat(), end=last,
                               cutoff=last, benchmark='000300.SH', observations=sorted(observations), calendar=calendar))
    costs = cost_contract(.95, 5.95)
    outcomes = defaultdict(dict)
    for version in versions:
        # Legacy five-day results retain exactly the old active-scope inputs.
        items = [item for item in grouped[version['list_version_id']] if item['action'] != 'EXIT']
        decisions = outcomes[version['range_run_id']]
        decision = str(version['decision_trade_date'])
        if decision in decisions:
            raise WorkbenchError('RANGE_DUPLICATE_DECISION', '同一回放决策日有多份已提交名单。', 503)
        decisions[decision] = cohort(version, items, market, cutoff.isoformat(), costs)
    common = set.intersection(*[{day for day, row in outcomes[rid].items() if row['excess_bps'] is not None}
                                for rid in runs_by_id])
    result = []
    reference_set = set(reference_days)
    if window_days != 'ALL':
        common = {d for d in common if outcomes[next(iter(runs_by_id))][d]['date'] in reference_set}
    for rid, run in runs_by_id.items():
        decisions = outcomes[rid]
        if len(decisions) != run['completed_day_count']:
            raise WorkbenchError('RANGE_LIST_CHAIN_INCOMPLETE', '完成日数与可核验的名单哈希数量不符。', 503)
        own = decisions.values() if window_days == 'ALL' else [row for row in decisions.values() if row['date'] in reference_set]
        result.append(dict(**_public_run(run), own=summarize(own),
                           common=summarize([decisions[d] for d in sorted(common)])))
    reference = compare_reference_portfolios(versions_by_run, grouped, market, reference_days, costs,
                                             window_days, reference_reason)
    return dict(items=result, common_days=len(common), cost=costs, cutoff=cutoff, benchmark='000300.SH',
                reference_portfolio=reference)


class RangeComparison:
    def options(self):
        with ReadRepository().transaction() as repo:
            runs = repo.rows(RUN_SQL + ' ORDER BY b.end_trade_date DESC,b.created_at DESC,r.range_run_id')
            pit_window = ComparisonPitWindow(rows=repo.rows)
            return [dict(**_public_run(run), group_id=group_key(run, pit_window=pit_window)) for run in runs]

    def get(self, run_ids, window_days='ALL'):
        ids = run_ids.split(',')
        with ReadRepository().transaction() as repo:
            runs = repo.rows(RUN_SQL + ' AND r.range_run_id=ANY(%s) ORDER BY name,r.range_run_id', (ids,))
            selection(runs, ids, pit_window=ComparisonPitWindow(rows=repo.rows))
            return build_report(repo, ComparisonMarketReader(), runs, reporting_cutoff(datetime.now(CN)), window_days)
