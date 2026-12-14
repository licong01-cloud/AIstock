"""Compare immutable range lists using the workbench's fixed five-session cohort."""
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime

from backend.services.advisory_historical_range.program_performance import cost_contract, reporting_cutoff
from .comparison_market import ComparisonMarketReader, Market, observation_keys
from .comparison_metrics import cohort, summarize
from .projection import WorkbenchError, identity
from .quotes import CN
from .repository import ReadRepository


RUN_SQL = """SELECT r.range_run_id,r.batch_id,r.package_id,r.package_version,r.manifest_sha256,
    r.research_program_id,r.source_program_id,r.source_binding_version_id,
    coalesce(p.program_name,r.package_id) AS name,r.status,r.completed_day_count,
    b.start_trade_date,b.end_trade_date,b.trade_date_count,b.ordered_trade_dates_hash,
    b.selection_semantics_hash,b.list_semantics_hash,
    r.frozen_program_json#>>'{selection_input_source_plan,file_source,binding,profile,components,dataset_manifest_sha256}'
        AS dataset_sha256,
    EXISTS (SELECT 1 FROM app.advisory_historical_range_summary s WHERE s.range_run_id=r.range_run_id)
        AS has_archived_summary
    FROM app.advisory_historical_range_run r JOIN app.advisory_historical_range_batch b USING(batch_id)
    LEFT JOIN app.advisory_program p ON p.program_id=r.source_program_id
    WHERE r.completed_day_count>0 AND b.status <> 'CANCELLED' AND b.canonical_batch_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM app.advisory_historical_range_batch replacement
                      WHERE replacement.supersedes_batch_id=b.batch_id AND replacement.status <> 'CANCELLED')"""

LIST_SQL = """SELECT d.decision_trade_date,l.range_run_id,l.list_version_id,l.list_content_hash,
    l.active_count,l.enter_count AS entered_count,l.hold_count AS held_count
    FROM app.advisory_historical_range_day_run d JOIN app.advisory_historical_range_list_version l
      ON l.day_run_id=d.day_run_id AND l.range_run_id=d.range_run_id AND l.list_version_id=d.list_version_id
      AND l.list_content_hash=d.list_version_hash
    WHERE d.range_run_id=ANY(%s) AND d.status='COMPLETE' ORDER BY d.range_run_id,d.ordinal"""


def group_key(run):
    keys = ('dataset_sha256', 'ordered_trade_dates_hash', 'list_semantics_hash', 'selection_semantics_hash',
            'start_trade_date', 'end_trade_date', 'trade_date_count')
    return identity([run[k] for k in keys]) if all(run[k] for k in keys) else None


def selection(runs, requested):
    if not runs or len(runs) != len(requested) or {r['range_run_id'] for r in runs} != set(requested):
        raise WorkbenchError('RANGE_RUN_UNAVAILABLE', '所选回放运行不存在或已被替代。')
    groups = {group_key(r) for r in runs}
    if None in groups or len(groups) != 1:
        raise WorkbenchError('RANGE_SOURCE_MISMATCH', '比较需要相同的数据版本、交易日历及名单规则。')
    if len({r['package_id'] for r in runs}) != len(runs):
        raise WorkbenchError('RANGE_PACKAGE_DUPLICATE', '同一策略包请选择一次回放。')


def build_report(repo, reader, runs, cutoff):
    runs_by_id = {r['range_run_id']: r for r in runs}
    first = runs[0]
    calendar = repo.calendar(first['start_trade_date'], first['end_trade_date'])
    days = sorted(str(r['cal_date']) for r in calendar if r['is_trading'])
    calendar_by_day = Market(dict(calendar=calendar, prices=[], suspended=[], benchmark=[]))
    versions = repo.rows(LIST_SQL, (list(runs_by_id),))
    by_list = {v['list_version_id']: v for v in versions}
    members = repo.rows("""SELECT list_version_id,symbol,action FROM app.advisory_historical_range_list_item
        WHERE list_version_id=ANY(%s) AND action IN ('ENTER','HOLD') ORDER BY list_version_id,symbol""",
                        (list(by_list),))
    grouped = defaultdict(list)
    for version in versions:
        decision = str(version['decision_trade_date'])
        idx = bisect_right(days, decision)
        target = days[idx] if idx < len(days) else None
        if decision not in calendar_by_day.positions or not target or not calendar_by_day.covers(decision, target):
            target = None
        run = runs_by_id[version['range_run_id']]
        version.update(trade_date=target, program_id=run['research_program_id'] or run['source_program_id'],
                       binding_version_id=run['source_binding_version_id'], source='HISTORICAL_RANGE',
                       waiting_count=0)
    for item in members:
        version = by_list[item['list_version_id']]
        item.update(program_id=version['program_id'], binding_version_id=version['binding_version_id'],
                    item_state='ACTIVE')
        grouped[item['list_version_id']].append(item)
    last = min(cutoff.isoformat(), days[-1]) if days else cutoff.isoformat()
    observations = observation_keys(versions, members, [], calendar, last)
    market = Market(reader.load(symbols=[], start=first['start_trade_date'].isoformat(), end=last,
                               cutoff=last, benchmark='000300.SH', observations=observations, calendar=calendar))
    costs = cost_contract(.95, 5.95)
    outcomes = defaultdict(dict)
    for version in versions:
        items = grouped[version['list_version_id']]
        if (len(items) != version['active_count'] or sum(i['action'] == 'ENTER' for i in items) != version['entered_count']
                or sum(i['action'] == 'HOLD' for i in items) != version['held_count']):
            raise WorkbenchError('RANGE_LIST_COUNTS_MISMATCH', '名单条目与冻结名单计数不一致。', 503)
        decisions = outcomes[version['range_run_id']]
        decision = str(version['decision_trade_date'])
        if decision in decisions:
            raise WorkbenchError('RANGE_DUPLICATE_DECISION', '同一回放决策日有多份已提交名单。', 503)
        decisions[decision] = cohort(version, items, market, cutoff.isoformat(), costs)
    common = set.intersection(*[{day for day, row in outcomes[rid].items() if row['excess_bps'] is not None}
                                for rid in runs_by_id])
    result = []
    for rid, run in runs_by_id.items():
        decisions = outcomes[rid]
        if len(decisions) != run['completed_day_count']:
            raise WorkbenchError('RANGE_LIST_CHAIN_INCOMPLETE', '完成日数与可核验的名单哈希数量不符。', 503)
        result.append(dict(**run, own=summarize(decisions.values()),
                           common=summarize([decisions[d] for d in sorted(common)])))
    return dict(items=result, common_days=len(common), cost=costs, cutoff=cutoff, benchmark='000300.SH')


class RangeComparison:
    def options(self):
        with ReadRepository().transaction() as repo:
            runs = repo.rows(RUN_SQL + ' ORDER BY b.end_trade_date DESC,b.created_at DESC,r.range_run_id')
        return [dict(**run, group_id=group_key(run)) for run in runs]

    def get(self, run_ids):
        ids = run_ids.split(',')
        with ReadRepository().transaction() as repo:
            runs = repo.rows(RUN_SQL + ' AND r.range_run_id=ANY(%s) ORDER BY name,r.range_run_id', (ids,))
            selection(runs, ids)
            return build_report(repo, ComparisonMarketReader(), runs, reporting_cutoff(datetime.now(CN)))
