from contextlib import closing
from datetime import date, timedelta
import json
import os
from types import SimpleNamespace

import psycopg2
from psycopg2.extras import RealDictCursor
import pytest

from backend.services.advisory_historical_range import input_source_plan
from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.pit_comparison_identity import ComparisonPitWindow
from backend.services.advisory_workbench import stitched_comparison
from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY
from backend.services.advisory_program import normalize_advisory_review_policy
from backend.services.advisory_workbench.projection import WorkbenchError
from backend.services.advisory_workbench.range_comparison import build_report, group_key, selection
from backend.services.canonical_equity_pit import CANONICAL_PIT_AUTHORITY_ID, canonical_rule_parameters_digest
from backend.services.canonical_pit_inference_boundary import resolve_inference_pit_identity
from backend.tests.advisory_historical_range.test_input_source_plan import CALENDAR, _canonical_policy, _snapshot
from backend.tests.paper_trading_v2.fixtures_dev_db import _dev_dsn


GRID = ["2026-01-09", "2026-01-12"]


def run(rid, **overrides):
    return dict(dict(range_run_id=rid, package_id=rid, source_program_id=None,
                     research_program_id='research-' + rid, source_binding_version_id=None,
                     dataset_sha256='s', ordered_trade_dates_hash=canonical_json_sha256(GRID), list_semantics_hash='list',
                     selection_semantics_hash='selection', start_trade_date=date(2026, 1, 9),
                     end_trade_date=date(2026, 1, 12), trade_date_count=2, completed_day_count=1), **overrides)


@pytest.fixture
def planned_run(tmp_path):
    policy = _canonical_policy()
    _snapshot(tmp_path, policy=policy)
    profile_path = tmp_path / "active.json"
    profile = json.loads(profile_path.read_bytes())
    dataset = profile["components"]["dataset_manifest_file_sha256"]
    profile["components"]["dataset_manifest_sha256"] = dataset
    profile_path.write_text(json.dumps(profile), encoding="utf-8")
    snapshot = input_source_plan.freeze_file_source(profile_path=profile_path)
    pit = dict(mode="canonical_v2_rolling_runtime", authority_id=CANONICAL_PIT_AUTHORITY_ID,
               universe_key=policy["universe_key"], rule_version=policy["rule_version"],
               rule_parameters_digest=canonical_rule_parameters_digest(), activation_generation=1,
               activation_envelope_digest="a" * 64, state_source_digest="b" * 64,
               expected_source_commit="commit", coverage_start=CALENDAR[0], coverage_end=CALENDAR[-1])

    def create(rid, *, file_only=False, last_cutoff=None, **pit_override):
        dates = CALENDAR[1:3] if file_only else CALENDAR[1:]
        days = [dict(decision_date=d, data_cutoff=d, target_trade_date=d, history_start=CALENDAR[0]) for d in dates]
        if last_cutoff:
            days[-1]["data_cutoff"] = last_cutoff
        plan = input_source_plan.build_source_plan(
            consumer_scope="ADVISORY", run_id=rid, trading_calendar=CALENDAR, native_policy=policy,
            days=days, file_source=snapshot, mode="FILE_ONLY" if file_only else "FILE_THEN_DATABASE",
            runtime_pit_identity={**pit, **pit_override}, package_identity=(rid, "c" * 64),
        )
        return run(rid, dataset_sha256=dataset, source_plan=plan,
                   start_trade_date=date.fromisoformat(dates[0]), end_trade_date=date.fromisoformat(dates[-1]),
                   trade_date_count=len(dates), ordered_trade_dates_hash=canonical_json_sha256(dates))

    return create


@pytest.mark.parametrize('drift', ['dataset', 'manifest', 'selection', 'list', 'binding', 'runtime', 'policy'])
def test_stitch_requires_current_frozen_strategy_semantics(monkeypatch, drift):
    policy = SIGNAL_RECOMMENDATION_POLICY
    review_policy = normalize_advisory_review_policy({}, target_count=20)
    live = SimpleNamespace(program_id='p', recommendation_policy_version=policy, target_count=20,
                           entry_price_basis='next_open_executable', exit_price_basis='next_open_executable',
                           review_policy=review_policy)
    monkeypatch.setattr(stitched_comparison, '_program_from_row', lambda _: live)
    monkeypatch.setattr(stitched_comparison, 'current_selection_hash', lambda: 'selection')
    frozen = dict(
        program_config=dict(program_version=1, target_count=20, recommendation_policy_version=policy,
                            entry_price_basis=live.entry_price_basis, exit_price_basis=live.exit_price_basis),
        runtime_config={'advisory_recommendation_policy_version': policy}, review_policy=review_policy,
        style_profile_hash=None,
    )
    for key in ('program_config', 'runtime_config', 'review_policy'):
        frozen[key + '_hash'] = canonical_json_sha256(frozen[key])
    archive = run('archive', package_id='pkg', manifest_sha256='a' * 64,
                  dataset_sha256=stitched_comparison.DATASET_SHA256,
                  selection_semantics_hash='selection',
                  list_semantics_hash=stitched_comparison.current_list_semantics().semantics_hash,
                  source_program_id='p', source_binding_version_id='b')
    binding = dict(binding_version_id='b', program_version=1, package_ids=['pkg'],
                   manifest_sha256='a' * 64, runtime_config_json={})
    assert stitched_comparison.matches_program(archive, frozen, {}, binding, unique_package=True)
    if drift == 'binding':
        binding['binding_version_id'] = 'different'
    elif drift == 'runtime':
        binding['runtime_config_json'] = {'universe_selection': {'mode': 'fixed', 'pool_ids': ['other']}}
    elif drift == 'policy':
        live.recommendation_policy_version = 'legacy'
    else:
        archive[f'{drift}_sha256' if drift in {'dataset', 'manifest'} else f'{drift}_semantics_hash'] = 'different'
    assert not stitched_comparison.matches_program(archive, frozen, {}, binding, unique_package=True)


@pytest.mark.parametrize('override', [dict(dataset_sha256=None), dict(dataset_sha256='different'),
                                     dict(ordered_trade_dates_hash='different'), dict(list_semantics_hash='old'),
                                     dict(package_id='a'), dict(source_plan=None)])
def test_rejects_incompatible_or_duplicate_runs(planned_run, override):
    with pytest.raises(WorkbenchError):
        selection([planned_run('a'), {**planned_run('b'), **override}], ['a', 'b'])


@pytest.mark.parametrize("file_only", [True, False])
def test_common_source_is_independent_of_package_and_plan_id(planned_run, file_only):
    runs = [planned_run(rid, file_only=file_only) for rid in ("a", "b")]
    assert runs[0]["source_plan"]["plan_hash"] != runs[1]["source_plan"]["plan_hash"]
    assert group_key(runs[0]) == group_key(runs[1]) and group_key(runs[0])
    selection(runs, ["a", "b"])


@pytest.mark.parametrize("override", [dict(state_source_digest="d" * 64), dict(activation_generation=2)])
def test_mixed_source_requires_the_same_database_pit(planned_run, override):
    a, b = planned_run("a"), planned_run("b", **override)
    assert a["dataset_sha256"] == b["dataset_sha256"]
    assert group_key(a) != group_key(b)
    with pytest.raises(WorkbenchError, match="数据版本"):
        selection([a, b], ["a", "b"])


def test_group_ignores_only_proven_pit_tail_extensions(planned_run):
    a = planned_run("a")
    extended = planned_run("b", state_source_digest="d" * 64, coverage_end="2026-01-23")
    revised = planned_run("c", state_source_digest="e" * 64, coverage_end="2026-01-23")
    current = resolve_inference_pit_identity(extended["source_plan"]["runtime_pit_identity"], version_tag="historical").binding
    current_members = [{"ts_code": "A", "eligible_start": a["start_trade_date"], "eligible_end": a["end_trade_date"]}]
    proofs = []
    verified_predecessors = {"b" * 64}

    class Authority:
        def resolve_live_binding(self):
            return current

        def verifies_rolling_predecessor(self, **kwargs):
            proofs.append(kwargs["source_digest"])
            return kwargs["source_digest"] in verified_predecessors

    def rows(sql, params):
        assert "greatest(eligible_start" in sql and "least(eligible_end" in sql
        assert params[0:2] == (a["start_trade_date"], a["end_trade_date"])
        return current_members

    window = ComparisonPitWindow(rows=rows, authority_resolver=Authority())
    group = group_key(a, pit_window=window)
    assert group and group == group_key(extended, pit_window=window)
    selection([a, extended], ["a", "b"], pit_window=window)
    assert group != group_key(revised, pit_window=window)
    with pytest.raises(WorkbenchError):
        selection([a, revised], ["a", "c"], pit_window=window)
    assert proofs == ["b" * 64, "e" * 64]
    later = planned_run("late", state_source_digest="f" * 64, coverage_end="2026-01-24")
    current = resolve_inference_pit_identity(later["source_plan"]["runtime_pit_identity"], version_tag="historical").binding
    verified_predecessors.add("d" * 64)
    next_window = ComparisonPitWindow(rows=rows, authority_resolver=Authority())
    assert group_key(a, pit_window=next_window) == group_key(extended, pit_window=next_window) == group
    assert group_key(later, pit_window=next_window) == group
    # A change within the window changes the signature even at equal coverage.
    current = resolve_inference_pit_identity(revised["source_plan"]["runtime_pit_identity"], version_tag="historical").binding
    current_members = [{**current_members[0], "ts_code": "B"}]
    changed = ComparisonPitWindow(rows=rows, authority_resolver=Authority())
    assert group_key(revised, pit_window=changed) != group


def test_same_execution_and_pit_but_different_prediction_source_is_not_comparable(planned_run):
    a, b = planned_run("a"), planned_run("b", last_cutoff=CALENDAR[-2])
    left, right = a["source_plan"], b["source_plan"]
    assert left["runtime_pit_identity"] == right["runtime_pit_identity"]
    assert left["routes"][-1]["source"] == right["routes"][-1]["source"] == "DATABASE"
    assert left["routes"][-1]["prediction_input"]["source"] == "DATABASE"
    assert right["routes"][-1]["prediction_input"]["source"] == "DATASET_FILES"
    assert group_key(a) and group_key(b) and group_key(a) != group_key(b)
    with pytest.raises(WorkbenchError, match="数据版本"):
        selection([a, b], ["a", "b"])


@pytest.mark.parametrize("field", ["runtime_pit_identity", "routes", "component_coverage", "plan_hash"])
def test_missing_or_inconsistent_frozen_source_is_not_comparable(planned_run, field):
    row = planned_run("a")
    plan = row["source_plan"]
    plan.pop(field)
    if field != "plan_hash":
        plan.pop("plan_hash")
        plan["plan_hash"] = input_source_plan.digest(plan)
    assert group_key(row) is None
    with pytest.raises(WorkbenchError, match="数据版本"):
        selection([row], ["a"])


def report(*, bad_count=False, missing_quote=False, calendar_change=None, grid=GRID, window_days='ALL'):
    runs = [run('a', completed_day_count=2), run('b')]
    friday = runs[0]['start_trade_date']
    dates = [friday + timedelta(days=i) for i in range(12)]
    calendar = [dict(cal_date=d, is_trading=d.weekday() < 5) for d in dates]
    for row in runs:
        row.update(end_trade_date=date.fromisoformat(grid[-1]), trade_date_count=len(grid),
                   ordered_trade_dates_hash=canonical_json_sha256(grid))
    if calendar_change:
        calendar_change(calendar)
    lists = [dict(range_run_id=rid, decision_trade_date=dates[n], list_version_id=rid + str(n),
                  entered_count=1, held_count=0, exit_count=0, active_count=2 if bad_count else 1)
             for rid, n in [('a', 0), ('a', 3), ('b', 0)]]
    items = [dict(list_version_id=v['list_version_id'], symbol=v['range_run_id'], action='ENTER', reason_codes_json=[]) for v in lists]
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

    return build_report(repo, SimpleNamespace(load=load), runs, dates[-1], window_days)


def test_partial_run_compares_only_shared_day_from_next_session_open():
    result = report()
    assert result['common_days'] == 1
    full, partial = result['items']
    assert [r['own']['net']['sample_count'] for r in (full, partial)] == [2, 1]
    expected = (1.1 * (1 - .000595) / (1 + .000095) - 1) * 10000
    for row in result['items']:
        assert row['common']['net']['avg_return_bps'] == pytest.approx(expected)
        assert row['common']['excess']['avg_return_bps'] == pytest.approx(expected - 100)


@pytest.mark.parametrize('window_days', ['60', '120'])
def test_short_window_build_report_aligns_partial_runs_and_keeps_common_reference_date(window_days):
    result = report(window_days=window_days)
    reference = result['reference_portfolio']
    assert reference['window'] == window_days and reference['window_trade_days'] == 1
    assert reference['trading_dates'] == ['2026-01-12']
    assert [point['date'] for point in reference['benchmark']['series']] == reference['trading_dates']
    assert all(view['status'] == 'READY' and [point['date'] for point in view['series']] == reference['trading_dates']
               for views in reference['portfolios'].values() for view in views.values())
    assert [r['own']['net']['sample_count'] for r in result['items']] == [1, 1]


def test_missing_quote_preserves_unknown_and_excludes_common_date():
    result = report(missing_quote=True)
    assert result['common_days'] == 0
    assert result['items'][1]['own']['net']['avg_return_bps'] is None
    assert result['items'][1]['own']['status_counts'] == {'UNKNOWN': 1}


def test_short_list_fails_checked_header_count():
    with pytest.raises(WorkbenchError, match='计数'):
        report(bad_count=True)


@pytest.mark.parametrize("change", [
    lambda calendar: calendar[3].update(is_trading=False),
    lambda calendar: calendar.pop(3),
    lambda calendar: calendar.pop(1),
    lambda calendar: (calendar[3].update(is_trading=False), calendar[2].update(is_trading=True)),
])
def test_calendar_drift_cannot_shift_entry_or_maturity(change):
    grid = [*GRID, "2026-01-13", "2026-01-14", "2026-01-15", "2026-01-16", "2026-01-19"]
    with pytest.raises(WorkbenchError, match="日历"):
        report(calendar_change=change, grid=grid)


def test_post_range_calendar_extends_maturity_only():
    assert report()["items"][0]["own"]["net"]["sample_count"] == 2
    result = report(calendar_change=lambda cal: cal.pop(5))
    assert result["common_days"] == 0
    assert result["items"][0]["own"]["status_counts"] == {"CALENDAR_UNKNOWN": 2}


_LEDGER = """
    WITH advisory_historical_range_day_run
        (range_run_id, day_run_id, ordinal, decision_trade_date, status, list_version_id, list_version_hash) AS (
        VALUES ('mixed','d1',1,DATE '2026-01-09','COMPLETE','v1','h1'),
               ('mixed','d2',2,DATE '2026-01-12','VALID_NO_CANDIDATE','v2','h2'),
               ('mixed','d3',3,DATE '2026-01-13','FAILED','v3','h3'),
               ('empty','d4',1,DATE '2026-01-09','VALID_NO_CANDIDATE','v4','h4'),
               ('empty','d5',2,DATE '2026-01-12','VALID_NO_CANDIDATE','v5','h5'),
               ('blank','d6',1,DATE '2026-01-09','COMPLETE','v6','h6'),
               ('missing','d7',1,DATE '2026-01-09','VALID_NO_CANDIDATE','v7','h7'),
               ('drift','d8',1,DATE '2026-01-09','VALID_NO_CANDIDATE','v8','h8'),
               ('held','d9',1,DATE '2026-01-09','VALID_NO_CANDIDATE','v9','h9')
    ), advisory_historical_range_list_version AS (
        SELECT range_run_id,day_run_id,list_version_id,
               CASE WHEN day_run_id='d8' THEN 'changed' ELSE list_version_hash END AS list_content_hash,
               (day_run_id IN ('d1','d9'))::int AS active_count,(day_run_id='d1')::int AS enter_count,
               (day_run_id='d9')::int AS hold_count, 0 AS exit_count
        FROM advisory_historical_range_day_run WHERE day_run_id<>'d7'
    ), advisory_historical_range_list_item(list_version_id,symbol,action,reason_codes_json) AS (
        VALUES ('v1','a','ENTER','[]'::jsonb), ('v6','b','WATCH','[]'::jsonb), ('v9','a','HOLD','[]'::jsonb)
    )
"""


@pytest.mark.skipif(os.getenv("AISTOCK_DEV_DB_E2E") != "1", reason="requires the existing DEV PostgreSQL instance")
def test_range_run_sql_supersedes_only_the_matching_sibling():
    from backend.services.advisory_workbench.range_comparison import RUN_SQL

    fixture = """
    WITH advisory_historical_range_batch(batch_id,supersedes_batch_id,status,canonical_batch_id) AS (
      VALUES ('parent',NULL,'PARTIAL',NULL), ('child','parent','COMPLETED',NULL),
        ('cancelled','parent','CANCELLED',NULL), ('queued','parent','PLANNING',NULL),
        ('full-parent',NULL,'PARTIAL',NULL), ('full-child','full-parent','COMPLETED',NULL),
        ('grandchild','child','COMPLETED',NULL)
    ), source_runs(range_run_id,batch_id,package_id,research_program_id,status) AS (
      VALUES ('p-lgb','parent','LGB','lgb','PARTIAL'), ('p-tcn','parent','TCN','tcn','COMPLETED'),
        ('p-other','parent','LGB','other-lgb','COMPLETED'), ('p-lstm','parent','LSTM','lstm','PARTIAL'),
        ('c-lgb','child','LGB','lgb','COMPLETED'), ('cancel-lstm','cancelled','LSTM','lstm','CANCELLED'),
        ('g-lgb','grandchild','LGB','lgb','COMPLETED'), ('fp-a','full-parent','A','a','PARTIAL'),
        ('fp-b','full-parent','B','b','PARTIAL'), ('fc-a','full-child','A','a','COMPLETED'),
        ('fc-b','full-child','B','b','COMPLETED')
    ), advisory_historical_range_run AS (
      SELECT *, '1'::text AS package_version, 'manifest'::text AS manifest_sha256,
        NULL::text AS source_program_id, NULL::text AS source_binding_version_id,
        1 AS completed_day_count, '{}'::jsonb AS frozen_program_json FROM source_runs
    ), batches AS (
      SELECT *, DATE '2026-01-05' AS start_trade_date, DATE '2026-12-04' AS end_trade_date,
        223 AS trade_date_count, 'days'::text AS ordered_trade_dates_hash,
        'selection'::text AS selection_semantics_hash, 'list'::text AS list_semantics_hash
      FROM advisory_historical_range_batch
    ), advisory_program(program_id,program_name) AS (SELECT NULL::text,NULL::text WHERE FALSE),
    advisory_historical_range_summary(range_run_id) AS (SELECT NULL::text WHERE FALSE)
    """
    # The SQL uses the production columns, with an isolated CTE in place of the
    # actual batch/run tables. No data is inserted or changed in DEV.
    sql = RUN_SQL.replace("app.", "").replace("advisory_historical_range_batch", "batches")
    with closing(psycopg2.connect(**_dev_dsn())) as conn:
        conn.set_session(readonly=True)
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(fixture + sql)
            visible = {row["range_run_id"] for row in cursor.fetchall()}
    assert visible == {"p-tcn", "p-other", "p-lstm", "g-lgb", "fc-a", "fc-b"}


@pytest.mark.skipif(os.getenv("AISTOCK_DEV_DB_E2E") != "1", reason="requires the existing DEV PostgreSQL instance")
def test_successful_day_sql_preserves_empty_lists_and_rejects_broken_chain():
    # Execute the production joins, status filter and ANY parameters against read-only CTEs.
    with closing(psycopg2.connect(**_dev_dsn())) as conn:
        conn.set_session(readonly=True)

        def rows(sql, params):
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(_LEDGER + sql.replace("app.", ""), params)
                return [dict(row) for row in cursor.fetchall()]

        calendar = [dict(cal_date=date(2026, 1, n), is_trading=n not in (10, 11, 17, 18)) for n in range(9, 20)]
        repo = SimpleNamespace(rows=rows, calendar=lambda start, end: calendar)
        reader = SimpleNamespace(load=lambda **kw: dict(calendar=calendar, prices=[], suspended=[], benchmark=[]))
        result = build_report(repo, reader, [run("mixed", completed_day_count=2),
                              run("empty", completed_day_count=2), run("blank"), run("held")], date(2026, 1, 19))
        mixed, empty, blank, held = [r["own"] for r in result["items"]]
        assert mixed["status_counts"] == {"UNKNOWN": 1, "NOT_EVALUATED_EMPTY_SCOPE": 1}
        assert empty["status_counts"] == {"NOT_EVALUATED_EMPTY_SCOPE": 2}
        assert blank["status_counts"] == {"NOT_EVALUATED_EMPTY_SCOPE": 1}
        assert held["status_counts"] == {"UNKNOWN": 1}
        assert result["common_days"] == 0 and empty["net"]["avg_return_bps"] is None
        for rid in ("missing", "drift"):
            with pytest.raises(WorkbenchError) as error:
                build_report(repo, reader, [run(rid)], date(2026, 1, 19))
            assert error.value.code == "RANGE_LIST_CHAIN_INCOMPLETE"
