"""Project verified historical-range lists into the workbench cohort contract."""
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date
from functools import lru_cache
from pathlib import Path

from backend.services.advisory_historical_range.canonical import canonical_json_sha256
from backend.services.advisory_historical_range.semantics import current_list_semantics
from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY
from backend.services.advisory_program import _program_from_row, normalize_advisory_review_policy

from .range_comparison import LIST_SQL, RUN_SQL, _source_identity


# The requested continuity window uses this signed release. Selecting a newer
# archive requires matching its frozen source contract explicitly.
DATASET_SHA256 = 'f003224d7c3c69d9f054f04788968740c498ee001d92313ddb1b177b83e7e295'
COMPLETE_RUN_SQL = RUN_SQL + """ AND r.status='COMPLETED'
    AND r.completed_day_count=b.trade_date_count AND b.start_trade_date<=%s
    AND r.package_id=ANY(%s)
    AND r.frozen_program_json#>>'{selection_input_source_plan,file_source,binding,profile,components,dataset_manifest_sha256}'=%s
    ORDER BY b.trade_date_count DESC,b.end_trade_date DESC,r.finished_at DESC,r.range_run_id"""
FROZEN_PROGRAM_SQL = """SELECT range_run_id,
    frozen_program_json->'program_config' AS program_config,
    frozen_program_json->'runtime_config' AS runtime_config,
    frozen_program_json->'review_policy' AS review_policy,
    frozen_program_json->>'style_profile_hash' AS style_profile_hash,
    program_config_hash,runtime_config_hash,review_policy_hash
    FROM app.advisory_historical_range_run WHERE range_run_id=ANY(%s)"""
ACTIVITY_ITEMS_SQL = """SELECT list_version_id,symbol,action,rank
    FROM app.advisory_historical_range_list_item
    WHERE list_version_id=ANY(%s) AND action IN ('ENTER','HOLD')
    ORDER BY list_version_id,rank NULLS LAST,symbol"""


@lru_cache(maxsize=1)
def current_selection_hash():
    from backend.services.advisory_historical_range.composition import (
        _historical_range_code_set_hash, _R5_SELECTION_CLOSURE,
    )

    return _historical_range_code_set_hash(Path(__file__).resolve().parents[3], _R5_SELECTION_CLOSURE)


def _runtime_semantics(config, *, separate_account):
    config = dict(config)
    if config.get('universe_selection') == {'mode': 'stock_universe', 'pool_ids': []}:
        config.pop('universe_selection')
    if separate_account and isinstance(config.get('advisory_account_decision'), dict):
        # The historical recommendation book has its own account and stream.
        # Every model, package and runtime-variant field must still agree.
        config['advisory_account_decision'] = {
            k: v for k, v in config['advisory_account_decision'].items()
            if k not in {'account_id', 'snapshot_stream_id'}
        }
    return config


def matches_program(run, frozen, program, binding, *, unique_package):
    if (binding['package_ids'] != [run['package_id']]
            or binding['manifest_sha256'] != run['manifest_sha256']
            or run['dataset_sha256'] != DATASET_SHA256
            or run['selection_semantics_hash'] != current_selection_hash()
            or run['list_semantics_hash'] != current_list_semantics().semantics_hash):
        return False
    live = _program_from_row(program)
    policy = live.recommendation_policy_version
    if policy != SIGNAL_RECOMMENDATION_POLICY:
        return False
    if any(canonical_json_sha256(frozen[k]) != frozen[k + '_hash']
           for k in ('program_config', 'runtime_config', 'review_policy')):
        return False
    config = frozen['program_config']
    if (config.get('target_count') != live.target_count
            or config.get('entry_price_basis') != live.entry_price_basis
            or config.get('exit_price_basis') != live.exit_price_basis
            or config.get('recommendation_policy_version') != policy
            or frozen['style_profile_hash'] is not None
            or frozen['review_policy'] != normalize_advisory_review_policy(live.review_policy, target_count=live.target_count)):
        return False
    separate = run['source_program_id'] is None
    if separate:
        if (not unique_package or run['source_binding_version_id'] is not None
                or not (frozen['runtime_config'].get('advisory_account_decision') or {}).get('runtime_variant_hash')):
            return False
    elif (run['source_program_id'] != live.program_id
            or run['source_binding_version_id'] != binding['binding_version_id']
            or config.get('program_version') != binding['program_version']):
        return False
    live_config = dict(binding['runtime_config_json'] or {})
    live_config.setdefault('advisory_recommendation_policy_version', policy)
    return _runtime_semantics(live_config, separate_account=separate) == _runtime_semantics(
        frozen['runtime_config'], separate_account=separate)


def eligible_runs(repo, programs, bindings, end):
    package_counts = Counter(package for binding in bindings.values() for package in binding['package_ids'])
    if not package_counts:
        return {}
    runs = repo.rows(COMPLETE_RUN_SQL, (end, list(package_counts), DATASET_SHA256))
    frozen = {row['range_run_id']: row for row in repo.rows(
        FROZEN_PROGRAM_SQL, (list({run['range_run_id'] for run in runs}),))} if runs else {}
    result = defaultdict(list)
    for run in runs:
        for program in programs:
            pid = program['program_id']
            binding = bindings.get(pid)
            if (not binding or run['range_run_id'] not in frozen
                    or not matches_program(run, frozen[run['range_run_id']], program, binding,
                                           unique_package=package_counts[run['package_id']] == 1)):
                continue
            try:
                identity = _source_identity(run)
            except (KeyError, TypeError, ValueError, AttributeError, StopIteration):
                # An unverifiable archive cannot fill a forward coverage gap.
                continue
            if identity:
                result[pid].append(run)
    return result


def publication_key(row):
    return row['program_id'], row['binding_version_id'], str(row['trade_date'])


def resolve_handoff_collisions(headers, historical):
    """Replace only a verified handoff where an eligible archive supplies its date."""
    unknown = defaultdict(list)
    for row in headers:
        if row['source'] == 'UNKNOWN':
            unknown[publication_key(row)].append(row)

    replaceable = set()
    for key, rows in unknown.items():
        row = rows[0]
        prefixes = row.get('historical_prefixes')
        if (len(rows) == 1 and row.get('version_status') == 'PUBLISHED'
                and row.get('declared_data_source') == 'HISTORICAL_STATE_HANDOFF'
                and isinstance(prefixes, dict) and prefixes
                and row.get('historical_prefixes_sha256') == canonical_json_sha256(prefixes)):
            replaceable.add(key)

    chosen = [row for row in historical
              if publication_key(row) not in unknown or publication_key(row) in replaceable]
    replaced = {publication_key(row) for row in chosen} & replaceable
    retained = [row for row in headers if row['source'] != 'UNKNOWN' or publication_key(row) not in replaced]
    return retained, chosen


def project_history(repo, runs, bindings, first_forward, calendar_days, start, end):
    """Return original members for verified pre-forward target dates only."""
    if not runs:
        return [], []
    ids = [run['range_run_id'] for candidates in runs.values() for run in candidates]
    archived = defaultdict(list)
    for row in repo.rows(LIST_SQL, (ids,)):
        archived[row['range_run_id']].append(row)
    chosen = {}
    live_dates = set(calendar_days)
    for pid, candidates in runs.items():
        binding = bindings[pid]
        boundary = first_forward.get(pid) or binding.get('effective_from_trade_date')
        end_before = str(boundary) if boundary else date.max.isoformat()
        for run in candidates:
            archive = archived[run['range_run_id']]
            decisions = [str(row['decision_trade_date']) for row in archive]
            expected = [row['decision_date'] for row in run['source_plan']['routes']]
            if decisions != expected or len(set(decisions)) != run['completed_day_count']:
                continue
            # Check the frozen decision grid wherever the comparison calendar overlaps it.
            overlap_start = max(expected[0], calendar_days[0]) if calendar_days else expected[0]
            overlap_end = min(expected[-1], calendar_days[-1]) if calendar_days else expected[-1]
            if [day for day in expected if overlap_start <= day <= overlap_end] != [
                day for day in calendar_days if overlap_start <= day <= overlap_end
            ]:
                continue
            selected = {}
            for row, decision in zip(archive, decisions, strict=True):
                next_index = bisect_right(calendar_days, decision)
                if next_index == len(calendar_days) or decision not in live_dates:
                    continue
                target = calendar_days[next_index]
                if str(start) <= target <= str(end) and target < end_before:
                    selected[row['list_version_id']] = dict(
                        row, trade_date=target, program_id=pid, source='HISTORICAL_RANGE',
                        binding_version_id=binding['binding_version_id'], waiting_count=0,
                    )
            if selected:
                chosen.update(selected)
                break
    if not chosen:
        return [], []
    grouped = defaultdict(list)
    for row in repo.rows(ACTIVITY_ITEMS_SQL, (list(chosen),)):
        grouped[row['list_version_id']].append(row)
    versions, items = [], []
    for lid, version in chosen.items():
        rows = grouped[lid]
        counts = Counter(row['action'] for row in rows)
        if (len({row['symbol'] for row in rows}) != version['active_count']
                or counts != Counter({'ENTER': version['entered_count'], 'HOLD': version['held_count']})):
            continue
        versions.append(version)
        items.extend(dict(row, program_id=version['program_id'], binding_version_id=version['binding_version_id'],
                          item_state='ACTIVE') for row in rows)
    return versions, items

