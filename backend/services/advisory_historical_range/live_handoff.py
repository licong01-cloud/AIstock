"""Transfer a verified terminal recommendation state to its own live Program.

Operator-only entry; the normal backend continues to own daily publication.
No model execution, dataset configuration, SQL migration or service control.
"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

from backend.services.advisory_forward.repository import publication_timing
from backend.services.advisory_historical_range.canonical import canonical_json_sha256 as sha
from backend.services.advisory_historical_range.list_transition import _core_episode
from backend.services.advisory_list_transition import SIGNAL_RECOMMENDATION_POLICY
from backend.services.advisory_program import (
    AdvisoryProgram, AdvisoryProgramPGRepository, AdvisoryProgramService,
    AdvisoryRecommendationListItem, AdvisoryRecommendationListVersion,
    AdvisoryReviewRun, _binding_from_program, list_item_to_dict, program_to_dict,
)
from backend.services.advisory_signal_policy import dump_episodes, tracking


def item_identity(items):
    return sha([{k: v for k, v in list_item_to_dict(i).items() if k != 'created_at'}
                for i in sorted(items, key=lambda i: i.symbol)])


def publication(readback, frozen, program, binding):
    """Preserve the native state; do not rerun the transition or fabricate fills."""
    receipt = readback.receipt
    target_date = binding.effective_from_trade_date
    last = frozen.selection_input_source_plan['days'][-1]['decision_date']
    if (str(readback.decision_trade_date) != last or receipt.terminal_status != 'COMPLETE'
            or receipt.list_version.target_count != program.target_count
            or program.target_count != 10 or program.package_ids != [frozen.package_id]
            or frozen.program_config['recommendation_policy_version'] != SIGNAL_RECOMMENDATION_POLICY
            or target_date is None or target_date <= readback.decision_trade_date):
        raise ValueError('handoff requires the exact final Top10 signal day')
    carried = [e for e in receipt.episode_snapshots
               if e.recommendation_state in {'ACTIVE', 'ACTIVE_AT_RANGE_END'}
               or (e.mark_json.get('signal_tracking') or {}).get('state') in {'PAUSED', 'EXIT_PENDING'}]
    episodes, prefixes = [], {}
    for snapshot in carried:
        core = _core_episode(snapshot)
        mark = snapshot.mark_json
        factor = Decimal(str(mark['current_adjustment_factor'])) if mark.get('current_adjustment_factor') else None
        anchor = Decimal(str(mark['recommendation_anchor']))
        if factor is not None and (not factor.is_finite() or factor <= 0):
            raise ValueError('historical adjustment factor is invalid')
        if not anchor.is_finite() or anchor <= 0:
            raise ValueError('historical recommendation anchor is invalid')
        prefix = {'schema_version': 'advisory_historical_recommendation_prefix_v1',
            'start_date': str(snapshot.enter_decision_trade_date),
            'consecutive_days': core.holding_trading_days + 1, 'normalized_anchor': str(anchor),
            'source_factor': str(factor) if factor is not None else None,
            'source_cutoff': str(readback.decision_trade_date),
            'source_receipt_hash': readback.receipt_ref.semantic_content_hash}
        prefixes[core.symbol] = prefix
        episodes.append(replace(core, entry_price=float(anchor / factor) if factor is not None else None,
            still_active_mark_price=float(mark['current_raw_reference_yuan'])
            if mark.get('current_raw_reference_yuan') is not None else None,
            return_bps=core.return_bps if factor is not None else None,
            evidence={**(core.evidence or {}), 'historical_reference': prefix}))
    episodes = tuple(episodes)
    if len({e.symbol for e in episodes}) != len(episodes):
        raise ValueError('handoff source contains duplicate recommendation state')
    state = {'policy_version': SIGNAL_RECOMMENDATION_POLICY, 'episodes': dump_episodes(episodes)}
    state['state_sha256'] = sha(state)
    source = {'schema_version': 'advisory_history_live_handoff_v1',
        'range_run_id': receipt.range_run_id, 'day_run_id': receipt.day_run_id,
        'day_receipt_ref': readback.receipt_ref.model_dump(mode='json'),
        'historical_list_id': receipt.list_version.list_version_id,
        'historical_list_hash': receipt.list_version.list_content_hash,
        'package_id': frozen.package_id, 'manifest_sha256': frozen.manifest_sha256,
        'frozen_program_hash': frozen.frozen_program_hash, 'data_source': 'HISTORICAL_STATE_HANDOFF',
        'reference_execution_status': 'UNKNOWN_NOT_BROKER_EXECUTION',
        'decision_as_of_trade_date': str(readback.decision_trade_date),
        'target_trade_date': str(target_date)}
    list_id = 'advlv_' + sha([program.program_id, binding.binding_version_id, source])[:32]
    run_id = 'advr_' + sha([list_id, 'HANDOFF'])[:32]
    by_symbol = {e.symbol: e for e in episodes}
    items = []
    for old in receipt.items:
        action = old.action.value
        episode = by_symbol.get(old.symbol)
        signal = tracking(episode) if episode else {}
        paused = signal.get('state') in {'PAUSED', 'EXIT_PENDING'}
        evidence = {**source, 'signal_episode_id': episode.episode_id if episode else None,
            'advisory_signal_tracking': signal or None,
            'recommendation_policy_version': SIGNAL_RECOMMENDATION_POLICY}
        reason = old.reason_codes[0] if old.reason_codes else 'HISTORICAL_STATE_HANDOFF'
        items.append(AdvisoryRecommendationListItem(
            list_item_id='advli_' + sha([list_id, old.symbol])[:32], list_version_id=list_id,
            program_id=program.program_id, binding_version_id=binding.binding_version_id,
            symbol=old.symbol, item_state='WAITING' if paused else 'ACTIVE'
            if action in {'ENTER', 'HOLD'} else 'WATCH' if action == 'WATCH' else 'WAITING',
            action=action, reason_code=reason, rank=old.rank,
            score=float(old.score) if old.score is not None else None,
            price_basis=program.entry_price_basis, effective_trade_date=target_date,
            evidence_json=evidence, operation_advice_json={**evidence, 'action': action, 'reason_code': reason}))
    active = sum(i.item_state == 'ACTIVE' for i in items)
    if active != receipt.list_version.active_count or active > program.target_count:
        raise ValueError('handoff changed recommendation membership')
    summary = {'schema_version': 'advisory_forward_signal_summary_v1', 'signal_state': state,
        'historical_recommendation_prefixes': prefixes, 'historical_prefixes_sha256': sha(prefixes),
        'recommendation_policy_version': SIGNAL_RECOMMENDATION_POLICY, 'historical_handoff': source,
        'target_shortfall': program.target_count - active,
        'paused_tracking_count': sum(tracking(e).get('state') in {'PAUSED', 'EXIT_PENDING'} for e in episodes),
        'publication_stage': 'HISTORICAL_STATE_HANDOFF', 'manual_gate': False,
        'historical_handoff_items_sha256': item_identity(items)}
    version = AdvisoryRecommendationListVersion(
        list_version_id=list_id, program_id=program.program_id, binding_version_id=binding.binding_version_id,
        review_run_id=run_id, trade_date=target_date, previous_list_version_id=None,
        version_status='PUBLISHED', target_count=program.target_count, active_count=active,
        entered_count=sum(i.action == 'ENTER' and i.item_state == 'ACTIVE' for i in items),
        held_count=sum(i.action == 'HOLD' and i.item_state == 'ACTIVE' for i in items),
        exited_count=sum(i.action == 'EXIT' for i in items), waiting_count=sum(i.item_state == 'WAITING' for i in items),
        changed_count=sum(i.action in {'ENTER', 'EXIT'} for i in items),
        turnover_rate=None, overlap_rate=None, summary_json=summary)
    review = AdvisoryReviewRun(review_run_id=run_id, program_id=program.program_id,
        binding_version_id=binding.binding_version_id, trade_date=version.trade_date,
        run_type='RUN', status='SUCCEEDED', data_source='HISTORICAL_STATE_HANDOFF',
        runtime_config_json={'historical_handoff': source}, created_by='advisory_historical_handoff')
    payload = {'schema_version': 'advisory_forward_publication_v1', 'program_id': program.program_id,
        'program_version': program.version, 'binding_version_id': binding.binding_version_id,
        'decision_as_of_trade_date': str(readback.decision_trade_date), 'target_trade_date': str(version.trade_date),
        'selection_run_id': None, 'list_version_id': list_id, 'active_episode_state_hash': sha([]),
        'program_snapshot': program_to_dict(program), 'items': [list_item_to_dict(i) for i in items],
        'historical_handoff': source}
    return version, items, review, payload


def make_target(*, frozen, manifest, package_repository, readback, name):
    from backend.services.advisory_account_decision.signal import ensure_live_signal_binding
    if manifest.package_id != frozen.package_id or manifest.manifest_sha256 != frozen.manifest_sha256:
        raise ValueError('historical and live manifest differ')
    program_id = 'advp_' + sha(['HISTORICAL_LIVE_HANDOFF', readback.receipt.range_run_id, frozen.package_id])[:32]
    service = AdvisoryProgramService()
    config = service._validated_config(program_name=name, package_mode='single_package',
        package_ids=[frozen.package_id], target_count=frozen.program_config['target_count'], package_weights=None,
        review_policy=frozen.review_policy, entry_price_basis=frozen.program_config['entry_price_basis'],
        exit_price_basis=frozen.program_config['exit_price_basis'], review_schedule={'frequency': 'daily_after_close'})
    live = ensure_live_signal_binding(manifest=manifest, config={}, repository=package_repository,
        program_id=program_id, target_count=config['target_count'])
    old = frozen.runtime_config['advisory_account_decision']
    for key in ('package_id', 'manifest_sha256', 'runtime_variant_id', 'runtime_variant_hash'):
        if live['advisory_account_decision'][key] != old[key]:
            raise ValueError('historical and live signed model variant differ')
    live['universe_selection'] = service._normalize_universe_selection(None)
    program = AdvisoryProgram(program_id=program_id, status='ENABLED',
        recommendation_policy_version=SIGNAL_RECOMMENDATION_POLICY,
        created_by='advisory_historical_handoff', enabled_since=datetime.now(timezone.utc), **config)
    dates = service.calendar_provider.list_trading_days(readback.decision_trade_date,
        readback.decision_trade_date + timedelta(days=14))
    target_date = next(day for day in dates if day > readback.decision_trade_date)
    binding = _binding_from_program(program, activation_reason='authorized historical signal state handoff',
        source_replay_run_id=readback.receipt.range_run_id, effective_from_trade_date=target_date,
        created_by='advisory_historical_handoff', runtime_config_json=live)
    binding = replace(binding, binding_version_id='advb_' + sha(
        [program_id, readback.receipt_ref.semantic_content_hash, str(target_date)])[:32])
    return program, binding


def commit_handoff(*, conn_factory, program, binding, readback, frozen):
    """One native transaction: no scheduler-visible enabled empty Program."""
    version, items, review, _payload = publication(readback, frozen, program, binding)
    with conn_factory() as conn:
        owns = conn.autocommit
        if owns:
            conn.autocommit = False
        try:
            @contextmanager
            def shared():
                yield conn

            programs = AdvisoryProgramPGRepository(conn_factory=shared)
            with conn.cursor() as cur:
                cur.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,0))',
                            ('advisory-handoff:' + program.program_id,))
                cur.execute('SELECT program_id FROM app.advisory_program WHERE program_id=%s', (program.program_id,))
                exists = cur.fetchone() is not None
            if exists:
                actual = programs.get_program(program.program_id)
                active = programs.get_active_binding_version(program.program_id)
                prior = programs.list_version_for_date(program.program_id, version.trade_date, status='PUBLISHED')
                if (active is None or active.binding_version_id != binding.binding_version_id
                        or actual.package_ids != program.package_ids or actual.target_count != program.target_count
                        or prior is None or prior.list_version_id != version.list_version_id
                        or prior.summary_json.get('historical_handoff') != version.summary_json['historical_handoff']
                        or prior.summary_json.get('signal_state') != version.summary_json['signal_state']
                        or item_identity(programs.list_version_items(prior.list_version_id))
                        != version.summary_json['historical_handoff_items_sha256']):
                    raise ValueError('handoff destination conflicts with sealed source')
                result = {'program_id': actual.program_id, 'list_version_id': prior.list_version_id, 'exact_retry': True}
            else:
                programs.create_program_with_binding(program, binding)
                # A verified state baseline has no new SelectionCenter run or
                # prospective Forward execution. Keep those authorities separate.
                with conn.cursor() as cur:
                    cur.execute('SELECT clock_timestamp()')
                    published_at = cur.fetchone()[0]
                timing = {**publication_timing(published_at, version.trade_date),
                    'execution_eligible': False, 'reason_code': 'HISTORICAL_STATE_HANDOFF_NOT_EXECUTED'}
                version = replace(version, summary_json={**version.summary_json,
                    'publication_timing': timing, 'model_observation_status': 'UNAVAILABLE'})
                review = replace(review, finished_at=published_at)
                programs.create_review_run(review)
                programs.create_list_version(version, items)
                result = {'program_id': program.program_id, 'list_version_id': version.list_version_id,
                    'baseline_execution_status': 'NOT_ENTERED', 'active_count': version.active_count,
                    'state_sha256': version.summary_json['signal_state']['state_sha256'], 'exact_retry': False}
            if owns:
                conn.commit()
            return result
        except BaseException:
            if owns:
                conn.rollback()
            raise
        finally:
            if owns:
                conn.autocommit = True


def main():
    import argparse
    import hashlib
    from pathlib import Path
    import urllib.request
    from dotenv import load_dotenv
    from backend.db.pg_pool import get_conn
    from backend.services.advisory_account_decision.service import AdvisoryAccountDecisionService
    from backend.services.advisory_historical_range.artifact_store import HistoricalRangeArtifactStore
    from backend.services.advisory_historical_range.models import HistoricalRangeResolvedRequestArtifactPayloadV1
    from backend.services.advisory_historical_range.repository import PostgresHistoricalRangeRepository
    from backend.services.strategy_package.repository import StrategyPackageRepository

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch-id', required=True)
    parser.add_argument('--package-id', required=True)
    parser.add_argument('--manifest-sha256', required=True)
    parser.add_argument('--artifact-root', type=Path, required=True)
    parser.add_argument('--name', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[3] / '.env', override=False)
    base = 'http://127.0.0.1:8001/api/v1/advisory'
    def get(path):
        return json.load(urllib.request.urlopen(base + path, timeout=30))['data']
    batch = get('/historical-range-batches/' + args.batch_id)['batch']
    if batch['status'] != 'COMPLETED' or batch['successful_day_count'] != batch['planned_day_count']:
        raise ValueError('handoff source batch is not fully complete')
    ref = batch['request_artifact_ref']
    raw = (args.artifact_root / ref['relative_path']).read_bytes()
    if hashlib.sha256(raw).hexdigest() != ref['file_sha256']:
        raise ValueError('sealed historical request changed')
    request = HistoricalRangeResolvedRequestArtifactPayloadV1.model_validate(json.loads(raw)['payload'])
    matches = [p for p in request.resolved_request.frozen_programs if p.package_id == args.package_id
               and p.manifest_sha256 == args.manifest_sha256]
    if len(matches) != 1:
        raise ValueError('handoff needs one exact package and manifest')
    frozen = matches[0]
    runs = get('/historical-range-batches/' + args.batch_id + '/runs')['runs']
    run = next(r for r in runs if r['research_program_id'] == frozen.research_program_id)
    day = get('/historical-range-runs/' + run['range_run_id'] + '/days/' + str(batch['end_trade_date']))['day']
    source = PostgresHistoricalRangeRepository(conn_factory=get_conn,
        artifact_store=HistoricalRangeArtifactStore(root=args.artifact_root))
    readback = source.full_readback_successful_day(day_run_id=day['day_run_id'])
    packages = StrategyPackageRepository()
    manifest, _, _ = AdvisoryAccountDecisionService(package_repository=packages).resolve(
        package_id=frozen.package_id, config=frozen.runtime_config, target_count=10)
    program, binding = make_target(frozen=frozen, manifest=manifest, package_repository=packages,
        readback=readback, name=args.name)
    version, _, _, _ = publication(readback, frozen, program, binding)
    result = {'dry_run': not args.apply, 'program_id': program.program_id, 'list_version_id': version.list_version_id,
        'source': version.summary_json['historical_handoff'], 'signal_state_sha256': version.summary_json['signal_state']['state_sha256']}
    # Reserve the evidence path before committing; never overwrite another receipt.
    with args.output.open('x', encoding='utf-8') as stream:
        try:
            if args.apply:
                result.update(commit_handoff(conn_factory=get_conn, program=program, binding=binding,
                    readback=readback, frozen=frozen))
        except BaseException as exc:
            json.dump({**result, 'status': 'FAILED', 'error_type': type(exc).__name__}, stream, indent=2)
            raise
        result['status'] = 'PASS'
        json.dump(result, stream, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=True))


if __name__ == '__main__':
    main()
