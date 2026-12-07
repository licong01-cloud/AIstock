from datetime import datetime, date
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from backend.services.advisory_forward import notification_scope as scope
from backend.services.advisory_forward.notifications import AdvisoryNotificationService
from backend.services.advisory_forward.notification_repository import FEISHU_DETAIL_ROUTE

CN = ZoneInfo('Asia/Shanghai')


@pytest.fixture(autouse=True)
def preference(monkeypatch):
    monkeypatch.setenv('AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS', 'pkg_r2719')
    monkeypatch.setenv('AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT', '2026-12-08T08:30:00+08:00')


def test_scope_excludes_other_unknown_and_mixed_programs():
    rows = [{'program_id': 'R', 'package_ids': ['pkg_r2719']},
            {'program_id': 'O', 'package_ids': ['pkg_old5']}, {'program_id': 'U'},
            {'program_id': 'M', 'package_ids': ['pkg_r2719', 'pkg_old5']}]
    assert scope.select(rows, scope.scope()) == rows[:1]
    assert not scope.delivery_allowed({'notification_scope': {'package_ids': ['pkg_old5']}}, scope.scope())
    assert not scope.delivery_allowed({}, scope.scope())


def test_first_delivery_clock_opens_once_then_preserves_normal_daily_schedule():
    assert not scope.ready(datetime(2026, 12, 8, 8, 29, 59, tzinfo=CN))
    assert scope.ready(datetime(2026, 12, 8, 8, 30, tzinfo=CN))
    assert scope.ready(datetime(2026, 12, 8, 21, 0, tzinfo=CN))
    assert scope.ready(datetime(2026, 12, 9, 20, 0, tzinfo=CN))


def test_scope_filters_before_completion_and_sheet_snapshot():
    now = datetime(2026, 12, 8, 8, 30, tzinfo=CN)
    row = dict(program_id='R', program_name='R2719', package_ids=['pkg_r2719'],
        binding_version_id='b', list_version_id='l', target_trade_date=date(2026, 12, 8),
        publication_status='PUBLISHED', published_at=datetime(2026, 12, 8, 3, 0, tzinfo=CN))
    blocked = dict(program_id='O', package_ids=['pkg_old5'], publication_status='FAILED')
    built, queued = [], []
    builder = SimpleNamespace(build=lambda n, t, rows, **kw: built.append(rows) or {'programs': rows})
    repo = SimpleNamespace(detail_event_exists=lambda *a, **kw: False,
        enqueue=lambda event, channel, at: queued.append(event) or True)
    service = AdvisoryNotificationService(repository=repo, detail_builder=builder)
    count, status = service._queue_completion(now, date(2026, 12, 7), date(2026, 12, 8),
        [blocked, row], True, FEISHU_DETAIL_ROUTE)
    assert count == 1 and status['status'] == 'EVENT_READY'
    assert built == [[row]]
    assert queued[0]['payload']['notification_scope'] == {'package_ids': ['pkg_r2719']}


def test_no_sheet_or_event_before_first_delivery_time():
    service = AdvisoryNotificationService(repository=object(), detail_builder=object())
    result = service._queue_completion(datetime(2026, 12, 8, 8, 29, tzinfo=CN),
        date(2026, 12, 7), date(2026, 12, 8), [], True, FEISHU_DETAIL_ROUTE)
    assert result == (0, {'status': 'WAITING_FIRST_SEND_TIME'})


def test_old_scope_is_rejected_before_any_external_sheet_or_message(monkeypatch):
    monkeypatch.setenv('AISTOCK_ADVISORY_NOTIFICATIONS_ENABLED', 'true')
    pending = [{'event_key': 'old-event', 'channel': 'webhook',
        'payload': {'delivery_route': FEISHU_DETAIL_ROUTE}}]
    finished = []
    repo = SimpleNamespace(completion_days=lambda day: [],
        claim=lambda *a, **kw: pending.pop() if pending else None,
        finish=lambda row, **kw: finished.append(kw) or 'EXPIRED')

    def forbidden(*args, **kwargs):
        raise AssertionError('out-of-scope delivery must not call external services')

    transport = SimpleNamespace(config={'advisory_feishu_completion_only': True,
        'advisory_feishu_details': True, 'advisory_feishu_app_messages': True},
        detail_delivery=forbidden, send_external_message=forbidden)
    result = AdvisoryNotificationService(repository=repo, transport=transport,
        now_provider=lambda: datetime(2026, 12, 8, 8, 30, tzinfo=CN)).run_once()
    assert result['deliveries'][0]['status'] == 'EXPIRED'
    assert finished[0]['accepted'] is False
    assert finished[0]['error_code'] == 'FEISHU_NOTIFICATION_SCOPE_CHANGED'


def test_unconfigured_scope_preserves_legacy_behavior(monkeypatch):
    monkeypatch.delenv('AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS')
    assert scope.scope() is None
    rows = [{'program_id': 'old'}]
    assert scope.select(rows, scope.scope()) is rows
    assert scope.delivery_allowed({}, scope.scope())


def test_empty_explicit_scope_is_disabled_and_invalid_clock_fails_closed(monkeypatch):
    monkeypatch.setenv('AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS', '')
    assert scope.select([{'package_ids': ['pkg_r2719']}], scope.scope()) == []
    monkeypatch.setenv('AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT', '2026-12-08T08:30:00')
    with pytest.raises(ValueError, match='FIRST_SEND_AT_INVALID'):
        scope.ready(datetime(2026, 12, 8, 9, tzinfo=CN))
