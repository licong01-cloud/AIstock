"""Advisory Feishu preferences; never change inference or shared transports."""
from datetime import datetime
import os
import re


def scope():
    raw = os.getenv('AISTOCK_ADVISORY_FEISHU_PACKAGE_IDS')
    if raw is None:
        return None
    ids = tuple(sorted(set(x.strip() for x in raw.split(',') if x.strip())))
    if any(not re.fullmatch(r'[A-Za-z0-9_-]{1,160}', value) for value in ids):
        raise ValueError('ADVISORY_FEISHU_SCOPE_INVALID')
    return {'package_ids': list(ids)}


def select(rows, selected):
    if selected is None:
        return rows
    allowed = set(selected['package_ids'])
    return [r for r in rows if isinstance(r.get('package_ids'), (list, tuple))
            and r['package_ids'] and set(r['package_ids']) <= allowed]


def ready(now):
    raw = os.getenv('AISTOCK_ADVISORY_FEISHU_FIRST_SEND_AT', '').strip()
    if not raw:
        return True
    try:
        first = datetime.fromisoformat(raw)
    except ValueError:
        raise ValueError('ADVISORY_FEISHU_FIRST_SEND_AT_INVALID') from None
    if first.tzinfo is None or now.tzinfo is None:
        raise ValueError('ADVISORY_FEISHU_FIRST_SEND_AT_INVALID')
    return now >= first


def delivery_allowed(payload, selected):
    return selected is None or payload.get('notification_scope') == selected
