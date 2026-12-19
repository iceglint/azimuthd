"""Most recent IM update request, kept separate from registry/upgrade state."""
import json
import os
import time

from azimuthd.core.authority.grants.files import atomic_write_json
from azimuthd.core.host.lifecycle.update.engine import _sqlite, lock
from azimuthd.core.host.lifecycle.update.gate import process_birth


def _path(ctx):
    return ctx.state / 'update-last-request.json'


def latest(ctx):
    try:
        row = json.loads(_path(ctx).read_text())
    except (OSError, ValueError):
        return {}
    if row.get('status') == 'awaiting_receipt' and time.time() >= row['deadline']:
        row['status'] = 'receipt_expired'
    if row.get('status') == 'executing' and process_birth(row.get('pid')) != row.get('birth'):
        row['status'] = 'execution_unconfirmed'
    return row


def register(ctx, item, *, ttl=60):
    ctx.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with lock(ctx.state / 'update-request.lock') as owned:
        if not owned:
            return False
        prior = latest(ctx)
        if prior.get('status') in ('awaiting_receipt', 'executing'):
            return prior.get('item') == item
        atomic_write_json(_path(ctx), {'item': item, 'deadline': time.time() + ttl,
                                         'status': 'awaiting_receipt'}, mode=0o600)
        return True


def finish(ctx, item, status):
    with lock(ctx.state / 'update-request.lock') as owned:
        row = latest(ctx)
        if owned and row.get('item') == item:
            fields = {'pid': os.getpid(), 'birth': process_birth(os.getpid())} if status == 'executing' else {}
            atomic_write_json(_path(ctx), row | {'status': status} | fields, mode=0o600)


def wait_receipt(ctx, session, item):
    record = latest(ctx)
    if record.get('item') != item or record.get('status') != 'awaiting_receipt':
        return False
    with _sqlite(ctx.db) as db:
        while time.time() < record['deadline']:
            row = db.execute('SELECT state FROM deliveries WHERE source_session=? AND request_key=?',
                             (session, 'control:' + item)).fetchone()
            if row and row[0] == 'delivered' and time.time() < record['deadline']:
                finish(ctx, item, 'executing')
                return True
            if row and row[0] in ('failed', 'cancelled', 'delivery_unknown'):
                finish(ctx, item, 'receipt_failed')
                return False
            time.sleep(min(.5, max(0, record['deadline'] - time.time())))
    finish(ctx, item, 'receipt_expired')
    return False
