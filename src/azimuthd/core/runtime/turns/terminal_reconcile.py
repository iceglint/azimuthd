"""Evidence-based repair of a proven single-input native silent completion.

Inspection is read-only. Explicit application changes only the inspected input;
it neither constructs Store (which migrates) nor replays native work. The
scheduled-silence mode also reconciles the confirmed provider run after an old guard
mistook an allowed provider silence for an unanswered owner message.
"""
import argparse
from azimuthd.core.edge.ports.paths import setting
import json
import re
from pathlib import Path
import sqlite3
import subprocess


def read_target(db, turn_id):
    turn = db.execute('SELECT * FROM turns WHERE turn_id=?', (turn_id,)).fetchone()
    if turn is None:
        raise ValueError('turn not found')
    items = db.execute('SELECT * FROM inbox WHERE turn_id=?', (turn_id,)).fetchall()
    if len(items) != 1:
        raise ValueError('this recovery requires one input; multi-input consumption needs separate evidence')
    return dict(turn), dict(items[0])


def read_native(session_id, *, raw=False):
    selector = [session_id] if raw else ['--session', session_id]
    projector = setting('CORTEX_HISTORY_PROJECTOR')
    if not projector:
        raise ValueError('Configure CORTEX_HISTORY_PROJECTOR to read native evidence')
    args = [projector, *selector, '--preset', 'io', '--tail', '0', '--json']
    if raw:
        args.extend(['--raw-wrappers', '--entry-cap', '0'])
    result = subprocess.run(args, check=True, text=True, capture_output=True)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def read_raw_native(native):
    return read_native(native, raw=True)


def validate(turn, item, events):
    result = json.loads(turn['result'] or '{}')
    if turn['state'] != 'completed' or result.get('disposition') != 'no_reply' or result.get('parts'):
        raise ValueError('requires an already-completed silent result')
    native = turn['native_session_id']
    if not native or result.get('native_session_id') != native:
        raise ValueError('stored native identities do not match')
    users = [e for e in events if e.get('kind') == 'user']
    finals = [e for e in events if e.get('kind') == 'final']
    parts = json.loads(item['parts'])
    if len(parts) != 1 or parts[0].get('kind') != 'text':
        raise ValueError('requires a text input with intact original content')
    if len(users) != 1 or users[0].get('text') != parts[0].get('text'):
        raise ValueError('native input does not exactly match the original input')
    if len(finals) != 1 or finals[0].get('text', '').strip() != '[[cortex:no-reply]]':
        raise ValueError('native final does not prove silent completion')
    if users[0].get('conversation') != native or finals[0].get('conversation') != native:
        raise ValueError('native evidence belongs to another conversation')
    if item['state'] == 'completed' and item['disposition'] == 'no_reply' and item['error'] is None:
        return False
    if item['state'] != 'unknown' or json.loads(item['error'] or '{}').get('code') != 'worker_lost':
        raise ValueError('input is not the worker-loss inconsistency being repaired')
    return True


def reconcile(database, turn_id, *, apply=False, native_reader=read_native):
    uri = Path(database).resolve().as_uri()
    with sqlite3.connect(uri + '?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        turn, item = read_target(db, turn_id)
    events = native_reader(turn['session_id'])
    needed = validate(turn, item, events)
    if apply and needed:
        # This is the explicit repair, not an investigative connection. Do not
        # initialize/migrate Core or alter its journal/session/worker ownership.
        with sqlite3.connect(uri + '?mode=rw', uri=True, timeout=15) as db:
            db.row_factory = sqlite3.Row
            db.execute('BEGIN IMMEDIATE')
            if read_target(db, turn_id) != (turn, item):
                raise ValueError('target changed after evidence inspection; inspect again')
            db.execute("UPDATE inbox SET state='completed',disposition='no_reply',error=NULL WHERE item_id=?",
                       (item['item_id'],))
    return {'turn_id': turn_id, 'item_id': item['item_id'], 'evidence_verified': True,
            'repair_needed': needed, 'applied': bool(apply and needed),
            'state': 'completed' if apply or not needed else item['state'],
            'native_session_id': turn['native_session_id']}


def _assert_no_content_deliveries(deliveries):
    if any(not str(d['request_key']).startswith(('turn-error:', 'worker-lost:')) for d in deliveries):
        raise ValueError('execution has outgoing content requiring separate delivery reconciliation')


def _verify_consumption_silence(original, native: str, *, note_native_final: bool = False) -> dict:
    from azimuthd.core.edge.ports.harness_registry import turn_policy
    return turn_policy()._verify_consumption_silence(original, native, note_native_final=note_native_final)


def _reconcile_guarded_silence(database, turn_id, *, apply, snapshot_fn, verify_fn, extra_apply=None):
    uri = Path(database).resolve().as_uri()
    with sqlite3.connect(uri + '?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        snap = snapshot_fn(db)
    turn, item = snap[0], snap[1]
    native = turn['native_session_id']
    if not native:
        raise ValueError('missing native conversation identity')
    restored, already, out = verify_fn(snap, native)
    if apply and not already:
        with sqlite3.connect(uri + '?mode=rw', uri=True, timeout=15) as db:
            db.row_factory = sqlite3.Row
            db.execute('BEGIN IMMEDIATE')
            if snapshot_fn(db) != snap:
                raise ValueError('target changed after evidence inspection; inspect again')
            # Repair the historical result without publishing a second
            # terminal outcome under the original turn's immutable event ID.
            # The trigger uses INSERT OR IGNORE, so preserve an already queued
            # original outcome, even if it hasn't been published yet.
            has_event_queue = db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='event_turns'"
            ).fetchone()
            original_pending = has_event_queue and db.execute(
                'SELECT 1 FROM event_turns WHERE turn_id=?', (turn_id,)
            ).fetchone()
            db.execute("UPDATE turns SET state='completed',result=? WHERE turn_id=?",
                       (json.dumps(restored), turn_id))
            if has_event_queue and not original_pending:
                db.execute('DELETE FROM event_turns WHERE turn_id=?', (turn_id,))
            db.execute("UPDATE inbox SET state='completed',disposition='no_reply',error=NULL WHERE item_id=?",
                       (item['item_id'],))
            if extra_apply is not None:
                extra_apply(db, snap)
    return out


def reconcile_scheduled_silence(database, turn_id, *, apply=False, native_reader=read_native):
    """Restore a proven allowed provider silence rejected by the old guard.

    No native replay or public send occurs. Core input, confirmed taskbook, run,
    native identity and original input/final are checked before a short CAS repair.
    """
    from azimuthd.core.edge.ports.contracts import InputItem, Part
    from azimuthd.core.edge.ports.platform_registry import behavior

    def platform_for(db, item):
        row = db.execute('SELECT data FROM sessions WHERE session_id=?', (item['session_id'],)).fetchone()
        return json.loads(row['data'])['target']['platform']

    def snapshot(db):
        turn, item = read_target(db, turn_id)
        context = json.loads(item['source_context'] or '{}')
        scheduled = (item['kind'] == 'provider' or
                     item['kind'] == 'automatic' and context.get('origin') == 'scheduled')
        if not scheduled or context.get('allow_silent') is not True:
            raise ValueError('input does not carry the provider silent capability')
        row = behavior(platform_for(db, item), 'scheduled_silence_snapshot', db, item, context)
        if row is None or row['execution_model'] != 'ordinary_silent':
            raise ValueError('confirmed taskbook/run does not permit silence')
        deliveries = db.execute('SELECT delivery_id,request_key,state FROM deliveries WHERE source_session=?',
                                (item['session_id'],)).fetchall()
        _assert_no_content_deliveries(deliveries)
        return turn, item, dict(row)

    def verify(snap, native):
        turn, item, run = snap
        events = native_reader(turn['session_id'])
        users = [e for e in events if e.get('kind') == 'user']
        finals = [e for e in events if e.get('kind') == 'final']
        parts = json.loads(item['parts'])
        if (len(users) != 1 or len(parts) != 1 or parts[0].get('kind') != 'text'
                or users[0].get('text') != parts[0].get('text')):
            raise ValueError('native input does not exactly match the original input')
        if (len(finals) != 1 or not re.fullmatch(
                r'\[\[cortex:no-reply\]\](?:\s*<oai-mem-citation>[\s\S]*</oai-mem-citation>)?\s*',
                finals[0].get('text', '').strip())):
            raise ValueError('native final does not prove silent completion')
        if users[0].get('conversation') != native or finals[0].get('conversation') != native:
            raise ValueError('native evidence belongs to another conversation')
        original = InputItem(item['item_id'], item['kind'], item['mode'],
                             tuple(Part.from_dict(part) for part in parts), actor=item['actor'],
                             source_context=json.loads(item['source_context']))
        restored = _verify_consumption_silence(original, native)
        already = (turn['state'] == 'completed' and json.loads(turn['result'] or '{}') == restored
                   and item['state'] == 'completed' and item['disposition'] == 'no_reply' and item['error'] is None
                   and run['state'] == 'silent' and run['outcome'] == 'silent' and run['error_json'] is None)
        if not already and not (turn['state'] == item['state'] == run['state'] == 'failed'
                                and json.loads(item['error'] or '{}').get('code') == 'no_reply_would_drop_owner_input'):
            raise ValueError('records are not the proven scheduled-silence guard failure')
        return restored, already, {
            'turn_id': turn_id, 'item_id': item['item_id'], 'run_id': run['run_id'],
            'native_session_id': native, 'evidence_verified': True, 'repair_needed': not already,
            'harness_silence_verified': True,
            'applied': bool(apply and not already), 'state': 'silent' if already or apply else 'failed',
        }

    return _reconcile_guarded_silence(
        database, turn_id, apply=apply, snapshot_fn=snapshot, verify_fn=verify,
        extra_apply=lambda db, snap: behavior(platform_for(db, snap[1]), 'scheduled_silence_apply', db, snap[2]),
    )


def reconcile_native_silence(database, turn_id, *, apply=False, native_reader=read_raw_native):
    """Repair a proven single-input quiet-boundary false failure, without replay.

    Use the intact original input marker/content and its own native final, never
    the last reply of a later request or only the service's health status.
    """
    from azimuthd.core.edge.ports.contracts import InputItem, Part
    from azimuthd.core.runtime.turns.task_response import NO_REPLY_MARKERS, input_permits_no_reply
    from azimuthd.core.edge.ports.harness_registry import turn_policy

    def snapshot(db):
        turn, item = read_target(db, turn_id)
        deliveries = db.execute('''SELECT delivery_id,request_key,state FROM deliveries
            WHERE source_session=? AND created>=? AND created<=? ORDER BY delivery_id''',
            (turn['session_id'], turn['started'], turn['finished'])).fetchall()
        _assert_no_content_deliveries(deliveries)
        return turn, item, [dict(d) for d in deliveries]

    def verify(snap, native):
        turn, item, _ = snap
        parts = json.loads(item['parts'])
        if not parts or any(p.get('kind') not in {'text', 'markdown'} for p in parts):
            raise ValueError('requires intact text/markdown inputs')
        original = InputItem(item['item_id'], item['kind'], item['mode'],
                             tuple(Part.from_dict(p) for p in parts), actor=item['actor'],
                             source_context=json.loads(item['source_context'] or '{}'))
        if not input_permits_no_reply(original):
            raise ValueError('original input requires a visible reply')
        events = native_reader(native)
        marker = '[cortex-input:' + original.item_id + ']'
        matches = [i for i, e in enumerate(events) if e.get('kind') == 'user' and marker in e.get('text', '')]
        if len(matches) != 1:
            raise ValueError('requires exactly one native occurrence of the original input ID')
        start = matches[0]
        user = events[start]
        expected = turn_policy().item_text(original)
        if not re.search(r'(?:^|\n)' + re.escape(expected.rstrip()) +
                         r'\s*(?:</USER_REQUEST>\s*(?:<ADDITIONAL_METADATA>[\s\S]*</ADDITIONAL_METADATA>\s*)?)?$',
                         user.get('text', '')):
            raise ValueError('native input does not exactly match the original input')
        end = next((i for i in range(start + 1, len(events)) if events[i].get('kind') == 'user'), len(events))
        finals = [e for e in events[start + 1:end] if e.get('kind') == 'final']
        if len(finals) != 1 or finals[0].get('text', '').strip() not in NO_REPLY_MARKERS:
            raise ValueError('native final does not prove silent completion')
        if user.get('conversation') != native or finals[0].get('conversation') != native:
            raise ValueError('native evidence belongs to another conversation')
        restored = _verify_consumption_silence(original, native, note_native_final=True)
        already = (turn['state'] == item['state'] == 'completed'
                   and json.loads(turn['result'] or '{}') == restored
                   and item['disposition'] == 'no_reply' and item['error'] is None)
        error = json.loads(item['error'] or '{}')
        if not already and not (turn['state'] == item['state'] == 'failed'
                                and error.get('code') == 'no_reply_precedes_new_input'
                                and error.get('uncertain') is False and turn['result'] is None):
            raise ValueError('records are not the proven quiet-boundary guard failure')
        return restored, already, {
            'turn_id': turn_id, 'item_id': original.item_id, 'native_session_id': native,
            'evidence_verified': True, 'harness_silence_verified': True, 'repair_needed': not already,
            'applied': bool(apply and not already), 'state': 'completed' if apply or already else item['state'],
        }

    return _reconcile_guarded_silence(database, turn_id, apply=apply, snapshot_fn=snapshot, verify_fn=verify)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', required=True)
    parser.add_argument('--turn', required=True)
    parser.add_argument('--apply', action='store_true', help='repair the verified input, without replay or delivery')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--scheduled-silence', action='store_true', help='reconcile the proven provider silent-capability guard failure')
    mode.add_argument('--native-silence', action='store_true', help='reconcile a proven native quiet-boundary failure by original input ID')
    args = parser.parse_args()
    try:
        operation = (reconcile_scheduled_silence if args.scheduled_silence else
                     reconcile_native_silence if args.native_silence else reconcile)
        result = operation(args.database, args.turn, apply=args.apply)
    except (ValueError, sqlite3.Error, subprocess.SubprocessError) as exc:
        parser.exit(1, f'{type(exc).__name__}: {exc}\n')
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
