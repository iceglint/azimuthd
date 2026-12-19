"""Small async adapter boundary; all SQLite access stays on its owner event loop."""
import asyncio
import json
import os
from pathlib import Path
import tempfile
import time

from azimuthd.surfaces.slack.product.history.core import Budget, Reader, build_context, render_context
from azimuthd.surfaces.slack.product.history import store
from azimuthd.surfaces.slack.product.history import VERSION

from azimuthd.surfaces.slack.product.runtime_paths import PROJECT_DATA
DEFAULT_POLICY_PATH = PROJECT_DATA / 'history-policy.json'


def policy(cfg, channel):
    path = Path(cfg.get('history_policy_file', DEFAULT_POLICY_PATH))
    data = json.loads(path.read_text()) if path.exists() else {'channels': {}}
    if not isinstance(data, dict) or not isinstance(data.get('channels'), dict):
        raise ValueError('invalid history policy')
    settings = {'enabled': False, 'n': None, 'max_pages': 10, 'max_messages': 500,
                'seconds': 30, 'max_chars': 40000, 'bootstrap_after': None}
    selected = data['channels'].get(channel, {})
    if not isinstance(selected, dict) or set(selected) - set(settings):
        raise ValueError('invalid channel history policy')
    settings.update(selected)
    if type(settings['enabled']) is not bool:
        raise ValueError('enabled must be boolean')
    if settings['n'] is not None and (type(settings['n']) is not int or settings['n'] <= 0):
        raise ValueError('n must be positive or null')
    for key in ('max_pages', 'max_messages', 'max_chars'):
        if type(settings[key]) is not int or settings[key] <= 0:
            raise ValueError(key + ' must be positive')
    if settings['max_chars'] < 1024 or not 0 < settings['seconds'] <= 60:
        raise ValueError('invalid history budget')
    return settings


def scope_for(cfg, task, ledger):
    if store.exists(ledger.db, 'history_ingress'):
        recorded = ledger.db.execute('select scope,scope_thread from history_ingress where event_id=?',
                                     (task['event_id'],)).fetchone()
        if recorded and recorded[0]:
            return recorded[0], recorded[1]
    suffix = task['conversation'].split(':')[2]
    if suffix != 'main':
        return 'thread', suffix
    from azimuthd.surfaces.slack.product.ops.session_policies import policy_for_channel
    policy_path = cfg.get('session_policies_file')
    if policy_path is None:
        policy_path = getattr(ledger, 'policy_path', None)
    if policy_path is None:
        # Independent workers attach with SharedLedger, which has no receiver
        # policy_path. C2C main-channel tasks also have no history_ingress row.
        database = ledger.db.execute('pragma database_list').fetchone()[2]
        policy_path = Path(database).parent / 'session-policies.json'
    value = policy_for_channel(task['channel'], policy_path)
    return value['scope'], task['reply_thread'] if value['scope'] == 'thread' else ''


async def prepare(cfg, ledger, task, session_id, web=None, *, grant=None):
    settings = policy(cfg, task['channel'])
    if not settings['enabled']:
        return None
    scope, root = scope_for(cfg, task, ledger)
    path = ledger.db.execute('pragma database_list').fetchone()[2]
    def read_state():
        with store.readonly(path) as db:
            return (store.find_anchor(db, task['channel'], task['message_ts'], scope, root),
                    store.seen_records(db, session_id))
    if path:
        anchor, seen = await asyncio.to_thread(read_state)
    else:
        anchor = store.find_anchor(ledger.db, task['channel'], task['message_ts'], scope, root)
        seen = store.seen_records(ledger.db, session_id)
    if web is None:
        from slack_sdk import WebClient
        keys = dict(line.split('=', 1) for line in Path(cfg['credential_file']).read_text().splitlines()
                    if '=' in line and not line.startswith('#'))
        web = WebClient(token=keys['SLACK_BOT_TOKEN'], timeout=10, retry_handlers=[])
    reader = Reader(web, cfg['team_id'], Budget(settings['max_pages'], settings['max_messages'], settings['seconds']))
    result = await asyncio.to_thread(reader.fetch, task['channel'], before=task['message_ts'],
                                     after=anchor['reply_ts'] if anchor else settings['bootstrap_after'],
                                     thread_ts=root or None, include_threads=scope == 'channel')
    from azimuthd.surfaces.slack.product.audio.integration import enrich
    result = enrich(ledger.db, result)
    from azimuthd.surfaces.slack.product.image_inputs import visual_seen
    seen = visual_seen(result, seen)
    from azimuthd.surfaces.slack.product.interactions.context import read_context
    profile = grant.prompt_profile if grant is not None else None
    questionnaires, questionnaire_gaps = ((), ())
    if profile and profile.private_context and profile.actor == 'slack:' + task['sender']:
        questionnaires, questionnaire_gaps = await asyncio.to_thread(
            read_context, cfg, task['channel'], task['message_ts'], scope, root, task['sender'])
    pack = build_context(result, request_ts=task['message_ts'], anchor=anchor, n=settings['n'],
                         max_chars=settings['max_chars'], seen=seen, own_user=cfg['bot_user_id'],
                         questionnaires=questionnaires, questionnaire_gaps=questionnaire_gaps)
    pack['scope'] = scope
    pack['anchor_missing'] = anchor is None
    from azimuthd.surfaces.slack.product.image_inputs import prepare_history
    await prepare_history(cfg, ledger, task, pack)
    store.prepared(ledger.db, task, session_id, pack)
    ledger.audit('history.prepared', {'event_id': task['event_id'], 'selected': len(pack['messages']),
                                    'questionnaires': len(pack.get('questionnaires', [])),
                                    'complete': pack['coverage']['complete'], 'anchor': anchor})
    return pack


def prompt_with_history(prompt, pack):
    return prompt if pack is None else render_context(pack) + prompt


def write_runtime_status(cfg, adapter_version):
    """Written by the receiver after socket.connect; no second deployment watcher."""
    path = Path(cfg.get('history_policy_file', DEFAULT_POLICY_PATH))
    data = json.loads(path.read_text()) if path.exists() else {'channels': {}}
    enabled = [channel for channel in data['channels'] if policy(cfg, channel)['enabled']]
    target = DEFAULT_POLICY_PATH.parent / 'verification' / 'history-runtime.json'
    target.parent.mkdir(parents=True, exist_ok=True)
    status = {'state': 'receiver_started', 'at': time.time(), 'pid': os.getpid(),
              'history_version': VERSION, 'adapter_version': adapter_version,
              'enabled_channels': enabled, 'natural_slack_acceptance': False}
    from azimuthd.core.authority.grants.files import atomic_write_json
    atomic_write_json(target, status)
