"""Resolve global/tag/channel text from one atomic, owner-bound profile snapshot."""
from azimuthd.core import paths

import sys as _entry_sys
from pathlib import Path as _EntryPath
if __name__=='__main__' and not __package__:
    _entry_sys.path.insert(0,str(_EntryPath(__file__).resolve().parents[4]))
    from azimuthd.core.runtime.cli_entry import run
    run('azimuthd.surfaces.slack.preference_context')
import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import time

from azimuthd.core.atomic_config import write_json
from azimuthd.core.config_guard import check_file, config_lock, require_service_user
from azimuthd.surfaces.slack.runtime_paths import PROJECT_DATA, RUNTIME_ROOT

VERSION = '2026-10-08-profile-preferences-v1'
DEFAULT_PATH = PROJECT_DATA / 'profile-preferences.json'
from azimuthd.core.plugin_registry import call


def _profiles(cfg=None):
    profiles = call(cfg, 'profile_registry')
    if profiles is None:
        raise ValueError('profile preferences plugin is unavailable')
    return profiles


def __getattr__(name):
    if name in {'CONTRACT', 'REPRESENTATION_VERSION', '_blocks', '_channel',
                '_compose', '_string', '_target_blocks'}:
        return getattr(_profiles(), name)
    raise AttributeError(name)


def validate(data):
    return _profiles().validate(data)


def load(path, cfg=None):
    path = Path(path)
    uid = require_service_user(path.parent)
    check_file(path, uid)
    # One open observes one inode even while a writer atomically replaces it.
    with path.open('rb') as stream:
        raw = stream.read()
    data = validate(json.loads(raw))
    if cfg is not None and (data['team_id'], data['owner_user_id']) != (
            cfg.get('team_id'), cfg.get('owner_user_id')):
        raise ValueError('preferences owner/team mismatch')
    return data


def resolve_preferences(profile_name, *, path=DEFAULT_PATH, cfg=None):
    """The public selection input is only a profile name (or registered stable ID)."""
    data = load(path, cfg)
    matches = [(channel, record) for channel, record in data['profiles'].items()
               if profile_name == channel or profile_name.casefold() in
               [name.casefold() for name in [record['name'], *record['aliases']]]]
    if len(matches) != 1:
        raise ValueError('unknown or ambiguous profile')
    return _profiles()._compose(data, *matches[0])


def for_task(cfg, task):
    path = cfg.get('profile_preferences_file')
    if not path:
        return None
    data = load(path, cfg)
    if task['sender'] != data['owner_user_id']:
        raise ValueError('preferences task owner mismatch')
    channel = task['channel']
    _profiles()._channel(channel)
    record = data['profiles'].get(channel)
    if record is None:
        # An authenticated, admitted new channel has its own stable default profile.
        # This is not a fallback for a misspelled caller-supplied profile name.
        record = {'name': channel, 'aliases': [], 'tags': []}
    return _profiles()._compose(data, channel, record, registered=channel in data['profiles'])


def receipt(ledger, task, pack, state, **extra):
    if pack is None:
        return
    ledger.audit('preferences.' + state, {
        'event_id': task['event_id'], 'conversation': task['conversation'],
        'channel': task['channel'], 'profile': pack['profile'], 'tags': pack['tags'],
        'version': VERSION, 'revision': pack['revision'], 'registered': pack['registered'],
        'representation': _profiles().REPRESENTATION_VERSION,
        'snapshot_sha256': pack['snapshot_sha256'], 'text_sha256': pack['text_sha256'],
        'selected_sources': [{'scope': layer['scope'], 'target': layer['target'],
                              'blocks': [{'id': block['id'], 'sources': block['sources']}
                                         for block in layer['blocks']]}
                             for layer in pack['layers']], **extra})


def prepare(cfg, ledger, task):
    try:
        pack = for_task(cfg, task)
    except Exception as exc:
        report_failure(exc, cfg, f"{cfg['team_id']}:{task['channel']}:{task['message_ts']}",
                       task['event_id'], 'prepare', {'channel': task['channel']})
        ledger.audit('preferences.unavailable', {'event_id': task['event_id'],
                     'channel': task['channel'], 'error': type(exc).__name__, 'detail': str(exc)[:200],
                     **({'incident_intake': exc.incident_intake} if hasattr(exc, 'incident_intake') else {})})
        raise
    receipt(ledger, task, pack, 'prepared')
    return pack


def prompt_with_preferences(prompt, pack):
    return prompt if pack is None else pack['text'] + prompt


def update(path, mutate, *, cfg=None, expected_revision=None):
    require_service_user(Path(path).parent)
    load(path,cfg)
    observation = {}
    def checked(data):
        previous = copy.deepcopy(data)
        mutate(data);validate(data)
        observation['revision'] = data['revision']
        observation['data'] = data
        before = [*previous['global'], *[b for tag in previous['tags'].values() for b in tag['blocks']],
                  *[b for blocks in previous['channels'].values() for b in blocks]]
        after = [*data['global'], *[b for tag in data['tags'].values() for b in tag['blocks']],
                 *[b for blocks in data['channels'].values() for b in blocks]]
        sources = [
            s for b in after if b not in before for s in b['sources']
            if re.fullmatch(r'(?:T[A-Z0-9]+:[CG][A-Z0-9]+:\d+\.\d+|qq:[1-9][0-9]*:-?\d+:\d+\.\d+)', s)
        ]
        observation['source'] = max(sources, key=lambda s: float(s.rsplit(':', 1)[1]), default=None)
    try:
        return _profiles(cfg).update(path,checked,cfg=cfg,expected_revision=expected_revision,writer=write_json,locker=config_lock,loader=load)
    except Exception as exc:
        failed_data = observation.pop('data', None)
        if failed_data is not None:
            observation['profiles'] = [dict(channel=channel, profile=record['name'],
                                            chars=len(_profiles()._compose(failed_data, channel, record)['text']))
                                       for channel, record in failed_data['profiles'].items()]
        report_failure(exc, cfg, observation.get('source'),
                              'write:' + str(observation.get('revision', 'unknown')) + ':'
                              + (observation.get('source') or 'unknown'), 'write', observation)
        raise


def report_failure(exc, cfg, source, observation, stage, details=None):
    """Use the common durable incident journal, never a separate Slack sender."""
    if not cfg or not source:
        exc.incident_intake = {'ok': False, 'error': 'missing_source'}
        return
    try:
        # Learning and execution pin different code releases. Use the same
        # independently selected public incident entry point as preference_storage.
        result = subprocess.run([
            paths.setting('CORTEX_SLACKCTL', 'slackctl'), 'incidents', 'service-report',
            '--service', 'preference-storage', '--source', source,
            '--observation', observation, '--error', 'preference_' + stage + '_failed',
            '--observed-at', str(time.time()), '--stage', 'preferences.' + stage,
            '--component-version', _profiles(cfg).REPRESENTATION_VERSION, '--impact', 'delayed', '--details-file', '-'],
            input=json.dumps({'stage': stage, 'exception': type(exc).__name__, 'error': str(exc),
                              'registry_path': cfg.get('profile_preferences_file'), **(details or {})}, ensure_ascii=False),
            capture_output=True, text=True, check=True, timeout=15)
        exc.incident_intake = json.loads(result.stdout)
        if exc.incident_intake.get('ok') is not True:
            raise ValueError('incident intake unconfirmed')
    except Exception as intake_error:
        # The original operation still fails. Expose a failed intake explicitly;
        # successful task/CLI completion must not hide an unjournalled fault.
        exc.incident_intake = {'ok': False, 'error': type(intake_error).__name__}

def initialize(path, data, cfg):
    with config_lock(path):
        if Path(path).exists():
            return load(path, cfg)
        validate(data)
        if (data['team_id'], data['owner_user_id']) != (cfg['team_id'], cfg['owner_user_id']):
            raise ValueError('preferences owner/team mismatch')
        for channel, record in data['profiles'].items():
            _profiles()._compose(data, channel, record)
        write_json(path, data)
        return load(path, cfg)


def register_profile(cfg, channel, name, *, tags=None, default_tags=None):
    path = cfg.get('profile_preferences_file')
    if not path:
        return None
    def mutate(data):
        existed = channel in data['profiles']
        current = data['profiles'].setdefault(channel, {'name': name, 'aliases': [], 'tags': []})
        current['name'] = name
        if tags is not None:
            current['tags'] = list(tags)
        elif not existed and default_tags:
            current['tags'] = list(default_tags)
    return update(path, mutate, cfg=cfg)['profiles'][channel]


def set_enabled(config_path, preferences_path, enabled):
    """Guarded opt-in/out; preserve every unrelated runtime setting and binding."""
    from azimuthd.surfaces.slack.ops.incident_config_guard import mutate_guarded_config

    def _mutate(cfg):
        if enabled:
            load(preferences_path, cfg)
            cfg['profile_preferences_file'] = str(Path(preferences_path).resolve(strict=True))
        else:
            cfg.pop('profile_preferences_file', None)

    actual, _ = mutate_guarded_config(
        config_path, _mutate, readback_error='preferences enable readback mismatch',
        lock_fn=config_lock, write_fn=write_json,
    )
    return {'ok': True, 'version': VERSION, 'enabled_in_config': enabled,
            'profile_preferences_file': actual.get('profile_preferences_file'),
            'requires_supported_execution': True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=RUNTIME_ROOT / 'config.json')
    parser.add_argument('--file', type=Path)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('list')
    sub.add_parser('check')
    sub.add_parser('enable')
    sub.add_parser('disable')
    p = sub.add_parser('preview'); p.add_argument('--profile', required=True)
    p = sub.add_parser('init'); p.add_argument('--seed-file', type=Path, required=True)
    p = sub.add_parser('profile'); p.add_argument('--channel', required=True)
    p.add_argument('--name', required=True); p.add_argument('--tags', nargs='*')
    p.add_argument('--aliases', nargs='*'); p.add_argument('--expected-revision', type=int)
    p.add_argument('--inherit-global', action=argparse.BooleanOptionalAction, default=None)
    p.add_argument('--inherit-outlet-tags', action=argparse.BooleanOptionalAction, default=None)
    p.add_argument('--isolated-context', action=argparse.BooleanOptionalAction, default=None)
    p = sub.add_parser('tag'); p.add_argument('--name', required=True)
    p.add_argument('--priority', type=int, required=True); p.add_argument('--expected-revision', type=int)
    for command in ('put', 'remove'):
        p = sub.add_parser(command)
        p.add_argument('--scope', choices=('global', 'tag', 'channel'), required=True)
        p.add_argument('--target'); p.add_argument('--id', required=True)
        p.add_argument('--expected-revision', type=int)
        if command == 'put':
            p.add_argument('--text-file', type=Path, required=True)
            p.add_argument('--source', action='append', required=True)
    p = sub.add_parser('trace'); p.add_argument('--event', required=True)
    args = parser.parse_args(argv)
    cfg = json.loads(args.config.read_text())
    path = args.file or Path(cfg.get('profile_preferences_file', DEFAULT_PATH))
    if args.command in ('enable', 'disable'):
        print(json.dumps(set_enabled(args.config, path, args.command == 'enable'), ensure_ascii=False))
        return 0
    if args.command == 'preview':
        pack = resolve_preferences(args.profile, path=path, cfg=cfg)
        print(json.dumps({'ok': True, **pack}, ensure_ascii=False))
        return 0
    if args.command == 'trace':
        database = args.config.parent / 'state.sqlite3'
        with sqlite3.connect(database.as_uri() + '?mode=ro', uri=True) as db:
            rows = db.execute("select at,kind,payload from audit where kind like 'preferences.%' "
                              "and json_extract(payload,'$.event_id')=? order by id", (args.event,)).fetchall()
        print(json.dumps({'ok': True, 'event_id': args.event,
                         'receipts': [{'at': at, 'kind': kind, **json.loads(payload)}
                                      for at, kind, payload in rows]}, ensure_ascii=False))
        return 0
    if args.command == 'init':
        require_service_user(path.parent)
        data = initialize(path, json.loads(args.seed_file.read_text()), cfg)
    elif args.command in ('profile', 'tag', 'put', 'remove'):
        # Reject identity before opening input text or configuration locks.
        require_service_user(path.parent)
        text = args.text_file.read_text() if args.command == 'put' else None
        def mutate(data):
            if args.command == 'profile':
                current = data['profiles'].setdefault(args.channel,
                    {'name': args.name, 'aliases': [], 'tags': []})
                current['name'] = args.name
                if args.tags is not None: current['tags'] = args.tags
                if args.aliases is not None: current['aliases'] = args.aliases
                if args.inherit_global is not None:
                    if args.inherit_global:
                        current.pop('inherit_global', None)
                    else:
                        current['inherit_global'] = False
                if args.inherit_outlet_tags is not None:
                    if args.inherit_outlet_tags:
                        current.pop('inherit_outlet_tags', None)
                    else:
                        current['inherit_outlet_tags'] = False
                if args.isolated_context is not None:
                    if args.isolated_context:
                        current['isolated_context'] = True
                    else:
                        current.pop('isolated_context', None)
            elif args.command == 'tag':
                record = data['tags'].setdefault(args.name, {'priority': args.priority, 'blocks': []})
                record['priority'] = args.priority
            else:
                blocks = _profiles()._target_blocks(data, args.scope, args.target)
                blocks[:] = [b for b in blocks if b['id'] != args.id]
                if args.command == 'put':
                    blocks.append({'id': args.id, 'text': text, 'sources': args.source})
        data = update(path, mutate, cfg=cfg, expected_revision=args.expected_revision)
    else:
        data = load(path, cfg)
    result = {'ok': True, 'version': VERSION, 'revision': data['revision'],
              'profiles': data['profiles'],
              'global_blocks': len(data['global']), 'tags': list(data['tags']),
              'channel_blocks': {k: len(v) for k, v in data['channels'].items()},
              'enabled_in_config': cfg.get('profile_preferences_file') == str(path)}
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(json.dumps({'ok': False, 'error': type(exc).__name__, 'detail': str(exc),
                          **({'incident_intake': exc.incident_intake} if hasattr(exc, 'incident_intake') else {})}))
        raise SystemExit(1)
