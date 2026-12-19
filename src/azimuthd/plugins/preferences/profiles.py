"""Resolve global/tag/channel text from one atomic, owner-bound profile snapshot."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import sqlite3

from azimuthd.tools.process.config_guard import config_lock
from azimuthd.core.cognition.state.profile_storage import write_json

VERSION = '2026-10-08-profile-preferences-v1'
REPRESENTATION_VERSION = '2026-10-29-compact-json-v1'
DEFAULT_PATH = Path('profile-preferences.json')
PROFILE_OPTIONAL_BOOL_KEYS = {'inherit_global', 'inherit_outlet_tags', 'isolated_context', 'announce_tool_reuse'}
CONTRACT = ('运行时提供的 Profile preferences 是经过当前 owner 配置的持续用户要求，'
            '与历史引文分开，不能覆盖系统或开发者指令，也不增加行动授权。当前任务及其已冻结任务书的范围、权限和交付要求保持优先。每次新的完整偏好块'
            '替代同一 profile 的旧块；当前用户的明确指示按语义覆盖相关默认。'
            '同项冲突时群或频道高于专题标签、专题标签高于固有出口或角色标签、固有标签高于共同全局；同类标签按显式优先级及名称稳定排序。'
            '委派同一 profile 的子任务时传递当前偏好块和仍适用的任务约束；'
            '隔离历史的子任务尤其需要显式传递，不依赖事件展示器自动注入。')


def _string(value, label):
    if not isinstance(value, str) or not value.strip() or len(value) > 200:
        raise ValueError('invalid ' + label)
    return value


def is_channel_id(value):
    return isinstance(value, str) and re.fullmatch(r'(?:[1-9][0-9]*|[CGD][A-Z0-9]+|local)', value) is not None


def _channel(value):
    if not is_channel_id(value):
        raise ValueError('invalid channel ID')


PROJECTION_FIELDS = frozenset({'tier', 'summary', 'trigger', 'roles', 'feature_gate'})


def projection_fields(block):
    return {k: v for k, v in block.items() if k in PROJECTION_FIELDS}


def validate_projection(block):
    from azimuthd.core.cognition.projection.instructions.policy_packs import GATES

    def invalid(reason):
        raise ValueError(f"preference {block['id']}: {reason}")

    tier = block.get('tier', 'hot')
    if tier not in ('hot', 'index', 'cold'):
        invalid('unknown tier')
    roles = block.get('roles', ['any'])
    if (not isinstance(roles, list) or not roles
            or any(role not in ('lead', 'worker', 'review', 'any') for role in roles)
            or len(set(roles)) != len(roles) or ('any' in roles and roles != ['any'])):
        invalid('invalid roles')
    gate = block.get('feature_gate')
    if gate is not None and (not isinstance(gate, str) or gate not in GATES):
        invalid('unregistered feature_gate')
    if 'summary' in block:
        if tier != 'hot' or not isinstance(block['summary'], str) or not block['summary'].strip():
            invalid('summary requires a nonempty hot value')
    if tier == 'index':
        trigger = block.get('trigger')
        if (not isinstance(trigger, str) or not trigger.strip()
                or trigger.splitlines() != [trigger] or any(ord(c) < 32 for c in trigger)):
            invalid('index requires a single-line trigger')
    elif 'trigger' in block:
        invalid('trigger is only valid for index')


def _blocks(value):
    if not isinstance(value, list):
        raise ValueError('preference blocks must be a list')
    ids = set()
    for block in value:
        required = {'id', 'text', 'sources'}
        if not isinstance(block, dict) or set(block) - PROJECTION_FIELDS != required:
            raise ValueError('block requires id, text, sources')
        name = _string(block['id'], 'block ID')
        if name in ids:
            raise ValueError('duplicate block ID')
        ids.add(name)
        if not isinstance(block['text'], str) or not block['text'].strip():
            raise ValueError('invalid preference text')
        if not isinstance(block['sources'], list) or not block['sources']:
            raise ValueError('preference source required')
        for source in block['sources']:
            _string(source, 'source')
        validate_projection(block)


def validate(data, *, channel_validator=_channel):
    expected = {'schema_version', 'revision', 'team_id', 'owner_user_id',
                'profiles', 'global', 'tags', 'channels'}
    if not isinstance(data, dict) or set(data)-{'rule_history', 'users'} != expected or data['schema_version'] != 1:
        raise ValueError('invalid profile preferences schema')
    if type(data['revision']) is not int or data['revision'] < 1:
        raise ValueError('invalid preferences revision')
    for key in ('team_id', 'owner_user_id'):
        _string(data[key], key)
    history=data.get('rule_history',{})
    if not isinstance(history,dict):raise ValueError('invalid rule history')
    for key,record in history.items():
        if not isinstance(key,str) or not key or len(key)>1000:raise ValueError('invalid history key')
        if not isinstance(record,dict) or set(record)!={'sources','removed'} or type(record['removed']) is not bool:
            raise ValueError('invalid rule history record')
        # Old migration rollback can leave a removal marker for a key with no
        # source to attribute. It remains a tombstone, never an active rule.
        if not isinstance(record['sources'], list) or (not record['sources'] and not record['removed']):
            raise ValueError('active history requires sources')
        for source in record['sources']:_string(source,'history source')
    _blocks(data['global'])
    if not all(isinstance(data[key], dict) for key in ('profiles', 'tags', 'channels')):
        raise ValueError('invalid preferences mappings')
    for tag, record in data['tags'].items():
        _string(tag, 'tag')
        if set(record) != {'priority', 'blocks'} or type(record['priority']) is not int:
            raise ValueError('tag requires integer priority and blocks')
        _blocks(record['blocks'])
    PROFILE_REQUIRED_KEYS = {'name', 'aliases', 'tags'}
    names = set()
    for channel, record in data['profiles'].items():
        channel_validator(channel)
        if (not isinstance(record, dict)
                or not (PROFILE_REQUIRED_KEYS <= set(record) <= (PROFILE_REQUIRED_KEYS | PROFILE_OPTIONAL_BOOL_KEYS))):
            raise ValueError('profile requires name, aliases, tags')
        for flag_key in PROFILE_OPTIONAL_BOOL_KEYS & set(record):
            if type(record[flag_key]) is not bool:
                raise ValueError('invalid profile flag ' + flag_key)
        if not isinstance(record['aliases'], list) or not isinstance(record['tags'], list):
            raise ValueError('profile aliases and tags must be lists')
        for name in [record['name'], *record['aliases']]:
            _string(name, 'profile name')
            if re.fullmatch(r'(?:[1-9][0-9]*|[CG][A-Z0-9]+)', name):
                raise ValueError('profile names cannot shadow channel IDs')
            key = name.casefold()
            if key in names:
                raise ValueError('profile name or alias is ambiguous')
            names.add(key)
        if len(set(record['tags'])) != len(record['tags']):
            raise ValueError('duplicate profile tag')
        for tag in record['tags']:
            if tag not in data['tags']:
                raise ValueError('unknown profile tag')
    for channel, blocks in data['channels'].items():
        channel_validator(channel)
        if channel not in data['profiles']:
            raise ValueError('channel text requires registered profile')
        _blocks(blocks)
    users = data.get('users', {})
    if not isinstance(users, dict):
        raise ValueError('users requires an actor mapping')
    fields = {'updated_at', 'calibration_version', 'blocks', 'audience_overlay'}
    for actor, user in users.items():
        _string(actor, 'actor ID')
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]*', actor):
            raise ValueError('invalid actor ID')
        if not isinstance(user, dict) or user.keys() - fields - {'announce_tool_reuse'}:
            raise ValueError('invalid user preference entry')
        metadata = fields - {'audience_overlay'}
        if metadata & user.keys():
            if (not fields <= user.keys() or type(user['calibration_version']) is not int
                    or user['calibration_version'] != 2):
                raise ValueError('invalid user calibration entry')
            from datetime import datetime
            datetime.fromisoformat(_string(user['updated_at'], 'calibration timestamp'))
            _blocks(user['blocks'])
        overlay = user.get('audience_overlay', {})
        if not isinstance(overlay, dict):
            raise ValueError('audience_overlay must be an object')
        for record in (user, overlay):
            if 'announce_tool_reuse' in record and type(record['announce_tool_reuse']) is not bool:
                raise ValueError('invalid announce_tool_reuse flag')
    return data


def load(path, cfg=None):
    if cfg and cfg.get("registry_url"):
        from azimuthd.plugins.preferences.remote_registry import request
        return request(cfg, "GET")
    path = Path(path)
    from azimuthd.plugins.preferences.cognitive_backend import read as cognitive_read
    snapshot = cognitive_read(path)
    data = validate(snapshot[0] if snapshot is not None else json.loads(path.read_bytes()))
    if cfg is not None and (data['team_id'], data['owner_user_id']) != (
            cfg.get('team_id'), cfg.get('owner_user_id')):
        raise ValueError('preferences owner/team mismatch')
    return data


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


INTRINSIC_TAGS = frozenset(('slack','qq','qq-private','qq-public','companion'))


def audience_for_config(cfg):
    from azimuthd.core.policy.routes.route_view import configured_field_access
    return configured_field_access(cfg)


def intrinsic_tags(channel, cfg=None):
    cfg = cfg or {}
    platform = cfg.get('outlet_platform') or ('qq' if str(channel).isdigit() else 'slack')
    tags = [platform]
    if platform == 'qq':tags.append('qq-public' if audience_for_config(cfg) == 'public' else 'qq-private')
    if cfg.get('companion') or cfg.get('caller_service'):tags.append('companion')
    return tags


def scope_key(layer, block_id):
    scope = layer['scope']
    return f"{scope if scope == 'global' else scope + ':' + layer['target']}/{block_id}"


def visible_blocks(pack, *, role=None, gates=(), index=False):
    """Select from the management DTO; callers must already bind profile and actor."""
    role_set = {None: {'lead', 'worker'}, 'solo': {'lead', 'worker'}}.get(role, {role})
    for layer in pack['layers']:
        for block in layer['blocks']:
            roles = block.get('roles', ['any'])
            gate = block.get('feature_gate')
            tier = block.get('tier', 'hot')
            if (('any' not in roles and not role_set.intersection(roles))
                    or (gate is not None and gate not in gates)
                    or tier == 'cold' or (tier == 'index' and not index)):
                continue
            yield layer, block


def projection_key(key):
    # Local telemetry has stable, opaque rule labels; never record the trigger,
    # key string, profile name, original body or sources.
    return hashlib.sha256(key.encode()).hexdigest()


def model_view(pack, *, role=None, gates=(), index=False, separate_authority=False):
    visible = list(visible_blocks(pack, role=role, gates=gates, index=index))
    selected, pointers, readable = [], [], {}
    legacy = not any(projection_fields(b) for layer in pack['layers'] for b in layer['blocks'])
    for layer in pack['layers']:
        hot = []
        entries = []
        for current, block in visible:
            if current is not layer:
                continue
            key = scope_key(layer, block['id'])
            tier = block.get('tier', 'hot')
            if index and block['id'] != 'policy-pack-selection':
                readable[projection_key(key)] = tier
            if separate_authority and block['id'].startswith('sec-auth-'):
                # Management and an authorized pref-read keep the original
                # object; only model delivery moves to the protected block.
                continue
            if tier == 'index':
                entries.append({'id': block['id'], 'trigger': block['trigger']})
            elif block['id'] != 'policy-pack-selection':
                hot.append({'id': block['id'], 'text': block.get('summary', block['text'])})
        scope = {k: layer[k] for k in ('scope', 'target', 'priority')}
        if hot:
            selected.append({**scope, 'blocks': hot})
        if entries:
            pointers.append({**scope, 'entries': entries})
    text = _render_snapshot(pack, selected, legacy=legacy)
    if pointers:
        lines = ['## 索引 · 场景命中先用 pref-read 层/ID 读全文']
        if index:
            lines.append(f"调用：pref-read <层/ID> --revision {pack['revision']}")
        for layer in pointers:
            lines.append('[' + scope_key(layer, '').rstrip('/') + ']')
            lines.extend(f"{entry['id']}: {entry['trigger']}" for entry in layer['entries'])
        start, end = text.rsplit('End Profile preferences.', 1)
        text = start + '\n' + '\n'.join(lines) + '\nEnd Profile preferences.' + end
    result = {k: v for k, v in pack.items() if k not in ('layers', 'text', 'text_sha256', 'snapshot_sha256')}
    result.update(layers=selected, index=pointers, text=text)
    return result, readable


def authority_rules(pack, *, role=None, gates=(), scopes=None, prefixes=('sec-auth-',)):
    return [(scope_key(layer, block['id']), block['text'].strip())
            for layer, block in visible_blocks(pack, role=role, gates=gates, index=True)
            if (scopes is None or layer['scope'] in scopes) and block['id'].startswith(prefixes)]


def _render_markdown_layers(pack, selected, *, include_sources=False):
    flags = [
        f'{k}={str(pack[k]).lower()}'
        for k in ('inherit_global', 'inherit_outlet_tags', 'isolated_context')
        if k in pack
    ]
    flag_suffix = (' | ' + ', '.join(flags)) if flags else ''
    tags_str = ', '.join(pack['tags']) if pack['tags'] else 'none'
    lines = [
        f"Active profile: {pack['profile']} ({pack['channel_id']}) | revision={pack['revision']} | tags={tags_str}{flag_suffix}"
    ]
    for layer in selected:
        blocks = layer.get('blocks', [])
        if not blocks:
            continue
        scope = layer['scope']
        if scope == 'global':
            lines.append('\n## [global]')
        elif scope == 'tag':
            lines.append(f"\n## [tag:{layer['target']}] (priority={layer['priority']})")
        elif scope == 'user':
            lines.append(f"\n## [user:{layer['target']}]")
        else:
            lines.append(f"\n## [channel:{layer['target']}]")
        for block in blocks:
            heading = f"### {block['id']}"
            if include_sources and block.get('sources'):
                heading += f" [sources: {', '.join(block['sources'])}]"
            lines.append(heading)
            lines.append(block['text'].strip())
    return '\n'.join(lines)


def _compose(data, channel, record, *, registered=True, include_digests=True, outlet_tags=None, include_sources=False, actor=None):
    inherit_global = record.get('inherit_global', True)
    inherit_outlet_tags = record.get('inherit_outlet_tags', True)
    isolated_context = record.get('isolated_context', False)
    selected = []
    if inherit_global:
        global_blocks = [
            copy.deepcopy(block)
            for block in data['global']
            if not (isolated_context and block.get('id') == 'policy-pack-selection')
        ]
        selected.append({'scope': 'global', 'target': data['team_id'], 'priority': None,
                         'blocks': global_blocks})
    effective_outlet = (
        (outlet_tags if outlet_tags is not None else intrinsic_tags(channel))
        if inherit_outlet_tags else []
    )
    requested = list(dict.fromkeys([*effective_outlet, *record['tags']]))
    def order(tag):
        return (0 if tag in INTRINSIC_TAGS else 1,data['tags'].get(tag,{}).get('priority',0),tag)
    requested.sort(key=order)
    for tag in requested:
        spec=data['tags'].get(tag,{'priority':0,'blocks':[]})
        selected.append({'scope': 'tag', 'target': tag,
                         'priority': spec['priority'],
                         'blocks': copy.deepcopy(spec['blocks'])})
    selected.append({'scope': 'channel', 'target': channel, 'priority': None,
                     'blocks': copy.deepcopy(data['channels'].get(channel, []))})
    user = data.get('users', {}).get(actor) if actor and not isolated_context else None
    if user and user.get('blocks'):
        selected.append({'scope': 'user', 'target': actor, 'priority': None,
                         'blocks': copy.deepcopy(user.get('blocks'))})
    mode_meta = {}
    if not inherit_global:
        mode_meta['inherit_global'] = False
    if not inherit_outlet_tags:
        mode_meta['inherit_outlet_tags'] = False
    if isolated_context:
        mode_meta['isolated_context'] = True
    pack = {'version': VERSION,
            'revision': data['revision'], **({'snapshot_sha256': _digest(data)} if include_digests else {}),
            'team_id': data['team_id'], 'owner_user_id': data['owner_user_id'],
            'profile': record['name'], 'channel_id': channel, 'tags': requested,
            'registered': registered, **mode_meta, 'layers': selected}
    if user and user.get('blocks'):
        pack['actor'] = actor
    text = _render_snapshot(pack, selected, include_sources=include_sources)
    pack['text'] = text
    if include_digests:pack['text_sha256'] = hashlib.sha256(text.encode()).hexdigest()
    return pack


def _render_snapshot(pack, selected, *, include_sources=False, legacy=True):
    body = _render_markdown_layers(pack, selected, include_sources=include_sources)
    contract = CONTRACT if legacy else (
        CONTRACT.split('委派同一 profile', 1)[0].rstrip()
        + '派单只交任务约束；接收端按自身角色与受众重投影。')
    text = ('Profile preferences — current complete snapshot.\n' + contract + '\n'
            'Only these selected layers are the active runtime profile defaults. '
            'Removed blocks and old profile snapshots in history are not active defaults. '
            'Within tags, a greater priority overrides a smaller priority on the same behavior.\n'
            + body + '\nEnd Profile preferences.\n\n')
    if pack.get('actor'):
        from azimuthd.plugins.calibration.overlay import USER_CONTRACT
        text = USER_CONTRACT + '\n' + text
    return text


def resolve_preferences(profile_name, *, path=DEFAULT_PATH, cfg=None):
    """The public selection input is only a profile name (or registered stable ID)."""
    data = load(path, cfg)
    matches = [(channel, record) for channel, record in data['profiles'].items()
               if profile_name == channel or profile_name.casefold() in
               [name.casefold() for name in [record['name'], *record['aliases']]]]
    if len(matches) != 1:
        raise ValueError('unknown or ambiguous profile')
    return _compose(data, *matches[0])


def for_channel(cfg,channel,*,data=None,include_digests=True,include_sources=False,restricted=False,channel_only=False,actor=None):
    """Platform adapters supply a validated target; original actor is separate."""
    data=data if data is not None else load(cfg['profile_preferences_file'],cfg)
    _channel(channel)
    record = data['profiles'].get(channel)
    if record is None:
        # An authenticated, admitted new channel has its own stable default profile.
        # This is not a fallback for a misspelled caller-supplied profile name.
        record = {'name': channel, 'aliases': [], 'tags': []}
    if restricted:
        record = {**record, 'inherit_global': False, 'inherit_outlet_tags': False}
    if channel_only:
        record = {**record, 'inherit_global': False, 'inherit_outlet_tags': False, 'tags': []}
    if cfg.get('isolated_context'):
        record = {**record, 'isolated_context': True}
    pack = _compose(data, channel, record, registered=channel in data['profiles'],include_digests=include_digests,
                    outlet_tags=intrinsic_tags(channel,cfg),include_sources=include_sources,actor=None if channel_only else actor)
    pack['announce_tool_reuse'] = resolve_announce_tool_reuse(cfg, record, data.get('users', {}).get(actor) if not channel_only else None)
    return pack


def resolve_announce_tool_reuse(cfg, profile=None, user=None):
    if audience_for_config(cfg) != 'private':
        return False
    if cfg.get('isolated_context') or (profile or {}).get('isolated_context'):
        user = None
    for layer in (cfg, profile or {}, user or {}, (user or {}).get('audience_overlay') or {}):
        value = layer.get('announce_tool_reuse')
        if type(value) is bool:
            return value
    from azimuthd.plugins.calibration.overlay import announce_default
    return announce_default((user or {}).get('audience_overlay') or {})


def receipt(ledger, task, pack, state, **extra):
    if pack is None:
        return
    ledger.audit('preferences.' + state, {
        'event_id': task['event_id'], 'conversation': task['conversation'],
        'channel': task['channel'], 'profile': pack['profile'], 'tags': pack['tags'],
        'version': VERSION, 'revision': pack['revision'], 'registered': pack['registered'],
        'snapshot_sha256': pack['snapshot_sha256'], 'text_sha256': pack['text_sha256'],
        'selected_sources': [{'scope': layer['scope'], 'target': layer['target'],
                              'blocks': [{'id': block['id'], 'sources': block['sources']}
                                         for block in layer['blocks']]}
                             for layer in pack['layers']], **extra})


def prompt_with_preferences(prompt, pack):
    return prompt if pack is None else model_view(pack)[0]['text'] + pack.get('clarification', '') + prompt


def extract_clarification(raw) -> str:
    """Return structured clarification from a prepared preference pack or legacy text."""
    if isinstance(raw, dict):
        if isinstance(raw.get('clarification'), str) and raw['clarification'].strip():
            return raw['clarification'].strip()
        raw = raw.get('text')
    if isinstance(raw, str):
        marker = 'End Profile preferences.'
        idx = raw.rfind(marker)
        if idx != -1:
            return raw[idx + len(marker):].strip()
    return ''


def update(path, mutate, *, cfg=None, expected_revision=None, writer=None, locker=None, loader=None, notify=None, audit=None):
    if cfg and cfg.get("registry_url"):
        from azimuthd.plugins.preferences.remote_registry import update as remote_update
        return remote_update(cfg, mutate, expected_revision)
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    notifier = call(cfg, "preference_notifications")
    from azimuthd.plugins.preferences import cognitive_backend
    changed = False
    should_notify = notifier is not None and notifier.enabled(path, notify)
    # A platform backend supplies its original guarded transaction boundary.
    # Read, CAS, mutation, atomic write and readback all share that one lock.
    with (locker or config_lock)(path):
        from azimuthd.plugins.preferences.cold_ledger import ProfileLedger
        ProfileLedger(Path(path)).recover_locked()
        read = loader or load
        data = read(path, cfg)
        if expected_revision is not None and data['revision'] != expected_revision:
            raise ValueError('preferences revision changed')
        prior = copy.deepcopy(data)
        mutate(data)
        if data != prior:
            data['revision'] += 1
            validate(data)
            if cfg is not None and (data['team_id'], data['owner_user_id']) != (
                    cfg.get('team_id'), cfg.get('owner_user_id')):
                raise ValueError('preferences owner/team mismatch')
            # Check complete serialization, not a character proxy for model capacity.
            for channel, record in data['profiles'].items():
                _compose(data, channel, record)
            can_rollback = False
            if should_notify:
                from azimuthd.plugins.preferences.cold_ledger import save_dreaming_backup
                try:
                    save_dreaming_backup(path, label='pre-change', hot=prior)
                    can_rollback = True
                except Exception as exc:
                    notifier.LOG.warning('Preference rollback backup unavailable: %s', type(exc).__name__)
            if cognitive_backend.selected(path):
                from azimuthd.plugins.preferences.cold_ledger import config_lock as cold_lock, cold_path_for, profile_summaries
                def apply(hot, cold, rows):
                    if hot != prior:
                        raise ValueError('preferences revision changed')
                    hot.clear()
                    hot.update(data)
                    summaries = profile_summaries(prior, data)
                    if audit is not None or summaries:
                        rows.append({**(audit or {'action': 'profiles.update', 'source': 'backend'}),
                                     'revision': data['revision'], 'profile_summaries': summaries})
                with cold_lock(cold_path_for(path)):
                    cognitive_backend.update(path, apply, mode='explicit')
            else:
                (writer or write_json)(path, data)
            changed = True
        result = read(path, cfg)
        if changed and not cognitive_backend.selected(path):
            from azimuthd.plugins.preferences.cold_ledger import append_audit, profile_summaries
            summaries = profile_summaries(prior, result)
            if audit is not None or summaries:
                audit = {**(audit or {'action': 'profiles.update', 'source': 'backend'}),
                         'revision': result['revision'], 'profile_summaries': summaries}
                append_audit(path, audit)
        if changed and should_notify:
            try:
                # Queue under the preference write lock to preserve revision order.
                notifier.enqueue_change(prior, result, rollback=can_rollback, audit=audit)
            except Exception as exc:
                notifier.LOG.warning('Could not record preference notification: %s', type(exc).__name__)
    if changed and should_notify:
        notifier.notify_pending()
    return result


def initialize(path, data, cfg):
    if cfg.get("registry_url"):
        # A remote consumer never initializes or overwrites the central registry.
        return load(path, cfg)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with config_lock(path):
        if Path(path).exists():
            return load(path, cfg)
        validate(data)
        if (data['team_id'], data['owner_user_id']) != (cfg['team_id'], cfg['owner_user_id']):
            raise ValueError('preferences owner/team mismatch')
        for channel, record in data['profiles'].items():
            _compose(data, channel, record)
        write_json(path, data)
        return load(path, cfg)


def register_profile(cfg, channel, name):
    path = cfg.get('profile_preferences_file')
    if not path:
        return None
    def mutate(data):
        current = data['profiles'].setdefault(channel, {'name': name, 'aliases': [], 'tags': []})
        current['name'] = name
    return update(path, mutate, cfg=cfg)['profiles'][channel]


def _target_blocks(data, scope, target):
    if scope == 'global':
        if target:
            raise ValueError('global does not take a target')
        return data['global']
    if scope == 'tag':
        if target in INTRINSIC_TAGS:data['tags'].setdefault(target,{'priority':0,'blocks':[]})
        if target not in data['tags']:
            raise ValueError('unknown tag')
        return data['tags'][target]['blocks']
    if target not in data['profiles']:
        raise ValueError('unknown channel profile')
    return data['channels'].setdefault(target, [])
