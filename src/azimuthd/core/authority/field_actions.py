"""Operations over explicitly selected fields; each handler owns its data transaction."""
from copy import deepcopy
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

from azimuthd.core.authority.grants.shared_results import result_parts, safe_field_text
from azimuthd.core.edge.ports.contracts import Part, Target
from azimuthd.core.policy.routes.hot_document import DocumentUnavailableError
from azimuthd.core.policy.routes.route_view import route_key as key, require_enabled_route
from azimuthd.core.policy.routes.live_policy import (
    DELEGABLE_BEHAVIOR_LEAVES, PolicyProjectionPending, PolicyWriter, consumer_changes,
    effective_behavior, validate_overlay,
)


class InvalidOperation(ValueError):
    """Stable input or applicability code safe to return to an authorized caller."""


def merge_behavior(document, name, patch):
    if not isinstance(patch, dict) or not patch:
        raise InvalidOperation('invalid_behavior_patch')
    if patch.keys() - DELEGABLE_BEHAVIOR_LEAVES.keys():
        raise PermissionError('behavior_only')
    if any(type(value) is not DELEGABLE_BEHAVIOR_LEAVES[k] for k, value in patch.items()):
        raise InvalidOperation('invalid_behavior_value')
    result = deepcopy(document)
    result['groups'].setdefault(name, {}).update(patch)
    result['version'] += 1
    return result


def read_policy(ctx, body, *, overlay=False):
    if body:
        raise InvalidOperation('overlay_read_takes_no_options' if overlay else 'policy_read_takes_no_options')
    info = ctx.policy.explain(ctx.target, bypass_cache=True)
    if not info['current']:
        raise DocumentUnavailableError('policy_unavailable')
    values = info['values']
    result = {'version': info['version']}
    if overlay:
        result['overlay'] = values.get('overlay', {})
    else:
        result['policy'] = {k: values[k] for k in DELEGABLE_BEHAVIOR_LEAVES if k in values}
    return result


def change(prior, name, action, value, overlay):
    if action == 'patch' and not overlay:
        return merge_behavior(prior, name, value)
    result = deepcopy(prior)
    block = result['groups'][name]
    if not overlay:
        if action != 'rollback':
            raise InvalidOperation('invalid_policy_action')
        for k in DELEGABLE_BEHAVIOR_LEAVES:
            block.pop(k, None)
            if k in value:
                block[k] = value[k]
    else:
        if action == 'rollback':
            value = value.get('overlay')
        elif action == 'remove':
            if value is not True:
                raise InvalidOperation('invalid_remove')
            value = None
        elif not isinstance(value, dict) or not value:
            raise InvalidOperation('invalid_overlay')
        elif action == 'patch':
            value = {**block.get('overlay', {}), **value}
        if value is None:
            block.pop('overlay', None)
            if not block:
                result['groups'].pop(name)
        else:
            try:
                validate_overlay(value)
            except ValueError as exc:
                raise InvalidOperation(str(exc)) from None
            block['overlay'] = value
    result['version'] += 1
    return result


def edit(ctx, body, *, overlay=False):
    store, policy = ctx.store, ctx.policy
    name = ctx.target_domain
    body = dict(body)
    actions = set(body) - {'expected_version'}
    if type(body.get('expected_version')) is not int or body['expected_version'] < 0:
        raise InvalidOperation('invalid_expected_version')
    if len(actions) != 1 or actions - {'patch', 'rollback', 'set', 'remove'}:
        raise InvalidOperation('invalid_edit')
    action = actions.pop()
    writer = PolicyWriter(policy, store.db)
    # Private pre-slot API accepted behavior patches under the overlay alias.
    if (overlay and ctx.grant is not None
            and ctx.grant.allows_operation(name, 'policy.write', readonly=False) and action == 'patch'
            and isinstance(body[action], dict) and body[action].keys() <= DELEGABLE_BEHAVIOR_LEAVES.keys()):
        from dataclasses import replace
        ctx = replace(ctx, operation='policy.write')
        overlay = False

    effect = {}
    def lookup(platform, channel):
        if (platform, channel) != (ctx.target.platform, ctx.target.channel):
            raise PermissionError('unregistered_policy_target')
        return require_enabled_route(ctx.route_table, Target(platform, channel))

    def mutate(prior):
        value = body[action]
        if action == 'rollback':
            if type(value) is not int or value < 1:
                raise InvalidOperation('invalid_rollback_version')
            row = store.db.execute('SELECT document FROM live_policy_commits WHERE version=?', (value,)).fetchone()
            if not row:
                raise InvalidOperation('history_unavailable')
            value = json.loads(row[0])['groups'].get(name, {})
        result = change(prior.value, name, action, value, overlay)
        effect.update(consumer_changes(policy, ctx.target, lookup(ctx.target.platform, ctx.target.channel),
                                       prior.value, result))
        return json.dumps(result).encode()

    reply = {}
    try:
        version = writer.publish_document(mutate, expected_version=body['expected_version'],
                                          authorize=ctx.check_field, target=ctx.target, route_lookup=lookup)
    except PolicyProjectionPending as exc:
        version = exc.version
        reply['projection_pending'] = True
    return {**reply, 'version': version, **effect}


async def history(ctx, body):
    from azimuthd.core.edge.ports.platform_registry import behavior

    native = behavior(ctx.target.platform, 'governance_history', ctx, body)
    return await native if native is not None else _ledger_history(ctx, body)


def _ledger_history(ctx, body):
    if body.keys() - {'limit', 'before', 'after'}:
        raise InvalidOperation('invalid_history_filter')
    limit = body.get('limit', 100)
    if type(limit) is not int:
        raise InvalidOperation('invalid_history_limit')
    after = _history_bound(body, 'after', -math.inf)
    before = _history_bound(body, 'before', math.inf)
    target = ctx.target
    rows = ctx.store.db.execute("""SELECT created,actor,parts,'user' AS role FROM inbox
        WHERE kind='user' AND control IS NULL AND mode!='passive' AND actor IS NOT NULL
        AND state IN ('processing','completed','staged') AND turn_id IS NOT NULL
        AND coalesce(disposition,'')!='steer_rejected'
        AND json_extract(target,'$.platform')=? AND json_extract(target,'$.channel')=?
        AND created>? AND created<?
        UNION ALL SELECT created,NULL,parts,'assistant' FROM deliveries
        WHERE mode='display' AND state='delivered'
        AND json_extract(target,'$.platform')=? AND json_extract(target,'$.channel')=?
        AND created>? AND created<? ORDER BY created DESC LIMIT ?""",
        (target.platform, target.channel, after, before)*2 + (max(1, min(limit, 500)),))
    history = []
    for when, actor, parts, role in rows:
        safe = []
        for part in json.loads(parts):
            kind = part['kind']
            if kind in ('text', 'markdown'):
                safe.extend(p.text for p in result_parts([Part(kind, text=part.get('text', ''))]))
            else:
                safe.append('[' + (kind if kind in ('image','audio','video','file') else 'media') + ']')
        if safe:
            history.append(dict(time=when, actor=actor, role=role, text=safe))
    return {'history': history[::-1]}


def _history_bound(body, name, default):
    if name not in body:
        return default
    value = body[name]
    if type(value) in (int, float):
        try:
            value = float(value)
            if math.isfinite(value):
                return value
        except OverflowError:
            pass
    raise InvalidOperation('invalid_history_' + name)


def instructions(ctx, body):
    name = 'developer-instructions.md'
    query, regex = body.get('query'), body.get('regex', False)
    full, offset, size = body.get('full', False), body.get('offset', 0), body.get('max_bytes', 65536)
    if (body.keys() - {'query', 'regex', 'full', 'offset', 'max_bytes'}
            or (query is not None and not isinstance(query, str))
            or type(regex) is not bool or type(full) is not bool
            or type(offset) is not int or offset < 0 or type(size) is not int or not 1 <= size <= 131072):
        raise InvalidOperation('invalid_instructions_query')
    route = ctx.target_snapshot
    if not route.get('workspace'):
        raise InvalidOperation('target_workspace_required')
    behavior = effective_behavior(ctx.policy, ctx.target)
    try:
        raw, mtime = _instruction_bytes(Path(route['workspace']), name)
    except FileNotFoundError:
        return dict(exists=False, document=name, target_behavior=behavior)
    raw = safe_field_text(raw.decode('utf-8')).encode('utf-8')
    lines = raw.decode('utf-8').splitlines()
    result = dict(exists=True, document=name, target_behavior=behavior, sha256=sha256(raw).hexdigest(), utf8_bytes=len(raw), mtime=mtime,
                  headings=[dict(line=i, heading=match[1]) for i, line in enumerate(lines, 1)
                            if (match := re.match(r'^ {0,3}#{1,6}[ \t]+(.+?)\s*#*\s*$', line))])
    if query:
        if regex:
            indices = _instruction_regex(query, lines)
        else:
            needle = query.casefold()
            indices = (i for i, line in enumerate(lines) if needle in line.casefold())
        from itertools import islice
        result['matched_lines'] = [dict(line=i + 1, text=lines[i][:1024]) for i in islice(indices, 100)]
    if full or offset:
        start = min(offset, len(raw))
        while start and start < len(raw) and raw[start] & 0xc0 == 0x80:
            start += 1  # explicit cursor inside a character: start at the next complete one
        chunk = raw[start:start + size].decode('utf-8', errors='ignore')
        count = len(chunk.encode('utf-8'))
        end = start + count
        if not count and start < len(raw):
            raise ValueError('max_bytes_cannot_fit_next_character')
        result.update(content=chunk, offset=start, returned_bytes=count, truncated=end < len(raw),
                      next_offset=end if end < len(raw) else None)
    return result


def _instruction_bytes(workspace, name):
    from azimuthd.core.policy.routes.hot_document import pinned_directory
    try:
        with pinned_directory(workspace, '.agents', 'instructions') as directory:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, 'rb') as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise PermissionError('invalid_instructions_file')
                return stream.read(), info.st_mtime
    except FileNotFoundError:
        raise
    except (OSError, RuntimeError):
        raise PermissionError('instructions_unavailable') from None


def _instruction_regex(pattern, lines):
    # As for Task API history filtering, Python's backtracking engine must
    # run outside Core so a deadline actually terminates the computation.
    try:
        proc = subprocess.run(
            [sys.executable, '-IS', '-c',
             'import itertools,json,re,sys; p,x=json.load(sys.stdin); r=re.compile(p,re.I); '
             'json.dump(list(itertools.islice((i for i,s in enumerate(x) if r.search(s)),100)),sys.stdout)'],
            input=json.dumps([pattern, lines]), text=True, capture_output=True, timeout=2, check=True)
    except subprocess.SubprocessError:
        raise ValueError('invalid_or_expensive_instructions_regex') from None
    return json.loads(proc.stdout)


def runtime(ctx, body):
    from azimuthd.core.authority.model import configured_field_access
    from azimuthd.core.policy.models.model_roles import fallback_policy

    if body:
        raise InvalidOperation('runtime_read_takes_no_options')
    route = require_enabled_route(ctx.route_table, ctx.target)
    platform, channel = ctx.target.platform, ctx.target.channel
    selected, _, _ = ctx.route_table.model(platform, channel)
    config = {**getattr(ctx.route_table, 'root', {}), **ctx.route_table.data,
              **{key: route[key] for key in ('no_fallback', 'fallback_harnesses') if key in route}}
    fallbacks = fallback_policy(config, selected)
    harnesses = list(dict.fromkeys(item['harness'] for item in fallbacks['fallbacks']))
    no_fallback = fallbacks['source'] == 'no_fallback'
    return dict(target={'platform': platform, 'channel': channel},
                name=route.get('name'), enabled=True, access=configured_field_access(route),
                session_mode=route.get('session_mode'),
                model={key: selected.get(key) for key in ('harness', 'model', 'effort')},
                no_fallback=no_fallback,
                fallback_harnesses=[] if no_fallback else harnesses,
                tags=route.get('tags', []), field_operations=route.get('field_operations', []),
                activity_enabled=bool((route.get('activity') or {}).get('enabled', route.get('activity_enabled'))),
                repost_image_enabled=bool(route.get('repost_image_enabled')),
                schedules_enabled=bool(route.get('schedules_enabled')))


def schedule_session(store, target):
    sessions = store.sessions_at(target, durable=True)
    if len(sessions) == 1 and sessions[0].target == target:
        return sessions[0]
    return None


def require_schedule_session(store, target, _route=None):
    if (session := schedule_session(store, target)) is None:
        raise InvalidOperation('target_not_unique')
    return session


def schedules(ctx, body):
    store, target = ctx.store, ctx.target
    session = require_schedule_session(store, target)
    task = ctx.authority
    sid = session.session_id
    scope = [task.origin_actor, key(target)]
    rows = store.db.execute("""SELECT wakeup_id,state,due_at FROM wakeups
        WHERE session_id=? AND json_extract(runtime_state,'$.field_job')=json(?)""",
        (sid, json.dumps(scope))).fetchall()
    action = body.get('action')
    if action == 'list':
        return {'jobs': [dict(row) for row in rows]}
    if action == 'cancel' and isinstance(body.get('id'), str):
        if not any(row[0] == body['id'] for row in rows):
            raise PermissionError('job_not_in_scope')
        return {'state': store.cancel_timer(sid, body['id'])['state']}
    if (action != 'create' or not isinstance(body.get('message'), str)
            or not isinstance(body.get('key'), str) or not body['key']
            or type(body.get('due_at')) not in (int, float, str)):
        raise InvalidOperation('invalid_job')
    spec = {'message': body['message'], 'due_at': body['due_at']}
    from dataclasses import replace
    from azimuthd.core.authority.task_authority import capture_obligation
    from azimuthd.core.edge.ports.wire import uid
    ref = 'field-job:' + uid()
    obligation = replace(task, task_id=ref, writer_session_id=ref)
    obligation = capture_obligation(store, store.db, obligation, ctx.grant)
    row = store.arm_timer(sid, request_key='field-job:' + json.dumps([scope, body['key']]),
                          kind='timer', spec=spec, replace_existing=False,
                          task_authority_id=obligation.task_id)
    if not row['reused']:
        store.db.execute("UPDATE wakeups SET runtime_state=json_set(runtime_state,'$.field_job',json(?)) "
                         "WHERE wakeup_id=?", (json.dumps(scope), row['wakeup_id']))
    return {'id': row['wakeup_id'], 'state': row['state']}
