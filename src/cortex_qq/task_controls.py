"""Task lease controls for native QQ coordinators; never a general history API."""
from contextlib import ExitStack
from dataclasses import asdict
import json
import errno
from pathlib import Path
import re
import secrets
import shlex
import time
import unicodedata

from fastapi import Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from typing import Literal

from cortex.contracts import Target
from cortex.routes import edit_routes
from cortex.managed_actions import OriginActionAuthorizer


class QQActionAuthorizer(OriginActionAuthorizer):
    def __init__(self, policy):
        super().__init__(policy, 'qq')

from cortex.sandbox_layout import ActionAuthorizer
from cortex.update.im_commands import owner

from .group_routes import candidate


DENIED = {'code': 'qq_task_operation_unavailable'}


class Preview(BaseModel):
    model_config = ConfigDict(extra='forbid')
    action: Literal['add-group', 'set-mode']
    group_id: str | None = Field(default=None, pattern=r'^[1-9][0-9]*$', max_length=24)
    group_name: str | None = Field(default=None, min_length=1, max_length=200)
    access: Literal['private', 'public'] | None = None
    mode: Literal['coordinator', 'routed', 'direct', 'per_request'] | None = None
    workspace_slug: str | None = Field(default=None, max_length=80)
    model: str | None = Field(default=None, max_length=200)


class Apply(BaseModel):
    model_config = ConfigDict(extra='forbid')
    preview_id: str = Field(min_length=1, max_length=60)


def native_actor(store, session, task):
    """Authenticate via Core Inbox, not a model argument, lease label or quoted text."""
    rows = store.db.execute("""SELECT rowid AS ordinal, item_id, actor, kind, source_key, target, parts, created, source_context
        FROM inbox WHERE session_id=? AND turn_id=? ORDER BY created, rowid""",
        (session.session_id, task)).fetchall()
    active = store.active_turn(session.session_id)
    if not active or active['turn_id'] != task or not rows:
        return None
    prefix = 'qq:' + session.target.channel + ':'
    actors = set()
    latest = None
    for row in rows:
        if row['kind'] != 'user':
            continue
        origin = json.loads(row['source_context'] or '{}')
        target = json.loads(row['target'] or '{}')
        if (not row['actor'] or target != asdict(session.target)
                or not row['source_key'].startswith(prefix)
                or row['source_key'] != prefix + str(origin.get('source_message_id') or '')):
            return None
        actors.add(row['actor'])
        latest = row
    return (next(iter(actors)), latest) if len(actors) == 1 else None


def summaries(store, parent, access, activity=None):
    """Only typed lifecycle facts; no raw child labels, output, errors, paths or IDs."""
    result = []
    queue = [parent.session_id]
    seen = set(queue)
    while queue:
        parent_id = queue.pop()
        children = store.db.execute("""SELECT session_id FROM sessions
            WHERE json_extract(data, '$.config.c2c_parent_session_id')=?
              AND json_extract(data, '$.target.platform')='qq'
              AND json_extract(data, '$.target.channel')=?
              AND json_extract(data, '$.config.hidden_c2c')=1
              AND json_extract(data, '$.config.execution_base_session') IS NULL
              AND coalesce(json_extract(data, '$.config.ephemeral'),0)=0
              AND coalesce(json_extract(data, '$.config.public'),0)=0
              AND coalesce(json_extract(data, '$.config.semi_public'),0)=?""",
            (parent_id, parent.target.channel, access == 'semi_public')).fetchall()
        for (sid,) in children:
            if sid in seen:
                continue
            seen.add(sid)
            queue.append(sid)
            pending = store.db.execute("""SELECT min(created) FROM inbox WHERE session_id=?
                AND state IN ('preparing','queued','staged')""", (sid,)).fetchone()[0]
            turns = store.db.execute("""SELECT turn_id,state,started,finished FROM turns
                WHERE session_id=? ORDER BY started DESC LIMIT 1""", (sid,)).fetchone()
            armed = store.db.execute("""SELECT kind,min(created_at) AS since FROM wakeups
                WHERE session_id=? AND state='armed' AND kind IN ('systemd_unit','child_session')
                GROUP BY kind""", (sid,)).fetchall()
            if not turns and pending is None:
                continue
            state = turns['state'] if turns else 'queued'
            if state not in ('running', 'presenting') and pending is not None:
                state = 'queued'
            if armed and state not in ('running', 'presenting', 'queued'):
                state = 'background' if any(row['kind'] == 'systemd_unit' for row in armed) else 'waiting'
            first = (min(row['since'] for row in armed) if state in ('background','waiting')
                     else (turns['started'] if state != 'queued' else pending)) or time.time()
            milestones = ['已派发']
            if state != 'queued':
                milestones.append('已开始执行')
                live = activity.turns.get((sid, turns['turn_id']), {}) if activity and turns else {}
                if any(t.get('phase') == 'completed' for t in live.get('tools', [])):
                    milestones.append('已有工具步骤完成')
                if any(t.get('phase') in ('started', 'running') for t in live.get('tools', [])):
                    milestones.append('正在执行工具步骤')
                milestones.append({'completed': '本轮完成', 'failed': '本轮执行失败',
                                   'interrupted': '本轮已中断', 'presenting': '正在整理交付',
                                   'running': '正在执行', 'background': '后台作业运行中'}.get(state, '等待下游任务'))
            is_live = state in ('running', 'queued', 'presenting', 'background', 'waiting')
            last = turns['finished'] if turns and not is_live else None
            result.append((not is_live, -first,
                           {'status': state if state in ('running','queued','presenting','completed','failed','interrupted','background') else 'waiting',
                            'elapsed_seconds': max(0, round((last or time.time()) - first)),
                            'milestones': milestones}))
    # Current work first, then recent terminal work; return no native keys.
    result.sort(key=lambda item: item[:2])
    active = [record for terminal, _, record in result if not terminal]
    recent = [record for terminal, _, record in result if terminal][:20]
    return [dict(number=i, **record) for i, record in enumerate([*active, *recent], 1)]


def native_text(row):
    """Only native typed input or the successful transcript of this row."""
    parts = json.loads(row['parts'])
    if len(parts) == 1 and parts[0].get('kind') == 'text' and not parts[0].get('path'):
        return str(parts[0].get('text') or '')
    entries = json.loads(row['source_context'] or '{}').get('prepared_audio', [])
    if len(entries) == 1 and len(parts) == 2 and parts[0].get('kind') == 'audio':
        from .voice import PREFIX
        entry, item = entries[0], parts[1]
        text = str(item.get('text') or '')
        if (entry.get('ordinal') == 0 and entry.get('part_index') == 1 and entry.get('status') == 'ok'
                and item.get('source') == 'audio:' + row['item_id'] + ':0'
                and item.get('kind') == 'text' and text.startswith(PREFIX)):
            return text[len(PREFIX):]
    return ''


def spoken(text):
    return ''.join(unicodedata.normalize('NFKC', text).casefold().split()).rstrip('。.!！')


def confirmation(row, data, bot_user=None):
    text = native_text(row).strip()
    if bot_user:
        text = re.sub(r'^@' + re.escape(str(bot_user)) + r'\s+', '', text)
    value = spoken(text)
    code = data.get('code')
    if code is None:
        return value == spoken(data['phrase'])
    digits = str.maketrans('零〇一幺二两三四五六七八九', '0011223456789')
    prefix = spoken(data['phrase'])[:-len(code)]
    return value == spoken(data['short']) or value.translate(digits) in (code, prefix + code)


def bound_route(session, route):
    from .bindings import qq_session_key
    if not route or route.get('enabled') is False or route.get('archive_only'):
        return False
    base = qq_session_key(session.target.channel, route, session.target.thread)
    if route.get('session_mode') == 'per_request' and not session.target.thread:
        return session.config.get('ephemeral') and session.session_id.startswith(base + ':req:')
    return session.session_id == base


def user_cli(plan, preview):
    argv = ['azimuthctl', 'qq', plan.action, plan.group_id, '--access', preview['access'], '--mode', preview['mode']]
    if preview['access'] == 'public' and plan.action == 'add-group':
        argv.extend(('--preset', 'az_like'))
    elif (plan.action == 'add-group' or plan.workspace_slug) and plan.access != 'public':
        argv.extend(('--workspace', preview['workspace']))
    if plan.model:
        argv.extend(('--model', plan.model))
    if plan.action == 'add-group' and preview['name'] != plan.group_id:
        argv.extend(('--name', preview['name']))
    return shlex.join(argv)


def mount(app, store, table, lease, permitted, activity=None):
    policy = getattr(app.state, 'live_policy', None)
    if policy is not None:
        app.state.qq_action_authorizer = QQActionAuthorizer(policy)
    def scope(context, *, management=False):
        session = store.session(context['session_id'])
        cfg = session.config
        if (session.target.platform != 'qq' or cfg.get('hidden_c2c')
                or cfg.get('execution_base_session') or cfg.get('public') or cfg.get('observation')
                or (not management and (session.target.thread or cfg.get('ephemeral')
                                        or cfg.get('qq_thread_mode') != 'coordinator'))):
            raise HTTPException(403, detail=DENIED)
        if table:
            # Route reload can fail and deliberately keep old bindings for work
            # continuity. Never authorize a config API against that stale file.
            table.reload()
            if table.last_error or not table.path.is_file():
                raise HTTPException(403, detail=DENIED)
            current = table.qq_group(session.target.channel)
            if (not bound_route(session, current) or current['access'] == 'public'
                    or (not management and current.get('qq_thread_mode') != 'coordinator')):
                raise HTTPException(403, detail=DENIED)
            access = current['access']
            if bool(cfg.get('semi_public')) != (access == 'semi_public'):
                raise HTTPException(403, detail=DENIED)
            return session, access, current
        return session, ('semi_public' if cfg.get('semi_public') else 'private'), None

    async def manager(token, *, managed=False):
        context = lease(token)
        session, access, route = scope(context, management=True)
        if not table or not route or access != 'private':
            raise HTTPException(403, detail=DENIED)
        principal = native_actor(store, session, context['task_id'])
        from .bindings import _sync_update_owners
        from .configuration import parse_route
        try:
            config = parse_route(route, table.root)
        except (OSError, ValueError, TypeError):
            raise HTTPException(403, detail=DENIED) from None
        pref = config.preference_learning
        policy = {'qq_owner_user_id': pref.qq_owner_user_id if pref and pref.enabled else None}
        _sync_update_owners(policy, route, table.root)
        if not principal or not owner(policy, principal[0], platform='qq'):
            raise HTTPException(403, detail=DENIED)
        await permitted(context, session.target, 'qq_group_management')
        if managed:
            authorizer = getattr(app.state, 'qq_action_authorizer', None)
            if not authorizer:
                raise PermissionError('task_policy_unavailable')
            with authorizer.hold(lease=context, group=session.target.channel,
                                 actor=principal[0], capability='qq_group_management'):
                pass
        from .bindings import qq_session_key
        return context, session, *principal, qq_session_key(session.target.channel, route, session.target.thread)

    async def discovered():
        import asyncio
        import httpx
        from .adapter import discover_routes
        try:
            return await asyncio.to_thread(discover_routes, table.root)
        except (httpx.HTTPError, OSError, ValueError, TypeError):
            raise HTTPException(503, detail={'code': 'qq_gateway_discovery_unavailable'}) from None

    @app.get('/cortex/v1/subthreads')
    async def subthreads(x_cortex_task: str | None = Header(None)):
        context = lease(x_cortex_task)
        session, access, _ = scope(context)
        await permitted(context, session.target, 'subthreads')
        return {'tasks': summaries(store, session, access, activity)}

    @app.get('/cortex/v1/qq/groups')
    async def groups(x_cortex_task: str | None = Header(None)):
        return await list_groups(x_cortex_task)

    async def list_groups(token, *, managed=False):
        await manager(token, managed=managed)
        rows = await discovered()
        await manager(token, managed=managed)
        bound = table.qq_groups(enabled_only=False)
        return {'groups': [{'group_id': gid, 'name': str(row.get('group_name') or gid),
                            'configured': gid in bound}
                           for gid, row in sorted(rows.items()) if isinstance(row, dict)]}

    def build(raw, plan, name=None):
        return candidate(raw, table.root, plan.group_id, action=plan.action, access=plan.access, mode=plan.mode,
                         slug=plan.workspace_slug, model=plan.model, name=name, confined=True)

    async def validated(request, schema):
        try:
            return schema.model_validate(await request.json())
        except (ValueError, ValidationError):
            raise HTTPException(422, detail={'code': 'invalid_qq_route_request'}) from None

    @app.post('/cortex/v1/qq/groups/preview')
    async def preview(request: Request, x_cortex_task: str | None = Header(None)):
        await manager(x_cortex_task)
        return await preview_group(x_cortex_task, await validated(request, Preview))

    async def preview_group(x_cortex_task, plan, *, managed=False):
        ctx, session, actor, row, draft_scope = await manager(x_cortex_task, managed=managed)
        if (not (plan.group_name or plan.group_id)
                or (plan.group_name and (plan.group_id or plan.action != 'add-group'))):
            raise HTTPException(422, detail={'code': 'invalid_qq_group_selector'})
        name = None
        if plan.action == 'add-group':
            rows = await discovered()
            ctx, session, actor, row, draft_scope = await manager(x_cortex_task, managed=managed)
            if plan.group_name:
                name_key = spoken(plan.group_name)
                if not name_key or name_key not in spoken(native_text(row)):
                    raise HTTPException(409, detail={'code': 'qq_group_name_not_in_current_message'})
                matches = [gid for gid, item in rows.items() if isinstance(item, dict)
                           and spoken(str(item.get('group_name') or '')) == name_key]
                if len(matches) > 1:
                    raise HTTPException(409, detail={'code': 'qq_group_name_ambiguous',
                                                     'group_ids': sorted(matches)})
                if matches:
                    plan = plan.model_copy(update={'group_id': matches[0]})
            if not isinstance(rows.get(plan.group_id), dict):
                raise HTTPException(404, detail={'code': 'qq_group_not_visible'})
            name = str(rows[plan.group_id].get('group_name') or plan.group_id)
        try:
            raw = json.loads(Path(table.path).read_text(encoding='utf-8'))
            doc, result, previous = build(raw, plan, name)
        except (ValueError, TypeError, KeyError) as exc:
            if str(exc) == 'existing_group_access_requires_migration':
                raise HTTPException(409, detail={'code': str(exc)}) from None
            raise HTTPException(422, detail={'code': 'qq_route_preview_invalid'}) from None
        except OSError:
            raise HTTPException(503, detail={'code': 'qq_routes_unavailable'}) from None
        nonce = secrets.token_hex(12)
        code = f'{secrets.randbelow(10000):04d}'
        verb = '添加' if plan.action == 'add-group' else '修改'
        short = f'确认{verb}{result["name"]}'
        phrase = f'确认{verb} {code}'
        summary = f'将{verb}「{result["name"]}」（{plan.group_id}），' + (
            '作为公开群。' if result['access'] == 'public' else '作为私域群。')
        stamp = time.time()
        data = dict(plan=plan.model_dump(), result=result, previous=previous, name=name, phrase=phrase, code=code, short=short,
                    draft_scope=draft_scope,
                    declaration=doc['platforms']['qq']['groups'][plan.group_id])
        with ExitStack() as policy_guard, store.tx():
            if managed:
                live = lease(x_cortex_task)
                current = native_actor(store, session, live['task_id'])
                if not current or current[0] != actor or current[1]['item_id'] != row['item_id']:
                    raise PermissionError('task_capability_denied')
                policy_guard.enter_context(app.state.qq_action_authorizer.hold(
                    lease=live, group=session.target.channel, actor=actor, capability='qq_group_management'))
            store.db.execute("""DELETE FROM qq_route_previews WHERE actor=?
                AND coalesce(json_extract(data,'$.draft_scope'), session_id)=?""", (actor, draft_scope))
            store.db.execute("""INSERT INTO qq_route_previews(session_id,actor,preview_id,turn_id,created,data)
                VALUES(?,?,?,?,?,?)""",
                (session.session_id, actor, nonce, ctx['task_id'], stamp, json.dumps(data)))
        return {**result, 'preview_id': nonce, 'confirmation_phrase': phrase,
                'confirmation_code': code, 'confirmation_short': short,
                'summary': summary, 'approval_required': True}

    @app.post('/cortex/v1/qq/groups/apply')
    async def apply(request: Request, x_cortex_task: str | None = Header(None)):
        await manager(x_cortex_task)
        return await apply_group(x_cortex_task, await validated(request, Apply))

    async def apply_group(x_cortex_task, body, *, managed=False):
        ctx, session, actor, row, draft_scope = await manager(x_cortex_task, managed=managed)
        draft = store.db.execute("""SELECT * FROM qq_route_previews
            WHERE actor=? AND preview_id=? AND coalesce(json_extract(data,'$.draft_scope'), session_id)=?""",
            (actor, body.preview_id, draft_scope)).fetchone()
        if not draft or draft['turn_id'] == ctx['task_id'] or row['created'] <= draft['created']:
            raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
        data = json.loads(draft['data'])
        if not confirmation(row, data, session.config.get('bot_qq_id')):
            raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
        plan = Preview.model_validate(data['plan'])
        def update(raw, held):
            # File lock first (same order as other route editors), then keep
            # Inbox/lease authority stable through the atomic file replace.
            held.enter_context(store.tx())
            live = lease(x_cortex_task)
            latest = native_actor(store, session, live['task_id'])
            overtaken = store.db.execute("""SELECT 1 FROM inbox
                WHERE session_id=? AND kind='user' AND (created,rowid)>(?,?)
                AND state IN ('preparing','queued','staged','processing') LIMIT 1""",
                (session.session_id, row['created'], row['ordinal'])).fetchone()
            unchanged = store.db.execute("""SELECT 1 FROM qq_route_previews
                WHERE session_id=? AND actor=? AND preview_id=?""",
                (draft['session_id'], actor, body.preview_id)).fetchone()
            if (not unchanged or live['session_id'] != session.session_id or live['task_id'] != ctx['task_id']
                    or not latest or latest[0] != actor or latest[1]['item_id'] != row['item_id']
                    or overtaken or not confirmation(latest[1], data, session.config.get('bot_qq_id'))):
                raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
            # Re-evaluate the source route under the writer lock; don't accept
            # an outstanding lease if the sender's route has since changed scope.
            from cortex.routes import validate_routes_payload
            current = validate_routes_payload(raw, root=table.root)['qq']['groups'].get(session.target.channel)
            if not bound_route(session, current) or current.get('access') != 'private':
                raise PermissionError
            from .bindings import _sync_update_owners
            from .configuration import parse_route
            pref = parse_route(current, table.root).preference_learning
            security = {'qq_owner_user_id': pref.qq_owner_user_id if pref and pref.enabled else None}
            _sync_update_owners(security, current, table.root)
            if not owner(security, actor, platform='qq'):
                raise PermissionError
            doc, result, previous = build(raw, plan, data['name'])
            if (previous != data['previous'] or result != data['result']
                    or doc['platforms']['qq']['groups'][plan.group_id] != data['declaration']):
                raise ValueError('stale preview')
            authorizer: ActionAuthorizer | None = getattr(app.state, 'qq_action_authorizer', None)
            if managed and authorizer is None:
                raise PermissionError
            if authorizer is not None and (managed or 'origin_lease' in live['context']
                                           or not isinstance(authorizer, QQActionAuthorizer)):
                held.enter_context(authorizer.hold(lease=live, group=session.target.channel,
                                                   actor=actor, capability='qq_group_management'))
            return doc
        try:
            with ExitStack() as held:
                edit_routes(table.path, table.root, lambda raw: update(raw, held))
        except (ValueError, TypeError, KeyError):
            raise HTTPException(409, detail={'code': 'qq_preview_changed'}) from None
        except OSError as exc:
            from cortex.config_guard import ConfigGuardError
            if type(exc) is PermissionError and exc.errno is None:
                raise HTTPException(403, detail=DENIED) from None
            if isinstance(exc, ConfigGuardError) or exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS):
                raise HTTPException(503, detail={'code': 'qq_routes_read_only',
                                                'cli': user_cli(plan, data['result'])}) from None
            raise HTTPException(503, detail={'code': 'qq_routes_unavailable'}) from None
        store.db.execute('DELETE FROM qq_route_previews WHERE session_id=? AND actor=? AND preview_id=?',
                         (draft['session_id'], actor, body.preview_id))
        table.reload(force=True)
        current = table.qq_group(plan.group_id)
        if table.last_error or not current:
            return {'applied': True, 'self_check': 'route_readback_failed', **data['result']}
        from .group_routes import check_runtime
        return {'applied': True, 'self_check': await check_runtime(table.root, current), **data['result']}

    async def managed_list(token, payload):
        if payload:
            raise ValueError('invalid payload')
        return await list_groups(token, managed=True)

    async def managed_preview(token, payload):
        return await preview_group(token, Preview.model_validate(payload), managed=True)

    async def managed_apply(token, payload):
        return await apply_group(token, Apply.model_validate(payload), managed=True)

    controls = dict(getattr(app.state, 'surface_managed_controls', {}))
    controls['qq'] = {
        'qq.groups.list': managed_list,
        'qq.groups.preview': managed_preview,
        'qq.groups.apply': managed_apply,
    }
    app.state.surface_managed_controls = controls

    async def managed_catalog(token):
        try:
            await manager(token, managed=True)
        except (HTTPException, PermissionError):
            return []
        return [
            {'operation': name, 'description': description, 'input_schema': schema}
            for name, description, schema in (
                ('qq.groups.list', 'List groups visible to the QQ gateway.',
                 {'type': 'object', 'additionalProperties': False}),
                ('qq.groups.preview', 'Preview a binding change and show the confirmation to the owner.',
                 Preview.model_json_schema()),
                ('qq.groups.apply', 'Apply after a subsequent native QQ owner confirmation.',
                 Apply.model_json_schema()),
            )
        ]
    catalogs = dict(getattr(app.state, 'surface_managed_catalogs', {}))
    catalogs['qq'] = managed_catalog
    app.state.surface_managed_catalogs = catalogs
