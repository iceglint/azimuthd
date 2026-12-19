"""Task lease controls for native QQ coordinators; never a general history API."""
from contextlib import ExitStack, nullcontext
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

from azimuthd.core.authority.task_authority import admit_native, grant_for
from azimuthd.core.edge.ports.contracts import Target
from azimuthd.core.exposure.discovery import route_disclosure
from azimuthd.core.policy.routes.routes import edit_routes, validate_routes_payload
from azimuthd.core.custody.inbox.surface_ledger import child_activity, private_child_ids, turn_origin_inputs
from azimuthd.surfaces.qq.product.task_grant import field


from azimuthd.surfaces.qq.product.group_routes import candidate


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
    rows = turn_origin_inputs(store, session.session_id, task)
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


def summaries(store, parent, access, activity=None, *, public_workers=()):
    """Only typed lifecycle facts; no raw child labels, output, errors, paths or IDs."""
    result = []
    def candidates():
        if access == 'public':
            yield from public_workers
            return
        queue = [parent.session_id]
        seen = set(queue)
        while queue:
            parent_id = queue.pop()
            for sid in private_child_ids(store, parent_id, parent.target, access=access):
                if sid not in seen:
                    seen.add(sid)
                    queue.append(sid)
                    yield sid
    for sid in candidates():
        child = child_activity(store, sid)
        pending, turns, armed = child.since_pending, child.latest_turn, child.wakeups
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
        from azimuthd.surfaces.qq.product.voice import PREFIX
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


def is_private_mode_switch(raw, root, plan, previous, declaration, result):
    """Only the existing persistent private route's mode may change."""
    if (plan.action != 'set-mode' or result['access'] != 'private'
            or not previous or plan.workspace_slug or plan.model
            or result['mode'] not in ('routed', 'direct')):
        return False
    expected = {**previous, 'session_mode': 'persistent', 'qq_thread_mode': result['mode']}
    old = validate_routes_payload(raw, root=root)['qq']['groups'][plan.group_id]
    return (old['access'] == 'private' and old['session_mode'] == 'persistent'
            and {old['qq_thread_mode'], result['mode']} == {'routed', 'direct'} and declaration == expected)


def approval_matches(draft, data, context, row, bot):
    if data.get('same_turn_item'):
        return draft['turn_id'] == context['task_id'] and data['same_turn_item'] == row['item_id']
    return (draft['turn_id'] != context['task_id'] and row['created'] > draft['created']
            and confirmation(row, data, bot))


def bound_route(session, route):
    from azimuthd.surfaces.qq.product.bindings import qq_session_key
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
    def scope(context, *, management=False):
        session = store.session(context['session_id'])
        cfg = session.config
        if (session.target.platform != 'qq' or cfg.get('execution_base_session') or cfg.get('observation')
                or (not management and (cfg.get('hidden_c2c') or session.target.thread or cfg.get('ephemeral')
                                        or cfg.get('qq_thread_mode') != 'coordinator'))):
            raise HTTPException(403, detail=DENIED)
        try:
            grant = grant_for(store, session, context=context)
        except PermissionError:
            raise HTTPException(403, detail=DENIED) from None
        if table:
            # A failed route reload retains continuity but cannot authorize config writes.
            table.reload()
            if table.last_error or not table.path.is_file():
                raise HTTPException(403, detail=DENIED)
            current = table.qq_group(session.target.channel)
            if (not bound_route(session, current) or current['access'] != grant.audience
                    or (not management and current.get('qq_thread_mode') != 'coordinator')):
                raise HTTPException(403, detail=DENIED)
            return session, grant, current
        return session, grant, None

    def native_manager(grant, principal):
        # Approval/preview text must come from the current native speaker.
        # This proves provenance, not authority; the grant supplies the latter.
        return (principal is not None and grant.allows('qq.groups')
                and grant.prompt_profile.actor == 'qq:' + principal[0])

    def current_manager(session, grant, principal):
        if not native_manager(grant, principal):
            return None
        current = admit_native(store, session, principal[0], routes=table,
                               source_ref=principal[1]['source_key'])
        bounded = grant.intersect(current)
        return bounded if native_manager(bounded, principal) else None

    def target_in_scope(grant, gid, *, new_group=False):
        if grant.allows('qq.groups', field(gid)) and grant.manages(field(gid)):
            return True
        return (new_group and grant.allows('qq.groups.create')
                and gid not in table.qq_groups(enabled_only=False))

    def check_live_policy(context, session, grant, *, commit=False):
        if not grant.managed_origin:
            return nullcontext()
        from azimuthd.core.authority.grants.managed_identity import make_lease
        policy = getattr(app.state, 'live_policy', None)
        if policy is None:
            raise PermissionError('task_policy_unavailable')
        origin = make_lease(store, session, context['task_id'])
        if commit:
            return policy.commit(origin, 'qq.groups', target=session.target)
        policy.require(origin, 'qq.groups', target=session.target, readonly=True)
        return nullcontext()

    async def manager(token, *, managed=False):
        context = lease(token)
        session, grant, route = scope(context, management=True)
        principal = native_actor(store, session, context['task_id'])
        grant = current_manager(session, grant, principal) if table and route else None
        if grant is None:
            raise HTTPException(403, detail=DENIED)
        try:
            check_live_policy(context, session, grant)
        except PermissionError:
            raise HTTPException(403, detail=DENIED) from None
        from azimuthd.surfaces.qq.product.bindings import qq_session_key
        return context, session, grant, *principal, qq_session_key(session.target.channel, route, session.target.thread)

    async def discovered():
        import asyncio
        import httpx
        from azimuthd.surfaces.qq.product.adapter import discover_routes
        try:
            return await asyncio.to_thread(discover_routes, table.root)
        except (httpx.HTTPError, OSError, ValueError, TypeError):
            raise HTTPException(503, detail={'code': 'qq_gateway_discovery_unavailable'}) from None

    @app.get('/v1/subthreads')
    @route_disclosure(unbound=(('subthreads',),))
    async def subthreads(x_azimuth_task: str | None = Header(None, alias='X-Azimuth-Task')):
        context = lease(x_azimuth_task)
        session, grant, _ = scope(context)
        if not grant.allows('subthreads'):
            raise HTTPException(403, detail=DENIED)
        return {'tasks': summaries(store, session, grant.audience, activity)}

    @app.get('/v1/qq/groups')
    @route_disclosure(unbound=(('qq.groups',),))
    async def groups(x_azimuth_task: str | None = Header(None, alias='X-Azimuth-Task')):
        return await list_groups(x_azimuth_task)

    async def list_groups(token, *, managed=False):
        await manager(token, managed=managed)
        rows = await discovered()
        context, session, grant, *_ = await manager(token, managed=managed)
        bound = table.qq_groups(enabled_only=False)
        def in_scope(gid):
            if not target_in_scope(grant, gid, new_group=True):
                return False
            # No private group catalog in shared text/tool projections. An
            # explicit, authorized preview remains available by its selector.
            route = bound.get(gid)
            return (grant.audience == 'private' or gid == session.target.channel
                    or (route is not None and route.get('access') != 'private' and not route.get('hidden_c2c')))
        return {'groups': [{'group_id': gid, 'name': str(row.get('group_name') or gid),
                            'configured': gid in bound}
                           for gid, row in sorted(rows.items()) if isinstance(row, dict) and in_scope(gid)]}

    def build(raw, plan, name=None):
        return candidate(raw, table.root, plan.group_id, action=plan.action, access=plan.access, mode=plan.mode,
                         slug=plan.workspace_slug, model=plan.model, name=name, confined=True)

    async def validated(request, schema):
        try:
            return schema.model_validate(await request.json())
        except (ValueError, ValidationError):
            raise HTTPException(422, detail={'code': 'invalid_qq_route_request'}) from None

    @app.post('/v1/qq/groups/preview')
    @route_disclosure(unbound=(('qq.groups',),))
    async def preview(request: Request, x_azimuth_task: str | None = Header(None, alias='X-Azimuth-Task')):
        await manager(x_azimuth_task)
        return await preview_group(x_azimuth_task, await validated(request, Preview))

    async def preview_group(x_azimuth_task, plan, *, managed=False):
        ctx, session, grant, actor, row, draft_scope = await manager(x_azimuth_task, managed=managed)
        if bool(plan.group_name) == bool(plan.group_id):
            raise HTTPException(422, detail={'code': 'invalid_qq_group_selector'})
        if plan.group_id and not target_in_scope(grant, plan.group_id, new_group=plan.action == 'add-group'):
            raise HTTPException(403, detail=DENIED)
        name = None
        if plan.action == 'add-group' or plan.group_name:
            rows = await discovered()
            ctx, session, grant, actor, row, draft_scope = await manager(x_azimuth_task, managed=managed)
            in_scope = lambda gid: target_in_scope(grant, gid, new_group=plan.action == 'add-group')
            if plan.group_name:
                name_key = spoken(plan.group_name)
                if not name_key or name_key not in spoken(native_text(row)):
                    raise HTTPException(409, detail={'code': 'qq_group_name_not_in_current_message'})
                matches = [gid for gid, item in rows.items() if isinstance(item, dict) and in_scope(gid)
                           and spoken(str(item.get('group_name') or '')) == name_key]
                if len(matches) > 1:
                    raise HTTPException(409, detail={'code': 'qq_group_name_ambiguous',
                                                     'group_ids': sorted(matches)})
                if matches:
                    plan = plan.model_copy(update={'group_id': matches[0]})
            if not plan.group_id or not in_scope(plan.group_id) or not isinstance(rows.get(plan.group_id), dict):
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
        verb = '添加' if plan.action == 'add-group' else '修改'
        declaration = doc['platforms']['qq']['groups'][plan.group_id]
        same_turn = is_private_mode_switch(raw, table.root, plan, previous, declaration, result)
        approval = {}
        if not same_turn:
            code = f'{secrets.randbelow(10000):04d}'
            approval = {'phrase': f'确认{verb} {code}', 'code': code, 'short': f'确认{verb}{result["name"]}'}
        summary = f'将{verb}「{result["name"]}」（{plan.group_id}），' + (
            '作为公开群。' if result['access'] == 'public' else '作为私域群。')
        stamp = time.time()
        data = dict(plan=plan.model_dump(), result=result, previous=previous, name=name,
                    draft_scope=draft_scope, declaration=declaration,
                    same_turn_item=row['item_id'] if same_turn else None, **approval)
        with ExitStack() as held, store.tx():
            live = lease(x_azimuth_task)
            current = native_actor(store, session, live['task_id'])
            _, fresh, _ = scope(live, management=True)
            fresh = current_manager(session, fresh, current)
            if (live['session_id'] != session.session_id or live['task_id'] != ctx['task_id']
                    or fresh is None
                    or not target_in_scope(fresh, plan.group_id, new_group=plan.action == 'add-group')
                    or current[0] != actor or current[1]['item_id'] != row['item_id']):
                raise HTTPException(403, detail=DENIED)
            try:
                held.enter_context(check_live_policy(live, session, fresh, commit=True))
            except PermissionError:
                raise HTTPException(403, detail=DENIED) from None
            store.db.execute("""DELETE FROM qq_route_previews WHERE actor=?
                AND coalesce(json_extract(data,'$.draft_scope'), session_id)=?""", (actor, draft_scope))
            store.db.execute("""INSERT INTO qq_route_previews(session_id,actor,preview_id,turn_id,created,data)
                VALUES(?,?,?,?,?,?)""",
                (session.session_id, actor, nonce, ctx['task_id'], stamp, json.dumps(data)))
        return {**result, 'preview_id': nonce,
                'summary': summary, 'approval_required': not same_turn,
                **{f'confirmation_{key}': value for key, value in approval.items()}}

    @app.post('/v1/qq/groups/apply')
    @route_disclosure(unbound=(('qq.groups',),))
    async def apply(request: Request, x_azimuth_task: str | None = Header(None, alias='X-Azimuth-Task')):
        await manager(x_azimuth_task)
        return await apply_group(x_azimuth_task, await validated(request, Apply))

    async def apply_group(x_azimuth_task, body, *, managed=False):
        ctx, session, grant, actor, row, draft_scope = await manager(x_azimuth_task, managed=managed)
        draft = store.db.execute("""SELECT * FROM qq_route_previews
            WHERE actor=? AND preview_id=? AND coalesce(json_extract(data,'$.draft_scope'), session_id)=?""",
            (actor, body.preview_id, draft_scope)).fetchone()
        if not draft:
            raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
        data = json.loads(draft['data'])
        if not approval_matches(draft, data, ctx, row, session.config.get('bot_qq_id')):
            raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
        plan = Preview.model_validate(data['plan'])
        def update(raw, held):
            # File lock first (same order as other route editors), then keep
            # Inbox/lease authority stable through the atomic file replace.
            held.enter_context(store.tx())
            live = lease(x_azimuth_task)
            latest = native_actor(store, session, live['task_id'])
            from azimuthd.core.custody.inbox.surface_control import has_newer_pending_user_input
            overtaken = has_newer_pending_user_input(store, session.session_id, row['created'], row['ordinal'])
            unchanged = store.db.execute("""SELECT 1 FROM qq_route_previews
                WHERE session_id=? AND actor=? AND preview_id=?""",
                (draft['session_id'], actor, body.preview_id)).fetchone()
            if (not unchanged or live['session_id'] != session.session_id or live['task_id'] != ctx['task_id']
                    or not latest or latest[0] != actor or latest[1]['item_id'] != row['item_id']
                    or overtaken or not approval_matches(draft, data, live, latest[1],
                                                          session.config.get('bot_qq_id'))):
                raise HTTPException(409, detail={'code': 'qq_owner_confirmation_required'})
            # Re-evaluate the source route under the writer lock; don't accept
            # an outstanding lease if the sender's route has since changed scope.
            current = validate_routes_payload(raw, root=table.root)['qq']['groups'].get(session.target.channel)
            _, fresh, _ = scope(live, management=True)
            fresh = current_manager(session, fresh, latest)
            if (fresh is None or not bound_route(session, current) or current.get('access') != fresh.audience
                    or not target_in_scope(fresh, plan.group_id, new_group=plan.action == 'add-group')):
                raise PermissionError
            doc, result, previous = build(raw, plan, data['name'])
            if (previous != data['previous'] or result != data['result']
                    or doc['platforms']['qq']['groups'][plan.group_id] != data['declaration']
                    or bool(data.get('same_turn_item')) and not is_private_mode_switch(
                        raw, table.root, plan, previous, data['declaration'], result)):
                raise ValueError('stale preview')
            held.enter_context(check_live_policy(live, session, fresh, commit=True))
            return doc
        try:
            with ExitStack() as held:
                edit_routes(table.path, table.root, lambda raw: update(raw, held))
                store.db.execute('DELETE FROM qq_route_previews WHERE session_id=? AND actor=? AND preview_id=?',
                                 (draft['session_id'], actor, body.preview_id))
        except (ValueError, TypeError, KeyError):
            raise HTTPException(409, detail={'code': 'qq_preview_changed'}) from None
        except OSError as exc:
            from azimuthd.tools.process.config_guard import ConfigGuardError
            if type(exc) is PermissionError and exc.errno is None:
                raise HTTPException(403, detail=DENIED) from None
            if isinstance(exc, ConfigGuardError) or exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS):
                raise HTTPException(503, detail={'code': 'qq_routes_read_only',
                                                'cli': user_cli(plan, data['result'])}) from None
            raise HTTPException(503, detail={'code': 'qq_routes_unavailable'}) from None
        table.reload(force=True)
        current = table.qq_group(plan.group_id)
        if table.last_error or not current:
            return {'applied': True, 'self_check': 'route_readback_failed', **data['result']}
        from azimuthd.surfaces.qq.product.group_routes import check_runtime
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
        'qq.groups.list': ('qq.groups', managed_list),
        'qq.groups.preview': ('qq.groups', managed_preview),
        'qq.groups.apply': ('qq.groups', managed_apply),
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
                ('qq.groups.preview', 'Preview an explicit group change. A private routed/direct-only switch needs no second confirmation.',
                 Preview.model_json_schema()),
                ('qq.groups.apply', 'Apply in the same native turn if approval_required is false; otherwise wait for the required owner confirmation.',
                 Apply.model_json_schema()),
            )
        ]
    catalogs = dict(getattr(app.state, 'surface_managed_catalogs', {}))
    catalogs['qq'] = managed_catalog
    app.state.surface_managed_catalogs = catalogs
