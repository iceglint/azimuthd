"""QQ grammar and result rendering over typed Core ingress controls."""
from __future__ import annotations

import inspect
import json
import re
import time

from cortex.contracts import (
    CalibrationCommand,
    HelpCommand,
    Target,
    ControlNotice,
    UpdateCommand,
    IngressContext,
    InterruptTurn,
    ModelCommand,
    Part,
    QueueBarrier,
)
from cortex.ingress.commands import interrupt_worker
from cortex.model_selection import gemini_api_hint, route_backend_label
from cortex.store import dumps
from cortex_qq.bindings import DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS, refresh_private_session
from cortex_qq.protocol.identities import signed_message_id
from cortex_qq.router import extract_reply_to, lookup_session_by_message_id, resolve_quoted_session

COMMAND = re.compile(r'^/(model|reset|interrupt|stop|queue)(?:\s+(.*))?$', re.S)
SELF_SERVICE = re.compile(r'^(?:[!！](?:h|help|calibrate)|/(?:help|calibrate))(?:\s|$)', re.I)
MODEL_ALIAS = re.compile(r'^[!！](m|model|stop|interrupt)(?:\s+(.*))?$', re.I | re.S)
_LEADING_CQ_PREFIX = re.compile(r'^(?:\[CQ:(?:reply|at),[^\]]*\]\s*)+')


def _extract_command_text(event: dict) -> str:
    raw = event.get('text', event.get('content', ''))
    if isinstance(raw, list):
        raw = ''.join(
            str((p.get('data') or p).get('text') or '')
            for p in raw
            if isinstance(p, dict) and p.get('type') == 'text'
        )
    cleaned = _LEADING_CQ_PREFIX.sub('', str(raw or '').strip())
    return cleaned.strip()


def _parse_event_metadata(event: dict) -> dict:
    metadata = event.get('metadata') or {}
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata) if metadata.strip() else {}
        except ValueError:
            metadata = {}
    if not isinstance(metadata, dict):
        metadata = {}
    raw_content = event.get('text', event.get('content', ''))
    wire_parts = raw_content if isinstance(raw_content, list) else event.get('parts') or []
    if not metadata.get('parts') and wire_parts:
        metadata = {**metadata, 'parts': wire_parts}
    return metadata


def _attach_control_reply_to(store, session_id: str, item_id: str, cmd_mid: str | None) -> None:
    mid = signed_message_id(cmd_mid)
    if not mid:
        return
    req_key = 'control:' + str(item_id)
    with store.tx():
        row = store.db.execute(
            "SELECT delivery_id, request FROM deliveries WHERE source_session=? AND request_key=? AND state='pending' AND attempts=0",
            (session_id, req_key),
        ).fetchone()
        if row is None:
            return
        try:
            req = json.loads(row['request'] or '{}')
        except ValueError:
            req = {}
        if not isinstance(req, dict):
            req = {}
        if req.get('reply_to_message_id') == mid:
            return
        req['reply_to_message_id'] = mid
        store.db.execute(
            'UPDATE deliveries SET request=? WHERE delivery_id=?',
            (dumps(req), row['delivery_id']),
        )


async def receive(ingress, event, *, catalog=None, interrupt=None, force_stop=None):
    from cortex.update.im_commands import parse as update_parse, host_config
    raw = event.get('text', event.get('content', ''))
    if isinstance(raw, list):
        raw = ''.join(str((part.get('data') or {}).get('text') or '') for part in raw
                      if isinstance(part, dict) and part.get('type') == 'text')
    update = update_parse(str(raw or ''))
    text = _extract_command_text(event)
    handled = await _self_service(ingress, event, text, catalog)
    if handled is not None:
        return handled
    alias = MODEL_ALIAS.fullmatch(text)
    if alias:
        alias_cmd = alias.group(1).lower()
        alias_arg = (alias.group(2) or '').strip()
        if alias_cmd in ('stop', 'interrupt'):
            if alias_arg:
                return None
            matched = COMMAND.fullmatch('/' + alias_cmd)
        else:
            matched = COMMAND.fullmatch('/model' + (' ' + alias_arg if alias_arg else ''))
    else:
        matched = COMMAND.fullmatch(text)
    public_calibrate = bool(re.fullmatch(r'[!！/]calibrate(?:\s+.*)?', text, re.I)
                            and ingress.config.bindings[str(ingress.route['group_id'])].is_public)
    if not matched and update is None and not public_calibrate:
        return None

    operation, argument = (('update', update) if update is not None else ('calibrate', '')
                           if public_calibrate else (matched.group(1), (matched.group(2) or '').strip()))
    gid = str(ingress.route['group_id'])
    binding = ingress.config.bindings[gid]
    sender = str(event.get('sender_id') or '')
    raw_mid = str(event.get('message_id') or event.get('id') or '')
    source = 'qq:' + binding.group_id + ':' + raw_mid
    metadata = _parse_event_metadata(event)
    reply_to_mid = extract_reply_to(event, metadata)

    base_session = ingress.session(source)
    target_session = base_session
    sync_channel_default = False
    extra_interrupt_turns: list[tuple[str, str]] = []

    authorized_owners = binding.authorized_senders or ingress.config.authorized_senders
    is_owner = sender in (authorized_owners or ())
    if binding.is_public:
        from cortex.update.im_commands import owner
        is_owner = owner(base_session.config, sender, platform='qq')
    is_model_list = operation == 'model' and argument.lower() == 'list'
    is_model_status = operation == 'model' and argument == ''
    is_model_mutation = (operation == 'model' and not is_model_status and not is_model_list) or operation == 'reset'

    if operation == 'calibrate':
        request = ControlNotice(target=base_session.target, session_id=base_session.session_id,
                                text='本公开群未开放校准。')
    elif operation == 'update':
        settings = (ingress.root or {}).get('_config_path')
        request = UpdateCommand(target=base_session.target, session_id=base_session.session_id,
                                argument=argument, config_path=host_config(ingress.store, settings))
    elif is_model_list and not binding.model_list_enabled:
        request = ControlNotice(
            target=target_session.target,
            session_id=target_session.session_id,
            text='本群未开放模型列表查询。',
        )
    elif binding.is_public:
        common = {'target': target_session.target, 'session_id': target_session.session_id}
        if is_model_status:
            request = ModelCommand(**common, argument='')
        elif is_model_list:
            request = ModelCommand(**common, argument='list')
        elif is_model_mutation and binding.public_owner_model_switch:
            if not is_owner:
                request = ControlNotice(**common, text='仅管理员可修改当前群模型。')
            else:
                arg = 'reset' if (operation == 'reset' or argument.lower() == 'reset') else argument
                sync_channel_default = True
                request = ModelCommand(**common, scope='channel', argument=arg)
        else:
            request = ControlNotice(**common, text='公开群采用每请求独立会话；群级模型和执行控制请在私域管理。')
    elif binding.is_semi_public and not is_owner and not (is_model_status or is_model_list):
        request = ControlNotice(
            target=target_session.target,
            session_id=target_session.session_id,
            text='仅管理员可执行该控制命令。',
        )
    else:
        quoted_session = None
        if reply_to_mid:
            quoted_sid = lookup_session_by_message_id(ingress.store, gid, reply_to_mid)
            if quoted_sid is None and getattr(ingress.config, 'qqbot_base_url', None):
                max_hops = int(base_session.config.get('qq_reply_chain_max_hops') or DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS)
                quoted_sid = await resolve_quoted_session(
                    ingress.store,
                    gid,
                    reply_to_mid,
                    qqbot_base_url=ingress.config.qqbot_base_url,
                    max_hops=max_hops,
                )
            if quoted_sid and (quoted_sid in (f'qq:{gid}', base_session.session_id) or quoted_sid.startswith(f'qq:{gid}:s:')):
                quoted_session = refresh_private_session(
                    ingress.store,
                    quoted_sid,
                    ingress.route,
                    ingress.config,
                    ingress.root,
                )

        if operation in ('model', 'reset'):
            arg = 'reset' if operation == 'reset' else argument
            if quoted_session is not None and quoted_session.session_id != base_session.session_id:
                target_session = quoted_session
            else:
                target_session = base_session
                sync_channel_default = arg not in ('', 'list')
            request = ModelCommand(
                target=target_session.target,
                session_id=target_session.session_id,
                scope='channel' if sync_channel_default else 'session',
                argument=arg,
            )
        elif operation == 'stop':
            return await _receive_force_stop(ingress, event, source, raw_mid,
                                             quoted_session, base_session, force_stop)
        elif operation == 'interrupt':
            if quoted_session is not None:
                target_session = quoted_session
            else:
                active_rows = ingress.store.db.execute(
                    """
                    SELECT t.session_id, t.turn_id
                    FROM turns t
                    JOIN sessions s USING(session_id)
                    WHERE t.state IN ('running', 'presenting')
                      AND json_extract(s.data, '$.target.platform') = 'qq'
                      AND json_extract(s.data, '$.target.channel') = ?
                      AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
                    ORDER BY CASE WHEN t.state = 'running' THEN 0 ELSE 1 END, t.started DESC
                    """,
                    (gid,),
                ).fetchall()
                if active_rows:
                    target_session = refresh_private_session(
                        ingress.store,
                        active_rows[0]['session_id'],
                        ingress.route,
                        ingress.config,
                        ingress.root,
                    )
                    extra_interrupt_turns = [
                        (r['session_id'], r['turn_id'])
                        for r in active_rows[1:]
                        if r['session_id'] != target_session.session_id
                    ]
                else:
                    target_session = base_session
            request = InterruptTurn(
                target=target_session.target,
                session_id=target_session.session_id,
            )
        else:
            if quoted_session is not None:
                target_session = quoted_session
            else:
                busy_row = ingress.store.db.execute(
                    """
                    SELECT s.session_id
                    FROM sessions s
                    WHERE json_extract(s.data, '$.target.platform') = 'qq'
                      AND json_extract(s.data, '$.target.channel') = ?
                      AND coalesce(json_extract(s.data, '$.config.observation'), 0) = 0
                      AND (
                        EXISTS (
                          SELECT 1 FROM turns t
                          WHERE t.session_id = s.session_id AND t.state IN ('running', 'presenting')
                        )
                        OR EXISTS (
                          SELECT 1 FROM inbox i
                          WHERE i.session_id = s.session_id AND i.state IN ('preparing', 'queued', 'staged')
                        )
                      )
                    ORDER BY (
                      SELECT MAX(ts) FROM (
                        SELECT MAX(started) AS ts FROM turns WHERE session_id = s.session_id
                        UNION ALL
                        SELECT MAX(created) AS ts FROM inbox WHERE session_id = s.session_id
                      )
                    ) DESC
                    LIMIT 1
                    """,
                    (gid,),
                ).fetchone()
                if busy_row is not None:
                    target_session = refresh_private_session(
                        ingress.store,
                        busy_row['session_id'],
                        ingress.route,
                        ingress.config,
                        ingress.root,
                    )
                else:
                    target_session = base_session
            request = QueueBarrier(target=target_session.target, session_id=target_session.session_id)

    # Dependency injection is per call, never a mutable shared catalog override.
    from cortex.ingress import Ingress

    core = Ingress(ingress.store, catalog=catalog, interrupt=interrupt, force_stop=force_stop)
    src_ctx = {'source_message_id': raw_mid}
    if reply_to_mid:
        src_ctx['reply_to_message_id'] = reply_to_mid
    result = await core.submit(
        request,
        ordered=False if sync_channel_default else None,
        context=IngressContext(
            source_key=source,
            actor=str(event.get('sender_id') or ''),
            source_context=src_ctx,
            presenter='cortex_qq.commands:present',
        ),
    )
    if result.state == 'accepted':
        await core.drain(target_session.session_id)

    if extra_interrupt_turns and interrupt is not None:
        for extra_sid, extra_turn_id in extra_interrupt_turns:
            try:
                extra_sess = ingress.store.session(extra_sid)
                res = interrupt(extra_sess, extra_turn_id)
                if inspect.isawaitable(res):
                    await res
            except Exception:
                pass

    _attach_control_reply_to(ingress.store, result.session_id or target_session.session_id, result.item_id, raw_mid)
    return result.item_id


async def _receive_force_stop(ingress, event, source, raw_mid, quoted, base, force_stop):
    """Atomically admit the entire QQ stop fanout before any slow OS operation."""
    from cortex.ingress import Ingress
    core = Ingress(ingress.store, force_stop=force_stop)
    store = ingress.store
    with store.tx():
        original = store.db.execute('SELECT * FROM inbox WHERE source_key=?', (source,)).fetchone()
        if original:
            item_ids = json.loads(original['source_context'] or '{}').get('force_stop_batch', [original['item_id']])
        else:
            cutoff = time.time()
            if quoted:
                sessions = [quoted]
            else:
                rows = store.db.execute("""SELECT s.session_id FROM sessions s
                    WHERE json_extract(s.data,'$.target.platform')='qq'
                    AND json_extract(s.data,'$.target.channel')=?
                    AND coalesce(json_extract(s.data,'$.config.observation'),0)=0
                    AND (EXISTS(SELECT 1 FROM turns t WHERE t.session_id=s.session_id AND t.state IN ('running','presenting'))
                      OR EXISTS(SELECT 1 FROM inbox i WHERE i.session_id=s.session_id AND i.control IS NULL
                        AND i.state IN ('preparing','queued','staged'))
                      OR EXISTS(SELECT 1 FROM wakeups w WHERE w.session_id=s.session_id AND w.state='armed'))
                    ORDER BY s.session_id""", (str(ingress.route['group_id']),)).fetchall()
                sessions = [store.session(r['session_id']) for r in rows] or [base]
            item_ids = []
            for index, sess in enumerate(sessions):
                # No external await occurs here: this Core resolver uses Store
                # bindings only, and ordered admission does not execute a stop.
                accepted = await core.submit(InterruptTurn(target=sess.target, session_id=sess.session_id,
                    force=True, cutoff_ts=cutoff), ordered=True,
                    context=IngressContext(source_key=source if index == 0 else source + ':extra:' + sess.session_id,
                        actor=str(event.get('sender_id') or ''), presenter='cortex_qq.commands:present',
                        source_context={'source_message_id': raw_mid, 'suppress_control_reply': index > 0}))
                item_ids.append(accepted.item_id)
            primary = store.db.execute('SELECT source_context FROM inbox WHERE item_id=?', (item_ids[0],)).fetchone()
            store.db.execute('UPDATE inbox SET source_context=? WHERE item_id=?',
                (dumps({**json.loads(primary[0]), 'force_stop_batch': item_ids}), item_ids[0]))
    for item_id in item_ids:
        row = store.db.execute('SELECT * FROM inbox WHERE item_id=?', (item_id,)).fetchone()
        await core.execute_item(row)
    _attach_control_reply_to(store, store.db.execute('SELECT session_id FROM inbox WHERE item_id=?',
                            (item_ids[0],)).fetchone()[0], item_ids[0], raw_mid)
    return item_ids[0]


def present(store, session, result, context):
    from cortex.model_selection import opencode_selector

    def model_name(route):
        name = opencode_selector(route) if route.get('backend') == 'opencode' else str(route.get('model') or '原生默认模型')
        return name + (f"，推理强度 {route['effort']}" if route.get('effort') else '')

    data = result.data
    code = result.code
    is_public = bool(session.config.get('public'))
    model_list_enabled = session.config.get('model_list_enabled', True)
    if code == 'adapter_reply':
        text = data['text']
    elif code == 'model_status':
        route = data['current_choice']
        model_label = model_name(route) + '（' + route_backend_label(route) + '）'
        source = {'session':'会话绑定', 'explicit':'显式选择'}.get(route.get('source'), '配置默认')
        if is_public or not model_list_enabled:
            text = f'当前模型：{model_label}，来源：{source}。'
        else:
            text = (
                '当前会话：'
                + model_label + '，来源：' + source
                + '。\n/model list 列表；/model 模型ID 选择；/reset 恢复默认。'
            )
    elif code == 'catalog':
        aliases = data.get('aliases', {})
        def row(name, choice):
            forms = aliases.get(name, ())
            return '- ' + name + '（' + route_backend_label(choice) + '）' + (
                '；简写：' + ' / '.join(forms) if forms else '')
        text = (
            '可选模型：\n'
            + '\n'.join(row(name, choice) for name, choice in data['models'].items())
            + ('\n' + '\n'.join(data['notes']) if data.get('notes') else '')
        )
        if hint := gemini_api_hint(aliases):
            text += '\n' + hint
        text += '\n支持强度后缀，如 `!m 6.3-astra-high` / `!m 6.3a-xh`，以模型支持档位为准。'
    elif code == 'model_updated' and data.get('scope') == 'channel':
        after = data.get('after') or {}
        layer = str(after.get('source') or '')
        origin = '群路由' if layer.startswith('route:') else '平台默认' if layer.startswith('defaults:') else '全局默认'
        scope = ('跟随群设置的对话从下一轮起生效；正在执行的回合和单独指定的模型不变。'
                 if data.get('group_dialogues') else '已有会话不受影响。')
        text = f"新建对话默认：{model_name(after)}（{origin}）；{scope}"
    elif code == 'model_updated':
        text = (
            ('已选择当前会话模型：' + model_name(data['after']) + '。正在执行的回合不变，后续回合采用新选择。')
            if data.get('choice')
            else '已恢复当前会话的默认模型；历史会话保留。'
        )
    elif code == 'unsupported_effort':
        text = '该模型不支持此推理档位。请用 /model list 查看模型。'
    elif code in ('model_unavailable', 'model_ambiguous'):
        if not model_list_enabled:
            text = '模型名称不存在或不唯一，请使用更精确的模型 ID 或简写。'
        else:
            text = '模型名称不存在或不唯一，请用 /model list 查看完整 ID。' + (
                '\n' + '\n'.join(data['matches']) if data.get('matches') else ''
            )
        if data.get('notes'):
            text += '\n' + '\n'.join(data['notes'])
    elif code == 'interrupted':
        text = '已中断当前回合。'
    elif code == 'force_stop_cleanup_unconfirmed':
        text = '任务已中断，但执行进程尚未确认清空；请重试 !stop。'
    elif code == 'force_stopped':
        text = '已强制停止当前任务。'
    elif code == 'already_idle':
        text = '当前没有正在执行的回合。'
    elif code == 'barrier_passed':
        text = '已设置队列屏障。'
    else:
        text = '命令未执行：' + code
    return (Part('text', text=text),)


async def _self_service(ingress, event, text, catalog):
    from cortex.plugin_registry import call
    from cortex.ingress import Ingress
    from .bindings import build_session

    gid = str(ingress.route['group_id'])
    sender = str(event.get('sender_id') or '')
    mid = str(event.get('message_id') or event.get('id') or '')
    if not mid or not sender:
        return None
    source = f'qq:{gid}:{mid}'
    target = Target('qq', gid)
    matched = SELF_SERVICE.match(text)
    argument = text[matched.end():].strip() if matched else ''
    head = matched[0].strip()[1:].lower() if matched else ''
    is_help = head in {'h', 'help'}

    # A replayed confirmation still belongs to calibration after it has
    # cleared the speaker's draft. Never feed that reply to ordinary chat.
    prior = ingress.store.db.execute(
        "SELECT item_id FROM inbox WHERE source_key=? AND json_extract(control,'$.operation') IN ('calibrate','help')",
        (source,),
    ).fetchone()
    if prior:
        return prior[0]
    if not matched:
        if not text or text.startswith(('!', '！', '/')):
            return None
        if not call(ingress.route, 'calibration_has_draft', ingress.store, target, sender, default=False):
            return None
        parts = _parse_event_metadata(event).get('parts', ())
        if any(not isinstance(p, dict) or p.get('type') not in {'text', 'at', 'reply'} for p in parts):
            return None
    if is_help:
        session = ingress.session(source)
        if not session.config.get('public'):
            reply = extract_reply_to(event, _parse_event_metadata(event))
            sid = lookup_session_by_message_id(ingress.store, gid, reply) if reply else None
            if sid and sid.startswith(f'qq:{gid}:s:'):
                session = refresh_private_session(ingress.store, sid, ingress.route, ingress.config, ingress.root)
        request = HelpCommand(target=target, session_id=session.session_id, topic=argument)
    else:
        # Dedicated group + speaker control queue, independent of quote
        # routing, per-request conversation IDs and long-running chat turns.
        session = build_session(ingress.store, ingress.route, ingress.config, ingress.root,
                                request_key=source, calibration_actor=sender)
        request = CalibrationCommand(target=target, session_id=session.session_id,
                                     action=(argument.lower() or 'start') if matched else 'reply',
                                     text='' if matched else text)
    core = Ingress(ingress.store, catalog=catalog)
    result = await core.submit(request, ordered=not is_help, context=IngressContext(
        source_key=source, actor=sender, source_context={'source_message_id': mid,
                                                       'control_reply_to_message_id': signed_message_id(mid)},
        presenter='cortex_qq.commands:present'))
    return result.item_id
