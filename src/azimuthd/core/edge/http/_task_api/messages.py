"""Register task send, delivery receipts, native transfer and session reads."""
from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import asdict
from fastapi import Depends, HTTPException, Header, Request
from pathlib import Path
from azimuthd.core.custody.outbox import Egress
from azimuthd.core.authority.field_policy import field_key
from azimuthd.core.authority.grant import Audience
from azimuthd.core.policy.routes.route_view import configured_field_access
from azimuthd.core.exposure.delivery_text import address_kind, display_target_allowed, plain_text_parts, plain_text_request
from .authority import capture_service_obligation, request_grant, require, require_c2c_address, source_session
from azimuthd.core.edge.ports.contracts import CortexError, Part, Target, part_media_paths
from azimuthd.core.edge.ports.platform_registry import activate, supports
from .contracts import (
    DeliveryRecoveryBody,
    SendBody,
    TransferInputBody,
    validate_surface_send_options,
)


_SEND_DENIED = {'code': 'message_capability_denied'}


def require_text_send(grant, body, target, *, delayed=False):
    if grant.send_limits is None:
        return
    address = address_kind(target, body.destination)
    pure = not body.model_dump(exclude_defaults=True, exclude={
        'parts', 'target', 'mode', 'destination', 'request_key', 'title', 'preflight',
    })
    if (delayed or not address or not pure or (body.title and address != 'new_thread')
            or not plain_text_parts(body.parts)
            or not grant.allows_text_send(field_key(target), body.mode, address, body.request_key)):
        raise HTTPException(403, detail=_SEND_DENIED)


def register_send(groups, store, delivery, authenticated, lease, permitted, ledger_write,
    session_bindings, route_table, catalog, behavior):
    def check_display(writer, context, grant, target, *, new_thread=False):
        source = delivery.normalize_target(source_session(writer, context).target)
        if not display_target_allowed(grant, source, target, new_thread=new_thread,
                                      service=bool(context.get('caller_service') and not context.get('token'))):
            raise HTTPException(403, detail={'code': 'task_context_access'})

    def check_c2c_recipient(writer, context, source, target, recipient, *, new_thread):
        from azimuthd.core.authority.field_policy import require_current_binding

        try:
            require_current_binding(writer, recipient, routes=route_table)
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': 'c2c_target_unavailable'}) from exc
        requested = delivery.normalize_target(target)
        actual = delivery.normalize_target(recipient.target) if not new_thread else requested
        return require_c2c_address(writer, source, context['task_id'] if context.get('token') else None,
                                   actual, requested_target=requested, new_thread=new_thread,
                                   recipient=recipient)

    async def bind_c2c(body, context, source, target, request, *, delayed=False):
        from azimuthd.core.authority.task_authority import context_task, grant_for_task

        grant = require(store, context, 'c2c_send', surface='c2c_send', target=target)
        require_text_send(grant, body, target, delayed=delayed)
        task = context.get('_preview_task') or context_task(store, context)
        if task is None:
            raise HTTPException(403, detail={'code': 'task_authority_unavailable'})
        template_factory=getattr(session_bindings,'template',None)
        channel_template=(template_factory(Target(target.platform,target.channel))
            if template_factory and supports(target.platform, 'threads') and body.destination=='new_thread' else None)
        matches=([channel_template] if channel_template else
            store.sessions_at(target, durable=True))
        cutover_route = (route_table.route(target.platform, target.channel)
                         if route_table else None)
        if (not body.preflight and not channel_template and session_bindings and
                ((cutover_route or {}).get('workspace_generation') or
                 any(s.config.get('workspace_generation') for s in matches))):
            binding = session_bindings.resolve(target)
            matches = [binding] if binding else []
            if binding:
                request.update(target_session=binding.session_id, source_turn_id=context['task_id'])
        # Core-created threads already own their exact binding;
        # the legacy router may only know the channel session.
        if not matches and session_bindings and supports(target.platform, 'threads') and not body.preflight:
            session_bindings.resolve(target)
            matches=store.sessions_at(target, durable=True)
        matches = behavior(target.platform, 'c2c_matches', store, source, target, body, matches,
                           bool(context.get('caller_service')),
                           default=matches)
        if len(matches)!=1:
            raise HTTPException(409,detail={'code':'c2c_target_session_not_unique_or_public'})
        if check_c2c_recipient(store, context, source, target, matches[0],
                               new_thread=body.destination == 'new_thread'):
            request['target_session'] = matches[0].session_id
        if body.narrow and body.destination == 'existing':
            from azimuthd.core.authority.identity.thread_sandbox import effective_sandbox
            if effective_sandbox(matches[0].config) != 'read-only':
                raise HTTPException(422, detail={'code': 'readonly_requires_readonly_recipient'})
        try:
            target_grant = grant_for_task(store, matches[0], task, routes=route_table)
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': 'c2c_target_unavailable'}) from exc
        if target_grant.audience == Audience.PUBLIC:
            raise HTTPException(403, detail={'code': 'public_target_isolation'})
        if body.completion and not grant.allows('events.tree', field_key(target)):
            raise HTTPException(403, detail={'code': 'event_completion_not_authorized'})
        if body.wake == 'next_turn':
            from azimuthd.core.custody.inbox.passive_c2c import require_target
            try:
                require_target(matches[0], grant)
            except PermissionError as exc:
                raise HTTPException(403, detail={'code': str(exc)}) from exc
        if delayed:
            error = behavior(target.platform, 'new_thread_error', matches[0])
            if error:
                raise HTTPException(422, detail={'code': error})
        if body.destination=='new_thread':
            from azimuthd.core.authority.identity.thread_sandbox import check, spawn_limit
            try:
                limit = spawn_limit(grant, target_grant, body.sandbox)
                check(grant, target_grant, limit)
            except PermissionError as exc:
                raise HTTPException(403, detail={'code': str(exc)}) from exc
            if limit is not None and body.sandbox is None:
                request['admitted_thread_sandbox'] = limit
            if channel_template:
                request['channel_binding']={'target':asdict(channel_template.target),'workspace':channel_template.workspace}
            else:
                request['template_session']=matches[0].session_id
            from azimuthd.core.policy.models.model_selection import resolve_spawn_choice, default_choice
            from azimuthd.core.policy.models.model_roles import as_choice, resolve_effective_model, route_entry, spawn_role
            document = route_table.data if route_table else source.config
            legacy_selector = body.model if (body.model or '').startswith('role:') else None
            if legacy_selector and body.role:
                raise ValueError('conflicting_model_role')
            role = body.role or (legacy_selector.removeprefix('role:') if legacy_selector else None)
            role = role or spawn_role(document, source.target, target,
                                      kind=body.dispatch_kind or 'new_thread', stage=body.stage)
            if role is None and (body.dispatch_kind in {'new_thread', 'repair'}
                                 or behavior(target.platform, 'spawn_role', source, target)):
                role = 'worker'
            def implicit_choice():
                if role is None:
                    return default_choice(store, matches[0], target)
                return as_choice(*resolve_effective_model(document, target.platform, target.channel,
                                                         override='role:' + role))
            implicit = implicit_choice()
            # A plain explicit model/harness is still resolved using the existing
            # catalog and scope restrictions. Do not inherit an unrelated chain.
            harness = body.harness
            model = None if legacy_selector else body.model
            if route_table and role and not model and (not harness or harness == implicit['backend']):
                model, harness = 'role:' + role, None
            choice = await resolve_spawn_choice(
                store, matches[0], target=target, model=model, harness=harness,
                effort=body.effort, catalog=catalog, implicit_choice=lambda: implicit)
            if role:
                choice['role'] = role
            if route_entry(document, target.platform, target.channel).get('no_fallback'):
                choice['no_fallback'] = True
            request['model_choice'] = choice
        elif matches[0].target!=target:
            request['target_session'] = matches[0].session_id
        return matches[0]

    async def submit(body, context, http_request=None):
        from azimuthd.core.edge.ports.platform_registry import native_quote_prefix
        if (native_quote_prefix(body.request_key)
                or body.request_key.startswith(('lead-handoff:', 'lead-handoff-guide:', 'lead-handoff-human:',
                                                'wakeup-timer:', 'standing-grant-receipt:'))
                or any(native_quote_prefix(p.source) for p in body.parts)):
            raise HTTPException(422, detail={'code': 'internal_output_fields_forbidden'})
        source=source_session(store, context)
        origin=Target(**context['context']['default_target']) if context['context'].get('default_target') else source.target
        target=delivery.normalize_target(Target(**body.target.model_dump()) if body.target else origin)
        grant = require(store, context, surface='c2c_send' if body.mode == 'c2c' else 'self_chat',
                        scoped_not_found=http_request)
        from azimuthd.core.authority.task_authority import context_task
        task = context.get('_preview_task') or context_task(store, context)
        require_text_send(grant, body, target)
        if body.route_to_mission:
            from azimuthd.core.custody.inbox.passive_c2c import mission_recipient
            if (not body.mission_id or body.mode != 'c2c' or body.destination != 'existing'
                    or body.target or body.report_kind != 'progress'):
                raise HTTPException(422, detail={'code': 'mission_report_required'})
            try:
                target = mission_recipient(store, source.session_id, task, body.mission_id).target
            except ValueError as exc:
                raise HTTPException(409, detail={'code': str(exc)}) from exc
            if http_request is None:
                raise HTTPException(403, detail={'code': 'mission_task_required'})
        if source.config.get('explore_delivery'):
            parent = source.config.get('c2c_parent_session_id')
            if (body.mode != 'c2c' or not parent or body.destination != 'existing'
                    or target != store.session(parent).target or body.title
                    or any(p.kind not in ('text', 'markdown') for p in body.parts)):
                raise HTTPException(403, detail={'code': 'explore_report_only'})
        await permitted(context, target, body.mode, new_thread=body.destination == 'new_thread')
        require_text_send(grant, body, target)
        try:
            options = validate_surface_send_options(body, target)
            body = body.model_copy(update={'platform_options': options})
            root_policy = {}
            if body.mode == 'c2c' and not target.thread and body.destination == 'existing':
                root_policy = behavior(target.platform, 'c2c_root_policy', store,
                                       session_bindings, source, target, default={}) or {}
            coordinator_child = root_policy.get('child', False)
            prior = None
            if body.mode == 'c2c' or (body.title.strip() and body.destination == 'existing' and not coordinator_child):
                prior = store.db.execute('SELECT delivery_id,mode,request FROM deliveries '
                                         'WHERE source_session=? AND request_key=?',
                                         (source.session_id, body.request_key)).fetchone()
            prior_request = json.loads(prior['request'] or '{}') if prior is not None else None
            if root_policy.get('new_thread'):
                if prior is None or (isinstance(prior_request,dict) and prior_request.get('destination')=='new_thread'):
                    body=body.model_copy(update={'destination':'new_thread'})
            elif body.title.strip() and body.destination=='existing' and not coordinator_child:
                if prior is not None and isinstance(prior_request,dict) and prior_request.get('destination')!='new_thread':
                    pass
                elif (body.mode in {'display','c2c'} and supports(target.platform, 'threads')
                      and not target.thread and not body.replace_message_id and not body.reply_to_message_id):
                    body=body.model_copy(update={'destination':'new_thread'})
                else:
                    raise HTTPException(422,detail={'code':'title_requires_new_thread'})
            require_text_send(grant, body, target)
            if source.config.get('explore_delivery') and body.destination != 'existing':
                raise HTTPException(403, detail={'code': 'explore_report_only'})
            if body.mode == 'c2c' and body.narrow and body.destination == 'new_thread':
                if body.sandbox not in (None, 'read-only'):
                    raise ValueError('conflicting_thread_sandbox')
                body = body.model_copy(update={'sandbox': 'read-only'})
            parts, relative = _media_parts(body.parts, source.workspace)
            original=[asdict(p) for p in parts]
            request={'original_parts':original,'source_turn_id':context['task_id']}
            if body.intent_summary:
                if body.mode != 'c2c':
                    raise ValueError('intent_summary_requires_c2c')
                request['intent_summary'] = body.intent_summary
            if body.source_message_refs:
                if body.mode != 'c2c' or not task or not set(body.source_message_refs) <= set(task.source_message_refs):
                    raise ValueError('invalid_task_source_message_refs')
                request['source_message_refs'] = list(dict.fromkeys(body.source_message_refs))
            if task is not None:
                request['task_authority_id'] = task.task_id
            if context.get('caller_service'):request['caller_service']=context['caller_service']
            if body.source_label.strip():request['source_label']=body.source_label.strip()
            if body.platform_options:request['platform_options']=body.platform_options
            if any(getattr(body, key) is not None for key in ('model', 'harness', 'effort', 'role')):
                require(store, context, 'control.model', target=target)
            if any(getattr(body, key) is not None for key in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage')) and (body.destination!='new_thread' or body.mode!='c2c'):
                raise HTTPException(422,detail={'code':'model_selection_requires_new_thread'})
            if body.effort is not None:
                from azimuthd.core.policy.models.model_selection import normalize_effort
                body.effort = normalize_effort(body.effort)
            if body.replace_message_id:
                if body.mode!='display' or body.destination!='existing':
                    raise HTTPException(422,detail={'code':'replacement_requires_existing_display'})
                request['replace_message_id']=body.replace_message_id
            for part in parts:
                if part.kind in {'text','markdown'} and (part.path or part.files):
                    raise HTTPException(422,detail={'code':'text_part_media_fields_forbidden'})
                if part.kind=='diff' and part.path:
                    raise HTTPException(422,detail={'code':'diff_part_path_forbidden'})
            surface = activate(target.platform)
            for field in surface.legacy_send_fields if surface else ():
                if field in body.platform_options:
                    request[field] = body.platform_options[field]
            if body.reply_to_message_id:
                if body.mode!='display' or body.destination!='existing':
                    raise HTTPException(422,detail={'code':'reply_to_requires_existing_display'})
                request['reply_to_message_id']=str(body.reply_to_message_id).strip()
            elif behavior(target.platform, 'implicit_reply', body, parts):
                if body.target is not None:
                    # An explicitly supplied QQ thread may name a message to
                    # quote. A bare group target is an unquoted poster.
                    from azimuthd.core.edge.ports.contracts import signed_message_id
                    reply_to = signed_message_id(target.thread)
                else:
                    from azimuthd.core.custody.outbox.service import turn_reply_anchor
                    reply_to = (turn_reply_anchor(store, source, context['task_id'])
                                if (target.platform, target.channel) ==
                                   (source.target.platform, source.target.channel) else None)
                if reply_to:
                    if grant.send_limits is not None:
                        raise HTTPException(403, detail=_SEND_DENIED)
                    request.update(reply_to_message_id=reply_to, implicit_reply_to=True)
            if body.cancel_scope and not body.completion:
                raise HTTPException(422, detail={'code':'cancel_scope_requires_event_dispatch'})
            if body.completion:
                if (body.destination != 'new_thread' or body.mode != 'c2c'
                        or not grant.allows('events.tree', field_key(target))):
                    raise HTTPException(403, detail={'code': 'event_completion_not_authorized'})
                request['completion'] = body.completion
                request['cancel_scope'] = body.cancel_scope
            if body.destination=='new_thread':
                if body.mode not in {'c2c','display'} or not supports(target.platform, 'threads'):
                    raise HTTPException(422,detail={'code':'new_thread_requires_slack_c2c'})
                request={**request,'destination':'new_thread','requested_target':asdict(target),
                         'title':body.title,'original_parts':original,'source_turn_id':context['task_id']}
                for field in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage', 'sandbox'):
                    if (value := getattr(body, field)) is not None:
                        request[field] = value
            if body.report_kind:
                if body.mode != 'c2c' or body.destination != 'existing' or body.wake != 'now':
                    raise ValueError('report_requires_existing_immediate_c2c')
                request['report_kind'] = body.report_kind
            for field in ('session_role', 'mission_id', 'execution_phase', 'route_to_mission',
                          'explore', 'promote_to_execute', 'expected_revision'):
                if value := getattr(body, field):
                    request[field] = value
            if body.explore or body.session_role or body.execution_phase or (body.mission_id and not body.route_to_mission):
                if body.destination != 'new_thread' or body.mode != 'c2c':
                    raise ValueError('topology_requires_thread')
            if body.explore:
                request['execution_phase'] = 'explore'
            if body.promote_to_execute and (body.mode != 'c2c' or body.destination != 'existing'
                    or body.wake != 'now' or body.report_kind or not body.target):
                raise ValueError('promotion_requires_existing_thread')
            request.update(wake=body.wake, display=body.display, coalesce_key=body.coalesce_key)
            if body.narrow:
                if body.mode != 'c2c':
                    raise ValueError('narrow_requires_c2c')
                request['narrow'] = body.narrow
            from azimuthd.core.custody.inbox.passive_c2c import validate_options
            validate_options(body.mode, request)
            legacy = (prior is not None and prior['mode'] == body.mode == 'c2c'
                      and isinstance(prior_request, list))
            if legacy:
                row = store.delivery(prior['delivery_id'])
                await check_legacy_c2c_replay(row, body, context, source, task)
                # The array still records the accepted content even if the
                # transport parts have since been released.
                if not store.semantic_equal(prior_request, original):
                    raise ValueError('request_key is already bound to different content/target')
            existing=Egress(store).resolve_retry(context['session_id'],body.request_key,
                target if body.target else None,parts,mode=body.mode,request=request,
                normalize_target=delivery.normalize_target)
            if existing and not body.preflight:
                row = store.delivery(existing)
                if legacy and row['delivery_id'] == prior['delivery_id'] and row['request'] == prior['request']:
                    # This is only an acknowledgement of existing custody.
                    return {**send_receipt(row), 'c2c_provenance': None}
                check_delivery_task(row, context, source)
                if body.mode == 'c2c':
                    check_c2c_receipt_address(store, context, row)
                delivery_id=existing
            else:
                if relative:
                    # Preserve the original read boundary across preparation,
                    # restart and retries spelled with the equivalent absolute path.
                    request['workspace_relative_paths'] = relative
                from azimuthd.core.edge.ports.media_errors import FileError
                assets = delivery.assets
                authority = delivery.media_authority(source, grant)
                if assets is not None:
                    try:
                        parts = assets.prepare(grant, field_key(target), parts)
                    except FileError as exc:
                        raise HTTPException(exc.status, detail={'code': exc.code}) from exc
                from azimuthd.core.authority.grants.files.authority import source_file
                for part in parts:
                    if part.kind in {'text', 'markdown', 'diff'}:
                        continue
                    for path in part_media_paths(part):
                        if path.startswith('asset://'):
                            if assets is None:
                                raise HTTPException(403, detail={'code': 'asset_unavailable'})
                            continue
                        try:
                            with source_file(authority, relative.get(path, path)):
                                pass
                        except FileError as exc:
                            raise HTTPException(exc.status, detail={'code': exc.code}) from exc
                if body.mode=='c2c':
                    recipient = await bind_c2c(body, context, source, target, request)
                    if body.explore and not grant.allows('events.tree', field_key(target)):
                        raise HTTPException(403, detail={'code': 'explore_dispatch_not_authorized'})
                    if body.promote_to_execute:
                        from azimuthd.core.events.bus.runs import check_promotion
                        try:
                            check_promotion(store, source, recipient, task, body.promote_to_execute,
                                            body.expected_revision)
                        except (KeyError, PermissionError) as exc:
                            raise HTTPException(403, detail={'code': str(exc)}) from exc
                    if body.wake == 'next_turn' or body.promote_to_execute or body.route_to_mission:
                        request['target_session'] = recipient.session_id
                if body.preflight:
                    bound = recipient if body.mode == 'c2c' else source
                    route = route_table.route(target.platform, target.channel) if route_table else None
                    return {'authorized': True, 'target_audience': configured_field_access(route or bound.config),
                            **({'revision': task.revision, 'session_id': bound.session_id}
                               if body.promote_to_execute else {})}
                # All message types use the same durable Outbox. Formatting is
                # background work as well; no renderer can hold a file POST open.
                def enqueue(writer):
                    with writer.tx():
                        if context.get('token'):
                            try:
                                current = writer.lease(context['token'])
                            except PermissionError as exc:
                                raise HTTPException(410, detail={'code': str(exc)}) from exc
                        else:
                            current = context
                        current_grant = require(writer, current, body.mode, target=target,
                                                surface='c2c_send' if body.mode == 'c2c' else 'self_chat')
                        if body.mode == 'display':
                            check_display(writer, current, current_grant, target,
                                          new_thread=body.destination == 'new_thread')
                        else:
                            opening = body.destination == 'new_thread'
                            bound = recipient
                            if not opening:
                                try:
                                    bound = writer.session(recipient.session_id)
                                except KeyError as exc:
                                    raise HTTPException(409, detail={'code': 'c2c_target_unavailable'}) from exc
                            check_c2c_recipient(writer, current, source_session(writer, current),
                                                target, bound, new_thread=opening)
                        require_text_send(current_grant, body, target)
                        if current_grant.send_limits is not None and request.get('reply_to_message_id'):
                            raise HTTPException(403, detail=_SEND_DENIED)
                        accepted = request
                        if current.get('caller_service') and not current.get('token'):
                            ref = capture_service_obligation(writer, current, body.mode, target, body.request_key)
                            accepted = {**request, 'task_authority_id': ref}
                        return Egress(writer).send(context['session_id'], body.request_key, target, parts,
                                                   mode=body.mode, request=accepted,
                                                   source_target=origin, prepared=False)
                delivery_id = await ledger_write(enqueue)
        except ValueError as exc:
            raise HTTPException(409 if 'request_key' in str(exc) else 422,detail={'code':str(exc)}) from exc
        delivery.wake.set()
        return send_receipt(store.delivery(delivery_id))

    def send_receipt(row):
        delivery_id = row['delivery_id']
        return {'delivery_id': delivery_id, 'state': row['state'], 'status_url': f'/v1/status/{delivery_id}'}

    def check_c2c_receipt_address(writer, context, row):
        custody = json.loads(row['request'] or '{}')
        if not isinstance(custody, dict):
            return
        target = delivery.normalize_target(Target(**row['target']))
        requested = (delivery.normalize_target(Target(**custody['requested_target']))
                     if custody.get('requested_target') else None)
        try:
            source = writer.session(row['source_session'])
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'delivery_not_found'}) from exc
        try:
            recipient = writer.session(custody['target_session']) if custody.get('target_session') else None
        except KeyError:
            # Read-only retries can still acknowledge accepted history after
            # a recipient is cleaned up; only Outbox can resolve it for a send.
            recipient = None
        addresses = {'requested_target': requested, 'new_thread': custody.get('destination') == 'new_thread',
                     'recipient': recipient}
        original_turn = custody.get('source_turn_id')
        require_c2c_address(writer, source, original_turn, target, **addresses)
        if (context.get('token') and context['session_id'] == source.session_id
                and context['task_id'] != original_turn):
            require_c2c_address(writer, source, context['task_id'], target, **addresses)

    def governance_target(raw):
        from azimuthd.core.authority.field_operations import InvalidOperation

        if (not isinstance(raw, dict) or any(not isinstance(raw.get(k), str) or not raw[k].strip()
                                             for k in ('platform', 'channel'))):
            raise InvalidOperation('field_target_required')
        # A thread or other non-field selector must never affect authorization.
        target = delivery.normalize_target(Target(raw['platform'], raw['channel']))
        if raw.keys() - {'platform', 'channel', 'thread'} or raw.get('thread') is not None:
            return Target(target.platform, target.channel, '')
        return target

    def governance_error(exc, operation=None):
        from azimuthd.core.authority.field_operations import InvalidOperation, OperationNotRegistered, OperationTargetUnavailable
        from azimuthd.core.authority.model import FieldAuthorityDenied
        from azimuthd.core.policy.routes.live_policy import UnsupportedPolicyWrite
        from azimuthd.core.policy.routes.hot_document import DocumentConflictError, DocumentUnavailableError

        if isinstance(exc, FieldAuthorityDenied):
            return HTTPException(403, detail=exc.detail)
        if isinstance(exc, PermissionError):
            return HTTPException(403, detail={'code': 'scope_denied'})
        if isinstance(exc, OperationTargetUnavailable):
            return HTTPException(404, detail={'code': str(exc)})
        if isinstance(exc, OperationNotRegistered):
            return HTTPException(501, detail={'code': 'operation_not_registered', 'operation': operation})
        if isinstance(exc, DocumentConflictError):
            return HTTPException(409, detail={'code': 'document_version_conflict'})
        if isinstance(exc, DocumentUnavailableError):
            return HTTPException(503, detail={'code': 'live_policy_unavailable'})
        if isinstance(exc, UnsupportedPolicyWrite):
            return HTTPException(422, detail={'code': 'no_live_policy_consumer', 'field': exc.field})
        if isinstance(exc, (KeyError, ValueError, TypeError)):
            return HTTPException(422, detail={'code': str(exc) if isinstance(exc, InvalidOperation)
                                              else 'invalid_delegation'})
        return exc

    @groups["cross_field_manage"].get('/v1/delegate')
    async def delegate_catalog(request: Request, platform: str = '', channel: str = '',
                               x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        from azimuthd.core.authority.field_operations import governance_subject
        from azimuthd.core.exposure.discovery import governance_catalog
        from azimuthd.core.policy.routes.hot_document import DocumentUnavailableError

        ctx = lease(x_azimuth_task)
        try:
            governance_subject(store, ctx, route_table, refresh=False)
            target = governance_target({'platform': platform, 'channel': channel})
            detail = governance_catalog(store, route_table, ctx, target=target)
            if delivery.live_policy is None:
                raise DocumentUnavailableError('policy_unavailable')
            return detail
        except Exception as exc:
            error = governance_error(exc)
            if error is exc:
                raise
            raise error from None

    @groups["cross_field_manage"].post('/v1/delegate/{operation}')
    async def delegate(operation: str, request: Request,
                       x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        from azimuthd.core.authority.field_operations import InvalidOperation, execute_async, governance_subject

        ctx = authenticated(request, x_azimuth_task)
        try:
            governance_subject(store, ctx, route_table, refresh=False)
            body = await request.json()
            if not isinstance(body, dict):
                raise InvalidOperation('invalid_delegation')
            target = governance_target(body.pop('target', None))
            return await execute_async(store, delivery.live_policy, route_table, ctx, target, operation, body,
                                       provider=delivery.providers)
        except Exception as exc:
            error = governance_error(exc, operation)
            if error is exc:
                raise
            raise error from None

    @groups["self_chat"].post('/v1/transfer-input')
    async def transfer_native_input(body: TransferInputBody, x_azimuth_task: str | None = Header(None, alias="X-Azimuth-Task")):
        from azimuthd.core.edge.http.input_transfer import transfer_input
        from azimuthd.core.runtime.sessions.input_transfer import TransferRejected

        require(store, lease(x_azimuth_task), 'input_transfer')
        if (body.target_session_id is not None and (body.target_channel is not None or body.destination is not None)
                or not body.target_session_id and not (body.target_channel and body.destination)):
            raise HTTPException(422, detail={'code': 'transfer_target_required'})
        try:
            return await transfer_input(store, delivery, session_bindings, route_table, ledger_write,
                                        x_azimuth_task, body.model_dump(exclude_none=True))
        except TransferRejected as exc:
            raise HTTPException(409, detail={'code': str(exc)}) from None
        except PermissionError:
            raise HTTPException(403, detail={'code': 'transfer_authority_unavailable'}) from None
        except (CortexError, OSError, ValueError):
            raise HTTPException(409, detail={'code': 'transfer_target_unavailable'}) from None

    @groups["self_chat"].post('/v1/send', status_code=202)
    async def send(body:SendBody, request:Request, x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        explicit_target = Target(**body.target.model_dump()) if body.target else None
        def validate_service_send(ctx, grant):
            effective = explicit_target or Target(**ctx['context']['default_target'])
            require_text_send(grant, body, delivery.normalize_target(effective))

        context = authenticated(request, x_azimuth_task, default_target=explicit_target,
                                service_action='c2c_send' if body.mode == 'c2c' else 'display',
                                service_surface='c2c_send' if body.mode == 'c2c' else 'self_chat',
                                preflight=body.preflight, service_validate=validate_service_send)
        return await submit(body, context, request)

    @groups["self_chat"].post('/v1/capability-failure', status_code=202)
    async def capability_failure(request:Request,x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        # Task-bound managed wrappers report only their local capability contract.
        # Identity comes from the lease, never a caller-supplied session/turn.
        from ipaddress import ip_address
        from urllib.parse import urlsplit
        context=lease(x_azimuth_task)
        require(store, context, 'host_ops')
        try:
            body=await request.json()
            if not isinstance(body,dict):raise ValueError('expected object')
            endpoint=urlsplit(str(body.get('endpoint','')))
            endpoint_port=endpoint.port or (443 if endpoint.scheme=='https' else 80)
        except ValueError as error:
            raise HTTPException(422,detail={'code':'invalid_capability_report'}) from error
        try:local=endpoint.hostname=='localhost' or ip_address(endpoint.hostname or '').is_loopback
        except ValueError:local=False
        status=body.get('http_status',0)
        broken=(not (type(status) is int and 400<=status<=499) and (body.get('curl_exit') in (7,28) or type(status) is int and 500<=status<=599
                or body.get('logged_in') is False))
        if not local or endpoint.scheme not in ('http','https') or not broken:
            raise HTTPException(422,detail={'code':'not_local_capability_failure'})
        # Exclude credentials, query strings and arbitrary request/response bodies.
        service=endpoint.path.strip('/').split('/')[0] or endpoint.netloc
        clean=f'{endpoint.scheme}://{endpoint.hostname}:{endpoint_port}/{service}'
        key='capability:'+context['session_id']+':'+service
        store.incident(key,{'code':'capability_transport_broken','detail':'Managed local capability transport failed',
            'endpoint':clean,'curl_exit':body.get('curl_exit'),'http_status':status,
            'logged_in':body.get('logged_in'),'turn_id':context['task_id']})
        return {'accepted':True}

    async def check_legacy_c2c_replay(row, body, context, source, task):
        from azimuthd.core.authority.task_authority import context_task, grant_for_task, historical_grant

        missing = HTTPException(404, detail={'code': 'delivery_not_found'})
        if row['source_session'] != source.session_id or not task or context.get('caller_service'):
            raise missing

        # Pre-envelope rows have no turn pointer. Only a unique signed source
        # turn spanning the persisted admission can support receipt replay.
        # It does not authenticate the legacy content for onward delivery.
        turns = store.db.execute("""
            SELECT turn_id FROM turns WHERE session_id=? AND started<=?
              AND (finished>? OR (finished IS NULL AND state='running')) LIMIT 2
        """, (source.session_id, row['created'], row['created'])).fetchall()
        if len(turns) != 1:
            raise missing
        tid = turns[0]['turn_id']
        origin = context_task(store, {'session_id': source.session_id, 'task_id': tid})
        if (not origin or origin.origin_actor != task.origin_actor
                or ':' not in task.origin_actor or task.origin_actor.startswith(('service:', 'local:'))):
            raise missing
        target = delivery.normalize_target(Target(**row['target']))
        field = field_key(target)
        await permitted(context, target, 'c2c')
        grant = request_grant(store, context)
        try:
            signed = grant if tid == context['task_id'] else historical_grant(store.db, source.session_id, tid)
            current = grant_for_task(store, source, task, routes=route_table)
        except (KeyError, PermissionError) as exc:
            raise missing from exc
        if (current.audience != signed.audience or current.audience != grant.audience
                or not signed.allows('c2c_send', field) or not current.allows('c2c_send', field)):
            raise missing
        if route_table is not None:
            route = route_table.route(target.platform, target.channel)
            if not route or configured_field_access(route) == Audience.PUBLIC:
                raise missing
        require_text_send(grant.intersect(current), body, target)

    def check_delivery_task(row, context, source):
        from azimuthd.core.authority.task_authority import context_task, outgoing_task
        custody = json.loads(row['request'] or '{}')
        if not isinstance(custody, dict):
            raise HTTPException(404, detail={'code': 'delivery_not_found'})
        present = context_task(store, context)
        original = outgoing_task(store, row['source_session'], custody)
        same_turn = custody.get('source_turn_id') == context.get('task_id')
        if row['source_session'] == source.session_id and not same_turn:
            same_service = context.get('caller_service') and custody.get('caller_service') == context['caller_service']
            if not (same_service or present and original and present.origin_actor == original.origin_actor):
                raise HTTPException(404, detail={'code': 'delivery_not_found'})

    async def visible(delivery_id, context, request):
        try:
            row = store.delivery(delivery_id)
            source = store.session(context['session_id'])
            original = store.session(row['source_session'])
        except KeyError as exc:
            raise HTTPException(404, detail={'code':'delivery_not_found'}) from exc
        grant = request_grant(store, context)
        foreign = source.session_id != original.session_id
        if foreign and (grant.send_limits is not None or grant.audience != Audience.PRIVATE
                        or getattr(request.app.state, 'exposure', None) is not None):
            raise HTTPException(404, detail={'code': 'delivery_not_found'})
        check_delivery_task(row, context, source)
        from azimuthd.core.edge.ports.platform_registry import native_quote_prefix
        prefix = native_quote_prefix(row['request_key'])
        if prefix:
            identify = getattr(delivery.providers.get(row['target']['platform']), 'native_quote_caller', None)
            if not identify:
                raise HTTPException(404, detail={'code': 'delivery_not_found'})
            try:
                origin = identify(store, context.get('token'))
            except HTTPException as exc:
                raise HTTPException(404, detail={'code': 'delivery_not_found'}) from exc
            if (row['source_session'] != origin.session_id
                    or not row['request_key'].startswith(prefix + origin.actor + ':')
                    or Target(**row['target']) != origin.target):
                raise HTTPException(404, detail={'code': 'delivery_not_found'})
        try:
            await permitted(context, original.target, 'status', session_id=original.session_id)
        except HTTPException as exc:
            if exc.status_code == 404 or (foreign and exc.status_code == 403):
                raise HTTPException(404, detail={'code': 'delivery_not_found'}) from exc
            raise
        return row

    @groups["self_chat"].get('/v1/status/{delivery_id}')
    async def status(delivery_id:str, request:Request, version:int|None=None, wait:float=0,
                     x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        context = authenticated(request,x_azimuth_task)
        row = await visible(delivery_id, context, request)
        deadline = time.monotonic() + min(max(wait,0),30)
        while version == row['version'] and row['state'] not in {'delivered','delivery_failed'} and time.monotonic()<deadline:
            await asyncio.sleep(.1)
            authenticated(request,x_azimuth_task)
            row = store.delivery(delivery_id)
        from azimuthd.core.edge.ports.platform_registry import native_quote_prefix
        if wait > 0 and native_quote_prefix(row['request_key']):
            row = await visible(delivery_id, authenticated(request,x_azimuth_task), request)
        recovery_request=json.loads(row['request']) if row.get('request') else None
        if isinstance(recovery_request,dict):
            if recovery_request.get('business_recovery'):
                row['business_recovery']=recovery_request['business_recovery']
            if recovery_request.get('target_session'):
                row['target_session']=recovery_request['target_session']
            if (row['state'] == 'delivered' and row['target_item'] and recovery_request.get('initial_run_id')
                    and context['session_id'] == row['source_session']):
                row['child_session_id'] = recovery_request['target_session']
                row['run_id'] = recovery_request['initial_run_id']
        row.pop('parts'); row.pop('request',None)  # paths belong to the producer; receipts carry the result.
        if row['target_item']:
            item=store.db.execute('SELECT state,disposition FROM inbox WHERE item_id=?',(row['target_item'],)).fetchone()
            row['target_consumption']=dict(item) if item else None
        row['retry_after']=max(0,row['due']-time.time()) if row['state'] in {'retrying','delivery_unknown'} else 2
        return row

    @groups["c2c_send"].post('/v1/retry/{delivery_id}',status_code=202)
    async def retry(delivery_id:str,request:Request,x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        context=authenticated(request,x_azimuth_task)
        row = await visible(delivery_id,context,request)
        grant = request_grant(store, context)
        target = delivery.normalize_target(Target(**row['target']))
        capability = 'send_retry' if grant.allows('send_retry', field_key(target)) else 'recovery'
        await permitted(context, target, 'recovery', capability=capability)

        def retry_authorized(writer):
            with writer.tx():
                stored = writer.delivery(delivery_id)
                current_target = delivery.normalize_target(Target(**stored['target']))
                if field_key(current_target) != field_key(target):
                    raise HTTPException(403, detail={'code': 'task_context_access'})
                live = require(writer, context, capability, target=current_target)
                if stored['mode'] == 'c2c':
                    check_c2c_receipt_address(writer, context, stored)
                if live.send_limits is not None:
                    data = json.loads(stored['request'] or '{}')
                    if not isinstance(data, dict):
                        raise HTTPException(403, detail=_SEND_DENIED)
                    destination = data.get('destination', 'existing')
                    raw_target = data.get('requested_target') if destination == 'new_thread' else stored['target']
                    requested = Target(**raw_target) if raw_target else None
                    address = address_kind(requested, destination) if requested else None
                    if (not address or field_key(requested) != field_key(target)
                            or not plain_text_request(data, data.get('original_parts'))
                            or not live.allows_text_send(field_key(target), stored['mode'], address, stored['request_key'])):
                        raise HTTPException(403, detail=_SEND_DENIED)
                return writer.retry_delivery(delivery_id)

        try:
            scheduled = await ledger_write(retry_authorized)
        except CortexError as exc:
            if exc.code == 'lead_c2c_retired_after_failed_delivery':
                raise HTTPException(409, detail={'code': exc.code, 'detail': exc.detail}) from None
            raise
        if not scheduled:
            raise HTTPException(409,detail={'code':'delivery_not_retryable_in_current_state'})
        delivery.wake.set()
        return {'delivery_id':delivery_id,'state':store.delivery(delivery_id)['state']}

    async def recovery_context(request: Request):
        return authenticated(request, request.headers.get('X-Azimuth-Task'), service_action='recovery')

    @groups["c2c_send"].post('/v1/recovery/{delivery_id}')
    async def recovery(delivery_id:str,body:DeliveryRecoveryBody,request:Request,
                       context=Depends(recovery_context)):
        original=await visible(delivery_id,context,request)
        replacement=await visible(body.replacement_delivery_id,context,request)
        await permitted(context,delivery.normalize_target(Target(**original['target'])),'recovery')
        await permitted(context,delivery.normalize_target(Target(**replacement['target'])),'recovery')
        try:
            result=await ledger_write(lambda writer: Egress(writer).recover_by(
                delivery_id,body.replacement_delivery_id,body.evidence))
        except ValueError as exc:raise HTTPException(409,detail=str(exc)) from exc
        return {'delivery_id':delivery_id,'state':original['state'],'business_recovery':result}
    return bind_c2c


def _media_parts(items, workspace):
    """Normalize before retry comparison; accepted deliveries outlive their source files."""
    relative = {}

    def normalize(value):
        if not isinstance(value, str) or not value or '\x00' in value:
            raise ValueError('file_path_required')
        if value.startswith('asset://'):
            return value
        raw = Path(value)
        if raw.is_absolute():
            return value
        if not workspace or not raw.parts or '..' in raw.parts:
            raise ValueError('invalid_workspace_relative_path')
        path = str(Path(os.path.abspath(workspace)) / raw)
        relative[path] = str(raw)
        return path

    parts = []
    for item in items:
        fields = item.model_dump()
        if item.kind in {'image', 'file', 'audio'}:
            fields['path'] = normalize(item.path)
            for entry in fields['files']:
                if 'path' in entry:
                    entry['path'] = normalize(entry['path'])
        parts.append(Part(**fields))
    return tuple(parts), relative


def register_targets(groups, store, lease, permitted, session_bindings, route_table=None):
    @groups["c2c_send"].get('/v1/targets')
    async def targets(request: Request, query:str='',x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        context=lease(x_azimuth_task); found=[]
        grant = require(store, context, surface='c2c_send')
        def visible_target(target, binding=None):
            # Shared discovery never enumerates private addresses. Direct
            # operations against a known authorized target still work.
            if grant.audience != Audience.PRIVATE and target != store.session(context['session_id']).target:
                route = route_table.route(target.platform, target.channel) if route_table else None
                if configured_field_access(route or binding or {}) == Audience.PRIVATE:
                    return False
            return grant.allows_target(field_key(target))
        for session_id, target in store.discoverable_targets(query):
            if not visible_target(target, store.session(session_id).config): continue
            try: await permitted(context,target,'discover',session_id=session_id)
            except HTTPException: continue
            found.append({'session_id':session_id,'target':asdict(target)})
        if session_bindings:
            existing={json.dumps(row['target'],sort_keys=True) for row in found}
            for row in session_bindings.catalog(query):
                if json.dumps(row['target'],sort_keys=True) in existing:continue
                if not visible_target(Target(**row['target'])):continue
                try:await permitted(context,Target(**row['target']),'discover',session_id=row['session_id'])
                except HTTPException:continue
                found.append(row)
        return {'targets':found}


def register_reads(groups, store, delivery, lease, media_reader, permitted,
    session_bindings, service_credential, service_principal):
    async def task_reads_only(request: Request):
        if not request.headers.get('X-Azimuth-Task') and service_credential(request.headers) is not None:
            service_principal(request)
            raise HTTPException(403, detail={'code': 'task_lease_required'})

    async def read_session(session_id,context):
        if session_id not in (None, context['session_id']) and not request_grant(store, context).allows('cross_session'):
            raise HTTPException(404, detail={'code': 'session_not_found'})
        try: session=store.session(session_id or context['session_id'])
        except KeyError as exc:
            grant = request_grant(store, context)
            session = (session_bindings.by_id(session_id) if session_bindings and session_id
                       and grant.allows('cross_session') else None)
            if session is None:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if session_id is None and context['context'].get('default_target'):
            from dataclasses import replace
            session=replace(session,target=Target(**context['context']['default_target']))
        await permitted(context,session.target,'read',session_id=session.session_id)
        provider=delivery.providers.get(session.target.platform)
        if provider is None: raise HTTPException(503,detail={'code':'provider_unavailable'})
        return session,provider

    @groups["self_chat"].get('/v1/history', dependencies=[Depends(task_reads_only)])
    async def history(
        request: Request,
        session_id:str|None=None,
        cursor:str|None=None,
        limit:int=100,
        view:str|None=None,
        before:str|None=None,
        around:str|None=None,
        after:str|None=None,
        query:str|None=None,
        regex:str|None=None,
        sender:str|None=None,
        human_only:bool=False,
        include_activity:bool=False,
        message_id:str|None=None,
        context:int=0,
        max_bytes:int|None=None,
        full:bool=False,
        x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task"),
    ):
        from azimuthd.core.edge.ports.history_query import DEFAULT_BYTES
        lease_ctx = lease(x_azimuth_task)
        session,provider=await read_session(session_id,lease_ctx)
        bounded=max(1,min(limit,1000))
        norm=(view or 'meta').strip().lower()
        if not 0 <= context <= 100 or max_bytes is not None and max_bytes < 0:
            raise HTTPException(400, detail={'code':'history_invalid_filter'})
        budget = 0 if full or message_id else max_bytes if max_bytes is not None else (
            0 if norm in {'raw', 'meta-full'} else DEFAULT_BYTES)
        options = dict(after=after,query=query,regex=regex,sender=sender,human_only=human_only,
                       include_activity=include_activity,message_id=message_id,context=context,
                       max_bytes=budget,full=full)
        if hasattr(provider,'history_view'):
            try:
                result = await provider.history_view(session,view=norm,cursor=cursor,before=before,
                                                   around=around if not cursor else None,limit=bounded,**options)
                await permitted(lease(x_azimuth_task), session.target, 'read', session_id=session.session_id)
                return result
            except CortexError as failure:
                if failure.code == 'history_invalid_filter':
                    raise HTTPException(400, detail=failure.to_dict()) from None
                raise
        result = await provider.history(session.target,cursor=cursor,limit=bounded)
        await permitted(lease(x_azimuth_task), session.target, 'read', session_id=session.session_id)
        return result

    @groups["self_chat"].get('/v1/media', dependencies=[Depends(task_reads_only)])
    async def media(reference:str,request: Request,session_id:str|None=None,x_azimuth_task:str|None=Header(None, alias="X-Azimuth-Task")):
        context=lease(x_azimuth_task)
        if reference.startswith('asset://'):
            from azimuthd.core.authority.grants.assets import asset_response
            from azimuthd.core.runtime.sessions.transfers import media_lock
            source = store.session(context['session_id'])
            async with media_lock(source.session_id, context['task_id']):
                grant, field, pinned = meter_asset(store, context, source, delivery.assets, reference)
                return asset_response(delivery.assets, grant, field, pinned)
        session,provider=await read_session(session_id,context)
        # Custom providers and historical adapters must never receive caller
        # supplied object descriptors through the public read operation.
        if not reference or reference.lstrip().startswith(('{', '[', '/')) or '://' in reference:
            raise CortexError('invalid_media_reference', category='media', retryable=False)
        from dataclasses import replace
        from azimuthd.core.runtime.sessions.transfers import record_media, media_lock, media_budget
        caller = store.session(context['session_id'])
        async with media_lock(context['session_id'],context['task_id']):
            budget = media_budget(store, context, caller).config
            bounded = replace(session, config={**session.config,
                'turn_grant': request_grant(store, context).to_dict(), **{
                key: budget[key] for key in ('download_limit_bytes', 'known_transfer_paths') if key in budget
            }})
            result=await media_reader(bounded,reference) if media_reader else await provider.media(bounded.target,reference)
            await permitted(lease(x_azimuth_task), session.target, 'read', session_id=session.session_id)
            record_media(store,context,caller,result)
        return result


def meter_asset(store, ctx, source, assets, reference):
    """Resolve one authorized version and account its bytes on the active lease."""
    from azimuthd.core.edge.ports.media_errors import FileError
    from azimuthd.core.runtime.sessions.transfers import record_media

    grant = require(store, ctx, surface='assets', target=source.target)
    field = field_key(source.target)
    try:
        info = assets.stat(grant, field, reference)
    except FileError as exc:
        raise HTTPException(exc.status, detail={'code': exc.code}) from exc
    pinned = str(info.ref)
    record_media(store, ctx, source, {}, logical={pinned: info.size_bytes})
    return grant, field, pinned
