"""Task-bound HTTP operations. Admission is separate from async completion."""
from __future__ import annotations
from azimuthd.core.egress import Egress

import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import asdict, replace
import json
import logging
import os
from . import __version__
from pathlib import Path
import time
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from starlette.concurrency import run_in_threadpool

from .contracts import CortexError, Part, Target, part_media_paths
from . import plugin_registry, scoped_message_producer
from .paths import setting as host_setting
from .platform_registry import activate, is_markdown_image, behavior, supports
from .store import without_busy_wait

log = logging.getLogger('uvicorn.error.cortex.api')
_OUTBOX_SHUTDOWN_GRACE = 35


def validate_surface_send_options(body, target):
    """Normalize adapter-owned legacy fields before route/session side effects."""
    from .platform_registry import adapters, activate

    surfaces = adapters(discover=True)
    owners = {key: surface for surface in surfaces for key in surface.owned_send_options}
    options = body.platform_options
    if not isinstance(options, dict):
        raise ValueError('platform_options_must_be_object')
    extras = body.model_extra or {}
    options = dict(options)
    for key, value in extras.items():
        owner = owners.get(key)
        if owner is None:
            continue
        if owner.name != target.platform and value not in (None, False):
            raise ValueError(f'{key}_requires_{owner.name}_target')
        if owner.name == target.platform:
            options[key] = value
    for key, value in options.items():
        owner = owners.get(key)
        if owner and owner.name != target.platform and value not in (None, False):
            raise ValueError(f'{key}_requires_{owner.name}_target')
    for surface in surfaces:
        if surface.part_option_keys and surface.validate_part_options:
            keys = set().union(*(surface.part_option_keys(part) for part in body.parts))
            if keys:
                try:
                    surface.validate_part_options(keys)
                except ValueError as exc:
                    raise ValueError(str(exc)) from exc
    adapter = activate(target.platform)
    if adapter:
        for key, normalize in adapter.platform_options.items():
            if key in options:
                options[key] = normalize(options[key])
    normalized = adapter.send_options(options, body, target) if adapter and adapter.send_options else options
    return normalized or {}


class ContextRebuildBody(BaseModel):
    request_key: str = Field(min_length=1)
    session_id: str | None = None
    mode: Literal['task_close', 'epoch', 'phase_cut'] | None = None
    reason: str | None = None
    completed: list[str] = Field(default_factory=list)
    active: list[str] = Field(default_factory=list)
    goal: str | None = None
    deliverables: list[str] = Field(default_factory=list)
    constraints: list[str] = Field(default_factory=list)
    next_step: str | None = None
    keep_recent_turns: int = Field(default=1, ge=0)
    force: bool = False


class LeadHandoffBody(BaseModel):
    request_key: str = Field(min_length=1)
    title: str = Field(min_length=1)
    brief: str = Field(min_length=1)
    channel: str | None = None
    stage: str | None = Field(default=None, min_length=1)


def sse_event(event: dict) -> str:
    raw = json.dumps(event, ensure_ascii=False)
    # Line-oriented SSE and Python splitlines() treat U+2028, U+2029, and U+0085 as newlines.
    # Escape them to guarantee single-line SSE event data while preserving valid JSON.
    return (
        raw.replace('\u2028', r'\u2028')
        .replace('\u2029', r'\u2029')
        .replace('\x85', r'\u0085')
    )


def _sse_frame(event: dict) -> bytes:
    return ('data: ' + sse_event(event) + '\n\n').encode('utf-8')


class PartBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    kind: Literal['text','markdown','image','file','audio','diff']
    text: str = ''
    path: str = ''
    name: str = ''
    media_type: str = ''
    files: list[dict] = Field(default_factory=list)
    source: str = ''


class TargetBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    platform: str
    channel: str
    thread: str | None = None


class SendBody(BaseModel):
    model_config = ConfigDict(extra='allow')
    request_key: str = Field(min_length=1)
    parts: list[PartBody] = Field(min_length=1)
    target: TargetBody | None = None
    mode: Literal['display','c2c'] = 'display'
    wake: Literal['now','next_turn'] = 'now'
    display: bool | None = None
    coalesce_key: str | None = None
    destination: Literal['existing','new_thread'] = 'existing'
    title: str = ''
    source_label: str = ''
    role: str | None = Field(default=None, min_length=1)
    dispatch_kind: Literal['new_thread', 'handoff', 'repair'] | None = None
    stage: str | None = Field(default=None, min_length=1)
    model: str | None = None
    harness: str | None = None
    effort: str | None = None
    narrow: Literal['readonly'] | None = None
    replace_message_id: str | None = None
    reply_to_message_id: str | None = None
    platform_options: dict = Field(default_factory=dict)

    @model_validator(mode='before')
    @classmethod
    def reject_host_provenance(cls, values):
        if isinstance(values, dict) and set(values) & {'c2c_provenance', 'trust_lineage', 'grant_id', 'authority', 'origin'}:
            raise ValueError('authority fields are assigned by the host')
        return values

    def surface_option(self, name, default=None):
        return self.platform_options.get(name, (self.model_extra or {}).get(name, default))


class OperationBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    operation: str = Field(min_length=1)
    payload: dict = Field(default_factory=dict)


class DeliveryRecoveryBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    replacement_delivery_id: str = Field(min_length=1)
    evidence: str = Field(min_length=1)


DOCS = '''# Cortex task API v1
Call with native curl --noproxy '*' and X-Cortex-Task: <current task token>, or use azimuthctl send (idempotent retry across 18184 restarts).
A task token grants no action beyond the task's actual authorization.

POST /cortex/v1/send
{"request_key":"stable-per-operation","parts":[{"kind":"file","path":"/absolute/file","name":"report.pdf"}],"target":{"platform":"slack","channel":"C...","thread":"..."},"mode":"display"}
Omit target to use this task's conversation. File sends must be explicit API operations.
For background-only C2C use mode="c2c", wake="next_turn" and an existing private owner target. This buffers without waking or steering, and joins the next compatible real wake. Only pure owner lineage is supported. wake defaults to "now". New threads and display-mode sends cannot be passive. Optional display=true/false overrides passive_c2c_display (server default false), within hard audience hiding rules. display and coalesce_key require wake="next_turn". coalesce_key (1–128 characters, trimmed, no control characters) replaces unread snapshots from the same source to the same target. Use immediate C2C for action requests; reserve [[cortex:no-reply]] for the recipient's decision after waking.
mode="display" delivers human-visible content (including cross-channel/QQ-group posters for watching users) without waking any target agent; add destination="new_thread" and optional title to thread multi-part posters under one new root message, or reply_to_message_id on QQ.
To actively compress a QQ display message (single text, multiple text nodes, images, or mixed text+images) into one QQ merged-forward card regardless of character length, set qq_forward=true (and optional qq_forward_meta={"source?":"card title","summary?":"footer","prompt?":"list preview","news?":["line1",...]} to customize outer preview lines without exposing inner text). Each text/markdown/image part becomes ordered node(s) inside one forward card; markdown inside qq_forward stays text instead of auto-rendering PNGs.
For a Slack channel main conversation, omit thread or use null; the legacy aliases "main" and "" are equivalent. A thread reply uses its parent message timestamp.
Returns 202 {delivery_id,status_url,state}. Accepted is NOT delivered.
Keep source files available until delivered. Do not create a second request after a timeout.
Retry using the same request_key. Never reuse a key for a different operation; retries resolve to its original delivery. Active payload/target conflicts return 409.

GET /cortex/v1/update (read-only updates; public sessions denied)
GET /cortex/v1/status/{delivery_id}?version=1&wait=20
Returns durable state, per-part receipts, errors and, for C2C, target consumption/disposition.
An unchanged version may wait boundedly; retry_after suggests when to check again.
Pending/sending/retrying are work in progress. delivery_unknown invokes record readback/retry.
Only delivered confirms the chosen delivery path: native platform visibility for
display/visible C2C, or durable target Inbox delivery for hidden C2C (receipts have
hidden=true and destination=target_inbox). delivery_failed reports the cause.
After task expiry, use an authorized successor task in the same conversation to inspect the ID.
The expired token is never restored. Lease termination does not cancel accepted delivery.

POST /cortex/v1/retry/{delivery_id}
Retry failed/unknown delivery after restoring the source or correcting its cause.
Delivered parts are preserved; retries inspect platform records first.

POST /cortex/v1/recovery/{delivery_id} {"replacement_delivery_id":"...","evidence":"verified native readback and correspondence to the original request"}
After an authorized caller verifies an explicit compensating delivery, associate it with the failed original.
The replacement must be delivered; the original failure and receipts remain unchanged. This does not resend or infer recovery from other successful traffic.
Status includes business_recovery; normal authorization applies to both deliveries.

GET /cortex/v1/resources?session_id=optional reports this task's (or a private child session's) actual cgroup memory budget, current usage, and available tiers (light=512m, default=1g, medium=2g, heavy=4g, max=6g).
GET /cortex/v1/context/preview?session_id=... returns reconstructed historical context and its size; current instructions remain separately loaded.
GET /cortex/v1/context/status?session_id=optional reports input_tokens, peak_input_tokens, total_turns,
episode_turns, rebuild_count, snapshot_bytes, snapshot_over_target, superseded_by, active_watches_count, buffered_c2c_count, oldest_buffered_at,
pending_rebuild and recommended_action (none/task_close/phase_cut/lead_handoff).
POST /cortex/v1/context/rebuild {"request_key":"...","session_id":"optional","mode":"task_close","reason":"...","completed":["..."],"active":["..."],"keep_recent_turns":1,"force":false}
schedules at the next model turn, preserving the running one. task_close can skip at low watermarks;
epoch clears prior history and returns 409 with active_watches_present unless forced;
phase_cut clears the prior phase while preserving watches, carrying only explicit goal/deliverables/constraints/active/next_step.
POST /cortex/v1/context/lead-handoff {"request_key":"...","title":"...","brief":"...","channel":"optional"}
opens a clean private Slack lead thread and migrates watches after the root receipt; check the returned delivery status.
Public/semi-public status and rebuild are self-only; status omits identifying metadata.
GET /cortex/v1/context/history?session_id=... returns source-linked continuation decisions; azimuthctl context history --usage joins retained native usage locally.
POST /cortex/v1/memory {"tier":"4g","reason":"task purpose","session_id":"optional"} (or {"target_bytes":total_limit,"reason":"..."} / {"action":"release"}) adjusts or releases this session's (or a private child session's) memory limit directly from the host control plane.
The same shared allocator decides capacity; near-limit workers also request automatically.
GET /cortex/v1/targets?query=...
QQ coordinators: GET /cortex/v1/subthreads returns only the current group's derived
background status and safe milestones. Use QQ merged forward for a requested process card.
Private native QQ owner only: GET /cortex/v1/qq/groups, POST /cortex/v1/qq/groups/preview
{action:"add-group"|"set-mode",group_id:"...",access?,mode?,workspace_slug?,model?},
then POST /cortex/v1/qq/groups/apply {preview_id:"..."} after an independent native
owner message with the preview's confirmation phrase. No direct config mutation.
Subscriptions (current channel/group; selectors do not grant read permission):
GET/POST /cortex/v1/subscriptions, GET/PUT/DELETE /cortex/v1/subscriptions/{id}
JSON options: type (required), source, subject, filters (exact top-level fields),
session_id (defaults to current), mode (queue/steer), busy (queue/drop/skip),
cooldown (seconds), coalesce (drop/merge/replace), once, expires (epoch), mutex.
GET /cortex/v1/help?topic=overview|commands|models|integrate (read-only, current turn).
GET /cortex/v1/history?limit=15&query=...&human_only=true
Options: session_id, cursor, view, query, regex, sender, human_only, include_activity,
after/before/around (Slack ts; QQ message IDs, with ts:<epoch> or ISO time for after/before),
context (neighbors per side, default 0), message_id (one complete message), max_bytes (default 8500; 0 unlimited), full.
Use the returned next_cursor with the same filters; drop around for the older continuation.
Slack coverage describes the scanned window, not a workspace-wide search.
GET /cortex/v1/media?session_id=...&reference=...
Accepts message IDs, <message_id>:<index>, or full context media tokens (including :image:available_by_tool and :forward_node=<path>).
Fetched images are registered for this turn: read the returned path directly, or call cortex_task.input_images and cortex_task.view_image(image_index=...) when using cortex_task MCP.
POST /cortex/v1/operation {"operation":"adapter operation","payload":{...}}
Adapter operations are described below when available for this task's platform.
QQ original-message search/quote use forward.search and forward.quote here, not /send.
Discover schemas with operation=catalog; these operations require an authorized live QQ input.
C2C uses send mode=c2c: a durable target Inbox item. QQ public/semi-public targets
hide the IM push. All channels of the current Slack workspace are treated as
private and retain visible C2C delivery, including native work-thread creation.
For a new Slack work thread, add destination=new_thread and optional title, role, model, harness, and effort. Role rules can also match dispatch_kind and stage. The effort override is available only for c2c new threads and must be supported by the selected model.
Model selectors support effort suffixes, such as 6.3-astra-high or 6.3a-xh. An explicit effort must agree with a selector's suffix, otherwise admission returns conflicting_effort.
For a scheduled new work thread, add effort to the timer spec with destination=new_thread, or use azimuthctl watch timer --new-thread --effort LEVEL.
Target names the receiving channel (or a registered thread used as its template).
Status returns the created target thread and the recipient's consumption state.
History/media stay in their existing source, not a new copy of all messages.

Errors: 401 unknown lease, 410 inactive/expired lease, 403 context access,
404 unknown record, 409 conflicting request.
'''


def create_app(store, delivery, *, authorize=None, run_delivery=True, incident_bridge=None, loaded_generation=None,media_reader=None,session_bindings=None,route_table=None,activity=None,service_config=None,catalog=None):
    """authorize(context,target,operation) may enforce actual task/ingress authority.

    No component-name whitelist substitutes for that context. Private task clients
    remain responsible for acting only within their owner authorization.
    """
    delivery.media_config = service_config or {}
    store.plugin_config = service_config or {}

    async def ledger_write(write):
        if store.path in ('', ':memory:'):
            return write(store)

        def commit():
            from .store import Store
            # The foreground Store is thread-affine. Keep busy-timeout waits
            # in the request worker pool, separate from the health executor.
            with closing(Store(store.path)) as writer:
                writer.plugin_config = store.plugin_config
                return write(writer)

        return await run_in_threadpool(commit)

    async def permitted(lease, target, operation, *, session_id=None):
        from .platform_registry import activate
        surface = activate(target.platform)
        guard = surface.target_guard if surface else None
        blocked = guard(target, operation, route_table) if guard else None
        if blocked:
            raise HTTPException(blocked.get('status', 403), detail={'code': blocked['code']})
        source = store.session(lease['session_id'])
        from .grants import allows, binding
        readonly = operation in {'read', 'discover', 'context_preview', 'resources'}
        if not allows(store, source.session_id, lease.get('task_id'), operation,
                      target=target, readonly=readonly):
            if readonly:
                raise HTTPException(404, detail={'code': 'session_not_found'})
            raise HTTPException(403, detail={'code': 'grant_scope_denied'})
        origin, _, _ = binding(store, source.session_id)
        if origin and readonly:
            source = replace(source, target=Target(origin['platform'], origin['channel'], origin.get('thread')),
                             config={**source.config, 'semi_public': True})
        if lease['context'].get('public'):
            source = replace(source, config={**source.config, 'public': True})
        from .service_auth import coordinator_slack_target, session_target_allowed
        worker = None
        if (operation == 'c2c' and session_id is None and target.thread
                and coordinator_slack_target(source, target)):
            # Resolve an existing durable route only; don't create a binding
            # as a side effect of an authorization check.
            rows = store.db.execute("""SELECT session_id FROM sessions
                WHERE json_extract(data,'$.target.platform')=?
                  AND json_extract(data,'$.target.channel')=?
                  AND json_extract(data,'$.target.thread')=?
                  AND json_extract(data,'$.config.execution_base_session') IS NULL
                  AND coalesce(json_extract(data,'$.config.ephemeral'),0)=0
                LIMIT 2""", (target.platform, target.channel, target.thread)).fetchall()
            if len(rows) == 1:
                worker = store.session(rows[0]['session_id'])
        if not session_target_allowed(service_config or {}, source, target, operation,
                                      session_id, target_session=worker):
            if operation in {'read', 'discover', 'context_preview', 'resources'}:
                raise HTTPException(404, detail={'code': 'session_not_found'})
            raise HTTPException(403, detail={'code': 'public_target_isolation' if source.config.get('public')
                                            else 'semi_public_target_isolation'})
        if authorize:
            result = authorize(lease, target, operation)
            if asyncio.iscoroutine(result):
                result = await result
            if not result:
                if operation in {'read', 'discover', 'context_preview', 'resources'}:
                    raise HTTPException(404, detail={'code': 'session_not_found'})
                raise HTTPException(403, detail={'code': 'task_context_access'})

    @asynccontextmanager
    async def lifespan(app):
        from .egress import OutputProcessor
        from .maintenance import Maintenance
        from .onboarding import config_path
        from .update.scheduler import AutoUpdateScheduler
        config = service_config or {}
        maintenance=Maintenance(store, state_dir=config.get('state_dir'),
                                plugin_config=config,
                                update_scheduler=(AutoUpdateScheduler(config_path(config.get('_config_path') or config.get('config_file')))
                                                  if config and not config.get('checkout') else None))
        maintenance_task=asyncio.create_task(maintenance.run()) if run_delivery else None
        output = OutputProcessor(store)
        formatter = asyncio.create_task(output.run()) if run_delivery else None
        incident_task=asyncio.create_task(incident_bridge.run()) if incident_bridge else None
        task = asyncio.create_task(delivery.run()) if run_delivery else None
        background={'delivery':task,'formatter':formatter,'maintenance':maintenance_task,'incidents':incident_task}
        app.state.background=background;app.state.stopping=False;app.state.started_at=time.time()
        def completed(name,finished):
            if app.state.stopping or finished.cancelled():return
            exc=finished.exception()
            if exc is None:
                return
            # This also supplies evidence when the database that failed the
            # loop cannot record its failure. Never wait for its writer here.
            log.error('Core background loop %s failed', name, exc_info=exc)
            try:
                with without_busy_wait(store.db):
                    store.incident('background:'+name,{'code':'background_loop_failed','detail':str(exc),'loop':name})
            except Exception as ledger_error:
                log.warning('Could not persist background failure for %s: %s', name, ledger_error)
        for name,job in background.items():
            if job:job.add_done_callback(lambda done,label=name:completed(label,done))
        async def drain_background():
            app.state.stopping=True
            delivery.stop.set();delivery.wake.set();output.stop.set();maintenance.stop.set()
            if incident_bridge:incident_bridge.stop.set()
            if task and not task.done():
                # The Message unit has 60s to stop. Leave at least 25s for
                # router suspension, HTTP drain, and lifespan cleanup. Only
                # stop the Outbox on shutdown: its in-flight write and native
                # checkpoints remain in the ledger for the next process.
                _, pending = await asyncio.wait((task,), timeout=_OUTBOX_SHUTDOWN_GRACE)
                if pending:
                    log.warning('Message Outbox drain expired; handing in-flight delivery to recovery')
                    task.cancel()
            await asyncio.gather(*(job for job in background.values() if job is not None),return_exceptions=True)
        app.state.drain_background=drain_background
        try:
            yield
        finally:
            await drain_background()
            await delivery.close()

    app = FastAPI(title='Cortex', version='1', lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        if request.url.path == '/cortex/v1/send' and any(
                tuple(error.get('loc', ())) == ('body', 'effort') for error in exc.errors()):
            return JSONResponse(status_code=422, content={'detail': {'code': 'invalid_effort'}})
        return await request_validation_exception_handler(request, exc)
    from .service_auth import ServiceAuth, service_credential, service_table
    auth_config = service_config or {}
    service_specs = service_table(auth_config)
    producer_scope = host_setting('CORTEX_SCOPED_MESSAGE_PRODUCER') or {}
    scoped_service = producer_scope.get('service')
    paper = service_specs.get(scoped_service)
    paper_identity = None
    if paper is not None:
        # The on-disk allowlist is empty so older generations fail closed.
        # Only the message API with its matching scope checks enables it.
        operations = scoped_message_producer.OPERATIONS if paper.get('operations') == [] else ()
        scoped_paper = {**paper, 'operations': operations}
        auth_config = {**auth_config, 'services': {**service_specs, scoped_service: scoped_paper}}
        paper_identity = ServiceAuth({'services': {scoped_service: {**paper, 'operations': ['identify']}}})
    service_auth = ServiceAuth(auth_config)

    @app.middleware('http')
    async def enforce_scoped_producer_operations(request, call_next):
        # Also cover loopback-only routes that do not call authenticated().
        credential = service_credential(request.headers)
        if paper_identity and credential and not scoped_message_producer.allows_http(request.method, request.url.path):
            try:
                paper_identity.authenticate(credential, '127.0.0.1', operation='identify')
            except PermissionError:
                pass
            else:
                return JSONResponse(status_code=403, content={'detail': {'code': 'companion_operation_forbidden'}})
        return await call_next(request)

    def service_principal(request):
        try:
            route = getattr(request.scope.get('route'), 'path', request.url.path)
            return service_auth.authenticate(service_credential(request.headers), request.client.host if request.client else '',
                                             operation=f'{request.method} {route}')
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': str(exc)}) from exc

    def service_context(principal):
        # A service has one producer identity, not a renewable fake user lease.
        # Keep the original identity so rolling upgrades retain receipts and input keys.
        from .contracts import Session
        sid = 'companion:'+principal.name
        target = Target(**principal.config['default_target'])
        try:store.session(sid)
        except KeyError:
            store.put_session(Session(sid,target,principal.config.get('workspace','/tmp'),
                config={'companion':True,'caller_service':principal.name,'execution_base_session':sid}), default_mode='steer')
        return {'session_id':sid,'task_id':'companion:'+principal.name,
                'caller_service':principal.name,'context':{'default_target':asdict(target)}}

    def authenticated(request, task):
        if service_credential(request.headers) is not None:
            return service_context(service_principal(request))
        return lease(task)

    def _parse_target(raw_target) -> Target:
        if not isinstance(raw_target, dict):
            raise HTTPException(422, detail={'code': 'invalid_target'})
        platform = str(raw_target.get('platform') or '').strip()
        channel = str(raw_target.get('channel') or '').strip()
        if not platform or not channel:
            raise HTTPException(422, detail={'code': 'invalid_target'})
        raw_thread = raw_target.get('thread')
        thread = str(raw_thread).strip() if raw_thread is not None and str(raw_thread).strip() else None
        return Target(platform=platform, channel=channel, thread=thread)

    @app.get('/cortex/v1/service/deliveries')
    async def service_deliveries(request:Request,request_key:str|None=None):
        principal=service_principal(request)
        context=service_context(principal)
        if request_key:
            row=store.db.execute('SELECT delivery_id FROM deliveries WHERE source_session=? AND request_key=?',
                (context['session_id'],request_key)).fetchone()
            if not row:return {'delivery':None}
            value=store.delivery(row[0]);value.pop('parts',None);value.pop('request',None)
            return {'delivery':value}
        counts={row[0]:row[1] for row in store.db.execute('SELECT state,count(*) FROM deliveries WHERE source_session=? GROUP BY state',(context['session_id'],))}
        return {'counts':counts}

    @app.post('/cortex/v1/service/sessions/dispatch',status_code=202)
    async def service_dispatch(request:Request):
        from dataclasses import replace
        from .ingress import Ingress
        from .contracts import IngressContext,MessageRequest
        principal=service_principal(request)
        body=await request.json()
        if not body.get('request_key'):
            raise HTTPException(422,detail={'code':'request_key_required'})
        from .events.http import event_error, fact
        event = fact(principal, body['event'], 'dispatch') if 'event' in body else None
        if event and event['event_id'] != body['request_key']:
            raise HTTPException(422,detail={'code':'event_id_must_match_request_key'})
        ingress=Ingress(store,bindings=session_bindings)
        target=delivery.normalize_target(_parse_target(body.get('target',principal.config['default_target'])))
        if 'bind_receipt' in body:
            # A site producer may bind only the exact private thread proved by
            # its own delivered root. This branch does not enqueue an input.
            allowed = plugin_registry.call(auth_config, 'service_bind_receipt',
                                           store, principal, target, body, default=False)
            if not allowed:
                raise HTTPException(403,detail={'code':'service_receipt_binding_forbidden'})
            try:
                bound = await ingress.resolve(target)
            except KeyError as exc:
                raise HTTPException(404,detail={'code':'session_not_found'}) from exc
            if (bound.target != target or bound.config.get('public') or bound.config.get('semi_public')
                    or not bound.config.get('owner_user_id')):
                raise HTTPException(403,detail={'code':'service_receipt_binding_requires_private_thread'})
            store.put_session(replace(bound,config={**bound.config,'receipt_bound_input':principal.name}))
            return {'state':'bound','session_id':bound.session_id}
        try:session=await ingress.resolve(target,body.get('session_id'))
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if event:
            from .events.subscriptions import current_session
            try:
                session = current_session(store, session.session_id)
            except KeyError as exc:
                raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if session.config.get('public'):
            raise HTTPException(403,detail={'code':'companion_requires_private_work_session'})
        scope=body.get('execution_scope')
        dispatch_policy = {}
        if scope:
            from .execution_scope import execution_session
            dispatch_policy = plugin_registry.call(auth_config, 'service_dispatch_policy',
                principal, session, scope, event, default={}) or {}
            if body.get('require_background') and not dispatch_policy.get('hidden_c2c'):
                raise HTTPException(403, detail={'code':'background_dispatch_not_available'})
            session=execution_session(store,session,scope)
            session=replace(session,config={**session.config,**dispatch_policy,
                                            'companion':True,'caller_service':principal.name})
            store.put_session(session)
        parts=tuple(Part(**p) for p in body.get('parts',[]))
        if not parts:
            raise HTTPException(422,detail={'code':'parts_required'})
        context=IngressContext(source_key='companion:'+principal.name+':'+body['request_key'],
            actor='companion:'+principal.name,kind='c2c',source_context={'caller_service':principal.name,
                'c2c_provenance':'service','source_session':'companion:'+principal.name,
                'execution_scope':scope,'request_key':body['request_key'],
                **({'event_direct_private':True} if event else {})})
        message = MessageRequest(target=target,session_id=session.session_id,parts=parts,mode=body.get('input_mode','queue'))
        if event is None:
            return asdict(await ingress.submit(message,context=context))
        from .events import publish
        try:
            with store.tx():
                item_id = ingress.messages.admit_parts(platform=target.platform, channel=target.channel,
                    thread=target.thread, source_key=context.source_key, parts=parts,
                    mode=message.mode, kind=context.kind, actor=context.actor, session=session,
                    source_context=context.source_context)
                publish(store, **event, existing_item_id=item_id)
        except ValueError as exc:
            raise event_error(exc) from exc
        return {'state': 'accepted' if item_id else 'ignored', 'item_id': item_id,
                'session_id': session.session_id, 'result': None}

    @app.get('/cortex/v1/service/sessions/{session_id}/status')
    async def service_session_status(session_id:str,request:Request,request_key:str|None=None):
        principal=service_principal(request)
        try:session=store.session(session_id)
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        params=[session_id]
        where='session_id=?'
        if request_key:
            where+=' AND source_key=?';params.append('companion:'+principal.name+':'+request_key)
        inputs=[dict(row) for row in store.db.execute('SELECT item_id,state,disposition,turn_id,error,source_key FROM inbox WHERE '+where+' ORDER BY created DESC LIMIT 20',params)]
        turn_ids=[row['turn_id'] for row in inputs if row['turn_id']]
        turns=[dict(row) for row in store.db.execute('SELECT turn_id,state,started,finished,native_session_id,result FROM turns WHERE session_id=? ORDER BY started DESC LIMIT 5',(session_id,)) if not request_key or row['turn_id'] in turn_ids]
        return {'session_id':session_id,'caller_service':principal.name,'target':asdict(session.target),
                'harness':session.harness,'inputs':inputs,'turns':turns,
                'active_turn':dict(store.active_turn(session_id) or {})}

    @app.post('/cortex/v1/service/sessions/{session_id}/interrupt')
    async def service_interrupt(session_id:str,request:Request):
        from .ingress import Ingress
        from .contracts import IngressContext,InterruptTurn
        principal=service_principal(request)
        body=await request.json()
        if 'expected_turn_id' not in body or not body.get('request_key'):
            raise HTTPException(422,detail={'code':'bound_turn_and_request_key_required'})
        try:session=store.session(session_id)
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        result=await Ingress(store,bindings=session_bindings).submit(
            InterruptTurn(target=session.target,session_id=session_id,expected_turn_id=body['expected_turn_id'],force=bool(body.get('force',False))),
            context=IngressContext(source_key='companion-interrupt:'+principal.name+':'+body['request_key'],
                actor='companion:'+principal.name,kind='c2c',source_context={'caller_service':principal.name}))
        return asdict(result)
    if activity is None:
        from .egress.activity import ActivityHub
        activity=ActivityHub()
    app.state.activity=activity

    from .egress.remote_surface import RemoteSurfaceProvider, SurfaceBroker
    from .surface_routes import create_surface_router
    surface_broker = SurfaceBroker(store, delivery)
    delivery.providers.setdefault('surface', RemoteSurfaceProvider(store, surface_broker))
    app.include_router(create_surface_router(store, delivery, auth_config, activity, surface_broker,
                                             bindings=session_bindings, route_table=route_table))

    def local_adapter(request):
        from .admin_auth import is_loopback
        from .egress.activity_auth import HEADER as ACTIVITY_HEADER, authorized as authorized_activity
        if not request.client or not is_loopback(request.client.host):
            raise HTTPException(403, detail={'code': 'local_adapter_required'})
        if not authorized_activity(auth_config, request.headers.get(ACTIVITY_HEADER, '')):
            raise HTTPException(403, detail={'code': 'activity_credential_required'})

    @app.get('/cortex/v1/activity/snapshot')
    async def activity_snapshot(request:Request):
        local_adapter(request)
        return activity.snapshot()

    @app.get('/cortex/v1/activity/stream')
    async def activity_stream(request:Request):
        local_adapter(request)
        async def stream():
            async with activity.subscribe() as queue:
                while not await request.is_disconnected():
                    try:event=await asyncio.wait_for(queue.get(),15)
                    except TimeoutError:
                        yield ': keepalive\n\n';continue
                    if event is None:return
                    # Snapshots/deltas can contain large presentation payloads.
                    # Preserve their bytes and order without serializing a burst
                    # of frames inline on the shared HTTP loop.
                    yield await run_in_threadpool(_sse_frame, event)
        return StreamingResponse(stream(),media_type='text/event-stream',headers={'Cache-Control':'no-cache'})

    def lease(cortex):
        try:
            return store.lease(cortex or '')
        except PermissionError as exc:
            raise HTTPException(401 if str(exc)=='task_lease_unknown' else 410, detail={'code': str(exc)}) from exc

    @app.get('/cortex/v1/update')
    async def update_status(x_cortex_task: str | None = Header(None)):
        from .update.config import Context
        from .update.engine import view
        from .update.im_commands import privacy
        session = store.session(lease(x_cortex_task)['session_id'])
        policy = dict(session.config)
        if route_table is not None:
            from .context_rebuild.control import with_surface_route
            current = with_surface_route(
                session, route_table.context_policy(session.target.platform, session.target.channel),
            ).config
            for field in ('public', 'semi_public'):
                policy[field] = policy.get(field) or current.get(field)
        scope = privacy(policy)
        if scope == 'public':
            raise HTTPException(403, detail={'code': 'unavailable_in_public'})
        cfg = service_config or {}
        try:
            from .onboarding import config_path
            p = config_path(cfg.get('_config_path') or cfg.get('config_file') or (
                Path(store.path).parent / 'config.json' if store.path not in ('', ':memory:') else None))
            return await asyncio.to_thread(lambda: view(Context.load(p), scope))
        except (OSError, ValueError, TypeError):
            raise HTTPException(503, detail={'code': 'update_status_unavailable'}) from None

    from .managed_actions import ManagedActions, managed

    @app.middleware('http')
    async def managed_task_surface(request, call_next):
        # Managed adapters expose just the operation catalog and handler. Old
        # raw API paths remain unchanged for bindings not enrolled in policy.
        token = request.headers.get('X-Cortex-Task')
        if token:
            try:
                caller = store.lease(token)
            except PermissionError:
                caller = None
            if caller and request.method in {'POST','PUT','PATCH','DELETE'}:
                from .grants import binding, task
                sid = caller['session_id']
                grant = task(store, sid)
                _, _, readonly = binding(store, sid)
                endpoint = request.url.path.removeprefix('/cortex')
                if endpoint not in {'/v1/grants/current','/v1/send','/v1/operation'} and (
                        readonly or grant and (grant['status'] == 'revoked' or grant['scope'].get('readonly'))):
                    return JSONResponse(status_code=403, content={'detail': {'code': 'grant_scope_denied'}})
            if caller and (caller['context'].get('origin_lease') or managed(store.session(caller['session_id']))):
                surface = (request.method, request.url.path)
                if surface not in {('POST', '/cortex/v1/operation'), ('GET', '/cortex/v1/help')}:
                    return JSONResponse(status_code=403, content={'detail': {'code': 'task_capability_denied'}})
        return await call_next(request)

    @app.get('/cortex/v1/grants/current')
    @app.get('/v1/grants/current')
    async def current_grants(x_cortex_task: str | None = Header(None)):
        from .grants import binding, standing, task
        from .actor_trust import turn_lineage
        caller = lease(x_cortex_task)
        sid, tid = caller['session_id'], caller['task_id']
        if turn_lineage(store, sid, tid) == 'external':
            raise HTTPException(404, detail={'code': 'grant_not_found'})
        return {'task': task(store, sid), 'standing': standing(store, sid, tid),
                'origin': binding(store, sid)[0]}

    @app.post('/cortex/v1/grants/current')
    @app.post('/v1/grants/current')
    async def update_grant(body: dict, x_cortex_task: str | None = Header(None)):
        from .grants import write_task
        caller = lease(x_cortex_task)
        if set(body) - {'summary', 'scope', 'revoke'} or type(body.get('revoke', False)) is not bool:
            raise HTTPException(422, detail={'code': 'invalid_grant_update'})
        try:
            return write_task(store, caller['session_id'], caller['task_id'], **body)
        except PermissionError as exc:
            raise HTTPException(403, detail={'code': str(exc)}) from None
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from None

    from .events.http import mount as mount_events
    mount_events(app, store, service_principal=service_principal, lease=lease, permitted=permitted, bindings=session_bindings)
    from .platform_registry import adapters
    app.state.live_policy = getattr(delivery, 'live_policy', None)
    for surface in adapters(discover=True):
        if surface.control_plane:
            surface.control_plane(app, store, route_table, lease, permitted, activity)

    @app.get('/health')
    async def health(liveness: bool = False):
        loops={name:not job.done() for name,job in getattr(app.state,'background',{}).items() if job is not None}
        draining=getattr(app.state,'stopping',False)
        identity = {'draining':draining,'service':'cortex','version':__version__,'pid':os.getpid(),
                    'loaded_generation':loaded_generation,'background_loops':loops}
        if liveness:
            # The Watchdog needs a fresh PID and loop status, not the ledger.
            # Keep full /health authoritative for business/incident probes.
            return {'ok':bool(loops) and all(loops.values()), 'health_semantics':'process-liveness', **identity}
        from .message_health import read_health
        started_at=getattr(app.state,'started_at',0)
        if store.path == ':memory:':
            ledger = read_health(store, loops, started_at, draining)
        else:
            # Coalesce probes from the Router, Watchdog and diagnostics; the
            # worker owns its SQLite connection, not the event loop's Store.
            if (sample := getattr(app.state, 'health_sample', None)) is None or sample.done():
                from .message_health import read_health_file
                sample = app.state.health_sample = asyncio.create_task(
                    asyncio.to_thread(read_health_file, store.path, loops, started_at, draining))
            ledger = await asyncio.shield(sample)
        ledger = dict(ledger)
        bridge_health = getattr(incident_bridge, 'health_error', None)
        bridge_error=(bridge_health() if callable(bridge_health) else incident_bridge.error
                      if incident_bridge else getattr(app.state, 'incident_extension_error', None))
        return {'ok':not ledger.get('ledger_unavailable') and not ledger['functional_failures'] and (not incident_bridge or bridge_error is None) and (draining or all(loops.values())),
                **identity, 'health_semantics':'service-availability',
                'incident_bridge':{'configured':incident_bridge is not None or bridge_error is not None,'error':bridge_error,
                                   **({'retrying':True} if getattr(incident_bridge,'retry',None) else {}),
                                   'pending_samples':ledger.pop('pending_samples',None)}, **ledger}

    @app.exception_handler(CortexError)
    async def cortex_error(request, error):
        status = 413 if error.code=='task_transfer_limit' else (400 if error.code=='invalid_media_reference' else 502)
        return JSONResponse(status_code=status, content={'error': error.to_dict()})

    @app.get('/cortex/v1/help')
    async def task_help(topic: str = 'overview', format: Literal['text', 'json'] = 'json',
                        x_cortex_task: str | None = Header(default=None)):
        from .self_help import TOPICS, render, snapshot, topic_name
        context = lease(x_cortex_task)
        session = store.session(context['session_id'])
        topic = topic_name(topic)
        if topic not in TOPICS:
            raise HTTPException(400, detail={'code': 'unknown_help_topic', 'topics': TOPICS})
        # Trust only currently bound native turn inputs. A mixed-speaker turn
        # can ask for generic help, not anyone's private profile or owner controls.
        speakers = store.db.execute(
            "SELECT DISTINCT kind,actor FROM inbox WHERE turn_id=? AND session_id=? AND control IS NULL "
            "AND coalesce(disposition,'')<>'steer_rejected'",
            (context['task_id'], session.session_id),
        ).fetchall()
        actor = speakers[0]['actor'] if len(speakers) == 1 and speakers[0]['kind'] == 'user' else None
        data = await snapshot(store, session, actor=actor, topic=topic, catalog_reader=catalog)
        return PlainTextResponse(render(data)) if format == 'text' else data

    @app.get('/cortex/v1/docs', response_class=PlainTextResponse)
    async def docs(x_cortex_task:str|None=Header(None)):
        text=DOCS
        if x_cortex_task:
            context=lease(x_cortex_task);session=store.session(context['session_id'])
            provider=delivery.providers.get(session.target.platform)
            if provider and hasattr(provider,'task_docs'):text+='\n'+provider.task_docs(session)
        return text

    @app.post('/cortex/v1/operation')
    async def operation(body:OperationBody,x_cortex_task:str|None=Header(None)):
        context=lease(x_cortex_task);session=store.session(context['session_id'])
        if managed(session) or context['context'].get('origin_lease'):
            await permitted(context, session.target, body.operation, session_id=session.session_id)
            adapter = activate(session.target.platform)
            operations = adapter.task_operations(store, session) if adapter and adapter.task_operations else {}
            if adapter and adapter.job_binding:
                from .managed_jobs import job_operations
                operations = {**operations, **job_operations(store, session)}
            if session.config.get('member_preferences') or adapter and adapter.member_preferences:
                from .member_preferences import binding_for, member_operations
                if binding := binding_for(session):
                    operations = {**operations, **member_operations(binding)}
            try:
                controls = getattr(app.state, 'surface_managed_controls', {}).get(session.target.platform, {})
                if body.operation in controls:
                    return await controls[body.operation](x_cortex_task, body.payload)
                actions = ManagedActions(store, getattr(delivery, 'live_policy', None), delivery)
                if body.operation == 'media.read':
                    return await actions.read_media(context, session, body.payload, operations)
                result = actions.invoke(context, session, body.operation, body.payload, operations)
                catalog = getattr(app.state, 'surface_managed_catalogs', {}).get(session.target.platform)
                if catalog and body.operation == 'catalog':
                    result['operations'].extend(await catalog(x_cortex_task))
                return result
            except PermissionError as exc:
                code = str(exc)
                if code not in {'task_policy_unavailable', 'task_lease_inactive', 'task_lease_expired'}:
                    code = 'task_capability_denied'
                raise HTTPException(403, detail={'code': code}) from None
            except ValueError:
                raise HTTPException(422, detail={'code': 'invalid_operation_payload'}) from None
        from .egress.native_quote import FORWARD_DENIED, FORWARD_OPERATIONS
        if body.operation in FORWARD_OPERATIONS and not supports(session.target.platform, 'native_forward'):
            raise HTTPException(403, detail={'code': FORWARD_DENIED})
        await permitted(context,session.target,body.operation,session_id=session.session_id)
        provider=delivery.providers.get(session.target.platform)
        if provider is None or not hasattr(provider,'operation'):
            raise HTTPException(404,detail={'code':'adapter_operation_unavailable'})
        return await provider.operation(context,session,body.operation,body.payload)

    async def bind_c2c(body, context, source, target, request, *, delayed=False):
        template_factory=getattr(session_bindings,'template',None)
        channel_template=(template_factory(Target(target.platform,target.channel))
            if template_factory and supports(target.platform, 'threads') and body.destination=='new_thread' else None)
        if delayed and channel_template and channel_template.config.get('public'):
            raise HTTPException(403, detail={'code': 'public_wakeup_target'})
        if channel_template is not None and channel_template.config.get('public'):
            channel_template=None
        matches=([channel_template] if channel_template else
            store.sessions_at(target, durable=True))
        cutover_route = (route_table.route(target.platform, target.channel)
                         if route_table else None)
        if (not channel_template and session_bindings and
                ((cutover_route or {}).get('workspace_generation') or
                 any(s.config.get('workspace_generation') for s in matches))):
            binding = session_bindings.resolve(target)
            matches = [binding] if binding else []
            if binding:
                request.update(target_session=binding.session_id, source_turn_id=context['task_id'])
        # Core-created threads already own their exact binding;
        # the legacy router may only know the channel session.
        if not matches and session_bindings and supports(target.platform, 'threads'):
            session_bindings.resolve(target)
            matches=store.sessions_at(target, durable=True)
        matches = behavior(target.platform, 'c2c_matches', store, source, target, body, matches,
                           bool(scoped_service and context.get('caller_service') == scoped_service),
                           default=matches)
        if len(matches)!=1:
            raise HTTPException(409,detail={'code':'c2c_target_session_not_unique_or_public'})
        if delayed:
            base = matches[0]
            if base.config.get('public'):
                raise HTTPException(403, detail={'code': 'public_wakeup_target'})
            error = behavior(target.platform, 'new_thread_error', base)
            if error:
                raise HTTPException(422, detail={'code': error})
        if body.destination=='new_thread':
            if channel_template:
                request['channel_binding']={'target':asdict(channel_template.target),'workspace':channel_template.workspace}
            else:
                request['template_session']=matches[0].session_id
            from .model_selection import resolve_spawn_choice, default_choice
            from .model_roles import as_choice, resolve_effective_model, route_entry, spawn_role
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

    async def submit(body, context):
        from .egress.native_quote import native_quote_prefix
        if (native_quote_prefix(body.request_key)
                or body.request_key.startswith(('lead-handoff:', 'lead-handoff-guide:', 'lead-handoff-human:', 'wakeup-timer:'))
                or any(native_quote_prefix(p.source) for p in body.parts)):
            raise HTTPException(422, detail={'code': 'internal_output_fields_forbidden'})
        source=store.session(context['session_id'])
        origin=Target(**context['context']['default_target']) if context['context'].get('default_target') else source.target
        target=delivery.normalize_target(Target(**body.target.model_dump()) if body.target else origin)
        await permitted(context,target,body.mode)
        try:
            root_policy = {}
            if body.mode == 'c2c' and not target.thread and body.destination == 'existing':
                root_policy = behavior(target.platform, 'c2c_root_policy', store,
                                       session_bindings, source, target, default={}) or {}
            coordinator_child = root_policy.get('child', False)
            if root_policy.get('new_thread'):
                prior=store.db.execute('SELECT request FROM deliveries WHERE source_session=? AND request_key=?',
                    (context['session_id'],body.request_key)).fetchone()
                prior_request=json.loads(prior['request'] or '{}') if prior is not None else None
                if prior is None or (isinstance(prior_request,dict) and prior_request.get('destination')=='new_thread'):
                    body=body.model_copy(update={'destination':'new_thread'})
            elif body.title.strip() and body.destination=='existing' and not coordinator_child:
                prior=store.db.execute('SELECT request FROM deliveries WHERE source_session=? AND request_key=?',
                    (context['session_id'],body.request_key)).fetchone()
                prior_request=json.loads(prior['request'] or '{}') if prior is not None else None
                if prior is not None and isinstance(prior_request,dict) and prior_request.get('destination')!='new_thread':
                    pass
                elif (body.mode in {'display','c2c'} and supports(target.platform, 'threads')
                      and not target.thread and not body.replace_message_id and not body.reply_to_message_id):
                    body=body.model_copy(update={'destination':'new_thread'})
                else:
                    raise HTTPException(422,detail={'code':'title_requires_new_thread'})
            parts=tuple(Part(**p.model_dump()) for p in body.parts)
            original=[asdict(p) for p in parts]
            request={'original_parts':original,'source_turn_id':context['task_id']}
            if context.get('caller_service'):request['caller_service']=context['caller_service']
            if body.source_label.strip():request['source_label']=body.source_label.strip()
            if body.platform_options:request['platform_options']=body.platform_options
            if any(getattr(body, key) is not None for key in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage')) and (body.destination!='new_thread' or body.mode!='c2c'):
                raise HTTPException(422,detail={'code':'model_selection_requires_new_thread'})
            if body.effort is not None:
                from .model_selection import normalize_effort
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
            elif behavior(target.platform, 'implicit_reply', body, target, parts):
                request['reply_to_message_id']=str(target.thread).strip()
                request['implicit_reply_to']=True
            if body.destination=='new_thread':
                if body.mode not in {'c2c','display'} or not supports(target.platform, 'threads'):
                    raise HTTPException(422,detail={'code':'new_thread_requires_slack_c2c'})
                request={**request,'destination':'new_thread','requested_target':asdict(target),
                         'title':body.title,'original_parts':original,'source_turn_id':context['task_id']}
                for field in ('model', 'harness', 'effort', 'role', 'dispatch_kind', 'stage'):
                    if (value := getattr(body, field)) is not None:
                        request[field] = value
            request.update(wake=body.wake, display=body.display, coalesce_key=body.coalesce_key)
            if body.narrow:
                if body.mode != 'c2c':
                    raise ValueError('narrow_requires_c2c')
                request['narrow'] = body.narrow
            from .passive_c2c import validate_options
            validate_options(body.mode, request)
            existing=Egress(store).resolve_retry(context['session_id'],body.request_key,
                target if body.target else None,parts,mode=body.mode,request=request,
                normalize_target=delivery.normalize_target)
            if existing:
                delivery_id=existing
            else:
                file_scope, file_authority = delivery.media_authority(
                    source, 'public' if context['context'].get('public') else None)
                if file_scope:
                    request['restrict_workspace_files'] = file_scope
                for part in parts:
                    if part.kind != 'diff':
                        for media_path in part_media_paths(part):
                            path = Path(media_path)
                            if not path.is_absolute() or (not file_authority and not path.is_file()):
                                raise ValueError('file path must name an existing absolute regular file')
                            if file_authority:
                                from .files.authority import FileError, source_file
                                try:
                                    with source_file(file_authority, path):
                                        pass
                                except FileError as exc:
                                    raise HTTPException(exc.status, detail={'code': exc.code}) from None
                if body.mode=='c2c':
                    recipient = await bind_c2c(body, context, source, target, request)
                    if body.wake == 'next_turn':
                        request['target_session'] = recipient.session_id
                # All message types use the same durable Outbox. Formatting is
                # background work as well; no renderer can hold a file POST open.
                delivery_id=await ledger_write(lambda writer: Egress(writer).send(
                    context['session_id'],body.request_key,target,parts,mode=body.mode,
                    request=request,source_target=origin,prepared=False))
        except ValueError as exc:
            raise HTTPException(409 if 'request_key' in str(exc) else 422,detail={'code':str(exc)}) from exc
        delivery.wake.set();row=store.delivery(delivery_id)
        result = {'delivery_id':delivery_id,'state':row['state'],'status_url':f'/cortex/v1/status/{delivery_id}'}
        if body.mode == 'c2c':
            stored_request = json.loads(row['request'] or '{}')
            result['c2c_provenance'] = stored_request.get('c2c_provenance') if isinstance(stored_request, dict) else None
        return result

    @app.post('/cortex/v1/send', status_code=202)
    async def send(body:SendBody, request:Request, x_cortex_task:str|None=Header(None)):
        context = authenticated(request, x_cortex_task)
        target = Target(**body.target.model_dump()) if body.target else store.session(context['session_id']).target
        try:
            options = validate_surface_send_options(body, target)
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from exc
        body = body.model_copy(update={'platform_options': options})
        if scoped_service and context.get('caller_service') == scoped_service:
            if not scoped_message_producer.allows_send(body, **producer_scope):
                raise HTTPException(403, detail={'code': producer_scope.get('denied_code', 'scoped_message_forbidden')})
            return await submit(body, context)
        from .service_auth import restricted_c2c_allowed
        scope = service_specs.get(context.get('caller_service'), {}).get('restricted_c2c')
        if scope is not None and not restricted_c2c_allowed(scope, body, target):
            raise HTTPException(403, detail={'code': 'restricted_service_c2c_forbidden'})
        for select_context in send_context_callbacks:
            context = await select_context(site_api, body, context)
        return await submit(body, context)

    @app.post('/cortex/v1/capability-failure', status_code=202)
    async def capability_failure(request:Request,x_cortex_task:str|None=Header(None)):
        # Task-bound managed wrappers report only their local capability contract.
        # Identity comes from the lease, never a caller-supplied session/turn.
        from ipaddress import ip_address
        from urllib.parse import urlsplit
        context=lease(x_cortex_task)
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

    async def visible(delivery_id, context):
        try:
            row = store.delivery(delivery_id)
        except KeyError as exc:
            raise HTTPException(404, detail={'code':'delivery_not_found'}) from exc
        if ((context.get('caller_service') == (scoped_service or '') or
             'restricted_c2c' in service_specs.get(context.get('caller_service'), {}))
                and row['source_session'] != context['session_id']):
            raise HTTPException(404, detail={'code':'delivery_not_found'})
        from .egress.native_quote import native_quote_prefix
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
        source = store.session(context['session_id'])
        original = store.session(row['source_session'])
        if source.session_id != original.session_id:
            try:
                await permitted(context, original.target, 'status', session_id=original.session_id)
            except HTTPException as exc:
                if (source.config.get('public') or source.config.get('semi_public')
                        or context['context'].get('public')):
                    raise HTTPException(404, detail={'code': 'delivery_not_found'}) from exc
                raise
        return row

    @app.get('/cortex/v1/status/{delivery_id}')
    async def status(delivery_id:str, request:Request, version:int|None=None, wait:float=0,
                     x_cortex_task:str|None=Header(None)):
        context = authenticated(request,x_cortex_task)
        row = await visible(delivery_id, context)
        deadline = time.monotonic() + min(max(wait,0),30)
        while version == row['version'] and row['state'] not in {'delivered','delivery_failed'} and time.monotonic()<deadline:
            await asyncio.sleep(.1)
            authenticated(request,x_cortex_task)
            row = store.delivery(delivery_id)
        from .egress.native_quote import native_quote_prefix
        if wait > 0 and native_quote_prefix(row['request_key']):
            row = await visible(delivery_id, authenticated(request,x_cortex_task))
        recovery_request=json.loads(row['request']) if row.get('request') else None
        if isinstance(recovery_request,dict):
            if recovery_request.get('business_recovery'):
                row['business_recovery']=recovery_request['business_recovery']
            if recovery_request.get('target_session'):
                row['target_session']=recovery_request['target_session']
        row.pop('parts'); row.pop('request',None)  # paths belong to the producer; receipts carry the result.
        if row['target_item']:
            item=store.db.execute('SELECT state,disposition FROM inbox WHERE item_id=?',(row['target_item'],)).fetchone()
            row['target_consumption']=dict(item) if item else None
        row['retry_after']=max(0,row['due']-time.time()) if row['state'] in {'retrying','delivery_unknown'} else 2
        return row

    @app.post('/cortex/v1/retry/{delivery_id}',status_code=202)
    async def retry(delivery_id:str,request:Request,x_cortex_task:str|None=Header(None)):
        context=authenticated(request,x_cortex_task); await visible(delivery_id,context)
        if not await ledger_write(lambda writer: writer.retry_delivery(delivery_id)):
            raise HTTPException(409,detail={'code':'delivery_not_retryable_in_current_state'})
        delivery.wake.set()
        return {'delivery_id':delivery_id,'state':'delivery_unknown'}

    @app.post('/cortex/v1/recovery/{delivery_id}')
    async def recovery(delivery_id:str,body:DeliveryRecoveryBody,request:Request,
                       x_cortex_task:str|None=Header(None)):
        context=authenticated(request,x_cortex_task)
        original=await visible(delivery_id,context)
        replacement=await visible(body.replacement_delivery_id,context)
        await permitted(context,delivery.normalize_target(Target(**original['target'])),'recovery')
        await permitted(context,delivery.normalize_target(Target(**replacement['target'])),'recovery')
        try:
            result=await ledger_write(lambda writer: Egress(writer).recover_by(
                delivery_id,body.replacement_delivery_id,body.evidence))
        except ValueError as exc:raise HTTPException(409,detail=str(exc)) from exc
        return {'delivery_id':delivery_id,'state':original['state'],'business_recovery':result}

    async def context_session(sid, token, operation):
        context=lease(token)
        try:session=store.session(sid or context['session_id'])
        except KeyError as exc:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        await permitted(context,session.target,operation,session_id=session.session_id)
        return session

    @app.get('/cortex/v1/context/preview')
    async def context_preview(session_id:str|None=None,x_cortex_task:str|None=Header(None)):
        from .context_rebuild import projection, policy
        session=await context_session(session_id,x_cortex_task,'context_preview')
        body,sizes=await projection(session,store.path)
        family,threshold,enabled=policy(session)
        return {'session_id':session.session_id,'context':body,**sizes,
                'family':family,'threshold_seconds':threshold,'automatic_enabled':enabled}

    async def context_control_session(sid, token, operation):
        ctx = lease(token)
        source = store.session(ctx['session_id'])
        restricted = bool(source.config.get('public') or source.config.get('semi_public'))
        if restricted and sid is not None and sid != source.session_id:
            # Deny before lookup, including nonexistent IDs.
            raise HTTPException(403, detail={'code': 'context_session_isolation'})
        target = await context_session(sid, token, operation)
        if route_table is not None:
            from .context_rebuild.control import with_surface_route
            target = with_surface_route(
                target, route_table.context_policy(target.target.platform, target.target.channel),
            )
        return target, restricted

    @app.get('/cortex/v1/context/status')
    async def context_status(session_id: str | None = None, x_cortex_task: str | None = Header(None)):
        from .context_rebuild.control import is_context_exempt, status
        session, restricted = await context_control_session(session_id, x_cortex_task, 'context_status')
        if is_context_exempt(session):
            raise HTTPException(409, detail={'code': 'context_control_unavailable'})
        ctx = lease(x_cortex_task)
        turn_id = ctx['task_id'] if ctx['session_id'] == session.session_id else None
        include_provenance = not restricted
        if include_provenance:
            from .actor_trust import classify_c2c_provenance
            include_provenance = classify_c2c_provenance(store, ctx['session_id'], source_turn_id=ctx['task_id'],
                                                         current_only=True) != 'collaborator'
        result, _ = await status(store, session, include_provenance=include_provenance, source_turn_id=turn_id)
        if include_provenance:
            from .spin_guard import projection
            spin = projection(store.active_turn(session.session_id))
            if spin:
                result['worker_spin_guard'] = spin
        if restricted:
            return {k: result[k] for k in ('input_tokens', 'peak_input_tokens', 'turns_since_reset',
                     'active_watches_count', 'pending_rebuild', 'recommended_action')}
        return result

    @app.post('/cortex/v1/context/lead-handoff', status_code=202)
    async def lead_handoff(body: LeadHandoffBody, x_cortex_task: str | None = Header(None)):
        from .context_rebuild.control import is_context_exempt
        from .lead_handoff import enqueue, existing_delivery
        from .model_selection import default_choice, resolve_source_model_choice, resolve_spawn_choice
        from .model_roles import spawn_role
        ctx = lease(x_cortex_task)
        source = store.session(ctx['session_id'])
        if (not supports(source.target.platform, 'lead_handoff') or not source.target.thread or is_context_exempt(source)
                or any(source.config.get(k) for k in ('public', 'semi_public', 'ephemeral', 'observation'))):
            raise HTTPException(409, detail={'code': 'lead_handoff_unavailable'})
        target = delivery.normalize_target(Target(source.target.platform, body.channel or source.target.channel))
        await permitted(ctx, target, 'c2c')
        cross = target.channel != source.target.channel
        template = session_bindings.template(target) if cross and session_bindings else source if not cross else None
        route = route_table.context_policy(target.platform, target.channel) if route_table else {}
        if (template is None or template.workspace != source.workspace or route.get('disabled')
                or any(template.config.get(k) or route.get(k)
                       for k in ('public', 'semi_public', 'ephemeral', 'observation'))):
            raise HTTPException(409, detail={'code': 'lead_handoff_target_unavailable'})
        try:
            did = existing_delivery(store, source.session_id, body.request_key, stage=body.stage)
            if did is None:
                choice = default_choice(store, template, target) if cross else resolve_source_model_choice(store, source)
                role = spawn_role(route_table.data if route_table else {}, source.target, target,
                                  kind='handoff', stage=body.stage)
                if role:
                    choice = await resolve_spawn_choice(store, template, target=target,
                                                        model='role:' + role, catalog=catalog)
                did = enqueue(store, source, target, body.request_key, body.title, body.brief,
                              template=template, choice=choice, channel_binding=cross, stage=body.stage,
                              source_turn_id=ctx['task_id'], caller_service=ctx.get('caller_service'))
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from exc
        except CortexError as exc:
            detail = {'code': exc.code}
            if exc.code == 'already_superseded':
                detail['url'] = exc.to_dict()['detail']
            raise HTTPException(409, detail=detail) from exc
        delivery.wake.set()
        result = store.delivery(did)
        bound = json.loads(result.get('request') or '{}')
        return {'delivery_id': did, 'state': result['state'], 'target': result['target'],
                'new_session_id': bound.get('target_session'), 'status_url': f'/cortex/v1/status/{did}'}

    @app.post('/cortex/v1/context/rebuild')
    async def context_rebuild(body: ContextRebuildBody, x_cortex_task: str | None = Header(None)):
        from .context_rebuild import request_rebuild
        from .context_rebuild.control import is_context_exempt, managed, status
        session, restricted = await context_control_session(body.session_id, x_cortex_task, 'context_rebuild')
        if is_context_exempt(session):
            raise HTTPException(409, detail={'code': 'context_control_unavailable'})
        legacy = not (body.model_fields_set & {'mode', 'completed', 'active', 'keep_recent_turns',
                                               'goal', 'deliverables', 'constraints', 'next_step'})
        intent = {}
        watermarks = None
        if not legacy:
            if not managed(session):
                raise HTTPException(409, detail={'code': 'context_control_unavailable'})
            intent = {**body.model_dump(exclude={'request_key', 'session_id'}), 'mode': body.mode or 'task_close'}
            if intent['mode'] != 'phase_cut' and intent['reason'] is None:
                intent['reason'] = 'task_completed'
            if intent['mode'] == 'task_close' and not body.force:
                usage, first = await status(store, session)
                watermarks = session.native_session_id, usage['input_tokens'], first
        result = request_rebuild(store, session.session_id, body.request_key, intent=intent, watermarks=watermarks)
        if result['state'] == 'conflict':
            raise HTTPException(409, detail={'code': result['code']})
        if restricted:
            result.pop('native_session_id', None)
        return result

    @app.get('/cortex/v1/context/history')
    async def context_history(session_id:str|None=None,since:float|None=None,x_cortex_task:str|None=Header(None)):
        from .context_rebuild.report import rows
        session=await context_session(session_id,x_cortex_task,'context_history')
        return {'records':rows(store.path,session.session_id,since)}

    @app.get('/cortex/v1/resources')
    async def resources(session_id:str|None=None,x_cortex_task:str|None=Header(None)):
        from .resources import host_session_resources_status
        ctx=lease(x_cortex_task)
        if session_id and session_id!=ctx['session_id']:
            target_session=await context_session(session_id,x_cortex_task,'resources')
            if target_session.config.get('public'):
                raise HTTPException(403,detail={'code':'public_target_isolation'})
        return await host_session_resources_status(store,ctx,session_id)

    @app.post('/cortex/v1/memory')
    async def memory(request:Request,x_cortex_task:str|None=Header(None)):
        from .resources import host_session_memory_mutate
        from .runtime.budget_domain import parse_memory_target, policy as budget_policy
        ctx=lease(x_cortex_task)
        body=await request.json()
        if not isinstance(body,dict):
            raise HTTPException(422,detail={'code':'invalid_memory_target'})
        target_sid=body.get('session_id')
        if target_sid is not None and (not isinstance(target_sid,str) or not target_sid.strip()):
            raise HTTPException(422,detail={'code':'invalid_session_id'})
        target_sid=target_sid.strip() if isinstance(target_sid,str) else None
        if target_sid and target_sid!=ctx['session_id']:
            target_session=await context_session(target_sid,x_cortex_task,'memory')
            if target_session.config.get('public'):
                raise HTTPException(403,detail={'code':'public_target_isolation'})
        action=str(body.get('action') or '').strip().lower()
        tier=body.get('tier')
        target_bytes=body.get('target_bytes')
        if action=='release' or (isinstance(tier,str) and tier.strip().lower()=='release') or (isinstance(target_bytes,str) and target_bytes.strip().lower()=='release'):
            return await host_session_memory_mutate(store,ctx,target_session_id=target_sid,action='release',reason=str(body.get('reason') or ''))
        raw_target=tier if tier is not None else target_bytes
        if raw_target is None:
            raise HTTPException(422,detail={'code':'invalid_memory_target'})
        try:
            cfg=budget_policy()
        except Exception:
            cfg=None
        try:
            resolved_bytes=parse_memory_target(raw_target,cfg)
        except ValueError as exc:
            raise HTTPException(422,detail={'code':'invalid_memory_target','detail':str(exc)})
        return await host_session_memory_mutate(
            store,
            ctx,
            target_session_id=target_sid,
            target_bytes=resolved_bytes,
            tier=str(tier) if tier is not None else None,
            reason=str(body.get('reason') or ''),
        )

    async def _resolve_wakeup_session(context, requested_sid: str | None, operation: str = 'wakeups'):
        sid = requested_sid.strip() if isinstance(requested_sid, str) and requested_sid.strip() else None
        if sid is None:
            if str(context['session_id']).startswith('companion:'):
                raise HTTPException(422, detail={'code': 'session_id_required_for_companion'})
            sid = context['session_id']
        try:
            target_session = store.session(sid)
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        if sid != context['session_id']:
            try:
                await permitted(context, target_session.target, operation, session_id=sid)
            except HTTPException as exc:
                raise HTTPException(404, detail={'code': 'session_not_found'}) from exc
        if target_session.config.get('public'):
            # Unauthorized cross-session sources were already masked above.
            raise HTTPException(403, detail={'code': 'wakeup_requires_private_work_session'})
        return target_session

    def require_wakeup_key(principal, key):
        prefixes = principal.config.get('wakeup_prefixes') if principal else None
        if prefixes is not None and (not isinstance(key, str) or not any(
                key.startswith(prefix) and len(key) > len(prefix) for prefix in prefixes)):
            raise HTTPException(403, detail={'code':'companion_wakeup_key_forbidden'})

    async def plan_thread_timer(ctx, session, body, spec):
        from unicodedata import category
        from .wakeups import prepare_thread_timer
        source = store.session(ctx['session_id'])
        if source.config.get('public'):
            raise HTTPException(403, detail={'code': 'wakeup_requires_private_work_session'})
        raw_title = spec.get('title') or ''
        if not isinstance(raw_title, str):
            raise ValueError('invalid_timer_title')
        title = ' '.join(''.join(' ' if category(ch).startswith('C') else ch
                                 for ch in raw_title).split())[:200]
        effort = spec.get('effort')
        if effort is not None:
            from .model_selection import normalize_effort
            effort = normalize_effort(effort)
        out = SendBody(
            request_key=str(body.get('request_key') or ''), parts=[{'kind':'text', 'text':str(spec.get('message') or '')}],
            mode='c2c', destination='new_thread', title=title, target=spec.get('target'),
            model=spec.get('model'), harness=spec.get('harness'), effort=effort,
        )
        if out.target and out.target.thread:
            raise ValueError('new_thread_requires_channel_target')
        # Explicitly normalise the channel address before running the same
        # source, target and service checks as immediate C2C.
        default = ctx['context'].get('default_target') if session.session_id == source.session_id else None
        origin = Target(**default) if default else session.target
        target = delivery.normalize_target(Target(out.target.platform, out.target.channel) if out.target
                                           else Target(origin.platform, origin.channel))
        if not supports(target.platform, 'threads') or target.platform not in delivery.providers or not target.channel:
            raise ValueError('unsupported_new_thread_target')
        if ctx.get('caller_service') and (ctx['caller_service'] == scoped_service or
                plugin_registry.call(auth_config, 'deny_thread_timer', ctx, default=False)):
            raise HTTPException(403, detail={'code': 'scoped_message_forbidden'})
        from .service_auth import restricted_c2c_allowed
        scope = service_specs.get(ctx.get('caller_service'), {}).get('restricted_c2c')
        if scope is not None and not restricted_c2c_allowed(scope, out, target):
            raise HTTPException(403, detail={'code': 'restricted_service_c2c_forbidden'})
        await permitted(ctx, target, 'c2c')
        request = {'destination': 'new_thread', 'title': title}
        for name in ('model', 'harness', 'effort'):
            if (value := getattr(out, name)) is not None:
                request[name] = value
        base = await bind_c2c(out, ctx, source, target, request, delayed=True)
        same_workspace = spec.get('same_workspace', False)
        if not isinstance(same_workspace, bool) or ('workspace' in spec and not same_workspace):
            raise ValueError('invalid_same_workspace')
        return prepare_thread_timer(store, source, base, target, request, ctx, spec.get('brief_path'),
                                    same_workspace=same_workspace, workspace=spec.get('workspace'))

    @app.post('/cortex/v1/wakeups', status_code=201)
    async def create_wakeup(
        request: Request,
        x_cortex_task: str | None = Header(None),
    ):
        from .wakeups import arm_wakeup
        principal = service_principal(request) if service_credential(request.headers) is not None else None
        ctx = service_context(principal) if principal else lease(x_cortex_task)
        body = await request.json()
        if not isinstance(body, dict):
            raise HTTPException(422, detail={'code': 'invalid_wakeup_body'})
        require_wakeup_key(principal, body.get('request_key'))
        kind = str(body.get('kind') or '').strip()
        spec = body.get('spec') if isinstance(body.get('spec'), dict) else {}
        if principal and 'wakeup_kinds' in principal.config and kind not in principal.config['wakeup_kinds']:
            raise HTTPException(403, detail={'code':'companion_wakeup_kind_forbidden'})
        if kind == 'event' and not principal:
            raise HTTPException(403, detail={'code':'event_principal_required'})
        requested_sid = body.get('session_id')
        if (kind == 'timer' and ('interval_seconds' in spec or spec.get('max_fires', 1) != 1)
                and isinstance(requested_sid, str) and requested_sid.strip() not in {'', ctx['session_id']}):
            raise HTTPException(422, detail={'code': 'bound_target_unavailable'})
        target_session = await _resolve_wakeup_session(ctx, requested_sid, 'send')
        if kind == 'event':
            from .events.http import event_error, fact
            from .events.immediate import admit
            from .events.subscriptions import current_session
            event = fact(principal, body.get('event'), 'wakeup')
            try:
                target_session = current_session(store, target_session.session_id)
            except KeyError as exc:
                raise HTTPException(404, detail={'code':'session_not_found'}) from exc
            if target_session.config.get('public'):
                raise HTTPException(403, detail={'code':'wakeup_requires_private_work_session'})
            def immediate(writer, mutate):
                return admit(writer, target_session, request_key=body.get('request_key'),
                             generation=body.get('idempotency_token'), spec=spec, event=event,
                             replace=bool(body.get('replace', True)), modify_existing=mutate)
            try:
                if principal.config.get('revisioned_wakeups') is True:
                    from .wakeup_progress import apply
                    if event['event_id'] != body.get('idempotency_token'):
                        raise ValueError('event_generation_must_match_event_id')
                    return await ledger_write(lambda writer: apply(
                                 writer, session_id=target_session.session_id, request_key=body.get('request_key'),
                                 revision=body.get('source_revision'), operation_id=body.get('idempotency_token'),
                                 perform=lambda mutate: immediate(writer, mutate), independent=True))
                return await ledger_write(lambda writer: immediate(writer, True))
            except ValueError as exc:
                raise event_error(exc) from exc
        if kind == 'child_session':
            watch_sid = str(spec.get('watch_session') or '').strip()
            if not watch_sid:
                raise HTTPException(422, detail={'code': 'invalid_watch_session'})
            try:
                child_session = store.session(watch_sid)
            except KeyError as exc:
                candidate_sid = behavior(target_session.target.platform, 'child_session_id',
                                         target_session.target, watch_sid, default=watch_sid)
                if candidate_sid != watch_sid:
                    try:
                        child_session = store.session(candidate_sid)
                        watch_sid = candidate_sid
                        spec = {**spec, 'watch_session': watch_sid}
                    except KeyError:
                        raise HTTPException(404, detail={'code': 'watch_session_not_found'}) from exc
                else:
                    raise HTTPException(404, detail={'code': 'watch_session_not_found'}) from exc
            from .service_auth import coordinator_slack_target, coordinator_slack_worker
            caller = store.session(ctx['session_id'])
            direct_child = child_session.config.get('c2c_parent_session_id') == target_session.session_id
            linked_worker = (caller.session_id == target_session.session_id
                             and coordinator_slack_worker(caller, child_session))
            if coordinator_slack_target(caller, child_session.target):
                # Even a direct Slack child of the coordinator must carry the
                # durable worker marker. Don't widen the general status route.
                direct_child = False
            public_caller = caller.config.get('public') or ctx['context'].get('public')
            if watch_sid != caller.session_id and (public_caller or not (direct_child or linked_worker)):
                try:
                    await permitted(ctx, child_session.target, 'status', session_id=watch_sid)
                except HTTPException as exc:
                    if public_caller:
                        raise HTTPException(404, detail={'code': 'watch_session_not_found'}) from exc
                    raise
        thread_plan = None
        if kind == 'timer' and spec.get('destination') == 'new_thread':
            try:
                thread_plan = await plan_thread_timer(ctx, target_session, body, spec)
            except ValidationError as exc:
                raise HTTPException(422, detail={'code': 'invalid_new_thread_timer_fields'}) from exc
            except ValueError as exc:
                from .events.http import event_error
                raise event_error(exc) from exc
        def arm(writer):
            return arm_wakeup(
                writer,
                target_session.session_id,
                request_key=body.get('request_key', ''),
                kind=kind,
                spec=spec,
                replace_existing=bool(body.get('replace', thread_plan is None)),
                idempotency_token=body.get('idempotency_token'),
                thread_plan=thread_plan,
                replace_wakeup_id=body.get('replace_wakeup_id'),
            )
        try:
            if principal and principal.config.get('revisioned_wakeups') is True:
                from .wakeup_progress import apply
                return await ledger_write(lambda writer: apply(
                    writer, session_id=target_session.session_id, request_key=body.get('request_key'),
                    revision=body.get('source_revision'), operation_id=body.get('idempotency_token'),
                    perform=lambda _mutate: arm(writer)))
            return await ledger_write(arm)
        except ValueError as exc:
            from .events.http import event_error
            raise event_error(exc) from exc

    @app.get('/cortex/v1/sessions/related')
    async def related_sessions(
        mission_id: str | None = None,
        parent_session_id: str | None = None,
        x_cortex_task: str | None = Header(None),
    ):
        context = lease(x_cortex_task)
        try:
            candidates = store.related_sessions(mission_id=mission_id, parent_session_id=parent_session_id)
        except ValueError as exc:
            raise HTTPException(422, detail={'code': str(exc)}) from exc
        sessions = []
        for session in candidates:
            sid = session.session_id
            try:
                await permitted(context, session.target, 'read', session_id=sid)
            except HTTPException as exc:
                if exc.status_code in {403, 404}:
                    continue
                raise
            active = store.active_turn(sid)
            watches = []
            try:
                await _resolve_wakeup_session(context, sid, 'status')
            except HTTPException as exc:
                if exc.status_code not in {403, 404}:
                    raise
            else:
                watches = [dict(row) for row in store.db.execute(
                    "SELECT wakeup_id,kind,state,due_at FROM wakeups WHERE session_id=? AND state='armed' "
                    "ORDER BY due_at,wakeup_id", (sid,),
                )]
            sessions.append({'session_id': sid, 'session_role': session.session_role,
                             'mission_id': session.mission_id, 'execution_phase': session.execution_phase,
                             'parent_session_id': session.config.get('parent_session_id'),
                             'active_turn': ({key: active[key] for key in ('turn_id', 'state', 'started')}
                                             if active is not None else None),
                             'wakeups': watches})
        return {'sessions': sessions}

    @app.get('/cortex/v1/wakeups')
    async def get_wakeups(
        request: Request,
        session_id: str | None = None,
        active_only: bool = True,
        limit: int = 100,
        wakeup_id: str | None = None,
        x_cortex_task: str | None = Header(None),
    ):
        from .wakeups import list_wakeups, received_wakeup, row_to_wakeup_dict
        ctx = authenticated(request, x_cortex_task)
        target_session = await _resolve_wakeup_session(ctx, session_id, 'status')
        sid = target_session.session_id
        if wakeup_id is not None:
            row = store.db.execute(
                'SELECT * FROM wakeups WHERE session_id=? AND wakeup_id=?', (sid, wakeup_id),
            ).fetchone()
            watches = [row_to_wakeup_dict(row)] if row and (not active_only or row['state'] == 'armed') else []
        else:
            watches = list_wakeups(store, sid, active_only=active_only, limit=limit)
        result = {'session_id': sid, 'wakeups': watches}
        if sid == ctx['session_id'] and not ctx.get('caller_service'):
            receipt, _ = received_wakeup(store, target_session)
            if receipt is not None:
                result['origin_wakeup'] = receipt
        return result

    @app.get('/cortex/v1/wakeups/origin/brief')
    async def get_wakeup_brief(x_cortex_task: str | None = Header(None)):
        from .wakeups import received_wakeup
        session = store.session(lease(x_cortex_task)['session_id'])
        receipt, brief = received_wakeup(store, session, with_brief=True)
        if receipt is None or brief is None or session.config.get('public'):
            raise HTTPException(404, detail={'code': 'wakeup_brief_not_found'})
        return {'origin_wakeup': receipt, 'document': brief}

    @app.delete('/cortex/v1/wakeups/{key_or_id:path}')
    async def delete_wakeup(
        key_or_id: str,
        request: Request,
        session_id: str | None = None,
        source_revision: int | None = None,
        operation_id: str | None = None,
        x_cortex_task: str | None = Header(None),
    ):
        from .wakeups import cancel_wakeup
        principal = service_principal(request) if service_credential(request.headers) is not None else None
        ctx = service_context(principal) if principal else lease(x_cortex_task)
        require_wakeup_key(principal, key_or_id)
        target_session = await _resolve_wakeup_session(ctx, session_id, 'send')
        # The receipt still names the old lead after an armed timer moves.
        # Follow only that captured origin, and reauthorize the new owner.
        if target_session.config.get('superseded_by') and not principal:
            from .lead_handoff import successor
            current = successor(store, target_session)
            moved = store.db.execute(
                "SELECT 1 FROM wakeups WHERE session_id=? AND (request_key=? OR wakeup_id=?) "
                "AND json_extract(spec,'$.destination')='new_thread' AND json_extract(spec,'$.origin_session')=?",
                (current.session_id, key_or_id, key_or_id, target_session.session_id),
            ).fetchone()
            original = store.db.execute(
                'SELECT 1 FROM wakeups WHERE session_id=? AND (request_key=? OR wakeup_id=?)',
                (target_session.session_id, key_or_id, key_or_id),
            ).fetchone()
            if moved and not original:
                target_session = await _resolve_wakeup_session(ctx, current.session_id, 'send')
        def cancel_timer(writer):
            try:
                row = writer.db.execute('SELECT kind FROM wakeups WHERE session_id=? AND request_key=?',
                                       (target_session.session_id, key_or_id)).fetchone()
                if not row or row['kind'] not in principal.config['wakeup_kinds']:
                    raise KeyError(key_or_id)
                return cancel_wakeup(writer, target_session.session_id, key_or_id)
            except KeyError:
                return {'state':'not_found', 'session_id':target_session.session_id, 'request_key':key_or_id}
        def cancel(writer):
            with writer.tx():
                if principal and 'wakeup_kinds' in principal.config:
                    row = writer.db.execute('SELECT kind FROM wakeups WHERE session_id=? AND '
                                           '(request_key=? OR wakeup_id=?)',
                                           (target_session.session_id, key_or_id, key_or_id)).fetchone()
                    if not row or row['kind'] not in principal.config['wakeup_kinds']:
                        raise KeyError(key_or_id)
                return cancel_wakeup(writer, target_session.session_id, key_or_id)
        try:
            if principal and principal.config.get('revisioned_wakeups') is True:
                from .wakeup_progress import apply
                return await ledger_write(lambda writer: apply(
                    writer, session_id=target_session.session_id, request_key=key_or_id,
                    revision=source_revision, operation_id=operation_id, perform=lambda _mutate: cancel_timer(writer)))
            return await ledger_write(cancel)
        except KeyError as exc:
            raise HTTPException(404, detail={'code': 'wakeup_not_found'}) from exc
        except ValueError as exc:
            from .events.http import event_error
            raise event_error(exc) from exc

    @app.get('/cortex/v1/targets')
    async def targets(query:str='',x_cortex_task:str|None=Header(None)):
        context=lease(x_cortex_task); found=[]
        for session_id, target in store.discoverable_targets(query):
            try: await permitted(context,target,'discover',session_id=session_id)
            except HTTPException: continue
            found.append({'session_id':session_id,'target':asdict(target)})
        if session_bindings:
            existing={json.dumps(row['target'],sort_keys=True) for row in found}
            for row in session_bindings.catalog(query):
                if json.dumps(row['target'],sort_keys=True) in existing:continue
                try:await permitted(context,Target(**row['target']),'discover',session_id=row['session_id'])
                except HTTPException:continue
                found.append(row)
        return {'targets':found}

    def require_loopback(request: Request):
        host = request.client.host if request.client else ''
        if host not in {'127.0.0.1', '::1', 'localhost', 'testclient', ''}:
            raise HTTPException(403, detail={'code': 'loopback_only'})

    from .admin_auth import CORE_WRITES, HEADER, authorized

    @app.middleware('http')
    async def restrict_management_listener(request, call_next):
        port = auth_config.get('admin_port')
        if port is not None:
            server = request.scope.get('server') or ()
            on_admin = len(server) == 2 and server[1] == int(port)
            management = request.method == 'POST' and request.url.path.rstrip('/') in CORE_WRITES
            if on_admin != management:
                return JSONResponse(status_code=404, content={'detail': {'code': 'not_found'}})
        return await call_next(request)

    def require_admin(request):
        require_loopback(request)
        if not authorized(auth_config, request.headers.get(HEADER, '')):
            raise HTTPException(403, detail={'code': 'admin_credential_required'})

    @app.post('/cortex/v1/routes/reload')
    async def reload_routes(request: Request):
        require_admin(request)
        if route_table is None:
            return {'ok': True, 'configured': False}
        route_table.reload(force=True)
        return {'ok': True, 'configured': True, **route_table.summary()}

    @app.get('/cortex/v1/groups/{group_id}/activity-state')
    async def group_activity_state(group_id: str, request: Request):
        local_adapter(request)
        return store.group_activity_state(group_id)

    @app.post('/cortex/v1/observations/admit')
    async def admit_observation(request: Request):
        if auth_config.get('observation_service') and service_credential(request.headers):
            principal = service_principal(request)
            if principal.name != auth_config['observation_service']:
                raise HTTPException(403, detail={'code': 'admin_credential_required'})
        else:
            require_admin(request)
        from .contracts import session_from_dict
        body = await request.json()
        session = session_from_dict(body['session'])
        parts = tuple(Part(**p) for p in body['parts'])
        target = _parse_target(body['target']) if body.get('target') else None
        return store.admit_observation(
            str(body['group_id']),
            session,
            str(body.get('source_key') or body['source_id']),
            parts,
            target=target,
            control=body.get('control'),
        )

    async def read_session(session_id,context):
        try: session=store.session(session_id or context['session_id'])
        except KeyError as exc:
            from .service_auth import binding_lookup_allowed
            source = store.session(context['session_id'])
            session = (session_bindings.by_id(session_id) if session_bindings and session_id
                       and binding_lookup_allowed(auth_config, source, session_id) else None)
            if session is None:raise HTTPException(404,detail={'code':'session_not_found'}) from exc
        if session_id is None and context['context'].get('default_target'):
            from dataclasses import replace
            session=replace(session,target=Target(**context['context']['default_target']))
        await permitted(context,session.target,'read',session_id=session.session_id)
        provider=delivery.providers.get(session.target.platform)
        if provider is None: raise HTTPException(503,detail={'code':'provider_unavailable'})
        return session,provider

    @app.get('/cortex/v1/history')
    async def history(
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
        x_cortex_task:str|None=Header(None),
    ):
        from .history_query import DEFAULT_BYTES
        session,provider=await read_session(session_id,lease(x_cortex_task))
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
                return await provider.history_view(session,view=norm,cursor=cursor,before=before,
                                                   around=around if not cursor else None,limit=bounded,**options)
            except CortexError as failure:
                if failure.code == 'history_invalid_filter':
                    raise HTTPException(400, detail=failure.to_dict()) from None
                raise
        return await provider.history(session.target,cursor=cursor,limit=bounded)

    @app.get('/cortex/v1/media')
    async def media(reference:str,session_id:str|None=None,x_cortex_task:str|None=Header(None)):
        context=lease(x_cortex_task)
        session,provider=await read_session(session_id,context)
        # Custom providers and historical adapters must never receive caller
        # supplied object descriptors through the public read operation.
        if not reference or reference.lstrip().startswith(('{', '[', '/')) or '://' in reference:
            raise CortexError('invalid_media_reference', category='media', retryable=False)
        from dataclasses import replace
        from .transfers import record_media,media_lock,media_budget
        caller = store.session(context['session_id'])
        async with media_lock(context['session_id'],context['task_id']):
            budget = media_budget(store, context, caller).config
            bounded = replace(session, config={**session.config, **{
                key: budget[key] for key in ('download_limit_bytes', 'known_transfer_paths') if key in budget
            }})
            result=await media_reader(bounded,reference) if media_reader else await provider.media(bounded.target,reference)
            record_media(store,context,caller,result)
        return result

    site_api = plugin_registry.HttpServices(store, delivery, auth_config, lease, service_context, permitted)
    send_context_callbacks = plugin_registry.callbacks(auth_config, 'send_context')
    for router_for in plugin_registry.callbacks(auth_config, 'http'):
        app.include_router(router_for(site_api))
    class TaskPathAlias:
        def __init__(self, app):
            self.app = app

        async def __call__(self, scope, receive, send):
            if scope['type'] == 'http':
                path = scope['path']
                root = scope.get('root_path', '')
                prefix = root if root and path.startswith(root + '/') else ''
                if path[len(prefix):].startswith('/v1/'):
                    new_path = prefix + '/cortex' + path[len(prefix):]
                    scope = {**scope, 'path': new_path}
            await self.app(scope, receive, send)

    app.add_middleware(TaskPathAlias)
    # Expose canonical names to new clients without duplicating handlers or
    # changing the operation identifiers stored in deployed service grants.
    original_openapi = app.openapi

    def openapi():
        schema = original_openapi()
        schema['paths'] = {path.removeprefix('/cortex') if path.startswith('/cortex/v1/') else path: operation
                           for path, operation in schema['paths'].items()}
        return schema

    app.openapi = openapi
    return app
