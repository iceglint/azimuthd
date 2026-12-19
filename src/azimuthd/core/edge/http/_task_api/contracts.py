"""Request models, discovery text and shared task HTTP policy helpers."""
from __future__ import annotations

import json
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator

from azimuthd.core.authority.identity.thread_sandbox import ThreadSandbox


def validate_surface_send_options(body, target):
    """Normalize adapter-owned legacy fields before route/session side effects."""
    from azimuthd.core.edge.ports.platform_registry import adapters, activate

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


class TransferInputBody(BaseModel):
    model_config = ConfigDict(extra='forbid', str_strip_whitespace=True)
    request_key: str = Field(min_length=1, max_length=160)
    item_id: str | None = Field(default=None, min_length=1, max_length=200)
    target_session_id: str | None = Field(default=None, min_length=1, max_length=512)
    target_channel: str | None = Field(default=None, pattern=r'^[CG][A-Z0-9]+$')
    destination: Literal['new_thread'] | None = None
    routing_note: str | None = Field(default=None, max_length=2048)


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
    completion: Literal['events'] | None = None
    cancel_scope: Literal['managed','detach'] | None = None
    source_label: str = ''
    role: str | None = Field(default=None, min_length=1)
    dispatch_kind: Literal['new_thread', 'handoff', 'repair'] | None = None
    intent_summary: str = ''
    source_message_refs: list[str] = Field(default_factory=list)
    stage: str | None = Field(default=None, min_length=1)
    model: str | None = None
    harness: str | None = None
    effort: str | None = None
    sandbox: ThreadSandbox | None = None
    narrow: Literal['readonly'] | None = None
    report_kind: Literal['progress', 'delivered', 'decision_required', 'unrecoverable_blocked', 'action'] | None = None
    session_role: str | None = None
    mission_id: str | None = None
    execution_phase: str | None = None
    explore: bool = False
    promote_to_execute: str | None = None
    expected_revision: int | None = Field(default=None, gt=0, strict=True)
    preflight: bool = False
    route_to_mission: bool = False
    replace_message_id: str | None = None
    reply_to_message_id: str | None = None
    platform_options: dict = Field(default_factory=dict)

    @model_validator(mode='before')
    @classmethod
    def reject_host_provenance(cls, values):
        if isinstance(values, dict) and set(values) & {
                'c2c_provenance', 'trust_lineage', 'grant_id', 'authority', 'origin',
                'task_authority', 'task_authority_id', 'origin_actor', 'origin_field',
                'writer_session_id', 'caller_service', 'source_context'}:
            raise ValueError('authority fields are assigned by the host')
        return values

    @model_validator(mode='after')
    def sandbox_requires_new_thread(self):
        if 'sandbox' in self.model_fields_set:
            if self.sandbox is None:
                raise ValueError('invalid_thread_sandbox')
            if (self.mode, self.destination) != ('c2c', 'new_thread'):
                raise ValueError('sandbox_requires_c2c_new_thread')
        return self

    def surface_option(self, name, default=None):
        return self.platform_options.get(name, (self.model_extra or {}).get(name, default))


class OperationBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    operation: str = Field(min_length=1)
    payload: dict = Field(default_factory=dict)


class TaskAuthorityPlan(BaseModel):
    model_config = ConfigDict(extra='forbid')
    expected_revision: int = Field(ge=1)
    allowed_target_fields: list[str] | None = None
    intent_summary: str | None = None


class DeliveryRecoveryBody(BaseModel):
    model_config = ConfigDict(extra='forbid')
    replacement_delivery_id: str = Field(min_length=1)
    evidence: str = Field(min_length=1)


DOCS = '''# Cortex task API v1
Call with native curl --noproxy '*' and X-Azimuth-Task: <current task token>, or use azimuthctl send (idempotent retry across 18184 restarts).
A task token grants no action beyond the task's actual authorization.

The host determines task authority from authenticated input. A private Owner
need not issue a grant. GET /v1/task-authority reads the current scope.
After a native user input, the designated writer can POST to that same path
with expected_revision and optional allowed_target_fields or intent_summary.
The admitted level is host-issued and read-only. Other work threads read
the same task but cannot revise it.

POST /v1/transfer-input
Move a current consumed native user input without rewriting it. Pass request_key and target_session_id
(or target_channel and destination="new_thread" for Slack); pass item_id when the turn has more than
one user input. Optional routing_note is audit-only. Retry pending with the same body and key.
Only state="transferred" relieves the source of that input; when rejected, handle it locally.
For a narrower Slack destination, the source thread gets a neutral notice with no destination,
and only the original author can receive a best-effort ephemeral jump. Do not post the destination in the source thread.

POST /v1/send
{"request_key":"stable-per-operation","parts":[{"kind":"file","path":"/absolute/file","name":"report.pdf"}],"target":{"platform":"slack","channel":"C...","thread":"..."},"mode":"display"}
Omit target to use this task's conversation. File sends must be explicit API operations.
For background-only C2C use mode="c2c", wake="next_turn" and an existing private owner target. This buffers without waking or steering, and joins the next compatible real wake. Only pure owner lineage is supported. wake defaults to "now". New threads and display-mode sends cannot be passive. Optional display=true/false overrides passive_c2c_display (server default false), within hard audience hiding rules. display and coalesce_key require wake="next_turn". coalesce_key (1–128 characters, trimmed, no control characters) replaces unread snapshots from the same source to the same target. Use immediate C2C for action requests; reserve [[cortex:no-reply]] for the recipient's decision after waking.
mode="display" delivers human-visible content (including cross-channel/QQ-group posters for watching users) without waking any target agent; add destination="new_thread" and optional title to thread multi-part posters under one new root message, or reply_to_message_id on QQ.
On QQ, omit target for a normal reply to the current user turn. An explicit target without a thread posts unquoted; use reply_to_message_id (or an explicit numeric target.thread) to name an intended QQ message. Never copy a conversation's old thread root just to reply to the current user.
To actively compress a QQ display message (single text, multiple text nodes, images, or mixed text+images) into one QQ merged-forward card regardless of character length, set qq_forward=true (and optional qq_forward_meta={"source?":"card title","summary?":"footer","prompt?":"list preview","news?":["line1",...]} to customize outer preview lines without exposing inner text). Each text/markdown/image part becomes ordered node(s) inside one forward card; markdown inside qq_forward stays text instead of auto-rendering PNGs.
For a Slack channel main conversation, omit thread or use null; the legacy aliases "main" and "" are equivalent. A thread reply uses its parent message timestamp.
Returns 202 {delivery_id,status_url,state}. Accepted is NOT delivered.
Keep source files available until delivered. Do not create a second request after a timeout.
Retry using the same request_key. Never reuse a key for a different operation; retries resolve to its original delivery. Active payload/target conflicts return 409.

GET /v1/update (read-only updates; public sessions denied)
GET /v1/status/{delivery_id}?version=1&wait=20
Returns durable state, per-part receipts, errors and, for C2C, target consumption/disposition.
An unchanged version may wait boundedly; retry_after suggests when to check again.
Pending/sending/retrying are work in progress. delivery_unknown invokes record readback/retry.
Only delivered confirms the chosen delivery path: native platform visibility for
display/visible C2C, or durable target Inbox delivery for hidden C2C (receipts have
hidden=true and destination=target_inbox). delivery_failed reports the cause.
After task expiry, use an authorized successor task in the same conversation to inspect the ID.
The expired token is never restored. Lease termination does not cancel accepted delivery.

POST /v1/retry/{delivery_id}
Retry failed/unknown delivery after restoring the source or correcting its cause.
Delivered parts are preserved; retries inspect platform records first.

POST /v1/recovery/{delivery_id} {"replacement_delivery_id":"...","evidence":"verified native readback and correspondence to the original request"}
After an authorized caller verifies an explicit compensating delivery, associate it with the failed original.
The replacement must be delivered; the original failure and receipts remain unchanged. This does not resend or infer recovery from other successful traffic.
Status includes business_recovery; normal authorization applies to both deliveries.

GET /v1/resources?session_id=optional reports this task's (or a private child session's) actual cgroup memory budget, current usage, and available tiers (light=512m, default=1g, medium=2g, heavy=4g, max=6g).
GET /v1/context/preview?session_id=... returns reconstructed historical context and its size; current instructions remain separately loaded.
GET /v1/context/status?session_id=optional reports input_tokens, peak_input_tokens, total_turns,
episode_turns, rebuild_count, snapshot_bytes, snapshot_over_target, superseded_by, active_watches_count, buffered_c2c_count, oldest_buffered_at,
pending_rebuild and recommended_action (none/task_close/phase_cut/lead_handoff).
POST /v1/context/rebuild {"request_key":"...","session_id":"optional","mode":"task_close","reason":"...","completed":["..."],"active":["..."],"keep_recent_turns":1,"force":false}
schedules at the next model turn, preserving the running one. task_close can skip at low watermarks;
epoch clears prior history and returns 409 with active_watches_present unless forced;
phase_cut clears the prior phase while preserving watches, carrying only explicit goal/deliverables/constraints/active/next_step.
POST /v1/context/lead-handoff {"request_key":"...","title":"...","brief":"...","channel":"optional"}
opens a new authorized Slack lead thread without expanding the audience and migrates watches after the root receipt; check the returned delivery status.
Cross-session status and rebuild require task and target access. Shared status omits identifying metadata.
GET /v1/context/history?session_id=... returns source-linked continuation decisions; azimuthctl context history --usage joins retained native usage locally.
POST /v1/memory {"tier":"4g","reason":"task purpose","session_id":"optional"} (or {"target_bytes":total_limit,"reason":"..."} / {"action":"release"}) adjusts or releases this session's (or a private child session's) memory limit directly from the host control plane.
The same shared allocator decides capacity; near-limit workers also request automatically.
GET /v1/targets?query=...
QQ coordinators: GET /v1/subthreads returns only the current group's derived
background status and safe milestones. Use QQ merged forward for a requested process card.
Verified native QQ owner on private or semi-public routes (keep private group details out of shared replies): GET /v1/qq/groups, POST /v1/qq/groups/preview
{action:"add-group"|"set-mode",group_id:"...",access?,mode?,workspace_slug?,model?},
then POST /v1/qq/groups/apply {preview_id:"..."}. An explicit natural request
to switch an existing private group between routed and direct can apply in the same turn.
Follow the preview's approval requirement for adding groups or changing their audience.
Thin alignment front (opt-in session policy alignment_guard):
GET /v1/sessions/related?mission_id=... or ?parent_session_id=... returns authorized topology, watches and run_progress.
PUT /v1/run-progress {"version":1,"phase":"test","summary":"Checks passed","touched_paths":[],"milestone":"delivered"}
Use increasing versions within your run; omit milestone for ordinary progress. delivered means independently verified, not merely settled.
Optional display only: POST /v1/subscriptions {"type":"mission.milestone","source":"run_progress","subject":"project","sink":"surface_display","coalesce":"merge","filters":{"status":"delivered"}}
New C2C threads can carry session_role, mission_id, execution_phase and explore=true (temporary read-only).
Use preflight=true to validate a send and return target_audience without delivery.
To promote an existing explore thread, additionally pass promote_to_execute=<explore delivery ID>
and expected_revision=<current task revision>; omit preflight to deliver.
For existing C2C, report_kind=progress allows quiet buffering. Use route_to_mission=true with mission_id and no target for authorized progress routing. action, decision_required and unrecoverable_blocked reports are immediate.

Subscriptions (current channel/group; ordinary subscriptions are managed by the creator or Owner, not by channel membership):
GET/POST /v1/subscriptions, GET/PUT/DELETE /v1/subscriptions/{id}
JSON options: type (required), source, subject, filters (exact top-level fields),
session_id (defaults to current), mode (queue/steer), busy (queue/drop/skip),
cooldown (seconds), coalesce (drop/merge/replace), once, expires (epoch), mutex.
Reliable barriers: combinator one|any|all, members (types/source/subject and exact run_id or waitpoint_id),
wait_mode=blocking, wait_key (idempotent in current run), timeout_at (epoch), fail_fast, fail_types.
For multiple local jobs use azimuthctl job submit --request-key KEY -- COMMAND ..., then register one all barrier.
For authorized C2C new threads add completion=events; use delivered status child_session_id+run_id per member.
The child uses its ordinary final answer instead of an individual immediate completion C2C.
POST /v1/waitpoints; POST /v1/events/wait or /events/ack (subscription_id, claim_generation);
GET /v1/events/health or /events/read_ref?source=...&event_id=....
Use azimuth-task events wait|ack|waitpoint|health|read-ref. A synchronous wait can yield to native input.
user.replied is the current session's native single-member blocking wait, not a general broadcast.
GET /v1/events/tree?root_run_id=... returns authorized concrete wait edges only.
POST /v1/waitpoints/external registers a bound protocol task. A2A uses capability-negotiated
push callbacks; MCP Tasks uses protocol-native notifications/tasks/get and an adapter into the same Waitpoint.
GET /v1/help?topic=overview|commands|models|integrate (read-only, current turn).
GET /v1/history?limit=15&query=...&human_only=true
Options: session_id, cursor, view, query, regex, sender, human_only, include_activity,
after/before/around (Slack ts; QQ message IDs, with ts:<epoch> or ISO time for after/before),
context (neighbors per side, default 0), message_id (one complete message), max_bytes (default 8500; 0 unlimited), full.
Use the returned next_cursor with the same filters; drop around for the older continuation.
Slack coverage describes the scanned window, not a workspace-wide search.
GET /v1/media?session_id=...&reference=...
Accepts message IDs, <message_id>:<index>, or full context media tokens (including :image:available_by_tool and :forward_node=<path>).
Fetched images are registered for this turn: read the returned path directly, or call cortex_task.input_images and cortex_task.view_image(image_index=...) when using cortex_task MCP.
POST /v1/operation {"operation":"adapter operation","payload":{...}}
Adapter operations are described below when available for this task's platform.
QQ original-message search/quote use forward.search and forward.quote here, not /send.
Discover schemas with operation=catalog; these operations require an authorized live QQ input.
C2C uses send mode=c2c: a durable target Inbox item. QQ public/semi-public targets
hide the IM push. All channels of the current Slack workspace are treated as
private and retain visible C2C delivery, including native work-thread creation.
For a new Slack work thread, add destination=new_thread and optional title, role, model, harness, and effort. Role rules can also match dispatch_kind and stage. Optional sandbox=read-only|workspace-write only narrows the new thread; omit it to keep the target configuration. The effort override is available only for c2c new threads and must be supported by the selected model.
Model selectors support effort suffixes, such as 6.3-astra-high or 6.3a-xh. An explicit effort must agree with a selector's suffix, otherwise admission returns conflicting_effort.
For a scheduled new work thread, add effort to the timer spec with destination=new_thread, or use azimuthctl watch timer --new-thread --effort LEVEL.
Target names the receiving channel (or a registered thread used as its template).
Status returns the created target thread and the recipient's consumption state.
History/media stay in their existing source, not a new copy of all messages.

Errors: 401 unknown lease, 410 inactive/expired lease, 403 context access,
404 unknown record, 409 conflicting request.
'''
