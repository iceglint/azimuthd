"""Typed QQ domain requests, independent of the retired Controller HTTP app."""
from typing import Annotated, Any, Literal, get_type_hints
from typing_extensions import Required, TypedDict
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from azimuthd.core.events.scheduling.models import ScheduleKind
from azimuthd.surfaces.qq.gateway.protocol.social_replies import SocialReaction


class PROperationRequest(BaseModel):
    model_config = {'extra': 'forbid'}
    task_id: str = Field(min_length=1)
    operation: Literal['inspect', 'prepare', 'publish', 'merge', 'release', 'reconcile', 'resume']
    pr_number: int = Field(gt=0)
    expected_head: str = ''
    expected_main: str = ''
    expected_previous_task_id: str = ''
    report_path: str = ''
    release_level: Literal['patch', 'minor', 'major'] = 'patch'
    release_reason: str = Field(default='', max_length=2000)
    compatibility: str = Field(default='No incompatible change identified', max_length=2000)
    version_confirmation: str = ''


class ExternalTaskRequest(BaseModel):
    group_id: str = Field(min_length=1)
    source: str = Field(min_length=1, max_length=64)
    source_event_id: str = Field(min_length=1, max_length=256)
    message: str = Field(min_length=1)
    image_paths: list[str] = Field(default_factory=list, max_length=20)
    metadata: dict[str, Any] = Field(default_factory=dict)


OrdinaryTaskRequest = ExternalTaskRequest


# These TypedDicts describe the existing dictionary handlers. Generating JSON
# Schema from the handler's payload type does not add a validation/coercion
# pass to the live (and legacy compatibility) callers.
class PersonalPreferencesPayload(TypedDict, total=False):
    """Read or update only the current QQ sender's interaction preferences."""
    operation: Annotated[Literal['read', 'set', 'remove'], Field(json_schema_extra={'default': 'read'})]
    scope: Annotated[Literal['self'], Field(json_schema_extra={'default': 'self'})]
    source_item_id: Annotated[str, Field(min_length=1, description=(
        'Use the item ID from the current cortex-input header. Required when '
        'multiple inputs were consumed; never use an older input or a message ID.'))]
    key: Annotated[str, Field(min_length=1, max_length=128, description='Preference key; required for set and remove.')]
    preference: Annotated[str, Field(min_length=1, max_length=2000, description=(
        'Preference text; required for set. The field is preference, not value.'))]
    source_quote: Annotated[str, Field(min_length=1, description=(
        'Exact nonblank quote from the current member message; required for set and remove.'))]
    source_kind: Annotated[Literal['explicit_request', 'probed_in_task'], Field(
        json_schema_extra={'default': 'explicit_request'})]
    confidence: Annotated[Literal['confirmed', 'provisional'] | None, Field(description=(
        'Defaults to confirmed for explicit_request and provisional for probed_in_task. '
        'An explicit_request cannot be provisional; a probed preference must start provisional.'))]


class VoicePayload(TypedDict):
    audio_path: Annotated[str, Field(min_length=1, description='Existing audio file inside this task workspace.')]
    operation_id: Annotated[str, Field(min_length=1, description='Stable idempotency key; reuse on retry.')]


class ForwardText(TypedDict, total=False):
    kind: Literal['text', 'markdown']
    text: Required[str]


class ForwardImage(TypedDict, total=False):
    kind: Literal['image']
    path: Required[str]
    name: str


class ForwardNewsLine(TypedDict):
    text: str


class ForwardMeta(TypedDict, total=False):
    __pydantic_config__ = ConfigDict(extra='forbid')

    source: str | None
    summary: str | None
    prompt: str | None
    news: list[str | ForwardNewsLine] | None


class FinalPayload(TypedDict, total=False):
    """Send visible output, record a reaction-only reply, or finish silently."""
    message: str
    image_paths: list[str]
    forward: Annotated[bool, Field(description='Bundle message and images; do not combine with forward_parts or cat_image.')]
    forward_parts: Annotated[list[str | ForwardText | ForwardImage], Field(description=(
        'Explicit ordered text and image nodes, optionally alongside an outer message.'))]
    forward_meta: Annotated[ForwardMeta, Field(description='Requires forward=true or nonempty forward_parts.')]
    reply_to_message_id: Annotated[str | int, Field(description='Existing message in this QQ group.')]
    silent: Annotated[bool, Field(description='No visible material, reaction, quote, or follow-up.')]
    outcome: Annotated[Literal['silent'], Field(description='Compatibility alias for silent=true.')]
    cat_image: Annotated[bool, Field(description='Requires contextual social replies and configured stickers.')]
    reaction: Annotated[SocialReaction, Field(description='Named QQ reaction; mutually exclusive with emoji_id.')]
    emoji_id: Annotated[int | str, Field(description='Positive QQ reaction ID; lifecycle IDs are reserved.')]
    message_id: Annotated[str | int, Field(description='Compatibility quote target for a reaction-only reply.')]
    watch_followup: Annotated[bool, Field(description='Watch for follow-up after a visible or reaction-only completion.')]


class ScheduleListPayload(TypedDict, total=False):
    include_inactive: bool


class SchedulePlanPayload(TypedDict, total=False):
    origin_source: Annotated[str, Field(description='Origin returned by schedules.list; use if a plan ID is ambiguous.')]


class ScheduleDraftPayload(SchedulePlanPayload, total=False):
    title: Required[str]
    taskbook: Required[str]
    schedule_kind: Required[ScheduleKind]
    timezone: Annotated[str, Field(description='IANA timezone; defaults to the route timezone.')]
    run_at: Annotated[str, Field(description='ISO datetime; required for once, not used by daily or weekly.')]
    local_time: Annotated[str, Field(description='Local HH:MM; required for daily and weekly, not used by once.')]
    weekday: Annotated[int, Field(ge=1, le=7, description='Required for weekly only, Monday=1.')]
    plan_id: Annotated[str, Field(description='Existing editable plan ID when revising a schedule.')]
    allow_silent: bool
    model: str
    harness: str
    provider: str
    model_choice: dict[str, Any]
    reset_model: bool


class ScheduleActivatePayload(SchedulePlanPayload, total=False):
    plan_id: Required[str]
    version: int


class ScheduleStatePayload(SchedulePlanPayload, total=False):
    plan_id: Required[str]
    action: Required[Literal['pause', 'resume', 'cancel']]


def payload_schema(model) -> dict:
    # The task ID is supplied by the host, never exposed as an input.
    schema = TypeAdapter(model).json_schema()
    schema.get('properties', {}).pop('task_id', None)
    if 'task_id' in schema.get('required', ()):
        schema['required'].remove('task_id')
    return schema


def handler_schema(handler) -> dict:
    return payload_schema(get_type_hints(handler)['payload'])


def preference_payload_schema(handler, *, can_write, needs_source_item):
    schema = handler_schema(handler)
    properties = schema['properties']
    if not can_write:
        for name in ('key', 'preference', 'source_quote', 'source_kind', 'confidence'):
            del properties[name]
        props = properties['operation']
        props.pop('enum')
        props['const'] = 'read'
    else:
        schema['allOf'] = [
            {'if': {'required': ['operation'], 'properties': {'operation': {'enum': ['set', 'remove']}}},
             'then': {'required': ['key', 'source_quote']}},
            {'if': {'required': ['operation'], 'properties': {'operation': {'const': 'set'}}},
             'then': {'required': ['preference']}},
            {'if': {'required': ['confidence'], 'properties': {'confidence': {'const': 'provisional'}}},
             'then': {'required': ['source_kind'], 'properties': {'source_kind': {'const': 'probed_in_task'}}}},
        ]
    if needs_source_item:
        schema['required'] = ['source_item_id']
    return schema
