"""IM-neutral contracts. JSON is confined to transport/persistence boundaries."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import StrEnum
import json
from typing import Any, Awaitable, Callable, Literal, Protocol

TASK_HELP_TOPICS = ("overview", "commands", "models", "integrate")


class InboxState(StrEnum):
    PREPARING = "preparing"
    QUEUED = "queued"
    STAGED = "staged"
    PROCESSING = "processing"
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"
    FAILED = "failed"
    UNKNOWN = "unknown"


class DeliveryState(StrEnum):
    PENDING = "pending"
    SENDING = "sending"
    RETRYING = "retrying"
    UNKNOWN = "delivery_unknown"
    DELIVERED = "delivered"
    FAILED = "delivery_failed"


@dataclass(frozen=True)
class Reference:
    kind: str
    value: str
    label: str = ''


@dataclass(frozen=True)
class Target:
    platform: str
    channel: str
    thread: str | None = None


def service_obligation_key(task_id, action, target, request_key):
    """Stable identity shared by service admission and durable control replay."""
    return 'service-work:' + json.dumps([task_id, action, asdict(target), request_key],
                                        separators=(',', ':'))


@dataclass(frozen=True)
class AuthorInput:
    """Host-normalized message evidence, not text reconstructed from a prompt."""
    author_text: str
    quoted_text: str = ''

    def __post_init__(self):
        if not isinstance(self.author_text, str) or not isinstance(self.quoted_text, str):
            raise TypeError('author evidence must be text')


@dataclass(frozen=True)
class Part:
    kind: str
    text: str = ""
    path: str = ""
    name: str = ""
    media_type: str = ""
    files: tuple[dict[str, Any], ...] = ()
    source: str = ""

    def __init__(self, kind: str, text: str = "", path: str = "", name: str = "", media_type: str = "", files: tuple[dict[str, Any], ...] = (), source: str = "", **extra: Any):
        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "text", text)
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "media_type", media_type)
        object.__setattr__(self, "files", tuple(files) if isinstance(files, (list, tuple)) else ())
        object.__setattr__(self, "source", source)
        if self.kind not in {"text", "markdown", "image", "file", "audio", "diff"}:
            raise ValueError(f"unsupported part kind: {self.kind}")
        if self.kind in {"text", "markdown"} and not self.text:
            raise ValueError("text part is empty")
        if self.kind in {"image", "file", "audio"} and not self.path:
            raise ValueError("media part has no path")
        if self.kind == 'diff' and not self.files and not self.text:
            raise ValueError('diff part has no changes')

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Part:
        return cls(**data)


def part_media_paths(part: Part) -> tuple[str, ...]:
    """Return the ordered regular-file paths represented by a media or bundled Part."""
    if part.kind != "diff" and part.files:
        paths = tuple(str(entry["path"]) for entry in part.files if isinstance(entry, dict) and entry.get("path"))
        if paths:
            if part.path and part.path not in paths:
                return (part.path, *paths)
            return paths
    return (part.path,) if part.path else ()


@dataclass(frozen=True)
class Session:
    session_id: str
    target: Target
    workspace: str
    harness: str = "codex"
    native_session_id: str | None = None
    config: dict[str, Any] = field(default_factory=dict)
    session_role: str | None = None
    mission_id: str | None = None
    execution_phase: str | None = None


@dataclass(frozen=True)
class ContextSection:
    kind: str
    text: str
    source: str = ''
    role: Literal['user','developer'] = 'user'
    static_key: str = ''
    continuation_text: str = ''
    static_version: str = ''
    metadata: dict[str, Any] = field(default_factory=dict)
    variant: str = 'default'
    reason: str = ''


@dataclass(frozen=True)
class InputItem:
    item_id: str
    kind: str
    mode: str
    parts: tuple[Part, ...]
    target: Target | None = None
    actor: str | None = None
    control: dict[str, Any] | None = None
    source_id: str = ''
    source_context: dict[str,Any] = field(default_factory=dict)


@dataclass(frozen=True)
class InputBox:
    box_id: str
    turn_id: str
    session_id: str
    items: tuple[InputItem, ...]

    def trigger_entries(self):
        """Trigger items with their offsets in the unchanged execution order."""
        return ((index, item) for index, item in enumerate(self.items) if item.mode != 'passive')


@dataclass(frozen=True)
class HarnessEvent:
    kind: str
    text: str = ""
    item_ids: tuple[str, ...] = ()
    native_session_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TurnLifecycleEvent(HarnessEvent):
    kind: str = 'lifecycle'
    phase: str = 'started'


@dataclass(frozen=True)
class ToolActivityEvent(HarnessEvent):
    kind: str = 'tool_activity'
    call_id: str = ''
    tool_name: str = ''
    title: str = ''
    phase: str = 'running'
    summary: str = ''
    raw_meta: dict[str, Any] = field(default_factory=dict)
    # IM-neutral facts; tool_name/raw_meta retain native identity, not UI rules.
    operation: str = 'other'
    command: str | None = None
    cwd: str | None = None
    input: Any = None
    output: Any = None
    locations: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class CommentaryEvent(HarnessEvent):
    kind: str = 'commentary'
    final: bool = False


@dataclass(frozen=True)
class DiffCapturedEvent(HarnessEvent):
    kind: str = 'diff'
    files: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class HarnessCustomEvent(HarnessEvent):
    kind: str = 'custom'
    event_name: str = ''
    summary: str = ''
    raw_meta: dict[str, Any] = field(default_factory=dict)


class OutboundTransform(Protocol):
    async def prepare_parts(self, target: Target, parts: tuple[Part, ...], *, session: Session) -> tuple[Part, ...]: ...


class ActivitySink(Protocol):
    async def activity(self, event: dict[str, Any]) -> None: ...


@dataclass(frozen=True, kw_only=True)
class ControlRequest:
    target: Target
    workspace: str = ''
    session_id: str | None = None


@dataclass(frozen=True, kw_only=True)
class CatalogQuery(ControlRequest):
    operation: str = field(default='catalog',init=False)


@dataclass(frozen=True, kw_only=True)
class ControlNotice(ControlRequest):
    """An adapter's syntax/access explanation, delivered without a model turn."""
    text: str = ''
    operation: str = field(default='notice',init=False)


@dataclass(frozen=True, kw_only=True)
class UpdateCommand(ControlRequest):
    argument: str = ''
    config_path: str | None = None
    operation: str = field(default='update', init=False)


@dataclass(frozen=True, kw_only=True)
class HelpCommand(ControlRequest):
    topic: str = 'overview'
    operation: str = field(default='help', init=False)


@dataclass(frozen=True, kw_only=True)
class CalibrationCommand(ControlRequest):
    action: str = 'start'
    text: str = ''
    operation: str = field(default='calibrate', init=False)


@dataclass(frozen=True, kw_only=True)
class GoalCommand(ControlRequest):
    action: str = 'status'
    text: str = ''
    operation: str = field(default='goal',init=False)


@dataclass(frozen=True, kw_only=True)
class SetModelChoice(ControlRequest):
    scope: str = 'session'
    choice: dict[str, Any] | None = None
    reset: bool = False
    operation: str = field(default='set_model',init=False)


@dataclass(frozen=True, kw_only=True)
class SpawnSession(ControlRequest):
    base_target: Target | None = None
    base_session_id: str | None = None
    new_session_id: str | None = None
    model_override: dict[str, Any] | None = None
    model_name: str | None = None
    initial_input: tuple[Part,...] = ()
    initial_references: tuple[dict[str, Any], ...] = ()
    input_source_key: str = ''
    input_mode: str | None = None
    reuse_target: bool = False
    request_key: str = ''
    operation: str = field(default='spawn',init=False)


@dataclass(frozen=True, kw_only=True)
class InterruptTurn(ControlRequest):
    expected_turn_id: str | None = None
    force: bool = False
    cutoff_ts: float | None = None
    expected_owner: dict[str, Any] | None = None
    operation: str = field(default='interrupt',init=False)


@dataclass(frozen=True, kw_only=True)
class QueueBarrier(ControlRequest):
    request_key: str = ''
    operation: str = field(default='barrier',init=False)


@dataclass(frozen=True)
class ControlResult:
    ok: bool
    code: str
    data: dict[str,Any] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class ModelCommand(ControlRequest):
    argument: str = ''
    scope: str = 'session'
    operation: str = field(default='model',init=False)


@dataclass(frozen=True, kw_only=True)
class IngressContext:
    source_key: str
    actor: str | None = None
    kind: str = 'user'
    source_context: dict[str, Any] = field(default_factory=dict)
    presenter: str | None = None
    author_input: AuthorInput | None = None


@dataclass(frozen=True, kw_only=True)
class MessageRequest:
    target: Target
    parts: tuple[Part, ...] = ()
    references: tuple[dict[str, Any], ...] = ()
    session_id: str | None = None
    mode: str | None = None


@dataclass(frozen=True)
class IngressResult:
    state: str
    item_id: str | None = None
    session_id: str | None = None
    result: ControlResult | None = None


@dataclass(frozen=True)
class TurnResult:
    parts: tuple[Part, ...] = ()
    disposition: str = "reply"
    native_session_id: str | None = None


@dataclass(frozen=True)
class InterruptResult:
    # None means consumption is unknown, not that no input was consumed.
    consumed_item_ids: frozenset[str] | None


Emit = Callable[[HarnessEvent], Awaitable[None]]
Checkpoint = Callable[[dict[str, Any]], None]


class Harness(Protocol):
    async def run(self, session: Session, box: InputBox, emit: Emit) -> TurnResult: ...
    async def steer(self, turn_id: str, items: tuple[InputItem, ...]) -> None: ...
    async def interrupt(self, turn_id: str) -> InterruptResult: ...
    async def close(self) -> None: ...


class ConversationProvider(Protocol):
    def conversation_target(self, target: Target, receipt: dict[str, Any]) -> Target:
        """Resolve a newly created conversation from a confirmed native receipt."""
        ...


class DeliveryProvider(Protocol):
    async def send(self, target: Target, part: Part, key: str,
                   receipt: dict[str, Any], checkpoint: Checkpoint) -> dict[str, Any]:
        """Write once; confirmed=True is terminal evidence of the platform write."""
        ...
    async def inspect(self, target: Target, part: Part, key: str,
                      receipt: dict[str, Any]) -> dict[str, Any] | None: ...
    async def history(self, target: Target, *, cursor: str | None = None,
                      limit: int = 100) -> dict[str, Any]: ...
    async def media(self, target: Target, reference: str) -> dict[str, Any]: ...
    async def close(self) -> None: ...


INVALID_NATIVE_MEDIA = 'invalid_native_media'


class CortexError(Exception):
    def __init__(self, code: str, detail: str = "", *, category: str = "internal",
                 retryable: bool = False, uncertain: bool = False, retry_after: float = 1):
        super().__init__(detail or code)
        self.code, self.detail, self.category = code, detail, category
        self.retryable, self.uncertain, self.retry_after = retryable, uncertain, retry_after

    def to_dict(self):
        return {"code": self.code, "detail": self.detail, "category": self.category,
                "retryable": self.retryable, "uncertain": self.uncertain}


class ReadbackPending(CortexError):
    """The write may have landed. Recover by inspection, not another write."""

    def __init__(self, code: str, detail: str = "", *, retry_after: float = 1):
        super().__init__(code, detail, category="delivery", retryable=True,
                         uncertain=True, retry_after=retry_after)


def encode(value):
    return asdict(value)


def session_from_dict(value):
    return Session(**{**value, "target": Target(**value["target"])})


def signed_message_id(value: Any) -> str:
    """Return one canonical non-zero signed ASCII wire message ID."""
    text = str(value or "").strip()
    digits = text[1:] if text.startswith("-") else text
    if not digits or not digits.isascii() or not digits.isdigit():
        return ""
    number = int(text)
    return str(number) if number != 0 else ""


def configured_target_visibility(config):
    return config.get('access', 'private')
