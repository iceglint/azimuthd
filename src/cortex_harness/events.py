"""Output contract extracted from Quartz runtime/acp.py (Runtime r002).

Keep NormalizedAcpEvent's field and kind semantics. OutputEvent is an alias,
not a parallel event class. Transport/process and durable delivery stay separate.
"""
from __future__ import annotations
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
import json
from typing import Any

JsonObject = dict[str, Any]


class AcpEventKind(StrEnum):
    """Facts the shared Runtime exposes to consumers."""

    AGENT_INFO = "agent_info"
    SESSION_STARTED = "session_started"
    CANCEL_REQUEST = "cancel_request"
    TEXT = "text"
    THINKING = "thinking"
    TOOL_START = "tool_start"
    TOOL_UPDATE = "tool_update"
    TOOL_RESULT = "tool_result"
    USAGE = "usage"
    PROTOCOL_UPDATE = "protocol_update"
    TURN_END = "turn_end"
    ERROR = "error"
    FILE_DIFF = "file_diff"
    FILE = "file"
    UNKNOWN = "unknown"


class AcpExecutionState(StrEnum):
    """Observed turn outcome, separate from output delivery."""

    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class AcpBackendSpec:
    """Backend-specific launch facts retained outside the common contract."""

    name: str
    agent_command: tuple[str, ...]
    expected_agent_name: str | None = None
    expected_agent_version: str | None = None
    environment: Mapping[str, str] = field(default_factory=dict)

    def command_text(self) -> str:
        """Return the acpx custom-agent command with conservative quoting."""

        def quote(value: str) -> str:
            if value and all(character.isalnum() or character in "-._/:" for character in value):
                return value
            return "'" + value.replace("'", "'\"'\"'") + "'"

        return " ".join(quote(part) for part in self.agent_command)


@dataclass(frozen=True, slots=True)
class NormalizedAcpEvent:
    """One normalized fact with its raw ACP provenance retained."""

    backend: str
    kind: AcpEventKind
    source_sequence: int
    session_id: str | None = None
    correlation_id: str | None = None
    status: str | None = None
    text: str | None = None
    data: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AcpExecutionResult:
    """Observed turn facts; returncode is None while a direct client is alive."""

    backend: str
    state: AcpExecutionState
    returncode: int | None
    stop_reason: str | None
    session_id: str | None
    agent_name: str | None
    agent_version: str | None
    events: tuple[NormalizedAcpEvent, ...]
    stderr: str = ""
    identity_error: str | None = None


class AcpNdjsonNormalizer:
    """Normalize acpx JSON-RPC NDJSON without restoring absent information."""

    _TERMINAL_TOOL_STATES = {"completed", "failed", "cancelled", "canceled"}

    def __init__(
        self, backend: str, *, expected_agent_name: str | None = None,
        expected_agent_version: str | None = None,
    ) -> None:
        self.backend = backend
        self.expected_agent_name = expected_agent_name
        self.expected_agent_version = expected_agent_version
        self.source_sequence = 0
        self.requests: dict[str, str] = {}
        self.session_id: str | None = None
        self.agent_name: str | None = None
        self.agent_version: str | None = None
        self.stop_reason: str | None = None
        self.prompt_error = False
        self.prompt_response_seen = False

    def feed_update(self, update: Mapping[str, Any], session_id: str | None = None) -> list[NormalizedAcpEvent]:
        """Normalize a replay-gated native update without serializing its content."""
        self.source_sequence += 1
        return self._session_update(self.source_sequence, {"params": {
            "sessionId": session_id or self.session_id, "update": dict(update)}})

    def feed_line(self, line: str) -> list[NormalizedAcpEvent]:
        self.source_sequence += 1
        sequence = self.source_sequence
        try:
            message = json.loads(line)
        except json.JSONDecodeError as exc:
            return [self._event(AcpEventKind.ERROR, sequence, text=str(exc), data={"raw": line})]
        if not isinstance(message, dict):
            return [self._event(AcpEventKind.ERROR, sequence, text="ACP record is not an object")]

        method = message.get("method")
        request_id = self._request_id(message.get("id"))
        params = message.get("params")
        params_object = params if isinstance(params, dict) else {}
        if isinstance(method, str) and method.startswith("session/"):
            self.session_id = self._text(params_object.get("sessionId")) or self.session_id
        if isinstance(method, str) and request_id is not None:
            self.requests[request_id] = method
        if method == "session/update":
            return self._session_update(sequence, message)
        if method == "session/cancel":
            return [
                self._event(
                    AcpEventKind.CANCEL_REQUEST,
                    sequence,
                    session_id=self.session_id,
                    status="requested",
                    data=params_object,
                )
            ]
        if method is not None:
            return []
        if request_id is None:
            return [self._event(AcpEventKind.UNKNOWN, sequence, data=message)]

        request_method = self.requests.get(request_id)
        if "error" in message:
            if request_method == "session/prompt":
                self.prompt_error = True
                self.prompt_response_seen = True
            return [
                self._event(
                    AcpEventKind.ERROR,
                    sequence,
                    correlation_id=request_id,
                    status="failed",
                    data={"method": request_method, "error": message.get("error")},
                )
            ]
        result = message.get("result")
        result_object = result if isinstance(result, dict) else {}
        if request_method == "initialize":
            agent = result_object.get("agentInfo")
            agent_object = agent if isinstance(agent, dict) else {}
            self.agent_name = self._text(agent_object.get("name"))
            self.agent_version = self._text(agent_object.get("version"))
            return [
                self._event(
                    AcpEventKind.AGENT_INFO,
                    sequence,
                    correlation_id=request_id,
                    data={
                        "name": self.agent_name,
                        "version": self.agent_version,
                        "capabilities": result_object.get("agentCapabilities") or {},
                    },
                )
            ]
        if request_method in {"session/new", "session/load", "session/resume"}:
            self.session_id = self._text(result_object.get("sessionId")) or self.session_id
            return [
                self._event(
                    AcpEventKind.SESSION_STARTED,
                    sequence,
                    session_id=self.session_id,
                    correlation_id=request_id,
                    status=request_method.removeprefix("session/"),
                    data=result_object,
                )
            ]
        if request_method == "session/prompt":
            self.prompt_response_seen = True
            self.stop_reason = self._text(result_object.get("stopReason"))
            status = "unknown" if self.identity_error else self._turn_status(self.stop_reason)
            return [
                self._event(
                    AcpEventKind.TURN_END,
                    sequence,
                    correlation_id=request_id,
                    status=status,
                    data=result_object,
                )
            ]
        return []

    @property
    def identity_error(self) -> str | None:
        differences = []
        for field, expected, observed in (
            ("name", self.expected_agent_name, self.agent_name),
            ("version", self.expected_agent_version, self.agent_version),
        ):
            if expected is not None and observed != expected:
                differences.append(f"{field}: expected {expected!r}, observed {observed!r}")
        return "; ".join(differences) or None

    def execution_state(self, returncode: int) -> AcpExecutionState:
        # Retain the observed backend/terminal facts, but do not attribute them
        # to the expected backend when its declared identity is unverified.
        if self.identity_error:
            return AcpExecutionState.UNKNOWN
        if self.prompt_error:
            return AcpExecutionState.FAILED
        if self.prompt_response_seen:
            if self._turn_status(self.stop_reason) == "cancelled":
                return AcpExecutionState.CANCELLED
            if returncode == 0 and self._turn_status(self.stop_reason) == "completed":
                return AcpExecutionState.COMPLETED
            if self._turn_status(self.stop_reason) == "failed":
                return AcpExecutionState.FAILED
        # A process exit, timeout or broken transport without a prompt result
        # leaves the backend turn outcome unknown.  It is not safe to call it
        # failed or cancelled merely because the client stopped waiting.
        return AcpExecutionState.UNKNOWN

    def _session_update(self, sequence: int, message: JsonObject) -> list[NormalizedAcpEvent]:
        params = message.get("params")
        params_object = params if isinstance(params, dict) else {}
        session_id = self._text(params_object.get("sessionId")) or self.session_id
        self.session_id = session_id
        update = params_object.get("update")
        update_object = update if isinstance(update, dict) else {}
        tag = self._text(update_object.get("sessionUpdate")) or ""
        correlation_id = self._text(
            update_object.get("toolCallId") or update_object.get("messageId")
        )
        content = update_object.get("content")
        text = self._content_text(content)

        if tag == "agent_message_chunk":
            return [self._event(AcpEventKind.TEXT, sequence, session_id, correlation_id, text=text, data=update_object)]
        if tag == "agent_thought_chunk":
            return [self._event(AcpEventKind.THINKING, sequence, session_id, correlation_id, text=text, data=update_object)]
        if tag == "tool_call":
            return [
                self._event(
                    AcpEventKind.TOOL_START,
                    sequence,
                    session_id,
                    correlation_id,
                    status=self._text(update_object.get("status")),
                    text=self._text(update_object.get("title")),
                    data=update_object,
                )
            ]
        if tag == "tool_call_update":
            status = self._text(update_object.get("status"))
            events = [
                self._event(
                    AcpEventKind.TOOL_UPDATE,
                    sequence,
                    session_id,
                    correlation_id,
                    status=status,
                    text=text or self._raw_output_text(update_object),
                    data=update_object,
                )
            ]
            if status in self._TERMINAL_TOOL_STATES:
                events.append(
                    self._event(
                        AcpEventKind.TOOL_RESULT,
                        sequence,
                        session_id,
                        correlation_id,
                        status=status,
                        text=text or self._raw_output_text(update_object),
                        data=update_object,
                    )
                )
            return events
        if tag == "usage_update":
            return [self._event(AcpEventKind.USAGE, sequence, session_id, data=update_object)]
        return [
            self._event(
                AcpEventKind.PROTOCOL_UPDATE,
                sequence,
                session_id,
                correlation_id,
                status=tag or None,
                data=update_object,
            )
        ]

    def _event(
        self,
        kind: AcpEventKind,
        sequence: int,
        session_id: str | None = None,
        correlation_id: str | None = None,
        *,
        status: str | None = None,
        text: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> NormalizedAcpEvent:
        return NormalizedAcpEvent(
            backend=self.backend,
            kind=kind,
            source_sequence=sequence,
            session_id=session_id if session_id is not None else self.session_id,
            correlation_id=correlation_id,
            status=status,
            text=text,
            data=data or {},
        )

    @staticmethod
    def _request_id(value: Any) -> str | None:
        return str(value) if isinstance(value, (str, int)) else None

    @staticmethod
    def _text(value: Any) -> str | None:
        return value if isinstance(value, str) and value else None

    @classmethod
    def _content_text(cls, value: Any) -> str | None:
        if isinstance(value, dict):
            return cls._text(value.get("text"))
        if isinstance(value, list):
            pieces: list[str] = []
            for item in value:
                if not isinstance(item, dict):
                    continue
                nested = item.get("content")
                text = cls._content_text(nested)
                if text:
                    pieces.append(text)
            return "\n".join(pieces) or None
        return None

    @classmethod
    def _raw_output_text(cls, update: Mapping[str, Any]) -> str | None:
        raw = update.get("rawOutput") or update.get("raw_output")
        if isinstance(raw, str):
            return raw
        if isinstance(raw, dict):
            return cls._text(raw.get("formatted_output") or raw.get("output"))
        return None

    @staticmethod
    def _turn_status(stop_reason: str | None) -> str:
        normalized = (stop_reason or "").lower()
        if normalized in {"cancelled", "canceled"}:
            return "cancelled"
        if normalized in {"end_turn", "endturn", "completed", "complete", "stop"}:
            return "completed"
        if normalized in {"error", "failed", "max_turns"}:
            return "failed"
        return "unknown"



OutputEvent = NormalizedAcpEvent
OutputKind = AcpEventKind
