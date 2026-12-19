from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import urlparse

from pydantic import BeforeValidator, Field, ValidationInfo, field_validator, model_validator

from azimuthd.surfaces.qq.product.configs.agents import AgentName, SandboxMode
from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, FrozenConfigModel
from azimuthd.surfaces.qq.product.configs.paths import paths_overlap
from azimuthd.surfaces.qq.product.configs.permissions import ServiceIngressConfig
from azimuthd.surfaces.qq.product.route_policy import DEFAULT_PUBLIC_REPLY_WINDOW


AccessMode = Literal["private", "public", "semi_public"]
SubscriptionMode = Literal["all", "at", "admin_at"]
CodexThreadMode = Literal["persistent", "per_request"]
QQThreadMode = Literal["routed", "coordinator", "direct"]
EngineeringMethodologyMode = Literal["off", "prerelease", "enabled"]
QQContextFormat = Literal["pure-v1", "snapshot-v1", "compact-v1"]

DEFAULT_QQ_CONTEXT_WINDOW_K = 20
DEFAULT_QQ_PUBLIC_REPLY_REUSE_SECONDS = DEFAULT_PUBLIC_REPLY_WINDOW
DEFAULT_QQ_PUBLIC_UNQUOTED_REUSE_SECONDS = 0
DEFAULT_QQ_PUBLIC_CANDIDATE_WINDOW_SECONDS = 0
DEFAULT_QQ_PUBLIC_ROUTER_MAX_CANDIDATES = 3
DEFAULT_QQ_PUBLIC_UNQUOTED_SHORT_BURST_SECONDS = 45
DEFAULT_QQ_PUBLIC_REUSE_MAX_TURNS = 0
DEFAULT_QQ_PUBLIC_REUSE_MAX_INPUT_TOKENS = 0
DEFAULT_QQ_ROUTER_TIMEOUT_SECONDS = 12.0
DEFAULT_QQ_ROUTER_MAX_CANDIDATES = 8
DEFAULT_QQ_REPLY_CHAIN_MAX_HOPS = 5
DEFAULT_QQ_SCHEDULED_IMAGE_FORWARD_THRESHOLD = 3
DEFAULT_QQ_PROGRESS_BOX_INTERVAL_SECONDS = 900.0


def positive_qq_id(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not text.isdigit() or int(text) <= 0:
        raise ValueError(f"{field} must be a positive QQ identifier")
    return text


def _qq_id(value: Any) -> str:
    return positive_qq_id(value, "QQ identifier")


def _lower_text(value: Any) -> str:
    return str(value or "").strip().lower()


PositiveQQId = Annotated[str, BeforeValidator(_qq_id)]
NormalizedAgentName = Annotated[AgentName, BeforeValidator(_lower_text)]
NormalizedAccessMode = Annotated[AccessMode, BeforeValidator(_lower_text)]
NormalizedSandboxMode = Annotated[SandboxMode, BeforeValidator(_lower_text)]
NormalizedSubscriptionMode = Annotated[SubscriptionMode, BeforeValidator(_lower_text)]
ToolTraceRendererMode = Literal["embedded", "service"]


class MobilePresenceConfig(FrozenConfigModel):
    controller_id: str = Field(min_length=1, max_length=64)
    heartbeat_seconds: int = Field(default=10, ge=5, le=60)
    lease_seconds: int = Field(default=30, le=300)
    dispatch_timeout_seconds: int = Field(default=8, ge=2, le=30)

    @model_validator(mode="after")
    def require_lease_to_cover_heartbeat(self) -> "MobilePresenceConfig":
        if self.lease_seconds < self.heartbeat_seconds * 2:
            raise ValueError(
                "mobile_presence.lease_seconds must be at least twice heartbeat_seconds"
            )
        return self


class BrowserProfileConfig(FrozenConfigModel):
    user_data_dir: AbsolutePath
    output_dir: AbsolutePath


class ExecutionResourcesConfig(FrozenConfigModel):
    """Per-binding authority for a bounded Codex execution subtree."""

    cgroup_path: AbsolutePath
    memory_max_bytes: int = Field(ge=256 * 1024 * 1024)
    system_root: AbsolutePath
    data_root: AbsolutePath
    analysis_environment: AbsolutePath
    additional_writable_roots: tuple[AbsolutePath, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_resource_authorities(self) -> "ExecutionResourcesConfig":
        cgroup_root = Path("/sys/fs/cgroup")
        if self.cgroup_path == cgroup_root or cgroup_root not in self.cgroup_path.parents:
            raise ValueError("execution cgroup_path must be below /sys/fs/cgroup")
        if self.cgroup_path.name != "codex-execution":
            raise ValueError("execution cgroup_path must use the dedicated codex-execution child")
        if paths_overlap(self.system_root, self.data_root):
            raise ValueError("execution system_root and data_root must not overlap")
        if self.analysis_environment != self.data_root and self.data_root not in self.analysis_environment.parents:
            raise ValueError("analysis_environment must be inside data_root")
        for root in self.additional_writable_roots:
            if root != self.data_root and self.data_root not in root.parents:
                raise ValueError("additional writable roots must be inside data_root")
        return self


class ActiveParticipationConfig(FrozenConfigModel):
    enabled: bool = False


class GroupBinding(FrozenConfigModel):
    group_id: PositiveQQId
    agent: NormalizedAgentName
    access: NormalizedAccessMode = "private"
    workspace: AbsolutePath
    env_path: AbsolutePath
    codex_home: AbsolutePath | None = None
    history_image_retention_days: int | None = None
    history_source_aliases: dict[str, PositiveQQId] = Field(default_factory=dict)
    authorized_senders: frozenset[PositiveQQId] | None = Field(
        default=None,
        min_length=1,
    )
    subscription_modes_override: tuple[NormalizedSubscriptionMode, ...] | None = Field(
        default=None,
        min_length=1,
        validation_alias="subscription_modes",
    )
    sandbox_mode: NormalizedSandboxMode = "workspace-write"
    controller_owned_final: bool = False
    working_reaction_emoji_id: int | None = None
    completion_reaction_emoji_id: int | None = None
    contextual_social_replies: bool = False
    sticker_keys: tuple[str, ...] = ()
    contextual_message_reactions: bool = False
    agent_process_status_reactions: bool = False
    native_mentions_enabled: bool = False
    codex_idle_timeout_seconds: int | None = Field(default=None, gt=0, strict=True)
    schedules_enabled: bool = False
    schedule_management_scope: Literal["creator", "group"] = "creator"
    autonomous_scheduling: bool = False
    public_approver_ids: frozenset[PositiveQQId] = frozenset()
    visible_source_groups: dict[str, str] = Field(default_factory=dict)
    model_list_enabled: bool = True
    allow_member_calibration: bool = False
    service_ingress: ServiceIngressConfig | None = None
    write_workspace_guidance: bool = True
    mobile_presence: MobilePresenceConfig | None = None
    report_progress_on_natural_updates: bool = False
    auto_project_assistant_outputs: bool = False
    commentary_projection: bool = True
    tool_trace_projection: bool = False
    reasoning_summary_projection: Literal["off", "concise", "detailed"] = "off"
    tool_trace_renderer: ToolTraceRendererMode = "embedded"
    markdown_service_url: str | None = None
    tool_trace_service_url: str | None = None
    tool_trace_service_version: Literal[1, 2] = 1
    dispatch_standalone_voice: bool = False
    member_context_enabled: bool = False
    cross_group_impressions_dir: AbsolutePath | None = None
    subjects_identity_map_path: AbsolutePath | None = None
    shared_preferences_path: AbsolutePath | None = None
    profiles_v1: bool = False
    codex_thread_mode: CodexThreadMode = "persistent"
    qq_thread_mode: QQThreadMode = "routed"
    coordinator_slack_channel: str | None = None
    engineering_methodology: EngineeringMethodologyMode = "off"
    # First heartbeat (default 15 min); subsequent heartbeats use twice this
    # interval. Zero continues to disable the reporter, including stage cards.
    progress_box_interval_seconds: float | None = Field(default=None, ge=0)
    progress_box_render_image: bool = True
    qq_context_format: QQContextFormat = "pure-v1"
    qq_context_window_k: int | None = Field(default=None, gt=0)
    qq_public_reply_reuse_seconds: int | None = Field(default=None, ge=0)
    qq_public_unquoted_reuse_seconds: int | None = Field(default=None, ge=0)
    qq_public_candidate_window_seconds: int | None = Field(default=None, ge=0)
    qq_public_router_max_candidates: int | None = Field(default=None, gt=0)
    qq_public_unquoted_short_burst_seconds: int | None = Field(default=None, ge=0)
    qq_public_reuse_max_turns: int | None = Field(default=None, ge=0)
    qq_public_reuse_max_input_tokens: int | None = Field(default=None, ge=0)
    qq_router_timeout_seconds: float | None = Field(default=None, gt=0)
    qq_router_max_candidates: int | None = Field(default=None, gt=0)
    qq_reply_chain_max_hops: int | None = Field(default=None, ge=0)
    qq_scheduled_image_forward_threshold: int | None = Field(default=None, ge=0)
    qq_text_forward_threshold: int | None = Field(default=None, gt=0)
    active_participation: ActiveParticipationConfig = Field(default_factory=ActiveParticipationConfig)
    content_refusal_recovery: dict[str, Any] | bool | None = None
    browser_profiles: dict[str, "BrowserProfileConfig"] = Field(
        default_factory=dict
    )
    execution_resources: ExecutionResourcesConfig | None = None

    @field_validator("content_refusal_recovery", mode="before")
    @classmethod
    def require_valid_content_refusal_recovery(cls, value: Any) -> dict[str, Any] | None:
        if value is None:
            return None
        from azimuthd.core.edge.ports.provider_refusal import normalize_content_refusal_recovery
        return normalize_content_refusal_recovery(value)

    @field_validator("qq_text_forward_threshold", mode="before")
    @classmethod
    def require_valid_text_forward_threshold(cls, value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, bool):
            raise ValueError("qq_text_forward_threshold must be a positive integer")
        threshold = int(value)
        if threshold <= 0:
            raise ValueError("qq_text_forward_threshold must be a positive integer")
        return threshold

    @field_validator("qq_scheduled_image_forward_threshold", mode="before")
    @classmethod
    def require_valid_scheduled_image_forward_threshold(cls, value: Any) -> int | None:
        if value is None:
            return None
        threshold = int(value)
        if threshold < 0 or threshold == 1:
            raise ValueError("qq_scheduled_image_forward_threshold must be 0 (off) or >= 2")
        return threshold

    @field_validator("history_image_retention_days", mode="before")
    @classmethod
    def require_positive_history_retention(cls, value: Any) -> int | None:
        if value is None:
            return None
        retention = int(value)
        if retention <= 0:
            raise ValueError("history_image_retention_days must be positive")
        return retention

    @field_validator("history_source_aliases", mode="before")
    @classmethod
    def normalize_history_source_aliases(cls, value: Any) -> dict[str, Any]:
        if value is None:
            return {}
        if not isinstance(value, dict):
            raise ValueError("history_source_aliases must be a mapping")
        normalized: dict[str, Any] = {}
        for raw_alias, group_id in value.items():
            alias = str(raw_alias or "").strip().casefold()
            if not alias or len(alias) > 64:
                raise ValueError("history source aliases must be 1..64 characters")
            if alias.isdigit():
                raise ValueError("history source aliases cannot be QQ group identifiers")
            if alias in normalized:
                raise ValueError(f"duplicate history source alias: {alias}")
            normalized[alias] = group_id
        return normalized

    @field_validator(
        "working_reaction_emoji_id",
        "completion_reaction_emoji_id",
        mode="before",
    )
    @classmethod
    def require_positive_reaction_id(
        cls,
        value: Any,
        info: ValidationInfo,
    ) -> int | None:
        if value is None:
            return None
        reaction_id = int(value)
        if reaction_id <= 0:
            raise ValueError(f"{info.field_name} must be positive")
        return reaction_id

    @model_validator(mode="after")
    def validate_binding_policy(self) -> "GroupBinding":
        if self.is_public and self.sandbox_mode != "workspace-write":
            raise ValueError("public QQ bindings require a workspace sandbox")
        if self.history_image_retention_days is not None and (
            self.agent not in {"codex", "agy", "dsh"} or not (self.is_public or self.is_semi_public)
        ):
            raise ValueError(
                f"binding {self.group_id}: history image archival requires public Codex access"
            )
        if self.history_source_aliases and self.agent not in {"codex", "agy", "opencode"}:
            raise ValueError(
                f"binding {self.group_id}: history source aliases require Codex or OpenCode"
            )
        if self.group_id in self.history_source_aliases.values():
            raise ValueError(
                f"binding {self.group_id}: history source aliases cannot target the bound group"
            )
        if self.controller_owned_final and (
            self.agent not in {"codex", "agy", "opencode"} or self.is_public
        ):
            raise ValueError(
                f"binding {self.group_id}: controller-owned final requires a private coding agent"
            )
        if self.contextual_social_replies and (
            self.agent not in {"codex", "agy", "dsh"} or not (self.is_public or self.is_semi_public)
        ):
            raise ValueError(
                f"binding {self.group_id}: contextual social replies require public Codex"
            )
        if self.contextual_message_reactions and self.agent not in {"codex", "agy", "dsh"}:
            raise ValueError(
                f"binding {self.group_id}: contextual message reactions require Codex"
            )
        if self.agent_process_status_reactions and self.agent not in {"codex", "agy", "dsh"}:
            raise ValueError(
                f"binding {self.group_id}: Agent process status reactions require Codex"
            )
        if self.agent_process_status_reactions and {
            self.working_reaction_emoji_id,
            self.completion_reaction_emoji_id,
        }.intersection({314, 373, 268, 357}):
            raise ValueError(
                f"binding {self.group_id}: Agent process status reactions must not reuse "
                "Controller lifecycle reaction IDs"
            )
        if self.browser_profiles and (
            self.agent not in {"codex", "agy"} or self.is_public
        ):
            raise ValueError(
                f"binding {self.group_id}: browser profiles require private Codex"
            )
        if self.service_ingress is not None and (
            self.agent not in {"codex", "agy", "dsh"} or not (self.is_public or self.is_semi_public)
        ):
            raise ValueError(
                f"binding {self.group_id}: service_ingress requires public Codex"
            )
        if self.mobile_presence is not None:
            if self.agent not in {"codex", "agy"} or self.is_public:
                raise ValueError(
                    f"binding {self.group_id}: mobile_presence requires private Codex"
                )
            if self.subscription_modes_override != ("all",):
                raise ValueError(
                    f"binding {self.group_id}: mobile_presence requires "
                    "subscription_modes ['all']"
                )
        if self.report_progress_on_natural_updates and (
            self.agent not in {"codex", "agy"} or self.is_public
        ):
            raise ValueError(
                f"binding {self.group_id}: natural progress reporting requires private Codex"
            )
        if self.auto_project_assistant_outputs and (
            self.agent not in {"codex", "agy"} or (self.agent == "codex" and self.is_public)
        ):
            raise ValueError(
                f"binding {self.group_id}: automatic assistant output projection "
                "requires private Codex"
            )
        if self.auto_project_assistant_outputs and (
            self.report_progress_on_natural_updates or self.controller_owned_final
        ):
            raise ValueError(
                f"binding {self.group_id}: automatic assistant output projection "
                "cannot be combined with legacy progress or controller-owned final"
            )
        if self.tool_trace_projection and not self.auto_project_assistant_outputs:
            raise ValueError(
                f"binding {self.group_id}: tool trace projection requires "
                "automatic assistant output projection"
            )
        if self.tool_trace_projection and (
            self.agent not in {"codex", "agy"} or (self.agent == "codex" and self.is_public)
        ):
            raise ValueError(
                f"binding {self.group_id}: tool trace projection requires private Codex"
            )
        if self.reasoning_summary_projection != "off" and not self.tool_trace_projection:
            raise ValueError(
                f"binding {self.group_id}: reasoning summary projection requires "
                "tool trace projection"
            )
        if self.tool_trace_renderer == "service":
            if not self.tool_trace_service_url:
                raise ValueError(
                    f"binding {self.group_id}: service tool trace renderer requires "
                    "tool_trace_service_url"
                )
            parsed = urlparse(self.tool_trace_service_url)
            if (
                parsed.scheme != "http"
                or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
                or parsed.username
                or parsed.password
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    f"binding {self.group_id}: tool trace service must use plain HTTP loopback"
                )
        elif self.tool_trace_service_url is not None:
            raise ValueError(
                f"binding {self.group_id}: tool_trace_service_url requires service renderer"
            )
        elif self.tool_trace_service_version != 1:
            raise ValueError(
                f"binding {self.group_id}: tool_trace_service_version requires service renderer"
            )
        if self.execution_resources is not None and (
            self.agent not in {"codex", "agy"}
            or self.is_public
            or self.sandbox_mode != "workspace-write"
        ):
            raise ValueError(
                f"binding {self.group_id}: execution_resources require private "
                "workspace-write Codex"
            )
        return self

    @property
    def supports_qq_lane(self) -> bool:
        return self.agent in {"codex", "agy", "dsh"}

    @property
    def effective_markdown_service_url(self) -> str | None:
        from azimuthd.surfaces.qq.gateway.protocol.math_auto_render import resolve_markdown_service_url
        return resolve_markdown_service_url(self.markdown_service_url, self.workspace)

    @property
    def is_public(self) -> bool:
        return self.access == "public"

    @property
    def is_semi_public(self) -> bool:
        return self.access == "semi_public"

    @property
    def subscription_modes(self) -> tuple[str, ...]:
        if self.subscription_modes_override is not None:
            return self.subscription_modes_override
        return (
            ("at",)
            if self.agent in {"codex", "agy", "opencode", "dsh"} and (self.is_public or self.is_semi_public)
            else ("all",)
        )

    @property
    def accepts_all_senders(self) -> bool:
        return self.agent in {"codex", "agy", "opencode", "dsh"} and (self.is_public or self.is_semi_public)

    @property
    def allows_steer(self) -> bool:
        return self.agent in {"codex", "agy", "opencode", "dsh"}

    @property
    def archives_history_images(self) -> bool:
        return self.history_image_retention_days is not None

    def accepts_sender(
        self,
        sender_id: str,
        global_authorized_senders: frozenset[str],
    ) -> bool:
        if self.accepts_all_senders:
            return True
        allowed = self.authorized_senders or global_authorized_senders
        return sender_id in allowed
