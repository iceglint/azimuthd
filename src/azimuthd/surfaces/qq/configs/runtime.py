from __future__ import annotations
from azimuthd.surfaces.qq.endpoints import gateway_url, onebot_http_url

import json
import os
from pathlib import Path
import re
from typing import Annotated, Any, Literal

from pydantic import (
    Field,
    StringConstraints,
    ValidationInfo,
    field_validator,
    model_validator,
)

from azimuthd.core.runtime.environment import SHARED_PYTHON_ENV
from azimuthd.surfaces.qq.configs.agents import AgentName, AgyConfig, CodexConfig, OpenCodeConfig, PlaywrightConfig, SandboxMode
from azimuthd.surfaces.qq.configs.base import AbsolutePath, ExecutablePath, FrozenConfigModel
from azimuthd.surfaces.qq.configs.auto_update import AutoUpdateConfig
from azimuthd.surfaces.qq.configs.group_behavior import GroupBehaviorConfig
from azimuthd.surfaces.qq.configs.workspace_tuning import WorkspaceTuningConfig
from azimuthd.surfaces.qq.configs.c2c import ControllerMessagingConfig
from azimuthd.surfaces.qq.configs.paths import expand_user_path, paths_overlap, strict_descendant
from azimuthd.surfaces.qq.configs.qq import AccessMode, GroupBinding, MobilePresenceConfig, PositiveQQId


_GITHUB_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")


def controller_release_identity(default: str) -> str:
    return os.environ.get("QQ_AGENT_CONTROLLER_RELEASE_ID", default).strip() or default


class PRWorkflowConfig(FrozenConfigModel):
    """One trusted, serial repository workflow owned by this Controller."""

    repository: str
    project: Annotated[str, StringConstraints(strip_whitespace=False)] = "default"

    @model_validator(mode="before")
    @classmethod
    def project_default(cls, value):
        if isinstance(value, dict) and "project" not in value:
            from azimuthd.core.plugin_registry import call
            return {**value, "project": call(None, "qq_workflow_project", default="default")}
        return value
    base_branch: str = "main"
    group_id: PositiveQQId
    release_announcement_group_id: PositiveQQId | None = None
    checkout_root: AbsolutePath
    poll_interval_seconds: float = Field(default=60, ge=1, le=3600)
    max_repairs: int = Field(default=2, ge=0, le=10)
    max_platform_failures: int = Field(default=3, ge=1, le=10)
    retry_backoff_seconds: float = Field(default=30, ge=1, le=3600)
    ci_timeout_seconds: int = Field(default=1800, ge=1, le=7200)
    review_timeout_seconds: int = Field(default=1800, ge=1, le=7200)

    @field_validator("repository")
    @classmethod
    def validate_repository(cls, value: str) -> str:
        repository = value.strip()
        if not _GITHUB_REPOSITORY.fullmatch(repository):
            raise ValueError("repository must be one GitHub owner/name pair")
        return repository

    @field_validator("project", mode="before")
    @classmethod
    def validate_project(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        if any(character in value for character in "\0\r\n"):
            raise ValueError("project must be one non-empty line")
        project = value.strip(" \t")
        if not project:
            raise ValueError("project must be one non-empty line")
        return project

    @field_validator("base_branch")
    @classmethod
    def validate_base_branch(cls, value: str) -> str:
        branch = value.strip()
        if (
            not branch
            or branch.startswith(('/', '.'))
            or branch.endswith(('/', '.'))
            or ".." in branch
            or any(character.isspace() for character in branch)
            or any(character in branch for character in "~^:?*[\\\\")
        ):
            raise ValueError("base_branch is not a safe Git ref name")
        return branch


from azimuthd.surfaces.qq.configs.preference_learning import PreferenceLearningConfig


class ControllerConfig(FrozenConfigModel):
    # Alert observation only; None inherits the downloader's budget (120s by
    # default). Does not expire inputs or stop durable media recovery.
    media_retry_grace_seconds: float | None = Field(default=None, ge=0)
    cortex_db: AbsolutePath | None = None
    cortex_media_dir: str = ''
    cortex_artifact_dir: str = ''
    cortex_renderer_url: str | None = None
    preference_learning: PreferenceLearningConfig | None = None
    content_store: AbsolutePath | None = None
    auto_update: AutoUpdateConfig = Field(default_factory=AutoUpdateConfig)
    reliable_intake: bool = False
    # Preserve existing gateway custody when changing the harness implementation.
    # Keys are binding group IDs; omitted bindings keep the standard identity.
    reliable_consumer_ids: dict[str, str] = Field(default_factory=dict)
    reliable_consumer_channels: dict[str, str] = Field(default_factory=dict)
    qqbot_base_url: str = Field(default_factory=gateway_url)
    media_gateway_urls: list[str] = Field(default_factory=list)
    existing_media_dirs: list[str] = Field(default_factory=list)
    download_max_bytes: int = Field(default=64 * 1024 * 1024, gt=0)
    download_timeout_seconds: float = Field(default=180, gt=0)
    napcat_base_url: str | None = Field(default_factory=onebot_http_url)
    qq_gateway_credential_source: AbsolutePath | None = None
    qqbot_route_prefix: str = ""
    qq_gateway_rate_limit_per_minute: int | None = Field(default=None, gt=0)
    qq_gateway_stall_seconds: float = Field(default=600, gt=0)
    internal_host: Literal["127.0.0.1", "::1", "localhost"] = "127.0.0.1"
    internal_port: int = Field(default=9131, ge=1, le=65535)
    internal_base_url: str = ""
    db_path: AbsolutePath
    media_root: AbsolutePath
    controller_python: ExecutablePath
    controller_runtime_prefix: AbsolutePath | None = None
    controller_source_root: AbsolutePath | None = None
    authorized_senders: frozenset[PositiveQQId] = Field(min_length=1)
    bot_qq_id: PositiveQQId
    bindings: dict[str, GroupBinding]
    codex: CodexConfig
    agy: AgyConfig | None = None
    opencode: OpenCodeConfig | None = None
    timezone: str = "Asia/Shanghai"
    history_token_budget: int = Field(default=6000, ge=1)
    poll_timeout_seconds: int = Field(default=60, ge=1, le=150)
    schedule_poll_interval_seconds: float = Field(default=5.0, ge=0.25, le=60)
    attachment_min_free_bytes: int = Field(default=2 * 1024 * 1024 * 1024, ge=0)
    attachment_cleanup_interval_seconds: int = Field(default=3600, ge=60)
    public_task_transfer_limit_bytes: int = Field(default=100 * 1024 * 1024, gt=0)
    attachment_storage_mount: AbsolutePath | None = None
    resource_snapshot_path: AbsolutePath | None = None
    controller_messaging: ControllerMessagingConfig | None = None
    controller_messaging_file: AbsolutePath | None = None
    worker_pool_file: AbsolutePath | None = None
    pr_workflow: PRWorkflowConfig | None = None
    group_behavior: GroupBehaviorConfig | None = None
    workspace_tuning: WorkspaceTuningConfig | None = None

    @classmethod
    def load(cls, path: str | Path) -> "ControllerConfig":
        source = expand_user_path(path).resolve()
        raw = json.loads(source.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("controller config must be a JSON object")
        return cls.model_validate(raw)

    @model_validator(mode="before")
    @classmethod
    def prepare_input(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        prepared = dict(value)
        if "social_access" in prepared:
            raise ValueError(
                "social_access is no longer Controller configuration; install "
                "service-owned Skills and configure service_ingress on the public binding"
            )
        bindings = prepared.get("bindings")
        if isinstance(bindings, dict):
            prepared["bindings"] = {
                str(group_id): (
                    {**binding, "group_id": str(group_id)}
                    if isinstance(binding, dict)
                    else binding
                )
                for group_id, binding in bindings.items()
            }
            has_agy_binding = any(
                isinstance(binding, dict)
                and str(binding.get("agent") or "").strip().lower() == "agy"
                for binding in bindings.values()
            )
            has_opencode_binding = any(
                isinstance(binding, dict)
                and str(binding.get("agent") or "").strip().lower() == "opencode"
                for binding in bindings.values()
            )
        else:
            has_agy_binding = False
            has_opencode_binding = False

        prepared["qqbot_base_url"] = prepared.get("qqbot_base_url") or gateway_url()
        prepared["qq_gateway_stall_seconds"] = prepared.get("qq_gateway_stall_seconds") or 600
        prepared["internal_host"] = prepared.get("internal_host") or "127.0.0.1"
        prepared["internal_port"] = prepared.get("internal_port") or 9131
        prepared["history_token_budget"] = max(
            1, int(prepared.get("history_token_budget") or 6000)
        )
        prepared["poll_timeout_seconds"] = max(
            1, min(150, int(prepared.get("poll_timeout_seconds") or 60))
        )
        prepared["attachment_min_free_bytes"] = max(
            0,
            int(
                2 * 1024 * 1024 * 1024
                if prepared.get("attachment_min_free_bytes") is None
                else prepared["attachment_min_free_bytes"]
            ),
        )
        prepared["attachment_cleanup_interval_seconds"] = max(
            60,
            int(
                3600
                if prepared.get("attachment_cleanup_interval_seconds") is None
                else prepared["attachment_cleanup_interval_seconds"]
            ),
        )
        if not prepared.get("internal_base_url"):
            prepared["internal_base_url"] = (
                f"http://127.0.0.1:{int(prepared['internal_port'])}"
            )
        if not prepared.get("codex"):
            prepared["codex"] = {}
        elif isinstance(prepared["codex"], dict):
            prepared["codex"] = dict(prepared["codex"])
            prepared["codex"]["turn_timeout_seconds"] = (
                prepared["codex"].get("turn_timeout_seconds") or 9000
            )
        if not prepared.get("agy") and not has_agy_binding:
            prepared["agy"] = None
        elif isinstance(prepared.get("agy"), dict):
            prepared["agy"] = dict(prepared["agy"])
            prepared["agy"]["print_timeout_seconds"] = (
                prepared["agy"].get("print_timeout_seconds") or 3300
            )
            prepared["agy"]["process_timeout_seconds"] = (
                prepared["agy"].get("process_timeout_seconds") or 3600
            )
        if not prepared.get("opencode") and not has_opencode_binding:
            prepared["opencode"] = None
        elif isinstance(prepared.get("opencode"), dict):
            prepared["opencode"] = dict(prepared["opencode"])
            prepared["opencode"]["startup_timeout_seconds"] = (
                prepared["opencode"].get("startup_timeout_seconds") or 30
            )
            prepared["opencode"]["turn_timeout_seconds"] = (
                prepared["opencode"].get("turn_timeout_seconds") or 3600
            )
        if not prepared.get("qq_gateway_credential_source"):
            prepared["qq_gateway_credential_source"] = None
        if not prepared.get("attachment_storage_mount"):
            prepared["attachment_storage_mount"] = None
        if not prepared.get("controller_messaging"):
            prepared["controller_messaging"] = None
        if not prepared.get("worker_pool_file"):
            relation_file = prepared.get("controller_messaging_file")
            prepared["worker_pool_file"] = (
                str(Path(str(relation_file)).expanduser().with_name("worker-pool.json"))
                if relation_file
                else None
            )
        if not prepared.get("pr_workflow"):
            prepared["pr_workflow"] = None
        if not prepared.get("group_behavior"):
            prepared["group_behavior"] = None
        if not prepared.get("workspace_tuning"):
            prepared["workspace_tuning"] = None
        return prepared

    @model_validator(mode="after")
    def validate_controller_runtime_identity(self) -> "ControllerConfig":
        prefix = self.controller_runtime_prefix
        source = self.controller_source_root
        if (prefix is None) != (source is None):
            raise ValueError(
                "controller_runtime_prefix and controller_source_root must be configured together"
            )
        if prefix is None:
            return self
        expected_python = prefix / "bin" / "python"
        if self.controller_python.resolve() != expected_python.resolve():
            raise ValueError(
                "controller_python must be the shared runtime prefix bin/python"
            )
        assert source is not None
        if not (source / "cortex_qq" / "__init__.py").is_file():
            raise ValueError(
                "controller_source_root must contain cortex_qq/__init__.py"
            )
        return self

    def controller_runtime_environment(
        self,
        source: dict[str, str] | None = None,
    ) -> dict[str, str]:
        """Return the explicit Controller runtime identity when it is enabled."""

        environment = dict(os.environ if source is None else source)
        prefix = self.controller_runtime_prefix
        source_root = self.controller_source_root
        if prefix is None or source_root is None:
            return environment
        prefix_bin = str(prefix / "bin")
        inherited_path = environment.get("PATH", os.environ.get("PATH", ""))
        path_entries = [
            entry for entry in inherited_path.split(":") if entry and entry != prefix_bin
        ]
        environment.update(
            {
                "PATH": ":".join([prefix_bin, *path_entries]),
                "VIRTUAL_ENV": str(prefix),
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": str(source_root),
            }
        )
        return environment

    @field_validator(
        "qqbot_base_url",
        "napcat_base_url",
        "internal_base_url",
        mode="before",
    )
    @classmethod
    def normalize_base_url(cls, value: Any, info: ValidationInfo) -> str | None:
        if info.field_name == "napcat_base_url" and value in {None, ""}:
            return None
        return str(value).rstrip("/")

    @field_validator("qqbot_route_prefix", mode="before")
    @classmethod
    def normalize_route_prefix(cls, value: Any) -> str:
        route_prefix = str(value or "").strip()
        if route_prefix:
            if not route_prefix.startswith("/") or ".." in route_prefix.split("/"):
                raise ValueError("qqbot_route_prefix must be an absolute URL path")
            route_prefix = "/" + route_prefix.strip("/")
        return route_prefix

    @field_validator("bindings", mode="before")
    @classmethod
    def require_bindings(cls, value: Any) -> Any:
        if not isinstance(value, dict) or not value:
            raise ValueError("bindings must be a non-empty object")
        return value

    @model_validator(mode="after")
    def validate_topology(self, info) -> "ControllerConfig":
        agy_bindings = self.bindings_for_agent("agy")
        codex_bindings = self.bindings_for_agent("codex")
        opencode_bindings = self.bindings_for_agent("opencode")
        coding_bindings = [*codex_bindings, *opencode_bindings, *agy_bindings]
        private_coding = [binding for binding in coding_bindings if not binding.is_public]
        if len(agy_bindings) > 1:
            raise ValueError("config may bind at most one AGY group")
        if agy_bindings and self.agy is None:
            raise ValueError("agy settings are required when an AGY group is bound")
        if not agy_bindings and self.agy is not None and not (info.context or {}).get('native_harness_fallback'):
            raise ValueError("agy settings require an AGY binding")
        if opencode_bindings and self.opencode is None:
            raise ValueError(
                "opencode settings are required when an OpenCode group is bound"
            )
        if not opencode_bindings and self.opencode is not None:
            raise ValueError("opencode settings require an OpenCode binding")

        workspaces = [binding.workspace for binding in self.bindings.values()]
        if len(set(workspaces)) != len(workspaces):
            raise ValueError("binding workspaces must be unique")
        for binding in coding_bindings:
            if not binding.is_public:
                continue
            if private_coding and not any(
                strict_descendant(binding.workspace, private.workspace)
                for private in private_coding
            ):
                raise ValueError(
                    f"binding {binding.group_id}: public workspace must be a strict "
                    "descendant of a private coding-agent workspace"
                )
            # This host deliberately shares one Python environment across IMs
            # and public/private sessions. Sharing dependencies does not make
            # that environment a public writable root (see native_roots.py).
            uses_shared_env = (
                SHARED_PYTHON_ENV is not None
                and binding.env_path.resolve() == SHARED_PYTHON_ENV.resolve()
            )
            if not uses_shared_env and not strict_descendant(binding.env_path, binding.workspace):
                raise ValueError(
                    f"binding {binding.group_id}: public env_path must be inside its workspace "
                    "or use the shared Python environment"
                )
        binding_values = list(self.bindings.values())
        for index, left in enumerate(binding_values):
            for right in binding_values[index + 1 :]:
                if not paths_overlap(left.workspace, right.workspace):
                    continue
                allowed = (
                    left.agent in {"codex", "opencode", "agy"}
                    and right.agent in {"codex", "opencode", "agy"}
                    and left.access != right.access
                    and (
                        strict_descendant(left.workspace, right.workspace)
                        or strict_descendant(right.workspace, left.workspace)
                    )
                )
                if not allowed:
                    raise ValueError(
                        f"binding workspaces overlap: {left.group_id} and {right.group_id}"
                    )
        messaging = self.controller_messaging
        if messaging is not None:
            unbound_sources = set(messaging.outgoing) - set(self.bindings)
            if unbound_sources:
                raise ValueError(
                    "controller_messaging outgoing sources must be local bindings: "
                    + ", ".join(sorted(unbound_sources))
                )
            unbound_targets = set(messaging.incoming) - set(self.bindings)
            if unbound_targets:
                raise ValueError(
                    "controller_messaging incoming targets must be local bindings: "
                    + ", ".join(sorted(unbound_targets))
                )
        pr_workflow = self.pr_workflow
        if pr_workflow is not None:
            binding = self.bindings.get(pr_workflow.group_id)
            if binding is None:
                raise ValueError("pr_workflow.group_id must identify a local binding")
            if binding.agent != "codex" or binding.is_public:
                raise ValueError("pr_workflow requires a private Codex binding")
            senders = binding.authorized_senders or self.authorized_senders
            if len(senders) != 1:
                raise ValueError("pr_workflow requires exactly one authorized sender")
            if not strict_descendant(pr_workflow.checkout_root, binding.workspace):
                raise ValueError(
                    "pr_workflow.checkout_root must be inside its binding workspace"
                )
        for binding in codex_bindings:
            if (
                binding.tool_trace_projection
                and binding.tool_trace_renderer == "embedded"
                and self.codex.playwright is None
            ):
                raise ValueError("tool_trace_projection requires codex.playwright")
            profiles = binding.browser_profiles
            if not profiles:
                continue
            if self.codex.playwright is None:
                raise ValueError("browser_profiles requires codex.playwright")
            locations: list[tuple[str, Path]] = []
            for name, profile in profiles.items():
                if not strict_descendant(profile.user_data_dir, binding.workspace):
                    raise ValueError(
                        f"binding {binding.group_id}: browser profile {name} "
                        "user_data_dir must be inside its workspace"
                    )
                if not strict_descendant(profile.output_dir, binding.workspace):
                    raise ValueError(
                        f"binding {binding.group_id}: browser profile {name} "
                        "output_dir must be inside its workspace"
                    )
                if paths_overlap(profile.user_data_dir, profile.output_dir):
                    raise ValueError(
                        f"binding {binding.group_id}: browser profile {name} paths must not overlap"
                    )
                locations.extend(
                    [
                        (f"{name}.user_data_dir", profile.user_data_dir),
                        (f"{name}.output_dir", profile.output_dir),
                    ]
                )
            for index, (left_name, left_path) in enumerate(locations):
                for right_name, right_path in locations[index + 1 :]:
                    if paths_overlap(left_path, right_path):
                        raise ValueError(
                            f"binding {binding.group_id}: shopping browser profile paths "
                            f"{left_name} and {right_name} must not overlap"
                        )
        if self.group_behavior is not None:
            binding = self.bindings.get(self.group_behavior.group_id)
            if binding is None or not binding.supports_qq_lane:
                raise ValueError("group_behavior.group_id must identify a local Codex binding")
            if self.group_behavior.role == "frontstage" and not binding.is_public:
                raise ValueError("frontstage group_behavior requires a public binding")
            if self.group_behavior.role == "backstage" and binding.is_public:
                raise ValueError("backstage group_behavior requires a private binding")
        if self.workspace_tuning is not None:
            binding = self.bindings.get(self.workspace_tuning.group_id)
            if binding is None or not binding.supports_qq_lane:
                raise ValueError(
                    "workspace_tuning.group_id must identify a local Codex binding"
                )
            if not (binding.is_public or binding.is_semi_public):
                raise ValueError("workspace_tuning requires a public or semi-public binding")
        return self

    def binding_for_agent(self, agent: AgentName) -> GroupBinding:
        matches = self.bindings_for_agent(agent)
        if not matches:
            raise ValueError(f"no {agent} binding is configured")
        if agent in {"codex", "opencode"}:
            private = next(
                (binding for binding in matches if not binding.is_public),
                None,
            )
            return private or matches[0]
        return matches[0]

    def qq_lane_bindings(self) -> list[GroupBinding]:
        return [binding for binding in self.bindings.values() if binding.supports_qq_lane]

    def bindings_for_agent(self, agent: AgentName) -> list[GroupBinding]:
        return [binding for binding in self.bindings.values() if binding.agent == agent]
