from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from pydantic import Field, SecretStr, field_validator

from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, FrozenConfigModel
from azimuthd.core.runtime.turns.environment import current_host_environment, inherited_host_environment
from azimuthd.surfaces.qq.product.configs.qq import GroupBinding


CONTROLLER_URL_ENV = "QQ_AGENT_CONTROLLER_URL"
BOUND_GROUP_ENV = "QQ_AGENT_BOUND_GROUP_ID"
PUBLIC_WORKSPACE_ENV = "QQ_AGENT_PUBLIC_WORKSPACE"
CORE_DB_ENV = "QQ_AGENT_CORE_DB"
GATEWAY_DB_ENV = "QQ_AGENT_GATEWAY_DB"
CONTROLLER_OWNED_FINAL_ENV = "QQ_AGENT_CONTROLLER_OWNED_FINAL"
CONTEXTUAL_SOCIAL_REPLIES_ENV = "QQ_AGENT_CONTEXTUAL_SOCIAL_REPLIES"
CONTEXTUAL_MESSAGE_REACTIONS_ENV = "QQ_AGENT_CONTEXTUAL_MESSAGE_REACTIONS"
SCHEDULES_ENABLED_ENV = "QQ_AGENT_SCHEDULES_ENABLED"
AUTO_PROJECT_ASSISTANT_OUTPUTS_ENV = "QQ_AGENT_AUTO_PROJECT_ASSISTANT_OUTPUTS"
MEMBER_CONTEXT_ENABLED_ENV = "QQ_AGENT_MEMBER_CONTEXT_ENABLED"
MARKDOWN_IMAGES_ENV = "QQ_AGENT_MARKDOWN_IMAGES"
GROUP_BACKSTAGE_ENV = "QQ_AGENT_GROUP_BACKSTAGE"
WORKSPACE_TUNING_ENV = "QQ_AGENT_WORKSPACE_TUNING"
NATIVE_MENTIONS_ENV = "QQ_AGENT_NATIVE_MENTIONS"


class AgentProcessConfig(FrozenConfigModel):
    """Typed environment contract shared by Agent and Controller MCP processes."""

    controller_url: str = "http://127.0.0.1:9131"
    bound_group_id: str | None = None
    public_workspace: AbsolutePath | None = None
    controller_owned_final: bool = False
    contextual_social_replies: bool = False
    contextual_message_reactions: bool = False
    native_mentions_enabled: bool = False
    schedules_enabled: bool = False
    auto_project_assistant_outputs: bool = False
    member_context_enabled: bool = False
    markdown_images_enabled: bool = False
    group_backstage: bool = False
    workspace_tuning: bool = False
    codex_home: AbsolutePath | None = None
    core_db: AbsolutePath | None = None
    gateway_db: AbsolutePath | None = None

    @field_validator("controller_url", mode="before")
    @classmethod
    def normalize_controller_url(cls, value: Any) -> str:
        return str(value or "http://127.0.0.1:9131").strip().rstrip("/")

    @field_validator("bound_group_id", mode="before")
    @classmethod
    def normalize_bound_group(cls, value: Any) -> str | None:
        text = str(value or "").strip()
        return text or None

    @classmethod
    def for_binding(
        cls,
        controller_url: str,
        binding: GroupBinding,
        *,
        group_backstage: bool = False,
        workspace_tuning: bool = False,
        codex_home: Path | None = None,
    ) -> "AgentProcessConfig":
        public = binding.is_public
        return cls(
            controller_url=controller_url,
            bound_group_id=(
                binding.group_id
                if (
                    public
                    or binding.contextual_message_reactions
                    or binding.auto_project_assistant_outputs
                    or binding.native_mentions_enabled
                    or group_backstage
                )
                else None
            ),
            public_workspace=binding.workspace if public else None,
            controller_owned_final=binding.controller_owned_final,
            contextual_social_replies=binding.contextual_social_replies,
            contextual_message_reactions=binding.contextual_message_reactions,
            native_mentions_enabled=(
                binding.native_mentions_enabled
                and not binding.auto_project_assistant_outputs
            ),
            schedules_enabled=not public or binding.schedules_enabled,
            auto_project_assistant_outputs=binding.auto_project_assistant_outputs,
            member_context_enabled=getattr(binding, "member_context_enabled", False),
            markdown_images_enabled=bool(binding.auto_project_assistant_outputs and binding.markdown_service_url),
            group_backstage=group_backstage,
            workspace_tuning=workspace_tuning,
            codex_home=codex_home,
        )

    @classmethod
    def from_environment(
        cls,
        environment: Mapping[str, str] | None = None,
    ) -> "AgentProcessConfig":
        source = current_host_environment() if environment is None else environment
        return cls(
            controller_url=source.get(CONTROLLER_URL_ENV),
            bound_group_id=source.get(BOUND_GROUP_ENV),
            public_workspace=source.get(PUBLIC_WORKSPACE_ENV) or None,
            controller_owned_final=_enabled(source, CONTROLLER_OWNED_FINAL_ENV),
            markdown_images_enabled=_enabled(source, MARKDOWN_IMAGES_ENV),
            contextual_social_replies=_enabled(
                source,
                CONTEXTUAL_SOCIAL_REPLIES_ENV,
            ),
            contextual_message_reactions=_enabled(
                source,
                CONTEXTUAL_MESSAGE_REACTIONS_ENV,
            ),
            native_mentions_enabled=_enabled(source, NATIVE_MENTIONS_ENV),
            schedules_enabled=_enabled(source, SCHEDULES_ENABLED_ENV),
            auto_project_assistant_outputs=_enabled(
                source,
                AUTO_PROJECT_ASSISTANT_OUTPUTS_ENV,
            ),
            member_context_enabled=_enabled(source, MEMBER_CONTEXT_ENABLED_ENV),
            group_backstage=_enabled(source, GROUP_BACKSTAGE_ENV),
            workspace_tuning=_enabled(source, WORKSPACE_TUNING_ENV),
            codex_home=source.get("CODEX_HOME") or None,
            core_db=source.get(CORE_DB_ENV) or None,
            gateway_db=source.get(GATEWAY_DB_ENV) or None,
        )

    def agent_environment(self) -> dict[str, str]:
        environment = {CONTROLLER_URL_ENV: self.controller_url}
        if self.public_workspace is not None:
            environment[PUBLIC_WORKSPACE_ENV] = str(self.public_workspace)
        if self.codex_home is not None:
            environment["CODEX_HOME"] = str(self.codex_home)
        if self.group_backstage:
            environment[GROUP_BACKSTAGE_ENV] = "1"
        if self.workspace_tuning:
            environment[WORKSPACE_TUNING_ENV] = "1"
        return environment

    def mcp_environment(self) -> dict[str, str]:
        environment = self.agent_environment()
        if self.bound_group_id is not None:
            environment[BOUND_GROUP_ENV] = self.bound_group_id
        if self.core_db is not None:
            environment[CORE_DB_ENV] = str(self.core_db)
        if self.gateway_db is not None:
            environment[GATEWAY_DB_ENV] = str(self.gateway_db)
        if self.markdown_images_enabled:
            environment[MARKDOWN_IMAGES_ENV] = "1"
        if self.controller_owned_final:
            environment[CONTROLLER_OWNED_FINAL_ENV] = "1"
        if self.contextual_social_replies:
            environment[CONTEXTUAL_SOCIAL_REPLIES_ENV] = "1"
        if self.contextual_message_reactions:
            environment[CONTEXTUAL_MESSAGE_REACTIONS_ENV] = "1"
        if self.native_mentions_enabled and not self.auto_project_assistant_outputs:
            environment[NATIVE_MENTIONS_ENV] = "1"
        if self.schedules_enabled:
            environment[SCHEDULES_ENABLED_ENV] = "1"
        if self.auto_project_assistant_outputs:
            environment[AUTO_PROJECT_ASSISTANT_OUTPUTS_ENV] = "1"
        if self.member_context_enabled:
            environment[MEMBER_CONTEXT_ENABLED_ENV] = "1"
        return environment


class OpenCodeProcessConfig(FrozenConfigModel):
    """Validated host-environment contract for an OpenCode server process."""

    data_root: AbsolutePath
    config_root: AbsolutePath
    cache_root: AbsolutePath
    volcengine_api_key: SecretStr
    opencode_config_content: str = Field(min_length=1)

    def child_environment(
        self,
        source: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        return inherited_host_environment(
            {
                "XDG_DATA_HOME": str(self.data_root),
                "XDG_CONFIG_HOME": str(self.config_root),
                "XDG_CACHE_HOME": str(self.cache_root),
                "VOLCENGINE_API_KEY": self.volcengine_api_key.get_secret_value(),
                "OPENCODE_CONFIG_CONTENT": self.opencode_config_content,
            },
            source=source,
        )


def public_workspace_from_environment(
    environment: Mapping[str, str] | None = None,
) -> Path | None:
    return AgentProcessConfig.from_environment(environment).public_workspace


def _enabled(environment: Mapping[str, str], name: str) -> bool:
    return str(environment.get(name) or "").strip() == "1"
