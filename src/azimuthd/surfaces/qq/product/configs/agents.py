from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, Literal

from azimuthd.core.policy.models.surface_harness import DEFAULT_AGY_MODEL
from pydantic import BeforeValidator, Field, SecretStr, field_validator, model_validator

from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, ExecutablePath, FrozenConfigModel


AgentName = Literal["agy", "codex", "opencode", "dsh"]
SandboxMode = Literal["workspace-write", "danger-full-access"]
PlaywrightCapability = Literal["vision", "pdf"]


def _optional_text(value: Any) -> str | None:
    return str(value).strip() if value else None


OptionalText = Annotated[str | None, BeforeValidator(_optional_text)]


class PlaywrightConfig(FrozenConfigModel):
    node_executable: ExecutablePath
    mcp_entrypoint: ExecutablePath
    chromium_executable: ExecutablePath
    capabilities: tuple[PlaywrightCapability, ...] = Field(
        default=("vision", "pdf"),
        min_length=1,
    )

    @field_validator("capabilities")
    @classmethod
    def require_unique_capabilities(
        cls,
        value: tuple[PlaywrightCapability, ...],
    ) -> tuple[PlaywrightCapability, ...]:
        if len(set(value)) != len(value):
            raise ValueError("codex.playwright.capabilities must not contain duplicates")
        return value


class CodexConfig(FrozenConfigModel):
    executable: ExecutablePath
    voice_executable: ExecutablePath | None = None
    model: OptionalText = None
    model_provider: OptionalText = None
    effort: OptionalText = None
    turn_timeout_seconds: float = 9000
    playwright: PlaywrightConfig | None = None
    base_instructions_config: AbsolutePath | None = None


class AgySummaryConfig(FrozenConfigModel):
    credential_file: AbsolutePath
    model: str | None = Field(default=DEFAULT_AGY_MODEL, pattern=r"^gemini-[a-zA-Z0-9.\-]+$")
    proxy: str | None = None
    timeout_seconds: float = Field(default=30, gt=0)
    interval_seconds: float = Field(default=90, gt=0)


class AgyConfig(FrozenConfigModel):
    home: AbsolutePath | None = None
    failure_report_command: list[str] = Field(default_factory=list)
    thinking_summary: AgySummaryConfig | None = None
    executable: ExecutablePath
    project_id: str = Field(min_length=1)
    model: OptionalText = None
    effort: OptionalText = None
    turn_timeout_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    # Historical print-process settings, not deadlines for Cortex ACP turns.
    print_timeout_seconds: float = 3300
    process_timeout_seconds: float = 3600

    @model_validator(mode="after")
    def require_process_timeout_to_cover_print(self) -> "AgyConfig":
        if self.thinking_summary is not None and self.home is None:
            raise ValueError("AGY thinking summaries require an explicit native home")
        if self.process_timeout_seconds < self.print_timeout_seconds:
            raise ValueError("AGY process timeout must cover print timeout")
        return self


class OpenCodeProviderConfig(FrozenConfigModel):
    api_key: SecretStr
    base_url: str = Field(min_length=1)

    @field_validator("base_url", mode="before")
    @classmethod
    def normalize_base_url(cls, value: Any) -> str:
        return str(value or "").strip().rstrip("/")

    @classmethod
    def load(cls, path: str | Path) -> "OpenCodeProviderConfig":
        import yaml

        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        provider = (raw.get("providers") or {}).get("doubao") or {}
        return cls.model_validate(provider)


class OpenCodeConfig(FrozenConfigModel):
    executable: ExecutablePath
    provider_config: AbsolutePath
    model: str = Field(min_length=1)
    startup_timeout_seconds: float = Field(default=30, gt=0)
    turn_timeout_seconds: float = Field(default=3600, gt=0)

    @field_validator("model", mode="before")
    @classmethod
    def normalize_model(cls, value: Any) -> str:
        return str(value or "").strip()
