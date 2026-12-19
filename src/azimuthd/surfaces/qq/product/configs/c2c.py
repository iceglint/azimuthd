from __future__ import annotations

from typing import Literal

from pydantic import AnyHttpUrl, ConfigDict, Field

from azimuthd.surfaces.qq.product.configs.base import FrozenConfigModel
from azimuthd.surfaces.qq.product.configs.qq import PositiveQQId


class _StrictC2CConfig(FrozenConfigModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        populate_by_name=True,
        str_strip_whitespace=True,
        validate_default=True,
    )


class ControllerMessageTarget(_StrictC2CConfig):
    loopback_url: AnyHttpUrl


class ControllerMessageSource(_StrictC2CConfig):
    alias: str | None = Field(default=None, min_length=1, max_length=64)
    presentation: Literal["visible_echo", "final_only"] = "visible_echo"


class ControllerMessagingConfig(_StrictC2CConfig):
    outgoing: dict[
        PositiveQQId,
        dict[PositiveQQId, ControllerMessageTarget],
    ] = Field(default_factory=dict)
    incoming: dict[
        PositiveQQId,
        dict[PositiveQQId, ControllerMessageSource],
    ] = Field(default_factory=dict)
