from __future__ import annotations

from typing import Literal

from pydantic import Field, model_validator

from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, FrozenConfigModel


class GroupBehaviorConfig(FrozenConfigModel):
    """Optional GROUP product overlay for one Controller instance."""

    role: Literal["frontstage", "backstage"]
    group_id: str = Field(min_length=1)
    state_root: AbsolutePath
    codex_home: AbsolutePath
    memory_root: AbsolutePath | None = None
    publication_base_url: str = ""

    @model_validator(mode="after")
    def validate_role_contract(self) -> "GroupBehaviorConfig":
        if not self.group_id.isdigit() or int(self.group_id) <= 0:
            raise ValueError("group_behavior.group_id must be a positive QQ identifier")
        if self.role == "backstage":
            if self.memory_root is None:
                raise ValueError("backstage group_behavior requires memory_root")
            if not self.publication_base_url.strip():
                raise ValueError("backstage group_behavior requires publication_base_url")
        elif self.memory_root is not None or self.publication_base_url.strip():
            raise ValueError(
                "frontstage group_behavior cannot configure memory_root or publication_base_url"
            )
        return self
