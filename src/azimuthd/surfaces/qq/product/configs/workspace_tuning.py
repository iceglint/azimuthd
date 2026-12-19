from __future__ import annotations

import json

from pydantic import Field, model_validator

from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, FrozenConfigModel


class WorkspaceTuningConfig(FrozenConfigModel):
    """Owner-scoped conversational tuning for one Codex workspace."""

    group_id: str = Field(min_length=1)
    state_root: AbsolutePath
    admission_manifest: AbsolutePath
    controller_admission_manifest: AbsolutePath
    block_start: str = "<!-- GROUP TUNING START -->"
    block_end: str = "<!-- GROUP TUNING END -->"

    @model_validator(mode="after")
    def validate_contract(self) -> "WorkspaceTuningConfig":
        if not self.group_id.isdigit() or int(self.group_id) <= 0:
            raise ValueError("workspace_tuning.group_id must be a positive QQ identifier")
        if not self.block_start.strip() or not self.block_end.strip():
            raise ValueError("workspace_tuning block markers must be non-empty")
        if self.block_start == self.block_end:
            raise ValueError("workspace_tuning block markers must differ")
        payload = json.loads(self.controller_admission_manifest.read_text(encoding="utf-8"))
        required = {
            "instruction_id", "direct_sources", "target_document", "block_start",
            "block_end", "carrier_class", "consumer", "situation",
            "required_behavior", "omission_consequence", "scope", "lifetime",
            "invalidation_condition", "authority_effect",
            "narrower_carrier_insufficient",
        }
        if not isinstance(payload, dict) or required - payload.keys():
            raise ValueError("workspace_tuning controller admission manifest is incomplete")
        if payload["instruction_id"] != "GROUP-TUNE-PUBLISH-001":
            raise ValueError("workspace_tuning controller admission instruction is invalid")
        if payload["carrier_class"] != "controller_stable":
            raise ValueError("workspace_tuning controller admission carrier is invalid")
        if payload["target_document"] != "Codex prompt":
            raise ValueError("workspace_tuning controller admission target is invalid")
        if payload["block_start"] != "[WORKSPACE_BEHAVIOR_TUNING]" or payload["block_end"] != "[/WORKSPACE_BEHAVIOR_TUNING]":
            raise ValueError("workspace_tuning controller admission selectors are invalid")
        return self
