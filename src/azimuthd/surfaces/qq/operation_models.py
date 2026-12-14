"""Typed QQ domain requests, independent of the retired Controller HTTP app."""
from typing import Any, Literal
from pydantic import BaseModel, Field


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
