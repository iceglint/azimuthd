from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any, TypeVar

from pydantic import BaseModel, BeforeValidator, ConfigDict

from azimuthd.surfaces.qq.product.configs.paths import absolute_path, executable_path


def _absolute_path(value: Any) -> Path:
    return absolute_path(value, "path")


def _executable_path(value: Any) -> Path:
    return executable_path(value, "executable")


AbsolutePath = Annotated[Path, BeforeValidator(_absolute_path)]
ExecutablePath = Annotated[Path, BeforeValidator(_executable_path)]


class FrozenConfigModel(BaseModel):
    """Validated immutable configuration loaded at process boundaries."""

    model_config = ConfigDict(
        # Controller configuration is also the deployment/runtime capability
        # contract.  Silently ignoring a field lets an older or incomplete
        # build start while a configured capability is absent.
        extra="forbid",
        frozen=True,
        populate_by_name=True,
        str_strip_whitespace=True,
        validate_default=True,
    )


ConfigModelT = TypeVar("ConfigModelT", bound=FrozenConfigModel)


def validated_model_copy(
    model: ConfigModelT,
    /,
    **changes: Any,
) -> ConfigModelT:
    """Return an updated config model after validating the complete result."""

    values = {
        field_name: getattr(model, field_name)
        for field_name in type(model).model_fields
    }
    values.update(changes)
    return type(model).model_validate(values)
