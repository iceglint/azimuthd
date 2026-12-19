from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from pydantic import ConfigDict, Field, field_validator

from azimuthd.surfaces.qq.product.configs.base import FrozenConfigModel
from azimuthd.surfaces.qq.product.configs.paths import expand_user_path


class GatewayCredentials(FrozenConfigModel):
    # This projection reads a qqbot-owned object that legitimately contains
    # fields unrelated to the Controller's gateway credentials.
    model_config = ConfigDict(extra="ignore", frozen=True)

    api_proxy: str
    api_key: str = Field(min_length=1)

    @field_validator("api_proxy", mode="before")
    @classmethod
    def validate_api_proxy(cls, value: Any) -> str:
        api_proxy = str(value or "").strip().rstrip("/")
        parsed = urlparse(api_proxy)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("QQ gateway api_proxy must be an HTTP(S) URL")
        return api_proxy

    @field_validator("api_key", mode="before")
    @classmethod
    def validate_api_key(cls, value: Any) -> str:
        api_key = str(value or "").strip()
        if not api_key:
            raise ValueError("QQ gateway api_key must not be empty")
        return api_key


def load_qq_gateway_credentials(path: str | Path) -> GatewayCredentials:
    source = expand_user_path(path).resolve()
    raw: Any = json.loads(source.read_text(encoding="utf-8"))
    try:
        qq = raw["platforms"]["qq"]
    except (KeyError, TypeError) as exc:
        raise ValueError("credential source has no platforms.qq object") from exc
    if not isinstance(qq, dict):
        raise ValueError("credential source platforms.qq must be an object")
    return GatewayCredentials.model_validate(qq)
