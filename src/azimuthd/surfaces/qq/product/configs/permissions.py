from __future__ import annotations

from ipaddress import ip_address
import re
from typing import Any

from pydantic import Field, field_validator

from azimuthd.surfaces.qq.product.configs.base import FrozenConfigModel


_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")


class ServiceIngressConfig(FrozenConfigModel):
    """One stable host through which a public Agent reaches published services."""

    port: int = Field(default=18180, ge=1, le=65535)
    host: str = Field(min_length=1, max_length=253)

    @field_validator("host", mode="before")
    @classmethod
    def require_exact_host(cls, value: Any) -> str:
        host = str(value or "").strip().lower().rstrip(".")
        forbidden = ("://", "/", "*", "[", "]", ":")
        if not host or any(token in host for token in forbidden):
            raise ValueError(
                "service_ingress.host must be one exact IPv4 literal or hostname "
                "without a scheme, port, path, or wildcard"
            )
        try:
            address = ip_address(host)
        except ValueError:
            labels = host.split(".")
            if any(not _HOST_LABEL.fullmatch(label) for label in labels):
                raise ValueError(
                    "service_ingress.host must be one exact IPv4 literal or hostname "
                    "without a scheme, port, path, or wildcard"
                ) from None
            return host
        if address.version != 4:
            raise ValueError(
                "service_ingress.host currently supports IPv4 literals only"
            )
        return str(address)

    @property
    def requires_local_binding(self) -> bool:
        """Hostnames need Codex's explicit local-resolution opt-in; IP literals do not."""

        try:
            ip_address(self.host)
        except ValueError:
            return True
        return False
