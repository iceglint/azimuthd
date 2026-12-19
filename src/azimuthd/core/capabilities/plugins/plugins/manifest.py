"""Host-owned manifests. No workspace declaration is trusted for execution."""

import json
import re
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Name = Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_-]*$")]
Access = Literal["public", "private", "scoped"]


class Operation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    subcommand: Name
    access: Access
    summary: str = ""


class Manifest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    name: Name
    command: Name
    aliases: tuple[Name, ...] = ()
    access: Access
    operations: dict[Name, Operation] = {}
    category: str = ""
    keywords: tuple[str, ...] = ()
    doc: str | None = None

    @model_validator(mode="after")
    def check(self):
        if self.name.casefold() == "index":
            raise ValueError("reserved card name")
        if self.doc is not None:
            p = Path(self.doc)
            if (
                not self.doc
                or p.is_absolute()
                or ".." in p.parts
                or re.search(r"[\\:\x00]", self.doc)
            ):
                raise ValueError("doc must be a path inside the plugin")
        if len({op.subcommand for op in self.operations.values()}) != len(
            self.operations
        ):
            raise ValueError("ambiguous subcommand")
        return self

    @classmethod
    def load(cls, path):
        path = Path(path)
        if path.is_symlink() or path.parent.is_symlink():
            raise ValueError("plugin manifest must reside inside the registry")
        data = json.loads(path.read_bytes())
        if isinstance(data, dict):
            # Legacy manifest metadata is accepted only at this ingestion
            # boundary. It is not part of the invocation descriptor.
            for key in ("allowed_tags", "deny_tags", "min_trust_tier",
                        "deny_controllers", "allowed_controllers"):
                data.pop(key, None)
        manifest = cls.model_validate(data)
        if manifest.doc:
            doc = (path.parent / manifest.doc).resolve(strict=True)
            if not doc.is_relative_to(path.parent.resolve()) or not doc.is_file():
                raise ValueError("invalid plugin document")
        return manifest
