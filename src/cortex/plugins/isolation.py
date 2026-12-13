import json
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from .policy import is_public_or_bridge_context as is_public_or_bridge_context, permits_access

# The portable manifest has an explicit private floor; deployed v1 host
# manifests use the compatibility levels in host_registry.TIERS instead.
_LEVELS = {"public": 0, "semi_public": 1, "private": 2}


class Rules(BaseModel):
    model_config = ConfigDict(extra="forbid")
    allow: tuple[str, ...] = ()
    deny: tuple[str, ...] = ()


class PolicyEvaluator(BaseModel):
    model_config = ConfigDict(extra="forbid")
    controllers: dict[str, Rules] = {}

    @classmethod
    def load(cls, path=None):
        return cls.model_validate(json.loads(Path(path).read_text()) if path else {})

    def permits(self, p, command, args, controller_id, tier):
        if not controller_id or tier not in _LEVELS:
            return False
        if command not in (p.command, *p.aliases):
            return False
        rules = self.controllers.get(controller_id, Rules())
        if p.name in rules.deny:
            return False
        grant = p.name in rules.allow or controller_id in p.allowed_controllers
        if not p.operations:
            return permits_access(p.access, tier, _LEVELS, grant)
        if command != p.command or not args:
            return False
        for key, op in p.operations.items():
            if op.subcommand == args[0]:
                selector = p.name + ":" + key
                return permits_access(
                    p.access, tier, _LEVELS, grant, minimum=op.access,
                    operation_grant=selector in rules.allow, operation_denied=selector in rules.deny,
                )
        return False
