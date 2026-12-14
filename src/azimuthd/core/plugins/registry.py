from pathlib import Path
import azimuthd.tools as azimuthd_tools

from .isolation import PolicyEvaluator
from .manifest import Manifest


class Registry:
    def __init__(self, manifests, policy=None):
        self.manifests = tuple(manifests)
        self.policy = policy or PolicyEvaluator()
        self.commands = {}
        names = set()
        for p in self.manifests:
            if p.name in names:
                raise ValueError("duplicate plugin name")
            names.add(p.name)
            for command in (p.command, *p.aliases):
                if command in self.commands:
                    raise ValueError("duplicate plugin command")
                self.commands[command] = p

    @classmethod
    def scan(cls, plugins_dir=None, policy=None, *, include_bundled=True):
        roots = []
        if include_bundled:
                # Installed wheels unpack this directory alongside the Python modules.
                roots.append(Path(azimuthd_tools.__file__).with_name("bundled"))
        if plugins_dir is not None:
                root = Path(plugins_dir)
                if not root.is_dir():
                    raise ValueError("missing host plugins directory")
                roots.append(root)
        return cls(
            (Manifest.load(p) for root in roots for p in sorted(root.glob("*/plugin.json"))),
            policy,
        )

    def authorize(self, command, args, *, controller_id, access_tier):
        p = self.commands.get(command)
        if p is None or not self.policy.permits(
            p, command, args, controller_id, access_tier
        ):
            raise PermissionError("Operation unavailable")
        return p

    def catalog(self, identities):
        """Only return invocation forms authorized for every workspace identity."""
        identities = tuple(identities)
        result = {}
        for p in self.manifests:
            forms = (
                [(p.command, op.subcommand, op.summary) for op in p.operations.values()]
                if p.operations
                else [(c, None, "") for c in (p.command, *p.aliases)]
            )
            entries = []
            for cmd, op, summary in forms:
                if identities and all(
                    self.policy.permits(p, cmd, [op] if op else [], identity, tier)
                    for identity, tier in identities
                ):
                    entries.append(
                        {
                            "invocation": " ".join(filter(None, (cmd, op))),
                            "summary": summary,
                        }
                    )
            if entries:
                result[p.name] = {
                    "category": p.category,
                    "keywords": p.keywords,
                    "commands": entries,
                }
        return result
