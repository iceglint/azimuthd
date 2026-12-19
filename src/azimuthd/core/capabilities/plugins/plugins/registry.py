"""Host plugin declarations and invocation forms. Authority comes from TurnGrant."""

from dataclasses import dataclass
from pathlib import Path

import azimuthd.tools as azimuthd_tools


@dataclass(frozen=True)
class Invocation:
    plugin: str
    command: str
    aliases: tuple[str, ...] = ()
    operation: str | None = None
    subcommand: str | None = None
    summary: str = ""

    @property
    def selector(self):
        return self.plugin if self.operation is None else f"{self.plugin}:{self.operation}"

    def matches(self, command, args):
        return (command in (self.command, *self.aliases)
                and (self.subcommand is None or bool(args) and args[0] == self.subcommand))

    def discovery(self):
        return {
            "command": self.command, "aliases": list(self.aliases),
            "args": [self.subcommand] if self.subcommand is not None else [],
            "summary": self.summary,
        }


def available(grant, form):
    # A plug-in grant is not authority to invoke a host tool (or its daemon).
    return grant.allows("plugin.invoke") and grant.allows_plugin(form.selector)


class Registry:
    """Portable declared CLI catalog (including bundled commands)."""

    def __init__(self, manifests):
        self.manifests = tuple(manifests)
        self.commands = {}
        names = set()
        for plugin in self.manifests:
            if plugin.name in names:
                raise ValueError("duplicate plugin name")
            names.add(plugin.name)
            for command in (plugin.command, *plugin.aliases):
                if command in self.commands:
                    raise ValueError("duplicate plugin command")
                self.commands[command] = plugin

    @classmethod
    def scan(cls, plugins_dir=None, *, include_bundled=True):
        from .manifest import Manifest

        roots = []
        if include_bundled:
            roots.append(Path(azimuthd_tools.__file__).with_name("bundled"))
        if plugins_dir is not None:
            root = Path(plugins_dir)
            if not root.is_dir():
                raise ValueError("missing host plugins directory")
            roots.append(root)
        return cls(Manifest.load(p) for root in roots for p in sorted(root.glob("*/plugin.json")))

    @staticmethod
    def forms(plugin):
        if plugin.operations:
            return (Invocation(plugin.name, plugin.command, plugin.aliases, key, op.subcommand, op.summary)
                    for key, op in plugin.operations.items())
        return (Invocation(plugin.name, plugin.command, plugin.aliases),)

    def authorize(self, command, args, *, grant):
        plugin = self.commands.get(command)
        if plugin is None or not any(form.matches(command, args) and available(grant, form)
                                     for form in self.forms(plugin)):
            raise PermissionError("Operation unavailable")
        return plugin

    def catalog(self, grants):
        """Render the intersection of already compiled grants."""
        grants = tuple(grants)
        result = {}
        for p in self.manifests:
            entries = [
                {"invocation": " ".join([name, *row["args"]]), "summary": row["summary"]}
                for form in self.forms(p) if grants and all(available(g, form) for g in grants)
                for row in (form.discovery(),) for name in (row["command"], *row["aliases"])
            ]
            if entries:
                result[p.name] = {"category": p.category, "keywords": p.keywords, "commands": entries}
        return result
