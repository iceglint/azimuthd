"""Register CLI projection commands without owning admission or transport."""

from functools import partial

from .projection import sync, verify
from .registry import Registry


def register(sub, *, resolve_grants):
    actions = sub.add_parser("plugins").add_subparsers(dest="action", required=True)
    for name in ("list", "sync", "verify"):
        p = actions.add_parser(name)
        p.add_argument("--plugins-dir")
        p.add_argument("--no-bundled", action="store_true", help="exclude official built-in CLI tools")
        source = p.add_mutually_exclusive_group()
        source.add_argument("--grant-file", action="append",
                            help="Host-compiled workspace audience grant; repeat to intersect bindings (discovery only)")
        if name != "list":
            source.add_argument("--config", help="Installation config (as for doctor); intersect readers of this "
                                "workspace. Unbound workspaces receive public cards only.")
        p.add_argument("--workspace", required=name != "list")
        p.add_argument("--json", action="store_true")
        p.set_defaults(handler=partial(_command, resolve_grants=resolve_grants))


def _command(args, *, resolve_grants):
    registry = Registry.scan(args.plugins_dir, include_bundled=not args.no_bundled)
    grants = resolve_grants(args, registry)
    catalog = registry.catalog(grants)
    if args.action == "list":
        return catalog
    if args.action == "sync":
        return {"files": sync(args.workspace, catalog)}
    if not verify(args.workspace, catalog):
        raise ValueError("workspace projection differs from the grant projection")
    return {"verified": True}
