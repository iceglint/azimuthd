def register(sub):
    actions = sub.add_parser("plugins").add_subparsers(dest="action", required=True)
    for name in ("list", "sync", "verify"):
        p = actions.add_parser(name)
        p.add_argument("--plugins-dir")
        p.add_argument("--no-bundled", action="store_true", help="exclude official built-in CLI tools")
        p.add_argument("--policy")
        p.add_argument("--workspace", required=name != "list")
        p.add_argument(
            "--access-tier",
            choices=("public", "semi_public", "private"),
            required=True,
            action="append",
        )
        p.add_argument("--controller-id", required=True, action="append")
        p.add_argument("--json", action="store_true")
        p.set_defaults(handler=_command)


def _command(args):
    from .isolation import PolicyEvaluator
    from .projection import sync, verify
    from .registry import Registry

    registry = Registry.scan(args.plugins_dir, PolicyEvaluator.load(args.policy),
                             include_bundled=not args.no_bundled)
    catalog = registry.catalog(zip(args.controller_id, args.access_tier, strict=True))
    if args.action == "list":
        return catalog
    if args.action == "sync":
        return {"files": sync(args.workspace, catalog)}
    if not verify(args.workspace, catalog):
        raise ValueError("workspace projection differs from authorized catalog")
    return {"verified": True}
