from pathlib import Path


def register(sub):
    actions = sub.add_parser("dream").add_subparsers(dest="action", required=True)
    from azimuthd.plugins.dreaming.schema import PRESETS

    presets = actions.add_parser("presets", help="List reference configurations (no jobs are run)")
    presets.add_argument("--json", action="store_true")
    presets.set_defaults(handler=_command)
    init = actions.add_parser("init", help="Write a reference configuration without scheduling it")
    init.add_argument("--preset", choices=("starter", *PRESETS), required=True)
    init.add_argument("--output", type=Path, default=Path("dreaming.json"))
    init.add_argument("--core-db", type=Path, default=Path("core.sqlite3"))
    init.add_argument("--workspace", type=Path, default=Path("workspace"))
    init.add_argument("--group-history", type=Path, default=Path("group-history.jsonl"))
    init.add_argument("--json", action="store_true")
    init.set_defaults(handler=_command)
    for name in ("list", "plan", "run", "status", "rollback"):
        p = actions.add_parser(name)
        p.add_argument("--config", type=Path, required=True)
        p.add_argument("--state-dir", type=Path)
        p.add_argument("--json", action="store_true")
        if name in ("plan", "run", "rollback"):
            p.add_argument("job_id")
        elif name == "status":
            p.add_argument("job_id", nargs="?")
        if name == "run":
            p.add_argument("--dry-run", action="store_true")
            p.add_argument("--force", action="store_true")
        elif name == "rollback":
            p.add_argument("--run-id")
        p.set_defaults(handler=_command)


def _command(args):
    from azimuthd.plugins.dreaming.schema import DreamConfig, preset_catalog, preset_config

    if args.action == "presets":
        return preset_catalog()
    if args.action == "init":
        import json
        import os

        cfg = preset_config(args.preset, core_db=args.core_db,
                            workspace=args.workspace, group_history=args.group_history)
        # Exclusive creation protects an existing, possibly live configuration.
        with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                       "w", encoding="utf-8") as stream:
            json.dump(cfg, stream, indent=2)
            stream.write("\n")
        return {"config": str(args.output), "jobs": [j["id"] for j in cfg["jobs"]],
                "scheduled": False}
    from azimuthd.plugins.dreaming.engine import DreamEngine

    engine = DreamEngine(
        DreamConfig.load(args.config),
        args.state_dir or args.config.parent / ".dream-state",
    )
    if args.action == "list":
        return engine.list_jobs()
    if args.action == "run":
        return engine.run(args.job_id, dry_run=args.dry_run, force=args.force)
    if args.action == "rollback":
        return engine.rollback(args.job_id, args.run_id)
    return getattr(engine, args.action)(args.job_id)
