"""Local calibration UX; the operator holding registry write access acts as owner."""
import asyncio
from pathlib import Path

from azimuthd.plugins.calibration.engine import CANCEL, CONFIRM, Dialogue
from azimuthd.plugins.calibration.persistence import change, describe
from azimuthd.plugins.calibration.runner import HARNESSES, build_runner

def register(sub):
    parser = sub.add_parser("calibrate", help="Optionally calibrate communication preferences")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--user")
    parser.add_argument("--scope", choices=("user", "global", "channel"), default="user")
    parser.add_argument("--channel")
    parser.add_argument("--harness", choices=HARNESSES)
    parser.add_argument("--model")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--json", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--show", action="store_true")
    mode.add_argument("--reset", action="store_true")
    parser.set_defaults(handler=run)


def run(args):
    from azimuthd.core.host.lifecycle.onboarding import _read, config_path, runtime_paths
    from azimuthd.core.policy.routes.routes import validate_routes_payload

    path = config_path(args.config)
    cfg = _read(path)
    if not cfg.get("profile_preferences_file"):
        raise ValueError("configure profile_preferences_file and its owner/team before calibration")
    cfg["profile_preferences_file"] = str(path.parent / cfg["profile_preferences_file"])
    actor = args.user or cfg["owner_user_id"]
    if args.scope != "user" and actor != cfg["owner_user_id"]:
        raise ValueError("只有 owner 可以更改全局或频道校准。")
    if args.scope == "channel" and not args.channel:
        raise ValueError("--scope channel requires --channel")
    if args.scope == "global" and args.channel:
        raise ValueError("--scope global does not take --channel")
    scope = {"scope": args.scope, "channel": args.channel if args.scope == "channel" else None}
    if args.show:
        return describe(cfg, actor, **scope)
    if args.reset:
        if not args.dry_run:
            change(cfg, actor, **scope)
        return "未写入（预览）。" if args.dry_run else "已清空指定校准层。"

    _, route_path, _ = runtime_paths(path, cfg)
    routes = validate_routes_payload(_read(route_path))
    platform = ("qq" if args.channel.isdecimal() else "slack") if args.channel else "cli"
    defaults = routes["defaults"]
    route = routes.get("platforms", {}).get(platform, {})
    target = route.get({"qq": "groups", "slack": "channels"}.get(platform, "routes"), {}).get(args.channel or "local", {})
    runner = build_runner({**cfg, **defaults, **(defaults.get(platform) or {}), **target},
                          harness=args.harness, model=args.model)

    async def collect():
        state = await Dialogue().advance(runner)
        while True:
            print(state.render(), flush=True)
            try:
                reply = input("> ").strip()
            except EOFError:
                return None
            if not reply:
                continue
            if reply.lower() in CANCEL:
                return None
            if reply.lower() in CONFIRM:
                if state.draft:
                    return state.draft
                print("还没有可保存的确认卡，请先回答这个问题。")
                continue
            state = await state.advance(runner, reply)

    draft = asyncio.run(collect())
    if draft is None:
        return "已取消，未写入。"
    if args.dry_run:
        return {"saved": False, "dry_run": True, "entry": draft}
    change(cfg, actor, entry=draft, **scope)
    return "校准已保存。"
