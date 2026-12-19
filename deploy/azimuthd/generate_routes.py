#!/usr/bin/env python3
"""Deterministic generator for /srv/cortex/routes.json.

After conversion, routes.json is authoritative and reruns preserve it. A first
bootstrap can recover self-contained route entries from existing configuration
without copying SQLite state or requiring running legacy controllers:
  1. Supervisor controller program configs in /etc/supervisor/conf.d/ (or
     /srv/cortex/archived-supervisor-confs/
     after legacy Supervisor programs are retired).
  2. Slack adapter routing/policy files under /srv/cortex/slack-adapter/.
"""
from __future__ import annotations

import argparse
import configparser
import json
import os
from pathlib import Path
import re
import shlex
import sqlite3
from typing import Any


DEFAULT_SUPERVISOR_DIRS = (
    Path("/etc/supervisor/conf.d"),
    Path("/srv/cortex/archived-supervisor-confs"),
)
DEFAULT_SLACK_CONFIG = Path("/srv/cortex/slack-adapter/config.json")
DEFAULT_GATEWAY_DB = Path("/srv/cortex/qq/messages.db")
DEFAULT_OUTPUT = Path("/srv/cortex/routes.json")

EXCLUDED_SUPERVISOR_PROGRAMS = {
    "qq-face-context-box-gateway",
    "qq-false-delivery-box-provider",
    "qq-codex-memory-shadow",
}


def _extract_qq_config_from_command(cmd: str) -> Path | None:
    tokens = shlex.split(cmd)
    for flag in ("--host-config", "--config"):
        if flag in tokens:
            idx = tokens.index(flag)
            if idx + 1 < len(tokens):
                return Path(tokens[idx + 1]).resolve()
    for tok in tokens:
        for prefix in ("--host-config=", "--config="):
            if tok.startswith(prefix):
                return Path(tok.removeprefix(prefix)).resolve()
    return None


def discover_qq_program_configs(supervisor_dirs: tuple[Path, ...] = DEFAULT_SUPERVISOR_DIRS) -> list[tuple[str, Path, bool]]:
    seen_programs: dict[str, tuple[Path, bool]] = {}
    for d in supervisor_dirs:
        if not d.is_dir():
            continue
        for conf_file in sorted(d.glob("qq-*.conf")):
            cp = configparser.RawConfigParser(interpolation=None)
            try:
                cp.read(conf_file, encoding="utf-8")
            except Exception:
                continue
            for sec in cp.sections():
                if not sec.startswith("program:"):
                    continue
                prog = sec.removeprefix("program:").strip()
                if prog in EXCLUDED_SUPERVISOR_PROGRAMS or prog in seen_programs:
                    continue
                if not (prog == "qq-agent-controller" or prog.startswith("qq-codex-")):
                    continue
                cmd = cp.get(sec, "command", fallback="")
                env_raw = cp.get(sec, "environment", fallback="")
                m_home = re.search(r'CODEX_HOME="?([^",\s]+)"?', env_raw) or re.search(r'CODEX_HOME="?([^"\s]+)"?', cmd)
                sup_home = m_home.group(1) if m_home else None
                autostart_raw = cp.get(sec, "autostart", fallback="true").strip().lower()
                enabled = autostart_raw not in {"false", "0", "no"}
                cfg_path = _extract_qq_config_from_command(cmd)
                if cfg_path and cfg_path.is_file():
                    seen_programs[prog] = (cfg_path, enabled, sup_home)
    return [(prog, path, enabled, sup_home) for prog, (path, enabled, sup_home) in sorted(seen_programs.items())]


def _load_gateway_consumer_specs(gateway_db: Path | None) -> dict[str, dict[str, Any]]:
    if gateway_db is None or not gateway_db.is_file():
        return {}
    uri = gateway_db.resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        rows = db.execute("SELECT consumer_id, spec FROM reliable_consumers").fetchall()
    specs: dict[str, dict[str, Any]] = {}
    for cid, spec_raw in rows:
        try:
            parsed = json.loads(spec_raw)
        except Exception:
            continue
        if isinstance(parsed, dict):
            specs[str(cid)] = parsed
    return specs


def _resolve_registered_channel(
    *,
    gid: str,
    raw: dict[str, Any],
    binding: dict[str, Any],
    subscription_modes: list[str],
    gateway_specs: dict[str, dict[str, Any]],
) -> tuple[str | None, str | None]:
    explicit_ids = raw.get("reliable_consumer_ids") if isinstance(raw.get("reliable_consumer_ids"), dict) else {}
    explicit_channels = (
        raw.get("reliable_consumer_channels")
        if isinstance(raw.get("reliable_consumer_channels"), dict)
        else {}
    )
    if binding.get("mobile_presence") is not None:
        return None, None
    agent_val = str(binding.get("agent") or "codex")
    lane_suffix = "codex" if agent_val in {"codex", "agy", "opencode"} else agent_val
    actors = [str(raw.get("bot_qq_id") or "")] if list(subscription_modes) == ["at"] else []
    def matches(spec):
        return (str(spec.get('chat_id') or '')==str(gid)
            and sorted(str(x) for x in spec.get('modes',[]))==sorted(str(x) for x in subscription_modes)
            and sorted(str(x) for x in spec.get('actors',[]))==sorted(actors) and not spec.get('admin_ids'))
    explicit=explicit_ids.get(str(gid));channel=explicit_channels.get(str(gid))
    if explicit:
        spec=gateway_specs.get(str(explicit))
        if spec and (not matches(spec) or channel and channel!=spec.get('channel')):raise RuntimeError('registered_consumer_filter_differs:'+str(explicit))
        return str(explicit),str(channel or (spec or {}).get('channel') or '') or None
    candidates={cid:spec for cid,spec in gateway_specs.items() if matches(spec) and (not channel or spec.get('channel')==channel)}
    canonical={cid:spec for cid,spec in candidates.items() if spec.get('channel')=='qq-agent-'+lane_suffix+'-'+str(gid)}
    selected=canonical or candidates
    if len(selected)>1:raise RuntimeError('registered_consumer_identity_ambiguous:'+str(gid))
    if not selected:return None,None
    cid,spec=next(iter(selected.items()))
    return cid,str(spec['channel'])


def build_routes_document(
    *,
    supervisor_dirs: tuple[Path, ...] = DEFAULT_SUPERVISOR_DIRS,
    slack_config_path: Path = DEFAULT_SLACK_CONFIG,
    gateway_db: Path | None = DEFAULT_GATEWAY_DB,
) -> dict[str, Any]:
    gateway_specs = _load_gateway_consumer_specs(gateway_db)
    qq_groups: dict[str, Any] = {}
    for prog, cfg_path, prog_enabled, sup_home in discover_qq_program_configs(supervisor_dirs):
        raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        group_behavior = raw.get("group_behavior") or raw.get(os.environ.get("CORTEX_LEGACY_GROUP_BEHAVIOR_KEY", "group_behavior")) or {}
        bindings = raw.get("bindings") or {}
        for gid, b in sorted(bindings.items()):
            access = str(b.get("access") or "private")
            scope = "public" if access == "public" else "private"
            agent = str(b.get("agent") or "codex")
            act = b.get("active_participation")
            act_enabled = bool(isinstance(act, dict) and act.get("enabled"))
            group_home = group_behavior.get("codex_home") if str(group_behavior.get("group_id") or "") == str(gid) else None
            codex_home = str(b.get("codex_home") or sup_home or group_home or (Path.home() / ".codex"))
            alias = prog.removeprefix("qq-codex-") if prog.startswith("qq-codex-") else prog
            if len(bindings) > 1:
                ws_name = Path(str(b.get("workspace") or gid)).name
                alias = f"{alias}:{ws_name}"
            sub_modes = list(b.get("subscription_modes") or (["at"] if scope == "public" else ["all"]))
            consumer_id, consumer_channel = _resolve_registered_channel(
                gid=str(gid),
                raw=raw,
                binding=b,
                subscription_modes=sub_modes,
                gateway_specs=gateway_specs,
            )
            group_doc: dict[str, Any] = {
                "name": alias,
                "enabled": bool(prog_enabled),
                "scope": scope,
                "session_mode": "per_request" if scope == "public" else "persistent",
                "workspace": str(b["workspace"]),
                "codex_home": codex_home,
                "agent": agent,
                "subscription_modes": sub_modes,
                "legacy_config_path": str(cfg_path),
                "db_path": str(raw["db_path"]),
                "activity": {
                    "enabled": act_enabled,
                },
            }
            if consumer_id:
                group_doc["reliable_consumer_id"] = consumer_id
            if consumer_channel:
                group_doc["reliable_consumer_channel"] = consumer_channel
            qq_groups[str(gid)] = group_doc

    slack_cfg = json.loads(slack_config_path.read_text(encoding="utf-8"))
    ws_routes_path = Path(slack_cfg["workspace_routes_file"])
    reply_modes_path = Path(slack_cfg["reply_modes_file"])
    session_policies_path = slack_config_path.parent / "session-policies.json"

    ws_routes = json.loads(ws_routes_path.read_text(encoding="utf-8")) if ws_routes_path.is_file() else {}
    reply_modes = json.loads(reply_modes_path.read_text(encoding="utf-8")) if reply_modes_path.is_file() else {}
    session_policies = json.loads(session_policies_path.read_text(encoding="utf-8")) if session_policies_path.is_file() else {}

    ch_map = ws_routes.get("channels") if isinstance(ws_routes.get("channels"), dict) else ws_routes
    rm_channels = reply_modes.get("channels") if isinstance(reply_modes.get("channels"), dict) else {}
    sp_channels = session_policies.get("channels") if isinstance(session_policies.get("channels"), dict) else {}
    default_rm = str(reply_modes.get("default_mode") or "all")
    default_sp = session_policies.get("defaults") if isinstance(session_policies.get("defaults"), dict) else {"scope": "thread", "rotation": "persistent"}

    slack_channels: dict[str, Any] = {}
    all_cids = sorted(set(ch_map.keys()) | set(rm_channels.keys()) | set(sp_channels.keys()))
    for cid in all_cids:
        if not str(cid).startswith("C"):
            continue
        w_entry = ch_map.get(cid) if isinstance(ch_map.get(cid), dict) else {}
        sp_entry = sp_channels.get(cid) if isinstance(sp_channels.get(cid), dict) else {}
        rm_val = rm_channels.get(cid)
        if isinstance(rm_val, dict):
            rm_mode = str(rm_val.get("mode") or default_rm)
        elif isinstance(rm_val, str):
            rm_mode = rm_val
        else:
            rm_mode = default_rm
        slack_channels[str(cid)] = {
            "name": str(w_entry.get("name") or cid),
            "enabled": True,
            "workspace": str(w_entry.get("workspace") or slack_cfg["workspace"]),
            "codex_home": str(w_entry.get("codex_home") or slack_cfg["codex_home"]),
            "reply_mode": rm_mode,
            "session_scope": str(sp_entry.get("scope") or default_sp.get("scope") or "thread"),
            "rotation": str(sp_entry.get("rotation") or default_sp.get("rotation") or "persistent"),
            "model": slack_cfg.get("channel_models", {}).get(cid) or slack_cfg.get("model"),
        }

    document = {
        "schema_version": "2026-11-03-cortex-routes-v1",
        "recovery_sources": {
            "qq_supervisor_dirs": [str(p) for p in supervisor_dirs],
            "slack_config": str(slack_config_path),
            "slack_workspace_routes": str(ws_routes_path),
            "slack_reply_modes": str(reply_modes_path),
            "slack_session_policies": str(session_policies_path),
        },
        "defaults": {
            "slack": {
                "workspace": str(slack_cfg["workspace"]),
                "codex_home": str(slack_cfg["codex_home"]),
                "reply_mode": default_rm,
                "session_scope": str(default_sp.get("scope") or "thread"),
                "rotation": str(default_sp.get("rotation") or "persistent"),
                "model": slack_cfg.get("model"),
                "effort": slack_cfg.get("effort"),
            }
        },
        "slack": {
            "channels": slack_channels,
        },
        "qq": {
            "groups": qq_groups,
        },
    }

    from azimuthd.surfaces.qq.product.configuration import upgrade_payload
    return upgrade_payload(document)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Generate Cortex unified routes.json")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--slack-config", type=Path, default=DEFAULT_SLACK_CONFIG)
    parser.add_argument("--gateway-db", type=Path, default=DEFAULT_GATEWAY_DB)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    if args.output.exists():
        from azimuthd.surfaces.qq.product.configuration import upgrade_payload
        # routes.json is the runtime authority after cutover. Re-running the
        # utility must not resurrect retired per-instance deploy/config state.
        doc=upgrade_payload(json.loads(args.output.read_text()))
    else:
        doc = build_routes_document(slack_config_path=args.slack_config, gateway_db=args.gateway_db)
    rendered = json.dumps(doc, ensure_ascii=False, indent=2) + "\n"
    if args.dry_run:
        print(rendered, end="")
        return
    args.output.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.output.with_name(f".{args.output.name}.{os.getpid()}.tmp")
    tmp.write_text(rendered, encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(args.output)
    enabled_qq = [g for g in doc["qq"]["groups"].values() if g.get("enabled")]
    pub_qq = [g for g in enabled_qq if g.get("scope") == "public"]
    priv_qq = [g for g in enabled_qq if g.get("scope") == "private"]
    act_qq = [g for g in enabled_qq if g.get("activity", {}).get("enabled")]
    print(
        json.dumps(
            {
                "ok": True,
                "output": str(args.output),
                "slack_channels": len(doc["slack"]["channels"]),
                "qq_private_enabled": len(priv_qq),
                "qq_public_enabled": len(pub_qq),
                "qq_activity_enabled": len(act_qq),
            }
        )
    )


if __name__ == "__main__":
    main()
