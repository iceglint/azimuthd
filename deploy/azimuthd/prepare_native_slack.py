#!/usr/bin/env python3
"""Bounded native Slack cutover: original data stays in place, no task replay."""
import argparse
import json
from pathlib import Path
import subprocess
from azimuthd.tools.process.atomic_config import write_json
from azimuthd.tools.process.config_guard import require_service_user
from azimuthd.surfaces.slack.product.bindings import SlackBindings
from azimuthd.core.host.composition.ledger import Store


def prepare(path,runtime,*,check_unit=True,cli_only=False):
    runtime=Path(runtime);require_service_user(runtime)
    if check_unit and not cli_only:
        state=subprocess.run(['systemctl','show','cortex-slack.service','-p','ActiveState','--value'],capture_output=True,text=True,check=True).stdout.strip()
        if state not in ('inactive','failed'):raise RuntimeError('old Slack writer must stop for the bounded cutover')
    root=json.loads(Path(path).read_text());cfg=json.loads((runtime/'config.json').read_text())
    from azimuthd.surfaces.slack.product.ops.entrypoints import reconcile_cli
    from azimuthd.surfaces.slack.product.runtime_paths import PROJECT_DATA
    catalog_root=Path(__file__).resolve().parents[2]
    links=reconcile_cli(runtime,root['checkout'],PROJECT_DATA,catalog_root=catalog_root)
    if cli_only:return {'ok':True,**links}
    moved=links['retargeted']
    cfg.update(native_c2c=True,native_cortex=True)
    write_json(runtime/'config.json',cfg)
    root.setdefault('components',{}).setdefault('slack',{}).update(context_provider='azimuthd.surfaces.slack.product.context:sections')
    write_json(path,root)
    core=Store(root['db_path']);bindings=SlackBindings(core,runtime/'config.json',root=root)
    count=0
    try:
        with core.tx():
            for row in core.db.execute("SELECT session_id FROM sessions WHERE json_extract(data,'$.target.platform')='slack'").fetchall():
                bindings.refresh(core.session(row[0]));count+=1
    finally:bindings.close();core.close()
    return {'ok':True,'refreshed_slack_sessions':count,'retargeted_programs':moved,
        'original_state':'in-place read-only','supervised_units':list(root.get('auxiliary_units', {}))}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--config',type=Path,required=True);parser.add_argument('--runtime',type=Path,required=True)
    parser.add_argument('--cli-only',action='store_true',help='reconcile CLI links/settings without service cutover or session changes')
    args=parser.parse_args();print(json.dumps(prepare(args.config,args.runtime,cli_only=args.cli_only),ensure_ascii=False))
