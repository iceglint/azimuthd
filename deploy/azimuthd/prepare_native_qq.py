#!/usr/bin/env python3
"""Prepare the authorized r003 native QQ cutover after old QQ writers stop.

No database copy or task submission. Existing reliable consumer identities,
Slack policies and accepted Core bindings are not rewritten by this command.
"""
import argparse
import json
from pathlib import Path
import subprocess
from azimuthd.surfaces.qq.product.configuration import upgrade_payload,parse_route
from azimuthd.surfaces.qq.product.retirement import replace_text,retire


def prepare(path,*,check_units=True):
    if check_units:
        for unit in ('cortex-activity.service','cortex-qq-private.service','cortex-qq-public.service'):
            state=subprocess.run(['systemctl','show',unit,'-p','ActiveState','--value'],capture_output=True,text=True,check=True).stdout.strip()
            if state not in {'inactive','failed'}:raise RuntimeError('old writer must stop for cutover: '+unit+' is '+state)
    root=json.loads(path.read_text());route_path=Path(root.get('routes_file') or Path(root['state_dir'])/'routes.json')
    routes=upgrade_payload(json.loads(route_path.read_text()))
    parsed={gid:parse_route(route,root) for gid,route in routes['qq']['groups'].items()}
    changed=[]
    for gid,cfg in parsed.items():
        route=routes['qq']['groups'][gid]
        if not route.get('enabled',True):continue
        changed.extend(retire(cfg,cfg.bindings[gid],codex_home=route.get('codex_home') or cfg.bindings[gid].codex_home))
    root.setdefault('entrypoints',{}).update({'qq-private':'azimuthd.surfaces.qq.product.service:run_private',
        'qq-public':'azimuthd.surfaces.qq.product.service:run_public','activity':'azimuthd.surfaces.qq.product.service:run_activity',
        'slack':'azimuthd.surfaces.slack.product.service:run','host:slack':'azimuthd.surfaces.slack.product.service:run'})
    for platform in ('qq','slack'):
        root['providers'][platform].update(factory='cortex_'+platform+'.provider:create_provider',
            binding_factory='cortex_'+platform+'.bindings:create_bindings')
    root.setdefault('components',{}).setdefault('qq',{}).update(context_provider='azimuthd.surfaces.qq.product.context:sections')
    replace_text(route_path,json.dumps(routes,ensure_ascii=False,indent=2)+'\n')
    replace_text(path,json.dumps(root,ensure_ascii=False,indent=2)+'\n')
    actual=json.loads(route_path.read_text())
    assert all('legacy_config_path' not in route and route.get('configuration') for route in actual['qq']['groups'].values())
    return {'ok':True,'groups':len(parsed),'retired_carrier_paths':changed,'route_bytes':route_path.stat().st_size,
            'entrypoints':root['entrypoints'],'config':str(path),'routes':str(route_path)}

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--config',type=Path,required=True)
    print(json.dumps(prepare(parser.parse_args().config),ensure_ascii=False))
