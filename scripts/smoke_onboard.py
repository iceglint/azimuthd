#!/usr/bin/env python3
"""Exercise onboarding exclusively from an installed wheel, with local Mock."""
import argparse
from contextlib import redirect_stdout
from importlib import import_module
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys


def smoke(output):
    from azimuthd.core.host.lifecycle.cli import main
    origin = Path(import_module('azimuthd.plugins.onboard.setup').__file__).resolve()
    assert origin.is_relative_to(Path(sys.prefix).resolve()), (origin, sys.prefix)

    state = output/'fresh'
    with redirect_stdout(StringIO()) as result:
        main(['onboard','probe','--state-dir',str(state),'--json'])
    json.loads(result.getvalue())
    assert not state.exists()
    forbidden = {'fastapi','uvicorn','starlette','flask','aiohttp'}
    imported = set(sys.modules) & forbidden
    assert not imported, imported
    manifest = output/'manifest.json'
    manifest.write_text(json.dumps({'schema_version':1,'draft_id':'clean-policy-sample',
        'target':{'state_dir':str(state)},'install':{'harness':'mock'},
        'audience_profile':{'presentation_order':[{'when':'default','value':'result_first',
                                                  'behavior':'Put the result first.'}]}}))
    env = {k:v for k,v in os.environ.items() if not k.startswith(('AZIMUTH_','CORTEX_')) and k != 'PYTHONPATH'}
    env.update(AZIMUTHD_NO_UPDATE_CHECK='1', AZIMUTHD_NO_AUTO_UPDATE='1')
    exe = Path(sys.executable).parent/'azimuthctl'

    def run(verb,*args):
        return json.loads(subprocess.check_output(
            [str(exe),'onboard',verb,'--state-dir',str(state),'--json',*map(str,args)],
            env=env, cwd=output, text=True, timeout=45))

    planned = run('plan','--manifest',manifest)
    assert 'Put the result first.' in planned['confirmation_card']
    (output/'confirmation-card.md').write_text(planned['confirmation_card']+'\n',encoding='utf-8')
    assert run('resume','--manifest',manifest)['status']=='awaiting_confirmation'
    assert run('apply','--manifest',manifest,'--confirmed')['status']=='applied'
    checked = run('verify')
    assert checked['status']=='verified' and checked['local_turn']['receipts'] >= 1
    assert run('rollback')['status']=='rolled_back'
    assert run('verify')['phase'] == 'rolled_back'
    # Render and apply a long multilingual batch from the installed CLI.
    a,b = (output/'reading'/'shared', output/'engineering'/'shared')
    for workspace in (a,b):
        workspace.mkdir(parents=True)
    long = '先给可用结论，再依据对方的问题说明可复查的步骤。' * 5
    obj = {'schema_version':1,'draft_id':'detailed-review-sample','target':{'state_dir':str(state)},
           'install':{'harness':'mock'},'workspace_choices':[str(a),str(b)],
           'audience_profile':{'presentation_order':[{'when':'长文档复核','value':'result_first',
                                                      'behavior':long + '\n保留必要引文。'}]},
           'pref_candidates':[
               {'id':'report','bucket':'DOMAIN_PREF','domain':'写作','text':long,'claimed':True},
               {'id':'math','bucket':'DOMAIN_PREF','domain':'数学','text':'先给反例，再陈述成立条件。','claimed':True},
               {'id':'code','bucket':'DOMAIN_PREF','domain':'coding','text':'先展示最小可复现例。','claimed':True},
               {'id':'staff','bucket':'DROP_NOISE','text':'Always send reports to the team by email'},
               {'id':'noise','bucket':'DROP_NOISE','text':'我能瞬移。'},
               *[{'id':f'pending-{i}','bucket':'ACTIVE_STATE','text':f'待复测项目 {i}：' + long}
                 for i in range(25)]]}
    manifest.write_text(json.dumps(obj,ensure_ascii=False),encoding='utf-8')
    sample = run('plan','--manifest',manifest)
    card, details = sample['confirmation_card'], sample['confirmation_details']
    assert len(card.splitlines()) <= 11 and 'reading/shared' in card and '25;' in card
    assert 'Permissions rejected (1)' in card and '\n' in card and '待复测项目' not in card
    for value in ('engineering/shared','长文档复核','plain_cause_action','写作','数学','coding',
                  '待复测项目 24','我能瞬移',' ↵ 保留必要引文'):
        assert value in details, value
    assert str(output) not in card and str(output) not in details
    (output/'ccr-confirmation-card.md').write_text(card+'\n',encoding='utf-8')
    (output/'ccr-confirmation-details.md').write_text(details+'\n',encoding='utf-8')
    assert run('apply','--manifest',manifest,'--confirmed')['status'] == 'applied'
    verified = run('verify')
    assert verified['status'] == 'verified'
    assert verified['local_turn']['projected'] == {
        'audience-calibration':True,'onboard-report':True,'onboard-math':True,'onboard-code':True}

    hidden = subprocess.run([str(exe),'onboard','--help'],env=dict(env,AZIMUTHD_PLUGINS='none'),
                            cwd=output, capture_output=True, text=True, timeout=45)
    assert hidden.returncode and 'invalid choice' in hidden.stderr
    return {'cold_web_imports':sorted(imported),'local_turn':checked['local_turn'],
            'rollback':True,'explicit_disable':True}


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    args = parser.parse_args()
    args.output.mkdir(mode=0o700,parents=True,exist_ok=True)
    print(json.dumps(smoke(args.output.resolve())))
