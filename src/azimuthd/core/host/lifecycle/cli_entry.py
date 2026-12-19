"""Pin owner-operated leaf CLIs to the managed Cortex Python and Git image."""
from azimuthd.core.edge.ports import paths
import json,os,runpy,sys
from pathlib import Path
def run(module):
    config=json.loads(paths.resolve_cortex_config_path().read_text())
    if config.get('python') and Path(sys.prefix).resolve()!=Path(config['python']).parent.parent.resolve():
        os.execve(config['python'],[config['python'],'-m','azimuthd.core.host.lifecycle.cli_entry',module,*sys.argv[1:]],{**os.environ,'PYTHONDONTWRITEBYTECODE':'1'})
    from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage
    if config.get('checkout'):
        checkout=Checkout(config['checkout'],config['state_dir'])
        with checkout.locked():GenerationImage.capture(checkout).install()
    runpy.run_module(module,run_name='__main__')
    raise SystemExit(0)

if __name__=='__main__':
    module=sys.argv.pop(1)
    run(module)
