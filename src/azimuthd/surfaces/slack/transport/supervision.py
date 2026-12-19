"""Existing consumer controls use their configured systemd lifecycle."""
import json
from pathlib import Path
import subprocess
from azimuthd.surfaces.slack.product.runtime_paths import RUNTIME_ROOT


def settings(runtime=RUNTIME_ROOT):
    path=Path(runtime)/'config.json'
    return json.loads(path.read_text()) if path.exists() else {}


def ensure(role,runtime=RUNTIME_ROOT,*,business_root=None):
    cfg=settings(runtime);spec=cfg.get('consumer_units',{}).get(role)
    if not spec:return None
    if isinstance(spec,str):spec={'unit':spec}
    if business_root is not None and str(Path(business_root).resolve())!=spec.get('business_root'):return None
    unit=spec['unit']
    from azimuthd.tools.process.config_guard import require_service_user
    require_service_user(runtime)
    status=subprocess.run(['systemctl','is-active',unit],capture_output=True,text=True)
    if status.stdout.strip()!='active':
        subprocess.run(['sudo','-n','systemctl','start',unit],capture_output=True,text=True,check=True)
    return {'ok':True,'state':'systemd_managed','unit':unit}


def managed(runtime=RUNTIME_ROOT):return bool(settings(runtime).get('consumer_units'))
