"""Discover canonical source leaves and reconcile existing workspace CLI links."""
import os
from pathlib import Path

def program_catalog(checkout):
    root=Path(checkout)/'src';result={};ambiguous=set()
    for package in ('azimuthd/surfaces/slack','cortex/preferences','cortex/learning'):
        for path in (root/package).rglob('*.py'):
            if path.name=='__init__.py':continue
            if path.name in result:ambiguous.add(path.name)
            result[path.name]=path.relative_to(root)
    result={name:path for name,path in result.items() if name not in ambiguous}
    # Preserve the public leaf name after preferences moved to the unified API.
    if 'preference_context.py' in result:
        result['profile_preferences.py'] = result['preference_context.py']
    return result

def reconcile_links(directory,checkout,*,catalog_root=None):
    directory=Path(directory);catalog=program_catalog(catalog_root or checkout);changed=[];removed=[]
    for link in directory.iterdir():
        if not link.is_symlink() or link.suffix!='.py':continue
        old=os.readlink(link)
        legacy = (any(part in old for part in ('/src/cortex_slack/adapter/', '/src/azimuthd/surfaces/slack/adapter/')) or old.endswith('/src/runtime_paths.py')
                  or any(segment in old for segment in ('/src/azimuthd/surfaces/slack/learning/', '/src/azimuthd/surfaces/slack/cases/',
                                                        '/src/azimuthd/core/learning/', '/src/azimuthd/core/cases/')))
        if link.name in catalog:
            target=Path(checkout)/'src'/catalog[link.name]
            if old==str(target):continue
            staging=link.with_name('.'+link.name+'.cortex');staging.unlink(missing_ok=True)
            staging.symlink_to(target);staging.replace(link);changed.append(link.name)
        elif legacy:
            link.unlink();removed.append(link.name)
    return {'retargeted':changed,'removed':removed}

def reconcile_cli(directory,checkout,project_data,*,catalog_root=None):
    """Refresh CLI locations only; do not change sessions or running services."""
    result=reconcile_links(directory,checkout,catalog_root=catalog_root)
    return result
