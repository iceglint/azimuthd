"""Minimal pinned daemon launcher; deployment CLI is not a runtime dependency."""
import asyncio
import json
from pathlib import Path

from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage


# Real launch modules, shared by the launcher and dependency analysis.
def service_entries():
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    entries = {'message': 'azimuthd.core.host.composition.service:serve', 'workers': 'azimuthd.core.host.composition.service_workers:workers'}
    for contribution in lifecycle('services'):
        entries.update(contribution)
    return entries


def load_config(path, *, role=None):
    config = json.loads(Path(path).read_text())
    config['_config_path'] = str(Path(path).absolute())
    if not config.get('checkout'):
        from azimuthd.core.runtime.sessions.installed import package_version
        config['_loaded_generation'] = {'package_version': package_version()}
        return config
    checkout = Checkout(config['checkout'], config['state_dir'])
    with checkout.locked():
        # A custom in-tree provider/component is allowed to use its own
        # entrypoints. The standard profile only describes built-in services.
        configured = config.get('entrypoints', {}).get(role)
        if configured and configured != service_entries().get(role):
            role = None
        image = GenerationImage.capture(checkout, role=role).install()
        config['_loaded_generation'] = {'git_commit': image.generation,
            'worktree_dirty': bool(checkout.git('status', '--porcelain').stdout)}
    return config


def unit_entries(unit, config=None):
    name = unit.removeprefix('cortex-').removesuffix('.service')
    from azimuthd.core.edge.ports.platform_registry import lifecycle
    for entries in lifecycle('unit_entries', name):
        if entries:
            return entries
    if name == 'router':
        return ('azimuthd.router.service.daemon',)
    entrypoint=(config or {}).get('entrypoints',{}).get(name) or service_entries().get(name)
    if not entrypoint:
        return ()  # An external auxiliary unit may own its own entrypoint.
    entries = ['azimuthd.core.host.lifecycle.daemon', entrypoint.partition(':')[0]]
    if name == 'message':
        for provider in (config or {}).get('providers', {}).values():
            entries.extend(provider[key].partition(':')[0] for key in ('factory', 'binding_factory') if key in provider)
    return tuple(entries)


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('service', choices=service_entries())
    parser.add_argument('--config', required=True)
    parser.add_argument('--host-config')
    args = parser.parse_args()
    config = load_config(args.config, role=args.service)
    entrypoint=config.get('entrypoints',{}).get(args.service) or service_entries()[args.service]
    module, _, symbol = entrypoint.partition(':')
    from azimuthd.core.edge.ports.components import import_component
    function = getattr(import_component(module), symbol)
    kwargs = {'host_config': Path(args.host_config)} if args.host_config else {}
    asyncio.run(function(config, **kwargs))


if __name__ == '__main__':
    main()
