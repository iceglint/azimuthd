"""Workspace tool projections shared by harness launchers and plugin providers."""
from azimuthd.core.edge.ports import paths
from azimuthd.core.capabilities.plugins.plugin_registry import call

PLUGIN_BIN = paths.resolve_state_dir() / 'plugins-bin'
PRIVATE_PLUGINS = str(PLUGIN_BIN / 'private')
PUBLIC_PLUGINS = str(PLUGIN_BIN / 'public')


def registry(config=None):
    return call(config, 'host_tool_registry')


def manifest_inventory(config=None, *, catalog=None):
    """Inputs to the compiler, never grants. Include canonical operation keys."""
    from .plugins.registry import Registry

    catalog = catalog if catalog is not None else registry(config)
    names, public_names, services, public_services = set(), set(), {}, {}
    route_plugins = set()
    data_services, public_data_services, route_data_services = set(), set(), set()
    for p in Registry.scan().manifests:
        if p.operations:
            for key, op in p.operations.items():
                selector = f'{p.name}:{key}'
                names.add(selector)
                if p.access == 'public' and op.access == 'public':
                    public_names.add(selector)
        else:
            names.add(p.name)
            if p.access == 'public':
                public_names.add(p.name)
    for p in catalog.read_index() if catalog else ():
        if not p['enabled']:
            continue
        operations = p.get('operations', {})
        for form, _ in catalog.forms(p):
            names.add(form.selector)
            operation = operations.get(form.operation)
            if operation and operation.get('route_only') is True:
                route_plugins.add(form.selector)
            elif p['access'] == 'public' and (not operation or operation['access'] == 'public'):
                public_names.add(form.selector)
    for row in catalog.publications() if catalog else ():
        if not row.enabled:
            continue
        services[row.key] = row.mount.strip('/')
        if row.public_safe:
            public_services[row.key] = services[row.key]
        for key, public_safe, route_only in row.data_capabilities:
            data_services.add(key)
            if route_only:
                route_data_services.add(key)
            elif public_safe:
                public_data_services.add(key)
    return dict(plugins=names, public_plugins=public_names, route_plugins=route_plugins,
                services=services, public_services=public_services,
                data_services=data_services, public_data_services=public_data_services,
                route_data_services=route_data_services)


def plugin_catalog(config=None, *, grant, catalog=None):
    """Lease-local command metadata. Never serialize executables or publications."""
    catalog = catalog if catalog is not None else registry(config)
    if not catalog:
        return {}
    return {
        plugin['name']: [form.discovery() for form, _ in catalog.forms(plugin)]
        for plugin in catalog.effective_plugins(catalog.read_index(), grant=grant)
    }


def service_mounts(catalog, *, grant):
    """Make gateway transport paths from the same keys used by ingress."""
    return frozenset(row.mount.strip('/') for row in catalog.publications()
                     if row.enabled and grant.allows_service(row.key)) if catalog else frozenset()


def service_path(path):
    """Parse one ingress-relative path, using the same decoded key as the dispatcher."""
    from urllib.parse import unquote, urlsplit

    parsed = urlsplit(path)
    decoded = unquote(parsed.path)
    if (not decoded.startswith('/') or decoded.startswith('//') or parsed.scheme or parsed.netloc
            or parsed.fragment or '\\' in decoded or '%' in decoded or '//' in decoded
            or any(part in {'.', '..'} for part in decoded.split('/'))
            or any(ord(char) < 32 for char in decoded)):
        raise ValueError('path must be relative to the published ingress')
    return decoded
