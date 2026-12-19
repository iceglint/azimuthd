"""Project a worker's immutable turn onto a backend, after all model overrides."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from azimuthd.core.authority.grant import Audience, TurnGrant
from azimuthd.core.authority.identity.thread_sandbox import enforce_override
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.core.isolation.workspace import grant_layout
from azimuthd.core.policy.routes.route_view import configured_field_access


def execution_grant(config):
    """None is for local adapters and preflight, never an admitted worker."""
    if 'turn_grant' in config:
        try:
            return TurnGrant.from_dict(config['turn_grant'])
        except (ValueError, TypeError, KeyError) as exc:
            raise CortexError('invalid_turn_grant', category='authorization') from exc
    if config.get('execution_generation') or (config.get('native_http_context') or {}).get('exposure'):
        raise CortexError('missing_turn_grant', category='authorization')
    return None


def _scope(config, preview_access=None):
    """Audience, physical isolation and independent credentials are orthogonal."""
    grant = execution_grant(config)
    if grant is not None:
        physical = grant.fs.mode != 'host_unrestricted' or grant.network.egress_mode != 'direct'
        return grant.audience, physical, grant.isolated_credentials
    audience = Audience(configured_field_access(config) if preview_access is None else preview_access)
    return audience, audience != Audience.PRIVATE, bool(config.get('isolated_context'))


def execution_scope(config, preview_access=None):
    return _scope(config, preview_access)[:2]


def explicit_credential_isolation(config):
    """Credential and conversation material only; never request a physical sandbox."""
    return _scope(config)[2]


def scoped_credentials(config):
    _, physical, independent = _scope(config)
    return physical or independent


def access_level(config):
    return execution_scope(config)[0]


def isolated(config):
    return execution_scope(config)[1]


def backend_config(source, config):
    # These belong to the admitted worker, never to a model or an account.
    cfg = dict(config)
    for key in ('turn_grant', 'execution_generation', 'execution_binding', 'native_http_context',
                'thread_sandbox_override', 'access', 'isolated_context', 'native_sessions'):
        if key in source:
            cfg[key] = source[key]
        else:
            cfg.pop(key, None)
    grant = execution_grant(source)
    if grant is not None:
        if not grant.allows('host_ops') or isolated(source) or grant.managed_origin:
            cfg.update(native_mcp_servers=[], agy_allowed_mcp_servers=[], codex_task_mcp=True)
        if isolated(source):
            for key in ('native_project_dir', 'private_read_roots', 'agy_readable_directories',
                        'additional_directories', 'agy_allowed_url_hosts', 'agy_allow_public_urls',
                        'codex_permission_profile', 'dsh_public_fence', 'agy_readonly_overlays'):
                cfg.pop(key, None)
            cfg.update(sandbox='read-only' if grant.fs.mode == 'bwrap_ro' else 'workspace-write',
                       approval_policy='never')
        elif 'sandbox' in source:
            cfg['sandbox'] = source['sandbox']
    return enforce_override(cfg)


def native_session(session):
    cfg = backend_config(session.config, session.config)
    grant = execution_grant(cfg)
    if grant is None and isolated(cfg):
        raise CortexError('missing_turn_grant', category='authorization')
    if grant and isolated(cfg):
        context = cfg.get('native_http_context') or {}
        if grant.network.egress_mode != 'direct' and not context.get('exposure'):
            raise CortexError('missing_workspace_transport', category='authorization')
    return replace(session, config=cfg)


def layout_for(session):
    context = session.config.get('native_http_context') or {}
    exposure = context.get('exposure') or {}
    return grant_layout(execution_grant(session.config), session.workspace,
                        data_root=exposure.get('workspace_data_dir'),
                        readonly=session.config.get('sandbox') == 'read-only')



# Per-attempt discovery only. A fallback can never inject this via its config.
launch_path = ContextVar('launch_path', default=None)


@contextmanager
def project_launchers(cfg):
    """Keep command aliases for enumerated grants, not the entire shared bin."""
    from azimuthd.core.capabilities.plugins import plugin_support

    grant = execution_grant(cfg)
    if not grant or isolated(cfg) or not grant.allows('host_ops'):
        yield
        return
    catalog = plugin_support.registry(cfg)
    if not catalog:
        yield
        return
    targets = {}
    if grant.allows('plugin.invoke'):
        selected = catalog.effective_plugins(catalog.read_index(), grant=grant)
        for plugin in selected:
            if catalog.uses_shared_launcher(plugin):
                for cmd in plugin['commands']:
                    for name in (cmd['bin'], *cmd['aliases']):
                        targets[name] = cmd['target']
    # These are the host registry's administrative and lease clients.
    for folder, name in (('private', 'cortex-plugin'), ('public', 'cortex-task'), ('public', 'azimuth-task')):
        link = Path(catalog.plugin_bin, folder, name)
        if link.is_file():
            targets[name] = link
    if not targets:
        yield
        return
    with TemporaryDirectory(prefix='azimuth-tools-') as directory:
        for name, target in targets.items():
            (Path(directory) / name).symlink_to(target)
        token = launch_path.set((grant, directory))
        try:
            yield
        finally:
            launch_path.reset(token)
