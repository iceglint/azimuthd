"""Lifecycle of a route's Task API and tool egress, owned by the message host."""
import asyncio
from contextlib import AsyncExitStack
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from azimuthd.core.authority.grant import Audience
from azimuthd.core.authority.task_authority import context_task, grant_for, grant_for_task
from azimuthd.core.capabilities.plugins.plugin_registry import call
from azimuthd.core.exposure.profile import profile_from_grant
from azimuthd.core.exposure.surface_mount import listen
from azimuthd.core.isolation import socket_bridge
from azimuthd.core.isolation.egress_gateway import WorkspaceFilterGateway


def command_map(providers):
    return {name: p['name'] for p in providers for c in p['commands']
            for name in (c['bin'], *c['aliases'])}


def wire(profile):
    return {key: sorted(value) if isinstance(value, frozenset) else value
            for key, value in asdict(profile).items()}


def _endpoint(url):
    if not url:
        return None
    parts = urlsplit(url)
    if parts.scheme != 'http' or not parts.hostname or not parts.port or parts.username or parts.password:
        raise ValueError('expected configured HTTP origin')
    return parts.hostname, parts.port


def ingress_endpoint(config, session):
    from ipaddress import ip_address
    try:
        endpoint = _endpoint(config.get('workspace_service_ingress_url') or session.config.get('service_ingress_url'))
        return endpoint if endpoint and ip_address(endpoint[0]).is_loopback else None
    except ValueError:
        return None


class WorkspaceSurfaces:
    def __init__(self, app, routes, config):
        self.app, self.routes, self.config = app, routes, config
        self._entries = {}
        self._lock = asyncio.Lock()
        self.app.state.workspace_surfaces = self

    def route(self, session):
        if self.routes is None:
            return {}
        return self.routes.route(session.target.platform, session.target.channel) or {}

    def data_root(self, session):
        workspace = Path(session.workspace).resolve()
        bound = self.config.get('workspace_data_root')
        if bound:
            data = Path(bound).resolve() / workspace.name
            alias = workspace / 'data-workspace'
            if data.is_dir() and alias.resolve() == data and not data.is_symlink():
                return str(data)
        return None

    def transport_grant(self, session, lease_context, signed):
        """Re-evaluate the bound task, never the current speaker or a caller-supplied role."""
        if lease_context['session_id'] != session.session_id:
            raise PermissionError('task_surface_mismatch')
        store = self.app.state.authority_store
        task = context_task(store, lease_context)
        if task is None:
            raise PermissionError('task_binding_missing')
        # Use the same policy source as admission, not the discovery view.
        return grant_for_task(store, session, task)

    def transport_matches(self, session, lease_context, signed):
        # A looser route cannot upgrade a signed lease. Target restrictions
        # are checked by each operation, not by the listener binding.
        live = self.transport_grant(session, lease_context, signed)
        common = signed.intersect(live)
        audiences = (Audience.PUBLIC, Audience.SEMI_PUBLIC, Audience.PRIVATE)
        return (audiences.index(live.audience) >= audiences.index(signed.audience)
                and common.fs == signed.fs and common.network == signed.network
                and common.isolated_credentials == signed.isolated_credentials
                and (not signed.network.upstream_enforces_public_dns or live.network.upstream_enforces_public_dns)
                and common.plugins == signed.plugins and common.services == signed.services
                and (not signed.services or live.service_routes == signed.service_routes))

    def decision(self, session, *, lease_context):
        """Project the signed ceiling only if its transport is still authorized."""
        grant = grant_for(self.app.state.authority_store, session, context=lease_context)
        if not self.transport_matches(session, lease_context, grant):
            raise PermissionError('task_surface_reconfigured')
        profile = None if grant.network.egress_mode == 'direct' else profile_from_grant(grant)
        ingress = ingress_endpoint(self.config, session)
        catalog = call(self.config, 'host_tool_registry')
        providers = catalog.effective_plugins(catalog.read_index(), grant=grant) if catalog else []
        if not ingress:
            providers = [p for p in providers if p['runtime']['kind'] != 'daemon']
        key = (profile, command_map(providers), ingress, _endpoint(self.config.get('workspace_upstream_http_proxy')),
               grant.network.upstream_enforces_public_dns, self.data_root(session))
        return key, grant

    def _same_transport(self, session, context, decision):
        # Target narrowing applies on every HTTP request; changing it must not
        # strand the task on its own already-admitted socket.
        current, grant = self.decision(session, lease_context=context)
        profile = decision[0]
        return (current[1:] == decision[1:]
                and grant.network.egress_mode == profile.egress_mode
                and grant.plugins == profile.plugins
                and grant.services == profile.service_mounts
                and grant.service_routes == profile.service_routes
                and grant.fs.ro_roots == profile.fs_ro_roots)

    async def admission(self, session, token, *, turn_id=None):
        store = self.app.state.authority_store
        key = session.session_id
        async with self._lock:
            # Scope caches are session-bound. Reap finished sessions instead of
            # evicting a different live thread sharing this workspace.
            if self._entries.keys() - {key}:
                live = {r[0] for r in store.db.execute("SELECT session_id FROM turns WHERE state='running'")}
                for stale in self._entries.keys() - live - {key}:
                    await self._entries.pop(stale)[1].aclose()
            ctx = store.lease(token)
            if (not ctx or ctx['session_id'] != session.session_id
                    or turn_id is not None and ctx['task_id'] != turn_id):
                raise PermissionError('task_surface_mismatch')
            decision, grant = self.decision(session, lease_context=ctx)
            profile, commands, ingress, upstream, public_dns, data_root = decision
            previous = self._entries.get(key)
            if profile is None:
                if previous:
                    self._entries.pop(key)
                    await previous[1].aclose()
                return {}
            # Raw ingress has no Task API header. Never transfer its address
            # to another lease, even when both have the same projection.
            binding = (decision, token if ingress and profile.service_mounts else None)
            if previous and previous[0] == binding:
                _, stack, scoped, info = previous
            else:
                def current(current_session, current_ctx):
                    try:
                        return (current_session.session_id == session.session_id
                                and current_session.workspace == session.workspace
                                and self._same_transport(current_session, current_ctx, decision))
                    except (KeyError, ValueError, OSError):
                        return False

                def ingress_is_current():
                    try:
                        return current(store.session(key), store.lease(token))
                    except (KeyError, ValueError, OSError):
                        return False

                scoped = self.app.state.build_scoped_app(
                    profile, binding=session, profile_is_current=current,
                )
                stack = AsyncExitStack()
                try:
                    # Native MCP is a host process using the same scoped app and
                    # filter. Only the two UDS paths are mounted in a strong tool.
                    host_api = await stack.enter_async_context(listen(scoped))
                    gateway = WorkspaceFilterGateway(
                        profile=profile, upstream_proxy=upstream, ingress=ingress,
                        ingress_is_current=ingress_is_current,
                        api_endpoint=_endpoint(host_api),
                        upstream_enforces_public_dns=public_dns,
                    )
                    host_gateway = await gateway.start()
                    stack.push_async_callback(gateway.close)
                    if profile.egress_mode == 'netns_socket_proxy':
                        directory = Path(stack.enter_context(TemporaryDirectory(prefix='az-surface-')))
                        api = str(await stack.enter_async_context(listen(scoped, uds=directory / 'api.sock')))
                        socket_gateway = replace(gateway)
                        proxy = await socket_gateway.start(uds=directory / 'gateway.sock')
                        stack.push_async_callback(socket_gateway.close)
                        public_api = f'http://127.0.0.1:{socket_bridge.API_PORT}'
                    else:
                        api, proxy, public_api = host_api, host_gateway, host_api
                except BaseException:
                    await stack.aclose()
                    raise
                info = dict(host_api=host_api, host_gateway=host_gateway, api_base_url=public_api,
                            workspace_api=api, workspace_gateway=proxy, command_names=commands)
                self._entries[key] = (binding, stack, scoped, info)
                if previous:
                    await previous[1].aclose()
        identity = f'{session.target.platform}:{session.target.channel}'
        roots = self.config.get('workspace_python_roots') or {}
        workspace_python = roots.get(identity)
        if identity not in roots and profile.egress_mode == 'netns_socket_proxy':
            workspace_python = self.config.get('workspace_python_default')
        # Catalogs come from the authenticated /v1/grant; never copy a host
        # inventory onto disk or into the bounded worker registration frame.
        visible = {field for field in grant.target_fields if grant.allows('c2c_send', field)}
        if not grant.prompt_profile.private_context:
            from azimuthd.core.policy.routes.route_view import configured_field_access
            visible &= {f'{platform}:{channel}' for platform, channel, entry in (
                self.routes.effective_targets() if self.routes else ())
                if channel != '*' and configured_field_access(entry) != 'private'}
        from azimuthd.core.exposure.discovery import projected_routes
        result = {**info, 'exposure_profile': wire(profile), 'surface_routes': projected_routes(scoped, grant, identity),
                'workspace_data_dir': data_root,
                'workspace_python': workspace_python or None,
                'visible_fields': sorted(visible), 'management_fields': []}
        if grant.has_surface('cross_field_manage') and self.routes:
            from azimuthd.core.exposure.discovery import governance_catalog
            _, operations = governance_catalog(store, self.routes, ctx, include_targets=True)
            result.update(management_operations=operations, management_fields=sorted(operations))
        if turn_id is not None and not current_surface(self, store, session, token, decision):
            raise PermissionError('task_surface_reconfigured')
        return result

    async def close(self):
        async with self._lock:
            for _, stack, _, _ in self._entries.values():
                await stack.aclose()
            self._entries.clear()


def current_surface(surfaces, store, session, token, decision):
    ctx = store.lease(token)
    return surfaces.decision(store.session(session.session_id), lease_context=ctx)[0] == decision
