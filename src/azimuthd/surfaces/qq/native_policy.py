"""Session-only native transport settings for the existing public QQ boundary."""
from urllib.parse import urlsplit
import json
import os
from pathlib import Path
import tomllib


from .mcp_config import read_mcp_config


def execution_capability_config(config, binding, root, *, route=None, codex_home=None):
    """Read-only binding projection shared by prediction and session assembly."""
    result = {'sandbox': binding.sandbox_mode, 'public': binding.is_public,
              'semi_public': binding.is_semi_public}
    if codex_home:
        result['codex_home'] = str(codex_home)
    if binding.is_public:
        layout = public_layout(config, binding, route)
        result.update(public_codex(config, binding, root, codex_home=codex_home, route=route, layout=layout))
        result['dsh_public_fence'] = layout.wire()
    return result


def public_codex(config,binding,root,*,codex_home=None,route=None,layout=None):
    from azimuthd.tools.network_scope import discover_host_self_ips
    from azimuthd.core.surface_harness import codex_runtime_executable
    from azimuthd.core.paths import resolve_codex_executable, setting
    profile='qq-public-'+binding.group_id
    api=root.get('api_base_url','http://127.0.0.1:18184')
    parsed=urlsplit(api)
    endpoint=str(parsed.hostname)+(':'+str(parsed.port) if parsed.port else '')
    domains={'*':'allow','100.100.100.200':'deny'}
    if binding.service_ingress:
        domains[binding.service_ingress.host]='allow'
    else:
        domains[endpoint]='allow'
    allowed_local_hosts={str(binding.service_ingress.host).strip().lower()} if binding.service_ingress else {str(parsed.hostname or '').strip().lower()}
    for self_ip in sorted(discover_host_self_ips()):
        if self_ip.lower() not in allowed_local_hosts:
            domains[self_ip]='deny'
    home=Path(codex_home or os.environ.get('CODEX_HOME') or Path.home()/'.codex')
    layout = layout or public_layout(config, binding, route)
    filesystem = {':minimal': 'read'}
    command = (root.get('codex_sandbox_executable') or setting('CORTEX_CODEX_SANDBOX_EXECUTABLE')
               or getattr(getattr(config, 'codex', None), 'executable', None)
               or resolve_codex_executable(root))
    if executable := codex_runtime_executable(command):
        filesystem[str(executable)] = 'read'
    filesystem.update({rule.path: 'write' if rule.mode == 'rw' else 'read'
                       for rule in layout.rules if rule.mode != 'deny'})
    filesystem[str(home.resolve())] = 'none'
    if getattr(config, 'agy', None) and config.agy.home:
        from azimuthd.core.surface_harness import public_accounts_root
        filesystem[str(Path(config.agy.home).resolve())] = 'none'
        filesystem[str(public_accounts_root(config.agy.home))] = 'none'
    if route and route.get('_credential_home'):
        filesystem[str(Path(route['_credential_home']).parent)] = 'none'
    overrides={'project_root_markers':[],'web_search':'live' if (route or {}).get('public_web_search', True) else 'disabled','features.network_proxy':True,
        'default_permissions':profile,
        'permissions.'+profile+'.filesystem':filesystem,
        'permissions.'+profile+'.network.enabled':True,
        'permissions.'+profile+'.network.domains':domains}
    # Disable actual retired Controller transports, including configured
    # aliases. Adding enabled=false for an absent server creates an invalid
    # transport object in Codex 0.164.0, so only existing entries are changed.
    path=home/'config.toml'
    metadata=tomllib.loads(path.read_text()) if path.exists() else {}
    for name,server in metadata.get('mcp_servers',{}).items():
        if any(any(namespace in str(argument) for namespace in ('qq_agent_controller', 'cortex_qq')) and '.mcp_stdio' in str(argument) for argument in server.get('args',[])):
            overrides['mcp_servers.'+json.dumps(name)+'.enabled']=False
    if binding.service_ingress and binding.service_ingress.requires_local_binding:
        overrides['permissions.'+profile+'.network.allow_local_binding']=True
    def toml(value):
        if isinstance(value,dict):return '{'+','.join(json.dumps(str(k))+'='+toml(v) for k,v in value.items())+'}'
        if isinstance(value,bool):return 'true' if value else 'false'
        return json.dumps(value)
    result={'codex_permission_profile':profile,'codex_raw_args':[arg for key,value in overrides.items() for arg in ('-c',key+'='+toml(value))]}
    if binding.service_ingress:
        result['codex_task_mcp']=True
    return result


def without_controller_mcp(arguments):
    """Remove only the actual retired Controller registrations, not other tools."""
    import re
    retired=set();arguments=list(arguments or [])
    for index,argument in enumerate(arguments[:-1]):
        if argument!='-c':continue
        entry=arguments[index+1]
        if any(namespace in entry for namespace in ('qq_agent_controller', 'cortex_qq')) and '.mcp_stdio' in entry:
            match=re.match(r'(mcp_servers\.(?:"[^"]+"|[^.]+))\.',entry)
            if match:retired.add(match[1]+'.')
    result=[];index=0
    while index<len(arguments):
        if arguments[index]=='-c' and index+1<len(arguments) and any(arguments[index+1].startswith(prefix) for prefix in retired):index+=2;continue
        result.append(arguments[index]);index+=1
    return result


def prepare_private(cfg):
    cfg['codex_raw_args']=without_controller_mcp(cfg.get('codex_raw_args'))
    # Existing private workspace-write bindings keep their filesystem boundary.
    # The new task HTTP transport needs networking; this is a capability for
    # the accepted task, not authority for unrelated network operations.
    if cfg.get('sandbox')=='workspace-write':
        cfg['codex_overrides']={**cfg.get('codex_overrides',{}),'sandbox_workspace_write.network_access':True}
    return cfg


def _retired_controller_mcp(spec):
    """The Controller's own retired stdio transports are not workspace tools."""
    return any(any(namespace in str(arg) for namespace in ('qq_agent_controller', 'cortex_qq'))
               and '.mcp_stdio' in str(arg) for arg in spec.get('args', []))


def configured_mcp_servers(*roots):
    """Read every usable stdio MCP declaration from these `.agents` roots.

    One reader serves both native backends: AGY consumes the names as permission
    grants and DSH mounts the same declarations over ACP `mcpServers`.
    """
    servers = {}
    for root in roots:
        path = Path(root) / 'mcp_config.json'
        if not path.is_file():
            continue
        payload = read_mcp_config(path)
        for name, spec in (payload.get('mcpServers') or {}).items():
            if not isinstance(spec, dict) or not spec.get('command') or _retired_controller_mcp(spec):
                continue
            if str(name) in servers:
                continue
            env = spec.get('env') or {}
            servers[str(name)] = {
                'name': str(name),
                'command': str(spec['command']),
                'args': [str(arg) for arg in (spec.get('args') or ())],
                'env': {str(k): '' if v is None else str(v) for k, v in env.items()} if isinstance(env, dict) else {},
            }
    return servers


def public_layout(config, binding, route=None):
    # Tunnel directories are explicit read projections, never the host
    # ancestor or a native credential/history home.
    from .group_layout import execution_layout
    readonly = []
    mount = getattr(config, 'attachment_storage_mount', None)
    if mount and (downloads := Path(mount) / 'downloads' / str(binding.group_id)).is_dir():
        readonly.append(downloads.resolve())
    return execution_layout(route or {}, binding.workspace, extra_read=readonly)


def dsh_public_fence(config, binding, root, *, route=None, codex_home=None):
    return public_layout(config, binding, route).wire()


def agy_capabilities(config,binding):
    """Reuse actual configured MCP/project grants without rewriting their files."""
    import re
    roots=[Path(binding.workspace)/'.agents']
    if getattr(config, 'agy', None) and config.agy.home:roots.append(Path(config.agy.home)/'.gemini/config')
    specs=configured_mcp_servers(*roots);servers=set(specs);hosts=set()
    allow_public_urls=bool(getattr(binding,'is_public',False))
    explicitly_denied_public=False
    if config.agy and config.agy.home and config.agy.project_id:
        project_dirs=[Path(config.agy.home)/'.gemini/config/projects',Path(config.agy.home)/'.gemini/antigravity-cli/projects']
        for proj_dir in project_dirs:
            if not proj_dir.is_dir():continue
            for path in proj_dir.glob('*.json'):
                value=json.loads(path.read_text())
                if config.agy.project_id not in {value.get('id'),value.get('name')}:continue
                grants=value.get('permissionGrants',{}).get('permissionGrants',{})
                for rule in grants.get('deny',[]):
                    if str(rule).strip() in {'read_url(*)','read_url_content(*)'}:
                        explicitly_denied_public=True
                for rule in grants.get('allow',[]):
                    rule_str=str(rule).strip()
                    if rule_str in {'read_url(*)','read_url_content(*)'}:
                        allow_public_urls=True
                        continue
                    match=re.fullmatch(r'read_url\(([^*]+)\)',rule_str)
                    if match:
                        uri=match[1];hosts.add(urlsplit(uri).hostname if '://' in uri else uri.split('/')[0].split(':')[0])
    if binding.service_ingress:hosts.add(binding.service_ingress.host)
    readable_dirs: list[str] = []
    storage_mount = getattr(config, 'attachment_storage_mount', None)
    group_id = getattr(binding, 'group_id', None)
    if storage_mount and group_id:
        try:
            readable_dirs.append(str((Path(storage_mount) / 'downloads' / str(group_id)).resolve()))
        except OSError:
            pass
    result={'agy_allowed_mcp_servers':sorted(servers),'agy_allowed_url_hosts':sorted(h for h in hosts if h),
            'native_mcp_servers':[specs[name] for name in sorted(specs)]}
    if readable_dirs:
        result['agy_readable_directories'] = sorted(set(readable_dirs))
    if allow_public_urls and not explicitly_denied_public:result['agy_allow_public_urls']=True
    return result
