"""Apply installed compatibility hooks to persisted native MCP declarations."""


def normalize_mcp_server(name, spec, config=None):
    from azimuthd.core.capabilities.plugins import plugin_registry
    return plugin_registry.call(config, 'native_mcp_server', name, spec, default=spec)


def normalize_native_mcp_servers(servers, config=None):
    if not isinstance(servers, (list, tuple)) or not servers:
        return servers
    normalized = [normalize_mcp_server(spec.get('name'), spec, config) if isinstance(spec, dict)
                  else spec for spec in servers]
    if all(old is new for old, new in zip(servers, normalized)):
        return servers
    return tuple(normalized) if isinstance(servers, tuple) else normalized


def normalize_session_mcp(data):
    config = data.get('config')
    if isinstance(config, dict):
        servers = config.get('native_mcp_servers')
        normalized = normalize_native_mcp_servers(servers, config)
        if normalized is not servers:
            return {**data, 'config': {**config, 'native_mcp_servers': normalized}}
    return data
