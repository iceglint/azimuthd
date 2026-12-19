"""Read the MCP configuration shared by native QQ backends."""

import json
from pathlib import Path

from azimuthd.core.runtime.sessions.native_mcp_config import normalize_mcp_server


def read_mcp_config(path: Path):
    text = path.read_text(encoding='utf-8')
    # AGY first-run migration can leave an empty MCP file when no servers
    # are configured. Nonblank corruption must still surface to the caller.
    payload = json.loads(text) if text.strip() else {}
    servers = payload.get('mcpServers') if isinstance(payload, dict) else None
    if isinstance(servers, dict) and 'published-services' in servers:
        servers['published-services'] = normalize_mcp_server(
            'published-services', servers['published-services'])
    return payload
