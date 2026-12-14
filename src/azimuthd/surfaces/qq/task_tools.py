"""QQ-only task tool definitions, registered through the Surface contract."""
from azimuthd.core.mcp_stdio import CallToolResult


def register(mcp, request):
    @mcp.tool()
    def qq_subthreads() -> CallToolResult:
        """Read the current QQ coordinator's same-group background milestones. No raw logs or thread IDs."""
        return request('GET', '/cortex/v1/subthreads')

    @mcp.tool()
    def qq_groups() -> CallToolResult:
        """List groups visible to the QQ gateway and their configuration status (private QQ owner only)."""
        return request('GET', '/cortex/v1/qq/groups')

    @mcp.tool()
    def qq_route_preview(action: str, group_id: str | None = None, access: str | None = None, mode: str | None = None,
                         workspace_slug: str | None = None, model: str | None = None, group_name: str | None = None) -> CallToolResult:
        """Preview QQ add-group/set-mode. Use the exact typed or spoken group name or its ID. Show settings and confirmation text or four digits. Do not apply in the same turn."""
        return request('POST', '/cortex/v1/qq/groups/preview',
                       dict(action=action, group_id=group_id, group_name=group_name, access=access, mode=mode,
                            workspace_slug=workspace_slug, model=model))

    @mcp.tool()
    def qq_route_apply(preview_id: str) -> CallToolResult:
        """Apply that preview only after the owner sends its confirmation in a subsequent native QQ turn."""
        return request('POST', '/cortex/v1/qq/groups/apply', {'preview_id': preview_id})
