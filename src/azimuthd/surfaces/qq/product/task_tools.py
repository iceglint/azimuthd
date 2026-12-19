"""QQ-only task tool definitions, registered through the Surface contract."""
from azimuthd.core.edge.http.mcp_stdio import CallToolResult


def register(mcp, request):
    @mcp.tool()
    def qq_subthreads() -> CallToolResult:
        """Read the current QQ coordinator's same-group background milestones. No raw logs or thread IDs."""
        return request('GET', '/v1/subthreads')

    @mcp.tool()
    def qq_groups() -> CallToolResult:
        """List gateway groups and configuration status (verified QQ owner, non-public route). Keep private details out of shared replies."""
        return request('GET', '/v1/qq/groups')

    @mcp.tool()
    def qq_route_preview(action: str, group_id: str | None = None, access: str | None = None, mode: str | None = None,
                         workspace_slug: str | None = None, model: str | None = None, group_name: str | None = None) -> CallToolResult:
        """Preview QQ add-group/set-mode. Use the exact typed or spoken group name (must match one visible group), or its ID. If approval_required is false and the current owner explicitly requested the mode switch, apply in this turn. Otherwise show the confirmation and wait."""
        return request('POST', '/v1/qq/groups/preview',
                       dict(action=action, group_id=group_id, group_name=group_name, access=access, mode=mode,
                            workspace_slug=workspace_slug, model=model))

    @mcp.tool()
    def qq_route_apply(preview_id: str) -> CallToolResult:
        """Apply an explicit private routed/direct switch in its preview turn when approval_required is false. Other previews require subsequent native QQ owner confirmation."""
        return request('POST', '/v1/qq/groups/apply', {'preview_id': preview_id})
