"""Read-only discovery of what the current lease can do, not who it belongs to."""

from fastapi import Header, HTTPException, Response


def grant_view(grant, *, field=None, plugin_catalog=None):
    view = {
        key: sorted(getattr(grant, key))
        for key in ("api_surfaces", "allowed_actions", "plugins", "services", "asset_scopes")
    }
    view["fs_mode"] = grant.fs.mode
    view["plugin_catalog"] = plugin_catalog or {}
    if field is not None:
        view["target_allowed"] = grant.allows_target(field)
        view["management_allowed"] = grant.manages(field)
    return view


def register_grant_view(router, store, lease, *, config=None):
    from azimuthd.core.authority.task_authority import grant_for
    from azimuthd.core.capabilities.plugins.plugin_support import plugin_catalog

    @router.get("/v1/grant")
    async def read_grant(response: Response, field: str | None = None, include_catalog: bool = True,
                         task_token: str | None = Header(None, alias="X-Azimuth-Task")):
        if not task_token:
            raise HTTPException(401, detail={"code": "task_token_required"})
        context = lease(task_token)
        try:
            session = store.session(context["session_id"])
            grant = grant_for(store, session, context=context)
        except (PermissionError, KeyError):
            raise HTTPException(403, detail={"code": "task_grant_unavailable"}) from None
        response.headers["Cache-Control"] = "no-store"
        return grant_view(grant, field=field,
                          plugin_catalog=plugin_catalog(config, grant=grant) if include_catalog else None)

    return read_grant
