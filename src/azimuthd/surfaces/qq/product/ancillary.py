"""Preserved QQ-side image archive and registry surfaces, without a Controller."""
import asyncio
from pathlib import Path
import time


async def archive_live(host,runtime,archive):
    gid=str(runtime.route['group_id']);binding=runtime.config.bindings[gid]
    async for subscription,inbound in runtime.protocol.resilient_poll(group_id=gid,
            channel='qq-history-images-'+gid,timeout=runtime.config.poll_timeout_seconds,modes=('all',)):
        if host.stopping:return
        task=asyncio.current_task();host.admitting.add(task)
        try:await archive.archive(binding,inbound)
        finally:
            from azimuthd.surfaces.qq.gateway.protocol.identities import signed_message_id
            mid=signed_message_id(inbound.get('message_id'))
            if mid:await runtime.protocol.ack(subscription,mid)
            host.admitting.discard(task)
        if host.stopping:return


async def archive_backfill(host,runtime,archive):
    gid=str(runtime.route['group_id']);binding=runtime.config.bindings[gid]
    cursor=None;cutoff=time.time()-binding.history_image_retention_days*86400
    while not host.stopping:
        page=await runtime.gateway.history_page(gid,cursor=cursor,limit=100)
        for message in reversed(page['messages']):await archive.archive(binding,message)
        stamps=[]
        for message in page['messages']:
            try:stamps.append(float(message.get('timestamp') or 0))
            except (TypeError,ValueError):pass
        if stamps and min(stamps)<cutoff:break
        cursor=page.get('next_cursor')
        if not cursor:break
    await archive.cleanup_expired()


def install_registry(app,host):
    from fastapi import HTTPException,Request
    from azimuthd.core.capabilities.plugins.plugin_registry import call
    conf = getattr(host, 'config', None)
    profiles = call(conf if isinstance(conf, dict) else None, 'profile_registry')
    if profiles is None:
        return
    from azimuthd.surfaces.qq.product.configuration import registry_config_for
    def configuration():
        for domain in host.domains.values():
            if domain.config.preference_learning and domain.config.preference_learning.enabled:
                cfg=registry_config_for(domain.config)
                if not cfg.get('registry_url'):return cfg
        raise HTTPException(503,detail='preferences registry unavailable')
    from azimuthd.surfaces.qq.product.task_grant import authorize_control

    @app.get('/api/preferences/registry')
    async def registry_get(request:Request):
        authorize_control(host, request, 'preferences.registry')
        cfg=configuration()
        try:return await asyncio.to_thread(profiles.load,cfg['profile_preferences_file'],cfg)
        except (ValueError,OSError) as exc:raise HTTPException(503,detail='preferences registry unavailable') from exc
    @app.put('/api/preferences/registry')
    async def registry_put(request:Request):
        authorize_control(host, request, 'preferences.registry')
        payload=await request.json();cfg=configuration()
        if (set(payload)!={'expected_revision','snapshot'} or type(payload['expected_revision']) is not int
                or not isinstance(payload['snapshot'],dict)):
            raise HTTPException(422,detail='invalid registry request')
        try:
            snapshot=payload['snapshot'];profiles.validate(snapshot)
            if (snapshot['team_id'],snapshot['owner_user_id'])!=(cfg['team_id'],cfg['owner_user_id']):raise ValueError('preferences owner/team mismatch')
            if snapshot['revision']!=payload['expected_revision']:raise ValueError('replacement revision mismatch')
            def replace(current):current.clear();current.update(snapshot)
            return await asyncio.to_thread(profiles.update,cfg['profile_preferences_file'],replace,cfg=cfg,expected_revision=payload['expected_revision'])
        except (ValueError,TypeError,KeyError) as exc:
            raise HTTPException(409 if str(exc)=='preferences revision changed' else 422,detail=str(exc)) from exc
        except OSError as exc:raise HTTPException(503,detail='preferences registry unavailable') from exc
