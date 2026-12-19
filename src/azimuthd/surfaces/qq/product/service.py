"""Native multi-group platform entrypoints."""
async def run_private(config,**kwargs):
    from azimuthd.surfaces.qq.product.native_host import run
    await run(config,scope='private')
async def run_public(config,**kwargs):
    from azimuthd.surfaces.qq.product.native_host import run
    await run(config,scope='public')
async def run_activity(config,**kwargs):
    from azimuthd.surfaces.qq.product.proactive import run_activity_service
    await run_activity_service(config)
