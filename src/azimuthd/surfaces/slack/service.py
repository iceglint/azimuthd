"""Native Slack lifecycle; captured old workers remain independent owners."""
async def run(config,*,host_config=None,**kwargs):
    from .native_host import run as native
    await native(config,host_config=host_config,**kwargs)
