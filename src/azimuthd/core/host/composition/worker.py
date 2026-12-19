"""Production worker assembly: Store, route projection, and generation refresh."""

from importlib import import_module

from azimuthd.core.host.composition.ledger import Store
from azimuthd.core.runtime.turns import runner as _runtime

async def _refresh_pipeline(self, plan):
    # No plan (old dispatcher or incompatible host): keep the installed
    # image, including its deferred imports. Never infer compatibility here.
    if self.context.image is None or not plan or plan['host'] != self.host_generation:
        return
    from azimuthd.core.runtime.sessions.generation import Checkout, GenerationImage
    import sys
    checkout = Checkout(self.context.image.source_root.parent, self.context.state_dir)
    async with checkout.async_locked():
        target = checkout.generation()
        if target == self.pipeline_generation or target != plan['target'] or checkout.journal_path.exists():
            return
        pinned = frozenset(plan['pins'])
        image = GenerationImage.capture(checkout, expected=target, role=self.context.image.role)
        old = self.context.image
        old.uninstall()
        for name, (path, _) in old.modules.items():
            if 'src/' + path not in pinned:
                removed = sys.modules.pop(name, None)
                parent, _, child = name.rpartition('.')
                if removed is not None and parent in sys.modules and getattr(sys.modules[parent], child, None) is removed:
                    delattr(sys.modules[parent], child)
        image.install()
        self.context.image = image
        self.pipeline_generation = target
        self.generation = target
        for table in ('workers', 'runtime_owners'):
            self.store.db.execute('UPDATE ' + table + ' SET host_generation=?,pipeline_generation=? WHERE session_id=?',
                (self.host_generation, target, self.session.session_id))



async def _run_turn(handler, payload, emit):
    # Import after refresh_pipeline installed the pinned generation.
    try:
        pipeline = import_module('azimuthd.core.host.composition.turns')
    except Exception as exc:
        raise _runtime.turn_start_error('refresh pipeline', exc) from exc
    return await pipeline.run(handler, payload, emit)


class WorkerHandler(_runtime.WorkerHandler):
    def __init__(self, *, context, config):
        store=Store(config['db_path'])
        if config.get('routes_file'):
            from azimuthd.core.policy.routes.routes import RouteTable
            store.event_route_table = RouteTable(config['routes_file'], root=config.get('route_root'))
        super().__init__(context=context, config=config, store=store, refresh=_refresh_pipeline, turn_runner=_run_turn)


def __getattr__(name):
    return getattr(_runtime, name)
