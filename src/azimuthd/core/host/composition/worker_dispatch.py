"""Bind worker dispatch to the composed ingress command handler."""
from azimuthd.core.custody.inbox import dispatch as _dispatch
from azimuthd.core.host.composition.ingress import Ingress
from azimuthd.core.host.composition.worker_inputs import WorkerInputs


class Dispatcher(_dispatch.Dispatcher):
    def __init__(self, store, pool, **options):
        super().__init__(store, pool, **options, ingress_factory=Ingress, inputs=WorkerInputs(store))


def __getattr__(name):
    return getattr(_dispatch, name)
