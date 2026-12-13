"""Resolve explicitly configured component functions at composition boundaries."""
from importlib import import_module

def load(spec):
    module,separator,symbol=spec.partition(':')
    if not separator or not module or not symbol:raise ValueError('component must be module:symbol')
    return getattr(import_module(module),symbol)
