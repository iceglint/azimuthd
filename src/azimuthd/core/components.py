"""Resolve explicitly configured component functions at composition boundaries."""
from functools import lru_cache
from importlib import import_module
from importlib.resources import files
import json


@lru_cache(maxsize=1)
def _compat_selectors():
    # Loaded with the same generation as the executing code, even if the
    # checkout has since advanced. The release audit compares it to the shims.
    return json.loads(files(__package__).joinpath('_compat_selectors.json').read_text())


def canonical_module(module):
    root = module.partition('.')[0]
    if root == 'cortex' or root.startswith('cortex_') or root == 'azimuthd_tools':
        return _compat_selectors().get(module, module)
    return module


def import_component(module):
    return import_module(canonical_module(module))


def load(spec):
    module,separator,symbol=spec.partition(':')
    if not separator or not module or not symbol:raise ValueError('component must be module:symbol')
    return getattr(import_component(module),symbol)
