"""Resolve explicitly configured component functions at composition boundaries."""
from functools import lru_cache
from importlib import import_module
from importlib.resources import files
import json


@lru_cache(maxsize=1)
def _compat_selectors():
    # Loaded with the same generation as the executing code, even if the
    # checkout has since advanced. The release audit verifies the canonical selector targets.
    return json.loads(files(__package__).joinpath('_compat_selectors.json').read_text())


class ExtensionError(RuntimeError):
    pass


def canonical_module(module):
    return _compat_selectors().get(module, module)


def import_component(module):
    return import_module(canonical_module(module))


def load(spec):
    module,separator,symbol=spec.partition(':')
    if not separator or not module or not symbol:raise ValueError('component must be module:symbol')
    return getattr(import_component(module),symbol)
