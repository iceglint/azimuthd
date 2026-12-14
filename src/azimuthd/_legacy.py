"""Single implementation for the 0.8 Python import/CLI forwarding shims."""
from importlib import import_module
from pkgutil import extend_path
from types import ModuleType
import runpy
import sys
import warnings


def _warn(old, new):
    warnings.warn(f"{old} is deprecated; use {new}", DeprecationWarning, stacklevel=2)


class ResourceAlias:
    def __init__(self, loader, new):
        self.loader = loader
        self.new = new

    def __getattr__(self, name):
        return getattr(self.loader, name)

    def get_resource_reader(self, fullname):
        module = import_module(self.new)
        return module.__spec__.loader.get_resource_reader(self.new)


class PackageAlias(ModuleType):
    """Retain the old import path without splitting monkeypatchable exports."""

    def __setattr__(self, name, value):
        if name.startswith('__') or name == '_azimuthd_target' or isinstance(value, ModuleType):
            return super().__setattr__(name, value)
        target = import_module(self._azimuthd_target)
        if hasattr(target, name):
            setattr(target, name, value)
        else:
            super().__setattr__(name, value)

    def __delattr__(self, name):
        if name in self.__dict__:
            return super().__delattr__(name)
        delattr(import_module(self._azimuthd_target), name)


def package(old, new):
    """Keep the old search path for child shims and package -m entrypoints."""
    _warn(old, new)
    module = sys.modules[old]
    module.__path__ = extend_path(module.__path__, old)
    module._azimuthd_target = new
    module.__class__ = PackageAlias
    module.__spec__.loader = ResourceAlias(module.__spec__.loader, new)

    def attributes(name):
        if not name.startswith('__'):
            child = f'{old}.{name}'
            try:
                return import_module(child)
            except ModuleNotFoundError as exc:
                if exc.name != child:
                    raise
        return getattr(import_module(new), name)

    def names():
        return dir(import_module(new))

    return attributes, names


def forward(old, new):
    if old == '__main__':
        _warn(sys.modules[old].__spec__.name, new)
        runpy.run_module(new, run_name='__main__', alter_sys=True)
    else:
        _warn(old, new)
        sys.modules[old] = import_module(new)

def _command(old, new, module, symbol):
    def invoke():
        _warn(old, new)
        return getattr(import_module(module), symbol)()
    return invoke

code_view = _command('code-view', 'azimuth-code-view', 'azimuthd.tools.entrypoints', 'code_view')
data_peek = _command('data-peek', 'azimuth-data-peek', 'azimuthd.tools.entrypoints', 'data_peek')
run_compact = _command('run-compact', 'azimuth-run-compact', 'azimuthd.tools.entrypoints', 'run_compact')
ro_sql = _command('ro-sql', 'azimuth-ro-sql', 'azimuthd.tools.entrypoints', 'ro_sql')
safe_rm = _command('safe-rm', 'azimuth-safe-rm', 'azimuthd.tools.entrypoints', 'safe_rm')
doc_view = _command('doc-view', 'azimuth-doc-view', 'azimuthd.tools.entrypoints', 'doc_view')
trace_view = _command('trace-view', 'azimuth-trace-view', 'azimuthd.tools.entrypoints', 'trace_view')
trace_search = _command('trace-search', 'azimuth-trace-search', 'azimuthd.tools.entrypoints', 'trace_search')
md_render = _command('md-render', 'azimuth-md-render', 'azimuthd.tools.entrypoints', 'md_render')
cortexctl = _command('cortexctl', 'azimuthctl', 'azimuthd.core.cli', 'main')
cortex_task = _command('cortex-task', 'azimuth-task', 'azimuthd.core.task_cli', 'main')
