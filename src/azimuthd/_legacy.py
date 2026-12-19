"""Deprecated console aliases; remove after the transition period."""
from importlib import import_module
import warnings


def _warn(old, new):
    warnings.warn(f"{old} is deprecated; use {new}", DeprecationWarning, stacklevel=2)


def _command(old, new, module, symbol):
    def invoke():
        _warn(old, new)
        return getattr(import_module(module), symbol)()
    return invoke

code_view = _command('code-view', 'azimuth-code-view', 'azimuthd.tools.process.entrypoints', 'code_view')
data_peek = _command('data-peek', 'azimuth-data-peek', 'azimuthd.tools.process.entrypoints', 'data_peek')
run_compact = _command('run-compact', 'azimuth-run-compact', 'azimuthd.tools.process.entrypoints', 'run_compact')
ro_sql = _command('ro-sql', 'azimuth-ro-sql', 'azimuthd.tools.process.entrypoints', 'ro_sql')
safe_rm = _command('safe-rm', 'azimuth-safe-rm', 'azimuthd.tools.process.entrypoints', 'safe_rm')
doc_view = _command('doc-view', 'azimuth-doc-view', 'azimuthd.tools.process.entrypoints', 'doc_view')
trace_view = _command('trace-view', 'azimuth-trace-view', 'azimuthd.tools.process.entrypoints', 'trace_view')
trace_search = _command('trace-search', 'azimuth-trace-search', 'azimuthd.tools.process.entrypoints', 'trace_search')
md_render = _command('md-render', 'azimuth-md-render', 'azimuthd.tools.process.entrypoints', 'md_render')
cortexctl = _command('cortexctl', 'azimuthctl', 'azimuthd.core.host.lifecycle.cli', 'main')
cortex_task = _command('cortex-task', 'azimuth-task', 'azimuthd.core.host.lifecycle.task_cli', 'main')
