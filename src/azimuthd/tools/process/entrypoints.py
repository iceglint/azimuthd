"""Console interfaces for trusted local use, not bridge or public tool endpoints."""
import sys
from functools import partial
from importlib import import_module

from azimuthd.tools.process.environment import host_tools_available


def _run(module):
    if not host_tools_available():
        print("Operation unavailable", file=sys.stderr)
        return 1
    return import_module(module, __package__).main()


code_view = partial(_run, "..inspection.code_view")
data_peek = partial(_run, "..inspection.data_peek")
run_compact = partial(_run, ".run_compact")
ro_sql = partial(_run, "..inspection.ro_sql")
safe_rm = partial(_run, ".safe_rm")
doc_view = partial(_run, "..inspection.doc_view")
trace_view = partial(_run, "..history.trace_view")
trace_search = partial(_run, "..history.trace_search")
history = partial(_run, "..history.cli")


def md_render():
    # Unlike the eight local-only tools, this validates workspace and transport
    # boundaries itself. The host registry still decides operation permissions.
    return import_module("..inspection.md_render", __package__).main()
